//! Hub session: connect, register, and drive the per-build message loop.

#[cfg(test)]
mod negotiate_tests;

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Streaming;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

use super::build::{ActiveBuild, Negotiation, StagingStatus, Wake, validate_assignment};
use super::caps::{build_memory, cores, system_caps};
use super::lease::Lease;
use super::resume::{
    ResumableBuild, ack_delivery, execute_to_finished, record_finished, serve_chunks, try_deliver,
};
use super::{CANCELLED, WorkerCtx, hostname, loadavg1, msg, remove_build_dir};
use crate::chunkio;
use crate::config::{Auth, WorkerConfig};
use crate::errors::{Error, Result, chain, err_ctx, err_msg};
use crate::proto::{
    BuildAssignment, BuildResult, CancelBuild, Heartbeat, HeldRun, HubMessage, MAX_MSG_SIZE, Need,
    Register, Resumed, RunId, WorkerMessage, hub_message, worker_hub_client::WorkerHubClient,
    worker_message,
};
use crate::sd;

#[cfg(test)]
mod takeover_tests;

/// nix/flakelet-worker.nix greps the unit's StatusText for this.
pub const CONNECTED_STATUS: &str = "connected to hub";

#[cfg(test)]
mod bulk_tests;
#[cfg(test)]
mod connect_tests;
#[cfg(test)]
mod started_tests;

pub(super) async fn session(opts: &WorkerConfig, ctx: &Arc<WorkerCtx>) -> Result<()> {
    let mut endpoint = Endpoint::from_shared(opts.hub.clone())?;
    if matches!(opts.auth, Auth::Mtls) {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(
                fs::read(&opts.ca_cert).map_err(err_ctx("reading CA cert"))?,
            ))
            .identity(Identity::from_pem(
                fs::read(&opts.cert).map_err(err_ctx("reading worker cert"))?,
                fs::read(&opts.key).map_err(err_ctx("reading worker key"))?,
            ));
        endpoint = endpoint.tls_config(tls)?;
    }
    // Control and bulk each on a connection of its own, so that no chunk
    // is queued ahead of control in a send buffer.
    let connect = async |endpoint| {
        let channel = (chunkio::session_endpoint(endpoint).connect().await)
            .map_err(err_ctx("connecting to hub"))?;
        Ok::<_, Error>(
            WorkerHubClient::new(channel)
                .max_decoding_message_size(MAX_MSG_SIZE)
                .max_encoding_message_size(MAX_MSG_SIZE),
        )
    };
    let (mut control, mut bulk) = (connect(endpoint.clone()).await?, connect(endpoint).await?);
    let mut session = vec![0; 16];
    getrandom::fill(&mut session).map_err(|e| err_msg(format!("randomness: {e}")))?;

    let (out_tx, out) = chunkio::outbound();
    let lost = ctx.lost.lock().unwrap().clone();
    // Register must be the first message the hub reads; it fits in the
    // channel buffer, so queue it before the stream is consumed.
    out_tx
        .send(msg(worker_message::Msg::Register(Register {
            worker_name: hostname(),
            cores: cores(),
            build_memory: build_memory(Path::new("/proc/meminfo"), Path::new("/sys/fs/cgroup")),
            caps: system_caps(opts, ctx),
            build_timeout_secs: opts.build_timeout_secs.map(NonZeroU64::get),
            resumable_keys: ctx.resumable_keys(),
            max_jobs: u32::try_from(ctx.agents.room().capacity).unwrap_or(u32::MAX),
            session: session.clone(),
            held: ctx.held_runs(),
            lost: lost.clone(),
        })))
        .await?;
    let (bulk_tx, bulk_rx) = mpsc::channel::<WorkerMessage>(64);
    let register = Register {
        session,
        ..Register::default()
    };
    bulk_tx
        .send(msg(worker_message::Msg::Register(register)))
        .await?;

    // Control first: the hub then expects its Session. Control's
    // outbound ends a session the hub takes nothing from (#239).
    let mut inbound = (control.control(out).await?).into_inner();
    let mut bulk_in = (bulk.session(ReceiverStream::new(bulk_rx)).await?).into_inner();
    // The hub took the Register, both streams open: it has heard of the
    // runs lost then. Those lost since go in the heartbeats and the next.
    ctx.lost.lock().unwrap().retain(|r| !lost.contains(r));
    tracing::info!(hub = opts.hub, systems = ?opts.systems, "connected to hub");
    sd::notify_status(CONNECTED_STATUS);

    let mut active: HashMap<String, ActiveBuild> = HashMap::new();
    let result = session_loop(
        (&mut inbound, &mut bulk_in),
        &mut active,
        &out_tx,
        &chunkio::Bulk(bulk_tx),
        ctx,
        opts.build_timeout_secs
            .map(|t| Duration::from_secs(t.get())),
    )
    .await;
    // The hub asks nothing more on this session, the only one: its
    // results are kept a TTL on. Its sender may stay open.
    ResumableBuild::release_held(ctx, &out_tx);
    // Builds still staging when the session dies must not keep their
    // unpackers writing; executing builds finish on their own threads.
    for (_, build) in active.drain() {
        build.abort().await;
    }
    result
}

#[cfg(test)]
mod awaited_tests;

/// Drive a session: `inbound` and `out_tx` are its Control, `bulk_in`
/// and `bulk` its Session.
async fn session_loop(
    (inbound, bulk_in): (&mut Streaming<HubMessage>, &mut Streaming<HubMessage>),
    active: &mut HashMap<String, ActiveBuild>,
    out_tx: &mpsc::Sender<WorkerMessage>,
    bulk: &chunkio::Bulk<WorkerMessage>,
    ctx: &Arc<WorkerCtx>,
    build_timeout: Option<Duration>,
) -> Result<()> {
    let env = LaunchEnv {
        ctx,
        out_tx,
        build_timeout,
        assignments: AtomicU64::default(),
    };
    // Builds staged to completion but waiting for a free slot.
    let mut ready: VecDeque<String> = VecDeque::new();
    let mut heartbeat = tokio::time::interval(chunkio::HEARTBEAT);
    let (wake_tx, mut wake_rx) = mpsc::unbounded_channel::<Wake>();
    // Builds' negotiations with the daemon: the loop reads the hub meanwhile.
    let mut negotiations = tokio::task::JoinSet::<Negotiation>::new();
    declare_capacity(active, &ready, &env).await?;
    // When the hub last said anything on its Control and on its Session,
    // where it beats: either one silent may mean the hub is gone.
    let mut heard = [tokio::time::Instant::now(); 2];
    loop {
        let m = tokio::select! {
            () = tokio::time::sleep_until(heard[0].min(heard[1]) + chunkio::SILENCE_TIMEOUT) => {
                return Err(err_msg("the hub sent nothing for too long; assuming it is gone"));
            }
            () = ctx.agents.changed.notified() => {
                grant_slots(active, &mut ready, &env);
                declare_capacity(active, &ready, &env).await?;
                continue;
            }
            _ = heartbeat.tick() => {
                drop(bulk.0.try_send(WorkerMessage::default()));
                out_tx.send(beat(active, ctx)).await?;
                declare_capacity(active, &ready, &env).await?;
                continue;
            }
            Some(w) = wake_rx.recv() => {
                if let Some(build) = active.get_mut(&w.build_id) {
                    let res = build.woken(&w.path);
                    advance_staging(active, &mut ready, &w.build_id, res, &env).await?;
                }
                continue;
            }
            Some(done) = negotiations.join_next() => {
                let (id, run, checked) = done?;
                // An answer for a build cancelled meanwhile, or whose id
                // was assigned again, is dropped with its connection.
                if let Some(build) = active.get_mut(&id).filter(|b| Arc::ptr_eq(&b.run, &run)) {
                    let res = build.negotiated(checked);
                    advance_staging(active, &mut ready, &id, res, &env).await?;
                }
                continue;
            }
            m = inbound.message() => {
                heard[0] = tokio::time::Instant::now();
                m?.ok_or_else(|| err_msg("hub closed the session"))?
            }
            m = bulk_in.message() => {
                heard[1] = tokio::time::Instant::now();
                m?.ok_or_else(|| err_msg("hub closed the session"))?
            }
        };
        let Some(m) = m.msg else { continue };
        match m {
            hub_message::Msg::Assignment(a) => {
                env.assignments.fetch_add(1, Ordering::Relaxed);
                if let Some(id) = handle_assignment(a, active, &wake_tx, out_tx, ctx).await? {
                    negotiations.spawn(active[&id].negotiation());
                }
                declare_capacity(active, &ready, &env).await?;
            }
            hub_message::Msg::TmpDir(t) => {
                let id = t.build_id.clone();
                if let Some(build) = active.get_mut(&id) {
                    let res = build.feed_tmp_dir(t).await.map(|s| (None, s));
                    advance_staging(active, &mut ready, &id, res, &env).await?;
                }
            }
            hub_message::Msg::Manifest(m) => {
                let id = m.build_id.clone();
                if let Some(build) = active.get_mut(&id) {
                    let res = build.feed_manifest(&m);
                    advance_staging(active, &mut ready, &id, res, &env).await?;
                }
            }
            hub_message::Msg::Chunk(c) => {
                let id = c.build_id.clone();
                if let Some(build) = active.get_mut(&id) {
                    let res = build.feed_chunk(&c);
                    advance_staging(active, &mut ready, &id, res, &env).await?;
                }
            }
            hub_message::Msg::Cancel(c) => {
                handle_cancel(c, active, out_tx, ctx).await?;
                declare_capacity(active, &ready, &env).await?;
            }
            hub_message::Msg::Need(n) => {
                let senders = (out_tx.clone(), bulk.0.clone());
                serve_chunks(ctx, n.build_id, &n.hashes, senders);
            }
            hub_message::Msg::ResultAck(a) => {
                ack_delivery(ctx, &a.dedupe_key, &a.build_id);
            }
        }
    }
}

/// The heartbeat, after each build not started says where it stands if
/// its REPORT is due: the worker's state now, with the runs it holds
/// (past staging, and the staging ones, which have not started) and
/// those it lost.
pub(super) fn beat(active: &mut HashMap<String, ActiveBuild>, ctx: &WorkerCtx) -> WorkerMessage {
    active.values_mut().for_each(ActiveBuild::report_if_due);
    let staging = active.values().filter(|b| b.lease.is_some()).count();
    let room = ctx.agents.room();
    let running = room.leases.saturating_sub(staging);
    let mut held = ctx.held_runs();
    held.extend(active.values().filter_map(|b| {
        Some(HeldRun {
            run: Some(b.assignment.run?),
            dedupe_key: b.assignment.dedupe_key.clone(),
            ..HeldRun::default()
        })
    }));
    msg(worker_message::Msg::Heartbeat(Heartbeat {
        running_jobs: u32::try_from(running).unwrap_or(u32::MAX),
        load1: loadavg1(),
        resumable_keys: ctx.resumable_keys(),
        max_jobs: u32::try_from(room.capacity).ok(),
        held,
        lost: ctx.lost.lock().unwrap().clone(),
        ..ctx.arbiter.frozen_by()
    }))
}

/// Free slots, plus one lookahead build staged while every slot is
/// busy so a finishing build hands over without a round trip. None
/// with no agent reachable.
async fn declare_capacity(
    active: &HashMap<String, ActiveBuild>,
    ready: &VecDeque<String>,
    env: &LaunchEnv<'_>,
) -> Result<()> {
    let lookahead = ready.is_empty() && active.values().all(|b| b.lease.is_some());
    let assignments = env.assignments.load(Ordering::Relaxed);
    let asked = env.ctx.agents.room().request(lookahead, assignments);
    env.out_tx
        .send(msg(worker_message::Msg::RequestJob(asked)))
        .await?;
    Ok(())
}

/// Act on a staging step: forward a Need, launch, or abort.
async fn advance_staging(
    active: &mut HashMap<String, ActiveBuild>,
    ready: &mut VecDeque<String>,
    id: &str,
    res: Result<(Option<Need>, StagingStatus)>,
    env: &LaunchEnv<'_>,
) -> Result<()> {
    let status = match res {
        Err(e) => {
            abort_active(active, id, env.out_tx, &e).await?;
            return declare_capacity(active, ready, env).await;
        }
        Ok((need, status)) => {
            if let Some(n) = need {
                env.out_tx.send(msg(worker_message::Msg::Need(n))).await?;
            }
            status
        }
    };
    match status {
        StagingStatus::InProgress => {}
        StagingStatus::Ready => {
            let build = active.get_mut(id).unwrap();
            let Some(lease) = build.lease.take().or_else(|| env.ctx.agents.lease()) else {
                ready.push_back(id.to_string());
                return Ok(());
            };
            let build = active.remove(id).unwrap();
            launch_build(env.ctx, build, lease, env.out_tx, env.build_timeout);
            declare_capacity(active, ready, env).await?;
        }
    }
    Ok(())
}

/// Cancel a build. Still staging: tear it down right here. Already
/// executing: flag its dedupe key for the supervising loop. The key
/// is the stable identity, the build_id the hub knows may predate a
/// concurrent resume.
pub(super) async fn handle_cancel(
    c: CancelBuild,
    active: &mut HashMap<String, ActiveBuild>,
    out_tx: &mpsc::Sender<WorkerMessage>,
    ctx: &Arc<WorkerCtx>,
) -> Result<()> {
    tracing::info!(id = c.build_id, "hub cancelled the build");
    if let Some(build) = active.remove(&c.build_id) {
        let run = build.assignment.run;
        build.abort().await;
        fail_build(out_tx, (&c.build_id, run), &err_msg(CANCELLED)).await?;
    } else {
        // Only flag builds that are still running: a key flagged for
        // an already-finished build would never be consumed and would
        // kill the next build sharing that dedupe key. The flag is
        // set while holding the registry lock so a build finishing
        // concurrently in record_finished cannot slip between the
        // check and the insert.
        let mut map = ctx.resumable.lock().unwrap();
        // Running or finished, its result is kept a TTL on: its dispatch
        // wants it no longer. A cancel for an earlier adoption leaves it
        // to the later.
        let latest = |e: &&mut ResumableBuild| e.build_id == c.build_id;
        if let Some(e) = map.get_mut(&c.dedupe_key).filter(latest) {
            e.release();
        }
        // A run already cancelled gets no second flag, which an assignment
        // would void to adopt the run its kill ends (adopt_assignment).
        let open = |e: &&mut ResumableBuild| e.finished.is_none() && !e.cancelled;
        if let Some(e) = map.get_mut(&c.dedupe_key).filter(open) {
            e.cancelled = true;
            ctx.cancelled.lock().unwrap().insert(c.dedupe_key);
            // A build held for its agent fails at once (resume::held).
            e.wake();
        }
        drop(map);
        // A build waiting for an agent looks at its cancel now.
        ctx.agents.wake();
    }
    Ok(())
}

/// Everything needed to launch a staged build.
struct LaunchEnv<'a> {
    ctx: &'a Arc<WorkerCtx>,
    /// The session's Control, which a build's threads get too: a log and
    /// Resumed must come before their result, which only one stream orders.
    out_tx: &'a mpsc::Sender<WorkerMessage>,
    build_timeout: Option<Duration>,
    /// Assignments received this session, declared with the capacity.
    assignments: AtomicU64,
}

/// Hand freed slots to staged builds waiting for one.
fn grant_slots(
    active: &mut HashMap<String, ActiveBuild>,
    ready: &mut VecDeque<String>,
    env: &LaunchEnv<'_>,
) {
    while let Some(id) = ready.front() {
        // cancel may have removed it from active
        if !active.contains_key(id) {
            ready.pop_front();
            continue;
        }
        let Some(lease) = env.ctx.agents.lease() else {
            break;
        };
        let build = active.remove(&ready.pop_front().unwrap()).unwrap();
        launch_build(env.ctx, build, lease, env.out_tx, env.build_timeout);
    }
}

/// Adopt a re-dispatched build or register a fresh one for staging.
async fn handle_assignment(
    a: BuildAssignment,
    active: &mut HashMap<String, ActiveBuild>,
    wake: &mpsc::UnboundedSender<Wake>,
    out_tx: &mpsc::Sender<WorkerMessage>,
    ctx: &Arc<WorkerCtx>,
) -> Result<Option<String>> {
    // A key we already hold means a hub (likely freshly restarted)
    // re-dispatched a build we run or have finished: adopt the new
    // build_id and deliver the result when there is one, instead of
    // building again. Resumed has its room first, so that the result
    // cannot pass it.
    let room = out_tx.reserve().await;
    let room = room.map_err(|_| err_msg("hub connection lost"))?;
    if let Some((adoption, finished)) = ctx.adopt_assignment(&a, out_tx) {
        tracing::info!(id = a.build_id, key = a.dedupe_key, "build resumed");
        // The run it holds, which the assignment's run stands for.
        let run = (ctx.resumable.lock().unwrap().get(&a.dedupe_key)).and_then(|e| e.run);
        room.send(msg(worker_message::Msg::Resumed(Resumed {
            build_id: a.build_id.clone(),
            finished,
            run,
        })));
        let ctx = ctx.clone();
        tokio::task::spawn_blocking(move || try_deliver(&ctx, &a.dedupe_key, Some(adoption)));
        return Ok(None);
    }
    drop(room);
    tracing::info!(id = a.build_id, "build assigned");
    // build ids are never reused; a duplicate is a confused hub
    if let Some(old) = active.remove(&a.build_id) {
        tracing::warn!(id = old.assignment.build_id, "discarding duplicate build");
        old.abort().await;
    }
    let (build_id, run) = (a.build_id.clone(), a.run);
    match validate_assignment(&a).and_then(|()| ActiveBuild::new(a, ctx.clone(), wake.clone())) {
        Ok(mut b) => {
            b.lease = ctx.agents.lease();
            active.insert(build_id.clone(), b);
            Ok(Some(build_id))
        }
        Err(e) => {
            fail_build(out_tx, (&build_id, run), &e).await?;
            Ok(None)
        }
    }
}

/// Register a fully-staged build as resumable and run it on a blocking
/// thread; the result is delivered via the resumable registry, so the
/// build outlives this session.
fn launch_build(
    ctx: &Arc<WorkerCtx>,
    build: ActiveBuild,
    mut lease: Lease,
    out_tx: &mpsc::Sender<WorkerMessage>,
    build_timeout: Option<Duration>,
) {
    let ctx = ctx.clone();
    let out_tx = out_tx.clone();
    let key = build.assignment.dedupe_key.clone();
    let old = ctx.resumable.lock().unwrap().insert(
        key.clone(),
        ResumableBuild {
            build_id: build.assignment.build_id.clone(),
            run: build.assignment.run,
            out_tx: Some(out_tx.clone()),
            awaited: true,
            released: None,
            finished: None,
            adopting: false,
            adopt_call: None,
            delivering: false,
            adoption: 0,
            delivered: false,
            resuming: false,
            dir: build.dir.clone(),
            // execute() streams the log live itself
            log_tail: None,
            cancelled: false,
            waiting_for_agent: false,
            wait: 0,
            worker_name: build.assignment.worker_name.clone(),
        },
    );
    // A finished run it replaces (one killed for a Cancel) is no result:
    // its dir goes. An unfinished one's goes as its kill records it.
    if let Some(old) = old.filter(|o| o.finished.is_some()) {
        tokio::task::spawn_blocking(move || remove_build_dir(&old.dir));
    }
    // A producer's attach, told at Started, waits for its listener.
    if let Some(h) = &ctx.handoffs {
        h.expect(&key, &build.assignment.handoff_token, &build.dir);
    }
    tokio::task::spawn_blocking(move || {
        let fin = execute_to_finished(&build, &mut lease, &out_tx, build_timeout);
        drop((build, lease));
        if let Some(h) = &ctx.handoffs {
            h.forget(&key);
        }
        record_finished(&ctx, &key, fin);
    });
}

/// Tear down a still-staging build and report the error to the hub.
async fn abort_active(
    active: &mut HashMap<String, ActiveBuild>,
    id: &str,
    out_tx: &mpsc::Sender<WorkerMessage>,
    e: &Error,
) -> Result<()> {
    let build = active.remove(id);
    let run = build.as_ref().and_then(|b| b.assignment.run);
    if let Some(build) = build {
        build.abort().await;
    }
    fail_build(out_tx, (id, run), e).await
}

/// Report a per-build failure to the hub without tearing the session down.
async fn fail_build(
    out_tx: &mpsc::Sender<WorkerMessage>,
    (build_id, run): (&str, Option<RunId>),
    err: &Error,
) -> Result<()> {
    let err = chain(err);
    tracing::error!(id = build_id, "build setup failed: {err}");
    out_tx
        .send(msg(worker_message::Msg::Result(BuildResult {
            build_id: build_id.into(),
            exit_code: 1,
            outputs: vec![],
            error: err,
            usage: None,
            run,
            handoff_expired: false,
        })))
        .await?;
    Ok(())
}

#[cfg(test)]
mod assignment_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sockpath;
    use crate::worker::agents::tests::{spawn_test_agent, start_on_thread, until_waiting, within};
    use crate::worker::resume::sweep_orphaned_agent_builds;

    /// The hub cancels a build whose start waits for an agent: the cancel
    /// wakes the start, which fails as cancelled.
    #[tokio::test]
    async fn a_cancel_wakes_a_start_waiting_for_an_agent() -> Result<()> {
        let dir = tempfile::tempdir()?;
        spawn_test_agent(dir.path())?;
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![dir.path().join("down.sock")])?;
        let id = "00000000000000000000000000000007";
        let key = "k".to_string();
        ResumableBuild::insert(&ctx, key.clone(), id.into(), dir.path().join("b"), None);
        let looked = ctx.clone();
        let look = move || looked.cancelled.lock().unwrap().remove("k");
        let (started, looks) = start_on_thread(ctx.agents.lease().unwrap(), dir.path(), id, look);
        until_waiting(&looks);
        let (out_tx, _out_rx) = mpsc::channel(1);
        let cancel = CancelBuild {
            build_id: id.into(),
            dedupe_key: key,
        };
        handle_cancel(cancel, &mut HashMap::new(), &out_tx, &ctx).await?;
        let (_lease, started) = within(&started);
        let cancelled = started.err().map(|e| chain(&e));
        assert_eq!(cancelled.as_deref(), Some("build cancelled"));
        Ok(())
    }

    /// An agent that does not answer is not offered to the hub, and
    /// with none reachable not even a lookahead build is.
    #[tokio::test]
    async fn capacity_counts_only_reachable_agents() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let stale = dir.path().join("1.sock");
        drop(sockpath::bind(&stale)?);
        let ctx = WorkerCtx::for_test(dir.path(), 4, vec![stale])?;
        sweep_orphaned_agent_builds(&ctx, ctx.agents.idle_sockets());
        let (out_tx, mut out_rx) = mpsc::channel(1);
        let env = LaunchEnv {
            ctx: &ctx,
            out_tx: &out_tx,
            build_timeout: None,
            assignments: AtomicU64::default(),
        };
        declare_capacity(&HashMap::new(), &VecDeque::new(), &env).await?;
        let Some(worker_message::Msg::RequestJob(r)) = out_rx.recv().await.unwrap().msg else {
            panic!("expected RequestJob");
        };
        assert_eq!(r.capacity, 0);
        Ok(())
    }
}

#[cfg(test)]
mod report_tests;
#[cfg(test)]
mod wait_tests;
