//! A worker's session at the hub: its Control and Session streams, the
//! loop that demuxes what it sends, and the loop that dispatches to it.

use std::collections::HashSet;
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::TcpConnectInfo;
use tonic::{Request, Response, Status, Streaming};

use super::link::{Half, beat, route_bulk};
use super::metrics::Metrics;
use super::placement::{Expected, Room, Used, hand_over, log_dispatch, placed, share, wake_all};
use super::record::{Dispatched, Of};
use super::relay::{self, WorkerSession};
use super::state::{HubState, Job, WorkerCaps};
use super::{
    Admission, CapsGuard, PeerAuth, Router, WORKER_SILENCE_TIMEOUT, WorkerSvc, losses,
    supervise_job,
};
use crate::chunkio;
use crate::errors::{Result, chain};
use crate::proto::worker_hub_server::WorkerHub;
use crate::proto::{
    HubMessage, Register, WorkerMessage, attach_event, hub_message, worker_message,
};
use crate::tailscale;

/// Demux worker messages to their builds and enforce the session-wide
/// silence deadline; closes every build channel on the way out.
/// A build that takes no message for that long ends the session too.
pub(super) async fn route_loop(
    mut in_rx: mpsc::Receiver<WorkerMessage>,
    router: Router,
    admission: Arc<Mutex<Admission>>,
    state: Arc<HubState>,
    worker: u64,
    name: String,
    out_tx: mpsc::Sender<Result<HubMessage, Status>>,
) {
    // At each listing of the builds the worker holds (its registration,
    // then each heartbeat) a run no build has wanted for over the grace is
    // told to stop. Never waits for room: a Cancel that finds none is
    // tried at the next listing.
    let cancel_strays = |at| {
        state.strays(worker, &name, at, |c| {
            let cancel = hub_message::Msg::Cancel(c);
            let cancel = Ok(HubMessage { msg: Some(cancel) });
            out_tx.try_send(cancel).is_ok()
        });
    };
    cancel_strays((true, state.queued_keys().await));
    loop {
        let m = match tokio::time::timeout(WORKER_SILENCE_TIMEOUT, in_rx.recv()).await {
            Err(_) => {
                tracing::warn!(
                    "worker sent nothing for {}s; assuming it is dead",
                    WORKER_SILENCE_TIMEOUT.as_secs()
                );
                break;
            }
            Ok(None) => break,
            Ok(Some(WorkerMessage { msg: Some(m) })) => m,
            Ok(Some(WorkerMessage { msg: None })) => continue,
        };
        state
            .metrics
            .count_msg(relay::msg_name(&m), m.encoded_len());
        if let worker_message::Msg::RequestJob(r) = &m {
            let free = {
                let mut a = admission.lock().unwrap();
                a.declare(r);
                a.free
            };
            // Several per build: debug.
            tracing::debug!(
                session = worker,
                capacity = r.capacity,
                assignments = r.assignments,
                free,
                "capacity declared"
            );
            state.notify.notify_waiters();
            wake_all(&state.rooms);
            continue;
        }
        if let worker_message::Msg::Heartbeat(h) = &m {
            let keys: HashSet<String> = h.resumable_keys.iter().cloned().collect();
            state.beat(worker, keys.clone());
            state.held.lock().unwrap().insert(worker, keys);
            state.shadow.lost(&h.lost);
            let changed = h.max_jobs.is_some_and(|jobs| {
                let mut caps = state.worker_caps.lock().unwrap();
                caps.get_mut(&worker)
                    .is_some_and(|c| mem::replace(&mut c.max_jobs, jobs) != jobs)
            });
            if changed {
                state.regen_nix_config();
            }
            let mut frozen_by = state.frozen_by.lock().unwrap();
            match h.leader_key.clone() {
                Some(leader) => frozen_by.insert(worker, (leader, h.frozen_keys.clone())),
                None => frozen_by.remove(&worker),
            };
        }
        if matches!(m, worker_message::Msg::Heartbeat(_)) {
            cancel_strays((false, state.queued_keys().await));
        }
        if !router.route(m).await {
            break;
        }
    }
    router.close_all();
}

#[tonic::async_trait]
impl WorkerHub for WorkerSvc {
    type ControlStream = ReceiverStream<Result<HubMessage, Status>>;
    type SessionStream = ReceiverStream<Result<HubMessage, Status>>;

    async fn control(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::ControlStream>, Status> {
        let remote = request
            .extensions()
            .get::<TcpConnectInfo>()
            .and_then(|i| i.remote_addr);
        let mut inbound = request.into_inner();
        let Some(WorkerMessage {
            msg: Some(worker_message::Msg::Register(mut register)),
        }) = inbound.message().await?
        else {
            return Err(Status::invalid_argument("first message must be Register"));
        };
        if let PeerAuth::Tailscale {
            socket,
            allowed_tags,
        } = self.auth.as_ref()
        {
            let Some(addr) = remote else {
                return Err(Status::unauthenticated("no peer address"));
            };
            let who = tailscale::whois(socket, addr).await.map_err(|e| {
                tracing::warn!(%addr, "tailscale whois failed: {}", chain(&e));
                Status::unauthenticated("peer is not on the tailnet")
            })?;
            if !allowed_tags.is_empty() && !who.tags.iter().any(|t| allowed_tags.contains(t)) {
                tracing::warn!(
                    node = who.node_name,
                    tags = ?who.tags,
                    "rejecting worker without an allowed tailscale tag"
                );
                return Err(Status::permission_denied(
                    "tailscale node tag not in tailscale-allowed-tags",
                ));
            }
            // The tailnet-asserted name is authoritative; the worker's
            // self-reported one would let any tailnet peer impersonate
            // another in logs and metrics.
            register.worker_name = who.node_name;
        }
        if register.session.is_empty() {
            return Err(Status::invalid_argument("Register names no session"));
        }
        tracing::info!(
            worker = register.worker_name,
            caps = ?register.caps,
            cores = register.cores,
            build_memory = register.build_memory,
            "worker registered"
        );

        let (out_tx, out_rx) = mpsc::channel::<Result<HubMessage, Status>>(64);
        let streams = self.pending.control(&register, inbound, out_tx);
        let state = self.state.clone();
        tokio::spawn(async move {
            if let Some((ctl, bulk)) = streams.await {
                worker_loop(state, register, ctl, bulk).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(out_rx)))
    }

    async fn session(
        &self,
        request: Request<Streaming<WorkerMessage>>,
    ) -> Result<Response<Self::SessionStream>, Status> {
        self.pending.session(request).await
    }
}

/// The capabilities a worker registered, connected now.
fn caps_of(register: &Register) -> WorkerCaps {
    WorkerCaps {
        name: register.worker_name.clone(),
        connected_at: Instant::now(),
        systems: register
            .caps
            .iter()
            .map(|c| (c.system.clone(), c.features.iter().cloned().collect()))
            .collect(),
        max_jobs: register.max_jobs,
    }
}

/// Note what worker session `worker_id` registered for later dispatches:
/// its build time limit and the builds it holds.
fn enrol(state: &HubState, worker_id: u64, register: &Register) {
    let limit = register.build_timeout_secs.map(Duration::from_secs);
    state
        .build_timeouts
        .lock()
        .unwrap()
        .insert(worker_id, limit);
    state
        .held
        .lock()
        .unwrap()
        .insert(worker_id, register.resumable_keys.iter().cloned().collect());
}

/// Log and record `job`'s dispatch to worker session `worker` (its id and
/// name): where it was placed by `expected`, its `owners`' share, and the
/// session's admission as it was counted (`resumed` when the worker held
/// the build already).
fn record_dispatch(
    state: &HubState,
    job: &Job,
    (worker_id, worker): (u64, &str),
    (resumed, admitted): (bool, Admission),
    owners: &[Option<Arc<str>>],
    expected: &Expected,
) {
    // The worker's size is the one it registered; the cores worker_loop
    // keeps stay the ones this build's quiet is judged by.
    let (idle_elsewhere, load, memory, size) = placed(&state.rooms, worker_id, job, expected);
    let dispatched = Dispatched {
        resumed,
        capacity: admitted.capacity,
        assignments: admitted.assignments,
        free: admitted.free,
        sent: admitted.sent,
        expected: *expected,
        idle_elsewhere,
        load,
        memory,
        cores: size,
    };
    let share = share(&state.rooms, owners);
    log_dispatch(job, worker, &dispatched, &state.used, share);
    state
        .record
        .dispatch(&job.req, &Of::new(job), worker, &dispatched);
}

/// A worker session: its Control, and its Session.
pub(super) async fn worker_loop(state: Arc<HubState>, register: Register, ctl: Half, bulk: Half) {
    let ((out_tx, in_rx), (bulk_tx, bulk_rx)) = (ctl, bulk);
    tokio::spawn(beat(out_tx.downgrade()));
    tokio::spawn(beat(bulk_tx.downgrade()));
    // The Session handler took the Register off the stream; route_loop
    // counts only what follows it.
    let first = worker_message::Msg::Register(register.clone());
    state.metrics.count_msg("Register", first.encoded_len());
    let caps = caps_of(&register);
    let admission = Arc::new(Mutex::new(Admission::default()));
    let router = Router::default();
    let (cores, memory) = (register.cores, register.build_memory);
    let room = Room::new(admission.clone(), caps.clone(), &router, cores, memory);
    let caps_guard = CapsGuard::new(state.clone(), caps.clone(), room);
    // Builds this worker still holds from before a hub restart; jobs
    // with these keys go to it regardless of capacity (their slots are
    // already occupied by them).
    let worker_id = caps_guard.id;
    enrol(&state, worker_id, &register);
    state.shadow.register(&register);
    let mut route = tokio::spawn(route_loop(
        in_rx,
        router.clone(),
        admission.clone(),
        state.clone(),
        worker_id,
        register.worker_name.clone(),
        out_tx.clone(),
    ));
    let mut bulk = tokio::spawn(route_bulk(bulk_rx, router.clone(), bulk_tx.clone()));
    let mut sess = WorkerSession::of(worker_id, admission.clone(), chunkio::Bulk(bulk_tx));
    sess.worker.clone_from(&register.worker_name);
    let sess = Arc::new(sess);

    'outer: loop {
        // With the build: whether the worker holds it already, the
        // session's admission as this build was counted, and the cores
        // its quiet is judged by (none for a build the worker held).
        let (job, resumed, admitted, cores) = loop {
            if out_tx.is_closed() || route.is_finished() || bulk.is_finished() {
                break 'outer;
            }
            let name = &register.worker_name;
            // resumed builds already occupy their slot on the worker
            if let Some(job) = state.take_job_by_key(&caps, worker_id).await {
                let Some(job) = losses::settle(&state, job, name, true).await else {
                    continue;
                };
                let mut a = admission.lock().unwrap();
                a.sent += 1;
                break (job, true, *a, None);
            }
            let free = admission.lock().unwrap().free;
            if free > 0
                && let Some(job) = state.take_job(&caps, worker_id).await
            {
                let Some(job) = losses::settle(&state, job, name, false).await else {
                    // Given up at its take: its key's hold ends with it.
                    router.taking.lock().unwrap().take();
                    continue;
                };
                let mut a = admission.lock().unwrap();
                a.free = a.free.saturating_sub(1);
                a.sent += 1;
                break (job, false, *a, Some(caps_guard.room.cores));
            }
            // notify_waiters() wakes only current waiters; the timeout
            // closes the race between checking the queue and awaiting.
            tokio::select! {
                () = state.notify.notified() => {}
                () = caps_guard.room.wake.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
                _ = &mut route => break 'outer,
                _ = &mut bulk => break 'outer,
            }
        };
        let expected = state.used.expected_of(&job.req, job.sources.as_deref());
        let k = Used::key(&job.req);
        // Read before this build is routed: its own hold is not in it.
        let owners = job.replay.owners().await;
        let worker = (worker_id, register.worker_name.as_str());
        let how = (resumed, admitted);
        record_dispatch(&state, &job, worker, how, &owners, &expected);
        // Tell the attach client where its build runs.
        let told = attach_event::Event::Dispatched(register.worker_name.clone());
        let told = job.replay.publish(told);
        hand_over(&state.rooms, &caps_guard.room, told).await;
        state
            .metrics
            .observe_queue(&job.req.system, job.queued_at.elapsed());
        state.ran(&register.worker_name, &job);
        let taken = (expected.milli, expected.bytes);
        let in_rx = router.register(&job.id, taken, cores, expected.secs, k, owners);
        wake_all(&state.rooms);
        let resident = state.resident(worker_id, &job);
        let supervise = supervise_job(
            state.clone(),
            job,
            router.clone(),
            out_tx.clone(),
            in_rx,
            (sess.clone(), admission.clone()),
            (worker_id, register.worker_name.clone(), resumed),
        );
        spawn_supervised(supervise, resident);
    }
    let worker = register.worker_name.as_str();
    disconnect(&state, (&route, &bulk), &router, caps_guard, worker).await;
}

/// Run a build's supervision, keeping `resident` until it ends.
fn spawn_supervised<R: Send + 'static>(
    supervise: impl Future<Output = ()> + Send + 'static,
    resident: R,
) {
    tokio::spawn(async move {
        supervise.await;
        drop(resident);
    });
}

/// A worker session's end. Builds in flight fail through their closed
/// router channels when they read them, or while their assignment waits
/// to be sent.
async fn disconnect<A, B>(
    state: &Arc<HubState>,
    (route, bulk): (&JoinHandle<A>, &JoinHandle<B>),
    router: &Router,
    caps_guard: CapsGuard,
    worker: &str,
) {
    route.abort();
    bulk.abort();
    router.close_all();
    drop(caps_guard);
    state.fail_unservable().await;
    Metrics::inc(&state.metrics.disconnected);
    tracing::info!(worker, "worker disconnected");
}
