//! `tribuchet hub`: scheduler and NAR relay, colocated with nix-daemon.
//!
//! - accepts build submissions from `attach` over a unix socket (gRPC/UDS)
//! - dedupes in-flight builds by scratch-output set; later identical
//!   submissions replay buffered events and then follow live
//! - queues per system type; submitters block until a worker is free
//! - serves the WorkerHub gRPC service over mTLS; workers dial in
//! - reads input store paths directly from local disk
//! - verifies output chunks against their manifest while relaying

#[cfg(test)]
mod bulk_tests;

use std::collections::{HashMap, HashSet};
use std::mem;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::server::TcpConnectInfo;
use tonic::{Request, Response, Status, Streaming};

use crate::chunkio;
use crate::proto::worker_hub_server::WorkerHub;
use crate::tailscale;

use crate::proto::{
    CancelBuild, HubMessage, Register, RequestJob, WorkerMessage, attach_event, hub_message,
    worker_message,
};

#[cfg(test)]
mod abandon_tests;
mod chunkcache;
#[cfg(test)]
mod clientless_tests;
#[cfg(test)]
mod departure;
mod link;
#[cfg(test)]
mod loss_tests;
mod losses;
mod lost;
#[cfg(test)]
mod lost_tests;
mod metrics;
mod naming;
mod placement;
mod producer;
mod record;
mod relay;
#[cfg(test)]
mod result_gone;
mod runs;
#[cfg(test)]
mod route_wait_tests;
mod semantics;
#[cfg(test)]
mod send_wait_tests;
mod serve;
#[cfg(test)]
mod session_end_tests;
mod shadow;
mod sources;
mod state;
#[cfg(test)]
mod stray_tests;
mod strays;
mod submit;
#[cfg(test)]
pub(crate) mod testlog;
pub use serve::run;
mod admin;
pub use admin::decommission;
mod known;
#[cfg(test)]
mod build_timeout_tests;

use crate::errors::{Error, Result, chain};
use crate::proto::DECLINE_EXIT_CODE;
use link::{Half, Pending, beat, route_bulk};
use losses::Dispatch;
use metrics::Metrics;
use placement::{Room, Used, hand_over, log_dispatch, placed, quiet, share, wake_all};
use record::{Dispatched, Of};
use relay::{Inbox, WorkerSession, run_job, send};
use state::{HubState, Job, WorkerCaps};

/// No worker message for this long tears the session down and fails
/// its builds: heartbeats flow every 30s, so silence means a dead
/// worker that would otherwise pin its builds (and dedupe keys) forever.
/// A build that waits for room to send that worker something other
/// than its assignment, in a send not raced with its channel's read,
/// is still pinned until the worker makes room or the connection ends.
pub(crate) const WORKER_SILENCE_TIMEOUT: Duration = chunkio::SILENCE_TIMEOUT;
/// Losses of a started run (hub/losses.rs) that a build survives; a
/// session that died before the job's assignment was sent is not one.
const MAX_JOB_ATTEMPTS: u32 = 3;
/// A loss in transport (hub/losses.rs) says nothing about the build:
/// such losses are counted apart, to this cap.
const MAX_TRANSPORT_LOSSES: u32 = 12;

/// `testlog` for a test outside `hub`: the first line containing
/// `needle` that `f` logs on this thread.
#[cfg(test)]
pub(crate) fn logged(needle: &str, f: impl FnOnce()) -> String {
    testlog::capture();
    f();
    testlog::line(needle)
}

/// In tailscale mode the hub asks tailscaled who the peer is on every
/// session and uses that as the worker name; mTLS mode trusts the
/// transport layer (only certs signed by our CA can connect) and the
/// self-reported name.
enum PeerAuth {
    Mtls,
    Tailscale {
        socket: PathBuf,
        allowed_tags: Vec<String>,
    },
}

struct WorkerSvc {
    state: Arc<HubState>,
    auth: Arc<PeerAuth>,
    pending: Pending,
}

/// Registers the worker's capabilities while alive; removes them on
/// drop so admission control tracks actual capacity.
struct CapsGuard {
    state: Arc<HubState>,
    id: u64,
    caps: WorkerCaps,
    room: Arc<Room>,
}

impl CapsGuard {
    /// A session registered with nothing declared, for tests written
    /// before #224/#230 gave `new` its room (union-trial shape fix).
    #[cfg(test)]
    fn bare(state: Arc<HubState>, caps: WorkerCaps) -> Self {
        let room = Room::new(Arc::default(), caps.clone(), &Router::default(), None, None);
        Self::new(state, caps, room)
    }

    fn new(state: Arc<HubState>, caps: WorkerCaps, room: Room) -> Self {
        let id = state.next_worker_id.fetch_add(1, Ordering::Relaxed);
        // Known before it is connected, under the known set's lock.
        let connect = || _ = state.worker_caps.lock().unwrap().insert(id, caps.clone());
        state.known.join(&caps, connect);
        let room = Arc::new(room);
        state.rooms.lock().unwrap().insert(id, room.clone());
        // Wake submissions waiting for a capable worker to appear.
        state.caps_changed.notify_waiters();
        state.regen_nix_config();
        Self {
            state,
            id,
            caps,
            room,
        }
    }
}

impl Drop for CapsGuard {
    fn drop(&mut self) {
        // Remember the platform so a build for it briefly waits for the
        // worker to reconnect instead of declining immediately. First:
        // once the worker is out of the connected set, only this record
        // keeps another task from finding its platform unservable.
        self.state.record_departed(self.caps.clone());
        self.state.worker_caps.lock().unwrap().remove(&self.id);
        self.state.rooms.lock().unwrap().remove(&self.id);
        wake_all(&self.state.rooms);
        self.state.held.lock().unwrap().remove(&self.id);
        self.state.frozen_by.lock().unwrap().remove(&self.id);
        self.state.listed.lock().unwrap().remove(&self.id);
        self.state.build_timeouts.lock().unwrap().remove(&self.id);
        self.state.residence.lock().unwrap().close(self.id);
        self.state.regen_nix_config();
    }
}

/// What a build's Inbox is fed by: control, never waited on, and output
/// chunks, bounded so that a build slow to take them slows its worker.
type Inlet = (
    mpsc::UnboundedSender<worker_message::Msg>,
    mpsc::Sender<worker_message::Msg>,
);

/// Routes a worker session's messages to per-build inboxes so multiple
/// jobs share one session. Dropping the senders closes the job's inbox,
/// which it observes as the worker going away.
#[derive(Default, Clone)]
struct Router {
    builds: Arc<Mutex<HashMap<String, Routed>>>,
    /// The key of the build its session took and does not route yet.
    taking: Arc<Mutex<Option<String>>>,
    closed: Arc<AtomicBool>,
}

/// A build a session routes: its channel, and the milli-cores and
/// the bytes it was taken to use when the session took it, and when
/// it is expected to end (its dispatch and expected seconds), the key
/// it is known by (Used::key), and the clients it holds them for, those
/// waiting for it then (placement::share).
struct Routed {
    inlet: Inlet,
    weight: u64,
    bytes: u64,
    /// It was not resumed, and the session's other builds then
    /// weighed little on the worker: its run teaches the worker's speed.
    quiet: bool,
    ends: Option<Instant>,
    key: Option<String>,
    owners: Vec<Option<Arc<str>>>,
}

impl Router {
    /// Route a build taken to use `weight` and `bytes`, expected to run
    /// `secs` from now, known by `key`, held for `owners`: the session's
    /// take of it ends. `cores`: the worker's, unless it held the build
    /// before.
    fn register(
        &self,
        build_id: &str,
        (weight, bytes): (u64, u64),
        cores: Option<u32>,
        secs: Option<f64>,
        key: Option<String>,
        owners: Vec<Option<Arc<str>>>,
    ) -> Inbox {
        let (ctl_tx, ctl) = mpsc::unbounded_channel();
        let (bulk_tx, bulk) = mpsc::channel(64);
        let inlet = (ctl_tx, bulk_tx);
        let ends = secs.map(|s| Instant::now() + Duration::from_secs_f64(s));
        let mut builds = self.builds.lock().unwrap();
        let load: u64 = builds.values().map(|b| b.weight).sum();
        let quiet = quiet(load, cores);
        let routed = Routed {
            inlet,
            weight,
            bytes,
            quiet,
            ends,
            key,
            owners,
        };
        builds.insert(build_id.to_string(), routed);
        self.taking.lock().unwrap().take();
        Inbox { ctl, bulk }
    }

    /// Hand `m` to its build: an output chunk once the build has room.
    /// False when the build took no chunk for WORKER_SILENCE_TIMEOUT:
    /// the session ends, as for a silent worker.
    async fn route(&self, m: worker_message::Msg) -> bool {
        let Some(id) = msg_build_id(&m).map(str::to_string) else {
            return true;
        };
        // clone outside the lock: a send must not block other routing
        let inlet = self.builds.lock().unwrap().get(&id).map(|b| b.inlet.clone());
        // send error = job already ended; drop the message
        match inlet {
            Some((_, bulk)) if matches!(m, worker_message::Msg::Chunk(_)) => {
                let sent = tokio::time::timeout(WORKER_SILENCE_TIMEOUT, bulk.send(m)).await;
                if sent.is_err() {
                    tracing::warn!(
                        id,
                        "build took no worker message for {}s; ending the session",
                        WORKER_SILENCE_TIMEOUT.as_secs()
                    );
                    return false;
                }
            }
            Some((ctl, _)) => drop(ctl.send(m)),
            None => tracing::warn!(id, "dropping worker message for unknown build"),
        }
        true
    }

    fn runs_quiet(&self, build_id: &str) -> bool {
        let builds = self.builds.lock().unwrap();
        builds.get(build_id).is_some_and(|b| b.quiet)
    }

    fn unregister(&self, build_id: &str) {
        self.builds.lock().unwrap().remove(build_id);
    }

    fn close_all(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.builds.lock().unwrap().clear();
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
}

/// What the hub may still send one worker session. The worker alone
/// decides its capacity; the hub only takes off the assignments it sent
/// that a declaration had not counted yet.
#[derive(Default, Clone, Copy)]
struct Admission {
    /// The worker's last declaration as it was sent, for the log and
    /// the record.
    capacity: u32,
    assignments: Option<u64>,
    /// Left of the worker's last declaration.
    free: u32,
    /// Builds handed to this session, each sent as one assignment.
    sent: u64,
    /// The one build `free` held beyond the worker's free slots at its
    /// last declaration. A worker that does not tell them has none.
    lookahead: Option<u32>,
}

impl Admission {
    /// A declaration replaces the count, less what it had not seen.
    /// A worker predating `assignments` sends none and its value
    /// stands as is, as before.
    fn declare(&mut self, r: &RequestJob) {
        self.capacity = r.capacity;
        self.assignments = r.assignments;
        let unseen = r
            .assignments
            .map_or(0, |seen| self.sent.saturating_sub(seen));
        self.free = r
            .capacity
            .saturating_sub(u32::try_from(unseen).unwrap_or(u32::MAX));
        self.lookahead = r.free_slots.map(|free| r.capacity.saturating_sub(free));
    }

    /// Build slots with no build in them or on its way to them.
    fn idle(&self) -> Option<u32> {
        self.lookahead.map(|ahead| self.free.saturating_sub(ahead))
    }
}

fn msg_build_id(msg: &worker_message::Msg) -> Option<&str> {
    match msg {
        worker_message::Msg::Log(l) => Some(&l.build_id),
        worker_message::Msg::Result(r) => Some(&r.build_id),
        worker_message::Msg::Chunk(c) => Some(&c.build_id),
        worker_message::Msg::Resumed(r) => Some(&r.build_id),
        worker_message::Msg::Need(n) => Some(&n.build_id),
        worker_message::Msg::Started(s) => Some(&s.build_id),
        worker_message::Msg::ResultGone(g) => Some(&g.build_id),
        worker_message::Msg::Register(_)
        | worker_message::Msg::Heartbeat(_)
        | worker_message::Msg::RequestJob(_) => None,
    }
}

/// Demux worker messages to their builds and enforce the session-wide
/// silence deadline; closes every build channel on the way out.
/// A build that takes no message for that long ends the session too.
async fn route_loop(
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

/// A worker session: its Control, and its Session.
async fn worker_loop(state: Arc<HubState>, register: Register, ctl: Half, bulk: Half) {
    let ((out_tx, in_rx), (bulk_tx, bulk_rx)) = (ctl, bulk);
    tokio::spawn(beat(out_tx.downgrade()));
    tokio::spawn(beat(bulk_tx.downgrade()));
    // The Session handler took the Register off the stream; route_loop
    // counts only what follows it.
    let first = worker_message::Msg::Register(register.clone());
    state.metrics.count_msg("Register", first.encoded_len());
    let caps = WorkerCaps {
        name: register.worker_name.clone(),
        connected_at: Instant::now(),
        systems: register
            .caps
            .iter()
            .map(|c| (c.system.clone(), c.features.iter().cloned().collect()))
            .collect(),
        max_jobs: register.max_jobs,
    };
    let admission = Arc::new(Mutex::new(Admission::default()));
    let router = Router::default();
    let (cores, memory) = (register.cores, register.build_memory);
    let room = Room::new(admission.clone(), caps.clone(), &router, cores, memory);
    let caps_guard = CapsGuard::new(state.clone(), caps.clone(), room);
    // Builds this worker still holds from before a hub restart; jobs
    // with these keys go to it regardless of capacity (their slots are
    // already occupied by them).
    let worker_id = caps_guard.id;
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
        let (expected, k) = (state.used.expected(&job.req), Used::key(&job.req));
        // Read before this build is routed: its own hold is not in it.
        let owners = job.replay.owners().await;
        // The worker's size is the one it registered; `cores` stays the
        // one this build's quiet is judged by.
        let (idle_elsewhere, load, memory, size) =
            placed(&state.rooms, worker_id, &job, &expected);
        // The session's admission as this build was counted, as logged.
        let dispatched = Dispatched {
            resumed,
            capacity: admitted.capacity,
            assignments: admitted.assignments,
            free: admitted.free,
            sent: admitted.sent,
            expected,
            idle_elsewhere,
            load,
            memory,
            cores: size,
        };
        let (of, worker) = (Of::new(&job), &register.worker_name);
        let share = share(&state.rooms, &owners);
        log_dispatch(&job, worker, &dispatched, &state.used, share);
        state.record.dispatch(&job.req, &of, worker, &dispatched);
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
            sess.clone(),
            (worker_id, register.worker_name.clone(), resumed),
            admission.clone(),
        );
        tokio::spawn(async move {
            supervise.await;
            drop(resident);
        });
    }
    // Builds in flight fail through their closed router channels when
    // they read them, or while their assignment waits to be sent.
    route.abort();
    bulk.abort();
    router.close_all();
    drop(caps_guard);
    state.fail_unservable().await;
    Metrics::inc(&state.metrics.disconnected);
    tracing::info!(worker = register.worker_name, "worker disconnected");
}

/// Count a lost dispatch of `job`, in `transport` or against the attempt
/// cap; past that count's cap, why the build is given up.
fn count(job: &mut Job, transport: bool) -> Result<(), String> {
    let (n, cap, how) = if transport {
        (
            &mut job.transport_losses,
            MAX_TRANSPORT_LOSSES,
            "in transport",
        )
    } else {
        (&mut job.attempts, MAX_JOB_ATTEMPTS, "without a resume")
    };
    *n += 1;
    if *n <= cap {
        return Ok(());
    }
    Err(format!("build lost {n} times {how}"))
}

/// Give up a build lost too often (`lost`), or one the hub cannot carry:
/// neither is the build's own outcome, so each client whose own Nix
/// builds it (canLocal) gets it back. One with network is not declined,
/// which would build it in the client host's network: it fails with
/// `why`. The other clients of a build first lost past a cap wait on, the
/// build kept for them (Some) to run again; at its next loss past a cap,
/// or when the hub cannot carry it, they fail with `why`.
async fn give_up(state: &HubState, job: Job, why: String, lost: bool) -> Option<Job> {
    cannot(state, job, (lost, true), why).await
}

/// `give_up`, declining no client unless `local`.
async fn cannot(
    state: &HubState,
    job: Job,
    (lost, local): (bool, bool),
    why: String,
) -> Option<Job> {
    // The answer is decided at one instant: a client that comes after
    // starts a build of its own (Replay::decide). The shadow hears it then.
    let point = if lost { "loss cap" } else { "hub cannot" };
    let decided = |declined: &[semantics::Client], waiting| {
        state.shadow.deferred(point, &job, declined);
        // A lost run is no outcome: only the hub's own verdict refuses (L12).
        if !lost {
            state.shadow.cannot(&job, point, waiting);
        }
    };
    if job.req.fixed_output || !local {
        job.replay.decide(Vec::new(), false, false, decided).await;
    } else {
        let keep = lost && first_past_a_cap(&job);
        let waiting = decline(state, &job, &why, keep, decided).await;
        if waiting > 0 && keep {
            tracing::warn!(id = job.id, waiting, "{why}; its other clients wait on");
            return Some(job);
        }
        if waiting == 0 {
            state.finish(&job).await;
            return None;
        }
    }
    tracing::warn!(id = job.id, "build failed: {why}");
    Metrics::inc(&state.metrics.failed);
    job.replay.publish(attach_event::Event::Error(why)).await;
    state.finish(&job).await;
    None
}

/// The loss just counted took `job` past a cap for the first time: one
/// count is one over its cap and the other within its own. A build kept
/// for its other clients runs again with both counts, so its next loss
/// past a cap fails it.
fn first_past_a_cap(job: &Job) -> bool {
    let attempts = job.attempts.saturating_sub(MAX_JOB_ATTEMPTS);
    let transport = job.transport_losses.saturating_sub(MAX_TRANSPORT_LOSSES);
    attempts + transport == 1
}

/// Hand a build back for `why` to each client whose own Nix builds it,
/// as one no worker serves is: a lost run, or the hub's own failure, is
/// no outcome of the build. Their output transfers are dropped first.
/// How many other clients still wait; they are kept if `keep`. `decided`
/// hears who was declined, and how many wait (Replay::decide).
async fn decline(
    state: &HubState,
    job: &Job,
    why: &str,
    keep: bool,
    decided: impl FnOnce(&[semantics::Client], usize),
) -> usize {
    let restarts = job.req.outputs.values();
    let mut events: Vec<_> = (restarts.cloned())
        .map(attach_event::Event::OutputRestart)
        .collect();
    let log = format!("tribuchet: {why}; declining it\n");
    events.push(attach_event::Event::Log(log.into_bytes()));
    events.push(attach_event::Event::ExitCode(DECLINE_EXIT_CODE));
    let (declined, waiting) = job.replay.decide(events, true, keep, decided).await;
    // Counted as before when no other client waits, a decline of no one.
    if declined > 0 || waiting == 0 {
        tracing::warn!(id = job.id, declined, "build declined: {why}");
        Metrics::inc(&state.metrics.declined);
    }
    waiting
}

/// Run one dispatched job and settle it: finish, requeue, decline or fail.
/// `worker` is the session's id, its worker name, and whether it took the
/// job back by key.
async fn supervise_job(
    state: Arc<HubState>,
    mut job: Job,
    router: Router,
    out_tx: mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: Inbox,
    sess: Arc<WorkerSession>,
    worker: (u64, String, bool),
    admission: Arc<Mutex<Admission>>,
) {
    let running = state.metrics.running(&job.req.system);
    let listed = state.list_dispatch(&job, worker.0, worker.2);
    let mut dispatch = Dispatch::default();
    let bulk = sess.bulk.0.clone();
    let quiet = router.runs_quiet(&job.id);
    let to = (&out_tx, worker.1.as_str(), worker.0);
    let res = run_job(&state, &job, to, in_rx, sess, quiet, &mut dispatch).await;
    // Before a requeue lists the build again elsewhere.
    drop(listed);
    router.unregister(&job.id);
    let dispatched = dispatch.sent;
    if !dispatched {
        // The worker will never count an assignment that was not sent.
        let mut a = admission.lock().unwrap();
        a.sent = a.sent.saturating_sub(1);
    }
    // run_job counts the build verdict. Only session/hub-side errors
    // reach the branches below.
    let err = match res {
        Ok(usage) => {
            state.finish(&job).await;
            drop(running);
            // Settled first: the lookup waits on the daemon with no bound.
            if let Some(u) = usage {
                sources::learn(&state, &job.req, &u, &worker.1).await;
            }
            return;
        }
        Err(err) => err,
    };
    // No finished result under the build's id: its run had an outcome,
    // which the farm lost, as a dead session would. A worker that no
    // longer lists a build it resumed lost it as much as one whose
    // session died, though the session lives on; so did one whose
    // producer's listener reached no attach.
    let gone = matches!(err, Error::ResultGone | Error::Unlisted | Error::HandoffExpired);
    let silent = matches!(err, Error::Silent);
    if matches!(err, Error::Relayed) {
        // A fresh run of a relayed producer: stopped before it staged.
        let _ = cancel(&out_tx, &job).await;
        let _ = producer::lost_relayed(&state, job, "staged afresh").await;
        return;
    }
    let err = chain(&err);
    // Neither a dead session nor a lost result (a transport loss) is a
    // build verdict: requeue so this worker (by dedupe key) or another
    // one picks it up, until a count's cap gives it up. A live session's
    // error is the hub's own: one before the send, the hub failing to
    // prepare the assignment (an input it lacks, or its daemon refused),
    // is never the worker's loss, and gives the build up at once. Either
    // half of the session failing is its death, as is a worker that takes
    // nothing sent to it.
    let dead = silent || router.is_closed() || out_tx.is_closed() || bulk.is_closed();
    if dead && !dispatched {
        // The worker never got the assignment: no loss to count, and any
        // loss pending from before is still pending.
        tracing::warn!(id = job.id, "dispatch lost, requeueing build: {err}");
        Metrics::inc(&state.metrics.requeued);
        state.requeue(job).await;
        return;
    }
    if gone || dead {
        // What the dispatch said settles how its loss counts (losses.rs).
        let worker = (worker.0, worker.1);
        let Some(job) = losses::lost(&state, job, &dispatch, gone, worker).await else {
            return;
        };
        tracing::warn!(id = job.id, "dispatch lost, requeueing build: {err}");
        Metrics::inc(&state.metrics.requeued);
        state.requeue(job).await;
        return;
    }
    let (why, lost) = (err, false);
    // The session may still be up and hold a half-staged or running
    // build for this id. Cancel frees that slot.
    let _ = cancel(&out_tx, &job).await;
    if let Some(job) = give_up(&state, job, why, lost).await {
        Metrics::inc(&state.metrics.requeued);
        state.requeue(job).await;
    }
}

/// Tell the worker to cancel `job`; Err if its session is gone. A worker
/// that does not hold the build ignores it (worker/session.rs,
/// handle_cancel).
async fn cancel(out_tx: &mpsc::Sender<Result<HubMessage, Status>>, job: &Job) -> Result<()> {
    send(
        out_tx,
        hub_message::Msg::Cancel(CancelBuild {
            build_id: job.id.clone(),
            dedupe_key: job.key.clone(),
        }),
    )
    .await
}

#[cfg(test)]
mod tests;
