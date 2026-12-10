//! `tribuchet hub`: scheduler and NAR relay, colocated with nix-daemon.
//!
//! - accepts build submissions from `attach` over a unix socket (gRPC/UDS)
//! - dedupes in-flight builds by request and landing places; later
//!   identical submissions replay buffered events and then follow live
//! - queues per system type; submitters block until a worker is free
//! - serves the WorkerHub gRPC service over mTLS; workers dial in
//! - reads input store paths directly from local disk
//! - verifies output chunks against their manifest while relaying

#[cfg(test)]
mod bulk_tests;

use std::collections::HashMap;
#[cfg(test)]
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tonic::Status;
#[cfg(test)]
use tonic::Streaming;

use crate::chunkio;

use crate::proto::{
    CancelBuild, HubMessage, RequestJob, attach_event, hub_message, worker_message,
};
#[cfg(test)]
use crate::proto::{Register, WorkerMessage};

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
#[cfg(test)]
mod route_wait_tests;
mod runs;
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
mod worker_loop;
pub use serve::run;
#[cfg(test)]
use worker_loop::{route_loop, worker_loop};
mod admin;
pub use admin::decommission;
#[cfg(test)]
mod build_timeout_tests;
mod known;

use crate::errors::{Error, Result, chain};
use crate::proto::DECLINE_EXIT_CODE;
use link::Pending;
use losses::Dispatch;
use metrics::Metrics;
#[cfg(test)]
use placement::hand_over;
use placement::{Room, quiet, wake_all};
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
        let inlet = self
            .builds
            .lock()
            .unwrap()
            .get(&id)
            .map(|b| b.inlet.clone());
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
    /// What `free` held beyond the worker's free slots at its last
    /// declaration: all of it from a worker that does not tell them.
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
        self.lookahead = Some(r.capacity.saturating_sub(r.free_slots.unwrap_or(0)));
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
    tracing::warn!(id = job.id, losses = *n, "build lost {how}");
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
    job: Job,
    router: Router,
    out_tx: mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: Inbox,
    (sess, admission): (Arc<WorkerSession>, Arc<Mutex<Admission>>),
    worker: (u64, String, bool),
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
            if let Some(u) = usage {
                let sources = job.sources.as_deref();
                state.used.follow(&job.req, &u, &worker.1, sources);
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
    let gone = matches!(
        err,
        Error::ResultGone | Error::Unlisted | Error::HandoffExpired
    );
    let silent = matches!(err, Error::Silent);
    if matches!(err, Error::Relayed) {
        // A fresh run of a relayed producer: stopped before it staged.
        let _ = cancel(&out_tx, &job).await;
        let _ = producer::lost_relayed(&state, job, "staged afresh").await;
        return;
    }
    if matches!(err, Error::GivenUp) {
        // Its clients left while it waited on the hub's daemon. Nobody
        // gets a verdict: a client resubmitting just now would get a
        // stream that ends without one, and resubmit again.
        tracing::info!(id = job.id, "no attach client left; giving the build up");
        let _ = cancel(&out_tx, &job).await;
        state.finish(&job).await;
        return;
    }
    let err = chain(&err);
    // A dead session or a lost result (a transport loss) is no build
    // verdict: requeue for this worker (by key) or another, until a cap
    // gives it up. A live session's error before the send (an input the
    // hub lacks, its daemon refused) is the hub's own, never the worker's
    // loss: the build is given up at once. Either half of the session
    // failing is its death, as is a worker that takes nothing sent to it.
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

/// Tell the worker to cancel `job`; Err (boxed, to stay small) if its session is gone. A
/// worker that does not hold the build ignores it (worker/session.rs, handle_cancel).
async fn cancel(
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    job: &Job,
) -> Result<(), Box<Error>> {
    send(
        out_tx,
        hub_message::Msg::Cancel(CancelBuild {
            build_id: job.id.clone(),
            dedupe_key: job.key.clone(),
        }),
    )
    .await
    .map_err(Box::new)
}

#[cfg(test)]
mod tests;
