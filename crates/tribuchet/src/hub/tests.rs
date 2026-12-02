use std::env;
use std::fs;
use std::io;
use std::process::Command;

use super::*;

mod placement;

use state::Replay;

use crate::config::NixConfig;
use crate::hub::link::one_stream;
use crate::hub::relay::daemon::fake::{Daemon, hub_with};
use crate::proto::{AttachEvent, BuildRequest, BuildResult, Heartbeat, Resumed, SystemCaps};
use crate::worker::heartbeat_after_a_drop;

fn heartbeat(max_jobs: Option<u32>) -> WorkerMessage {
    WorkerMessage {
        msg: Some(worker_message::Msg::Heartbeat(Heartbeat {
            max_jobs,
            ..Default::default()
        })),
    }
}

/// A heartbeat carries the worker's current capacity, e.g. after
/// an agent joined or went down, and the nix.conf fragment follows
/// it. One from a worker predating the field keeps the value.
#[tokio::test]
async fn heartbeat_updates_the_advertised_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("nix.conf");
    let mut state = HubState::for_test(Duration::ZERO);
    state.nix_config = Some(HubState::nix_config_writer(NixConfig {
        path: path.clone(),
        attach_program: "/attach".into(),
        oversubscribe_percent: 100,
        max_jobs_cap: 256,
        farm_path: None,
    }));
    let state = Arc::new(state);
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: HashMap::new(),
        max_jobs: 2,
    };
    // Written on a blocking thread: the registration's rendering, then,
    // once the heartbeat is routed, its own.
    let conf = || fs::read_to_string(&path).unwrap_or_default();
    let written = async |jobs: u32| {
        let line = format!("max-jobs = {jobs}\n");
        for _ in (0..1000).take_while(|_| !conf().contains(&line)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        conf().contains(&line)
    };
    let guard = CapsGuard::bare(state.clone(), caps);
    assert!(written(2).await, "{}", conf());
    let id = guard.id;
    let (tx, rx) = mpsc::channel(4);
    tx.send(heartbeat(Some(3))).await.unwrap();
    tx.send(heartbeat(None)).await.unwrap();
    drop(tx);
    let admission = Arc::new(Mutex::new(Admission::default()));
    let out_tx = mpsc::channel(1).0;
    route_loop(rx, Router::default(), admission, state.clone(), id, String::new(), out_tx).await;
    let jobs = state.worker_caps.lock().unwrap()[&id].max_jobs;
    assert_eq!(jobs, 3);
    assert!(written(3).await, "{}", conf());
}

mod losses;

fn caps(name: &str) -> WorkerCaps {
    WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: [("x86_64-linux".to_owned(), HashSet::new())].into(),
        max_jobs: 1,
    }
}

/// A worker session as worker_loop registers it.
fn register(state: &Arc<HubState>, name: &str, held: &[&str]) -> CapsGuard {
    let guard = CapsGuard::bare(state.clone(), caps(name));
    let keys = held.iter().map(|k| (*k).to_owned()).collect();
    state.held.lock().unwrap().insert(guard.id, keys);
    guard
}

mod dispatch_line;

fn job(n: usize, replay: Arc<Replay>) -> Job {
    Job {
        id: format!("{n:032x}"),
        key: format!("k{n}"),
        req: BuildRequest {
            system: "x86_64-linux".into(),
            ..Default::default()
        },
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        path: Duration::ZERO,
        replay,
        listing: Mutex::default(),
        attempts: 0,
        transport_losses: 0,
        queued_at: Instant::now(),
        loss: None,
        deferred: None,
    }
}

/// Dispatch `job` to `worker`, whose session then dies while the build
/// runs, as when the worker unit restarts.
async fn lose_session(state: &Arc<HubState>, job: Job, worker: CapsGuard) {
    let session = (worker.id, worker.caps.name.clone());
    drop(worker);
    requeue_lost(state, job, session).await;
}

/// Supervise `job` on `session`, whose channels are closed: the build is
/// requeued as one whose session died.
async fn requeue_lost(state: &Arc<HubState>, job: Job, session: (u64, String)) {
    let router = Router::default();
    let in_rx = router.register(&job.id, (0, 0), None, None, None, Vec::new());
    let (out_tx, _out_rx) = mpsc::channel(64);
    router.close_all();
    let sess = Arc::new(WorkerSession::new(crate::chunkio::Bulk(out_tx.clone())));
    let (worker, adm) = ((session.0, session.1, false), Arc::default());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker, adm).await;
}

#[tokio::test]
async fn restarted_worker_gets_its_build_back() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    lose_session(&state, job(1, replay), register(&state, "w1", &[])).await;
    assert!(
        state.take_job(&caps("w2"), other.id).await.is_none(),
        "build handed to another worker while its own reconnects"
    );
    let back = register(&state, "w1", &["k1"]);
    assert!(state.take_job(&caps("w2"), other.id).await.is_none());
    // Not counted: the dispatch to the worker that lost it settles it.
    let resumed = state.take_job_by_key(&back.caps, back.id).await;
    assert_eq!(
        resumed.map(|j| (j.attempts, j.loss.is_some())),
        Some((0, true))
    );
}

/// On the paused clock, moved on past the machine's before the loss: a
/// grace not read off that clock would have ended at once, or never.
#[tokio::test(start_paused = true)]
async fn build_goes_elsewhere_once_the_grace_ends() {
    let grace = Duration::from_mins(30);
    let state = Arc::new(HubState::for_test(grace));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    tokio::time::sleep(2 * grace).await;
    lose_session(&state, job(1, replay), register(&state, "w1", &[])).await;
    assert!(state.take_job(&caps("w2"), other.id).await.is_none());
    tokio::time::sleep(grace).await;
    assert!(state.take_job(&caps("w2"), other.id).await.is_some());
}

/// On the paused clock, moved on past the machine's before the hub
/// starts: a window not read off that clock opens or ends wrongly.
#[tokio::test(start_paused = true)]
async fn windows_end_by_tokio_clock() {
    let grace = Duration::from_mins(30);
    tokio::time::advance(2 * grace).await;
    let hub = HubState::for_test(grace);
    let seen = || {
        let s = hub.servability("x86_64-linux", &[]);
        matches!(s, state::Servability::ExpectedBy(_))
    };
    assert!(seen(), "startup window not open at start");
    tokio::time::advance(grace).await;
    assert!(!seen(), "startup window still open a grace later");
    hub.record_departed(caps("w1"));
    assert!(seen(), "departed worker's platform not awaited");
    tokio::time::advance(grace).await;
    assert!(!seen(), "departed worker's platform awaited a grace later");
}

/// The worker came back without the build (it was still staging):
/// no reason to keep it from the others any longer.
#[tokio::test]
async fn build_is_released_when_its_worker_returns_without_it() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    lose_session(&state, job(1, replay), register(&state, "w1", &[])).await;
    let _back = register(&state, "w1", &[]);
    assert!(state.take_job(&caps("w2"), other.id).await.is_some());
}

/// worker_loop drops a dead session's registration only after its
/// builds' channels close, so the requeue can see that session still
/// registered under the worker's name. It is not the worker back.
#[tokio::test]
async fn a_dead_session_still_registered_is_not_its_worker_back() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let dead = register(&state, "w1", &[]);
    let session = (dead.id, dead.caps.name.clone());
    requeue_lost(&state, job(1, replay), session).await;
    assert!(
        state.take_job(&caps("w2"), other.id).await.is_none(),
        "the dead session counted as its worker back"
    );
    drop(dead);
    assert!(state.take_job(&caps("w2"), other.id).await.is_none());
}

/// A build whose assignment was never sent (the hub's daemon lacks an
/// input the hub looked up to prepare it) is no loss of that worker's:
/// it is not kept for it, though its session died.
#[tokio::test]
async fn an_assignment_never_sent_is_kept_for_no_worker() {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(hub_with(dir.path(), Daemon::Lacks, 1));
    let input = "/nix/store/00000000000000000000000000000000-input".to_owned();
    state
        .chunks
        .store_recipe(input.clone(), vec![], Arc::default());
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let mut j = job(1, replay);
    j.req.input_paths = vec![input];
    let lost = lose_session(&state, j, register(&state, "w1", &[]));
    // The daemon answers at once that it lacks the input (canlocal.rs's bound).
    let lost = tokio::time::timeout(Duration::from_mins(3), lost).await;
    lost.expect("the lack of an input did not end the preparation");
    assert!(
        state.take_job(&caps("w2"), other.id).await.is_some(),
        "kept for a worker that never got the assignment"
    );
}

/// The session is gone when the assignment is sent: the send fails, so
/// the worker never got the build, and it is kept for no worker.
#[tokio::test]
async fn an_assignment_whose_send_fails_is_kept_for_no_worker() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let w1 = register(&state, "w1", &[]);
    let session = (w1.id, w1.caps.name.clone());
    drop(w1);
    let job = job(1, replay);
    let router = Router::default();
    let in_rx = router.register(&job.id, (0, 0), None, None, None, Vec::new());
    let (out_tx, out_rx) = mpsc::channel(64);
    drop(out_rx);
    router.close_all();
    let sess = Arc::new(WorkerSession::new(crate::chunkio::Bulk(out_tx.clone())));
    let (worker, adm) = ((session.0, session.1, false), Arc::default());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker, adm).await;
    assert!(
        state.take_job(&caps("w2"), other.id).await.is_some(),
        "kept for a worker whose assignment was never sent"
    );
}

fn queued(n: usize) -> Vec<Job> {
    (0..n)
        .map(|i| job(i, Arc::new(Replay::default())))
        .collect()
}

fn request_job(capacity: u32, assignments: Option<u64>) -> WorkerMessage {
    WorkerMessage {
        msg: Some(worker_message::Msg::RequestJob(RequestJob {
            capacity,
            assignments,
            free_slots: None,
        })),
    }
}

/// A hub session for a two-slot worker with `jobs` queued builds,
/// each with a client attached.
struct Session {
    state: Arc<HubState>,
    to_hub: mpsc::Sender<WorkerMessage>,
    from_hub: mpsc::Receiver<Result<HubMessage, Status>>,
    clients: Vec<mpsc::Receiver<Result<AttachEvent, Status>>>,
}

/// The worker registers holding the builds `held`. The channels are as
/// the Session handler makes them. No nix-daemon answers this hub.
async fn session(jobs: Vec<Job>, held: &[&str]) -> Session {
    let dir = tempfile::tempdir().unwrap();
    let mut state = HubState::for_test(Duration::from_secs(30));
    state.daemon_pool = harmonia_store_remote::ConnectionPool::new(
        dir.path().join("no-daemon.sock"),
        harmonia_store_remote::PoolConfig::default(),
    );
    let state = Arc::new(state);
    let mut clients = Vec::new();
    for j in jobs {
        clients.push(j.replay.subscribe().await);
        state.queue.lock().await.push_back(j);
    }
    let register = Register {
        worker_name: "w".into(),
        caps: vec![SystemCaps {
            system: "x86_64-linux".into(),
            features: vec![],
        }],
        resumable_keys: held.iter().map(|k| (*k).to_owned()).collect(),
        max_jobs: 2,
        cores: None,
        build_memory: None,
        build_timeout_secs: None,
        held: vec![],
        lost: vec![],
        session: vec![],
    };
    let (out_tx, from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    let (ctl, bulk) = ((out_tx.clone(), in_rx), one_stream(out_tx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    Session {
        state,
        to_hub,
        from_hub,
        clients,
    }
}

/// Read `client`'s events until its build is dispatched, then drop it:
/// the client leaves. The bound (a client's verdict, as
/// clientless_tests) ends a form that never dispatches.
async fn leave_once_dispatched(mut client: mpsc::Receiver<Result<AttachEvent, Status>>) {
    let dispatched = async {
        while let Some(Ok(AttachEvent { event })) = client.recv().await {
            if matches!(event, Some(attach_event::Event::Dispatched(_))) {
                return true;
            }
        }
        false
    };
    let dispatched = tokio::time::timeout(Duration::from_mins(1), dispatched).await;
    assert_eq!(dispatched, Ok(true), "the build was not dispatched");
}

/// Assignments the hub sends until it is quiet for `quiet`.
async fn assignments(
    from_hub: &mut mpsc::Receiver<Result<HubMessage, Status>>,
    quiet: Duration,
) -> Vec<String> {
    let mut ids = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(quiet, from_hub.recv()).await {
        if let Ok(HubMessage {
            msg: Some(hub_message::Msg::Assignment(a)),
        }) = m
        {
            ids.push(a.build_id);
        }
    }
    ids
}

/// Longer than worker_loop sleeps between two looks at the queue.
const QUIET: Duration = Duration::from_secs(2);

/// A worker declares its capacity again as each assignment arrives
/// (worker/session.rs, declare_capacity). The hub may have sent more
/// before such a declaration reaches it. Those are part of what the
/// worker declared earlier, and are not granted a second time.
#[tokio::test(start_paused = true)]
async fn a_declaration_does_not_grant_again_what_is_in_flight() {
    let mut s = session(queued(8), &[]).await;
    // Two slots and one lookahead, nothing received yet.
    s.to_hub.send(request_job(3, Some(0))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 3);
    // Counted as the first, the second and the third of them arrived.
    for (capacity, received) in [(2, 1), (1, 2), (0, 3)] {
        let declared = request_job(capacity, Some(received));
        s.to_hub.send(declared).await.unwrap();
        let again = assignments(&mut s.from_hub, QUIET).await;
        assert_eq!(again.len(), 0, "{capacity} granted a second time");
    }
    // A build ended: one slot is free and all three were counted.
    s.to_hub.send(request_job(1, Some(3))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 1);
}

/// A worker that predates the count sends none. Its declaration stands
/// as it is, as before.
#[tokio::test(start_paused = true)]
async fn a_declaration_without_a_count_stands_as_it_is() {
    let mut s = session(queued(8), &[]).await;
    s.to_hub.send(request_job(3, None)).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 3);
    s.to_hub.send(request_job(2, None)).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 2);
}

/// A build the worker holds from before a hub restart is assigned to it
/// whatever it declared. The worker counts that assignment like any
/// other, so the hub counts it as sent.
#[tokio::test(start_paused = true)]
async fn an_assignment_by_key_is_counted_as_sent() {
    let mut s = session(queued(8), &["k0"]).await;
    let by_key = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(by_key, [format!("{:032x}", 0)]);
    s.to_hub.send(request_job(2, Some(1))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 2);
    // Counted when the second of the three assignments had arrived.
    s.to_hub.send(request_job(1, Some(2))).await.unwrap();
    let again = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(again.len(), 0, "the third was granted a second time");
}

/// Two builds assigned by key are in flight when the worker, both slots
/// taken by them, declares its one lookahead: more is in flight than it
/// offers, so nothing is granted. A count above what the hub has sent
/// takes nothing off.
#[tokio::test(start_paused = true)]
async fn a_declaration_grants_nothing_below_what_is_in_flight() {
    let mut s = session(queued(8), &["k0", "k1"]).await;
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 2);
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let more = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(more.len(), 0, "granted with two in flight for one offered");
    s.to_hub.send(request_job(1, Some(5))).await.unwrap();
    let one = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(one.len(), 1, "a count above the hub's took capacity off");
}

/// An assignment the hub could not prepare is never sent (here its
/// daemon does not answer for an input whose recipe is cached). The
/// worker never counts it, so it is not taken off the worker's next
/// declaration.
#[tokio::test(start_paused = true)]
async fn an_assignment_never_sent_is_not_counted() {
    let input = "/nix/store/00000000000000000000000000000000-input".to_owned();
    let mut unsendable = job(0, Arc::new(Replay::default()));
    unsendable.req.input_paths = vec![input.clone()];
    let sendable = job(1, Arc::new(Replay::default()));
    let mut s = session(vec![unsendable, sendable], &[]).await;
    s.state.chunks.store_recipe(input, vec![], Arc::default());
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let unsent = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(unsent.len(), 0, "the first build was sent");
    // Dispatched, so the hub is past the abandoned-client check and
    // waits for its daemon; the client leaves.
    leave_once_dispatched(s.clients.remove(0)).await;
    // Given up once the client has been gone FLOOR, the other build
    // wanting the slot, checked every 2 s.
    tokio::time::sleep(state::clientless::FLOOR + Duration::from_secs(6)).await;
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let sent = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(
        sent,
        [format!("{:032x}", 1)],
        "the unsent one was taken off"
    );
}

/// A build that ended was sent, and the worker goes on counting its
/// assignment. Only an assignment never sent leaves the hub's count.
async fn stays_counted_as_sent(exit_code: i32) {
    let mut s = session(queued(8), &[]).await;
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let first = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(first.len(), 1);
    // The worker reports the build's end, so its run ends on the hub.
    let ended = worker_message::Msg::Result(BuildResult {
        build_id: first[0].clone(),
        exit_code,
        ..Default::default()
    });
    let ended = WorkerMessage { msg: Some(ended) };
    s.to_hub.send(ended).await.unwrap();
    // Its slot is free again, and its assignment was counted.
    s.to_hub.send(request_job(1, Some(1))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 1);
    // Declared again before the second arrived, as a heartbeat does.
    s.to_hub.send(request_job(1, Some(1))).await.unwrap();
    let again = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(again.len(), 0, "the second was granted a second time");
}

/// The build failed on the worker: its run ends in a verdict.
#[tokio::test(start_paused = true)]
async fn an_ended_build_stays_counted_as_sent() {
    stays_counted_as_sent(1).await;
}

/// The worker reports what is no exit code: the run ends in an error.
#[tokio::test(start_paused = true)]
async fn a_build_ended_by_an_error_stays_counted_as_sent() {
    stays_counted_as_sent(256).await;
}

/// A declaration of nothing reaches the hub between worker_loop's look
/// at what is left and its take of a build. That build is sent, and the
/// take stops at nothing: no further build is.
#[tokio::test(start_paused = true)]
async fn a_take_after_a_declaration_of_nothing_stops_at_nothing() {
    let mut s = session(queued(8), &[]).await;
    let others_run = || tokio::time::sleep(Duration::from_millis(1));
    // The session's read of strays at its registration takes the queue
    // first: it ends, and worker_loop waits with nothing declared.
    others_run().await;
    // The queue is held: worker_loop waits for it in take_job_by_key.
    let queue = s.state.queue.lock().await;
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    others_run().await;
    // The queue goes to worker_loop and comes back here (the lock is
    // fair): it found no build by key, saw one left and waits in take_job.
    drop(queue);
    let queue = s.state.queue.lock().await;
    s.to_hub.send(request_job(0, Some(0))).await.unwrap();
    others_run().await;
    drop(queue);
    let sent = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(sent.len(), 1, "the take went below nothing");
}

/// An assignment never sent leaves the hub's count by one: the build
/// sent before it stays counted.
#[tokio::test(start_paused = true)]
async fn an_assignment_never_sent_leaves_the_others_counted() {
    let input = "/nix/store/00000000000000000000000000000000-input".to_owned();
    let mut jobs = queued(4);
    jobs[1].req.input_paths = vec![input.clone()];
    let mut s = session(jobs, &[]).await;
    s.state.chunks.store_recipe(input, vec![], Arc::default());
    s.to_hub.send(request_job(2, Some(0))).await.unwrap();
    let first = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(first, [format!("{:032x}", 0)], "the second build was sent");
    // Declared again before the first arrived: one of the two is on its
    // way, the other never will be. Dispatched, it waits for the hub's
    // daemon; its client leaves, and once gone FLOOR, the other builds
    // wanting the slot, checked every 2 s, it is given up unsent.
    leave_once_dispatched(s.clients.remove(1)).await;
    tokio::time::sleep(state::clientless::FLOOR + Duration::from_secs(6)).await;
    s.to_hub.send(request_job(2, Some(0))).await.unwrap();
    let sent = assignments(&mut s.from_hub, QUIET).await;
    assert_eq!(sent, [format!("{:032x}", 2)], "one unsent, one in flight");
}

/// The DEBUG lines this thread emits while `capture`'s guard lives.
#[derive(Clone, Default)]
struct DebugLog(Arc<Mutex<Vec<u8>>>);

impl io::Write for DebugLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl DebugLog {
    fn capture(&self) -> tracing::dispatcher::DefaultGuard {
        let log = self.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .with_writer(move || log.clone())
            .finish();
        tracing::dispatcher::set_default(&tracing::Dispatch::new(subscriber))
    }

    fn lines(&self, needle: &str) -> Vec<String> {
        let log = String::from_utf8(self.0.lock().unwrap().clone()).unwrap();
        log.lines()
            .filter(|l| l.contains(needle))
            .map(str::to_owned)
            .collect()
    }
}

/// Each declaration is logged with what the worker sent and what the
/// hub has left of it once it took off the assignments in flight. Run
/// alone in a process (the test below): a callsite caches the interest
/// of the thread that registers it, so no other thread may reach first.
#[tokio::test(start_paused = true)]
#[ignore = "run alone, in its own process, by the test below"]
async fn declarations_alone() {
    let log = DebugLog::default();
    let _guard = log.capture();
    let mut s = session(queued(8), &[]).await;
    s.to_hub.send(request_job(3, Some(0))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 3);
    // Counted as the first of the three arrived: two are in flight.
    s.to_hub.send(request_job(2, Some(1))).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 0);
    let lines = log.lines("capacity declared");
    assert_eq!(lines.len(), 2, "{lines:?}");
    let declared = [
        ["capacity=3", "assignments=0", "free=3"],
        ["capacity=2", "assignments=1", "free=0"],
    ];
    for (line, fields) in lines.iter().zip(declared) {
        assert!(
            line.contains(" DEBUG ") && line.contains("session="),
            "{line}"
        );
        for field in fields {
            assert!(line.contains(field), "{field} missing from {line}");
        }
    }
}

/// `declarations_alone` in a process of its own, its only test thread.
#[test]
fn a_declaration_is_logged_with_what_is_left_of_it() {
    let out = Command::new(env::current_exe().unwrap())
        .args(["--exact", "hub::tests::declarations_alone"])
        .args(["--ignored", "--test-threads=1"])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("1 passed"), "{text}");
}

/// A build its worker has not said it started is reported with the
/// session's idle slots: three of four free, one since sent.
#[tokio::test(start_paused = true)]
async fn a_report_names_the_sessions_idle_slots() {
    testlog::capture();
    let mut s = session(queued(1), &[]).await;
    let declared = RequestJob {
        capacity: 4,
        assignments: Some(0),
        free_slots: Some(3),
    };
    let msg = Some(worker_message::Msg::RequestJob(declared));
    s.to_hub.send(WorkerMessage { msg }).await.unwrap();
    assert_eq!(assignments(&mut s.from_hub, QUIET).await.len(), 1);
    // Past one report, heard from within the silence timeout.
    for _ in 0..5 {
        let msg = Some(worker_message::Msg::Heartbeat(Heartbeat::default()));
        s.to_hub.send(WorkerMessage { msg }).await.unwrap();
        tokio::time::sleep(Duration::from_secs(150)).await;
    }
    let line = testlog::line("worker has not said the build started");
    assert!(line.contains("idle=Some(2)"), "{line}");
    // Its two slots as it registered, so some agent is free.
    for field in ["slots=Some(2)", r#"worker_agents="some_free""#] {
        assert!(line.contains(field), "{field} in {line}");
    }
}

/// Each dispatch is a run of its own: its assignment names a run id no
/// assignment had before.
#[tokio::test(start_paused = true)]
async fn each_assignment_is_a_run_of_its_own() {
    let mut s = session(queued(2), &[]).await;
    s.to_hub.send(request_job(2, Some(0))).await.unwrap();
    let mut runs = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(QUIET, s.from_hub.recv()).await {
        if let Ok(HubMessage {
            msg: Some(hub_message::Msg::Assignment(a)),
        }) = m
        {
            runs.push(a.run.expect("an assignment names its run"));
        }
    }
    assert_eq!(runs.len(), 2, "{runs:?}");
    assert_ne!(runs[0], runs[1], "one run id for two dispatches");
}

/// End to end: a worker holding the build keyed "k" resumes it when the
/// hub hands it back by key. Its agent then answers without it, so the
/// worker drops it; the worker's next heartbeat leaves the key out, and
/// the hub ends the assignment as lost and requeues the build.
#[tokio::test(start_paused = true)]
async fn a_build_its_worker_drops_is_requeued() {
    let dropped = heartbeat_after_a_drop();
    let mut held = job(0, Arc::new(Replay::default()));
    held.key = "k".into();
    let mut s = session(vec![held], &["k"]).await;
    let ids = assignments(&mut s.from_hub, QUIET).await;
    let resumed = Resumed {
        build_id: ids[0].clone(),
        ..Resumed::default()
    };
    let msg = Some(worker_message::Msg::Resumed(resumed));
    s.to_hub.send(WorkerMessage { msg }).await.unwrap();
    tokio::time::sleep(QUIET).await;
    s.to_hub.send(dropped).await.unwrap();
    // The hub looks every 2 s.
    tokio::time::sleep(2 * QUIET).await;
    let requeued = s.state.metrics.requeued.load(Ordering::Relaxed);
    assert_eq!(requeued, 1, "the build not requeued");
}

/// A run its worker's heartbeat says it lost ended with no known cause,
/// though the hub never heard it start: the core runs its key alone.
#[tokio::test(start_paused = true)]
async fn a_run_a_heartbeat_says_lost_isolates_its_key() {
    let mut j = job(0, Arc::new(Replay::default()));
    j.key = "0".repeat(64);
    let mut s = session(vec![j], &[]).await;
    let _client = s
        .state
        .shadow
        .submit(&"0".repeat(64), ("x86_64-linux", &[]), false);
    s.to_hub.send(request_job(1, Some(0))).await.unwrap();
    let run = loop {
        match tokio::time::timeout(QUIET, s.from_hub.recv()).await {
            Ok(Some(Ok(HubMessage {
                msg: Some(hub_message::Msg::Assignment(a)),
            }))) => break a.run.expect("an assignment names its run"),
            Ok(Some(_)) => {}
            other => panic!("no assignment: {other:?}"),
        }
    };
    let lost = Heartbeat {
        lost: vec![run],
        ..Heartbeat::default()
    };
    let msg = Some(worker_message::Msg::Heartbeat(lost));
    s.to_hub.send(WorkerMessage { msg }).await.unwrap();
    tokio::time::sleep(QUIET).await;
    assert_eq!(s.state.shadow.isolated(&"0".repeat(64)), Some(true));
}
