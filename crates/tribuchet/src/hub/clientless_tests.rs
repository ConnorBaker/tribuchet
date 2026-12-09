//! Builds whose attach clients all left, given up hub-wide
//! (state/clientless.rs), through `worker_loop` on channels and tokio's
//! paused clock. Each test's bound ends a hub that never acts.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tonic::Status;

use super::link::one_stream;
use super::state::{HubState, Job, Replay};
use super::worker_loop;
use crate::proto::{
    AttachEvent, BuildRequest, BuildResult, ChunkFrame, Heartbeat, HubMessage, Register,
    RequestJob, SystemCaps, WorkerMessage, attach_event, hub_message, worker_message,
};

mod kept;

type Client = mpsc::Receiver<Result<AttachEvent, Status>>;

/// A worker session: what it sends the hub, what the hub sent it.
struct Worker {
    to_hub: mpsc::Sender<WorkerMessage>,
    from_hub: mpsc::Receiver<Result<HubMessage, Status>>,
}

/// A worker with `slots` that holds the builds of `held` registers.
fn connect(state: &Arc<HubState>, slots: u32, held: &[&str]) -> Worker {
    let (out_tx, from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    let register = Register {
        caps: vec![SystemCaps::default()],
        resumable_keys: held.iter().map(|k| (*k).to_owned()).collect(),
        max_jobs: slots,
        ..Default::default()
    };
    let (ctl, bulk) = ((out_tx.clone(), in_rx), one_stream(out_tx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    Worker { to_hub, from_hub }
}

async fn send(w: &Worker, msg: worker_message::Msg) {
    let msg = WorkerMessage { msg: Some(msg) };
    w.to_hub.send(msg).await.unwrap();
}

/// `w` asks for `capacity` builds.
async fn ask(w: &Worker, capacity: u32) {
    let ask = RequestJob {
        capacity,
        ..Default::default()
    };
    send(w, worker_message::Msg::RequestJob(ask)).await;
}

/// Queue build `id` with key `key` and a client; the client.
async fn queue(state: &HubState, id: &str, key: &str) -> (Client, Arc<Replay>) {
    let replay = Arc::new(Replay::default());
    let client = replay.subscribe().await;
    state.queue.lock().await.push_back(Job {
        id: id.into(),
        key: key.into(),
        req: BuildRequest::default(),
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        path: Duration::ZERO,
        replay: replay.clone(),
        listing: Mutex::default(),
        attempts: 0,
        transport_losses: 0,
        queued_at: Instant::now(),
        loss: None,
        deferred: None,
        sources: None,
    });
    state.notify.notify_waiters();
    (client, replay)
}

/// The next build the hub assigns `w`, within a minute.
async fn assigned(w: &mut Worker) -> String {
    let next = async {
        loop {
            match w.from_hub.recv().await.map(|m| m.map(|m| m.msg)) {
                Some(Ok(Some(hub_message::Msg::Assignment(a)))) => return a.build_id,
                Some(_) => {}
                None => panic!("the session ended"),
            }
        }
    };
    let next = timeout(Duration::from_mins(1), next).await;
    next.expect("no assignment within a minute")
}

/// The next build the hub tells `w` to cancel.
async fn cancelled(w: &mut Worker) -> String {
    loop {
        match w.from_hub.recv().await.map(|m| m.map(|m| m.msg)) {
            Some(Ok(Some(hub_message::Msg::Cancel(c)))) => return c.build_id,
            Some(_) => {}
            None => panic!("the session ended"),
        }
    }
}

/// The next build whose outputs the hub asks `w` for.
async fn needed(w: &mut Worker) -> String {
    loop {
        match w.from_hub.recv().await.map(|m| m.map(|m| m.msg)) {
            Some(Ok(Some(hub_message::Msg::Need(n)))) => return n.build_id,
            Some(_) => {}
            None => panic!("the session ended"),
        }
    }
}

/// `w`'s build `id` succeeded, with no outputs.
async fn succeeded(w: &Worker, id: &str) {
    let res = BuildResult {
        build_id: id.into(),
        ..Default::default()
    };
    send(w, worker_message::Msg::Result(res)).await;
}

/// The builds the hub told `w` to cancel so far.
fn cancels(w: &mut Worker) -> Vec<String> {
    let mut ids = Vec::new();
    while let Ok(m) = w.from_hub.try_recv() {
        if let Ok(Some(hub_message::Msg::Cancel(c))) = m.map(|m| m.msg) {
            ids.push(c.build_id);
        }
    }
    ids
}

/// One slot, its build's client gone, a client's build waits: the
/// build is not given up before its clients have been gone FLOOR (14 s).
/// The client leaves 1 s after the dispatch, between two checks of the
/// build (every 2 s from its dispatch): the first check that finds it
/// gone is 1 s later, and FLOOR runs from there.
#[tokio::test(start_paused = true)]
async fn a_build_is_not_given_up_before_its_clients_have_been_gone_the_floor() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &[]);
    let (client, _) = queue(&state, "j1", "k1").await;
    ask(&w, 1).await;
    assert_eq!(assigned(&mut w).await, "j1");
    sleep(Duration::from_secs(1)).await;
    let _waiting = queue(&state, "j2", "k2").await;
    drop(client);
    let early = timeout(Duration::from_secs(14), cancelled(&mut w)).await;
    assert!(early.is_err(), "given up within 14 s: {early:?}");
    let later = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    assert_eq!(later.ok().as_deref(), Some("j1"), "never given up");
}

/// Two workers of one slot each run a build, one 40 s, one 10 s; both
/// clients leave and ONE client's build waits: the hub gives up one
/// build, the one that ran least, counting hub-wide.
#[tokio::test(start_paused = true)]
async fn one_waiting_build_gives_up_one_build_the_one_that_ran_least() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut a = connect(&state, 1, &[]);
    let (left_a, _) = queue(&state, "ja", "ka").await;
    ask(&a, 1).await;
    assert_eq!(assigned(&mut a).await, "ja");
    sleep(Duration::from_secs(30)).await;
    let mut b = connect(&state, 1, &[]);
    let (left_b, _) = queue(&state, "jb", "kb").await;
    ask(&b, 1).await;
    assert_eq!(assigned(&mut b).await, "jb");
    sleep(Duration::from_secs(10)).await;
    let _waiting = queue(&state, "jw", "kw").await;
    drop((left_a, left_b));
    sleep(Duration::from_mins(1)).await;
    let (on_a, on_b) = (cancels(&mut a), cancels(&mut b));
    assert!(on_a.is_empty(), "the longer run was given up: {on_a:?}");
    assert_eq!(on_b, ["jb"], "the build that ran least was not given up");
}

/// A worker of one slot runs a build and stages a second, which has a
/// client; the first build's client leaves. No build is queued, but
/// the staged one waits for that slot: the first is given up.
#[tokio::test(start_paused = true)]
async fn a_build_staged_beyond_its_workers_slots_waits_for_one() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &[]);
    let (client, _) = queue(&state, "j1", "k1").await;
    let _staged = queue(&state, "j2", "k2").await;
    ask(&w, 2).await;
    assert_eq!(assigned(&mut w).await, "j1");
    assert_eq!(assigned(&mut w).await, "j2");
    drop(client);
    let given_up = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    let given_up = given_up.ok();
    assert_eq!(given_up.as_deref(), Some("j1"), "the staged build waits");
}

/// A build whose client left is requeued when its worker's session
/// dies 8 s later and taken back by key by the worker's new session,
/// while a client's build waits: it is given up FLOOR after its client
/// left (within 17 s), not FLOOR after the second dispatch.
#[tokio::test(start_paused = true)]
async fn the_absence_runs_from_the_client_leaving_across_dispatches() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut first = connect(&state, 1, &[]);
    let (client, _) = queue(&state, "j1", "k1").await;
    ask(&first, 1).await;
    assert_eq!(assigned(&mut first).await, "j1");
    let _waiting = queue(&state, "j2", "k2").await;
    drop(client);
    let left = tokio::time::Instant::now();
    sleep(Duration::from_secs(8)).await;
    // The worker restarted: its new session registers, holding the
    // build, before the old one is seen to die.
    let mut again = connect(&state, 1, &["k1"]);
    sleep(Duration::from_secs(1)).await;
    drop(first);
    assert_eq!(assigned(&mut again).await, "j1");
    let deadline = left + Duration::from_secs(17);
    let given_up = tokio::time::timeout_at(deadline, cancelled(&mut again)).await;
    assert_eq!(
        given_up.ok().as_deref(),
        Some("j1"),
        "not given up within 17 s of its client leaving"
    );
}

/// A build given up for a waiting build is asked for again by a new
/// client while its worker still holds its key: the hub dispatches it
/// by key to that worker, which delivers to the new dispatch. The old
/// dispatch ends (its replay finishes) rather than wait, for as long as
/// the session lives, for a result its worker sends the new one.
#[tokio::test(start_paused = true)]
async fn a_given_up_build_asked_for_again_ends_its_old_dispatch() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &[]);
    let (client, old) = queue(&state, "j1", "k1").await;
    ask(&w, 1).await;
    assert_eq!(assigned(&mut w).await, "j1");
    let _waiting = queue(&state, "j2", "k2").await;
    drop(client);
    let given_up = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    assert_eq!(given_up.ok().as_deref(), Some("j1"));
    let beat = Heartbeat {
        resumable_keys: vec!["k1".into()],
        ..Default::default()
    };
    send(&w, worker_message::Msg::Heartbeat(beat)).await;
    let _again = queue(&state, "j3", "k1").await;
    assert_eq!(assigned(&mut w).await, "j3");
    let mut late = old.subscribe().await;
    let end = async {
        loop {
            // Past the backlog: the end of the stream, or its error.
            match late.recv().await {
                Some(Ok(_)) => {}
                end => return end,
            }
        }
    };
    let ended = timeout(Duration::from_secs(10), end).await;
    assert!(
        matches!(ended, Ok(None | Some(Err(_)))),
        "the given-up dispatch still waits for its result: {ended:?}"
    );
}

/// A worker of `cores` cores and `slots` slots, all idle.
async fn sized(state: &Arc<HubState>, cores: u32, slots: u32) -> Worker {
    let (out_tx, from_hub) = mpsc::channel(64);
    let (to_hub, in_rx) = mpsc::channel(64);
    let register = Register {
        caps: vec![SystemCaps::default()],
        max_jobs: slots,
        cores: Some(cores),
        ..Default::default()
    };
    let (ctl, bulk) = ((out_tx.clone(), in_rx), one_stream(out_tx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    let w = Worker { to_hub, from_hub };
    let idle = RequestJob {
        capacity: slots,
        assignments: Some(0),
        free_slots: Some(slots),
    };
    send(&w, worker_message::Msg::RequestJob(idle)).await;
    w
}

/// Worker A (8 cores) runs j1-j3, whose clients leave; worker B (4
/// cores) comes up idle, and build q goes to B, A losing it only for its
/// builds with no client. What the hub cancels on A and B in the next
/// minute, if q's client `stays` (else it leaves as q is queued).
async fn given_up_for_a_build_placed_away(stays: bool) -> (Vec<String>, Vec<String>) {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut clients = Vec::new();
    for (id, key) in [("j1", "k1"), ("j2", "k2"), ("j3", "k3")] {
        clients.push(queue(&state, id, key).await.0);
    }
    let mut a = sized(&state, 8, 4).await;
    for _ in 0..3 {
        assigned(&mut a).await;
    }
    drop(clients);
    sleep(Duration::from_secs(20)).await;
    let mut b = sized(&state, 4, 2).await;
    let idle = RequestJob {
        capacity: 1,
        assignments: Some(3),
        free_slots: Some(1),
    };
    send(&a, worker_message::Msg::RequestJob(idle)).await;
    // Both workers' declarations reach the hub before q is queued.
    sleep(Duration::from_secs(1)).await;
    let (client, _) = queue(&state, "q", "kq").await;
    let client = if stays {
        assert_eq!(assigned(&mut b).await, "q");
        Some(client)
    } else {
        drop(client);
        None
    };
    sleep(Duration::from_mins(1)).await;
    drop(client);
    (cancels(&mut a), cancels(&mut b))
}

/// A build with a client placed away from a worker with an idle slot
/// only for that worker's builds with no client gives up one of them,
/// the first by id (all ran as long); none for a build with no client.
#[tokio::test(start_paused = true)]
async fn a_build_placed_away_for_builds_with_no_client_gives_one_up() {
    let (on_a, on_b) = given_up_for_a_build_placed_away(true).await;
    let j1 = vec!["j1".to_owned()];
    assert_eq!((on_a, on_b), (j1, vec![]), "while it has a client");
    let (on_a, on_b) = given_up_for_a_build_placed_away(false).await;
    assert_eq!((on_a, on_b), (vec![], vec![]), "with no client");
}

/// A worker of two slots runs j1 and j2; j1's client leaves, and the
/// worker's heartbeat says its CPU arbiter keeps j2, whose client stays,
/// frozen behind j1. No build waits, yet the hub gives up j1.
#[tokio::test(start_paused = true)]
async fn a_clientless_leader_freezing_a_clients_build_is_given_up() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 2, &[]);
    let (client, _) = queue(&state, "j1", "k1").await;
    let _frozen = queue(&state, "j2", "k2").await;
    ask(&w, 2).await;
    assert_eq!(assigned(&mut w).await, "j1");
    assert_eq!(assigned(&mut w).await, "j2");
    drop(client);
    let beat = Heartbeat {
        frozen_keys: vec!["k2".into()],
        leader_key: Some("k1".into()),
        ..Default::default()
    };
    send(&w, worker_message::Msg::Heartbeat(beat)).await;
    let given_up = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    assert_eq!(given_up.ok().as_deref(), Some("j1"), "the leader was kept");
}

/// A worker of two slots runs j2, then j1 from 30 s later. j1's result
/// comes, its outputs still on their way, when both clients leave and a
/// client's build waits: j1 holds no slot, so the hub gives up j2,
/// though j1 ran less.
#[tokio::test(start_paused = true)]
async fn a_build_whose_result_came_is_weighed_no_more() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 2, &[]);
    let (left_2, _) = queue(&state, "j2", "k2").await;
    ask(&w, 1).await;
    assert_eq!(assigned(&mut w).await, "j2");
    sleep(Duration::from_secs(30)).await;
    let (left_1, _) = queue(&state, "j1", "k1").await;
    ask(&w, 1).await;
    assert_eq!(assigned(&mut w).await, "j1");
    succeeded(&w, "j1").await;
    // Its delivery waits for the worker's last output chunk.
    let asked = timeout(Duration::from_mins(1), needed(&mut w)).await;
    assert_eq!(asked.ok().as_deref(), Some("j1"));
    let _waiting = queue(&state, "j3", "k3").await;
    drop((left_1, left_2));
    let given_up = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    assert_eq!(given_up.ok().as_deref(), Some("j2"), "j2 was kept");
}

/// A build given up for a waiting build sends its result before its
/// worker cancels it: no longer the hub's, it is not delivered.
#[tokio::test(start_paused = true)]
async fn a_result_after_the_give_up_is_not_delivered() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &[]);
    let (client, _) = queue(&state, "j1", "k1").await;
    ask(&w, 1).await;
    assert_eq!(assigned(&mut w).await, "j1");
    let _waiting = queue(&state, "j2", "k2").await;
    drop(client);
    let given_up = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    assert_eq!(given_up.ok().as_deref(), Some("j1"));
    succeeded(&w, "j1").await;
    let mut seen = Vec::new();
    let watch = async {
        while let Some(Ok(m)) = w.from_hub.recv().await {
            seen.extend(m.msg);
        }
    };
    let _ = timeout(Duration::from_secs(10), watch).await;
    let need = seen.iter().any(|m| matches!(m, hub_message::Msg::Need(_)));
    let ack = seen
        .iter()
        .any(|m| matches!(m, hub_message::Msg::ResultAck(_)));
    assert!(!need, "its outputs were asked for");
    assert!(!ack, "its worker was told to drop it");
}

/// A build given up while it runs ends with its worker's "build
/// cancelled" result. A client attaching to it then gets no verdict, and
/// one asking for it again runs it anew. The hub acknowledges no result
/// of a build it gave up (as integration). The worker plays its part as
/// worker/session.rs does: a cancel's failure (fail_build) is not kept,
/// so the build's next assignment runs.
#[tokio::test(start_paused = true)]
async fn a_build_asked_for_again_after_its_give_up_runs_anew() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &[]);
    let (client, replay) = queue(&state, "j1", "k1").await;
    ask(&w, 1).await;
    assert_eq!(assigned(&mut w).await, "j1");
    let _waiting = queue(&state, "j2", "k2").await;
    drop(client);
    let given_up = timeout(Duration::from_mins(1), cancelled(&mut w)).await;
    assert_eq!(given_up.ok().as_deref(), Some("j1"));
    let mut late = replay.subscribe().await;
    let cancel = |id: &str| BuildResult {
        build_id: id.into(),
        exit_code: 1,
        error: "build cancelled".into(),
        ..Default::default()
    };
    send(&w, worker_message::Msg::Result(cancel("j1"))).await;
    let acked = async {
        loop {
            match w.from_hub.recv().await.map(|m| m.map(|m| m.msg)) {
                Some(Ok(Some(hub_message::Msg::ResultAck(a)))) => return a.build_id,
                Some(_) => {}
                None => panic!("the session ended"),
            }
        }
    };
    let unacked = timeout(Duration::from_secs(10), acked).await.is_err();
    assert!(unacked, "the result of a build given up was acknowledged");
    let verdict = async {
        while let Some(Ok(e)) = late.recv().await {
            if let Some(attach_event::Event::ExitCode(c)) = e.event {
                return Some(c);
            }
        }
        None
    };
    let verdict = timeout(Duration::from_mins(1), verdict)
        .await
        .ok()
        .flatten();
    assert!(
        verdict.is_none(),
        "a late client got a verdict: {verdict:?}"
    );
    let (mut again, _) = queue(&state, "j3", "k1").await;
    ask(&w, 2).await;
    for _ in 0..2 {
        if assigned(&mut w).await != "j3" {
            continue;
        }
        succeeded(&w, "j3").await;
        let eof = ChunkFrame {
            build_id: "j3".into(),
            eof: true,
            ..Default::default()
        };
        send(&w, worker_message::Msg::Chunk(eof)).await;
    }
    let exit = async {
        loop {
            match again.recv().await {
                Some(Ok(AttachEvent {
                    event: Some(attach_event::Event::ExitCode(c)),
                })) => return c,
                Some(_) => {}
                None => panic!("the stream ended"),
            }
        }
    };
    let exit = timeout(Duration::from_mins(1), exit).await;
    assert_eq!(exit.ok(), Some(0), "it got the cancel");
}
