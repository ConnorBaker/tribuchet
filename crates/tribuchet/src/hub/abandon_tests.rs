//! A dispatched build whose attach clients are all gone.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use tokio::time::timeout;
use tonic::Status;

use super::link::one_stream;
use super::losses::Dispatch;
use super::relay::{Inbox, WorkerSession, run_job};
use super::state::{HubState, Inflight, Job, Replay, WorkerCaps};
use super::worker_loop;
use crate::chunkio;
use crate::proto::{
    BuildRequest, CancelBuild, Heartbeat, HubMessage, Register, RequestJob, SystemCaps,
    WorkerMessage, hub_message, worker_message,
};

fn job(replay: Arc<Replay>) -> Job {
    Job {
        id: "j1".into(),
        key: "k1".into(),
        req: BuildRequest::default(),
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
        sources: None,
    }
}

/// Run `job` on worker session 0, of one slot, listed as its
/// supervision lists it; what the hub sends the worker.
fn run_listed(job: Job) -> Sent {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let caps = WorkerCaps {
        name: "w".into(),
        connected_at: Instant::now(),
        systems: HashMap::from([(String::new(), HashSet::new())]),
        max_jobs: 1,
    };
    state.worker_caps.lock().unwrap().insert(0, caps);
    let (out_tx, out_rx) = mpsc::channel(64);
    let (in_tx, ctl) = mpsc::unbounded_channel();
    let (bulk_tx, bulk) = mpsc::channel(1);
    tokio::spawn(async move {
        // Held open: the worker's session lives for the whole test.
        let _in_tx = (in_tx, bulk_tx);
        let _listed = state.list_dispatch(&job, 0, false);
        let sess = Arc::new(WorkerSession::new(chunkio::Bulk(out_tx.clone())));
        let mut dispatch = Dispatch::default();
        let in_rx = Inbox { ctl, bulk };
        let to = (&out_tx, "w", 0);
        let _ = run_job(&state, &job, to, in_rx, sess, false, &mut dispatch).await;
    });
    out_rx
}

/// One build is dispatched to a worker that says nothing, and its only
/// client has gone, on a hub where no other build waits for a slot: it
/// is kept for a client that may come back, however late. The minute of
/// the paused clock ends the wait, and no real time passes.
#[tokio::test(start_paused = true)]
async fn a_build_whose_clients_left_is_kept_while_no_build_waits() {
    let replay = Arc::new(Replay::default());
    drop(replay.subscribe().await);
    let mut out_rx = run_listed(job(replay));
    let first_cancel = async {
        loop {
            match out_rx.recv().await {
                Some(Ok(HubMessage {
                    msg: Some(hub_message::Msg::Cancel(c)),
                })) => return Some(c),
                Some(_) => {}
                None => return None,
            }
        }
    };
    let cancel = timeout(Duration::from_mins(1), first_cancel).await;
    assert!(
        cancel.is_err(),
        "no build waits for a slot, yet the hub cancelled the build its client left: {cancel:?}"
    );
}

type Sent = mpsc::Receiver<Result<HubMessage, Status>>;

/// The first Cancel sent to the worker, or `None` once its session ended.
async fn first_cancel(out_rx: &mut Sent) -> Option<CancelBuild> {
    loop {
        match out_rx.recv().await {
            Some(Ok(HubMessage {
                msg: Some(hub_message::Msg::Cancel(c)),
            })) => return Some(c),
            Some(_) => {}
            None => return None,
        }
    }
}

/// A session with one slot takes a build and its client leaves; a
/// second build with a client is queued and finds no slot: the hub
/// cancels the first well inside the keep. Through `worker_loop`, on
/// channels and the paused clock; the bound ends a hub that keeps it.
#[tokio::test(start_paused = true)]
async fn a_build_whose_clients_left_is_cancelled_for_a_clients_build_that_waits() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let left = Arc::new(Replay::default());
    let client = left.subscribe().await;
    state.queue.lock().await.push_back(job(left));
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(64);
    let register = Register {
        caps: vec![SystemCaps::default()],
        ..Default::default()
    };
    let (ctl, bulk) = ((out_tx.clone(), in_rx), one_stream(out_tx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    let slot = RequestJob {
        capacity: 1,
        ..Default::default()
    };
    let slot = worker_message::Msg::RequestJob(slot);
    let slot = WorkerMessage { msg: Some(slot) };
    in_tx.send(slot).await.unwrap();
    // The first message to the worker is the build's assignment: the
    // build is dispatched before its client leaves.
    let first = out_rx.recv().await;
    assert!(first.is_some(), "the session did not take the build");
    drop(client);
    let waiting = Arc::new(Replay::default());
    let _client = waiting.subscribe().await;
    let second = Job {
        id: "j2".into(),
        key: "k2".into(),
        ..job(waiting)
    };
    state.queue.lock().await.push_back(second);
    let cancel = timeout(Duration::from_mins(1), first_cancel(&mut out_rx)).await;
    assert!(
        matches!(&cancel, Ok(Some(c)) if c.build_id == "j1" && c.dedupe_key == "k1"),
        "a build waits for the slot, yet the hub keeps the build its client left: {cancel:?}"
    );
}

/// Builds j1 and j2 go to one session, j1's client leaves, and the
/// worker's heartbeat says its CPU arbiter holds `frozen` frozen behind
/// `leader`, or, unless `own`, another worker's heartbeat does; j2's
/// client stays if `stays`. Whether the hub cancels j1 within a minute
/// of the paused clock (the clientless decider gives up after FLOOR).
async fn cancelled_as_leader(leader: &str, frozen: &str, stays: bool, own: bool) -> bool {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut clients = Vec::new();
    for (id, key) in [("j1", "k1"), ("j2", "k2")] {
        let replay = Arc::new(Replay::default());
        clients.push(replay.subscribe().await);
        let listing = Inflight::list(&state.inflight, key, Vec::new(), &replay);
        let j = Job {
            id: id.into(),
            key: key.into(),
            listing: Mutex::new(listing),
            ..job(replay)
        };
        state.queue.lock().await.push_back(j);
    }
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(64);
    // Its two slots, as it declares below: no build waits on it for one.
    let register = Register {
        caps: vec![SystemCaps::default()],
        max_jobs: 2,
        ..Default::default()
    };
    let (ctl, bulk) = ((out_tx.clone(), in_rx), one_stream(out_tx));
    tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    let send = |msg| WorkerMessage { msg: Some(msg) };
    let slots = worker_message::Msg::RequestJob(RequestJob {
        capacity: 2,
        ..Default::default()
    });
    in_tx.send(send(slots)).await.unwrap();
    let mut assigned = 0;
    while assigned < 2 {
        let m = out_rx.recv().await.expect("the session ended").unwrap();
        if let Some(hub_message::Msg::Assignment(_)) = m.msg {
            assigned += 1;
        }
    }
    let j2 = clients.pop().unwrap();
    if !stays {
        drop(j2);
    }
    drop(clients);
    if own {
        let beat = Heartbeat {
            frozen_keys: vec![frozen.into()],
            leader_key: Some(leader.into()),
            ..Default::default()
        };
        let beat = send(worker_message::Msg::Heartbeat(beat));
        in_tx.send(beat).await.unwrap();
    } else {
        let said = (leader.to_owned(), vec![frozen.to_owned()]);
        state.frozen_by.lock().unwrap().insert(u64::MAX, said);
    }
    let cancel = timeout(Duration::from_mins(1), first_cancel(&mut out_rx)).await;
    matches!(&cancel, Ok(Some(c)) if c.build_id == "j1")
}

/// What a worker's heartbeat said of its CPU arbiter is kept for its
/// session and forgotten with it.
#[tokio::test(start_paused = true)]
async fn what_a_session_holds_frozen_is_forgotten_with_it() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let (out_tx, _out_rx) = mpsc::channel(64);
    let (in_tx, in_rx) = mpsc::channel(64);
    let register = Register {
        caps: vec![SystemCaps::default()],
        ..Default::default()
    };
    let (ctl, bulk) = ((out_tx.clone(), in_rx), one_stream(out_tx));
    let session = tokio::spawn(worker_loop(state.clone(), register, ctl, bulk));
    let beat = Heartbeat {
        frozen_keys: vec!["k2".into()],
        leader_key: Some("k1".into()),
        ..Default::default()
    };
    let beat = worker_message::Msg::Heartbeat(beat);
    let beat = WorkerMessage { msg: Some(beat) };
    in_tx.send(beat).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let kept = state.frozen_by.lock().unwrap().len();
    assert_eq!(kept, 1, "the heartbeat's leader was not kept");
    drop(in_tx);
    session.await.unwrap();
    let left = state.frozen_by.lock().unwrap().len();
    assert_eq!(left, 0, "kept after its session ended");
}

/// A build whose clients left is given up past FLOOR when it leads
/// its worker's CPU arbiter while a build with a client is held frozen;
/// not as a follower, behind another leader, when what it holds frozen
/// has no client, nor by another worker's heartbeat.
#[tokio::test(start_paused = true)]
async fn a_leader_whose_clients_left_is_cancelled_while_it_holds_a_client_frozen() {
    for (leader, frozen, stays, own, expect) in [
        ("k1", "k2", true, true, true),
        ("k2", "k1", true, true, false),
        ("k0", "k2", true, true, false),
        ("k1", "k2", false, true, false),
        ("k1", "k2", true, false, false),
    ] {
        let got = cancelled_as_leader(leader, frozen, stays, own).await;
        assert_eq!(
            got, expect,
            "leader {leader}, frozen {frozen}, client stays: {stays}, own: {own}"
        );
    }
}
