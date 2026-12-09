//! A worker that resumed a build by key and later leaves the key out of
//! its heartbeat no longer has the build: its agent, held for at worker
//! start, answered at last without it (worker/resume.rs).

use super::*;

/// A heartbeat listing `keys` as held.
fn heartbeat(keys: &[&str]) -> WorkerMessage {
    let resumable_keys = keys.iter().map(|&k| k.to_owned()).collect();
    let beat = Heartbeat {
        resumable_keys,
        ..Default::default()
    };
    let msg = Some(worker_message::Msg::Heartbeat(beat));
    WorkerMessage { msg }
}

/// The build w1 took back by key and resumed, its run `finished` or not,
/// on a session that lives on, until a heartbeat leaves its key out, its
/// client gone and the build `cancelled` before that or not: its genuine
/// losses and losses in transport once requeued, and once taken fresh by
/// worker `taker` (w1 back on a new session, or another); and whether its
/// key was marked lost.
async fn unlisted(finished: bool, cancelled: bool, taker: &str) -> ([(u32, u32); 2], bool) {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let w1 = register(&state, "w1", &["k1"]);
    let replay = Arc::new(Replay::default());
    let client = replay.subscribe().await;
    state.queue.lock().await.push_back(job(replay.clone()));
    let j1 = state.take_job_by_key(&w1.caps, w1.id).await;
    let j1 = j1.expect("not held");
    let router = Router::default();
    let in_rx = router.register(&j1.id, (0, 0), None, None, None, Vec::new());
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (to_hub, rx) = mpsc::channel(8);
    // No stray is cancelled on this channel: nothing reads it.
    let strays = mpsc::channel(1).0;
    let loop_task = route_loop(
        rx,
        router.clone(),
        Arc::default(),
        state.clone(),
        w1.id,
        "w1".to_owned(),
        strays,
    );
    tokio::spawn(loop_task);
    let sess = session();
    let session = (w1.id, "w1".to_owned(), false);
    let admission = Arc::default();
    let supervised = supervise_job(
        state.clone(),
        j1,
        router,
        out_tx,
        in_rx,
        sess,
        session,
        admission,
    );
    tokio::spawn(supervised);
    // A heartbeat from before the Resumed tells nothing of the build.
    to_hub.send(heartbeat(&[])).await.unwrap();
    let msg = Some(resumed(finished));
    to_hub.send(WorkerMessage { msg }).await.unwrap();
    let requeued = || state.metrics.requeued.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(requeued(), 0, "requeued before a heartbeat after it");
    to_hub.send(heartbeat(&["k1"])).await.unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await;
    // Another build of the key, handed to w1 as held: still listed.
    state.queue.lock().await.push_back(job(Arc::default()));
    let again = state.take_job_by_key(&w1.caps, w1.id).await;
    assert!(again.is_some(), "the key not held again");
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(requeued(), 0, "requeued while listed");
    if cancelled {
        drop(client);
        // The clientless decider gives the build up by its dispatch's
        // token (state/clientless.rs).
        state.given_up("j1").cancel();
        tokio::time::sleep(Duration::from_secs(15)).await;
        let mut sent = Vec::new();
        while let Ok(Ok(m)) = out_rx.try_recv() {
            sent.extend(m.msg);
        }
        let cancel = matches!(sent.last(), Some(hub_message::Msg::Cancel(_)));
        assert!(cancel, "the build was not cancelled");
    }
    to_hub.send(heartbeat(&[])).await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(requeued(), 1, "not requeued (cancelled: {cancelled})");
    let queue = state.queue.lock().await;
    let lost = queue.front().map(|j| (j.attempts, j.transport_losses));
    // Waited for no longer: its grace is over at once.
    let front_loss = queue.front().and_then(|j| j.loss.as_ref());
    let waited = |l: &losses::Loss| l.awaited(&HashMap::new(), &HashMap::new());
    assert!(
        front_loss.is_some_and(|l| !waited(l)),
        "waited for (cancelled: {cancelled})"
    );
    drop(queue);
    let marked = state.lost.has("k1");
    let _client = replay.subscribe().await;
    let back = register(&state, taker, &[]);
    let next = take(&state, &back, false).await.expect("not taken");
    let after = (next.attempts, next.transport_losses);
    ([lost.expect("not queued"), after], marked)
}

/// A worker that resumed a build and later leaves its key out of a heartbeat
/// no longer has it: the build is requeued at once, though the session lives
/// on, and the next dispatch starts it over. A started or cancelled run so
/// ended is a genuine loss that marks its key lost; a finished one's result is
/// lost in transport, unmarked. Each is counted once. Before a heartbeat after
/// the Resumed, and while heartbeats list it (taken by key again or not),
/// nothing changes. A build cancelled as its client left is requeued too.
#[tokio::test(start_paused = true)]
async fn a_resumed_build_its_worker_stops_listing_is_requeued() {
    let (genuine, transport) = (([(1, 0); 2], true), ([(0, 1); 2], false));
    assert_eq!(
        unlisted(false, false, "w1").await,
        genuine,
        "unfinished run"
    );
    assert_eq!(unlisted(true, false, "w1").await, transport, "finished run");
    assert_eq!(unlisted(false, true, "w1").await, genuine, "cancelled");
    assert_eq!(unlisted(false, false, "w2").await, genuine, "taken by w2");
}

/// A key a worker session lists as held is honoured once: no second
/// build of it goes to the session until a heartbeat lists the key
/// again. A listed key is never read as unlisted, taken or not.
#[tokio::test]
async fn a_held_key_is_honoured_once_per_listing() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let w1 = register(&state, "w1", &["k1"]);
    for _ in 0..3 {
        state.queue.lock().await.push_back(job(Arc::default()));
    }
    assert!(state.take_job_by_key(&w1.caps, w1.id).await.is_some());
    let twice = state.take_job_by_key(&w1.caps, w1.id).await;
    assert!(twice.is_none(), "one held build handed out twice");
    let (to_hub, rx) = mpsc::channel(1);
    to_hub.try_send(heartbeat(&["k1"])).unwrap();
    drop(to_hub);
    // No stray is cancelled on this channel: nothing reads it.
    let strays = mpsc::channel(1).0;
    let w = (w1.id, "w1".to_owned());
    route_loop(
        rx,
        Router::default(),
        Arc::default(),
        state.clone(),
        w.0,
        w.1,
        strays,
    )
    .await;
    let again = state.take_job_by_key(&w1.caps, w1.id).await;
    assert!(again.is_some(), "listed again by a heartbeat, not honoured");
    assert!(
        !state.unlisted(w1.id, "k1", 0),
        "a listed key read as unlisted"
    );
}
