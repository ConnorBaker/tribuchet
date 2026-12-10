//! A build whose worker's session dies: kept for that worker through the
//! grace, or for none where the worker never got it.

use super::*;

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
    let sess = Arc::new(WorkerSession::new(chunkio::Bulk(out_tx.clone())));
    let (worker, adm) = ((session.0, session.1, false), Arc::default());
    supervise_job(
        state.clone(),
        job,
        router,
        out_tx,
        in_rx,
        (sess, adm),
        worker,
    )
    .await;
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
    let sess = Arc::new(WorkerSession::new(chunkio::Bulk(out_tx.clone())));
    let (worker, adm) = ((session.0, session.1, false), Arc::default());
    supervise_job(
        state.clone(),
        job,
        router,
        out_tx,
        in_rx,
        (sess, adm),
        worker,
    )
    .await;
    assert!(
        state.take_job(&caps("w2"), other.id).await.is_some(),
        "kept for a worker whose assignment was never sent"
    );
}
