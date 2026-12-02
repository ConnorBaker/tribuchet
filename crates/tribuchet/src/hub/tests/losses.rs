//! Which requeues count against MAX_JOB_ATTEMPTS.

use super::*;

/// Supervise `job` on a session of w1 that is gone when the assignment
/// is sent: the send fails, so the worker never got the build.
async fn never_sent(state: &Arc<HubState>, job: Job) {
    let w1 = register(state, "w1", &[]);
    let session = (w1.id, w1.caps.name.clone());
    drop(w1);
    let router = Router::default();
    let in_rx = router.register(&job.id, (0, 0), None, None, None, Vec::new());
    let (out_tx, out_rx) = mpsc::channel(64);
    drop(out_rx);
    router.close_all();
    let sess = Arc::new(WorkerSession::new(crate::chunkio::Bulk(out_tx.clone())));
    let (worker, adm) = ((session.0, session.1, false), Arc::default());
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker, adm).await;
}

/// A session that dies before the assignment is sent costs the build
/// nothing, however often that happens.
#[tokio::test]
async fn an_assignment_never_sent_is_not_counted() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let mut job = job(1, replay);
    for _ in 0..=MAX_JOB_ATTEMPTS {
        never_sent(&state, job).await;
        let requeued = state.take_job(&caps("w2"), other.id).await;
        job = requeued.expect("failed by an assignment never sent");
    }
    assert_eq!(job.attempts, 0, "unsent assignments were counted");
}

/// Nor does it fail a build that has used up its counted requeues.
#[tokio::test]
async fn an_assignment_never_sent_fails_no_build_at_the_cap() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let other = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    let _client = replay.subscribe().await;
    let mut job = job(1, replay);
    let mut w1 = register(&state, "w1", &[]);
    for _ in 0..MAX_JOB_ATTEMPTS {
        lose_session(&state, job, w1).await;
        w1 = register(&state, "w1", &["k1"]);
        let resumed = state.take_job_by_key(&w1.caps, w1.id).await;
        job = resumed.expect("not handed back to its worker");
    }
    assert_eq!(job.attempts, MAX_JOB_ATTEMPTS);
    never_sent(&state, job).await;
    assert!(
        state.take_job(&caps("w2"), other.id).await.is_some(),
        "failed by an unsent assignment"
    );
}

/// A build the hub cannot prepare for a live session (its daemon lacks
/// an input) is the hub's own failure, no loss of the worker's: it
/// fails at once, neither counted nor requeued.
#[tokio::test]
async fn an_assignment_the_hub_cannot_prepare_fails_the_build_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(hub_with(dir.path(), Daemon::Lacks, 1));
    let input = "/nix/store/00000000000000000000000000000000-input".to_owned();
    state
        .chunks
        .store_recipe(input.clone(), vec![], Arc::default());
    let live = register(&state, "w2", &[]);
    let replay = Arc::new(Replay::default());
    // A client whose own Nix would not build it: the hub's failure fails
    // it (one whose Nix would is declined, canlocal.rs).
    let mut client = replay.subscribe_as(false).await;
    let mut job = job(1, replay);
    job.req.input_paths = vec![input];
    let router = Router::default();
    let in_rx = router.register(&job.id, (0, 0), None, None, None, Vec::new());
    let (out_tx, _out_rx) = mpsc::channel(64);
    let sess = Arc::new(WorkerSession::new(crate::chunkio::Bulk(out_tx.clone())));
    let session = (live.id, live.caps.name.clone());
    let (worker, adm) = ((session.0, session.1, false), Arc::default());
    let supervised = supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker, adm);
    // The daemon answers at once that it lacks the input (canlocal.rs's bound).
    let supervised = tokio::time::timeout(Duration::from_mins(3), supervised).await;
    supervised.expect("the lack of an input did not end the preparation");
    let requeued = state.take_job(&caps("w2"), live.id).await;
    assert!(requeued.is_none(), "requeued after the hub's own failure");
    // Its notes on the daemon come first; then its answer.
    let answer = async {
        loop {
            let ev = client.recv().await.unwrap().unwrap().event;
            if !matches!(ev, Some(attach_event::Event::Log(_))) {
                return ev;
            }
        }
    };
    let ev = tokio::time::timeout(Duration::from_mins(1), answer).await;
    let ev = ev.expect("no answer within a minute");
    assert!(matches!(ev, Some(attach_event::Event::Error(_))), "{ev:?}");
}
