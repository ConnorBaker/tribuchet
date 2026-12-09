//! Which clients of a given-up build are declined, wait, or fail, by
//! whether their own Nix builds it (canLocal).

use std::iter;
use std::sync::atomic::AtomicU64;

use super::*;

use crate::hub::relay::daemon::fake::{Daemon, hub_with};
use crate::hub::testlog;
use crate::proto::{AttachEvent, NETWORK};

/// What a client was told so far, once its reader caught up.
async fn told(
    client: &mut mpsc::Receiver<Result<AttachEvent, Status>>,
) -> Vec<attach_event::Event> {
    so_far(client).await
}

/// Past a loss cap only a client whose own Nix builds it (canLocal) is
/// declined; one whose Nix would not is not failed by a lost run: it
/// waits on, the build requeued for it.
#[tokio::test]
async fn a_loss_cap_declines_only_the_clients_whose_nix_builds_it() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let replay = Arc::new(Replay::default());
    let mut local = replay.subscribe_as(true).await;
    let mut other = replay.subscribe_as(false).await;
    let mut job = job(replay);
    job.transport_losses = MAX_TRANSPORT_LOSSES;
    lose(&state, job, None).await;
    let declined = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    assert_eq!(
        to_end(&mut local).await.last(),
        Some(&declined),
        "the local client"
    );
    assert_eq!(
        told(&mut other).await,
        [],
        "the client whose Nix would not build it"
    );
    assert_eq!(
        state.queue.lock().await.len(),
        1,
        "not kept for that client"
    );
    let m = &state.metrics;
    let counts = [&m.declined, &m.failed].map(|c| c.load(Ordering::Relaxed));
    assert_eq!(counts, [1, 0], "declined, failed");
}

/// The build kept past a loss cap for a client whose Nix would not build
/// it runs again with its loss counts: its next loss fails it for that
/// client, so the client's wait ends with the build's own course.
#[tokio::test]
async fn a_further_loss_past_the_cap_fails_the_waiting_client() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let replay = Arc::new(Replay::default());
    let mut other = replay.subscribe_as(false).await;
    let mut job = job(replay);
    job.transport_losses = MAX_TRANSPORT_LOSSES;
    lose(&state, job, None).await;
    assert_eq!(told(&mut other).await, [], "told at the cap");
    let kept = state.queue.lock().await.pop_front();
    lose(&state, kept.expect("not kept at the cap"), None).await;
    let other = to_end(&mut other).await;
    assert!(failed(other.last()), "not failed: {other:?}");
    assert!(state.queue.lock().await.is_empty(), "kept again");
}

/// A client that finds a build whose answer was decided, before it is
/// unlisted, does not join it: once it is unlisted the client starts a
/// build of its own, never reading the answer meant for the others.
#[tokio::test(start_paused = true)]
async fn a_client_after_the_decision_starts_a_build_of_its_own() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let _worker = register(&state, "w1", &[]);
    let svc = submit::AttachSvc {
        state: state.clone(),
    };
    let h = "00000000000000000000000000000000";
    let req = |can_local| BuildRequest {
        system: "x86_64-linux".into(),
        builder: format!("/nix/store/{h}-bash/bin/bash"),
        outputs: [("out".to_owned(), format!("/nix/store/{h}-out"))].into(),
        tmp_dir_in_sandbox: "/build".into(),
        store_dir: "/nix/store".into(),
        can_local: Some(can_local),
        ..Default::default()
    };
    let _other = svc.queued(req(false)).await;
    let job = state.queue.lock().await.pop_front().expect("queued");
    job.replay.decide(Vec::new(), true, false, |_, _| {}).await;
    let late = svc.admit(req(true), Vec::new());
    tokio::pin!(late);
    let early = tokio::time::timeout(Duration::from_secs(1), &mut late).await;
    assert!(early.is_err(), "joined a build whose answer was decided");
    state.finish(&job).await;
    let late = tokio::time::timeout(Duration::from_secs(10), late).await;
    assert!(late.expect("no build of its own").is_ok(), "refused");
    // Its build is pushed by its own task (submit.rs admit_from).
    let pushed = async {
        while state.queue.lock().await.is_empty() {
            tokio::task::yield_now().await;
        }
    };
    let pushed = tokio::time::timeout(Duration::from_secs(10), pushed).await;
    assert!(pushed.is_ok(), "no build of its own");
    assert_eq!(state.queue.lock().await.len(), 1, "no build of its own");
}

/// A loss past a cap before the assignment went out (preparing it failed:
/// an input the hub's daemon does not have) is a loss too: a client whose
/// Nix would not build it is not failed at once; it waits on, requeued.
#[tokio::test]
async fn a_loss_past_the_cap_before_the_assignment_keeps_the_client() {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(hub_with(dir.path(), Daemon::Lacks, 1));
    let replay = Arc::new(Replay::default());
    let mut other = replay.subscribe_as(false).await;
    let mut job = job(replay);
    job.attempts = MAX_JOB_ATTEMPTS;
    let input = "/nix/store/00000000000000000000000000000000-in".to_owned();
    let recipe = Arc::default();
    state.chunks.store_recipe(input.clone(), vec![], recipe);
    job.req.input_paths = vec![input];
    let router = Router::default();
    let in_rx = router.register(&job.id, (0, 0), None, None, None, Vec::new());
    let (out_tx, _out_rx) = mpsc::channel(64);
    let sess = session();
    let (adm, worker) = (Arc::default(), (0, "w1".to_owned(), false));
    let supervised = supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker, adm);
    // The daemon answers at once that it lacks the input.
    let ended = tokio::time::timeout(Duration::from_mins(3), supervised).await;
    assert!(ended.is_ok(), "the lookup did not end");
    assert_eq!(told(&mut other).await, [], "failed at once");
    assert_eq!(state.queue.lock().await.len(), 1, "not kept");
}

/// A hub-side error on a build kept past a loss cap fails the client
/// waiting on it: it is no loss, so it does not keep the build again,
/// and a recurring one does not requeue it for ever.
#[tokio::test]
async fn a_hub_error_on_a_kept_build_fails_the_waiting_client() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let replay = Arc::new(Replay::default());
    let mut other = replay.subscribe_as(false).await;
    let mut job = job(replay);
    job.transport_losses = MAX_TRANSPORT_LOSSES + 1;
    let out = "/nix/store/00000000000000000000000000000000-o".to_owned();
    job.req.outputs = [("out".to_owned(), out)].into();
    let router = Router::default();
    let in_rx = router.register(&job.id, (0, 0), None, None, None, Vec::new());
    let unasked = Manifest {
        store_path: "/nix/store/11111111111111111111111111111111-x".into(),
        ..Default::default()
    };
    let result = worker_message::Msg::Result(BuildResult {
        build_id: "j1".into(),
        outputs: vec![unasked],
        ..Default::default()
    });
    let builds = router.builds.lock().unwrap();
    builds["j1"].inlet.0.send(result).unwrap();
    drop(builds);
    let (out_tx, _out_rx) = mpsc::channel(64);
    let sess = session();
    let (adm, worker) = (Arc::default(), (0, "w1".to_owned(), false));
    supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker, adm).await;
    let told = to_end(&mut other).await;
    assert!(failed(told.last()), "not failed: {told:?}");
    assert!(state.queue.lock().await.is_empty(), "requeued");
}

/// A hub-side error on a live session declines each client whose own
/// Nix builds the build and fails the others with the error: the hub
/// cannot carry it, and their Nix would not build it.
#[tokio::test]
async fn the_hubs_error_fails_only_the_clients_whose_nix_would_not_build_it() {
    let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
    let replay = Arc::new(Replay::default());
    let mut local = replay.subscribe_as(true).await;
    let mut other = replay.subscribe_as(false).await;
    let job = job(replay);
    give_up(&state, job, "the hub's error".into(), false).await;
    let declined = attach_event::Event::ExitCode(DECLINE_EXIT_CODE);
    assert_eq!(
        to_end(&mut local).await.last(),
        Some(&declined),
        "the local client"
    );
    let other = to_end(&mut other).await;
    assert!(failed(other.last()), "the other client: {other:?}");
    assert!(state.queue.lock().await.is_empty(), "kept");
}

/// A build given up answers its clients in the core as in the hub: each
/// whose Nix builds it is deferred; the others wait on past a loss cap,
/// and the hub's own verdict refuses them. One with network defers no one.
#[tokio::test]
async fn a_given_up_build_answers_its_clients_in_the_core_as_in_the_hub() {
    let h = "00000000000000000000000000000000";
    let cases = [
        (false, false, None),
        (false, true, Some(false)),
        (true, false, None),
    ];
    for (fixed_output, lost, kept) in cases {
        testlog::capture();
        let state = Arc::new(HubState::for_test(Duration::from_secs(30)));
        // A fixed-output build goes only to a worker giving it a network
        // (submit.rs job_features): w1 does.
        let network = HashSet::from([NETWORK.to_owned()]);
        let caps = WorkerCaps {
            name: "w1".into(),
            connected_at: Instant::now(),
            systems: [("x86_64-linux".to_owned(), network)].into(),
            max_jobs: 1,
        };
        let worker = guard(&state, caps);
        state.held.lock().unwrap().insert(worker.id, HashSet::new());
        let svc = submit::AttachSvc {
            state: state.clone(),
        };
        let req = |can_local| BuildRequest {
            system: "x86_64-linux".into(),
            builder: format!("/nix/store/{h}-bash/bin/bash"),
            outputs: [("out".to_owned(), format!("/nix/store/{h}-out"))].into(),
            tmp_dir_in_sandbox: "/build".into(),
            store_dir: "/nix/store".into(),
            can_local: Some(can_local),
            fixed_output,
            ..Default::default()
        };
        let _local = svc.queued(req(!fixed_output)).await;
        let _other = svc.admit(req(false), Vec::new()).await.unwrap();
        let mut job = state.queue.lock().await.pop_front().expect("queued");
        job.transport_losses = MAX_TRANSPORT_LOSSES + 1;
        let key = job.key.clone();
        give_up(&state, job, "why".into(), lost).await;
        let divergences = testlog::count("shadow divergence");
        assert_eq!(
            (divergences, state.shadow.live(&key)),
            (0, kept),
            "fixed output {fixed_output}, lost {lost}"
        );
    }
}

/// A build the clientless decider gives up while it waits on the hub's
/// daemon gets no verdict: its worker is told to cancel it, it ends
/// unlisted, neither requeued nor counted failed or declined. A client
/// whose Nix builds it, joined after the decision, is not declined: its
/// stream ends with no verdict, and asked again it gets a build of its own.
#[tokio::test(start_paused = true)]
async fn a_build_given_up_in_the_daemon_wait_gets_no_verdict() {
    let dir = tempfile::tempdir().unwrap();
    let state = Arc::new(hub_with(dir.path(), Daemon::Drops, 1));
    let replay = Arc::new(Replay::default());
    let first = replay.subscribe_as(true).await;
    let mut job = job(replay.clone());
    let input = "/nix/store/00000000000000000000000000000000-in".to_owned();
    let recipe = Arc::default();
    state.chunks.store_recipe(input.clone(), vec![], recipe);
    job.req.input_paths = vec![input];
    let listing = state::Inflight::list(&state.inflight, &job.key, Vec::new(), &replay);
    *job.listing.lock().unwrap() = listing;
    let id = job.id.clone();
    let router = Router::default();
    let in_rx = router.register(&job.id, (0, 0), None, None, None, Vec::new());
    let (out_tx, mut out_rx) = mpsc::channel(64);
    let (adm, worker) = (Arc::default(), (0, "w1".to_owned(), false));
    // A live session: its bulk stream open.
    let (bulk, _bulk_rx) = mpsc::channel(1);
    let sess = Arc::new(WorkerSession::new(chunkio::Bulk(bulk)));
    let supervised = supervise_job(state.clone(), job, router, out_tx, in_rx, sess, worker, adm);
    let supervised = tokio::spawn(supervised);
    // It waits on the dropping daemon; its client leaves, another joins,
    // and the decider gives the build up.
    tokio::time::sleep(Duration::from_mins(1)).await;
    drop(first);
    let mut joined = replay.subscribe_as(true).await;
    state.given_up(&id).cancel();
    let ended = tokio::time::timeout(Duration::from_mins(1), supervised).await;
    assert!(matches!(ended, Ok(Ok(()))), "the build did not end");
    let told = so_far(&mut joined).await;
    let verdict = |e: &&attach_event::Event| {
        matches!(
            e,
            attach_event::Event::ExitCode(_) | attach_event::Event::Error(_)
        )
    };
    let verdicts: Vec<_> = told.iter().filter(verdict).collect();
    assert_eq!(verdicts, Vec::<&attach_event::Event>::new(), "a verdict");
    let end = tokio::time::timeout(Duration::from_mins(1), joined.recv()).await;
    assert!(matches!(end, Ok(None)), "its stream did not end: {end:?}");
    let listed = state.inflight.lock().unwrap().by_key.contains_key("k1");
    let cancelled = iter::from_fn(|| out_rx.try_recv().ok())
        .any(|m| matches!(m.map(|m| m.msg), Ok(Some(hub_message::Msg::Cancel(_)))));
    let m = &state.metrics;
    let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
    let counts = [load(&m.failed), load(&m.declined), load(&m.requeued)];
    let queued = state.queue.lock().await.len();
    assert_eq!(
        (listed, cancelled, counts, queued),
        (false, true, [0; 3], 0),
        "listed, cancelled, failed/declined/requeued, queued"
    );
}
