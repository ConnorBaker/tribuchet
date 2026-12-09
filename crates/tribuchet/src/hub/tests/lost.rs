//! Lost builds through a worker session: each counted loss logged, a
//! build its worker drops requeued, a run a heartbeat says lost isolated.

use super::*;
use crate::proto::Resumed;
use crate::worker::heartbeat_after_a_drop;

/// Each counted loss logs a line with the build and its count: one
/// without a resume, then one in transport.
#[test]
fn each_counted_loss_is_logged() {
    testlog::capture();
    let mut job = job(0, Arc::new(Replay::default()));
    let id = format!("id={:?} losses=1", job.id);
    assert_eq!(count(&mut job, false), Ok(()));
    assert_eq!(count(&mut job, true), Ok(()));
    let genuine = testlog::line("build lost without a resume");
    assert!(genuine.contains(&id), "{genuine}");
    let transport = testlog::line("build lost in transport");
    assert!(transport.contains(&id), "{transport}");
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
