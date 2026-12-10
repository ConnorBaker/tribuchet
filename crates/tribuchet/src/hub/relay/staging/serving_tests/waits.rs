//! What a staging's chunk frames waited for, as its report and its needs
//! line count them while a Need is still served or after a send failed.

use tokio::time::advance;

use super::*;
use crate::report::REPORT;

/// A session whose bulk goes nowhere: these Needs' frames go on `out_tx`.
fn session() -> WorkerSession {
    WorkerSession::new(chunkio::Bulk(mpsc::channel(1).0))
}

/// A report while a Need is served counts its frames sent so far: the
/// first waits 200 ms for the send permit and 500 ms for room on the
/// stream, the second never gets room.
#[tokio::test(start_paused = true)]
async fn a_report_counts_the_waits_of_the_need_being_served() {
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), session());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..3).await;
    testlog::capture();
    let (out_tx, mut out_rx) = mpsc::channel(1);
    // The stream's one place is taken as the Need begins.
    let filler = hub_message::Msg::Manifest(Manifest::default());
    send(&out_tx, filler).await.unwrap();
    need_all(&mut staging, &out_tx).await;
    let worker = async {
        let held = sess.send_permit().await;
        sleep(Duration::from_millis(200)).await;
        drop(held);
        sleep(Duration::from_millis(500)).await;
        // The filler: the first frame takes its place, and no frame more.
        out_rx.recv().await.unwrap().unwrap();
    };
    let serving = async {
        while staging.busy() {
            staging.progress(&out_tx).await.unwrap();
        }
    };
    // Paused time: the bound is reached once the second frame waits.
    let bound = timeout(Duration::from_secs(60), join(worker, serving));
    assert!(bound.await.is_err(), "the Need ended");
    advance(REPORT).await;
    staging.report_if_due();
    let line = testlog::line("build not started");
    assert!(line.ends_with("permit_us=200000 send_us=500000"), "{line}");
}

/// A frame that holds the send permit counts its wait for it while its
/// send still waits: 200 ms for the permit, then for room never freed.
#[tokio::test(start_paused = true)]
async fn a_report_counts_the_permit_wait_of_a_frame_still_sending() {
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), session());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..3).await;
    testlog::capture();
    let (out_tx, _out_rx) = mpsc::channel(1);
    // The stream's one place is taken and never freed.
    let filler = hub_message::Msg::Manifest(Manifest::default());
    send(&out_tx, filler).await.unwrap();
    need_all(&mut staging, &out_tx).await;
    let held = sess.send_permit().await;
    let worker = async {
        sleep(Duration::from_millis(200)).await;
        drop(held);
    };
    let serving = async {
        while staging.busy() {
            staging.progress(&out_tx).await.unwrap();
        }
    };
    // Paused time: the bound is reached once the first frame waits.
    let bound = timeout(Duration::from_secs(60), join(worker, serving));
    assert!(bound.await.is_err(), "the Need ended");
    advance(REPORT).await;
    staging.report_if_due();
    let line = testlog::line("build not started");
    assert!(line.ends_with("permit_us=200000 send_us=0"), "{line}");
}

/// A send that waits and then fails counts its wait: the worker leaves
/// after 300 ms with the stream full, and the staging ends on the error.
#[tokio::test(start_paused = true)]
async fn a_send_that_fails_counts_its_wait() {
    let state = HubState::for_test(Duration::from_secs(1));
    let (job, sess) = (test_job(), session());
    let path = "/nix/store/00000000000000000000000000000000-x";
    let mut staging = staged(&state, &job, &sess, path, 0..3).await;
    testlog::capture();
    let (out_tx, out_rx) = mpsc::channel(1);
    // The stream's one place is taken until the worker leaves.
    let filler = hub_message::Msg::Manifest(Manifest::default());
    send(&out_tx, filler).await.unwrap();
    need_all(&mut staging, &out_tx).await;
    let worker = async {
        sleep(Duration::from_millis(300)).await;
        drop(out_rx);
    };
    let serving = async {
        while staging.busy() {
            if staging.progress(&out_tx).await.is_err() {
                break;
            }
        }
    };
    let bound = timeout(Duration::from_secs(60), join(worker, serving));
    bound.await.expect("the send never failed");
    drop(staging);
    let line = testlog::line("needs served");
    assert!(line.ends_with("permit_us=0 send_us=300000"), "{line}");
}
