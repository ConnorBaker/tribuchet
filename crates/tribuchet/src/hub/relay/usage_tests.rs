//! What the hub's usage line of a finished build carries.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::{Inbox, WorkerSession, run_job};
use crate::chunkio;
use crate::hub::losses::Dispatch;
use crate::hub::state::{HubState, Job, Replay};
use crate::hub::testlog;
use crate::proto::{BuildRequest, BuildResult, BuildUsage, worker_message};

/// The line says how long the build was frozen, beside its wall time:
/// the arbiter freezes builds, and the two differ by that much. It
/// names the build's system.
#[tokio::test]
async fn the_usage_line_says_how_long_the_build_was_frozen() {
    testlog::capture();
    let state = HubState::for_test(Duration::ZERO);
    let req = BuildRequest {
        system: "x86_64-linux".into(),
        ..Default::default()
    };
    let job = Job {
        id: "j".into(),
        key: "k".into(),
        req,
        tmp_dir_pack: Arc::new(Vec::new()),
        features: vec![],
        path: Duration::ZERO,
        replay: Arc::new(Replay::default()),
        listing: Mutex::default(),
        attempts: 0,
        transport_losses: 0,
        queued_at: Instant::now(),
        loss: None,
        deferred: None,
        sources: None,
    };
    let (out_tx, _out_rx) = mpsc::channel(8);
    let (in_tx, ctl) = mpsc::unbounded_channel();
    let in_rx = Inbox {
        ctl,
        bulk: mpsc::channel(1).1,
    };
    let usage = BuildUsage {
        frozen_ms: 500,
        ..Default::default()
    };
    let result = BuildResult {
        build_id: job.id.clone(),
        exit_code: 1,
        usage: Some(usage),
        ..Default::default()
    };
    let msg = worker_message::Msg::Result(result);
    in_tx.send(msg).unwrap();
    drop(in_tx);
    let sess = Arc::new(WorkerSession::new(chunkio::Bulk(mpsc::channel(1).0)));
    let mut dispatch = Dispatch::default();
    let to = (&out_tx, "w", 1);
    let ran = run_job(&state, &job, to, in_rx, sess, false, &mut dispatch).await;
    ran.unwrap();
    let line = testlog::line("build usage");
    assert!(line.contains(" frozen_ms=500"), "the usage line: {line}");
    assert!(line.contains(" system=\"x86_64-linux\" "), "{line}");
}
