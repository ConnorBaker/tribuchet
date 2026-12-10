//! Which assignment a cancelled build's kept result and a cancel not
//! yet acted on belong to.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::{ResumableBuild, WorkerCtx};
use crate::proto::BuildAssignment;
use crate::worker::resume::{FinishedBuild, Usage};

/// The dedupe key of the one build the worker holds.
const KEY: &str = "k";

/// An assignment of the held build under the build id `id`.
fn assignment(id: &str) -> BuildAssignment {
    BuildAssignment {
        build_id: id.into(),
        dedupe_key: KEY.into(),
        ..Default::default()
    }
}

/// A worker holding the build assigned as "first", with its build dir.
/// With `cancelled` the run has ended, with the error the supervising
/// loop gives a run the hub cancelled.
fn holding(state: &Path, cancelled: bool) -> (Arc<WorkerCtx>, PathBuf) {
    let ctx = WorkerCtx::for_test(state, 1, vec![]).unwrap();
    let dir = state.join("builds/first");
    fs::create_dir_all(&dir).unwrap();
    let finished = cancelled.then(|| {
        ctx.cancelled.lock().unwrap().insert(KEY.into());
        FinishedBuild {
            exit_code: 1,
            usage: Usage::default(),
            error: ctx
                .abort_reason(KEY, &dir.join("build.log"), None, None)
                .unwrap(),
            outputs: vec![],
            dir: dir.clone(),
            finished_at: Instant::now(),
            handoff_expired: false,
        }
    });
    ResumableBuild::insert(&ctx, KEY.into(), "first".into(), dir.clone(), finished);
    (ctx, dir)
}

/// A kept result that says the hub cancelled the build is not handed
/// to another job: the build and its dir go, and that job's assignment
/// starts the build anew.
#[test]
fn another_job_does_not_adopt_a_cancelled_result() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, dir) = holding(state.path(), true);
    let (tx, _rx) = mpsc::channel(1);
    assert!(
        ctx.adopt_assignment(&assignment("second"), &tx).is_none(),
        "another job was handed the cancelled result"
    );
    // As cef's cancel.rs row 3: the result stays, not handed over, until
    // the key runs anew; that launch removes its dir.
    assert!(
        ctx.resumable.lock().unwrap().contains_key(KEY),
        "the build went before its key ran anew"
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let _in = rt.enter();
    let mut anew = ResumableBuild::default();
    (anew.build_id, anew.dir) = ("second".into(), state.path().join("builds/second"));
    ResumableBuild::launch(&ctx, KEY.into(), anew);
    // Bounded as awaited_tests.rs await_delivery.
    let began = Instant::now();
    while dir.exists() {
        assert!(
            began.elapsed() < Duration::from_mins(1),
            "the build dir is kept"
        );
        thread::yield_now();
    }
}

/// A kept result that is not a cancel's is every job's, as before:
/// another job's assignment adopts it and its build dir stays.
#[test]
fn another_job_adopts_a_result_that_is_not_a_cancel() {
    for (exit_code, error) in [(0, ""), (1, "build timed out")] {
        let state = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(state.path(), 1, vec![]).unwrap();
        let dir = state.path().join("builds/first");
        fs::create_dir_all(&dir).unwrap();
        let finished = FinishedBuild {
            exit_code,
            usage: Usage::default(),
            error: error.into(),
            outputs: vec![],
            dir: dir.clone(),
            finished_at: Instant::now(),
            handoff_expired: false,
        };
        ResumableBuild::insert(
            &ctx,
            KEY.into(),
            "first".into(),
            dir.clone(),
            Some(finished),
        );
        let (tx, _rx) = mpsc::channel(1);
        assert!(
            ctx.adopt_assignment(&assignment("second"), &tx).is_some(),
            "another job was not handed a result that is no cancel: exit code {exit_code}"
        );
        assert!(dir.exists(), "the build dir is gone");
    }
}

/// A cancel the supervising loop has not acted on ends when another
/// assignment adopts the running build: the run is no longer killed.
#[test]
fn adopting_a_running_build_ends_a_cancel_not_yet_acted_on() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, dir) = holding(state.path(), false);
    ctx.cancelled.lock().unwrap().insert(KEY.into());
    let (tx, _rx) = mpsc::channel(1);
    assert!(ctx.adopt_assignment(&assignment("second"), &tx).is_some());
    assert!(
        ctx.abort_reason(KEY, &dir.join("build.log"), None, None)
            .is_none(),
        "the adopted run is still to be killed for the earlier cancel"
    );
}
