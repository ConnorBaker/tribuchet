//! A run whose Cancel its loop took, beside a new run of its key.

use super::*;

/// A run killed after its key ran anew leaves the new run's entry as it
/// is, its Cancel flag too; only its own dir goes.
#[test]
fn a_killed_run_leaves_the_new_run_of_its_key() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, _session, fin) = cancelled_run(state.path());
    let dir = fin.dir.clone();
    take_the_flag(&ctx);
    let (later, _) = mpsc::channel(8);
    let adopted = ctx.adopt_assignment(&assignment("later"), &later);
    assert!(adopted.is_none(), "adopted the run being killed");
    // The build of "later" launches (launch_build) before the kill ends.
    let new = state.path().join("builds/later");
    fs::create_dir_all(&new).unwrap();
    ResumableBuild::insert(&ctx, "k".into(), "later".into(), new.clone(), None);
    // The hub cancels the new run, too, before the kill ends.
    cancel(&ctx, &later);
    record_finished(&ctx, "k", fin);
    let map = ctx.resumable.lock().unwrap();
    let running = map.get("k").is_some_and(|e| e.finished.is_none());
    assert!(running, "recorded the killed run as the new run's result");
    drop(map);
    assert!(new.exists(), "removed the new run's dir");
    assert!(!dir.exists(), "kept the killed run's dir");
    let flagged = ctx.cancelled.lock().unwrap().contains("k");
    assert!(flagged, "the killed run took the new run's Cancel flag");
}

/// A second Cancel of a run being killed sets no flag, which an
/// assignment would void to adopt that run.
#[test]
fn a_second_cancel_flags_no_run_being_killed() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, session, _) = cancelled_run(state.path());
    take_the_flag(&ctx);
    cancel(&ctx, &session.0);
    let flagged = ctx.cancelled.lock().unwrap().contains("k");
    assert!(!flagged, "flagged the run being killed again");
}

/// A run that ended before its loop took the Cancel holds a result like
/// any other: the hub is told, and an assignment adopts it.
#[test]
fn a_run_that_ended_before_its_cancel_is_adopted() {
    let state = tempfile::tempdir().unwrap();
    let (ctx, _session, mut fin) = cancelled_run(state.path());
    (fin.exit_code, fin.error) = (0, String::new());
    record_finished(&ctx, "k", fin);
    assert_eq!(ctx.resumable_keys(), ["k"], "hid the result from the hub");
    let _later = assign(&ctx, "later");
}
