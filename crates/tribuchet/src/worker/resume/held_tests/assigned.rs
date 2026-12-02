//! A held build whose key a session assigns again.

use super::*;

/// An assignment of a held build's key after the hub cancelled it takes
/// the build over: once its agent answers, it runs on for it.
#[test]
fn a_held_build_assigned_again_after_a_cancel_runs_on() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, _socket, calls) = worker(tmp.path(), unix_now() + 3600);
    let (mut out_rx, _asked) = held_for(&ctx, &calls);
    cancel(&ctx);
    verdict(&mut out_rx);

    let a = BuildAssignment {
        build_id: "b2".into(),
        dedupe_key: "k".into(),
        ..BuildAssignment::default()
    };
    let (tx, _rx) = tokio_mpsc::channel(16);
    let _in_rt = runtime().enter();
    assert!(
        ctx.adopt_assignment(&a, &tx).is_some(),
        "the assignment took no build"
    );

    let again = asked(&calls);
    answer_the_rest(calls);
    let adopt = AdoptReply {
        pid: 1,
        scratch_dir: String::new(),
        exit_code: Some(7),
    };
    framing::send_reply(&again, reply::Reply::Adopt(adopt), &[]).unwrap();
    let exit = ExitNotice {
        exit_code: 7,
        ..ExitNotice::default()
    };
    framing::send_reply(&again, reply::Reply::Exit(exit), &[]).unwrap();
    let fin = result(&ctx);
    assert_eq!((fin.exit_code, fin.error.as_str()), (7, ""));
}

/// The session a held build is assigned to is told that the build's
/// agent does not answer, under the worker's name as the hub knows it.
#[test]
fn a_held_build_tells_its_session_its_agent_does_not_answer() {
    let tmp = tempfile::tempdir().unwrap();
    let (ctx, _socket, _calls) = worker(tmp.path(), unix_now() + 3600);
    start(&ctx);
    let a = BuildAssignment {
        build_id: "b2".into(),
        dedupe_key: "k".into(),
        worker_name: "w-hub".into(),
        ..BuildAssignment::default()
    };
    let (tx, mut rx) = tokio_mpsc::channel(16);
    let _in_rt = runtime().enter();
    assert!(ctx.adopt_assignment(&a, &tx).is_some(), "no build taken");

    let since = Instant::now();
    let note = loop {
        if let Some(worker_message::Msg::Log(l)) = rx.try_recv().ok().and_then(|m| m.msg) {
            break String::from_utf8_lossy(&l.data).into_owned();
        }
        assert!(since.elapsed() < BOUND, "no note 30 s after the assignment");
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(
        note,
        "tribuchet: the build agent running this build on worker w-hub does not answer; waiting for it\n"
    );
}
