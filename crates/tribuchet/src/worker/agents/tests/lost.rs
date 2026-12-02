//! Agents that do not answer Finish, Cleanup or a kill, and what the
//! next build gets of them.

use super::*;

/// Where the build has a time limit, Finish and Cleanup to an agent
/// that never answers fail within the bound they are given.
#[test]
fn finish_and_cleanup_end_within_a_declared_bound() {
    let dir = tempfile::tempdir().unwrap();
    let within = Some(Duration::from_secs(1));
    let (_f, finished) = call_silent_agent(dir.path(), "finish.sock", finish, within);
    let (_c, cleaned) = call_silent_agent(dir.path(), "cleanup.sock", cleanup, within);
    let observe = Duration::from_secs(30);
    let finished = finished
        .recv_timeout(observe)
        .expect("finish still waits on the silent agent after 30 s");
    let cleaned = cleaned
        .recv_timeout(observe)
        .expect("cleanup still waits on the silent agent after 30 s");
    for (call, res) in [("finish", finished), ("cleanup", cleaned)] {
        let Err(e) = res else {
            panic!("a silent agent answered {call}");
        };
        assert!(unreachable(&e), "{call}: {}", chain(&e));
    }
}

/// Without a time limit Finish and Cleanup are not bounded: they wait
/// on an agent that never answers until its connection closes.
#[test]
fn finish_and_cleanup_set_no_bound_without_a_limit() {
    let dir = tempfile::tempdir().unwrap();
    let (f, finished) = call_silent_agent(dir.path(), "finish.sock", finish, None);
    let (c, cleaned) = call_silent_agent(dir.path(), "cleanup.sock", cleanup, None);
    // Well past AGENT_ANSWER: a bound of that order has ended the
    // calls by now.
    thread::sleep(Duration::from_secs(30));
    let waiting = |rx: &mpsc::Receiver<_>| matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty));
    assert!(waiting(&finished), "finish gave up with no limit");
    assert!(waiting(&cleaned), "cleanup gave up with no limit");
    drop((f, c));
    let observe = Duration::from_secs(30);
    let finished = finished
        .recv_timeout(observe)
        .expect("finish still waits after its agent closed");
    let cleaned = cleaned
        .recv_timeout(observe)
        .expect("cleanup still waits after its agent closed");
    assert!(
        finished.is_err() && cleaned.is_err(),
        "a closed agent answered"
    );
}

/// An agent that starts a build and never reports its exit, as for a
/// builder in uninterruptible sleep. Kill gets an error when
/// `kill_fails`, every other call an empty reply.
fn spawn_stuck_agent(socket: &Path, kill_fails: bool) {
    let listener = sockpath::bind(socket).unwrap();
    thread::spawn(move || {
        let mut held = Vec::new();
        for conn in listener.incoming().flatten() {
            let Ok((call, _)) = framing::recv_call(&conn) else {
                continue;
            };
            let _ = match call {
                call::Call::Start(_) => {
                    framing::send_reply(&conn, reply::Reply::Start(StartReply::default()), &[])
                }
                call::Call::Kill(_) if kill_fails => framing::send_error(&conn, "kill failed"),
                _ => framing::send_reply(&conn, reply::Reply::Empty(Empty {}), &[]),
            };
            held.push(conn);
        }
    });
}

/// A killed build whose builder never exits fails AGENT_ANSWER after
/// the kill, whether the kill failed or was answered.
#[test]
fn a_killed_build_that_never_exits_fails() {
    for kill_fails in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("stuck.sock");
        spawn_stuck_agent(&socket, kill_fails);
        let pack = fs::File::create(dir.path().join("pack")).unwrap();
        let log = fs::File::create(dir.path().join("build.log")).unwrap();
        let req = start_request("b1", "true".into(), vec![]);
        let build = AgentBuild::start(&socket, &req, &pack, &log, None).unwrap();
        // Read as an adopted build's state is; its deadline has passed.
        let st: ResumeState = serde_json::from_value(serde_json::json!({
            "dedupe_key": "key-b1",
            "build_id": "b1",
            "pid": build.pid,
            "spec": sandbox::SandboxSpec::default(),
            "deadline_unix": 0,
            "agent_socket": &socket,
        }))
        .unwrap();
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
        let build_dir = dir.path().to_path_buf();
        let (done, finished) = mpsc::channel();
        thread::spawn(move || {
            let _ = done.send(supervise_agent(&ctx, &st, build_dir, &socket, build));
        });
        let fin = finished
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|_| {
                panic!("still waits on a killed builder after 30 s ({kill_fails})")
            });
        assert_eq!((fin.exit_code, fin.error.as_str()), (1, "build timed out"));
    }
}

/// An agent whose builds exit with `exit_code` at once, and which drops
/// every Finish and Cleanup unanswered. A failed build gets no Finish,
/// so only its Cleanup is lost.
fn spawn_agent_dropping_finish(socket: &Path, exit_code: i32) {
    let listener = sockpath::bind(socket).unwrap();
    thread::spawn(move || {
        let mut held = Vec::new();
        for conn in listener.incoming().flatten() {
            let Ok((call, _)) = framing::recv_call(&conn) else {
                continue;
            };
            let replies = match call {
                call::Call::Start(_) => vec![
                    reply::Reply::Start(StartReply::default()),
                    reply::Reply::Exit(ExitNotice {
                        exit_code,
                        ..ExitNotice::default()
                    }),
                ],
                call::Call::Finish(_) | call::Call::Cleanup(_) => continue,
                _ => vec![reply::Reply::Empty(Empty {})],
            };
            for r in replies {
                let _ = framing::send_reply(&conn, r, &[]);
            }
            held.push(conn);
        }
    });
}

/// Supervise a build exiting with `exit_code` on an agent that drops
/// Finish and Cleanup, with `deadline`; then whether the next build
/// gets that agent.
fn next_build_gets_a_lost_agent(exit_code: i32, deadline: Option<u64>) -> bool {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("lost.sock");
    spawn_agent_dropping_finish(&socket, exit_code);
    let pack = fs::File::create(dir.path().join("pack")).unwrap();
    let log = fs::File::create(dir.path().join("build.log")).unwrap();
    let req = start_request("b1", "true".into(), vec![]);
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![socket]).unwrap();
    let mut lease = ctx.agents.lease().unwrap();
    let (leased, build) = lease
        .start(&req, &pack, &log, None, || false, || {})
        .unwrap();
    let st: ResumeState = serde_json::from_value(serde_json::json!({
        "dedupe_key": "key-b1",
        "build_id": "b1",
        "pid": build.pid,
        "spec": sandbox::SandboxSpec::default(),
        "deadline_unix": deadline,
        "agent_socket": &leased,
    }))
    .unwrap();
    let (task_ctx, build_dir) = (ctx.clone(), dir.path().to_path_buf());
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(supervise_agent(&task_ctx, &st, build_dir, &leased, build));
    });
    let fin = finished
        .recv_timeout(Duration::from_secs(30))
        .expect("the build is still supervised after 30 s");
    assert_eq!(fin.exit_code, 1, "{}", fin.error);
    drop(lease);
    ctx.agents.lease().is_some()
}

/// Where the build has a time limit, an agent that Finish found
/// unreachable may still be in that call: it is marked down for the
/// rescan, not handed to the next build. Without a limit it is
/// released, as before.
#[test]
fn an_agent_lost_in_finish_does_not_take_the_next_build() {
    let taken = next_build_gets_a_lost_agent(0, Some(unix_now() + 3600));
    assert!(!taken, "the lost agent took the next build");
    let taken = next_build_gets_a_lost_agent(0, None);
    assert!(taken, "with no limit the agent was not released");
}

/// A failed build gets no Finish: an agent lost in its Cleanup alone
/// is marked down too, where the build has a time limit.
#[test]
fn an_agent_lost_in_cleanup_does_not_take_the_next_build() {
    let taken = next_build_gets_a_lost_agent(1, Some(unix_now() + 3600));
    assert!(!taken, "the agent lost in Cleanup took the next build");
}

/// Marking down a socket the pool does not hold changes nothing: it is
/// not counted down, so the slot count cannot underflow.
#[test]
fn marking_down_a_socket_not_in_the_pool_changes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let pool = Pool::new(vec![dir.path().join("1.sock")], 1);
    let marked = pool.mark_down(&dir.path().join("other.sock"));
    assert!(!marked, "a socket not in the pool was marked down");
    assert_eq!((pool.room().capacity, pool.down_sockets().len()), (1, 0));
}
