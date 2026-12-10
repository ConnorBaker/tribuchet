//! Leases from the pool: their bounds, the agents they skip and the
//! waits a lease given back or an agent back wakes.

use super::*;

/// Only the agent's reply to Adopt is waited for a bounded time. The
/// lease it returns waits for the build's exit, however late. The
/// Start lease keeps no bound either, the connect's included.
#[test]
fn an_adopted_lease_has_no_bound() {
    let dir = tempfile::tempdir().unwrap();
    let (socket, pack_path) = spawn_test_agent(dir.path()).unwrap();
    let build_id = "00000000000000000000000000000004";
    let req = start_request(build_id, "true".into(), vec![]);
    let pack = fs::File::open(&pack_path).unwrap();
    let log = fs::File::create(dir.path().join("build.log")).unwrap();
    let started = AgentBuild::start(&socket, &req, &pack, &log, None).unwrap();
    let sends = started.conn.write_timeout().unwrap();
    assert_eq!(
        sends, None,
        "the Start lease keeps the connect's send bound"
    );
    assert_eq!(started.wait_exit().unwrap().exit_code, 0);
    let (adopted, _) = AgentBuild::adopt(&socket, build_id).unwrap();
    assert_eq!(adopted.conn.read_timeout().unwrap(), None);
    assert_eq!(adopted.conn.write_timeout().unwrap(), None);
    cleanup(&socket, build_id, None).unwrap();
}

/// A stopped socket unit's file, a missing socket and one that drops the
/// call unanswered (a failing agent service) are leased first. The build
/// skips them, setting each down, and starts on the live agent. A lease
/// whose start the agent refuses (Busy) keeps its agent.
#[test]
fn a_lease_skips_unreachable_agents() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (live, _) = spawn_test_agent(dir.path()).expect("agent");
    let stale = dir.path().join("stale.sock");
    drop(sockpath::bind(&stale).expect("bind"));
    let missing = dir.path().join("missing.sock");
    let dead = dir.path().join("dead.sock");
    let listener = sockpath::bind(&dead).expect("bind");
    thread::spawn(move || drop(listener.accept()));
    let sockets = vec![live.clone(), missing.clone(), stale.clone(), dead.clone()];
    let pool = Pool::new(sockets, 4);
    let build_id = "00000000000000000000000000000002";
    let first = start_on_thread(pool.lease().unwrap(), dir.path(), build_id, || false);
    let (first, started) = within(&first.0);
    let (socket, build) = started.expect("start");
    assert_eq!(
        (socket, build.wait_exit().expect("exit").exit_code),
        (live.clone(), 0)
    );
    assert_eq!(pool.down_sockets(), vec![dead, stale, missing]);
    drop(first);
    let busy = start_on_thread(pool.lease().unwrap(), dir.path(), build_id, || false);
    let (_busy, refused) = within(&busy.0);
    assert!(refused.is_err());
    let room = pool.room();
    assert_eq!((pool.idle_sockets().len(), room.capacity), (0, 1));
    cleanup(&live, build_id, None).expect("cleanup");
}

/// With no agent free a start looks at its cancel first: cancelled, it
/// fails, still counted.
#[test]
fn a_cancelled_start_with_no_agent_fails() {
    let dir = tempfile::tempdir().unwrap();
    spawn_test_agent(dir.path()).unwrap();
    let pool = Pool::new(vec![dir.path().join("down.sock")], 1);
    let id = "00000000000000000000000000000003";
    let (lease, started) =
        within(&start_on_thread(pool.lease().unwrap(), dir.path(), id, || true).0);
    assert_eq!(
        started.err().map(|e| chain(&e)).as_deref(),
        Some("build cancelled")
    );
    assert_eq!((pool.room().capacity, pool.room().leases), (0, 1));
    drop(lease);
}

/// A start waiting for an agent is woken by a probe that reaches its own
/// agent again (the rescan's), and starts there.
#[test]
fn a_waiting_start_wakes_for_an_agent_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    spawn_test_agent(dir.path()).expect("agent");
    let socket = dir.path().join("down.sock");
    let pool = Pool::new(vec![socket.clone()], 1);
    let id = "00000000000000000000000000000005";
    let (started, looks) = start_on_thread(pool.lease().unwrap(), dir.path(), id, || false);
    until_waiting(&looks);
    spawn_agent(&socket, dir.path().join("back")).expect("agent back");
    pool.probe_up(&socket);
    let (_lease, started) = within(&started);
    let (leased, build) = started.expect("start");
    assert_eq!(
        (leased, build.wait_exit().expect("exit").exit_code),
        (socket.clone(), 0)
    );
    cleanup(&socket, id, None).expect("cleanup");
}

/// A start waiting for an agent is woken by another build's lease given
/// back, and starts on its agent.
#[test]
fn a_waiting_start_wakes_for_a_lease_given_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (live, _) = spawn_test_agent(dir.path()).expect("agent");
    let missing = dir.path().join("missing.sock");
    let pool = Pool::new(vec![missing, live.clone()], 2);
    let other = pool.lease().unwrap();
    let id = "00000000000000000000000000000006";
    let (started, looks) = start_on_thread(pool.lease().unwrap(), dir.path(), id, || false);
    until_waiting(&looks);
    drop(other);
    let (_lease, started) = within(&started);
    let (leased, build) = started.expect("start");
    assert_eq!(
        (leased, build.wait_exit().expect("exit").exit_code),
        (live.clone(), 0)
    );
    cleanup(&live, id, None).expect("cleanup");
}
