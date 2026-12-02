use super::*;
use std::collections::HashMap;
use std::os::{fd::IntoRawFd, unix::net::UnixListener};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering, Ordering::SeqCst};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};
use std::{env, thread};

use sandbox_proto::agent::{Empty, StartReply};

use crate::errors::chain;
use crate::proto::BuildProfile;
use crate::tmpdir::pack_zstd_dir;
use crate::worker::build::supervise_agent;
use crate::worker::handoff::{EXPIRED, Handoffs};
use crate::worker::lease::{Lease, Pool};
use crate::worker::resume::ResumeState;
use crate::worker::{WorkerCtx, agent, build, sandbox, unix_now};
#[cfg(target_os = "linux")]
use crate::worker::sandbox::at_oom_score_1000;

#[cfg(target_os = "linux")]
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, bind, listen};

mod start;

/// A dev-mode agent: self-bound socket, same uid.
pub(in crate::worker) fn spawn_agent(socket: &Path, state_dir: PathBuf) -> Result<()> {
    let listener = sockpath::bind(socket)?;
    thread::spawn(move || {
        let _ = agent::run(&agent::Options {
            socket: None,
            listen_fd: Some(listener.into_raw_fd()),
            state_dir,
            worker_uid: None,
            uid_base: None,
            dedicated_uid: false,
        });
    });
    Ok(())
}

/// A dev-mode agent plus a staged tmp dir pack for it, shared by
/// the tests below.
pub(in crate::worker) fn spawn_test_agent(dir: &Path) -> Result<(PathBuf, PathBuf)> {
    let socket = dir.join("agent.sock");
    spawn_agent(&socket, dir.join("state"))?;
    // build dir carrying .attrs.json, like the client pack
    let build = dir.join("top/build");
    fs::create_dir_all(&build)?;
    fs::write(build.join(".attrs.json"), "{}")?;
    let pack_path = dir.join("top.tmpdir.zst");
    fs::write(&pack_path, pack_zstd_dir(&build)?)?;
    Ok((socket, pack_path))
}

pub(in crate::worker) fn start_request(
    build_id: &str,
    script: String,
    outputs: Vec<String>,
) -> StartRequest {
    StartRequest {
        build_id: build_id.into(),
        builder: "/bin/sh".into(),
        args: vec!["-c".into(), script],
        // A real assignment's env carries PATH; the scripts here
        // need it for mkdir.
        env: HashMap::from([
            ("NIX_BUILD_TOP".into(), "/build".into()),
            ("PATH".into(), env::var("PATH").unwrap_or_default()),
        ]),
        tmp_dir_in_sandbox: "/build".into(),
        profile: String::new(),
        sandbox_json: None,
        outputs,
        rpc_socket: None,
        memory_max_bytes: None,
    }
}

/// Full lifecycle against a real agent on the same uid, without a
/// seatbelt profile (not permitted inside the Nix build sandbox):
/// Start with a tmp dir tar, exit notice, Adopt of the finished
/// build, Finish, Cleanup.
#[test]
fn agent_runs_a_build_end_to_end() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (socket, pack_path) = spawn_test_agent(dir.path())?;
    let build_id = "0123456789abcdef0123456789abcdef";
    let output = dir.path().join("fake-output");
    let req = start_request(
        build_id,
        format!(
            "test -f .attrs.json || exit 2; \
             test \"$NIX_BUILD_TOP\" = \"$PWD\" || exit 3; \
             echo built; mkdir {out}; echo data > {out}/file",
            out = output.display()
        ),
        vec![output.to_string_lossy().into_owned()],
    );
    let log_path = dir.path().join("build.log");
    let log_w = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let build = AgentBuild::start(&socket, &req, &fs::File::open(&pack_path)?, &log_w, None)?;
    assert!(build.pid > 0);
    let exit = build.wait_exit()?;
    assert_eq!(exit.exit_code, 0);
    assert!(exit.peak_memory_bytes > 0, "no memory reported");

    let log = fs::read_to_string(&log_path)?;
    assert!(log.contains("built"), "log: {log}");

    let (_, exit) = AgentBuild::adopt(&socket, build_id)?;
    assert_eq!(exit, Some(0));

    finish(&socket, build_id, None)?;
    assert_eq!(fs::read_to_string(output.join("file"))?, "data\n");

    cleanup(&socket, build_id, None)?;
    assert!(!output.exists());
    assert!(!build.scratch_dir.exists());
    Ok(())
}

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

/// A start's lease and its outcome, from the thread it runs on.
pub(in crate::worker) type Started = mpsc::Receiver<(Lease, Result<(PathBuf, AgentBuild)>)>;

/// `lease` started on a thread of its own with the pack and log in `dir`.
/// `cancelled` is looked at under the pool's lock; the counter returned
/// counts the looks.
pub(in crate::worker) fn start_on_thread(
    mut lease: Lease,
    dir: &Path,
    build_id: &str,
    cancelled: impl Fn() -> bool + Send + 'static,
) -> (Started, Arc<AtomicUsize>) {
    let looks = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = mpsc::channel();
    let req = start_request(build_id, "true".into(), vec![]);
    let (dir, counter) = (dir.to_path_buf(), looks.clone());
    thread::spawn(move || {
        let pack = fs::File::open(dir.join("top.tmpdir.zst")).unwrap();
        let log = fs::File::create(dir.join("build.log")).unwrap();
        let look = || {
            counter.fetch_add(1, SeqCst);
            cancelled()
        };
        let started = lease.start(&req, &pack, &log, None, look, || {});
        let _ = tx.send((lease, started));
    });
    (rx, looks)
}

/// Until the start waits for an agent: its second look at its cancel is
/// the last step before the wait, under the pool's lock, which a wake
/// takes first; so a wake from now on reaches the wait. 30 s at most.
pub(in crate::worker) fn until_waiting(looks: &AtomicUsize) {
    let since = Instant::now();
    while looks.load(SeqCst) < 2 {
        assert!(
            since.elapsed() < Duration::from_secs(30),
            "no wait after 30 s"
        );
        thread::yield_now();
    }
}

/// What a start gives within 30 s: one no wake reaches fails the test
/// instead of hanging it.
pub(in crate::worker) fn within(started: &Started) -> (Lease, Result<(PathBuf, AgentBuild)>) {
    let started = started.recv_timeout(Duration::from_secs(30));
    started.expect("a start still waits after 30 s: no wake reached it")
}

/// A stopped socket unit's file, a missing socket and one that drops the
/// call unanswered (a failing agent service) are leased first. The build
/// skips them, setting each down, and starts on the live agent. A lease
/// whose start the agent refuses (Busy) keeps its agent.
#[test]
fn a_lease_skips_unreachable_agents() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (live, _) = spawn_test_agent(dir.path())?;
    let stale = dir.path().join("stale.sock");
    drop(sockpath::bind(&stale)?);
    let missing = dir.path().join("missing.sock");
    let dead = dir.path().join("dead.sock");
    let listener = sockpath::bind(&dead)?;
    thread::spawn(move || drop(listener.accept()));
    let sockets = vec![live.clone(), missing.clone(), stale.clone(), dead.clone()];
    let pool = Pool::new(sockets, 4);
    let build_id = "00000000000000000000000000000002";
    let first = start_on_thread(pool.lease().unwrap(), dir.path(), build_id, || false);
    let (first, started) = within(&first.0);
    let (socket, build) = started?;
    assert_eq!((socket, build.wait_exit()?.exit_code), (live.clone(), 0));
    assert_eq!(pool.down_sockets(), vec![dead, stale, missing]);
    drop(first);
    let busy = start_on_thread(pool.lease().unwrap(), dir.path(), build_id, || false);
    let (_busy, refused) = within(&busy.0);
    assert!(refused.is_err());
    let room = pool.room();
    assert_eq!((pool.idle_sockets().len(), room.capacity), (0, 1));
    cleanup(&live, build_id, None)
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
fn a_waiting_start_wakes_for_an_agent_back() -> Result<()> {
    let dir = tempfile::tempdir()?;
    spawn_test_agent(dir.path())?;
    let socket = dir.path().join("down.sock");
    let pool = Pool::new(vec![socket.clone()], 1);
    let id = "00000000000000000000000000000005";
    let (started, looks) = start_on_thread(pool.lease().unwrap(), dir.path(), id, || false);
    until_waiting(&looks);
    spawn_agent(&socket, dir.path().join("back"))?;
    pool.probe_up(&socket);
    let (_lease, started) = within(&started);
    let (leased, build) = started?;
    assert_eq!((leased, build.wait_exit()?.exit_code), (socket.clone(), 0));
    cleanup(&socket, id, None)
}

/// A start waiting for an agent is woken by another build's lease given
/// back, and starts on its agent.
#[test]
fn a_waiting_start_wakes_for_a_lease_given_back() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (live, _) = spawn_test_agent(dir.path())?;
    let missing = dir.path().join("missing.sock");
    let pool = Pool::new(vec![missing, live.clone()], 2);
    let other = pool.lease().unwrap();
    let id = "00000000000000000000000000000006";
    let (started, looks) = start_on_thread(pool.lease().unwrap(), dir.path(), id, || false);
    until_waiting(&looks);
    drop(other);
    let (_lease, started) = within(&started);
    let (leased, build) = started?;
    assert_eq!((leased, build.wait_exit()?.exit_code), (live.clone(), 0));
    cleanup(&live, id, None)
}

/// A build under supervision is ended for its timeout only once the
/// clock is past the deadline's second, never within it. The builder
/// ends by itself, failing, should nothing end it. What the arbiter
/// sampled of it is in its usage.
#[test]
fn a_supervised_build_outlasts_its_deadlines_second() {
    let dir = tempfile::tempdir().unwrap();
    let (socket, pack_path) = spawn_test_agent(dir.path()).unwrap();
    let build_id = "00000000000000000000000000000002";
    let req = start_request(build_id, "sleep 600; exit 3".into(), vec![]);
    let log_w = fs::File::create(dir.path().join("build.log")).unwrap();
    let pack = fs::File::open(&pack_path).unwrap();
    let mut build = AgentBuild::start(&socket, &req, &pack, &log_w, None).unwrap();
    // This agent's builds have no cgroup, so it sent no handle.
    build.freeze = Some(log_w.try_clone().unwrap());
    let st = ResumeState {
        dedupe_key: String::new(),
        build_id: build_id.into(),
        run: None,
        pid: build.pid,
        spec: sandbox::SandboxSpec::default(),
        started_unix: unix_now(),
        deadline_unix: Some(unix_now() + 1),
        max_silent_secs: 0,
        agent_socket: socket.clone(),
        producer: false,
    };
    let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
    // Whether the arbiter had the build and its handle at some point
    // of its supervision; the clock only ends a watch nothing ended.
    let done = AtomicBool::new(false);
    let until = st.deadline_unix.unwrap() + 600;
    let (fin, tracked) = thread::scope(|s| {
        let watch = s.spawn(|| {
            while !done.load(Ordering::Relaxed) && unix_now() < until {
                if ctx.arbiter.tracks(&st.dedupe_key) == Some(true)
                    && ctx.arbiter.sampled(&st.dedupe_key, 7)
                {
                    return true;
                }
                thread::yield_now();
            }
            false
        });
        let fin = build::supervise_agent(&ctx, &st, dir.path().into(), &socket, build);
        done.store(true, Ordering::Relaxed);
        (fin, watch.join().unwrap())
    });
    assert!(tracked, "the arbiter never had the build and its handle");
    assert_eq!(ctx.arbiter.tracks(&st.dedupe_key), None);
    let sampled = BuildProfile {
        running_usec: vec![0],
        cpu_usec: vec![7],
        runnable_milli: vec![1000],
        memory_bytes: vec![0],
    };
    assert_eq!(fin.usage.profile, Some(sampled.into()), "not in its usage");
    assert_eq!(fin.error, "build timed out");
    assert!(
        Some(unix_now()) > st.deadline_unix,
        "ended within its deadline's second"
    );
}

/// A build does not keep its agent's OOM score: started by an agent
/// at 1000, the builder runs at 0, and the agent is still at 1000
/// after the start. The agent is a thread of this process, whose
/// score is raised around the start. Where the kernel refuses 0 (a
/// floor above 0, which only a privileged process sets), the builder
/// must start all the same.
#[cfg(target_os = "linux")]
#[test]
fn a_build_does_not_keep_its_agents_oom_score() {
    let dir = tempfile::tempdir().unwrap();
    let (socket, pack_path) = spawn_test_agent(dir.path()).unwrap();
    let req = start_request(
        "00000000000000000000000000000002",
        "read -r adj </proc/self/oom_score_adj; echo adj=$adj; \
         [ \"$adj\" = 0 ] || ! (echo 0 >/proc/self/oom_score_adj) 2>/dev/null"
            .into(),
        vec![],
    );
    let log_path = dir.path().join("build.log");
    let log_w = fs::File::create(&log_path).unwrap();
    let pack = fs::File::open(&pack_path).unwrap();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        // unwrapped only once the earlier score is written back
        let (own, build) = at_oom_score_1000(|| {
            AgentBuild::start(&socket, &req, &pack, &log_w, None).map_err(|e| e.to_string())
        });
        let _ = tx.send((own, build.unwrap().wait_exit().unwrap().exit_code));
    });
    // bounds the Start reply and the exit notice together
    let (own, code) = rx
        .recv_timeout(Duration::from_mins(10))
        .expect("no answer from the agent");
    let log = fs::read_to_string(&log_path).unwrap();
    assert_eq!(code, 0, "the build kept its agent's score: {log}");
    assert_eq!(own, "1000", "the agent gave up its own score");
}

/// `call` on a socket whose listen queue is full (an agent stopped, or
/// accepting none), and whether the call was still waiting after
/// three times `within`: a guard then closes the listener, failing a
/// connect that waits instead of hanging the test.
#[cfg(target_os = "linux")]
fn on_a_full_queue<T>(within: Duration, call: impl FnOnce(&Path) -> T) -> (T, bool) {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("full.sock");
    let listener = rustix::net::socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::CLOEXEC,
        None,
    )
    .unwrap();
    bind(&listener, &SocketAddrUnix::new(&socket).unwrap()).unwrap();
    // Full once it holds more than 0 connections.
    listen(&listener, 0).unwrap();
    let _queued = sockpath::connect(&socket).unwrap();
    let (returned, wait) = mpsc::channel::<()>();
    let guard = thread::spawn(move || {
        let fired = wait.recv_timeout(3 * within).is_err();
        drop(listener);
        fired
    });
    let out = call(&socket);
    let _ = returned.send(());
    (out, guard.join().unwrap())
}

/// A call to an agent with a full listen queue fails before three
/// AGENT_ANSWER bounds, as unreachable and silent: Linux otherwise
/// waits in connect(2) until the queue has room.
#[cfg(target_os = "linux")]
#[test]
fn a_full_listen_queue_bounds_the_connect() {
    let (e, waited) = on_a_full_queue(AGENT_ANSWER, |s| current_build(s).unwrap_err());
    assert!(!waited, "connect waited: {}", chain(&e));
    assert!(silent(&e), "not silent: {}", chain(&e));
    assert!(unreachable(&e), "not unreachable: {}", chain(&e));
}

/// A held adoption's connect waits its own bound, not AGENT_ANSWER.
#[cfg(target_os = "linux")]
#[test]
fn a_held_adoption_connects_within_its_own_bound() {
    let within = Duration::from_secs(1);
    let adopt = |s: &Path| AgentBuild::adopt_within(s, "b1", within, |_| {}).err();
    let (failed, waited) = on_a_full_queue(within, adopt);
    let Some(e) = failed else {
        panic!("adopted from a full queue");
    };
    assert!(!waited, "adopt waited past its bound: {}", chain(&e));
    assert!(silent(&e), "adopt not silent: {}", chain(&e));
}

/// A handler that does nothing: SIGUSR1 then interrupts a blocked call.
#[cfg(target_os = "linux")]
extern "C" fn take_signal(_: libc::c_int) {}

/// `call`, its thread sent SIGUSR1 whenever it is found in connect(2),
/// and how many signals were sent.
#[cfg(target_os = "linux")]
fn signalling_connect<T>(call: impl FnOnce() -> T) -> (T, u32) {
    // SAFETY: the handler does nothing; the target thread outlives the
    // signaller, which is joined before this returns.
    let handler = take_signal as extern "C" fn(libc::c_int);
    let _ = unsafe { libc::signal(libc::SIGUSR1, handler as libc::sighandler_t) };
    let target = unsafe { libc::pthread_self() };
    let tid = rustix::thread::gettid().as_raw_nonzero();
    let state = format!("/proc/self/task/{tid}/syscall");
    let connect = libc::SYS_connect.to_string();
    let (stop, stopped) = mpsc::channel::<()>();
    let signaller = thread::spawn(move || {
        let mut sent = 0;
        while let Err(mpsc::TryRecvError::Empty) = stopped.try_recv() {
            let now = fs::read_to_string(&state).unwrap_or_default();
            if now.split_whitespace().next() == Some(connect.as_str()) {
                let _ = unsafe { libc::pthread_kill(target, libc::SIGUSR1) };
                sent += 1;
            }
            thread::sleep(Duration::from_millis(1));
        }
        sent
    });
    let out = call();
    drop(stop);
    (out, signaller.join().unwrap())
}

/// Signals taken while a connect waits on a full queue neither fail it
/// early nor stretch it past its bound.
#[cfg(target_os = "linux")]
#[test]
fn a_signal_does_not_cut_or_stretch_the_connect() {
    let within = Duration::from_secs(1);
    let adopt = |s: &Path| AgentBuild::adopt_within(s, "b1", within, |_| {}).err();
    let call = |s: &Path| signalling_connect(|| adopt(s));
    let ((failed, sent), waited) = on_a_full_queue(within, call);
    let Some(e) = failed else {
        panic!("adopted from a full queue");
    };
    assert!(sent > 0, "no signal reached the connect");
    assert!(!waited, "signal stretched the connect: {}", chain(&e));
    assert!(silent(&e), "signalled connect not silent: {}", chain(&e));
}

/// A Kill the agent takes and never answers fails within AGENT_ANSWER
/// instead of holding the build's supervision for ever.
#[test]
fn a_silent_agent_does_not_hold_a_kill() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("silent.sock");
    // Bound and never accepted: the call is taken, no reply comes.
    let _silent = sockpath::bind(&socket).unwrap();
    let (done, killed) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(kill(&socket, "b1"));
    });
    let killed = killed
        .recv_timeout(Duration::from_secs(30))
        .expect("kill still waits on the silent agent after 30 s");
    let Err(e) = killed else {
        panic!("a silent agent answered the kill");
    };
    assert!(unreachable(&e), "{}", chain(&e));
}

/// Finish or Cleanup on its own thread, to an agent bound at `name`
/// that takes the call and never answers. Dropping the listener closes
/// the connection.
fn call_silent_agent(
    dir: &Path,
    name: &str,
    call: fn(&Path, &str, Option<Duration>) -> Result<()>,
    within: Option<Duration>,
) -> (UnixListener, mpsc::Receiver<Result<()>>) {
    let socket = dir.join(name);
    let silent = sockpath::bind(&socket).unwrap();
    let (done, answered) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(call(&socket, "b1", within));
    });
    (silent, answered)
}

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
    let (leased, build) = lease.start(&req, &pack, &log, None, || false, || {}).unwrap();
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

/// The generated seatbelt profile, applied by a real agent: the
/// derivation env arrives, worker secrets are unreadable, writes
/// stay confined to the scratch dir and the declared output.
/// Skipped inside the Nix build sandbox (sandbox_init is not
/// permitted there); `nix develop -c cargo test` runs it.
#[cfg(target_os = "macos")]
#[test]
fn seatbelt_profile_confines_the_builder() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (socket, pack_path) = spawn_test_agent(dir.path())?;
    let build_id = "00000000000000000000000000000001";
    // Canonical paths: the profile's path filters only match
    // canonical paths and macOS temp dirs live under the /var
    // symlink. Real outputs are /nix/store paths, already canonical.
    let dir_path = dir.path().canonicalize()?;
    let output = dir_path.join("fake-output");
    let secret = dir_path.join("secret");
    fs::write(&secret, "key-material")?;
    let outside = dir_path.join("outside");
    let outputs = vec![output.to_string_lossy().into_owned()];
    let mut req = start_request(
        build_id,
        // Each escape attempt exits with its own code so a failure
        // names the broken rule.
        format!(
            "test \"$NIX_BUILD_TOP\" = \"$PWD\" || exit 3; \
             cat {secret} 2>/dev/null && exit 4; \
             echo escaped > {outside} 2>/dev/null && exit 5; \
             echo scratch > scratch-file || exit 6; \
             mkdir {out} && echo data > {out}/file",
            secret = secret.display(),
            outside = outside.display(),
            out = output.display()
        ),
        outputs.clone(),
    );
    req.profile = seatbelt_profile(&outputs, &[secret], false, false)?;
    let log_w = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir_path.join("build.log"))?;
    let build = AgentBuild::start(&socket, &req, &fs::File::open(&pack_path)?, &log_w, None)?;
    assert_eq!(build.wait_exit()?.exit_code, 0);
    assert!(!outside.exists());
    finish(&socket, build_id, None)?;
    assert_eq!(fs::read_to_string(output.join("file"))?, "data\n");
    cleanup(&socket, build_id, None)?;
    Ok(())
}

/// An agent whose build exits with `exit` a second after its Kill is
/// answered, as a builder that takes a moment to die.
fn spawn_agent_exiting_after_kill(socket: &Path, exit: ExitNotice) {
    let listener = sockpath::bind(socket).unwrap();
    thread::spawn(move || {
        let mut lease = None;
        for conn in listener.incoming().flatten() {
            let Ok((call, _)) = framing::recv_call(&conn) else {
                continue;
            };
            let reply = match call {
                call::Call::Start(_) => reply::Reply::Start(StartReply::default()),
                _ => reply::Reply::Empty(Empty {}),
            };
            let _ = framing::send_reply(&conn, reply, &[]);
            match call {
                call::Call::Start(_) => lease = Some(conn),
                call::Call::Kill(_) => {
                    let lease = lease.take();
                    thread::spawn(move || {
                        thread::sleep(Duration::from_secs(1));
                        if let Some(lease) = lease {
                            let _ = framing::send_reply(&lease, reply::Reply::Exit(exit), &[]);
                        }
                    });
                }
                _ => {}
            }
        }
    });
}

/// A killed build whose builder exits within AGENT_ANSWER of the kill
/// still reports what it used, such as an out-of-memory kill.
#[test]
fn a_killed_build_that_exits_keeps_its_usage() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("dying.sock");
    spawn_agent_exiting_after_kill(
        &socket,
        ExitNotice {
            exit_code: 137,
            peak_memory_bytes: 1 << 30,
            oom_killed: true,
            ..ExitNotice::default()
        },
    );
    let pack = fs::File::create(dir.path().join("pack")).unwrap();
    let log = fs::File::create(dir.path().join("build.log")).unwrap();
    let req = start_request("b1", "true".into(), vec![]);
    let build = AgentBuild::start(&socket, &req, &pack, &log, None).unwrap();
    // Its deadline has passed: it is killed at once.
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
        .expect("still waits on a killed builder after 30 s");
    assert_eq!(fin.error, "build timed out");
    let used = (fin.usage.peak_memory_bytes, fin.usage.oom_killed);
    assert_eq!(used, (1 << 30, true), "the killed build's usage was lost");
}

/// A producer's run whose listener reached no attach (here that of a
/// restarted worker, with no record of a handoff) is killed and reported
/// handoff_expired, with a handoff socket or without; its builder would
/// otherwise end by itself after 30 s, failing.
#[test]
fn a_producer_whose_listener_reached_no_attach_is_killed_as_expired() {
    for handoffs in [None, Some(Arc::new(Handoffs::default()))] {
        let dir = tempfile::tempdir().unwrap();
        let (socket, pack_path) = spawn_test_agent(dir.path()).unwrap();
        let build_id = "00000000000000000000000000000006";
        let req = start_request(build_id, "sleep 30; exit 3".into(), vec![]);
        let log_w = fs::File::create(dir.path().join("build.log")).unwrap();
        let pack = fs::File::open(&pack_path).unwrap();
        let build = AgentBuild::start(&socket, &req, &pack, &log_w, None).unwrap();
        let st = ResumeState {
            dedupe_key: "k".into(),
            build_id: build_id.into(),
            run: None,
            pid: build.pid,
            spec: sandbox::SandboxSpec::default(),
            started_unix: unix_now(),
            deadline_unix: None,
            max_silent_secs: 0,
            agent_socket: socket.clone(),
            producer: true,
        };
        let mut ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
        Arc::get_mut(&mut ctx).unwrap().handoffs = handoffs;
        let fin = build::supervise_agent(&ctx, &st, dir.path().into(), &socket, build);
        assert!(fin.handoff_expired, "not an expiry: {}", fin.error);
        assert_eq!(fin.error, EXPIRED, "the run's error");
    }
}
