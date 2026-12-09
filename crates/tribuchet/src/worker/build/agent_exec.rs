//! Build execution on the per-uid agents.
//!
//! Both platforms lease one agent per build; the platform difference
//! is confined to the StartRequest: macOS sends a seatbelt profile,
//! Linux the serialized sandbox spec the agent runs the setup stage
//! with.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{self, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::validate::rpc_socket;
use super::{ActiveBuild, pack_outputs, unix_now};
use crate::errors::{Result, chain, err_ctx, err_msg};
use crate::fsutil::io_ctx;
use crate::proto::WorkerMessage;
use crate::tmpdir::pack_zstd_dir;
#[cfg(target_os = "linux")]
use crate::worker::caps::requires_uid_range;
#[cfg(target_os = "macos")]
use crate::worker::caps::requires_uid_range;
use crate::worker::lease::Lease;
use crate::worker::logtail::tail_log;
use crate::worker::resume::{FinishedBuild, ResumeState, Usage, persist_finished};
use crate::worker::{WorkerCtx, agents, caps, frozen, handoff, sandbox};

#[cfg(test)]
mod wait_note_tests;

impl ActiveBuild {
    /// Lease a per-uid agent and run the build there. The agent
    /// unpacks the tmp dir into its own scratch dir, confines and owns
    /// the builder process. The worker tails the log fd, polls its
    /// abort conditions, and packs the outputs once the agent made
    /// them readable.
    pub(in crate::worker) fn execute(
        &self,
        lease: &mut Lease,
        out_tx: &mpsc::Sender<WorkerMessage>,
        timeout: Option<Duration>,
    ) -> Result<FinishedBuild> {
        // Whoever handed it out, and before an output there is reused.
        caps::refuse_rootless(&self.assignment).map_err(err_msg)?;
        // Network only in a network of its own, which a macOS worker has
        // none of, reused outputs or not; Linux refuses in sandbox::prepare
        // and reuses no outputs.
        #[cfg(target_os = "macos")]
        let reuse = sandbox::reused(
            &self.assignment,
            &self.dir.join("top/build"),
            self.ctx.fod_isolation,
            self.reuse_outputs,
        )?;
        #[cfg(target_os = "linux")]
        let reuse = self.reuse_outputs;
        #[cfg(target_os = "macos")]
        if requires_uid_range(&self.assignment) {
            return Err(err_msg(
                "the uid-range feature is only supported on Linux workers",
            ));
        }
        if reuse {
            return Ok(self.finish_reused());
        }
        self.execute_on_agent(lease, out_tx, timeout)
    }

    /// Pack existing outputs without running a builder. Agent cleanup
    /// is skipped since it would delete them.
    fn finish_reused(&self) -> FinishedBuild {
        let spec = sandbox::SandboxSpec {
            outputs: self.assignment.outputs.values().cloned().collect(),
            store_inputs: self.input_list(),
            ..sandbox::SandboxSpec::default()
        };
        let deadline = Some(Instant::now() + Duration::from_mins(10));
        let (exit_code, error, outputs) = match pack_outputs(&self.dir, &spec, None, deadline) {
            Ok(o) => (0, String::new(), o),
            Err(e) => (1, chain(&e), vec![]),
        };
        FinishedBuild {
            exit_code,
            usage: Usage::default(),
            error,
            outputs,
            dir: self.dir.clone(),
            finished_at: Instant::now(),
            handoff_expired: false,
        }
    }

    fn execute_on_agent(
        &self,
        lease: &mut Lease,
        out_tx: &mpsc::Sender<WorkerMessage>,
        timeout: Option<Duration>,
    ) -> Result<FinishedBuild> {
        let a = &self.assignment;
        // A producer gets a socket to its client's store, served only
        // where a handoff socket hands its listener on, and packs no
        // outputs: it submits them to the client itself.
        let rpc_socket = rpc_socket(a).map_err(err_msg)?;
        let handoffs = self.ctx.handoffs.as_ref().filter(|_| rpc_socket.is_some());
        if rpc_socket.is_some() && handoffs.is_none() {
            return Ok(self.unfetchable());
        }
        let outputs: Vec<String> = match rpc_socket {
            Some(_) => Vec::new(),
            None => a.outputs.values().cloned().collect(),
        };
        // The agent-side confinement of the builder: a seatbelt
        // profile on macOS, the namespace sandbox spec on Linux. The
        // spec doubles as the packing/resume state, so the Linux one
        // carries the full input and network configuration.
        #[cfg(target_os = "macos")]
        let (profile, sandbox_json, spec) = (
            if self.ctx.sandbox {
                agents::seatbelt_profile(&outputs, &self.ctx.secret_paths, a.local_networking)?
            } else {
                String::new()
            },
            None,
            sandbox::SandboxSpec {
                outputs: outputs.clone(),
                store_inputs: self.input_list(),
                ..sandbox::SandboxSpec::default()
            },
        );
        #[cfg(target_os = "linux")]
        let (profile, sandbox_json, mut spec) = {
            let mut spec = self.build_spec()?;
            spec.outputs.clone_from(&outputs);
            (String::new(), Some(serde_json::to_string(&spec)?), spec)
        };
        let req = self.start_request(profile, sandbox_json, outputs, rpc_socket.clone())?;
        // The builder writes dir/build.log directly through this fd.
        let log_w = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("build.log"))?;
        let started = lease.start(
            &req,
            &fs::File::open(self.dir.join("top.tmpdir.zst"))
                .map_err(io_ctx("opening", &self.dir.join("top.tmpdir.zst")))?,
            &log_w,
            timeout,
            || self.ctx.cancelled.lock().unwrap().remove(&a.dedupe_key),
            || self.tell_waiting(),
        );
        self.ctx.wait_for_agent(&a.dedupe_key, false);
        let (socket, mut build) = started.map_err(|e| *e)?;
        drop(log_w);
        if let Some(handoffs) = handoffs {
            let listener = (build.listener.take())
                .ok_or_else(|| err_msg("the agent sent no listener for the producer's socket"))?;
            handoffs.ready(&a.dedupe_key, &a.handoff_token, listener, &self.dir);
        }
        tracing::info!(
            id = a.build_id,
            pid = build.pid,
            agent = %socket.display(),
            scratch = %build.scratch_dir.display(),
            "builder started on agent"
        );
        // The agent placed the sandbox root in its scratch dir; record
        // it so packing and adopted supervision find the outputs.
        #[cfg(target_os = "linux")]
        {
            spec.root = build
                .scratch_dir
                .parent()
                .unwrap_or(&build.scratch_dir)
                .join("root");
        }

        let log_done = Arc::new(atomic::AtomicBool::new(false));
        let tailer = self.tail(out_tx, &log_done);
        // From here a restarted worker can re-adopt the build from
        // its agent.
        let started_unix = unix_now();
        let resume = ResumeState {
            dedupe_key: a.dedupe_key.clone(),
            build_id: a.build_id.clone(),
            run: a.run,
            pid: build.pid,
            spec,
            started_unix,
            deadline_unix: deadline_at(started_unix, timeout, a.timeout_secs),
            max_silent_secs: a.max_silent_secs,
            agent_socket: socket.clone(),
            producer: rpc_socket.is_some(),
        };
        if let Err(e) = resume.persist(&self.dir) {
            tracing::warn!(id = a.build_id, "persisting resume state: {}", chain(&e));
        }
        let fin = supervise_agent(&self.ctx, &resume, self.dir.clone(), &socket, build);
        log_done.store(true, Ordering::Relaxed);
        let _ = tailer.join();
        Ok(fin)
    }

    /// The agent's Start request for this build, its staged tmp dir packed
    /// again: the agent unpacks it into its own scratch dir, since the
    /// worker's copy is not agent-writable.
    fn start_request(
        &self,
        profile: String,
        sandbox_json: Option<String>,
        outputs: Vec<String>,
        rpc_socket: Option<String>,
    ) -> Result<sandbox_proto::agent::StartRequest> {
        let a = &self.assignment;
        fs::write(
            self.dir.join("top.tmpdir.zst"),
            pack_zstd_dir(&self.dir.join("top/build"))?,
        )?;
        Ok(sandbox_proto::agent::StartRequest {
            build_id: a.build_id.clone(),
            builder: a.builder.clone(),
            args: a.args.clone(),
            env: a.env.clone().into_iter().collect(),
            tmp_dir_in_sandbox: a.tmp_dir_in_sandbox.clone(),
            profile,
            sandbox_json,
            outputs,
            memory_max_bytes: self.ctx.build_memory_max_bytes,
            rpc_socket,
        })
    }

    /// The thread that sends the build's log to `out_tx` until `log_done`.
    fn tail(
        &self,
        out_tx: &mpsc::Sender<WorkerMessage>,
        log_done: &Arc<atomic::AtomicBool>,
    ) -> thread::JoinHandle<()> {
        let tx = out_tx.clone();
        let build_id = self.assignment.build_id.clone();
        let log_done = log_done.clone();
        let dir = self.dir.clone();
        thread::spawn(move || {
            tail_log(&dir, &build_id, &tx, || log_done.load(Ordering::Relaxed));
        })
    }

    /// No agent is free or reachable: say so, here and to the client,
    /// once to each session that holds the build while it waits; here,
    /// which of the two (agent_wait, of `slots`).
    fn tell_waiting(&self) {
        let a = &self.assignment;
        let room = self.ctx.agents.room();
        tracing::warn!(
            id = a.build_id,
            slots = room.capacity,
            agent_wait = room.wait(false),
            "no build agent free or reachable; waiting"
        );
        self.ctx.wait_for_agent(&a.dedupe_key, true);
    }

    /// A producer's run on a worker with no handoff socket: no attach can
    /// fetch its listener here, so it ends at once, a loss, as an expiry.
    fn unfetchable(&self) -> FinishedBuild {
        FinishedBuild {
            exit_code: 1,
            usage: Usage::default(),
            error: handoff::NO_SUCH_RUN.into(),
            outputs: vec![],
            dir: self.dir.clone(),
            finished_at: Instant::now(),
            handoff_expired: true,
        }
    }

    /// The Linux sandbox spec sent with the StartRequest. The agent
    /// fills in its scratch paths, user namespace and uid block before
    /// spawning the setup stage with it.
    #[cfg(target_os = "linux")]
    fn build_spec(&self) -> Result<sandbox::SandboxSpec> {
        let a = &self.assignment;
        let uid_count = if requires_uid_range(a) { 65536 } else { 1 };
        let spec = sandbox::prepare(
            a,
            &self.dir,
            &self.input_list(),
            &sandbox::PrepareOpts {
                bin_sh: self.ctx.sandbox_bin_sh.as_deref(),
                secrets: &self.ctx.secret_paths,
                leased_userns: None,
                leased_uid_count: Some(uid_count),
                emulator: self.ctx.emulators.get(&a.system).map(PathBuf::as_path),
                net_isolation: self.ctx.fod_isolation,
                net_policy: self.ctx.fod_network.clone(),
            },
        )?;
        tracing::info!(
            id = a.build_id,
            fixed_output = a.fixed_output,
            network = spec.network,
            net_isolation = spec.net_isolation,
            "sandbox network decision"
        );
        Ok(spec)
    }
}

/// When a build started at `now_unix` has run out the lesser of the
/// worker's `timeout` and the one its client `asked` for (limit); none
/// where neither sets a limit.
fn deadline_at(now_unix: u64, timeout: Option<Duration>, asked: u64) -> Option<u64> {
    let t = limit(timeout.unwrap_or_default(), asked);
    (!t.is_zero()).then(|| now_unix + t.as_secs())
}

/// Whether a build has run out its time, `frozen` left out
/// (past_deadline); never without a deadline.
fn ran_out(deadline_unix: Option<u64>, now_unix: u64, frozen: Duration) -> bool {
    deadline_unix.is_some_and(|d| past_deadline(d, now_unix, frozen))
}

/// How long a finished build's outputs may take to pack: what is left
/// of the build's time, the deadline moved on by its `frozen` time as
/// for the timeout itself, ten minutes at least; no limit without a
/// deadline.
fn packing_time(deadline_unix: Option<u64>, now_unix: u64, frozen: Duration) -> Option<Duration> {
    let deadline_unix = deadline_unix?.saturating_add(frozen.as_secs());
    let left = Duration::from_secs(deadline_unix.saturating_sub(now_unix));
    Some(left.max(Duration::from_mins(10)))
}

/// How long Cleanup of an orphaned build may take: it has no record,
/// so no deadline; it gets the packing time of a build started now,
/// never less than a recorded build would. None without a limit.
pub(in crate::worker) fn orphan_cleanup_time(limit: Option<Duration>) -> Option<Duration> {
    let now = unix_now();
    packing_time(deadline_at(now, limit, 0), now, Duration::ZERO)
}

#[cfg(test)]
#[path = "no_limit_tests.rs"]
mod no_limit_tests;

/// Wait out a build running on an agent (fresh or re-adopted), pack
/// its outputs, and have the agent clean up. Driven off the persisted
/// `ResumeState` so fresh and adopted builds share one path.
pub(in crate::worker) fn supervise_agent(
    ctx: &WorkerCtx,
    st: &ResumeState,
    dir: PathBuf,
    socket: &Path,
    mut build: agents::AgentBuild,
) -> FinishedBuild {
    let log_path = dir.join("build.log");
    let mut tracking = frozen::track(st);
    let arbitrated = ctx.arbiter.track(st, build.freeze.take());
    let max_silent = limit(ctx.max_silent_time, st.max_silent_secs);
    // The exit notice arrives on the lease connection. Wait for it on
    // its own thread so the abort conditions keep being polled.
    let build = Arc::new(build);
    let waiter = thread::spawn({
        let build = build.clone();
        move || build.wait_exit()
    });
    // Set at the kill: from then the builder has AGENT_ANSWER to exit,
    // or the worker stops waiting and the build fails.
    let mut killed: Option<Instant> = None;
    let (mut aborted, mut expired): (Option<String>, bool) = (None, false);
    let mut silence = Silence::default();
    while !waiter.is_finished() {
        if aborted.is_none() {
            let frozen = tracking.frozen();
            let timed_out = ran_out(st.deadline_unix, unix_now(), frozen)
                .then(|| "build timed out".to_string());
            let silent = silence.observe(&log_path, Instant::now(), frozen);
            let silent = (!max_silent.is_zero() && silent > max_silent)
                .then(|| format!("build produced no output for {}s", max_silent.as_secs()));
            // A producer's listener that reached no attach.
            let lapsed = st.producer
                && (ctx.handoffs.as_ref()).is_none_or(|h| h.lapsed(&st.dedupe_key, &dir));
            let reason = ctx.abort_reason(&st.dedupe_key, &log_path, timed_out, silent);
            if let Some(r) = lapsed.then(|| handoff::EXPIRED.to_owned()).or(reason) {
                (aborted, expired) = (Some(r), lapsed);
                if let Err(e) = agents::kill(socket, &st.build_id) {
                    tracing::warn!(
                        id = st.build_id,
                        "killing the build via its agent: {}",
                        chain(&e)
                    );
                }
                killed = Some(Instant::now());
            }
        } else if killed.is_some_and(|at| at.elapsed() >= agents::AGENT_ANSWER) {
            tracing::warn!(
                id = st.build_id,
                "the builder did not exit after its kill; the build fails"
            );
            build.close();
            killed = None;
        }
        thread::sleep(Duration::from_millis(200));
    }
    let (code, mut usage): (_, Usage) = match waiter.join() {
        Ok(Ok(n)) => (n.exit_code, n.into()),
        Ok(Err(e)) => {
            aborted.get_or_insert(format!("agent connection lost: {}", chain(&e)));
            (1, Usage::default())
        }
        Err(_) => {
            aborted.get_or_insert("agent wait thread panicked".into());
            (1, Usage::default())
        }
    };
    usage.profile = arbitrated.profile().map(Into::into);
    tracing::info!(id = st.build_id, exit_code = code, aborted = ?aborted, "builder finished");
    // Set when a bounded Finish or Cleanup found the agent unreachable:
    // it may still be in that call, so it must not take the next build.
    let mut hung = false;
    let (exit_code, error, outputs) = if let Some(reason) = aborted {
        (1, reason, vec![])
    } else if code != 0 {
        // A Linux setup-stage failure leaves its message under the
        // sandbox root; a plain builder failure leaves none.
        #[cfg(target_os = "linux")]
        let detail = sandbox::setup_error_detail(&st.spec).unwrap_or_default();
        #[cfg(target_os = "macos")]
        let detail = String::new();
        (code, detail, vec![])
    } else {
        // Finish makes the outputs (at their real store paths on
        // macOS, under the sandbox root on Linux) readable for
        // packing.
        let within = packing_time(st.deadline_unix, unix_now(), tracking.frozen());
        let deadline = within.map(|t| Instant::now() + t);
        let finished = agents::finish(socket, &st.build_id, within);
        hung = within.is_some() && finished.as_ref().is_err_and(agents::unreachable);
        let packed = finished
            .map_err(err_ctx("finishing the build on its agent"))
            .and_then(|()| pack_outputs(&dir, &st.spec, None, deadline));
        match packed {
            Ok(o) => (0, String::new(), o),
            Err(e) => (1, chain(&e), vec![]),
        }
    };
    let mut fin = FinishedBuild {
        exit_code,
        usage,
        error,
        outputs,
        dir,
        finished_at: Instant::now(),
        handoff_expired: expired,
    };
    // On disk before the agent forgets the build: a worker stopped
    // during Cleanup leaves a result to deliver, not a running build
    // that no agent has.
    persist_finished(&st.dedupe_key, (&st.build_id, st.run), &fin);
    // The agent removes its scratch dir and the scratch outputs
    // (packing above already read them) and forgets the build, within
    // the packing time where the build has a limit.
    let within = packing_time(st.deadline_unix, unix_now(), tracking.frozen());
    hung |= agents::retire(socket, &st.build_id, within, "agent cleanup");
    // A hung agent goes to the rescan once its lease ends, which
    // returns it once it answers; any other is free for the next build.
    if hung {
        ctx.agents.down_at_end(socket);
    }
    // An undelivered result is kept for a fixed time from here.
    fin.finished_at = Instant::now();
    fin
}

/// A build's limit: the lesser of the worker's own and the one its client
/// asked for (Nix's, through attach and the hub); a 0 leaves the other.
fn limit(own: Duration, asked: u64) -> Duration {
    let asked = Duration::from_secs(asked);
    if own.is_zero() || (!asked.is_zero() && asked < own) {
        asked
    } else {
        own
    }
}

/// Whether a build has run out its timeout. `deadline_unix` is its start
/// plus the timeout, both in whole seconds of the wall clock, so the
/// start's fraction of a second is lost: only past that second has the
/// whole timeout run, which ends a build up to a second late, never early.
/// Only running time counts toward it, so the time the build spent frozen
/// moves the deadline on, a part of a second as a whole one.
fn past_deadline(deadline_unix: u64, now_unix: u64, frozen: Duration) -> bool {
    let frozen = frozen.as_secs() + u64::from(frozen.subsec_nanos() > 0);
    now_unix > deadline_unix.saturating_add(frozen)
}

/// A build's silence, for max-silent-time: the running time since its log
/// last grew, the time it was frozen left out. It starts at the first
/// look, so a silence restarts once per worker restart (an adopted build's
/// earlier freezes cannot be told from its silence). Read each supervision
/// tick, so to 200 ms.
#[derive(Default)]
struct Silence {
    /// The log's size at the last look.
    seen: u64,
    /// When it last grew, and the build's frozen time then.
    output: Option<(Instant, Duration)>,
}

impl Silence {
    /// The silence at `now`, `frozen` being the build's frozen time then.
    fn observe(&mut self, log: &Path, now: Instant, frozen: Duration) -> Duration {
        let Ok(meta) = fs::metadata(log) else {
            return Duration::ZERO;
        };
        if self.output.is_none() || meta.len() != self.seen {
            self.output = Some((now, frozen));
        }
        self.seen = meta.len();
        let (at, then) = self.output.unwrap_or((now, frozen));
        now.saturating_duration_since(at)
            .saturating_sub(frozen.saturating_sub(then))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::time::SystemTime;

    use super::*;

    /// Silence is the running time since the log last grew, from the first
    /// look: time frozen does not add to it, and a log last written before
    /// that look (an adopted build's) starts it then. The looks are on a
    /// paused clock, moved on by hand.
    #[tokio::test(start_paused = true)]
    async fn silence_is_running_time_since_the_log_last_grew() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("build.log");
        fs::write(&log, "started\n").unwrap();
        fs::File::options()
            .append(true)
            .open(&log)
            .unwrap()
            .set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(1))
            .unwrap();
        let secs = Duration::from_secs;
        let mut s = Silence::default();
        let mut was = 0;
        for (t, frozen, append, silent, what) in [
            (0, 0, "", 0, "a log written before the first look"),
            (5, 0, "", 5, "silent since the first look"),
            (10, 3, "", 7, "frozen time added to it"),
            (11, 3, "\n", 0, "output did not end it"),
            (13, 4, "", 1, "silent since the output"),
        ] {
            tokio::time::advance(secs(t - was)).await;
            was = t;
            let mut f = fs::File::options().append(true).open(&log).unwrap();
            f.write_all(append.as_bytes()).unwrap();
            let now = tokio::time::Instant::now().into_std();
            assert_eq!(s.observe(&log, now, secs(frozen)), secs(silent), "{what}");
        }
    }

    /// A build that exits at its deadline after an hour frozen still has
    /// that hour to pack its outputs; one never frozen has 10 minutes.
    #[test]
    fn a_frozen_build_keeps_its_frozen_time_to_pack() {
        let secs = Duration::from_secs;
        let pack = |now, frozen| packing_time(Some(1100), now, secs(frozen));
        assert_eq!(pack(1100, 3600), Some(secs(3600)), "frozen an hour");
        assert_eq!(pack(1100, 0), Some(secs(600)), "never frozen");
        assert_eq!(pack(4000, 3600), Some(secs(700)), "frozen, later");
    }

    /// A build's limit is the lesser of the worker's own and its client's;
    /// a 0 leaves the other, as from a client or hub predating the fields.
    #[test]
    fn a_build_is_limited_by_the_lesser_of_the_workers_and_its_clients() {
        for (own, asked, lesser) in [
            (600, 0, 600),
            (600, 60, 60),
            (60, 600, 60),
            (0, 60, 60),
            (0, 0, 0),
        ] {
            let secs = Duration::from_secs;
            assert_eq!(limit(secs(own), asked), secs(lesser), "{own} {asked}");
        }
    }

    /// A timeout of 5 s does not end a build before 5 s have passed,
    /// whatever fraction of a second its builder started at, and ends it
    /// once 6 s have.
    #[test]
    fn a_timeout_does_not_end_a_build_early() {
        let frozen = Duration::ZERO;
        for start_ms in [1_000_000, 1_000_001, 1_000_500, 1_000_999] {
            let deadline_unix = start_ms / 1000 + 5;
            let past = |ran_ms| past_deadline(deadline_unix, (start_ms + ran_ms) / 1000, frozen);
            assert!(!past(4_999), "ended early, started at {start_ms} ms");
            assert!(past(6_000), "not ended, started at {start_ms} ms");
        }
    }

    /// A build whose deadline is 1100 and which was frozen for 30 s has run
    /// out its timeout once the clock is past 1130; a part of a second more
    /// frozen moves that on by a whole one, so the build is not ended early.
    #[test]
    fn frozen_time_moves_the_deadline_on() {
        assert!(!past_deadline(1100, 1130, Duration::from_secs(30)));
        assert!(past_deadline(1100, 1131, Duration::from_secs(30)));
        assert!(!past_deadline(1100, 1131, Duration::from_millis(30_001)));
    }
}
