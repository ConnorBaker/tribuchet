//! Finished-result persistence and delivery: results survive worker
//! restarts and dropped hub sessions until the hub acknowledges them.

#[cfg(test)]
mod result_gone;

use std::collections::HashSet;
use std::fs;
use std::io;
use std::mem;
use std::os::unix::fs::FileExt;
use std::os::unix::net::UnixStream;
use std::panic;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use tokio::sync::mpsc;

use super::BuildState;
use crate::chunker::parse_hashes;
use crate::chunkio;
use crate::chunkstore::Hash;
use crate::errors::{Error, Result, chain, err_msg};
use crate::fsutil::io_ctx;
use crate::proto::{
    BuildProfile, BuildResult, BuildUsage, ChunkFrame, Manifest, ResultGone, RunId, Started,
    WorkerMessage, worker_message,
};
use crate::worker::build::ActiveBuild;
use crate::worker::lease::Lease;
use crate::worker::logtail::LogTail;
use crate::worker::{CANCELLED, WorkerCtx, msg, remove_build_dir};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod started_tests;

/// Forget finished builds nobody resumed. Without a client
/// resubmitting (it gave up or died), the result has no taker; the
/// entry would otherwise pin the build dir forever. A result the hub
/// may still ask for (`awaited`) is kept; the TTL runs from its finish
/// or from when the hub stopped awaiting it, whichever is later.
pub(in crate::worker) fn spawn_resumable_reaper(ctx: Arc<WorkerCtx>) {
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_mins(1)).await;
            // Removing files blocks: keep it off the runtime's workers.
            let ctx = ctx.clone();
            tokio::task::spawn_blocking(move || reap(&ctx));
        }
    });
}

/// The dir of `e`'s result if nobody resumed it in time, the hub no
/// longer awaits it, and nothing reads it: TTL from its finish or from
/// when the hub stopped awaiting it, whichever is later.
fn expired(e: &ResumableBuild) -> Option<&PathBuf> {
    const TTL: Duration = Duration::from_mins(5);
    let fin = e.finished.as_ref()?;
    let since = e.released.map_or(fin.finished_at, |r| r.max(fin.finished_at));
    let idle = !e.delivering && !e.awaited && Arc::strong_count(fin) == 1;
    (idle && since.elapsed() > TTL).then_some(&fin.dir)
}

/// Drop the expired results. Each one's state.json goes before its key:
/// the hub, told by the next heartbeat without the key, may run the build
/// again under the same build id, which a worker adopting from that state
/// would take for this result. One whose state.json stays keeps its key
/// and dir until a later round; so does one a delivery reads meanwhile.
fn reap(ctx: &WorkerCtx) {
    let candidates: Vec<(String, PathBuf)> = ctx
        .resumable
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(key, e)| Some((key.clone(), expired(e)?.clone())))
        .collect();
    for (key, dir) in candidates {
        if !unrecord(&dir) {
            tracing::warn!(key, "keeping an undelivered result whose state.json stays");
            continue;
        }
        {
            let mut map = ctx.resumable.lock().unwrap();
            if map.get(&key).and_then(expired) != Some(&dir) {
                continue;
            }
            map.remove(&key);
        }
        remove_build_dir(&dir);
        tracing::warn!(
            key,
            "dropping undelivered build result (no resume within TTL)"
        );
    }
}

/// Remove `dir`'s state.json, which a restarted worker adopts its build
/// from. False if it is still there.
fn unrecord(dir: &Path) -> bool {
    let gone = fs::remove_file(dir.join("state.json"));
    gone.map_or_else(|e| e.kind() == io::ErrorKind::NotFound, |()| true)
}

/// A build past staging: running, or finished with its result not yet
/// delivered to any hub. Keyed by the assignment's dedupe_key, which
/// survives hub restarts (build ids do not).
#[derive(Default)]
pub(in crate::worker) struct ResumableBuild {
    /// From the latest assignment; result messages carry this id.
    pub(in crate::worker) build_id: String,
    /// The run: the assignment it started for numbered it, and a later one
    /// that adopts it stands for it. None if a hub predating run ids sent it.
    pub(in crate::worker) run: Option<RunId>,
    /// Sender of the session that issued that assignment. Kept here,
    /// not captured by the build thread: the session alive when the
    /// build *finishes* may not be the one that assigned it. None for
    /// a freshly re-adopted build no session has assigned yet.
    pub(in crate::worker) out_tx: Option<mpsc::Sender<WorkerMessage>>,
    /// The hub may still ask for the result. Set by an assignment;
    /// cleared by the hub's Cancel and when that session returns.
    pub(in crate::worker) awaited: bool,
    /// When `awaited` was last cleared (release).
    pub(in crate::worker) released: Option<Instant>,
    pub(in crate::worker) finished: Option<Arc<FinishedBuild>>,
    /// Held for its agent (resume::wait_for_agent), with the Adopt call
    /// it waits on, which a cancel takes and shuts down to wake it.
    pub(in crate::worker) adopting: bool,
    pub(in crate::worker) adopt_call: Option<UnixStream>,
    /// A delivery is in flight; a concurrent re-assignment must not
    /// start a second one.
    pub(in crate::worker) delivering: bool,
    /// The number of its latest adoption by an assignment, unique in the
    /// worker (adopt_assignment); 0 for the one it was registered under.
    pub(in crate::worker) adoption: u64,
    /// Its result was delivered to its latest adoption (or registration).
    pub(in crate::worker) delivered: bool,
    /// Its latest adoption's assignment has not asked yet (after
    /// Resumed): nothing is delivered to it until then (try_deliver).
    pub(in crate::worker) resuming: bool,
    /// Build dir holding build.log, for log replay on resume.
    pub(in crate::worker) dir: PathBuf,
    /// Replays the log to the resumed session; joined before the
    /// result is delivered so logs arrive first.
    pub(in crate::worker) log_tail: Option<LogTail>,
    /// The hub cancelled the run, which has not ended
    /// (session::handle_cancel); an assignment voids that while the
    /// run's loop has not taken the flag (adopt_assignment).
    pub(in crate::worker) cancelled: bool,
    /// It waits for a build agent (WorkerCtx::wait_for_agent).
    pub(in crate::worker) waiting_for_agent: bool,
    /// The number of its latest wait's start or end or takeover during a
    /// wait, unique in the worker: a note is told for it only (tell_wait).
    pub(in crate::worker) wait: u64,
    /// The hub's name for this worker, from the latest assignment.
    pub(in crate::worker) worker_name: String,
}

impl ResumableBuild {
    /// Register a launched build under `key`. A finished run it replaces
    /// (one killed for a cancel) is no result: its dir goes. An unfinished
    /// one's goes as its kill records it (record_finished). Runs in a
    /// tokio runtime.
    pub(in crate::worker) fn launch(ctx: &Arc<WorkerCtx>, key: String, e: Self) {
        let old = ctx.resumable.lock().unwrap().insert(key, e);
        if let Some(old) = old.filter(|o| o.finished.is_some()) {
            tokio::task::spawn_blocking(move || remove_build_dir(&old.dir));
        }
    }

    /// Register a build of no numbered run (a hub predating run ids).
    #[cfg(test)]
    pub(in crate::worker) fn insert(
        ctx: &Arc<WorkerCtx>,
        key: String,
        build_id: String,
        dir: PathBuf,
        finished: Option<FinishedBuild>,
    ) {
        Self::insert_run(ctx, key, (build_id, None), dir, finished);
    }

    /// Register a build no session has assigned yet.
    pub(in crate::worker) fn insert_run(
        ctx: &Arc<WorkerCtx>,
        key: String,
        (build_id, run): (String, Option<RunId>),
        dir: PathBuf,
        finished: Option<FinishedBuild>,
    ) {
        let finished = finished.map(Arc::new);
        ctx.resumable.lock().unwrap().insert(
            key,
            Self {
                build_id,
                run,
                out_tx: None,
                awaited: false,
                released: None,
                finished,
                adopting: false,
                adopt_call: None,
                delivering: false,
                adoption: 0,
                delivered: false,
                resuming: false,
                dir,
                log_tail: None,
                cancelled: false,
                waiting_for_agent: false,
                wait: 0,
                worker_name: String::new(),
            },
        );
    }

    /// Its run was killed for the hub's Cancel: it holds no result.
    pub(in crate::worker) fn killed_for_cancel(&self) -> bool {
        self.finished.as_ref().is_some_and(|f| f.error == CANCELLED)
    }

    /// The hub no longer awaits the result: the reaper's TTL starts.
    pub(in crate::worker) fn release(&mut self) {
        if mem::take(&mut self.awaited) {
            self.released = Some(Instant::now());
        }
    }

    /// Session `tx` ended: every result held for it, awaited or released
    /// by a Cancel since, is kept a TTL on from now.
    pub(in crate::worker) fn release_held(ctx: &WorkerCtx, tx: &mpsc::Sender<WorkerMessage>) {
        let now = Instant::now();
        for e in ctx.resumable.lock().unwrap().values_mut() {
            if e.out_tx.as_ref().is_some_and(|t| t.same_channel(tx)) {
                (e.awaited, e.released) = (false, Some(now));
            }
        }
    }
}

/// What a build used; all 0 when unknown (adopted after an agent restart,
/// no cgroup, setup failure).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(in crate::worker) struct Usage {
    pub(in crate::worker) wall_ms: u64,
    pub(in crate::worker) cpu_usec: u64,
    pub(in crate::worker) peak_memory_bytes: u64,
    pub(in crate::worker) oom_killed: bool,
    /// Of wall_ms; a result persisted before it was kept has none.
    #[serde(default)]
    pub(in crate::worker) frozen_ms: u64,
    /// How it ran, as the arbiter sampled it; None, and absent from a
    /// delivery persisted before it was kept, where it was not sampled.
    pub(in crate::worker) profile: Option<Profile>,
}

/// BuildProfile as the worker persists it with a delivery.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(in crate::worker) struct Profile {
    running_usec: Vec<u64>,
    cpu_usec: Vec<u64>,
    runnable_milli: Vec<u32>,
    memory_bytes: Vec<u64>,
}

impl From<BuildProfile> for Profile {
    fn from(p: BuildProfile) -> Self {
        Self {
            running_usec: p.running_usec,
            cpu_usec: p.cpu_usec,
            runnable_milli: p.runnable_milli,
            memory_bytes: p.memory_bytes,
        }
    }
}

impl From<sandbox_proto::agent::ExitNotice> for Usage {
    fn from(n: sandbox_proto::agent::ExitNotice) -> Self {
        Self {
            wall_ms: n.wall_ms,
            cpu_usec: n.cpu_usec,
            peak_memory_bytes: n.peak_memory_bytes,
            oom_killed: n.oom_killed,
            frozen_ms: n.frozen_ms,
            profile: None,
        }
    }
}

impl From<Usage> for BuildUsage {
    fn from(u: Usage) -> Self {
        Self {
            wall_ms: u.wall_ms,
            cpu_usec: u.cpu_usec,
            peak_memory_bytes: u.peak_memory_bytes,
            oom_killed: u.oom_killed,
            frozen_ms: u.frozen_ms,
            profile: u.profile.map(|p| BuildProfile {
                running_usec: p.running_usec,
                cpu_usec: p.cpu_usec,
                runnable_milli: p.runnable_milli,
                memory_bytes: p.memory_bytes,
            }),
        }
    }
}

pub(in crate::worker) struct FinishedBuild {
    pub(in crate::worker) exit_code: i32,
    pub(in crate::worker) usage: Usage,
    pub(in crate::worker) error: String,
    pub(in crate::worker) outputs: Vec<PackedOutput>,
    /// Build dir holding the chunk frames, removed after delivery.
    pub(in crate::worker) dir: PathBuf,
    pub(in crate::worker) finished_at: Instant,
    /// A producer's run killed as its listener reached no attach.
    pub(in crate::worker) handoff_expired: bool,
}

/// One NAR chunk as a zstd frame at `off..off+len` in a frames file.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(in crate::worker) struct OutChunk {
    pub(in crate::worker) hash: Hash,
    pub(in crate::worker) size: u32,
    pub(in crate::worker) off: u64,
    pub(in crate::worker) len: u32,
}

fn recipe(chunks: &[OutChunk]) -> (Vec<u8>, Vec<u64>) {
    let hashes = chunks.iter().flat_map(|c| c.hash).collect();
    let sizes = chunks.iter().map(|c| u64::from(c.size)).collect();
    (hashes, sizes)
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(in crate::worker) struct PackedOutput {
    pub(in crate::worker) scratch: String,
    pub(in crate::worker) frames_file: PathBuf,
    pub(in crate::worker) chunks: Vec<OutChunk>,
}

/// Record a build's result in the registry (persisted for redelivery
/// across worker generations) and start delivering it. Shared by the
/// normal execute path and re-adopted builds.
pub(in crate::worker) fn record_finished(ctx: &Arc<WorkerCtx>, key: &str, fin: FinishedBuild) {
    // build_id may have changed via a resume assignment meanwhile
    let ids = match ctx.resumable.lock().unwrap().get(key) {
        Some(e) if e.dir == fin.dir => Some((e.build_id.clone(), e.run)),
        _ => None,
    };
    // Written under no lock, so no assignment, cancel or heartbeat
    // waits on the disk. The reaper and an ack remove only builds that
    // have their result, so neither takes this one before it is set.
    if let Some((build_id, run)) = &ids {
        persist_finished(key, (build_id, *run), &fin);
    }
    {
        let mut map = ctx.resumable.lock().unwrap();
        match map.get_mut(key) {
            // A run killed for a cancel, its key since run anew.
            Some(e) if e.dir != fin.dir => {
                drop(map);
                remove_build_dir(&fin.dir);
                return;
            }
            Some(e) => (e.finished, e.cancelled) = (Some(Arc::new(fin)), false),
            None => {}
        }
    }
    // A cancel flag the abort loop did not get to consume (the build
    // beat it to the finish line) must not linger and kill the next
    // build with this dedupe key. Cleared after `finished` is set: the
    // Cancel handler only adds the flag while the entry is unfinished
    // (under the registry lock), so no new flag can appear afterwards.
    ctx.cancelled.lock().unwrap().remove(key);
    try_deliver(ctx, key, None);
}

/// Persist for redelivery by a replacement worker; the rename
/// atomically supersedes the running state.
pub(in crate::worker) fn persist_finished(
    key: &str,
    (build_id, run): (&str, Option<RunId>),
    fin: &FinishedBuild,
) {
    let state = BuildState::Finished {
        dedupe_key: key.to_string(),
        build_id: build_id.to_string(),
        run,
        exit_code: fin.exit_code,
        usage: fin.usage.clone(),
        error: fin.error.clone(),
        outputs: fin.outputs.clone(),
        handoff_expired: fin.handoff_expired,
    };
    let tmp = fin.dir.join("state.json.tmp");
    if let Ok(json) = serde_json::to_vec(&state)
        && fs::write(&tmp, json).is_ok()
    {
        let _ = fs::rename(&tmp, fin.dir.join("state.json"));
    }
}

/// A held build its agent answered without, or one the hub cancelled:
/// entry and dir go, and its log tailer stops. No result is recorded.
pub(super) fn drop_held(ctx: &WorkerCtx, key: &str, dir: &Path) {
    let gone = ctx.resumable.lock().unwrap().remove(key);
    ctx.cancelled.lock().unwrap().remove(key);
    if let Some(t) = gone.and_then(|e| e.log_tail) {
        t.stop();
    }
    remove_build_dir(dir);
}

/// Tell the hub a run of the build starts, then run it.
fn start_run<T>(
    (build_id, run_id): (&str, Option<RunId>),
    out_tx: &mpsc::Sender<WorkerMessage>,
    run: impl FnOnce() -> T,
) -> T {
    let started = Started {
        build_id: build_id.into(),
        run: run_id,
    };
    let started = msg(worker_message::Msg::Started(started));
    // A session gone by now misses it; the build runs on.
    drop(out_tx.blocking_send(started));
    run()
}

/// Run a build to a FinishedBuild, whatever happens: errors and even
/// panics become a failed result. Nothing else reports it -- the
/// JoinHandle is dropped, so a leaked panic would leave the registry
/// entry unfinished and the client waiting forever.
pub(in crate::worker) fn execute_to_finished(
    build: &ActiveBuild,
    lease: &mut Lease,
    out_tx: &mpsc::Sender<WorkerMessage>,
    timeout: Option<Duration>,
) -> FinishedBuild {
    let execute = || build.execute(lease, out_tx, timeout);
    let run = || panic::catch_unwind(panic::AssertUnwindSafe(execute));
    let a = &build.assignment;
    start_run((&a.build_id, a.run), out_tx, run)
        .unwrap_or_else(|_| Err(err_msg("build execution panicked")))
        .unwrap_or_else(|e| {
            let e = chain(&e);
            tracing::error!("build execution failed: {e}");
            FinishedBuild {
                exit_code: 1,
                usage: Usage::default(),
                error: e,
                outputs: vec![],
                dir: build.dir.clone(),
                finished_at: Instant::now(),
                handoff_expired: false,
            }
        })
}

/// Send a finished build's result. The hub follows up with
/// NeedChunks. Blocking.
fn deliver(
    fin: &FinishedBuild,
    (build_id, run): (&str, Option<RunId>),
    out_tx: &mpsc::Sender<WorkerMessage>,
) -> Result<()> {
    out_tx.blocking_send(msg(worker_message::Msg::Result(BuildResult {
        build_id: build_id.into(),
        run,
        exit_code: fin.exit_code,
        handoff_expired: fin.handoff_expired,
        usage: Some(fin.usage.clone().into()),
        outputs: fin
            .outputs
            .iter()
            .map(|o| {
                let (hashes, sizes) = recipe(&o.chunks);
                Manifest {
                    build_id: String::new(),
                    store_path: o.scratch.clone(),
                    info: None,
                    hashes,
                    sizes,
                }
            })
            .collect(),
        error: fin.error.clone(),
    })))?;
    Ok(())
}

/// Answer the hub's Need: every needed chunk once, in recipe
/// order across outputs, then eof. Blocking.
fn send_chunks(
    fin: &FinishedBuild,
    build_id: &str,
    mut needed: HashSet<Hash>,
    out_tx: &mpsc::Sender<WorkerMessage>,
) -> Result<()> {
    let files = fin.outputs.iter().map(|o| (&o.frames_file, &o.chunks));
    for (path, chunks) in files {
        let f = fs::File::open(path).map_err(io_ctx("opening", path))?;
        for c in chunks {
            if !needed.remove(&c.hash) {
                continue;
            }
            let mut frame = vec![0u8; c.len as usize];
            f.read_exact_at(&mut frame, c.off)
                .map_err(io_ctx("reading", path))?;
            send_bulk(
                out_tx,
                msg(worker_message::Msg::Chunk(ChunkFrame {
                    build_id: build_id.into(),
                    hash: c.hash.to_vec(),
                    zstd: frame,
                    eof: false,
                })),
            )
            .map_err(|e| *e)?;
        }
    }
    if !needed.is_empty() {
        return Err(err_msg("hub asked for chunks outside the result recipes"));
    }
    let eof = ChunkFrame {
        build_id: build_id.into(),
        eof: true,
        ..Default::default()
    };
    send_bulk(out_tx, msg(worker_message::Msg::Chunk(eof))).map_err(|e| *e)?;
    Ok(())
}

/// Send `m` on the session's bulk, blocking, as long as the hub's silence
/// may last (chunkio::SILENCE_TIMEOUT); longer fails as a closed session.
fn send_bulk(tx: &mpsc::Sender<WorkerMessage>, m: WorkerMessage) -> Result<(), Box<SendError>> {
    let sent = tokio::time::timeout(chunkio::SILENCE_TIMEOUT, tx.send(m));
    match tokio::runtime::Handle::current().block_on(sent) {
        Ok(Ok(())) => Ok(()),
        _ => Err(Box::new(mpsc::error::SendError(WorkerMessage::default()))),
    }
}

type SendError = mpsc::error::SendError<WorkerMessage>;

/// Serve a NeedChunks for a finished build on a blocking thread. The
/// chunks go on the session's `bulk`, a failure on its control.
pub(in crate::worker) fn serve_chunks(
    ctx: &Arc<WorkerCtx>,
    build_id: String,
    hashes: &[u8],
    (out_tx, bulk): (mpsc::Sender<WorkerMessage>, mpsc::Sender<WorkerMessage>),
) {
    // holding the Arc keeps the reaper off the build dir
    let held = ctx
        .resumable
        .lock()
        .unwrap()
        .iter()
        .find(|(_, e)| e.build_id == build_id)
        .and_then(|(key, e)| Some((key.clone(), e.finished.clone()?)));
    let (ctx, hashes) = (ctx.clone(), hashes.to_vec());
    tokio::task::spawn_blocking(move || {
        answer_need(&ctx, held, build_id, &hashes, (&out_tx, &bulk));
    });
}

/// Send the chunks of `held` on `bulk`, or ResultGone on `out_tx` where
/// there is no result or it cannot be served (its frames unreadable, a
/// hash outside its recipes). A result that cannot be served is
/// forgotten first, so no later assignment of its key adopts it again.
/// One whose session closed meanwhile stays, for the next.
fn answer_need(
    ctx: &WorkerCtx,
    held: Option<(String, Arc<FinishedBuild>)>,
    build_id: String,
    hashes: &[u8],
    (out_tx, bulk): (&mpsc::Sender<WorkerMessage>, &mpsc::Sender<WorkerMessage>),
) {
    if let Some((key, fin)) = held {
        let res = parse_hashes(hashes)
            .and_then(|needed| send_chunks(&fin, &build_id, needed.into_iter().collect(), bulk));
        match res {
            // A closed session: the result stays for the next.
            Ok(()) | Err(Error::Send(_)) => return,
            Err(e) => {
                let err = chain(&e);
                tracing::warn!(id = build_id, "sending output chunks failed: {err}");
                forget(ctx, &key, &fin);
            }
        }
    } else {
        tracing::warn!(id = build_id, "chunk request for an unknown build");
    }
    let gone = worker_message::Msg::ResultGone(ResultGone { build_id });
    let _ = out_tx.blocking_send(msg(gone));
}

/// Drop `fin` from the registry, with its build dir, if `key` still
/// holds it.
fn forget(ctx: &WorkerCtx, key: &str, fin: &Arc<FinishedBuild>) {
    let removed = {
        let mut map = ctx.resumable.lock().unwrap();
        let held = map.get(key).and_then(|e| e.finished.as_ref());
        held.is_some_and(|f| Arc::ptr_eq(f, fin)) && map.remove(key).is_some()
    };
    if removed {
        remove_build_dir(&fin.dir);
    }
}

/// Numbers the names acked results' dirs move to: each gets its own.
static ACKED: AtomicU64 = AtomicU64::new(0);

/// Drop a build whose result the hub confirmed: only now is it safe
/// to forget it, a result merely handed to a dying session would
/// otherwise be lost and cost a rebuild. Only for the build id of
/// its latest adoption: an ack that predates a resume that rotated
/// the entry's id leaves the result to the build that resumed it.
pub(in crate::worker) fn ack_delivery(ctx: &Arc<WorkerCtx>, key: &str, build_id: &str) {
    let removed = {
        let mut map = ctx.resumable.lock().unwrap();
        match map.get(key) {
            Some(e) if e.finished.is_some() && e.build_id == build_id => {
                // Its state.json goes first, read or not, else a worker
                // stopped after the key went adopts the acked result
                // again; while it may still be there, so are the key and
                // the dir.
                let state = e.dir.join("state.json");
                if let Err(err) = fs::remove_file(&state)
                    && !matches!(state.try_exists(), Ok(false))
                {
                    tracing::warn!(id = build_id, "keeping {}: {err}", state.display());
                    None
                } else if e.delivering || e.finished.as_ref().map(Arc::strong_count) != Some(1) {
                    // A delivery or a chunk request reading the result
                    // keeps it: the reaper ends it once nothing does.
                    None
                } else {
                    map.remove(key)
                }
            }
            _ => None,
        }
    };
    if let Some(e) = removed {
        // Removing files blocks: they move to a name of their own here
        // and are removed off the session's thread, so the id's path is
        // free at once. A dir that cannot move is removed here.
        let n = ACKED.fetch_add(1, Relaxed);
        let aside = e.dir.with_extension(format!("acked-{n}"));
        match fs::rename(&e.dir, &aside) {
            Ok(()) => {
                tokio::task::spawn_blocking(move || remove_build_dir(&aside));
            }
            Err(_) => remove_build_dir(&e.dir),
        }
        tracing::info!(id = build_id, "build result acknowledged");
    }
}

/// What a claimed delivery takes: build id and run, session, log replay.
type Claim = (
    (String, Option<RunId>),
    mpsc::Sender<WorkerMessage>,
    Option<LogTail>,
);

/// Claim the delivery of `e`'s result to its latest adoption, if that
/// adoption's assignment asked and was delivered none.
fn claim(e: &mut ResumableBuild) -> Option<Claim> {
    let out_tx = e.out_tx.clone()?;
    if e.resuming || e.delivered {
        return None;
    }
    e.delivering = true;
    e.delivered = true;
    Some(((e.build_id.clone(), e.run), out_tx, e.log_tail.take()))
}

/// Deliver `key`'s finished result if there is one to its latest
/// adoption, under its build id: once per adoption, never two at a time,
/// and only once that adoption's assignment asked (after Resumed), which
/// `asked`, that adoption's number, says. One that asks during a
/// delivery is served as that delivery ends. The build is kept until the
/// hub acknowledges the result; a failed or unacknowledged delivery is
/// retried on the next assignment of the same key.
pub(in crate::worker) fn try_deliver(ctx: &Arc<WorkerCtx>, key: &str, asked: Option<u64>) {
    let (fin, mut next) = {
        let mut map = ctx.resumable.lock().unwrap();
        let Some(e) = map.get_mut(key) else { return };
        if asked == Some(e.adoption) {
            e.resuming = false;
        }
        if e.delivering {
            return;
        }
        let Some(fin) = e.finished.clone() else {
            return;
        };
        (fin, claim(e))
    };
    while let Some(((build_id, run), out_tx, log_tail)) = next {
        // Flush any log replay first so the result arrives after the log.
        if let Some(t) = log_tail {
            t.stop();
        }
        match deliver(&fin, (&build_id, run), &out_tx) {
            Ok(()) => {
                tracing::info!(id = build_id, "build result sent, awaiting chunk request");
            }
            Err(e) => {
                tracing::warn!(
                    id = build_id,
                    "result delivery failed, keeping for resume: {}",
                    chain(&e)
                );
            }
        }
        // Released or claimed anew in one step, so no other delivery
        // starts between. The ack may already have removed the entry, or a
        // new run of the key replaced it; nothing to update then.
        let mut map = ctx.resumable.lock().unwrap();
        let ours = map
            .get_mut(key)
            .filter(|e| (e.finished.as_ref()).is_some_and(|f| Arc::ptr_eq(f, &fin)));
        next = ours.and_then(|e| {
            let next = claim(e);
            e.delivering = next.is_some();
            next
        });
    }
}

#[cfg(test)]
mod claim_tests {
    use super::*;

    /// An adoption whose assignment asked is claimed once.
    #[test]
    fn an_adoption_is_claimed_once() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
        ResumableBuild::insert(&ctx, "k".into(), "b".into(), dir.path().into(), None);
        let (tx, _rx) = mpsc::channel(1);
        let mut map = ctx.resumable.lock().unwrap();
        let e = map.get_mut("k").unwrap();
        e.out_tx = Some(tx);
        assert!(claim(e).is_some(), "not claimed");
        assert!(claim(e).is_none(), "claimed twice");
    }
}
