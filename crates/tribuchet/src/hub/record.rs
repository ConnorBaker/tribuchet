//! The hub's build record: a SQLite file with a row for every build
//! result that carries usage and for every dispatch, appended to and
//! never changed. What the hub learned of builds' cores and memory and
//! of workers' speeds (placement::Used) is its fold, taken as the hub
//! starts. One writer thread commits the rows; handing it one never
//! waits. A batch whose commit fails is kept and committed with the
//! next; a crash loses the rows handed over and not yet committed.

use std::fs::{self, File, TryLockError};
use std::io;
use std::iter;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::types::Value;
use rusqlite::{Connection, OpenFlags, params_from_iter};
use tokio::sync::oneshot;

use super::placement::{Expected, Used, declared, name_of};
use super::state::Job;
use crate::errors::{Result, err_msg};
use crate::proto::{BuildProfile, BuildRequest, BuildUsage};

#[cfg(test)]
mod replay;
#[cfg(test)]
mod tests;

/// The record's result table, the one the fold reads, as `user_version`
/// 2 named it. `id` gives the rows their order: VACUUM keeps it, and
/// may renumber a rowid. `name` is '' where `name_of` read none.
const TABLE: &str = "CREATE TABLE result (id INTEGER PRIMARY KEY, at_ms INTEGER NOT NULL, \
    system TEXT NOT NULL, name TEXT NOT NULL, exit_code INTEGER NOT NULL, \
    wall_ms INTEGER NOT NULL, cpu_usec INTEGER NOT NULL, \
    peak_memory_bytes INTEGER NOT NULL, oom_killed INTEGER NOT NULL)";
/// What `user_version` 4 adds to a result row of 2: the worker that ran
/// the build and whether its dispatch was quiet (NULL in older rows).
const WORKERS: &str =
    "ALTER TABLE result ADD COLUMN worker TEXT; ALTER TABLE result ADD COLUMN quiet INTEGER;";
/// And each result's build id, dedupe key, whether it declared
/// big-parallel, its output path and frozen time (NULL where not
/// reported), and a `dispatch` row per dispatch, NULL where not known.
const WIDEN: &str = "ALTER TABLE result ADD COLUMN build TEXT; \
    ALTER TABLE result ADD COLUMN key TEXT; ALTER TABLE result ADD COLUMN declared INTEGER; \
    ALTER TABLE result ADD COLUMN out_path TEXT; ALTER TABLE result ADD COLUMN frozen_ms INTEGER;";
const DISPATCH_TABLE: &str = "CREATE TABLE dispatch (id INTEGER PRIMARY KEY, \
    at_ms INTEGER NOT NULL, build TEXT NOT NULL, key TEXT, worker TEXT, name TEXT, \
    resumed INTEGER, capacity INTEGER, assignments INTEGER, free INTEGER, sent INTEGER, \
    features TEXT, idle_elsewhere INTEGER, learned TEXT, expect_mem INTEGER, \
    expect_cores REAL, expect_secs REAL, oom_runs INTEGER, load_mem INTEGER, \
    load_cores REAL, memory INTEGER, cores REAL)";
/// The columns WORKERS and WIDEN add, as SQLite then names the table.
const WORKER_COLUMNS: &str = ", worker TEXT, quiet INTEGER";
const WIDE_COLUMNS: &str =
    ", build TEXT, key TEXT, declared INTEGER, out_path TEXT, frozen_ms INTEGER";
const VERSION: i64 = 4;
/// The table of build profiles, which a record gains as a hub that
/// writes them takes it, whatever its version (one of user_version 1
/// keeps its own through carry): a hub that does not ignores it, and
/// no fold reads it. A row per result row whose usage had one, by the
/// result's at_ms and
/// id; the others are JSON arrays of the profile's points, one column
/// per list of BuildProfile in tribuchet.proto.
const PROFILE: &str = "CREATE TABLE IF NOT EXISTS profile (at_ms INTEGER NOT NULL, \
  id TEXT NOT NULL, running_usec TEXT NOT NULL, cpu_usec TEXT NOT NULL, runnable TEXT NOT NULL, \
  memory TEXT NOT NULL);";
/// A result row's profile row, sent with that result row in one send
/// (Record::send), so committed with it.
const INSERT_PROFILE: &str = "INSERT INTO profile (at_ms, id, running_usec, cpu_usec, \
    runnable, memory) VALUES (?, ?, ?, ?, ?, ?)";

/// The one table of a record of `user_version` 1 that an earlier hub
/// wrote without row ids. Another hub wrote 1 with `result` and
/// `dispatch` tables of its own (and `taught`: by result rowid, whether
/// its run teaches speed). Either is carried over to 4 as a hub takes
/// it (carry).
const PLAIN_1: &str = "CREATE TABLE result (at_ms INTEGER NOT NULL, system TEXT NOT NULL, \
    name TEXT NOT NULL, exit_code INTEGER NOT NULL, wall_ms INTEGER NOT NULL, \
    cpu_usec INTEGER NOT NULL, peak_memory_bytes INTEGER NOT NULL, \
    oom_killed INTEGER NOT NULL)";
/// Each of the second's results quiet as that hub's own rule had it
/// where it has no `taught` row: the dispatch the result answered, its
/// build's last by at_ms at or before it, was not resumed and the
/// worker's other builds took at most a quarter of its cores.
const QUIET_1: &str = "WITH m AS (SELECT rowid AS rrow, id, at_ms FROM result_v1), \
    h AS (SELECT rrow, max(drow) OVER (PARTITION BY id ORDER BY at_ms, kind \
    ROWS UNBOUNDED PRECEDING) AS drow FROM (SELECT id, at_ms, 0 AS kind, rowid AS drow, \
    NULL AS rrow FROM dispatch_v1 WHERE id IN (SELECT id FROM m) \
    UNION ALL SELECT id, at_ms, 1, NULL, rrow FROM m)), \
    q AS (SELECT h.rrow, coalesce(d.resumed = 0 AND \
    d.load_cores - d.expect_cores <= 0.25 * d.cores, 0) AS quiet \
    FROM h LEFT JOIN dispatch_v1 d ON d.rowid = h.drow WHERE h.rrow IS NOT NULL)";

/// `conn`, counting SQLite's work on it in `progress`, every 1,000 steps.
fn counted(conn: Connection, progress: &Arc<AtomicU64>) -> rusqlite::Result<Connection> {
    let progress = progress.clone();
    conn.progress_handler(
        1000,
        Some(move || {
            progress.fetch_add(1, Ordering::Relaxed);
            false
        }),
    )?;
    Ok(conn)
}

/// Carry the record at `path` over from `user_version` 1 to 4, where it
/// is of 1 (PLAIN_1): in one transaction its tables are renamed aside
/// with `_v1`, kept, and their rows copied into 4's in rowid order, the
/// order its hub folded them in; a result with no system or name (it
/// taught nothing there either) is not copied. The result rows copied,
/// or None where the file is not of 1.
fn carry(path: &Path, progress: &Arc<AtomicU64>) -> rusqlite::Result<Option<i64>> {
    let conn = counted(Connection::open(path)?, progress)?;
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if version != 1 {
        return Ok(None);
    }
    let count = |sql: &str, name: &str| -> rusqlite::Result<i64> {
        conn.query_row(sql, [name], |r| r.get(0))
    };
    let table = "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = ?1";
    let entries: i64 = conn.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
    let plain = count("SELECT count(*) FROM sqlite_master WHERE sql = ?1", PLAIN_1)?;
    let columns = "at_ms, system, name, exit_code, wall_ms, cpu_usec, peak_memory_bytes, \
                   oom_killed";
    let (aside, copy) = if count(table, "result")? == 1 && count(table, "dispatch")? == 1 {
        let (taught, quiet) = if count(table, "taught")? == 1 {
            (
                "LEFT JOIN taught t ON t.result = r.rowid",
                "coalesce(t.quiet, q.quiet)",
            )
        } else {
            ("", "q.quiet")
        };
        let more = "build, key, declared, out_path, frozen_ms, worker, quiet";
        let dispatch = "resumed, capacity, assignments, free, sent, features, idle_elsewhere, \
                        learned, expect_mem, expect_cores, expect_secs, oom_runs, load_mem, \
                        load_cores, memory, cores";
        let copy = format!(
            "{QUIET_1} INSERT INTO result ({columns}, {more}) SELECT r.at_ms, r.system, r.drv, \
             r.exit_code, r.wall_ms, r.cpu_usec, r.peak_memory_bytes, r.oom_killed, r.id, \
             r.key, r.declared, r.out_path, r.frozen_ms, r.worker, {quiet} FROM result_v1 r \
             JOIN q ON q.rrow = r.rowid {taught} \
             WHERE r.system IS NOT NULL AND r.drv IS NOT NULL ORDER BY r.rowid; \
             INSERT INTO dispatch (at_ms, build, key, worker, name, {dispatch}) \
             SELECT at_ms, id, key, worker, drv, {dispatch} FROM dispatch_v1 ORDER BY rowid;"
        );
        ("ALTER TABLE dispatch RENAME TO dispatch_v1;", copy)
    } else if (entries, plain) == (1, 1) {
        let copy = format!(
            "INSERT INTO result ({columns}) SELECT {columns} FROM result_v1 ORDER BY rowid;"
        );
        ("", copy)
    } else {
        return Ok(None);
    };
    let tx = conn.unchecked_transaction()?;
    tx.execute_batch(&format!(
        "ALTER TABLE result RENAME TO result_v1; {aside} {TABLE}; {WORKERS} {WIDEN} \
         {DISPATCH_TABLE}; {copy} PRAGMA user_version = {VERSION};"
    ))?;
    let rows = tx.query_row("SELECT count(*) FROM result", [], |r| r.get(0))?;
    tx.commit()?;
    Ok(Some(rows))
}

/// The result table as SQLite names it with `more` columns added.
fn result_table(more: &[&str]) -> String {
    let table = TABLE.strip_suffix(')').unwrap_or(TABLE);
    format!("{table}{})", more.concat())
}

/// A row: the insert, naming its columns, and its values.
struct Row {
    sql: &'static str,
    values: Vec<Value>,
}

const INSERT_RESULT: &str = "INSERT INTO result (at_ms, system, name, exit_code, wall_ms, \
    cpu_usec, peak_memory_bytes, oom_killed, build, key, declared, out_path, worker, quiet, \
    frozen_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
const INSERT_DISPATCH: &str = "INSERT INTO dispatch (at_ms, build, key, worker, name, resumed, \
    capacity, assignments, free, sent, features, idle_elsewhere, learned, expect_mem, expect_cores, \
    expect_secs, oom_runs, load_mem, load_cores, memory, cores) \
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

/// Which build a row is of: its id, dedupe key and features.
#[derive(Default)]
pub(in crate::hub) struct Of<'a> {
    pub(in crate::hub) build: &'a str,
    pub(in crate::hub) key: &'a str,
    pub(in crate::hub) features: &'a [String],
}

impl<'a> Of<'a> {
    pub(in crate::hub) fn new(job: &'a Job) -> Self {
        Self {
            build: &job.id,
            key: &job.key,
            features: &job.features,
        }
    }
}

/// A dispatch as its row and its log line tell it: whether the worker
/// resumed it, the session's admission (its last declaration and what
/// was sent since), what the build is taken to use, the other sessions
/// that serve it with an idle slot, the worker's load with it
/// (milli-cores, bytes), its memory and its cores.
pub(in crate::hub) struct Dispatched {
    pub(in crate::hub) resumed: bool,
    pub(in crate::hub) capacity: u32,
    pub(in crate::hub) assignments: Option<u64>,
    pub(in crate::hub) free: u32,
    pub(in crate::hub) sent: u64,
    pub(in crate::hub) expected: Expected,
    pub(in crate::hub) idle_elsewhere: u64,
    pub(in crate::hub) load: (u64, u64),
    pub(in crate::hub) memory: Option<u64>,
    pub(in crate::hub) cores: Option<u32>,
}

/// Milli-cores as cores.
#[allow(clippy::cast_precision_loss)]
pub(in crate::hub) fn cores(milli: u64) -> f64 {
    milli as f64 / 1000.0
}

/// The unix time now, in milliseconds.
fn now_ms() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    i64::try_from(since.unwrap_or_default().as_millis()).unwrap_or(i64::MAX)
}

/// The output path `name_of` reads the name from.
fn out_path(req: &BuildRequest) -> Option<String> {
    let out = req.outputs.get_key_value("out");
    out.or_else(|| req.outputs.iter().next())
        .map(|(_, p)| p.clone())
}

/// The values of the `profile` row (INSERT_PROFILE) of the result row
/// at `at_ms` of build `id`.
fn profile_values(at_ms: i64, id: &str, p: &BuildProfile) -> Vec<Value> {
    fn json<T: ToString>(xs: &[T]) -> Value {
        let xs: Vec<_> = xs.iter().map(T::to_string).collect();
        format!("[{}]", xs.join(",")).into()
    }
    vec![
        Value::Integer(at_ms),
        id.to_owned().into(),
        json(&p.running_usec),
        json(&p.cpu_usec),
        json(&p.runnable_milli),
        json(&p.memory_bytes),
    ]
}

/// Where rows go, those of one send together, and what tells that the
/// writer ended.
type Writer = (mpsc::Sender<Vec<Row>>, oneshot::Receiver<()>);

/// The record as the hub holds it. One never opened, or not this
/// hub's to write, records nothing.
#[derive(Default)]
pub(in crate::hub) struct Record {
    writer: Mutex<Option<Writer>>,
    pub(in crate::hub) tally: Arc<Tally>,
    /// How far the fold has read: SQLite's steps, by the thousand. What
    /// the hub's start reads to tell a long fold from a stalled one
    /// (sd::extending_start).
    pub(in crate::hub) progress: Arc<AtomicU64>,
}

/// An unsigned count as SQLite's signed integer, saturating.
fn int(x: u64) -> Value {
    Value::Integer(i64::try_from(x).unwrap_or(i64::MAX))
}

/// The lock on writing the record at `path`, `path` and ".lock": None
/// while another process holds it.
fn lock(path: &Path) -> io::Result<Option<File>> {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    // Opened to read where it exists: one another user left locks too.
    let file = (File::open(&name))
        .or_else(|_| File::create_new(&name))
        .or_else(|_| File::open(&name))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

/// Close the record and give up its lock. By hand: a process forked
/// meanwhile holds a copy of the lock's descriptor until it execs,
/// and the lock goes only when every copy is closed or one unlocks.
fn release(conn: Connection, lock: File) {
    drop(conn);
    let _ = lock.unlock();
    drop(lock);
}

/// What the rows of the record at `path` teach, in written order: each
/// result, as `Used::result` took it from its request, exit code and
/// usage, and a run that succeeded on a named worker as `Used::ran`
/// took it; None where the file holds nothing. A record of 2, or of
/// either earlier hub's 3 (WORKERS; WIDEN and `dispatch`), is read as
/// it is and told what it lacks. Reads only. `progress` counts its
/// reading, every 1,000 of SQLite's steps.
fn fold(path: &Path, progress: &Arc<AtomicU64>) -> Result<Option<Folded>> {
    let read_only = OpenFlags::SQLITE_OPEN_READ_ONLY;
    let conn = counted(Connection::open_with_flags(path, read_only)?, progress)?;
    let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let entries: i64 = conn.query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))?;
    let named = |name: &str, sql: &str| -> rusqlite::Result<bool> {
        let n: i64 = conn.query_row(
            "SELECT count(*) FROM sqlite_master WHERE name = ?1 AND sql = ?2",
            [name, sql],
            |r| r.get(0),
        )?;
        Ok(n == 1)
    };
    let result = |more: &[&str]| named("result", &result_table(more));
    let dispatch = named("dispatch", DISPATCH_TABLE)?;
    let (two, workers_3) = (result(&[])?, result(&[WORKER_COLUMNS])?);
    let widened_3 = dispatch && result(&[WIDE_COLUMNS])?;
    let late = result(&[WIDE_COLUMNS, WORKER_COLUMNS])?;
    let both = result(&[WORKER_COLUMNS, WIDE_COLUMNS])? || late;
    // What it lacks of version 4, whether its rows name their worker,
    // and whether they say if they declared big-parallel or were frozen.
    let (lacks, workers, wide) = match version {
        2 if two => (format!("{WORKERS} {WIDEN} {DISPATCH_TABLE};"), false, false),
        3 if workers_3 => (format!("{WIDEN} {DISPATCH_TABLE};"), true, false),
        3 if widened_3 => (WORKERS.to_owned(), false, true),
        VERSION if dispatch && both => (String::new(), true, true),
        0 if entries == 0 => return Ok(None),
        _ => {
            return Err(err_msg(format!(
                "user_version {version} with {entries} schema entries is not a build record"
            )));
        }
    };
    let ran = if workers {
        "worker, quiet"
    } else {
        "NULL, NULL"
    };
    // Rows without WIDEN's columns do not say if they declared
    // big-parallel or were frozen, nor rows written before frozen time
    // was: not.
    let wider = if wide {
        "declared, coalesce(frozen_ms, 0)"
    } else {
        "NULL, 0"
    };
    let used = Used::default();
    let read = each_run(&conn, (wider, ran), |_, run| match &run.on {
        Some((on, quiet)) => used.ran(&run.req, Some(&run.usage), on, *quiet),
        None => used.result(&run.req, run.exit_code, &run.usage),
    })?;
    Ok(Some(Folded { used, lacks, read }))
}

/// A result row's run, as the record holds it: its request, exit code
/// and what it used, and, for a run that succeeded where the row names
/// them, the worker it ran on with whether its dispatch was quiet.
struct Run {
    req: BuildRequest,
    exit_code: i32,
    usage: BuildUsage,
    on: Option<(String, bool)>,
}

/// Each result row's run in the record `conn`, with the unix time in
/// milliseconds the hub took it, in the order the rows were written;
/// the rows read. `wider` names the declared and frozen columns, `ran`
/// the worker's and quiet's, or NULLs.
fn each_run(
    conn: &Connection,
    (wider, ran): (&str, &str),
    mut f: impl FnMut(i64, Run),
) -> rusqlite::Result<u64> {
    let mut read = 0;
    let mut rows = conn.prepare(&format!(
        "SELECT at_ms, system, name, exit_code, wall_ms, cpu_usec, peak_memory_bytes, \
         oom_killed, {wider}, {ran} FROM result ORDER BY id"
    ))?;
    let mut rows = rows.query([])?;
    while let Some(r) = rows.next()? {
        read += 1;
        let count = |i: usize| -> rusqlite::Result<u64> {
            let x: i64 = r.get(i)?;
            u64::try_from(x).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(i, x))
        };
        let declares = r.get::<_, Option<bool>>(8)?.unwrap_or_default();
        let features = declares.then(|| "big-parallel".to_owned());
        let req = BuildRequest {
            system: r.get(1)?,
            outputs: [("out".to_owned(), format!("-{}", r.get::<_, String>(2)?))].into(),
            required_features: features.into_iter().collect(),
            ..Default::default()
        };
        let usage = BuildUsage {
            wall_ms: count(4)?,
            cpu_usec: count(5)?,
            peak_memory_bytes: count(6)?,
            oom_killed: r.get(7)?,
            frozen_ms: count(9)?,
            profile: None,
        };
        let exit_code: i32 = r.get(3)?;
        let on = match r.get::<_, Option<String>>(10)? {
            Some(on) if exit_code == 0 => Some((on, r.get(11)?)),
            _ => None,
        };
        let run = Run {
            req,
            exit_code,
            usage,
            on,
        };
        f(r.get(0)?, run);
    }
    Ok(read)
}

/// A record's fold, the rows it read, and what the record lacks of
/// `user_version` 4 (empty where it is of 4).
#[derive(Default)]
struct Folded {
    used: Used,
    lacks: String,
    read: u64,
}

/// The record at `path` with its writer's lock held, and its fold;
/// None where another process holds the lock. A missing or empty file
/// gets the tables, and an older record what it lacks, its rows kept.
/// Only once it folds is the file asked for WAL (a reader does not wait
/// for the writer), with every commit synced.
fn take(path: &Path, progress: &Arc<AtomicU64>) -> Result<Option<(Connection, File, Folded)>> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    let Some(lock) = lock(path)? else {
        return Ok(None);
    };
    let folded = if path.exists() {
        if let Some(rows) = carry(path, progress)? {
            tracing::info!(path = %path.display(), rows, "build record carried over from user_version 1");
        }
        fold(path, progress)?
    } else {
        None
    };
    let conn = Connection::open(path)?;
    let tables = match &folded {
        None => format!("{TABLE}; {WORKERS} {WIDEN} {DISPATCH_TABLE};"),
        Some(f) => f.lacks.clone(),
    };
    if !tables.is_empty() {
        let schema = format!("BEGIN; {tables} PRAGMA user_version = {VERSION}; COMMIT;");
        conn.execute_batch(&schema)?;
    }
    conn.execute_batch(PROFILE)?;
    conn.pragma_update_and_check(None, "journal_mode", "WAL", |_| Ok(()))?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    Ok(Some((conn, lock, folded.unwrap_or_default())))
}

/// Commit the rows `rx` brings, all those waiting in one transaction,
/// until every sender is gone: by then the last are in. A batch whose
/// commit fails is kept, in order, and committed with the next rows, so
/// the record stays the fold of what the hub learned; what is still
/// not committed as the hub stops is lost, and said so.
fn write(conn: &Connection, rx: &mpsc::Receiver<Vec<Row>>, tally: &Tally) {
    let mut pending = Vec::new();
    while let Ok(first) = rx.recv() {
        pending.extend(iter::once(first).chain(rx.try_iter()).flatten());
        commit(conn, &mut pending, tally, "kept for the next commit");
    }
    if !pending.is_empty() {
        commit(conn, &mut pending, tally, "lost as the hub stops");
    }
}

/// Commit `pending` in one transaction, emptying it; or count the
/// failure and say what becomes of its rows.
fn commit(conn: &Connection, pending: &mut Vec<Row>, tally: &Tally, then: &str) {
    let done = conn.unchecked_transaction().and_then(|tx| {
        for row in pending.iter() {
            tx.prepare_cached(row.sql)?
                .execute(params_from_iter(&row.values))?;
        }
        tx.commit()
    });
    match done {
        Ok(()) => {
            let rows = u64::try_from(pending.len()).unwrap_or(u64::MAX);
            tally.uncommitted.fetch_sub(rows, Ordering::Relaxed);
            pending.clear();
        }
        Err(e) => {
            tally.failed.fetch_add(1, Ordering::Relaxed);
            let rows = pending.len();
            tracing::error!(rows, "build record: rows not committed, {then}: {e}");
        }
    }
}

/// What the writer has not done: rows handed to it and not committed,
/// and commits that failed (the hub's metrics show both).
#[derive(Default)]
pub(in crate::hub) struct Tally {
    pub(in crate::hub) uncommitted: AtomicU64,
    pub(in crate::hub) failed: AtomicU64,
}

impl Record {
    /// Fold the record at `path` into `used` and start its writer.
    /// Where another process writes it, `used` is its fold as read and
    /// nothing is recorded; where the file is not readable as a record,
    /// `used` is left as it is, nothing is recorded and the file is not
    /// written to. Blocking: called before the hub serves.
    pub(in crate::hub) fn open(&self, path: &Path, used: &Used) {
        let at = path.display();
        let (conn, lock, folded) = match take(path, &self.progress) {
            Ok(Some(taken)) => taken,
            Ok(None) => {
                let rows = match fold(path, &self.progress) {
                    Ok(Some(folded)) => {
                        used.set(folded.used);
                        folded.read
                    }
                    Ok(None) | Err(_) => 0,
                };
                tracing::error!(path = %at, rows, "build record not written by this hub: folded, nothing recorded");
                return;
            }
            Err(e) => {
                tracing::error!(path = %at, "build record not readable, so nothing recorded: {e}");
                return;
            }
        };
        let (rows, keys, speeds) = (folded.read, folded.used.keys(), folded.used.speeds());
        tracing::info!(path = %at, rows, keys, speeds, "build record folded");
        used.set(folded.used);
        let (tx, rx) = mpsc::channel();
        let (done, written) = oneshot::channel();
        let tally = self.tally.clone();
        thread::Builder::new()
            .name("build-record".into())
            .spawn(move || {
                write(&conn, &rx, &tally);
                // The file is closed and unlocked before `done` tells of it.
                release(conn, lock);
                drop(done);
            })
            .expect("spawning the build record's writer");
        *self.writer.lock().unwrap() = Some((tx, written));
    }

    /// A result of `req` with usage, from the worker named `on.0`:
    /// `used` learns from it as the fold does (from a run that succeeded
    /// also its speed where its dispatch was quiet, `on.1`), and the
    /// writer is handed its row. Never waits: the channel is unbounded.
    pub(in crate::hub) fn result(
        &self,
        used: &Used,
        req: &BuildRequest,
        exit_code: i32,
        usage: &BuildUsage,
        of: &Of<'_>,
        (on, quiet): (&str, bool),
    ) {
        let writer = self.writer.lock().unwrap();
        if exit_code == 0 {
            used.ran(req, Some(usage), on, quiet);
        } else {
            used.result(req, exit_code, usage);
        }
        let at_ms = now_ms();
        let values = vec![
            at_ms.into(),
            req.system.clone().into(),
            name_of(req).unwrap_or_default().to_owned().into(),
            exit_code.into(),
            int(usage.wall_ms),
            int(usage.cpu_usec),
            int(usage.peak_memory_bytes),
            usage.oom_killed.into(),
            of.build.to_owned().into(),
            of.key.to_owned().into(),
            declared(req).into(),
            out_path(req).into(),
            on.to_owned().into(),
            quiet.into(),
            int(usage.frozen_ms),
        ];
        let mut rows = vec![Row {
            sql: INSERT_RESULT,
            values,
        }];
        if let Some(p) = &usage.profile {
            rows.push(Row {
                sql: INSERT_PROFILE,
                values: profile_values(at_ms, of.build, p),
            });
        }
        self.send(writer.as_ref(), rows);
    }

    /// A dispatch of `req` to `worker`: its row is handed to the
    /// writer, as a result's.
    pub(in crate::hub) fn dispatch(
        &self,
        req: &BuildRequest,
        of: &Of<'_>,
        worker: &str,
        d: &Dispatched,
    ) {
        let writer = self.writer.lock().unwrap();
        let e = &d.expected;
        let values = vec![
            now_ms().into(),
            of.build.to_owned().into(),
            of.key.to_owned().into(),
            worker.to_owned().into(),
            name_of(req).map(str::to_owned).into(),
            d.resumed.into(),
            d.capacity.into(),
            d.assignments.map_or(Value::Null, int),
            d.free.into(),
            int(d.sent),
            of.features.join(",").into(),
            int(d.idle_elsewhere),
            e.level.name().to_owned().into(),
            int(e.bytes),
            cores(e.milli).into(),
            e.secs.into(),
            e.oom.into(),
            int(d.load.1),
            cores(d.load.0).into(),
            d.memory.map_or(Value::Null, int),
            d.cores.into(),
        ];
        let row = Row {
            sql: INSERT_DISPATCH,
            values,
        };
        self.send(writer.as_ref(), vec![row]);
    }

    /// Hand `rows` to `writer`, where the record is written, to be
    /// committed in one transaction, in order: they are uncommitted
    /// until the writer commits them, which it never does where the
    /// writer is gone.
    fn send(&self, writer: Option<&Writer>, rows: Vec<Row>) {
        let Some((tx, _)) = writer else {
            return;
        };
        let n = u64::try_from(rows.len()).unwrap_or(u64::MAX);
        self.tally.uncommitted.fetch_add(n, Ordering::Relaxed);
        if tx.send(rows).is_err() {
            tracing::error!("build record's writer is gone: rows not recorded");
        }
    }

    /// Whether this hub writes the record.
    pub(in crate::hub) fn writing(&self) -> bool {
        self.writer.lock().unwrap().is_some()
    }

    /// Stop recording: the writer commits what is queued and ends.
    /// What tells that it ended, where there is a writer.
    pub(in crate::hub) fn close(&self) -> Option<oneshot::Receiver<()>> {
        let (_rows, written) = self.writer.lock().unwrap().take()?;
        Some(written)
    }

    /// Close, and wait for the writer's last commit, however long it
    /// takes: the record stays the fold of what the hub learned. The
    /// writer may still try up to three commits (one in flight, the rows
    /// queued, a last); rusqlite bounds each one's wait for SQLite's lock
    /// (its busy timeout, 5 s), not its sync; the service manager's stop
    /// timeout bounds the rest.
    pub(in crate::hub) async fn stop(&self) {
        if let Some(written) = self.close() {
            drop(written.await);
        }
    }
}
