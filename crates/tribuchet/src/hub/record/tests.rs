use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::time::Duration;

use tempfile::TempDir;
use tokio::time::Instant;

use super::*;
use crate::hub::testlog;

mod carry;

/// A request for a build named `name`, with its one output.
fn named(name: &str) -> BuildRequest {
    let out = format!("/nix/store/00000000000000000000000000000000-{name}");
    BuildRequest {
        system: "x86_64-linux".into(),
        outputs: [("out".to_owned(), out)].into(),
        ..Default::default()
    }
}

/// What a worker measured of a run at `milli` milli-cores for a second.
fn ran(milli: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: 1000,
        cpu_usec: milli * 1000,
        peak_memory_bytes: 7 << 20,
        oom_killed: milli == 64_000,
        frozen_ms: 0,
        profile: None,
    }
}

/// A result of `req` on worker `w`, its dispatch not quiet, of no
/// build named.
fn put(record: &Record, used: &Used, req: &BuildRequest, exit_code: i32, usage: &BuildUsage) {
    record.result(used, req, exit_code, usage, &Of::default(), ("w", false));
}

/// Where a record goes in a directory of its own, not yet made.
fn nowhere() -> (TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("state/tribuchet/record.sqlite");
    (dir, path)
}

/// A hub's record and what it learned, as its start opens `path`.
fn opened(path: &Path) -> (Record, Used) {
    let (record, used) = (Record::default(), Used::default());
    record.open(path, &used);
    (record, used)
}

fn writes(record: &Record) -> bool {
    record.writer.lock().unwrap().is_some()
}

/// Close `record` and wait for its writer, which ends as its channel
/// does: no bound is needed, and none is read.
fn closed(record: &Record) {
    if let Some(written) = record.close() {
        drop(written.blocking_recv());
    }
}

/// What a hub that opens `path` now takes a build of `name` to use.
fn expected(path: &Path, name: &str) -> u64 {
    let (record, used) = opened(path);
    closed(&record);
    used.expect(&named(name))
}

/// A row but for its time.
type Fields = (String, String, i32, i64, i64, i64, bool);

fn fields(r: &rusqlite::Row<'_>) -> rusqlite::Result<Fields> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
        r.get(6)?,
    ))
}

/// The rows of the record at `path`, in the order they were written.
fn rows(path: &Path) -> Vec<Fields> {
    let conn = Connection::open(path).unwrap();
    let sql = "SELECT system, name, exit_code, wall_ms, cpu_usec, peak_memory_bytes, oom_killed \
               FROM result WHERE at_ms > 0 ORDER BY id";
    let mut rows = conn.prepare(sql).unwrap();
    let rows = rows.query_map([], fields).unwrap();
    rows.map(Result::unwrap).collect()
}

/// Run `sql` on the file at `path` as another program would.
fn run(path: &Path, sql: &str) {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch(sql).unwrap();
}

/// A setting of `conn`, or of its file.
fn pragma<T: rusqlite::types::FromSql>(conn: &Connection, name: &str) -> T {
    conn.pragma_query_value(None, name, |r| r.get(0)).unwrap()
}

fn names(path: &Path) -> Vec<String> {
    rows(path).into_iter().map(|row| row.1).collect()
}

/// A row as the writer's channel carries it.
fn row(name: &str) -> Row {
    let text = |s: &str| Value::Text(s.to_owned());
    let int = Value::Integer;
    let values = vec![
        int(1),
        text("x86_64-linux"),
        text(name),
        int(0),
        int(1000),
        int(3_000_000),
        int(7 << 20),
        int(0),
        text("b"),
        text("k"),
        int(0),
        Value::Null,
        text("w"),
        int(0),
        Value::Null,
    ];
    Row {
        sql: INSERT_RESULT,
        values,
    }
}

/// Hand `names` to `write` as one batch, the channel then closed.
fn batch(conn: &Connection, tally: &Tally, names: &[&str]) {
    let (tx, rx) = mpsc::channel();
    for name in names {
        tally.uncommitted.fetch_add(1, Ordering::Relaxed);
        tx.send(vec![row(name)]).unwrap();
    }
    drop(tx);
    write(conn, &rx, tally);
}

/// A hub's stop commits the rows queued, and the hub that opens the
/// record next expects what the first learned: the fold of the rows
/// is what `Used::learn` took from the results as they came. A run
/// that failed is a row too and teaches no cores. The file was there
/// and empty, in a directory there too.
#[test]
fn rows_queued_at_close_are_committed_and_the_next_open_folds_them() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    File::create(&path).unwrap();
    let (record, used) = opened(&path);
    assert_eq!(used.expect(&named("hello-2.12")), 1000);
    for milli in [2000, 4000, 9000] {
        put(&record, &used, &named("hello-2.12"), 0, &ran(milli));
    }
    put(&record, &used, &named("hello-2.12"), 137, &ran(64_000));
    closed(&record);
    assert_eq!(record.tally.uncommitted.load(Ordering::Relaxed), 0);
    assert_eq!(used.expect(&named("hello-2.13")), 4000);
    assert_eq!(expected(&path, "hello-2.13"), 4000);
    let run_of = |(exit_code, milli): (i32, i64)| -> Fields {
        let name = ("x86_64-linux".to_owned(), "hello-2.12".to_owned());
        let oom = exit_code == 137;
        (name.0, name.1, exit_code, 1000, milli * 1000, 7 << 20, oom)
    };
    let all = [(0, 2000), (0, 4000), (0, 9000), (137, 64_000)];
    let all: Vec<Fields> = all.into_iter().map(run_of).collect();
    assert_eq!(rows(&path), all);
    let mode: String = pragma(&Connection::open(&path).unwrap(), "journal_mode");
    assert_eq!(mode, "wal");
}

/// A record of `user_version` 2 gains the columns and the dispatch
/// table of 4, its rows kept with their ids, and is written on; its
/// older rows fold cores only.
#[test]
fn a_record_of_version_2_is_widened_and_keeps_its_rows() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let v2 = format!(
        "{TABLE}; PRAGMA user_version = 2; INSERT INTO result \
         VALUES (7, 1, 'x86_64-linux', 'hello-2.12', 0, 1000, 9000000, 7340032, 0);"
    );
    run(&path, &v2);
    let (record, used) = opened(&path);
    assert!(writes(&record), "not written");
    let hello = named("hello-2.12");
    assert_eq!((used.expect(&hello), used.secs(&hello)), (9000, None));
    let of = Of {
        build: "b",
        key: "k",
        ..Of::default()
    };
    record.result(&used, &hello, 0, &ran(4000), &of, ("a", true));
    closed(&record);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(pragma::<i64>(&conn, "user_version"), VERSION);
    let sql = "SELECT id, build, key FROM result ORDER BY id";
    let mut ids = conn.prepare(sql).unwrap();
    let id = |r: &rusqlite::Row<'_>| Ok((r.get(0)?, r.get(1)?, r.get(2)?));
    let ids: Vec<(i64, Option<String>, Option<String>)> =
        ids.query_map([], id).unwrap().map(Result::unwrap).collect();
    let b = (Some("b".to_owned()), Some("k".to_owned()));
    assert_eq!(ids, [(7, None, None), (8, b.0, b.1)]);
    let (next, folded) = opened(&path);
    closed(&next);
    assert_eq!(folded.expect(&hello), 6500);
    assert_eq!(folded.secs(&hello), Some(1.0));
}

/// A record of `user_version` 3 as either earlier hub wrote it, one
/// with the workers' columns and one with the build's and `dispatch`,
/// gains what it lacks of 4 and folds what it holds.
#[test]
fn a_record_of_either_version_3_gains_what_it_lacks() {
    let workers = format!("{TABLE}; {WORKERS} PRAGMA user_version = 3;");
    let widened = format!("{TABLE}; {WIDEN} {DISPATCH_TABLE}; PRAGMA user_version = 3;");
    let into = "INSERT INTO result (at_ms, system, name, exit_code, wall_ms, cpu_usec, \
                peak_memory_bytes, oom_killed";
    // A peak measured: a run without one teaches nothing.
    let row = "1, 'x86_64-linux', 'hello-2.12', 0, 2000, 8000000, 1, 0";
    let cases = [
        (
            workers,
            format!("{into}, worker, quiet) VALUES ({row}, 'a', 1)"),
            Some(2.0),
        ),
        (widened, format!("{into}) VALUES ({row})"), None),
    ];
    for (n, (schema, insert, secs)) in cases.into_iter().enumerate() {
        let (_dir, path) = nowhere();
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        run(&path, &schema);
        run(&path, &insert);
        let (record, used) = opened(&path);
        assert!(writes(&record), "case {n} not written");
        let hello = named("hello-2.12");
        let read = (used.expect(&hello), used.secs(&hello));
        assert_eq!(read, (4000, secs), "case {n}");
        put(&record, &used, &hello, 0, &ran(4000));
        closed(&record);
        let conn = Connection::open(&path).unwrap();
        assert_eq!(pragma::<i64>(&conn, "user_version"), VERSION, "case {n}");
        assert_eq!(expected(&path, "hello-2.12"), 4000, "case {n}");
    }
}

/// A record whose directory is not there is made with it, and every
/// commit of its writer is synced.
#[test]
fn a_record_that_is_missing_is_made_and_its_commits_are_synced() {
    let (_dir, path) = nowhere();
    let (conn, lock, _used) = take(&path, &Arc::default()).unwrap().unwrap();
    assert_eq!(pragma::<i64>(&conn, "synchronous"), 2, "FULL");
    batch(&conn, &Tally::default(), &["hello-2.12"]);
    release(conn, lock);
    assert_eq!(names(&path), ["hello-2.12"]);
    assert_eq!(expected(&path, "hello-2.13"), 3000);
}

/// A count that SQLite's integer cannot hold is stored as the largest
/// it can.
#[test]
fn a_count_past_sqlites_integer_is_stored_as_the_largest() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    let usage = BuildUsage {
        wall_ms: u64::MAX,
        cpu_usec: u64::MAX,
        peak_memory_bytes: u64::MAX,
        oom_killed: false,
        frozen_ms: 0,
        profile: None,
    };
    put(&record, &used, &named("hello-2.12"), 1, &usage);
    closed(&record);
    let row = rows(&path).remove(0);
    assert_eq!((row.3, row.4, row.5), (i64::MAX, i64::MAX, i64::MAX));
}

/// A file that is not this hub's record is left byte for byte, and
/// the hub starts from nothing learned and records nothing: a file
/// that is no database, a database with another table, the record's
/// table under another `user_version`, a `result` table with the
/// record's columns and one more, and a file of `user_version` 1 that
/// is neither record of 1 (carry).
#[test]
fn a_file_of_another_schema_is_left_byte_for_byte() {
    let wider = TABLE.replace("oom_killed INTEGER NOT NULL", "oom_killed, worker");
    let others = [
        "",
        "CREATE TABLE other (x);",
        &format!("{TABLE}; PRAGMA user_version = {};", VERSION + 1),
        &format!("{wider}; PRAGMA user_version = {VERSION};"),
        &format!("{PLAIN_1}; CREATE TABLE other (x); PRAGMA user_version = 1;"),
    ];
    for (n, other) in others.into_iter().enumerate() {
        let (_dir, path) = nowhere();
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        if n == 0 {
            fs::write(&path, "not a database\n").unwrap();
        } else {
            run(&path, other);
        }
        let before = fs::read(&path).unwrap();
        let (record, used) = opened(&path);
        assert!(!writes(&record), "case {n} is written");
        assert_eq!(used.expect(&named("hello-2.12")), 1000, "case {n}");
        put(&record, &used, &named("hello-2.12"), 0, &ran(4000));
        closed(&record);
        assert_eq!(used.expect(&named("hello-2.12")), 4000, "case {n}");
        assert_eq!(fs::read(&path).unwrap(), before, "case {n} changed");
    }
}

/// A record with a row that does not read (a time that is no number, a
/// count below zero) teaches nothing, not what the rows before it
/// would, and is not written.
#[test]
fn a_record_with_a_row_that_does_not_read_teaches_nothing() {
    for wall_ms in ["'soon'", "-1"] {
        let (_dir, path) = nowhere();
        let (record, used) = opened(&path);
        put(&record, &used, &named("hello-2.12"), 0, &ran(4000));
        closed(&record);
        assert_eq!(expected(&path, "hello-2.12"), 4000);
        let odd = "INSERT INTO result (at_ms, system, name, exit_code, wall_ms, cpu_usec, \
                   peak_memory_bytes, oom_killed) VALUES (1, 'x86_64-linux', 'hello-2.12', 0, ";
        run(&path, &format!("{odd}{wall_ms}, 4000000, 0, 0)"));
        let before = fs::read(&path).unwrap();
        let (record, used) = opened(&path);
        assert!(!writes(&record), "{wall_ms} is read");
        assert_eq!(used.expect(&named("hello-2.12")), 1000, "{wall_ms}");
        assert_eq!(fs::read(&path).unwrap(), before);
    }
}

/// The fold learns the rows in the order they were written: of nine
/// runs of a name, the last eight.
#[test]
fn the_fold_learns_the_last_eight_runs_of_a_name_in_order() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    for milli in (1..=9).map(|n| n * 1000) {
        put(&record, &used, &named("hello-2.12"), 0, &ran(milli));
    }
    closed(&record);
    assert_eq!(used.expect(&named("hello-2.12")), 5500);
    assert_eq!(expected(&path, "hello-2.12"), 5500, "not in order");
}

/// The fold of a record counts its reading, which the hub's start
/// reads to ask for more time while it moves (sd::extending_start):
/// 500 rows take SQLite well past a thousand steps.
#[test]
fn the_fold_counts_its_progress() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    assert_eq!(record.progress.load(Ordering::Relaxed), 0, "nothing read");
    for _ in 0..500 {
        put(&record, &used, &named("hello-2.12"), 0, &ran(4000));
    }
    closed(&record);
    let (next, _used) = opened(&path);
    closed(&next);
    assert!(next.progress.load(Ordering::Relaxed) > 0);
}

/// A run of `ms` milliseconds at one core.
fn took(ms: u64) -> BuildUsage {
    BuildUsage {
        wall_ms: ms,
        cpu_usec: ms * 1000,
        ..BuildUsage::default()
    }
}

/// The next hub reads each worker's speed and a name's seconds as the
/// first learned them: from the runs that succeeded, by the worker
/// each ran on, compared only where its dispatch was quiet.
#[test]
fn the_next_open_folds_the_speeds_the_hub_learned() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    let hello = named("hello-2.12");
    let runs = [
        ("a", 2000, true),
        ("b", 4000, true),
        ("b", 40_000, false),
        ("a", 2000, true),
        ("b", 4000, true),
        ("a", 30_000, false),
    ];
    for (on, ms, quiet) in runs {
        record.result(&used, &hello, 0, &took(ms), &Of::default(), (on, quiet));
    }
    record.result(&used, &hello, 1, &took(9000), &Of::default(), ("a", true));
    closed(&record);
    let learned = (used.speed("a"), used.speed("b"), used.secs(&hello));
    assert!(learned.0.unwrap() > learned.1.unwrap(), "{learned:?}");
    let (next, folded) = opened(&path);
    closed(&next);
    let read = (folded.speed("a"), folded.speed("b"), folded.secs(&hello));
    assert_eq!(read, learned);
}

/// The next hub expects what this one learned: from every result, its
/// peak too, one frozen, one killed for memory, one failed and one
/// declaring big-parallel.
#[test]
fn the_fold_learns_what_the_hub_learned_live() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    let big = BuildRequest {
        required_features: vec!["big-parallel".into()],
        ..named("big-1.0")
    };
    let killed = BuildUsage {
        peak_memory_bytes: 9 << 30,
        ..ran(64_000)
    };
    let frozen = BuildUsage {
        frozen_ms: 500,
        ..ran(4000)
    };
    let results = [
        (named("hello-2.12"), 0, frozen),
        (named("hello-2.12"), 137, killed),
        (named("other-1.0"), 1, ran(2000)),
        (big.clone(), 0, ran(9000)),
    ];
    for (req, exit_code, usage) in &results {
        put(&record, &used, req, *exit_code, usage);
    }
    closed(&record);
    let (again, folded) = opened(&path);
    closed(&again);
    let asked = [
        named("hello-2.13"),
        named("hello-x-1"),
        named("other-1.0"),
        big,
    ];
    for req in &asked {
        assert_eq!(folded.expected(req), used.expected(req));
    }
    assert_eq!(folded.peak(&named("hello-2.13")), 9 << 30);
    let failed = folded.expected(&named("other-1.0"));
    assert_eq!(failed.level.name(), "key", "a failed run's peak");
}

/// A result whose name cannot be read is a row, its name '', and the
/// next hub learns from it what this one did: its class, and no name.
#[test]
fn a_result_without_a_name_is_a_row_and_the_next_hub_learns_its_class() {
    let (_dir, path) = nowhere();
    let (record, used) = opened(&path);
    let nameless = BuildRequest {
        system: "x86_64-linux".into(),
        ..Default::default()
    };
    put(&record, &used, &nameless, 0, &ran(4000));
    closed(&record);
    assert_eq!(names(&path), [""]);
    let (again, folded) = opened(&path);
    closed(&again);
    assert_eq!(folded.expect(&named("hello-2.12")), 4000);
    assert_eq!((folded.keys(), used.keys()), (0, 0));
}

/// While one hub writes a record, another that opens it folds what it
/// reads and records nothing, and says so; the writer says what it
/// folded.
#[test]
fn a_second_opener_folds_and_records_nothing() {
    let (_dir, path) = nowhere();
    let (earlier, learned) = opened(&path);
    put(&earlier, &learned, &named("hello-2.12"), 0, &ran(4000));
    closed(&earlier);
    testlog::capture();
    let (first, _learned) = opened(&path);
    let folded = testlog::line("build record folded");
    assert!(folded.contains("rows=1 keys=1"), "{folded}");
    let (second, used) = opened(&path);
    assert!(writes(&first) && !writes(&second));
    assert_eq!(used.expect(&named("hello-2.12")), 4000, "not folded");
    let line = testlog::line("not written by this hub");
    assert!(line.contains("rows=1"), "{line}");
    put(&second, &used, &named("other-1.0"), 0, &ran(4000));
    closed(&second);
    closed(&first);
    assert_eq!(second.tally.uncommitted.load(Ordering::Relaxed), 0);
    assert_eq!(names(&path), ["hello-2.12"]);
    let (third, _used) = opened(&path);
    assert!(writes(&third), "the lock outlived its writer");
    closed(&third);
}

/// A released record can be taken again while a copy of its lock's
/// descriptor lives on, as in a child forked meanwhile.
#[test]
fn a_released_record_is_free_while_a_copy_of_its_lock_lives() {
    let (_dir, path) = nowhere();
    let (conn, lock, _used) = take(&path, &Arc::default()).unwrap().unwrap();
    let copy = lock.try_clone().unwrap();
    release(conn, lock);
    let free = take(&path, &Arc::default()).unwrap().is_some();
    assert!(free, "the copy holds the lock");
    drop(copy);
}

/// A batch whose commit fails is kept, in order, and committed with
/// the next rows, the failure counted: the file refuses rows while a
/// flag of the test's is set (a trigger), then takes them. Rows still
/// not committed as the writer's channel closes are said lost.
#[test]
fn a_failed_batch_is_kept_and_committed_with_the_next() {
    let (_dir, path) = nowhere();
    let (conn, _lock, _used) = take(&path, &Arc::default()).unwrap().unwrap();
    let refuse = "CREATE TABLE flag (fail INTEGER); INSERT INTO flag VALUES (1); \
                  CREATE TRIGGER refuse BEFORE INSERT ON result WHEN (SELECT fail FROM flag) \
                  BEGIN SELECT RAISE(ABORT, 'refused'); END;";
    run(&path, refuse);
    let tally = Tally::default();
    tally.uncommitted.store(2, Ordering::Relaxed);
    let mut pending = vec![row("first-1"), row("second-1")];
    commit(&conn, &mut pending, &tally, "kept");
    let counts = |t: &Tally| {
        let load = |n: &AtomicU64| n.load(Ordering::Relaxed);
        (load(&t.uncommitted), load(&t.failed))
    };
    assert_eq!((pending.len(), counts(&tally)), (2, (2, 1)));
    assert!(names(&path).is_empty());
    run(&path, "UPDATE flag SET fail = 0");
    tally.uncommitted.store(3, Ordering::Relaxed);
    pending.push(row("third-1"));
    commit(&conn, &mut pending, &tally, "kept");
    assert_eq!((pending.len(), counts(&tally)), (0, (0, 1)));
    assert_eq!(names(&path), ["first-1", "second-1", "third-1"]);
    run(&path, "UPDATE flag SET fail = 1");
    testlog::capture();
    batch(&conn, &tally, &["fourth-1"]);
    assert_eq!(counts(&tally), (1, 3));
    testlog::line("rows not committed, lost as the hub stops");
}

/// A record whose writer's channel is `rows`, the writer's end told
/// by the sender returned.
fn written_to(rows: mpsc::Sender<Vec<Row>>) -> (Record, oneshot::Sender<()>) {
    let record = Record::default();
    let (done, written) = oneshot::channel();
    *record.writer.lock().unwrap() = Some((rows, written));
    (record, done)
}

/// A result is a row where the record is written; one the writer is
/// not there to take stays uncommitted.
#[test]
fn a_row_the_writer_is_not_there_to_take_stays_uncommitted() {
    let (never_opened, used) = (Record::default(), Used::default());
    put(&never_opened, &used, &named("hello-2.12"), 0, &ran(4000));
    assert_eq!(never_opened.tally.uncommitted.load(Ordering::Relaxed), 0);
    assert!(never_opened.close().is_none());
    let (tx, rx) = mpsc::channel();
    let (record, _done) = written_to(tx);
    put(&record, &used, &named("hello-2.12"), 0, &ran(4000));
    let sent: Vec<Row> = rx.try_iter().flatten().collect();
    assert_eq!(sent.len(), 1);
    let now = matches!(sent[0].values[0], Value::Integer(t) if t > 1_700_000_000_000);
    assert!(now, "the time is now");
    assert_eq!(record.tally.uncommitted.load(Ordering::Relaxed), 1);
    drop(rx);
    put(&record, &used, &named("hello-2.12"), 0, &ran(4000));
    assert_eq!(record.tally.uncommitted.load(Ordering::Relaxed), 2);
}

/// The hub's stop waits for the writer's last commit however long it
/// takes: an hour on tokio's clock, then as long as the writer has not
/// ended; and not at all once it has, or where there is none.
#[tokio::test(start_paused = true)]
async fn the_stop_waits_for_the_last_commit_however_long() {
    let (tx, _rx) = mpsc::channel();
    let (record, done) = written_to(tx);
    let stop = record.stop();
    tokio::pin!(stop);
    tokio::select! {
        () = &mut stop => panic!("the stop did not wait for the last commit"),
        () = tokio::time::sleep(Duration::from_secs(3600)) => {}
    }
    drop(done);
    let start = Instant::now();
    stop.await;
    record.stop().await;
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert!(!writes(&record));
}

/// A lock file left as another user's, which this one cannot write,
/// still locks the record and is taken.
#[test]
fn a_lock_file_this_user_cannot_write_still_locks() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let lock = path.with_extension("sqlite.lock");
    File::create(&lock).unwrap();
    fs::set_permissions(&lock, fs::Permissions::from_mode(0o444)).unwrap();
    let (first, _used) = opened(&path);
    assert!(writes(&first), "a lock file it cannot write refused");
    let (second, _used) = opened(&path);
    assert!(!writes(&second), "not locked");
    closed(&second);
    closed(&first);
}

/// A result whose usage has a profile gets a `profile` row, by its
/// result row's at_ms and build id, each list a JSON array; one without
/// gets none. A record written before the table is folded as before and
/// gains it as this hub opens it.
#[test]
fn a_profile_is_a_row_by_its_results_at_ms_and_id_and_an_older_record_gains_its_table() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    run(&path, &format!("{TABLE}; PRAGMA user_version = 2;"));
    run(
        &path,
        "INSERT INTO result VALUES (7, 1, 'x86_64-linux', 'hello-2.12', 0, 1000, 2000000, 1, 0)",
    );
    let (record, used) = opened(&path);
    assert_eq!(used.expect(&named("hello-2.12")), 2000, "the old row folds");
    let mut usage = ran(3000);
    usage.profile = Some(BuildProfile {
        running_usec: vec![200_000, 61_000],
        cpu_usec: vec![400_000, 1_921_500],
        runnable_milli: vec![1000, 31_500],
        memory_bytes: vec![1 << 30, 7],
    });
    put(&record, &used, &named("hello-2.12"), 0, &ran(1000));
    put(&record, &used, &named("hello-2.12"), 0, &usage);
    closed(&record);
    let uncommitted = record.tally.uncommitted.load(Ordering::Relaxed);
    assert_eq!(uncommitted, 0, "rows not committed");
    let conn = Connection::open(&path).unwrap();
    let count: i64 = conn
        .query_row("SELECT count(*) FROM profile", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1, "profile rows");
    let sql = "SELECT p.at_ms = r.at_ms AND p.id = r.build, p.running_usec || ' ' || \
               p.cpu_usec || ' ' || p.runnable || ' ' || p.memory \
               FROM profile p, result r WHERE r.id = 9 AND r.cpu_usec = 3000000";
    let got: (bool, String) = conn
        .query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap();
    let lists = "[200000,61000] [400000,1921500] [1000,31500] [1073741824,7]";
    assert_eq!(got, (true, lists.to_owned()));
}
