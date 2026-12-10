use super::*;

/// The tables of the hub that wrote `user_version` 1 with dispatches,
/// as it made them.
const DISPATCHING_1: &str = "CREATE TABLE result (at_ms INTEGER NOT NULL, id TEXT NOT NULL, \
    key TEXT, system TEXT, drv TEXT, declared INTEGER NOT NULL, out_path TEXT, worker TEXT, \
    exit_code INTEGER NOT NULL, wall_ms INTEGER NOT NULL, cpu_usec INTEGER NOT NULL, \
    peak_memory_bytes INTEGER NOT NULL, oom_killed INTEGER NOT NULL, \
    frozen_ms INTEGER NOT NULL); CREATE TABLE dispatch (at_ms INTEGER NOT NULL, \
    id TEXT NOT NULL, key TEXT, worker TEXT, drv TEXT, resumed INTEGER, capacity INTEGER, \
    assignments INTEGER, free INTEGER, sent INTEGER, features TEXT, idle_elsewhere INTEGER, \
    learned TEXT, expect_mem INTEGER, expect_cores REAL, expect_secs REAL, oom_runs INTEGER, \
    load_mem INTEGER, load_cores REAL, memory INTEGER, cores REAL); \
    CREATE TABLE taught (result INTEGER PRIMARY KEY, quiet INTEGER NOT NULL); \
    PRAGMA user_version = 1;";

/// A dispatch row of build `id` to `worker` at `at`: resumed or not,
/// and the worker's load and the build's expected cores of its 8.
fn dispatched(at: i64, id: &str, worker: &str, resumed: bool, load: f64) -> String {
    format!(
        "INSERT INTO dispatch (at_ms, id, worker, drv, resumed, expect_cores, load_cores, cores) \
         VALUES ({at}, '{id}', '{worker}', 'hello-2.12', {}, 1.0, {load}, 8.0);",
        i32::from(resumed)
    )
}

/// A result row of build `id` on `worker` at `at`, of `ms` at one core.
fn resulted(at: i64, id: &str, worker: &str, ms: u64) -> String {
    format!(
        "INSERT INTO result VALUES ({at}, '{id}', 'k', 'x86_64-linux', 'hello-2.12', 0, NULL, \
         '{worker}', 0, {ms}, {}, 0, 0, 0);",
        ms * 1000
    )
}

/// A record of the hub that wrote `user_version` 1 with dispatches is
/// carried over to 4: its results in rowid order (not their times'),
/// each quiet as its `taught` row says, else as that hub's rule had it
/// from the dispatch it answered; its dispatches too; its tables kept
/// aside. The fold then learns what that hub did: the speeds and the
/// seconds `Used::ran` takes from the same runs in that order.
#[test]
fn a_record_with_dispatches_of_version_1_is_carried_over() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let nameless =
        "INSERT INTO result VALUES (40, 'x', NULL, NULL, NULL, 0, NULL, 'a', 0, 1, 1, 0, 0, 0);";
    let rows = [
        DISPATCHING_1.to_owned(),
        dispatched(10, "a1", "a", false, 1.0),
        dispatched(10, "b1", "b", false, 8.0),
        dispatched(20, "b2", "b", false, 1.0),
        dispatched(30, "a3", "a", true, 1.0),
        resulted(15, "a1", "a", 2000),
        resulted(14, "b1", "b", 4000),
        resulted(25, "b2", "b", 4000),
        resulted(35, "a3", "a", 2000),
        nameless.to_owned(),
        "INSERT INTO taught VALUES (1, 1), (2, 1);".to_owned(),
    ];
    run(&path, &rows.concat());
    let (record, used) = opened(&path);
    assert!(writes(&record), "not carried over");
    closed(&record);
    let conn = Connection::open(&path).unwrap();
    assert_eq!(pragma::<i64>(&conn, "user_version"), VERSION);
    let sql = "SELECT build, quiet FROM result ORDER BY id";
    let mut q = conn.prepare(sql).unwrap();
    let pair = |r: &rusqlite::Row<'_>| Ok((r.get(0)?, r.get(1)?));
    let carried: Vec<(String, bool)> = q.query_map([], pair).unwrap().map(Result::unwrap).collect();
    let quiet = [("a1", true), ("b1", true), ("b2", true), ("a3", false)];
    assert_eq!(carried, quiet.map(|(b, q)| (b.to_owned(), q)));
    let sql = "SELECT count(*), count(DISTINCT build), min(name) FROM dispatch";
    let sent = conn.query_row(sql, [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)));
    assert_eq!(sent.unwrap(), (4, 4, "hello-2.12".to_owned()));
    let aside = "SELECT count(*) FROM sqlite_master WHERE name IN ('result_v1', 'dispatch_v1')";
    let aside: i64 = conn.query_row(aside, [], |r| r.get(0)).unwrap();
    assert_eq!(aside, 2);
    let (live, hello) = (Used::default(), named("hello-2.12"));
    let runs = [("a", 2000), ("b", 4000), ("b", 4000), ("a", 2000)];
    for ((on, ms), (_, quiet)) in runs.into_iter().zip(quiet) {
        live.ran(&hello, Some(&took(ms)), on, quiet);
    }
    let read = |u: &Used| (u.speed("a"), u.speed("b"), u.secs(&hello));
    assert!(read(&used).1.is_some(), "no speed carried");
    assert_eq!(read(&used), read(&live));
}

/// A record of the hub that wrote `user_version` 1 with its one table
/// is carried over to 4, its rows in rowid order, its table kept aside.
#[test]
fn a_plain_record_of_version_1_is_carried_over() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let into = "INSERT INTO result VALUES";
    let row = "'x86_64-linux', 'hello-2.12', 0, 1000";
    // Each with a peak measured: a run without one teaches nothing.
    let run_of = |n: u64| format!("({n}, {row}, {n}000000, 1, 0)");
    let runs: Vec<String> = (1..=9).rev().map(run_of).collect();
    let runs = runs.join(", ");
    let plain = format!("{PLAIN_1}; PRAGMA user_version = 1; {into} {runs};");
    run(&path, &plain);
    let (record, used) = opened(&path);
    assert!(writes(&record), "not carried over");
    closed(&record);
    let expects = used.expect(&named("hello-2.12"));
    assert_eq!(expects, 4500, "not in rowid order");
    let conn = Connection::open(&path).unwrap();
    assert_eq!(pragma::<i64>(&conn, "user_version"), VERSION);
    let kept = "SELECT count(*) FROM result_v1";
    let kept: i64 = conn.query_row(kept, [], |r| r.get(0)).unwrap();
    assert_eq!(kept, 9);
}

/// A WAL database of another schema, with frames not yet checkpointed,
/// is left byte for byte, its WAL too, and nothing is recorded.
#[test]
fn a_wal_file_of_another_schema_and_its_wal_are_left_byte_for_byte() {
    let (_dir, path) = nowhere();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let db = Connection::open(&path).unwrap();
    db.set_db_config(
        rusqlite::config::DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        true,
    )
    .unwrap();
    db.execute_batch("PRAGMA journal_mode = WAL; PRAGMA user_version = 7; CREATE TABLE other (a);")
        .unwrap();
    drop(db);
    let wal = path.with_file_name("record.sqlite-wal");
    assert!(fs::metadata(&wal).unwrap().len() > 0, "no WAL frames left");
    let (before, wal_before) = (fs::read(&path).unwrap(), fs::read(&wal).unwrap());
    let (record, _) = opened(&path);
    assert!(fs::read(&wal).ok() == Some(wal_before), "the WAL written");
    assert!(fs::read(&path).unwrap() == before, "the file written");
    assert!(!writes(&record), "recording");
    closed(&record);
}
