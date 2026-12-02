//! The record's writer: a failed batch, rows it is not there to take, and
//! the stop's wait for its last commit.

use super::*;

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
