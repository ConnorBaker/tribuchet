//! What the hub asks of its record: open it, hand it results and
//! dispatches, and stop it.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;

use rusqlite::types::Value;
use tokio::sync::oneshot;

use super::super::placement::{Used, declared, name_of};
use super::{
    Dispatched, INSERT_DISPATCH, INSERT_DRV_PATH, INSERT_PROFILE, INSERT_RESULT, INSERT_SOURCE, Of,
    Record, Row, Writer, cores, fold, int, now_ms, out_path, profile_values, release, take, write,
};
use crate::proto::{BuildRequest, BuildUsage};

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
            used.ran_of(req, Some(usage), (on, quiet), of.sources);
        } else {
            used.result_of(req, exit_code, usage, of.sources);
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
        if let Some(sources) = of.sources {
            let (id, sources) = (of.build.to_owned(), sources.to_owned());
            rows.push(Row {
                sql: INSERT_SOURCE,
                values: vec![at_ms.into(), id.into(), sources.into()],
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

    /// The row joining build `of` to the client's `.drv` (R1): only
    /// where build.json carried drvPath. Recorded, never read back.
    pub(in crate::hub) fn drv_path(&self, of: &Of<'_>, drv_path: Option<&str>) {
        let Some(drv_path) = drv_path else {
            return;
        };
        let writer = self.writer.lock().unwrap();
        let values = vec![
            now_ms().into(),
            of.build.to_owned().into(),
            of.key.to_owned().into(),
            drv_path.to_owned().into(),
        ];
        let row = Row {
            sql: INSERT_DRV_PATH,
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
