//! A delivery claimed once per adoption, and the ack that drops its
//! result.

use std::fs;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use tokio::sync::mpsc;

use super::{ResumableBuild, deliver};
use crate::errors::chain;
use crate::proto::{RunId, WorkerMessage};
use crate::worker::logtail::LogTail;
use crate::worker::{WorkerCtx, remove_build_dir};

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
                } else if e.delivery.delivering
                    || e.finished.as_ref().map(Arc::strong_count) != Some(1)
                {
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
    if e.delivery.resuming || e.delivery.delivered {
        return None;
    }
    e.delivery.delivering = true;
    e.delivery.delivered = true;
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
            e.delivery.resuming = false;
        }
        if e.delivery.delivering {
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
            e.delivery.delivering = next.is_some();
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
