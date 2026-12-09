//! Settling a worker-session loss of a dispatched build.
//!
//! A session's end is no evidence about the build. A run of it that
//! started (Started, or Resumed) and is known to have ended without an
//! outcome is: its worker is back without the build, or stages it
//! afresh. The dispatch after the loss settles that, and the worker
//! taking the build back by key and resuming it costs nothing. All else
//! is a loss in transport: the session died before a run started, while
//! a run was resumed or its result delivered, the worker dropped the
//! result (ResultGone), or the run's worker, not back within its grace
//! or with another worker holding the build, may still run it. Each
//! session's end counts once.

use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use super::producer;
use super::state::{HubState, Job, WorkerCaps};
// give_up and cannot live in hub.rs; producer.rs reaches cannot here.
pub(super) use super::cannot;
use super::{count, give_up};

/// How far the build's run is known to have got, across dispatches.
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub(super) enum Run {
    #[default]
    Unstarted,
    Started,
    Finished,
}

/// What one dispatch established about the build's run.
#[derive(Default)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent facts, each set once"
)]
pub(super) struct Dispatch {
    /// The assignment went out to the worker.
    pub(super) sent: bool,
    /// The worker asked for the build's inputs: it staged it afresh.
    pub(super) staged: bool,
    /// How far a run the worker said it holds got: it started (Started)
    /// or the worker holds one (Resumed); it finished (as Resumed said,
    /// or its successful result arrived).
    pub(super) reached: Run,
    /// The worker said it holds a run of the build already (Resumed).
    pub(super) resumed: bool,
    /// A producer's run ended as no attach fetched its listener
    /// (handoff_expired): how its dispatch moved it, not what it does.
    pub(super) expired: bool,
}

impl Dispatch {
    /// The run after this dispatch, `before` it: one staged afresh is a
    /// new run.
    fn run(&self, before: Run) -> Run {
        if self.staged || self.reached > Run::Unstarted {
            self.reached
        } else {
            before
        }
    }
}

/// The loss of a build with the session of the worker that ran it,
/// which the next dispatch settles. The worker likely still runs it and
/// re-registers shortly: until `until`, the build is kept for it.
pub(super) struct Loss {
    /// Name the worker registers with, the identity a reconnect keeps.
    worker: String,
    /// Id of the session that died.
    session: u64,
    /// On tokio's clock, the machine's unless a test pauses it.
    until: Instant,
    /// How far the build's run got, by what the dispatches so far said.
    run: Run,
    /// The session's end was counted in transport as it happened.
    charged: bool,
}

impl Loss {
    /// Within the grace and the worker is not back. Back means
    /// registered with its held keys: from then on those route the job.
    pub(super) fn awaited(
        &self,
        workers: &HashMap<u64, WorkerCaps>,
        holding: &HashMap<u64, HashSet<String>>,
    ) -> bool {
        tokio::time::Instant::now().into_std() < self.until && !self.back(workers, holding)
    }

    /// Its worker is back: registered again, with the keys it holds.
    fn back(
        &self,
        workers: &HashMap<u64, WorkerCaps>,
        holding: &HashMap<u64, HashSet<String>>,
    ) -> bool {
        workers
            .iter()
            .any(|(id, c)| *id != self.session && c.name == self.worker && holding.contains_key(id))
    }
}

/// Count one loss of `job`; past its cap the build is given up, kept only
/// for clients whose Nix would not build it.
async fn charge(state: &HubState, mut job: Job, transport: bool) -> Option<Job> {
    match count(&mut job, transport) {
        Ok(()) => Some(job),
        Err(why) => give_up(state, job, why, true).await,
    }
}

/// Count the loss of a sent dispatch whose session died, or whose worker
/// dropped its result or said it no longer has the build (`gone`), on
/// `worker`'s session (its id and name), by what the dispatch said. The
/// job comes back with the loss pending, unless this loss was one too
/// many.
pub(super) async fn lost(
    state: &HubState,
    mut job: Job,
    dispatch: &Dispatch,
    gone: bool,
    (session, worker): (u64, String),
) -> Option<Job> {
    let before = job.loss.as_ref().map_or(Run::Unstarted, |l| l.run);
    if dispatch.staged && before == Run::Started {
        // Taken back by key and staged afresh: the run before is gone.
        state.lost.mark(&job.key);
        job = charge(state, job, false).await?;
    }
    let run = dispatch.run(before);
    // Its worker says it no longer has the started run: it ended, a
    // genuine loss.
    let ended = gone && run == Run::Started;
    if ended {
        // A relayed producer's run ended: settled here, no fresh run.
        job = producer::lost_relayed(state, job, "gone").await?;
        // With no known cause: its key runs alone from now on. A
        // producer's listener that reached no attach is a known one.
        if !dispatch.expired {
            state.lost.mark(&job.key);
        }
    }
    // A run started here may go on, or ended without an outcome: the
    // next dispatch settles which. A finished run's dropped result is a
    // loss in transport: its run had an outcome, which the farm lost. A
    // producer's listener that reached no attach (gone too) is charged
    // now, as transport: how it was moved, not what it does.
    let pending =
        !gone && run == Run::Started && dispatch.reached == Run::Started && !dispatch.resumed;
    if !pending {
        job = charge(state, job, dispatch.expired || !ended).await?;
    }
    let charged = !pending;
    // A worker restart drops the session but not the build: keep it for
    // that worker until it re-registers, or the grace ends, instead of
    // running it a second time elsewhere. One that dropped the result,
    // or that said it no longer has the build, is waited for no longer;
    // its next dispatch starts the build over.
    let (run, grace) = if gone {
        (Run::Unstarted, Duration::ZERO)
    } else {
        (run, state.worker_grace)
    };
    job.loss = Some(Loss {
        worker,
        session,
        until: tokio::time::Instant::now().into_std() + grace,
        run,
        charged,
    });
    Some(job)
}

/// Settle the loss pending on `job`, now taken for a session of the
/// worker `name`, by key if it holds the build.
pub(super) async fn settle(
    state: &HubState,
    mut job: Job,
    name: &str,
    by_key: bool,
) -> Option<Job> {
    let Some(loss) = job.loss.take() else {
        return Some(job);
    };
    if by_key && loss.worker == name {
        // What its own worker says of it settles the loss (lost).
        job.loss = Some(loss);
        return Some(job);
    }
    if loss.run != Run::Started {
        return Some(job);
    }
    // Taken fresh with its worker back, that worker is back without it.
    // Not back, or another worker holds it: the run may go on.
    let back = {
        let held = state.held.lock().unwrap();
        let workers = state.worker_caps.lock().unwrap();
        loss.back(&workers, &held)
    };
    if !by_key && back {
        state.lost.mark(&job.key);
        charge(state, job, false).await
    } else if loss.charged {
        Some(job)
    } else {
        charge(state, job, true).await
    }
}
