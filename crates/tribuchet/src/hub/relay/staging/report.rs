//! Where a staging stands, once per REPORT, until the build starts.

use std::sync::atomic::Ordering::Relaxed;

use super::Staging;
pub(super) use crate::report::Ticker;

impl Staging<'_> {
    /// Say where the staging stands, once per REPORT, until the needs
    /// line is logged: the hub knows a build started only by its worker.
    pub(in crate::hub::relay) fn report_if_due(&mut self) {
        if self.summed {
            return;
        }
        let Some(staging_s) = self.report.due() else {
            return;
        };
        let s = &*self.served;
        let caps = &self.state.worker_caps;
        let slots = caps
            .lock()
            .unwrap()
            .get(&self.sess.session)
            .map(|c| c.max_jobs);
        let idle = self.sess.admission.lock().unwrap().idle();
        // Where the Need being served waits: a Need never answered shows
        // apart from a slow link.
        let (permit_us, send_us) = self.waits_us();
        tracing::info!(
            id = self.job.id,
            worker = self.sess.worker.as_str(),
            staging_s,
            computing = self.tasks.len(),
            queued = self.queued.len(),
            serving = self.serving.is_some(),
            needs_received = self.received,
            needs = self.needs,
            chunks = self.chunks,
            cached = s.cached.load(Relaxed),
            repacked = s.repacked.load(Relaxed),
            plain_bytes = s.plain_bytes.load(Relaxed),
            wire_bytes = s.wire_bytes.load(Relaxed),
            serve_us = s.serve_us.load(Relaxed),
            slots = ?slots,
            idle = ?idle,
            worker_agents = worker_agents(slots, idle),
            permit_us,
            send_us,
            "build not started"
        );
    }
}

/// What a worker of `slots` with `idle` free has in build agents:
/// "none_reachable" with no slot, "none_free" with every one leased or
/// sent to, "some_free", or "unknown" while either is not known.
pub(super) fn worker_agents(slots: Option<u32>, idle: Option<u32>) -> &'static str {
    match (slots, idle) {
        (Some(0), _) => "none_reachable",
        (Some(_), Some(0)) => "none_free",
        (Some(_), Some(_)) => "some_free",
        (None, _) | (_, None) => "unknown",
    }
}
