//! The machines file at nix-config's farm-path: the known workers as the
//! machines the hub's nix-daemon hands builds on to, for a scheduler that
//! places builds here by their free slots.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::slice;

use serde_json::json;
use tokio::sync::watch;

use super::super::known::Systems;
use super::{HubState, WorkerCaps, unserved, write_atomic};

#[cfg(test)]
#[path = "machines_tests.rs"]
mod tests;

/// One machine per known worker, ordered by name: the features it honors
/// for each system, less unserved ones, and its job slots: 0 exactly while
/// it is not connected; once connected, the most any of its sessions has,
/// scaled by `percent`, and at least 1, since a reader takes `"jobs": 0` as
/// a machine that takes no build.
pub(super) fn render(
    known: &BTreeMap<String, Systems>,
    caps: &HashMap<u64, WorkerCaps>,
    percent: u32,
) -> String {
    let mut jobs: HashMap<&str, u64> = HashMap::new();
    for c in caps.values() {
        let scaled = (u64::from(c.max_jobs) * u64::from(percent) / 100).max(1);
        let have = jobs.entry(c.name.as_str()).or_default();
        *have = (*have).max(scaled);
    }
    let machines: Vec<_> = (known.iter())
        .map(|(name, systems)| {
            let systems: BTreeMap<&str, Vec<&str>> = (systems.iter())
                .map(|(system, have)| {
                    let offered = have.iter().filter(|f| !unserved(slice::from_ref(f)));
                    (system.as_str(), offered.map(String::as_str).collect())
                })
                .collect();
            let jobs = jobs.get(name.as_str()).copied().unwrap_or(0);
            json!({"jobs": jobs.min(u64::from(u32::MAX)), "systems": systems})
        })
        .collect();
    format!("{}\n", json!({ "machines": machines }))
}

impl HubState {
    /// Mirror the known workers to the farm file, from regen_nix_config,
    /// under the known set's lock and then the connected set's, as there.
    pub(in crate::hub) fn regen_farm(&self) {
        let Some((percent, tx)) = &self.farm else {
            return;
        };
        self.known.with_workers(|known| {
            let caps = self.worker_caps.lock().unwrap();
            tx.send_replace(render(known, &caps, *percent));
        });
    }

    /// The farm file's one writer, as nix_config_writer's.
    pub(in crate::hub) fn farm_writer(path: PathBuf, percent: u32) -> (u32, watch::Sender<String>) {
        let (tx, mut rx) = watch::channel(String::new());
        tokio::spawn(async move {
            while rx.changed().await.is_ok() {
                let (path, content) = (path.clone(), rx.borrow_and_update().clone());
                let write = move || write_changed(&path, &content);
                drop(tokio::task::spawn_blocking(write).await);
            }
        });
        (percent, tx)
    }
}

/// Write the fragment or the machines file unless it holds `content`.
pub(super) fn write_changed(path: &Path, content: &str) {
    // Skip the write when nothing changed (e.g. a worker reconnects
    // with the same capabilities); for the fragment that also skips
    // the daemon restart the watching path unit would trigger.
    if fs::read_to_string(path).is_ok_and(|cur| cur == content) {
        return;
    }
    if let Err(e) = write_atomic(path, content) {
        tracing::warn!(
            error = %e,
            path = %path.display(),
            "failed to write"
        );
    }
}
