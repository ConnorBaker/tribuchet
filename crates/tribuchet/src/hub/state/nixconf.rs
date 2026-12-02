//! The nix.conf fragment's file, written off the runtime by its one writer.

use std::path::PathBuf;

use tokio::runtime::Handle;
use tokio::sync::watch;

use super::{HubState, machines};
use crate::config::NixConfig;

impl HubState {
    /// The fragment's one writer: each time it wakes it writes the newest
    /// rendering (the watch keeps no other), off the runtime.
    pub(in crate::hub) fn nix_config_writer(cfg: NixConfig) -> (NixConfig, watch::Sender<String>) {
        let (tx, mut rx) = watch::channel(String::new());
        let path = cfg.path.clone();
        tokio::spawn(async move {
            while rx.changed().await.is_ok() {
                let (path, content) = (path.clone(), rx.borrow_and_update().clone());
                // Skipped when nothing changed (e.g. a worker reconnects with
                // the same capabilities), and with it the daemon restart the
                // watching path unit would trigger.
                let write = move || machines::write_changed(&path, &content);
                drop(tokio::task::spawn_blocking(write).await);
            }
        });
        (cfg, tx)
    }
}

/// The newest renderings of the fragment and the farm, written where no
/// writer is left: a runtime that stopped dropped its writers' tasks, and
/// it drops a blocking task unrun, so the write is made by that task's
/// drop, on this thread, which no longer drives tasks. Where the runtime
/// runs, the task runs and writes nothing. So a hub that stops still
/// writes its workers' departures. No I/O under a lock, no wait.
pub(super) fn at_stop(state: &HubState) {
    let Some((cfg, tx)) = &state.nix_config else {
        return;
    };
    if tx.receiver_count() > 0 || Handle::try_current().is_err() {
        return;
    }
    let mut writes = vec![(cfg.path.clone(), tx.borrow().clone())];
    if let (Some(path), Some((_, farm))) = (&cfg.farm_path, &state.farm) {
        writes.push((path.clone(), farm.borrow().clone()));
    }
    let mut unrun = Unrun(writes);
    drop(tokio::task::spawn_blocking(move || unrun.0.clear()));
}

/// Writes made when dropped, unless cleared first.
struct Unrun(Vec<(PathBuf, String)>);

impl Drop for Unrun {
    fn drop(&mut self) {
        for (path, content) in self.0.drain(..) {
            machines::write_changed(&path, &content);
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;
    use std::sync::{Arc, mpsc};
    use std::thread;
    use std::time::{Duration, Instant};

    use super::*;
    use crate::hub::state::write_atomic;

    /// A nix.conf fragment write that does not finish holds neither
    /// the register or deregister that asked for it nor `worker_caps`, which
    /// every take_job reads. A FIFO stands for such a file: reading it waits
    /// for a writer.
    #[test]
    fn a_stuck_nix_conf_write_holds_neither_its_caller_nor_worker_caps() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nix.conf");
        nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRWXU).unwrap();
        let rt = tokio::runtime::Runtime::new().unwrap();
        let _rt = rt.enter();
        let mut state = HubState::for_test(Duration::ZERO);
        state.nix_config = Some(HubState::nix_config_writer(NixConfig {
            path: path.clone(),
            attach_program: "/attach".into(),
            oversubscribe_percent: 100,
            max_jobs_cap: 1,
            farm_path: None,
        }));
        let state = Arc::new(state);
        let (tx, rx) = mpsc::channel();
        let s = state.clone();
        thread::spawn(move || {
            s.regen_nix_config();
            tx.send(()).unwrap();
        });
        let returned = rx.recv_timeout(Duration::from_secs(10)).is_ok();
        let caps_free = state.worker_caps.try_lock().is_ok();
        // Let the read go: a writer opens the FIFO and closes it. Its open waits
        // for a reader, so it waits apart: a write that reads nothing first
        // replaces the FIFO, and the open would wait for ever.
        let fifo = path.clone();
        thread::spawn(move || fs::OpenOptions::new().write(true).open(fifo));
        assert!(returned, "regen_nix_config waited on the fragment's file");
        assert!(
            caps_free,
            "worker_caps was held across the fragment's write"
        );
        let end = Instant::now() + Duration::from_secs(10);
        while !fs::symlink_metadata(&path).unwrap().is_file() {
            assert!(Instant::now() < end, "the fragment was never written");
            thread::sleep(Duration::from_millis(10));
        }
        assert!(
            fs::read_to_string(&path)
                .unwrap()
                .starts_with("external-builders")
        );
    }

    fn hub_with_fragment(path: &Path) -> Arc<HubState> {
        let mut state = HubState::for_test(Duration::ZERO);
        state.nix_config = Some(HubState::nix_config_writer(NixConfig {
            path: path.into(),
            attach_program: "/attach".into(),
            oversubscribe_percent: 100,
            max_jobs_cap: 1,
            farm_path: None,
        }));
        Arc::new(state)
    }

    /// A write asked for once the runtime runs no blocking task any more,
    /// as a worker's departure is when the hub stops, is still made.
    #[test]
    fn a_nix_conf_write_asked_of_a_stopped_runtime_is_still_made() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nix.conf");
        let rt = tokio::runtime::Runtime::new().unwrap();
        let handle = rt.handle().clone();
        drop(rt);
        let _rt = handle.enter();
        hub_with_fragment(&path).regen_nix_config();
        assert!(fs::read_to_string(&path).is_ok_and(|c| c.starts_with("external-builders")));
    }

    /// An atomic write syncs its directory after the rename, so the new
    /// name survives a crash: a directory it cannot open to sync (here
    /// searchable and writable, not readable) fails the write. Root reads
    /// it all the same, so the test shows nothing as root and is skipped.
    #[test]
    fn an_atomic_write_fails_if_it_cannot_sync_its_directory() {
        if rustix::process::geteuid().is_root() {
            return;
        }
        let t = tempfile::tempdir().unwrap();
        let d = t.path().join("d");
        fs::create_dir(&d).unwrap();
        fs::set_permissions(&d, fs::Permissions::from_mode(0o300)).unwrap();
        let res = write_atomic(&d.join("f"), "x");
        fs::set_permissions(&d, fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(fs::read_to_string(d.join("f")).unwrap(), "x");
        assert!(res.is_err(), "the rename's directory went unsynced");
    }
}
