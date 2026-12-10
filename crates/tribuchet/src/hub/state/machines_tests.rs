//! The machines file the hub keeps at nix-config's farm-path.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::{render, write_changed};
use crate::config::NixConfig;
use crate::hub::CapsGuard;
use crate::hub::state::{HubState, WorkerCaps, write_atomic};

/// A hub whose fragment is rendered for `dir`, with farm-path set there
/// when `farm`, at the fragment's percent, as the starting hub sets it.
fn hub(dir: &Path, farm: bool) -> Arc<HubState> {
    let mut state = HubState::for_test(Duration::from_secs(30));
    let cfg = NixConfig {
        path: dir.join("nix.conf"),
        attach_program: "/attach".into(),
        oversubscribe_percent: 150,
        max_jobs_cap: 256,
        farm_path: farm.then(|| dir.join("farm.json")),
    };
    let percent = cfg.oversubscribe_percent;
    state.farm = (cfg.farm_path.as_ref()).map(|_| (percent, watch::channel(String::new()).0));
    state.nix_config = Some((cfg, watch::channel(String::new()).0));
    Arc::new(state)
}

/// The machines file's newest rendering, the one its writer writes; empty
/// before the first.
fn machines(state: &HubState) -> String {
    let (_, rendered) = state.farm.as_ref().unwrap();
    rendered.borrow().clone()
}

fn caps(name: &str, system: &str, features: &[&str], max_jobs: u32) -> WorkerCaps {
    let features = features.iter().map(|f| (*f).to_owned()).collect();
    WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: [(system.to_owned(), features)].into(),
        max_jobs,
    }
}

/// One machine per known worker, ordered by name: its features less
/// unserved ones for each system, and the most job slots any of its
/// sessions has, scaled by the percent and not capped, at least 1; 0 for a
/// worker that left.
#[test]
fn known_workers_are_machines_with_scaled_job_slots() {
    let dir = tempfile::tempdir().unwrap();
    let state = hub(dir.path(), true);
    let left = CapsGuard::bare(state.clone(), caps("c", "aarch64-linux", &[], 2));
    drop(left);
    let a = |max_jobs| {
        let advertised = ["kvm", "big-parallel", "recursive-nix"];
        let mut w = caps("a", "x86_64-linux", &advertised, max_jobs);
        w.systems.insert("i686-linux".to_owned(), HashSet::new());
        CapsGuard::bare(state.clone(), w)
    };
    let (_small, _wide) = (a(3), a(1000));
    let _idle = CapsGuard::bare(state.clone(), caps("b", "aarch64-linux", &[], 0));

    let arm = r#""systems":{"aarch64-linux":[]}"#;
    let x86 = r#""systems":{"i686-linux":[],"x86_64-linux":["big-parallel","kvm"]}"#;
    let want = format!(r#"[{{"jobs":1500,{x86}}},{{"jobs":1,{arm}}},{{"jobs":0,{arm}}}]"#);
    let want = format!("{{\"machines\":{want}}}\n");
    assert_eq!(machines(&state), want, "three known workers");
}

/// The file follows a worker: written at its registration, left as it
/// is while its text does not change, at 0 once it left, and without it
/// once it is forgotten.
#[test]
fn the_file_follows_a_worker() {
    let dir = tempfile::tempdir().unwrap();
    let state = hub(dir.path(), true);
    let read = || machines(&state);
    let at = |jobs: u32| {
        format!("{{\"machines\":[{{\"jobs\":{jobs},\"systems\":{{\"x86_64-linux\":[]}}}}]}}\n")
    };
    let worker = CapsGuard::bare(state.clone(), caps("w", "x86_64-linux", &[], 2));
    assert_eq!(read(), at(3), "a worker is connected");

    // The writer's write of each rendering (write_changed) leaves the
    // file as it is while its text does not change.
    let file = dir.path().join("farm.json");
    write_changed(&file, &read());
    let written = fs::metadata(&file).unwrap().ino();
    state.regen_nix_config();
    write_changed(&file, &read());
    let kept = fs::metadata(&file).unwrap().ino();
    assert_eq!(kept, written, "nothing changed");

    drop(worker);
    assert_eq!(read(), at(0), "the worker left");
    state.known.forget("w", || false).unwrap();
    state.regen_nix_config();
    assert_eq!(read(), "{\"machines\":[]}\n", "the worker is forgotten");
}

/// Without farm-path the hub writes no machines file: the fragment's
/// directory holds the fragment alone, once its writer wrote it.
#[tokio::test]
async fn no_farm_path_writes_no_machines_file() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = HubState::for_test(Duration::from_secs(30));
    let fragment = dir.path().join("nix.conf");
    state.nix_config = Some(HubState::nix_config_writer(NixConfig {
        path: fragment.clone(),
        attach_program: "/attach".into(),
        oversubscribe_percent: 150,
        max_jobs_cap: 256,
        farm_path: None,
    }));
    let state = Arc::new(state);
    let _worker = CapsGuard::bare(state, caps("w", "x86_64-linux", &[], 1));
    let written = || fs::read_to_string(&fragment).is_ok_and(|c| c.contains("max-jobs = 1\n"));
    for _ in (0..1000).take_while(|_| !written()) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(written(), "the fragment was never written");
    let names: Vec<_> = (fs::read_dir(dir.path()).unwrap())
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(names, ["nix.conf"], "a file beside the fragment");
}

/// A write never takes another file's temporary: a machines file beside a
/// fragment of its stem (hub.json, hub.conf) leaves hub.tmp alone.
#[test]
fn a_write_leaves_another_files_temporary_alone() {
    let dir = tempfile::tempdir().unwrap();
    let other = dir.path().join("hub.tmp");
    fs::write(&other, "the other write's").unwrap();
    write_atomic(&dir.path().join("hub.json"), "farm").unwrap();
    let left = fs::read_to_string(&other).unwrap_or_default();
    assert_eq!(left, "the other write's", "the other temporary");
}

/// Job slots that the percent takes past u32 are written as u32's largest,
/// the most a reader takes.
#[test]
fn job_slots_past_u32_are_clamped() {
    let known = BTreeMap::from([("w".to_owned(), BTreeMap::new())]);
    let sessions = HashMap::from([(1, caps("w", "x86_64-linux", &[], u32::MAX))]);
    let want = "{\"machines\":[{\"jobs\":4294967295,\"systems\":{}}]}\n";
    assert_eq!(render(&known, &sessions, 150), want, "clamped to u32");
}
