//! Advertised system capabilities and feature probing.

use std::env::consts;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::thread;

use super::{WorkerCtx, sandbox};
use crate::config::WorkerConfig;
use crate::errors::{Result, err_msg};
use crate::proto::{BUILDER_RPC, BuildAssignment, CLIENT_LIMITS, NETWORK, ROOT, SystemCaps};

/// Nix's `uid-range` system feature: a full 65536-uid range with the
/// builder as in-namespace root (containers, systemd-nspawn).
pub(super) fn requires_uid_range(a: &BuildAssignment) -> bool {
    a.required_features.iter().any(|f| f == "uid-range")
}

/// Whether `a` requires a root of its own (ROOT) where a build has none
/// (`own_root`, sandbox::OWN_ROOT): its scratch paths are told to other
/// derivations too, and here it would write them at the real store.
pub(super) fn lacks_root(own_root: bool, a: &BuildAssignment) -> bool {
    !own_root && a.required_features.iter().any(|f| f == ROOT)
}

/// Refuse `a` where it requires a root of its own and builds here have
/// none (sandbox::OWN_ROOT): at a path other derivations are told too,
/// its outputs would not be this build's.
pub(super) fn refuse_rootless(a: &BuildAssignment) -> Result<()> {
    if lacks_root(sandbox::OWN_ROOT, a) {
        return Err(err_msg(
            "refusing a build whose outputs land elsewhere than its scratch paths \
             (tribuchet-root): this worker's builds have no root of their own",
        ));
    }
    Ok(())
}

/// System features this worker can honor, advertised to the hub for
/// scheduling. Mirrors Nix's defaults. Emulated systems get only the
/// baseline: kvm is an x86 device to an emulated guest, and uid-range
/// under emulation is untested. uid-range needs the delegated cgroup
/// that spawned agents lack; /dev/kvm must be 0666, for a groupless
/// build uid. Whatever the system: NETWORK where a build with network
/// gets a network of its own (`fod_isolation`); ROOT by `own_root`, and
/// nothing else.
fn local_features(
    native: bool,
    own_root: bool,
    opts: &WorkerConfig,
    ctx: &WorkerCtx,
) -> Vec<String> {
    let mut features = vec![
        "nixos-test".to_owned(),
        "benchmark".to_owned(),
        "big-parallel".to_owned(),
        // Not Nix's: a client's limits are applied on every system.
        CLIENT_LIMITS.to_owned(),
    ];
    if ctx.fod_isolation {
        features.push(NETWORK.to_owned());
    }
    if own_root {
        features.push(ROOT.to_owned());
    }
    if cfg!(target_os = "linux") && native {
        if kvm_usable(Path::new("/dev/kvm")) {
            features.push("kvm".to_owned());
        }
        if opts.spawn_agents == 0 {
            features.push("uid-range".to_owned());
        }
        // A producer's listener reaches only an attach on this host.
        if ctx.handoffs.is_some() {
            features.push(BUILDER_RPC.to_owned());
        }
    }
    features
}

fn kvm_usable(dev: &Path) -> bool {
    dev.metadata()
        .is_ok_and(|m| m.permissions().mode() & 0o006 == 0o006)
}

/// Per-system capability list for Register; native systems get the
/// full feature set, emulated ones only the baseline.
pub(super) fn system_caps(opts: &WorkerConfig, ctx: &WorkerCtx) -> Vec<SystemCaps> {
    let native = local_features(true, sandbox::OWN_ROOT, opts, ctx);
    let emulated = local_features(false, sandbox::OWN_ROOT, opts, ctx);
    opts.systems
        .iter()
        .map(|s| SystemCaps {
            system: s.clone(),
            features: if ctx.emulators.contains_key(s) {
                emulated.clone()
            } else {
                native.clone()
            },
        })
        .collect()
}

/// The CPUs this worker's builds share, for Register: the worker's
/// own, as its affinity and CPU quota allow.
pub(super) fn cores() -> Option<u32> {
    let n = thread::available_parallelism().ok()?;
    u32::try_from(n.get()).ok()
}

/// The agents' slice under the cgroup root, where every agent and its
/// builds run (a host may cap it).
const AGENT_SLICE: &str = "system.slice/system-tribuchet\\x2dagent.slice";

/// Bytes of memory this worker's builds may use, for Register: MemTotal
/// of `meminfo`, or less where a cgroup under the root `cgroup` caps it:
/// the agents' slice, or one at or above the worker's own, which
/// `proc_cgroup` (/proc/self/cgroup) names (a container's limit, which
/// its spawned agents run under). None where meminfo does not read, as
/// off Linux.
pub(super) fn build_memory(meminfo: &Path, cgroup: &Path, proc_cgroup: &Path) -> Option<u64> {
    let text = fs::read_to_string(meminfo).ok()?;
    let kib = text.lines().find_map(|l| l.strip_prefix("MemTotal:"))?;
    let kib = kib.split_whitespace().next()?.parse::<u64>().ok()?;
    let total = kib.checked_mul(1024)?;
    let max = |dir: &Path| {
        let text = fs::read_to_string(dir.join("memory.max")).ok()?;
        text.trim().parse::<u64>().ok()
    };
    let own = fs::read_to_string(proc_cgroup).ok();
    let own = own
        .as_deref()
        .and_then(|t| t.lines().find_map(|l| l.strip_prefix("0::")));
    let own = own.map(|p| cgroup.join(p.trim().trim_start_matches('/')));
    let above = own.as_deref().into_iter().flat_map(Path::ancestors);
    let above = above.take_while(|d| d.starts_with(cgroup));
    let caps = above.filter_map(max).chain(max(&cgroup.join(AGENT_SLICE)));
    Some(caps.fold(total, u64::min))
}

pub fn host_system() -> String {
    let arch = consts::ARCH;
    let os = match consts::OS {
        "macos" => "darwin",
        os => os,
    };
    format!("{arch}-{os}")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    /// NETWORK is advertised for every system, emulated or not, just
    /// where a build with network gets a network of its own.
    #[test]
    fn network_is_advertised_where_a_build_with_network_gets_its_own() {
        let opts: WorkerConfig =
            toml::from_str("hub = \"x\"\nsystems = [\"x86_64-linux\", \"aarch64-linux\"]").unwrap();
        let advertised = |fod_isolation| {
            let dir = tempfile::tempdir().unwrap();
            let mut ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
            let c = Arc::get_mut(&mut ctx).unwrap();
            c.fod_isolation = fod_isolation;
            c.emulators.insert("aarch64-linux".into(), "/qemu".into());
            system_caps(&opts, &ctx)
                .iter()
                .map(|c| c.features.iter().any(|f| f == NETWORK))
                .collect::<Vec<_>>()
        };
        assert_eq!(advertised(true), [true, true]);
        assert_eq!(advertised(false), [false, false]);
    }

    #[test]
    fn uid_range_detection() {
        let mut a = BuildAssignment::default();
        assert!(!requires_uid_range(&a));
        a.required_features = vec!["big-parallel".into(), "uid-range".into()];
        assert!(requires_uid_range(&a));
    }

    /// The hub hands a build with a client's limit only to a worker that
    /// advertises CLIENT_LIMITS, whatever the build's system.
    #[test]
    fn client_limits_are_advertised_for_every_system() {
        let opts: WorkerConfig = toml::from_str("hub = \"x\"").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
        for native in [true, false] {
            for own_root in [false, true] {
                let features = local_features(native, own_root, &opts, &ctx);
                assert!(features.contains(&CLIENT_LIMITS.to_owned()));
            }
        }
    }

    /// MemTotal where the cgroup has no limit (no file, or `max`) or one
    /// above it; the limit where it is lower; nothing without MemTotal,
    /// without a number after it, or where its bytes do not fit.
    #[test]
    fn build_memory_is_mem_total_or_a_lower_cgroup_limit() {
        let dir = tempfile::tempdir().unwrap();
        let meminfo = dir.path().join("meminfo");
        // The worker's cgroup is the root, as in a container's namespace.
        let proc_cgroup = dir.path().join("proc-cgroup");
        fs::write(&proc_cgroup, "0::/\n").unwrap();
        let memory = || build_memory(&meminfo, dir.path(), &proc_cgroup);
        assert_eq!(memory(), None, "no meminfo");
        fs::write(&meminfo, "MemFree: 1 kB\n").unwrap();
        assert_eq!(memory(), None, "no MemTotal line");
        fs::write(&meminfo, "MemTotal:\n").unwrap();
        assert_eq!(memory(), None, "MemTotal without a figure");
        fs::write(&meminfo, "MemTotal: many kB\n").unwrap();
        assert_eq!(memory(), None, "MemTotal that is no number");
        fs::write(&meminfo, "MemTotal: 18014398509481984 kB\n").unwrap();
        assert_eq!(memory(), None, "MemTotal beyond u64 bytes");
        fs::write(&meminfo, "MemFree: 1 kB\nMemTotal:       4096 kB\n").unwrap();
        assert_eq!(memory(), Some(4 << 20), "no memory.max");
        for (max, want) in [
            ("max\n", 4 << 20),
            ("1048576\n", 1 << 20),
            ("8388608\n", 4 << 20),
        ] {
            fs::write(dir.path().join("memory.max"), max).unwrap();
            assert_eq!(memory(), Some(want), "memory.max {max:?}");
        }
    }

    /// ROOT is advertised for every system, emulated or not, just where a
    /// build has a root of its own: local_features' input, a fact of the
    /// platform. Nothing of the configuration changes it: not fod_isolation,
    /// the handoff socket or spawned agents. And system_caps, the worker's
    /// entry, passes that fact: on Linux every system has it, elsewhere none.
    #[test]
    fn root_is_advertised_by_the_platform_fact_alone() {
        let has = |features: &[String]| features.iter().any(|f| f == ROOT);
        for config in 0..8u8 {
            let [fod_isolation, handoff, spawned] = [1, 2, 4].map(|bit| config & bit != 0);
            let opts: WorkerConfig = toml::from_str(&format!(
                "hub = \"x\"\nsystems = [\"x86_64-linux\", \"aarch64-linux\"]\nspawn-agents = {}",
                u8::from(spawned)
            ))
            .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let mut ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
            let c = Arc::get_mut(&mut ctx).unwrap();
            c.fod_isolation = fod_isolation;
            c.handoffs = handoff.then(Arc::default);
            c.emulators.insert("aarch64-linux".into(), "/qemu".into());
            for own_root in [false, true] {
                let advertised =
                    [true, false].map(|n| has(&local_features(n, own_root, &opts, &ctx)));
                assert_eq!(
                    advertised, [own_root; 2],
                    "fact {own_root}, config {config}"
                );
            }
            let entry = system_caps(&opts, &ctx);
            let entry: Vec<_> = entry.iter().map(|c| has(&c.features)).collect();
            assert_eq!(entry, [cfg!(target_os = "linux"); 2], "config {config}");
        }
    }

    /// A build that requires a root of its own (ROOT) is refused just
    /// where a build has none, whatever else it requires; no other is.
    #[test]
    fn a_build_requiring_a_root_is_refused_only_where_there_is_none() {
        let requiring = |features: &[&str]| BuildAssignment {
            required_features: features.iter().map(|f| (*f).to_owned()).collect(),
            ..Default::default()
        };
        let builds: [&[&str]; 4] = [&[ROOT], &["kvm", ROOT, "x"], &["kvm", NETWORK], &[]];
        let refused = |own_root| builds.map(|f| lacks_root(own_root, &requiring(f)));
        assert_eq!(refused(false), [true, true, false, false]);
        assert_eq!(refused(true), [false; 4]);
    }

    /// builder-rpc-v0 is advertised where, and only where, the worker
    /// serves the handoff socket, for its native system.
    #[test]
    fn builder_rpc_v0_only_with_the_handoff_socket() {
        let opts: WorkerConfig =
            toml::from_str("hub = \"x\"\nsystems = [\"x86_64-linux\", \"aarch64-linux\"]").unwrap();
        let advertised = |handoff: bool| {
            let dir = tempfile::tempdir().unwrap();
            let mut ctx = WorkerCtx::for_test(dir.path(), 1, vec![]).unwrap();
            let c = Arc::get_mut(&mut ctx).unwrap();
            c.handoffs = handoff.then(Arc::default);
            c.emulators.insert("aarch64-linux".into(), "/qemu".into());
            (system_caps(&opts, &ctx).iter())
                .map(|c| c.features.iter().any(|f| f == BUILDER_RPC))
                .collect::<Vec<_>>()
        };
        assert_eq!(advertised(true), [cfg!(target_os = "linux"), false]);
        assert_eq!(advertised(false), [false, false]);
    }

    /// The slice's cap where it has one and it is below MemTotal; MemTotal
    /// where the slice is uncapped (`max`) or absent; a cap above the
    /// worker's own cgroup where it is lower still.
    #[test]
    fn build_memory_is_the_lowest_cap_or_mem_total() {
        let dir = tempfile::tempdir().unwrap();
        let meminfo = dir.path().join("meminfo");
        fs::write(&meminfo, "MemTotal:       4096 kB\nMemFree: 1 kB\n").unwrap();
        let proc_cgroup = dir.path().join("proc-cgroup");
        let memory = || build_memory(&meminfo, dir.path(), &proc_cgroup);
        assert_eq!(memory(), Some(4 << 20), "no slice");
        let slice = dir.path().join(AGENT_SLICE);
        fs::create_dir_all(&slice).unwrap();
        for (max, want) in [
            ("max\n", 4 << 20),
            ("8388608\n", 4 << 20),
            ("1048576\n", 1 << 20),
        ] {
            fs::write(slice.join("memory.max"), max).unwrap();
            assert_eq!(memory(), Some(want), "slice memory.max {max:?}");
        }
        fs::write(slice.join("memory.max"), "max\n").unwrap();
        // A container's limit two levels above the worker's cgroup.
        fs::create_dir_all(dir.path().join("machine.slice/c1/payload")).unwrap();
        fs::write(dir.path().join("machine.slice/c1/memory.max"), "524288\n").unwrap();
        fs::write(&proc_cgroup, "0::/machine.slice/c1/payload\n").unwrap();
        assert_eq!(memory(), Some(512 << 10), "a container's limit");
    }
}
