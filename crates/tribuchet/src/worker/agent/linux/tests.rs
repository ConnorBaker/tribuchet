//! The Linux agent's confinement, kept capabilities and helper score.

use super::*;

#[test]
fn confined_agent_refuses_an_unsandboxed_start() -> Result<()> {
    let Ok((_holder, fd)) = UsernsHolder::new() else {
        eprintln!("skipping: cannot create a user namespace here");
        return Ok(());
    };
    let confinement = Confinement {
        userns: Some(Userns {
            fd,
            uid_base: 65536,
        }),
        cgroup_base: None,
    };
    let dir = tempfile::tempdir()?;
    let log = fs::File::create(dir.path().join("log"))?;
    let req = StartRequest::default();
    let err = spawn_builder(&confinement, &req, dir.path(), dir.path(), &log).unwrap_err();
    assert!(err.to_string().contains("refusing an unsandboxed build"));
    Ok(())
}

/// A build was OOM-killed when its cgroup's memory.events counts an
/// oom_kill; an oom alone is no kill.
#[test]
fn oom_killed_reads_the_memory_events() {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("build-b")).unwrap();
    let confinement = Confinement {
        userns: None,
        cgroup_base: Some(dir.path().into()),
    };
    let events = |text: &str| fs::write(dir.path().join("build-b/memory.events"), text).unwrap();
    events("oom 1\noom_kill 0\noom_group_kill 1\n");
    assert!(!oom_killed(&confinement, "b"));
    events("oom 1\noom_kill 2\noom_group_kill 1\n");
    assert!(oom_killed(&confinement, "b"));
}

#[test]
fn the_agent_keeps_sys_resource_only_where_granted() {
    let spawned = CapabilitySet::SETUID | CapabilitySet::SETGID | CapabilitySet::CHOWN;
    assert_eq!(kept_caps(spawned), CapabilitySet::CHOWN);
    assert_eq!(
        kept_caps(spawned | CapabilitySet::SYS_RESOURCE),
        CapabilitySet::CHOWN | CapabilitySet::SYS_RESOURCE
    );
    assert_eq!(
        kept_caps(CapabilitySet::all()),
        kept_caps(spawned | CapabilitySet::SYS_RESOURCE)
    );
}

/// The filesystem helper does not keep its agent's OOM score. `sh`
/// stands in for the helper binary: it runs the script that is named
/// like the helper's first argument.
#[test]
fn the_fs_helper_does_not_keep_its_agents_oom_score() {
    let dir = tempfile::tempdir().unwrap();
    let script = "read -r adj </proc/self/oom_score_adj; echo adj=$adj; \
                      [ \"$adj\" = 0 ] || ! (echo 0 >/proc/self/oom_score_adj) 2>/dev/null";
    fs::write(dir.path().join(FS_HELPER_ARG), script).unwrap();
    let (own, out) = sandbox::at_oom_score_1000(|| {
        fs_helper(Path::new("/bin/sh"), Path::new("ns"), "op")
            .current_dir(dir.path())
            .output()
    });
    let out = out.unwrap();
    let said = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "the helper kept its agent's score: {said}"
    );
    assert_eq!(own, "1000", "the agent's own score moved");
}
