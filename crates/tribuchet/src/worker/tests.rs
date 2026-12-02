//! The worker's test context and its state dir sweep.

    use std::os::unix::fs::symlink;

    use super::*;

    impl WorkerCtx {
        /// A context leasing builds to `agents`, every optional
        /// feature off.
        pub(in crate::worker) fn for_test(
            state_dir: &Path,
            max_jobs: usize,
            agents: Vec<PathBuf>,
        ) -> Result<Arc<Self>> {
            let chunks = ChunkStore::open(state_dir.join("chunks"), 1 << 20)?;
            Ok(Arc::new(Self {
                state_dir: state_dir.to_path_buf(),
                sandbox_bin_sh: None,
                secret_paths: vec![],
                sandbox: false,
                resumable: Mutex::new(HashMap::new()),
                lost: Mutex::default(),
                emulators: HashMap::new(),
                fod_isolation: false,
                fod_network: NetPolicy::default(),
                max_silent_time: Duration::ZERO,
                max_log_size: 0,
                build_timeout: None,
                build_memory_max_bytes: None,
                agents: lease::Pool::new(agents, max_jobs),
                arbiter: arbiter::Arbiter::off(),
                cancelled: Mutex::new(HashSet::new()),
                claims: build::Claims::default(),
                import_jobs: 1,
                chunks: Arc::new(Mutex::new(chunks)),
                handoffs: None,
            }))
        }
    }

    #[test]
    fn sweep_removes_stale_builds_and_keeps_adoptable_ones() -> Result<()> {
        let state = tempfile::tempdir()?;
        fs::create_dir_all(state.path().join("builds/deadbeef"))?;
        fs::create_dir_all(state.path().join("builds/adopt"))?;
        fs::write(state.path().join("builds/adopt/state.json"), "{}")?;
        sweep_state_dir(state.path());
        assert!(!state.path().join("builds/deadbeef").exists());
        assert!(state.path().join("builds/adopt").exists());
        Ok(())
    }

    /// A build dir's state.json goes before the rest of it. Seen
    /// through a symlink: removing the tree only unlinks it, so the
    /// file behind it is gone only if it was removed first.
    #[test]
    fn remove_build_dir_removes_the_state_first() {
        let state = tempfile::tempdir().unwrap();
        let build = state.path().join("build");
        fs::create_dir(&build).unwrap();
        fs::write(build.join("state.json"), "{}").unwrap();
        let link = state.path().join("link");
        symlink(&build, &link).unwrap();
        remove_build_dir(&link);
        assert!(!build.join("state.json").exists());
    }
