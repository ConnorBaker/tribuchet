//! Staging's path order and the test job other modules build on.

    use std::sync::Mutex;
    use std::time::Instant;

    use super::*;
    use crate::hub::state::Replay;
    use crate::proto::BuildRequest;

    fn sized(path: &str, refs: &[&str], nar_size: u64) -> Info {
        Info {
            store_path: path.into(),
            msg: PathInfoMsg {
                nar_size,
                references: refs.iter().map(ToString::to_string).collect(),
                ..Default::default()
            },
        }
    }

    pub(super) fn info(path: &str, refs: &[&str]) -> Info {
        sized(path, refs, 0)
    }

    fn seq(infos: &[Info]) -> Vec<&str> {
        infos.iter().map(|i| i.store_path.as_str()).collect()
    }

    #[test]
    fn largest_ready_path_streams_first() {
        let big = "/nix/store/aaa-chromium";
        let small = "/nix/store/bbb-sed";
        let dep = "/nix/store/ccc-glibc";
        let ordered = order_by_references(vec![
            sized(small, &[], 10),
            sized(big, &[dep], 1000),
            sized(dep, &[], 1),
        ]);
        assert_eq!(seq(&ordered), vec![small, dep, big]);
    }

    #[test]
    fn references_are_streamed_before_referrers() {
        let dep = "/nix/store/aaa-more-itertools";
        let lib = "/nix/store/bbb-keyring";
        let ordered = order_by_references(vec![info(lib, &[dep, lib]), info(dep, &[])]);
        assert_eq!(seq(&ordered), vec![dep, lib]);
    }

    pub(in crate::hub) fn test_job() -> Job {
        Job {
            id: "0123456789abcdef0123456789abcdef".into(),
            key: "k".into(),
            req: BuildRequest::default(),
            tmp_dir_pack: Arc::new(Vec::new()),
            features: vec![],
            path: Duration::ZERO,
            replay: Arc::new(Replay::default()),
            listing: Mutex::default(),
            attempts: 0,
            transport_losses: 0,
            queued_at: Instant::now(),
            loss: None,
            deferred: None,
        }
    }

    #[test]
    fn reference_cycles_do_not_loop() {
        let a = "/nix/store/aaa";
        let b = "/nix/store/bbb";
        let ordered = order_by_references(vec![info(a, &[b]), info(b, &[a])]);
        assert_eq!(ordered.len(), 2);
    }
