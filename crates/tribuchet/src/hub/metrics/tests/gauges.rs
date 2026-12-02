//! The per-system gauges and what a usage and a label render as.

use super::*;

    #[tokio::test]
    async fn system_gauges_show_queued_running_and_slots() {
        let state = HubState::for_test(Duration::ZERO);
        let job = |system: &str| Job {
            id: "j".into(),
            key: "k".into(),
            req: BuildRequest {
                system: system.into(),
                ..Default::default()
            },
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
        };
        state.queue.lock().await.push_back(job("x86_64-linux"));
        state.queue.lock().await.push_back(job("x86_64-linux"));
        state.queue.lock().await.push_back(job("aarch64-linux"));
        let _r = state.metrics.running("x86_64-linux");
        for (id, max_jobs) in [(1, 4), (2, 8)] {
            state.worker_caps.lock().unwrap().insert(
                id,
                WorkerCaps {
                    name: format!("w{id}"),
                    connected_at: Instant::now(),
                    systems: [("x86_64-linux".to_owned(), HashSet::default())].into(),
                    max_jobs,
                },
            );
        }
        state.record.tally.uncommitted.store(3, Ordering::Relaxed);
        state.record.tally.failed.store(2, Ordering::Relaxed);
        let out = render(&state).await;
        let has = |l: &str| out.lines().any(|x| x == l);
        assert!(
            has("tribuchet_system_builds{system=\"x86_64-linux\",state=\"queued\"} 2"),
            "{out}"
        );
        assert!(
            has("tribuchet_system_builds{system=\"aarch64-linux\",state=\"queued\"} 1"),
            "{out}"
        );
        assert!(
            has("tribuchet_system_builds{system=\"x86_64-linux\",state=\"running\"} 1"),
            "{out}"
        );
        assert!(
            has("tribuchet_system_slots{system=\"x86_64-linux\"} 12"),
            "{out}"
        );
        assert!(has("tribuchet_hub_record_writing 0"), "{out}");
        assert!(has("tribuchet_hub_record_uncommitted_rows 3"), "{out}");
        assert!(has("tribuchet_hub_record_failed_commits_total 2"), "{out}");
    }

    #[test]
    fn unknown_cpu_and_memory_are_not_observed() {
        let m = Metrics::default();
        m.observe_usage(
            "x86_64-linux",
            &BuildUsage {
                wall_ms: 1500,
                ..Default::default()
            },
        );
        assert_eq!(m.build_seconds.lock().unwrap().len(), 1);
        assert!(m.build_cpu_seconds.lock().unwrap().is_empty());
        assert!(m.build_peak_memory_bytes.lock().unwrap().is_empty());
    }

    #[test]
    fn label_escapes_and_truncates() {
        assert_eq!(label("x86_64-linux"), "x86_64-linux");
        assert_eq!(label("a\"\n\\b"), "a\\\"\\n\\\\b");
        // Peer-supplied values are capped so one worker cannot bloat
        // every scrape; truncation stays on a char boundary.
        assert_eq!(label(&"x".repeat(300)).len(), 128);
        let long = "é".repeat(300);
        let out = label(&long);
        assert!(out.len() <= 128);
        assert!(long.starts_with(&out));
    }
