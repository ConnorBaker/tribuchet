//! A session's cancel of a waiting start and its declared capacity.

    use super::*;
    use crate::sockpath;
    use crate::worker::agents::tests::{spawn_test_agent, start_on_thread, until_waiting, within};
    use crate::worker::resume::sweep_orphaned_agent_builds;

    /// The hub cancels a build whose start waits for an agent: the cancel
    /// wakes the start, which fails as cancelled.
    #[tokio::test]
    async fn a_cancel_wakes_a_start_waiting_for_an_agent() -> Result<()> {
        let dir = tempfile::tempdir()?;
        spawn_test_agent(dir.path())?;
        let ctx = WorkerCtx::for_test(dir.path(), 1, vec![dir.path().join("down.sock")])?;
        let id = "00000000000000000000000000000007";
        let key = "k".to_string();
        ResumableBuild::insert(&ctx, key.clone(), id.into(), dir.path().join("b"), None);
        let looked = ctx.clone();
        let look = move || looked.cancelled.lock().unwrap().remove("k");
        let (started, looks) = start_on_thread(ctx.agents.lease().unwrap(), dir.path(), id, look);
        until_waiting(&looks);
        let (out_tx, _out_rx) = mpsc::channel(1);
        let cancel = CancelBuild {
            build_id: id.into(),
            dedupe_key: key,
        };
        handle_cancel(cancel, &mut HashMap::new(), &out_tx, &ctx).await?;
        let (_lease, started) = within(&started);
        let cancelled = started.err().map(|e| chain(&e));
        assert_eq!(cancelled.as_deref(), Some("build cancelled"));
        Ok(())
    }

    /// An agent that does not answer is not offered to the hub, and
    /// with none reachable not even a lookahead build is.
    #[tokio::test]
    async fn capacity_counts_only_reachable_agents() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let stale = dir.path().join("1.sock");
        drop(sockpath::bind(&stale)?);
        let ctx = WorkerCtx::for_test(dir.path(), 4, vec![stale])?;
        sweep_orphaned_agent_builds(&ctx, ctx.agents.idle_sockets());
        let (out_tx, mut out_rx) = mpsc::channel(1);
        let env = LaunchEnv {
            ctx: &ctx,
            out_tx: &out_tx,
            build_timeout: None,
            assignments: AtomicU64::default(),
        };
        declare_capacity(&HashMap::new(), &VecDeque::new(), &env).await?;
        let Some(worker_message::Msg::RequestJob(r)) = out_rx.recv().await.unwrap().msg else {
            panic!("expected RequestJob");
        };
        assert_eq!(r.capacity, 0);
        Ok(())
    }
