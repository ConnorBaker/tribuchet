//! The orphan sweep's lost agent and the rescan of the agent sockets.

use super::*;

    /// An agent that reports an orphaned build, answers Kill, and drops
    /// Cleanup unanswered.
    fn spawn_agent_dropping_cleanup(socket: &Path) {
        let listener = sockpath::bind(socket).unwrap();
        thread::spawn(move || {
            let mut held = Vec::new();
            for conn in listener.incoming().flatten() {
                let r = match framing::recv_call(&conn) {
                    Ok((call::Call::Status(_), _)) => reply::Reply::Status(StatusReply {
                        current: Some("b1".into()),
                    }),
                    Ok((call::Call::Cleanup(_), _)) | Err(_) => continue,
                    Ok(_) => reply::Reply::Empty(sandbox_proto::agent::Empty::default()),
                };
                let _ = framing::send_reply(&conn, r, &[]);
                held.push(conn);
            }
        });
    }

    /// Where the worker sets a limit, an agent the orphan sweep's
    /// Cleanup found unreachable is marked down for the rescan, not
    /// handed to the next build; without a limit it is released, as
    /// before.
    #[tokio::test]
    async fn an_agent_lost_in_an_orphans_cleanup_does_not_take_the_next_build() {
        for (limit, released) in [(Some(Duration::from_secs(3600)), false), (None, true)] {
            let dir = tempfile::tempdir().unwrap();
            let socket = dir.path().join("1.sock");
            spawn_agent_dropping_cleanup(&socket);
            let agents = vec![socket.clone()];
            let mut ctx = WorkerCtx::for_test(dir.path(), 1, agents).unwrap();
            Arc::get_mut(&mut ctx).unwrap().build_timeout = limit;
            sweep_orphaned_agent_builds(&ctx, ctx.agents.idle_sockets());
            let mut ticks = 0;
            while ctx.agents.idle_sockets().is_empty() && ctx.agents.down_sockets().is_empty() {
                assert!(ticks < 300, "the sweep still runs after 30 s");
                ticks += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if released {
                let free = ctx.agents.idle_sockets();
                assert_eq!(
                    free,
                    vec![socket],
                    "with no limit the agent was not released"
                );
            } else {
                let down = ctx.agents.down_sockets();
                assert_eq!(down, vec![socket], "the lost agent took the next build");
            }
        }
    }

    /// A socket added to agent-sockets-dir after startup joins the
    /// pool, up to max-jobs.
    #[test]
    fn rescan_adds_new_agent_sockets() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let agents = dir.path().join("agents");
        fs::create_dir(&agents)?;
        spawn_agent(&agents.join("1.sock"), dir.path().join("a1"))?;
        let ctx = WorkerCtx::for_test(dir.path(), 2, agent_sockets_in(&agents)?)?;
        assert_eq!(ctx.agents.room().capacity, 1);
        for i in 2..=3 {
            spawn_agent(
                &agents.join(format!("{i}.sock")),
                dir.path().join(format!("a{i}")),
            )?;
        }
        rescan_agents(&ctx, Some(&agents));
        let up = ctx.agents.idle_sockets().len();
        assert_eq!((up, ctx.agents.room().capacity), (3, 2));
        Ok(())
    }
