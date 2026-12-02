//! Tests of the replay: subscribers that stall, the cap, the streams'
//! end, and who joins after the decision.

    use tokio::time::Instant;
    use tonic::Code;

    use super::*;
    use crate::proto::RelayReady;

    type Rx = mpsc::Receiver<Result<AttachEvent, Status>>;

    /// More events than a subscriber's channel takes.
    const N: usize = SUB_CHANNEL_SLACK + 20;
    /// A client's pause just short of a stall.
    const SLOW: Duration = SUB_STALL.saturating_sub(Duration::from_secs(1));
    /// How many of the tests' events the buffer of `capped` holds.
    const KEPT: usize = 4;

    fn log(i: usize) -> attach_event::Event {
        attach_event::Event::Log(i.to_be_bytes().to_vec())
    }

    fn capped() -> Arc<Replay> {
        let replay = Replay::default();
        replay.shared.inner.try_lock().unwrap().cap = Some(KEPT * event_size(&log(0)));
        Arc::new(replay)
    }

    async fn publish(replay: Arc<Replay>, n: usize) {
        for i in 0..n {
            replay.publish(log(i)).await;
        }
    }

    /// What a client reads next: the number of a log event or the code
    /// of a status; None at the stream's end.
    async fn recv(rx: &mut Rx) -> Option<Result<usize, Code>> {
        let ev = match rx.recv().await? {
            Ok(ev) => ev,
            Err(status) => return Some(Err(status.code())),
        };
        let Some(attach_event::Event::Log(d)) = ev.event else {
            panic!("not a log event");
        };
        Some(Ok(usize::from_be_bytes(d.try_into().unwrap())))
    }

    /// Fail `test` once nothing in it can move any more: the paused
    /// clock then runs to this bound, where a wait would never end.
    pub(super) async fn bounded(test: impl Future<Output = ()>) {
        let bound = Duration::from_hours(1);
        assert!(tokio::time::timeout(bound, test).await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn publish_waits_for_no_subscriber_below_the_cap() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let _stuck = replay.subscribe().await;
            let start = Instant::now();
            publish(replay, N).await;
            assert_eq!(start.elapsed(), Duration::ZERO);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_does_not_read_delays_no_other() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let _stuck = replay.subscribe().await;
            let mut rx = replay.subscribe().await;
            let start = Instant::now();
            let publisher = tokio::spawn(publish(replay.clone(), N));
            for i in 0..N {
                assert_eq!(recv(&mut rx).await, Some(Ok(i)));
            }
            assert_eq!(start.elapsed(), Duration::ZERO);
            publisher.await.unwrap();
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn at_the_cap_publish_waits_for_no_subscriber_that_stopped_reading() {
        let test = async {
            let replay = capped();
            let _stuck = replay.subscribe().await;
            let start = Instant::now();
            publish(replay.clone(), N).await;
            assert_eq!(start.elapsed(), Duration::ZERO, "publish waited");
            let inner = replay.shared.inner.lock().await;
            let kept = (inner.events.len(), inner.bytes);
            assert_eq!(kept, (KEPT, KEPT * event_size(&log(0))));
            assert_eq!(inner.subs.len(), 1);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_the_cap_overtakes_is_kept_behind_and_told_once_per_gap() {
        let test = async {
            let replay = capped();
            let mut stuck = replay.subscribe().await;
            publish(replay.clone(), N).await;
            replay.finish().await;
            let note = Some(attach_event::Event::Log(TRUNCATED.into()));
            let (mut read, mut told, mut gap) = (Vec::new(), 0, false);
            while let Some(ev) = stuck.recv().await {
                match ev.unwrap().event {
                    ev if ev == note => {
                        assert!(!gap, "told twice of one gap");
                        (told, gap) = (told + 1, true);
                    }
                    Some(attach_event::Event::Log(d)) => {
                        read.push(usize::from_be_bytes(d.try_into().unwrap()));
                        gap = false;
                    }
                    ev => panic!("{ev:?}"),
                }
            }
            assert!(told > 0, "not kept behind");
            assert!(read.is_sorted_by(|a, b| a < b), "{read:?}");
            let kept: Vec<usize> = (N - KEPT..N).collect();
            assert!(read.ends_with(&kept), "{read:?}");
        };
        bounded(test).await;
    }

    /// Two subscribers, one from the start and one that joined after the
    /// first event, each having read the two events of the log.
    async fn two_caught_up(replay: &Replay) -> [Rx; 2] {
        let mut early = replay.subscribe().await;
        replay.publish(log(0)).await;
        let mut late = replay.subscribe().await;
        replay.publish(log(1)).await;
        for rx in [&mut early, &mut late] {
            assert_eq!(recv(rx).await, Some(Ok(0)));
            assert_eq!(recv(rx).await, Some(Ok(1)));
        }
        [early, late]
    }

    #[tokio::test(start_paused = true)]
    async fn finish_closes_the_streams() {
        let test = async {
            let replay = Replay::default();
            let [mut early, mut late] = two_caught_up(&replay).await;
            replay.finish().await;
            assert_eq!(recv(&mut early).await, None);
            assert_eq!(recv(&mut late).await, None);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_replay_closes_the_streams() {
        let test = async {
            let replay = Replay::default();
            let [mut early, mut late] = two_caught_up(&replay).await;
            drop(replay);
            assert_eq!(recv(&mut early).await, None);
            assert_eq!(recv(&mut late).await, None);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_streams_close_after_the_rest_of_the_log() {
        let test = async {
            let [finished, dropped] = [Replay::default(), Replay::default()];
            let mut streams = Vec::from(two_caught_up(&finished).await);
            streams.extend(two_caught_up(&dropped).await);
            // One more event, which no reader has taken when the log ends.
            finished.publish(log(2)).await;
            dropped.publish(log(2)).await;
            finished.finish().await;
            drop(dropped);
            for rx in &mut streams {
                assert_eq!(recv(rx).await, Some(Ok(2)));
                assert_eq!(recv(rx).await, None);
            }
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_stopped_reading_keeps_a_dropped_replay_for_a_minute() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let buffer = Arc::downgrade(&replay.shared);
            let mut stuck = replay.subscribe().await;
            publish(replay, N).await;
            tokio::time::sleep(SLOW).await;
            assert!(buffer.upgrade().is_some());
            tokio::time::sleep(SUB_STALL).await;
            assert!(buffer.upgrade().is_none());
            for i in 0..SUB_CHANNEL_SLACK {
                assert_eq!(recv(&mut stuck).await, Some(Ok(i)));
            }
            assert_eq!(recv(&mut stuck).await, None);
        };
        bounded(test).await;
    }

    /// A client that comes after the build's answer was decided does not
    /// join it; one that comes while some wait on past a loss cap does.
    #[tokio::test]
    async fn a_client_joining_after_the_decision_is_turned_away() {
        let kept = Replay::default();
        let _waiting = kept.subscribe_as(false).await;
        let answer = kept.decide(Vec::new(), true, true, |_, _| {}).await;
        assert_eq!(answer, (0, 1));
        assert!(
            kept.join(true, None, Client::untracked).await.is_some(),
            "turned away while kept"
        );
        let decided = Replay::default();
        let _waiting = decided.subscribe_as(false).await;
        let answer = decided.decide(Vec::new(), true, false, |_, _| {}).await;
        assert_eq!(answer, (0, 1));
        assert!(
            decided
                .join(true, None, || unreachable!("a client made after the decision"))
                .await
                .is_none(),
            "joined after its answer"
        );
    }

    /// A build's clients are those still listening, each name once, the
    /// unnamed as one.
    #[tokio::test]
    async fn the_owners_are_the_clients_still_listening() {
        let replay = Replay::default();
        let a: Option<Arc<str>> = Some("a".into());
        let _a = replay.subscribe_named(true, a.clone()).await;
        let _again = replay.subscribe_named(true, a.clone()).await;
        let gone = replay.subscribe_named(true, Some("b".into())).await;
        let _unnamed = replay.subscribe().await;
        drop(gone);
        assert_eq!(replay.owners().await, [None, a]);
    }

    /// Who was declined is heard before any client is told, whether others
    /// wait on or not. A client is told under the log's lock and its
    /// reader sends it later, so the decision is heard while decide holds
    /// that lock. (The reader's send is awaited, 10 s at most.)
    #[tokio::test]
    async fn the_decision_is_heard_before_any_client_is_told() {
        for others in [false, true] {
            let replay = Replay::default();
            let mut declined = replay.subscribe_as(true).await;
            let _waiting = if others {
                Some(replay.subscribe_as(false).await)
            } else {
                None
            };
            let told = vec![attach_event::Event::Log(b"declined".to_vec())];
            let heard = |_: &[sem::Client], _| {
                assert!(declined.try_recv().is_err(), "told first, others {others}");
                let open = replay.shared.inner.try_lock().is_ok();
                assert!(!open, "told first, others {others}");
            };
            replay.decide(told, true, false, heard).await;
            let told = tokio::time::timeout(Duration::from_secs(10), declined.recv()).await;
            assert!(
                matches!(told, Ok(Some(Ok(_)))),
                "never told, others {others}"
            );
        }
    }

    /// A producer's attach that joins again (reconnecting) is told only
    /// the latest fresh start's RelayReady and each resume's after it:
    /// none of a run a fresh start replaced. Other events go as published.
    #[tokio::test]
    async fn a_rejoining_client_gets_no_relay_ready_of_a_replaced_run() {
        let ready = |t: u8, fresh| {
            let handoff_token = vec![t; 16];
            attach_event::Event::RelayReady(RelayReady {
                handoff_token,
                fresh,
            })
        };
        let replay = Replay::default();
        let published = [
            ready(1, true),
            ready(2, false),
            attach_event::Event::Log(b"x".to_vec()),
            ready(3, true),
            ready(4, false),
        ];
        for ev in published.clone() {
            replay.publish(ev).await;
        }
        let joined = replay.join(true, None, Client::untracked).await;
        let (mut rx, _) = joined.expect("turned away");
        let mut told = Vec::new();
        while let Ok(Ok(ev)) = rx.try_recv() {
            told.extend(ev.event);
        }
        let want = published[2..].to_vec();
        assert_eq!(told, want, "a rejoining client's backlog");
    }
