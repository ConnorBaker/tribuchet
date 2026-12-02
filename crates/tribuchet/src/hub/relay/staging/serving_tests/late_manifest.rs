//! A manifest finished late does not wait for the Needs in service.

use super::*;

/// One build's relay in the shape of run_job's loop: every two seconds
/// its tick drops a pending `progress`, and with it the place a late
/// manifest had among those waiting for room on the channel.
async fn relay(staging: &mut Staging<'_>, out_tx: &mpsc::Sender<Result<HubMessage, Status>>) {
    let mut tick = interval(Duration::from_secs(2));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            r = staging.progress(out_tx), if staging.busy() => r.unwrap(),
            _ = tick.tick() => {}
        }
    }
}

/// A worker that takes a message every 300 ms. It notifies `finished`
/// once it took `after` chunk frames, and returns how many more it took
/// before a manifest came.
async fn frames_before_manifest(
    out_rx: &mut mpsc::Receiver<Result<HubMessage, Status>>,
    after: usize,
    finished: &Notify,
) -> usize {
    let mut taken = 0;
    loop {
        sleep(Duration::from_millis(300)).await;
        match out_rx.recv().await.unwrap().unwrap().msg {
            Some(hub_message::Msg::Manifest(_)) => return taken - after,
            Some(hub_message::Msg::Chunk(c)) if !c.eof => {
                taken += 1;
                if taken == after {
                    finished.notify_one();
                }
            }
            _ => {}
        }
    }
}

/// Needs in service in the test below, and the chunks of each.
const NEEDS: u8 = 8;
const CHUNKS: u8 = 16;

/// Eight builds on one worker have a Need in service, and the worker
/// takes fewer messages between two ticks of a relay than there are
/// Needs. A manifest whose recipe is finished meanwhile must not wait
/// for the Needs: ahead of it are the message on the channel and one
/// chunk frame, that of the Need whose turn it is.
#[tokio::test(start_paused = true)]
async fn a_late_manifest_does_not_wait_for_the_needs_in_service() {
    let state = HubState::for_test(Duration::from_secs(1));
    let sess = WorkerSession::new(chunkio::Bulk(mpsc::channel(1).0));
    let jobs: Vec<Job> = (0..=NEEDS)
        .map(|i| job_with_id(&format!("{i:032x}")))
        .collect();
    let finished = Notify::new();
    let (out_tx, mut out_rx) = mpsc::channel(1);
    let mut stagings = Vec::new();
    for (i, job) in (0..NEEDS).zip(&jobs) {
        let path = format!("/nix/store/{i:032x}-big");
        let chunks = i * CHUNKS..(i + 1) * CHUNKS;
        let mut staging = staged(&state, job, &sess, &path, chunks).await;
        need_all(&mut staging, &out_tx).await;
        stagings.push(staging);
    }
    // One more build: the recipe of its one path is finished late.
    let path = "/nix/store/ffffffffffffffffffffffffffffffff-late";
    let recipe_finished = &finished;
    let mut late = Staging::new(&state, &jobs[usize::from(NEEDS)], &sess);
    late.computing.insert(path.into());
    late.tasks.push(Box::pin(async move {
        recipe_finished.notified().await;
        Ok((info(path, &[]), Arc::new(Vec::new())))
    }));
    stagings.push(late);
    let relays = join_all(stagings.iter_mut().map(|s| relay(s, &out_tx)));
    // Finished once the worker took seven chunk frames: 100 ms after a
    // tick of the relays, so the next tick is 1.9 s away.
    let worker = frames_before_manifest(&mut out_rx, 7, &finished);
    let waited = timeout(Duration::from_secs(600), async {
        tokio::select! {
            biased;
            _ = relays => unreachable!("a relay ended"),
            n = worker => n,
        }
    })
    .await
    .expect("the manifest never came");
    assert!(
        waited <= 2,
        "a late manifest waited for the Needs in service: it came {waited} chunk frames after its recipe was finished"
    );
}
