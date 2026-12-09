//! Builds kept with no client: held from before a restart, and chained.

use super::*;
use crate::hub::state::Inflight;
use crate::hub::state::clientless::FLOOR;
use crate::proto::{Manifest, OutputNar};

/// `w`'s heartbeats, every 30 s from now, listing `held` as the keys it
/// holds: its session never goes silent.
fn beating(w: &Worker, held: &[&str]) {
    let to_hub = w.to_hub.clone();
    let keys: Vec<String> = held.iter().map(|k| (*k).to_owned()).collect();
    tokio::spawn(async move {
        loop {
            let beat = Heartbeat {
                resumable_keys: keys.clone(),
                ..Default::default()
            };
            let msg = WorkerMessage {
                msg: Some(worker_message::Msg::Heartbeat(beat)),
            };
            if to_hub.send(msg).await.is_err() {
                break;
            }
            sleep(Duration::from_secs(30)).await;
        }
    });
}

/// The builds the hub assigned `w`, and those it told `w` to cancel, so
/// far.
fn sent(w: &mut Worker) -> (Vec<String>, Vec<String>) {
    let (mut assigned, mut cancelled) = (Vec::new(), Vec::new());
    while let Ok(m) = w.from_hub.try_recv() {
        match m.map(|m| m.msg) {
            Ok(Some(hub_message::Msg::Assignment(a))) => assigned.push(a.build_id),
            Ok(Some(hub_message::Msg::Cancel(c))) => cancelled.push(c.build_id),
            _ => {}
        }
    }
    (assigned, cancelled)
}

/// A build its worker holds from before the hub's restart, which no
/// client asks for again, runs to completion though a client's build
/// waits for its slot: its key is never cancelled. Such a build has no
/// dispatch to weigh, and no code path cancels an undispatched key.
#[tokio::test(start_paused = true)]
async fn a_build_held_from_before_a_restart_is_never_given_up() {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let mut w = connect(&state, 1, &["korphan"]);
    beating(&w, &["korphan"]);
    ask(&w, 0).await;
    let _waiting = queue(&state, "j1", "k1").await;
    sleep(Duration::from_mins(10)).await;
    let (_, cancelled) = sent(&mut w);
    assert_eq!(cancelled, Vec::<String>::new());
}

/// A chain's link ends at its 590 s bound while another build waits for
/// the slot; the next asks for the same derivation 3 s, or 2 s inside
/// FLOOR, later, and joins it by key as a submission does. The build is
/// neither cancelled nor dispatched again, and the new client receives
/// its output and exit.
#[tokio::test(start_paused = true)]
async fn a_chained_client_back_within_the_floor_receives_the_output() {
    const H: &str = "00000000000000000000000000000000";
    let out = format!("/nix/store/{H}-chained-1.0");
    let data = b"the build's output";
    let hash = *blake3::hash(data).as_bytes();
    let frame = zstd::bulk::compress(data, 3).unwrap();
    for gap in [
        Duration::from_secs(3),
        FLOOR.saturating_sub(Duration::from_secs(2)),
    ] {
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let mut w = connect(&state, 1, &[]);
        beating(&w, &[]);
        let (first, replay) = queue(&state, "j1", "k1").await;
        {
            let mut queued = state.queue.lock().await;
            let job = queued.back_mut().unwrap();
            job.req.outputs = [("out".to_owned(), out.clone())].into();
            let listing = Inflight::list(&state.inflight, "k1", vec![out.clone()], &replay);
            *job.listing.lock().unwrap() = listing;
        }
        ask(&w, 1).await;
        assert_eq!(assigned(&mut w).await, "j1", "gap {gap:?}");
        let _waiting = queue(&state, "j2", "k2").await;
        sleep(Duration::from_secs(590)).await;
        drop(first);
        sleep(gap).await;
        let joined = state.inflight.lock().unwrap().by_key.get("k1").cloned();
        let mut next = joined.expect("the build is not listed").subscribe().await;
        let queued = state.queue.lock().await.len();
        sleep(Duration::from_mins(1)).await;
        let (again, cancelled) = sent(&mut w);
        let result = BuildResult {
            build_id: "j1".into(),
            outputs: vec![Manifest {
                store_path: out.clone(),
                hashes: hash.to_vec(),
                sizes: vec![data.len() as u64],
                ..Default::default()
            }],
            ..Default::default()
        };
        let chunk = |zstd: &[u8], eof| ChunkFrame {
            build_id: "j1".into(),
            hash: if eof { Vec::new() } else { hash.to_vec() },
            zstd: zstd.to_vec(),
            eof,
        };
        for msg in [
            worker_message::Msg::Result(result),
            worker_message::Msg::Chunk(chunk(&frame, false)),
            worker_message::Msg::Chunk(chunk(&[], true)),
        ] {
            send(&w, msg).await;
        }
        let mut received = Vec::new();
        while let Ok(Some(Ok(ev))) = timeout(Duration::from_mins(1), next.recv()).await {
            match ev.event {
                Some(e @ attach_event::Event::ExitCode(_)) => {
                    received.push(e);
                    break;
                }
                Some(e @ attach_event::Event::Output(_)) => received.push(e),
                _ => {}
            }
        }
        assert_eq!(queued, 1, "gap {gap:?}: the request queued a build anew");
        let none = (Vec::<String>::new(), Vec::<String>::new());
        assert_eq!((again, cancelled), none, "gap {gap:?}");
        let output = |zstd_nar_chunk: &[u8], eof| {
            attach_event::Event::Output(OutputNar {
                store_path: out.clone(),
                zstd_nar_chunk: zstd_nar_chunk.to_vec(),
                eof,
            })
        };
        let expected = [
            output(&frame, false),
            output(&[], true),
            attach_event::Event::ExitCode(0),
        ];
        assert_eq!(received, expected, "gap {gap:?}");
    }
}
