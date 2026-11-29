//! The submission stream as the attach service reads it, beyond the
//! request and the tmp dir: a message the hub does not know, and the one
//! that says where a build's outputs land (HostOutputs): its place in the
//! stream, the claim, the key, and the worker such a build goes to.

use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::hub::producer::tests::connect_attach;
use crate::proto::build_message::Msg;
use crate::proto::{BUILDER_RPC, TmpDirChunk};
use crate::testlog::Captured;

/// What the attach service answers a submission with.
type Answer = Result<Streaming<AttachEvent>, Status>;

/// What the attach service of `state` answers the submission `msgs` with,
/// each sent as it is, on a connection of its own.
async fn send(
    state: &Arc<HubState>,
    msgs: impl IntoIterator<Item = Option<Msg>, IntoIter: Send + 'static>,
) -> Answer {
    let msgs = msgs.into_iter().map(|msg| BuildMessage { msg });
    let mut client = connect_attach(state).await;
    let events = client.build(tokio_stream::iter(msgs)).await?;
    Ok(events.into_inner())
}

/// A worker named `name` that serves `system` with `features`.
fn worker(name: &str, system: &str, features: &[&str]) -> WorkerCaps {
    let features = features.iter().map(|f| (*f).to_owned()).collect();
    WorkerCaps {
        name: name.into(),
        connected_at: Instant::now(),
        systems: [(system.to_owned(), features)].into(),
        max_jobs: 1,
    }
}

/// A hub whose one worker advertises ROOT: a build with a landing is its.
fn hub_with_root() -> Arc<HubState> {
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let rooted = worker("w", "x86_64-linux", &[ROOT]);
    state.worker_caps.lock().unwrap().insert(1, rooted);
    state
}

/// The landing message that leaves base_request()'s output at `place`.
fn landing(place: &str) -> HostOutputs {
    let paths = [("out".to_owned(), place.to_owned())].into();
    HostOutputs { paths }
}

/// An empty tmp dir chunk, the tmp dir's last if `eof`.
fn chunk(eof: bool) -> Msg {
    let zstd_chunk = Vec::new();
    Msg::TmpDir(TmpDirChunk { zstd_chunk, eof })
}

/// `state`'s answer to `req` with `landing`, if any, and an empty tmp dir.
async fn landed(state: &Arc<HubState>, req: BuildRequest, landing: Option<HostOutputs>) -> Answer {
    let landing = landing.map(Msg::HostOutputs);
    let msgs = [Some(Msg::Request(req)), landing, Some(chunk(true))];
    send(state, msgs.into_iter().flatten().map(Some)).await
}

/// Whether `cond` holds within `looks` looks 10 ms apart: the bound of
/// each wait of the rows below.
async fn within(looks: u32, cond: impl Fn() -> bool) -> bool {
    for _ in 0..looks {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cond()
}

/// Whether `n` builds are queued on `state` within five seconds.
async fn queued(state: &HubState, n: usize) -> bool {
    within(500, || state.queue.try_lock().is_ok_and(|q| q.len() == n)).await
}

/// End the build queued on `state` with no result: its listing goes.
async fn end_queued(state: &HubState) {
    assert!(queued(state, 1).await, "not one build queued");
    let job = state.queue.lock().await.pop_front().unwrap();
    state.finish(&job).await;
}

/// The next event of `events`, if one comes within two seconds.
async fn next(events: &mut Streaming<AttachEvent>) -> Option<attach_event::Event> {
    let ev = tokio::time::timeout(Duration::from_secs(2), events.message()).await;
    ev.ok()?.ok()??.event
}

/// A submission without a landing has the key it had before there was
/// such a message (BEFORE: computed by a hub from then), so a run a
/// worker holds under it is found. With one, the key is the hash of that
/// key and the landing.
#[test]
fn the_key_is_as_before_without_a_landing_and_binds_one_given() {
    const BEFORE: &str = "37a14eb3aff2fabf0c458e892392fcc999078151979167a8793ca84e47c4b742";
    assert_eq!(submission_key(&base_request(), None, b""), BEFORE);
    let place = landing("/h");
    let mut h = Sha256::new();
    h.update(BEFORE);
    h.update(place.encode_to_vec());
    let with = submission_key(&base_request(), Some(&place), b"");
    assert_eq!(with, hex::encode(h.finalize()));
}

/// A message whose tag BuildMessage's oneof does not list decodes as no
/// message, and a submission with one after its request is refused as
/// malformed, as by every hub since the tmp dir became a stream: at once,
/// while its sender still has tmp dir chunks it was not asked for. So a
/// hub older than a message fails the submission that carries it, loudly.
#[tokio::test]
async fn a_message_the_hub_does_not_know_is_refused_before_the_tmp_dir_is_sent() {
    // Tag 15, length-delimited: a message no version of the oneof lists.
    let unknown = BuildMessage::decode(&[0x7a, 0x02, 0x0a, 0x00][..]).unwrap();
    assert_eq!(unknown, BuildMessage { msg: None });
    let chunks = 256;
    let chunk = |eof| TmpDirChunk {
        zstd_chunk: vec![0; 1 << 16],
        eof,
    };
    let asked = Arc::new(AtomicUsize::new(0));
    let count = asked.clone();
    let tmp_dir = (1..=chunks).map(move |n| Some(build_message::Msg::TmpDir(chunk(n == chunks))));
    let request = Some(build_message::Msg::Request(base_request()));
    let msgs = [request, unknown.msg].into_iter().chain(tmp_dir);
    let msgs = msgs.inspect(move |_| _ = count.fetch_add(1, Ordering::SeqCst));
    let Err(refused) = send(&hub(), msgs).await else {
        panic!("not refused");
    };
    assert_eq!(refused.code(), tonic::Code::InvalidArgument);
    let said = "malformed submission stream: expected tmp dir archive chunks";
    assert_eq!(refused.message(), said);
    let asked = asked.load(Ordering::SeqCst);
    assert!(
        asked < chunks + 2,
        "the transport took all {chunks} chunks before the refusal: send more"
    );
}

/// The landing comes right after the request, once: after a tmp dir
/// chunk, or a second time, it is malformed, as any message there is.
#[tokio::test]
async fn a_landing_elsewhere_than_right_after_the_request_is_malformed() {
    let request = Msg::Request(base_request());
    let place = Msg::HostOutputs(landing("/h"));
    let late = [request.clone(), chunk(false), place.clone(), chunk(true)];
    let twice = [request, place.clone(), place, chunk(true)];
    for msgs in [late, twice] {
        let Err(refused) = send(&hub_with_root(), msgs.map(Some)).await else {
            panic!("not refused");
        };
        let said = refused.message();
        assert!(said.starts_with("malformed submission stream"), "{said}");
    }
}

/// A landing names exactly its request's outputs, and a producer's
/// request has none. Any other is refused, an empty one too, so that no
/// output is claimed at its scratch path beside a landing.
#[tokio::test]
async fn a_landing_must_name_exactly_the_outputs_of_a_build_that_returns_them() {
    let places = |names: &[&str]| HostOutputs {
        paths: (names.iter().map(|n| ((*n).to_owned(), format!("/h/{n}")))).collect(),
    };
    let (mut two, mut producer) = (base_request(), base_request());
    let dev = format!("/nix/store/{H}-dev");
    two.outputs.insert("dev".into(), dev);
    producer.required_features = vec![BUILDER_RPC.into()];
    producer.attach_id = vec![7; 16];
    let cases = [
        ("an output more", base_request(), &["out", "dev"][..]),
        ("an output less", two, &["out"]),
        ("an empty landing", base_request(), &[]),
        ("a producer's landing", producer, &["out"]),
    ];
    for (case, req, names) in cases {
        let answer = landed(&hub_with_root(), req, Some(places(names))).await;
        let code = answer.map(|_| "not refused").map_err(|e| e.code());
        assert_eq!(code, Err(tonic::Code::InvalidArgument), "{case}");
    }
}

/// Two builds told one scratch path that land at different places (two
/// floating derivations of one name) neither wait for each other nor
/// join: each is listed while the other is.
#[tokio::test]
async fn builds_told_one_path_that_land_apart_are_in_flight_together() {
    let state = hub_with_root();
    let builds = || state.inflight.lock().unwrap().by_key.len();
    let clients = || {
        let inflight = state.inflight.lock().unwrap();
        (inflight.by_key.values().map(|r| r.can_local().len())).sum::<usize>()
    };
    let [a, b] = ["/a", "/b"].map(|place| Some(landing(place)));
    let _a = landed(&state, base_request(), a).await.unwrap();
    let hub = state.clone();
    let _b = tokio::spawn(async move { landed(&hub, base_request(), b).await });
    let verdict = if within(200, || builds() == 2).await {
        "B was listed while A was"
    } else if clients() == 2 {
        "B joined A"
    } else {
        end_queued(&state).await;
        // A's listing went with it: a build listed now is B.
        let listed = within(200, || builds() == 1).await;
        ["B was never listed", "B waited for A"][usize::from(listed)]
    };
    assert_eq!(verdict, "B was listed while A was");
}

/// Two different requests that leave an output at one place are in flight
/// one after the other: the second says that it waits, is not listed
/// then, and is once the first ended. So with one landing, and so with
/// none and one scratch path.
#[tokio::test]
async fn builds_that_land_at_one_place_wait_for_each_other() {
    const WAITS: &str = "output path held by a different in-flight build; waiting";
    let log = Captured;
    let _guard = log.install();
    for place in [Some(landing("/h")), None] {
        let state = hub_with_root();
        let builds = || state.inflight.lock().unwrap().by_key.len();
        let mut other = base_request();
        other.env.insert("X".into(), "1".into());
        let _first = landed(&state, base_request(), place.clone()).await.unwrap();
        let (hub, at, said) = (state.clone(), place.clone(), log.count(WAITS));
        let _second = tokio::spawn(async move { landed(&hub, other, at).await });
        // Not after a time: at the line a hub that makes it wait writes.
        let waits = within(500, || log.count(WAITS) > said).await;
        assert!(waits, "{place:?}: the second did not say that it waits");
        assert_eq!(builds(), 1, "{place:?}: both are listed at once");
        end_queued(&state).await;
        let second = within(200, || builds() == 1).await;
        assert!(second, "{place:?}: the second was never listed");
    }
}

/// A build that says where its outputs land goes only to a worker each
/// of whose builds has a root of its own, as it advertises (ROOT),
/// whatever its system.
#[tokio::test]
async fn a_build_with_a_landing_goes_only_to_a_worker_with_a_root() {
    for system in ["x86_64-linux", "aarch64-darwin"] {
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let bare = worker("bare", system, &[]);
        let rooted = worker("rooted", system, &[ROOT]);
        let connected = [(1, bare.clone()), (2, rooted.clone())];
        state.worker_caps.lock().unwrap().extend(connected);
        let mut req = base_request();
        req.system = system.into();
        let _events = landed(&state, req, Some(landing("/h"))).await.unwrap();
        assert!(queued(&state, 1).await, "{system}: not queued");
        let taken = state.take_job(&bare, None).await;
        assert!(taken.is_none(), "{system}: handed to a worker with no root");
        let taken = state.take_job(&rooted, None).await;
        assert!(taken.is_some(), "{system}: not handed to one with a root");
    }
}

/// A build with a landing that no connected worker with a root serves is
/// answered as any build no worker serves: declined where its client's
/// Nix builds it, else refused, or queued once a known worker has a root.
/// Both lines that announce such a decline name the features.
#[tokio::test]
async fn a_build_with_a_landing_and_no_worker_with_a_root_is_declined_or_refused() {
    let log = Captured;
    let _guard = log.install();
    let state = hub();
    let with = async |hub: &Arc<HubState>, can_local| {
        let mut req = base_request();
        req.can_local = Some(can_local);
        landed(hub, req, Some(landing("/h"))).await
    };
    let declined = Some(attach_event::Event::ExitCode(DECLINE_EXIT_CODE));
    let mut events = with(&state, true).await.unwrap();
    assert_eq!(next(&mut events).await, declined, "its Nix builds it");
    let line = ["no capable worker; declining", ROOT];
    assert!(log.has(&line), "the line at submission lacks the features");
    let refused = with(&state, false).await.expect_err("not refused");
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains(ROOT), "{refused}");
    state.known.learn(&worker("away", "x86_64-linux", &[ROOT]));
    let mut waiting = with(&state, false).await.unwrap();
    let Some(attach_event::Event::Log(told)) = next(&mut waiting).await else {
        panic!("its Nix cannot, a known worker has a root: not told it waits");
    };
    assert!(told.ends_with(b"waiting for one\n"));
    assert!(queued(&state, 1).await, "not queued for the worker away");
    let mut events = with(&state, true).await.unwrap();
    assert_eq!(next(&mut events).await, declined, "still declined");

    // Queued for a worker with a root that then goes, known no more.
    let state = hub_with_root();
    let mut events = with(&state, true).await.unwrap();
    assert!(queued(&state, 1).await, "not queued for its worker");
    state.worker_caps.lock().unwrap().clear();
    state.hold_unservable().await;
    assert_eq!(next(&mut events).await, declined, "its last worker gone");
    let line = ["no known worker; declining", ROOT];
    assert!(log.has(&line), "the hold's line lacks the features");
}
