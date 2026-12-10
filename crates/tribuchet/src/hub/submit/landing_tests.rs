//! The message that says where a build's outputs land (HostOutputs): its
//! place in the submission stream, the claim, the key, and the worker such
//! a build goes to.

use std::collections::{BTreeMap, HashSet};
use std::time::Duration;

use super::stream_tests::submit_to;
use super::*;
use crate::hub::testlog;
use crate::proto::build_message::Msg;
use crate::proto::{BUILDER_RPC, TmpDirChunk};

/// What the attach service answers a submission with.
type Answer = Result<Streaming<AttachEvent>, Status>;

/// 32-char base32 hash part for synthetic store paths.
const H: &str = "00000000000000000000000000000000";

/// submit/tests.rs's request.
fn base_request() -> BuildRequest {
    BuildRequest {
        system: "x86_64-linux".into(),
        builder: format!("/nix/store/{H}-bash/bin/bash"),
        args: vec!["-c".into(), "true".into()],
        env: BTreeMap::default(),
        outputs: [("out".to_string(), format!("/nix/store/{H}-out"))].into(),
        input_paths: vec![format!("/nix/store/{H}-dep")],
        tmp_dir_in_sandbox: "/build".into(),
        store_dir: "/nix/store".into(),
        ..Default::default()
    }
}

/// A worker named `name` that serves `system` with `features`.
fn worker(name: &str, system: &str, features: &[&str]) -> WorkerCaps {
    let features: HashSet<String> = features.iter().map(|f| (*f).to_owned()).collect();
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

/// `msgs` as a submission.
fn stream(msgs: impl IntoIterator<Item = Msg>) -> Vec<BuildMessage> {
    msgs.into_iter()
        .map(|m| BuildMessage { msg: Some(m) })
        .collect()
}

/// `state`'s answer to `req` with `landing`, if any, and an empty tmp dir.
async fn landed(state: &Arc<HubState>, req: BuildRequest, landing: Option<HostOutputs>) -> Answer {
    let landing = landing.map(Msg::HostOutputs);
    let msgs = [Some(Msg::Request(req)), landing, Some(chunk(true))];
    submit_to(state.clone(), stream(msgs.into_iter().flatten())).await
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

/// End the build queued on `state` with no result: its listing goes.
async fn end_queued(state: &HubState) {
    pushed_past(state, 0).await;
    let job = state.queue.lock().await.pop_front().unwrap();
    state.finish(&job).await;
}

/// A submission without a landing has the key it had before there was
/// such a message (BEFORE: computed by a hub from then, cef31c92), so a
/// run a worker holds under it is found. With one, the key is the hash
/// of that key and the landing.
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

/// The landing comes right after the request, once: after a tmp dir
/// chunk, or a second time, it is malformed, as any message there is.
#[tokio::test]
async fn a_landing_elsewhere_than_right_after_the_request_is_malformed() {
    let request = Msg::Request(base_request());
    let place = Msg::HostOutputs(landing("/h"));
    let late = [request.clone(), chunk(false), place.clone(), chunk(true)];
    let twice = [request, place.clone(), place, chunk(true)];
    for msgs in [late, twice] {
        let Err(refused) = submit_to(hub_with_root(), stream(msgs)).await else {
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
    let [a, b] = ["/a", "/b"].map(|place| Some(landing(place)));
    let _a = landed(&state, base_request(), a).await.unwrap();
    let hub = state.clone();
    let _b = tokio::spawn(async move { landed(&hub, base_request(), b).await });
    let verdict = if within(200, || builds() == 2).await {
        "B was listed while A was"
    } else {
        end_queued(&state).await;
        // A's listing went with it: a build listed now is B.
        let listed = within(200, || builds() == 1).await;
        ["B was never listed or joined A", "B waited for A"][usize::from(listed)]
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
    testlog::capture();
    for place in [Some(landing("/h")), None] {
        let state = hub_with_root();
        let builds = || state.inflight.lock().unwrap().by_key.len();
        let mut other = base_request();
        other.env.insert("X".into(), "1".into());
        let _first = landed(&state, base_request(), place.clone()).await.unwrap();
        let (hub, at, said) = (state.clone(), place.clone(), testlog::count(WAITS));
        let _second = tokio::spawn(async move { landed(&hub, other, at).await });
        // Not after a time: at the line a hub that makes it wait writes.
        let waits = within(500, || testlog::count(WAITS) > said).await;
        assert!(waits, "{place:?}: the second did not say that it waits");
        assert_eq!(builds(), 1, "{place:?}: both are listed at once");
        end_queued(&state).await;
        let second = within(200, || builds() == 1).await;
        assert!(second, "{place:?}: the second was never listed");
    }
}

/// A build that says where its outputs land goes only to a worker each
/// of whose builds has a root of its own, as it advertises (ROOT),
/// whatever its system: its queued job requires ROOT.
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
        pushed_past(&state, 0).await;
        let queue = state.queue.lock().await;
        let job = queue.front().unwrap();
        let (sys, features) = (&job.req.system, &job.features);
        assert!(
            !bare.serves(sys, features),
            "{system}: a worker with no root"
        );
        assert!(
            rooted.serves(sys, features),
            "{system}: not one with a root"
        );
    }
}

/// A build with a landing that no connected worker with a root serves is
/// declined as any build no worker serves, and the line that announces
/// the decline names the features.
#[tokio::test]
async fn a_build_with_a_landing_and_no_worker_with_a_root_is_declined() {
    testlog::capture();
    let state = Arc::new(HubState::for_test(Duration::ZERO));
    let bare = worker("bare", "x86_64-linux", &[]);
    state.worker_caps.lock().unwrap().insert(1, bare);
    let mut req = base_request();
    req.can_local = Some(true);
    let mut events = landed(&state, req, Some(landing("/h"))).await.unwrap();
    let mut last = None;
    while let Ok(Some(ev)) = events.message().await {
        last = ev.event;
    }
    let declined = Some(attach_event::Event::ExitCode(DECLINE_EXIT_CODE));
    assert_eq!(last, declined, "its Nix builds it");
    let line = testlog::line("no capable worker; declining");
    assert!(line.contains(ROOT), "the line lacks the features: {line}");
}
