//! attach: requests, output delivery, declines, and producers' relays.

use std::sync::{Arc, Mutex};
use std::vec::IntoIter;

use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};

use super::*;
use crate::build_json::tests::{HASH, INPUT_ADDRESSED, SRI, doc};
use crate::proto::AttachEvent;
use crate::proto::attach_hub_server::{AttachHub, AttachHubServer};

/// A request names the client build.json names, else the nix-daemon
/// connection running attach.
#[test]
fn a_request_names_its_client() {
    let mut build = doc(&serde_json::json!({}));
    build.client = Some("asked".into());
    let (req, _) = request(build);
    assert_eq!(req.client.as_deref(), Some("asked"), "build.json's client");
    let (req, _) = request(doc(&serde_json::json!({})));
    assert_eq!(req.client, daemon_connection(), "the daemon connection");
}

/// zstd-compressed NAR of a single regular file, as the hub streams it.
fn zstd_nar_of_file(dir: &Path, body: &[u8]) -> Vec<u8> {
    let src = dir.join("src");
    fs::write(&src, body).unwrap();
    let nar = nar::pack::to_vec(&src).unwrap();
    zstd::encode_all(&nar[..], 3).unwrap()
}

/// Deliver the stream named `out` whole, to be left where `places` says.
async fn deliver(
    unpackers: &mut HashMap<String, Unpacker>,
    places: &Places,
    out: &str,
    chunk: Vec<u8>,
) -> Result<()> {
    for (zstd_nar_chunk, eof) in [(chunk, false), (Vec::new(), true)] {
        let store_path = out.to_owned();
        let out = OutputNar {
            store_path,
            zstd_nar_chunk,
            eof,
        };
        handle_output_chunk(unpackers, places, out).await?;
    }
    Ok(())
}

/// Regression: a leftover tree at the output path (earlier attempt in
/// this process) must be replaced, not fail with EEXIST.
#[tokio::test]
async fn replaces_existing_output_path() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("out");
    let out_str = out.to_string_lossy().into_owned();
    fs::create_dir(&out).unwrap();
    fs::write(out.join("stale"), b"junk").unwrap();

    let chunk = zstd_nar_of_file(dir.path(), b"fresh");
    let mut unpackers = HashMap::default();
    let places = [(out_str.clone(), out.clone())].into();
    deliver(&mut unpackers, &places, &out_str, chunk)
        .await
        .unwrap();

    assert!(unpackers.is_empty());
    assert_eq!(fs::read(&out).unwrap(), b"fresh");
}

/// An output is left where the map says, never at the path that names
/// its stream, and no directory is made for it: Nix made the place's.
/// A stream the map lacks is not the build's.
#[tokio::test]
async fn an_output_is_unpacked_at_its_place_and_no_parent_is_made() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name);
    let told = at("told").to_string_lossy().into_owned();
    let chunk = zstd_nar_of_file(dir.path(), b"fresh");
    let mut unpackers = HashMap::default();
    let places = [(told.clone(), at("place"))].into();
    let delivered = deliver(&mut unpackers, &places, &told, chunk.clone()).await;
    delivered.unwrap();
    assert_eq!(fs::read(at("place")).unwrap(), b"fresh");
    assert!(!at("told").exists(), "written at the stream's name");
    let places = [(told.clone(), at("none/place"))].into();
    let orphan = deliver(&mut unpackers, &places, &told, chunk.clone()).await;
    assert!(
        orphan.is_err(),
        "unpacked under a directory that is not there"
    );
    assert!(!at("none").exists(), "the place's directory was made");
    let other = deliver(&mut unpackers, &places, "/other", chunk).await;
    let said = other.unwrap_err().to_string();
    assert_eq!(said, "hub sent unexpected output /other");
}

/// A hub answering each build with the next of its scripts, and all
/// after the last with the last: a script's events, or a refusal. It
/// keeps every submission it is sent.
struct Scripted {
    scripts: Mutex<Vec<Result<Vec<attach_event::Event>, Status>>>,
    got: Mutex<Vec<Vec<BuildMessage>>>,
}

#[tonic::async_trait]
impl AttachHub for Arc<Scripted> {
    type BuildStream = tokio_stream::Iter<IntoIter<Result<AttachEvent, Status>>>;

    async fn build(
        &self,
        request: Request<Streaming<BuildMessage>>,
    ) -> Result<Response<Self::BuildStream>, Status> {
        let mut submission = request.into_inner();
        let mut msgs = Vec::new();
        while let Ok(Some(msg)) = submission.message().await {
            msgs.push(msg);
        }
        self.got.lock().unwrap().push(msgs);
        let event = |e| Ok(AttachEvent { event: Some(e) });
        let mut scripts = self.scripts.lock().unwrap();
        let script = if scripts.len() > 1 {
            scripts.remove(0)
        } else {
            scripts[0].clone()
        };
        let events: Vec<_> = script?.into_iter().map(event).collect();
        Ok(Response::new(tokio_stream::iter(events)))
    }
}

/// A hub in `dir` answering its builds with `scripts`: its socket, and
/// the hub, for the submissions it got.
fn hub(
    dir: &Path,
    scripts: Vec<Result<Vec<attach_event::Event>, Status>>,
) -> (PathBuf, Arc<Scripted>) {
    let socket = dir.join("hub.sock");
    let incoming = UnixListenerStream::new(tokio::net::UnixListener::bind(&socket).unwrap());
    let (scripts, got) = (Mutex::new(scripts), Mutex::default());
    let scripted = Arc::new(Scripted { scripts, got });
    tokio::spawn(
        Server::builder()
            .add_service(AttachHubServer::new(scripted.clone()))
            .serve_with_incoming(incoming),
    );
    (socket, scripted)
}

/// A build.json of `version` whose tmp dir is under `dir`, built without
/// `load`, with `outputs` and, unless null, `host_outputs`.
fn document(
    dir: &Path,
    version: u32,
    outputs: &serde_json::Value,
    host_outputs: &serde_json::Value,
) -> BuildJson {
    let top = dir.join("top");
    fs::create_dir_all(top.join("build")).unwrap();
    let build = serde_json::json!({
        "version": version, "builder": "", "args": [], "env": {}, "inputPaths": [],
        "topTmpDir": top, "tmpDirInSandbox": "/build", "storeDir": "/nix/store",
        "system": "x86_64-linux", "outputs": outputs, "hostOutputs": host_outputs,
    });
    serde_json::from_value(build).unwrap()
}

/// An event of the output stream named `path`.
fn output(path: &str, chunk: &[u8], eof: bool) -> attach_event::Event {
    attach_event::Event::Output(OutputNar {
        store_path: path.to_owned(),
        zstd_nar_chunk: chunk.to_vec(),
        eof,
    })
}

/// `names` as build.json's output map, each at `dir`/`sub`/its name.
fn paths(dir: &Path, sub: &str, names: &[&str]) -> serde_json::Value {
    let at = |n: &&str| {
        (
            (*n).to_owned(),
            dir.join(sub).join(n).to_string_lossy().into(),
        )
    };
    serde_json::Value::Object(names.iter().map(at).collect())
}

/// A build declined after one output was delivered and another in
/// part (OutputRestart for both, then exit 222) leaves neither tree,
/// nor one written in part to a hub gone before: Nix builds it next,
/// in place on Darwin or without a sandbox. What it did not write stays.
/// The hub goes away once, and run_async sends the same submission
/// again. So under version 1, and under 2 at the places it names.
#[tokio::test]
async fn a_decline_leaves_no_output_tree_attach_wrote() {
    for version in [1, 2] {
        let dir = tempfile::tempdir().unwrap();
        let names = ["earlier", "whole", "part", "unsent"];
        // Version 2's scratch paths lie in a directory never made.
        let (told, host) = match version {
            1 => (paths(dir.path(), "", &names), serde_json::Value::Null),
            _ => (
                paths(dir.path(), "told", &names),
                paths(dir.path(), "", &names),
            ),
        };
        let [earlier, whole, part, _] = names.map(|n| told[n].as_str().unwrap());
        fs::write(dir.path().join("unsent"), b"not attach's").unwrap();
        let chunk = zstd_nar_of_file(dir.path(), b"output");
        let gone = vec![output(earlier, &chunk, false)];
        let declining = vec![
            output(whole, &chunk, false),
            output(whole, &[], true),
            output(part, &chunk, false),
            attach_event::Event::OutputRestart(whole.to_owned()),
            attach_event::Event::OutputRestart(part.to_owned()),
            attach_event::Event::ExitCode(DECLINE_EXIT_CODE),
        ];
        let (socket, hub) = hub(dir.path(), vec![Ok(gone), Ok(declining)]);
        let build = document(dir.path(), version, &told, &host);
        let code = run_async(build, socket, None).await.unwrap();
        assert_eq!(code, DECLINE_EXIT_CODE);
        let left = names.map(|n| fs::symlink_metadata(dir.path().join(n)).is_ok());
        assert_eq!(left, [false, false, false, true], "version {version}: left");
        let got = hub.got.lock().unwrap();
        assert_eq!(got.len(), 2, "version {version}: submissions");
        assert_eq!(
            got[0], got[1],
            "version {version}: the resubmission differs"
        );
    }
}

/// A build of `version` in `dir` whose two outputs are delivered whole,
/// exit code 0, through run_async: the outputs found after under
/// `dir`/`at` ("host", or "" for the scratch paths of version 1) and none
/// under the other, and what the hub was sent. Version 2's scratch paths
/// lie in a directory never made, so a write at one fails the run.
async fn delivered(
    dir: &Path,
    version: u32,
    host_outputs: Option<&str>,
    at: &str,
) -> (Vec<&'static str>, Vec<BuildMessage>) {
    let names = ["out", "dev"];
    let told = paths(dir, ["", "told"][usize::from(version == 2)], &names);
    let host = host_outputs.map(|sub| paths(dir, sub, &names));
    fs::create_dir_all(dir.join("host")).unwrap();
    let chunk = zstd_nar_of_file(dir, b"output");
    let stream = |n: &str| {
        let path = told[n].as_str().unwrap();
        [output(path, &chunk, false), output(path, &[], true)]
    };
    let mut events: Vec<_> = names.iter().flat_map(|n| stream(n)).collect();
    events.push(attach_event::Event::ExitCode(0));
    let sockets = tempfile::tempdir().unwrap();
    let (socket, hub) = hub(sockets.path(), vec![Ok(events)]);
    let build = document(dir, version, &told, &host.unwrap_or_default());
    let code = run_async(build, socket, None).await.unwrap();
    assert_eq!(code, 0);
    assert!(!dir.join("told").exists(), "written at a scratch path");
    let has = |sub: &str, n: &&str| fs::read(dir.join(sub).join(n)).is_ok_and(|b| b == b"output");
    let other = ["host", ""][usize::from(at == "host")];
    assert!(
        !names.iter().any(|n| has(other, n)),
        "an output under {other:?}"
    );
    let found = names.into_iter().filter(|n| has(at, n)).collect();
    let mut got = hub.got.lock().unwrap();
    assert_eq!(got.len(), 1, "submissions");
    (found, got.remove(0))
}

/// The landing message of a submission, if it has one right after its
/// request; the rest is the tmp dir.
fn landing_of(submission: &[BuildMessage]) -> Option<&HostOutputs> {
    let [request, rest @ ..] = submission else {
        panic!("an empty submission");
    };
    assert!(matches!(request.msg, Some(build_message::Msg::Request(_))));
    let (landing, tmp_dir) = match rest {
        [
            BuildMessage {
                msg: Some(build_message::Msg::HostOutputs(l)),
            },
            rest @ ..,
        ] => (Some(l), rest),
        rest => (None, rest),
    };
    let chunks = |m: &BuildMessage| matches!(m.msg, Some(build_message::Msg::TmpDir(_)));
    assert!(tmp_dir.iter().all(chunks), "{tmp_dir:?}");
    landing
}

/// Under version 2 each output is left at the place hostOutputs names,
/// nothing at a scratch path, and the hub is told each place by name.
#[tokio::test]
async fn a_version_2_builds_outputs_land_at_its_host_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let (found, got) = delivered(dir.path(), 2, Some("host"), "host").await;
    assert_eq!(
        found,
        ["out", "dev"],
        "outputs at the places hostOutputs names"
    );
    let landing = landing_of(&got).expect("no landing was sent");
    let names: Vec<_> = landing.paths.iter().collect();
    let place = |n: &str| landing.paths[n].ends_with(&format!("/host/{n}"));
    assert!(
        names.len() == 2 && place("out") && place("dev"),
        "{names:?}"
    );
}

/// A version 1 document means what it did before hostOutputs was read:
/// its outputs are left at their scratch paths and no landing is sent,
/// whatever hostOutputs holds, and its request is the same without it.
#[tokio::test]
async fn a_version_1_build_ignores_host_outputs() {
    let dir = tempfile::tempdir().unwrap();
    let (found, with) = delivered(dir.path(), 1, Some("host"), "").await;
    assert_eq!(found, ["out", "dev"], "outputs at the scratch paths");
    assert_eq!(landing_of(&with), None, "a landing was sent");
    let (_, without) = delivered(dir.path(), 1, None, "").await;
    assert_eq!(with[0], without[0], "the request differs by hostOutputs");
}

/// A producer sends no landing, whatever its document says: it is sent
/// no output. Nor does a build each of whose outputs lands at its
/// scratch path: its submission is the one of version 1.
#[test]
fn a_producer_or_a_build_landing_at_its_scratch_paths_sends_no_landing() {
    let mut build = doc(&serde_json::json!({}));
    build.version = 2;
    build.outputs = [("out".to_owned(), "/told".to_owned())].into();
    build.host_outputs = Some(serde_json::json!({"out": "/host"}));
    let (map, landing) = places(&build, true).unwrap();
    assert!(
        map.is_empty() && landing.is_none(),
        "a producer: {landing:?}"
    );
    let (map, landing) = places(&build, false).unwrap();
    assert_eq!(map, [("/told".to_owned(), "/host".into())].into());
    assert_eq!(
        landing.unwrap().paths,
        [("out".to_owned(), "/host".to_owned())].into()
    );
    build.host_outputs = Some(serde_json::json!({"out": "/told"}));
    let (map, landing) = places(&build, false).unwrap();
    assert_eq!(map, [("/told".to_owned(), "/told".into())].into());
    assert_eq!(landing, None, "every place is its scratch path");
}

/// A hub that refuses a submission saying where its outputs land as
/// invalid, as one from before that message does, is named as that,
/// once: attach does not submit again. One that refuses it for want of
/// a worker with a root is not: the hub's sentence says what to do. Nor
/// is one that refuses as invalid a submission that says no such thing.
#[tokio::test]
async fn only_a_landing_refused_as_invalid_is_hinted_as_an_old_hub() {
    let old = "malformed submission stream: expected tmp dir archive chunks";
    let rootless = "no worker this hub knows builds x86_64-linux [tribuchet-root]";
    let refusals = [
        (2, Status::invalid_argument(old), true),
        (2, Status::failed_precondition(rootless), false),
        (1, Status::invalid_argument(old), false),
    ];
    for (version, refusal, hinted) in refusals {
        let dir = tempfile::tempdir().unwrap();
        let again = Status::failed_precondition("a second submission");
        let (socket, hub) = hub(dir.path(), vec![Err(refusal.clone()), Err(again)]);
        let scratch = ["", "told"][usize::from(version == 2)];
        let told = paths(dir.path(), scratch, &["out"]);
        let build = document(dir.path(), version, &told, &paths(dir.path(), "", &["out"]));
        let refused = run_async(build, socket, None).await;
        let said = chain(&refused.expect_err("not refused"));
        assert_eq!(hub.got.lock().unwrap().len(), 1, "submissions: {said}");
        assert!(said.contains(refusal.message()), "{said}");
        assert_eq!(said.contains(OLD_HUB), hinted, "version {version}: {said}");
        assert!(!dir.path().join("out").exists(), "something is at a place");
    }
}

/// Attach sends fixed_output as build_json tells it, true for an output
/// at the path of the hash it declares; and can_local false for any
/// declaring a hash, which the client's Nix would build in its host's
/// network, whatever Nix wrote; for any other, what Nix wrote.
#[test]
fn attach_sends_fixed_output_only_for_an_output_at_its_hash() {
    let hash = serde_json::json!({"outputHash": HASH});
    let cases = [
        (&hash, SRI, Some(true)),
        (&hash, INPUT_ADDRESSED, Some(true)),
        (&hash, INPUT_ADDRESSED, None),
        (&serde_json::json!({}), INPUT_ADDRESSED, Some(true)),
        (&serde_json::json!({}), INPUT_ADDRESSED, None),
    ];
    let sent = cases.map(|(env, out, can)| {
        let mut build = doc(env);
        build.outputs = [("out".to_owned(), out.to_owned())].into();
        build.can_build_locally = can;
        let (req, _) = request(build);
        (req.fixed_output, req.can_local)
    });
    let want = [
        (true, Some(false)),
        (false, Some(false)),
        (false, Some(false)),
        (false, Some(true)),
        (false, None),
    ];
    assert_eq!(sent, want);
}

/// Only a build declaring a hash it is not at gets the line.
#[test]
fn the_untold_hint_is_for_a_hash_at_another_path_only() {
    let got = [None, Some(true), Some(false)].map(|told| untold_hint(told).is_some());
    assert_eq!(got, [false, false, true]);
}
