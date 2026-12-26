//! `tribuchet attach`: shim executed by Nix (external-builders).
//!
//! Parses build.json, submits the build to the local hub over a unix
//! socket, streams logs to stderr, and unpacks returned output NARs
//! where build.json says Nix reads them: at the scratch output paths the
//! builder was told (version 1), or at the places hostOutputs names
//! (version 2). Nix performs self-reference rewriting and registration
//! afterwards. Exits with the builder's exit code, or with 1 for a builder that
//! exited with the decline code.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::future;
use std::io::{self, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::Once;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use tokio::sync::mpsc;
use tonic::metadata::MetadataMap;
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{Code, Streaming};
use tower::service_fn;

use crate::build_json::{self, BuildJson, flag, required_system_features};
use crate::chunkio;
use crate::errors::{Error, Result, chain, err_ctx, err_msg};
use crate::nar;
use crate::proto::{
    AttachEvent, BuildMessage, BuildRequest, CLIENT_LIMITS, DECLINE_EXIT_CODE, HostOutputs,
    MAX_MSG_SIZE, OutputNar, RelayStarted, TmpDirChunk, attach_event,
    attach_hub_client::AttachHubClient, build_message, producer,
};
use crate::rt;
use crate::tmpdir;

mod client;

pub fn run(build_json: &Path, socket: &Path, handoff: Option<&Path>) -> Result<()> {
    let build = BuildJson::load(build_json)?;
    let rt = rt::runtime("trib-attach").map_err(err_ctx("creating the tokio runtime"))?;
    let handoff = handoff.map(Path::to_owned);
    let code = rt.block_on(run_async(build, socket.to_owned(), handoff))?;
    // Unix exposes only the low 8 bits of the exit status; never let a
    // nonzero code collapse to an observed 0.
    process::exit(if code != 0 && code.trailing_zeros() >= 8 {
        1
    } else {
        code
    });
}

/// Reconnect budget across the whole build: a restarting hub is back
/// within seconds, and the worker holds finished results for resume
/// far longer than this.
const RECONNECT_ATTEMPTS: u32 = 30;
const RECONNECT_DELAY: Duration = Duration::from_secs(2);

/// What attach says of a producer whose client's Nix cannot build it
/// itself: a lost run of it, once it reached the
/// client, could only fail; so it never starts.
pub(crate) const PRODUCER_REFUSED: &str = "tribuchet refuses a dynamic-derivation producer \
    (builder-rpc-v0) that this Nix cannot build itself (build.json canBuildLocally: false): \
    once its run reached this Nix, a lost run could only fail the build";

/// What attach says of a submission telling where its outputs land that
/// the hub refuses as invalid: most likely the hub's process is from
/// before that message, and calls the stream malformed. The hub's own
/// words follow it.
const OLD_HUB: &str = "submitting build that says where its outputs land (build.json version \
    2): the hub refused it, most likely as a hub process from before that message does \
    (\"malformed submission stream\"); upgrade and restart the hub";

async fn run_async(build: BuildJson, socket: PathBuf, handoff: Option<PathBuf>) -> Result<i32> {
    if build
        .real_store_dir
        .as_deref()
        .is_some_and(|r| r != build.store_dir)
    {
        tracing::info!("diverted store; declining so Nix builds locally");
        return Ok(DECLINE_EXIT_CODE);
    }
    let attrs = build.attrs();
    let told = build.network(attrs.as_ref());
    let fixed_output = sends_fixed_output(told);
    let required_features = required_system_features(&build.env, attrs.as_ref());
    let ControlFlow::Continue(mut relay) = relay::of(&build, handoff).map_err(err_msg)? else {
        tracing::info!("no handoff socket on this host; declining a producer so Nix builds it");
        return Ok(DECLINE_EXIT_CODE);
    };
    let (places, landing) = places(&build, relay.is_some())?;
    // A producer's goal is this attach's: another never joins its run.
    let attach_id = if producer(&required_features) {
        relay::attach_id()
    } else {
        Vec::new()
    };
    let local_networking = flag(&build.env, attrs.as_ref(), "__darwinAllowLocalNetworking");
    let can_local = sends_can_local(told, build.can_build_locally);
    tracing::info!(fixed_output, can_local, system = %build.system, "submitting build");
    let mut req = BuildRequest {
        system: build.system,
        builder: build.builder,
        args: build.args,
        env: build.env.into_iter().collect(),
        outputs: build.outputs.into_iter().collect(),
        input_paths: build.input_paths,
        tmp_dir_in_sandbox: build.tmp_dir_in_sandbox.to_string_lossy().into_owned(),
        store_dir: build.store_dir,
        fixed_output,
        required_features,
        local_networking,
        timeout_secs: build.timeout,
        max_silent_secs: build.max_silent_time,
        can_local,
        attach_id,
        client: client::named(build.client),
        relay_started: false,
        drv_path: build.drv_path,
    };
    // Packed once and resent verbatim on every reconnect attempt.
    // Nix places everything the builder consumes in topTmpDir/build.
    let tmp_dir_pack = tokio::task::spawn_blocking({
        let dir = build.top_tmp_dir.join("build");
        move || tmpdir::pack_zstd_dir(&dir)
    })
    .await??;

    // The hub holds no durable state of a build (its build record is
    // of results): when it restarts mid-build we
    // reconnect and resubmit the identical request. Its dedupe key
    // matches the build still running on the worker, which resumes
    // instead of building twice.
    let mut attempts = 0u32;
    let mut written = HashSet::new();
    loop {
        // Once the hub acknowledged it, every resubmission says so.
        req.relay_started = relay.as_ref().is_some_and(|r| r.gate.acked());
        match attempt_build(
            (&req, landing.as_ref(), &tmp_dir_pack),
            connect(&socket).await,
            &places,
            &mut written,
            relay.as_mut(),
        )
        .await?
        {
            Outcome::Done(code) => {
                if let Some(hint) = untold_hint(told, code) {
                    eprintln!("tribuchet: {hint}");
                }
                return Ok(code);
            }
            Outcome::Retry(e) => {
                let e = *e;
                attempts += 1;
                if attempts > RECONNECT_ATTEMPTS {
                    return Err(err_ctx("giving up reconnecting to the hub")(e));
                }
                eprintln!(
                    "tribuchet: hub connection lost ({}); reconnecting",
                    chain(&e)
                );
                tokio::time::sleep(RECONNECT_DELAY).await;
            }
        }
    }
}

/// Scratch path -> where attach leaves the output whose stream that
/// path names.
type Places = HashMap<String, PathBuf>;

/// What attach derives from where `build`'s outputs land (BuildJson::
/// landing), both from that one value: where it leaves each output it is
/// sent, and the message telling the hub so, for a build some output of
/// which lands elsewhere than its scratch path. A producer is sent no
/// output and sends no message (DD6).
fn places(
    build: &BuildJson,
    producer: bool,
) -> Result<(Places, Option<HostOutputs>), build_json::Error> {
    let landing = build.landing()?;
    if producer {
        return Ok((Places::new(), None));
    }
    let pairs = || build.outputs.values().zip(landing.values());
    let moved = pairs().any(|(told, place)| told != place);
    let places = pairs().map(|(told, place)| (told.clone(), place.into()));
    let places = places.collect();
    Ok((places, moved.then_some(HostOutputs { paths: landing })))
}

/// Whether attach sends a build build_json `told` of as fixed-output, so
/// with network: only Some(true) (BuildJson::network).
fn sends_fixed_output(told: Option<bool>) -> bool {
    told == Some(true)
}

/// The canLocal attach sends for a build build_json `told` of, whose Nix
/// wrote `nix`: false for any with network or, from a Nix that does not
/// say, declaring a content hash, which the client's Nix would build in
/// its host's network; for any other, what Nix wrote.
fn sends_can_local(told: Option<bool>, nix: Option<bool>) -> Option<bool> {
    told.map_or(nix, |_| Some(false))
}

/// The line for the log of a build that ended with `code`, as
/// BuildJson::network `told` it: one declaring a hash it is not at gets no
/// network (DESIGN.md, Known limitations), whether its builder ran or a
/// worker failed first. Nix checks its output's hash only after attach
/// exits, so whatever its code, but a decline, which Nix then builds.
fn untold_hint(told: Option<bool>, code: i32) -> Option<&'static str> {
    let hint = "tribuchet gives it no network: it found its output not at a path it derives \
                from the outputHash it declares (as under --check, --rebuild or --repair); it \
                derives none for git hashing or a hash it cannot read (DESIGN.md)";
    (told == Some(false) && code != DECLINE_EXIT_CODE).then_some(hint)
}

#[cfg(test)]
mod fod_tests;

enum Outcome {
    Done(i32),
    /// Transport-level failure: hub restarting or briefly unreachable.
    /// Build failures never take this path.
    Retry(Box<Error>),
}

/// gRPC channel over the hub's local unix socket; tonic only knows
/// HTTP URIs, so the connector ignores the URI and dials the path.
pub(crate) async fn connect(socket: &Path) -> Result<tonic::transport::Channel> {
    let socket = socket.to_owned();
    Endpoint::try_from("http://hub.invalid")?
        .initial_stream_window_size(Some(chunkio::H2_STREAM_WINDOW))
        .initial_connection_window_size(Some(chunkio::H2_CONNECTION_WINDOW))
        .connect_with_connector(service_fn(move |_: Uri| {
            let socket = socket.clone();
            async move {
                Ok::<_, io::Error>(TokioIo::new(tokio::net::UnixStream::connect(socket).await?))
            }
        }))
        .await
        .map_err(err_ctx("connecting to hub socket"))
}

/// The submission stream: the request, then where its outputs land if
/// attach says so (`places`), then the tmp dir entries with its eof
/// marker.
fn submission(
    req: &BuildRequest,
    landing: Option<&HostOutputs>,
    tmp_dir_pack: &[u8],
) -> Vec<BuildMessage> {
    let tmp_dir = |zstd_chunk: Vec<u8>, eof| BuildMessage {
        msg: Some(build_message::Msg::TmpDir(TmpDirChunk { zstd_chunk, eof })),
    };
    let mut msgs = vec![BuildMessage {
        msg: Some(build_message::Msg::Request(req.clone())),
    }];
    let landing = landing.cloned().map(build_message::Msg::HostOutputs);
    msgs.extend(landing.map(|msg| BuildMessage { msg: Some(msg) }));
    msgs.extend(
        tmp_dir_pack
            .chunks(chunkio::CHUNK_SIZE)
            .map(|c| tmp_dir(c.to_vec(), false)),
    );
    msgs.push(tmp_dir(Vec::new(), true));
    msgs
}

async fn attempt_build(
    (req, landing, tmp_dir_pack): (&BuildRequest, Option<&HostOutputs>, &[u8]),
    hub: Result<Channel>,
    places: &Places,
    written: &mut HashSet<String>,
    mut relay: Option<&mut relay::Relay>,
) -> Result<Outcome> {
    let channel = match hub {
        Ok(c) => c,
        Err(e) => return Ok(Outcome::Retry(Box::new(e))),
    };
    let mut client = AttachHubClient::new(channel)
        .max_decoding_message_size(MAX_MSG_SIZE)
        .max_encoding_message_size(MAX_MSG_SIZE);

    // Ready marker for Nix; emitted only after a hub connection
    // exists so persistent connect failures surface as setup errors,
    // not build failures.
    ready_marker()?;

    // Kept open by a producer's attach, which sends RelayStarted on it
    // later; any other's ends after the submission, as it always did.
    let (tx, rx) = mpsc::channel(4);
    let tx = relay.is_some().then_some(tx);
    let requests = tokio_stream::StreamExt::chain(
        tokio_stream::iter(submission(req, landing, tmp_dir_pack)),
        tokio_stream::wrappers::ReceiverStream::new(rx),
    );
    let mut stream = match client.build(requests).await {
        Ok(s) if limits_dropped(req, s.metadata()) => {
            tracing::info!("hub does not take the build's limits; declining so Nix counts them");
            return Ok(Outcome::Done(DECLINE_EXIT_CODE));
        }
        Ok(s) => s.into_inner(),
        Err(e) if retryable(&e) => {
            return Ok(Outcome::Retry(Box::new(err_ctx("submitting build")(e))));
        }
        Err(e) if landing.is_some() && e.code() == Code::InvalidArgument => {
            return Err(err_ctx(OLD_HUB)(e));
        }
        Err(e) => return Err(err_ctx("submitting build")(e)),
    };

    let mut unpackers: HashMap<String, Unpacker> = HashMap::default();
    // RelayStarted sent for the splice waiting at the gate (next_event).
    let mut told = false;

    loop {
        let ev = match next_event(&mut stream, relay.as_deref(), tx.as_ref(), &mut told).await {
            Ok(Some(ev)) => ev,
            // Stream ended or broke without a result: the hub went
            // away; clean up partial output trees and resubmit.
            Ok(None) => {
                cleanup_unpackers(&mut unpackers).await;
                return Ok(Outcome::Retry(Box::new(err_msg(
                    "hub closed event stream without a result",
                ))));
            }
            Err(e) if retryable(&e) => {
                cleanup_unpackers(&mut unpackers).await;
                return Ok(Outcome::Retry(Box::new(err_ctx("event stream")(e))));
            }
            Err(e) => {
                cleanup_unpackers(&mut unpackers).await;
                return Err(err_ctx("build event stream")(e));
            }
        };
        if let (Some(relay), Some(event)) = (relay.as_mut(), &ev.event) {
            // After a RelayReady, a splice still waiting asks again.
            told &= !matches!(event, attach_event::Event::RelayReady(_));
            relay.event(event).await;
        }
        match ev.event {
            Some(attach_event::Event::Log(data)) => {
                io::stderr().write_all(&data)?;
            }
            Some(attach_event::Event::Output(out)) => {
                let path = out.store_path.clone();
                handle_output_chunk(&mut unpackers, places, out).await?;
                written.insert(path);
            }
            Some(attach_event::Event::Dispatched(worker)) => {
                eprintln!("tribuchet: building on {worker}");
            }
            Some(attach_event::Event::OutputRestart(path)) => {
                // The previous worker attempt died mid-NAR; the next
                // attempt streams this output again from the start.
                if let Some((tx, task)) = unpackers.remove(&path) {
                    drop(tx);
                    let _ = task.await;
                }
            }
            Some(attach_event::Event::ExitCode(code)) => {
                if !unpackers.is_empty() {
                    return Err(err_msg("hub closed build with unfinished output transfers"));
                }
                if code == DECLINE_EXIT_CODE {
                    // Nix now builds it itself, without clearing the
                    // output paths first: some of its builders write in
                    // place. Leave nothing of ours where we wrote.
                    for place in written.drain().filter_map(|path| places.get(&path)) {
                        remove_tree(place);
                    }
                    refuse_decline_over_output(places).map_err(|e| *e)?;
                }
                return Ok(Outcome::Done(code));
            }
            Some(attach_event::Event::Error(e)) => {
                cleanup_unpackers(&mut unpackers).await;
                return Err(err_msg(format!("remote build failed: {e}")));
            }
            Some(attach_event::Event::RelayReady(_) | attach_event::Event::RelayStartedAck(_))
            | None => {}
        }
    }
}

/// A patched Nix builds a declined build locally without first clearing
/// its outputs' places (`places`), so a decline while one holds a tree
/// attach did not write (and so did not remove) is a plain failure.
fn refuse_decline_over_output(places: &Places) -> Result<(), Box<Error>> {
    match places.values().find(|p| fs::symlink_metadata(p).is_ok()) {
        Some(p) => Err(Box::new(err_msg(format!(
            "hub declined after {} was unpacked",
            p.display()
        )))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod decline_tests;
#[cfg(test)]
mod limit_tests;

/// The hub's next event on `stream`. Before it, once (`told`), while a
/// splice of the run `relay` holds waits at the gate: RelayStarted naming
/// that run, so the hub never takes a splice of a run gone for one of
/// this run.
async fn next_event(
    stream: &mut Streaming<AttachEvent>,
    relay: Option<&relay::Relay>,
    tx: Option<&mpsc::Sender<BuildMessage>>,
    told: &mut bool,
) -> Result<Option<AttachEvent>, tonic::Status> {
    loop {
        let asked = async {
            match relay {
                Some(r) if !*told => r.gate.asked().await,
                _ => future::pending().await,
            }
        };
        tokio::select! {
            m = stream.message() => return m,
            () = asked => {
                *told = true;
                let token = relay.and_then(relay::Relay::token);
                if let (Some(tx), Some(handoff_token)) = (tx, token) {
                    let started = RelayStarted { handoff_token };
                    let msg = Some(build_message::Msg::RelayStarted(started));
                    let _ = tx.send(BuildMessage { msg }).await;
                }
            }
        }
    }
}

/// Deliberate hub rejections (no capable worker, bad request, output
/// path conflict) are final; everything else is the transport dying
/// around a hub restart and worth resubmitting.
fn retryable(status: &tonic::Status) -> bool {
    !matches!(
        status.code(),
        Code::FailedPrecondition
            | Code::InvalidArgument
            | Code::PermissionDenied
            | Code::NotFound
            | Code::AlreadyExists
            | Code::ResourceExhausted
            | Code::Unimplemented
    )
}

/// Whether `req` carries a limit that the hub answering with `response`
/// would drop: a hub that passes limits on says so (CLIENT_LIMITS), one
/// predating them ignores the request's fields, and Nix has left them to us.
fn limits_dropped(req: &BuildRequest, response: &MetadataMap) -> bool {
    (req.timeout_secs > 0 || req.max_silent_secs > 0) && !response.contains_key(CLIENT_LIMITS)
}

/// Print Nix's \x02 ready marker exactly once, however many
/// reconnect attempts the build takes. The word after it tells a Nix
/// with nix/patches/external-builders-timeouts.patch to leave the build's
/// timeouts to us; any other Nix reads the marker alone.
fn ready_marker() -> Result<()> {
    static ONCE: Once = Once::new();
    let mut res = Ok(());
    ONCE.call_once(|| {
        res = io::stderr()
            .write_all(b"\x02timeouts\n")
            .map_err(Into::into);
    });
    res
}

/// (chunk sender, unpack task) for one in-flight output transfer.
type Unpacker = (mpsc::Sender<Vec<u8>>, tokio::task::JoinHandle<Result<()>>);

fn remove_tree(path: &Path) {
    let _ = fs::remove_dir_all(path);
    let _ = fs::remove_file(path);
}

/// Unpack directly at the place of the output whose stream `out` is
/// part of (`places`). Nix holds the path lock and deletes invalid
/// leftovers before the next builder run; a killed attach leaves nothing
/// behind that Nix does not already clean up.
async fn handle_output_chunk(
    unpackers: &mut HashMap<String, Unpacker>,
    places: &Places,
    out: OutputNar,
) -> Result<()> {
    let Some(dest) = places.get(&out.store_path) else {
        return Err(err_msg(format!(
            "hub sent unexpected output {}",
            out.store_path
        )));
    };
    let (tx, _) = unpackers.entry(out.store_path.clone()).or_insert_with(|| {
        let (tx, rx) = mpsc::channel::<Vec<u8>>(8);
        let dest = dest.clone();
        // An earlier attempt in this process may have left a partial
        // tree here; the re-delivered NAR replaces it.
        remove_tree(&dest);
        let task =
            tokio::spawn(
                async move { nar::unpack_zstd_chunks(rx, &dest).await.map_err(Into::into) },
            );
        (tx, task)
    });
    if !out.zstd_nar_chunk.is_empty() && tx.send(out.zstd_nar_chunk).await.is_err() {
        // The unpacker only stops early on error; report that error.
        let (_, task) = unpackers.remove(&out.store_path).unwrap();
        let err = task
            .await?
            .err()
            .unwrap_or_else(|| err_msg("unpacker exited before eof"));
        return Err(err_ctx(format!("unpacking output {}", out.store_path))(err));
    }
    if out.eof {
        let (tx, task) = unpackers.remove(&out.store_path).unwrap();
        drop(tx);
        task.await??;
        tracing::debug!(path = out.store_path, "output unpacked");
    }
    Ok(())
}

/// Stop in-flight unpackers; partial trees stay where the outputs land
/// and are removed before the next unpack of the same output, or by a
/// decline.
async fn cleanup_unpackers(unpackers: &mut HashMap<String, Unpacker>) {
    for (_, (tx, task)) in unpackers.drain() {
        drop(tx);
        let _ = task.await;
    }
}

mod relay;

#[cfg(test)]
mod tests;
