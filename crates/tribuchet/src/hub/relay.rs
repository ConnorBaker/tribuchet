//! Per-job protocol with a worker: input staging, output relay and verification.

pub(super) mod daemon;
#[cfg(test)]
mod decline_code;
mod outputs;
#[cfg(test)]
mod report_tests;
mod serve;
#[cfg(test)]
mod shadow_tests;
mod staging;
#[cfg(test)]
mod usage_tests;
pub(super) use daemon::{ANSWER as DAEMON_ANSWER, Evidence as DaemonEvidence};
use outputs::{deliver_outputs, verify_set};
use staging::Staging;
pub(super) use staging::WorkerSession;

#[cfg(test)]
pub(super) fn verify_set_for_test(
    reported: Vec<String>,
    requested: &BTreeMap<String, String>,
) -> Result<(), Box<Error>> {
    let manifests = reported.into_iter().map(|store_path| Manifest {
        store_path,
        ..Default::default()
    });
    verify_set(manifests.collect(), requested)
        .map(drop)
        .map_err(Box::new)
}
#[cfg(test)]
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;
use tonic::Status;

use super::losses::{Dispatch, Run};
use super::metrics::Metrics;
use super::naming::{drv_name, named_output};
use super::producer;
use super::record::Of;
use super::state::{HubState, Job, Replay};
use super::{WORKER_SILENCE_TIMEOUT, cancel};
use crate::errors::{Error, Result, err_msg};
use crate::proto::DECLINE_EXIT_CODE;
#[cfg(test)]
use crate::proto::Manifest;
use crate::proto::{
    BuildAssignment, BuildRequest, BuildResult, BuildUsage, HubMessage, ResultAck, attach_event,
    hub_message, worker_message,
};

/// How long a run a worker holds may go unwanted before the hub cancels
/// it as a stray (strays.rs).
pub(super) const CANCEL_GRACE: Duration = Duration::from_secs(10);

/// Send `msg` on a stream of the worker's session: bounded, as the
/// worker's silence is (WORKER_SILENCE_TIMEOUT).
pub(super) async fn send(
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    msg: hub_message::Msg,
) -> Result<()> {
    let sent = out_tx.send(Ok(HubMessage { msg: Some(msg) }));
    match tokio::time::timeout(WORKER_SILENCE_TIMEOUT, sent).await {
        Ok(sent) => sent.map_err(|_| err_msg("worker connection lost")),
        Err(_) => Err(Error::Silent),
    }
}

/// Drive one dispatched build to its verdict on the worker the hub knows
/// as `worker`, in session `session`. A failed build is not an `Err`; a
/// delivered one gives what its worker measured of it. `dispatch` gets
/// what the worker said of the build's run, which settles a loss of the
/// session (hub/losses.rs).
#[allow(clippy::too_many_lines)]
pub(super) async fn run_job(
    state: &HubState,
    job: &Job,
    (out_tx, worker, session): (&mpsc::Sender<Result<HubMessage, Status>>, &str, u64),
    mut in_rx: Inbox,
    sess: Arc<WorkerSession>,
    mut quiet: bool,
    dispatch: &mut Dispatch,
) -> Result<Option<BuildUsage>> {
    let req = &job.req;
    let mut staging = Staging::new(state, job, &sess).with_tmp_dir();
    let inputs = staging.assignment_inputs().await?;
    let run = state.runs.next();
    state.shadow.assigned(&run, &job.key, worker);
    let token = producer::token(job);
    send_assignment(
        out_tx,
        &mut in_rx,
        hub_message::Msg::Assignment(BuildAssignment {
            build_id: job.id.clone(),
            worker_name: sess.worker.clone(),
            system: req.system.clone(),
            builder: req.builder.clone(),
            args: req.args.clone(),
            env: req.env.clone(),
            outputs: req.outputs.clone(),
            tmp_dir_in_sandbox: req.tmp_dir_in_sandbox.clone(),
            store_dir: req.store_dir.clone(),
            fixed_output: req.fixed_output,
            dedupe_key: job.key.clone(),
            inputs,
            required_features: job.features.clone(),
            local_networking: req.local_networking,
            timeout_secs: req.timeout_secs,
            max_silent_secs: req.max_silent_secs,
            run: Some(run),
            handoff_token: token.clone(),
        }),
    )
    .await
    .map_err(|e| *e)?;
    dispatch.sent = true;

    let mut cancel_sent = false;
    // Cancelled when the clientless decider gives the build up.
    let given_up = state.given_up(&job.id);
    // The worker's heartbeats when it said it holds the build already.
    let mut resumed_after = None;
    // An interval, not a per-iteration sleep: a build that logs
    // continuously must not starve the check for a later dispatch.
    let mut abandon_check = tokio::time::interval(Duration::from_secs(2));
    abandon_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let m = tokio::select! {
            r = staging.progress(&sess.bulk.0), if staging.busy() => {
                r?;
                continue;
            }
            () = given_up.cancelled(), if !cancel_sent => {
                tracing::info!(id = job.id, "no attach client left; cancelling build");
                state.shadow.abort("clientless give-up", Some(&run));
                job.unlist();
                cancel(out_tx, job).await.map_err(|gone| *gone)?;
                cancel_sent = true;
                continue;
            }
            _ = abandon_check.tick() => {
                if !cancel_sent {
                    staging.report_if_due();
                }
                if resumed_after.is_some_and(|n| state.unlisted(session, &job.key, n)) {
                    tracing::warn!(id = job.id, "the worker no longer lists the build it resumed");
                    state.shadow.gone("unlisted", Some(&run));
                    return Err(Error::Unlisted);
                }
                // Its worker delivers to the dispatch that took its key
                // over: nothing more comes for this one.
                if cancel_sent && state.superseded(&job.id) {
                    tracing::info!(id = job.id, "taken over by a later dispatch of its key");
                    return Ok(None);
                }
                continue;
            }
            m = recv(&mut in_rx) => m?,
        };
        match m {
            // The worker already holds this build (it survived a hub
            // restart). Its result arrives like any other. It ran under
            // a load this dispatch did not see, and may go on whatever
            // happens to this session.
            worker_message::Msg::Resumed(r) => {
                state.shadow.resumed(Some(&run), r.run.as_ref(), &job.key);
                let run = if r.finished {
                    Run::Finished
                } else {
                    Run::Started
                };
                (dispatch.reached, dispatch.resumed) = (dispatch.reached.max(run), true);
                resumed_after = Some(state.heartbeats(session));
                let held = r.run.as_ref().map(ToString::to_string);
                tracing::info!(id = job.id, held, "worker resumed an in-flight build");
                quiet = false;
                staging.summarize(r.run.as_ref());
                producer::relay_ready(job, &token, false).await;
            }
            worker_message::Msg::Started(s) => {
                dispatch.reached = dispatch.reached.max(Run::Started);
                staging.summarize(s.run.as_ref());
                state.shadow.started(s.run.as_ref());
                producer::relay_ready(job, &token, true).await;
            }
            worker_message::Msg::ResultGone(g) => {
                state.shadow.gone("result gone", g.run.as_ref());
                return Err(Error::ResultGone);
            }
            worker_message::Msg::Log(l) => {
                job.replay.publish(attach_event::Event::Log(l.data)).await;
            }
            worker_message::Msg::Need(n) => {
                if job.replay.relayed() {
                    return Err(Error::Relayed);
                }
                if !dispatch.staged {
                    state.shadow.need(Some(&run));
                }
                dispatch.staged = true;
                staging.handle_need(n, &sess.bulk.0).await?;
            }
            worker_message::Msg::Result(res) => {
                if let Some(u) = &res.usage {
                    state.metrics.observe_usage(&job.req.system, u);
                    log_usage(job, &sess.worker, res.exit_code, u);
                }
                if let Some(u) = &res.usage {
                    let (of, on) = (&Of::new(job), (sess.worker.as_str(), quiet));
                    state
                        .record
                        .result(&state.used, req, res.exit_code, u, of, on);
                }
                if res.handoff_expired {
                    dispatch.expired = true;
                    state.shadow.abort("handoff expired", res.run.as_ref());
                    ack_result(out_tx, job).await;
                    return Err(Error::HandoffExpired);
                }
                if !state.outcome_in(&job.id) {
                    // Given up before its result came: no longer ours. No
                    // client is owed a verdict and none is acknowledged;
                    // its worker is told to cancel, and keeps a finished
                    // result only for a later dispatch, a while.
                    tracing::info!(id = job.id, "no attach client left; giving the build up");
                    state.shadow.abort("clientless give-up", Some(&run));
                    if !cancel_sent {
                        let _ = cancel(out_tx, job).await;
                    }
                    return Ok(None);
                }
                let waiting = usize::from(job.replay.has_subscribers().await);
                state
                    .shadow
                    .result(job, res.run.as_ref(), res.exit_code, waiting);
                if res.exit_code != 0 {
                    state.lost.clear(&job.key); // An outcome lifts the mark.
                    publish_worker_failure(state, out_tx, job, &res).await?;
                    return Ok(None);
                }
                // The run succeeded: a loss from here on is its delivery's.
                dispatch.reached = Run::Finished;
                let outputs = verify_set(res.outputs, &producer::outputs(job))?;
                deliver_outputs(state, job, out_tx, &mut in_rx, outputs).await?;
                let waiting = usize::from(job.replay.has_subscribers().await);
                state.shadow.fetched(job, res.run.as_ref(), waiting);
                state.lost.clear(&job.key);
                finish_relay(state, out_tx, &job.replay, job).await;
                return Ok(res.usage);
            }
            other => {
                return Err(err_msg(format!(
                    "unexpected worker message: {}",
                    msg_name(&other)
                )));
            }
        }
    }
}

/// Log/error-safe name of a worker message variant. The messages embed
/// peer-controlled bytes (NAR chunks, log data); Debug-formatting them
/// into error strings would balloon logs and replay buffers.
pub(super) fn msg_name(msg: &worker_message::Msg) -> &'static str {
    match msg {
        worker_message::Msg::Register(_) => "Register",
        worker_message::Msg::Heartbeat(_) => "Heartbeat",
        worker_message::Msg::Log(_) => "Log",
        worker_message::Msg::Need(_) => "Need",
        worker_message::Msg::Result(_) => "Result",
        worker_message::Msg::Chunk(_) => "ChunkFrame",
        worker_message::Msg::RequestJob(_) => "RequestJob",
        worker_message::Msg::Resumed(_) => "Resumed",
        worker_message::Msg::Started(_) => "Started",
        worker_message::Msg::ResultGone(_) => "ResultGone",
    }
}

/// One build's messages from its worker (Router::route): its output
/// chunks apart, so that none of its control waits behind them.
pub(in crate::hub) struct Inbox {
    pub(in crate::hub) ctl: mpsc::UnboundedReceiver<worker_message::Msg>,
    pub(in crate::hub) bulk: mpsc::Receiver<worker_message::Msg>,
}

/// The build's next message, control first; an error once the worker
/// disconnects or goes silent.
pub(super) async fn recv(in_rx: &mut Inbox) -> Result<worker_message::Msg> {
    tokio::select! {
        biased;
        Some(m) = in_rx.ctl.recv() => Ok(m),
        Some(m) = in_rx.bulk.recv() => Ok(m),
        else => Err(err_msg("worker disconnected or went silent")),
    }
}

/// Send a build its assignment. The worker may never make room for
/// it. Until it has the assignment it sends nothing for the build, so
/// `in_rx` only closes: the session is over, and the wait ends with
/// that error. Room comes first, whatever `in_rx` holds.
async fn send_assignment(
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    in_rx: &mut Inbox,
    assignment: hub_message::Msg,
) -> Result<(), Box<Error>> {
    tokio::select! {
        biased;
        r = send(out_tx, assignment) => r.map_err(Box::new),
        Err(e) = recv(in_rx) => Err(Box::new(e)),
    }
}

async fn finish_relay(
    state: &HubState,
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    replay: &Replay,
    job: &Job,
) {
    Metrics::inc(&state.metrics.succeeded);
    replay.publish(attach_event::Event::ExitCode(0)).await;
    ack_result(out_tx, job).await;
}

/// Report a worker-side build failure to attached clients: forward
/// the error text and exit code (the decline code as 1, after a note),
/// count the failure, and ack so the worker can drop the build.
async fn publish_worker_failure(
    state: &HubState,
    out_tx: &mpsc::Sender<Result<HubMessage, Status>>,
    job: &Job,
    res: &BuildResult,
) -> Result<()> {
    // Unix exposes only the low 8 bits to the parent; a nonzero
    // multiple of 256 would look like success.
    if !(1..=255).contains(&res.exit_code) {
        return Err(err_msg(format!(
            "worker sent invalid exit code {}",
            res.exit_code
        )));
    }
    if !res.error.is_empty() {
        job.replay
            .publish(attach_event::Event::Log(
                format!("tribuchet worker error: {}\n", res.error).into_bytes(),
            ))
            .await;
    }
    Metrics::inc(&state.metrics.failed);
    // In this stream the decline code says that the hub declined the
    // build. Passed on from a builder, the client's Nix would take the
    // failed build for a declined one and build it itself if it can.
    let mut exit_code = res.exit_code;
    if exit_code == DECLINE_EXIT_CODE {
        let note = format!("tribuchet: builder exit code {exit_code} is passed on as 1\n");
        job.replay
            .publish(attach_event::Event::Log(note.into_bytes()))
            .await;
        exit_code = 1;
    }
    job.replay
        .publish(attach_event::Event::ExitCode(exit_code))
        .await;
    ack_result(out_tx, job).await;
    Ok(())
}

/// The scratch path of the output a build is known by: `out`, else the
/// first by name. Neither `id` nor `key` joins a usage line to a
/// derivation; this path does.
fn out_path(req: &BuildRequest) -> &str {
    named_output(req).map_or("", |(_, path)| path.as_str())
}

fn log_usage(job: &Job, worker: &str, exit_code: i32, u: &BuildUsage) {
    tracing::info!(
        id = job.id,
        key = job.key,
        system = job.req.system,
        drv = drv_name(&job.req).unwrap_or_default(),
        out_path = out_path(&job.req),
        worker,
        exit_code,
        wall_ms = u.wall_ms,
        cpu_usec = u.cpu_usec,
        peak_memory_bytes = u.peak_memory_bytes,
        oom_killed = u.oom_killed,
        frozen_ms = u.frozen_ms,
        "build usage"
    );
}

/// Tell the worker its result (and all output NARs) arrived intact,
/// so it can stop keeping the build for redelivery. Best effort: a
/// lost ack only means the worker holds the build dir until its TTL.
async fn ack_result(out_tx: &mpsc::Sender<Result<HubMessage, Status>>, job: &Job) {
    let _ = send(
        out_tx,
        hub_message::Msg::ResultAck(ResultAck {
            build_id: job.id.clone(),
            dedupe_key: job.key.clone(),
        }),
    )
    .await;
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Mutex;
    use std::time::Instant;

    use tracing::subscriber::DefaultGuard;

    use super::*;
    use crate::hub::link::one_stream;
    use crate::hub::worker_loop;
    use crate::proto::{Register, WorkerMessage};

    /// What a subscriber wrote.
    #[derive(Clone, Default)]
    struct Written(Arc<Mutex<Vec<u8>>>);

    impl Written {
        fn text(&self) -> String {
            String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
        }
    }

    impl io::Write for Written {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A build with these outputs.
    fn job(outputs: &[(&str, &str)]) -> Job {
        Job {
            id: "j".into(),
            key: "k".into(),
            req: BuildRequest {
                outputs: outputs
                    .iter()
                    .map(|(o, p)| ((*o).to_owned(), (*p).to_owned()))
                    .collect(),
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
            sources: None,
        }
    }

    /// What this thread logs while the guard lives.
    fn capture() -> (Written, DefaultGuard) {
        let written = Written::default();
        let sink = written.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || sink.clone())
            .finish();
        (written, tracing::subscriber::set_default(subscriber))
    }

    /// The usage line of a build with these outputs.
    fn usage_line(outputs: &[(&str, &str)]) -> String {
        let (written, _guard) = capture();
        log_usage(&job(outputs), "", 0, &BuildUsage::default());
        written.text()
    }

    /// The name is the session's, as in the `dispatching build` line. The
    /// worker holds the build's key, so the hub assigns it unasked.
    #[tokio::test]
    async fn the_usage_line_names_the_worker_that_ran_the_build() {
        let (written, _guard) = capture();
        let state = Arc::new(HubState::for_test(Duration::ZERO));
        let job = job(&[]);
        let mut client = job.replay.subscribe().await;
        let register = Register {
            worker_name: "w1".into(),
            resumable_keys: vec![job.key.clone()],
            ..Default::default()
        };
        state.queue.lock().await.push_back(job);
        let (out_tx, mut from_hub) = mpsc::channel(64);
        let (to_hub, in_rx) = mpsc::channel(64);
        let (ctl, bulk) = ((out_tx.clone(), in_rx), one_stream(out_tx));
        tokio::spawn(worker_loop(state, register, ctl, bulk));
        let assigned = from_hub.recv().await.expect("the session ended");
        let Some(hub_message::Msg::Assignment(a)) = assigned.unwrap().msg else {
            panic!("the hub's first message is not the assignment");
        };
        let result = BuildResult {
            build_id: a.build_id,
            exit_code: 1,
            usage: Some(BuildUsage::default()),
            ..Default::default()
        };
        let msg = Some(worker_message::Msg::Result(result));
        to_hub.send(WorkerMessage { msg }).await.unwrap();
        // The hub closes the client's stream when the build has ended.
        while client.recv().await.is_some() {}
        let log = written.text();
        let usage = log.lines().find(|l| l.contains("build usage"));
        assert!(
            usage.is_some_and(|l| l.contains(r#"worker="w1" "#)),
            "{log}"
        );
    }

    #[test]
    fn the_usage_line_names_the_output_path() {
        let line = usage_line(&[("dev", "/nix/store/h-x-dev"), ("out", "/nix/store/h-x")]);
        assert!(line.contains(r#"out_path="/nix/store/h-x" "#), "{line}");
        let line = usage_line(&[("lib", "/nix/store/h-x-lib"), ("dev", "/nix/store/h-x-dev")]);
        assert!(line.contains(r#"out_path="/nix/store/h-x-dev" "#), "{line}");
        let line = usage_line(&[]);
        assert!(line.contains(r#"out_path="" "#), "{line}");
    }

    #[test]
    fn the_usage_line_names_the_derivation() {
        let out = "/nix/store/00000000000000000000000000000000-hello-2.12";
        let dev = "/nix/store/00000000000000000000000000000000-hello-2.12-dev";
        let line = usage_line(&[("dev", dev), ("out", out)]);
        assert!(line.contains(r#"drv="hello-2.12" "#), "{line}");
        let line = usage_line(&[("dev", dev)]);
        assert!(line.contains(r#"drv="hello-2.12" "#), "{line}");
        let line = usage_line(&[]);
        assert!(line.contains(r#"drv="" "#), "{line}");
    }
}
