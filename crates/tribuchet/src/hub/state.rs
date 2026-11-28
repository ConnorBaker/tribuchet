//! In-memory hub state: replay buffers, the job queue, worker capabilities.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::fs;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic;
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, Notify, mpsc, watch};
use tonic::Status;

use super::chunkcache::ChunkCache;
use super::known::Known;
use super::losses::{self, Loss};
use super::lost::Lost;
use super::metrics::Metrics;
use super::placement::objective::enqueue;
use super::placement::{Expected, Placement, Read, Teaching};
use super::relay::{DAEMON_ANSWER, DaemonEvidence};
use super::runs::Runs;
use super::shadow::Shadow;
use crate::config::NixConfig;
use crate::fsutil::write_atomic;

use crate::proto::{AttachEvent, BuildRequest, attach_event};

#[path = "state/clientless.rs"]
mod clientless;
#[path = "state/farm.rs"]
mod farm;
#[path = "state/hold.rs"]
mod hold;
#[path = "state/inflight.rs"]
mod inflight;
#[path = "state/replay.rs"]
mod replay;
#[path = "state/take.rs"]
mod take;

pub(super) use clientless::Dispatched;
#[cfg(test)]
pub(super) use clientless::FLOOR;
pub(super) use inflight::{Inflight, Listing};
pub(super) use replay::{KeptOutputs, Replay, Wait};
pub(super) use take::Holding;

type EventTx = mpsc::Sender<Result<AttachEvent, Status>>;

/// Cap on the replay buffer of one build. Without it a worker that
/// streams chunks forever grows root-hub memory without bound.
const MAX_REPLAY_BYTES: usize = 256 * 1024 * 1024;

/// Events read from the replay for an attach client that it has not
/// taken yet; its reader waits there, not the build (replay.rs).
const SUB_CHANNEL_SLACK: usize = 1024;

pub(super) struct Job {
    pub(super) id: String,
    pub(super) key: String,
    pub(super) req: BuildRequest,
    /// The client's zstd-packed build tmp dir, buffered so redispatch can
    /// resend it without another round-trip to the client.
    pub(super) tmp_dir_pack: Arc<Vec<u8>>,
    /// requiredSystemFeatures, NETWORK for a build with network and ROOT
    /// for one with a landing; only workers advertising them get the job.
    pub(super) features: Vec<String>,
    pub(super) replay: Arc<Replay>,
    /// Dedupe registration, dropped on cancel, when given up, or with
    /// the job.
    pub(super) listing: Arc<StdMutex<Option<Listing>>>,
    /// Genuine losses (hub/losses.rs): capped so a crash-looping
    /// build cannot bounce forever.
    pub(super) attempts: u32,
    /// Losses in transport (hub/losses.rs): capped so a build the farm
    /// cannot move goes back to its clients.
    pub(super) transport_losses: u32,
    /// When the job last entered the queue: its wait, in the queue's
    /// order (placement/objective.rs) and the queue-wait histogram.
    pub(super) queued_at: Instant,
    /// The loss of the build with its worker's session, which the next
    /// dispatch settles (hub/losses.rs), with how far its run got. Until
    /// the loss's grace ends, or the worker is back, the build is kept
    /// for that worker (Loss::awaited).
    pub(super) loss: Option<Loss>,
    /// When it was first passed over for another worker (placement::
    /// Rooms): none since it last entered the queue.
    pub(super) deferred: Option<Instant>,
    /// What it is expected to use, from the history as it was submitted
    /// (take_job's scan reads it under the queue lock, not placement's).
    pub(super) expected: Expected,
    /// What `expected` was read from (History::read): while none of it has
    /// learned a run since, a scan reads `expected` instead of asking the
    /// history again. None: never read.
    pub(super) expected_at: Option<Read>,
    /// The digest of the content-addressed inputs it consumes, as the
    /// hub's daemon said when it was submitted (sources.rs): history keys
    /// its runs by them.
    pub(super) sources: Option<String>,
    /// Its latest dispatch, as its run's speed reads it (placement::dispatch).
    pub(super) placed: Teaching,
}

impl Job {
    /// Stop deduping new submissions onto this job.
    pub(super) fn unlist(&self) {
        drop(self.listing.lock().unwrap().take());
    }

    /// Tell its clients to drop any half-streamed output NARs: the next
    /// attempt, or their own build, writes them from the start.
    pub(super) async fn restart_outputs(&self) {
        for path in self.req.outputs.values() {
            let restart = attach_event::Event::OutputRestart(path.clone());
            self.replay.publish(restart).await;
        }
        self.replay.unpin_outputs().await;
    }

    /// Whether no fresh take may have it: a worker's key holds it, or its
    /// loss keeps it for a worker still awaited.
    fn kept(&self, workers: &HashMap<u64, WorkerCaps>, holding: &HashMap<u64, Holding>) -> bool {
        holding.values().any(|h| h.holds(&self.key))
            || (self.loss.as_ref()).is_some_and(|r| r.awaited(workers, holding))
    }
}

pub(super) enum Servability {
    Now,
    ExpectedBy(Instant),
    Never,
}

const DAEMON_SOCKET: &str = "/nix/var/nix/daemon-socket/socket";

pub(super) struct HubState {
    pub(super) queue: Mutex<VecDeque<Job>>,
    pub(super) inflight: Arc<StdMutex<Inflight>>,
    pub(super) notify: Notify,
    /// Pooled connections to the local nix-daemon (path metadata
    /// queries); jobs are frequent enough that per-job handshakes
    /// would add up.
    pub(super) daemon_pool: harmonia_store_remote::ConnectionPool,
    /// What the hub reads of the daemon to tell whether waiting clears
    /// what it does (its journal).
    pub(super) daemon_evidence: DaemonEvidence,
    /// Build id -> its dispatch, while supervised (clientless.rs).
    pub(super) dispatched: StdMutex<HashMap<String, Dispatched>>,
    /// The clientless decider runs, from the first dispatch on.
    deciding: atomic::AtomicBool,
    /// Connected workers' capabilities, keyed by a per-connection id;
    /// submissions no worker can serve fail fast instead of queueing
    /// forever.
    pub(super) worker_caps: StdMutex<HashMap<u64, WorkerCaps>>,
    pub(super) next_worker_id: atomic::AtomicU64,
    /// How long a build waits for a platform expected back (hub
    /// restart, worker reconnect). Never-seen platforms decline at once.
    pub(super) worker_grace: Duration,
    /// Hub start time and the capabilities of workers whose session
    /// ended: together they tell `expected_deadline` which platforms are
    /// still worth waiting for after a restart or a worker drop.
    pub(super) started_at: Instant,
    pub(super) departed: StdMutex<Vec<(WorkerCaps, Instant)>>,
    /// worker id -> the builds it holds from before (Holding).
    pub(super) holding: StdMutex<HashMap<u64, Holding>>,
    /// Worker name -> build id -> key, of the builds dispatched to it,
    /// until no build wants the key and the worker lists it no more (strays).
    ran: StdMutex<HashMap<String, HashMap<String, String>>>,
    /// Woken when worker capabilities change so waiting submissions
    /// re-check servability without polling.
    pub(super) caps_changed: Notify,
    /// Build lifecycle counters scraped by the metrics endpoint.
    pub(super) metrics: Metrics,
    /// When set, the known workers' systems and the connected workers'
    /// capacity are mirrored to this nix.conf fragment, through its one writer.
    pub(super) nix_config: Option<(NixConfig, watch::Sender<String>)>,
    /// When set, the known workers are mirrored to a farm file
    /// (render_farm) at this oversubscribe percent, through its one writer.
    pub(super) farm: Option<(u32, watch::Sender<String>)>,
    pub(super) chunks: Arc<ChunkCache>,
    /// Each worker session's admission (placement.rs).
    pub(super) placement: StdMutex<Placement>,
    /// Numbers each dispatch's run.
    pub(super) runs: Runs,
    /// The semantic core beside the hub, logging where they differ.
    pub(super) shadow: Arc<Shadow>,
    /// Every worker that registered, across restarts (L11).
    pub(super) known: Known,
    /// Keys whose run ended with no known cause, across restarts (D4, L10).
    pub(super) lost: Lost,
    /// `for_test`'s directory, removed with the state.
    #[cfg(test)]
    scratch: Option<tempfile::TempDir>,
}

#[derive(Clone)]
pub(super) struct WorkerCaps {
    /// Registered worker name, listed on the metrics port's /workers page.
    pub(super) name: String,
    pub(super) connected_at: Instant,
    /// system -> features the worker honors for it
    pub(super) systems: HashMap<String, HashSet<String>>,
    /// Advisory concurrent-build capacity, summed to size the
    /// generated nix.conf max-jobs: as its last heartbeat said, a slot
    /// per build agent it reaches, at most its max-jobs (Heartbeat); 0
    /// when it reaches none, so it declares no capacity and is placed no
    /// new build.
    pub(super) max_jobs: u32,
}

/// nix.conf fragment: external-builders over `systems`, the known workers'
/// (L11), and max-jobs at the connected workers' oversubscribed, capped
/// aggregate capacity. max-jobs is omitted with no workers, leaving the
/// base nix.conf default to govern local fallback builds.
fn render_nix_config(
    systems: &BTreeSet<&str>,
    caps: &HashMap<u64, WorkerCaps>,
    cfg: &NixConfig,
) -> String {
    // System names are peer-supplied; Rust Debug is not valid JSON.
    let builders = serde_json::json!([{
        "systems": systems,
        "program": cfg.attach_program.to_string_lossy(),
        "args": [],
    }]);
    let mut out = format!("external-builders = {builders}\n");
    let capacity: u64 = caps.values().map(|c| u64::from(c.max_jobs)).sum();
    if capacity > 0 {
        let scaled = capacity * u64::from(cfg.oversubscribe_percent) / 100;
        let jobs = scaled.clamp(1, u64::from(cfg.max_jobs_cap));
        let _ = writeln!(out, "max-jobs = {jobs}");
    }
    out
}

impl WorkerCaps {
    /// Never a build no worker serves (unserved).
    pub(super) fn serves(&self, system: &str, features: &[String]) -> bool {
        self.systems
            .get(system)
            .is_some_and(|have| !unserved(features) && features.iter().all(|f| have.contains(f)))
    }
}

/// Whether `features` require recursive-nix, which no worker supports
/// though an older one may advertise it: no worker serves such a build.
pub(super) fn unserved(features: &[String]) -> bool {
    features.iter().any(|f| f == "recursive-nix")
}

impl HubState {
    /// Worker session `session`'s slots, one per build agent it reaches
    /// (WorkerCaps::max_jobs), and those free, as it last declared them
    /// (Admission::idle): it can say no more of one build's wait. None once
    /// it is gone.
    pub(in crate::hub) fn agent_room(&self, session: u64) -> Option<(usize, usize)> {
        let slots = self.worker_caps.lock().unwrap().get(&session)?.max_jobs;
        let placement = self.placement.lock().unwrap();
        let free = placement
            .sessions
            .get(&session)?
            .admission
            .lock()
            .unwrap()
            .idle();
        let size = |n: u32| usize::try_from(n).unwrap_or(usize::MAX);
        Some((size(slots), size(free)))
    }

    pub(super) fn new(
        worker_grace: Duration,
        nix_config: Option<NixConfig>,
        chunks: Arc<ChunkCache>,
    ) -> Self {
        Self {
            queue: Mutex::default(),
            inflight: Arc::default(),
            notify: Notify::default(),
            daemon_pool: harmonia_store_remote::ConnectionPool::new(
                DAEMON_SOCKET,
                // A loaded nix-daemon can exceed the 10s default.
                harmonia_store_remote::PoolConfig {
                    connection_timeout: DAEMON_ANSWER,
                    ..Default::default()
                },
            ),
            daemon_evidence: DaemonEvidence::default(),
            dispatched: StdMutex::default(),
            deciding: atomic::AtomicBool::default(),
            worker_caps: StdMutex::default(),
            next_worker_id: atomic::AtomicU64::default(),
            worker_grace,
            started_at: tokio::time::Instant::now().into_std(),
            departed: StdMutex::default(),
            holding: StdMutex::default(),
            ran: StdMutex::default(),
            caps_changed: Notify::default(),
            metrics: Metrics::default(),
            nix_config: nix_config.map(Self::nix_config_writer),
            farm: None,
            chunks,
            placement: StdMutex::default(),
            runs: Runs::default(),
            shadow: Arc::default(),
            known: Known::default(),
            lost: Lost::default(),
            #[cfg(test)]
            scratch: None,
        }
    }

    /// Mirror the known workers' systems and the connected workers'
    /// capacity to the nix.conf fragment, and the known workers to the farm
    /// (regen_farm). Called as the hub starts, and after a register,
    /// deregister, decommission or capacity change.
    pub(super) fn regen_nix_config(&self) {
        self.regen_farm();
        let Some((cfg, tx)) = &self.nix_config else {
            return;
        };
        // Render and send under both locks, in a registration's order:
        // the last sent is the newest.
        self.known.with_systems(|systems| {
            let caps = self.worker_caps.lock().unwrap();
            tx.send_replace(render_nix_config(systems, &caps, cfg));
        });
    }

    /// The fragment's one writer: each time it wakes it writes the newest
    /// rendering (the watch keeps no other), off the runtime.
    pub(super) fn nix_config_writer(cfg: NixConfig) -> (NixConfig, watch::Sender<String>) {
        let (tx, mut rx) = watch::channel(String::new());
        let writer = cfg.clone();
        tokio::spawn(async move {
            while rx.changed().await.is_ok() {
                let (cfg, content) = (writer.clone(), rx.borrow_and_update().clone());
                let write = move || Self::write_nix_config(&cfg, &content);
                drop(tokio::task::spawn_blocking(write).await);
            }
        });
        (cfg, tx)
    }

    fn write_nix_config(cfg: &NixConfig, content: &str) {
        // Skip the write, and the daemon restart the watching path unit
        // would trigger, when nothing changed (e.g. a worker reconnects
        // with the same capabilities).
        if fs::read_to_string(&cfg.path).is_ok_and(|cur| cur == content) {
            return;
        }
        if let Err(e) = write_atomic(&cfg.path, content) {
            tracing::warn!(
                error = %e,
                path = %cfg.path.display(),
                "failed to write nix.conf fragment"
            );
        }
    }
}

impl HubState {
    /// Remember a departed worker's capabilities so a build for the
    /// platform it served waits for it to reconnect rather than
    /// declining at once.
    pub(super) fn record_departed(&self, caps: WorkerCaps) {
        let now = tokio::time::Instant::now().into_std();
        let mut departed = self.departed.lock().unwrap();
        // Prune here: expected_deadline() only runs for unservable
        // submissions, so a healthy fleet would otherwise accumulate
        // an entry per worker reconnect indefinitely.
        departed.retain(|(_, at)| now < *at + self.worker_grace);
        departed.push((caps, now));
    }

    /// Whether a platform can be built now, once an expected worker is
    /// back, or never.
    pub(super) fn servability(&self, system: &str, features: &[String]) -> Servability {
        if self
            .worker_caps
            .lock()
            .unwrap()
            .values()
            .any(|c| c.serves(system, features))
        {
            return Servability::Now;
        }
        self.expected_deadline(system, features)
            .map_or(Servability::Never, Servability::ExpectedBy)
    }

    fn expected_deadline(&self, system: &str, features: &[String]) -> Option<Instant> {
        let now = tokio::time::Instant::now().into_std();
        // During the startup window no worker has re-registered yet, so
        // every platform is awaited; afterwards only one a worker served
        // until it dropped within the reconnect window (reload/crash).
        let startup = self.started_at + self.worker_grace;
        if now < startup {
            return Some(startup);
        }
        let mut departed = self.departed.lock().unwrap();
        departed.retain(|(_, at)| now < *at + self.worker_grace);
        departed
            .iter()
            .filter(|(c, _)| c.serves(system, features))
            .map(|(_, at)| *at + self.worker_grace)
            .max()
    }

    /// Put a job back in the queue after its worker session died,
    /// telling attach clients to drop any half-streamed output NARs
    /// (the next attempt re-streams them from the start), and leaving
    /// their chunks to the cache while it waits, held or not.
    /// A producer's run is current no more, unless it reached its client
    /// (DD8).
    pub(super) async fn requeue(self: &Arc<Self>, mut job: Job) {
        job.replay.run_lost();
        (job.queued_at, job.deferred) = (Instant::now(), None);
        job.restart_outputs().await;
        enqueue(&mut *self.queue.lock().await, job);
        self.notify.notify_waiters();
        self.hold_unservable().await;
    }

    /// A build ends with no worker's result (dropped, declined, refused):
    /// no session holds it, so a hold its take began on its key ends.
    pub(super) async fn finish(&self, job: &Job) {
        {
            let mut p = self.placement.lock().unwrap();
            let sessions: Vec<u64> = p.sessions.keys().copied().collect();
            sessions.into_iter().for_each(|s| p.settled(s, &job.id));
        }
        job.unlist();
        job.replay.finish().await;
    }
}

#[cfg(test)]
#[path = "state/tests.rs"]
mod queue_tests;

#[cfg(test)]
mod scratch_tests;

#[cfg(test)]
mod tests {
    use super::queue_tests::queued;
    use super::*;

    #[tokio::test]
    async fn queued_job_survives_worker_restart_within_grace() {
        let mut state = Arc::new(HubState::for_test(Duration::from_secs(30)));
        Arc::get_mut(&mut state).unwrap().started_at =
            Instant::now().checked_sub(Duration::from_mins(1)).unwrap();
        let replay = Arc::new(Replay::default());
        let _rx = replay.subscribe().await;
        state
            .queue
            .lock()
            .await
            .push_back(queued("x86_64-linux", replay));
        state.record_departed(caps("x86_64-linux", &[]));
        state.hold_unservable().await;
        assert_eq!(state.queue.lock().await.len(), 1);
    }

    fn caps(system: &str, features: &[&str]) -> WorkerCaps {
        WorkerCaps {
            name: "w".into(),
            connected_at: Instant::now(),
            systems: [(
                system.to_owned(),
                features.iter().map(|f| (*f).to_owned()).collect(),
            )]
            .into(),
            max_jobs: 1,
        }
    }

    #[test]
    fn startup_window_awaits_then_unseen_platform_declines() {
        // Within the startup window any platform is awaited (workers
        // have not re-registered yet); once it lapses a never-seen
        // platform with no departed worker declines at once.
        let within = HubState::for_test(Duration::from_secs(30));
        assert!(within.expected_deadline("aarch64-linux", &[]).is_some());
        let lapsed = HubState::for_test(Duration::ZERO);
        assert!(lapsed.expected_deadline("aarch64-linux", &[]).is_none());
    }

    #[test]
    fn departed_worker_keeps_its_platform_expected() {
        // Past the startup window but inside the reconnect window.
        let mut state = HubState::for_test(Duration::from_secs(30));
        state.started_at = Instant::now().checked_sub(Duration::from_mins(1)).unwrap();
        state.record_departed(caps("x86_64-linux", &["kvm"]));
        let kvm = vec!["kvm".to_owned()];
        let kvm_bp = vec!["kvm".to_owned(), "big-parallel".to_owned()];
        // The exact platform it served is still awaited.
        assert!(state.expected_deadline("x86_64-linux", &kvm).is_some());
        // A feature it never offered, or another system, is not.
        assert!(state.expected_deadline("x86_64-linux", &kvm_bp).is_none());
        assert!(state.expected_deadline("aarch64-linux", &[]).is_none());
    }

    #[test]
    fn nix_config_lists_systems_and_capped_oversubscribed_jobs() {
        let cfg = NixConfig {
            path: "/run/x".into(),
            attach_program: "/nix/store/attach".into(),
            oversubscribe_percent: 200,
            max_jobs_cap: 256,
            farm_path: None,
        };
        let mut workers = HashMap::new();
        workers.insert(1, {
            let mut c = caps("x86_64-linux", &[]);
            c.max_jobs = 100;
            c
        });
        workers.insert(2, {
            let mut c = caps("aarch64-linux", &[]);
            c.max_jobs = 50;
            c
        });
        let out = render_nix_config(
            &BTreeSet::from(["aarch64-linux", "x86_64-linux"]),
            &workers,
            &cfg,
        );
        assert!(
            out.contains(r#""systems":["aarch64-linux","x86_64-linux"]"#),
            "{out}"
        );
        assert!(out.contains(r#""program":"/nix/store/attach""#), "{out}");
        // (100 + 50) * 2 = 300, clamped to the cap.
        assert!(out.contains("max-jobs = 256\n"), "{out}");
    }

    #[test]
    fn nix_config_json_escapes_peer_supplied_systems() {
        let cfg = NixConfig {
            path: "/run/x".into(),
            attach_program: r"/nix/store/at\tach".into(),
            oversubscribe_percent: 100,
            max_jobs_cap: 1,
            farm_path: None,
        };
        let mut workers = HashMap::new();
        workers.insert(1, caps("x86_64-linux\u{2028}\"", &[]));
        let out = render_nix_config(&BTreeSet::from(["x86_64-linux\u{2028}\""]), &workers, &cfg);
        let json = out
            .strip_prefix("external-builders = ")
            .and_then(|s| s.lines().next())
            .unwrap();
        // Nix parses this as JSON; must be valid regardless of what a
        // worker registered or how the attach path is spelled.
        let v: serde_json::Value = serde_json::from_str(json).unwrap();
        assert_eq!(v[0]["systems"][0], "x86_64-linux\u{2028}\"");
        assert_eq!(v[0]["program"], r"/nix/store/at\tach");
    }

    #[test]
    fn nix_config_without_workers_omits_max_jobs() {
        let cfg = NixConfig {
            path: "/run/x".into(),
            attach_program: "/nix/store/attach".into(),
            oversubscribe_percent: 200,
            max_jobs_cap: 256,
            farm_path: None,
        };
        let out = render_nix_config(&BTreeSet::new(), &HashMap::new(), &cfg);
        assert!(out.contains(r#""systems":[]"#), "{out}");
        // No worker -> leave max-jobs to the base nix.conf default so a
        // local fallback build is not run at the offload capacity.
        assert!(!out.contains("max-jobs"), "{out}");
    }

    #[test]
    fn worker_caps_feature_matching() {
        let caps = WorkerCaps {
            name: "w1".into(),
            connected_at: Instant::now(),
            systems: [
                ("x86_64-linux".to_owned(), ["kvm".to_owned()].into()),
                ("aarch64-linux".to_owned(), [].into()),
            ]
            .into(),
            max_jobs: 1,
        };
        assert!(caps.serves("x86_64-linux", &[]));
        assert!(caps.serves("x86_64-linux", &["kvm".into()]));
        assert!(!caps.serves("x86_64-linux", &["kvm".into(), "uid-range".into()]));
        assert!(caps.serves("aarch64-linux", &[]));
        // emulated system must not inherit the host's kvm
        assert!(!caps.serves("aarch64-linux", &["kvm".into()]));
        assert!(!caps.serves("i686-linux", &[]));
    }
}
