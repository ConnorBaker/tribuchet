//! In-memory hub state: replay buffers, the job queue, worker capabilities.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex as StdMutex, atomic};
use std::time::{Duration, Instant};

use tokio::sync::{Mutex, Notify, mpsc, watch};
use tonic::Status;

use super::chunkcache::ChunkCache;
use super::known::Known;
use super::losses::Loss;
use super::lost::{Lost, Residence};
use super::metrics::Metrics;
use super::placement::{Rooms, Scan, Used, enqueue};
use super::producer;
use super::record::Record;
use super::relay::{DAEMON_ANSWER, DaemonEvidence};
use super::runs::Runs;
use super::shadow::Shadow;
use super::submit::resumes;
use crate::config::NixConfig;
pub(super) use crate::fsutil::write_atomic;

use super::strays::Run;
use crate::proto::{AttachEvent, BuildRequest, attach_event};

#[path = "state/clientless.rs"]
pub(super) mod clientless;
#[path = "state/demand.rs"]
mod demand;
#[path = "state/inflight.rs"]
mod inflight;
#[path = "state/listed.rs"]
mod listed;
#[path = "state/machines.rs"]
mod machines;
#[path = "state/nixconf.rs"]
mod nixconf;
#[path = "state/replay.rs"]
mod replay;
#[cfg(test)]
#[path = "state/tests.rs"]
mod tests;

use demand::may_take;
pub(super) use inflight::{Inflight, Listing};
pub(super) use replay::{Delivery, Replay, Wait};

type EventTx = mpsc::Sender<Result<AttachEvent, Status>>;

/// Cap on the replay buffer of one build. Without it a worker that
/// streams chunks forever grows root-hub memory without bound.
const MAX_REPLAY_BYTES: usize = 256 * 1024 * 1024;

/// Per-subscriber channel headroom beyond the buffered backlog: how far
/// a subscriber's reader runs ahead of what the client has read. A
/// stalled attach client is left behind once the replay buffer is full.
const SUB_CHANNEL_SLACK: usize = 1024;

pub(super) struct Job {
    pub(super) id: String,
    pub(super) key: String,
    pub(super) req: BuildRequest,
    /// The client's zstd-packed build tmp dir, buffered so redispatch can
    /// resend it without another round-trip to the client.
    pub(super) tmp_dir_pack: Arc<Vec<u8>>,
    /// requiredSystemFeatures, and CLIENT_LIMITS for a client's limit;
    /// only workers advertising them get the job.
    pub(super) features: Vec<String>,
    /// The running time learned to follow it, as it was first queued.
    pub(super) path: Duration,
    /// The digest of the content-addressed inputs it consumes
    /// (sources.rs), where the hub's daemon said as it was queued.
    pub(super) sources: Option<String>,
    pub(super) replay: Arc<Replay>,
    /// Dedupe registration, dropped on cancel or with the job.
    pub(super) listing: StdMutex<Option<Listing>>,
    /// Losses of a started run, losses in transport, each capped so a
    /// crash-looping build cannot bounce forever, and the loss the next
    /// dispatch settles (hub/losses.rs).
    pub(super) attempts: u32,
    pub(super) transport_losses: u32,
    /// When the job last entered the queue: its place, and its wait.
    pub(super) queued_at: Instant,
    /// The loss of the build with its worker's session, when that is
    /// why it was requeued, which the next dispatch settles
    /// (hub/losses.rs). Until the loss's grace ends, or the worker is
    /// back, the build is kept for that worker (Loss::awaited).
    pub(super) loss: Option<Loss>,
    /// When it was first passed over (Scan::takes); none since queued.
    pub(super) deferred: Option<Instant>,
}

impl Job {
    /// Stop deduping new submissions onto this job.
    pub(super) fn unlist(&self) {
        drop(self.listing.lock().unwrap().take());
    }
}

pub(super) enum Servability {
    Now,
    ExpectedBy(Instant),
    Never,
}

pub(super) struct HubState {
    pub(super) queue: Mutex<VecDeque<Job>>,
    pub(super) inflight: Arc<StdMutex<Inflight>>,
    pub(super) notify: Notify,
    /// Pooled connections to the local nix-daemon (path metadata
    /// queries); jobs are frequent enough that per-job handshakes
    /// would add up.
    pub(super) daemon_pool: harmonia_store_remote::ConnectionPool,
    /// What the hub reads of the daemon to tell whether waiting clears
    /// a failure (hub/relay/daemon/evidence.rs).
    pub(super) daemon_evidence: DaemonEvidence,
    /// Connected workers' capabilities, keyed by a per-connection id;
    /// submissions no worker can serve fail fast instead of queueing
    /// forever.
    pub(super) worker_caps: StdMutex<HashMap<u64, WorkerCaps>>,
    /// What each connected session may still take, for the others' scans.
    pub(super) rooms: Rooms,
    /// What finished builds used, by name, and their record.
    pub(super) used: Used,
    pub(super) record: Record,
    pub(super) next_worker_id: atomic::AtomicU64,
    /// worker id -> its declared build timeout; None: it sets no limit
    pub(super) build_timeouts: StdMutex<HashMap<u64, Option<Duration>>>,
    /// How long a build waits for a platform expected back (hub
    /// restart, worker reconnect). Never-seen platforms decline at once.
    pub(super) worker_grace: Duration,
    /// Hub start time and the capabilities of workers whose session
    /// ended: together they tell `expected_deadline` which platforms are
    /// still worth waiting for after a restart or a worker drop. Both on
    /// tokio's clock, the machine's unless a test pauses it.
    pub(super) started_at: Instant,
    pub(super) departed: StdMutex<Vec<(WorkerCaps, Instant)>>,
    /// Every worker that registered, kept across hub restarts.
    pub(super) known: Known,
    /// worker id -> dedupe keys it can resume
    pub(super) held: StdMutex<HashMap<u64, HashSet<String>>>,
    /// worker name -> dedupe key -> the build last dispatched to that
    /// worker under the key (strays)
    pub(super) ran: StdMutex<HashMap<String, HashMap<String, Run>>>,
    /// worker id -> its CPU arbiter's leader and the builds it holds
    /// frozen, by key, as its last heartbeat said
    pub(super) frozen_by: StdMutex<HashMap<u64, (String, Vec<String>)>>,
    /// worker id -> heartbeats it sent, and the keys the last one listed
    pub(super) listed: StdMutex<HashMap<u64, (u64, HashSet<String>)>>,
    /// Woken when worker capabilities change so waiting submissions
    /// re-check servability without polling.
    pub(super) caps_changed: Notify,
    /// Build lifecycle counters scraped by the metrics endpoint.
    pub(super) metrics: Metrics,
    /// When set, the known workers' systems and the connected workers'
    /// capacity are mirrored to this nix.conf fragment, through its one writer.
    pub(super) nix_config: Option<(NixConfig, watch::Sender<String>)>,
    /// When set, the known workers are mirrored to a farm file
    /// (machines::render) at this oversubscribe percent, through its one writer.
    pub(super) farm: Option<(u32, watch::Sender<String>)>,
    pub(super) chunks: Arc<ChunkCache>,
    pub(super) clientless: clientless::Clientless,
    /// `for_test`'s directory, removed with the state.
    #[cfg(test)]
    scratch: Option<tempfile::TempDir>,
    /// Keys whose run ended with no known cause, until an outcome.
    pub(super) lost: Lost,
    /// What each session holds, for a lost key's run alone.
    pub(super) residence: StdMutex<Residence>,
    /// Numbers each dispatch's run.
    pub(super) runs: Runs,
    pub(super) shadow: Arc<Shadow>,
}

#[derive(Clone)]
pub(super) struct WorkerCaps {
    /// Registered worker name, listed on the metrics port's /workers page.
    pub(super) name: String,
    pub(super) connected_at: Instant,
    /// system -> features the worker honors for it
    pub(super) systems: HashMap<String, HashSet<String>>,
    /// Advisory concurrent-build capacity, summed to size the
    /// generated nix.conf max-jobs.
    pub(super) max_jobs: u32,
}

/// nix.conf fragment: external-builders over `systems`, the known
/// workers', and max-jobs at the oversubscribed, capped capacity of the
/// connected ones. max-jobs is omitted with none, leaving the base
/// nix.conf default to govern local fallback builds.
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
                "/nix/var/nix/daemon-socket/socket",
                // A loaded nix-daemon can exceed the 10s default.
                harmonia_store_remote::PoolConfig {
                    connection_timeout: DAEMON_ANSWER,
                    ..Default::default()
                },
            ),
            daemon_evidence: DaemonEvidence::default(),
            worker_caps: StdMutex::default(),
            rooms: Rooms::default(),
            used: Used::default(),
            record: Record::default(),
            next_worker_id: atomic::AtomicU64::default(),
            build_timeouts: StdMutex::default(),
            worker_grace,
            started_at: tokio::time::Instant::now().into_std(),
            departed: StdMutex::default(),
            known: Known::default(),
            held: StdMutex::default(),
            ran: StdMutex::default(),
            frozen_by: StdMutex::default(),
            listed: StdMutex::default(),
            caps_changed: Notify::default(),
            metrics: Metrics::default(),
            nix_config: nix_config.map(Self::nix_config_writer),
            farm: None,
            chunks,
            clientless: clientless::Clientless::default(),
            #[cfg(test)]
            scratch: None,
            lost: Lost::default(),
            residence: StdMutex::default(),
            runs: Runs::default(),
            shadow: Arc::default(),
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
        nixconf::at_stop(self);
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

    pub(super) async fn take_job(&self, caps: &WorkerCaps, worker: u64) -> Option<Job> {
        // On a worker that declared a build timeout a lost key's run never
        // shares it: it goes only to one holding nothing, one holding it
        // takes nothing else, and while it waits the first busy one that
        // asks takes nothing new until it is empty.
        let limited = self.limited(worker);
        loop {
            let (busy, alone, draining) = self.residence.lock().unwrap().of(worker);
            if limited && alone {
                return None;
            }
            let mut wants_room = false;
            // Read before the queue lock, afresh on each pass.
            let open = self.open_clientless();
            let job = {
                let mut queue = self.queue.lock().await;
                let held = self.held.lock().unwrap();
                let limits = self.build_timeouts.lock().unwrap();
                let all = self.worker_caps.lock().unwrap();
                let (own, now) = (held.get(&worker), Instant::now());
                let mut scan = Scan::new(&self.rooms, &self.used, worker, own, &open, &limits, now);
                let pos = queue.iter_mut().position(|j| {
                    if !may_take(caps, &held, &all, worker, j) {
                        return false;
                    }
                    if limited && self.lost.has(&j.key) {
                        wants_room |= busy;
                        return !busy;
                    }
                    !(limited && draining) && scan.takes(j)
                });
                // Logged at a build's first pass only: one waiting for its
                // room is passed over at every look at the queue.
                for (id, to, why) in &scan.left {
                    tracing::info!(id, to, why, "leaving a build to a better room");
                }
                if limited {
                    self.residence.lock().unwrap().drain_for(worker, wants_room);
                }
                let job = match pos {
                    Some(pos) => queue.remove(pos)?,
                    // Drained for a lost key no longer waiting.
                    None if limited && draining && !wants_room => continue,
                    None => return None,
                };
                // Its key's hold begins here, under the queue's lock, until
                // the session routes it (Router::register).
                self.taking(worker, Used::key(&job.req));
                job
            };
            // Abandoned while queued (every attach client gone): drop it
            // here, at the moment it would have occupied a build slot.
            if job.replay.has_subscribers().await {
                // A fresh take of a relayed producer: no fresh run.
                let Some(job) = producer::lost_relayed(self, job, "taken afresh").await else {
                    // Its key's hold ends with the take (Router::register).
                    self.taking(worker, None);
                    continue;
                };
                return Some(job);
            }
            self.taking(worker, None);
            tracing::info!(id = job.id, "dropping queued build: no client attached");
            self.finish(&job).await;
        }
    }

    /// The key of the build session `worker` is taking (Scan::keeps).
    fn taking(&self, worker: u64, key: Option<String>) {
        if let Some(room) = self.rooms.lock().unwrap().get(&worker) {
            *room.router.taking.lock().unwrap() = key;
        }
    }

    /// Take a queued job `worker` can resume and `caps` may be handed,
    /// regardless of its capacity. Each held key is honoured once.
    pub(super) async fn take_job_by_key(&self, caps: &WorkerCaps, worker: u64) -> Option<Job> {
        let mut queue = self.queue.lock().await;
        let mut held = self.held.lock().unwrap();
        let keys = held.get_mut(&worker)?;
        let pos = queue
            .iter()
            .position(|j| keys.contains(&j.key) && resumes(caps, j))?;
        let job = queue.remove(pos)?;
        keys.remove(&job.key);
        Some(job)
    }

    /// Put a job back in the queue after its worker session died,
    /// telling attach clients to drop any half-streamed output NARs
    /// (the next attempt re-streams them from the start). A producer's
    /// run is current no more.
    pub(super) async fn requeue(self: &Arc<Self>, mut job: Job) {
        job.replay.run_lost();
        job.queued_at = Instant::now();
        job.deferred = None;
        for path in job.req.outputs.values() {
            job.replay
                .publish(attach_event::Event::OutputRestart(path.clone()))
                .await;
        }
        enqueue(&mut *self.queue.lock().await, job);
        self.notify.notify_waiters();
        self.fail_unservable().await;
    }

    /// Fail queued jobs nothing will serve, and re-run when the latest
    /// expected worker is due.
    pub(super) async fn fail_unservable(self: &Arc<Self>) {
        let Some(mut due) = self.fail_unservable_now().await else {
            return;
        };
        let state = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep_until((due + Duration::from_secs(1)).into()).await;
                match state.fail_unservable_now().await {
                    Some(next) => due = next,
                    None => break,
                }
            }
        });
    }

    pub(super) async fn finish(&self, job: &Job) {
        job.unlist();
        job.replay.finish().await;
    }

    /// Returns the latest deadline a kept job is still waiting for.
    async fn fail_unservable_now(&self) -> Option<Instant> {
        let mut queue = self.queue.lock().await;
        let mut kept = VecDeque::with_capacity(queue.len());
        let mut failed = Vec::new();
        let mut due: Option<Instant> = None;
        for j in queue.drain(..) {
            match self.servability(&j.req.system, &j.features) {
                Servability::Now => kept.push_back(j),
                Servability::ExpectedBy(at) => {
                    due = Some(due.map_or(at, |d| d.max(at)));
                    kept.push_back(j);
                }
                Servability::Never => failed.push(j),
            }
        }
        failed.iter().for_each(Job::unlist); // out of the queue: no submission joins it
        *queue = kept;
        drop(queue);
        for job in failed {
            tracing::warn!(
                id = job.id,
                "failing queued build: last capable worker left"
            );
            job.replay
                .publish(attach_event::Event::Error(format!(
                    "no connected worker builds for system {}",
                    job.req.system
                )))
                .await;
            self.finish(&job).await;
        }
        due
    }
}

#[cfg(test)]
mod scratch_tests;
