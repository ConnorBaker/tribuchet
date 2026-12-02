//! Which session a queued build is left to: one with a build slot
//! free takes it before a worker with every slot busy stages it ahead,
//! and of those with a free slot the one where it would finish first:
//! its seconds by its name's runs and the worker's speed, times one
//! plus how full the worker would be; where those are not known, the
//! least full. Full is what its builds, by the cores and the memory
//! builds of their names used, weigh on its cores or on its memory,
//! whichever they fill more. A short build goes to the slowest workers
//! it fits on. A session whose worker declared a running-time limit
//! takes only builds it has the memory for (DESIGN.md, Scale & state).

mod follows;
mod order;
mod speed;
mod used;
pub(super) use order::{Priority, enqueue};
#[cfg(test)]
pub(super) use speed::BOUND;
pub(super) use speed::quiet;
#[cfg(test)]
pub(super) use used::key;
pub(super) use used::{Expected, Used, declared, name_of};

use std::cmp;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::poll_fn;
use std::mem;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};

use tokio::sync::Notify;

use super::naming::drv_name;
use super::record::{Dispatched, cores};
use super::state::Replay;
use super::{Admission, Job, Router, WorkerCaps};

/// The seconds at factor 1 under which a build is short: it is left
/// to the slowest workers it fits on, which keeps the faster ones'
/// slots for longer builds. In one deployment the slower kind of
/// worker took, under 10 s, 0.67 to 1.01 times one faster worker's
/// time and 1.08 to 1.44 times another's.
const SHORT: f64 = 10.0;
/// Workers whose factor is at most this many times the slowest are
/// one tier. In that deployment the factors of one kind of machine
/// differed by about 1 %, those of its two kinds by 20 % or more.
const TIER: f64 = 1.1;
/// How long a build waits for memory before a worker is kept for it
/// (Scan::keeps). Not measured here.
pub(super) const AGE: Duration = Duration::from_mins(50);

/// What a scan by another session reads of one worker session.
pub(super) struct Room {
    admission: Arc<Mutex<Admission>>,
    caps: WorkerCaps,
    /// Holds the builds the session runs or is being sent.
    pub(super) router: Router,
    /// The cores its worker registered, else its max_jobs (a worker
    /// predating the field), at least one.
    pub(super) cores: u32,
    /// What its worker registered, where that is a number of bytes its
    /// builds may use: 0 is full by memory.
    memory: Option<u64>,
    /// Its hand-over waits on a client: it takes nothing meanwhile.
    handing: AtomicBool,
    /// Stored, so that a wake sent while its loop is busy is not lost.
    pub(super) wake: Notify,
    /// The builds with a client a scan left away from it, or kept from
    /// it, only for its builds with no client, by id, until the
    /// clientless decider takes them.
    wants: Mutex<HashMap<String, Arc<Replay>>>,
}

/// The connected sessions by id: the oldest comes first.
pub(super) type Rooms = Mutex<BTreeMap<u64, Arc<Room>>>;

impl Room {
    pub(super) fn new(
        admission: Arc<Mutex<Admission>>,
        caps: WorkerCaps,
        router: &Router,
        cores: Option<u32>,
        memory: Option<u64>,
    ) -> Self {
        let cores = cores.unwrap_or(caps.max_jobs).max(1);
        Self {
            admission,
            caps,
            router: router.clone(),
            cores,
            memory,
            handing: AtomicBool::new(false),
            wake: Notify::new(),
            wants: Mutex::default(),
        }
    }

    /// Whether its worker's last declaration left it a build to take.
    pub(super) fn has_free(&self) -> bool {
        self.admission.lock().unwrap().free > 0
    }

    /// The builds with a client that its builds with no client kept from
    /// it since the last call.
    pub(super) fn take_wants(&self) -> HashMap<String, Arc<Replay>> {
        mem::take(&mut *self.wants.lock().unwrap())
    }
}

/// How builds of `a` on a size of `a_size` compare with builds of `b`
/// on `b_size`: milli-cores on milli-cores, or bytes on bytes. Builds
/// on a size of 0 are the fullest, unless there are none.
pub(super) fn fuller((a, a_size): (u64, u64), (b, b_size): (u64, u64)) -> cmp::Ordering {
    if a == 0 || b == 0 {
        return a.cmp(&b);
    }
    let on = |builds: u64, size: u64| u128::from(builds) * u128::from(size);
    on(a, b_size).cmp(&on(b, a_size))
}

/// What session `to` taking `job`, taken to use `e`, finds: how many
/// other sessions that serve it have an idle slot, its own load with
/// it in milli-cores and bytes, its memory and its cores.
pub(super) fn placed(
    rooms: &Rooms,
    to: u64,
    job: &Job,
    e: &Expected,
) -> (u64, (u64, u64), Option<u64>, Option<u32>) {
    let rooms = rooms.lock().unwrap();
    let idle = |r: &Room| r.admission.lock().unwrap().idle().unwrap_or(0) > 0;
    let serves = |r: &Room| r.caps.serves(&job.req.system, &job.features);
    let others = rooms.iter().filter(|(id, _)| **id != to);
    let others = others.filter(|(_, r)| idle(r) && serves(r)).count();
    let elsewhere = u64::try_from(others).unwrap_or(u64::MAX);
    let Some(room) = rooms.get(&to) else {
        return (elsewhere, (e.milli, e.bytes), None, None);
    };
    let builds = room.router.builds.lock().unwrap();
    let milli = builds.values().map(|b| b.weight);
    let bytes = builds.values().map(|b| b.bytes);
    let load = (
        milli.fold(e.milli, u64::saturating_add),
        bytes.fold(e.bytes, u64::saturating_add),
    );
    (elsewhere, load, room.memory, Some(room.cores))
}

/// Log `job`'s dispatch to `worker`: the session's admission, what the
/// build is taken to use and from which runs, how many other sessions
/// that serve it have an idle slot, the worker's factor in `used` and
/// the build's seconds there, the worker's size and load with it, the
/// least dominant share among its clients (`share`), and its path and
/// wait (Priority). A load of more memory than the worker has is said so: nothing holds
/// a build back for it.
pub(super) fn log_dispatch(job: &Job, worker: &str, d: &Dispatched, used: &Used, share: f64) {
    let (id, e) = (&job.id, &d.expected);
    let p = Priority::of(job, Instant::now());
    let (load_milli, load_mem) = d.load;
    // Sorted and each once, so that one set of features reads one way.
    let mut features: Vec<&str> = job.features.iter().map(String::as_str).collect();
    features.sort_unstable();
    features.dedup();
    // Its worker's factor, 1 if never compared, and its seconds there.
    let speed = used.speed(worker).unwrap_or(1.0);
    let secs_on = used.secs(&job.req).map(|unit| unit / speed);
    let round3 = |x: f64| (x * 1000.0).round() / 1000.0;
    tracing::info!(
        id,
        worker,
        drv = drv_name(&job.req).unwrap_or_default(),
        resumed = d.resumed,
        capacity = d.capacity,
        assignments = d.assignments,
        free = d.free,
        sent = d.sent,
        features = (!features.is_empty()).then(|| features.join(",")),
        idle_elsewhere = d.idle_elsewhere,
        learned = e.level.name(),
        expect_mem = e.bytes,
        expect_cores = cores(e.milli),
        expect_secs = e.secs,
        speed = round3(speed),
        expect_secs_on = secs_on.map(round3),
        oom_runs = e.oom,
        load_mem,
        load_cores = cores(load_milli),
        memory = d.memory,
        cores = d.cores,
        share,
        path = p.path,
        waited = p.wait,
        expect_below = p.path,
        "dispatching build"
    );
    if let Some(memory) = d.memory.filter(|m| load_mem > *m) {
        tracing::info!(id, worker, load_mem, memory, "placed over predicted memory");
    }
}

/// The least dominant share (Dominant Resource Fairness) among
/// `owners`, a build's clients: the milli-cores the builds the sessions
/// route hold for a client, over the sessions' cores, registered or else
/// their max-jobs. Cores are what a build is expected to use here. 0
/// for no client.
pub(super) fn share(rooms: &Rooms, owners: &[Option<Arc<str>>]) -> f64 {
    let rooms = rooms.lock().unwrap();
    let (mut total, mut held) = (0, vec![0; owners.len()]);
    for room in rooms.values() {
        total += u64::from(room.cores) * 1000;
        for routed in room.router.builds.lock().unwrap().values() {
            for (owner, held) in owners.iter().zip(&mut held) {
                if routed.owners.contains(owner) {
                    *held += routed.weight;
                }
            }
        }
    }
    let f = |n: u64| f64::from(u32::try_from(n).unwrap_or(u32::MAX));
    let least = held.into_iter().min().filter(|_| total > 0);
    least.map_or(0.0, |least| f(least) / f(total))
}

/// Every session looks at the queue again.
pub(super) fn wake_all(rooms: &Rooms) {
    let rooms = rooms.lock().unwrap();
    for room in rooms.values() {
        room.wake.notify_one();
    }
}

/// Tell the clients of a build its session just took. While that
/// waits on a stalled client the session takes no further build, so
/// none is left to it and the others look again.
pub(super) async fn hand_over(rooms: &Rooms, room: &Room, publish: impl Future<Output = ()>) {
    let mut publish = pin!(publish);
    let first = poll_fn(|cx| Poll::Ready(publish.as_mut().poll(cx))).await;
    if first.is_pending() {
        room.handing.store(true, Ordering::SeqCst);
        wake_all(rooms);
        publish.await;
        room.handing.store(false, Ordering::SeqCst);
    }
}

/// A session as one scan counts it: its idle slots and what its
/// builds weigh in milli-cores and in bytes, with the builds this
/// scan left it.
#[derive(Clone)]
struct Seat {
    id: u64,
    room: Arc<Room>,
    asks: bool,
    idle: u32,
    builds: u64,
    bytes: u64,
    /// Its worker's speed factor, where it was compared with another.
    speed: Option<f64>,
    /// Of its builds' milli-cores and bytes, what those the clientless
    /// decider may give up weigh.
    clientless: u64,
    clientless_bytes: u64,
    /// Its worker declared a running-time limit: it admits by memory.
    limited: bool,
    /// It holds a build, routed or left it by this scan.
    holds: bool,
    /// Each routed build's expected end and bytes.
    ends: Vec<(Option<Instant>, u64)>,
    /// Each routed build's id and bytes.
    ids: Vec<(String, u64)>,
}

/// How long a build of `unit` seconds at factor 1 takes on a worker
/// of factor `speed` that its builds with it fill as `full` says (a
/// load on a size, of cores or of memory): its seconds there, times
/// one plus that fullness.
#[allow(clippy::cast_precision_loss)]
fn finish(unit: f64, speed: f64, (load, size): (u64, u64)) -> f64 {
    unit / speed * (1.0 + load as f64 / size as f64)
}

impl Seat {
    /// Whether it admits a build of `bytes`: its builds' bytes and these
    /// fit its memory, or it holds nothing and is the largest of the
    /// limited seats serving the build. One with no limit or no memory
    /// reported admits any.
    fn admits(&self, bytes: u64, largest: Option<u64>) -> bool {
        let fits = |m: u64| self.bytes.saturating_add(bytes) <= m;
        let alone = |m: u64| !self.holds && largest.is_none_or(|l| m >= l);
        !self.limited || self.room.memory.is_none_or(|m| fits(m) || alone(m))
    }

    /// The seat with its routed builds in `open` given up (the clientless
    /// rule's): their bytes off, and empty if they were all it routed.
    fn freed(&self, open: &HashSet<String>) -> Self {
        let given_up = |(id, _): &&(String, u64)| open.contains(id);
        let off = (self.ids.iter().filter(given_up)).map(|(_, b)| *b);
        Self {
            bytes: self.bytes.saturating_sub(off.fold(0, u64::saturating_add)),
            holds: !self.ids.iter().all(|b| given_up(&b)),
            ..self.clone()
        }
    }

    /// When it is expected to have room for `bytes`, from `now`: as its
    /// builds end, by their expected ends, enough of them (all, for a
    /// build larger than it), and the bytes left beside it then. None
    /// where a build that must end has no expected end.
    fn frees(&self, bytes: u64, now: Instant) -> Option<(Instant, i128)> {
        let m = self.room.memory?;
        let routed: u64 = self.ends.iter().map(|e| e.1).sum();
        let mut need = i128::from(routed) + i128::from(bytes) - i128::from(m);
        let mut ends = self.ends.clone();
        ends.sort_by_key(|(end, _)| (end.is_none(), *end));
        let mut at = now;
        for (end, b) in ends {
            if need <= 0 {
                break;
            }
            at = at.max(end?);
            need -= i128::from(b);
        }
        Some((at, -need))
    }
}

/// A seat kept for a build that waited AGE: its shadow start
/// (Seat::frees; None, unknown) and the bytes left beside it then.
struct Kept {
    shadow: Option<Instant>,
    beside: i128,
}

impl Kept {
    /// Whether a later build of `bytes` expected to run `secs` may go
    /// first (EASY's backfill): only before the shadow start, and only if
    /// it ends by then or fits beside the kept build.
    fn backfills(&self, bytes: u64, secs: Option<f64>, now: Instant) -> bool {
        let ends = |s: Instant| secs.is_some_and(|x| now + Duration::from_secs_f64(x) <= s);
        (self.shadow.filter(|s| *s > now))
            .is_some_and(|s| ends(s) || i128::from(bytes) <= self.beside)
    }
}

/// One session's look at the queue. A session whose slots are all busy
/// leaves a build to one with an idle slot, and one with an idle slot
/// to one where it would finish sooner or whose builds weigh less per
/// core, or less on its memory if that is the more (`keeps`), memory
/// where all with an idle slot registered theirs. One whose worker does
/// not tell its idle slots keeps what it finds.
pub(super) struct Scan<'a> {
    /// Keys the asking session holds: those builds are its own.
    own: Option<&'a HashSet<String>>,
    used: &'a Used,
    /// Empty unless the asking session tells its idle slots.
    seats: Vec<Seat>,
    /// Why the last build it left was left, as its log line says.
    pub(super) why: &'static str,
    /// The builds it left at their first pass: id, to whom and why.
    pub(super) left: Vec<(String, String, &'static str)>,
    /// The keys of the builds sessions with a limit take or route.
    held: HashSet<String>,
    now: Instant,
    /// Seats kept by this scan, by index, for the builds that waited AGE.
    kept: HashMap<usize, Kept>,
}

impl<'a> Scan<'a> {
    /// `open`: the builds the clientless decider may give up now.
    /// `limits`: each session's declared running-time limit.
    pub(super) fn new(
        rooms: &Rooms,
        used: &'a Used,
        asker: u64,
        own: Option<&'a HashSet<String>>,
        open: &HashSet<String>,
        limits: &HashMap<u64, Option<Duration>>,
        now: Instant,
    ) -> Self {
        Self {
            own,
            ..Self::read(rooms, used, Some(asker), open, limits, now)
        }
    }

    /// Every session, as the clientless rule reads them (state/clientless.rs).
    pub(super) fn all(
        rooms: &Rooms,
        used: &'a Used,
        limits: &HashMap<u64, Option<Duration>>,
        now: Instant,
    ) -> Self {
        Self::read(rooms, used, None, &HashSet::new(), limits, now)
    }

    fn read(
        rooms: &Rooms,
        used: &'a Used,
        asker: Option<u64>,
        open: &HashSet<String>,
        limits: &HashMap<u64, Option<Duration>>,
        now: Instant,
    ) -> Self {
        let rooms = rooms.lock().unwrap();
        let idle_of = |r: &Room| r.admission.lock().unwrap().idle();
        let mut seats = Vec::new();
        if asker.is_none_or(|a| rooms.get(&a).is_some_and(|a| idle_of(a).is_some())) {
            for (id, room) in &*rooms {
                if !room.handing.load(Ordering::SeqCst) {
                    let builds = room.router.builds.lock().unwrap();
                    let bytes = builds.values().map(|b| b.bytes);
                    let open = builds.iter().filter(|(b, _)| open.contains(*b));
                    let (clientless, clientless_bytes) = open.fold((0, 0), |(w, m), (_, b)| {
                        (w + b.weight, u64::saturating_add(m, b.bytes))
                    });
                    seats.push(Seat {
                        id: *id,
                        room: room.clone(),
                        asks: Some(*id) == asker,
                        idle: idle_of(room).unwrap_or(0),
                        builds: builds.values().map(|b| b.weight).sum(),
                        bytes: bytes.fold(0, u64::saturating_add),
                        speed: used.speed(&room.caps.name),
                        clientless,
                        clientless_bytes,
                        limited: limits.get(id).is_some_and(Option::is_some),
                        holds: !builds.is_empty(),
                        ends: builds.values().map(|b| (b.ends, b.bytes)).collect(),
                        ids: builds.iter().map(|(id, b)| (id.clone(), b.bytes)).collect(),
                    });
                }
            }
        }
        let mut held = HashSet::new();
        let limited = |id: &u64| limits.get(id).is_some_and(Option::is_some);
        for room in rooms.iter().filter_map(|(id, r)| limited(id).then_some(r)) {
            let builds = room.router.builds.lock().unwrap();
            held.extend(builds.values().filter_map(|b| b.key.clone()));
            held.extend(room.router.taking.lock().unwrap().clone());
        }
        Self {
            own: None,
            used,
            seats,
            why: "",
            left: Vec::new(),
            held,
            now,
            kept: HashMap::new(),
        }
    }

    /// Whether the asking session takes `job` if it comes to it. If
    /// not, the session it is left to is woken and has a slot less
    /// and a build more, and the leave is told in `left` if `first`. A
    /// session with an idle slot that would take it were its builds with
    /// no client given up, and does not, wants it. Where no seat with an
    /// idle slot admits it (Seat::admits) nor the asker, it waits. Past
    /// AGE it keeps the limited seat serving it that has room for it
    /// soonest (frees; a tie, the oldest), one build to a seat, which
    /// takes later builds of this scan only as EASY's backfill (Mu'alem
    /// and Feitelson, 2001).
    pub(super) fn keeps(&mut self, job: &Job, first: bool) -> bool {
        if self.own.is_some_and(|keys| keys.contains(&job.key)) {
            return true;
        }
        if self.held_for_key(job) {
            return false;
        }
        let more = self.used.expect(&job.req);
        let bytes = self.used.peak(&job.req);
        let secs = self.used.expected(&job.req).secs;
        let serves = |s: &Seat| s.room.caps.serves(&job.req.system, &job.features);
        let largest = self.largest(job);
        let asker = self.seats.iter().position(|s| s.asks);
        let kept = asker.and_then(|i| self.kept.get(&i));
        if kept.is_some_and(|k| !k.backfills(bytes, secs, self.now)) {
            return false;
        }
        let free = |s: &Seat| s.idle > 0 && serves(s) && s.admits(bytes, largest);
        let sized = |s: &Seat| !free(s) || s.room.memory.is_some();
        let by_memory = self.seats.iter().all(sized);
        // With the build: milli-cores on those of its cores, or its
        // bytes on its memory where they are the larger part of it.
        let full = |s: &Seat| {
            let on_cores = (s.builds + more, u64::from(s.room.cores) * 1000);
            let memory = s.room.memory.filter(|_| by_memory);
            let on_memory = memory.map(|m| (s.bytes.saturating_add(bytes), m));
            let larger = |m| cmp::max_by(on_cores, m, |a, b| fuller(*a, *b));
            on_memory.map_or(on_cores, larger)
        };
        // The build's seconds, where every free session's worker has a
        // factor: the order is then by where it would finish first.
        let timed = |s: &Seat| !free(s) || s.speed.is_some();
        let unit = self.used.secs(&job.req);
        let unit = unit.filter(|_| self.seats.iter().all(timed));
        let factor = |s: &Seat| s.speed.filter(|_| free(s));
        let slowest = self.seats.iter().filter_map(factor);
        let slowest = slowest.fold(f64::INFINITY, f64::min);
        // A short build: not where the worker's builds with it exceed
        // its cores or its memory, not on a worker faster than the
        // slowest tier.
        let avoid = |speed: f64, (load, size): (u64, u64)| (load > size, speed > slowest * TIER);
        let order = |a: &Seat, b: &Seat| {
            let (a_full, b_full) = (full(a), full(b));
            match (unit, a.speed, b.speed) {
                (Some(unit), Some(a_speed), Some(b_speed)) if unit < SHORT => {
                    let a_avoid = avoid(a_speed, a_full);
                    let b_avoid = avoid(b_speed, b_full);
                    a_avoid.cmp(&b_avoid).then(fuller(a_full, b_full))
                }
                (Some(unit), Some(a_speed), Some(b_speed)) => {
                    finish(unit, a_speed, a_full).total_cmp(&finish(unit, b_speed, b_full))
                }
                _ => fuller(a_full, b_full),
            }
        };
        // Of equals the asker, then the first, which is the oldest.
        let seats = self.seats.iter().enumerate().filter(|(_, s)| free(s));
        let least = seats.min_by(|(_, a), (_, b)| order(a, b).then(b.asks.cmp(&a.asks)));
        // A seat with an idle slot that would take the build were its
        // builds with no client given up, and does not, wants them given
        // up (as integration's Rooms::passes, rank.rs lost_only_to_them).
        if let Some((won, win)) = least {
            for (i, s) in self.seats.iter().enumerate().filter(|(_, s)| free(s)) {
                let freed = Seat {
                    room: s.room.clone(),
                    builds: s.builds.saturating_sub(s.clientless),
                    bytes: s.bytes.saturating_sub(s.clientless_bytes),
                    clientless: 0,
                    clientless_bytes: 0,
                    ends: Vec::new(),
                    ids: Vec::new(),
                    ..*s
                };
                if i != won && order(&freed, win).is_lt() && !order(s, win).is_lt() {
                    let mut wants = s.room.wants.lock().unwrap();
                    wants.insert(job.id.clone(), job.replay.clone());
                }
            }
        }
        let Some((at, seat)) = least.filter(|(_, s)| !s.asks) else {
            if asker.is_none_or(|i| self.seats[i].admits(bytes, largest)) {
                return true;
            }
            let aged = self.now.saturating_duration_since(job.queued_at) >= AGE;
            if aged {
                let fit = |m: u64| bytes <= m || Some(m) == largest;
                let fits = |s: &Seat| s.limited && serves(s) && s.room.memory.is_some_and(fit);
                let soonest = (self.seats.iter().enumerate())
                    .filter(|(i, s)| fits(s) && !self.kept.contains_key(i))
                    .map(|(i, s)| (s.frees(bytes, self.now), i))
                    .min_by_key(|(start, i)| (start.is_none(), start.map(|s| s.0), *i));
                if let Some((start, i)) = soonest {
                    let (shadow, beside) = start.map_or((None, 0), |(s, b)| (Some(s), b));
                    self.kept.insert(i, Kept { shadow, beside });
                }
            }
            return false;
        };
        // What of the order put it before the asker's own seat.
        self.why = match self.seats.iter().find(|s| s.asks).filter(|s| free(s)) {
            None => "an idle agent",
            Some(mine) => match (unit, seat.speed, mine.speed) {
                (Some(unit), Some(its), Some(my)) if unit < SHORT => {
                    let it = avoid(its, full(seat));
                    let me = avoid(my, full(mine));
                    if it.0 != me.0 {
                        "it fits"
                    } else if it.1 != me.1 {
                        "a slower worker's tier"
                    } else {
                        "less full"
                    }
                }
                (Some(_), Some(_), Some(_)) => "it finishes first",
                _ => "less full",
            },
        };
        if first {
            let to = seat.room.caps.name.clone();
            self.left.push((job.id.clone(), to, self.why));
        }
        let seat = &mut self.seats[at];
        seat.idle -= 1;
        seat.builds += more;
        seat.bytes = seat.bytes.saturating_add(bytes);
        seat.holds = true;
        seat.room.wake.notify_one();
        false
    }

    /// A key with no measured success goes one build at a time: whether
    /// `job`'s is taken or routed by a session with a limit.
    fn held_for_key(&self, job: &Job) -> bool {
        let key = Used::key(&job.req).filter(|_| !self.used.succeeded(&job.req));
        key.is_some_and(|k| self.held.contains(&k))
    }

    /// The most memory of the seats serving `job` that admit by memory.
    fn largest(&self, job: &Job) -> Option<u64> {
        let serves = |s: &Seat| s.room.caps.serves(&job.req.system, &job.features);
        let serving = self.seats.iter().filter(|s| s.limited && serves(s));
        serving.filter_map(|s| s.room.memory).max()
    }

    /// Whether session `id` would take `job` were a slot free there: it
    /// is not held for its key, and the session admits it by memory
    /// (Seat::admits); one this scan did not read admits any.
    pub(super) fn would_take(&self, job: &Job, id: u64) -> bool {
        let (bytes, largest) = (self.used.peak(&job.req), self.largest(job));
        let seat = self.seats.iter().find(|s| s.id == id);
        !self.held_for_key(job) && seat.is_none_or(|s| s.admits(bytes, largest))
    }

    /// Whether session `at` would admit `job` were its builds in `open`
    /// given up (Seat::freed). Not one held for its key.
    pub(super) fn wants_memory(&self, job: &Job, at: u64, open: &HashSet<String>) -> bool {
        let (bytes, largest) = (self.used.peak(&job.req), self.largest(job));
        let seat = self.seats.iter().find(|s| s.id == at);
        seat.is_some_and(|s| s.freed(open).admits(bytes, largest)) && !self.held_for_key(job)
    }
}

impl Scan<'_> {
    /// Whether the asking session takes `job`, as `keeps` says. A build
    /// passed over keeps when it first was since it queued, and only
    /// that first pass is told in `left`.
    pub(super) fn takes(&mut self, job: &mut Job) -> bool {
        let keeps = self.keeps(job, job.deferred.is_none());
        if !keeps {
            job.deferred.get_or_insert_with(Instant::now);
        }
        keeps
    }
}
