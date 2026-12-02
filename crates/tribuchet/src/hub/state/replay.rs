//! Buffered per-build event replay for dedupe subscribers.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, Notify, mpsc};
use tokio::time::Instant;
use tonic::Status;

#[path = "replay/caught_up.rs"]
mod caught_up;
#[path = "replay/delivery.rs"]
mod delivery;
#[cfg(test)]
#[path = "replay/late.rs"]
mod late;
#[path = "replay/reader.rs"]
mod reader;

use caught_up::{caught_up, is_verdict};
pub(in crate::hub) use delivery::Delivery;
use reader::read;

const SUB_STALL: Duration = Duration::from_mins(1);

/// Said to a subscriber that joined after the cap pushed events out of
/// the buffer, or that the cap overtook, before what follows its gap.
const TRUNCATED: &str =
    "tribuchet: part of this build's log was dropped for this client; outputs follow in full\n";

use super::{EventTx, MAX_REPLAY_BYTES, SUB_CHANNEL_SLACK};
use crate::hub::semantics as sem;
use crate::hub::shadow::Client;
use crate::proto::{AttachEvent, attach_event};

/// Buffered event log of one in-flight build; late identical submissions
/// (dedupe) replay the buffer and then follow live. The buffer holds the
/// compressed output chunks too, capped at MAX_REPLAY_BYTES. Each
/// subscriber has a reader that copies the buffer to it at its own pace;
/// publish waits for none. A subscriber that joins after the cap pushed
/// events out, or that the cap overtakes, misses log lines; it gets the
/// outputs that went from the chunk cache.
#[derive(Default)]
pub(in crate::hub) struct Replay {
    shared: Arc<Shared>,
    /// The waits (`Wait` bits) the clients were told of since the build
    /// was last dispatched.
    told_waiting: AtomicU8,
    /// Since when it has had no client, and when its current run
    /// started: kept across its dispatches (state/clientless.rs).
    hold: StdMutex<Hold>,
    /// A producer's run as its attach relays it (hub/producer.rs).
    pub(in crate::hub) relay: StdMutex<RelayRun>,
}

/// A producer's run as its attach relays it.
#[derive(Default)]
pub(in crate::hub) struct RelayRun {
    /// The handoff tokens of the run current now, from its fresh start
    /// through each resume; none once it was lost.
    pub(in crate::hub) tokens: Vec<Vec<u8>>,
    /// Its attach said the run reached the client (RelayStarted,
    /// acknowledged): no fresh run of it may follow.
    pub(in crate::hub) started: bool,
}

#[derive(Default)]
struct Hold {
    clientless: Option<Instant>,
    run: Option<Instant>,
}

/// What a Replay shares with its subscribers' readers.
#[derive(Default)]
struct Shared {
    /// The build's id, for the log lines.
    id: String,
    inner: Mutex<ReplayInner>,
    /// The Replay is gone: like `done`, for a build nobody finished. From
    /// then on a reader gives up on a client that stopped reading.
    dropped: AtomicBool,
    /// Wakes the readers: an event was published or the log ended.
    grew: Notify,
}

/// A subscriber whose reader runs, and whether its own Nix can build the
/// key (canLocal): a client's, not the build's, since clients sharing a
/// key may differ. And its number in the shadow's log (Client::id).
struct Sub {
    tx: EventTx,
    /// The number of the event its reader takes next.
    next: usize,
    /// The number of the first event published after it joined.
    joined: usize,
    can_local: bool,
    /// The name its request gave it (BuildRequest.client).
    owner: Option<Arc<str>>,
    client: sem::Client,
    /// Declined (`decide`): the number of the first event after its
    /// decline, and the events of its decline. It is sent the log before
    /// that, then those, and its stream ends.
    declined: Option<(usize, Arc<Vec<AttachEvent>>)>,
}

impl Sub {
    /// Still listening, and not declined.
    fn waits(&self) -> bool {
        !self.tx.is_closed() && self.declined.is_none()
    }
}

/// What a build can wait for, told to its clients once per dispatch.
#[derive(Clone, Copy)]
pub(in crate::hub) enum Wait {
    /// The hub's own nix-daemon.
    Daemon = 1,
}

#[derive(Default)]
struct ReplayInner {
    /// The events from number `base` on.
    events: VecDeque<AttachEvent>,
    /// How many events the cap pushed out. Not zero: the backlog is
    /// incomplete, so late dedupe subscribers start at the delivery
    /// under way, read from the chunk cache, or else at the later of
    /// `base` and `fresh`.
    base: usize,
    bytes: usize,
    /// Tests set a small cap in place of MAX_REPLAY_BYTES.
    cap: Option<usize>,
    subs: Vec<Sub>,
    /// When the log ended (`finish`), the first time.
    ended: Option<Instant>,
    /// The delivery under way, from its first event until a requeue.
    delivery: Option<Arc<Delivery>>,
    /// The number after the last OutputRestart: what a requeue took
    /// back is of no use to a subscriber that joins after it.
    fresh: usize,
    /// The outputs a requeue restarted.
    restarted: Vec<String>,
    /// Its answer was decided (`decide`): no client joins.
    closed: bool,
    /// The number of the latest fresh RelayReady.
    last_fresh: Option<usize>,
}

/// What a reader does next.
enum Next {
    Send(AttachEvent),
    /// The subscriber is behind the buffer: this event of the delivery
    /// is read from the chunk cache.
    Cached(Arc<Delivery>, usize),
    /// The subscriber is behind the buffer and no delivery under way
    /// holds its next event: it goes on from where one joining now
    /// starts, after a restart of these outputs it may hold part of.
    Missed(Vec<String>),
    /// Nothing to read yet.
    Wait,
    /// The log ended and the subscriber has all of it, or it left.
    End,
    /// Declined, it was sent the log before its decline: these events
    /// follow, and its stream ends.
    Declined(Arc<Vec<AttachEvent>>),
}

fn event_size(ev: &attach_event::Event) -> usize {
    match ev {
        attach_event::Event::Log(d) => d.len(),
        attach_event::Event::Output(o) => o.zstd_nar_chunk.len(),
        attach_event::Event::OutputRestart(p) | attach_event::Event::Dispatched(p) => p.len(),
        attach_event::Event::Error(e) => e.len(),
        attach_event::Event::RelayReady(r) => r.handoff_token.len(),
        attach_event::Event::RelayStartedAck(t) => t.len(),
        attach_event::Event::ExitCode(_) => 0,
    }
    .saturating_add(64)
}

impl ReplayInner {
    /// Push out the oldest events until `sz` more bytes fit; a
    /// subscriber that has not taken them is behind the buffer.
    fn make_room(&mut self, sz: usize, id: &str) {
        let cap = self.cap.unwrap_or(MAX_REPLAY_BYTES);
        while self.bytes + sz > cap
            && let Some(oldest) = self.events.front()
        {
            if self.base == 0 {
                tracing::warn!(
                    id,
                    "replay buffer cap reached; subscribers behind it miss log lines"
                );
            }
            self.bytes -= oldest.event.as_ref().map_or(0, event_size);
            self.events.pop_front();
            self.base += 1;
        }
    }

    /// The next step of the reader of the subscriber on `tx`.
    fn next(&mut self, tx: &EventTx, dropped: bool) -> Next {
        let start = self.start();
        let Some(sub) = self.subs.iter_mut().find(|s| s.tx.same_channel(tx)) else {
            return Next::End;
        };
        if let Some((at, events)) = &sub.declined
            && sub.next >= *at
        {
            return Next::Declined(events.clone());
        }
        if sub.next < self.base {
            if let Some(delivery) = &self.delivery
                && delivery.start <= sub.next
            {
                let i = sub.next - delivery.start;
                sub.next += 1;
                return Next::Cached(delivery.clone(), i);
            }
            let restarts = if sub.next < self.fresh {
                self.restarted.clone()
            } else {
                Vec::new()
            };
            sub.next = start;
            return Next::Missed(restarts);
        }
        loop {
            let i = sub.next;
            let Some(ev) = self.events.get(i - self.base) else {
                return if self.ended.is_some() || dropped {
                    Next::End
                } else {
                    Next::Wait
                };
            };
            sub.next += 1;
            // Published before it joined (a producer's attach
            // reconnecting): none of a run a fresh start replaced. The
            // latest fresh start's and each resume after go as published:
            // attach keeps a listener it holds.
            let replaced = matches!(ev.event, Some(attach_event::Event::RelayReady(_)))
                && i < sub.joined
                && self.last_fresh.is_some_and(|f| i < f);
            if !replaced {
                return Next::Send(ev.clone());
            }
        }
    }

    /// Where a subscriber behind the buffer goes on: at the delivery
    /// under way, read from the chunk cache, or else at the later of
    /// `base` and `fresh`.
    fn start(&self) -> usize {
        match &self.delivery {
            Some(delivery) if delivery.start < self.base => delivery.start,
            _ => self.base.max(self.fresh),
        }
    }
}

impl Replay {
    /// Append `ev` to the log and wake the readers; waits for no
    /// subscriber. At the cap the oldest events go: a subscriber that has
    /// not taken them is kept, behind the buffer.
    pub(in crate::hub) async fn publish(&self, ev: attach_event::Event) {
        let sz = event_size(&ev);
        if matches!(ev, attach_event::Event::Dispatched(_)) {
            self.told_waiting.store(0, Ordering::Relaxed);
        }
        let ev = AttachEvent { event: Some(ev) };
        let mut inner = self.shared.inner.lock().await;
        inner.make_room(sz, &self.shared.id);
        if let Some(attach_event::Event::OutputRestart(path)) = &ev.event {
            if !inner.restarted.contains(path) {
                inner.restarted.push(path.clone());
            }
            inner.delivery = None;
            inner.fresh = inner.base + inner.events.len() + 1;
        }
        inner.bytes += sz;
        if matches!(&ev.event, Some(attach_event::Event::RelayReady(r)) if r.fresh) {
            inner.last_fresh = Some(inner.base + inner.events.len());
        }
        inner.events.push_back(ev);
        drop(inner);
        self.shared.grew.notify_waiters();
    }

    /// Note the delivery whose events are published next. Its chunks
    /// stay pinned until a requeue, CATCH_UP_PIN after the build ends,
    /// or the Replay and its last reader are gone, whichever is first.
    pub(in crate::hub) async fn deliver(&self, mut delivery: Delivery) {
        let mut inner = self.shared.inner.lock().await;
        delivery.start = inner.base + inner.events.len();
        inner.delivery = Some(Arc::new(delivery));
    }

    /// Hold the log busy, as a publish or a reader does, until the guard
    /// drops (cef's tests lock the log itself: replay/hold.rs:25, :55).
    #[cfg(test)]
    pub(in crate::hub) async fn busy(&self) -> impl Sized + '_ {
        self.shared.inner.lock().await
    }

    #[cfg(test)]
    pub(in crate::hub) async fn subscribe(&self) -> mpsc::Receiver<Result<AttachEvent, Status>> {
        self.subscribe_as(true).await
    }

    /// A client subscribes, whose own Nix can build the key or not, with no
    /// number in the shadow's log.
    #[cfg(test)]
    pub(in crate::hub) async fn subscribe_as(
        &self,
        can_local: bool,
    ) -> mpsc::Receiver<Result<AttachEvent, Status>> {
        self.subscribe_named(can_local, None).await
    }

    /// The same of a client named `owner` (BuildRequest.client).
    #[cfg(test)]
    pub(in crate::hub) async fn subscribe_named(
        &self,
        can_local: bool,
        owner: Option<Arc<str>>,
    ) -> mpsc::Receiver<Result<AttachEvent, Status>> {
        let joined = self.join(can_local, owner, Client::untracked).await;
        joined.expect("a build answered before it was listed").0
    }

    /// The client `client` makes, named `owner`, joins the build, whose
    /// own Nix can build the key or not, unless its answer was decided
    /// (`decide`): then none is made, and the build is being unlisted.
    pub(in crate::hub) async fn join(
        &self,
        can_local: bool,
        owner: Option<Arc<str>>,
        client: impl FnOnce() -> Client,
    ) -> Option<(mpsc::Receiver<Result<AttachEvent, Status>>, Client)> {
        let mut inner = self.shared.inner.lock().await;
        if inner.closed {
            return None;
        }
        let client = client();
        self.hold.lock().unwrap().clientless = None;
        let late = inner.base > 0;
        if late {
            let (tx, rx) = mpsc::channel(SUB_CHANNEL_SLACK);
            let _ = tx.try_send(Ok(AttachEvent {
                event: Some(attach_event::Event::Log(TRUNCATED.into())),
            }));
            let (next, joined) = (inner.start(), inner.base + inner.events.len());
            tokio::spawn(read(self.shared.clone(), tx.clone(), late));
            inner.subs.push(Sub {
                tx,
                next,
                joined,
                can_local,
                owner,
                client: client.id,
                declined: None,
            });
            return Some((rx, client));
        }
        // Enough capacity for the whole backlog plus live slack (and
        // one error slot), so the snapshot below cannot drop events.
        let (tx, rx) = mpsc::channel(inner.events.len() + SUB_CHANNEL_SLACK);
        for (i, ev) in inner.events.iter().enumerate() {
            // A producer's attach reconnecting: none of a run a fresh
            // start replaced. The latest fresh start's and each resume
            // after go as published: attach keeps a listener it holds.
            let replaced = matches!(ev.event, Some(attach_event::Event::RelayReady(_)))
                && inner.last_fresh.is_some_and(|f| i < f);
            if !replaced {
                let _ = tx.try_send(Ok(ev.clone()));
            }
        }
        if inner.ended.is_some() {
            // Finished without a verdict in the backlog (e.g. the job
            // was dropped as abandoned between the dedupe lookup and
            // this subscribe): an error beats a silently empty stream.
            if inner.events.iter().any(is_verdict) {
                caught_up(&self.shared.id, inner.ended);
            } else {
                let _ = tx.try_send(Err(Status::unavailable(
                    "build is no longer in flight; resubmit",
                )));
            }
        } else {
            let next = inner.events.len();
            tokio::spawn(read(self.shared.clone(), tx.clone(), late));
            inner.subs.push(Sub {
                tx,
                next,
                joined: next,
                can_local,
                owner,
                client: client.id,
                declined: None,
            });
        }
        Some((rx, client))
    }

    /// Decide the build's answer at this instant: each client still
    /// listening whose own Nix can build the key, if `local`, is declined:
    /// its reader sends it the log so far, then `events`, and ends its
    /// stream; the others listen on. No client joins after it (`join`),
    /// unless `keep` and others listen: one that comes later starts a build
    /// of its own. When no other is left, `events` are published as the
    /// build's own, as a decline of every client was. How many were
    /// declined, and how many others still listen.
    pub(in crate::hub) async fn decide(
        &self,
        events: Vec<attach_event::Event>,
        local: bool,
        keep: bool,
        decided: impl FnOnce(&[sem::Client], usize),
    ) -> (usize, usize) {
        let mut inner = self.shared.inner.lock().await;
        let builds_it = |s: &&Sub| local && s.can_local;
        let waiting = inner.subs.iter().filter(|s| s.waits()).filter(|s| !builds_it(s));
        let waiting = waiting.count();
        let declined = inner.subs.iter().filter(|s| s.waits()).filter(builds_it);
        let declined: Vec<_> = declined.map(|s| s.client).collect();
        // Who was declined, and how many wait, before any client is told.
        decided(&declined, waiting);
        let declined = declined.len();
        inner.closed = !(keep && waiting > 0);
        if waiting == 0 {
            drop(inner);
            for ev in events {
                self.publish(ev).await;
            }
            return (declined, 0);
        }
        let events: Vec<_> = (events.into_iter())
            .map(|e| AttachEvent { event: Some(e) })
            .collect();
        let (at, events) = (inner.base + inner.events.len(), Arc::new(events));
        for sub in &mut inner.subs {
            if sub.waits() && local && sub.can_local {
                sub.declined = Some((at, events.clone()));
            }
        }
        drop(inner);
        self.shared.grew.notify_waiters();
        (declined, waiting)
    }

    /// Tell the clients the build waits for `wait`, once until it is
    /// dispatched. True if this call told them.
    pub(in crate::hub) async fn tell_waiting(&self, wait: Wait, note: String) -> bool {
        let bit = wait as u8;
        if self.told_waiting.fetch_or(bit, Ordering::Relaxed) & bit != 0 {
            return false;
        }
        self.publish(attach_event::Event::Log(note.into_bytes()))
            .await;
        true
    }

    /// Close all subscriber streams, each after the rest of the log.
    pub(in crate::hub) async fn finish(&self) {
        let mut inner = self.shared.inner.lock().await;
        inner.ended.get_or_insert_with(Instant::now);
        if let Some(kept) = &inner.delivery {
            tokio::spawn(delivery::unpin_after(Arc::downgrade(kept)));
        }
        drop(inner);
        self.shared.grew.notify_waiters();
    }

    /// Any attach client still listening? Subscribers whose stream was
    /// dropped, or that were declined, count as gone even before their
    /// reader leaves.
    pub(in crate::hub) async fn has_subscribers(&self) -> bool {
        let inner = self.shared.inner.lock().await;
        inner.subs.iter().any(Sub::waits)
    }

    /// The clients still listening, each name once; those whose request
    /// named none are one client, None.
    pub(in crate::hub) async fn owners(&self) -> Vec<Option<Arc<str>>> {
        let inner = self.shared.inner.lock().await;
        let open = inner.subs.iter().filter(|s| s.waits());
        let names: BTreeSet<_> = open.map(|s| s.owner.clone()).collect();
        names.into_iter().collect()
    }

    /// Note whether the build has a client at the check at `now`: it has
    /// had none since the first check that found none, across
    /// dispatches, until a client subscribes again (clientless).
    pub(in crate::hub) fn checked(&self, has_client: bool, now: Instant) {
        let mut h = self.hold.lock().unwrap();
        if has_client {
            h.clientless = None;
        } else {
            h.clientless.get_or_insert(now);
        }
    }

    /// Since when the build has had no client, as of the latest check.
    pub(in crate::hub) fn clientless(&self) -> Option<Instant> {
        self.hold.lock().unwrap().clientless
    }

    /// When the build's current run started, as of its dispatch at `now`:
    /// a resume keeps the run, a fresh dispatch starts one.
    pub(in crate::hub) fn run_since(&self, resumed: bool, now: Instant) -> Instant {
        let mut h = self.hold.lock().unwrap();
        match h.run {
            Some(run) if resumed => run,
            _ => *h.run.insert(now),
        }
    }
}

impl Drop for Replay {
    fn drop(&mut self) {
        self.shared.dropped.store(true, Ordering::Relaxed);
        self.shared.grew.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::Instant;
    use tonic::Code;

    use super::*;
    use crate::proto::RelayReady;

    type Rx = mpsc::Receiver<Result<AttachEvent, Status>>;

    /// More events than a subscriber's channel takes.
    const N: usize = SUB_CHANNEL_SLACK + 20;
    /// A client's pause just short of a stall.
    const SLOW: Duration = SUB_STALL.saturating_sub(Duration::from_secs(1));
    /// How many of the tests' events the buffer of `capped` holds.
    const KEPT: usize = 4;

    fn log(i: usize) -> attach_event::Event {
        attach_event::Event::Log(i.to_be_bytes().to_vec())
    }

    fn capped() -> Arc<Replay> {
        let replay = Replay::default();
        replay.shared.inner.try_lock().unwrap().cap = Some(KEPT * event_size(&log(0)));
        Arc::new(replay)
    }

    async fn publish(replay: Arc<Replay>, n: usize) {
        for i in 0..n {
            replay.publish(log(i)).await;
        }
    }

    /// What a client reads next: the number of a log event or the code
    /// of a status; None at the stream's end.
    async fn recv(rx: &mut Rx) -> Option<Result<usize, Code>> {
        let ev = match rx.recv().await? {
            Ok(ev) => ev,
            Err(status) => return Some(Err(status.code())),
        };
        let Some(attach_event::Event::Log(d)) = ev.event else {
            panic!("not a log event");
        };
        Some(Ok(usize::from_be_bytes(d.try_into().unwrap())))
    }

    /// Fail `test` once nothing in it can move any more: the paused
    /// clock then runs to this bound, where a wait would never end.
    pub(super) async fn bounded(test: impl Future<Output = ()>) {
        let bound = Duration::from_hours(1);
        assert!(tokio::time::timeout(bound, test).await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn publish_waits_for_no_subscriber_below_the_cap() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let _stuck = replay.subscribe().await;
            let start = Instant::now();
            publish(replay, N).await;
            assert_eq!(start.elapsed(), Duration::ZERO);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_does_not_read_delays_no_other() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let _stuck = replay.subscribe().await;
            let mut rx = replay.subscribe().await;
            let start = Instant::now();
            let publisher = tokio::spawn(publish(replay.clone(), N));
            for i in 0..N {
                assert_eq!(recv(&mut rx).await, Some(Ok(i)));
            }
            assert_eq!(start.elapsed(), Duration::ZERO);
            publisher.await.unwrap();
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn at_the_cap_publish_waits_for_no_subscriber_that_stopped_reading() {
        let test = async {
            let replay = capped();
            let _stuck = replay.subscribe().await;
            let start = Instant::now();
            publish(replay.clone(), N).await;
            assert_eq!(start.elapsed(), Duration::ZERO, "publish waited");
            let inner = replay.shared.inner.lock().await;
            let kept = (inner.events.len(), inner.bytes);
            assert_eq!(kept, (KEPT, KEPT * event_size(&log(0))));
            assert_eq!(inner.subs.len(), 1);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_the_cap_overtakes_is_kept_behind_and_told_once_per_gap() {
        let test = async {
            let replay = capped();
            let mut stuck = replay.subscribe().await;
            publish(replay.clone(), N).await;
            replay.finish().await;
            let note = Some(attach_event::Event::Log(TRUNCATED.into()));
            let (mut read, mut told, mut gap) = (Vec::new(), 0, false);
            while let Some(ev) = stuck.recv().await {
                match ev.unwrap().event {
                    ev if ev == note => {
                        assert!(!gap, "told twice of one gap");
                        (told, gap) = (told + 1, true);
                    }
                    Some(attach_event::Event::Log(d)) => {
                        read.push(usize::from_be_bytes(d.try_into().unwrap()));
                        gap = false;
                    }
                    ev => panic!("{ev:?}"),
                }
            }
            assert!(told > 0, "not kept behind");
            assert!(read.is_sorted_by(|a, b| a < b), "{read:?}");
            let kept: Vec<usize> = (N - KEPT..N).collect();
            assert!(read.ends_with(&kept), "{read:?}");
        };
        bounded(test).await;
    }

    /// Two subscribers, one from the start and one that joined after the
    /// first event, each having read the two events of the log.
    async fn two_caught_up(replay: &Replay) -> [Rx; 2] {
        let mut early = replay.subscribe().await;
        replay.publish(log(0)).await;
        let mut late = replay.subscribe().await;
        replay.publish(log(1)).await;
        for rx in [&mut early, &mut late] {
            assert_eq!(recv(rx).await, Some(Ok(0)));
            assert_eq!(recv(rx).await, Some(Ok(1)));
        }
        [early, late]
    }

    #[tokio::test(start_paused = true)]
    async fn finish_closes_the_streams() {
        let test = async {
            let replay = Replay::default();
            let [mut early, mut late] = two_caught_up(&replay).await;
            replay.finish().await;
            assert_eq!(recv(&mut early).await, None);
            assert_eq!(recv(&mut late).await, None);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_replay_closes_the_streams() {
        let test = async {
            let replay = Replay::default();
            let [mut early, mut late] = two_caught_up(&replay).await;
            drop(replay);
            assert_eq!(recv(&mut early).await, None);
            assert_eq!(recv(&mut late).await, None);
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn the_streams_close_after_the_rest_of_the_log() {
        let test = async {
            let [finished, dropped] = [Replay::default(), Replay::default()];
            let mut streams = Vec::from(two_caught_up(&finished).await);
            streams.extend(two_caught_up(&dropped).await);
            // One more event, which no reader has taken when the log ends.
            finished.publish(log(2)).await;
            dropped.publish(log(2)).await;
            finished.finish().await;
            drop(dropped);
            for rx in &mut streams {
                assert_eq!(recv(rx).await, Some(Ok(2)));
                assert_eq!(recv(rx).await, None);
            }
        };
        bounded(test).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscriber_that_stopped_reading_keeps_a_dropped_replay_for_a_minute() {
        let test = async {
            let replay = Arc::new(Replay::default());
            let buffer = Arc::downgrade(&replay.shared);
            let mut stuck = replay.subscribe().await;
            publish(replay, N).await;
            tokio::time::sleep(SLOW).await;
            assert!(buffer.upgrade().is_some());
            tokio::time::sleep(SUB_STALL).await;
            assert!(buffer.upgrade().is_none());
            for i in 0..SUB_CHANNEL_SLACK {
                assert_eq!(recv(&mut stuck).await, Some(Ok(i)));
            }
            assert_eq!(recv(&mut stuck).await, None);
        };
        bounded(test).await;
    }

    /// A client that comes after the build's answer was decided does not
    /// join it; one that comes while some wait on past a loss cap does.
    #[tokio::test]
    async fn a_client_joining_after_the_decision_is_turned_away() {
        let kept = Replay::default();
        let _waiting = kept.subscribe_as(false).await;
        let answer = kept.decide(Vec::new(), true, true, |_, _| {}).await;
        assert_eq!(answer, (0, 1));
        assert!(
            kept.join(true, None, Client::untracked).await.is_some(),
            "turned away while kept"
        );
        let decided = Replay::default();
        let _waiting = decided.subscribe_as(false).await;
        let answer = decided.decide(Vec::new(), true, false, |_, _| {}).await;
        assert_eq!(answer, (0, 1));
        assert!(
            decided
                .join(true, None, || unreachable!("a client made after the decision"))
                .await
                .is_none(),
            "joined after its answer"
        );
    }

    /// A build's clients are those still listening, each name once, the
    /// unnamed as one.
    #[tokio::test]
    async fn the_owners_are_the_clients_still_listening() {
        let replay = Replay::default();
        let a: Option<Arc<str>> = Some("a".into());
        let _a = replay.subscribe_named(true, a.clone()).await;
        let _again = replay.subscribe_named(true, a.clone()).await;
        let gone = replay.subscribe_named(true, Some("b".into())).await;
        let _unnamed = replay.subscribe().await;
        drop(gone);
        assert_eq!(replay.owners().await, [None, a]);
    }

    /// Who was declined is heard before any client is told, whether others
    /// wait on or not. A client is told under the log's lock and its
    /// reader sends it later, so the decision is heard while decide holds
    /// that lock. (The reader's send is awaited, 10 s at most.)
    #[tokio::test]
    async fn the_decision_is_heard_before_any_client_is_told() {
        for others in [false, true] {
            let replay = Replay::default();
            let mut declined = replay.subscribe_as(true).await;
            let _waiting = if others {
                Some(replay.subscribe_as(false).await)
            } else {
                None
            };
            let told = vec![attach_event::Event::Log(b"declined".to_vec())];
            let heard = |_: &[sem::Client], _| {
                assert!(declined.try_recv().is_err(), "told first, others {others}");
                let open = replay.shared.inner.try_lock().is_ok();
                assert!(!open, "told first, others {others}");
            };
            replay.decide(told, true, false, heard).await;
            let told = tokio::time::timeout(Duration::from_secs(10), declined.recv()).await;
            assert!(
                matches!(told, Ok(Some(Ok(_)))),
                "never told, others {others}"
            );
        }
    }

    /// A producer's attach that joins again (reconnecting) is told only
    /// the latest fresh start's RelayReady and each resume's after it:
    /// none of a run a fresh start replaced. Other events go as published.
    #[tokio::test]
    async fn a_rejoining_client_gets_no_relay_ready_of_a_replaced_run() {
        let ready = |t: u8, fresh| {
            let handoff_token = vec![t; 16];
            attach_event::Event::RelayReady(RelayReady {
                handoff_token,
                fresh,
            })
        };
        let replay = Replay::default();
        let published = [
            ready(1, true),
            ready(2, false),
            attach_event::Event::Log(b"x".to_vec()),
            ready(3, true),
            ready(4, false),
        ];
        for ev in published.clone() {
            replay.publish(ev).await;
        }
        let joined = replay.join(true, None, Client::untracked).await;
        let (mut rx, _) = joined.expect("turned away");
        let mut told = Vec::new();
        while let Ok(Ok(ev)) = rx.try_recv() {
            told.extend(ev.event);
        }
        let want = published[2..].to_vec();
        assert_eq!(told, want, "a rejoining client's backlog");
    }
}
