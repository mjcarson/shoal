//! The loop's inbox by latency level ([F174](../../../../docs/src/features/latency-levels-in-the-shard.md))
//!
//! A shard's mesh is one channel, which every connection, peer lane, task and shard of the node sends to. The loop
//! moves what that channel holds into a queue a level at each turn, all on its own thread, and handles the head of
//! the highest level that holds a message: System, then Critical, then Standard, then Bulk. A lower level is never
//! starved: once its head has waited behind higher levels for a bound, the loop takes it ahead of them, as the second
//! inbox takes a step ahead of a waiting message ([`super::idle`]). Where each message waits is
//! [`ServerMsg::placement`]'s to say.
//!
//! # Invariants
//!
//! **Only the loop fills or drains this**, so it is a plain set of queues on the shard and no receive is ever raced
//! against another (`shoal-channel/tests/no_raced_receives.rs`).
//!
//! **Within a level, messages are taken in the order they came.** A message of a higher level may be taken ahead of an
//! older one of a lower level, which is the point; nothing else is reordered.
//!
//! **A fence follows every older message its connection sent.** A client's cancel bounds its bundles by the attempts
//! minted when it is handled, and its connection's end drops the principal every bundle is judged by, so either one
//! handled ahead of an older bundle of the same connection would miss it or let it through unjudged. A fence is queued
//! at the lowest level its connection used, behind that level's older messages, and is taken only once no older
//! message waits at a higher level.
//!
//! **A connection's opening is never held here.** The loop handles a `NewClient` the moment it drains one, since a
//! lower level's bound may take a message ahead of a higher level's, and a bundle handled before its connection's
//! opening would be judged by no grant. Everything the connection sends comes after its opening in the channel, so
//! nothing it sends is drained before it.
//!
//! **No client's message is System.** Only the node itself and its members send System messages, so no client can
//! put a message ahead of every request.
//!
//! **The messages held here are counted where every shard reads them**, so the admission bound a shard judges another
//! shard's queue by sees what the loop has drained as well as what its channel still holds
//! ([Resolved #15](../../../../docs/src/appendix/resolved/shard-mesh-admission.md)).

use std::cell::Cell;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kanal::AsyncSender;

use crate::server::database::ShoalDatabase;
use crate::server::messages::ServerMsg;
use crate::shared::levels::LatencyLevel;

use super::idle::{FORCED_DUTY, FORCED_EVERY};

/// The levels the loop orders its messages by: the three a request names, and System above them
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum QueueLevel {
    /// The control plane, membership, replication and a peer's link: never named by a request and never sent by a
    /// client, and ahead of every request, so no load holds a lease or a vote
    System = 0,
    /// A request that named Critical, from a principal that may
    Critical = 1,
    /// Today's foreground, and everything the loop does that names no level
    Standard = 2,
    /// Whatever the others leave, guaranteed a message within a bound
    Bulk = 3,
}

impl QueueLevel {
    /// The number of levels, the length of the inbox's queues
    pub const COUNT: usize = 4;

    /// Every level from the highest to the lowest
    pub const ALL: [QueueLevel; QueueLevel::COUNT] =
        [QueueLevel::System, QueueLevel::Critical, QueueLevel::Standard, QueueLevel::Bulk];

    /// The queue a request's level is ordered in
    ///
    /// # Arguments
    ///
    /// * `level` - The level the request runs at
    #[must_use]
    pub const fn of(level: LatencyLevel) -> Self {
        match level {
            LatencyLevel::Critical => QueueLevel::Critical,
            LatencyLevel::Standard => QueueLevel::Standard,
            LatencyLevel::Bulk => QueueLevel::Bulk,
        }
    }

    /// The level a request names that this queue orders, none for System's, which no request names
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    #[must_use]
    pub const fn request_level(self) -> Option<LatencyLevel> {
        match self {
            QueueLevel::System => None,
            QueueLevel::Critical => Some(LatencyLevel::Critical),
            QueueLevel::Standard => Some(LatencyLevel::Standard),
            QueueLevel::Bulk => Some(LatencyLevel::Bulk),
        }
    }

    /// The name a figure and a log line give this level
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            QueueLevel::System => "system",
            QueueLevel::Critical => "critical",
            QueueLevel::Standard => "standard",
            QueueLevel::Bulk => "bulk",
        }
    }
}

/// Where a message waits in the inbox
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// In its level's queue, taken in turn
    At(QueueLevel),
    /// In its level's queue as a fence: taken only once no older message waits at a higher level
    Fence(QueueLevel),
}

impl Placement {
    /// The level this placement queues a message at
    #[must_use]
    pub const fn level(self) -> QueueLevel {
        match self {
            Placement::At(level) | Placement::Fence(level) => level,
        }
    }
}

/// A message held in the inbox, with when it arrived beside every other
#[derive(Debug)]
struct Held<M> {
    /// Its place in the order every message was drained in
    seq: u64,
    /// Whether it is a fence
    fence: bool,
    /// The message
    msg: M,
}

/// A level's clock for its bound: how long its head has waited behind a higher level, and what its last forced
/// message held the loop for
#[derive(Debug, Clone, Copy, Default)]
struct Bound {
    /// When the loop first took a higher message while this level's head waited, if it has since this level last
    /// gave up a message
    passed_since: Option<Instant>,
    /// How long the last message this level gave up ahead of a higher one held the loop
    last_held: Duration,
}

impl Bound {
    /// Whether a head that has waited since `since` is due a turn ahead of the higher levels
    ///
    /// No sooner than [`FORCED_EVERY`] after it was first passed over, nor than [`FORCED_DUTY`] times the last
    /// forced message's hold, so forced messages take at most a fiftieth of a loop that is never short of higher work.
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    fn due(&self, now: Instant) -> bool {
        // a head never passed over is due nothing: the level is taken in turn
        let Some(since) = self.passed_since else {
            return false;
        };
        // a bound since then, and the duty the last forced hold allows
        let wait = FORCED_EVERY.max(self.last_held * FORCED_DUTY);
        now.saturating_duration_since(since) >= wait
    }
}

/// How a message was taken from the inbox
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Taken {
    /// The level it was taken from
    pub level: QueueLevel,
    /// Whether it was taken ahead of a message of a higher level, by its level's bound
    pub forced: bool,
}

/// The loop's messages by level, drained from its mesh at each turn
#[derive(Debug)]
pub struct LeveledInbox<M> {
    /// A queue a level, from System to Bulk, each in the order its messages were drained
    queues: [VecDeque<Held<M>>; QueueLevel::COUNT],
    /// Each level's bound, of which System's is never read
    bounds: [Bound; QueueLevel::COUNT],
    /// The next message's place in the order every message was drained in
    next_seq: u64,
    /// How many messages every queue holds together
    len: usize,
    /// The same count, where every shard of the node reads it beside this shard's channel's length
    shared: Arc<AtomicUsize>,
    /// The messages taken after waiting here, a count a level a request names, Critical's first
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    held: [u64; LatencyLevel::ALL.len()],
    /// Of them, those taken ahead of a higher level's by their level's bound, a count a level (F180)
    forced: [u64; LatencyLevel::ALL.len()],
}

impl<M> LeveledInbox<M> {
    /// An empty inbox, counting what it holds where the node's shards read it
    ///
    /// # Arguments
    ///
    /// * `shared` - The count every shard reads this shard's held messages by
    #[must_use]
    pub fn new(shared: Arc<AtomicUsize>) -> Self {
        LeveledInbox {
            queues: Default::default(),
            bounds: [Bound::default(); QueueLevel::COUNT],
            next_seq: 0,
            len: 0,
            shared,
            held: [0; LatencyLevel::ALL.len()],
            forced: [0; LatencyLevel::ALL.len()],
        }
    }

    /// The messages of each level a request names taken after waiting here, and of them those taken ahead of a higher
    /// level's by their bound, each Critical's first; a message that came alone is taken as it came and never held
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    #[must_use]
    pub fn held(&self) -> ([u64; LatencyLevel::ALL.len()], [u64; LatencyLevel::ALL.len()]) {
        (self.held, self.forced)
    }

    /// Whether no message is held, which is all the loop asks while every message is Standard: one length check
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Hold a message behind every other of its level
    ///
    /// # Arguments
    ///
    /// * `msg` - The message
    /// * `placement` - Where it waits
    pub fn push(&mut self, msg: M, placement: Placement) {
        // its place among every message drained
        let seq = self.next_seq;
        self.next_seq += 1;
        let (level, fence) = match placement {
            Placement::At(level) => (level, false),
            Placement::Fence(level) => (level, true),
        };
        self.queues[level as usize].push_back(Held { seq, fence, msg });
        // counted here and where every shard reads it
        self.len += 1;
        self.shared.fetch_add(1, Ordering::Relaxed);
    }

    /// Whether the head of a level may be taken now: anything but a fence may, and a fence once no older message
    /// waits at a higher level
    ///
    /// # Arguments
    ///
    /// * `level` - The level whose head is asked about
    fn head_free(&self, level: usize) -> bool {
        // an empty level has nothing to take
        let Some(head) = self.queues[level].front() else {
            return false;
        };
        // a message that is no fence is taken in turn
        if !head.fence {
            return true;
        }
        // a fence waits for every older message above it; each queue is in drain order, so its head is its oldest
        self.queues[..level]
            .iter()
            .all(|queue| queue.front().is_none_or(|above| above.seq > head.seq))
    }

    /// Take the next message: the head of the highest level holding one, or a lower level's head whose bound is due
    ///
    /// The clock is read only while two levels hold messages at once, so a loop of Standard work alone reads none.
    ///
    /// # Arguments
    ///
    /// * `now` - Reads the time now, called only if a bound has to be judged
    pub fn pop(&mut self, now: impl FnOnce() -> Instant) -> Option<(M, Taken)> {
        // the highest level holding a message, whose head is free since nothing older waits above it
        let top = self.queues.iter().position(|queue| !queue.is_empty())?;
        // a lower level whose head has waited its bound is taken ahead of it, the highest such first
        let mut chosen = top;
        let mut forced = false;
        let mut clock: Option<Instant> = None;
        let mut now = Some(now);
        for lower in (top + 1)..QueueLevel::COUNT {
            if self.queues[lower].is_empty() {
                continue;
            }
            // read the clock once, the first time a level waits behind another
            let at = *clock.get_or_insert_with(|| (now.take().expect("the clock is read once"))());
            // a head passed over for the first time starts its bound's clock now
            let bound = &mut self.bounds[lower];
            if bound.passed_since.is_none() {
                bound.passed_since = Some(at);
                continue;
            }
            if !forced && bound.due(at) && self.head_free(lower) {
                chosen = lower;
                forced = true;
            }
        }
        // the message, its level's clock reset for the head behind it
        let held = self.queues[chosen].pop_front().expect("a level that holds a message");
        self.bounds[chosen].passed_since = None;
        self.len -= 1;
        self.shared.fetch_sub(1, Ordering::Relaxed);
        // counted at the level a request named, System's never (F180)
        if let Some(level) = QueueLevel::ALL[chosen].request_level() {
            self.held[level.index()] += 1;
            self.forced[level.index()] += u64::from(forced);
        }
        Some((
            held.msg,
            Taken {
                level: QueueLevel::ALL[chosen],
                forced,
            },
        ))
    }

    /// Note how long a message taken ahead of a higher level held the loop, which spaces that level's next forced one
    ///
    /// # Arguments
    ///
    /// * `taken` - How the message was taken
    /// * `held` - How long it held the loop
    pub fn ran(&mut self, taken: Taken, held: Duration) {
        // only a forced message moves its level's duty
        if taken.forced {
            self.bounds[taken.level as usize].last_held = held;
        }
    }
}

/// The lowest level a connection's messages wait at, which its fences wait behind
///
/// Critical while it sent nothing lower: a fence at Critical still waits for every older System message above it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Lowest(QueueLevel);

impl Default for Lowest {
    /// A connection that has sent nothing
    fn default() -> Self {
        Lowest(QueueLevel::Critical)
    }
}

impl Lowest {
    /// Note where one more of the connection's messages waits
    ///
    /// # Arguments
    ///
    /// * `placement` - Where it waits
    pub fn saw(&mut self, placement: Placement) {
        // a lower level is a larger one
        self.0 = self.0.max(placement.level());
    }

    /// The level the connection's fences wait behind
    #[must_use]
    pub const fn behind(self) -> LatencyLevel {
        match self.0 {
            QueueLevel::System | QueueLevel::Critical => LatencyLevel::Critical,
            QueueLevel::Standard => LatencyLevel::Standard,
            QueueLevel::Bulk => LatencyLevel::Bulk,
        }
    }
}

/// A client connection's way into its shard's channel, which keeps the lowest level its messages wait at
///
/// Every message a connection's read relay sends goes through this, so the cancel it reads and the end it comes to are
/// fenced behind every message it sent before them
/// ([F174](../../../../docs/src/features/latency-levels-in-the-shard.md)).
pub(crate) struct RelayTx<S: ShoalDatabase> {
    /// The channel of the shard coordinating the connection
    tx: AsyncSender<ServerMsg<S>>,
    /// Whether the connection's principal may name Critical, judged at its handshake as its shard judges it
    critical: bool,
    /// The lowest level any message it sent waits at
    lowest: Cell<Lowest>,
}

impl<S: ShoalDatabase> RelayTx<S> {
    /// A connection's way into its shard, which has sent nothing yet
    ///
    /// # Arguments
    ///
    /// * `tx` - The channel of the shard coordinating the connection
    /// * `critical` - Whether its principal may name Critical
    pub(crate) fn new(tx: AsyncSender<ServerMsg<S>>, critical: bool) -> Self {
        RelayTx {
            tx,
            critical,
            lowest: Cell::new(Lowest::default()),
        }
    }

    /// Send a message to the shard, noting where it will wait there
    ///
    /// # Arguments
    ///
    /// * `msg` - The message
    ///
    /// # Errors
    ///
    /// The shard's channel is gone.
    pub(crate) async fn send(&self, msg: ServerMsg<S>) -> Result<(), kanal::SendError> {
        // where it will wait, judged as its shard judges it, by the same judgment of its principal
        let placement = msg.placement(|_| self.critical);
        let mut lowest = self.lowest.get();
        lowest.saw(placement);
        self.lowest.set(lowest);
        self.tx.send(msg).await
    }

    /// The level the connection's fences wait behind: the lowest any message it sent so far waits at
    #[must_use]
    pub(crate) fn behind(&self) -> LatencyLevel {
        self.lowest.get().behind()
    }
}

#[cfg(test)]
mod tests {
    use super::{LeveledInbox, Lowest, Placement, QueueLevel, Taken, FORCED_DUTY, FORCED_EVERY};
    use crate::shared::levels::LatencyLevel;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// An inbox counting into a count the test reads
    fn inbox() -> (LeveledInbox<&'static str>, Arc<AtomicUsize>) {
        let shared = Arc::new(AtomicUsize::new(0));
        (LeveledInbox::new(shared.clone()), shared)
    }

    /// Take every held message at one time, as names
    fn take_all(inbox: &mut LeveledInbox<&'static str>, at: Instant) -> Vec<&'static str> {
        std::iter::from_fn(|| inbox.pop(|| at).map(|(msg, _)| msg)).collect()
    }

    /// The highest level holding a message is taken first, each level in the order it came, and System ahead of all
    #[test]
    fn the_highest_level_is_taken_first_and_each_in_order() {
        let (mut inbox, _) = inbox();
        let now = Instant::now();
        inbox.push("bulk-1", Placement::At(QueueLevel::Bulk));
        inbox.push("standard-1", Placement::At(QueueLevel::Standard));
        inbox.push("critical-1", Placement::At(QueueLevel::Critical));
        inbox.push("standard-2", Placement::At(QueueLevel::Standard));
        inbox.push("system-1", Placement::At(QueueLevel::System));
        inbox.push("critical-2", Placement::At(QueueLevel::Critical));
        assert_eq!(
            take_all(&mut inbox, now),
            ["system-1", "critical-1", "critical-2", "standard-1", "standard-2", "bulk-1"]
        );
        assert!(inbox.is_empty());
    }

    /// A message the loop takes is no longer counted where the node's shards judge this shard's queue
    #[test]
    fn what_the_inbox_holds_is_counted_where_every_shard_reads_it() {
        let (mut inbox, shared) = inbox();
        for _ in 0..5 {
            inbox.push("standard", Placement::At(QueueLevel::Standard));
        }
        inbox.push("bulk", Placement::At(QueueLevel::Bulk));
        assert_eq!(shared.load(Ordering::Relaxed), 6);
        inbox.pop(Instant::now);
        assert_eq!(shared.load(Ordering::Relaxed), 5);
        // and once every one is taken, nothing is counted
        assert_eq!(take_all(&mut inbox, Instant::now()).len(), 5);
        assert_eq!(shared.load(Ordering::Relaxed), 0);
        assert!(inbox.is_empty());
    }

    /// A lower level whose head has waited behind a steady higher one is taken ahead of it once its bound is due: never
    /// sooner than ten milliseconds after it was first passed over, nor than fifty times its last forced hold
    #[test]
    fn a_lower_level_is_taken_within_its_bound_under_a_steady_higher_one() {
        let (mut inbox, _) = inbox();
        let start = Instant::now();
        inbox.push("bulk-1", Placement::At(QueueLevel::Bulk));
        inbox.push("bulk-2", Placement::At(QueueLevel::Bulk));
        // a steady Standard load: one waits every time the loop takes one
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        let (msg, taken) = inbox.pop(|| start).unwrap();
        assert_eq!((msg, taken.forced), ("standard", false), "the first pass starts Bulk's clock");
        // within the bound the higher level goes on being taken
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        let (msg, _) = inbox.pop(|| start + FORCED_EVERY / 2).unwrap();
        assert_eq!(msg, "standard");
        // once the bound is due, Bulk's head is taken ahead of the waiting Standard message
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        let at = start + FORCED_EVERY;
        let (msg, taken) = inbox.pop(|| at).unwrap();
        assert_eq!((msg, taken), ("bulk-1", Taken { level: QueueLevel::Bulk, forced: true }));
        // one that held the loop 4 ms spaces the next fifty holds apart, 200 ms, from when its successor is passed over
        inbox.ran(taken, Duration::from_millis(4));
        let (msg, _) = inbox.pop(|| at).unwrap();
        assert_eq!(msg, "standard", "the next pass starts bulk-2's clock");
        for step in [Duration::from_millis(10), Duration::from_millis(199)] {
            inbox.push("standard", Placement::At(QueueLevel::Standard));
            let (msg, _) = inbox.pop(|| at + step).unwrap();
            assert_eq!(msg, "standard", "{step:?} after it was passed over");
        }
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        let (msg, taken) = inbox.pop(|| at + Duration::from_millis(4) * FORCED_DUTY).unwrap();
        assert_eq!((msg, taken.forced), ("bulk-2", true));
        // with nothing above it a level is taken in turn, forced by nothing
        let (msg, taken) = inbox.pop(|| at + Duration::from_secs(1)).unwrap();
        assert_eq!((msg, taken.forced), ("standard", false));
        assert!(inbox.is_empty());
    }

    /// Standard waits its bound behind a steady Critical one, and Bulk behind both, each on its own clock
    #[test]
    fn each_lower_level_keeps_its_own_bound() {
        let (mut inbox, _) = inbox();
        let start = Instant::now();
        inbox.push("standard-1", Placement::At(QueueLevel::Standard));
        inbox.push("bulk-1", Placement::At(QueueLevel::Bulk));
        // Critical steady: both lower levels are passed over and start their clocks
        inbox.push("critical", Placement::At(QueueLevel::Critical));
        assert_eq!(inbox.pop(|| start).unwrap().0, "critical");
        // both due at once: the higher of them first, then the other at the next turn
        inbox.push("critical", Placement::At(QueueLevel::Critical));
        assert_eq!(inbox.pop(|| start + FORCED_EVERY).unwrap().0, "standard-1");
        inbox.push("critical", Placement::At(QueueLevel::Critical));
        assert_eq!(inbox.pop(|| start + FORCED_EVERY).unwrap().0, "bulk-1");
        assert_eq!(take_all(&mut inbox, start + FORCED_EVERY), ["critical", "critical"]);
    }

    /// A connection's fence follows every older message it sent, at its own level by order and at a higher level by
    /// waiting for it, and is never forced ahead of one
    #[test]
    fn a_fence_follows_every_older_message() {
        let (mut inbox, _) = inbox();
        let start = Instant::now();
        // a connection sent a Critical bundle and Bulk ones, then went away: its end is fenced at Bulk
        inbox.push("critical-bundle", Placement::At(QueueLevel::Critical));
        inbox.push("bulk-bundle", Placement::At(QueueLevel::Bulk));
        inbox.push("client-gone", Placement::Fence(QueueLevel::Bulk));
        // a steady Standard load from another connection, which arrived before the fence
        inbox.push("standard-1", Placement::At(QueueLevel::Standard));
        assert_eq!(inbox.pop(|| start).unwrap().0, "critical-bundle");
        assert_eq!(inbox.pop(|| start).unwrap().0, "standard-1", "Bulk's clock starts");
        // the bound takes the Bulk bundle ahead of a newer Standard message, and the fence behind it
        inbox.push("standard-2", Placement::At(QueueLevel::Standard));
        assert_eq!(inbox.pop(|| start + FORCED_EVERY).unwrap().0, "bulk-bundle");
        assert_eq!(inbox.pop(|| start + FORCED_EVERY).unwrap().0, "standard-2");
        assert_eq!(inbox.pop(|| start + FORCED_EVERY).unwrap().0, "client-gone");
        // a fence whose bound is due waits while an older message is still held above it
        inbox.push("standard-old", Placement::At(QueueLevel::Standard));
        inbox.push("cancel", Placement::Fence(QueueLevel::Bulk));
        inbox.push("critical", Placement::At(QueueLevel::Critical));
        let later = start + Duration::from_secs(1);
        assert_eq!(inbox.pop(|| later).unwrap().0, "critical", "the fence's clock starts");
        let (msg, taken) = inbox.pop(|| later + FORCED_EVERY).unwrap();
        assert_eq!((msg, taken.forced), ("standard-old", false), "a due fence is not forced past an older message");
        assert_eq!(inbox.pop(|| later + FORCED_EVERY).unwrap().0, "cancel");
        assert!(inbox.is_empty());
    }

    /// A connection's fences wait behind the lowest level any message it sent waits at, Critical while it sent
    /// nothing lower, whatever order it sent them in
    #[test]
    fn a_connections_fences_wait_behind_the_lowest_level_it_used() {
        let mut lowest = Lowest::default();
        assert_eq!(lowest.behind(), LatencyLevel::Critical, "a connection that sent nothing");
        // a System message never sent by a client still moves nothing, nor a Critical one
        lowest.saw(Placement::At(QueueLevel::System));
        lowest.saw(Placement::At(QueueLevel::Critical));
        assert_eq!(lowest.behind(), LatencyLevel::Critical);
        lowest.saw(Placement::At(QueueLevel::Bulk));
        lowest.saw(Placement::At(QueueLevel::Standard));
        assert_eq!(lowest.behind(), LatencyLevel::Bulk, "a level higher after a lower one keeps the lower");
        // and the fence it sends, placed behind it, drained after a connection's Critical and Bulk messages
        let (mut inbox, _) = inbox();
        inbox.push("critical", Placement::At(QueueLevel::Critical));
        inbox.push("bulk", Placement::At(QueueLevel::Bulk));
        inbox.push("cancel", Placement::Fence(QueueLevel::of(lowest.behind())));
        assert_eq!(take_all(&mut inbox, Instant::now()), ["critical", "bulk", "cancel"]);
    }

    /// The clock is read only while two levels hold messages
    #[test]
    fn a_loop_of_one_level_reads_no_clock() {
        let (mut inbox, _) = inbox();
        for _ in 0..3 {
            inbox.push("standard", Placement::At(QueueLevel::Standard));
        }
        for _ in 0..3 {
            inbox.pop(|| panic!("the clock was read for one level alone")).unwrap();
        }
        inbox.push("critical", Placement::At(QueueLevel::Critical));
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        let read = std::cell::Cell::new(0);
        inbox.pop(|| {
            read.set(read.get() + 1);
            Instant::now()
        });
        assert_eq!(read.get(), 1);
    }

    /// Every message taken after waiting is counted at the level a request named, and those taken ahead of a higher
    /// level's by their bound counted as forced beside them, System's counted at none
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    #[test]
    fn each_levels_takes_and_forced_takes_are_counted() {
        let (mut inbox, _) = inbox();
        let start = Instant::now();
        // a Bulk message behind a steady Critical one, and a System message above them both
        inbox.push("bulk", Placement::At(QueueLevel::Bulk));
        inbox.push("system", Placement::At(QueueLevel::System));
        inbox.push("critical", Placement::At(QueueLevel::Critical));
        assert_eq!(inbox.pop(|| start).unwrap().0, "system");
        assert_eq!(inbox.pop(|| start).unwrap().0, "critical");
        // Critical steady past Bulk's bound: Bulk is taken ahead of it, forced
        inbox.push("critical", Placement::At(QueueLevel::Critical));
        let (msg, taken) = inbox.pop(|| start + FORCED_EVERY).unwrap();
        assert_eq!((msg, taken.forced), ("bulk", true));
        assert_eq!(inbox.pop(|| start + FORCED_EVERY).unwrap().0, "critical");
        // and a Standard message taken alone in turn
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        assert_eq!(inbox.pop(|| start + FORCED_EVERY).unwrap().0, "standard");
        // each level a request names counted, Critical's first, and System's at none
        let (held, forced) = inbox.held();
        assert_eq!(held, [2, 1, 1], "two Critical, one Standard and one Bulk taken");
        assert_eq!(forced, [0, 0, 1], "the Bulk message alone was forced");
    }
}
