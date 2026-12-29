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
//! **A fence follows every older message its connection sent.** A connection's end drops the principal every bundle
//! is judged by, so one handled ahead of an older bundle of the same connection would let it through unjudged. A fence
//! is queued at the lowest level its connection used, behind that level's older messages, and is taken only once no
//! older message waits at a higher level. ~~A client's cancel is a fence too.~~ A client's cancel is not: it takes
//! its bound as it is drained, every arrival being minted its attempt then, so it waits at System and covers exactly
//! what its connection sent before it, wherever that waits
//! ([Resolved #511](../../../../docs/src/appendix/resolved/cancel-bounded-at-arrival.md)).
//!
//! **A connection's relay counts a message that names Critical as Standard.** Whether one may wait as Critical is the
//! shard's to judge as it drains it, against the grants as they stand then, which may have changed since the relay
//! sent it; so the lowest level a connection's fence waits behind never counts on a judgment the shard has not made
//! yet. A fence at Standard waits for Critical as well, so a connection's end never passes a bundle it sent, admitted
//! or not, and that bundle is never judged after its principal is forgotten, when no grant would hold it. A
//! connection that sent only Critical messages has its end fenced at Standard, which costs that end a little time and
//! nothing else ([item 538](../../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
//!
//! **A partition read's answer waits at the highest level waiting on it.** A request that parks on a read another
//! asked for raises its answer to its own level, and a replicated apply raises it to System, whether the answer is
//! still being read or already held here ([Resolved #513 and #514](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md)).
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
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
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

    /// The level its discriminant names, Bulk for anything past it
    ///
    /// # Arguments
    ///
    /// * `rank` - The discriminant, System's 0 the highest
    const fn of_rank(rank: u8) -> Self {
        match rank {
            0 => QueueLevel::System,
            1 => QueueLevel::Critical,
            2 => QueueLevel::Standard,
            _ => QueueLevel::Bulk,
        }
    }
}

thread_local! {
    /// Whether a partition read's answer was raised on this shard's thread since the loop last looked, so an answer
    /// already held in its inbox is moved up before the next message is taken (Resolved #514)
    static RAISED: Cell<bool> = const { Cell::new(false) };
}

/// Whether a partition read's answer was raised on this thread since the last time this was asked
///
/// One thread-local read and write while nothing was raised.
#[must_use]
pub fn take_raised() -> bool {
    // read and clear it together
    RAISED.with(|raised| raised.replace(false))
}

/// The level a partition read runs at and the level its answer waits at in its shard's inbox, which every request
/// that parks on the read raises to its own
///
/// The read runs in the task queue of the request that asked for it, and keeps it. Its answer waits at the highest
/// level of anything waiting on it: a Critical get parked on a Bulk get's read is answered as Critical, and a replicated
/// apply's read, or one an apply waits on, as System, so no apply waits behind the requests it serves
/// ([Resolved #513 and #514](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md)). Shared between
/// the table that waits on the read and the loader's task that sends its answer, which reads it as it sends; an answer
/// already held in the inbox is moved up by [`LeveledInbox::raise`].
#[derive(Debug, Clone)]
pub struct LoadLevel {
    /// The level of the request that asked for the read, whose task queue it runs in
    read: LatencyLevel,
    /// The queue level its answer waits at, as a [`QueueLevel`]'s discriminant, only ever raised
    answer: Arc<AtomicU8>,
}

impl LoadLevel {
    /// The level of a read a request asked for, its answer waiting at that request's level until another raises it
    ///
    /// # Arguments
    ///
    /// * `read` - The level of the request asking for the read
    #[must_use]
    pub fn new(read: LatencyLevel) -> Self {
        LoadLevel {
            read,
            answer: Arc::new(AtomicU8::new(QueueLevel::of(read) as u8)),
        }
    }

    /// The level of a read a replicated apply asked for: run in Standard's task queue, as an apply's read always ran,
    /// and answered at System, where the apply waits
    #[must_use]
    pub fn apply() -> Self {
        LoadLevel {
            read: LatencyLevel::Standard,
            answer: Arc::new(AtomicU8::new(QueueLevel::System as u8)),
        }
    }

    /// The level whose task queue the read runs in
    #[must_use]
    pub fn read(&self) -> LatencyLevel {
        self.read
    }

    /// The level the read's answer waits at, the highest anything waiting on it asked for
    #[must_use]
    pub fn answer(&self) -> QueueLevel {
        QueueLevel::of_rank(self.answer.load(Ordering::Relaxed))
    }

    /// Raise the level the read's answer waits at to a waiter's, saying whether it rose
    ///
    /// A level no higher than the answer's already changes nothing. One that rises is noted on this thread, so the
    /// loop moves an answer already held in its inbox up before it takes its next message.
    ///
    /// # Arguments
    ///
    /// * `level` - The level of the waiter
    pub fn raise(&self, level: QueueLevel) -> bool {
        // the higher of the two, System's discriminant the least
        let was = self.answer.fetch_min(level as u8, Ordering::Relaxed);
        let rose = (level as u8) < was;
        // noted where the loop looks before it takes its next message
        if rose {
            RAISED.with(|raised| raised.set(true));
        }
        rose
    }
}

/// Where a message waits in the inbox
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    /// In its level's queue, taken in turn
    At(QueueLevel),
    /// In its level's queue as a fence: taken only once no older message waits at a higher level
    Fence(QueueLevel),
    /// In its level's queue, taken in turn, placed there by no request's level, so counted at none
    /// ([Resolved #528](../../../../docs/src/appendix/resolved/level-figures-attributed.md))
    Beside(QueueLevel),
}

impl Placement {
    /// The level this placement queues a message at
    #[must_use]
    pub const fn level(self) -> QueueLevel {
        match self {
            Placement::At(level) | Placement::Fence(level) | Placement::Beside(level) => level,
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
    /// Whether a request's level placed it, so it is counted at that level once it is taken (Resolved #528)
    counted: bool,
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
        // a fence, and a message no request's level placed, counted at no level (Resolved #528)
        let (level, fence, counted) = match placement {
            Placement::At(level) => (level, false, true),
            Placement::Fence(level) => (level, true, false),
            Placement::Beside(level) => (level, false, false),
        };
        self.queues[level as usize].push_back(Held {
            seq,
            fence,
            counted,
            msg,
        });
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
        // counted at the level a request named, System's never (F180), and only where a request's level placed it
        // (Resolved #528)
        if let Some(level) = QueueLevel::ALL[chosen].request_level().filter(|_| held.counted) {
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

    /// Move every held message whose level has risen since it was held up to the queue of its level now, in its order
    /// there (Resolved #514)
    ///
    /// Asked only once a partition read's answer was raised, since it walks every queue below System. A message moved
    /// takes its place among the messages of its new level by when it was drained, so nothing there is reordered, and
    /// a level whose head it was starts its bound's clock again for the head behind it.
    ///
    /// # Arguments
    ///
    /// * `level_now` - The level a held message waits at now, if it can rise; none for one that cannot
    pub fn raise(&mut self, level_now: impl Fn(&M) -> Option<QueueLevel>) {
        // every level below System, since nothing rises past it
        for from in 1..QueueLevel::COUNT {
            let mut at = 0;
            while at < self.queues[from].len() {
                // a message whose level now is higher than the queue it waits in
                let to = match level_now(&self.queues[from][at].msg) {
                    Some(to) if (to as usize) < from => to as usize,
                    _ => {
                        at += 1;
                        continue;
                    }
                };
                // taken out, its level's clock started again if it was the head
                let held = self.queues[from].remove(at).expect("a message at an index the queue holds");
                if at == 0 {
                    self.bounds[from].passed_since = None;
                }
                // and put among its new level's messages in the order they were drained
                let queue = &mut self.queues[to];
                let place = queue.partition_point(|other| other.seq < held.seq);
                queue.insert(place, held);
            }
        }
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
/// ([F174](../../../../docs/src/features/latency-levels-in-the-shard.md)). A message that names Critical is counted
/// as Standard, since the shard judges whether it may wait as Critical only as it drains it
/// ([item 538](../../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
pub(crate) struct RelayTx<S: ShoalDatabase> {
    /// The channel of the shard coordinating the connection
    tx: AsyncSender<ServerMsg<S>>,
    /// The lowest level any message it sent waits at
    lowest: Cell<Lowest>,
}

impl<S: ShoalDatabase> RelayTx<S> {
    /// A connection's way into its shard, which has sent nothing yet
    ///
    /// # Arguments
    ///
    /// * `tx` - The channel of the shard coordinating the connection
    pub(crate) fn new(tx: AsyncSender<ServerMsg<S>>) -> Self {
        RelayTx {
            tx,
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
        // where it will wait at the lowest, a message naming Critical counted as Standard and a scan's page naming
        // Standard above its default of Bulk counted as Bulk, since whether either may wait at its level is judged
        // where the shard drains it, against the grants as they stand then (item 538, Resolved #537)
        let placement = msg.placement(|_| false);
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
    use super::{take_raised, LeveledInbox, LoadLevel, Lowest, Placement, QueueLevel, Taken, FORCED_DUTY, FORCED_EVERY};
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
    /// Only a message a request's level placed is counted at that level once taken: a scan's internal step beside
    /// today's foreground and a connection's fence are counted at none
    /// ([Resolved #528](../../../../docs/src/appendix/resolved/level-figures-attributed.md))
    #[test]
    fn only_a_requests_message_is_counted_at_its_level() {
        let (mut inbox, _) = inbox();
        inbox.push("scan-served", Placement::Beside(QueueLevel::Standard));
        inbox.push("client-gone", Placement::Fence(QueueLevel::Standard));
        inbox.push("get", Placement::At(QueueLevel::Standard));
        while inbox.pop(Instant::now).is_some() {}
        let (held, forced) = inbox.held();
        assert_eq!(held[LatencyLevel::Standard.index()], 1, "{held:?}");
        assert_eq!(forced, [0; LatencyLevel::ALL.len()]);
    }

    /// A message whose level rose while it was held is moved up, among its new level's messages in the order every
    /// message came, and the rest keep their places
    /// ([Resolved #513 and #514](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
    #[test]
    fn a_raised_message_moves_up_in_the_order_it_came() {
        let (mut inbox, _) = inbox();
        let now = Instant::now();
        // a read's answer held at Bulk between two Critical messages, and a Standard one and another Bulk beside it
        inbox.push("critical-old", Placement::At(QueueLevel::Critical));
        inbox.push("bulk-old", Placement::At(QueueLevel::Bulk));
        inbox.push("answer", Placement::At(QueueLevel::Bulk));
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        inbox.push("critical-new", Placement::At(QueueLevel::Critical));
        // a Critical get parked on the read raises its answer to Critical
        inbox.raise(|msg| (*msg == "answer").then_some(QueueLevel::Critical));
        // taken between the Critical messages, by when it came, ahead of the Standard one and the other Bulk one
        assert_eq!(take_all(&mut inbox, now), vec!["critical-old", "answer", "critical-new", "standard", "bulk-old"]);
    }

    /// A message whose level did not rise, or would fall, stays where it waits
    #[test]
    fn a_message_never_moves_down_or_sideways() {
        let (mut inbox, _) = inbox();
        let now = Instant::now();
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        inbox.push("answer", Placement::At(QueueLevel::Standard));
        inbox.push("bulk", Placement::At(QueueLevel::Bulk));
        // a level no higher than its own, and one lower, change nothing
        inbox.raise(|msg| match *msg {
            "answer" => Some(QueueLevel::Standard),
            "standard" => Some(QueueLevel::Bulk),
            _ => None,
        });
        assert_eq!(take_all(&mut inbox, now), vec!["standard", "answer", "bulk"]);
    }

    /// A read's answer level only rises, to the highest waiter's, an apply's read's waits at System, and a rise is
    /// noted once for the loop to move a held answer
    #[test]
    fn a_reads_answer_level_only_rises() {
        // nothing noted from an earlier test on this thread
        let _ = take_raised();
        let level = LoadLevel::new(LatencyLevel::Bulk);
        assert_eq!((level.read(), level.answer()), (LatencyLevel::Bulk, QueueLevel::Bulk));
        // a Standard waiter raises it, noted once
        assert!(level.raise(QueueLevel::Standard));
        assert_eq!(level.answer(), QueueLevel::Standard);
        assert!(take_raised(), "a rise is noted");
        assert!(!take_raised(), "and taken once");
        // a lower waiter changes nothing and notes nothing, and every clone shares the level
        let shared = level.clone();
        assert!(!shared.raise(QueueLevel::Bulk));
        assert!(!take_raised());
        assert!(shared.raise(QueueLevel::Critical));
        assert_eq!(level.answer(), QueueLevel::Critical);
        // its read still runs at the level that asked for it
        assert_eq!(level.read(), LatencyLevel::Bulk);
        // an apply's read runs at Standard and is answered at System, past which nothing rises
        let apply = LoadLevel::apply();
        assert_eq!((apply.read(), apply.answer()), (LatencyLevel::Standard, QueueLevel::System));
        let _ = take_raised();
        assert!(!apply.raise(QueueLevel::Critical));
        assert!(!take_raised());
    }

    /// A fence at the lowest level of the messages pushed before it is taken after every one of them, as a landed
    /// read's marking is after the queries it released (Resolved #546)
    #[test]
    fn a_fence_at_the_lowest_level_before_it_follows_all_of_them() {
        let (mut inbox, _) = inbox();
        let start = Instant::now();
        // a Bulk query and a Critical one released, then the marking fenced at Bulk, then a Standard request
        inbox.push("released-bulk", Placement::At(QueueLevel::Bulk));
        inbox.push("released-critical", Placement::At(QueueLevel::Critical));
        inbox.push("mark", Placement::Fence(QueueLevel::Bulk));
        inbox.push("standard", Placement::At(QueueLevel::Standard));
        // the marking after both released queries, whatever arrived beside them
        assert_eq!(take_all(&mut inbox, start), vec!["released-critical", "standard", "released-bulk", "mark"]);
        // and at Standard, where the marking waited before, it would have been taken ahead of the Bulk query
        let (mut before, _) = super::tests::inbox();
        before.push("released-bulk", Placement::At(QueueLevel::Bulk));
        before.push("mark", Placement::At(QueueLevel::Standard));
        assert_eq!(take_all(&mut before, start), vec!["mark", "released-bulk"]);
    }
}
