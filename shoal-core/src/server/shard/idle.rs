//! The loop's second inbox: steps a shard's background work takes on its loop, when the loop has
//! nothing else to do ([F117](../../../../docs/src/features/scan-class.md))
//!
//! Some of a background read has to run on the loop, since the partitions it reads belong to it: a
//! scan page's plan, and since M23 the encoding of each partition it planned, a step each. Since
//! O159 a compacted segment's evictable marking waits here too, past its first chunk, since O199 a
//! tick's replication report, and since O200 a sealed segment's hand-off past its first step. Those steps wait
//! here rather than in the main inbox, and the loop takes one only once no message is waiting, so
//! no query queued before a step waits behind it. A shard whose inbox is never empty would starve
//! them, so a step also runs ahead of a waiting message once one is due: no sooner than
//! [`FORCED_EVERY`] after the last such step, nor than [`FORCED_DUTY`] times its hold, so a forced
//! step takes at most a fiftieth of a busy loop.
//!
//! # Invariants
//!
//! **Only the loop fills or drains this**, so it is a plain queue on the shard and no receive is
//! ever raced against another (`shoal-channel/tests/no_raced_receives.rs`).
//!
//! **A step never awaits**, and spawns its task with `spawn_local_into`, which only schedules it:
//! `spawn_local` would poll the task before it returned, under the step's borrows (item 242).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use super::walk::QueuedCapture;

/// The least time between two steps run ahead of a waiting message
pub const FORCED_EVERY: Duration = Duration::from_millis(10);

/// How many times a forced step's hold must pass before the next forced step, so forced steps
/// take at most one part in this many of a loop that is never idle
pub const FORCED_DUTY: u32 = 50;

/// How many of a compacted segment's partitions one step marks evictable
///
/// A partition took about 440 ns to mark on a Zen1 host, and a segment of the cell's held about
/// 8,800 of them, so marked in one message it held the loop about 4 ms (O159): 256 hold it about
/// 110 µs, near the scan queue's 100 µs goal.
pub const MARK_STEP: usize = 256;

/// How many groups' reports one step of a tick's replication report builds
///
/// A group's report cost about 2.5 µs on a Zen1 shard of 72 groups, its tablets' usage and its
/// state read cold every tick, so the whole report held the loop about 250 µs a tick: 16 a step
/// hold it about 40 µs
/// ([O199](../../../../docs/src/appendix/optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)).
pub const REPORT_STEP: usize = 16;

/// How many index entries one step of a sealed segment's hand-off may visit
///
/// Handing a 40 MiB segment's 35,000 frames over in one step held a Zen1 shard's loop 1.5 ms at
/// the mean, about 42 ns a frame found and sorted, and up to 8 ms
/// ([O160](../../../../docs/src/appendix/optimizations.md#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds)).
/// A hand-off's frames now need no sort and its list no growth, but its walk still reads each
/// entry's slot cold: steps of 4,096 entries held a Zen1 shard's loop 175 µs at the mean, about
/// 43 ns an entry, and one in ten of them past a quarter of a millisecond, up to 1 ms
/// ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
/// 1,024 hold it about 50 µs at the mean, and 27 on europa. About one step of each hand-off
/// still took longer whatever the size, a cost a hand-off paid once, not one an entry pays: the
/// first push into a 2 MiB region of a list made fresh for the hand-off faulted in a huge page,
/// 170 to 330 µs of it the page's allocation, so a table's list now comes from room its
/// thread keeps between hand-offs
/// ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond)).
pub const HANDOFF_STEP: usize = 1024;

/// One step a background read takes on the loop
///
/// Generic over the schema's table names, which a marking step carries.
#[derive(Debug)]
pub enum IdleStep<T> {
    /// A scan page's capture, admitted and waiting for the loop to be idle
    Capture(Box<QueuedCapture>),
    /// A planned scan page's partition, encoded over a fresh lookup of its key (M23)
    Encode(Box<crate::server::tables::walk::EncodeAsk>),
    /// The rest of a compacted segment's partitions to mark evictable, [`MARK_STEP`] a step (O159)
    MarkEvictable {
        /// The table they belong to
        table: T,
        /// The newest generation compacted
        generation: u64,
        /// The partitions still to mark
        partitions: Vec<u64>,
    },
    /// The next step of a tick's replication report, whose build the shard's replication holds
    /// (O199)
    Report,
    /// The next step of a sealed segment's hand-off to its compactors, which the shard's
    /// replication holds, [`HANDOFF_STEP`] index entries a step (O200)
    Handoff,
}

/// The steps waiting for the loop, and when one may next run ahead of a waiting message
#[derive(Debug)]
pub struct IdleSteps<T> {
    /// The steps, in the order they were queued
    steps: VecDeque<IdleStep<T>>,
    /// When the last step run ahead of a waiting message ended
    last_forced: Instant,
    /// How long that step held the loop
    last_held: Duration,
}

impl<T> Default for IdleSteps<T> {
    /// No step waiting, and the first forced step due a bound from now
    fn default() -> Self {
        IdleSteps {
            steps: VecDeque::new(),
            last_forced: Instant::now(),
            last_held: Duration::ZERO,
        }
    }
}

impl<T> IdleSteps<T> {
    /// Whether no step waits, which is all the loop asks while it is empty: one length check
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// Queue a step behind those waiting
    ///
    /// # Arguments
    ///
    /// * `step` - The step
    pub fn push(&mut self, step: IdleStep<T>) {
        self.steps.push_back(step);
    }

    /// Whether the step that waited longest is a planned partition's encode, which a test may hold
    #[must_use]
    pub fn front_is_encode(&self) -> bool {
        // one look at the head
        matches!(self.steps.front(), Some(IdleStep::Encode(_)))
    }

    /// Take the step that waited longest
    pub fn pop(&mut self) -> Option<IdleStep<T>> {
        self.steps.pop_front()
    }

    /// Take every waiting step, for a shard that is stopping to refuse
    pub fn drain(&mut self) -> impl Iterator<Item = IdleStep<T>> + '_ {
        self.steps.drain(..)
    }

    /// Whether a step may run ahead of a message waiting in the main inbox
    ///
    /// # Arguments
    ///
    /// * `now` - The time now
    #[must_use]
    pub fn forced_due(&self, now: Instant) -> bool {
        // a bound since the last, and the duty its hold allows
        let wait = FORCED_EVERY.max(self.last_held * FORCED_DUTY);
        now.saturating_duration_since(self.last_forced) >= wait
    }

    /// Note that a step ran, and when, if it ran ahead of a waiting message
    ///
    /// # Arguments
    ///
    /// * `held` - How long it held the loop
    /// * `forced` - Whether a message was waiting
    /// * `now` - When it ended
    pub fn ran(&mut self, held: Duration, forced: bool, now: Instant) {
        // only a forced step moves the next forced step's time
        if forced {
            self.last_forced = now;
            self.last_held = held;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{IdleSteps, FORCED_DUTY, FORCED_EVERY};
    use std::time::{Duration, Instant};

    /// A step runs ahead of a waiting message only once its bound is due: never sooner than ten
    /// milliseconds after the last forced step, nor than fifty times that step's hold
    #[test]
    fn an_idle_step_runs_ahead_of_a_queued_message_only_when_due() {
        // the queue's own clock starts when it is made, so the test's starts after
        let mut idle = IdleSteps::<()>::default();
        let start = Instant::now();
        // a fresh shard waits a bound before its first forced step
        assert!(!idle.forced_due(start));
        assert!(idle.forced_due(start + FORCED_EVERY));
        // a quick forced step: the next one a bound later
        let at = start + FORCED_EVERY;
        idle.ran(Duration::from_micros(20), true, at);
        assert!(!idle.forced_due(at + FORCED_EVERY / 2));
        assert!(idle.forced_due(at + FORCED_EVERY));
        // a step that held the loop 4 ms: the next forced one fifty holds later, 200 ms
        let later = at + FORCED_EVERY;
        idle.ran(Duration::from_millis(4), true, later);
        assert!(!idle.forced_due(later + Duration::from_millis(199)));
        assert!(idle.forced_due(later + Duration::from_millis(4) * FORCED_DUTY));
        // a step run while the inbox was empty moves nothing
        let quiet = later + Duration::from_millis(500);
        idle.ran(Duration::from_secs(1), false, quiet);
        assert!(idle.forced_due(quiet));
        assert!(idle.is_empty());
    }
}
