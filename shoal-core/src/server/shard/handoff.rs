//! A sealed segment's hand-off to its tables' compactors, its frames found a step at a time
//! ([O200](../../../../docs/src/appendix/optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step))
//!
//! Handing a 40 MiB segment's 35,000 frames over in one step held a Zen1 shard's loop 1 to 4 ms
//! (O160). A hand-off now finds its frames over steps that each visit a bounded number of index
//! entries. The first step runs in the sweep that judged the segment resolved, and the rest from
//! the loop's second inbox. Every frame is handed at one moment, the hand-off's finish.
//!
//! # Invariants
//!
//! **A hand-off's frames are judged at its finish, not as they are found.** Between two steps:
//!
//! - an install may move a group's checkpoint;
//! - a repair's restart may bring its applied index back to the install's boundary;
//! - the group may be forgotten, or stop being hosted here.
//!
//! So the finish judges the segment resolved again. It drops the frames of a group gone since,
//! and a moved checkpoint's frames at or below it. What it hands is therefore what a whole
//! hand-off at that moment would hand
//! ([Resolved #104](../../../../docs/src/appendix/resolved/segments-recompacted-after-restart.md)).
//!
//! **Each table's frames are in `(group, index)` order with no sort.** Its groups are walked in id
//! order and each group's index in order, which is the log order per group a compactor merges by.
//!
//! **A group's walk ends at its last entry in the segment.** A sealed segment's last entry of a
//! group is the greatest of the group's indexes in it, so no later segment's entries are walked.
//!
//! **A table's list comes from the room its shard's thread keeps** ([`FrameList::with_room`]).
//! A list made fresh each hand-off was memory mimalloc had purged since the last, and the first
//! push into each 2 MiB region of it faulted in a huge page inside one step, 190 to 500 µs on a
//! Zen1 host
//! ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond)).
//! The list is handed to its compactor, which runs on the same thread and lets it go there once
//! the segment is merged, so it comes back to the room for the next hand-off.
//!
//! # Attribution
//!
//! A `loop-profile` build tallies what each step's walk did
//! ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond)):
//! the lists it sized and how long that took, and the 2 MiB regions of a list its pushes reached
//! first, each a region an arena madvised for huge pages may fault in whole. Each step of the
//! loop's second inbox is counted by what it did ([`StepRecord::kind`]), and a step that held the
//! loop past [`SLOW_STEP`] is logged whole as an `O222STEP` line, which a kernel trace of its
//! thread is joined to.

use std::collections::HashMap;
#[cfg(feature = "loop-profile")]
use std::time::{Duration, Instant};

#[cfg(feature = "loop-profile")]
use tracing::{event, Level};

#[cfg(feature = "loop-profile")]
use crate::server::step_clock;
use crate::server::wal::kept::FrameList;
#[cfg(feature = "loop-profile")]
use crate::server::wal::FrameRef;
use crate::server::wal::{SegmentView, ShardWal, WalLogId};
use crate::shared::identity::GroupId;
#[cfg(feature = "loop-profile")]
use crate::shared::protocol::stats::KernelEvents;

/// The size of an x86-64 huge page, the region one fault of a huge page fills at once
#[cfg(any(feature = "loop-profile", test))]
const HUGE_PAGE: usize = 2 << 20;

/// How many 2 MiB-aligned regions a list's pushes reached that none of its earlier pushes had
/// ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
///
/// A list pushed from `from` entries to `to` wrote the bytes from `base + from * size` up to
/// `base + to * size`. A region none of its earlier pushes wrote may be one the kernel has not
/// mapped, whose first write faults in a whole huge page on an arena madvised for them.
///
/// # Arguments
///
/// * `base` - The address of the list's first entry
/// * `from` - How many entries it held before the pushes
/// * `to` - How many it held after them
/// * `size` - The size of an entry in bytes
#[cfg(any(feature = "loop-profile", test))]
#[must_use]
pub fn regions_entered(base: usize, from: usize, to: usize, size: usize) -> u32 {
    // nothing pushed reaches nothing
    if to <= from || size == 0 {
        return 0;
    }
    // the region of the last byte the pushes wrote
    let last = base.saturating_add(to.saturating_mul(size)).saturating_sub(1) / HUGE_PAGE;
    // the first region these pushes were the first of the list's to write: the one past the
    // region of its last byte before them, or the region of its first byte if it held none
    let first = if from == 0 {
        base / HUGE_PAGE
    } else {
        base.saturating_add(from.saturating_mul(size)).saturating_sub(1) / HUGE_PAGE + 1
    };
    // every region from that first one through the last
    u32::try_from((last + 1).saturating_sub(first)).unwrap_or(u32::MAX)
}

/// What a hand-off's walk did since its tally was last taken, in a `loop-profile` build alone
/// ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
#[cfg(feature = "loop-profile")]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WalkTally {
    /// How many tables' lists it sized
    pub sized: u32,
    /// How long sizing them took, in nanoseconds
    pub reserve_ns: u64,
    /// How many 2 MiB regions of a list its pushes reached that none of the list's earlier pushes had
    pub regions: u32,
}

#[cfg(feature = "loop-profile")]
impl WalkTally {
    /// Add another walk's tally to this one
    ///
    /// # Arguments
    ///
    /// * `other` - The other walk's tally
    pub fn absorb(&mut self, other: &WalkTally) {
        // every count summed, saturating
        self.sized = self.sized.saturating_add(other.sized);
        self.reserve_ns = self.reserve_ns.saturating_add(other.reserve_ns);
        self.regions = self.regions.saturating_add(other.regions);
    }
}

/// A hand-off step that held its shard's loop this long or longer is logged whole, in a
/// `loop-profile` build alone
/// ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
#[cfg(feature = "loop-profile")]
pub const SLOW_STEP: Duration = Duration::from_micros(128);

/// A hand-off step's clocks and its thread's counters as it began, in a `loop-profile` build alone
/// ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
#[cfg(feature = "loop-profile")]
#[derive(Debug, Clone, Copy)]
pub struct StepProbe {
    /// When the step began
    began: Instant,
    /// When it began on the monotonic clock, in nanoseconds, the clock a kernel trace's times read
    began_ns: u64,
    /// The thread's own cpu time as it began, in nanoseconds
    cpu_ns: Option<u64>,
    /// The thread's faults and switches as it began
    events: Option<KernelEvents>,
}

#[cfg(feature = "loop-profile")]
impl StepProbe {
    /// Read the thread's counters and the clocks as a step begins, its wall last, so no read is
    /// inside the step
    #[must_use]
    pub fn begin() -> Self {
        // the kernel's counters and the thread's cpu first, then the clocks the step is timed by
        let events = step_clock::thread_kernel_events();
        let cpu_ns = step_clock::thread_cpu_ns();
        let began_ns = step_clock::monotonic_ns();
        StepProbe {
            began: Instant::now(),
            began_ns,
            cpu_ns,
            events,
        }
    }

    /// The step's record as it ends
    ///
    /// # Arguments
    ///
    /// * `tally` - What its walks did
    /// * `entries` - How many index entries it visited
    /// * `frames` - How many frames the hand-offs it finished held
    /// * `finished` - Whether it sent a hand-off
    #[must_use]
    pub fn end(self, tally: WalkTally, entries: usize, frames: usize, finished: bool) -> StepRecord {
        // the wall first, so the reads after it are outside the step
        let held = self.began.elapsed();
        let cpu = step_clock::thread_cpu_ns();
        let events = step_clock::thread_kernel_events();
        // the thread's own cpu inside the step, none if either read failed
        let cpu_ns = match (self.cpu_ns, cpu) {
            (Some(began), Some(ended)) => ended.saturating_sub(began),
            _ => 0,
        };
        // what the kernel did to the thread inside the step, nothing if either read failed
        let events = match (self.events, events) {
            (Some(began), Some(ended)) => step_clock::events_between(&began, &ended),
            _ => KernelEvents::default(),
        };
        StepRecord {
            began_ns: self.began_ns,
            held,
            cpu_ns,
            events,
            tally,
            entries,
            frames,
            finished,
        }
    }
}

/// One hand-off step as a `loop-profile` build records it
/// ([O222](../../../../docs/src/appendix/optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond))
#[cfg(feature = "loop-profile")]
#[derive(Debug, Clone, Copy)]
pub struct StepRecord {
    /// When it began on the monotonic clock, in nanoseconds
    pub began_ns: u64,
    /// How long it held the loop
    pub held: Duration,
    /// How much of that its thread spent on its own cpu, in nanoseconds
    pub cpu_ns: u64,
    /// The faults and switches its thread took inside it
    pub events: KernelEvents,
    /// What its walks did
    pub tally: WalkTally,
    /// How many index entries it visited
    pub entries: usize,
    /// How many frames the hand-offs it finished held
    pub frames: usize,
    /// Whether it sent a hand-off
    pub finished: bool,
}

#[cfg(feature = "loop-profile")]
impl StepRecord {
    /// The kind its hold is counted under: a step that sent a hand-off, one that took a fault and
    /// sent none, or one that did neither
    #[must_use]
    pub fn kind(&self) -> &'static str {
        // a finish first, since a step that sends may fault too
        if self.finished {
            "handoff:finish"
        } else if self.events.faults() > 0 {
            "handoff:faulted"
        } else {
            "handoff:clean"
        }
    }

    /// Log the step whole if it held the loop past [`SLOW_STEP`], as the `O222STEP` line
    /// `shoal-spike-scan/results/o222/report.py` joins to a kernel trace of its thread inside its
    /// interval
    ///
    /// # Arguments
    ///
    /// * `origin` - Where the step ran: `sweep` for a sweep's, `step` for the second inbox's
    pub fn log_if_slow(&self, origin: &str) {
        // a quick step is counted, never logged
        if self.held < SLOW_STEP {
            return;
        }
        // the thread and its cpu, read after the step's interval closed
        // SAFETY: gettid takes nothing and cannot fail
        let tid = unsafe { libc::gettid() };
        // SAFETY: sched_getcpu takes nothing and reads the calling thread's cpu
        let cpu = unsafe { libc::sched_getcpu() };
        let wall_ns = u64::try_from(self.held.as_nanos()).unwrap_or(u64::MAX);
        event!(
            Level::WARN,
            "O222STEP origin {origin} tid {tid} cpu {cpu} began_ns {} wall_ns {wall_ns} cpu_ns {} minor {} major {} vol {} invol {} entries {} sized {} reserve_ns {} regions {} frames {} finished {}",
            self.began_ns,
            self.cpu_ns,
            self.events.minor_faults,
            self.events.major_faults,
            self.events.voluntary_switches,
            self.events.involuntary_switches,
            self.entries,
            self.tally.sized,
            self.tally.reserve_ns,
            self.tally.regions,
            self.frames,
            u8::from(self.finished)
        );
    }
}

/// Where a group this shard hosts stands, as a hand-off reads it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostedGroup<T> {
    /// The table the group is a copy of
    pub table: T,
    /// The index its archives are complete to
    pub checkpoint: u64,
    /// The index it has applied through
    pub applied: u64,
}

/// One group's part of a hand-off
#[derive(Debug)]
struct GroupPart {
    /// The group
    group: GroupId,
    /// Its last entry in the segment as the hand-off began, which ends its walk
    through: u64,
    /// The checkpoint its walk began above, once it began
    since: u64,
    /// Where its frames begin in its table's list
    start: usize,
    /// Where they end, once its walk is done
    end: usize,
}

/// One table's part of a hand-off
#[derive(Debug)]
struct TablePart<T> {
    /// The table
    table: T,
    /// Its groups with frames in the segment, in id order
    groups: Vec<GroupPart>,
    /// The frames found so far, in `(group, index)` order, in room its thread keeps once sized (O222)
    frames: FrameList,
    /// Whether the list was sized for its frames, which its walk's first step does
    sized: bool,
}

/// What one table is handed at a hand-off's finish
#[derive(Debug)]
pub struct Handed<T> {
    /// The table
    pub table: T,
    /// Its frames above each group's checkpoint, in log order per group, in room the thread keeps
    /// once its compactor lets them go (O222)
    pub frames: FrameList,
    /// Where each of its groups stands once these frames are merged, for a snapshot cut after them
    /// ([F43](../../../../docs/src/features/node-recovery.md))
    pub positions: Vec<(GroupId, WalLogId)>,
}

/// How a hand-off's finish judged it
#[derive(Debug)]
pub enum Finish<T> {
    /// Every table's frames and positions, to be sent now
    Ready(Vec<Handed<T>>),
    /// A group hosted here has not applied through its last entry in the segment, so the
    /// hand-off waits for it
    Waiting {
        /// The group
        group: GroupId,
        /// Its last entry in the segment
        last: u64,
    },
    /// A group the segment holds is hosted here now that was not as the hand-off began, so the
    /// hand-off begins again
    Changed,
}

/// A sealed segment's hand-off while its frames are found
///
/// Generic over the schema's table names.
#[derive(Debug)]
pub struct Handoff<T> {
    /// The segment
    generation: u64,
    /// Each table's part
    tables: Vec<TablePart<T>>,
    /// The groups the segment held that this shard did not host as the hand-off began
    left_out: Vec<GroupId>,
    /// The table the walk is in
    table: usize,
    /// The group of that table the walk is in
    group: usize,
    /// The index the walk resumes after in that group, once its walk began
    after: Option<u64>,
    /// What its walk did since the tally was last taken, in a `loop-profile` build alone (O222)
    #[cfg(feature = "loop-profile")]
    tally: WalkTally,
}

impl<T: Copy + PartialEq> Handoff<T> {
    /// Begin a sealed segment's hand-off, its groups split by table and put in id order
    ///
    /// A group this shard does not host is left out, as a whole hand-off left it out.
    ///
    /// # Arguments
    ///
    /// * `segment` - The segment, judged resolved
    /// * `hosted` - Where a group this shard hosts stands, or none for one it does not host
    pub fn new(segment: &SegmentView, hosted: &impl Fn(GroupId) -> Option<HostedGroup<T>>) -> Self {
        let mut tables: Vec<TablePart<T>> = Vec::new();
        let mut left_out = Vec::new();
        for (group, last) in &segment.last {
            // a group hosted nowhere here has nothing to hand
            let Some(host) = hosted(*group) else {
                left_out.push(*group);
                continue;
            };
            // a schema has a few tables, so its part is found by a look along them
            let index = match tables.iter().position(|part| part.table == host.table) {
                Some(index) => index,
                None => {
                    tables.push(TablePart {
                        table: host.table,
                        groups: Vec::new(),
                        frames: FrameList::default(),
                        sized: false,
                    });
                    tables.len() - 1
                }
            };
            tables[index].groups.push(GroupPart {
                group: *group,
                through: last.index,
                since: 0,
                start: 0,
                end: 0,
            });
        }
        // each table's groups in id order, so its frames are found in the order a compactor takes
        for part in &mut tables {
            part.groups.sort_unstable_by_key(|group| group.group);
        }
        Handoff {
            generation: segment.generation,
            tables,
            left_out,
            table: 0,
            group: 0,
            after: None,
            #[cfg(feature = "loop-profile")]
            tally: WalkTally::default(),
        }
    }

    /// Take what its walk did since this was last asked, in a `loop-profile` build alone (O222)
    #[cfg(feature = "loop-profile")]
    pub fn take_tally(&mut self) -> WalkTally {
        // the tally handed over, and a fresh one begun
        std::mem::take(&mut self.tally)
    }

    /// The segment being handed
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Whether every group's frames are found, so the hand-off waits only for its finish
    #[must_use]
    pub fn walked(&self) -> bool {
        self.table >= self.tables.len()
    }

    /// Find the next frames, until every group's are found or the budget is spent
    ///
    /// Each index entry visited spends one of the budget, and so does each group's walk as it
    /// begins, so a step with any budget left makes progress. A table's list is sized once, as its
    /// walk begins, to the most frames its groups' entries could hold, so no step pays for the
    /// list's growth, and in room its thread kept from an earlier hand-off, so no step pays for
    /// faulting it in (O222). Returns whether every frame is found.
    ///
    /// # Arguments
    ///
    /// * `wal` - The shard's WAL
    /// * `hosted` - Where a group this shard hosts stands, or none for one it does not host
    /// * `budget` - How many more entries this step may visit, spent as it goes
    pub fn walk(
        &mut self,
        wal: &ShardWal,
        hosted: &impl Fn(GroupId) -> Option<HostedGroup<T>>,
        budget: &mut usize,
    ) -> bool {
        while let Some(part) = self.tables.get_mut(self.table) {
            // a table's list sized once, as its walk begins: log indexes are dense, so a group's
            // entries above its checkpoint through its last one bound the frames it can have
            if !part.sized {
                let most: u64 = part
                    .groups
                    .iter()
                    .map(|group| {
                        let since = hosted(group.group).map_or(group.through, |host| host.checkpoint);
                        group.through.saturating_sub(since)
                    })
                    .sum();
                // the sizing timed, in an attribution build (O222)
                #[cfg(feature = "loop-profile")]
                let sizing = Instant::now();
                // the room an earlier hand-off's list left on this thread, already faulted in (O222)
                part.frames = FrameList::with_room(usize::try_from(most).unwrap_or(0));
                part.sized = true;
                #[cfg(feature = "loop-profile")]
                {
                    self.tally.sized = self.tally.sized.saturating_add(1);
                    let took = u64::try_from(sizing.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    self.tally.reserve_ns = self.tally.reserve_ns.saturating_add(took);
                }
            }
            while let Some(group) = part.groups.get_mut(self.group) {
                let after = match self.after {
                    Some(after) => after,
                    None => {
                        // a group not yet begun waits for the next step once this one is spent
                        if *budget == 0 {
                            return false;
                        }
                        // the group's checkpoint as its walk begins; one no longer hosted here
                        // is walked from its end, finding nothing, and dropped at the finish
                        *budget -= 1;
                        let since = hosted(group.group).map_or(group.through, |host| host.checkpoint);
                        group.since = since;
                        group.start = part.frames.len();
                        since
                    }
                };
                // how many frames the list held before this walk's pushes, in an attribution build (O222)
                #[cfg(feature = "loop-profile")]
                let held = part.frames.len();
                let resume = wal.frames_step(
                    self.generation,
                    group.group,
                    after,
                    group.through,
                    budget,
                    &mut part.frames,
                );
                // the 2 MiB regions of the list these pushes reached first (O222)
                #[cfg(feature = "loop-profile")]
                {
                    let base = part.frames.as_ptr().addr();
                    let entered = regions_entered(base, held, part.frames.len(), std::mem::size_of::<FrameRef>());
                    self.tally.regions = self.tally.regions.saturating_add(entered);
                }
                match resume {
                    // the budget spent within the group: the next step resumes there
                    Some(resume) => {
                        self.after = Some(resume);
                        return false;
                    }
                    // the group walked through: on to the next
                    None => {
                        group.end = part.frames.len();
                        self.group += 1;
                        self.after = None;
                    }
                }
            }
            // the table walked through: on to the next
            self.table += 1;
            self.group = 0;
        }
        true
    }

    /// Judge the walked hand-off again and take what each table is to be handed
    ///
    /// The segment must be resolved again: every group it holds that is hosted here must have
    /// applied through its last entry in it. A group left out as the hand-off began that is
    /// hosted now begins the hand-off again. Then each table is given its frames, except:
    ///
    /// - a group forgotten or no longer hosted since loses its frames and its position;
    /// - a group whose checkpoint moved past the one its walk began above loses its frames at
    ///   or below it.
    ///
    /// Once `Ready` is answered the hand-off is spent.
    ///
    /// # Arguments
    ///
    /// * `wal` - The shard's WAL
    /// * `hosted` - Where a group this shard hosts stands, or none for one it does not host
    pub fn finish(
        &mut self,
        wal: &ShardWal,
        hosted: &impl Fn(GroupId) -> Option<HostedGroup<T>>,
    ) -> Finish<T> {
        // a group the hand-off left out that the segment still holds and is hosted here now
        for group in &self.left_out {
            if hosted(*group).is_some() && wal.segment_last(self.generation, *group).is_some() {
                return Finish::Changed;
            }
        }
        // the segment resolved again: every group it still holds and this shard still hosts
        // applied through its last entry there
        let mut lasts: HashMap<GroupId, (HostedGroup<T>, WalLogId)> = HashMap::new();
        for group in self.tables.iter().flat_map(|part| part.groups.iter()) {
            let (Some(host), Some(last)) = (hosted(group.group), wal.segment_last(self.generation, group.group)) else {
                continue;
            };
            if host.applied < last.index {
                return Finish::Waiting {
                    group: group.group,
                    last: last.index,
                };
            }
            lasts.insert(group.group, (host, last));
        }
        // each table's frames and positions, judged by where each group stands now
        let mut handed = Vec::with_capacity(self.tables.len());
        for mut part in std::mem::take(&mut self.tables) {
            let mut positions = Vec::with_capacity(part.groups.len());
            // each kept group's run of frames, and whether any frame found was dropped
            let mut kept = Vec::with_capacity(part.groups.len());
            let mut dropped = false;
            for group in &part.groups {
                // a group forgotten or gone from this shard since its walk hands nothing
                let Some((host, last)) = lasts.remove(&group.group) else {
                    dropped |= group.end > group.start;
                    continue;
                };
                // frames at or below a checkpoint moved since the walk are merged already
                let mut start = group.start;
                if host.checkpoint > group.since {
                    start += part.frames[group.start..group.end]
                        .partition_point(|frame| frame.index <= host.checkpoint);
                    dropped |= start > group.start;
                }
                kept.push(start..group.end);
                positions.push((group.group, last));
            }
            // the list whole when nothing was dropped, the common case, or its kept runs in another
            // list of the thread's room, the walk's going back to it
            let frames = if dropped {
                let mut frames = FrameList::with_room(kept.iter().map(ExactSizeIterator::len).sum());
                frames.extend(kept.into_iter().flat_map(|run| part.frames[run].iter().copied()));
                frames
            } else {
                std::mem::take(&mut part.frames)
            };
            handed.push(Handed {
                table: part.table,
                frames,
                positions,
            });
        }
        Finish::Ready(handed)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::HashMap;

    use openraft::AsyncRuntime as _;

    use super::{Finish, Handed, Handoff, HostedGroup};
    use crate::server::control::runtime::GlommioRuntime;
    use crate::server::wal::kept::kept_room;
    use crate::server::wal::tests::{append_durably, normal};
    use crate::server::wal::{FrameRef, ShardWal};
    use crate::shared::identity::GroupId;

    /// Where each group stands, which a test moves between a hand-off's steps
    type Hosts = RefCell<HashMap<GroupId, HostedGroup<u8>>>;

    /// A group hosted for a table, nothing checkpointed and everything applied
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    fn host(table: u8) -> HostedGroup<u8> {
        HostedGroup {
            table,
            checkpoint: 0,
            applied: u64::MAX,
        }
    }

    /// Walk a hand-off to its end a budget a step, and count the steps
    ///
    /// # Arguments
    ///
    /// * `handoff` - The hand-off
    /// * `wal` - The WAL
    /// * `hosts` - Where each group stands
    /// * `budget` - How many entries a step may visit
    fn walk_whole(handoff: &mut Handoff<u8>, wal: &ShardWal, hosts: &Hosts, budget: usize) -> usize {
        // a fresh budget each step, until the walk is done
        let hosted = |group: GroupId| hosts.borrow().get(&group).copied();
        let mut steps = 0;
        loop {
            steps += 1;
            let mut left = budget;
            if handoff.walk(wal, &hosted, &mut left) {
                return steps;
            }
        }
    }

    /// The tables a finish handed, by table
    ///
    /// # Arguments
    ///
    /// * `finish` - What the finish answered
    fn ready(finish: Finish<u8>) -> HashMap<u8, Handed<u8>> {
        // anything but a ready answer is a failure here
        match finish {
            Finish::Ready(handed) => handed.into_iter().map(|table| (table.table, table)).collect(),
            other => panic!("the finish was not ready: {other:?}"),
        }
    }

    /// Each frame's group and index, in order
    ///
    /// # Arguments
    ///
    /// * `frames` - The frames
    fn named(frames: &[FrameRef]) -> Vec<(u64, u64)> {
        frames.iter().map(|frame| (frame.group.0, frame.index)).collect()
    }

    /// A WAL whose first segment holds groups 9, 4 and 7 of table 1 and group 5 of table 2, each
    /// with a few frames in the second segment too
    ///
    /// # Arguments
    ///
    /// * `path` - Where the WAL lives
    async fn wal_of_four_groups(path: &std::path::Path) -> ShardWal {
        let wal = ShardWal::open(path, 1 << 30, 1 << 20)
            .await
            .expect("failed to open");
        // each group's entries 1 through 6 in the first segment, 7 and 8 in the second
        for (group, count) in [(9, 6), (4, 6), (7, 6), (5, 6)] {
            let mut store = wal.store(GroupId(group));
            append_durably(&mut store, (1..=count).map(|index| normal(index, 40)).collect()).await;
        }
        wal.rotate();
        wal.flush().await.expect("failed to flush after rotating");
        for group in [9, 4, 7, 5] {
            let mut store = wal.store(GroupId(group));
            append_durably(&mut store, (7..=8).map(|index| normal(index, 40)).collect()).await;
        }
        wal.flush().await.expect("failed to flush");
        wal
    }

    /// The groups of [`wal_of_four_groups`] hosted, nothing checkpointed
    fn four_hosts() -> Hosts {
        RefCell::new(
            [(9, 1), (4, 1), (7, 1), (5, 2)]
                .into_iter()
                .map(|(group, table)| (GroupId(group), host(table)))
                .collect(),
        )
    }

    /// The first segment's view
    ///
    /// # Arguments
    ///
    /// * `wal` - The WAL
    fn first_segment(wal: &ShardWal) -> crate::server::wal::SegmentView {
        wal.segments()
            .into_iter()
            .find(|segment| segment.generation == 1)
            .expect("the first segment")
    }

    /// A hand-off in steps hands each table what a whole one does, in group order and unsorted
    ///
    /// Groups 9, 4 and 7 of one table and group 5 of another each hold six frames in the first
    /// segment and two in the second. Walked in steps of one, two, five or one unbounded step,
    /// the first table is handed its groups' frames in `(group, index)` order and the second its
    /// group's, none of the second segment's, each group's position its last entry there (O200).
    #[test]
    fn a_hand_off_in_steps_hands_what_a_whole_one_does_in_group_order() {
        let mut runtime = GlommioRuntime::new(1);
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("failed to build a temp dir");
            let wal = wal_of_four_groups(&dir.path().join("wal")).await;
            let hosts = four_hosts();
            let hosted = |group: GroupId| hosts.borrow().get(&group).copied();
            // what each table is handed, whatever the budget
            let first: Vec<(u64, u64)> = [4, 7, 9]
                .into_iter()
                .flat_map(|group| (1..=6).map(move |index| (group, index)))
                .collect();
            let second: Vec<(u64, u64)> = (1..=6).map(|index| (5, index)).collect();
            for budget in [1, 2, 5, usize::MAX] {
                let mut handoff = Handoff::new(&first_segment(&wal), &hosted);
                let steps = walk_whole(&mut handoff, &wal, &hosts, budget);
                assert!(handoff.walked());
                if budget < 5 {
                    assert!(steps > 4, "{steps} steps of {budget} walked 24 entries");
                }
                let handed = ready(handoff.finish(&wal, &hosted));
                assert_eq!(named(&handed[&1].frames), first, "steps of {budget}");
                assert_eq!(named(&handed[&2].frames), second, "steps of {budget}");
                // each group's position is its last entry in the segment
                let mut positions: Vec<(u64, u64)> = handed[&1]
                    .positions
                    .iter()
                    .map(|(group, last)| (group.0, last.index))
                    .collect();
                positions.sort_unstable();
                assert_eq!(positions, vec![(4, 6), (7, 6), (9, 6)]);
            }
        });
    }

    /// A group forgotten, gone, or checkpointed further between two steps hands only what is left
    ///
    /// Partway through a walk of steps of three, group 4 is forgotten, group 7 is no longer
    /// hosted and group 9's checkpoint moves to its fourth entry, as an install would move it.
    /// The finish hands table 1 only group 9's fifth and sixth frames, with its position alone,
    /// and table 2 its group's frames untouched.
    #[test]
    fn a_group_forgotten_or_moved_between_steps_hands_only_what_is_left() {
        let mut runtime = GlommioRuntime::new(1);
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("failed to build a temp dir");
            let wal = wal_of_four_groups(&dir.path().join("wal")).await;
            let hosts = four_hosts();
            let hosted = |group: GroupId| hosts.borrow().get(&group).copied();
            let mut handoff = Handoff::new(&first_segment(&wal), &hosted);
            // three steps in, wherever they left the walk, since the finish judges every group
            // as it stands then
            for _ in 0..3 {
                let mut left = 3;
                assert!(!handoff.walk(&wal, &hosted, &mut left));
            }
            // then the groups move under the hand-off
            wal.forget(GroupId(4)).expect("failed to forget");
            hosts.borrow_mut().remove(&GroupId(7));
            hosts
                .borrow_mut()
                .get_mut(&GroupId(9))
                .expect("group 9")
                .checkpoint = 4;
            walk_whole(&mut handoff, &wal, &hosts, 3);
            let handed = ready(handoff.finish(&wal, &hosted));
            assert_eq!(named(&handed[&1].frames), vec![(9, 5), (9, 6)]);
            let positions: Vec<u64> = handed[&1].positions.iter().map(|(group, _)| group.0).collect();
            assert_eq!(positions, vec![9]);
            assert_eq!(named(&handed[&2].frames).len(), 6);
        });
    }

    /// A finish waits while a hosted group applies short of its last entry, and is ready after
    ///
    /// A repair's restart brings a group's applied index back to its install's boundary, which
    /// may be below a segment its hand-off judged resolved. The finish judges it again, waits
    /// naming the group and its last entry, and hands everything once the group applied past it.
    #[test]
    fn a_finish_waits_while_a_group_applies_short_of_its_last_entry() {
        let mut runtime = GlommioRuntime::new(1);
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("failed to build a temp dir");
            let wal = wal_of_four_groups(&dir.path().join("wal")).await;
            let hosts = four_hosts();
            let hosted = |group: GroupId| hosts.borrow().get(&group).copied();
            let mut handoff = Handoff::new(&first_segment(&wal), &hosted);
            walk_whole(&mut handoff, &wal, &hosts, usize::MAX);
            // group 5 back at its third entry
            hosts.borrow_mut().get_mut(&GroupId(5)).expect("group 5").applied = 3;
            match handoff.finish(&wal, &hosted) {
                Finish::Waiting { group, last } => {
                    assert_eq!((group, last), (GroupId(5), 6));
                }
                other => panic!("a finish short of an applied group answered {other:?}"),
            }
            // applied through again: everything is handed
            hosts.borrow_mut().get_mut(&GroupId(5)).expect("group 5").applied = 6;
            let handed = ready(handoff.finish(&wal, &hosted));
            assert_eq!(handed[&1].frames.len(), 18);
            assert_eq!(handed[&2].frames.len(), 6);
        });
    }

    /// A hand-off's lists come from the room its thread kept from the one before
    ///
    /// A list made fresh each hand-off faulted in a huge page inside a step on Zen1 (O222). Once a
    /// hand-off's tables let their lists go, as their compactors do on the shard's thread once
    /// the segment is merged, the next hand-off's tables are handed the same lists, at the same
    /// addresses.
    #[test]
    fn a_hand_offs_list_comes_from_its_threads_room() {
        // a thread of its own, whose room no earlier test filled
        std::thread::spawn(|| {
            let mut runtime = GlommioRuntime::new(1);
            runtime.block_on(async {
                let dir = tempfile::tempdir().expect("failed to build a temp dir");
                let wal = wal_of_four_groups(&dir.path().join("wal")).await;
                let hosts = four_hosts();
                let hosted = |group: GroupId| hosts.borrow().get(&group).copied();
                // the first hand-off's lists, by table, and where each lies
                let mut first = Handoff::new(&first_segment(&wal), &hosted);
                walk_whole(&mut first, &wal, &hosts, 5);
                let handed = ready(first.finish(&wal, &hosted));
                let addresses: HashMap<u8, usize> = handed
                    .iter()
                    .map(|(table, part)| (*table, part.frames.as_ptr().addr()))
                    .collect();
                // let go, as each table's compactor lets go once it merged them: the room keeps both
                drop(handed);
                drop(first);
                assert_eq!(kept_room().0, 2, "the thread kept no list of the hand-off's");
                // the next hand-off of the same segment is handed the same lists, out of the room
                let mut second = Handoff::new(&first_segment(&wal), &hosted);
                walk_whole(&mut second, &wal, &hosts, 5);
                let handed = ready(second.finish(&wal, &hosted));
                assert_eq!(kept_room(), (0, 0), "a list was made fresh beside the kept ones");
                for (table, part) in &handed {
                    assert_eq!(part.frames.as_ptr().addr(), addresses[table], "table {table}'s list was made fresh");
                }
                assert_eq!(named(&handed[&1].frames).len(), 18);
                assert_eq!(named(&handed[&2].frames).len(), 6);
            });
        })
        .join()
        .expect("the test's thread failed");
    }

    /// A list's pushes reach a 2 MiB region first only where none of its earlier pushes wrote
    ///
    /// A step's pushes into a fresh region of an arena madvised for huge pages may fault in the whole
    /// region at once, so an attribution build counts the regions each step reached first (O222).
    #[test]
    fn a_lists_pushes_reach_a_region_first_only_once() {
        // 65,536 entries of 32 bytes fill one 2 MiB region exactly
        let mib = 1 << 20;
        let region = 65_536;
        // a list at a region's start: its first push enters that region
        assert_eq!(super::regions_entered(4 * mib, 0, 1, 32), 1);
        // the rest of that region enters nothing new
        assert_eq!(super::regions_entered(4 * mib, 1, region, 32), 0);
        // the push that crosses into the next region enters it
        assert_eq!(super::regions_entered(4 * mib, region, region + 1, 32), 1);
        // a list beginning one entry before a region's end enters two regions with its first two pushes
        assert_eq!(super::regions_entered(6 * mib - 32, 0, 2, 32), 2);
        // a step's pushes across three regions' boundaries enter three
        assert_eq!(super::regions_entered(4 * mib, 1, 3 * region + 1, 32), 3);
        // nothing pushed enters nothing
        assert_eq!(super::regions_entered(4 * mib, 5, 5, 32), 0);
    }

    /// A group the segment holds that is hosted here only after the hand-off began begins it again
    #[test]
    fn a_group_hosted_after_the_hand_off_began_begins_it_again() {
        let mut runtime = GlommioRuntime::new(1);
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("failed to build a temp dir");
            let wal = wal_of_four_groups(&dir.path().join("wal")).await;
            let hosts = four_hosts();
            let hosted = |group: GroupId| hosts.borrow().get(&group).copied();
            // group 7 not hosted as the hand-off begins, hosted by its finish
            let held = hosts.borrow_mut().remove(&GroupId(7)).expect("group 7");
            let mut handoff = Handoff::new(&first_segment(&wal), &hosted);
            walk_whole(&mut handoff, &wal, &hosts, 4);
            hosts.borrow_mut().insert(GroupId(7), held);
            assert!(
                matches!(handoff.finish(&wal, &hosted), Finish::Changed),
                "a group hosted since the hand-off began was left out"
            );
        });
    }
}
