//! An order index's merges: which runs merge, and the merge itself, in steps that give the shard up
//! ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! X21's spike merged by the archive map's rule, the newest run into the one below it while it held a
//! quarter of it, and so rewrote every entry 4.7 to 6.2 times in 40 s; and it parsed sixteen pages at a
//! time into owned entries, so a poll ran to a millisecond and a half. Here runs merge by tiering: four
//! of a level into one of the next, so an entry is rewritten once a level, about log4 of the commits that
//! made it, and an index holds about three runs a level beside those a merge of their level under way waits
//! behind. Merges of different levels run at once, one a level
//! ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md)), so a
//! large merge never holds a small one. A merge walks each input's pages where they
//! lie, reads the next 64 KiB of each ahead of its walk, copies an entry's bytes only into the page it
//! writes, and gives the shard up before any unit of its work that what such units have cost says would
//! carry its step past [`STEP`] ([`Budget`]).
//!
//! A bound on the runs whatever their number of levels, a cap the oldest absorbs the rest at, was
//! simulated and rejected: with levels growing as log4 of the commits, a fixed cap has the oldest run
//! rewritten again and again, 14 times an entry over 1,000 commits and 161 over 10,000, where tiering
//! rewrites one 3.7 and 5.7 times.

use glommio::io::{DmaFile, ReadResult};
use glommio::{GlommioError, Task};
use std::rc::Rc;
use std::time::{Duration, Instant};

use super::key::{EntryRef, MAX_KEY};
use super::page::{PageView, KIND_DATA, PAGE};
use super::run::{corrupt, OrderRun, RunWriter, READ_PAGES};
use crate::server::ServerError;

/// The most of the wall a step of a commit or a merge takes before it gives the shard up
///
/// A merge's page is about 110 entries at 110 ns of cpu each on europa, so a yield at every page would
/// cost more than it saves. A step instead plans each unit of its work before it begins it
/// ([O196](../../../../../../../docs/src/appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)):
/// a unit that what such units have cost says would carry the step past this waits for the next, so a poll
/// holds this long and no more, on a Zen1 host as on europa.
pub const STEP: Duration = Duration::from_micros(20);

/// The entries a run of a step's entries works through between reads of its clock: at 110 to 150 ns an
/// entry on europa and two to three times that on a Zen1 host, a few microseconds a run
pub const CHECK_ENTRIES: usize = 16;

/// The runs of one level merged into one of the next
pub const FAN_IN: usize = 4;

/// The least a cost is raised by a sample above it, a quarter microsecond, so a cost learned at nothing can
/// still grow
const LEARN_FLOOR_NS: u64 = 256;

/// The fewest entries a run cut short is learned from: fewer are mostly the clock's own read
const LEARN_ENTRIES: usize = CHECK_ENTRIES / 4;

/// The kinds of a step's units of work, each with a cost its index's budgets learn
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unit {
    /// A commit's run of [`CHECK_ENTRIES`] entries walked from its sealed maps
    Entries,
    /// A merge's run of [`CHECK_ENTRIES`] entries walked from its inputs' pages
    Merged,
    /// A data page sealed and copied into its run's stream
    Page,
    /// A page whose copy fills its run's stream buffer, which hands that buffer's write on and takes the next
    Write,
    /// A merge's input entering its next page, checked whole
    Enter,
    /// A merge's input taking the block it read ahead and asking for the one after
    Block,
    /// A filter's chunk made, or given back to its index's pool
    Chunk,
    /// A directory, filter or trailer page written, or read back at an open
    Meta,
    /// A drained map's leaves given back to its index's pool
    Drain,
    /// Work that always begins a step of its own: a run's close and sync, an install, an input opened, a
    /// retired run closed or removed
    Turn,
}

/// How many kinds of unit there are
const UNITS: usize = 10;

/// What each kind of a step's units has cost, by the wall, learned by an index's budgets and kept between them
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepCosts {
    /// Each kind's cost in nanoseconds, by its [`Unit`]
    ns: [u64; UNITS],
    /// Whether the costs are held as they are rather than learned, as a test's are
    held: bool,
}

impl StepCosts {
    /// Each kind's cost before any is learned: about its 99th percentile on titan, the slower of the lab's
    /// hosts, in O196's diagnostic, so an index's first steps never overrun before they have learned
    pub const SEED: StepCosts = StepCosts {
        ns: [3_000, 7_000, 1_500, 5_000, 2_000, 4_000, 6_000, 3_000, 3_000, 0],
        held: false,
    };

    /// What a kind of unit has cost
    ///
    /// # Arguments
    ///
    /// * `unit` - The kind
    #[must_use]
    pub fn of(&self, unit: Unit) -> u64 {
        self.ns[unit as usize]
    }

    /// Learn what a unit cost into its kind's
    ///
    /// # Arguments
    ///
    /// * `unit` - The kind
    /// * `sample_ns` - What the unit cost, nanoseconds
    /// * `step_ns` - The step's length, which no cost passes
    pub fn learn(&mut self, unit: Unit, sample_ns: u64, step_ns: u64) {
        // a turn always begins a step of its own, so it has nothing to learn, and held costs learn nothing
        if unit != Unit::Turn && !self.held {
            let at = unit as usize;
            self.ns[at] = learned(self.ns[at], sample_ns, step_ns);
        }
    }

    /// Every kind's cost the same and held there, for a test that holds a step to costs of its own choosing
    ///
    /// # Arguments
    ///
    /// * `ns` - Every kind's cost, nanoseconds
    #[cfg(test)]
    pub fn every(ns: u64) -> Self {
        StepCosts { ns: [ns; UNITS], held: true }
    }
}

/// A kind's cost after one more sample: a higher sample is taken, but at most twice the cost and a quarter
/// microsecond more, so one a stall or a wait inflated moves it only so far; a lower one takes an eighth of
/// the gap; and no cost passes the step
///
/// # Arguments
///
/// * `cost` - The kind's cost so far, nanoseconds
/// * `sample` - What a unit of it cost, nanoseconds
/// * `step` - The step's length, nanoseconds
#[must_use]
pub fn learned(cost: u64, sample: u64, step: u64) -> u64 {
    // up by at most a doubling, down by an eighth of the gap, and never past the step
    let next = if sample >= cost {
        sample.min(cost.saturating_mul(2).saturating_add(LEARN_FLOOR_NS))
    } else {
        cost - (cost - sample) / 8
    };
    next.min(step)
}

/// Whether a unit fits what is left of a step
///
/// A step that has done nothing takes any unit, so a unit that costs more than a step still runs, in a step
/// of its own; a turn fits only such a step.
///
/// # Arguments
///
/// * `worked` - Whether the step has done a unit yet
/// * `elapsed` - The wall since the step began, nanoseconds
/// * `unit` - The kind of unit
/// * `cost` - What its kind has cost, nanoseconds
/// * `step` - The step's length, nanoseconds
#[must_use]
pub fn fits_in(worked: bool, elapsed: u64, unit: Unit, cost: u64, step: u64) -> bool {
    // anything begins a fresh step, and a turn nothing else
    !worked || (unit != Unit::Turn && elapsed.saturating_add(cost) <= step)
}

/// A share of the wall a background task takes before it gives its shard up, its work planned a unit at a
/// time by what each kind of unit has cost
#[derive(Debug)]
pub struct Budget {
    /// How long a step may run, nanoseconds
    step_ns: u64,
    /// When the step began
    since: Instant,
    /// When the unit under way began
    mark: Instant,
    /// The unit under way, whose cost is learned when it ends
    under: Option<Unit>,
    /// Entries of the run under way, counted
    entries: usize,
    /// Whether the step has done a unit yet
    worked: bool,
    /// What each kind of unit has cost
    costs: StepCosts,
    /// How many times it gave the shard up
    yields: u64,
}

impl Budget {
    /// A budget of steps of some length, starting from what its index's units have cost; zero gives the shard
    /// up before every unit but a step's first
    ///
    /// # Arguments
    ///
    /// * `step` - How long a step may run
    /// * `costs` - What each kind of unit has cost so far
    #[must_use]
    pub fn new(step: Duration, costs: StepCosts) -> Self {
        // nothing under way, and nothing done in the step yet
        let now = Instant::now();
        Budget {
            step_ns: u64::try_from(step.as_nanos()).unwrap_or(u64::MAX),
            since: now,
            mark: now,
            under: None,
            entries: 0,
            worked: false,
            costs,
            yields: 0,
        }
    }

    /// What each kind of unit has cost, with what this budget learned, for its index to keep
    #[must_use]
    pub fn costs(&self) -> StepCosts {
        self.costs
    }

    /// Count an entry of the run under way; true once a run's worth are counted, when the step is checked
    pub fn entry(&mut self) -> bool {
        // the run's entries, a run every CHECK_ENTRIES
        self.entries += 1;
        self.entries >= CHECK_ENTRIES
    }

    /// End the unit under way, its cost learned, and say whether a unit of a kind fits what is left of the
    /// step; the clock is read once, and the unit begins at that read if it fits
    ///
    /// A caller whose unit does not fit gives the shard up with [`Budget::yield_for`] before it begins it, so
    /// this can be asked under a borrow that must end before the yield.
    ///
    /// # Arguments
    ///
    /// * `next` - The kind of unit about to begin
    pub fn fits(&mut self, next: Unit) -> bool {
        // the unit under way ended now, then the next judged against what is left
        let now = Instant::now();
        self.end(now);
        let elapsed = u64::try_from(now.saturating_duration_since(self.since).as_nanos()).unwrap_or(u64::MAX);
        let fits = fits_in(self.worked, elapsed, next, self.costs.of(next), self.step_ns);
        if fits {
            self.begin(next, now);
        }
        fits
    }

    /// Give the shard up first if a unit of a kind does not fit what is left of the step, then begin it
    ///
    /// # Arguments
    ///
    /// * `next` - The kind of unit about to begin
    pub async fn make_room(&mut self, next: Unit) {
        // the next step's, if not this one's
        if !self.fits(next) {
            self.yield_for(next).await;
        }
    }

    /// Give the shard up now, whatever this step has run, and begin a unit of a kind at the start of the next
    ///
    /// # Arguments
    ///
    /// * `next` - The kind of unit the next step begins with
    pub async fn yield_for(&mut self, next: Unit) {
        // the unit under way ended here, if a caller did not ask first
        self.end(Instant::now());
        // the queue's time slice handed on: the compactor's queue has a goal of 100 ms, so only an
        // unconditional yield gives the shard's loop its turn
        glommio::executor().yield_task_queue_now().await;
        self.yields += 1;
        // a fresh step, beginning with the unit
        let now = Instant::now();
        self.since = now;
        self.worked = false;
        self.begin(next, now);
    }

    /// How many times it gave the shard up
    #[must_use]
    pub fn yields(&self) -> u64 {
        self.yields
    }

    /// End the unit under way: its cost learned, a run cut short as its share of a whole one, and the step
    /// marked as having worked if the unit did anything
    ///
    /// # Arguments
    ///
    /// * `now` - The clock's read the unit ends at
    fn end(&mut self, now: Instant) {
        // nothing under way is nothing to learn
        let Some(unit) = self.under.take() else {
            return;
        };
        let took = u64::try_from(now.saturating_duration_since(self.mark).as_nanos()).unwrap_or(u64::MAX);
        match unit {
            Unit::Entries | Unit::Merged => {
                // a run of no entries did nothing, and one of a few is mostly the clock's own read
                if self.entries == 0 {
                    return;
                }
                if self.entries >= LEARN_ENTRIES {
                    // truncation cannot happen: a run's entries are a few times CHECK_ENTRIES at most
                    #[allow(clippy::cast_possible_truncation)]
                    let whole = took.saturating_mul(CHECK_ENTRIES as u64) / self.entries as u64;
                    self.costs.learn(unit, whole, self.step_ns);
                }
            }
            _ => self.costs.learn(unit, took, self.step_ns),
        }
        self.worked = true;
    }

    /// Begin a unit at a read of the clock
    ///
    /// # Arguments
    ///
    /// * `unit` - The kind of unit
    /// * `now` - The read it begins at
    fn begin(&mut self, unit: Unit, now: Instant) {
        // its entries counted from none
        self.under = Some(unit);
        self.mark = now;
        self.entries = 0;
    }
}

/// A merge the rule chose: a stretch of adjacent runs, newest first, and the level it makes
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MergePlan {
    /// The first run merged, by its place among the runs newest first
    pub from: usize,
    /// One past the last run merged
    pub to: usize,
    /// The level the merged run takes
    pub level: u8,
}

/// The merge an index's runs are due, if any: tiering over adjacent runs
///
/// The oldest four adjacent runs of the lowest level that has four make one of the next, so levels never
/// fall from the newest run to the oldest, an index holds at most three runs a level beside the commits a
/// merge under way waits for, and an entry is rewritten once a level. ~~The newest four of one level~~ were
/// the rule until item 447: a merge runs on a task of its own, so a commit that lands while it is under way
/// puts a run of level 0 newest, the four its install leaves of the next level were never the newest four,
/// and every merge after made a level fall and stranded a run, past the manifest's 256 by the thousandth
/// commit where each merge landed a commit late.
///
/// Merges run at once, one a level: a level any of whose runs a merge under way holds is passed over whole, and no
/// stretch holding a held run is taken (item 448). Passing over only the held runs would not do: of a level's
/// runs, a newer four merged while its oldest four do would land a run of the next level above runs of their own,
/// and the level would fall. A level's merge under way already takes its oldest four, so every run older than them
/// is of a higher level, and a merge of a lower level lands newer than them.
///
/// # Arguments
///
/// * `runs` - Each run's level and entries, newest first
/// * `held` - Whether a merge under way holds each run, by its place; a run past its end is held by none
#[must_use]
pub fn plan(runs: &[(u8, u64)], held: &[bool]) -> Option<MergePlan> {
    // fewer than four runs merge nothing
    if runs.len() < FAN_IN {
        return None;
    }
    // the levels a merge under way reads, each a bit
    let held_at = |at: usize| held.get(at).copied().unwrap_or(false);
    let mut busy = [0u64; 4];
    for (at, (level, _)) in runs.iter().enumerate() {
        if held_at(at) {
            busy[usize::from(*level) / 64] |= 1u64 << (level % 64);
        }
    }
    let merging = |level: u8| busy[usize::from(level) / 64] & (1u64 << (level % 64)) != 0;
    // every stretch of four adjacent runs of one level no merge reads, from the oldest, the lowest level's oldest kept
    let mut chosen: Option<(u8, MergePlan)> = None;
    for from in (0..=runs.len() - FAN_IN).rev() {
        let level = runs[from].0;
        let lower = chosen.map_or(true, |(chosen_level, _)| level < chosen_level);
        if lower
            && !merging(level)
            && runs[from..from + FAN_IN].iter().all(|(run_level, _)| *run_level == level)
            && !(from..from + FAN_IN).any(held_at)
        {
            chosen = Some((
                level,
                MergePlan {
                    from,
                    to: from + FAN_IN,
                    level: level.saturating_add(1),
                },
            ));
        }
    }
    chosen.map(|(_, step)| step)
}

/// A run being walked by a merge: a block of its pages in hand, the next read ahead
struct RunSource {
    /// The run's file
    file: Rc<DmaFile>,
    /// The run's file's path, for an error
    run: Rc<OrderRun>,
    /// The block of pages in hand
    block: Option<ReadResult>,
    /// How many pages the block holds
    block_pages: usize,
    /// The page of the block being walked
    page: usize,
    /// The entry of that page next to take
    entry: usize,
    /// How many entries that page holds
    count: usize,
    /// The run's next page no read has asked for yet
    next_page: u32,
    /// The read of the next block, in flight while this one is walked
    ahead: Option<Task<Result<ReadResult, GlommioError<()>>>>,
}

impl RunSource {
    /// Start walking a run: its first block read, the next asked for, its first page checked
    ///
    /// # Arguments
    ///
    /// * `run` - The run
    async fn open(run: Rc<OrderRun>) -> Result<Self, ServerError> {
        // the first block, then the read ahead of it
        let mut source = RunSource {
            file: run.file(),
            run,
            block: None,
            block_pages: 0,
            page: 0,
            entry: 0,
            count: 0,
            next_page: 0,
            ahead: None,
        };
        source.ask_ahead();
        source.refill().await?;
        Ok(source)
    }

    /// Ask for the run's next block on a task of its own, if any is left
    fn ask_ahead(&mut self) {
        // the next sixteen pages, cut to the run's
        let first = self.next_page;
        let count = READ_PAGES.min(self.run.pages.saturating_sub(first));
        if count == 0 {
            self.ahead = None;
            return;
        }
        self.next_page += count;
        let file = self.file.clone();
        // nothing is borrowed here: glommio polls a task it spawns before the call returns
        self.ahead = Some(glommio::spawn_local(OrderRun::read_pages(file, first, count)));
    }

    /// Take the block read ahead, ask for the next, and enter its first page; none left leaves the
    /// source done
    async fn refill(&mut self) -> Result<(), ServerError> {
        // blocks until one holds an entry, or none is left
        loop {
            // the block read ahead, if there was one
            let Some(ahead) = self.ahead.take() else {
                self.block = None;
                return Ok(());
            };
            let block = ahead.await?;
            self.block_pages = block.len() / PAGE;
            self.block = Some(block);
            self.page = 0;
            // the next asked for at once, so its read runs while this one is walked
            self.ask_ahead();
            self.enter()?;
            if self.page < self.block_pages {
                return Ok(());
            }
        }
    }

    /// Check the page being walked and start at its first entry; an empty page is passed over
    fn enter(&mut self) -> Result<(), ServerError> {
        // pages of this block until one holds an entry
        while let Some(block) = &self.block {
            if self.page >= self.block_pages {
                return Ok(());
            }
            let bytes = &block[self.page * PAGE..(self.page + 1) * PAGE];
            let view = PageView::check(bytes, KIND_DATA).map_err(|why| corrupt(&self.run.path, why))?;
            self.entry = 0;
            self.count = view.len();
            if self.count > 0 {
                return Ok(());
            }
            self.page += 1;
        }
        Ok(())
    }

    /// The entry the walk is at, where it lies, or none at the run's end or a block's
    fn head(&self) -> Option<(&[u8], EntryRef<'_>)> {
        // the page being walked, checked when it was entered
        let block = self.block.as_ref()?;
        if self.page >= self.block_pages || self.entry >= self.count {
            return None;
        }
        let view = PageView::trusted(&block[self.page * PAGE..(self.page + 1) * PAGE]);
        Some(view.entry(self.entry))
    }

    /// Step past the entry the walk is at: the next page entered, and the next block taken, each where its
    /// step has room for it, and the merge's entries begun again after them
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget its steps yield by
    async fn advance(&mut self, budget: &mut Budget) -> Result<(), ServerError> {
        // the next entry of this page, or the next page, or the next block
        self.entry += 1;
        if self.entry < self.count {
            return Ok(());
        }
        self.page += 1;
        budget.make_room(Unit::Enter).await;
        self.enter()?;
        if self.page >= self.block_pages {
            budget.make_room(Unit::Block).await;
            self.refill().await?;
        }
        budget.make_room(Unit::Merged).await;
        Ok(())
    }
}

/// Merge runs into a writer, the newest entry of each key kept: their pages walked where they lie,
/// each checked as it is entered, and every unit of the work begun only where its step has room for it
///
/// # Arguments
///
/// * `inputs` - The runs, newest first
/// * `writer` - The run they merge into
/// * `drop_removals` - Whether the merge makes the oldest run, below which a removal hides nothing
/// * `budget` - The budget its steps yield by
pub async fn merge_runs(
    inputs: &[Rc<OrderRun>],
    writer: &mut RunWriter,
    drop_removals: bool,
    budget: &mut Budget,
) -> Result<(), ServerError> {
    // every input walked from its first page, each opened in a step of its own since it waits for its first block
    let mut sources = Vec::with_capacity(inputs.len());
    for run in inputs {
        budget.make_room(Unit::Turn).await;
        sources.push(RunSource::open(run.clone()).await?);
    }
    // the key taken, copied so the sources can move past it, and the first run of entries begun
    let mut taken: Vec<u8> = Vec::with_capacity(MAX_KEY);
    budget.make_room(Unit::Merged).await;
    loop {
        // the least key any source is at, the newest source's on a tie
        let mut least: Option<usize> = None;
        for (at, source) in sources.iter().enumerate() {
            if let Some((key, _)) = source.head() {
                let lower = match least.and_then(|least| sources[least].head()) {
                    Some((held, _)) => key < held,
                    None => true,
                };
                if lower {
                    least = Some(at);
                }
            }
        }
        let Some(winner) = least else {
            return Ok(());
        };
        // the winner pushed, unless it is a removal with nothing below it to hide
        if let Some((key, entry)) = sources[winner].head() {
            taken.clear();
            taken.extend_from_slice(key);
            if !(drop_removals && entry == EntryRef::Removed) && !writer.try_push(key, entry)? {
                // a full page is written where its step has room for it, and the entry pushed again in a run of
                // entries begun after it
                writer.write_page(budget).await?;
                budget.make_room(Unit::Merged).await;
                let Some((key, entry)) = sources[winner].head() else {
                    return Ok(());
                };
                if !writer.try_push(key, entry)? {
                    return Err(ServerError::GlommioGeneric("an order index entry fit no empty page".to_string()));
                }
            }
        }
        // every source at that key steps past it, older ones' copies shadowed
        for source in &mut sources {
            if source.head().is_some_and(|(key, _)| key == taken.as_slice()) {
                source.advance(budget).await?;
            }
        }
        // and the next run of entries begun once a run's worth are taken, where the step has room for it
        if budget.entry() {
            budget.make_room(Unit::Merged).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{fits_in, learned, plan, StepCosts, Unit, FAN_IN, LEARN_FLOOR_NS};

    /// A unit's cost takes a higher sample, but at most a doubling and a quarter microsecond more, lowers by an
    /// eighth of the gap, and is held to the step
    #[test]
    fn a_units_cost_rises_at_most_a_doubling_and_falls_an_eighth_of_the_gap() {
        let step = 20_000;
        // a higher sample taken whole while it is within a doubling, and cut to one past it
        assert_eq!(learned(1_000, 1_500, step), 1_500);
        assert_eq!(learned(1_000, 9_000, step), 2_000 + LEARN_FLOOR_NS);
        // a cost learned at nothing can still grow
        assert_eq!(learned(0, 5_000, step), LEARN_FLOOR_NS);
        // a lower sample lowers it by an eighth of the gap, and a gap under eight nanoseconds not at all
        assert_eq!(learned(8_000, 0, step), 7_000);
        assert_eq!(learned(1_005, 1_000, step), 1_005);
        // and no cost passes the step, however many samples above it
        let mut cost = 1_000;
        for _ in 0..20 {
            cost = learned(cost, 1_000_000, step);
        }
        assert_eq!(cost, step);
        // a stall's one sample is forgotten within a few dozen ordinary ones
        let mut cost = learned(2_000, 1_000_000, step);
        for _ in 0..30 {
            cost = learned(cost, 2_000, step);
        }
        assert!(cost < 2_500, "a cost still {cost} ns after thirty samples of 2,000");
        // held costs learn nothing, and a turn has nothing to learn
        let mut held = StepCosts::every(3_000);
        held.learn(Unit::Page, 100, step);
        assert_eq!(held.of(Unit::Page), 3_000);
        let mut seed = StepCosts::SEED;
        seed.learn(Unit::Turn, 50_000, step);
        assert_eq!(seed.of(Unit::Turn), 0);
        seed.learn(Unit::Page, 100, step);
        assert!(seed.of(Unit::Page) < StepCosts::SEED.of(Unit::Page));
    }

    /// A unit fits only what is left of its step, but any begins a step that has done nothing, and a turn
    /// only such a step
    #[test]
    fn a_unit_fits_only_what_is_left_of_its_step() {
        let step = 20_000;
        // within what is left, to the nanosecond, and not past it
        assert!(fits_in(true, 15_000, Unit::Page, 5_000, step));
        assert!(!fits_in(true, 15_001, Unit::Page, 5_000, step));
        assert!(!fits_in(true, 0, Unit::Entries, 20_001, step));
        // a step that has done nothing takes any unit, however long it has waited or its unit costs
        assert!(fits_in(false, 50_000, Unit::Write, 40_000, step));
        // a turn only a step that has done nothing, whatever its cost
        assert!(!fits_in(true, 0, Unit::Turn, 0, step));
        assert!(fits_in(false, 0, Unit::Turn, 0, step));
        // a step of zero takes one unit and nothing after it
        assert!(fits_in(false, 0, Unit::Merged, 1_000, 0));
        assert!(!fits_in(true, 0, Unit::Merged, 1, 0));
    }

    /// Tiering over many equal commits rewrites an entry once a level and holds three runs a level
    #[test]
    fn many_commits_rewrite_an_entry_once_a_level() {
        // commits of one size, each a run of level 0, every merge the rule asks for taken at once
        let commit = 35_000u64;
        let mut runs: Vec<(u8, u64)> = Vec::new();
        let (mut committed, mut merged) = (0u64, 0u64);
        for commits in 1..=10_000u64 {
            runs.insert(0, (0, commit));
            committed += commit;
            while let Some(step) = plan(&runs, &[]) {
                let entries: u64 = runs[step.from..step.to].iter().map(|(_, entries)| *entries).sum();
                merged += entries;
                runs.splice(step.from..step.to, [(step.level, entries)]);
            }
            // at most three runs of each level, and levels never falling from the newest to the oldest
            let levels = u64::from(runs.iter().map(|(level, _)| *level).max().unwrap_or(0)) + 1;
            assert!(runs.len() as u64 <= 3 * levels, "{} runs of {levels} levels after {commits} commits", runs.len());
            assert!(runs.windows(2).all(|pair| pair[0].0 <= pair[1].0));
            // X21's spike's rule rewrote an entry 4.7 to 6.2 times over 44 to 92 commits; this rule's,
            // within one more than its levels
            let rewrites = merged as f64 / committed as f64;
            if commits == 64 {
                assert!(rewrites <= 3.0, "an entry was rewritten {rewrites:.2} times over 64 commits");
            }
            if commits == 10_000 {
                assert!(rewrites <= 6.0, "an entry was rewritten {rewrites:.2} times over 10,000 commits");
            }
        }
        // fewer than four of a level merge nothing, and four of one do
        assert_eq!(plan(&[(0, 1); FAN_IN - 1], &[]), None);
        assert_eq!(plan(&[(0, 1), (0, 1), (0, 1), (1, 1)], &[]), None);
        assert_eq!(plan(&[(0, 1); FAN_IN], &[]).map(|step| (step.from, step.to, step.level)), Some((0, FAN_IN, 1)));
        // four of a level under a newer run of a lower one merge, the oldest four of five, the lowest level first
        let shape = |runs: &[(u8, u64)]| plan(runs, &[]).map(|step| (step.from, step.to, step.level));
        assert_eq!(shape(&[(0, 1), (1, 1), (1, 1), (1, 1), (1, 1), (3, 1)]), Some((1, 5, 2)));
        assert_eq!(shape(&[(1, 1); 5]), Some((1, 5, 2)));
        assert_eq!(shape(&[(0, 1), (0, 1), (0, 1), (0, 1), (1, 1), (1, 1), (1, 1), (1, 1)]), Some((0, 4, 1)));
    }

    /// Commits landing while a merge is under way strand no run: over 10,000 commits, with each merge installed
    /// only once `lag` more commits have landed newer than its inputs, as a merge on its own task is, the runs
    /// stay three a level and those commits, and their levels never fall from the newest to the oldest
    /// ([item 447](../../../../../../../docs/src/appendix/known-issues.md))
    #[test]
    fn commits_landing_during_a_merge_strand_no_run() {
        for lag in 1..=3u64 {
            // the runs newest first, and the merge under way: its inputs' place and the commits it waits for
            let mut runs: Vec<(u8, u64)> = Vec::new();
            let mut merging: Option<(super::MergePlan, u64)> = None;
            let mut most = 0;
            for commits in 1..=10_000u64 {
                // a commit's run lands newest, so a merge's inputs lie one further from the newest
                runs.insert(0, (0, 1));
                if let Some((step, waiting)) = merging.as_mut() {
                    step.from += 1;
                    step.to += 1;
                    *waiting -= 1;
                }
                // a merge whose commits have landed is installed in its inputs' place, and the merges after it
                // begin as the merges' task begins them, one at a time
                loop {
                    match merging {
                        Some((step, 0)) => {
                            let entries: u64 = runs[step.from..step.to].iter().map(|(_, entries)| *entries).sum();
                            runs.splice(step.from..step.to, [(step.level, entries)]);
                            merging = None;
                        }
                        Some(_) => break,
                        None => match plan(&runs, &[]) {
                            Some(step) => merging = Some((step, lag)),
                            None => break,
                        },
                    }
                }
                // at most three runs a level beside the commits a merge waits for, and no level falling
                let levels = runs.iter().map(|(level, _)| u64::from(*level)).max().unwrap_or(0) + 1;
                most = most.max(runs.len());
                assert!(
                    runs.len() as u64 <= 3 * levels + lag + 1,
                    "{} runs of {levels} levels after {commits} commits, each merge landing {lag} commits late",
                    runs.len()
                );
                assert!(runs.windows(2).all(|pair| pair[0].0 <= pair[1].0), "a level fell: {runs:?}");
            }
            assert!(most <= 32, "{most} runs at the most, each merge landing {lag} commits late");
        }
    }

    /// The runs the rule leaves with merges of different levels under way at once, one a level, a commit's time of
    /// merging shared evenly among them and each installed in its inputs' place, found by their ids wherever commits
    /// and other merges have put them; a commit lands each commit's time, a run of one entry, and the most runs held
    /// at once and the commits that landed are said
    ///
    /// # Arguments
    ///
    /// * `speed` - The entries every merge under way reads together in a commit's time
    /// * `commits` - How many commits' times it runs
    /// * `hold` - The runs at which a commit waits for a merge rather than landing, if any
    fn levels_at_once(speed: u64, commits: u64, hold: Option<usize>) -> (usize, u64) {
        // a commit's time of one merge's work in units every count of merges up to sixteen divides
        const SCALE: u64 = 720_720;
        // the runs newest first as their id, level, entries and whether a merge holds them, and each merge under way
        // as its inputs' ids, the level it makes and the work it has left
        let mut runs: Vec<(u64, u8, u64, bool)> = Vec::new();
        let mut merges: Vec<([u64; FAN_IN], u8, u64)> = Vec::new();
        let (mut next_id, mut most, mut landed) = (0u64, 0usize, 0u64);
        for _ in 0..commits {
            // a commit lands newest, unless it waits at the runs a manifest names
            if hold.is_none_or(|hold| runs.len() < hold) {
                runs.insert(0, (next_id, 0, 1, false));
                next_id += 1;
                landed += 1;
            }
            // the commit's time of merging shared evenly among the merges under way
            if !merges.is_empty() {
                let share = speed * SCALE / merges.len() as u64;
                for merge in &mut merges {
                    merge.2 = merge.2.saturating_sub(share);
                }
            }
            loop {
                // every merge that is done installed in its inputs' place, found by their ids
                merges.retain(|(ids, level, left)| {
                    if *left > 0 {
                        return true;
                    }
                    let from = runs.iter().position(|run| run.0 == ids[0]).expect("a merge's inputs are installed");
                    assert!(
                        runs[from..from + FAN_IN].iter().zip(ids).all(|(run, id)| run.0 == *id),
                        "a merge's inputs moved apart"
                    );
                    let entries = runs[from..from + FAN_IN].iter().map(|run| run.2).sum();
                    runs.splice(from..from + FAN_IN, [(next_id, *level, entries, false)]);
                    next_id += 1;
                    false
                });
                // then every merge the rule allows begun, its inputs held, until it allows none
                let shape: Vec<(u8, u64)> = runs.iter().map(|run| (run.1, run.2)).collect();
                let held: Vec<bool> = runs.iter().map(|run| run.3).collect();
                let Some(step) = plan(&shape, &held) else {
                    break;
                };
                let mut ids = [0u64; FAN_IN];
                for (id, run) in ids.iter_mut().zip(&mut runs[step.from..step.to]) {
                    *id = run.0;
                    run.3 = true;
                }
                let entries: u64 = runs[step.from..step.to].iter().map(|run| run.2).sum();
                merges.push((ids, step.level, entries * SCALE));
            }
            // levels never falling, one merge a level, none sharing a run, and a waiting commit's bound kept
            assert!(runs.windows(2).all(|pair| pair[0].1 <= pair[1].1), "a level fell at a merge speed of {speed}");
            let mut levels: Vec<u8> = merges.iter().map(|(_, level, _)| *level).collect();
            levels.sort_unstable();
            levels.dedup();
            assert_eq!(levels.len(), merges.len(), "two merges of one level at once");
            assert_eq!(runs.iter().filter(|run| run.3).count(), merges.len() * FAN_IN, "a run held by two merges or none");
            assert!(hold.is_none_or(|hold| runs.len() <= hold), "{} runs past a waiting commit's {hold:?}", runs.len());
            most = most.max(runs.len());
        }
        (most, landed)
    }

    /// One merge a level at once, the merging shared among them, holds the runs down at every speed M27's exit
    /// measured, a merge reading 19 to 81 commits' entries in a commit's time, and at 16 and 140 beside them; where
    /// merges are too slow for the commits, a commit that waits at a full manifest keeps the runs within it, and the
    /// commits still land ([item 448](../../../../../../../docs/src/appendix/known-issues.md))
    #[test]
    fn one_merge_a_level_holds_the_runs_down() {
        use super::super::manifest::MOST_RUNS;
        // every commit lands, and the runs stay far within a manifest
        for speed in [16, 19, 50, 81, 140] {
            let (most, landed) = levels_at_once(speed, 100_000, None);
            assert_eq!(landed, 100_000);
            assert!(most <= 32, "{most} runs at once at a merge speed of {speed}");
        }
        // merges reading four commits' entries in a commit's time fall behind whatever runs at once, and pass a
        // manifest's runs within a few thousand commits
        let (most, _) = levels_at_once(4, 5_000, None);
        assert!(most > MOST_RUNS, "{most} runs at the most at a merge speed of 4");
        // a commit that waits at a full manifest keeps the runs within it, and the commits still land
        let (most, landed) = levels_at_once(4, 100_000, Some(MOST_RUNS));
        assert!(most <= MOST_RUNS);
        assert!(landed >= 25_000, "{landed} commits landed in 100,000 commits' time at a merge speed of 4");
    }
}
