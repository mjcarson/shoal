//! An order index's merges: which runs merge, and the merge itself, in steps that give the shard up
//! ([F162](../../../../../../../docs/src/features/order-index-storage.md))
//!
//! X21's spike merged by the archive map's rule, the newest run into the one below it while it held a
//! quarter of it, and so rewrote every entry 4.7 to 6.2 times in 40 s; and it parsed sixteen pages at a
//! time into owned entries, so a poll ran to a millisecond and a half. Here runs merge by tiering: four
//! of a level into one of the next, so an entry is rewritten once a level, about log4 of the commits that
//! made it, and an index holds at most three runs a level. A merge walks each input's pages where they
//! lie, reads the next 64 KiB of each ahead of its walk, copies an entry's bytes only into the page it
//! writes, and gives the shard up once [`STEP`] of the wall has passed.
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
/// cost more than it saves; a step reads its clock every [`CHECK_ENTRIES`] entries and at every page, and
/// yields once this much has passed. A poll then runs this long and one unit of work more, which on a
/// Zen1 host is two to three times europa's.
pub const STEP: Duration = Duration::from_micros(20);

/// The entries a step works through between reads of its clock: at 110 to 150 ns an entry on europa, a
/// step past its length overruns it by a few microseconds at most
pub const CHECK_ENTRIES: usize = 16;

/// The runs of one level merged into one of the next
pub const FAN_IN: usize = 4;

/// A share of the wall a background task takes before it gives its shard up
#[derive(Debug)]
pub struct Budget {
    /// How long a step may run
    step: Duration,
    /// When the step began
    since: Instant,
    /// How many times it gave the shard up
    yields: u64,
}

impl Budget {
    /// A budget of steps of some length; zero gives the shard up at every check
    ///
    /// # Arguments
    ///
    /// * `step` - How long a step may run
    #[must_use]
    pub fn new(step: Duration) -> Self {
        Budget {
            step,
            since: Instant::now(),
            yields: 0,
        }
    }

    /// Whether this step has run its length
    #[must_use]
    pub fn due(&self) -> bool {
        // the wall since the step began
        self.since.elapsed() >= self.step
    }

    /// Give the shard up if this step has run its length: called every [`CHECK_ENTRIES`] entries and at
    /// every page
    pub async fn spend(&mut self) {
        // the wall since the step began
        if self.due() {
            // the queue's time slice handed on: the compactor's queue has a goal of 100 ms, so only an
            // unconditional yield gives the shard's loop its turn
            glommio::executor().yield_task_queue_now().await;
            self.yields += 1;
            self.since = Instant::now();
        }
    }

    /// Give the shard up now, whatever this step has run, and begin the next
    pub async fn yield_now(&mut self) {
        // the queue's time slice handed on, as a step past its length does
        glommio::executor().yield_task_queue_now().await;
        self.yields += 1;
        self.since = Instant::now();
    }

    /// How many times it gave the shard up
    #[must_use]
    pub fn yields(&self) -> u64 {
        self.yields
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
/// The newest four runs of one level merge into one of the next, so levels never fall from the newest
/// run to the oldest, an index holds at most three runs a level, and an entry is rewritten once a level.
///
/// # Arguments
///
/// * `runs` - Each run's level and entries, newest first
#[must_use]
pub fn plan(runs: &[(u8, u64)]) -> Option<MergePlan> {
    // the newest four of one level make one of the next
    if runs.len() >= FAN_IN {
        let level = runs[0].0;
        if runs[..FAN_IN].iter().all(|(run_level, _)| *run_level == level) {
            return Some(MergePlan {
                from: 0,
                to: FAN_IN,
                level: level.saturating_add(1),
            });
        }
    }
    None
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

    /// Step past the entry the walk is at; true if a new page or block was entered
    async fn advance(&mut self) -> Result<bool, ServerError> {
        // the next entry of this page, or the next page, or the next block
        self.entry += 1;
        if self.entry < self.count {
            return Ok(false);
        }
        self.page += 1;
        self.enter()?;
        if self.page >= self.block_pages {
            self.refill().await?;
        }
        Ok(true)
    }
}

/// Merge runs into a writer, the newest entry of each key kept: their pages walked where they lie,
/// each checked as it is entered, and the shard given up within the budget at every page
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
    // every input walked from its first page
    let mut sources = Vec::with_capacity(inputs.len());
    for run in inputs {
        sources.push(RunSource::open(run.clone()).await?);
    }
    // the key taken, copied so the sources can move past it, and the entries taken since the clock was read
    let mut taken: Vec<u8> = Vec::with_capacity(MAX_KEY);
    let mut since_check = 0usize;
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
                // a full page is written, the shard given up if its step has run, and the entry pushed again
                writer.write_page().await?;
                budget.spend().await;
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
            if source.head().is_some_and(|(key, _)| key == taken.as_slice()) && source.advance().await? {
                // a new page entered is a page's work, so the step is checked
                budget.spend().await;
            }
        }
        // and the step checked every few entries, whatever they filled
        since_check += 1;
        if since_check >= CHECK_ENTRIES {
            since_check = 0;
            budget.spend().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{plan, FAN_IN};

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
            while let Some(step) = plan(&runs) {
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
        assert_eq!(plan(&[(0, 1); FAN_IN - 1]), None);
        assert_eq!(plan(&[(0, 1), (0, 1), (0, 1), (1, 1)]), None);
        assert_eq!(plan(&[(0, 1); FAN_IN]).map(|step| (step.from, step.to, step.level)), Some((0, FAN_IN, 1)));
    }
}
