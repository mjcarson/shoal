//! A query watched on a timer: when it runs next, the run that is out, and what changed from one run to the next
//!
//! # Invariants
//!
//! **A run never overlaps the one before it.** The timer of the next is set only once a run is over, and there is one timer or one
//! run out, never both. So a run that takes longer than the interval puts the next one off, to the next whole interval after it.
//!
//! **A run is shown whole or not at all.** Its rows are gathered in a grid of its own, and are put in the tab's only once all are in,
//! so the rows before stay up meanwhile and nothing is called changed or gone for a page that is still to come.
//!
//! **A row is said to be new or gone only where the run that lacks it read everything.** One that met its `LIMIT` may have left it out.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::task::AbortHandle;
use uuid::Uuid;

use super::compare::{key_of, told_by};
use super::grid::Grid;
use super::trail::Trail;
use super::{ScanView, running};
use super::progress::{BETWEEN, count};

/// How many runs a change is marked for, the one it came in among them
pub(super) const MARKED_RUNS: u8 = 3;

/// A run of a watched query that has yet to answer in whole
#[derive(Debug, Clone)]
pub(super) struct Out {
    /// The tab's hold on it
    pub(super) view: ScanView,
    /// The rows it handed out so far, none for a `SELECT` until it answers
    pub(super) grid: Option<Grid>,
}

/// A query a tab runs again and again
#[derive(Debug, Clone)]
pub struct Watch {
    /// What its timer's events are told by
    pub(super) id: Uuid,
    /// The statement, as it is run
    pub(super) statement: String,
    /// How long from when one run begins to when the next does
    every: Duration,
    /// The runs that ended
    runs: u64,
    /// When the last run began
    began: Instant,
    /// What wakes it for the next run, while that is waited for
    timer: Option<AbortHandle>,
    /// The run that is out, none while the first is, which is the tab's own
    pub(super) out: Option<Out>,
}

impl Watch {
    /// A watch whose first run has just begun
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    /// * `every` - How long from when one run begins to when the next does
    pub(super) fn new(statement: String, every: Duration) -> Self {
        Watch { id: Uuid::new_v4(), statement, every, runs: 0, began: Instant::now(), timer: None, out: None }
    }

    /// How many of its runs ended
    #[must_use]
    pub fn runs(&self) -> u64 {
        self.runs
    }

    /// Whether neither a run is out nor the next is waited for
    pub(super) fn idle(&self) -> bool {
        self.out.is_none() && self.timer.is_none()
    }

    /// How long it is until the next run: to the first whole interval since the last began that is still to come
    pub(super) fn due_in(&self) -> Duration {
        until_next(self.every, self.began.elapsed())
    }

    /// Wait for the next run
    ///
    /// # Arguments
    ///
    /// * `timer` - What wakes it
    pub(super) fn wait(&mut self, timer: AbortHandle) {
        self.timer = Some(timer);
    }

    /// Take that the time of the next run has come, which nothing is waited for after
    pub(super) fn woken(&mut self) {
        self.timer = None;
    }

    /// Begin a run
    ///
    /// # Arguments
    ///
    /// * `out` - The run
    pub(super) fn begin(&mut self, out: Out) {
        self.began = Instant::now();
        self.out = Some(out);
    }

    /// Count a run that ended, whatever it came to
    pub(super) fn ended(&mut self) {
        self.runs += 1;
    }

    /// The run that is out, if a flag is its own
    ///
    /// # Arguments
    ///
    /// * `alive` - The flag an answer came with
    pub(super) fn out_of(&mut self, alive: &Arc<AtomicBool>) -> Option<&mut Out> {
        self.out.as_mut().filter(|out| Arc::ptr_eq(&out.view.alive, alive) && alive.load(Ordering::SeqCst))
    }

    /// Whether a flag is that of the run that is out
    ///
    /// # Arguments
    ///
    /// * `alive` - The flag an answer came with
    pub(super) fn is_out(&self, alive: &Arc<AtomicBool>) -> bool {
        self.out.as_ref().is_some_and(|out| Arc::ptr_eq(&out.view.alive, alive) && alive.load(Ordering::SeqCst))
    }

    /// How long the run that is out has been
    pub(super) fn elapsed(&self) -> Option<Duration> {
        self.out.as_ref().map(|_| self.began.elapsed())
    }

    /// Run nothing more, giving up on what is out
    pub(super) fn stop(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
        if let Some(mut out) = self.out.take() {
            out.view.stop();
        }
    }

    /// What the title of the results says of it
    ///
    /// # Arguments
    ///
    /// * `held` - Why no run may replace the rows now, if none may
    pub(super) fn said(&self, held: Option<&str>) -> String {
        let mut said = format!("watching every {:?}{BETWEEN}run {}", self.every, self.runs);
        if let Some(why) = held {
            said.push_str(&format!("{BETWEEN}held while {why}"));
        } else if let Some(ran) = self.elapsed().filter(|ran| *ran >= self.every.min(SLOW)) {
            // one that answers at once would only make the title flicker
            said.push_str(&format!("{BETWEEN}the next {} {}", running::spinner(ran), running::time(ran)));
        }
        said
    }

    /// What is said once it is stopped
    pub(super) fn stopped(&self) -> String {
        format!("the watch was stopped after {}", count(self.runs, "run"))
    }
}

/// How long a run is out before the title says so
const SLOW: Duration = Duration::from_secs(1);

/// How long it is from now to the next whole interval
///
/// # Arguments
///
/// * `every` - The interval
/// * `ran` - How long ago the first of them began
fn until_next(every: Duration, ran: Duration) -> Duration {
    let every = every.as_nanos().max(1);
    Duration::from_nanos(u64::try_from(every - ran.as_nanos() % every).unwrap_or(u64::MAX))
}

/// What marks a whole row that the run before did not have
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Came {
    /// It was not there
    New,
    /// It may have been, since that run met its `LIMIT`
    Unknown,
}

/// What changed of a row, and how many runs ago each did, from one for the last
#[derive(Debug, Clone, Default)]
struct Row {
    /// Whether the row itself is one the run before it did not have
    came: Option<(Came, u8)>,
    /// The columns whose values changed, by their places
    cells: Vec<(usize, u8)>,
}

/// What changed in a watched query's rows over its last few runs
#[derive(Debug, Clone, Default)]
pub(super) struct Changes {
    /// Each row that changed, by its number
    rows: HashMap<u64, Row>,
    /// How many rows went at each of the last few runs, the newest first
    gone: [u64; MARKED_RUNS as usize],
    /// What an aggregate's total was at each run
    trail: Trail,
    /// Why the last run failed, if it did
    failed: Option<String>,
}

/// Whether an answer has every row there was to read
///
/// # Arguments
///
/// * `grid` - The answer
fn read_all(grid: &Grid) -> bool {
    grid.limit.is_none_or(|limit| (grid.rows.len() as u64) < limit)
}

impl Changes {
    /// What there is to say of a first run, which changed nothing
    ///
    /// # Arguments
    ///
    /// * `first` - Its answer
    pub(super) fn of(first: &Grid) -> Self {
        let mut changes = Changes::default();
        changes.follow(first);
        changes
    }

    /// Keep what an aggregate came to, where an answer is one's only total
    ///
    /// # Arguments
    ///
    /// * `grid` - The answer
    fn follow(&mut self, grid: &Grid) {
        if grid.is_total() && !grid.is_grouped() {
            self.trail.add(grid.rows.front().map(Vec::as_slice));
        }
    }

    /// Say that a run failed, which leaves the rows and their marks as they are
    ///
    /// # Arguments
    ///
    /// * `why` - Why it did
    pub(super) fn fail(&mut self, why: String) {
        self.failed = Some(why);
        self.trail.add(None);
    }

    /// Take the next run's answer, handing back the number a row of the one before has in it
    ///
    /// A row is the one with its key. Where an answer lacks part of the key it is the one that is wholly the same, so one that changed is new.
    ///
    /// # Arguments
    ///
    /// * `old` - The answer before
    /// * `new` - The answer
    /// * `wanted` - The number of the row to look for
    pub(super) fn next(&mut self, old: &Grid, new: &Grid, wanted: u64) -> Option<u64> {
        let key = told_by(old).unwrap_or_else(|_| (0..old.columns.len()).collect());
        // the rows before by their keys, more than one under a key only where an answer repeats it
        let mut held: HashMap<Vec<&str>, VecDeque<u64>> = HashMap::with_capacity(old.rows.len());
        for (row, number) in old.rows.iter().zip(old.first()..) {
            held.entry(key_of(row, &key)).or_default().push_back(number);
        }
        let came = if read_all(old) { Came::New } else { Came::Unknown };
        // what is marked already is a run older, and is let go once it was marked for long enough
        let older = |age: u8| (age < MARKED_RUNS).then_some(age + 1);
        let mut rows = HashMap::new();
        let mut found = None;
        let mut kept = 0;
        for (row, number) in new.rows.iter().zip(new.first()..) {
            let changed = match held.get_mut(&key_of(row, &key)).and_then(VecDeque::pop_front) {
                None => Row { came: Some((came, 1)), cells: Vec::new() },
                Some(was) => {
                    kept += 1;
                    if was == wanted {
                        found = Some(number);
                    }
                    let before = self.rows.remove(&was).unwrap_or_default();
                    let values = old.row(was).map(Vec::as_slice).unwrap_or_default();
                    let cells = (0..row.len()).filter_map(|at| {
                        if values.get(at) != row.get(at) {
                            return Some((at, 1));
                        }
                        let (_, age) = before.cells.iter().find(|(column, _)| *column == at)?;
                        Some((at, older(*age)?))
                    });
                    Row { cells: cells.collect(), came: before.came.and_then(|(came, age)| Some((came, older(age)?))) }
                }
            };
            if changed.came.is_some() || !changed.cells.is_empty() {
                rows.insert(number, changed);
            }
        }
        self.rows = rows;
        // a row that is not in an answer that met its limit may be past it
        self.gone.rotate_right(1);
        self.gone[0] = if read_all(new) { old.rows.len() as u64 - kept } else { 0 };
        self.failed = None;
        self.follow(new);
        found
    }

    /// What marks a row: `+` for one that is new, `?` for one that may be, `*` for one with a value that changed, or a space
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    pub(super) fn mark(&self, number: u64) -> char {
        match self.rows.get(&number) {
            None => ' ',
            Some(Row { came: Some((Came::New, _)), .. }) => '+',
            Some(Row { came: Some((Came::Unknown, _)), .. }) => '?',
            Some(_) => '*',
        }
    }

    /// Whether a row's value in a column changed in one of the last few runs
    ///
    /// # Arguments
    ///
    /// * `number` - The row's number
    /// * `column` - The column's place
    pub(super) fn changed(&self, number: u64, column: usize) -> bool {
        self.rows.get(&number).is_some_and(|row| row.cells.iter().any(|(at, _)| *at == column))
    }

    /// What is said of the rows that went over the last few runs, if any did
    pub(super) fn gone(&self) -> Option<String> {
        let gone = self.gone.iter().sum();
        (gone > 0).then(|| format!("{} gone", count(gone, "row")))
    }

    /// Why the last run failed, if it did
    pub(super) fn failed(&self) -> Option<&str> {
        self.failed.as_deref()
    }

    /// What an aggregate's total was at each run
    pub(super) fn trail(&self) -> &Trail {
        &self.trail
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shoal::shared::queries::parser::{FieldInfo, FieldRole};

    /// An answer whose key is its first column
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows, each value between spaces
    /// * `limit` - The limit it was held to, if it was to one
    fn answer(rows: &[&str], limit: Option<u64>) -> Grid {
        let key = FieldInfo { name: "id", role: Some(FieldRole::Partition) };
        let mut grid = Grid::of_table(&["id", "at"], Some(vec![key]));
        grid.push(rows.iter().map(|row| row.split(' ').map(str::to_owned).collect()).collect());
        grid.limit = limit;
        grid
    }

    /// The mark of each row of an answer, in order
    ///
    /// # Arguments
    ///
    /// * `changes` - What changed
    /// * `grid` - The answer
    fn marks(changes: &Changes, grid: &Grid) -> String {
        (1..=grid.rows.len() as u64).map(|number| changes.mark(number)).collect()
    }

    /// A row is found by its key wherever it is, and what changed of it is marked for a few runs
    #[test]
    fn a_change_is_marked_for_a_few_runs() {
        let first = answer(&["a 1", "b 1", "c 1"], None);
        let mut changes = Changes::of(&first);
        assert_eq!(marks(&changes, &first), "   ");
        let second = answer(&["b 2", "a 1", "d 1"], None);
        // the row that was second is first now
        assert_eq!(changes.next(&first, &second, 2), Some(1));
        assert_eq!(marks(&changes, &second), "* +");
        assert!(changes.changed(1, 1) && !changes.changed(1, 0));
        assert_eq!(changes.gone().as_deref(), Some("1 row gone"));
        // the same answer again and again, until nothing is marked
        for (left, gone) in [("* +", Some("1 row gone")), ("* +", Some("1 row gone")), ("   ", None)] {
            assert_eq!(changes.next(&second, &second, 9), None);
            assert_eq!(marks(&changes, &second), left);
            assert_eq!(changes.gone().as_deref(), gone);
        }
    }

    /// A row a limit may have left out of an answer is neither new in the next nor gone from it
    #[test]
    fn a_row_past_a_limit_is_neither_new_nor_gone() {
        let first = answer(&["a 1", "b 1"], Some(2));
        let mut changes = Changes::of(&first);
        let second = answer(&["b 1", "c 1"], Some(2));
        changes.next(&first, &second, 1);
        assert_eq!((marks(&changes, &second).as_str(), changes.gone()), (" ?", None));
    }

    /// The next run is at the next whole interval, however long the one before it took
    #[test]
    fn the_next_run_is_at_a_whole_interval() {
        let ms = Duration::from_millis;
        for (ran, left) in [(0, 200), (50, 150), (200, 200), (730, 70)] {
            assert_eq!(until_next(ms(200), ms(ran)), ms(left), "{ran}");
        }
    }
}
