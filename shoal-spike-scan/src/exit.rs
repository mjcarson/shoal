//! What M24's exit records: an arm's way, its seconds, its windows and its capture
//! ([M24's exit](../../docs/src/future-work/scans/m24-exit.md))
//!
//! The exit's driver (`m24-exit`) runs the reference cell and a client's scan on one client, so
//! the foreground rides the scan's own connections and link. Everything here is the part of it
//! that needs no node: how an arm is named, what a scan of the tagged table must hand out, the
//! per-second histograms the cell's operations are kept in, the windows cut from them at the
//! scan's marks, and the capture one arm writes. Like every spike's code it is thrown away once
//! the scans plan is done with it.

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

use crate::TAGS;

/// The tag a filtered scan keeps, a hundredth of the tagged rows
pub const KEPT_TAG: u32 = 7;

/// How an arm's scan reads the tagged table, or that it scans nothing
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Way {
    /// No scan: the cell alone over the same windows, the control
    Cell,
    /// Every row, answered in rows encoded on the shard
    Rows,
    /// Every row, answered in partitions the client decodes
    Partitions,
    /// The rows of one tag, held to the filter on the shard
    Filtered,
    /// Every row as its id and tag alone
    Projected,
}

impl Way {
    /// Whether this arm scans at all
    #[must_use]
    pub fn scans(self) -> bool {
        self != Way::Cell
    }

    /// How many rows a whole scan this way hands out, and the wrapping sum of their ids
    ///
    /// # Arguments
    ///
    /// * `tagged_rows` - How many tagged rows were loaded, ids from zero
    #[must_use]
    pub fn expects(self, tagged_rows: u64) -> (u64, u64) {
        match self {
            // no scan hands out nothing
            Way::Cell => (0, 0),
            // every id once
            Way::Rows | Way::Partitions | Way::Projected => {
                let sum = (0..tagged_rows).fold(0u64, u64::wrapping_add);
                (tagged_rows, sum)
            }
            // the ids of the kept tag alone
            Way::Filtered => {
                let kept = (0..tagged_rows).filter(|id| id % TAGS == u64::from(KEPT_TAG));
                kept.fold((0u64, 0u64), |(rows, sum), id| (rows + 1, sum.wrapping_add(id)))
            }
        }
    }
}

impl fmt::Display for Way {
    /// Write the way as an arm names it
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Way::Cell => "cell",
            Way::Rows => "rows",
            Way::Partitions => "partitions",
            Way::Filtered => "filtered",
            Way::Projected => "projected",
        };
        f.write_str(name)
    }
}

impl FromStr for Way {
    type Err = String;

    /// Read a way from an arm's name
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "cell" => Ok(Way::Cell),
            "rows" => Ok(Way::Rows),
            "partitions" => Ok(Way::Partitions),
            "filtered" => Ok(Way::Filtered),
            "projected" => Ok(Way::Projected),
            other => Err(format!(
                "{other} is no way to scan: cell, rows, partitions, filtered or projected"
            )),
        }
    }
}

/// A SplitMix64 stream, the cell's picks from a seed
#[derive(Debug, Clone)]
pub struct SplitMix {
    /// Where the stream is
    state: u64,
}

impl SplitMix {
    /// Start a stream
    ///
    /// # Arguments
    ///
    /// * `seed` - Where it starts
    #[must_use]
    pub fn new(seed: u64) -> Self {
        SplitMix { state: seed }
    }

    /// The stream's next value
    pub fn next(&mut self) -> u64 {
        // one SplitMix64 step
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    /// The stream's next value below a bound
    ///
    /// # Arguments
    ///
    /// * `bound` - One past the largest value, at least one
    pub fn below(&mut self, bound: u64) -> u64 {
        // the bias of a modulo is far under what a pick of a key needs
        self.next() % bound.max(1)
    }
}

/// One operation of the cell, as its worker reports it
#[derive(Debug, Clone, Copy)]
pub struct Op {
    /// Whether it was a get, an insert otherwise
    pub read: bool,
    /// When it was answered, in microseconds from the arm's start
    pub done_us: u64,
    /// How long it took, in microseconds
    pub latency_us: u64,
    /// Whether it was answered without an error
    pub ok: bool,
}

/// The longest latency a histogram keeps apart, a minute in microseconds
const LATENCY_CEILING_US: u64 = 60_000_000;

/// A fresh histogram of latencies in microseconds
fn histogram() -> Histogram<u64> {
    // three significant figures up to a minute: the bounds are constants that are valid
    Histogram::new_with_bounds(1, LATENCY_CEILING_US, 3).expect("the bounds of a latency histogram are valid")
}

/// One second of the cell's operations
#[derive(Debug, Clone)]
struct SecondOps {
    /// The gets answered in it
    reads: Histogram<u64>,
    /// The inserts answered in it
    inserts: Histogram<u64>,
    /// The operations answered with an error in it
    failed: u64,
}

impl SecondOps {
    /// An empty second
    fn new() -> Self {
        SecondOps {
            reads: histogram(),
            inserts: histogram(),
            failed: 0,
        }
    }
}

/// The cell's operations by the second each was answered in
#[derive(Debug, Default, Clone)]
pub struct Series {
    /// Each second from the arm's start
    seconds: Vec<SecondOps>,
}

/// A distribution of latencies, in microseconds
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Dist {
    /// How many operations
    pub count: u64,
    /// The mean
    pub mean_us: f64,
    /// The median
    pub p50_us: u64,
    /// The 99th percentile
    pub p99_us: u64,
    /// The 99.9th percentile
    pub p999_us: u64,
    /// The longest
    pub max_us: u64,
}

impl Dist {
    /// Summarize a histogram
    ///
    /// # Arguments
    ///
    /// * `hist` - The latencies
    fn of(hist: &Histogram<u64>) -> Self {
        // an empty histogram has no percentiles worth the name
        if hist.is_empty() {
            return Dist::default();
        }
        Dist {
            count: hist.len(),
            mean_us: hist.mean(),
            p50_us: hist.value_at_quantile(0.50),
            p99_us: hist.value_at_quantile(0.99),
            p999_us: hist.value_at_quantile(0.999),
            max_us: hist.max(),
        }
    }
}

/// One second of an arm, as its capture keeps it
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Second {
    /// The second, from the arm's start
    pub at: u64,
    /// The gets answered in it
    pub reads: u64,
    /// The inserts answered in it
    pub inserts: u64,
    /// The operations answered with an error in it
    pub failed: u64,
    /// The gets' median, in microseconds
    pub read_p50_us: u64,
    /// The gets' 99th percentile, in microseconds
    pub read_p99_us: u64,
    /// The inserts' median, in microseconds
    pub insert_p50_us: u64,
    /// The inserts' 99th percentile, in microseconds
    pub insert_p99_us: u64,
    /// The rows the scan handed out in it
    #[serde(default)]
    pub scan_rows: u64,
    /// The body bytes the scan's pages carried in it
    #[serde(default)]
    pub scan_bytes: u64,
    /// The pages the scan was answered in it
    #[serde(default)]
    pub scan_pages: u64,
    /// The driver process's cpu in it, in milliseconds
    #[serde(default)]
    pub cpu_ms: u64,
}

/// A window of an arm: its seconds from one mark to another, taken together
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Window {
    /// How many seconds it holds
    pub secs: u64,
    /// The operations answered a second
    pub ops_per_sec: f64,
    /// The operations answered with an error
    pub failed: u64,
    /// Every get of the window
    pub read: Dist,
    /// Every insert of the window
    pub insert: Dist,
    /// The median over its seconds of each second's read p99, in microseconds
    pub read_p99_second_median_us: u64,
    /// The median over its seconds of each second's insert p99, in microseconds
    pub insert_p99_second_median_us: u64,
}

/// The median of some values, the lower of the middle two
///
/// # Arguments
///
/// * `values` - The values, in any order
#[must_use]
pub fn median(mut values: Vec<u64>) -> u64 {
    // nothing has no median
    if values.is_empty() {
        return 0;
    }
    values.sort_unstable();
    values[(values.len() - 1) / 2]
}

impl Series {
    /// Record an operation in the second it was answered in
    ///
    /// # Arguments
    ///
    /// * `op` - The operation
    pub fn record(&mut self, op: Op) {
        // the second it was answered in, every second before it kept even when empty
        let at = usize::try_from(op.done_us / 1_000_000).unwrap_or(usize::MAX);
        while self.seconds.len() <= at {
            self.seconds.push(SecondOps::new());
        }
        let second = &mut self.seconds[at];
        // an error is counted, never timed: its latency is a refusal's
        if !op.ok {
            second.failed += 1;
            return;
        }
        // a latency past the ceiling is kept at it
        let latency = op.latency_us.clamp(1, LATENCY_CEILING_US);
        let hist = if op.read { &mut second.reads } else { &mut second.inserts };
        hist.record(latency).expect("a clamped latency is within the histogram's bounds");
    }

    /// How many seconds have an operation or come before one that has
    #[must_use]
    pub fn len(&self) -> u64 {
        self.seconds.len() as u64
    }

    /// Whether no operation was recorded
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.seconds.is_empty()
    }

    /// Every second as a capture keeps it, the scan's and the cpu's figures left at zero
    #[must_use]
    pub fn seconds(&self) -> Vec<Second> {
        self.seconds
            .iter()
            .enumerate()
            .map(|(at, second)| Second {
                at: at as u64,
                reads: second.reads.len(),
                inserts: second.inserts.len(),
                failed: second.failed,
                read_p50_us: Dist::of(&second.reads).p50_us,
                read_p99_us: Dist::of(&second.reads).p99_us,
                insert_p50_us: Dist::of(&second.inserts).p50_us,
                insert_p99_us: Dist::of(&second.inserts).p99_us,
                ..Second::default()
            })
            .collect()
    }

    /// The seconds from one to another taken together
    ///
    /// # Arguments
    ///
    /// * `from` - The first second of the window
    /// * `to` - One past its last second
    #[must_use]
    pub fn window(&self, from: u64, to: u64) -> Window {
        // the seconds the window holds, none past what was recorded
        let end = usize::try_from(to).unwrap_or(usize::MAX).min(self.seconds.len());
        let start = usize::try_from(from).unwrap_or(usize::MAX).min(end);
        let held = &self.seconds[start..end];
        // every operation of the window in one histogram a kind
        let (mut reads, mut inserts, mut failed) = (histogram(), histogram(), 0);
        for second in held {
            reads.add(&second.reads).expect("histograms of one shape add");
            inserts.add(&second.inserts).expect("histograms of one shape add");
            failed += second.failed;
        }
        // and each second's own p99, whose median a round is read by too
        let read_p99s = held.iter().filter(|second| !second.reads.is_empty());
        let read_p99s: Vec<u64> = read_p99s.map(|second| second.reads.value_at_quantile(0.99)).collect();
        let insert_p99s = held.iter().filter(|second| !second.inserts.is_empty());
        let insert_p99s: Vec<u64> = insert_p99s.map(|second| second.inserts.value_at_quantile(0.99)).collect();
        let secs = held.len() as u64;
        Window {
            secs,
            ops_per_sec: if secs == 0 { 0.0 } else { (reads.len() + inserts.len()) as f64 / secs as f64 },
            failed,
            read: Dist::of(&reads),
            insert: Dist::of(&inserts),
            read_p99_second_median_us: median(read_p99s),
            insert_p99_second_median_us: median(insert_p99s),
        }
    }
}

/// What an arm's scan did
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ScanOutcome {
    /// Whether it read its table to the end
    pub finished: bool,
    /// What ended it early, if anything did
    pub error: Option<String>,
    /// How long it ran, in milliseconds
    pub millis: u64,
    /// How long its first page took, in milliseconds
    pub first_page_ms: u64,
    /// The rows it handed out
    pub rows: u64,
    /// The rows a whole scan this way hands out
    pub rows_expected: u64,
    /// The wrapping sum of the ids it handed out
    pub id_sum: u64,
    /// The wrapping sum a whole scan this way hands out
    pub id_sum_expected: u64,
    /// The pages it was answered
    pub pages: u64,
    /// The bytes of their bodies
    pub bytes: u64,
    /// The rows its pages read on their shards, before its filter
    pub rows_read: u64,
    /// The pages asked again
    pub asked_again: u64,
    /// The tablets a page refused as another executor's
    pub hosted_elsewhere: u64,
    /// The pages that ended inside a partition
    pub cut: u64,
    /// The streams it made
    pub streams: u64,
    /// The longest data frame a body came in
    pub longest_frame: u32,
    /// The driver process's cpu while it ran, in milliseconds
    pub cpu_ms: u64,
    /// How many times the table was scanned whole, one unless an arm repeats its scan for a time
    /// ([F147](../../docs/src/features/scan-link-pace.md)'s sweep)
    #[serde(default)]
    pub passes: u64,
    /// The pages asked ahead of a page's rows
    /// ([X39](../../docs/src/future-work/scans/spikes.md#x39-the-next-cursor-sent-ahead-priced))
    #[serde(default)]
    pub asked_ahead: u64,
    /// Of those, the pages given up with the page they were asked ahead of
    #[serde(default)]
    pub ahead_given_up: u64,
}

impl ScanOutcome {
    /// Fold another pass of the same scan into these: its counts summed, its first error kept, and
    /// finished only if every pass finished
    ///
    /// # Arguments
    ///
    /// * `pass` - The pass
    pub fn absorb(&mut self, pass: &ScanOutcome) {
        // the first pass is taken whole
        if self.passes == 0 {
            *self = pass.clone();
            self.passes = 1;
            return;
        }
        self.passes += 1;
        self.finished &= pass.finished;
        if self.error.is_none() {
            self.error.clone_from(&pass.error);
        }
        self.millis += pass.millis;
        self.rows += pass.rows;
        self.id_sum = self.id_sum.wrapping_add(pass.id_sum);
        self.pages += pass.pages;
        self.bytes += pass.bytes;
        self.rows_read += pass.rows_read;
        self.asked_again += pass.asked_again;
        self.hosted_elsewhere += pass.hosted_elsewhere;
        self.cut += pass.cut;
        self.streams += pass.streams;
        self.longest_frame = self.longest_frame.max(pass.longest_frame);
        self.cpu_ms += pass.cpu_ms;
        self.asked_ahead += pass.asked_ahead;
        self.ahead_given_up += pass.ahead_given_up;
    }

    /// Whether the scan handed out every row it should have, once
    #[must_use]
    pub fn whole(&self) -> bool {
        self.finished && self.rows == self.rows_expected && self.id_sum == self.id_sum_expected
    }
}

/// What an arm was run with
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Settings {
    /// How many of the cell's operations are in flight
    pub depth: usize,
    /// The seconds before the first window, which no figure reads
    pub warmup: u64,
    /// The seconds of the window before the scan
    pub before: u64,
    /// The seconds a control's middle window lasts, and the longest a scan is waited for
    pub during: u64,
    /// The seconds of the window after the scan
    pub after: u64,
    /// The cell's rows loaded before the arm
    pub cell_rows: u64,
    /// The tagged rows loaded before the arm
    pub tagged_rows: u64,
    /// A row's body, in bytes
    pub width: usize,
    /// The seed the rows and the picks are made from
    pub seed: u64,
    /// The scan's streams a shard, the client's own default when none is named
    pub streams: Option<usize>,
    /// Whether each stream asked its next page ahead of its page's rows (X39)
    #[serde(default)]
    pub ahead: bool,
}

/// The seconds an arm's windows are cut at, from its start
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Marks {
    /// When the warmup ended and the window before began
    pub before: u64,
    /// When the scan was asked, or a control's middle window began
    pub scan: u64,
    /// When the scan ended and the window after began
    pub after: u64,
    /// When the arm ended
    pub end: u64,
}

/// One arm's capture
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Capture {
    /// The arm's label, its round and its place in it
    pub label: String,
    /// How its scan read, as [`Way`] names it
    pub way: String,
    /// Whether the scan ran with no cell beside it
    pub alone: bool,
    /// Whether the scanned rows were resident, as the run's script says
    pub resident: bool,
    /// The node it drove
    pub addr: String,
    /// When the arm began, in milliseconds since the epoch
    pub started_unix_ms: u64,
    /// What it was run with
    pub settings: Settings,
    /// Where its windows are cut
    pub marks: Marks,
    /// The window before the scan
    pub before: Window,
    /// The window beside the scan
    pub during: Window,
    /// The window after the scan
    pub after: Window,
    /// The driver process's cpu in each window, in milliseconds
    pub cpu_ms: [u64; 3],
    /// What the scan did, when the arm scanned
    pub scan: Option<ScanOutcome>,
    /// Every second of the arm
    pub seconds: Vec<Second>,
}

/// The clock ticks a second `/proc` counts cpu in, which Linux fixes at a hundred for user space
const TICKS_PER_SEC: u64 = 100;

/// The cpu a `/proc/<pid>/stat` line says its process has used, in milliseconds
///
/// # Arguments
///
/// * `stat` - The line
#[must_use]
pub fn cpu_ms_of(stat: &str) -> Option<u64> {
    // the command is in parentheses and may hold spaces, so the fields are counted after it
    let rest = &stat[stat.rfind(')')? + 1..];
    let mut fields = rest.split_ascii_whitespace();
    // utime and stime are the 14th and 15th fields of the line, the 12th and 13th after the command
    let user: u64 = fields.nth(11)?.parse().ok()?;
    let system: u64 = fields.next()?.parse().ok()?;
    Some((user + system) * 1000 / TICKS_PER_SEC)
}

/// The cpu this process has used, in milliseconds, or zero where `/proc` does not say
#[must_use]
pub fn process_cpu_ms() -> u64 {
    std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|stat| cpu_ms_of(&stat))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::{cpu_ms_of, median, Op, Series, SplitMix, Way, KEPT_TAG};

    /// Every way reads back from the name it writes, and anything else is refused by name
    #[test]
    fn a_way_reads_back_from_its_name() {
        for way in [Way::Cell, Way::Rows, Way::Partitions, Way::Filtered, Way::Projected] {
            assert_eq!(way.to_string().parse::<Way>(), Ok(way));
        }
        assert!("sideways".parse::<Way>().unwrap_err().contains("sideways"));
        assert!(!Way::Cell.scans() && Way::Rows.scans());
    }

    /// A whole scan hands out every id once, and a filtered one the ids of its tag alone
    #[test]
    fn a_way_knows_what_a_whole_scan_hands_out() {
        assert_eq!(Way::Cell.expects(1000), (0, 0));
        assert_eq!(Way::Rows.expects(1000), (1000, 499_500));
        assert_eq!(Way::Partitions.expects(1000), Way::Rows.expects(1000));
        assert_eq!(Way::Projected.expects(1000), Way::Rows.expects(1000));
        // ten ids of a thousand carry the tag: 7, 107, ..., 907
        let sum: u64 = (0..10).map(|n| n * 100 + u64::from(KEPT_TAG)).sum();
        assert_eq!(Way::Filtered.expects(1000), (10, sum));
    }

    /// A stream is its seed's alone and stays below its bound
    #[test]
    fn a_stream_is_its_seeds_alone() {
        let (mut one, mut two, mut other) = (SplitMix::new(5), SplitMix::new(5), SplitMix::new(6));
        let first: Vec<u64> = (0..8).map(|_| one.next()).collect();
        assert_eq!(first, (0..8).map(|_| two.next()).collect::<Vec<u64>>());
        assert_ne!(first, (0..8).map(|_| other.next()).collect::<Vec<u64>>());
        assert!((0..1000).all(|_| one.below(17) < 17));
        assert_eq!(one.below(0), 0);
    }

    /// An operation is kept in the second it was answered in, an error counted and never timed
    #[test]
    fn a_window_is_its_seconds_taken_together() {
        let mut series = Series::default();
        // second zero: a hundred gets of 100 to 199 us and one insert
        for n in 0..100 {
            series.record(Op { read: true, done_us: 500_000, latency_us: 100 + n, ok: true });
        }
        series.record(Op { read: false, done_us: 900_000, latency_us: 2_000, ok: true });
        // second two: slower gets and a failure, second one empty between them
        for n in 0..100 {
            series.record(Op { read: true, done_us: 2_100_000, latency_us: 1_000 + n, ok: true });
        }
        series.record(Op { read: true, done_us: 2_200_000, latency_us: 5, ok: false });
        assert_eq!(series.len(), 3);
        let seconds = series.seconds();
        assert_eq!((seconds[0].reads, seconds[0].inserts, seconds[0].failed), (100, 1, 0));
        assert_eq!((seconds[1].reads, seconds[1].read_p99_us), (0, 0));
        assert_eq!((seconds[2].reads, seconds[2].failed), (100, 1));
        // the first second alone
        let first = series.window(0, 1);
        assert_eq!((first.secs, first.read.count, first.insert.count, first.failed), (1, 100, 1, 0));
        assert!((198..=199).contains(&first.read.p99_us), "{}", first.read.p99_us);
        assert!((first.ops_per_sec - 101.0).abs() < 1e-9);
        // all three: the p99 is the slow second's, and an empty second is in no median
        let all = series.window(0, 3);
        assert_eq!((all.secs, all.read.count, all.failed), (3, 200, 1));
        assert!(all.read.p99_us >= 1_090, "{}", all.read.p99_us);
        assert_eq!(all.read_p99_second_median_us, first.read.p99_us);
        // a window past the series holds what there is, and an empty one nothing
        assert_eq!(series.window(2, 50).secs, 1);
        assert_eq!(series.window(7, 9).secs, 0);
        assert_eq!(series.window(7, 9).read.count, 0);
    }

    /// The median is the lower of the middle two, and nothing's is zero
    #[test]
    fn a_median_is_the_lower_middle() {
        assert_eq!(median(Vec::new()), 0);
        assert_eq!(median(vec![9]), 9);
        assert_eq!(median(vec![4, 1, 3, 2]), 2);
        assert_eq!(median(vec![5, 1, 3]), 3);
    }

    /// A process's cpu is read past a command that holds spaces and parentheses
    #[test]
    fn a_stat_lines_cpu_is_read_past_its_command() {
        let stat = "4242 (m24 exit) x) S 1 4242 4242 0 -1 4194304 100 0 0 0 250 50 0 0 20 0 9 0 100 1 1";
        assert_eq!(cpu_ms_of(stat), Some(3_000));
        assert_eq!(cpu_ms_of("no command here"), None);
        assert_eq!(cpu_ms_of("1 (short) S 1 2"), None);
    }
}
