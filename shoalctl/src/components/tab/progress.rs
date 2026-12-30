//! What an answer cost, and how far a scan has got: its rows and pages, how fast they came, and the nodes they came from

use shoal::client::Errors;
use shoal::client::scans::PageFacts;
use shoal::shared::placement::TABLET_COUNT;
use shoal::shared::protocol::scan::TabletSet;
use shoaladm::wizard::view::human_bytes;
use std::collections::VecDeque;
use std::time::{Duration, Instant};
use unicode_width::UnicodeWidthStr;

use super::running;

/// What stands between two figures of a line
pub(super) const BETWEEN: &str = " · ";

/// The most pages of a scan kept each by itself, its earliest let go of, as decided with the user (2026-12-24)
pub const LATEST_PAGES: usize = 1_000;

/// What an answer that came whole cost, measured where it was received
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cost {
    /// How long it was waited for, from when its query was sent
    pub took: Duration,
    /// The bytes it was on the wire
    pub bytes: u64,
}

impl Cost {
    /// It as it is drawn after what the answer was
    #[must_use]
    pub fn said(&self) -> String {
        format!("{}{BETWEEN}{}", human_bytes(self.bytes), running::took(self.took))
    }
}

/// Times at which something was being read
#[derive(Debug, Clone, Default)]
struct Spans(Vec<(Instant, Instant)>);

impl Spans {
    /// Add the time between two, which may touch or cover others
    ///
    /// # Arguments
    ///
    /// * `from` - When it began
    /// * `to` - When it ended
    fn add(&mut self, mut from: Instant, mut to: Instant) {
        // several pages are read at once, so the times that touch this one's are made one with it
        let first = self.0.partition_point(|(_, end)| *end < from);
        let past = self.0.partition_point(|(start, _)| *start <= to);
        if first < past {
            from = from.min(self.0[first].0);
            to = to.max(self.0[past - 1].1);
        }
        self.0.splice(first..past.max(first), [(from, to)]);
    }

    /// How long they come to, none of it counted twice
    fn total(&self) -> Duration {
        self.0.iter().map(|(from, to)| *to - *from).sum()
    }
}

/// What came of a scan from one member
#[derive(Debug, Clone)]
pub struct NodeRead {
    /// The member, as it is shown
    pub node: String,
    /// The pages it answered
    pub pages: u64,
    /// The rows they handed the scan
    pub rows: u64,
    /// The bytes their bodies held
    pub bytes: u64,
    /// The tablets they read to their end
    pub tablets: u64,
    /// The longest any of them took
    pub slowest: Duration,
    /// When any of them was being read
    reading: Spans,
}

impl NodeRead {
    /// How long its pages were being read for, two read at once counted once
    #[must_use]
    pub fn took(&self) -> Duration {
        self.reading.total()
    }
}

/// One page of a scan, as it is kept to be looked at
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageLine {
    /// Which it was, counted from one in the order they were handed out
    pub number: u64,
    /// Which of the scan's members it came from
    pub node: usize,
    /// The rows it handed the scan
    pub rows: u64,
    /// The bytes its body held
    pub bytes: u64,
    /// How long it took
    pub took: Duration,
    /// The first and the last tablet it read any of, if it read any
    pub tablets: Option<(u16, u16)>,
}

/// What one page of a scan was, as its progress counts it
#[derive(Debug, Clone)]
pub struct PageRead {
    /// The node it came from, as it is shown
    pub node: String,
    /// When it began to be sent
    pub sent: Instant,
    /// When its whole answer was in
    pub answered: Instant,
    /// The rows it handed the scan
    pub rows: u64,
    /// The bytes its body held
    pub bytes: u64,
    /// The first and the last tablet it read any of, if it read any
    pub tablets: Option<(u16, u16)>,
    /// The tablets it read to their end
    pub finished: Vec<u16>,
}

impl PageRead {
    /// What a page was, from the facts its scan keeps of it
    ///
    /// # Arguments
    ///
    /// * `node` - The node it came from, as it is shown
    /// * `rows` - The rows it handed the scan
    /// * `facts` - The page's facts
    #[must_use]
    pub fn of(node: String, rows: u64, facts: &PageFacts) -> Self {
        // a tablet with nowhere for its next page to begin is read to its end
        let finished = facts.tablets.iter().filter(|tablet| tablet.next.is_none()).map(|tablet| tablet.tablet).collect();
        // they are in order, the one it stopped in last
        let tablets = facts.tablets.first().zip(facts.tablets.last()).map(|(first, last)| (first.tablet, last.tablet));
        PageRead { node, sent: facts.sent, answered: facts.answered, rows, bytes: facts.bytes, tablets, finished }
    }
}

/// How far a scan has got
#[derive(Debug, Clone, Default)]
pub struct Progress {
    /// The rows shown, those its grid has since let go among them
    pub rows: u64,
    /// The pages read, those that handed out no row among them
    pub pages: u64,
    /// The rows those pages handed out, which an ordered scan shows only some of at a time
    read: u64,
    /// The bytes those pages' bodies held
    bytes: u64,
    /// What a row is called, if not a row
    rows_are: Option<&'static str>,
    /// The tablets read to their end, for a scan that reads all of them
    tablets: Option<TabletSet>,
    /// What came from each node, in the order they first answered
    nodes: Vec<NodeRead>,
    /// The latest pages, the newest last
    latest: VecDeque<PageLine>,
    /// The times at which any page was being read, in order and none touching another
    reading: Spans,
}

impl Progress {
    /// The progress of a scan that reads every tablet, so that what is left of it can be told
    #[must_use]
    pub fn of_every_tablet() -> Self {
        Progress { tablets: Some(TabletSet::new()), ..Progress::default() }
    }

    /// The progress of a listing browsed as a tree, whose rows are objects
    #[must_use]
    pub fn of_objects() -> Self {
        Progress { rows_are: Some("object"), ..Progress::of_every_tablet() }
    }

    /// Count a page
    ///
    /// # Arguments
    ///
    /// * `page` - What it was
    pub fn take(&mut self, page: PageRead) {
        self.pages += 1;
        self.read += page.rows;
        if let Some(tablets) = &mut self.tablets {
            page.finished.iter().for_each(|tablet| tablets.insert(*tablet));
        }
        self.bytes += page.bytes;
        let took = page.answered.saturating_duration_since(page.sent);
        let node = self.nodes.iter().position(|read| read.node == page.node).unwrap_or_else(|| {
            let (node, slowest, reading) = (page.node, Duration::ZERO, Spans::default());
            self.nodes.push(NodeRead { node, pages: 0, rows: 0, bytes: 0, tablets: 0, slowest, reading });
            self.nodes.len() - 1
        });
        let read = &mut self.nodes[node];
        read.pages += 1;
        read.rows += page.rows;
        read.bytes += page.bytes;
        read.tablets += page.finished.len() as u64;
        read.slowest = read.slowest.max(took);
        read.reading.add(page.sent, page.answered);
        self.reading.add(page.sent, page.answered);
        // each page is kept by itself too, but no more of them than are worth looking at
        if self.latest.len() == LATEST_PAGES {
            self.latest.pop_front();
        }
        let (number, rows, bytes, tablets) = (self.pages, page.rows, page.bytes, page.tablets);
        self.latest.push_back(PageLine { number, node, rows, bytes, took, tablets });
    }

    /// What came from each member, in the order they first answered
    #[must_use]
    pub fn nodes(&self) -> &[NodeRead] {
        &self.nodes
    }

    /// The latest pages, the newest last, up to [`LATEST_PAGES`] of them
    #[must_use]
    pub fn latest(&self) -> &VecDeque<PageLine> {
        &self.latest
    }

    /// How long pages were being read for, two read at once counted once and the time its reader took between
    /// pages not at all
    #[must_use]
    pub fn took(&self) -> Duration {
        self.reading.total()
    }

    /// The rows read a second, once any time has gone by
    #[must_use]
    pub fn rate(&self) -> Option<u64> {
        let took = self.took().as_secs_f64();
        // truncation cannot matter: no scan reads as many rows a second as a u64 holds, and a rate is never negative
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
        (took > 0.0).then(|| (self.read as f64 / took).round() as u64)
    }

    /// How much of the table was read, in hundredths, for a scan that reads all of it
    ///
    /// It is a share of the tablets, which hold about as many keys each and not always as many rows. It is a hundred
    /// only once all of them are read.
    #[must_use]
    pub fn percent(&self) -> Option<usize> {
        self.tablets.as_ref().map(|tablets| tablets.len() * 100 / TABLET_COUNT)
    }

    /// The line drawn of it, once a page was read: how much of the table, its rows, pages and bytes, how fast they came
    /// and how long that took, and the nodes the pages came from, as many as there is room for
    ///
    /// The bytes are left out where no page had a body, as an aggregate's have none: what it came to is in their heads.
    /// The rate gives way first where there is no room for all of it, since the rows and the time give it.
    ///
    /// # Arguments
    ///
    /// * `width` - The columns there are for it
    #[must_use]
    pub fn line(&self, width: usize) -> Option<String> {
        if self.pages == 0 {
            return None;
        }
        let share = self.percent().map(|percent| format!("{percent}%"));
        let row = self.rows_are.unwrap_or("row");
        let rate = self.rate().map(|rate| format!("{} {row}s/s", grouped(rate)));
        let (rows, pages) = (count(self.rows, row), count(self.pages, "page"));
        let (bytes, took) = (bodies(self.bytes), running::took(self.took()));
        let said = |rate| {
            let figures = [share.clone(), Some(rows.clone()), Some(pages.clone()), bytes.clone(), rate, Some(took.clone())];
            figures.into_iter().flatten().collect::<Vec<_>>().join(BETWEEN)
        };
        // a line that is cut could leave a time without its unit, which would be read as another
        let counted = BETWEEN.width() + count(self.nodes.len() as u64, "node").width();
        let mut line = said(rate);
        if line.width() + counted > width {
            line = said(None);
        }
        // each node there is room for beside how many are left out, if any are
        let mut before = BETWEEN;
        for (at, NodeRead { node, pages, .. }) in self.nodes.iter().enumerate() {
            let next = format!("{before}{node} ×{pages}");
            let left = self.nodes.len() - at - 1;
            let more = if left == 0 { String::new() } else { format!(", and {left} more") };
            if line.width() + next.width() + more.width() > width {
                line.push_str(&match at {
                    0 => format!("{BETWEEN}{}", count(self.nodes.len() as u64, "node")),
                    _ => format!(", and {} more", left + 1),
                });
                break;
            }
            line.push_str(&next);
            before = ", ";
        }
        Some(line)
    }
}

/// The bytes of pages' bodies as they are drawn, if there were any
///
/// # Arguments
///
/// * `bytes` - How many
pub(super) fn bodies(bytes: u64) -> Option<String> {
    (bytes > 0).then(|| human_bytes(bytes))
}

/// How many there are of something, as it is drawn
///
/// # Arguments
///
/// * `many` - How many
/// * `what` - What one of them is
pub(crate) fn count(many: u64, what: &str) -> String {
    let s = if many == 1 { "" } else { "s" };
    format!("{} {what}{s}", grouped(many))
}

/// A number with a comma between each three of its digits
///
/// # Arguments
///
/// * `number` - The number
pub(crate) fn grouped(number: u64) -> String {
    let digits = number.to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
    for (at, digit) in digits.chars().enumerate() {
        if at > 0 && (digits.len() - at) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    grouped
}

/// What a scan was refused as, in a word or a few
///
/// # Arguments
///
/// * `error` - What ended it
pub(super) fn named(error: &Errors) -> String {
    // a node's refusal has a name of its own, and any other failure is named by its kind
    if let Errors::Server { code, .. } = error {
        return format!("{code:?}");
    }
    let said = format!("{error:?}");
    said.split(|c: char| !c.is_alphanumeric()).next().unwrap_or_default().to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A page of no rows read from one time to another, in milliseconds
    ///
    /// # Arguments
    ///
    /// * `start` - What the times are from
    /// * `sent` - When it was sent
    /// * `answered` - When it was answered
    fn page(start: Instant, sent: u64, answered: u64) -> PageRead {
        let at = |ms| start + Duration::from_millis(ms);
        PageRead {
            node: "a".to_owned(),
            sent: at(sent),
            answered: at(answered),
            rows: 0,
            bytes: 0,
            tablets: None,
            finished: Vec::new(),
        }
    }

    /// Time two pages share is counted once, in whatever order the pages came, and time between them not at all
    #[test]
    fn time_is_counted_once_and_a_pause_never() {
        let start = Instant::now();
        let spans = [(0, 10), (5, 20), (100, 110), (30, 40), (15, 35), (105, 106), (110, 120), (200, 200)];
        // forwards, backwards, and from the middle out
        for order in [[0, 1, 2, 3, 4, 5, 6, 7], [7, 6, 5, 4, 3, 2, 1, 0], [4, 5, 2, 7, 0, 6, 3, 1]] {
            let mut progress = Progress::default();
            for at in order {
                let (sent, answered) = spans[at];
                progress.take(page(start, sent, answered));
            }
            assert_eq!(progress.took(), Duration::from_millis(40 + 20), "{order:?}");
            assert_eq!(progress.reading.0.len(), 3, "{order:?}");
        }
    }

    /// A number's digits are grouped from its right
    #[test]
    fn digits_are_grouped_by_threes() {
        let drawn: Vec<String> = [0, 999, 1_000, 48_200, 1_234_567].into_iter().map(grouped).collect();
        assert_eq!(drawn, ["0", "999", "1,000", "48,200", "1,234,567"]);
    }

    /// Nodes there is no room for are counted rather than cut
    #[test]
    fn nodes_are_left_out_whole() {
        let start = Instant::now();
        let mut progress = Progress::default();
        for node in ["10.0.0.1:12000", "10.0.0.2:12000", "10.0.0.2:12000", "10.0.0.3:12000"] {
            progress.take(PageRead { node: node.to_owned(), ..page(start, 0, 0) });
        }
        let line = |width| progress.line(width).expect("pages were read");
        assert_eq!(line(100), "0 rows · 4 pages · 0.00ms · 10.0.0.1:12000 ×1, 10.0.0.2:12000 ×2, 10.0.0.3:12000 ×1");
        assert_eq!(line(64), "0 rows · 4 pages · 0.00ms · 10.0.0.1:12000 ×1, and 2 more");
        assert_eq!(line(30), "0 rows · 4 pages · 0.00ms · 3 nodes");
        assert_eq!(Progress::default().line(100), None);
    }

    /// What came from each member is counted by itself, and its time by the pages it read at once
    #[test]
    fn a_members_pages_are_counted_by_themselves() {
        let start = Instant::now();
        let mut progress = Progress::default();
        // two pages of one member overlap, and the other's covers both
        for (node, sent, answered, finished) in [("a", 0, 10, vec![0, 1]), ("b", 0, 40, vec![2]), ("a", 5, 20, vec![3])] {
            let tablets = finished.first().copied().zip(finished.last().copied());
            let read = PageRead { node: node.to_owned(), rows: 100, bytes: 2_048, tablets, finished, ..page(start, sent, answered) };
            progress.take(read);
        }
        let ms = Duration::from_millis;
        let said: Vec<_> = progress.nodes().iter().map(|read| (read.node.as_str(), read.pages, read.rows, read.bytes)).collect();
        assert_eq!(said, [("a", 2, 200, 4_096), ("b", 1, 100, 2_048)]);
        let said: Vec<_> = progress.nodes().iter().map(|read| (read.tablets, read.slowest, read.took())).collect();
        assert_eq!(said, [(3, ms(15), ms(20)), (1, ms(40), ms(40))]);
        let pages: Vec<_> = progress.latest().iter().map(|page| (page.number, page.node, page.took, page.tablets)).collect();
        assert_eq!(pages, [(1, 0, ms(10), Some((0, 1))), (2, 1, ms(40), Some((2, 2))), (3, 0, ms(15), Some((3, 3)))]);
        assert_eq!(progress.line(100).as_deref(), Some("0 rows · 3 pages · 6.0 KiB · 7,500 rows/s · 40ms · a ×2, b ×1"));
    }

    /// Only the latest pages are kept each by itself, and every one is still counted
    #[test]
    fn the_earliest_pages_are_let_go_of() {
        let start = Instant::now();
        let mut progress = Progress::default();
        for _ in 0..LATEST_PAGES + 5 {
            progress.take(PageRead { bytes: 10, ..page(start, 0, 1) });
        }
        let numbers = progress.latest().front().zip(progress.latest().back()).map(|(first, last)| (first.number, last.number));
        assert_eq!((progress.latest().len(), numbers), (LATEST_PAGES, Some((6, LATEST_PAGES as u64 + 5))));
        assert_eq!((progress.pages, progress.nodes()[0].bytes), (1_005, 10_050));
    }
}
