//! How far a scan has got: its rows and pages, how fast they came, and the nodes they came from

use shoal::client::Errors;
use shoal::client::scans::PageFacts;
use shoal::shared::placement::TABLET_COUNT;
use shoal::shared::protocol::scan::TabletSet;
use std::time::{Duration, Instant};
use unicode_width::UnicodeWidthStr;

use super::running;

/// What stands between two figures of a line
pub(super) const BETWEEN: &str = " · ";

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
        PageRead { node, sent: facts.sent, answered: facts.answered, rows, finished }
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
    /// The tablets read to their end, for a scan that reads all of them
    tablets: Option<TabletSet>,
    /// How many pages came from each node, in the order they first did
    nodes: Vec<(String, u64)>,
    /// The times at which any page was being read, in order and none touching another
    reading: Vec<(Instant, Instant)>,
    /// Whether how long that was is drawn, as it is of a scan that reads on by itself
    timed: bool,
}

impl Progress {
    /// The progress of a scan that reads every tablet, so that what is left of it can be told
    #[must_use]
    pub fn of_every_tablet() -> Self {
        Progress { tablets: Some(TabletSet::new()), ..Progress::default() }
    }

    /// The progress of an aggregate, which reads every tablet by itself, so how long it has read is drawn too
    #[must_use]
    pub fn of_a_total() -> Self {
        Progress { timed: true, ..Progress::of_every_tablet() }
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
        match self.nodes.iter_mut().find(|(node, _)| *node == page.node) {
            Some((_, pages)) => *pages += 1,
            None => self.nodes.push((page.node, 1)),
        }
        // several pages are read at once, so the times that touch this one's are made one with it
        let (mut from, mut to) = (page.sent, page.answered);
        let first = self.reading.partition_point(|(_, end)| *end < from);
        let past = self.reading.partition_point(|(start, _)| *start <= to);
        if first < past {
            from = from.min(self.reading[first].0);
            to = to.max(self.reading[past - 1].1);
        }
        self.reading.splice(first..past.max(first), [(from, to)]);
    }

    /// How long pages were being read for, two read at once counted once and the time its reader took between
    /// pages not at all
    #[must_use]
    pub fn took(&self) -> Duration {
        self.reading.iter().map(|(from, to)| *to - *from).sum()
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

    /// The line drawn of it, once a page was read: how much of the table, its rows and pages, how fast they came and
    /// the nodes the pages came from, as many as there is room for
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
        let rate = self.rate().map(|rate| format!("{} rows/s", grouped(rate)));
        let took = self.timed.then(|| running::time(self.took()));
        let figures = [share, Some(count(self.rows, "row")), Some(count(self.pages, "page")), rate, took];
        let mut line = figures.into_iter().flatten().collect::<Vec<_>>().join(BETWEEN);
        // each node there is room for beside how many are left out, if any are
        let mut before = BETWEEN;
        for (at, (node, pages)) in self.nodes.iter().enumerate() {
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

/// How many there are of something, as it is drawn
///
/// # Arguments
///
/// * `many` - How many
/// * `what` - What one of them is
pub(super) fn count(many: u64, what: &str) -> String {
    let s = if many == 1 { "" } else { "s" };
    format!("{} {what}{s}", grouped(many))
}

/// A number with a comma between each three of its digits
///
/// # Arguments
///
/// * `number` - The number
pub(super) fn grouped(number: u64) -> String {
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
        PageRead { node: "a".to_owned(), sent: at(sent), answered: at(answered), rows: 0, finished: Vec::new() }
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
            assert_eq!(progress.reading.len(), 3, "{order:?}");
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
        assert_eq!(line(100), "0 rows · 4 pages · 10.0.0.1:12000 ×1, 10.0.0.2:12000 ×2, 10.0.0.3:12000 ×1");
        assert_eq!(line(60), "0 rows · 4 pages · 10.0.0.1:12000 ×1, and 2 more");
        assert_eq!(line(30), "0 rows · 4 pages · 3 nodes");
        assert_eq!(Progress::default().line(100), None);
    }
}
