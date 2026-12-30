//! How often each value of a column is held: a number's in buckets, and anything else's by its most common values
//!
//! It is folded from the rows a grid holds and reads nothing. A whole table's is that of a total by group, each group
//! weighed by the rows it counts.
//!
//! # Invariants
//!
//! **Every row is counted once**: in one bar, among the nulls, or in the rest.
//!
//! **A bucket's drawn edges are the ones its values were held to.** A float's edges are read from their decimal text, never
//! multiplied out, so a value written `0.29` is in the bucket that starts at `0.29`.

use ratatui::{
    Frame,
    layout::Rect,
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
};
use std::collections::HashMap;
use std::ops::Range;
use unicode_width::UnicodeWidthStr;

use super::grid::{COLUMN_CAP, CellKind, Column, Written, cut, pad, read_value};
use super::laid::fold_words;
use super::progress::{count, grouped};
use super::summary::{Holds, Number};
use crate::theme::{Role, Theme};

/// The most buckets a column of numbers is put in, and the most values of any other that are drawn
const MOST_BARS: usize = 20;

/// What a bucket's width is a multiple of a power of ten by, the narrowest first
const STEPS: [i64; 3] = [1, 2, 5];

/// The largest power of ten a whole number of 128 bits holds
const WHOLE_POWERS: u32 = 38;

/// The largest power of ten a float holds
const FLOAT_POWERS: i32 = 308;

/// The least power of ten a float holds any of
const LEAST_POWER: i32 = -324;

/// Whole numbers past this are not all told apart by a float
const EXACT: f64 = 9_007_199_254_740_992.0;

/// An eighth of a column more of a bar each, from one to seven
const EIGHTHS: [char; 7] = ['▏', '▎', '▍', '▌', '▋', '▊', '▉'];

/// What is left empty between a line's parts
const GAP: &str = " ";

/// A value, or a bucket of them, and how many rows have it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bar {
    /// The value as its cell is drawn, or the edges of the bucket
    pub label: String,
    /// The rows that have it
    pub count: u64,
}

/// The values that have no bar of their own, counted together
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rest {
    /// How many different values they are
    pub values: u64,
    /// The rows that have one of them
    pub rows: u64,
}

/// How often each value of a column is held
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Histogram {
    /// The column's name
    pub column: String,
    /// The rows it is of
    pub rows: u64,
    /// How many of them have no value
    pub nulls: u64,
    /// The buckets in their order, or the most common values with the most common first
    pub bars: Vec<Bar>,
    /// The values less common than those, if there are more
    pub rest: Option<Rest>,
}

impl Histogram {
    /// Fold a column's values
    ///
    /// # Arguments
    ///
    /// * `column` - The column
    /// * `cells` - Its values as they arrived, each with how many rows it stands for
    #[must_use]
    pub fn fold<'a>(column: &Column, cells: impl Iterator<Item = (&'a str, u64)>) -> Self {
        let (mut rows, mut nulls) = (0, 0);
        let mut quoted_text = false;
        // each different value once, so a column of few is cheap to put in buckets
        let mut values: HashMap<&'a str, u64> = HashMap::new();
        // given up on at the first value that is no number, so buckets are never of some of the values
        let mut numeric = matches!(column.holds, Holds::Numbers | Holds::Unknown);
        for (raw, weight) in cells {
            rows += weight;
            let (kind, text, quoted) = read_value(raw, column.written);
            if kind == CellKind::Null {
                nulls += weight;
                continue;
            }
            quoted_text |= quoted;
            // a float's `NaN` or `inf` is a number only where the column's type says it is one
            numeric &= kind == CellKind::Number || (column.holds == Holds::Numbers && column.written != Written::Text);
            *values.entry(text).or_default() += weight;
        }
        // the text of each is read once, however many rows have it
        let numbers: Option<Vec<(Number, &str, u64)>> = match numeric {
            true => values.iter().map(|(text, rows)| Some((Number::read(text)?, *text, *rows))).collect(),
            false => None,
        };
        let (bars, rest) = match numbers {
            Some(numbers) => (bucketed(&numbers), None),
            None => most_common(values, quoted_text),
        };
        Histogram { column: column.name.clone(), rows, nulls, bars, rest }
    }
}

/// The most common of a column's values, and what the others come to
///
/// # Arguments
///
/// * `values` - Each value's text and the rows that have it
/// * `quoted` - Whether they are the insides of quoted strings
fn most_common(values: HashMap<&str, u64>, quoted: bool) -> (Vec<Bar>, Option<Rest>) {
    let mut values: Vec<(&str, u64)> = values.into_iter().collect();
    let order = |one: &(&str, u64), two: &(&str, u64)| two.1.cmp(&one.1).then_with(|| one.0.cmp(two.0));
    // only the ones drawn are put in order, since a column may hold as many values as rows
    let mut rest = None;
    if values.len() > MOST_BARS {
        values.select_nth_unstable_by(MOST_BARS, order);
        let left = values.split_off(MOST_BARS);
        rest = Some(Rest { values: left.len() as u64, rows: left.iter().map(|(_, rows)| rows).sum() });
    }
    values.sort_unstable_by(order);
    let bars = values
        .into_iter()
        .map(|(text, count)| {
            // an empty string would be a bar with no name
            let label = if text.is_empty() { "\"\"".to_owned() } else { cut(text, quoted, COLUMN_CAP) };
            Bar { label, count }
        })
        .collect();
    (bars, rest)
}

/// A column's numbers in buckets, what is no finite number in a bar of its own at the end it is past
///
/// # Arguments
///
/// * `numbers` - Each number, its text and the rows that have it
fn bucketed(numbers: &[(Number, &str, u64)]) -> Vec<Bar> {
    let odd = |label: &str, is: fn(f64) -> bool| {
        let count = numbers.iter().filter(|(number, ..)| is(number.float())).map(|(.., rows)| rows).sum();
        (count > 0).then(|| Bar { label: label.to_owned(), count })
    };
    let finite = || numbers.iter().filter(|(number, ..)| number.float().is_finite());
    // whole numbers are put in buckets exactly, unless one of them was held as a float
    let whole: Option<Vec<(i128, u64)>> = finite()
        .map(|(number, _, rows)| match number {
            Number::Whole(whole) => Some((*whole, *rows)),
            Number::Float(_) => None,
        })
        .collect();
    let mut texts = finite().map(|(_, text, _)| *text);
    let buckets = match (texts.next(), texts.next(), whole) {
        (None, ..) => Vec::new(),
        // one value is no range to put in buckets
        (Some(text), None, _) => {
            vec![Bar { label: cut(text, false, COLUMN_CAP), count: finite().map(|(.., rows)| rows).sum() }]
        }
        (_, _, Some(whole)) => whole_buckets(&whole),
        (_, _, None) => float_buckets(&finite().map(|(number, _, rows)| (number.float(), *rows)).collect::<Vec<_>>()),
    };
    let mut bars: Vec<Bar> = odd("-inf", |float| float == f64::NEG_INFINITY).into_iter().collect();
    bars.extend(buckets);
    bars.extend(odd("inf", |float| float == f64::INFINITY));
    bars.extend(odd("NaN", f64::is_nan));
    bars
}

/// Whole numbers in the narrowest buckets there are few enough of
///
/// # Arguments
///
/// * `numbers` - Each number and the rows that have it, one at least
fn whole_buckets(numbers: &[(i128, u64)]) -> Vec<Bar> {
    let least = numbers.iter().map(|(number, _)| *number).min().unwrap_or_default();
    let greatest = numbers.iter().map(|(number, _)| *number).max().unwrap_or_default();
    // a width of one is a bucket a number
    let mut widths = (0..=WHOLE_POWERS)
        .flat_map(|power| STEPS.iter().filter_map(move |step| 10i128.checked_pow(power)?.checked_mul(i128::from(*step))));
    // how many come after the first, none if even that is past what is held
    let after = |width: i128| {
        let after = greatest.div_euclid(width).checked_sub(least.div_euclid(width))?;
        usize::try_from(after).ok().filter(|after| *after < MOST_BARS)
    };
    let Some((width, after)) = widths.find_map(|width| Some((width, after(width)?))) else {
        return Vec::new();
    };
    let first = least.div_euclid(width);
    let mut bars: Vec<Bar> = (first..)
        .take(after + 1)
        .map(|at| {
            // an edge past what is held is where that ends
            let from = at.saturating_mul(width);
            let label = match width {
                1 => from.to_string(),
                _ => format!("{from} – {}", from.saturating_add(width - 1)),
            };
            Bar { label, count: 0 }
        })
        .collect();
    for (number, rows) in numbers {
        // no number is before the first bucket or past the last
        if let Some(bar) = usize::try_from(number.div_euclid(width) - first).ok().and_then(|at| bars.get_mut(at)) {
            bar.count += rows;
        }
    }
    bars
}

/// The edges of the buckets of one width that a range of floats is in, if there are few enough and floats tell them apart
///
/// # Arguments
///
/// * `least` - The least of the range
/// * `greatest` - The greatest
/// * `step` - What the width is a multiple of the power of ten by
/// * `power` - The power of ten
fn float_edges(least: f64, greatest: f64, step: i64, power: i32) -> Option<Vec<f64>> {
    // read from its decimal text, which is the nearest float to it, as a value written so is
    let edge = |at: i64| format!("{}e{power}", at * step).parse::<f64>().unwrap_or(f64::NAN);
    let near = (least / edge(1)).floor();
    // a bucket this narrow, this far from zero, has no edges of its own
    if !near.is_finite() || near.abs() * 5.0 >= EXACT {
        return None;
    }
    // dividing rounds, so the first is found by its edges
    #[allow(clippy::cast_possible_truncation)]
    let mut first = near as i64;
    while edge(first) > least {
        first -= 1;
    }
    while edge(first + 1) <= least {
        first += 1;
    }
    let mut edges = vec![edge(first)];
    // one edge more than there are buckets, the last past the greatest
    for at in 1..=i64::try_from(MOST_BARS).unwrap_or(i64::MAX) {
        let next = edge(first + at);
        if edges.last().is_none_or(|last| next <= *last) {
            return None;
        }
        edges.push(next);
        if next > greatest {
            return Some(edges);
        }
    }
    None
}

/// Floats in the narrowest buckets there are few enough of
///
/// # Arguments
///
/// * `numbers` - Each number and the rows that have it, all of them finite and one at least
fn float_buckets(numbers: &[(f64, u64)]) -> Vec<Bar> {
    let least = numbers.iter().map(|(number, _)| *number).fold(f64::INFINITY, f64::min);
    let greatest = numbers.iter().map(|(number, _)| *number).fold(f64::NEG_INFINITY, f64::max);
    // a zero is written two ways, which are one number and no range
    if least == greatest {
        return vec![Bar { label: format!("{:?}", least + 0.0), count: numbers.iter().map(|(_, rows)| rows).sum() }];
    }
    // no width under a hundredth of the range is wide enough, each end divided since their difference may be past what a float holds
    let share = (greatest / 200.0 - least / 200.0).log10().floor();
    #[allow(clippy::cast_possible_truncation)]
    let narrowest = if share.is_finite() { share as i32 } else { LEAST_POWER };
    let edges = (narrowest.max(LEAST_POWER)..=FLOAT_POWERS)
        .flat_map(|power| STEPS.iter().map(move |step| (*step, power)))
        .find_map(|(step, power)| float_edges(least, greatest, step, power))
        // values floats have no edges between are all in one
        .unwrap_or_else(|| vec![least, f64::INFINITY]);
    let mut bars: Vec<Bar> =
        edges.windows(2).map(|ends| Bar { label: format!("{:?} to <{:?}", ends[0], ends[1]), count: 0 }).collect();
    for (number, rows) in numbers {
        // the bucket after the last edge that is not past it
        let at = edges.partition_point(|edge| edge <= number).saturating_sub(1);
        if let Some(bar) = bars.get_mut(at) {
            bar.count += rows;
        }
    }
    bars
}

/// The groups of a running total that are not held yet, whose values are not known
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Unheld {
    /// How many there are
    pub(super) groups: u64,
    /// The rows they count
    pub(super) rows: u64,
}

/// A share of the rows as it is drawn
///
/// # Arguments
///
/// * `rows` - The rows
/// * `of` - All of them
#[allow(clippy::cast_precision_loss)]
fn percent(rows: u64, of: u64) -> String {
    let share = rows as f64 * 100.0 / of.max(1) as f64;
    match rows > 0 && share < 0.05 {
        // a few of very many are not none
        true => "<0.1%".to_owned(),
        false => format!("{share:.1}%"),
    }
}

/// A bar as long as its count's share of the greatest, to an eighth of a column
///
/// # Arguments
///
/// * `rows` - The count
/// * `greatest` - The greatest count
/// * `width` - The columns the greatest takes
#[allow(clippy::cast_possible_truncation)]
fn drawn_bar(rows: u64, greatest: u64, width: usize) -> String {
    let eighths = u128::from(rows) * width as u128 * 8 / u128::from(greatest.max(1));
    // any row at all is a mark
    let eighths = (eighths as usize).max(usize::from(rows > 0 && width > 0));
    let mut bar = "█".repeat(eighths / 8);
    if let Some(at) = (eighths % 8).checked_sub(1) {
        bar.push(EIGHTHS[at]);
    }
    bar
}

/// A line of the pane: what it counts, and how many rows that is
struct Counted {
    /// What it counts
    label: String,
    /// The rows
    rows: u64,
    /// Whether it is a bar, rather than what the bars leave out
    bar: bool,
}

/// The pane that draws a column's histogram beside its rows
#[derive(Debug, Clone, Default)]
pub(super) struct Chart {
    /// How many lines down it is scrolled
    scroll: usize,
    /// How many bars the last frame had room for
    height: usize,
    /// Where it was drawn last
    pub(super) area: Rect,
    /// The column it drew
    seen: Option<String>,
}

impl Chart {
    /// Scroll the pane, held to its last line as it is drawn
    ///
    /// # Arguments
    ///
    /// * `down` - The lines to scroll down by, or up if negative
    pub(super) fn scroll(&mut self, down: isize) {
        self.scroll = self.scroll.saturating_add_signed(down);
    }

    /// Half a screen of the pane, in lines
    pub(super) fn half(&self) -> usize {
        (self.height / 2).max(1)
    }

    /// Draw a column's histogram, or why there is none
    ///
    /// # Arguments
    ///
    /// * `histogram` - The histogram
    /// * `unheld` - The groups it leaves out since they are not held yet, if there are any
    /// * `of` - Which rows it is of
    /// * `frame` - The frame to draw to
    /// * `area` - The pane to draw in
    /// * `border` - What the pane's border is drawn as
    /// * `theme` - What it is drawn in
    #[allow(clippy::too_many_arguments)]
    pub(super) fn draw(
        &mut self,
        histogram: Result<&Histogram, &str>,
        unheld: Option<Unheld>,
        of: &str,
        frame: &mut Frame,
        area: Rect,
        border: Role,
        theme: &Theme,
    ) {
        self.area = area;
        let width = usize::from(area.width.saturating_sub(2)).max(1);
        let room = usize::from(area.height.saturating_sub(2));
        let folded = |text: &str| -> Vec<Line<'static>> {
            fold_words(text, width, width).into_iter().map(|(from, to)| Line::styled(text[from..to].to_owned(), theme.fg(Role::Muted))).collect()
        };
        let block = Block::default().borders(Borders::ALL).border_style(theme.fg(border));
        let histogram = match histogram {
            Ok(histogram) => histogram,
            Err(why) => {
                frame.render_widget(Paragraph::new(folded(why)).block(block.title("Histogram")), area);
                return;
            }
        };
        // another column is read from its start
        if self.seen.as_ref() != Some(&histogram.column) {
            self.scroll = 0;
            self.seen = Some(histogram.column.clone());
        }
        // which rows it is of is never left out, so the bars have what room that leaves
        let said = format!("{}, {of}", cut(&histogram.column, false, COLUMN_CAP));
        let mut foot = folded(&said);
        let counted = lines_of(histogram, unheld);
        if counted.len() + foot.len() > room {
            // one line more says how far down it is
            self.height = room.saturating_sub(foot.len() + 1);
            self.scroll = self.scroll.min(counted.len().saturating_sub(self.height));
            let last = (self.scroll + self.height).min(counted.len());
            foot.push(Line::styled(format!("lines {} to {last} of {}", self.scroll + 1, counted.len()), theme.fg(Role::Muted)));
        } else {
            self.height = room - foot.len();
            self.scroll = 0;
        }
        let rows = histogram.rows + unheld.map_or(0, |unheld| unheld.rows);
        let mut lines = drawn_lines(&counted, rows, width, self.scroll..self.scroll + self.height, theme);
        // the foot is kept at the foot of the pane, however few bars there are
        lines.resize(self.height, Line::default());
        lines.append(&mut foot);
        let title = format!("Histogram of {}", cut(&histogram.column, false, COLUMN_CAP));
        frame.render_widget(Paragraph::new(lines).block(block.title(title)), area);
    }
}

/// Every line of a histogram: its bars, then what they leave out
///
/// # Arguments
///
/// * `histogram` - The histogram
/// * `unheld` - The groups it leaves out since they are not held yet
fn lines_of(histogram: &Histogram, unheld: Option<Unheld>) -> Vec<Counted> {
    let left = |label: String, rows: u64| Counted { label, rows, bar: false };
    let bars = histogram.bars.iter().map(|bar| Counted { label: bar.label.clone(), rows: bar.count, bar: true });
    let rest = histogram.rest.iter().map(|rest| left(count(rest.values, "other value"), rest.rows));
    let nulls = (histogram.nulls > 0).then(|| left("NULL".to_owned(), histogram.nulls));
    let unheld = unheld.map(|unheld| left(format!("{} not drawn yet", count(unheld.groups, "group")), unheld.rows));
    bars.chain(rest).chain(nulls).chain(unheld).collect()
}

/// Draw the lines of a histogram that are on screen, each its label, its bar, its count and its share
///
/// # Arguments
///
/// * `counted` - Every line
/// * `rows` - The rows the shares are of
/// * `width` - The columns there are
/// * `shown` - Which of the lines are on screen
/// * `theme` - What it is drawn in
fn drawn_lines(counted: &[Counted], rows: u64, width: usize, shown: Range<usize>, theme: &Theme) -> Vec<Line<'static>> {
    // measured over every line, so nothing moves across as they are scrolled
    let widest = |of: &dyn Fn(&Counted) -> usize| counted.iter().map(of).max().unwrap_or(0);
    let counts = widest(&|line| grouped(line.rows).len());
    let shares = widest(&|line| percent(line.rows, rows).len());
    // a long label leaves half of the room before the counts to the bars, which start after their own labels alone
    let room = width.saturating_sub(counts + shares + 3 * GAP.len());
    let labels = widest(&|line| if line.bar { line.label.width() } else { 0 }).min(room.div_ceil(2).max(1));
    let greatest = counted.iter().filter(|line| line.bar).map(|line| line.rows).max().unwrap_or(0);
    counted
        .iter()
        .skip(shown.start)
        .take(shown.len())
        .map(|line| {
            // what is no bar has the bars' room for its label too, so it is never the one everything is measured by
            let wide = room.saturating_sub(labels);
            let (label, bar) = match line.bar {
                true => (pad(cut(&line.label, false, labels), labels, false), drawn_bar(line.rows, greatest, wide)),
                false => (cut(&line.label, false, room), String::new()),
            };
            let bar = pad(bar, room.saturating_sub(label.width()), false);
            let said = format!("{GAP}{:>counts$}{GAP}{:>shares$}", grouped(line.rows), percent(line.rows, rows));
            let style = if line.bar { theme.fg(Role::Text) } else { theme.fg(Role::Muted) };
            Line::from(vec![
                Span::styled(label, style),
                Span::styled(format!("{GAP}{bar}"), theme.fg(Role::Bar)),
                Span::styled(said, style),
            ])
        })
        .collect()
}
