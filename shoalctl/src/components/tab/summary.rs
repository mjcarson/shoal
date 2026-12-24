//! What a selected column's values come to: how many there are, their ends and their total, as a spreadsheet says of
//! the cells selected in it
//!
//! It is folded from the rows a grid holds and reads nothing, so it is of those rows alone, and says so.

use shoal::shared::queries::parser::ColumnInfo;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashSet;
use unicode_width::UnicodeWidthStr;

use super::edits::read_debug;
use super::grid::{CellKind, Column, End, Paging, Written, cut, read_value};
use super::progress::{BETWEEN, count, grouped};

/// The widest a column's name, or its least or greatest value, is drawn
const PART_CAP: usize = 24;

/// What stands for the figures there was no room for
const MORE: &str = " · …";

/// The significant digits a sum of floats is drawn to, so what adding them rounds away is not drawn
const SUM_DIGITS: usize = 12;

/// The significant digits a mean is drawn to
const MEAN_DIGITS: usize = 8;

/// What a column's values are, which decides what is said of them
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Holds {
    /// Numbers, which have a total and an order
    Numbers,
    /// Strings, which have an order
    Strings,
    /// Values whose text need not sort as they do, such as a time or a list, which are only counted
    Others,
    /// Whatever they turn out to be, since no schema names their type
    Unknown,
}

impl Holds {
    /// What a table's column holds, by its type
    ///
    /// # Arguments
    ///
    /// * `info` - The column, as its schema describes it
    #[must_use]
    pub fn of(info: &ColumnInfo) -> Self {
        match info.type_name.as_str() {
            "u8" | "u16" | "u32" | "u64" | "u128" | "usize" => Holds::Numbers,
            "i8" | "i16" | "i32" | "i64" | "i128" | "isize" => Holds::Numbers,
            "f32" | "f64" => Holds::Numbers,
            "String" => Holds::Strings,
            _ => Holds::Others,
        }
    }
}

/// A number, whole ones held exactly
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Number {
    /// A whole number
    Whole(i128),
    /// A float, or a whole number too large to be held as one
    Float(f64),
}

impl Number {
    /// Read a number from its text, if it is one
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    pub(super) fn read(text: &str) -> Option<Self> {
        text.parse().map(Number::Whole).or_else(|_| text.parse().map(Number::Float)).ok()
    }

    /// The nearest float to this number
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn float(self) -> f64 {
        match self {
            Number::Whole(whole) => whole as f64,
            Number::Float(float) => float,
        }
    }

    /// How this number compares to another, none if either is no number
    ///
    /// # Arguments
    ///
    /// * `other` - The other
    fn order(self, other: Self) -> Option<Ordering> {
        match (self, other) {
            // floats would tell large whole numbers that are close from one another wrong
            (Number::Whole(one), Number::Whole(two)) => Some(one.cmp(&two)),
            _ => self.float().partial_cmp(&other.float()),
        }
    }
}

/// The fold of a column's numbers
#[derive(Default)]
struct Numbers<'a> {
    /// Their sum while it is exact: until one is no whole number, or it no longer fits
    whole: Option<i128>,
    /// Their sum as floats
    float: f64,
    /// The least, and its text
    least: Option<(Number, &'a str)>,
    /// The greatest, and its text
    greatest: Option<(Number, &'a str)>,
}

impl<'a> Numbers<'a> {
    /// Take in a number
    ///
    /// # Arguments
    ///
    /// * `number` - The number
    /// * `text` - Its text
    fn take(&mut self, number: Number, text: &'a str) {
        self.float += number.float();
        self.whole = match (self.whole, number) {
            (Some(sum), Number::Whole(whole)) => sum.checked_add(whole),
            _ => None,
        };
        // a NaN is neither end, as in a scan's aggregate
        if number.float().is_nan() {
            return;
        }
        if self.least.is_none_or(|(least, _)| number.order(least) == Some(Ordering::Less)) {
            self.least = Some((number, text));
        }
        if self.greatest.is_none_or(|(greatest, _)| number.order(greatest) == Some(Ordering::Greater)) {
            self.greatest = Some((number, text));
        }
    }
}

/// What a string says, which is what it is sorted by
///
/// # Arguments
///
/// * `text` - Its text
/// * `quoted` - Whether that is the inside of a quoted string, its escapes still in it
pub(super) fn unescaped(text: &str, quoted: bool) -> Cow<'_, str> {
    // an escape does not sort as what it stands for, and most strings have none
    match quoted && text.contains('\\') {
        true => match read_debug(&format!("\"{text}\"")) {
            Some(shoal::serde_json::Value::String(value)) => Cow::Owned(value),
            _ => Cow::Borrowed(text),
        },
        false => Cow::Borrowed(text),
    }
}

/// The fold of a column's strings: the least and the greatest, each as its value and as its text
#[derive(Default)]
struct Strings<'a> {
    /// The least
    least: Option<(Cow<'a, str>, &'a str)>,
    /// The greatest
    greatest: Option<(Cow<'a, str>, &'a str)>,
}

impl<'a> Strings<'a> {
    /// Take in a string
    ///
    /// # Arguments
    ///
    /// * `text` - Its text
    /// * `quoted` - Whether that is the inside of a quoted string, its escapes still in it
    fn take(&mut self, text: &'a str, quoted: bool) {
        let value = unescaped(text, quoted);
        if self.greatest.as_ref().is_none_or(|(greatest, _)| value > *greatest) {
            self.greatest = Some((value.clone(), text));
        }
        if self.least.as_ref().is_none_or(|(least, _)| value < *least) {
            self.least = Some((value, text));
        }
    }
}

/// The rows a grid holds, which a summary is of some or all of
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Loaded {
    /// How many are held, those deleted since left out
    pub rows: u64,
    /// How many of a scan's earliest were let go
    pub dropped: u64,
    /// Whether more will come
    pub paging: Paging,
}

impl Loaded {
    /// How many of which rows something folded from some of these is of
    ///
    /// # Arguments
    ///
    /// * `rows` - How many it was folded from
    pub(super) fn of(&self, rows: u64) -> String {
        let held = count(self.rows, "row");
        let of = match rows == self.rows && rows > 1 {
            true => format!("all {held}"),
            false => format!("{} of {held}", grouped(rows)),
        };
        // rows no longer held, and those still to come, are in none of its figures
        let dropped = match self.dropped {
            0 => String::new(),
            dropped => format!(", {} let go", grouped(dropped)),
        };
        let rest = match self.paging {
            Paging::Running => ", more to read",
            Paging::Cancelled | Paging::Held | Paging::Ended(End::Refused(_)) => ", not all read",
            Paging::Whole | Paging::Ended(End::Done | End::Limit) => "",
        };
        format!("{of} loaded{dropped}{rest}")
    }
}

/// What the selected values of one column come to
#[derive(Debug, Clone, PartialEq)]
pub struct Summary {
    /// The column's name
    pub column: String,
    /// The rows it is of
    pub rows: u64,
    /// How many of them have a value
    pub values: u64,
    /// How many have none
    pub nulls: u64,
    /// How many different values there are, a null not one of them
    pub distinct: u64,
    /// The sum and the mean, of numbers
    pub total: Option<(Number, f64)>,
    /// The least and the greatest as they are drawn, of numbers and strings
    pub ends: Option<(String, String)>,
}

impl Summary {
    /// Fold a column's values, in one pass over them
    ///
    /// # Arguments
    ///
    /// * `column` - The column
    /// * `cells` - Its values as they arrived, one a row
    #[must_use]
    pub fn fold<'a>(column: &Column, cells: impl Iterator<Item = &'a str>) -> Self {
        let (mut rows, mut nulls) = (0, 0);
        let mut distinct = HashSet::new();
        // each fold is given up on at the first value that is not of its kind, so neither is ever of some of them
        let mut numbers = matches!(column.holds, Holds::Numbers | Holds::Unknown)
            .then(|| Numbers { whole: Some(0), ..Numbers::default() });
        let mut strings = matches!(column.holds, Holds::Strings | Holds::Unknown).then(Strings::default);
        for raw in cells {
            rows += 1;
            let (kind, text, quoted) = read_value(raw, column.written);
            if kind == CellKind::Null {
                nulls += 1;
                continue;
            }
            distinct.insert(text);
            if let Some(fold) = &mut numbers {
                // a float's `NaN` or `inf` is a number only where the column's type says it is one
                let known = kind == CellKind::Number || column.holds == Holds::Numbers;
                match Number::read(text).filter(|_| known) {
                    Some(number) => fold.take(number, text),
                    None => numbers = None,
                }
            }
            if let Some(fold) = &mut strings {
                match quoted || column.written == Written::Text {
                    true => fold.take(text, quoted),
                    false => strings = None,
                }
            }
        }
        let values = rows - nulls;
        let numbers = numbers.filter(|_| values > 0);
        // a sum is exact while it can be, and the mean is of that
        #[allow(clippy::cast_precision_loss)]
        let total = numbers.as_ref().map(|fold| {
            let sum = fold.whole.map_or(Number::Float(fold.float), Number::Whole);
            (sum, sum.float() / values as f64)
        });
        // the ends are drawn as their cells are, the escapes of a string undone
        let quoted = column.written == Written::Debug;
        let number_ends = numbers.and_then(|fold| Some((cut(fold.least?.1, false, PART_CAP), cut(fold.greatest?.1, false, PART_CAP))));
        let string_ends =
            strings.and_then(|fold| Some((cut(fold.least?.1, quoted, PART_CAP), cut(fold.greatest?.1, quoted, PART_CAP))));
        Summary {
            column: column.name.clone(),
            rows,
            values,
            nulls,
            distinct: distinct.len() as u64,
            total,
            ends: number_ends.or(string_ends),
        }
    }

    /// Which column this is of, and of how many of which rows
    ///
    /// # Arguments
    ///
    /// * `loaded` - The rows held
    fn head(&self, loaded: &Loaded) -> String {
        format!("{}, {}", cut(&self.column, false, PART_CAP), loaded.of(self.rows))
    }

    /// The line drawn of this: which rows it is of, however narrow, then as many whole figures as there is room for
    ///
    /// # Arguments
    ///
    /// * `loaded` - The rows held
    /// * `width` - The columns there are for it
    #[must_use]
    pub fn line(&self, loaded: &Loaded, width: usize) -> String {
        let ends = self.ends.iter().flat_map(|(least, greatest)| [format!("least {least}"), format!("greatest {greatest}")]);
        let counts = [count(self.values, "value"), count(self.nulls, "null"), format!("{} distinct", grouped(self.distinct))];
        // the last are left out first, so a number's total is before its counts
        let figures: Vec<String> = match self.total {
            Some((sum, mean)) => {
                let sum = match sum {
                    Number::Whole(whole) => whole.to_string(),
                    Number::Float(float) => rounded(float, SUM_DIGITS),
                };
                let total = [format!("sum {sum}"), format!("mean {}", rounded(mean, MEAN_DIGITS))];
                total.into_iter().chain(ends).chain(counts).collect()
            }
            None => counts.into_iter().chain(ends).collect(),
        };
        let mut line = self.head(loaded);
        let last = figures.len() - 1;
        for (at, figure) in figures.iter().enumerate() {
            // each but the last must leave room to say that there are more
            let more = if at == last { 0 } else { MORE.width() };
            if line.width() + BETWEEN.width() + figure.width() + more > width {
                line.push_str(MORE);
                break;
            }
            line.push_str(BETWEEN);
            line.push_str(figure);
        }
        line
    }
}

/// A float to so many significant digits, as a grid's cell writes one
///
/// # Arguments
///
/// * `value` - The float
/// * `digits` - The digits
fn rounded(value: f64, digits: usize) -> String {
    // written to that many and read back, which drops the zeros after them
    let near = format!("{value:.*e}", digits - 1).parse().unwrap_or(value);
    format!("{near:?}")
}
