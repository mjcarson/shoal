//! The order a grid's rows are drawn in once its user sorts them by a column
//!
//! It is of the rows a grid holds alone, and reads nothing: a scan's order is its table's, and this one is the screen's.
//!
//! **A row is never moved.** An order is a list of the rows' numbers, so whatever is kept under a row's number, such as an edit
//! or a delete whose answer is still to come, stays on its row however the rows are sorted.

use std::borrow::Cow;
use std::cmp::Ordering;

use super::grid::{CellKind, Column, read_value};
use super::summary::{Holds, Number, unescaped};

/// The rows of a grid in the order of one of its columns
#[derive(Debug, Clone)]
pub(super) struct Sorted {
    /// The column's place
    pub(super) column: usize,
    /// Whether the greatest value is first
    pub(super) descending: bool,
    /// The number of each row held, in the order they are drawn
    pub(super) numbers: Vec<u64>,
}

/// What a value is sorted by
#[derive(Debug, Clone)]
enum Key<'a> {
    /// A number: the nearest float to it, then all of it where it is whole
    ///
    /// Floats alone would call large whole numbers that are close the same, and comparing those whole but others as floats
    /// is no order at all, since two that differ could each be the same as a third.
    Number(f64, Option<i128>),
    /// Any other text
    Text(Cow<'a, str>),
    /// No value
    Null,
}

impl<'a> Key<'a> {
    /// Read what a value is sorted by
    ///
    /// # Arguments
    ///
    /// * `raw` - The value as it arrived
    /// * `column` - The column it is in
    fn of(raw: &'a str, column: &Column) -> Self {
        let (kind, text, quoted) = read_value(raw, column.written);
        // a float's `NaN` or `inf` is a number only where the column's type says it is one
        let known = kind == CellKind::Number || column.holds == Holds::Numbers;
        match kind {
            CellKind::Null => Key::Null,
            CellKind::Number | CellKind::Text => match Number::read(text).filter(|_| known) {
                Some(number @ Number::Whole(whole)) => Key::Number(number.float(), Some(whole)),
                Some(Number::Float(float)) => Key::Number(float, None),
                None => Key::Text(unescaped(text, quoted)),
            },
        }
    }

    /// How this compares to another: numbers before text, and what has no value last whichever way the rest go
    ///
    /// # Arguments
    ///
    /// * `other` - The other
    /// * `descending` - Whether the greatest is first
    fn order(&self, other: &Self, descending: bool) -> Ordering {
        let by = match (self, other) {
            (Key::Null, Key::Null) => return Ordering::Equal,
            (Key::Null, _) => return Ordering::Greater,
            (_, Key::Null) => return Ordering::Less,
            (Key::Number(one, whole), Key::Number(two, other)) => one.total_cmp(two).then_with(|| whole.cmp(other)),
            (Key::Text(one), Key::Text(two)) => one.cmp(two),
            (Key::Number(..), Key::Text(_)) => Ordering::Less,
            (Key::Text(_), Key::Number(..)) => Ordering::Greater,
        };
        if descending { by.reverse() } else { by }
    }
}

impl Sorted {
    /// Sort rows by a column, those with the same value left in the order they arrived in
    ///
    /// # Arguments
    ///
    /// * `at` - The column's place
    /// * `descending` - Whether the greatest value is first
    /// * `column` - The column
    /// * `first` - The number of the first row
    /// * `rows` - The rows, in the order they arrived in
    pub(super) fn of<'a>(
        at: usize,
        descending: bool,
        column: &Column,
        first: u64,
        rows: impl Iterator<Item = &'a Vec<String>>,
    ) -> Self {
        // each value is read once, and not again at each comparison
        let mut keyed: Vec<(Key<'a>, u64)> =
            rows.zip(first..).map(|(row, number)| (Key::of(row.get(at).map_or("", String::as_str), column), number)).collect();
        keyed.sort_unstable_by(|(one, a), (two, b)| one.order(two, descending).then(a.cmp(b)));
        Sorted { column: at, descending, numbers: keyed.into_iter().map(|(_, number)| number).collect() }
    }
}

#[cfg(test)]
mod tests {
    use super::super::grid::Grid;
    use super::*;

    /// The values of a column in the order they are sorted in
    ///
    /// # Arguments
    ///
    /// * `values` - The values as they arrive, the first row's first
    /// * `descending` - Whether the greatest is first
    fn sorted<'a>(values: &[&'a str], descending: bool) -> Vec<&'a str> {
        let grid = Grid::of_table(&["it"], None);
        let rows: Vec<Vec<String>> = values.iter().map(|value| vec![(*value).to_owned()]).collect();
        let sorted = Sorted::of(0, descending, &grid.columns[0], 1, rows.iter());
        sorted.numbers.iter().map(|number| values[usize::try_from(*number).unwrap() - 1]).collect()
    }

    /// Numbers are sorted as numbers, whole ones exactly however large, and options as what is in them
    #[test]
    fn numbers_are_sorted_by_their_value() {
        assert_eq!(sorted(&["10", "9", "-3", "2.5"], false), ["-3", "2.5", "9", "10"]);
        // these are one float, and so is the float beside them
        let close = ["9007199254740993", "9007199254740992", "9007199254740992.0"];
        assert_eq!(sorted(&close, false), ["9007199254740992.0", "9007199254740992", "9007199254740993"]);
        assert_eq!(sorted(&["Some(10)", "Some(9)"], false), ["Some(9)", "Some(10)"]);
    }

    /// Text is sorted by what it says and not by how its escapes are written
    #[test]
    fn text_is_sorted_by_what_it_says() {
        assert_eq!(sorted(&["\"b\"", "\"a\"", "\"B\""], false), ["\"B\"", "\"a\"", "\"b\""]);
        // a quote sorts before a letter, and the backslash it is written with after a capital
        assert_eq!(sorted(&["\"Z\"", "\"\\\"q\\\"\""], false), ["\"\\\"q\\\"\"", "\"Z\""]);
    }

    /// What has no value is last whichever way, and equal values stay as they arrived whichever way
    #[test]
    fn nulls_are_last_and_equals_keep_their_order() {
        assert_eq!(sorted(&["None", "Some(1)", "Some(2)"], false), ["Some(1)", "Some(2)", "None"]);
        assert_eq!(sorted(&["None", "Some(1)", "Some(2)"], true), ["Some(2)", "Some(1)", "None"]);
        let grid = Grid::of_table(&["it"], None);
        let rows = vec![vec!["1".to_owned()], vec!["2".to_owned()], vec!["1".to_owned()]];
        assert_eq!(Sorted::of(0, true, &grid.columns[0], 5, rows.iter()).numbers, [6, 5, 7]);
        assert_eq!(Sorted::of(0, false, &grid.columns[0], 5, rows.iter()).numbers, [5, 7, 6]);
    }
}
