//! Rows written as a table of aligned columns, for a person to read
//!
//! [`TableWriter`] is to a terminal what [`RowWriter`](crate::exports::RowWriter) is to a file: rows go in as they arrived, text
//! comes out, and it does no I/O.
//!
//! # Invariants
//!
//! **No more than [`MEASURED`] rows are held.** A table's widths are those of its first rows, and a later value that is wider pushes
//! its own line out, so a scan of any size is written as it is read.

use unicode_width::UnicodeWidthStr;

use crate::components::{CellKind, count, drawn_chars, pad, read_value};
use crate::exports::Field;

/// How many rows are held to measure the columns by
pub const MEASURED: usize = 1_000;

/// A column of a table
#[derive(Debug, Clone)]
struct Drawn {
    /// What it is a column of
    field: Field,
    /// How wide it is drawn: the widest of its name and the values measured
    width: usize,
    /// Whether a value measured was a number
    numbers: bool,
    /// Whether one was text, which has the whole column drawn as text is
    texts: bool,
}

/// Turns rows into the lines of a table, a row at a time
#[derive(Debug)]
pub struct TableWriter {
    /// The columns
    columns: Vec<Drawn>,
    /// The rows held until the columns are measured, as they are drawn
    held: Vec<Vec<String>>,
    /// Whether the columns were measured, and the names written over them
    measured: bool,
    /// How many rows were written
    rows: u64,
}

impl TableWriter {
    /// A writer of a table of these columns
    ///
    /// # Arguments
    ///
    /// * `fields` - The columns
    #[must_use]
    pub fn new(fields: Vec<Field>) -> Self {
        let drawn = |field: Field| Drawn { width: field.name.width(), field, numbers: false, texts: false };
        let columns = fields.into_iter().map(drawn).collect();
        TableWriter { columns, held: Vec::new(), measured: false, rows: 0 }
    }

    /// Write a row, or hold it while the columns are still being measured
    ///
    /// # Arguments
    ///
    /// * `row` - Its values, one a column, as they arrived
    /// * `out` - Where to
    pub fn row(&mut self, row: &[String], out: &mut Vec<u8>) {
        self.rows += 1;
        // every control character is drawn as its picture, so a value is one line whatever is in it
        let mut drawn = Vec::with_capacity(row.len());
        for (column, raw) in self.columns.iter_mut().zip(row) {
            let (kind, text, quoted) = read_value(raw, column.field.written);
            if !self.measured {
                column.numbers |= kind == CellKind::Number;
                column.texts |= kind == CellKind::Text;
            }
            drawn.push(drawn_chars(text, quoted).collect::<String>());
        }
        if self.measured {
            self.line(&drawn, out);
            return;
        }
        self.held.push(drawn);
        if self.held.len() == MEASURED {
            self.measure(out);
        }
    }

    /// Write the rows still held, and how many there were
    ///
    /// # Arguments
    ///
    /// * `out` - Where to
    pub fn end(&mut self, out: &mut Vec<u8>) {
        if !self.measured {
            self.measure(out);
        }
        out.extend_from_slice(format!("({})\n", count(self.rows, "row")).as_bytes());
    }

    /// Measure the columns by the rows held, then write their names and those rows
    ///
    /// # Arguments
    ///
    /// * `out` - Where to
    fn measure(&mut self, out: &mut Vec<u8>) {
        self.measured = true;
        let held = std::mem::take(&mut self.held);
        for row in &held {
            for (column, value) in self.columns.iter_mut().zip(row) {
                column.width = column.width.max(value.width());
            }
        }
        // an answer that says nothing of its columns has no head
        if !self.columns.is_empty() {
            let names: Vec<String> = self.columns.iter().map(|column| column.field.name.clone()).collect();
            self.line(&names, out);
            let rule: Vec<String> = self.columns.iter().map(|column| "─".repeat(column.width + 2)).collect();
            out.extend_from_slice(rule.join("┼").as_bytes());
            out.push(b'\n');
        }
        for row in &held {
            self.line(row, out);
        }
    }

    /// Write a line of values, each padded to its column
    ///
    /// # Arguments
    ///
    /// * `values` - The values, as they are drawn
    /// * `out` - Where to
    fn line(&self, values: &[String], out: &mut Vec<u8>) {
        let cells = self.columns.iter().zip(values);
        // numbers alone are drawn against the right, as the grid draws them
        let padded = |(column, value): (&Drawn, &String)| pad(value.clone(), column.width, column.numbers && !column.texts);
        let cells: Vec<String> = cells.map(padded).collect();
        // nothing is left after the last value of a line
        out.extend_from_slice(format!(" {}", cells.join(" │ ")).trim_end().as_bytes());
        out.push(b'\n');
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::components::Written;

    /// Rows as the table they are written as
    ///
    /// # Arguments
    ///
    /// * `names` - The columns' names
    /// * `rows` - The rows
    fn table(names: &[&str], rows: &[&[&str]]) -> String {
        let field = |name: &&str| Field { name: (*name).to_owned(), written: Written::Debug, validator: None };
        let mut writer = TableWriter::new(names.iter().map(field).collect());
        let mut out = Vec::new();
        for row in rows {
            writer.row(&row.iter().map(ToString::to_string).collect::<Vec<_>>(), &mut out);
        }
        writer.end(&mut out);
        String::from_utf8(out).expect("a table of text")
    }

    /// Numbers are against the right, text against the left, a null is said, and a value is one line whatever is in it
    #[test]
    fn columns_are_aligned() {
        let rows: &[&[&str]] = &[&["7", "\"two\\nlines\"", "None"], &["1234", "\"日本\"", "Some(2.5)"]];
        let expected = "   id │ title     │ score\n──────┼───────────┼───────\n    7 │ two\u{240a}lines │  NULL\n \
                        1234 │ 日本      │   2.5\n(2 rows)\n";
        assert_eq!(table(&["id", "title", "score"], rows), expected);
    }

    /// One text among numbers has its column drawn as text, and a column of nulls is
    #[test]
    fn a_column_of_both_is_text() {
        assert_eq!(table(&["v"], &[&["1"], &["\"abc\""]]), " v\n─────\n 1\n abc\n(2 rows)\n");
        assert_eq!(table(&["value"], &[&["None"]]), " value\n───────\n NULL\n(1 row)\n");
    }

    /// No rows are still a table, and no columns only a count
    #[test]
    fn rows_may_be_none() {
        assert_eq!(table(&["id"], &[]), " id\n────\n(0 rows)\n");
        assert_eq!(table(&[], &[]), "(0 rows)\n");
    }

    /// A row past those measured is written as it comes, and a wider value pushes out its own line alone
    #[test]
    fn no_more_is_held_than_is_measured() {
        let field = Field { name: "v".to_owned(), written: Written::Debug, validator: None };
        let mut writer = TableWriter::new(vec![field.clone(), field]);
        let mut out = Vec::new();
        for at in 1..=MEASURED {
            assert!(out.is_empty(), "written after {at} rows");
            writer.row(&["10".to_owned(), "1".to_owned()], &mut out);
        }
        assert_eq!(String::from_utf8_lossy(&out).lines().count(), MEASURED + 2);
        for (value, line) in [("12345", " 12345 │ 1\n"), ("5", "  5 │ 1\n")] {
            out.clear();
            writer.row(&[value.to_owned(), "1".to_owned()], &mut out);
            assert_eq!(String::from_utf8_lossy(&out), line);
        }
    }
}
