//! The ASCII tables a tab draws rows in: a query's answer whole, or a scan's rows a row at a time
//! ([O177](../../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page))
//!
//! A table's columns are as wide as their widest value or header, its first the row's number. Every
//! piece is drawn here, so a table drawn whole and one drawn a page at a time are the same lines.

/// The width of each column of a table, the row number's first: the widest of its header and its values
///
/// # Arguments
///
/// * `headers` - The name of each column
/// * `rows` - The rows, numbered from one
#[must_use]
pub fn widths_of(headers: &[&str], rows: &[Vec<String>]) -> Vec<usize> {
    // the row number's column, as wide as the last number
    let mut widths = vec![digits(rows.len() as u64)];
    // and each column's, the widest of its header and its values
    widths.extend(headers.iter().enumerate().map(|(at, header)| {
        let widest = rows.iter().map(|row| row.get(at).map_or(0, String::len)).max().unwrap_or(0);
        header.len().max(widest)
    }));
    widths
}

/// The width a row's number takes: its digits, one at the least
///
/// # Arguments
///
/// * `number` - The last row's number
#[must_use]
pub fn digits(number: u64) -> usize {
    number.to_string().len()
}

/// The line drawn between two rows of a table of these widths
///
/// # Arguments
///
/// * `widths` - Each column's width, the row number's first
#[must_use]
pub fn separator(widths: &[usize]) -> String {
    // a corner, then a run of dashes a column, each two past its width
    let mut separator = String::from("+");
    for width in widths {
        separator.push_str(&format!("-{}-+", "-".repeat(*width)));
    }
    separator
}

/// A table's head: a separator, its headers, and another, each line ended
///
/// # Arguments
///
/// * `headers` - The name of each column
/// * `widths` - Each column's width, the row number's first
/// * `separator` - The line drawn between rows at these widths
#[must_use]
pub fn head(headers: &[&str], widths: &[usize], separator: &str) -> String {
    // the row number's heading, then each column's
    let mut line = String::from("|");
    line.push_str(&format!(" {:<width$} |", "#", width = widths[0]));
    for (at, header) in headers.iter().enumerate() {
        line.push_str(&format!(" {:<width$} |", header, width = widths.get(at + 1).copied().unwrap_or(0)));
    }
    format!("{separator}\n{line}\n{separator}\n")
}

/// A row drawn: its line, numbered, and the separator under it, each line ended
///
/// # Arguments
///
/// * `number` - The row's number, from one
/// * `row` - Its values, a column each
/// * `widths` - Each column's width, the row number's first
/// * `separator` - The line drawn between rows at these widths
#[must_use]
pub fn row_lines(number: u64, row: &[String], widths: &[usize], separator: &str) -> String {
    // its number, then each value padded to its column
    let mut line = String::from("|");
    line.push_str(&format!(" {:<width$} |", number, width = widths[0]));
    for (at, value) in row.iter().enumerate() {
        line.push_str(&format!(" {:<width$} |", value, width = widths.get(at + 1).copied().unwrap_or(0)));
    }
    // and the separator under it
    line.push('\n');
    line.push_str(separator);
    line.push('\n');
    line
}

/// Format column headers and row data as an ASCII table
///
/// Produces output like:
/// ```text
/// +---+---------+-------+
/// | # | Keyword | Title |
/// +---+---------+-------+
/// | 1 | alien   | Dune  |
/// +---+---------+-------+
/// | 2 | alien   | Zeta  |
/// +---+---------+-------+
/// ```
///
/// # Arguments
///
/// * `headers` - The name of each column
/// * `rows` - The rows, numbered from one
#[must_use]
pub fn format_ascii_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    // every column as wide as it must be, and the line between rows at those widths
    let widths = widths_of(headers, rows);
    let separator = separator(&widths);
    // the head, then each row under it
    let mut output = head(headers, &widths, &separator);
    for (at, row) in rows.iter().enumerate() {
        output.push_str(&row_lines(at as u64 + 1, row, &widths, &separator));
    }
    output
}
