//! Tests for a tab's results pane as a long scan fills it: how far it scrolls, and what a page costs it
//!
//! These drive a tab the way the key handler and a scan's pages do and render the pane to an in memory
//! terminal, so none of it needs a server or a real terminal.

use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::layout::Rect;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoalctl::components::{SCAN_VIEW_ROWS, ScanView, Tab, TabContent, TabState, format_ascii_table};
use std::sync::atomic::Ordering;

/// An unsorted table, so the tabs have a schema to complete against
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ViewDb")]
pub struct Movie {
    /// The partition key for this movie
    #[shoal(partition)]
    pub id: u64,
    /// The title of this movie
    #[shoal(filter)]
    pub title: String,
}

/// The database the tabs speak to
#[shoal::db(client)]
pub struct ViewDb {
    /// The movies
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

/// The width and height of the terminal the pane is drawn into: a border a side, so twenty lines
/// of content show at once
const SIZE: (u16, u16) = (60, 22);

/// The lines of content the pane shows at once, inside its border
const SHOWN: u16 = SIZE.1 - 2;

/// Draw the active tab's results pane and hand back the content lines it drew, inside its border
///
/// # Arguments
///
/// * `state` - The tabs, the active one drawn
fn drawn(state: &TabState<ViewDbClient>) -> Vec<String> {
    // draw the pane into an in memory terminal, the whole of it
    let (width, height) = SIZE;
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("failed to build a terminal");
    let area = Rect::new(0, 0, width, height);
    terminal
        .draw(|frame| TabContent::new().render(frame, area, state.tabs.get(state.active)))
        .expect("failed to draw the results pane");
    // each line inside the border, its border and padding trimmed
    let buffer = terminal.backend().buffer().clone();
    (1..height - 1)
        .map(|y| {
            (1..width - 1)
                .map(|x| buffer[(x, y)].symbol().to_string())
                .collect::<String>()
                .trim_end()
                .to_string()
        })
        .collect()
}

/// The number of the first content line drawn, each line being `line <n>`
///
/// # Arguments
///
/// * `state` - The tabs, the active one drawn
fn top(state: &TabState<ViewDbClient>) -> usize {
    // the first line drawn names its number
    let lines = drawn(state);
    lines[0]
        .strip_prefix("line ")
        .and_then(|number| number.parse().ok())
        .unwrap_or_else(|| panic!("the pane's first line is not a numbered line: {:?}", lines[0]))
}

/// Content of numbered lines, from one number up to another
///
/// # Arguments
///
/// * `from` - The first line's number
/// * `to` - The number past the last line
fn numbered(from: usize, to: usize) -> String {
    (from..to).map(|line| format!("line {line}")).collect::<Vec<_>>().join("\n")
}

/// Scroll a tab down a step at a time until its pane draws its last line, holding that the view never
/// moves back and that its scan's next page is not asked for before its end; returns the number of the
/// first line drawn at the end
///
/// # Arguments
///
/// * `state` - The tabs, the active one scrolled
/// * `lines` - The lines its content holds
/// * `asked` - How many pages its scan had been asked for before
fn scroll_to_end(state: &mut TabState<ViewDbClient>, lines: usize, asked: u64) -> usize {
    let mut last = top(state);
    // at most as many steps as the content has screens, and some to spare
    for _ in 0..lines / 1_000 + 10 {
        state.scroll(1_000, 0);
        let now = top(state);
        assert!(now >= last, "the view moved back from line {last} to line {now} of {lines}");
        last = now;
        let end = now + usize::from(SHOWN) == lines;
        let wanted = state.tabs[state.active].scan.wanted.load(Ordering::SeqCst);
        if end {
            // the last line drawn at the end, and the next page asked for there
            assert_eq!(drawn(state).last().map(String::as_str), Some(format!("line {}", lines - 1).as_str()));
            assert!(wanted > asked, "the view reached its end and asked for no page");
            return now;
        }
        assert_eq!(wanted, asked, "a page was asked for at line {now} of {lines}, before the view's end");
    }
    panic!("the view never reached its end: it stopped at line {last} of {lines}");
}

/// A view of more lines than a u16 counts scrolls through them all to its last, never moving back, and
/// asks its scan's next page only at its end, before and after a page takes it past 65,535 lines
/// ([item 480](../../docs/src/appendix/resolved/long-views-scroll-to-their-end.md))
#[test]
fn a_view_past_65535_lines_scrolls_to_its_end() {
    let mut state = TabState::<ViewDbClient>::default();
    state.viewport_height = SHOWN;
    state.viewport_width = SIZE.0 - 2;
    // a running scan's view of 60,000 lines, scrolled to its end
    state.tabs[0].content = numbered(0, 60_000);
    state.tabs[0].scan.alive.store(true, Ordering::SeqCst);
    scroll_to_end(&mut state, 60_000, 0);
    // then its next page takes it to 70,000 lines, and the view goes on from where it was
    let asked = state.tabs[0].scan.wanted.load(Ordering::SeqCst);
    state.tabs[0].content = numbered(0, 70_000);
    let end = scroll_to_end(&mut state, 70_000, asked);
    assert_eq!(end, 70_000 - usize::from(SHOWN));
}

/// A row of a keyword and a title, as a scan of them hands it out
///
/// # Arguments
///
/// * `keyword` - Its keyword
/// * `title` - Its title
fn row(keyword: &str, title: &str) -> Vec<String> {
    vec![keyword.to_owned(), title.to_owned()]
}

/// The number of the first row the active tab's pane draws, if it draws one
///
/// # Arguments
///
/// * `state` - The tabs, the active one drawn
fn top_row(state: &TabState<ViewDbClient>) -> Option<u64> {
    // the first line that is a numbered row, not the head's nor a separator
    drawn(state)
        .iter()
        .find_map(|line| line.strip_prefix("| ")?.split(' ').next()?.parse().ok())
}

/// A scan's view draws its rows as a table drawn whole would, its columns as wide as every row needs and its
/// last line saying how many it handed out, as it did before it drew each row once (O177)
#[test]
fn a_view_draws_what_it_drew_before() {
    let mut tab = Tab::<ViewDbClient>::new("scan");
    tab.scan = ScanView::started(vec!["Keyword".to_owned(), "Title".to_owned()]);
    // a first page, drawn as the table it always was
    tab.show_scan_page(Ok(vec![row("alien", "Dune"), row("alien", "Zeta")]), false);
    let expected = "+---+---------+-------+\n\
                    | # | Keyword | Title |\n\
                    +---+---------+-------+\n\
                    | 1 | alien   | Dune  |\n\
                    +---+---------+-------+\n\
                    | 2 | alien   | Zeta  |\n\
                    +---+---------+-------+\n\
                    -- 2 rows so far, scroll down for the next page --";
    assert_eq!(tab.content, expected);
    // a page that widens a column, and the scan's end: every row at the widths all of them need
    tab.show_scan_page(Ok(vec![row("a much longer keyword", "Solaris")]), true);
    let all = vec![row("alien", "Dune"), row("alien", "Zeta"), row("a much longer keyword", "Solaris")];
    let expected = format!("{}-- 3 rows, the scan has ended --", format_ascii_table(&["Keyword", "Title"], &all));
    assert_eq!(tab.content, expected);
    // and a refusal leaves the rows it handed out drawn, under its error
    tab.show_scan_page(Err("refused".to_owned()), true);
    assert_eq!(tab.content, expected);
    assert!(tab.error.is_some());
}

/// A long scroll of a scan draws each row once, and every row kept again only when a page widens a column; its
/// view keeps at most its cap of rows, numbered from the scan's first, and the rows on a reader's screen stay where
/// they are as the earliest are let go (O177)
#[test]
fn a_long_scroll_formats_each_row_once() {
    let mut state = TabState::<ViewDbClient>::default();
    state.viewport_height = SHOWN;
    state.viewport_width = SIZE.0 - 2;
    state.tabs[0].scan = ScanView::started(vec!["Keyword".to_owned(), "Title".to_owned()]);
    // 200 pages of 100 rows, each value as wide as the rest, read to the end of each as a reader scrolls
    let pages = 200u64;
    let mut pushed = 0u64;
    for page in 0..pages {
        let rows: Vec<Vec<String>> =
            (0..100).map(|at| page * 100 + at).map(|id| row(&format!("k{id:05}"), &format!("t{id:05}"))).collect();
        let (before, kept) = (state.tabs[0].scan.formatted, state.tabs[0].scan.rows.len() as u64);
        let top = top_row(&state);
        state.tabs[0].show_scan_page(Ok(rows), false);
        pushed += 100;
        let view = &state.tabs[0].scan;
        // a page draws its own rows alone, unless the row number's column takes a digit more, which draws
        // the rows kept again
        let widened = (pushed).to_string().len() > (pushed - 100).to_string().len();
        let drew = view.formatted - before;
        assert_eq!(drew, if widened { kept + 100 } else { 100 }, "page {page} drew {drew} rows, {kept} kept before it");
        // at most the cap kept, the rest let go and counted
        assert!(view.rows.len() <= SCAN_VIEW_ROWS, "{} rows kept", view.rows.len());
        assert_eq!(view.dropped + view.rows.len() as u64, pushed);
        // the row at the top of the screen is where it was
        if let Some(top) = top {
            assert_eq!(top_row(&state), Some(top), "page {page} moved the screen");
        }
        // then the reader scrolls to the end for the next page
        state.scroll(i16::MAX, 0);
    }
    // every row drawn once, and those kept at each new digit of the row number again: 900 at the thousandth,
    // 9,900 at the ten thousandth
    let view = &state.tabs[0].scan;
    assert_eq!(view.formatted, pages * 100 + 900 + 9_900);
    // the content says how many were let go, and its first row is the first kept, numbered after them
    let content = &state.tabs[0].content;
    let dropped = pages * 100 - SCAN_VIEW_ROWS as u64;
    assert!(content.contains(&format!("-- the first {dropped} rows are no longer kept --")));
    let first = content.lines().find_map(|line| line.strip_prefix("| ")?.split(' ').next()?.parse::<u64>().ok());
    assert_eq!(first, Some(dropped + 1));
    // a head of three lines, the line saying so, two lines a row and the last: far under what a pane can count
    assert_eq!(content.lines().count(), 3 + 1 + 2 * SCAN_VIEW_ROWS + 1);
}
