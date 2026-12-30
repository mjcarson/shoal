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
use shoalctl::components::{Grid, SCAN_VIEW_ROWS, ScanView, TabContent, TabState};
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
fn drawn(state: &mut TabState<ViewDbClient>) -> Vec<String> {
    // draw the pane into an in memory terminal, the whole of it
    let (width, height) = SIZE;
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("failed to build a terminal");
    let area = Rect::new(0, 0, width, height);
    let active = state.active;
    terminal
        .draw(|frame| TabContent::new().render(frame, area, state.tabs.get_mut(active)))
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
fn top(state: &mut TabState<ViewDbClient>) -> usize {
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

/// The numbers of the rows the active tab's grid draws
///
/// # Arguments
///
/// * `state` - The tabs, the active one drawn
fn rows_drawn(state: &mut TabState<ViewDbClient>) -> Vec<u64> {
    // a row's line opens with its number and the line between it and its values
    drawn(state)
        .iter()
        .filter_map(|line| line.split_once('│')?.0.trim().parse().ok())
        .collect()
}

/// Rows of a keyword and a title, as a scan of them hands them out
///
/// # Arguments
///
/// * `from` - The first row's number
/// * `count` - How many
fn rows(from: u64, count: u64) -> Vec<Vec<String>> {
    (from..from + count).map(|at| vec![format!("\"k{at:05}\""), format!("\"t{at:05}\"")]).collect()
}

/// Tabs whose active one shows no rows yet, of a keyword and a title
///
/// # Arguments
///
/// * `capped` - Whether its grid keeps only a scan's latest rows
fn opened(capped: bool) -> TabState<ViewDbClient> {
    let mut state = TabState::<ViewDbClient>::default();
    state.viewport_height = SHOWN;
    state.viewport_width = SIZE.0 - 2;
    let grid = Grid::of_table(&["Keyword", "Title"], None);
    state.tabs[0].grid = Some(if capped { grid.capped() } else { grid });
    state.tabs[0].scan = ScanView::started();
    state
}

/// Scroll a grid down a step at a time until it draws its last row, holding that the view never moves back and
/// that its scan's next page is not asked for before its end
///
/// # Arguments
///
/// * `state` - The tabs, the active one scrolled
/// * `last` - The number of the last row it holds
fn scroll_to_end(state: &mut TabState<ViewDbClient>, last: u64) {
    let asked = state.tabs[0].scan.wanted.load(Ordering::SeqCst);
    let mut before = rows_drawn(state)[0];
    // at most as many steps as there are thousands of rows, and some to spare
    for _ in 0..last / 1_000 + 10 {
        state.scroll(1_000, 0);
        let shown = rows_drawn(state);
        assert!(shown[0] >= before, "the view moved back from row {before} to row {} of {last}", shown[0]);
        before = shown[0];
        let wanted = state.tabs[0].scan.wanted.load(Ordering::SeqCst);
        if shown.last() == Some(&last) {
            assert!(wanted > asked, "the view reached its end and asked for no page");
            return;
        }
        assert_eq!(wanted, asked, "a page was asked for at row {before} of {last}, before the view's end");
    }
    panic!("the view never reached its end: it stopped at row {before} of {last}");
}

/// A view of more rows than a u16 counts scrolls through them all to its last, never moving back, and asks its
/// scan's next page only at its end, before and after a page takes it past 65,535; and text of as many lines
/// scrolls to its last too
/// ([item 480](../../docs/src/appendix/resolved/long-views-scroll-to-their-end.md))
#[test]
fn a_view_past_65535_lines_scrolls_to_its_end() {
    // a running scan's view of 60,000 rows, scrolled to its end, then a page taking it to 70,000
    let mut state = opened(false);
    state.tabs[0].show_scan_page(Ok(rows(1, 60_000)), false);
    scroll_to_end(&mut state, 60_000);
    state.tabs[0].show_scan_page(Ok(rows(60_001, 10_000)), false);
    scroll_to_end(&mut state, 70_000);
    // text of 70,000 lines, which a cluster tab's could be
    state.tabs[0].show_text(numbered(0, 70_000));
    let mut last = 0;
    for _ in 0..80 {
        state.scroll(1_000, 0);
        let now = top(&mut state);
        assert!(now >= last, "the text moved back from line {last} to line {now}");
        last = now;
    }
    assert_eq!(last, 70_000 - usize::from(SHOWN));
}

/// A long scroll of a scan keeps at most its cap of rows, numbered from the scan's first, and the rows on a
/// reader's screen stay where they are as the earliest are let go (O177)
#[test]
fn a_long_scroll_keeps_its_cap_and_its_place() {
    let mut state = opened(true);
    // 200 pages of 100 rows, read to the end of each as a reader scrolls
    let pages = 200u64;
    for page in 0..pages {
        let before = rows_drawn(&mut state);
        state.tabs[0].show_scan_page(Ok(rows(page * 100 + 1, 100)), false);
        // at most the cap held, the rest let go and counted
        let grid = state.tabs[0].grid.as_ref().unwrap();
        assert!(grid.rows.len() <= SCAN_VIEW_ROWS, "{} rows held", grid.rows.len());
        assert_eq!(grid.last(), (page + 1) * 100);
        // the rows on the screen are where they were
        if !before.is_empty() {
            assert_eq!(rows_drawn(&mut state), before, "page {page} moved the screen");
        }
        // then the reader scrolls to the end for the next page
        state.scroll(i16::MAX, 0);
    }
    // the line under the rows says how many were let go, and the first held is numbered after them
    let dropped = pages * 100 - SCAN_VIEW_ROWS as u64;
    let shown = drawn(&mut state);
    let says = format!("20000 rows so far, move down past the last for the next page (the first {dropped} are");
    assert!(shown.iter().any(|line| says.starts_with(line.as_str()) && line.starts_with("20000")), "{shown:#?}");
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().first(), dropped + 1);
    // a cursor on a row let go is moved to the first there is, which is as far up as it goes
    state.scroll(i16::MIN, 0);
    assert_eq!(rows_drawn(&mut state)[0], dropped + 1);
    state.tabs[0].show_scan_page(Ok(rows(pages * 100 + 1, 100)), true);
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().cursor().0, dropped + 101);
    assert_eq!(rows_drawn(&mut state)[0], dropped + 101);
}
