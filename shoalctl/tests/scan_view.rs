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
use shoal::shared::placement::TABLET_COUNT;
use shoal::traits::QuerySupport;
use shoalctl::components::{End, Grid, PageRead, Paging, SCAN_VIEW_ROWS, ScanRead, ScanView, TabContent, TabState};
use shoalctl::keymap::Action;
use shoalctl::theme::Theme;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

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
        .draw(|frame| TabContent::new().render(frame, area, state.tabs.get_mut(active), &Theme::default()))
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
/// that its scan's next page is asked for within a screen of its end and no sooner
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
        assert_eq!(wanted, asked, "a page was asked for at row {before} of {last}, more than a screen before the view's end");
    }
    panic!("the view never reached its end: it stopped at row {before} of {last}");
}

/// A view of more rows than a u16 counts scrolls through them all to its last, never moving back, and asks its
/// scan's next page only near its end, before and after a page takes it past 65,535; and text of as many lines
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
    assert_eq!(dropped, 10_000);
    let says = "20,000 rows so far, more as you move down (10,000 earlier rows no longer kept)";
    assert!(shown.iter().any(|line| says.starts_with(line.as_str()) && line.starts_with("20,000")), "{shown:#?}");
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().first(), dropped + 1);
    // a cursor on a row let go is moved to the first there is, which is as far up as it goes
    state.scroll(i16::MIN, 0);
    assert_eq!(rows_drawn(&mut state)[0], dropped + 1);
    state.tabs[0].show_scan_page(Ok(rows(pages * 100 + 1, 100)), true);
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().cursor().0, dropped + 101);
    assert_eq!(rows_drawn(&mut state)[0], dropped + 101);
}

/// How many pages the active tab's view has asked its scan for past the first
///
/// # Arguments
///
/// * `state` - The tabs
fn asked(state: &TabState<ViewDbClient>) -> u64 {
    state.tabs[0].scan.wanted.load(Ordering::SeqCst)
}

/// The number of the row the active tab's cursor is on
///
/// # Arguments
///
/// * `state` - The tabs
fn at(state: &TabState<ViewDbClient>) -> u64 {
    state.tabs[0].grid.as_ref().expect("a tab of rows").cursor().0
}

/// Sending the cursor to the end of a running scan's rows asks for its next page and goes on to the new end once it
/// comes, which asks for no page itself
#[test]
fn jumping_to_the_end_asks_and_moves_to_the_new_end() {
    let mut state = opened(true);
    state.tabs[0].show_scan_page(Ok(rows(1, 1_000)), false);
    drawn(&mut state);
    assert_eq!((at(&state), asked(&state)), (1, 0));
    state.act(Action::GoToEnd);
    assert_eq!((at(&state), asked(&state)), (1_000, 1));
    // pressed again before it comes, it asks for no more
    state.act(Action::GoToEnd);
    assert_eq!(asked(&state), 1);
    state.tabs[0].show_scan_page(Ok(rows(1_001, 1_000)), false);
    assert_eq!((at(&state), asked(&state)), (2_000, 1));
    assert_eq!(rows_drawn(&mut state).last(), Some(&2_000));
    // so a page more is left where the cursor was, until the end is asked for again
    state.tabs[0].show_scan_page(Ok(rows(2_001, 1_000)), false);
    assert_eq!((at(&state), asked(&state)), (2_000, 1));
    // a move made while the page is waited for says the cursor is not to be taken from there
    state.act(Action::GoToEnd);
    state.act(Action::MoveUp);
    state.tabs[0].show_scan_page(Ok(rows(3_001, 1_000)), false);
    assert_eq!(at(&state), 2_999);
    state.act(Action::GoToEnd);
    state.scroll(-1, 0);
    let before = at(&state);
    state.tabs[0].show_scan_page(Ok(rows(4_001, 1_000)), false);
    assert_eq!(at(&state), before);
    // a scan that has ended has no page to ask for, and its last row is its last
    state.tabs[0].show_scan_page(Ok(Vec::new()), true);
    let wanted = asked(&state);
    state.act(Action::GoToEnd);
    assert_eq!((at(&state), asked(&state)), (5_000, wanted));
    // and the first row is a key away
    state.act(Action::GoToStart);
    assert_eq!(at(&state), 1);
    assert_eq!(rows_drawn(&mut state)[0], 1);
}

/// The next page is asked for as the cursor comes within a screen of the last row, moved down a row or a screen at a
/// time, and never as it moves up
#[test]
fn a_page_is_asked_for_within_a_screen_of_the_end() {
    let mut state = opened(true);
    state.tabs[0].show_scan_page(Ok(rows(1, 100)), false);
    // eighteen rows are on the screen beside its header and the line under them
    let screen = rows_drawn(&mut state).len() as u64;
    assert_eq!(screen, u64::from(SHOWN) - 2);
    while at(&state) < 100 - screen {
        assert_eq!(asked(&state), 0, "a page was asked for at row {}", at(&state));
        state.act(Action::MoveDown);
    }
    assert_eq!(asked(&state), 0);
    state.act(Action::MoveDown);
    assert_eq!(asked(&state), 1);
    // up from there asks for nothing, however near the end it is
    state.tabs[0].show_scan_page(Ok(rows(101, 10)), false);
    state.act(Action::MoveUp);
    assert_eq!(asked(&state), 1);
    // a screen at a time from the top, the window moves with the cursor
    state.act(Action::GoToStart);
    drawn(&mut state);
    state.act(Action::PageDown);
    assert_eq!((at(&state), rows_drawn(&mut state)[0]), (1 + screen, 1 + screen));
    assert_eq!(asked(&state), 1);
    for _ in 0..8 {
        state.act(Action::PageDown);
    }
    assert_eq!((at(&state), asked(&state)), (110, 2));
    state.act(Action::PageUp);
    assert_eq!((at(&state), asked(&state)), (110 - screen, 2));
}

/// Tabs whose active one runs a scan of every movie, as its statement opened it
///
/// # Arguments
///
/// * `query` - The statement
fn scanning(query: &str) -> TabState<ViewDbClient> {
    let mut state = TabState::<ViewDbClient>::default();
    let scan = ViewDbClient::parse_scan(query).expect("the scan binds");
    state.tabs[0].open_scan(&scan);
    state
}

/// A page read from one time to another, in milliseconds, which finished some tablets
///
/// # Arguments
///
/// * `start` - What the times are from
/// * `times` - When it was sent and when it was answered
/// * `node` - The node it came from
/// * `rows` - The rows it handed out
/// * `finished` - The tablets it finished
fn page(start: Instant, times: (u64, u64), node: &str, rows: u64, finished: std::ops::Range<u16>) -> PageRead {
    PageRead {
        node: node.to_owned(),
        sent: start + Duration::from_millis(times.0),
        answered: start + Duration::from_millis(times.1),
        rows,
        bytes: rows * 100,
        tablets: Some((finished.start, finished.end - 1)),
        finished: finished.collect(),
    }
}

/// The line under a scan's rows counts its rows and pages, and its rows a second over the time its pages were being
/// read: two read at once counted once, and its reader's pauses not at all
#[test]
fn the_progress_line_counts_a_scan_of_10000_rows() {
    let start = Instant::now();
    let mut state = scanning("SCAN Movie");
    let tablets = u16::try_from(TABLET_COUNT).expect("tablets are counted in sixteen bits");
    for at in 0..10u16 {
        // each two pages are read at once, 10 ms for the pair, the reader taking a second between pairs
        let from = u64::from(at / 2) * 1_010;
        let times = (from + u64::from(at % 2) * 2, from + 8 + u64::from(at % 2) * 2);
        let node = if at % 5 == 0 { "10.0.0.2:12000" } else { "10.0.0.1:12000" };
        let finished = tablets / 10 * at..tablets / 10 * (at + 1);
        let read = ScanRead { pages: vec![page(start, times, node, 1_000, finished)], refused: None };
        state.tabs[0].scan.take(read);
        state.tabs[0].show_scan_page(Ok(rows(u64::from(at) * 1_000 + 1, 1_000)), false);
    }
    // 10,000 rows in five pairs of 10 ms; 4,090 of the 4,096 tablets read
    let progress = &state.tabs[0].scan.progress;
    assert_eq!((progress.rows, progress.pages, progress.rate()), (10_000, 10, Some(200_000)));
    let line = "99% · 10,000 rows · 10 pages · 976.6 KiB · 200,000 rows/s · 50ms · 10.0.0.2:12000 ×2, 10.0.0.1:12000 ×8";
    assert_eq!(progress.line(110).as_deref(), Some(line));
    // it is drawn under how many rows there are, in a line of its own that takes one row's place
    let shown = drawn(&mut state);
    assert_eq!(shown[SHOWN as usize - 2], "10,000 rows so far, more as you move down");
    assert_eq!(shown[SHOWN as usize - 1], "99% · 10,000 rows · 10 pages · 976.6 KiB · 50ms · 2 nodes");
    assert_eq!(rows_drawn(&mut state).len(), SHOWN as usize - 3);
}

/// An aggregate reads on by itself: moving over its total asks for nothing and leaves its time running, and how long it
/// has read is drawn, as it is not of a scan of rows
#[test]
fn a_total_is_not_paged_by_the_cursor() {
    let start = Instant::now();
    let mut state = scanning("SCAN COUNT(*) FROM Movie");
    let since = state.tabs[0].scan.since;
    assert!(since.is_some());
    state.tabs[0].scan.take(ScanRead { pages: vec![page(start, (0, 2_500), "this node", 5_000, 0..2_048)], refused: None });
    state.tabs[0].show_total(vec!["5000".to_owned()], 5_000, false);
    for action in [Action::MoveDown, Action::GoToEnd, Action::PageDown, Action::ScrollDown] {
        state.act(action);
        assert_eq!((asked(&state), state.tabs[0].scan.since), (0, since), "{action:?}");
    }
    let title = state.tabs[0].title();
    assert!(title.starts_with("Results (reading the table... "), "{title}");
    let shown = drawn(&mut state);
    assert!(shown.contains(&"running total".to_owned()), "{shown:#?}");
    assert!(shown.contains(&"50% · 5,000 rows · 1 page · 488.3 KiB · 2.5s · 1 node".to_owned()), "{shown:#?}");
    // the next takes its place, and nothing is waited for once it is final
    state.tabs[0].show_total(vec!["9000".to_owned()], 9_000, true);
    assert_eq!((state.tabs[0].grid.as_ref().map(Grid::last), state.tabs[0].elapsed()), (Some(1), None));
    assert!(drawn(&mut state).contains(&"final total".to_owned()));
}

/// Pages that hand out no row are counted while the first row is waited for, and are no page to scroll for
#[test]
fn pages_of_no_rows_are_counted_and_not_shown() {
    let start = Instant::now();
    let mut state = scanning("SCAN Movie WHERE title = 'none'");
    let pages = (0..3).map(|at| page(start, (at, at + 1), "this node", 0, 0..1_024)).collect();
    state.tabs[0].scan.take(ScanRead { pages, refused: None });
    let title = state.tabs[0].title();
    assert!(title.starts_with("Results (scanning Movie... 3 pages read "), "{title}");
    assert_eq!((state.tabs[0].scan.pages, state.tabs[0].paging()), (0, Paging::Whole));
    // then its end, with nothing found, says how much was read for it
    state.tabs[0].show_scan_page(Ok(Vec::new()), true);
    let shown = drawn(&mut state);
    assert!(shown.contains(&"0 rows, everything was read".to_owned()), "{shown:#?}");
    assert!(shown.contains(&"25% · 0 rows · 3 pages · 0 rows/s · 3.0ms · this node ×3".to_owned()), "{shown:#?}");
}

/// A scan that ends says why: it read everything, met its `LIMIT`, was cancelled, or was refused, by name
#[test]
fn a_scan_says_why_it_ended() {
    // what the line under its rows says of an end
    let says = |state: &mut TabState<ViewDbClient>, said: &str| {
        let shown = drawn(state);
        assert!(shown.contains(&said.to_owned()), "{said}: {shown:#?}");
    };
    let mut state = scanning("SCAN Movie LIMIT 30");
    state.tabs[0].show_scan_page(Ok(rows(1, 20)), false);
    assert_eq!(state.tabs[0].paging(), Paging::Running);
    state.tabs[0].show_scan_page(Ok(rows(21, 10)), true);
    assert_eq!(state.tabs[0].paging(), Paging::Ended(End::Limit));
    says(&mut state, "30 rows, its LIMIT was reached");
    // one that found fewer than its limit read everything
    let mut state = scanning("SCAN Movie LIMIT 30");
    state.tabs[0].show_scan_page(Ok(rows(1, 20)), true);
    says(&mut state, "20 rows, everything was read");
    let mut state = scanning("SCAN Movie");
    state.tabs[0].show_scan_page(Ok(rows(1, 20)), false);
    assert!(state.tabs[0].cancel());
    says(&mut state, "20 rows, then cancelled");
    // its rows stay under a refusal, whose whole error is beside the query
    let mut state = scanning("SCAN Movie");
    state.tabs[0].show_scan_page(Ok(rows(1, 20)), false);
    state.tabs[0].scan.take(ScanRead { pages: Vec::new(), refused: Some("Unauthorized".to_owned()) });
    state.tabs[0].show_scan_page(Err("Server { code: Unauthorized }".to_owned()), true);
    says(&mut state, "20 rows, then refused: Unauthorized");
    assert!(state.tabs[0].error.is_some());
}
