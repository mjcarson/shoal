//! Tests for a selection's summary: what a column's values come to, and what the status bar says that is of
//!
//! The folds are over answers archived as a node sends them. What is drawn is drawn by the whole UI, over the stub node
//! the edits' own tests are of.

mod films;

use crossterm::event::KeyCode;
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::shared::responses::{GetRows, Response, ResponseAction};
use shoal::shared::traits::RkyvSupport;
use shoal::traits::QuerySupport;
use shoalctl::components::{Number, SCAN_VIEW_ROWS, ScanRead, Summary, TabState};
use shoalctl::keymap::Action;
use std::collections::HashSet;
use uuid::Uuid;

/// What a reading was taken as, whose order is not its names'
#[derive(Debug, Archive, Serialize, Deserialize, Clone, PartialEq, DeepSizeOf, serde::Deserialize, serde::Serialize)]
#[rkyv(derive(Debug))]
pub enum Grade {
    /// The lowest
    Poor,
    /// The highest
    Good,
}

/// A reading, with a column of each kind a summary tells apart
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SummaryDb")]
pub struct Reading {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// A whole number that may be missing
    pub count: Option<i64>,
    /// A float that may be missing
    pub score: Option<f64>,
    /// A string that may be missing
    pub label: Option<String>,
    /// A value whose text does not sort as it does
    pub grade: Grade,
}

/// The schema of the readings
#[shoal::db(client)]
pub struct SummaryDb {
    /// The only table in this schema
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
}

/// The readings' columns, by their place
const ID: usize = 0;
/// The whole number's
const COUNT: usize = 1;
/// The float's
const SCORE: usize = 2;
/// The string's
const LABEL: usize = 3;
/// The enum's
const GRADE: usize = 4;

/// A reading of nothing but its id
///
/// # Arguments
///
/// * `id` - Its id
fn reading(id: u64) -> Reading {
    Reading { id, count: None, score: None, label: None, grade: Grade::Good }
}

/// Tabs whose active one shows these readings, as an answer to a get
///
/// # Arguments
///
/// * `rows` - The readings
fn showing(rows: Vec<Reading>) -> TabState<SummaryDbClient> {
    let data = ResponseAction::Get(Some(GetRows::single(7, rows)));
    let answer = SummaryDbResponseKinds::Reading(Response { id: Uuid::nil(), index: 0, data, end: true });
    let bytes = RkyvSupport::serialize(&answer).expect("an answer archives");
    let archived = <SummaryDbResponseKinds as RkyvSupport>::access(&bytes).expect("an answer reads back");
    let (headers, rows) = SummaryDbClient::format_response(archived).expect("a get has rows");
    let mut state = TabState::default();
    state.tabs[0].show_rows("Reading", &headers, rows);
    state
}

/// The summary of one whole column of the active tab's rows
///
/// # Arguments
///
/// * `state` - The tabs
/// * `column` - The column's place
fn summed(state: &mut TabState<SummaryDbClient>, column: usize) -> Summary {
    let grid = state.tabs[0].grid.as_mut().expect("the tab shows rows");
    grid.clear_selection();
    // to the first column, then to the one meant
    grid.move_cursor(0, -10);
    grid.move_cursor(0, isize::try_from(column).unwrap());
    grid.select(Action::SelectColumn);
    grid.summary().expect("a column is selected").clone()
}

/// The status bar's line, without the blanks after it or the connection, which has the room the summary leaves
///
/// # Arguments
///
/// * `ui` - The UI
fn bar(ui: &mut films::Session) -> String {
    let bar = ui.drawn().lines().last().expect("the screen has lines").to_owned();
    bar.rsplit_once("  127.0.0.1:").map_or(&*bar, |(said, _)| said).trim_end().to_owned()
}

/// Draw a UI on a terminal of another width from here on
///
/// # Arguments
///
/// * `ui` - The UI
/// * `width` - The terminal's width
fn widen(ui: &mut films::Session, width: u16) {
    ui.terminal = Terminal::new(TestBackend::new(width, 40)).expect("a terminal in memory");
}

/// Rows of films as a scan's page hands them out, each running as many minutes as its number
///
/// # Arguments
///
/// * `from` - The first film's number
/// * `count` - How many
fn page(from: u64, count: u64) -> Vec<Vec<String>> {
    (from..from + count)
        .map(|id| {
            let (title, overview) = (format!("\"film {id}\""), "\"about\"".to_owned());
            vec![id.to_string(), title, overview, "7".to_owned(), "None".to_owned(), id.to_string()]
        })
        .collect()
}

/// A UI whose tab is running a scan of the films, its first page shown and the runtime's column selected
///
/// # Arguments
///
/// * `query` - The scan
/// * `rows` - The rows of its first page
/// * `done` - Whether that is its last
async fn scanned(query: &str, rows: u64, done: bool) -> films::Session {
    let mut ui = films::Session::over(&[films::film(1, "Dune")], Vec::new(), false).await;
    widen(&mut ui, 200);
    let scan = films::EditDbClient::parse_scan(query).expect("the scan binds");
    ui.app.tabs.tabs[0].open_scan(&scan);
    ui.app.tabs.tabs[0].show_scan_page(Ok(page(1, rows)), done);
    // across from the first cell, since a long scan's first row is no longer held
    (0..films::RUNTIME).for_each(|_| ui.press(KeyCode::Right));
    ui.press(KeyCode::Char('C'));
    ui
}

/// A number's summary over 10,000 rows is what a fold of the same rows says, for whole numbers and for floats
#[test]
fn a_number_columns_summary_matches_a_fold() {
    // repeats, negatives and nulls, in no order
    let rows: Vec<Reading> = (0..10_000u64)
        .map(|id| {
            let mixed = i64::try_from(id * 7_919 % 1_013).unwrap() - 500;
            let count = (id % 11 != 0).then_some(mixed);
            let score = (id % 7 != 0).then_some(mixed as f64 / 8.0 + 0.1);
            Reading { count, score, ..reading(id) }
        })
        .collect();
    let mut state = showing(rows.clone());
    // the whole numbers
    let counts: Vec<i64> = rows.iter().filter_map(|row| row.count).collect();
    let summary = summed(&mut state, COUNT);
    let sum: i64 = counts.iter().sum();
    assert_eq!((summary.column.as_str(), summary.rows), ("count", 10_000));
    assert_eq!((summary.values, summary.nulls), (counts.len() as u64, 10_000 - counts.len() as u64));
    assert_eq!(summary.distinct, counts.iter().collect::<HashSet<_>>().len() as u64);
    assert_eq!(summary.total, Some((Number::Whole(sum.into()), sum as f64 / counts.len() as f64)));
    let (least, greatest) = (counts.iter().min().unwrap(), counts.iter().max().unwrap());
    assert_eq!(summary.ends, Some((least.to_string(), greatest.to_string())));
    // and the floats
    let scores: Vec<f64> = rows.iter().filter_map(|row| row.score).collect();
    let summary = summed(&mut state, SCORE);
    let sum = scores.iter().fold(0.0, |sum, score| sum + score);
    assert_eq!((summary.values, summary.nulls), (scores.len() as u64, 10_000 - scores.len() as u64));
    assert_eq!(summary.distinct, scores.iter().map(|score| score.to_bits()).collect::<HashSet<_>>().len() as u64);
    assert_eq!(summary.total, Some((Number::Float(sum), sum / scores.len() as f64)));
    let least = scores.iter().copied().fold(f64::INFINITY, f64::min);
    let greatest = scores.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    assert_eq!(summary.ends, Some((format!("{least:?}"), format!("{greatest:?}"))));
}

/// A string's summary has its counts and its ends, in the order of the strings and not of their escaped text, and no sum
/// even where every one reads as a number
#[test]
fn a_string_columns_summary_has_no_sum() {
    let labels = [Some("b"), None, Some("None"), Some("b"), Some("\"quoted\""), Some("Z")];
    let rows = labels.iter().zip(1..).map(|(label, id)| Reading { label: label.map(str::to_owned), ..reading(id) });
    let summary = summed(&mut showing(rows.collect()), LABEL);
    assert_eq!((summary.rows, summary.values, summary.nulls, summary.distinct), (6, 5, 1, 4));
    // a quote sorts before every letter, and the backslash it is escaped by after the capitals
    assert_eq!(summary.ends, Some(("\"quoted\"".to_owned(), "b".to_owned())));
    assert_eq!(summary.total, None);
    // digits in a string's column are strings still, and sort so
    let rows = ["10", "9"].iter().zip(1..).map(|(label, id)| Reading { label: Some((*label).to_owned()), ..reading(id) });
    let summary = summed(&mut showing(rows.collect()), LABEL);
    assert_eq!((summary.total, summary.ends), (None, Some(("10".to_owned(), "9".to_owned()))));
}

/// A sum is exact past what 64 bits hold, a NaN makes a sum NaN and is neither end, and a value with no order the summary
/// can tell is only counted
#[test]
fn a_summary_is_exact_or_says_less() {
    let rows = vec![
        Reading { score: Some(f64::NAN), count: Some(i64::MAX), ..reading(u64::MAX) },
        Reading { score: Some(2.5), count: Some(i64::MAX - 1), grade: Grade::Poor, ..reading(u64::MAX - 1) },
    ];
    let mut state = showing(rows);
    let ids = summed(&mut state, ID);
    assert_eq!(ids.total.unwrap().0, Number::Whole(i128::from(u64::MAX) * 2 - 1));
    // two ids a float cannot tell apart are still told apart
    assert_eq!(ids.ends, Some(((u64::MAX - 1).to_string(), u64::MAX.to_string())));
    assert_eq!(summed(&mut state, COUNT).total.unwrap().0, Number::Whole(i128::from(i64::MAX) * 2 - 1));
    let scores = summed(&mut state, SCORE);
    assert!(scores.total.unwrap().0.float().is_nan());
    assert_eq!((scores.values, scores.ends), (2, Some(("2.5".to_owned(), "2.5".to_owned()))));
    // an enum's names would sort its least last
    let grades = summed(&mut state, GRADE);
    assert_eq!((grades.values, grades.distinct, grades.total, grades.ends), (2, 2, None, None));
    // and a column of nothing but nulls has nothing to sum
    let labels = summed(&mut state, LABEL);
    assert_eq!((labels.values, labels.nulls, labels.total, labels.ends), (0, 2, None, None));
}

/// The status bar says which rows a summary is of, and whether the scan they came from has more
#[tokio::test]
async fn the_summary_says_what_it_is_of() {
    // a scan that is running has more
    let mut ui = scanned("SCAN Film", 1_000, false).await;
    let said = bar(&mut ui);
    let figures = "sum 500500 · mean 500.5 · least 1 · greatest 1000 · 1,000 values · 0 nulls · 1,000 distinct";
    assert!(said.ends_with(&format!("  runtime, all 1,000 rows loaded, more to read · {figures}")), "{said}");
    // its next page is in the summary once it comes, and its last has nothing after it
    ui.app.tabs.tabs[0].show_scan_page(Ok(page(1_001, 1)), true);
    let said = bar(&mut ui);
    assert!(said.contains("  runtime, all 1,001 rows loaded · sum 501501 "), "{said}");
    // a block is of its own rows, out of all of them
    ui.go(2, films::RUNTIME);
    ["v", "j", "j"].iter().for_each(|key| ui.press(KeyCode::Char(key.chars().next().unwrap())));
    let said = bar(&mut ui);
    assert!(said.contains("  runtime, 3 of 1,001 rows loaded · sum 9 · mean 3.0 "), "{said}");
    // one that met its limit has all it was asked for
    let mut ui = scanned("SCAN Film LIMIT 5", 5, true).await;
    assert!(bar(&mut ui).contains("  runtime, all 5 rows loaded · "));
    // and one that was cancelled or refused does not
    let mut ui = scanned("SCAN Film", 5, false).await;
    assert!(ui.app.tabs.tabs[0].cancel());
    assert!(bar(&mut ui).contains("  runtime, all 5 rows loaded, not all read · "));
    let mut ui = scanned("SCAN Film", 5, false).await;
    ui.app.tabs.tabs[0].scan.take(ScanRead { pages: Vec::new(), refused: Some("Unauthorized".to_owned()) });
    ui.app.tabs.tabs[0].show_scan_page(Err("refused".to_owned()), true);
    assert!(bar(&mut ui).contains("  runtime, all 5 rows loaded, not all read · "));
    // rows a long scan let go are in no figure, and are said
    let kept = SCAN_VIEW_ROWS as u64;
    let mut ui = scanned("SCAN Film", kept + 5, false).await;
    let said = bar(&mut ui);
    assert!(said.contains("  runtime, all 10,000 rows loaded, 5 let go, more to read · "), "{said}");
    assert!(said.contains(" · least 6 · "), "{said}");
}

/// A block over several columns is summed by the one the cursor is in, and a lone cell, a total and a form have no summary
#[tokio::test]
async fn a_block_is_summed_by_the_cursors_column() {
    let mut ui = scanned("SCAN Film", 9, true).await;
    ui.go(1, films::TITLE);
    let said = bar(&mut ui);
    assert!(!said.contains("loaded"), "{said}");
    ui.press(KeyCode::Char('v'));
    ui.press(KeyCode::Char('j'));
    let said = bar(&mut ui);
    let title = "  title, 2 of 9 rows loaded · 2 values · 0 nulls · 2 distinct · least film 1 · greatest film 2";
    assert!(said.ends_with(title), "{said}");
    // across to the score, the title still selected with it
    ui.press(KeyCode::Right);
    ui.press(KeyCode::Right);
    let said = bar(&mut ui);
    assert!(said.contains("  score, 2 of 9 rows loaded · sum 14 · "), "{said}");
    // whole rows go by the cursor's column too
    ui.press(KeyCode::Char('%'));
    let said = bar(&mut ui);
    assert!(said.contains("  score, all 9 rows loaded · sum 63 · "), "{said}");
    // rows drawn over by a form are not spoken of
    ui.press(KeyCode::Esc);
    ui.press(KeyCode::Char('%'));
    ui.app.tabs.tabs[0].copy_row(&shoalctl::settings::Settings::default().access);
    assert!(ui.app.tabs.tabs[0].form.is_some());
    assert!(!bar(&mut ui).contains("loaded"));
    // an aggregate's total is not a column of rows
    let mut ui = scanned("SCAN Film", 9, true).await;
    let count = films::EditDbClient::parse_scan("SCAN COUNT(*) FROM Film").expect("the scan binds");
    ui.app.tabs.tabs[0].open_scan(&count);
    ui.app.tabs.tabs[0].grid = None;
    ui.app.tabs.tabs[0].show_total(vec!["9".to_owned()], 9, true);
    ui.press(KeyCode::Char('C'));
    let said = bar(&mut ui);
    assert!(!said.contains("loaded"), "{said}");
}

/// A selection is folded once however many frames draw it, and again only when a page, a row or a delete changes it
#[tokio::test]
async fn an_unchanged_selection_is_folded_once() {
    let mut ui = scanned("SCAN Film", 100, false).await;
    for _ in 0..20 {
        bar(&mut ui);
    }
    assert_eq!(ui.grid().folded, 1);
    // a page under it
    ui.app.tabs.tabs[0].show_scan_page(Ok(page(101, 1)), false);
    assert!(bar(&mut ui).contains("all 101 rows loaded, more to read · sum 5151 "));
    assert_eq!(ui.grid().folded, 2);
    // a row read again after its write
    let grid = ui.app.tabs.tabs[0].grid.as_mut().unwrap();
    grid.set_row(1, &["runtime".to_owned()], &["2".to_owned()]);
    assert!(bar(&mut ui).contains(" · sum 5152 "));
    assert_eq!(ui.grid().folded, 3);
    // a deleted row is no longer one of those loaded, and one only being deleted still is
    let grid = ui.app.tabs.tabs[0].grid.as_mut().unwrap();
    grid.deletes.sent(&[100]);
    assert!(bar(&mut ui).contains("all 101 rows loaded"));
    ui.app.tabs.tabs[0].grid.as_mut().unwrap().deletes.settle(100, &Ok(()));
    let said = bar(&mut ui);
    assert!(said.contains("all 100 rows loaded, more to read · sum 5052 "), "{said}");
    assert_eq!(ui.grid().folded, 4);
}

/// A narrow terminal leaves out the last figures whole and says so, and always says which rows the rest are of
#[tokio::test]
async fn figures_that_do_not_fit_are_left_out_whole() {
    let mut ui = scanned("SCAN Film", 1_000, false).await;
    let head = " NORMAL  latency: default   runtime, all 1,000 rows loaded, more to read";
    let all = " · sum 500500 · mean 500.5 · least 1 · greatest 1000 · 1,000 values · 0 nulls · 1,000 distinct";
    let whole = format!("{head}{all}");
    // to the column it fits in exactly, and one less
    let width = u16::try_from(whole.chars().count()).unwrap();
    widen(&mut ui, width);
    assert_eq!(bar(&mut ui), whole);
    widen(&mut ui, width - 1);
    assert_eq!(bar(&mut ui), whole.replace(" · 1,000 distinct", " · …"));
    widen(&mut ui, 98);
    assert_eq!(bar(&mut ui), format!("{head} · sum 500500 · …"));
    // with room for no figure, the rows are still said
    widen(&mut ui, 78);
    assert_eq!(bar(&mut ui), format!("{head} · …"));
    // and in the room a transfer's line leaves, which is there after it
    let bar = shoalctl::components::StatusBar::new(shoalctl::settings::Settings::default().access);
    let room = bar.room(100, shoalctl::app::Mode::Normal, None, None, None);
    assert_eq!(bar.room(100, shoalctl::app::Mode::Normal, None, None, Some("1 upload, 40%")), room - 15);
    // as it is in what how the session is set leaves
    assert_eq!(bar.room(100, shoalctl::app::Mode::Normal, None, Some("QUORUM"), None), room - 8);
}
