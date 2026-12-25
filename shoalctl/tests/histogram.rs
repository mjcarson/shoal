//! Tests for a column's histogram: which bar each value is counted in, which rows it is of, and what the pane beside the
//! rows draws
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
use shoalctl::components::{Histogram, RowsAs, TabState};
use shoalctl::keymap::Action;
use uuid::Uuid;

/// A sample, with a column of each kind a histogram tells apart
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "HistogramDb")]
pub struct Sample {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// A whole number that may be missing
    pub count: Option<i64>,
    /// A float that may be missing
    pub score: Option<f64>,
    /// A string that may be missing
    pub label: Option<String>,
    /// A value that is neither
    pub kept: bool,
}

/// The schema of the samples
#[shoal::db(client)]
pub struct HistogramDb {
    /// The only table in this schema
    pub samples: PersistentUnsortedTable<Sample, FileSystem>,
}

/// The samples' columns, by their place
const ID: usize = 0;
/// The whole number's
const COUNT: usize = 1;
/// The float's
const SCORE: usize = 2;
/// The string's
const LABEL: usize = 3;
/// The boolean's
const KEPT: usize = 4;

/// A sample of nothing but its id
///
/// # Arguments
///
/// * `id` - Its id
fn sample(id: u64) -> Sample {
    Sample { id, count: None, score: None, label: None, kept: false }
}

/// Samples with these scores
///
/// # Arguments
///
/// * `scores` - The scores
fn scored(scores: &[f64]) -> Vec<Sample> {
    scores.iter().zip(1..).map(|(score, id)| Sample { score: Some(*score), ..sample(id) }).collect()
}

/// Tabs whose active one shows these samples, as an answer to a get
///
/// # Arguments
///
/// * `rows` - The samples
fn showing(rows: Vec<Sample>) -> TabState<HistogramDbClient> {
    let data = ResponseAction::Get(Some(GetRows::single(7, rows)));
    let answer = HistogramDbResponseKinds::Sample(Response { id: Uuid::nil(), index: 0, data, end: true });
    let bytes = RkyvSupport::serialize(&answer).expect("an answer archives");
    let archived = <HistogramDbResponseKinds as RkyvSupport>::access(&bytes).expect("an answer reads back");
    let (headers, rows) = HistogramDbClient::format_response(archived).expect("a get has rows");
    let mut state = TabState::default();
    state.tabs[0].show_rows("Sample", &headers, rows);
    state
}

/// The histogram of one column of the active tab's rows, only a cell of it under the cursor
///
/// # Arguments
///
/// * `state` - The tabs
/// * `column` - The column's place
fn charted(state: &mut TabState<HistogramDbClient>, column: usize) -> Histogram {
    let grid = state.tabs[0].grid.as_mut().expect("the tab shows rows");
    // to the first column, then to the one meant
    grid.move_cursor(0, -10);
    grid.move_cursor(0, isize::try_from(column).unwrap());
    grid.histogram().expect("the column has values to draw").clone()
}

/// Each bar's label and count
///
/// # Arguments
///
/// * `histogram` - The histogram
fn bars(histogram: &Histogram) -> Vec<(&str, u64)> {
    histogram.bars.iter().map(|bar| (bar.label.as_str(), bar.count)).collect()
}

/// Films as a scan's page hands them out, each running as many minutes as its number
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

/// A UI whose tab shows the first page of a scan of the films, the cursor in the runtime's column and nothing selected
///
/// # Arguments
///
/// * `rows` - The rows of the page
/// * `done` - Whether that is the scan's last
async fn scanned(rows: u64, done: bool) -> films::Session {
    let mut ui = films::Session::over(&[films::film(1, "Dune")], Vec::new(), false).await;
    let scan = films::EditDbClient::parse_scan("SCAN Film").expect("the scan binds");
    ui.app.tabs.tabs[0].open_scan(&scan);
    ui.app.tabs.tabs[0].show_scan_page(Ok(page(1, rows)), done);
    (0..films::RUNTIME).for_each(|_| ui.press(KeyCode::Right));
    ui
}

/// A UI whose tab waits for a statement's total
///
/// # Arguments
///
/// * `query` - The statement
async fn totalled(query: &str) -> films::Session {
    let mut ui = films::Session::over(&[films::film(1, "Dune")], Vec::new(), false).await;
    let scan = films::EditDbClient::parse_scan(query).expect("the statement binds");
    ui.app.tabs.tabs[0].open_scan(&scan);
    ui
}

/// Rows of text as a total hands them out
///
/// # Arguments
///
/// * `rows` - The rows
fn cells(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter().map(|row| row.iter().map(ToString::to_string).collect()).collect()
}

/// A number's buckets count every one of 10,000 rows once, each in the bucket whose drawn edges hold it
#[test]
fn a_numeric_column_is_bucketed_with_every_row_once() {
    // repeats, negatives and nulls, in no order
    let rows: Vec<Sample> = (0..10_000u64)
        .map(|id| {
            let mixed = i64::try_from(id * 7_919 % 1_013).unwrap() - 500;
            let count = (id % 11 != 0).then_some(mixed);
            let score = (id % 7 != 0).then_some(mixed as f64 / 1_000.0);
            Sample { count, score, ..sample(id) }
        })
        .collect();
    let mut state = showing(rows.clone());
    // the whole numbers, whose edges are both in their bucket
    let histogram = charted(&mut state, COUNT);
    let counts: Vec<i64> = rows.iter().filter_map(|row| row.count).collect();
    assert_eq!((histogram.column.as_str(), histogram.rows), ("count", 10_000));
    assert_eq!(histogram.nulls, 10_000 - counts.len() as u64);
    // 1,013 values by hundreds, since fifties would be 21 buckets
    assert_eq!(histogram.bars.len(), 11);
    assert_eq!(histogram.bars[0].label, "-500 – -401");
    for bar in &histogram.bars {
        let (from, to) = bar.label.split_once(" – ").expect("a bucket has two edges");
        let (from, to): (i64, i64) = (from.parse().unwrap(), to.parse().unwrap());
        let held = counts.iter().filter(|count| (from..=to).contains(count)).count() as u64;
        assert_eq!(bar.count, held, "{}", bar.label);
    }
    let counted: u64 = histogram.bars.iter().map(|bar| bar.count).sum();
    assert_eq!(counted + histogram.nulls, 10_000);
    assert_eq!(histogram.rest, None);
    // and the floats, whose upper edge is in the next
    let histogram = charted(&mut state, SCORE);
    let scores: Vec<f64> = rows.iter().filter_map(|row| row.score).collect();
    assert_eq!(histogram.bars[0].label, "-0.5 to <-0.4");
    for bar in &histogram.bars {
        let (from, to) = bar.label.split_once(" to <").expect("a bucket has two edges");
        let (from, to): (f64, f64) = (from.parse().unwrap(), to.parse().unwrap());
        let held = scores.iter().filter(|score| (from..to).contains(score)).count() as u64;
        assert_eq!(bar.count, held, "{}", bar.label);
    }
    let counted: u64 = histogram.bars.iter().map(|bar| bar.count).sum();
    assert_eq!((counted + histogram.nulls, histogram.nulls), (10_000, 10_000 - scores.len() as u64));
}

/// A value on an edge is in the bucket that starts with it, and the widest and the narrowest of columns have buckets
#[test]
fn a_value_on_an_edge_is_in_the_bucket_it_starts() {
    // dividing 0.29 or 0.57 by a hundredth comes to just under a whole number
    for value in [0.29, 0.57, 0.3, 0.7] {
        let histogram = charted(&mut showing(scored(&[value, value + 0.1])), SCORE);
        assert_eq!(histogram.bars[0].count, 1);
        assert!(histogram.bars[0].label.starts_with(&format!("{value:?} to <")), "{value}: {}", histogram.bars[0].label);
    }
    // whole numbers a bucket each while they fit, the empty ones between drawn too
    let rows = [3, 1, 3].iter().zip(1..).map(|(count, id)| Sample { count: Some(*count), ..sample(id) });
    assert_eq!(bars(&charted(&mut showing(rows.collect()), COUNT)), [("1", 1), ("2", 0), ("3", 2)]);
    // the whole of 64 bits, signed and not
    let rows = vec![
        Sample { count: Some(i64::MIN), ..sample(0) },
        Sample { count: Some(i64::MAX), ..sample(u64::MAX) },
        Sample { count: Some(0), ..sample(1) },
    ];
    let mut state = showing(rows);
    for column in [ID, COUNT] {
        let histogram = charted(&mut state, column);
        assert!((2..=20).contains(&histogram.bars.len()), "{}", histogram.bars.len());
        assert_eq!(histogram.bars.iter().map(|bar| bar.count).sum::<u64>(), 3);
        assert!(histogram.bars[0].count > 0 && histogram.bars.last().unwrap().count > 0);
    }
    // the ends of what a float holds, and two next to each other a long way from zero
    for ends in [[f64::MIN, f64::MAX], [0.0, 5e-324], [1e18, 1e18 + 128.0]] {
        let histogram = charted(&mut showing(scored(&ends)), SCORE);
        assert!((1..=20).contains(&histogram.bars.len()), "{ends:?}: {}", histogram.bars.len());
        assert_eq!(histogram.bars.iter().map(|bar| bar.count).sum::<u64>(), 2, "{ends:?}");
    }
    // one value is a bar of its own, labelled by it
    assert_eq!(bars(&charted(&mut showing(scored(&[2.5, 2.5])), SCORE)), [("2.5", 2)]);
    // and what is no finite number is beside the buckets, never in one
    let odd = scored(&[f64::NAN, 1.5, f64::INFINITY, f64::NEG_INFINITY, f64::INFINITY]);
    assert_eq!(bars(&charted(&mut showing(odd), SCORE)), [("-inf", 1), ("1.5", 1), ("inf", 2), ("NaN", 1)]);
    // a column of nothing but nulls has no bar
    let histogram = charted(&mut showing(scored(&[1.0])), COUNT);
    assert_eq!((histogram.bars.len(), histogram.nulls, histogram.rows), (0, 1, 1));
}

/// A string's twenty most common values are drawn, the most common first and ties by their text, and the rest are
/// counted together
#[test]
fn a_string_column_draws_its_twenty_most_common() {
    // 30 values, the first of them once, the next twice and so on, but for two of 30 rows each
    let mut rows = Vec::new();
    for value in 1..=30u64 {
        for _ in 0..value.max(if value == 29 { 30 } else { 0 }) {
            rows.push(Sample { label: Some(format!("value {value:02}")), ..sample(rows.len() as u64) });
        }
    }
    rows.extend((0..4).map(|id| sample(1_000 + id)));
    let total = rows.len() as u64;
    let mut state = showing(rows);
    let histogram = charted(&mut state, LABEL);
    assert_eq!(histogram.bars.len(), 20);
    assert_eq!(bars(&histogram)[..3], [("value 29", 30), ("value 30", 30), ("value 28", 28)]);
    assert_eq!(bars(&histogram)[19], ("value 11", 11));
    // the ten left out are of 1 to 10 rows
    let rest = histogram.rest.as_ref().expect("ten values are left out");
    assert_eq!((rest.values, rest.rows), (10, 55));
    assert_eq!((histogram.nulls, histogram.rows), (4, total));
    let drawn: u64 = histogram.bars.iter().map(|bar| bar.count).sum();
    assert_eq!(drawn + rest.rows + histogram.nulls, total);
    // a boolean's values are counted so too, with none left out
    let histogram = charted(&mut state, KEPT);
    assert_eq!((bars(&histogram), &histogram.rest), (vec![("false", total)], &None));
    // digits in a string's column are strings still, and an empty one can be seen
    let labels = ["10", "9", "9", ""];
    let rows = labels.iter().zip(1..).map(|(label, id)| Sample { label: Some((*label).to_owned()), ..sample(id) });
    assert_eq!(bars(&charted(&mut showing(rows.collect()), LABEL)), [("9", 2), ("\"\"", 1), ("10", 1)]);
}

/// A lone cell's histogram is of its whole column, a selection's of its own rows, and a deleted row is in neither
#[tokio::test]
async fn a_selection_is_all_it_counts() {
    let mut ui = scanned(9, true).await;
    let of = |ui: &mut films::Session| {
        let histogram = ui.app.tabs.tabs[0].grid.as_mut().unwrap().histogram().unwrap();
        (histogram.column.clone(), histogram.rows)
    };
    assert_eq!(of(&mut ui), ("runtime".to_owned(), 9));
    // a block of the second row and the two under it, by the cursor's column
    ui.go(2, films::SCORE);
    ["v", "j", "j", "l"].iter().for_each(|key| ui.press(KeyCode::Char(key.chars().next().unwrap())));
    assert_eq!(of(&mut ui), ("tagline".to_owned(), 3));
    ui.press(KeyCode::Esc);
    assert_eq!(of(&mut ui), ("tagline".to_owned(), 9));
    // a row that is gone is no longer one of the table's
    let grid = ui.app.tabs.tabs[0].grid.as_mut().unwrap();
    grid.deletes.sent(&[4]);
    grid.deletes.settle(4, &Ok(()));
    assert_eq!(of(&mut ui), ("tagline".to_owned(), 8));
}

/// A column is counted once however many frames draw it, and again only when its rows or the column change
#[tokio::test]
async fn an_unchanged_column_is_charted_once() {
    let mut ui = scanned(100, false).await;
    ui.drawn();
    // nothing is counted for a pane that is not shown
    assert_eq!(ui.grid().charted, 0);
    ui.press(KeyCode::Char('H'));
    for _ in 0..20 {
        ui.drawn();
    }
    assert_eq!(ui.grid().charted, 1);
    // a move down the same column changes nothing
    ui.press(KeyCode::Down);
    ui.drawn();
    assert_eq!(ui.grid().charted, 1);
    // a page under it, then another column
    ui.app.tabs.tabs[0].show_scan_page(Ok(page(101, 1)), false);
    assert!(ui.drawn().contains("all 101 rows loaded, more to read"));
    assert_eq!(ui.grid().charted, 2);
    ui.press(KeyCode::Left);
    assert!(ui.drawn().contains("tagline, all 101 rows loaded"));
    assert_eq!(ui.grid().charted, 3);
}

/// A total by group is drawn by each group's count, those not held yet counted beside them, and one that counts no rows or
/// has no groups says why it cannot be
#[tokio::test]
async fn a_total_by_group_is_drawn_by_its_counts() {
    // the count is not the first aggregate, and a title that reads NULL is no null
    let mut ui = totalled("SCAN COUNT(score), COUNT(*) FROM Film GROUP BY title").await;
    ui.app.tabs.tabs[0].toggle_rows_as(RowsAs::Histogram);
    let held = cells(&[&["\"Dune\"", "1", "59", "60"], &["None", "1", "24", "25"], &["\"NULL\"", "1", "4", "5"]]);
    ui.app.tabs.tabs[0].show_folded(held.clone(), Some(12), 100, false);
    let histogram = ui.app.tabs.tabs[0].grid.as_mut().unwrap().histogram().unwrap().clone();
    assert_eq!((bars(&histogram), histogram.nulls, histogram.rows), (vec![("Dune", 60), ("NULL", 5)], 25, 90));
    let drawn = ui.drawn();
    assert!(drawn.contains("title, 90 rows, running total, the largest 3 of 12 groups"), "{drawn}");
    // the groups not held are ten rows of the hundred, and every share is of the hundred
    let line = drawn.lines().find(|line| line.contains("not drawn yet")).expect("the rows not held are said");
    assert!(line.contains("9 groups not drawn yet") && line.contains(" 10 ") && line.contains("10.0%"), "{line}");
    assert!(drawn.lines().any(|line| line.contains("60.0%") && line.contains("Dune █")), "{drawn}");
    // whichever column the cursor is in
    ui.press(KeyCode::Right);
    assert_eq!(ui.app.tabs.tabs[0].grid.as_mut().unwrap().histogram().unwrap().column, "title");
    // and once it is final nothing is left out
    ui.app.tabs.tabs[0].show_folded(held, Some(3), 90, true);
    let drawn = ui.drawn();
    assert!(drawn.contains("title, 90 rows, final total, 3 groups") && !drawn.contains("not drawn yet"), "{drawn}");
    // groups of a number are put in buckets by it
    let mut ui = totalled("SCAN COUNT(*) FROM Film GROUP BY runtime").await;
    ui.app.tabs.tabs[0].show_folded(cells(&[&["95", "8"], &["12", "3"], &["91", "1"]]), Some(3), 12, true);
    let histogram = ui.app.tabs.tabs[0].grid.as_mut().unwrap().histogram().unwrap().clone();
    assert_eq!((histogram.bars[0].label.as_str(), histogram.bars[0].count), ("10 – 14", 3));
    assert_eq!(histogram.bars.last().map(|bar| (bar.label.as_str(), bar.count)), Some(("95 – 99", 8)));
    // one by several fields is of the field the cursor is in, summed over the others, and of the first on a figure
    let mut ui = totalled("SCAN COUNT(*) FROM Film GROUP BY title, runtime").await;
    let pairs = cells(&[&["\"Dune\"", "95", "8"], &["\"Dune\"", "12", "3"], &["None", "12", "2"], &["\"Alien\"", "12", "1"]]);
    ui.app.tabs.tabs[0].show_folded(pairs, Some(4), 14, true);
    let histogram = ui.app.tabs.tabs[0].grid.as_mut().unwrap().histogram().unwrap().clone();
    assert_eq!((histogram.column.as_str(), histogram.nulls, histogram.rows), ("title", 2, 14));
    assert_eq!(bars(&histogram), [("Dune", 11), ("Alien", 1)]);
    ui.press(KeyCode::Right);
    let histogram = ui.app.tabs.tabs[0].grid.as_mut().unwrap().histogram().unwrap().clone();
    assert_eq!((histogram.column.as_str(), histogram.rows), ("runtime", 14));
    assert_eq!((histogram.bars[0].label.as_str(), histogram.bars[0].count), ("10 – 14", 6));
    ui.press(KeyCode::Right);
    assert_eq!(ui.app.tabs.tabs[0].grid.as_mut().unwrap().histogram().unwrap().column, "title");
    // with no count of rows there is nothing to draw a group by
    let mut ui = totalled("SCAN COUNT(score) FROM Film GROUP BY title").await;
    ui.app.tabs.tabs[0].toggle_rows_as(RowsAs::Histogram);
    ui.app.tabs.tabs[0].show_folded(cells(&[&["\"Dune\"", "1", "59"]]), Some(1), 60, true);
    assert!(ui.drawn().contains("COUNT(*)"), "{}", ui.drawn());
    assert!(ui.app.tabs.tabs[0].grid.as_mut().unwrap().histogram().is_err());
    // and one total has no values
    let mut ui = totalled("SCAN COUNT(*) FROM Film").await;
    ui.app.tabs.tabs[0].toggle_rows_as(RowsAs::Histogram);
    ui.app.tabs.tabs[0].show_total(vec!["9".to_owned()], 9, true);
    assert!(ui.drawn().contains("GROUP BY"), "{}", ui.drawn());
}

/// The pane is drawn beside the rows, or under them where there is no room, scrolled where it is short, and put away by its
/// key or by `Esc`
#[tokio::test]
async fn the_pane_is_drawn_beside_the_rows() {
    let mut ui = scanned(200, false).await;
    ui.press(KeyCode::Char('H'));
    assert_eq!(ui.grid().rows_as, RowsAs::Histogram);
    let drawn = ui.drawn();
    assert!(drawn.contains("Histogram of runtime"), "{drawn}");
    assert!(drawn.contains("runtime, all 200 rows loaded, more to read"), "{drawn}");
    // 1 to 200 by tens is 21 buckets, so it is by twenties, the first and the last short of one and a bar to each
    let line = |drawn: &str, label: &str| {
        let found = drawn.lines().find(|line| line.contains(label));
        found.unwrap_or_else(|| panic!("no line has '{label}': {drawn}")).to_owned()
    };
    let (first, full) = (line(&drawn, "0 – 19 "), line(&drawn, "20 – 39 "));
    assert!(first.contains(" 19 ") && first.contains("9.5%"), "{first}");
    assert!(full.contains(" 20 ") && full.contains("10.0%"), "{full}");
    let blocks = |line: &str| line.chars().filter(|c| *c == '█').count();
    assert!(blocks(&full) > blocks(&first) && blocks(&first) > 0, "{first}\n{full}");
    // one row of two hundred is still a mark
    assert!(line(&drawn, "200 – 219 ").contains(['▏', '▎', '▍', '▌', '▋', '▊', '▉', '█']), "{drawn}");
    // a column of nothing but nulls is a line that says so
    ui.press(KeyCode::Left);
    let drawn = ui.drawn();
    assert!(drawn.contains("Histogram of tagline") && drawn.contains("100.0%"), "{drawn}");
    ui.press(KeyCode::Right);
    // on a narrow and short terminal it is under the rows, and is scrolled to its last bar and no further
    ui.terminal = Terminal::new(TestBackend::new(60, 30)).expect("a terminal in memory");
    let drawn = ui.drawn();
    assert!(drawn.contains("0 – 19 ") && !drawn.contains("200 – 219 "), "{drawn}");
    (0..20).for_each(|_| {
        ui.press(KeyCode::Char('J'));
        ui.drawn();
    });
    let drawn = ui.drawn();
    assert!(drawn.contains("200 – 219 ") && !drawn.contains("│0 – 19 "), "{drawn}");
    // up again, from where it was drawn
    ui.press(KeyCode::Char('K'));
    assert!(!ui.drawn().contains("200 – 219 "));
    // its key puts it away, and so does dropping a selection there is not
    ui.press(KeyCode::Char('H'));
    assert_eq!(ui.grid().rows_as, RowsAs::Grid);
    ui.press(KeyCode::Char('H'));
    ui.press(KeyCode::Esc);
    assert_eq!(ui.grid().rows_as, RowsAs::Grid);
    // the action is the tabs' own, whatever key it is on
    assert!(ui.app.tabs.act(Action::ToggleHistogram));
    assert_eq!(ui.grid().rows_as, RowsAs::Histogram);
}
