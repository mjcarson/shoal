//! Tests for the grid a tab draws an answer's rows in: its cursor, its selections, what a frame of it
//! formats, and each kind of answer drawn
//!
//! These drive a tab the way the key handler and a scan's pages do, with statements bound by a schema and
//! answers archived as a node sends them, and draw to an in memory terminal, so none of it needs a server.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Color;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::queries::{ShqlList, ShqlScan};
use shoal::shared::responses::{GetRows, Response, ResponseAction};
use shoal::shared::traits::RkyvSupport;
use shoal::traits::QuerySupport;
use shoal::{ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};
use shoalctl::components::{COLUMN_CAP, End, Grid, Paging, Shape, TabContent, TabState};
use shoalctl::keymap::{Context, Keymap, Resolved};
use shoalctl::theme::Theme;
use std::sync::atomic::Ordering;
use uuid::Uuid;

/// A film, whose fields are of every kind a cell is drawn as
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "GridDb")]
pub struct Film {
    /// The partition key for this film, which an aggregate may sum
    #[shoal(partition, aggregate)]
    pub id: u64,
    /// The title of this film
    #[shoal(filter)]
    pub title: String,
    /// The film's tagline, if it has one
    pub tagline: Option<String>,
    /// The film's score, if it has one
    pub score: Option<f64>,
}

/// A film's title without the id it is keyed by
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Film")]
pub struct FilmTitle {
    /// The title alone
    pub title: String,
}

/// A film filed under a keyword, whose key is two fields
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "GridDb")]
pub struct FilmByKeyword {
    /// The keyword
    #[shoal(partition)]
    pub keyword: String,
    /// The film's title
    #[shoal(sort)]
    pub title: String,
    /// The film's id
    #[shoal(filter)]
    pub film: u64,
}

/// A sensor's reading a day, in day order under its sensor
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "GridDb", spread = 2)]
pub struct Reading {
    /// The sensor
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day
    #[shoal(partition, order = desc)]
    pub day: u32,
    /// The reading
    #[shoal(cover)]
    pub value: f64,
}

/// Names the bucket the films' posters are kept in
pub struct Posters;

/// The database the tabs speak to
#[shoal::db(client)]
pub struct GridDb {
    /// The films
    #[shoal(projections(FilmTitle))]
    pub films: PersistentUnsortedTable<Film, FileSystem>,
    /// The films by keyword
    pub films_by_keyword: PersistentSortedTable<FilmByKeyword, FileSystem>,
    /// The readings
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
    /// The films' posters
    pub posters: Bucket<Posters>,
}

/// Draw the active tab's results pane to a terminal of a size
///
/// # Arguments
///
/// * `state` - The tabs, the active one drawn
/// * `size` - The terminal's width and height
fn draw(state: &mut TabState<GridDbClient>, size: (u16, u16)) -> Buffer {
    let mut terminal = Terminal::new(TestBackend::new(size.0, size.1)).expect("failed to build a terminal");
    let area = Rect::new(0, 0, size.0, size.1);
    let active = state.active;
    terminal
        .draw(|frame| TabContent::new().render(frame, area, state.tabs.get_mut(active), &Theme::default()))
        .expect("failed to draw the results pane");
    terminal.backend().buffer().clone()
}

/// The lines drawn, a border's ends left on and each line's trailing blanks taken off
///
/// # Arguments
///
/// * `buffer` - What was drawn
fn lines(buffer: &Buffer) -> Vec<String> {
    let area = buffer.area;
    (0..area.height)
        .map(|y| {
            // a wide character's second cell is drawn as nothing, so it is left out
            let mut line = String::new();
            let mut x = 0;
            while x < area.width {
                let symbol = buffer[(x, y)].symbol();
                line.push_str(symbol);
                x += (unicode_width::UnicodeWidthStr::width(symbol).max(1)) as u16;
            }
            line.trim_matches(|c| c == '│').trim_end().to_owned()
        })
        .collect()
}

/// Press one key on the active tab's grid, returning whether the grid took it
///
/// # Arguments
///
/// * `state` - The tabs
/// * `key` - The key pressed
fn grid_takes(state: &mut TabState<GridDbClient>, key: KeyEvent) -> bool {
    match Keymap::default().resolve(&[Context::Grid], &mut Vec::new(), key) {
        Resolved::Action(action) => state.act(action),
        _ => false,
    }
}

/// Press keys on the active tab's grid
///
/// # Arguments
///
/// * `state` - The tabs
/// * `keys` - The characters pressed, in order
fn press(state: &mut TabState<GridDbClient>, keys: &str) {
    for key in keys.chars() {
        let taken = grid_takes(state, KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE));
        assert!(taken, "the grid did not take {key:?}");
    }
}

/// Rows of numbered values, as a table's rows hand them out
///
/// # Arguments
///
/// * `from` - The first row's number
/// * `count` - How many rows
/// * `columns` - How many columns each has
fn numbered(from: usize, count: usize, columns: usize) -> Vec<Vec<String>> {
    (from..from + count).map(|row| (0..columns).map(|column| format!("\"r{row}c{column}\"")).collect()).collect()
}

/// Tabs whose active one shows a grid of numbered rows
///
/// # Arguments
///
/// * `rows` - How many rows
/// * `columns` - How many columns each has
fn whole(rows: usize, columns: usize) -> TabState<GridDbClient> {
    let mut state = TabState::default();
    let headers: Vec<String> = (0..columns).map(|column| format!("h{column}")).collect();
    let mut grid = Grid::of_table(&headers, None);
    grid.push(numbered(1, rows, columns));
    state.tabs[0].grid = Some(grid);
    state
}

/// The rows an answer to a get hands out, archived and formatted as a node's answer is
///
/// # Arguments
///
/// * `kind` - The answer
fn answered(kind: &GridDbResponseKinds) -> (Vec<&'static str>, Vec<Vec<String>>) {
    let bytes = RkyvSupport::serialize(kind).expect("an answer archives");
    let archived = <GridDbResponseKinds as RkyvSupport>::access(&bytes).expect("an answer reads back");
    <GridDbClient as QuerySupport>::format_response(archived).expect("an answer to a get has rows")
}

/// An answer to a get of these rows
///
/// # Arguments
///
/// * `rows` - The rows
fn got<T>(rows: Vec<T>) -> Response<T> {
    Response { id: Uuid::nil(), index: 0, data: ResponseAction::Get(Some(GetRows::single(7, rows))), end: true }
}

/// Films with every kind of value
fn films() -> Vec<Film> {
    vec![
        Film { id: 550, title: "Fight \"Club\"".to_owned(), tagline: None, score: Some(8.4) },
        Film { id: 7, title: "None".to_owned(), tagline: Some("None".to_owned()), score: None },
    ]
}

/// Moving the cursor past the last row there is asks a running scan for its next page, once until it comes, and nothing
/// asks once the scan has ended. No frame is drawn, so the end is near only at the last row; `scan_view.rs` holds a screen's
#[test]
fn the_cursor_past_the_last_row_asks_for_the_next_page() {
    let mut state = TabState::<GridDbClient>::default();
    let scan = <GridDbClient as QuerySupport>::parse_scan("SCAN Film").expect("the scan binds");
    state.tabs[0].open_scan(&scan);
    let wanted = state.tabs[0].scan.wanted.clone();
    state.tabs[0].show_scan_page(Ok(numbered(1, 3, 4)), false);
    // down to the last row, which asks for nothing
    press(&mut state, "jj");
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().cursor(), (3, 0));
    assert_eq!(wanted.load(Ordering::SeqCst), 0);
    // past it asks for the second page, and pressing on asks for no more than that
    press(&mut state, "jjjj");
    assert_eq!(wanted.load(Ordering::SeqCst), 1);
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().cursor(), (3, 0));
    // the page comes, the cursor goes on into it, and its end asks for the third
    state.tabs[0].show_scan_page(Ok(numbered(4, 2, 4)), false);
    press(&mut state, "jj");
    assert_eq!(wanted.load(Ordering::SeqCst), 1);
    press(&mut state, "j");
    assert_eq!(wanted.load(Ordering::SeqCst), 2);
    // a scan that has ended is asked for nothing
    state.tabs[0].show_scan_page(Ok(Vec::new()), true);
    press(&mut state, "j");
    assert_eq!(wanted.load(Ordering::SeqCst), 2);
    assert_eq!(state.tabs[0].paging(), Paging::Ended(End::Done));
}

/// A frame formats the rows on its screen and no others, wherever in 10,000 rows it is
#[test]
fn a_frame_formats_only_the_rows_on_screen() {
    let mut state = whole(10_000, 24);
    let size = (120, 34);
    // two lines of border, the header and the last line leave thirty rows
    draw(&mut state, size);
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().formatted, 30);
    // and as many again from the middle of them
    state.scroll(5_000, 0);
    draw(&mut state, size);
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().formatted, 60);
}

/// The header and the row numbers are drawn however far down and right the cursor is, its cell on screen
#[test]
fn the_header_and_row_numbers_stay_in_view() {
    let mut state = whole(200, 24);
    let size = (50, 12);
    draw(&mut state, size);
    // down and right past what the screen shows
    press(&mut state, &"j".repeat(99));
    press(&mut state, &"l".repeat(20));
    let buffer = draw(&mut state, size);
    let drawn = lines(&buffer);
    // the header names the columns on screen, and the cursor's row is numbered and holds its cell
    assert!(drawn[1].starts_with("  # │ h"), "no header: {drawn:#?}");
    assert!(drawn[1].contains("h20"), "the cursor's column has no header: {drawn:#?}");
    let row = drawn.iter().find(|line| line.starts_with("100 │ ")).expect("the cursor's row is not numbered");
    assert!(row.contains("r100c20"), "the cursor's cell is not drawn: {drawn:#?}");
    // the cell under the cursor is the one marked
    let marked: String = (0..size.0)
        .flat_map(|x| (0..size.1).map(move |y| (x, y)))
        .filter(|at| buffer[*at].bg == Color::Cyan)
        .map(|at| buffer[at].symbol().to_owned())
        .collect();
    assert_eq!(marked.trim(), "r100c20");
    // and back to the first cell, the header with it
    press(&mut state, &"k".repeat(150));
    press(&mut state, &"h".repeat(30));
    let drawn = lines(&draw(&mut state, size));
    assert!(drawn[1].starts_with("  # │ h0"), "{drawn:#?}");
    assert!(drawn[2].starts_with("  1 │ r1c0"), "{drawn:#?}");
}

/// Each shape of selection says which rows and which values it holds, selected by helix's keys
#[test]
fn every_shape_of_selection_names_its_cells() {
    let mut state = whole(5, 4);
    draw(&mut state, (80, 20));
    /// The selection's shape, the numbers of its rows, and its values row by row
    fn picked(state: &TabState<GridDbClient>) -> (Shape, Vec<u64>, Vec<String>) {
        let grid = state.tabs[0].grid.as_ref().unwrap();
        let rows: Vec<_> = grid.selected().collect();
        (
            grid.selection().unwrap().shape,
            rows.iter().map(|row| row.number).collect(),
            rows.iter().flat_map(|row| row.values.iter().map(|(name, value)| format!("{name}={value}"))).collect(),
        )
    }
    // the cell under the cursor is what is selected until something else is
    press(&mut state, "jl");
    assert_eq!(picked(&state), (Shape::Cell, vec![2], vec!["h1=\"r2c1\"".to_owned()]));
    // a block grown from it in select mode, by its corners
    press(&mut state, "vjl");
    let block = ["h1=\"r2c1\"", "h2=\"r2c2\"", "h1=\"r3c1\"", "h2=\"r3c2\""].map(str::to_owned).to_vec();
    assert_eq!(picked(&state), (Shape::Block, vec![2, 3], block.clone()));
    // the corner that moves swapped, so moving up and left grows it the other way
    assert!(grid_takes(&mut state, KeyEvent::new(KeyCode::Char(';'), KeyModifiers::ALT)));
    assert_eq!(picked(&state), (Shape::Block, vec![2, 3], block));
    press(&mut state, "k");
    assert_eq!(picked(&state).1, vec![1, 2, 3]);
    // widened to whole rows
    press(&mut state, "X");
    let (shape, rows, values) = picked(&state);
    assert_eq!((shape, rows, values.len()), (Shape::Rows, vec![1, 2, 3], 12));
    // dropped to the cursor, out of select mode, and nothing left to drop
    assert!(state.tabs[0].grid.as_mut().unwrap().clear_selection());
    assert!(!state.tabs[0].grid.as_mut().unwrap().clear_selection());
    assert_eq!(picked(&state).0, Shape::Cell);
    // a row, then the next with it, and a move drops both
    press(&mut state, "xx");
    let (shape, rows, values) = picked(&state);
    assert_eq!((shape, rows, values.len()), (Shape::Rows, vec![1, 2], 8));
    press(&mut state, "k");
    assert_eq!(picked(&state).0, Shape::Cell);
    // a column over every row, then the next with it
    press(&mut state, "C");
    let (shape, rows, values) = picked(&state);
    assert_eq!((shape, rows), (Shape::Columns, vec![1, 2, 3, 4, 5]));
    assert_eq!(values, (1..=5).map(|row| format!("h1=\"r{row}c1\"")).collect::<Vec<_>>());
    press(&mut state, "C");
    assert_eq!(picked(&state).2.len(), 10);
    // dropped, then every row
    press(&mut state, ";%");
    let (shape, rows, values) = picked(&state);
    assert_eq!((shape, rows.len(), values.len()), (Shape::Rows, 5, 20));
}

/// A selected row names its key where the answer holds all of it, and says it has none where it does not
#[test]
fn a_row_knows_its_key() {
    let mut state = TabState::<GridDbClient>::default();
    // a sorted table's key is its partition and its sort key
    let row = FilmByKeyword { keyword: "alien".to_owned(), title: "Dune".to_owned(), film: 9 };
    let (headers, rows) = answered(&GridDbResponseKinds::FilmByKeyword(got(vec![row])));
    state.tabs[0].show_rows("FilmByKeyword", &headers, rows);
    let grid = state.tabs[0].grid.as_ref().unwrap();
    assert_eq!(grid.row_key(1), Some(vec![("keyword", "\"alien\""), ("title", "\"Dune\"")]));
    assert_eq!(grid.selected().next().unwrap().key, grid.row_key(1));
    assert_eq!(grid.row_key(2), None);
    // a projection that leaves its key out has none to give
    let (headers, rows) = answered(&GridDbResponseKinds::FilmTitle(got(vec![FilmTitle { title: "Dune".to_owned() }])));
    state.tabs[0].show_rows("Film", &headers, rows);
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().row_key(1), None);
    // an object's is its path, and an aggregate has none
    let mut listing = Grid::of_listing();
    listing.push(vec![["a/b", "1", "e", "2", "image/png"].map(str::to_owned).to_vec()]);
    assert_eq!(listing.row_key(1), Some(vec![("path", "a/b")]));
    let mut total = Grid::of_aggregate(&["COUNT(*)".to_owned()]);
    total.push(vec![vec!["3".to_owned()]]);
    assert_eq!(total.row_key(1), None);
}

/// A get's rows are drawn as cells: strings without their quotes, numbers to the right, a null as a marker of
/// its own that a string reading the same is told from
#[test]
fn a_get_draws_into_the_grid() {
    let mut state = TabState::<GridDbClient>::default();
    let (headers, rows) = answered(&GridDbResponseKinds::Film(got(films())));
    state.tabs[0].show_rows("Film", &headers, rows);
    let buffer = draw(&mut state, (60, 8));
    let drawn = lines(&buffer);
    assert_eq!(drawn[1], "# │  id │ title        │ tagline │ score");
    assert_eq!(drawn[2], "1 │ 550 │ Fight \"Club\" │ NULL    │   8.4");
    assert_eq!(drawn[3], "2 │   7 │ None         │ None    │ NULL");
    assert_eq!(drawn[4], "2 rows");
    // the null is dimmed, and the string that reads as one is not
    let column = 1 + drawn[2].chars().position(|c| c == 'N').unwrap() as u16;
    assert_eq!(buffer[(column, 2)].fg, Color::DarkGray);
    assert_eq!(buffer[(column, 3)].fg, Color::White);
}

/// A scan's pages are drawn one under another, the line under them saying whether more will come, and a refusal
/// leaves them where they are
#[test]
fn a_scan_draws_into_the_grid() {
    let mut state = TabState::<GridDbClient>::default();
    let scan: ShqlScan = <GridDbClient as QuerySupport>::parse_scan("SCAN Film").expect("the scan binds");
    state.tabs[0].open_scan(&scan);
    // nothing has come yet, and the pane says what it waits for
    assert!(lines(&draw(&mut state, (80, 8)))[1].starts_with("scanning Film..."));
    let (_, rows) = answered(&GridDbResponseKinds::Film(got(films())));
    state.tabs[0].show_scan_page(Ok(rows.clone()), false);
    let drawn = lines(&draw(&mut state, (80, 10)));
    assert_eq!(drawn[1], "# │  id │ title        │ tagline │ score");
    assert_eq!(drawn[3], "2 │   7 │ None         │ None    │ NULL");
    assert_eq!(drawn[4], "2 rows so far, more as you move down");
    // a second page under the first, and the scan's end
    state.tabs[0].show_scan_page(Ok(rows), true);
    let drawn = lines(&draw(&mut state, (80, 10)));
    assert!(drawn[4].starts_with("3 │ 550 │ Fight"), "{drawn:#?}");
    assert_eq!(drawn[6], "4 rows, everything was read");
    // the next scan leaves these rows up until it answers, and says that it has not
    state.tabs[0].open_scan(&scan);
    let drawn = lines(&draw(&mut state, (80, 10)));
    assert!(drawn[0].contains("Results (scanning Film... "), "{drawn:#?}");
    assert!(drawn[4].starts_with("3 │ 550 │ Fight"), "{drawn:#?}");
    // refused before a row, it leaves them marked as an earlier answer's
    state.tabs[0].show_scan_page(Err("refused".to_owned()), true);
    let drawn = lines(&draw(&mut state, (80, 10)));
    assert!(drawn[0].contains("Results (stale)"), "{drawn:#?}");
    assert!(drawn[4].starts_with("3 │ 550 │ Fight"), "{drawn:#?}");
}

/// A scan of a projection is drawn under the projection's own columns, and its rows are its table's
/// ([F181](../../docs/src/features/shql-scan-projection.md))
#[test]
fn a_scan_of_a_projection_draws_its_columns_alone() {
    let mut state = TabState::<GridDbClient>::default();
    let scan: ShqlScan = <GridDbClient as QuerySupport>::parse_scan("SCAN FilmTitle FROM Film").expect("the scan binds");
    state.tabs[0].open_scan(&scan);
    let names = scan.headers.clone();
    state.tabs[0].show_scan_page(Ok(vec![names.iter().map(|_| "7".to_owned()).collect()]), true);
    let grid = state.tabs[0].grid.as_ref().expect("a scan has a grid");
    assert_eq!(grid.columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(), names);
    assert_eq!(grid.table.as_deref(), Some("Film"));
    // fewer than the table has, which is what a projection is for
    let table = <GridDbClient as QuerySupport>::table_columns("Film").expect("the schema has films");
    assert!(names.len() < table.len());
}

/// An aggregate's total is one row under its statement's headings, `NULL` where it folded nothing
#[test]
fn an_aggregate_draws_into_the_grid() {
    let mut state = TabState::<GridDbClient>::default();
    let scan = <GridDbClient as QuerySupport>::parse_scan("SCAN COUNT(*), MAX(id) FROM Film").expect("the scan binds");
    let headings = scan.aggregate.as_ref().expect("the scan is an aggregate").headings.clone();
    state.tabs[0].open_scan(&scan);
    state.tabs[0].show_total(vec!["0".to_owned(), "NULL".to_owned()], 0, true);
    let buffer = draw(&mut state, (60, 6));
    let drawn = lines(&buffer);
    assert_eq!(drawn[1], format!("# │ {} │ {}", headings[0], headings[1]));
    assert_eq!(drawn[2], format!("1 │ {:>width$} │ NULL", "0", width = headings[0].len()));
    assert_eq!(drawn[3], "final total");
    let column = 1 + drawn[2].chars().position(|c| c == 'N').unwrap() as u16;
    assert_eq!(buffer[(column, 2)].fg, Color::DarkGray);
}

/// A total by group is a group a row, its value drawn as its field is: a text that reads `NULL` as the text it is, and
/// the rows of no value as a null; and an estimate says it is one
#[test]
fn a_total_by_group_draws_into_the_grid() {
    let mut state = TabState::<GridDbClient>::default();
    let statement = "SCAN COUNT(*), APPROX_COUNT_DISTINCT(id) FROM Film GROUP BY title";
    let scan = <GridDbClient as QuerySupport>::parse_scan(statement).expect("the scan binds");
    state.tabs[0].open_scan(&scan);
    let row = |cells: [&str; 3]| cells.map(str::to_owned).to_vec();
    let rows = vec![row(["\"NULL\"", "12", "~9"]), row(["None", "3", "~3"])];
    state.tabs[0].show_folded(rows, Some(5), 20, false);
    // the cursor is moved off the group's value, whose colour is then its own
    press(&mut state, "l");
    let buffer = draw(&mut state, (70, 7));
    let drawn = lines(&buffer);
    assert_eq!(drawn[1], "# │ title │ COUNT(*) │ APPROX_COUNT_DISTINCT(id)");
    assert_eq!(drawn[2], format!("1 │ NULL  │       12 │ {:>25}", "~9"));
    assert_eq!(drawn[3], format!("2 │ NULL  │        3 │ {:>25}", "~3"));
    assert_eq!(drawn[4], "running total, the largest 2 of 5 groups");
    assert_eq!((buffer[(5, 2)].fg, buffer[(5, 3)].fg), (Color::White, Color::DarkGray));
}

/// A total by two fields draws a column for each, both written as their fields are
#[test]
fn a_total_by_two_fields_draws_each_in_its_column() {
    let mut state = TabState::<GridDbClient>::default();
    let scan = <GridDbClient as QuerySupport>::parse_scan("SCAN COUNT(*) FROM Film GROUP BY title, id").expect("the scan binds");
    state.tabs[0].open_scan(&scan);
    let row = |cells: [&str; 3]| cells.map(str::to_owned).to_vec();
    state.tabs[0].show_folded(vec![row(["\"NULL\"", "7", "12"]), row(["None", "7", "3"])], Some(2), 15, true);
    press(&mut state, "l");
    let buffer = draw(&mut state, (70, 7));
    let drawn = lines(&buffer);
    assert_eq!(drawn[1], "# │ title │ id │ COUNT(*)");
    assert_eq!(drawn[2], "1 │ NULL  │  7 │       12");
    assert_eq!(drawn[3], "2 │ NULL  │  7 │        3");
    // the text is drawn as text, and no value as a null
    assert_eq!((buffer[(5, 2)].fg, buffer[(5, 3)].fg), (Color::White, Color::DarkGray));
}

/// A limited listing's objects are drawn a row each, a path that reads as a null or a number drawn as the path it is
#[test]
fn a_listing_draws_into_the_grid() {
    let mut state = TabState::<GridDbClient>::default();
    let list = ShqlList::parse::<GridDbClient>("LIST Posters LIMIT 2").expect("the listing binds");
    state.tabs[0].open_list(&list);
    let object = |path: &str, size: &str| [path, size, "e1", "17", "image/png"].map(str::to_owned).to_vec();
    state.tabs[0].show_scan_page(Ok(vec![object("NULL", "5"), object("12", "2048")]), true);
    let buffer = draw(&mut state, (70, 7));
    let drawn = lines(&buffer);
    assert_eq!(drawn[1], "# │ path │ size │ etag │ modified_ms │ content_type");
    assert_eq!(drawn[2], "1 │ NULL │    5 │ e1   │          17 │ image/png");
    assert_eq!(drawn[3], "2 │ 12   │ 2048 │ e1   │          17 │ image/png");
    // the cursor is moved off the path, whose text is then its own colour and not a null's
    press(&mut state, "l");
    assert_eq!(draw(&mut state, (70, 7))[(5, 2)].fg, Color::White);
}

/// An ordered scan's entries are drawn under its placement, order and covered fields, keyed as their table is
#[test]
fn an_ordered_scan_draws_into_the_grid() {
    let mut state = TabState::<GridDbClient>::default();
    let ordered = <GridDbClient as QuerySupport>::parse_ordered("SCAN Reading UNDER sensor = 1").expect("the scan binds");
    state.tabs[0].open_ordered(&ordered);
    let entry = |day: u32, value: f64| vec![format!("{:?}", 1u64), format!("{day:?}"), format!("{value:?}")];
    state.tabs[0].show_scan_page(Ok(vec![entry(20, -1.5), entry(9, 12.0)]), true);
    let drawn = lines(&draw(&mut state, (50, 7)));
    assert_eq!(drawn[1], "# │ sensor │ day │ value");
    assert_eq!(drawn[2], "1 │      1 │  20 │  -1.5");
    assert_eq!(drawn[3], "2 │      1 │   9 │  12.0");
    let grid = state.tabs[0].grid.as_ref().unwrap();
    assert_eq!(grid.row_key(2), Some(vec![("sensor", "1"), ("day", "9")]));
}

/// A value wider than a column may be is cut with an ellipsis, wide characters take the columns they are drawn
/// in, and a control character is drawn as its picture rather than sent to the terminal
#[test]
fn a_wide_value_is_cut_to_its_column() {
    let mut state = TabState::<GridDbClient>::default();
    let mut grid = Grid::of_table(&["long", "next"], None);
    // the cap in text exactly, one past it, wide characters past it, and an escaped line's end
    let exact = "x".repeat(COLUMN_CAP);
    let rows = [exact.clone(), "y".repeat(COLUMN_CAP + 1), "映".repeat(COLUMN_CAP), "a\nb".to_owned()];
    grid.push(rows.iter().map(|text| vec![format!("{text:?}"), "\"end\"".to_owned()]).collect());
    assert_eq!(grid.columns[0].width, COLUMN_CAP);
    state.tabs[0].grid = Some(grid);
    let drawn = lines(&draw(&mut state, (70, 9)));
    assert_eq!(drawn[2], format!("1 │ {exact} │ end"));
    assert_eq!(drawn[3], format!("2 │ {}… │ end", "y".repeat(COLUMN_CAP - 1)));
    // nineteen of two columns and the ellipsis leave one blank
    assert_eq!(drawn[4], format!("3 │ {}…  │ end", "映".repeat(COLUMN_CAP / 2 - 1)));
    assert_eq!(drawn[5], format!("4 │ {:<width$} │ end", "a␊b", width = COLUMN_CAP));
    // the whole of each value is still what is held
    assert_eq!(state.tabs[0].grid.as_ref().unwrap().rows[1][0].len(), COLUMN_CAP + 3);
}
