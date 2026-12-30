//! Tests for the mouse over an answer's rows: a click on a cell, a header or a column's edge, the menu a right click opens, and
//! the order a header's click puts the rows in
//!
//! These send a whole [`App`] a terminal's mouse and draw it to an in memory terminal, over the stub node of `films/mod.rs`. Where
//! to click is read off the screen, and what a click came to is read out of the grid, so the two are held to each other.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::shared::queries::parser::ParsedWrite;
use shoalctl::app::App;
use shoalctl::components::{COLUMN_CAP, Grid, Paging, RowsAs, SCAN_VIEW_ROWS, Shape};
use shoalctl::guard::Access;
use shoalctl::keymap::{Action, Context, Keymap, KeysConfig, Preset};
use shoalctl::settings::Settings;
use std::time::{Duration, Instant};

mod films;

use films::{EditDbClient, Film, ID, OVERVIEW, PATIENCE, RUNTIME, SCORE, Session, TAGLINE, TITLE, film};

/// The left button pressed
const LEFT: MouseEventKind = MouseEventKind::Down(MouseButton::Left);

/// The right button pressed
const RIGHT: MouseEventKind = MouseEventKind::Down(MouseButton::Right);

/// A place on the screen
type At = (u16, u16);

/// Do something with the mouse, then draw as the event loop would
///
/// # Arguments
///
/// * `ui` - The UI
/// * `kind` - What is done
/// * `at` - Where
fn mouse(ui: &mut Session, kind: MouseEventKind, at: At) {
    ui.app.handle_event(Event::Mouse(MouseEvent { kind, column: at.0, row: at.1, modifiers: KeyModifiers::NONE }));
    ui.drawn();
}

/// Press and let go of a button
///
/// # Arguments
///
/// * `ui` - The UI
/// * `kind` - The press
/// * `at` - Where
fn click(ui: &mut Session, kind: MouseEventKind, at: At) {
    mouse(ui, kind, at);
    let MouseEventKind::Down(button) = kind else { panic!("{kind:?} is no press") };
    mouse(ui, MouseEventKind::Up(button), at);
}

/// Where some text is on the screen, the first of it from the top
///
/// # Arguments
///
/// * `ui` - The UI
/// * `text` - The text
fn place(ui: &mut Session, text: &str) -> At {
    let screen = ui.drawn();
    let found = screen.lines().enumerate().find_map(|(y, line)| {
        // counted in characters, each of which these tests draw in one column
        line.find(text).map(|at| (line[..at].chars().count(), y))
    });
    let (x, y) = found.unwrap_or_else(|| panic!("{text:?} is not on the screen:\n{screen}"));
    (u16::try_from(x).unwrap(), u16::try_from(y).unwrap())
}

/// A place some columns right of another
///
/// # Arguments
///
/// * `at` - The place
/// * `by` - How many columns
fn right_of(at: At, by: usize) -> At {
    (at.0 + u16::try_from(by).unwrap(), at.1)
}

/// The rows' titles as they are drawn from the top, by their places
///
/// # Arguments
///
/// * `ui` - The UI
fn titles(ui: &Session) -> Vec<String> {
    let grid = ui.grid();
    let title = |place| grid.shown(grid.number_at(place), "title").expect("the row is held").trim_matches('"').to_owned();
    (grid.first()..=grid.last()).map(title).collect()
}

/// A UI over rows of numbered text, as a scan's grid of no table
///
/// # Arguments
///
/// * `rows` - How many rows
/// * `columns` - How many columns each has
/// * `size` - The size of the terminal
async fn numbered(rows: usize, columns: usize, size: (u16, u16)) -> Session {
    let mut ui = Session::over(&[film(1, "one")], Vec::new(), true).await;
    let headers: Vec<String> = (0..columns).map(|column| format!("h{column}")).collect();
    let mut grid = Grid::of_table(&headers, None);
    grid.push((1..=rows).map(|row| (0..columns).map(|column| format!("\"r{row}c{column};\"")).collect()).collect());
    ui.app.tabs.tabs[0].grid = Some(grid);
    ui.terminal = Terminal::new(TestBackend::new(size.0, size.1)).expect("a terminal in memory");
    ui.drawn();
    ui
}

/// Click every cell on the screen that a grid of numbered text shows, and check that each is the one gone to
///
/// # Arguments
///
/// * `ui` - The UI
/// * `rows` - How many rows there are
/// * `columns` - How many columns each has
fn every_cell_drawn_is_the_one_gone_to(ui: &mut Session, rows: u64, columns: usize) -> usize {
    let mut clicked = 0;
    for (row, column) in (1..=rows).flat_map(|row| (0..columns).map(move |column| (row, column))) {
        let text = format!("r{row}c{column};");
        if !ui.drawn().contains(&text) {
            continue;
        }
        let at = place(ui, &text);
        click(ui, LEFT, at);
        assert_eq!(ui.grid().cursor(), (row, column), "a click on {text}");
        assert_eq!(ui.grid().selection().expect("a cell").shape, Shape::Cell);
        // two at one place would be a double click
        click(ui, LEFT, (0, 0));
        clicked += 1;
    }
    clicked
}

/// A click selects the cell under it, wherever the rows and the columns are scrolled to, and takes the keys to the rows
#[tokio::test]
async fn a_click_selects_the_cell_under_it() {
    let mut ui = numbered(90, 12, (60, 24)).await;
    ui.app.perform(Action::FocusQuery);
    let at = place(&mut ui, "r2c1;");
    // the box's own menu may hang over the rows, and is no part of this
    ui.app.tabs.tabs[0].completion.close();
    ui.drawn();
    click(&mut ui, LEFT, at);
    assert!(!ui.app.query_focused);
    assert_eq!((ui.grid().cursor(), ui.app.contexts()[0]), ((2, 1), Context::Grid));
    assert!(every_cell_drawn_is_the_one_gone_to(&mut ui, 90, 12) > 40);
    // both ways along, so neither the first row nor the first column is on the screen
    ui.app.perform(Action::GoToEnd);
    (0..8).for_each(|_| ui.app.perform(Action::MoveRight));
    (0..20).for_each(|_| ui.app.perform(Action::MoveUp));
    let shown = ui.drawn();
    assert!(!shown.contains("r1c") && !shown.contains("c0;"), "{shown}");
    assert!(every_cell_drawn_is_the_one_gone_to(&mut ui, 90, 12) > 40);
}

/// A divider is halved between the cells beside it, a row's number goes to the row, and what is no cell moves nothing
#[tokio::test]
async fn a_click_beside_a_cell_goes_to_the_nearest() {
    let mut ui = numbered(3, 3, (80, 24)).await;
    let first = place(&mut ui, "r2c0;");
    let second = place(&mut ui, "r2c1;");
    assert_eq!(usize::from(second.0 - first.0), "r2c0;".len() + 3);
    for (by, column) in [(4, 0), (5, 0), (6, 1), (7, 1), (8, 1)] {
        click(&mut ui, LEFT, right_of(first, by));
        assert_eq!(ui.grid().cursor(), (2, column), "{by} along");
    }
    // the number of a row, the cursor kept in its column
    let number = (first.0 - 4, first.1 + 1);
    click(&mut ui, LEFT, number);
    assert_eq!(ui.grid().cursor(), (3, 1));
    // right of the last column, under the last row, and the borders
    let last = place(&mut ui, "r2c2;");
    for at in [right_of(last, 9), (first.0, first.1 + 2), (0, first.1), (first.0, 23)] {
        click(&mut ui, LEFT, at);
        assert_eq!(ui.grid().cursor(), (3, 1), "a click at {at:?}");
    }
    // in select mode a click grows the selection, as a move does
    ui.press(KeyCode::Char('v'));
    click(&mut ui, LEFT, first);
    let picked = ui.grid().selection().expect("a block");
    assert_eq!((picked.shape, picked.rows, picked.columns), (Shape::Block, 2..=3, 0..=1));
}

/// Rows a field a line, and the row shown whole beside the cells, are clicked by their fields
#[tokio::test]
async fn a_field_of_a_row_shown_whole_is_clicked() {
    let mut ui = numbered(40, 5, (120, 24)).await;
    ui.app.perform(Action::ToggleExpanded);
    assert!(every_cell_drawn_is_the_one_gone_to(&mut ui, 40, 5) > 8);
    // scrolled to the middle of a row
    (0..2).for_each(|_| mouse(&mut ui, MouseEventKind::ScrollDown, (10, 12)));
    ui.app.perform(Action::PageDown);
    let clicked = every_cell_drawn_is_the_one_gone_to(&mut ui, 40, 5);
    // a click on a row that is cut brings it whole into view, and others out of it
    assert!(clicked > 4, "{clicked}: {}", ui.drawn());
    // a row's heading is its first field
    let (row, _) = ui.grid().cursor();
    let heading = place(&mut ui, &format!("── row {row} "));
    click(&mut ui, LEFT, heading);
    assert_eq!(ui.grid().cursor(), (row, 0));
    // the pane beside the cells goes to the field, the row kept
    ui.app.perform(Action::ToggleDetail);
    ui.drawn();
    let area = ui.app.tabs.tabs[0].detail_area().expect("the pane is drawn");
    for column in [3, 1, 4] {
        click(&mut ui, LEFT, (area.x + 2, area.y + 1 + column));
        assert_eq!(ui.grid().cursor(), (row, usize::from(column)));
    }
    // and there is nothing to go to under its last field, nor in a histogram
    click(&mut ui, LEFT, (area.x + 2, area.y + 8));
    ui.app.perform(Action::ToggleHistogram);
    ui.drawn();
    click(&mut ui, LEFT, (area.x + 2, area.y + 2));
    assert_eq!(ui.grid().cursor(), (row, 4));
}

/// Nothing is reached through what is drawn over the rows
#[tokio::test]
async fn what_covers_the_rows_takes_the_click() {
    let mut ui = Session::over(&[film(1, "one"), film(2, "two")], Vec::new(), true).await;
    let two = place(&mut ui, "two");
    // the deletes about to be sent
    ui.press(KeyCode::Char('d'));
    assert_eq!(ui.app.contexts()[0], Context::EditPreview);
    ui.drawn();
    click(&mut ui, LEFT, two);
    click(&mut ui, RIGHT, two);
    assert_eq!((ui.grid().cursor(), ui.app.contexts()[0]), ((1, 0), Context::EditPreview));
    ui.press(KeyCode::Esc);
    // the path of an export
    ui.press(KeyCode::Char('E'));
    ui.drawn();
    click(&mut ui, LEFT, two);
    assert_eq!((ui.grid().cursor(), ui.app.contexts()[0]), ((1, 0), Context::Export));
    ui.press(KeyCode::Esc);
    // the palette, which a click only closes
    ui.app.perform(Action::OpenPalette);
    ui.drawn();
    click(&mut ui, LEFT, two);
    assert_eq!((ui.grid().cursor(), ui.app.contexts()[0]), ((1, 0), Context::Grid));
    // and the box's completions, where they hang over the rows
    ui.app.tabs.tabs[0].query.clear();
    ui.app.tabs.tabs[0].query_cursor = 0;
    ui.app.perform(Action::FocusQuery);
    let shown = ui.drawn();
    let hung = (0..40).flat_map(|y| (0..60).map(move |x| (x, y))).find(|at| {
        let line = shown.lines().nth(usize::from(at.1)).unwrap();
        at.1 >= two.1 - 1 && line.chars().skip(usize::from(at.0)).collect::<String>().starts_with("SCAN")
    });
    if let Some(at) = hung {
        click(&mut ui, LEFT, at);
        assert_eq!(ui.grid().cursor(), (1, 0));
    }
    // once nothing does, the same place is a cell
    ui.app.perform(Action::LeaveQueryBox);
    ui.app.query_focused = false;
    ui.drawn();
    click(&mut ui, LEFT, two);
    assert_eq!(ui.grid().cursor(), (2, TITLE));
}

/// The menu's actions, which is open
///
/// # Arguments
///
/// * `ui` - The UI
fn menu(ui: &Session) -> Vec<Action> {
    ui.app.menu().expect("the menu is open").actions().collect()
}

/// A right click offers what the cell's role, its row and the session let be done to it, and nothing else
#[tokio::test]
async fn a_right_click_offers_what_fits_the_cell() {
    let writes = [Action::CopyRow, Action::DeleteRows];
    let looks = [
        Action::SortColumn,
        Action::CopyTsv,
        Action::CopyCsv,
        Action::CopyJson,
        Action::CopyInserts,
        Action::ToggleDetail,
        Action::ToggleHistogram,
        Action::ToggleRoute,
    ];
    let cells: [(usize, &[Action]); 5] = [
        (ID, &[Action::CountByValue, Action::GroupByColumn, Action::ReadPartition]),
        (TITLE, &[Action::FilterByValue, Action::CountByValue, Action::GroupByColumn]),
        (OVERVIEW, &[Action::EditCell, Action::GroupByColumn]),
        (TAGLINE, &[Action::EditCell, Action::GroupByColumn]),
        (RUNTIME, &[Action::GroupByColumn]),
    ];
    let rows = [film(1, "one"), film(2, "two")];
    for read_only in [false, true] {
        let mut ui = Session::over(&rows, Vec::new(), true).await;
        if read_only {
            let access = Access::ReadOnly { by: "a test".to_owned() };
            let app = App::with_settings(ui.shoal.clone(), Settings { access, ..Settings::default() });
            ui.reopen(app);
        }
        ui.drawn();
        for (column, asks) in cells {
            // the second row's cell of the column, worked out from where the cursor is drawn
            ui.go(2, column);
            ui.drawn();
            let at = ui.grid().cursor_on_screen();
            ui.go(1, ID);
            ui.drawn();
            click(&mut ui, RIGHT, (at.x, at.y));
            assert_eq!(ui.grid().cursor(), (2, column));
            let fits: Vec<Action> = asks.iter().chain(&looks).chain(&writes).copied().collect();
            let fits: Vec<Action> = fits
                .into_iter()
                .filter(|action| !read_only || !matches!(action, Action::EditCell | Action::CopyRow | Action::DeleteRows))
                .collect();
            assert_eq!(menu(&ui), fits, "column {column}, read only {read_only}");
            // each is on the screen with its key, under what the menu is of
            let name = ui.grid().columns[column].name.clone();
            let shown = ui.drawn();
            assert!(shown.contains(&format!("{name} of row 2")), "{shown}");
            for action in fits {
                assert!(shown.contains(action.description()), "{shown}");
            }
            ui.press(KeyCode::Esc);
            assert!(ui.app.menu().is_none());
        }
    }
    // a right click on no cell opens none
    let mut ui = Session::over(&rows, Vec::new(), true).await;
    let header = place(&mut ui, "overview");
    click(&mut ui, RIGHT, header);
    assert!(ui.app.menu().is_none());
}

/// Edits staged are offered to be sent or undone, and a total only what can be done to one
#[tokio::test]
async fn a_menu_follows_what_was_done_to_the_rows() {
    let mut ui = Session::over(&[film(1, "one")], Vec::new(), true).await;
    ui.edit(1, SCORE, "9");
    ui.press(KeyCode::Char('m'));
    let offered = menu(&ui);
    assert_eq!(offered[..3], [Action::EditCell, Action::CommitEdits, Action::UndoEdit]);
    // a copy would take the place of the rows the edit is on
    assert!(!offered.contains(&Action::CopyRow));
    ui.press(KeyCode::Esc);
    let mut total = Grid::of_aggregate(&["COUNT(*)".to_owned()]);
    total.set_total(vec!["3".to_owned()]);
    ui.app.tabs.tabs[0].grid = Some(total);
    ui.drawn();
    ui.press(KeyCode::Char('m'));
    let copies = [Action::CopyTsv, Action::CopyCsv, Action::CopyJson];
    assert_eq!(menu(&ui), [&[Action::SortColumn], &copies[..], &[Action::ToggleDetail]].concat());
}

/// What is chosen is done, by a click on it or by its keys, and a click anywhere else only closes the menu
#[tokio::test]
async fn choosing_from_the_menu_does_it() {
    let rows = [film(1, "one"), film(2, "two")];
    let mut ui = Session::over(&rows, Vec::new(), true).await;
    // a click on an item opens the statement it writes, as its key would
    let at = place(&mut ui, "two");
    click(&mut ui, RIGHT, at);
    let item = place(&mut ui, Action::FilterByValue.description());
    click(&mut ui, LEFT, item);
    let tab = ui.app.tabs.get_active().expect("a tab");
    assert_eq!((ui.app.tabs.tabs.len(), tab.query.as_str()), (2, "SCAN Film WHERE title = 'two'"));
    // the keys move over them and choose one
    let mut ui = Session::over(&rows, Vec::new(), true).await;
    let at = place(&mut ui, "overview 2");
    click(&mut ui, RIGHT, at);
    for _ in 0..menu(&ui).iter().position(|action| *action == Action::ToggleDetail).expect("it is offered") {
        ui.press(KeyCode::Down);
    }
    assert_eq!(ui.app.menu().and_then(|menu| menu.chosen()), Some(Action::ToggleDetail));
    ui.press(KeyCode::Enter);
    assert!(ui.app.menu().is_none());
    assert_eq!(ui.grid().rows_as, RowsAs::Detail);
    ui.app.perform(Action::ToggleDetail);
    // a click outside it is on nothing under it
    click(&mut ui, RIGHT, at);
    let one = place(&mut ui, "one");
    click(&mut ui, LEFT, one);
    assert!(ui.app.menu().is_none());
    assert_eq!(ui.grid().cursor(), (2, OVERVIEW));
    // and a right click elsewhere opens another there
    click(&mut ui, RIGHT, at);
    click(&mut ui, RIGHT, one);
    assert_eq!((ui.grid().cursor(), menu(&ui)[0]), ((1, TITLE), Action::FilterByValue));
}

/// The menu is whole wherever it is asked for, and scrolls to its cursor on a screen too short for it
#[tokio::test]
async fn a_menu_fits_the_screen() {
    let mut ui = Session::over(&(1..=60).map(|at| film(at, "a film")).collect::<Vec<_>>(), Vec::new(), true).await;
    ui.drawn();
    let at = ui.app.tabs.tabs[0].grid.as_ref().map(|grid| grid.cursor_on_screen()).expect("rows");
    // the last row on the screen
    click(&mut ui, RIGHT, (at.x, 35));
    let shown = ui.drawn();
    for action in menu(&ui) {
        assert!(shown.contains(action.description()), "{shown}");
    }
    ui.press(KeyCode::Esc);
    ui.terminal = Terminal::new(TestBackend::new(60, 14)).expect("a terminal in memory");
    ui.drawn();
    ui.press(KeyCode::Char('m'));
    let offered = menu(&ui);
    let last = *offered.last().expect("something is offered");
    for _ in &offered {
        ui.press(KeyCode::Char('j'));
    }
    let shown = ui.drawn();
    assert!(shown.contains(last.description()), "{shown}");
    // a click is on what is drawn there, and not on what would be were it not scrolled
    let item = place(&mut ui, Action::ToggleDetail.description());
    click(&mut ui, LEFT, item);
    assert_eq!(ui.grid().rows_as, RowsAs::Detail);
}

/// A second click at one place edits the cell the first went to, and one later or elsewhere does not
#[tokio::test]
async fn a_double_click_edits_the_cell() {
    let mut ui = Session::over(&[film(1, "one"), film(2, "two")], Vec::new(), true).await;
    let at = place(&mut ui, "overview 2");
    click(&mut ui, LEFT, at);
    assert!(!ui.app.tabs.tabs[0].editing());
    click(&mut ui, LEFT, at);
    assert_eq!(ui.grid().editor.as_ref().map(|editor| editor.cell()), Some((2, OVERVIEW)));
    // a third is in the cell being typed in, and leaves it so
    click(&mut ui, LEFT, at);
    assert!(ui.app.tabs.tabs[0].editing());
    ui.press(KeyCode::Esc);
    // two cells one after the other
    let other = place(&mut ui, "overview 1");
    click(&mut ui, LEFT, at);
    click(&mut ui, LEFT, other);
    assert!(!ui.app.tabs.tabs[0].editing());
    // and the same one after a while
    tokio::time::sleep(Duration::from_millis(450)).await;
    click(&mut ui, LEFT, other);
    assert!(!ui.app.tabs.tabs[0].editing());
    // a cell that is locked says why, as its key does
    let locked = place(&mut ui, "two");
    click(&mut ui, LEFT, locked);
    click(&mut ui, LEFT, locked);
    let note = ui.grid().note.as_ref().expect("why is said");
    assert!(note.problem && note.text.contains("'title' is locked"), "{}", note.text);
}

/// A double click on a cell cut by the pane's edge edits that cell, though the first click scrolled it into view
#[tokio::test]
async fn a_double_click_on_a_cut_cell_edits_that_cell() {
    let mut ui = Session::over(&[film(1, "one")], Vec::new(), true).await;
    ui.terminal = Terminal::new(TestBackend::new(42, 24)).expect("a terminal in memory");
    ui.drawn();
    // its first letters are at the pane's edge, and the rest are past it
    let at = place(&mut ui, "ove");
    let at = (at.0, at.1 + 1);
    click(&mut ui, LEFT, at);
    assert_eq!(ui.grid().cursor(), (1, OVERVIEW));
    let moved = ui.grid().cursor_on_screen();
    assert_ne!((moved.x, moved.y), at, "the first click scrolled nothing, so this shows nothing");
    click(&mut ui, LEFT, at);
    assert_eq!(ui.grid().editor.as_ref().map(|editor| editor.cell()), Some((1, OVERVIEW)));
}

/// A click away from a cell half typed stages it, and one that holds no value its field can take keeps the keys
#[tokio::test]
async fn a_click_away_stages_what_was_typed() {
    let mut ui = Session::over(&[film(1, "one"), film(2, "two")], Vec::new(), true).await;
    ui.drawn();
    let two = place(&mut ui, "two");
    ui.type_in(1, SCORE, "42");
    ui.drawn();
    click(&mut ui, LEFT, two);
    assert_eq!((ui.grid().cursor(), ui.grid().edits.count()), ((2, TITLE), (1, 0)));
    assert!(ui.updates()[0].contains("score = 42"), "{:?}", ui.updates());
    // nothing was sent for it
    assert_eq!(ui.sent(), 0);
    // a click, some keys and a click at the same place are no double click
    let score = ui.grid().cursor_on_screen();
    click(&mut ui, LEFT, (score.x, score.y));
    ui.press(KeyCode::Char('k'));
    click(&mut ui, LEFT, (score.x, score.y));
    assert!(!ui.app.tabs.tabs[0].editing());
    // text that is no number stays open, whatever is clicked
    ui.type_in(1, SCORE, "many");
    ui.drawn();
    let header = place(&mut ui, "title");
    for (kind, at) in [(LEFT, two), (RIGHT, two), (LEFT, header)] {
        click(&mut ui, kind, at);
        assert_eq!(ui.grid().editor.as_ref().map(|editor| editor.cell()), Some((1, SCORE)));
        assert!(ui.app.menu().is_none() && ui.grid().sorted_by().is_none());
    }
}

/// A header's click orders the rows loaded, then reverses them, then puts them back, and the grid says each
#[tokio::test]
async fn a_headers_click_sorts_the_rows_loaded() {
    let rows: Vec<Film> = ["pear", "apple", "fig", "Quince"].iter().zip(1..).map(|(title, at)| film(at, title)).collect();
    let mut ui = Session::over(&rows, Vec::new(), true).await;
    ui.go(3, SCORE);
    let header = place(&mut ui, "title");
    click(&mut ui, LEFT, header);
    assert_eq!(ui.grid().sorted_by(), Some((TITLE, false)));
    assert_eq!(titles(&ui), ["Quince", "apple", "fig", "pear"]);
    // the cursor is still on its row, which still has its number
    let shown = ui.drawn();
    assert!(titles(&ui).iter().all(|title| shown.contains(title.as_str())), "a row there is room for is hidden: {shown}");
    assert_eq!(ui.grid().cursor(), (3, SCORE));
    let shown = ui.drawn();
    assert!(shown.contains("title ▲") && shown.contains("the rows loaded sorted here by title · 4 rows"), "{shown}");
    let drawn: Vec<usize> = ["Quince", "apple", "fig", "pear"].iter().map(|title| shown.find(title).unwrap()).collect();
    assert!(drawn.is_sorted(), "{shown}");
    let line = shown.lines().find(|line| line.contains("pear")).unwrap();
    assert!(line.starts_with("│1 │"), "{line}");
    click(&mut ui, LEFT, header);
    assert_eq!(titles(&ui), ["pear", "fig", "apple", "Quince"]);
    let shown = ui.drawn();
    assert!(shown.contains("title ▼") && shown.contains("sorted here by title, descending"), "{shown}");
    click(&mut ui, LEFT, header);
    assert_eq!((ui.grid().sorted_by(), titles(&ui)), (None, vec!["pear".into(), "apple".into(), "fig".into(), "Quince".into()]));
    let shown = ui.drawn();
    assert!(!shown.contains("sorted here") && !shown.contains('▼'), "{shown}");
    assert_eq!(ui.grid().cursor(), (3, SCORE));
    // a key does the same to the cursor's column, and another column starts over
    ui.press(KeyCode::Char('s'));
    ui.press(KeyCode::Char('s'));
    assert_eq!(ui.grid().sorted_by(), Some((SCORE, true)));
    click(&mut ui, LEFT, header);
    assert_eq!(ui.grid().sorted_by(), Some((TITLE, false)));
    // and rows a field a line are in that order too, and say so
    ui.app.perform(Action::ToggleExpanded);
    ui.press(KeyCode::Char('g'));
    ui.press(KeyCode::Char('g'));
    let shown = ui.drawn();
    assert!(shown.find("── row 4 ").unwrap() < shown.find("── row 2 ").unwrap(), "{shown}");
    assert!(shown.contains("sorted here by title"), "{shown}");
}

/// An edit, a delete and a selection are of the rows they were made on, however the rows are sorted since
#[tokio::test(flavor = "multi_thread")]
async fn what_is_done_to_a_sorted_row_is_done_to_that_row() {
    let rows: Vec<Film> = ["c", "a", "b"].iter().zip(1..).map(|(title, at)| film(at, title)).collect();
    let mut ui = Session::over(&rows, rows.clone(), true).await;
    // staged before the sort, then sent after it
    ui.edit(1, SCORE, "42");
    let header = place(&mut ui, "title");
    click(&mut ui, LEFT, header);
    assert_eq!(titles(&ui), ["a", "b", "c"]);
    let shown = ui.drawn();
    let edited = shown.lines().find(|line| line.contains("42")).expect("the edit is drawn");
    assert!(edited.contains("overview 1"), "{edited}");
    // staged on a sorted row, whose key is that row's
    let at = place(&mut ui, "overview 3");
    click(&mut ui, LEFT, at);
    click(&mut ui, LEFT, at);
    ui.type_in_place("new");
    ui.press(KeyCode::Enter);
    let updates = ui.updates();
    let of = |number: u64| format!("id = {}", film(number, "").id);
    assert!(updates.iter().any(|update| update.contains(&of(3)) && update.contains("'new'")), "{updates:?}");
    assert!(updates.iter().any(|update| update.contains(&of(1)) && update.contains("42")), "{updates:?}");
    ui.press(KeyCode::Char('u'));
    ui.press(KeyCode::Char('u'));
    // two rows that are one under the other only as they are sorted
    ui.press(KeyCode::Char('g'));
    ui.press(KeyCode::Char('g'));
    ui.press(KeyCode::Char('x'));
    ui.press(KeyCode::Char('x'));
    let numbers: Vec<u64> = ui.grid().selected().map(|row| row.number).collect();
    assert_eq!(numbers, [2, 3]);
    ui.press(KeyCode::Char('d'));
    let previewed = ui.app.tabs.tabs[0].rows_preview.as_ref().expect("the deletes are previewed");
    let deletes: Vec<String> = previewed.iter().map(ParsedWrite::to_string).collect();
    assert!(deletes.len() == 2 && deletes[0].contains(&of(2)) && deletes[1].contains(&of(3)), "{deletes:?}");
    // sent, then sorted another way before they are answered
    ui.press(KeyCode::Enter);
    click(&mut ui, LEFT, header);
    assert_eq!(titles(&ui), ["c", "b", "a"]);
    let answered = async {
        while ui.grid().deletes.sending().is_some() {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(PATIENCE, answered).await.expect("the deletes were never answered");
    let gone: Vec<bool> = (1..=3).map(|number| ui.grid().deletes.deleted(number)).collect();
    assert_eq!(gone, [false, true, true]);
}

/// The rows of a page, each of its number and a value to sort it by
///
/// # Arguments
///
/// * `from` - The first row's number
/// * `values` - The values
fn page(from: u64, values: &[u64]) -> Vec<Vec<String>> {
    values.iter().zip(from..).map(|(value, number)| vec![number.to_string(), value.to_string()]).collect()
}

/// The values of the sorted column in the order the rows are drawn
///
/// # Arguments
///
/// * `grid` - The grid
fn values(grid: &Grid) -> Vec<u64> {
    (grid.first()..=grid.last()).map(|place| grid.shown(grid.number_at(place), "value").unwrap().parse().unwrap()).collect()
}

/// A later page is sorted among the rows there are, under a cursor that stays on its row, and a selection it would change is dropped
#[tokio::test]
async fn a_later_page_is_sorted_in() {
    let mut grid = Grid::of_table(&["id", "value"], None);
    grid.push(page(1, &[50, 10, 30]));
    grid.sort_by(1);
    grid.go_to(3, 1);
    assert_eq!((grid.cursor(), values(&grid)), ((1, 1), vec![10, 30, 50]));
    grid.push(page(4, &[40, 20, 60]));
    assert_eq!((grid.cursor(), values(&grid)), ((1, 1), vec![10, 20, 30, 40, 50, 60]));
    // 30 and 40 are together, and stay selected while nothing comes between them
    let numbers = |grid: &Grid| grid.selected().map(|row| row.number).collect::<Vec<_>>();
    grid.go_to(3, 1);
    grid.select(Action::SelectRow);
    grid.select(Action::SelectRow);
    assert_eq!(numbers(&grid), [3, 4]);
    grid.push(page(7, &[5, 70]));
    assert_eq!((numbers(&grid), grid.note.is_none()), (vec![3, 4], true));
    grid.push(page(9, &[35]));
    assert_eq!(numbers(&grid), [4]);
    assert!(grid.note.as_ref().is_some_and(|note| note.text.contains("the selection was dropped")));
}

/// The rows of a scan's grid stay sorted as its earliest are let go, and hold no row that was
#[tokio::test]
async fn a_sorted_scan_lets_its_earliest_rows_go() {
    let mut grid = Grid::of_table(&["id", "value"], None).capped();
    // each page counts down, so the first rows are the greatest
    let all: Vec<u64> = (0..SCAN_VIEW_ROWS as u64 + 500).rev().collect();
    grid.push(page(1, &all[..5_000]));
    grid.sort_by(1);
    for (at, values) in all[5_000..].chunks(1_000).enumerate() {
        grid.push(page(5_001 + at as u64 * 1_000, values));
    }
    assert_eq!((grid.first(), grid.rows.len()), (501, SCAN_VIEW_ROWS));
    assert_eq!(values(&grid), (0..SCAN_VIEW_ROWS as u64).collect::<Vec<_>>());
    // the cursor was on the first row, which is gone, and is still on one that is held
    let (number, _) = grid.cursor();
    assert!((grid.first()..=grid.last()).contains(&number));
}

/// A running total by group stays sorted as each total takes the place of the last, the cursor left where it is
#[tokio::test]
async fn a_running_total_stays_sorted() {
    let mut grid = Grid::of_groups(&["value".to_owned(), "COUNT(*)".to_owned()], 1);
    let groups = |of: &[(u64, u64)]| of.iter().map(|(value, count)| vec![value.to_string(), count.to_string()]).collect();
    grid.set_groups(groups(&[(7, 9), (3, 4), (5, 1)]), 3);
    grid.sort_by(0);
    grid.go_to(2, 0);
    grid.set_groups(groups(&[(3, 20), (7, 10), (1, 6), (5, 2)]), 4);
    assert_eq!(values(&grid), [1, 3, 5, 7]);
    assert_eq!(grid.cursor(), (1, 0));
}

/// A row whose sorted field was edited goes where its new value is, and one whose other fields were stays
#[tokio::test]
async fn an_edited_row_goes_where_its_value_is_sorted() {
    let mut grid = Grid::of_table(&["id", "value"], None);
    grid.push(page(1, &[10, 20, 30]));
    grid.sort_by(1);
    let headers = ["id".to_owned(), "value".to_owned()];
    grid.set_row(1, &headers, &["1".to_owned(), "25".to_owned()]);
    assert_eq!((grid.cursor(), values(&grid)), ((1, 1 - 1), vec![20, 25, 30]));
}

/// Rows exported from an answer that is sorted here are written in that order, and the prompt says so
#[tokio::test(flavor = "multi_thread")]
async fn an_export_is_in_the_order_shown() {
    let rows: Vec<Film> = ["c", "a", "b"].iter().zip(1..).map(|(title, at)| film(at, title)).collect();
    let mut ui = Session::over(&rows, Vec::new(), true).await;
    let header = place(&mut ui, "title");
    click(&mut ui, LEFT, header);
    let out = tempfile::TempDir::new().expect("a directory");
    let path = out.path().join("films.csv");
    ui.press(KeyCode::Char('E'));
    let shown = ui.drawn();
    assert!(shown.contains("in the order they are sorted in here"), "{shown}");
    ui.press(KeyCode::End);
    (0..40).for_each(|_| ui.press(KeyCode::Backspace));
    path.to_str().expect("text").chars().for_each(|c| ui.press(KeyCode::Char(c)));
    ui.press(KeyCode::Enter);
    let ended = async {
        while !path.exists() {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(PATIENCE, ended).await.expect("it was never written");
    let written = std::fs::read_to_string(&path).expect("the file");
    let titles: Vec<&str> = written.lines().skip(1).map(|line| line.split(',').nth(1).unwrap()).collect();
    assert_eq!(titles, ["a", "b", "c"]);
}

/// Drag from one place to another, a column at a time
///
/// # Arguments
///
/// * `ui` - The UI
/// * `from` - Where the button is pressed
/// * `to` - The column it is let go of at
fn drag(ui: &mut Session, from: At, to: u16) {
    mouse(ui, LEFT, from);
    let steps: Vec<u16> = if to >= from.0 { (from.0..=to).collect() } else { (to..=from.0).rev().collect() };
    for x in steps {
        // off its line, as a hand goes
        mouse(ui, MouseEventKind::Drag(MouseButton::Left), (x, from.1 + 3));
    }
    mouse(ui, MouseEventKind::Up(MouseButton::Left), (to, from.1 + 3));
}

/// A column's edge drags to any width the pane has room for, which no later value widens
#[tokio::test]
async fn a_columns_edge_drags_to_resize_it() {
    let mut ui = Session::over(&[film(1, "one")], Vec::new(), true).await;
    let long = "word ".repeat(30);
    let mut row = ui.grid().rows[0].clone();
    row[OVERVIEW] = format!("{long:?}");
    ui.app.tabs.tabs[0].grid.as_mut().unwrap().push(vec![row.clone()]);
    let width = |ui: &Session, column: usize| ui.grid().columns[column].width;
    assert_eq!(width(&ui, OVERVIEW), COLUMN_CAP);
    let edge = |ui: &mut Session| right_of(place(ui, "overview"), ui.grid().columns[OVERVIEW].width + 1);
    let at = edge(&mut ui);
    // wider than any is drawn by itself, one column of the screen for each it is dragged
    drag(&mut ui, at, at.0 + 30);
    assert_eq!((width(&ui, OVERVIEW), width(&ui, SCORE)), (COLUMN_CAP + 30, 5));
    assert!(ui.drawn().contains(&long[..COLUMN_CAP + 25]));
    // nothing was sorted or gone to by it
    assert_eq!((ui.grid().sorted_by(), ui.grid().cursor()), (None, (1, 0)));
    // and narrower than its name, but never to nothing
    let at = edge(&mut ui);
    drag(&mut ui, at, at.0 - 60);
    assert_eq!(width(&ui, OVERVIEW), COLUMN_CAP - 30);
    let at = edge(&mut ui);
    drag(&mut ui, at, 1);
    assert_eq!(width(&ui, OVERVIEW), 3);
    ui.app.tabs.tabs[0].grid.as_mut().unwrap().push(vec![row]);
    assert_eq!(width(&ui, OVERVIEW), 3);
    // the pointer moves nothing once the button is up
    mouse(&mut ui, MouseEventKind::Drag(MouseButton::Left), (90, 20));
    assert_eq!(width(&ui, OVERVIEW), 3);
}

/// A column that is dragged stays under the pointer though the cursor's is pushed off the screen, and that is back once it is let go
#[tokio::test]
async fn a_dragged_column_stays_under_the_pointer() {
    let mut ui = numbered(3, 6, (60, 24)).await;
    let last = place(&mut ui, "r1c4;");
    click(&mut ui, LEFT, last);
    let first = place(&mut ui, "h0");
    let at = right_of(first, "r1c0;".len());
    mouse(&mut ui, LEFT, at);
    mouse(&mut ui, MouseEventKind::Drag(MouseButton::Left), (at.0 + 30, at.1));
    assert_eq!(place(&mut ui, "h0"), first);
    assert!(!ui.drawn().contains("h4"));
    mouse(&mut ui, MouseEventKind::Up(MouseButton::Left), (at.0 + 30, at.1));
    assert!(ui.drawn().contains("r1c4;"));
}

/// The plain preset has a key for the menu and for the sort
#[tokio::test]
async fn the_plain_preset_has_both_keys() {
    let mut ui = Session::over(&[film(1, "one")], Vec::new(), true).await;
    let config = KeysConfig { preset: Some(Preset::Plain), ..KeysConfig::default() };
    let app: App<EditDbClient> = App::with_keymap(ui.shoal.clone(), Keymap::new(&config).expect("a preset"));
    ui.reopen(app);
    ui.drawn();
    let keys = |ui: &mut Session, keys: &str| {
        for key in keys.chars() {
            ui.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE)));
        }
    };
    keys(&mut ui, " s");
    assert_eq!(ui.grid().sorted_by(), Some((ID, false)));
    keys(&mut ui, " m");
    assert_eq!(ui.app.contexts(), [Context::Menu]);
}

/// How long a sort takes, which is the event loop's
#[tokio::test]
#[ignore = "a measurement, to be read with --nocapture"]
async fn how_long_a_sort_takes() {
    for rows in [10_000_u64, 100_000, 1_000_000] {
        let mut grid = Grid::of_table(&["id", "value", "title"], None);
        let row = |at: u64| {
            let value = at.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            vec![at.to_string(), value.to_string(), format!("\"title {value}\"")]
        };
        grid.push((1..=rows).map(row).collect());
        for column in [1, 2] {
            let started = Instant::now();
            grid.sort_by(column);
            println!("{rows} rows by column {column}: {:?}", started.elapsed());
        }
        assert_eq!(grid.loaded(Paging::Whole).rows, rows);
    }
}
