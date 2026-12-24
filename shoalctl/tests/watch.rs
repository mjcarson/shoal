//! Tests for a query watched on a timer: when it runs again, what is marked of what changed, what no run may replace, and what ends it
//!
//! These drive a whole [`App`] over the stub node of `films/mod.rs`, whose rows a test changes between two runs, and over that of
//! `shelf/mod.rs` for a scan. A count's past is drawn in `scan_pages.rs`, whose node counts what it is told to.

use crossterm::event::KeyCode;
use ratatui::style::Color;
use shoalctl::app::App;
use shoalctl::components::{Statement, WATCH_ROWS};
use shoalctl::keymap::Action;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::Semaphore;

mod films;
mod shelf;

use films::{EditDbClient, Film, PATIENCE, SCORE, Session, film};
use shelf::Screen;

/// How long a test waits for several intervals to pass
const INTERVALS: Duration = Duration::from_millis(500);

/// A `SELECT` of the first films, by their numbers
///
/// # Arguments
///
/// * `films` - How many
fn select(films: u64) -> String {
    let ids: Vec<String> = (1..=films).map(|number| film(number, "").id.to_string()).collect();
    format!("SELECT * FROM Film WHERE id IN ({})", ids.join(", "))
}

/// Type a statement in the first tab's query box and run it, waiting for nothing
///
/// # Arguments
///
/// * `ui` - The UI
/// * `statement` - The statement
fn submit(ui: &mut Session, statement: &str) {
    ui.app.query_focused = true;
    let tab = &mut ui.app.tabs.tabs[0];
    tab.query = statement.to_owned();
    tab.query_cursor = statement.len();
    tab.completion.close();
    ui.press(KeyCode::Enter);
    ui.app.query_focused = false;
}

/// Run a UI until something is so of it
///
/// # Arguments
///
/// * `ui` - The UI
/// * `so` - What is to be so
async fn until(ui: &mut Session, so: impl Fn(&Session) -> bool) {
    let reached = async {
        while !so(ui) {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    if tokio::time::timeout(PATIENCE, reached).await.is_err() {
        panic!("it was never so:\n{}", ui.drawn());
    }
}

/// Run a UI for a while
///
/// # Arguments
///
/// * `ui` - The UI
/// * `time` - How long
async fn pass(ui: &mut Session, time: Duration) {
    // a wait for an event that is given up may lose the one that comes just then, and with it the watch's next run, so the end of the
    // time is an event too
    let (since, events) = (std::time::Instant::now(), ui.app.events());
    tokio::spawn(async move {
        tokio::time::sleep(time).await;
        let _ = events.send(shoalctl::AppEvent::Tick).await;
    });
    while since.elapsed() < time {
        ui.app.step(&mut ui.terminal).await.expect("failed to draw");
    }
}

/// How many runs of the first tab's watch have ended, none where it watches nothing
///
/// # Arguments
///
/// * `ui` - The UI
fn runs(ui: &Session) -> u64 {
    ui.app.tabs.tabs[0].watch.as_ref().map_or(0, |watch| watch.runs())
}

/// Run a UI until one more run of its watch than have now has ended
///
/// # Arguments
///
/// * `ui` - The UI
async fn next_run(ui: &mut Session) {
    let before = runs(ui);
    until(ui, |ui| runs(ui) > before).await;
}

/// How many gets the node answered or refused
///
/// # Arguments
///
/// * `ui` - The UI
fn gets(ui: &Session) -> usize {
    ui.node.asked.lock().unwrap().gets.len()
}

/// How many gets came while the node held them back
///
/// # Arguments
///
/// * `ui` - The UI
fn waiting(ui: &Session) -> usize {
    // the lock is let go of here, since what is asserted beside this takes it too
    ui.node.asked.lock().unwrap().waiting
}

/// Change a film the node has
///
/// # Arguments
///
/// * `ui` - The UI
/// * `number` - The film
/// * `change` - What to do to it
fn change(ui: &Session, number: u64, change: impl FnOnce(&mut Film)) {
    let id = film(number, "").id;
    change(ui.node.rows.lock().unwrap().iter_mut().find(|row| row.id == id).expect("the node has it"));
}

/// The marks of the rows shown, in the order they arrived
///
/// # Arguments
///
/// * `ui` - The UI
fn marks(ui: &Session) -> String {
    let grid = ui.grid();
    (grid.first()..=grid.last()).map(|number| grid.mark(number).expect("the rows are marked")).collect()
}

/// A UI that watches the first films of its node, once their first run is in
///
/// # Arguments
///
/// * `has` - How many films the node has
/// * `asks` - How many are watched
async fn watching(has: u64, asks: u64) -> Session {
    let reads = (1..=has).map(|number| film(number, &format!("t{number}"))).collect();
    let mut ui = Session::over(&[film(9, "before")], reads, true).await;
    submit(&mut ui, &format!("WATCH 100ms {}", select(asks)));
    until(&mut ui, |ui| runs(ui) == 1).await;
    ui
}

/// A watched query runs again at its interval, and marks the cells that changed and the rows that came for a few runs
#[tokio::test(flavor = "multi_thread")]
async fn a_watched_query_marks_what_changed() {
    let mut ui = watching(2, 3).await;
    assert_eq!(marks(&ui), "  ");
    // another score, and a film that was not there
    change(&ui, 2, |film| film.score = 8_642);
    ui.node.rows.lock().unwrap().push(film(3, "t3"));
    until(&mut ui, |ui| ui.grid().last() == 3).await;
    let drawn = ui.drawn();
    assert_eq!(marks(&ui), " *+");
    assert!(drawn.contains("Results (watching every 100ms · run ") && drawn.contains("↻"), "{drawn}");
    // the value that changed is drawn as one, and its neighbour is not
    let buffer = ui.terminal.backend().buffer();
    let line = drawn.lines().position(|line| line.contains("8642")).expect("the score is on screen");
    let text: Vec<&str> = (0..buffer.area.width).map(|x| buffer[(x, line as u16)].symbol()).collect();
    let at = (0..text.len()).find(|at| text[*at..].concat().starts_with("8642")).expect("the score is on its line");
    let title = (0..text.len()).find(|at| text[*at..].concat().starts_with("t2 ")).expect("so is its title");
    assert_eq!(buffer[(at as u16, line as u16)].fg, Color::Green);
    assert_ne!(buffer[(title as u16, line as u16)].fg, Color::Green);
    // nothing changes again, so the marks go
    for _ in 0..3 {
        next_run(&mut ui).await;
    }
    assert_eq!(marks(&ui), "   ");
    // a film that is gone is said to be, even where none is left
    ui.node.rows.lock().unwrap().clear();
    until(&mut ui, |ui| ui.grid().last() == 0).await;
    let drawn = ui.drawn();
    assert!(drawn.contains("3 rows gone") && ui.app.tabs.tabs[0].error.is_none(), "{drawn}");
    // and one that comes back is a new one
    ui.node.rows.lock().unwrap().push(film(1, "back"));
    until(&mut ui, |ui| ui.grid().last() == 1).await;
    assert_eq!(marks(&ui), "+");
}

/// A row that is not there yet can be watched for
#[tokio::test(flavor = "multi_thread")]
async fn a_row_is_watched_for_before_it_is_there() {
    let mut ui = watching(0, 1).await;
    assert_eq!((ui.grid().last(), ui.app.tabs.tabs[0].error.as_ref()), (0, None));
    ui.node.rows.lock().unwrap().push(film(1, "here"));
    until(&mut ui, |ui| ui.grid().last() == 1).await;
    assert_eq!(marks(&ui), "+");
}

/// A run that takes longer than the interval is not started again until it ends
#[tokio::test(flavor = "multi_thread")]
async fn a_slow_run_is_not_started_again() {
    let mut ui = watching(1, 1).await;
    // the node answers nothing for several intervals
    ui.node.reads_gate.forget_permits(Semaphore::MAX_PERMITS);
    until(&mut ui, |ui| waiting(ui) == 1).await;
    let (ended, answered) = (runs(&ui), gets(&ui));
    pass(&mut ui, INTERVALS).await;
    assert_eq!((waiting(&ui), gets(&ui), runs(&ui)), (1, answered, ended));
    // the rows stay up meanwhile
    assert_eq!(ui.grid().last(), 1);
    // once it ends there is another, and one alone
    ui.node.reads_gate.add_permits(1);
    until(&mut ui, |ui| waiting(ui) == 2).await;
    assert_eq!((gets(&ui), runs(&ui)), (answered + 1, ended + 1));
    pass(&mut ui, INTERVALS).await;
    assert_eq!(waiting(&ui), 2);
}

/// No run takes the place of rows with an edit staged on them, whether it was out as the edit began or not
#[tokio::test(flavor = "multi_thread")]
async fn a_run_never_replaces_a_staged_edit() {
    let mut ui = watching(2, 2).await;
    ui.node.reads_gate.forget_permits(Semaphore::MAX_PERMITS);
    until(&mut ui, |ui| waiting(ui) == 1).await;
    // the run that is out answers with another runtime, which an edit of the score does not hide
    ui.edit(1, SCORE, "11");
    change(&ui, 1, |film| film.runtime = 8_642);
    let staged = ui.updates();
    ui.node.reads_gate.add_permits(Semaphore::MAX_PERMITS / 2);
    pass(&mut ui, INTERVALS).await;
    let drawn = ui.drawn();
    assert_eq!(ui.updates(), staged);
    assert!(drawn.contains("held while edits are staged") && !drawn.contains("8642"), "{drawn}");
    // none is even asked for while it is held
    let answered = gets(&ui);
    pass(&mut ui, INTERVALS).await;
    assert_eq!(gets(&ui), answered);
    // with the edit taken back the next run is shown
    ui.app.perform(Action::UndoEdit);
    assert!(ui.updates().is_empty());
    until(&mut ui, |ui| marks(ui) == "* ").await;
    assert!(ui.drawn().contains("8642"));
}

/// No run takes the place of rows while some are selected, since what is done to them next is meant for those
#[tokio::test(flavor = "multi_thread")]
async fn a_run_waits_for_a_selection() {
    let mut ui = watching(2, 2).await;
    ui.go(1, SCORE);
    ui.app.perform(Action::SelectRow);
    change(&ui, 1, |film| film.runtime = 8_642);
    pass(&mut ui, INTERVALS).await;
    let drawn = ui.drawn();
    assert!(drawn.contains("held while cells are selected") && !drawn.contains("8642"), "{drawn}");
    // dropped, the next run is shown
    ui.press(KeyCode::Esc);
    until(&mut ui, |ui| marks(ui) == "* ").await;
}

/// The cursor stays on its row where the next run has it elsewhere, in the order the rows arrived in and in a sorted one
#[tokio::test(flavor = "multi_thread")]
async fn the_cursor_stays_on_its_row() {
    for sorted in [false, true] {
        let mut ui = watching(3, 3).await;
        ui.go(1, SCORE);
        if sorted {
            // all have the same score, so they stay as they are until one changes
            ui.app.perform(Action::SortColumn);
        }
        ui.go(2, SCORE);
        let id = |ui: &Session| {
            let grid = ui.grid();
            grid.row_key(grid.cursor().0).expect("the rows have their key")[0].1.to_owned()
        };
        let before = id(&ui);
        // the first film goes, and the second has the greatest score
        ui.node.rows.lock().unwrap().remove(0);
        change(&ui, 2, |film| film.score = 8_642);
        until(&mut ui, |ui| ui.grid().last() == 2).await;
        assert_eq!(id(&ui), before, "sorted: {sorted}\n{}", ui.drawn());
        // it is the first of the rows as they arrived, and the last in their order
        let place = if sorted { 2 } else { 1 };
        assert_eq!((ui.grid().number_at(place), ui.grid().cursor()), (1, (1, SCORE)));
    }
}

/// A later run that fails leaves the rows up and says why, and the next is tried
#[tokio::test(flavor = "multi_thread")]
async fn a_later_failure_is_said_and_the_next_run_tried() {
    let mut ui = watching(1, 1).await;
    ui.node.refuses_gets.store(true, Ordering::SeqCst);
    next_run(&mut ui).await;
    next_run(&mut ui).await;
    let drawn = ui.drawn();
    assert!(drawn.contains("the last run failed, these are from before it: ") && drawn.contains("│ t1 "), "{drawn}");
    ui.node.refuses_gets.store(false, Ordering::SeqCst);
    next_run(&mut ui).await;
    next_run(&mut ui).await;
    let drawn = ui.drawn();
    assert!(!drawn.contains("the last run failed") && drawn.contains("│ t1 "), "{drawn}");
}

/// A first run that fails ends the watch, and says why as any query does
#[tokio::test(flavor = "multi_thread")]
async fn a_first_failure_ends_the_watch() {
    let mut ui = Session::over(&[film(9, "before")], vec![film(1, "one")], true).await;
    ui.node.refuses_gets.store(true, Ordering::SeqCst);
    submit(&mut ui, &format!("WATCH 100ms {}", select(1)));
    until(&mut ui, |ui| ui.app.tabs.tabs[0].error.is_some()).await;
    assert!(ui.app.tabs.tabs[0].watch.is_none());
    let answered = gets(&ui);
    pass(&mut ui, INTERVALS).await;
    assert_eq!(gets(&ui), answered);
}

/// The key, a cancel, another query and the tab closing each end a watch, and the node is asked nothing more
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_is_stopped() {
    /// Another query, run in place of the one watched
    const OTHER: &str = "SELECT title FROM Film WHERE id = 1";
    let ways: [(&str, fn(&mut Session)); 4] = [
        ("the key", |ui| ui.press(KeyCode::Char('W'))),
        ("a cancel", |ui| ui.control('c')),
        ("another query", |ui| submit(ui, OTHER)),
        ("the tab closing", |ui| {
            // the only tab is not closed, so there is another
            ui.app.perform(Action::NewTab);
            ui.app.perform(Action::PreviousTab);
            ui.app.perform(Action::CloseTab);
        }),
    ];
    for (way, stop) in ways {
        let mut ui = watching(1, 1).await;
        next_run(&mut ui).await;
        stop(&mut ui);
        assert!(ui.app.tabs.tabs.iter().all(|tab| tab.watch.is_none()), "{way}");
        if matches!(way, "the key" | "a cancel") {
            let drawn = ui.drawn();
            assert!(drawn.contains("the watch was stopped after 2 runs") && drawn.contains("│ t1 "), "{way}: {drawn}");
        }
        // a run that was out, or the other query, may still be answered
        pass(&mut ui, INTERVALS).await;
        let answered = gets(&ui);
        pass(&mut ui, INTERVALS).await;
        assert_eq!(gets(&ui), answered, "{way}");
    }
}

/// The key watches the query the rows shown answer, and leaves the query box as it is
#[tokio::test(flavor = "multi_thread")]
async fn a_key_watches_the_rows_shown() {
    let mut ui = Session::over(&[film(9, "before")], vec![film(1, "one")], true).await;
    // rows that answer no statement cannot be read again
    ui.press(KeyCode::Char('W'));
    assert!(ui.app.tabs.tabs[0].watch.is_none());
    submit(&mut ui, &select(1));
    until(&mut ui, |ui| gets(ui) == 1 && ui.app.tabs.tabs[0].elapsed().is_none()).await;
    ui.app.tabs.tabs[0].query = "SELECT half".to_owned();
    ui.press(KeyCode::Char('W'));
    until(&mut ui, |ui| runs(ui) == 2).await;
    let drawn = ui.drawn();
    assert!(drawn.contains("watching every 2s · run 2"), "{drawn}");
    assert_eq!(ui.app.tabs.tabs[0].query, "SELECT half");
    // what an export would run again is the query, and not a watch of it
    assert_eq!(ui.grid().statement, Some(select(1)));
}

/// A tab that is not on screen goes on watching, and its label says so
#[tokio::test(flavor = "multi_thread")]
async fn a_hidden_tab_goes_on_watching() {
    let mut ui = watching(1, 1).await;
    ui.app.perform(Action::NewTab);
    assert_eq!(ui.app.tabs.active, 1);
    let before = runs(&ui);
    until(&mut ui, |ui| runs(ui) >= before + 3).await;
    let drawn = ui.drawn();
    assert!(drawn.contains("↻") && !drawn.contains("watching every"), "{drawn}");
}

/// Run a watched scan of a shelf of books until its second run is in
///
/// # Arguments
///
/// * `statement` - The scan
async fn scanned(statement: &str) -> Screen {
    let mut screen = Screen::over(2_500).await;
    screen.run(&format!("WATCH 100ms {statement}")).await;
    let again = async {
        while screen.app.tabs.tabs[0].watch.as_ref().expect("it is watched").runs() < 2 {
            screen.app.step(&mut screen.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(shelf::PATIENCE, again).await.expect("it never ran again");
    screen
}

/// A watched scan reads on by itself to the limit it is given, or to the default one
#[tokio::test(flavor = "multi_thread")]
async fn a_watched_scan_is_held_to_a_limit() {
    for (statement, rows) in [("SCAN Book", WATCH_ROWS), ("SCAN Book LIMIT 1200", 1_200)] {
        let mut screen = scanned(statement).await;
        let grid = screen.tab().grid.as_ref().expect("its rows are shown");
        assert_eq!((grid.last(), grid.limit), (rows, Some(rows)), "{statement}");
        // the same rows came twice, so none is marked
        assert!((1..=rows).all(|number| grid.mark(number) == Some(' ')), "{statement}");
        assert!(!screen.drawn().contains("gone"));
    }
}

/// What a `WATCH` is parsed to: its interval in milliseconds and its statement, or why it is refused and the part that is
///
/// # Arguments
///
/// * `query` - The statement
fn parsed(query: &str) -> Result<(u128, String), (String, String)> {
    match Statement::<EditDbClient>::parse(query) {
        Ok(Statement::Watch { every, statement }) => Ok((every.as_millis(), statement)),
        Ok(_) => panic!("{query} is no watch"),
        Err(error) => Err((error.message, query[error.start..error.end].to_owned())),
    }
}

/// A `WATCH` takes an interval or has one, and gives a scan with no limit one
#[test]
fn a_watch_is_parsed() {
    let taken = [
        ("WATCH 5s SELECT * FROM Film WHERE id = 1", 5_000, "SELECT * FROM Film WHERE id = 1"),
        ("watch SELECT * FROM Film WHERE id = 1;", 2_000, "SELECT * FROM Film WHERE id = 1"),
        ("WATCH 2m SCAN COUNT(*) FROM Film", 120_000, "SCAN COUNT(*) FROM Film"),
        ("WATCH 500ms SCAN Film", 500, "SCAN Film LIMIT 1000"),
        ("WATCH 500ms SCAN Film ;", 500, "SCAN Film LIMIT 1000"),
        ("WATCH 500ms SCAN Film LIMIT 7", 500, "SCAN Film LIMIT 7"),
    ];
    for (query, every, statement) in taken {
        assert_eq!(parsed(query), Ok((every, statement.to_owned())), "{query}");
    }
}

/// What cannot be watched is refused, pointing at the part of the statement that is why
#[test]
fn what_cannot_be_watched_is_refused() {
    let refused = [
        ("WATCH 5 SCAN Film", "`5` is no interval", "5"),
        ("WATCH 5h SCAN Film", "`5h` is no interval", "5h"),
        ("WATCH 10ms SCAN Film", "every 100ms at the most often", "10ms"),
        ("WATCH", "WATCH takes a SELECT", "WATCH"),
        ("WATCH 5s DELETE FROM Film WHERE id = 1", "nothing else reads rows", "DELETE FROM Film WHERE id = 1"),
        ("WATCH 5s WATCH SCAN Film", "nothing else reads rows", "WATCH SCAN Film"),
        ("WATCH 5s EXPLAIN SELECT * FROM Film WHERE id = 1", "nothing else reads rows", "EXPLAIN SELECT * FROM Film WHERE id = 1"),
        ("WATCH 5s SELECT * FROM Movie WHERE id = 1", "Movie", "SELECT * FROM Movie WHERE id = 1"),
    ];
    for (query, why, part) in refused {
        let (said, at) = parsed(query).expect_err(query);
        assert!(said.contains(why), "{query}: {said}");
        assert_eq!(at, part, "{query}");
    }
}

/// The statement a `WATCH` is of is completed as it would be by itself
#[tokio::test(flavor = "multi_thread")]
async fn the_statement_of_a_watch_is_completed() {
    let mut ui = Session::over(&[film(1, "one")], Vec::new(), true).await;
    let offered = |app: &mut App<EditDbClient>, query: &str| {
        let tab = &mut app.tabs.tabs[0];
        tab.query = query.to_owned();
        tab.query_cursor = query.len();
        tab.refresh_completions(true);
        tab.accept_completion();
        tab.query.trim_end().to_owned()
    };
    assert_eq!(offered(&mut ui.app, "WATCH 5s SELECT * FROM Fi"), "WATCH 5s SELECT * FROM Film");
    assert_eq!(offered(&mut ui.app, "WATCH SELECT * FROM Fi"), "WATCH SELECT * FROM Film");
}
