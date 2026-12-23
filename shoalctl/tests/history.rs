//! Tests for the queries run: which are kept and how each ended, stepping through them and searching them, and the file
//! they are kept in
//!
//! They are run in a whole UI over the stub node the edits' own tests are of, its history in a directory of the test's.

mod films;

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use films::{PATIENCE, Session, film};
use shoalctl::app::App;
use shoalctl::components::{ScanRead, Tab, TabKind};
use shoalctl::history::{self, Ended, History, HistoryCap, How, Place, Ran};
use shoalctl::keymap::{Action, Context};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use uuid::Uuid;

/// The cluster these tests keep a history of
const PROD: Place<'static> = Place::Cluster("prod");

/// Open that cluster's history, at the size it is by default
///
/// # Arguments
///
/// * `dir` - The state directory
fn open(dir: &Path) -> History {
    History::open_in(dir, PROD, HistoryCap::default())
}

/// A UI over one film whose queries are kept in a directory, the keys in its empty query box
///
/// # Arguments
///
/// * `dir` - The state directory
/// * `answers` - Whether its node answers
async fn session(dir: &Path, answers: bool) -> Session {
    let films = [film(1, "Dune")];
    let mut ui = Session::over(&films, films.to_vec(), answers).await;
    ui.app = App::new(ui.shoal.clone()).remembering(open(dir));
    ui
}

/// Put a query in the box as a paste does, in place of what it held, with no menu over it
///
/// # Arguments
///
/// * `ui` - The UI
/// * `query` - The query
fn fill(ui: &mut Session, query: &str) {
    ui.app.perform(Action::FocusQuery);
    ui.app.perform(Action::ClearQuery);
    ui.app.handle_event(Event::Paste(query.to_owned()));
    tab(ui).completion.close();
}

/// Run a query from the box
///
/// # Arguments
///
/// * `ui` - The UI
/// * `query` - The query
fn run(ui: &mut Session, query: &str) {
    fill(ui, query);
    ui.press(KeyCode::Enter);
}

/// The tab shown
///
/// # Arguments
///
/// * `ui` - The UI
fn tab(ui: &mut Session) -> &mut Tab<films::EditDbClient> {
    ui.app.tabs.get_active_mut().expect("a tab is open")
}

/// What the query box holds
///
/// # Arguments
///
/// * `ui` - The UI
fn boxed(ui: &Session) -> &str {
    &ui.app.tabs.get_active().expect("a tab is open").query
}

/// The text of each query of a history, oldest first
///
/// # Arguments
///
/// * `history` - The history
fn texts(history: &History) -> Vec<&str> {
    history.ran().iter().map(|ran| ran.query.as_str()).collect()
}

/// The query run last and how it ended
///
/// # Arguments
///
/// * `ui` - The UI
fn last(ui: &Session) -> &Ran {
    ui.app.history().ran().last().expect("a query was run")
}

/// How the query run last ended, and the rows it had
///
/// # Arguments
///
/// * `ui` - The UI
fn end(ui: &Session) -> (How, Option<u64>) {
    let ended = last(ui).ended.clone().expect("the query ended");
    (ended.how, ended.rows)
}

/// Run the UI until the query run last has ended
///
/// # Arguments
///
/// * `ui` - The UI
async fn ended(ui: &mut Session) {
    tokio::time::timeout(PATIENCE, async {
        while last(ui).ended.is_none() {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    })
    .await
    .expect("the query never ended");
}

/// Hand the scan the tab is running a page of this many rows
///
/// # Arguments
///
/// * `ui` - The UI
/// * `rows` - How many rows
/// * `done` - Whether it is the last
fn page(ui: &mut Session, rows: usize, done: bool) {
    let (id, alive) = (tab(ui).id, tab(ui).scan.alive.clone());
    let row = ["1", "\"Dune\"", "\"\"", "7", "None", "100"].map(str::to_owned).to_vec();
    ui.app.handle_scan_page(id, &alive, Ok(vec![row; rows]), ScanRead::default(), done);
    // what a page ends is kept as its event is handled, which a key press is as well
    ui.app.handle_event(Event::FocusGained);
}

/// Keep a query in a history as one that was run and answered
///
/// # Arguments
///
/// * `history` - The history
/// * `query` - The query
fn keep(history: &mut History, query: &str) {
    let id = Uuid::new_v4();
    history.keep(history::Event::Started { id, at: history::now(), query: query.to_owned() });
    history.keep(history::Event::Ended { id, ended: Ended { how: How::Done, rows: None, ms: 1 } });
}

/// A query that was run is there once the UI is opened again, with when it ran and how it ended, and one that did not
/// parse or was only previewed is not
#[tokio::test]
async fn a_query_run_is_kept_after_a_restart() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let before = history::now();
    let mut ui = session(dir.path(), true).await;
    // neither of these reaches a node: one is no statement, one names no table, and one waits to be entered again
    run(&mut ui, "SELCT * FROM Film");
    run(&mut ui, "SCAN Flim");
    run(&mut ui, "DELETE FROM Film WHERE id = 5");
    assert!(tab(&mut ui).previewing());
    assert!(ui.app.history().ran().is_empty());
    // entered again it is sent, and answered
    ui.press(KeyCode::Enter);
    ended(&mut ui).await;
    assert_eq!(end(&ui), (How::Done, None));
    // and a scan is run to its end over two pages
    run(&mut ui, "  SCAN Film ");
    page(&mut ui, 3, false);
    assert_eq!(last(&ui).ended, None);
    page(&mut ui, 2, true);
    assert_eq!(end(&ui), (How::Done, Some(5)));
    let ran = ui.app.history().ran().to_vec();
    drop(ui);
    // the next UI has both, whole
    let mut ui = session(dir.path(), true).await;
    assert_eq!(ui.app.history().ran(), ran);
    assert_eq!(texts(ui.app.history()), ["DELETE FROM Film WHERE id = 5", "SCAN Film"]);
    assert!(ran.iter().all(|ran| (before..=history::now()).contains(&ran.at)));
    // and steps to them
    ui.press(KeyCode::Up);
    assert_eq!(boxed(&ui), "SCAN Film");
}

/// Each way a query can end is told apart
#[tokio::test]
async fn a_query_is_kept_with_how_it_ended() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut ui = session(dir.path(), false).await;
    // only the first line of why one was refused is kept, with the rows it had until then
    run(&mut ui, "SCAN Film");
    page(&mut ui, 2, false);
    let (id, alive) = (tab(&mut ui).id, tab(&mut ui).scan.alive.clone());
    ui.app.handle_scan_page(id, &alive, Err("no scans\nhere".to_owned()), ScanRead::default(), true);
    ui.app.handle_event(Event::FocusGained);
    assert_eq!(end(&ui), (How::Failed("no scans".to_owned()), Some(2)));
    // one cancelled keeps the rows it had
    run(&mut ui, "SCAN Film LIMIT 10");
    page(&mut ui, 4, false);
    ui.control('c');
    assert_eq!(end(&ui), (How::Stopped, Some(4)));
    // one whose tab runs another stops, and so does one whose tab runs what does not parse
    run(&mut ui, "SCAN Film LIMIT 11");
    run(&mut ui, "SCAN Film LIMIT 12");
    let ran = ui.app.history().ran();
    assert_eq!(ran[2].ended.as_ref().map(|ended| &ended.how), Some(&How::Stopped));
    run(&mut ui, "SCAN Flim");
    assert_eq!(end(&ui), (How::Stopped, None));
    // a write no longer waited for may have been applied
    run(&mut ui, "DELETE FROM Film WHERE id = 5");
    ui.press(KeyCode::Enter);
    ui.control('c');
    assert_eq!(end(&ui), (How::Unknown, None));
    // and one whose tab is closed is told of before the tab is gone
    ui.app.perform(Action::NewTab);
    run(&mut ui, "SCAN Film LIMIT 13");
    ui.app.perform(Action::CloseTab);
    assert_eq!(last(&ui).query, "SCAN Film LIMIT 13");
    assert_eq!(end(&ui), (How::Stopped, None));
}

/// A search finds a query by characters of it that are not together, and puts it in the box without running it
#[tokio::test]
async fn a_search_fills_the_box_with_what_it_matched() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut kept = open(dir.path());
    let queries = [
        "SELECT * FROM Film WHERE id = 1",
        "SCAN Film WHERE title = 'Dune'",
        "SCAN COUNT(*) FROM Film",
        "SCAN Film WHERE title = 'Alien'",
        "SCAN COUNT(*) FROM Film",
    ];
    queries.iter().for_each(|query| keep(&mut kept, query));
    drop(kept);
    let mut ui = session(dir.path(), true).await;
    fill(&mut ui, "SCAN Fi");
    ui.control('r');
    assert_eq!(ui.app.contexts(), [Context::HistorySearch]);
    // with nothing typed each is there once, the newest first
    let drawn = ui.drawn();
    assert!(drawn.contains("History (4 found)"), "{drawn}");
    let places = [queries[4], queries[3], queries[1], queries[0]].map(|query| drawn.find(query).expect(query));
    assert!(places.is_sorted(), "{drawn}");
    // letters of it in order, in either case
    "scndune".chars().for_each(|c| ui.press(KeyCode::Char(c)));
    let drawn = ui.drawn();
    assert!(drawn.contains("search: scndune"), "{drawn}");
    assert!(drawn.contains("History (1 found)"), "{drawn}");
    let ran = ui.app.history().ran().len();
    ui.press(KeyCode::Enter);
    assert_eq!(boxed(&ui), queries[1]);
    assert_eq!(ui.app.history().ran().len(), ran);
    assert!(ui.app.contexts().contains(&Context::QueryBox));
    // the box as it was is after the newest query
    (0..5).for_each(|_| ui.press(KeyCode::Down));
    assert_eq!(boxed(&ui), "SCAN Fi");
    // a search that is closed leaves the box alone
    ui.control('r');
    ui.press(KeyCode::Char('x'));
    ui.press(KeyCode::Esc);
    assert_eq!(boxed(&ui), "SCAN Fi");
    // what is pasted is searched for, a quote in it as itself
    ui.control('r');
    ui.app.handle_event(Event::Paste("'Alien'\n".to_owned()));
    ui.press(KeyCode::Enter);
    assert_eq!(boxed(&ui), queries[3]);
    // a search that finds nothing says so, and has nothing to put in the box
    ui.control('r');
    "zzz".chars().for_each(|c| ui.press(KeyCode::Char(c)));
    assert!(ui.drawn().contains("no query run matches this"));
    ui.press(KeyCode::Enter);
    assert_eq!(boxed(&ui), queries[3]);
}

/// The best match is first, whichever was run last, and the characters that are operators elsewhere are none here
#[test]
fn a_search_is_best_first() {
    let mut history = History::default();
    for query in ["SCAN Film", "SCAN Movie WHERE fxixlxm = 1", "SCAN Film WHERE title = '!^$'", "SELECT 1"] {
        keep(&mut history, query);
    }
    let found = |typed: &str| history.search(typed).into_iter().map(|ran| ran.query).collect::<Vec<_>>();
    assert_eq!(found("scan film").last().map(String::as_str), Some("SCAN Movie WHERE fxixlxm = 1"));
    assert_eq!(found("!^$"), ["SCAN Film WHERE title = '!^$'"]);
    assert_eq!(found("'!"), ["SCAN Film WHERE title = '!^$'"]);
    // a capital is held to
    assert_eq!(found("Movie").len(), 1);
    assert!(found("FILM").is_empty());
    // and the characters that matched are told by their place
    let mut places: Vec<u32> = history::matched("fm", "é Film").into_iter().collect();
    places.sort_unstable();
    assert_eq!(places, [2, 5]);
}

/// The search is drawn on a terminal of any size, following the cursor over more than it shows, and says why nothing is kept
#[tokio::test]
async fn a_search_is_drawn_at_any_size() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut ui = session(dir.path(), true).await;
    let mut history = History::default();
    (0..30).for_each(|number| keep(&mut history, &format!("SCAN Film LIMIT {number} -- {}", "é".repeat(200))));
    ui.app = App::new(ui.shoal.clone()).remembering(history);
    ui.control('r');
    assert!(ui.drawn().contains("kept only until shoalctl exits"), "{}", ui.drawn());
    (0..20).for_each(|_| ui.press(KeyCode::Down));
    assert!(ui.drawn().contains("LIMIT 9 "), "{}", ui.drawn());
    (0..90).for_each(|_| ui.press(KeyCode::Up));
    assert!(ui.drawn().contains("LIMIT 29 "));
    "é".repeat(3).chars().for_each(|c| ui.press(KeyCode::Char(c)));
    for (width, height) in [(1, 1), (3, 5), (12, 9), (31, 12), (80, 24), (400, 60)] {
        ui.terminal.backend_mut().resize(width, height);
        ui.drawn();
    }
}

/// The arrows step through the queries from an empty box and back to what was typed, a query run twice in a row once
#[tokio::test]
async fn the_arrows_step_through_the_queries() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut kept = open(dir.path());
    ["one", "two", "two", "three"].iter().for_each(|query| keep(&mut kept, query));
    drop(kept);
    let mut ui = session(dir.path(), true).await;
    // the menu is open over the empty box, and up is the history's all the same
    assert!(tab(&mut ui).completion.is_open());
    for older in ["three", "two", "one", "one"] {
        ui.press(KeyCode::Up);
        assert_eq!(boxed(&ui), older);
        assert!(!tab(&mut ui).completion.is_open());
    }
    for newer in ["two", "three", "", ""] {
        ui.press(KeyCode::Down);
        assert_eq!(boxed(&ui), newer);
    }
    // one that is edited is what was typed from then on
    ui.press(KeyCode::Up);
    ui.press(KeyCode::Backspace);
    tab(&mut ui).completion.close();
    ui.press(KeyCode::Up);
    assert_eq!(boxed(&ui), "three");
    ui.press(KeyCode::Down);
    assert_eq!(boxed(&ui), "thre");
    // one that is run again goes on from the newest, which it is
    fill(&mut ui, "SCAN Film");
    ui.press(KeyCode::Enter);
    ui.press(KeyCode::Up);
    assert_eq!(boxed(&ui), "three");
}

/// The menu keeps the arrows while a query is typed, and where there is no query to step to
#[tokio::test]
async fn the_menu_keeps_the_arrows_while_a_query_is_typed() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut ui = session(dir.path(), true).await;
    let chosen = |ui: &mut Session| tab(ui).completion.selected().map(|suggestion| suggestion.text.clone());
    // no query was run, so both move in the menu over the empty box
    let first = chosen(&mut ui);
    ui.press(KeyCode::Down);
    assert_ne!(chosen(&mut ui), first);
    ui.press(KeyCode::Up);
    assert_eq!(chosen(&mut ui), first);
    // one was, and a query is being typed
    run(&mut ui, "SCAN Film");
    ui.app.perform(Action::ClearQuery);
    "SELECT * FROM ".chars().for_each(|c| ui.press(KeyCode::Char(c)));
    assert!(tab(&mut ui).completion.is_open());
    ui.press(KeyCode::Up);
    assert_eq!(boxed(&ui), "SELECT * FROM ");
    // closed, the arrows are the history's
    ui.press(KeyCode::Esc);
    ui.press(KeyCode::Up);
    assert_eq!(boxed(&ui), "SCAN Film");
}

/// A cluster tab's line is an operation, which is neither kept nor has a history to step through or search
#[tokio::test]
async fn a_cluster_tab_has_no_history() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut kept = open(dir.path());
    keep(&mut kept, "SCAN Film");
    drop(kept);
    let mut ui = session(dir.path(), true).await;
    ui.app.perform(Action::OpenClusterTab);
    assert_eq!(tab(&mut ui).kind, TabKind::Cluster);
    ui.press(KeyCode::Up);
    assert_eq!(boxed(&ui), "");
    ui.control('r');
    assert_eq!(ui.app.contexts(), [Context::QueryBox]);
    "status".chars().for_each(|c| ui.press(KeyCode::Char(c)));
    ui.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)));
    assert_eq!(texts(ui.app.history()), ["SCAN Film"]);
}

/// Sessions that share a file lose none of each other's lines, whatever another opens and shortens it meanwhile
#[test]
fn sessions_that_share_a_file_lose_nothing() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut old = open(dir.path());
    (0..1_000).for_each(|number| keep(&mut old, &format!("old {number}")));
    drop(old);
    std::thread::scope(|scope| {
        for session in 0..3 {
            let dir = dir.path();
            scope.spawn(move || {
                let mut history = open(dir);
                (0..200).for_each(|number| keep(&mut history, &format!("new {session} {number}")));
            });
        }
        // each opening is over what it keeps, so each may put another file in this one's place
        for _ in 0..50 {
            drop(History::open_in(dir.path(), PROD, HistoryCap(700)));
        }
    });
    // every line of the three is there, in its session's own order, and with its end
    let history = open(dir.path());
    for session in 0..3 {
        let start = format!("new {session} ");
        let numbers: Vec<_> = history.ran().iter().filter_map(|ran| ran.query.strip_prefix(&start)).collect();
        assert_eq!(numbers, (0..200).map(|number| number.to_string()).collect::<Vec<_>>());
    }
    assert!(history.ran().iter().all(|ran| ran.ended.is_some()));
}

/// The newest are kept up to the number asked for, on disk as in memory, and a line that was cut short costs no other
#[test]
fn the_newest_queries_are_kept() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let path = PROD.file(dir.path());
    let mut history = History::open_in(dir.path(), PROD, HistoryCap(10));
    (0..25).for_each(|number| keep(&mut history, &format!("query {number}")));
    // a tenth more are held at most
    assert!((10..=11).contains(&history.ran().len()), "{}", history.ran().len());
    drop(history);
    // a session killed as it wrote leaves part of a line
    let mut lines = std::fs::read(&path).expect("the file is there");
    lines.extend_from_slice(b"{\"started\":{\"id\":");
    std::fs::write(&path, lines).expect("the file is ours");
    let mut history = open(dir.path());
    assert_eq!(history.ran().len(), 25);
    keep(&mut history, "after");
    drop(history);
    let history = History::open_in(dir.path(), PROD, HistoryCap(10));
    let newest: Vec<String> = (16..25).map(|number| format!("query {number}")).chain(["after".to_owned()]).collect();
    assert_eq!(texts(&history), newest);
    drop(history);
    // the file itself is no longer than that, two lines a query, and nobody else's to read
    let lines = std::fs::read_to_string(&path).expect("the file is there");
    assert_eq!(lines.lines().count(), 20);
    let mode = |path: &Path| std::fs::metadata(path).expect("it is there").permissions().mode() & 0o777;
    assert_eq!(mode(&path), 0o600);
    assert_eq!(mode(path.parent().expect("a directory")), 0o700);
}

/// Each inventory has its own, and one told to keep none writes nothing and keeps the session's own all the same
#[tokio::test]
async fn an_inventorys_history_is_its_own() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut prod = open(dir.path());
    keep(&mut prod, "SCAN Film");
    drop(prod);
    for other in [Place::Cluster("lab"), Place::Address("prod")] {
        assert!(History::open_in(dir.path(), other, HistoryCap::default()).ran().is_empty());
    }
    let none = tempfile::tempdir().expect("a temp dir");
    let mut ui = session(dir.path(), true).await;
    ui.app = App::new(ui.shoal.clone()).remembering(History::open_in(none.path(), PROD, HistoryCap(0)));
    run(&mut ui, "SCAN Film");
    assert_eq!(texts(ui.app.history()), ["SCAN Film"]);
    drop(ui);
    assert_eq!(std::fs::read_dir(none.path()).expect("a temp dir").count(), 0);
}

/// A state directory that cannot be written stops no UI, and the history says why it is kept nowhere
#[tokio::test]
async fn a_history_that_cannot_be_kept_stops_nothing() {
    let dir = tempfile::tempdir().expect("a temp dir");
    // a file where the directory would be, which stops even a superuser
    let state = dir.path().join("state");
    std::fs::write(&state, b"").expect("a temp dir takes a file");
    let mut ui = session(&state, true).await;
    let why = ui.app.history().place().expect_err("there is nowhere to keep it").to_owned();
    assert!(why.contains(&state.display().to_string()), "{why}");
    run(&mut ui, "SCAN Film");
    ui.app.perform(Action::ClearQuery);
    ui.press(KeyCode::Up);
    assert_eq!(boxed(&ui), "SCAN Film");
}

/// How long a key of a search and the opening of a full history take, printed for the docs
#[test]
#[ignore = "a measurement, run by hand in a release build"]
fn the_time_a_search_takes() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut history = open(dir.path());
    // each its own text, as long as a statement mostly is
    for number in 0..10_000 {
        keep(&mut history, &format!("SELECT * FROM MovieByKeyword WHERE keyword = 'word {number}' AND year = {} LIMIT 50", number % 90));
    }
    drop(history);
    let started = std::time::Instant::now();
    let history = open(dir.path());
    println!("opened {} in {:?}", history.ran().len(), started.elapsed());
    for typed in ["", "s", "sel", "movkey", "word 77 year", "zzz"] {
        let started = std::time::Instant::now();
        let found = history.search(typed).len();
        println!("{typed:?}: {found} found in {:?}", started.elapsed());
    }
}
