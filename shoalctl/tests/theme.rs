//! Tests that every screen is drawn in the colours it was drawn in before they came from a theme
//!
//! Each screen is held to a file under `tests/screens/`, written before [`shoalctl::theme`] was. A file has a line for each line of the
//! screen: its text, the foreground, background and modifiers of each part before it. What another run would draw otherwise is left
//! out of it: a number is `#`, a time's unit `t`, and blanks and rules are as long as one.
//!
//! `SHOALCTL_SCREENS=write` writes the files anew, for a look that was changed on purpose. Read their diff before committing it.

use crossterm::event::{Event, KeyCode};
use ratatui::backend::TestBackend;
use ratatui::buffer::{Buffer, Cell};
use ratatui::style::{Color, Modifier};
use ratatui::{Frame, Terminal};
use shoal::client::{LinkFacts, Shoal};
use shoal::shared::objects::Attributes;
use shoal::shared::protocol::object::ObjectOutcome;
use shoalctl::AppEvent;
use shoalctl::app::{App, Mode};
use shoalctl::components::{OCEAN, OTHERS, PageRead, ScanRead, StatusBar};
use shoalctl::guard::Access;
use shoalctl::history::{Event as Kept, History, Place};
use shoalctl::keymap::{Action, Preset};
use shoalctl::link::{Change, Link, Wire};
use shoalctl::log::{self, LogLevel};
use shoalctl::resume::{SessionCap, Sessions};
use shoalctl::saved::{Files, PROJECT_FILE};
use shoalctl::settings::Settings;
use shoalctl::notices::{LINGER, Of};
use shoalctl::theme::{Builtin, Choice, Depth, Role, Theme, Themes};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
use unicode_width::UnicodeWidthStr;

mod films;
mod shelf;
mod stats_node;
mod stub;

use films::{EditDbClient, Film, OVERVIEW, RUNTIME, SCORE, Session, TAGLINE, film};
use stub::Held;

/// The variable that has the files written, rather than held to
const WRITE: &str = "SHOALCTL_SCREENS";

/// Text as it is in every run: each number, time, blank and rule as one
///
/// # Arguments
///
/// * `text` - The text
fn settled(text: &str) -> String {
    let mut settled = String::new();
    let mut rest = text;
    while let Some(next) = rest.chars().next() {
        // a fingerprint, or as much of an id as is shown, which is another in every run
        let word = rest.find(|c: char| !c.is_ascii_hexdigit() && c != '-').unwrap_or(rest.len());
        let whole = !settled.ends_with(char::is_alphanumeric) && !rest[word..].starts_with(char::is_alphanumeric);
        if word >= 8 && whole && next != '-' {
            settled.push('#');
            rest = &rest[word..];
            continue;
        }
        // how much of the text goes on being the same thing
        let run = |same: fn(char) -> bool| rest.find(|c| !same(c)).unwrap_or(rest.len());
        let taken = match next {
            '0'..='9' => {
                settled.push('#');
                let taken = run(|c| c.is_ascii_digit() || matches!(c, '.' | ',' | ':'));
                // a time is in whichever unit it came to
                let after = rest[taken..].trim_start_matches(' ');
                let unit = ["ns", "µs", "ms", "s", "m", "h"].into_iter().find(|unit| {
                    after.strip_prefix(unit).is_some_and(|past| !past.starts_with(char::is_alphanumeric))
                });
                match unit {
                    Some(unit) => {
                        settled.push('t');
                        rest.len() - after.len() + unit.len()
                    }
                    None => taken,
                }
            }
            ' ' => {
                settled.push(' ');
                run(|c| c == ' ')
            }
            '─' => {
                settled.push('─');
                run(|c| c == '─')
            }
            // a spinner is at any of its marks, and a watch between two runs has one of its own
            '⠀'..='⣿' | '↻' => {
                settled.push('↻');
                next.len_utf8()
            }
            // a tab's emoji is picked at random
            _ if OCEAN.contains(&next) || OTHERS.contains(&next) => {
                settled.push(OCEAN[0]);
                next.len_utf8()
            }
            _ => {
                settled.push(next);
                next.len_utf8()
            }
        };
        rest = &rest[taken..];
    }
    settled
}

/// What a cell is drawn in, as a file has it, nothing for one drawn as the terminal draws text
///
/// # Arguments
///
/// * `cell` - The cell
fn look(cell: &Cell) -> String {
    let mut said = Vec::new();
    if cell.fg != Color::Reset {
        said.push(cell.fg.to_string());
    }
    if cell.bg != Color::Reset {
        said.push(format!("on {}", cell.bg));
    }
    if cell.modifier != Modifier::empty() {
        said.push(format!("{:?}", cell.modifier));
    }
    said.join(" ")
}

/// A screen as a file has it, a line a line
///
/// # Arguments
///
/// * `buffer` - What was drawn
fn written(buffer: &Buffer) -> String {
    let mut file = String::new();
    for line in buffer.content().chunks(usize::from(buffer.area.width)) {
        // the parts of the line that are drawn alike
        let mut parts: Vec<(String, String)> = Vec::new();
        for cell in line {
            let look = look(cell);
            match parts.last_mut() {
                Some((last, text)) if *last == look => text.push_str(cell.symbol()),
                _ => parts.push((look, cell.symbol().to_owned())),
            }
        }
        let parts: String = parts.iter().map(|(look, text)| format!("[{look}]{}", settled(text))).collect();
        file.push_str(parts.trim_end());
        file.push('\n');
    }
    file
}

/// Hold what is on a terminal to its file, or write that
///
/// # Arguments
///
/// * `terminal` - The terminal
/// * `name` - The file's name
fn shot(terminal: &Terminal<TestBackend>, name: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/screens").join(format!("{name}.txt"));
    let drawn = written(terminal.backend().buffer());
    if std::env::var(WRITE).is_ok_and(|asked| asked == "write") {
        std::fs::create_dir_all(path.parent().expect("a directory")).expect("the screens' directory");
        std::fs::write(&path, drawn).expect("the screen is written");
        return;
    }
    let held = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    // the first line that is not as it was says more than two whole screens do
    for (at, (was, is)) in held.lines().zip(drawn.lines()).enumerate() {
        assert_eq!(is, was, "{name}, line {}", at + 1);
    }
    assert_eq!(drawn.lines().count(), held.lines().count(), "{name} has other lines");
}

/// Draw a UI, and hold it to a file
///
/// # Arguments
///
/// * `ui` - The UI, which has an `app` and a `terminal`
/// * `name` - The file's name
macro_rules! shot {
    ($ui:expr, $name:expr) => {{
        $ui.terminal.draw(|frame| $ui.app.render(frame)).expect("failed to draw");
        shot(&$ui.terminal, $name);
    }};
}

/// Handle what is posted to a UI until its screen says something
///
/// # Arguments
///
/// * `ui` - The UI, which has an `app` and a `terminal`
/// * `says` - What it is to say
macro_rules! until {
    ($ui:expr, $says:expr) => {{
        let said = async {
            loop {
                $ui.terminal.draw(|frame| $ui.app.render(frame)).expect("failed to draw");
                if text(&$ui.terminal).contains($says) {
                    break;
                }
                // an idle UI is sent nothing, so it is given something to go round for
                $ui.app.events().send(AppEvent::Tick).await.expect("the loop is gone");
                $ui.app.step(&mut $ui.terminal).await.expect("failed to draw");
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        };
        let said = tokio::time::timeout(Duration::from_secs(20), said).await;
        assert!(said.is_ok(), "it never said {}:\n{}", $says, text(&$ui.terminal));
    }};
}

/// The text on a terminal
///
/// # Arguments
///
/// * `terminal` - The terminal
fn text(terminal: &Terminal<TestBackend>) -> String {
    let buffer = terminal.backend().buffer();
    let line = |cells: &[Cell]| cells.iter().map(Cell::symbol).collect::<String>() + "\n";
    buffer.content().chunks(usize::from(buffer.area.width)).map(line).collect()
}

/// A directory whose path is drawn alike in every run, emptied first
///
/// # Arguments
///
/// * `name` - What it is for
fn directory(name: &str) -> PathBuf {
    let path = PathBuf::from(format!("/tmp/shoalctl-screens-{}/{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).expect("a directory");
    path
}

/// Some films: one with a null and a document in it, and one no write of lands
fn some() -> Vec<Film> {
    let document = r#"{"cut": "final", "minutes": 170, "tags": [true, null]}"#;
    vec![
        film(1, "Heat"),
        Film { tagline: None, overview: document.to_owned(), ..film(2, "Ronin") },
        film(3, "Stale"),
        film(4, "Alien"),
    ]
}

/// A UI over those films, on a node that has them
async fn over_films() -> Session {
    Session::over(&some(), some(), true).await
}

/// Type some text a key at a time
///
/// # Arguments
///
/// * `ui` - The UI
/// * `text` - The text
fn typed(ui: &mut Session, text: &str) {
    text.chars().for_each(|c| ui.press(KeyCode::Char(c)));
}

/// Put a query in the box in the place of what is there, its menu closed
///
/// # Arguments
///
/// * `ui` - The UI
/// * `query` - The query
fn fill(ui: &mut Session, query: &str) {
    ui.app.perform(Action::FocusQuery);
    ui.app.perform(Action::ClearQuery);
    ui.app.handle_event(Event::Paste(query.to_owned()));
    ui.app.tabs.get_active_mut().expect("a tab").completion.close();
}

/// The cells of a grid: the cursor, a null, a selection, a sort, and the ways a row is shown beside them
#[tokio::test(flavor = "multi_thread")]
async fn rows_are_drawn_as_they_were() {
    let mut ui = over_films().await;
    ui.go(1, SCORE);
    shot!(ui, "grid");
    ui.app.perform(Action::SelectAll);
    shot!(ui, "grid-selected");
    ui.app.perform(Action::DropSelection);
    ui.go(2, TAGLINE);
    shot!(ui, "grid-on-a-null");
    ui.app.perform(Action::SortColumn);
    shot!(ui, "grid-sorted");
    ui.go(1, OVERVIEW);
    ui.app.perform(Action::ToggleDetail);
    // each row, the one that holds a document among them wherever the sort put it
    ui.app.perform(Action::GoToStart);
    for row in 1..=4 {
        shot!(ui, &format!("detail-{row}"));
        ui.app.perform(Action::MoveDown);
    }
    ui.app.perform(Action::SelectRow);
    shot!(ui, "detail-selected");
    ui.app.perform(Action::DropSelection);
    ui.app.perform(Action::ToggleExpanded);
    shot!(ui, "expanded");
    ui.app.perform(Action::ToggleHistogram);
    shot!(ui, "histogram");
    ui.app.perform(Action::ToggleRoute);
    shot!(ui, "route-standalone");
}

/// Edits: typed, wrong, staged, previewed, sent and refused
#[tokio::test(flavor = "multi_thread")]
async fn edits_are_drawn_as_they_were() {
    let mut ui = over_films().await;
    ui.type_in(1, SCORE, "11");
    shot!(ui, "edit-typed");
    typed(&mut ui, "x");
    shot!(ui, "edit-wrong");
    ui.press(KeyCode::Esc);
    ui.edit(1, SCORE, "11");
    ui.edit(3, SCORE, "12");
    shot!(ui, "edits-staged");
    // with the cursor off them, and with them shown whole
    ui.go(2, RUNTIME);
    shot!(ui, "edits-staged-beside");
    ui.go(1, SCORE);
    ui.app.perform(Action::ToggleExpanded);
    shot!(ui, "edits-staged-expanded");
    ui.app.perform(Action::ToggleExpanded);
    ui.app.perform(Action::CommitEdits);
    shot!(ui, "edits-previewed");
    ui.app.perform(Action::SendPreviewed);
    ui.settled().await;
    shot!(ui, "edits-answered");
    ui.go(3, SCORE);
    shot!(ui, "edit-refused");
    // a key cell says why it is locked
    ui.go(1, 0);
    ui.press(KeyCode::Char('i'));
    shot!(ui, "edit-locked");
}

/// Deletes of rows: previewed, one landed and one refused, and what is said of each
#[tokio::test(flavor = "multi_thread")]
async fn deletes_are_drawn_as_they_were() {
    let mut ui = over_films().await;
    ui.app.perform(Action::SelectAll);
    ui.app.perform(Action::DeleteRows);
    shot!(ui, "deletes-previewed");
    ui.app.perform(Action::SendPreviewed);
    let answered = async {
        while ui.app.tabs.tabs[0].elapsed().is_some() {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(films::PATIENCE, answered).await.expect("the node never answered");
    shot!(ui, "deletes-answered");
    ui.app.perform(Action::DropSelection);
    ui.go(1, SCORE);
    shot!(ui, "deletes-beside");
    ui.go(3, SCORE);
    shot!(ui, "delete-refused");
    ui.app.perform(Action::ToggleExpanded);
    shot!(ui, "deletes-expanded");
}

/// A row being filled in: with nothing typed, a wrong value, a null, a replace, and the insert it is previewed as
#[tokio::test(flavor = "multi_thread")]
async fn a_form_is_drawn_as_it_was() {
    let mut ui = over_films().await;
    ui.press(KeyCode::Char('o'));
    shot!(ui, "form");
    ui.press(KeyCode::Enter);
    shot!(ui, "form-incomplete");
    typed(&mut ui, "9x");
    shot!(ui, "form-wrong");
    ui.press(KeyCode::Tab);
    shot!(ui, "form-wrong-beside");
    ui.press(KeyCode::BackTab);
    ui.press(KeyCode::Backspace);
    for value in ["Alien", "In space", "8", "", "117"] {
        ui.press(KeyCode::Tab);
        // the tagline is the one that may be null
        if value.is_empty() {
            ui.control('n');
        }
        typed(&mut ui, value);
    }
    ui.control('r');
    shot!(ui, "form-filled");
    ui.control('r');
    ui.press(KeyCode::Enter);
    shot!(ui, "form-previewed");
}

/// The query box: its menu, its hints, an error in it, several lines, and a write it previews
#[tokio::test(flavor = "multi_thread")]
async fn the_query_box_is_drawn_as_it_was() {
    let mut ui = over_films().await;
    ui.app.perform(Action::FocusQuery);
    ui.app.perform(Action::ClearQuery);
    typed(&mut ui, "S");
    shot!(ui, "completions");
    ui.press(KeyCode::Down);
    shot!(ui, "completions-chosen");
    ui.app.perform(Action::ClearQuery);
    typed(&mut ui, "SELECT * FROM Film WHERE ");
    shot!(ui, "completions-of-fields");
    // a mistake found as it is typed, judged here as the loop would once the pause is over
    fill(&mut ui, "SELECT * FROM Flim WHERE id = 1");
    let (tab, now) = (&mut ui.app.tabs.tabs[0], std::time::Instant::now());
    tab.diagnosis.follow(&tab.query, tab.query_cursor, now);
    tab.diagnosis.timed_out::<films::EditDbClient>(now + shoalctl::components::PAUSE);
    shot!(ui, "query-mistaken");
    fill(&mut ui, "SELECT * FROM Film\nWHERE titel = 'Heat'");
    ui.press(KeyCode::Enter);
    shot!(ui, "query-refused");
    fill(&mut ui, "INSERT INTO Film (id, title, overview, score, runtime) VALUES (9, 'Alien', 'x', 8, 117)");
    ui.press(KeyCode::Enter);
    shot!(ui, "write-previewed");
    ui.press(KeyCode::Esc);
    fill(&mut ui, "SET LEVEL one");
    ui.press(KeyCode::Enter);
    shot!(ui, "session-set");
    fill(&mut ui, "EXPLAIN SELECT * FROM Film WHERE id = 1");
    ui.press(KeyCode::Enter);
    shot!(ui, "explained");
}

/// What is opened over the UI: the menu, the keys that could come next, the palette, and the history's search
#[tokio::test(flavor = "multi_thread")]
async fn what_is_opened_over_it_is_drawn_as_it_was() {
    let mut ui = over_films().await;
    ui.app.perform(Action::OpenMenu);
    shot!(ui, "menu");
    ui.press(KeyCode::Down);
    shot!(ui, "menu-second");
    ui.press(KeyCode::Esc);
    ui.press(KeyCode::Char(' '));
    shot!(ui, "keys-pending");
    ui.press(KeyCode::Esc);
    ui.app.perform(Action::ShowKeys);
    shot!(ui, "keys");
    typed(&mut ui, "sort");
    shot!(ui, "keys-found");
    ui.press(KeyCode::Esc);
    ui.app.perform(Action::OpenPalette);
    shot!(ui, "palette");
    typed(&mut ui, "screen");
    shot!(ui, "palette-not-from-here");
    ui.press(KeyCode::Esc);
    // the name of the tab, typed over the rows
    ui.app.perform(Action::RenameTab);
    typed(&mut ui, "mine");
    shot!(ui, "rename");
    ui.press(KeyCode::Esc);
    // a history, with nothing typed, a match and none
    let mut history = History::default();
    for query in ["SELECT * FROM Film WHERE id = 1", "SCAN Film WHERE title = 'Dune'", "SCAN COUNT(*) FROM Film"] {
        history.keep(ran(query));
    }
    ui.app = App::new(ui.shoal.clone()).remembering(history);
    ui.control('r');
    shot!(ui, "history");
    typed(&mut ui, "scndune");
    shot!(ui, "history-matched");
    typed(&mut ui, "zzz");
    shot!(ui, "history-none");
}

/// A query as the history keeps one it was told was run
///
/// # Arguments
///
/// * `query` - The query
fn ran(query: &str) -> Kept {
    Kept::Started { id: uuid::Uuid::now_v7(), at: shoalctl::history::now(), query: query.to_owned() }
}

/// The saved queries, one of them broken and one about to be deleted, and the prompt that saves one
#[tokio::test(flavor = "multi_thread")]
async fn saved_queries_are_drawn_as_they_were() {
    let (state, project) = (directory("saved-state"), directory("saved-project"));
    std::fs::write(project.join("Cargo.toml"), "").expect("the project is written");
    std::fs::write(project.join(PROJECT_FILE), "all: SCAN Film\nbroken: SELEC\n").expect("its queries are written");
    let files = Files::open_in(&state, Place::Cluster("prod"), &project);
    let mut ui = over_films().await;
    ui.app = App::new(ui.shoal.clone()).saving(files);
    ui.control('o');
    until!(ui, "Saved queries (2 found");
    shot!(ui, "saved");
    ui.press(KeyCode::Down);
    shot!(ui, "saved-broken");
    ui.control('d');
    shot!(ui, "saved-deleting");
    typed(&mut ui, "zzz");
    shot!(ui, "saved-none");
    ui.press(KeyCode::Esc);
    // the prompt: as it opens, with no name, over a name that is taken, and once it is saved
    fill(&mut ui, "SCAN Film LIMIT 5");
    ui.control('s');
    shot!(ui, "save");
    ui.press(KeyCode::Enter);
    shot!(ui, "save-refused");
    ui.press(KeyCode::Tab);
    typed(&mut ui, "all");
    ui.press(KeyCode::Enter);
    until!(ui, "taken by");
    shot!(ui, "save-taken");
    ui.press(KeyCode::Enter);
    until!(ui, "saved in");
    shot!(ui, "save-saved");
    // a file that cannot be read is said over the list
    std::fs::write(project.join(PROJECT_FILE), "all: [\n").expect("its queries are written");
    ui.control('o');
    until!(ui, "Saved queries (0 found");
    shot!(ui, "saved-unread");
}

/// The sessions kept, and one being described and deleted
#[tokio::test(flavor = "multi_thread")]
async fn sessions_are_drawn_as_they_were() {
    let state = directory("sessions");
    let sessions = Sessions::open_in(&state, Place::Cluster("prod"), SessionCap::default());
    for query in ["SCAN Film LIMIT 5", "SCAN Film WHERE title = 'Heat'"] {
        let mut ui = over_films().await;
        ui.app = App::new(ui.shoal.clone()).keeping(sessions.clone(), None);
        fill(&mut ui, query);
        ui.app.events().send(AppEvent::Terminal(Event::FocusGained)).await.expect("the loop is gone");
        ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        assert!(ui.app.kept().is_some());
    }
    let mut ui = over_films().await;
    ui.app = App::new(ui.shoal.clone()).keeping(sessions, None);
    ui.app.perform(Action::OpenSessions);
    until!(ui, "Sessions (2 found");
    shot!(ui, "sessions");
    ui.press(KeyCode::Down);
    shot!(ui, "sessions-second");
    ui.control('e');
    shot!(ui, "session-described");
    ui.press(KeyCode::Esc);
    ui.control('d');
    shot!(ui, "session-deleting");
    typed(&mut ui, "zzz");
    shot!(ui, "sessions-none");
}

/// The schema's sidebar with the keys and without them, an entry unfolded in it
#[tokio::test(flavor = "multi_thread")]
async fn the_sidebar_is_drawn_as_it_was() {
    let mut ui = over_films().await;
    ui.app.perform(Action::ToggleSidebar);
    ui.app.sidebar_focused = true;
    shot!(ui, "sidebar");
    ui.press(KeyCode::Right);
    shot!(ui, "sidebar-unfolded");
    ui.press(KeyCode::Down);
    shot!(ui, "sidebar-on-a-column");
    typed(&mut ui, "tit");
    shot!(ui, "sidebar-filtered");
    ui.press(KeyCode::Esc);
    ui.app.perform(Action::LeaveSidebar);
    shot!(ui, "sidebar-left");
}

/// Two results compared in two panes, by their cells and with their rows shown whole
#[tokio::test(flavor = "multi_thread")]
async fn a_compare_is_drawn_as_it_was() {
    let mut ui = over_films().await;
    // a pane is split by the size it was drawn at
    ui.drawn();
    ui.app.perform(Action::SplitBeside);
    // one is gone, one came and one has another score
    let row = |film: &Film| {
        let tagline = film.tagline.as_ref().map_or("None".to_owned(), |tagline| format!("Some({tagline:?})"));
        let (title, overview) = (format!("{:?}", film.title), format!("{:?}", film.overview));
        vec![film.id.to_string(), title, overview, film.score.to_string(), tagline, film.runtime.to_string()]
    };
    let mut other: Vec<_> = some().iter().skip(1).chain([&film(5, "Dune")]).map(row).collect();
    other[1][SCORE] = "9".to_owned();
    let active = ui.app.tabs.active;
    ui.app.tabs.tabs[active].show_rows("Film", &["id", "title", "overview", "score", "tagline", "runtime"], other);
    shot!(ui, "split");
    ui.app.perform(Action::CompareResults);
    shot!(ui, "compared");
    ui.go(2, 0);
    ui.app.perform(Action::ToggleExpanded);
    shot!(ui, "compared-expanded");
}

/// A watched query: what changed and what came, what is gone, and a run that failed
#[tokio::test(flavor = "multi_thread")]
async fn a_watch_is_drawn_as_it_was() {
    let mut ui = over_films().await;
    let ids: Vec<String> = (1..=5).map(|number| film(number, "").id.to_string()).collect();
    fill(&mut ui, &format!("WATCH 300ms SELECT * FROM Film WHERE id IN ({})", ids.join(", ")));
    ui.press(KeyCode::Enter);
    ui.app.query_focused = false;
    until!(ui, "run 1");
    {
        // the node's rows as the next run finds them
        let mut rows = ui.node.rows.lock().unwrap();
        rows[0].score = 8_642;
        rows.push(film(5, "Dune"));
    }
    until!(ui, "8642");
    shot!(ui, "watch-changed");
    ui.node.rows.lock().unwrap().truncate(3);
    until!(ui, "gone");
    shot!(ui, "watch-gone");
    ui.node.refuses_gets.store(true, Ordering::SeqCst);
    until!(ui, "the last run failed");
    shot!(ui, "watch-failed");
}

/// A script that writes, previewed, then what it came to
#[tokio::test(flavor = "multi_thread")]
async fn a_script_is_drawn_as_it_was() {
    let path = directory("script").join("films.shql");
    let insert = |id: u64| {
        format!("INSERT INTO Film (id, title, overview, score, runtime) VALUES ({id}, 'Alien', 'x', 8, 117) IF NOT EXISTS;\n")
    };
    std::fs::write(&path, insert(9) + &insert(9)).expect("a file");
    let mut ui = over_films().await;
    fill(&mut ui, &format!("SOURCE '{}'", path.display()));
    ui.press(KeyCode::Enter);
    until!(ui, "preview: Enter submits");
    shot!(ui, "script-previewed");
    ui.press(KeyCode::Enter);
    until!(ui, "Results (failed)");
    shot!(ui, "script-failed");
}

/// Scans that ended in a tab not shown: the notice of each, and the marks of their tabs
#[tokio::test(flavor = "multi_thread")]
async fn notices_and_tabs_are_drawn_as_they_were() {
    // one is read whole, one waits for its reader and one is refused its first page
    for (name, statement, refused) in [("done", "SCAN Book LIMIT 5", 0), ("paused", "SCAN Book", 0), ("failed", "SCAN Book", 1)] {
        let mut ui = shelf::Screen::over(2_000).await;
        ui.node.answers.forget_permits(Semaphore::MAX_PERMITS);
        ui.node.refuses.store(refused, Ordering::SeqCst);
        ui.app.query_focused = true;
        ui.tab().query = statement.to_owned();
        ui.tab().query_cursor = statement.len();
        ui.tab().completion.close();
        ui.press(KeyCode::Enter);
        // a running tab is drawn alike however its scan will end
        if name == "done" {
            shot!(ui, "tab-running");
        }
        ui.app.perform(Action::NewTab);
        ui.app.query_focused = false;
        if name == "done" {
            shot!(ui, "tab-running-unseen");
        }
        ui.node.answers.add_permits(Semaphore::MAX_PERMITS / 2);
        while ui.app.notices.is_empty() {
            let stepped = tokio::time::timeout(shelf::PATIENCE, ui.app.step(&mut ui.terminal)).await;
            stepped.expect("no notice came").expect("failed to draw");
        }
        shot!(ui, &format!("notice-{name}"));
    }
}

/// Where rows are exported to, a path that cannot be, and an export that ended and one that failed
#[tokio::test(flavor = "multi_thread")]
async fn exports_are_drawn_as_they_were() {
    let dir = directory("exports");
    let mut ui = shelf::Screen::over(1_000).await;
    ui.run("SCAN Book LIMIT 20").await;
    shot!(ui, "scan-ended");
    ui.type_target(dir.join("books.csv").to_str().expect("a path of text"));
    shot!(ui, "export-prompt");
    ui.press(KeyCode::Enter);
    ui.ended().await;
    shot!(ui, "export-ended");
    // the same path is there now
    ui.type_target(dir.join("books.csv").to_str().expect("a path of text"));
    ui.press(KeyCode::Enter);
    shot!(ui, "export-refused");
}

/// A bucket's tree, its marks, and an object beside it of each kind that is told apart
#[tokio::test(flavor = "multi_thread")]
async fn objects_are_drawn_as_they_were() {
    let attributes = Attributes {
        content_type: "text/plain".to_owned(),
        content_encoding: "identity".to_owned(),
        cache_control: "max-age=60".to_owned(),
        user: vec![("author".to_owned(), "mann".to_owned())],
        tags: vec![("genre".to_owned(), "crime".to_owned())],
    };
    let objects = vec![
        ("a.json", Held::of("application/json", br#"{"title":"Heat","year":1995,"cast":["Pacino",null]}"#)),
        ("b.txt", Held { attributes, ..Held::of("", b"some text") }),
        ("c.bin", Held::of("", &(0..=255).collect::<Vec<u8>>())),
        ("d", Held::of("", b"")),
        ("e.png", Held::of("image/png", b"\x89PNG\r\n\x1a\nnot one")),
        ("f/g", Held::of("", b"abc")),
    ];
    let mut ui = stub::Screen::browsing(Preset::Vim, (170, 44), objects).await;
    shot!(ui, "bucket");
    ui.keys("xjx");
    shot!(ui, "bucket-marked");
    ui.keys("X");
    ui.app.perform(Action::GoToStart);
    (0..10).for_each(|_| ui.press(KeyCode::Up));
    // past the directory, then each object below it opened
    ui.press(KeyCode::Down);
    for name in ["first", "second", "third", "fourth", "fifth"] {
        ui.open().await;
        shot!(ui, &format!("object-{name}"));
        ui.press(KeyCode::Esc);
        ui.press(KeyCode::Down);
    }
    shot!(ui, "bucket-last");
    // one that is refused, and one that is waited for
    ui.press(KeyCode::Up);
    ui.node.lock().unwrap().refuses = Some(ObjectOutcome::NotFound);
    ui.open().await;
    shot!(ui, "object-refused");
    ui.press(KeyCode::Esc);
    ui.node.lock().unwrap().silent = true;
    ui.press(KeyCode::Enter);
    shot!(ui, "object-waited-for");
}

/// Uploads, downloads and deletes of objects: what asks for each, what previews it and what it came to
#[tokio::test(flavor = "multi_thread")]
async fn transfers_are_drawn_as_they_were() {
    let (from, to) = (directory("uploads"), directory("downloads"));
    std::fs::write(from.join("a"), "new").expect("a file");
    std::fs::write(from.join("b"), "other").expect("a file");
    let objects = vec![("a", Held::of("", b"abc")), ("b", Held::of("", b"abcd")), ("c", Held::of("", b"abcde"))];
    let mut ui = stub::Screen::browsing(Preset::Vim, (170, 44), objects).await;
    ui.keys("U");
    shot!(ui, "upload-prompt");
    ui.keys("/nowhere/at/all");
    ui.press(KeyCode::Enter);
    until!(ui, "No such file");
    shot!(ui, "upload-refused");
    ui.press(KeyCode::Esc);
    ui.keys("U");
    ui.keys(from.join("a").to_str().expect("a path of text"));
    ui.press(KeyCode::Enter);
    until!(ui, "preview:");
    shot!(ui, "upload-previewed");
    ui.app.perform(Action::ToggleReplace);
    shot!(ui, "upload-previewed-replacing");
    ui.press(KeyCode::Enter);
    until!(ui, "uploaded");
    shot!(ui, "upload-ended");
    // a download part way, then ended, then of a file that is there
    ui.keys("D");
    shot!(ui, "download-prompt");
    ui.press(KeyCode::End);
    (0..200).for_each(|_| ui.press(KeyCode::Backspace));
    ui.keys(to.join("a").to_str().expect("a path of text"));
    ui.node.lock().unwrap().holds_from = Some(0);
    ui.press(KeyCode::Enter);
    shot!(ui, "download-running");
    ui.node.lock().unwrap().holds_from = None;
    until!(ui, "downloaded");
    shot!(ui, "download-ended");
    ui.keys("D");
    ui.press(KeyCode::End);
    (0..200).for_each(|_| ui.press(KeyCode::Backspace));
    shot!(ui, "download-no-path");
    ui.press(KeyCode::Enter);
    shot!(ui, "download-refused");
    ui.press(KeyCode::Esc);
    // a delete one path of which is refused
    ui.node.lock().unwrap().refuses_paths.insert("b".to_owned(), ObjectOutcome::NotFound);
    ui.keys("xjxd");
    shot!(ui, "delete-previewed");
    ui.press(KeyCode::Enter);
    until!(ui, "deleted");
    shot!(ui, "delete-ended");
}

/// The log's lines, by their level
#[tokio::test(flavor = "multi_thread")]
async fn the_log_is_drawn_as_it_was() {
    let level = LogLevel::try_from("debug".to_owned()).expect("a level");
    let (subscriber, log) = log::open(Err("a test".to_owned()), level);
    tracing::dispatcher::with_default(&subscriber, || {
        // the client's own target, which is what is kept
        tracing::event!(target: "shoal_client", tracing::Level::INFO, "a line");
        tracing::event!(target: "shoal_client", tracing::Level::WARN, "a warning");
        tracing::event!(target: "shoal_client", tracing::Level::ERROR, "an error");
        tracing::event!(target: "shoal_client", tracing::Level::DEBUG, "a detail");
    });
    let mut ui = over_films().await;
    ui.app = App::new(ui.shoal.clone()).logged(log.lines());
    ui.app.perform(Action::OpenLogTab);
    shot!(ui, "log");
}

/// The stats tab, whose border alone is this crate's
#[tokio::test(flavor = "multi_thread")]
async fn the_stats_tab_is_drawn_as_it_was() {
    // a node that says nothing, so its tab waits for as long as it is drawn
    let mut ui = over_films().await;
    ui.app.perform(Action::OpenStatsTab);
    shot!(ui, "stats");
}

/// Where a row of a cluster of three is read, and the pages of a scan by the member that answered them
#[tokio::test(flavor = "multi_thread")]
async fn a_route_is_drawn_as_it_was() {
    let addrs = ["10.0.0.1:12000", "10.0.0.2:12000", "10.0.0.3:12000"];
    let id = |at: usize| stats_node::id(at as u128 + 1);
    let members: Vec<_> = addrs
        .iter()
        .enumerate()
        .map(|(at, addr)| {
            serde_json::json!({
                "node": id(at), "client": addr, "data": addr, "control": addr, "shards": 1, "role": "voter",
                "health": "up", "phase": "member", "state": "up", "incarnation": 1, "shards_failed": []
            })
        })
        .collect();
    let frame = serde_json::json!({
        "cluster": uuid::Uuid::from_u128(9), "version": 7, "leader": id(0), "members": members,
        "placement": [id(0), id(1), id(2)], "desired_rf": 2, "active_rf": 2, "write_consistency": "one",
        "read_consistency": "one", "tables": []
    });
    let mut topology: shoal::shared::protocol::admin::TopologyFrame = serde_json::from_value(frame).expect("a topology");
    topology.tables = vec![("Film".to_owned(), shoal::shared::identity::TableId::of("Film"))];
    let node = stats_node::Node { topology: Some(topology), ..stats_node::Node::default() };
    let (_node, addr) = stats_node::start::<EditDbClient>(node).await;
    let shoal = Shoal::<EditDbClient>::new(&addr).await.expect("failed to connect");
    tokio::time::timeout(films::PATIENCE, shoal.topology_changed(0)).await.expect("no topology came").expect("a topology");
    let mut ui = over_films().await;
    ui.reopen(App::new(Arc::new(shoal)));
    // two pages of two members
    let start = Instant::now();
    let page = |at: usize, rows: u64, finished: std::ops::Range<u16>| PageRead {
        node: addrs[at].to_owned(),
        sent: start,
        answered: start + Duration::from_millis(5),
        rows,
        bytes: rows * 100,
        tablets: Some((finished.start, finished.end - 1)),
        finished: finished.collect(),
    };
    let pages = vec![page(0, 3, 0..1_024), page(1, 1, 1_024..2_048)];
    ui.app.tabs.tabs[0].scan.take(ScanRead { pages, refused: None });
    ui.app.perform(Action::ToggleRoute);
    shot!(ui, "route");
}

/// Hold every cell of a screen to one colour, or to the terminal's own
///
/// # Arguments
///
/// * `terminal` - The terminal
/// * `colour` - The colour
/// * `what` - What is drawn on it
fn only(terminal: &Terminal<TestBackend>, colour: Color, what: &str) {
    let buffer = terminal.backend().buffer();
    let mut drawn = 0;
    for (at, cell) in buffer.content().iter().enumerate() {
        for found in [cell.fg, cell.bg].into_iter().filter(|found| *found != Color::Reset) {
            assert_eq!(found, colour, "{what}: {:?} at {:?}", cell.symbol(), buffer.pos_of(at));
            drawn += 1;
        }
    }
    assert!(drawn > 100, "{what} is hardly drawn");
}

/// A theme changed while the UI runs is what everything is drawn in at the next frame, with nothing left in a colour of the last
#[tokio::test(flavor = "multi_thread")]
async fn a_theme_is_taken_up_at_the_next_frame() {
    let one = Color::Rgb(1, 2, 3);
    let theme = Role::ALL.into_iter().fold(Theme::default(), |theme, role| theme.with(role, one));
    // each drawn in the usual theme first, so that whatever keeps a colour has one to keep
    let mut ui = over_films().await;
    let shown = [Action::ToggleDetail, Action::ToggleExpanded, Action::ToggleHistogram, Action::OpenMenu, Action::OpenPalette];
    for action in shown {
        ui.app.theme = Theme::default();
        ui.app.perform(action);
        ui.drawn();
        ui.app.theme = theme.clone();
        ui.drawn();
        only(&ui.terminal, one, action.name());
        // what is over the rows is closed for the next
        ui.press(KeyCode::Esc);
    }
    // an object's description is laid out once, and kept until its pane is another width
    let objects = vec![("a.json", Held::of("application/json", br#"{"title":"Heat","year":1995}"#))];
    let mut ui = stub::Screen::browsing(Preset::Vim, (170, 44), objects).await;
    ui.open().await;
    ui.terminal.draw(|frame| ui.app.render(frame)).expect("failed to draw");
    ui.app.theme = theme;
    ui.terminal.draw(|frame| ui.app.render(frame)).expect("failed to draw");
    only(&ui.terminal, one, "an object");
}

/// Hold every cell of a screen to the colours of a theme, none of them the terminal's own
///
/// # Arguments
///
/// * `terminal` - The terminal
/// * `theme` - The theme
/// * `what` - What is drawn on it
fn within(terminal: &Terminal<TestBackend>, theme: Builtin, what: &str) {
    drawn_in(terminal, &theme.theme(), &format!("{what} in {}", theme.name()));
}

/// Hold every cell of a screen to the colours of any theme, a user's own among them
///
/// # Arguments
///
/// * `terminal` - The screen
/// * `theme` - The theme
/// * `what` - What the screen is, for a failure to name
fn drawn_in(terminal: &Terminal<TestBackend>, theme: &Theme, what: &str) {
    let colours = Role::ALL.map(|role| theme.colour(role));
    let buffer = terminal.backend().buffer();
    for (at, cell) in buffer.content().iter().enumerate() {
        // the second half of a wide character is the terminal's to draw, and is never sent to it
        if at > 0 && UnicodeWidthStr::width(buffer.content()[at - 1].symbol()) > 1 {
            continue;
        }
        for found in [cell.fg, cell.bg] {
            assert!(colours.contains(&found), "{what}: {found} of {:?} at {:?}", cell.symbol(), buffer.pos_of(at));
        }
    }
}

/// Every tab is drawn whole in the theme its list is on, at the next frame, and in the one there was once that is left
#[tokio::test(flavor = "multi_thread")]
async fn a_theme_is_taken_up_from_the_list() {
    // rows, a copy of them beside them, the log and the stats, each drawn in the first theme before any other
    let mut ui = over_films().await;
    ui.drawn();
    ui.app.perform(Action::SplitBeside);
    ui.app.perform(Action::OpenLogTab);
    ui.app.perform(Action::OpenStatsTab);
    let tabs = ui.app.tabs.tabs.len();
    assert_eq!(tabs, 4);
    for _ in 0..tabs {
        ui.app.perform(Action::NextTab);
        ui.drawn();
    }
    let mut before = Builtin::Dark;
    for theme in Builtin::ALL.into_iter().skip(1) {
        // the list opens on the theme there is, and the next is under the cursor after one key
        typed(&mut ui, " a");
        ui.press(KeyCode::Down);
        let drawn = ui.drawn();
        assert!(drawn.contains("Themes (10 found)"), "{drawn}");
        within(&ui.terminal, theme, "the list");
        // left, it is as it was
        ui.press(KeyCode::Esc);
        ui.drawn();
        assert_eq!(ui.app.theme, before.theme(), "{} was not put back", before.name());
        typed(&mut ui, " a");
        ui.press(KeyCode::Down);
        ui.press(KeyCode::Enter);
        for _ in 0..tabs {
            ui.app.perform(Action::NextTab);
            ui.drawn();
            within(&ui.terminal, theme, &format!("tab {}", ui.app.tabs.active));
        }
        before = theme;
    }
    // what is typed finds one, and with none found it is the one that is kept
    typed(&mut ui, " adracula");
    ui.drawn();
    within(&ui.terminal, Builtin::Dracula, "the list");
    typed(&mut ui, "zzz");
    ui.press(KeyCode::Enter);
    ui.drawn();
    within(&ui.terminal, before, "a list with nothing in it");
}

/// The list as it opens and with a theme come to, a light screen, and one in no colour
#[tokio::test(flavor = "multi_thread")]
async fn themes_are_drawn_as_they_are() {
    let mut ui = over_films().await;
    ui.app.perform(Action::OpenThemes);
    shot!(ui, "themes");
    typed(&mut ui, "latte");
    shot!(ui, "themes-latte");
    let light = Settings { theme: Builtin::Light.into(), ..Settings::default() };
    ui.reopen(App::with_settings(ui.shoal.clone(), light));
    ui.app.perform(Action::SelectRow);
    shot!(ui, "theme-light");
    let app = App::new(ui.shoal.clone()).at_depth(Depth::None);
    ui.reopen(app);
    ui.app.perform(Action::SelectRow);
    shot!(ui, "theme-none");
    ui.app.perform(Action::OpenThemes);
    shot!(ui, "themes-none");
}

/// A UI over some films in a user's own theme, whose files are followed as they are while it runs
///
/// # Arguments
///
/// * `dir` - The directory of the themes
async fn in_prod(dir: &Path) -> Session {
    let mut ui = over_films().await;
    let settings = Settings { theme: Choice::Own("prod".to_owned()), ..Settings::default() };
    ui.reopen(App::with_settings(ui.shoal.clone(), settings).wearing(Themes::read(dir)));
    ui.app.follow_themes();
    ui.drawn();
    ui
}

/// Run a UI until it is drawn in a theme, and hand back how long that took
///
/// # Arguments
///
/// * `ui` - The UI
/// * `theme` - The theme every colour of the screen is to be of
async fn until_drawn(ui: &mut Session, theme: &Theme) -> Duration {
    let since = Instant::now();
    let stepping = async {
        while ui.app.theme != *theme {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(Duration::from_secs(10), stepping).await.expect("the theme was never taken up");
    let took = since.elapsed();
    // the frame that took it up is drawn in it whole
    drawn_in(&ui.terminal, theme, "the frame that took it up");
    took
}

/// A theme's file that is saved is what everything is drawn in within a second, written in its place or renamed over it
#[tokio::test(flavor = "multi_thread")]
async fn a_saved_theme_is_drawn_within_a_second() {
    let home = tempfile::tempdir().expect("a directory");
    let path = home.path().join("prod.yaml");
    std::fs::write(&path, "extends: nord").expect("a theme");
    let mut ui = in_prod(home.path()).await;
    assert_eq!(ui.app.theme, Builtin::Nord.theme());
    for (at, base) in [Builtin::Dracula, Builtin::Light, Builtin::GruvboxDark, Builtin::Nord].into_iter().enumerate() {
        let text = format!("extends: {}\nroles: {{header: \"#0102{at:02}\"}}", base.name());
        // as one editor saves, then as another does
        if at % 2 == 0 {
            std::fs::write(&path, text).expect("a save");
        } else {
            std::fs::write(home.path().join("prod.yaml~"), text).expect("a save");
            std::fs::rename(home.path().join("prod.yaml~"), &path).expect("a save");
        }
        let hex = u8::from_str_radix(&format!("{at:02}"), 16).expect("a byte");
        let took = until_drawn(&mut ui, &base.theme().with(Role::Header, Color::Rgb(1, 2, hex))).await;
        assert!(took < Duration::from_secs(1), "{} took {took:?}", base.name());
    }
    assert!(ui.app.notices.is_empty());
}

/// What is wrong with the theme's file is said until it is right, over what it draws, and an idle UI is sent nothing for it
#[tokio::test(flavor = "multi_thread")]
async fn a_themes_mistakes_are_shown_until_they_are_put_right() {
    let home = tempfile::tempdir().expect("a directory");
    let path = home.path().join("prod.yaml");
    std::fs::write(&path, "extends: nord\nroles: {eror: red, header: yelow, border: 208}").expect("a theme");
    let mut ui = in_prod(home.path()).await;
    // the role that is right is taken, and the two that are not are said from the first frame on
    let drawn = ui.drawn();
    assert_eq!(ui.app.theme, Builtin::Nord.theme().with(Role::Border, Color::Indexed(208)));
    assert!(drawn.contains("Theme prod") && drawn.contains("its file has 2 mistakes") && drawn.contains("`eror` is no role"), "{drawn}");
    shot!(ui, "theme-mistakes");
    // nothing fades, so nothing is drawn again for it, nor for files that are as they were
    ui.app.notices.expire(Instant::now() + LINGER * 10);
    ui.app.events().send(AppEvent::Tick).await.expect("the UI is up");
    ui.app.step(&mut ui.terminal).await.expect("failed to draw");
    let idle = tokio::time::timeout(Duration::from_millis(1300), ui.app.step(&mut ui.terminal)).await;
    assert!(idle.is_err(), "an idle UI was sent an event");
    // opened, it is the list on that theme, with each mistake
    typed(&mut ui, " j");
    let drawn = ui.drawn();
    assert!(drawn.contains("Themes (11 found)") && drawn.contains("header: `yelow` is not a colour"), "{drawn}");
    assert!(ui.app.notices.is_empty());
    shot!(ui, "themes-mistakes");
    // half put right with the list open, the list and the notice have the one that is left
    std::fs::write(&path, "extends: nord\nroles: {eror: red, header: yellow}").expect("a save");
    until_drawn(&mut ui, &Builtin::Nord.theme().with(Role::Header, Color::Yellow)).await;
    let drawn = ui.drawn();
    assert!(drawn.contains("with a mistake") && !drawn.contains("yelow") && ui.app.notices.newest() == Some(Of::Theme), "{drawn}");
    ui.press(KeyCode::Esc);
    // one there is nothing to draw of is drawn as it was, and said
    std::fs::write(&path, "extends: norde").expect("a save");
    let stepping = async {
        while !ui.drawn().contains("norde") {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(Duration::from_secs(10), stepping).await.expect("it was never said");
    assert_eq!(ui.app.theme, Builtin::Nord.theme().with(Role::Header, Color::Yellow));
    // and right, nothing is said
    std::fs::write(&path, "extends: dracula").expect("a save");
    until_drawn(&mut ui, &Builtin::Dracula.theme()).await;
    assert!(ui.app.notices.is_empty());
    // gone, it is drawn as it was and said to be
    std::fs::remove_file(&path).expect("a remove");
    let stepping = async {
        while ui.app.notices.is_empty() {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(Duration::from_secs(10), stepping).await.expect("it was never said");
    assert!(ui.drawn().contains("its file is gone") && ui.app.theme == Builtin::Dracula.theme());
}

/// A user's own theme is listed after those that come with the UI, drawn as the cursor comes to it, and kept, unless it cannot be drawn
#[tokio::test(flavor = "multi_thread")]
async fn a_users_theme_is_taken_up_from_the_list() {
    let home = tempfile::tempdir().expect("a directory");
    std::fs::write(home.path().join("mine.yaml"), "extends: light\nroles: {header: red}").expect("a theme");
    std::fs::write(home.path().join("nord.yaml"), "extends: nord").expect("a theme");
    let mut ui = over_films().await;
    ui.reopen(App::new(ui.shoal.clone()).wearing(Themes::read(home.path())));
    let mine = Builtin::Light.theme().with(Role::Header, Color::Red);
    typed(&mut ui, " amine");
    ui.drawn();
    assert_eq!(ui.app.theme, mine);
    ui.press(KeyCode::Esc);
    ui.drawn();
    assert_eq!(ui.app.theme, Theme::default());
    // one with a built-in's name is there to say why it is not taken, and is neither drawn nor kept
    ui.app.perform(Action::OpenThemes);
    (0..11).for_each(|_| ui.press(KeyCode::Down));
    let drawn = ui.drawn();
    assert!(drawn.contains("is the name of a theme that comes with shoalctl") && drawn.contains("cannot be drawn"), "{drawn}");
    ui.press(KeyCode::Enter);
    ui.drawn();
    assert_eq!(ui.app.theme, Theme::default());
    ui.press(KeyCode::Up);
    ui.press(KeyCode::Enter);
    let drawn = ui.drawn();
    assert!(!drawn.contains("Themes (") && ui.app.theme == mine && ui.app.notices.is_empty(), "{drawn}");
}

/// With no colour to draw in nothing has one, and the cursor, a selection, a chosen entry and what has the keys are told by bold and reverse
#[tokio::test(flavor = "multi_thread")]
async fn without_colour_the_modifiers_tell() {
    for theme in Builtin::ALL {
        let mut ui = over_films().await;
        // the user's own colour for a session that can write is one too
        let access = Access::Writes { accent: Some(Color::Rgb(255, 136, 0)) };
        let settings = Settings { theme: theme.into(), access, ..Settings::default() };
        let app = App::with_settings(ui.shoal.clone(), settings).at_depth(Depth::None);
        ui.reopen(app);
        ui.app.perform(Action::SelectRow);
        ui.drawn();
        // the cells of the row that is selected, and of the one the cursor is on
        let count = |ui: &Session, wanted: Modifier| {
            let cells = ui.terminal.backend().buffer().content().iter();
            cells.filter(|cell| cell.modifier.intersection(Modifier::BOLD | Modifier::REVERSED) == wanted).count()
        };
        assert!(count(&ui, Modifier::REVERSED) > 5, "no selection is seen");
        assert!(count(&ui, Modifier::REVERSED | Modifier::BOLD) > 1, "no cursor is seen");
        ui.app.perform(Action::SplitBeside);
        ui.drawn();
        // the pane with the keys has a bold corner, and the one beside it has not
        let corners: Vec<bool> = {
            let cells = ui.terminal.backend().buffer().content().iter();
            cells.filter(|cell| cell.symbol() == "└").map(|cell| cell.modifier.contains(Modifier::BOLD)).collect()
        };
        assert!(corners.contains(&true) && corners.contains(&false), "{corners:?}");
        for action in [Action::ToggleSidebar, Action::ToggleHistogram, Action::OpenThemes, Action::OpenPalette, Action::OpenLogTab, Action::OpenStatsTab] {
            ui.app.sidebar_focused = false;
            ui.app.perform(action);
            ui.drawn();
            let coloured = ui.terminal.backend().buffer().content().iter().find(|cell| (cell.fg, cell.bg) != (Color::Reset, Color::Reset));
            assert_eq!(coloured, None, "{} is drawn in colour", action.name());
        }
    }
}

/// The status bar in each mode and kind of session, and as its node is lost and comes back
#[tokio::test(flavor = "multi_thread")]
async fn the_status_bar_is_drawn_as_it_was() {
    let mut ui = over_films().await;
    let accent = Color::Rgb(255, 136, 0);
    let sessions = [("writes", Access::default()), ("read-only", Settings::default().read_only().access), ("accent", Access::Writes { accent: Some(accent) })];
    for (name, access) in sessions {
        let app = App::with_settings(ui.shoal.clone(), Settings { access, ..Settings::default() });
        ui.reopen(app);
        shot!(ui, &format!("session-{name}"));
        ui.app.perform(Action::EnterInsert);
        shot!(ui, &format!("session-{name}-insert"));
        ui.app.perform(Action::SplitBeside);
        ui.app.perform(Action::ToggleSidebar);
        ui.app.sidebar_focused = true;
        shot!(ui, &format!("session-{name}-split"));
        ui.app.perform(Action::ToggleSidebar);
        ui.app.sidebar_focused = false;
        ui.app.perform(Action::ClosePane);
    }
    // the connection, by the bar alone
    let facts = LinkFacts { addr: "10.0.0.1:12000".parse().expect("an address"), principal: None, encrypted: false };
    let mut link = Link::new(Some(facts.clone()), 1);
    link.change(Change::Wire(Wire::Active(29)), Instant::now());
    let bar = StatusBar::new(Access::default());
    let mut terminal = Terminal::new(TestBackend::new(120, 2)).expect("a terminal in memory");
    for name in ["up", "lost", "back"] {
        match name {
            "lost" => link.change(Change::Lost { since: Instant::now(), why: Some("refused".to_owned()) }, Instant::now()),
            "back" => link.change(Change::Up(facts.clone()), Instant::now()),
            _ => {}
        }
        let said = (Some("level one".to_owned()), Some("3 rows".to_owned()), Some("1 download".to_owned()));
        let draw = |frame: &mut Frame| bar.render(frame, frame.area(), Mode::Normal, None, said.0, said.1, said.2, &link, &[], &Theme::default());
        terminal.draw(draw).expect("it draws");
        shot(&terminal, &format!("link-{name}"));
    }
}
