//! Tests for editing a query: in the user's own editor, over several lines, by word, and undone
//!
//! The editors are shell scripts, and the terminal is given up and taken back by a [`Stage`] that writes down each in the
//! file its editor does, which says the order they were in.

mod films;

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use films::{PATIENCE, Session, film};
use shoalctl::app::App;
use shoalctl::components::{Tab, TabKind};
use shoalctl::editor::{Editor, Stage};
use shoalctl::keymap::Action;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

/// A terminal that writes down when it is given up and taken back
struct Recorder(PathBuf);

impl Recorder {
    /// Write a line down
    ///
    /// # Arguments
    ///
    /// * `line` - The line
    fn write(&self, line: &str) -> io::Result<()> {
        writeln!(OpenOptions::new().create(true).append(true).open(&self.0)?, "{line}")
    }
}

impl Stage for Recorder {
    /// Write down that the terminal was given up
    fn leave(&mut self) -> io::Result<()> {
        self.write("left")
    }

    /// Write down that it was taken back
    fn enter(&mut self) -> io::Result<()> {
        self.write("entered")
    }
}

/// A UI over one film whose editor is a script, the keys in its empty query box
///
/// The script is given the query's file as `$1`, and as `$LOG` the file its terminal writes in.
///
/// # Arguments
///
/// * `dir` - The test's directory
/// * `script` - What the editor does
async fn session(dir: &Path, script: &str) -> Session {
    let films = [film(1, "Dune")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    let log = dir.join("log");
    let path = dir.join("an editor.sh");
    std::fs::write(&path, format!("LOG='{}'\n{script}\n", log.display())).expect("failed to write the editor");
    // its path has a space in it, and it has an argument of its own
    let editor = Editor::new(format!("sh '{}'", path.display()));
    ui.app = App::new(ui.shoal.clone()).editing_with(editor, Box::new(Recorder(log)));
    ui
}

/// Press a key with others held
///
/// # Arguments
///
/// * `ui` - The UI
/// * `code` - The key
/// * `held` - What is held with it
fn chord(ui: &mut Session, code: KeyCode, held: KeyModifiers) {
    ui.app.handle_event(Event::Key(KeyEvent::new(code, held)));
}

/// Type some text, a key at a time, then close the menu it opened
///
/// # Arguments
///
/// * `ui` - The UI
/// * `text` - The text
fn type_in(ui: &mut Session, text: &str) {
    for c in text.chars() {
        chord(ui, KeyCode::Char(c), KeyModifiers::NONE);
    }
    tab(ui).completion.close();
}

/// Put a query in the box as a paste does, with no menu over it
///
/// # Arguments
///
/// * `ui` - The UI
/// * `query` - The query
fn paste(ui: &mut Session, query: &str) {
    ui.app.handle_event(Event::Paste(query.to_owned()));
    tab(ui).completion.close();
}

/// The tab shown
///
/// # Arguments
///
/// * `ui` - The UI
fn tab(ui: &mut Session) -> &mut Tab<films::EditDbClient> {
    ui.app.tabs.get_active_mut().expect("a tab is open")
}

/// What the query box holds, a `|` where its cursor is
///
/// # Arguments
///
/// * `ui` - The UI
fn boxed(ui: &mut Session) -> String {
    let tab = tab(ui);
    let (before, after) = tab.query.split_at(tab.query_cursor);
    format!("{before}|{after}")
}

/// Ask for the editor as the event loop is sent the key, and wait for it to exit
///
/// # Arguments
///
/// * `ui` - The UI
async fn edit(ui: &mut Session) {
    let key = Event::Key(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL));
    ui.app.events().send(shoalctl::AppEvent::Terminal(key)).await.expect("the loop is gone");
    let stepped = tokio::time::timeout(PATIENCE, ui.app.step(&mut ui.terminal)).await;
    stepped.expect("the editor never exited").expect("failed to draw");
}

/// What the terminal and the editor wrote down, a line each
///
/// # Arguments
///
/// * `dir` - The test's directory
fn log(dir: &Path) -> Vec<String> {
    let text = std::fs::read_to_string(dir.join("log")).unwrap_or_default();
    text.lines().map(str::to_owned).collect()
}

/// The query goes to the editor and what it left comes back into the box, the terminal the editor's in between
#[tokio::test]
async fn a_query_edited_in_a_stub_editor_comes_back() {
    let dir = tempfile::tempdir().unwrap();
    let script = r#"
echo "edited $(cat "$1")" >> "$LOG"
echo "$1" >> "$LOG"
printf 'SELECT * FROM Film\r\nWHERE id = 1\n' > "$1""#;
    let mut ui = session(dir.path(), script).await;
    paste(&mut ui, "SCAN Film");
    edit(&mut ui).await;
    // the terminal is given up before the editor has it, and taken back once it is done
    let log = log(dir.path());
    let [left, edited, path, entered] = log.as_slice() else { panic!("{log:?}") };
    assert_eq!([left, edited, entered], ["left", "edited SCAN Film", "entered"]);
    // the file it was in is gone, whatever was in it
    assert!(path.ends_with(".shql") && !Path::new(path).exists(), "{path}");
    assert_eq!(boxed(&mut ui), "SELECT * FROM Film\nWHERE id = 1|");
    // the frame drawn since shows it, on a line each
    let screen = ui.drawn();
    assert!(screen.contains("SELECT * FROM Film ") && screen.contains("WHERE id = 1 "), "{screen}");
    // and it waits for the user to run it
    assert_eq!(ui.sent(), 0);
    assert!(ui.app.history().ran().is_empty());
    assert!(!tab(&mut ui).completion.is_open());
    // it is one edit to undo
    chord(&mut ui, KeyCode::Char('z'), KeyModifiers::CONTROL);
    assert_eq!(boxed(&mut ui), "SCAN Film|");
}

/// An editor that fails leaves the query as it was and says why, the terminal taken back all the same
#[tokio::test]
async fn an_editor_that_fails_leaves_the_query() {
    let failing = ["printf 'SCAN Other' > \"$1\"; exit 3", "printf '\\377' > \"$1\"", "rm \"$1\""];
    for (script, says) in failing.into_iter().zip(["exit status: 3", "not UTF-8", "could not be read"]) {
        let dir = tempfile::tempdir().unwrap();
        let mut ui = session(dir.path(), script).await;
        paste(&mut ui, "SCAN Film");
        edit(&mut ui).await;
        assert_eq!(log(dir.path()), ["left", "entered"], "{script}");
        assert_eq!(boxed(&mut ui), "SCAN Film|", "{script}");
        let said = tab(&mut ui).error.clone().expect("nothing was said").message;
        assert!(said.contains(says), "{said}");
    }
    // one there is none of is named
    let dir = tempfile::tempdir().unwrap();
    let mut ui = session(dir.path(), "").await;
    ui.app = App::new(ui.shoal.clone())
        .editing_with(Editor::new("no-such-editor"), Box::new(Recorder(dir.path().join("log"))));
    edit(&mut ui).await;
    assert_eq!(log(dir.path()), ["left", "entered"]);
    let said = tab(&mut ui).error.clone().expect("nothing was said").message;
    assert!(said.contains("there is no editor `no-such-editor`"), "{said}");
}

/// A write that was previewed is not sent once the editor changed it, and still is if it changed nothing
#[tokio::test]
async fn a_write_edited_since_its_preview_is_forgotten() {
    let write = "DELETE FROM Film WHERE id = 1";
    for (script, previewed) in [("printf 'DELETE FROM Film WHERE id = 2' > \"$1\"", false), ("true", true)] {
        let dir = tempfile::tempdir().unwrap();
        let mut ui = session(dir.path(), script).await;
        paste(&mut ui, write);
        ui.press(KeyCode::Enter);
        assert!(tab(&mut ui).preview.is_some());
        edit(&mut ui).await;
        assert_eq!(tab(&mut ui).preview.is_some(), previewed, "{script}");
    }
}

/// A cluster tab's line is one operation: no editor has it, and it takes no line break
#[tokio::test]
async fn a_cluster_tabs_line_stays_a_line() {
    let dir = tempfile::tempdir().unwrap();
    let mut ui = session(dir.path(), "true").await;
    tab(&mut ui).kind = TabKind::Cluster;
    paste(&mut ui, "drain\r\n1\n");
    chord(&mut ui, KeyCode::Enter, KeyModifiers::ALT);
    edit(&mut ui).await;
    assert_eq!(boxed(&mut ui), "drain 1|");
    assert_eq!(log(dir.path()), [""; 0]);
    // its words are deleted and brought back as a query's are
    chord(&mut ui, KeyCode::Char('w'), KeyModifiers::CONTROL);
    assert_eq!(boxed(&mut ui), "drain |");
    chord(&mut ui, KeyCode::Char('z'), KeyModifiers::CONTROL);
    assert_eq!(boxed(&mut ui), "drain 1|");
}

/// The cursor moves by word and a word is deleted either way, whatever is between two
#[tokio::test]
async fn words_are_moved_over_and_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let mut ui = session(dir.path(), "true").await;
    let (control, alt) = (KeyModifiers::CONTROL, KeyModifiers::ALT);
    paste(&mut ui, "a_b = '映画'\nAND x");
    // back over each word, each of the keys the same
    for (code, held, now) in [
        (KeyCode::Left, control, "a_b = '映画'\nAND |x"),
        (KeyCode::Left, alt, "a_b = '映画'\n|AND x"),
        (KeyCode::Char('b'), alt, "a_b = '|映画'\nAND x"),
        (KeyCode::Left, control, "|a_b = '映画'\nAND x"),
        // there is none before the first
        (KeyCode::Left, control, "|a_b = '映画'\nAND x"),
        (KeyCode::Right, control, "a_b| = '映画'\nAND x"),
        (KeyCode::Right, alt, "a_b = '映画|'\nAND x"),
        (KeyCode::Char('f'), alt, "a_b = '映画'\nAND| x"),
        // a word is deleted with what is between it and the cursor
        (KeyCode::Char('w'), control, "a_b = '映画'\n| x"),
        (KeyCode::Backspace, alt, "a_b = '| x"),
        (KeyCode::Char('d'), alt, "a_b = '|"),
        (KeyCode::Delete, control, "a_b = '|"),
        (KeyCode::Backspace, control, "|"),
        (KeyCode::Backspace, control, "|"),
    ] {
        chord(&mut ui, code, held);
        assert_eq!(boxed(&mut ui), now, "{code:?}");
    }
}

/// Every edit is undone in turn and done again, a word typed being one
#[tokio::test]
async fn an_edit_is_undone_and_redone() {
    let dir = tempfile::tempdir().unwrap();
    let mut ui = session(dir.path(), "true").await;
    let control = KeyModifiers::CONTROL;
    // a query that was run, to be recalled
    paste(&mut ui, "SCAN Film LIMIT 1");
    ui.press(KeyCode::Enter);
    ui.app.perform(Action::ClearQuery);
    let mut held = vec!["SCAN Film LIMIT 1|".to_owned(), boxed(&mut ui)];
    assert_eq!(held[1], "|");
    type_in(&mut ui, "SCAN Fi");
    held.extend(["SCAN |".to_owned(), boxed(&mut ui)]);
    paste(&mut ui, " WHERE\nid = 1\n");
    held.push(boxed(&mut ui));
    ui.press(KeyCode::Backspace);
    held.push(boxed(&mut ui));
    chord(&mut ui, KeyCode::Char('w'), control);
    held.push(boxed(&mut ui));
    chord(&mut ui, KeyCode::Char('j'), control);
    held.push(boxed(&mut ui));
    ui.app.perform(Action::ClearQuery);
    held.push(boxed(&mut ui));
    ui.press(KeyCode::Up);
    held.push(boxed(&mut ui));
    assert_eq!(held.last().unwrap(), "SCAN Film LIMIT 1|");
    // back through every one of them
    for before in held.iter().rev().skip(1) {
        chord(&mut ui, KeyCode::Char('z'), control);
        assert_eq!(boxed(&mut ui), *before);
        tab(&mut ui).completion.close();
    }
    // and forward to the last, past which there is nothing
    for after in held.iter().skip(1).chain(held.last()) {
        chord(&mut ui, KeyCode::Char('y'), control);
        assert_eq!(boxed(&mut ui), *after);
        tab(&mut ui).completion.close();
    }
    // an edit leaves nothing to do again
    chord(&mut ui, KeyCode::Char('z'), control);
    type_in(&mut ui, "x");
    chord(&mut ui, KeyCode::Char('y'), control);
    assert_eq!(boxed(&mut ui), "x|");
}

/// A suggestion that was accepted is undone to the word that was typed
#[tokio::test]
async fn an_accepted_suggestion_is_undone() {
    let dir = tempfile::tempdir().unwrap();
    let mut ui = session(dir.path(), "true").await;
    paste(&mut ui, "SELECT * FROM Fi");
    ui.app.perform(Action::ShowCompletions);
    ui.press(KeyCode::Enter);
    assert!(boxed(&mut ui).starts_with("SELECT * FROM Film"));
    chord(&mut ui, KeyCode::Char('z'), KeyModifiers::CONTROL);
    assert_eq!(boxed(&mut ui), "SELECT * FROM Fi|");
}

/// Undoing an edit forgets a write that was previewed after it, so `Enter` sends nothing the box does not hold
#[tokio::test]
async fn undo_forgets_a_previewed_write() {
    let dir = tempfile::tempdir().unwrap();
    let mut ui = session(dir.path(), "true").await;
    paste(&mut ui, "DELETE FROM Film WHERE id = 1");
    paste(&mut ui, "2");
    ui.press(KeyCode::Enter);
    assert!(tab(&mut ui).preview.is_some());
    chord(&mut ui, KeyCode::Char('z'), KeyModifiers::CONTROL);
    assert!(tab(&mut ui).preview.is_none());
    assert_eq!(boxed(&mut ui), "DELETE FROM Film WHERE id = 1|");
}

/// The arrows move between a query's lines, and step through the history from its first and its last
#[tokio::test]
async fn the_arrows_move_between_lines_then_queries() {
    let dir = tempfile::tempdir().unwrap();
    let mut ui = session(dir.path(), "true").await;
    paste(&mut ui, "SCAN Film LIMIT 9");
    ui.press(KeyCode::Enter);
    ui.app.perform(Action::ClearQuery);
    // a line is started by either key, and `Enter` alone would run it
    type_in(&mut ui, "SCAN Film");
    chord(&mut ui, KeyCode::Enter, KeyModifiers::ALT);
    type_in(&mut ui, "映");
    chord(&mut ui, KeyCode::Char('j'), KeyModifiers::CONTROL);
    type_in(&mut ui, "LIMIT 1");
    let typed = "SCAN Film\n映\nLIMIT 1";
    for (code, now) in [
        // a shorter line is entered at its end
        (KeyCode::Up, "SCAN Film\n映|\nLIMIT 1"),
        (KeyCode::Up, "S|CAN Film\n映\nLIMIT 1"),
        // each line has ends of its own
        (KeyCode::End, "SCAN Film|\n映\nLIMIT 1"),
        (KeyCode::Down, "SCAN Film\n映|\nLIMIT 1"),
        (KeyCode::Home, "SCAN Film\n|映\nLIMIT 1"),
        (KeyCode::Up, "|SCAN Film\n映\nLIMIT 1"),
        // past the first is the query run before, and past that what was typed
        (KeyCode::Up, "SCAN Film LIMIT 9|"),
        (KeyCode::Down, "SCAN Film\n映\nLIMIT 1|"),
        // nothing is after what was typed
        (KeyCode::Down, "SCAN Film\n映\nLIMIT 1|"),
    ] {
        ui.press(code);
        assert_eq!(boxed(&mut ui), now, "{code:?}");
        tab(&mut ui).completion.close();
    }
    assert_eq!(tab(&mut ui).query, typed);
}

/// A query of several lines runs as one of a single line does, and is kept with its lines
#[tokio::test]
async fn a_query_of_several_lines_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut ui = session(dir.path(), "true").await;
    let id = film(1, "Dune").id;
    let query = format!("SELECT * FROM Film\nWHERE id = {id}");
    // nothing pasted runs, whatever its last line ends with
    paste(&mut ui, &format!("SELECT * FROM Film\rWHERE id = {id}\r"));
    assert!(ui.app.history().ran().is_empty());
    ui.press(KeyCode::Enter);
    let answered = async {
        while ui.app.history().ran().last().is_none_or(|ran| ran.ended.is_none()) {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(PATIENCE, answered).await.expect("the query was never answered");
    let screen = ui.drawn();
    assert!(screen.contains("Dune"), "{screen}");
    assert_eq!(tab(&mut ui).error, None);
    assert_eq!(ui.app.history().ran().last().map(|ran| ran.query.as_str()), Some(query.as_str()));
}
