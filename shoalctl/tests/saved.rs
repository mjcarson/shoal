//! Tests for the saved queries: a user's own and a project's, listed, run, put in the box, saved and deleted, and those that no
//! longer parse
//!
//! They are run in a whole UI over the stub node the edits' own tests are of, its files in directories of the test's.

mod films;

use crossterm::event::{Event, KeyCode};
use films::{EditDbClient, PATIENCE, Session, film};
use shoalctl::app::App;
use shoalctl::components::{Tab, TabKind};
use shoalctl::guard::Access;
use shoalctl::history::Place;
use shoalctl::keymap::{Action, Context};
use shoalctl::saved::{Files, Kept, PROJECT_FILE, SavedQuery, Whose};
use shoalctl::settings::Settings;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// The cluster these tests are on
const PROD: Place<'static> = Place::Cluster("prod");

/// A user's state directory and a project's
struct Dirs {
    /// The user's
    state: TempDir,
    /// The project's
    project: TempDir,
}

impl Dirs {
    /// A user with no queries, in a project with none
    fn new() -> Self {
        let dirs = Dirs { state: tempfile::tempdir().expect("a temp dir"), project: tempfile::tempdir().expect("a temp dir") };
        std::fs::write(dirs.project.path().join("Cargo.toml"), "").expect("the project is written");
        dirs
    }

    /// Where their queries are
    fn files(&self) -> Files {
        Files::open_in(self.state.path(), PROD, self.project.path())
    }

    /// The project's file
    fn shared(&self) -> PathBuf {
        self.project.path().join(PROJECT_FILE)
    }

    /// Write the project's file
    ///
    /// # Arguments
    ///
    /// * `text` - What it is to hold
    fn share(&self, text: &str) {
        std::fs::write(self.shared(), text).expect("the project's queries are written");
    }
}

/// A UI over one film with some saved queries, in its empty first tab with the keys in the query box
///
/// # Arguments
///
/// * `files` - Where the queries are
async fn session(files: Files) -> Session {
    let films = [film(1, "Dune")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    ui.app = App::new(ui.shoal.clone()).saving(files);
    ui
}

/// The tab shown
///
/// # Arguments
///
/// * `ui` - The UI
fn tab(ui: &mut Session) -> &mut Tab<EditDbClient> {
    ui.app.tabs.get_active_mut().expect("a tab is open")
}

/// Run the UI until its screen says something
///
/// # Arguments
///
/// * `ui` - The UI
/// * `says` - What it is to say
async fn until(ui: &mut Session, says: &str) -> String {
    let said = tokio::time::timeout(PATIENCE, async {
        while !ui.drawn().contains(says) {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    })
    .await;
    let drawn = ui.drawn();
    assert!(said.is_ok(), "it never said {says:?}: {drawn}");
    drawn
}

/// Open the list and wait until its files were read
///
/// # Arguments
///
/// * `ui` - The UI
/// * `found` - How many queries it is to have
async fn list(ui: &mut Session, found: usize) -> String {
    ui.control('o');
    assert_eq!(ui.app.contexts(), [Context::Saved]);
    until(ui, &format!("Saved queries ({found} found")).await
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

/// Put a query in the box, and ask for a name to save it under
///
/// # Arguments
///
/// * `ui` - The UI
/// * `query` - The query
fn ask(ui: &mut Session, query: &str) {
    ui.app.perform(Action::FocusQuery);
    ui.app.perform(Action::ClearQuery);
    ui.app.handle_event(Event::Paste(query.to_owned()));
    ui.control('s');
}

/// How many of each kind of thing the node was asked
///
/// # Arguments
///
/// * `ui` - The UI
fn asked(ui: &Session) -> [usize; 4] {
    let asked = ui.node.asked.lock().unwrap();
    [asked.gets.len(), asked.inserts.len(), asked.updates.len(), asked.deletes.len()]
}

/// A query of a name, saved
///
/// # Arguments
///
/// * `whose` - Whose it is
/// * `name` - Its name
/// * `query` - The query
fn saved(whose: Whose, name: &str, query: &str) -> SavedQuery {
    SavedQuery { whose, name: name.to_owned(), query: query.to_owned() }
}

/// A query saved to the project's file is there for whoever opens the project, and one of a user's own is theirs alone
#[tokio::test]
async fn a_query_saved_to_the_project_is_offered_to_another_user() {
    let ours = Dirs::new();
    let mut ui = session(ours.files()).await;
    ask(&mut ui, "SCAN Film WHERE title = 'Dune'");
    assert_eq!(ui.app.contexts(), [Context::SaveQuery]);
    typed(&mut ui, "sand");
    ui.press(KeyCode::Tab);
    assert!(ui.drawn().contains("Save to the project's queries"), "{}", ui.drawn());
    ui.press(KeyCode::Enter);
    until(&mut ui, "saved in").await;
    // it is said over the box, which has its keys back, and is gone with the next
    ask(&mut ui, "SCAN Film LIMIT 5");
    assert!(!ui.drawn().contains("saved in"));
    typed(&mut ui, "just mine");
    ui.press(KeyCode::Enter);
    until(&mut ui, "saved in").await;
    assert_eq!(std::fs::read_to_string(ours.shared()).unwrap(), "sand: SCAN Film WHERE title = 'Dune'\n");
    // somebody else, with a state directory of their own, in the same project
    let other = tempfile::tempdir().expect("a temp dir");
    let mut theirs = session(Files::open_in(other.path(), PROD, ours.project.path())).await;
    let drawn = list(&mut theirs, 1).await;
    assert!(drawn.contains("sand  SCAN Film WHERE title = 'Dune'"), "{drawn}");
    assert!(drawn.contains("project") && !drawn.contains("just mine"), "{drawn}");
    // and the first user has both, though not on another cluster
    let drawn = list(&mut session(ours.files()).await, 2).await;
    assert!(drawn.contains("just mine  SCAN Film LIMIT 5"), "{drawn}");
    let elsewhere = Files::open_in(ours.state.path(), Place::Cluster("lab"), ours.project.path());
    list(&mut session(elsewhere).await, 1).await;
}

/// A query the schema can no longer be asked is listed as broken with why, and no key of the list runs it
#[tokio::test]
async fn a_query_that_no_longer_parses_is_marked_broken_and_never_run() {
    let broken = [
        ("no table", "SELECT * FROM Flim WHERE id = 1"),
        ("no field", "SELECT * FROM Film WHERE titel = 'Dune'"),
        ("no scanned field", "SCAN Film WHERE titel = 'Dune'"),
        ("no written field", "UPDATE Film SET titel = 'Dune' WHERE id = 1"),
        ("no bucket", "LIST Posters"),
        ("no query", "SELEC"),
    ];
    let dirs = Dirs::new();
    let text: String = broken.iter().map(|(name, query)| format!("{name}: {query}\n")).collect();
    dirs.share(&format!("{text}whole: SELECT * FROM Film WHERE id = 1\n"));
    let mut ui = session(dirs.files()).await;
    let drawn = list(&mut ui, broken.len() + 1).await;
    for (name, _) in broken {
        let line = drawn.lines().find(|line| line.contains(name)).expect(name);
        assert!(line.contains("broken"), "{line}");
    }
    assert!(!drawn.lines().find(|line| line.contains("whole")).unwrap().contains("broken"), "{drawn}");
    for _ in broken {
        assert!(ui.drawn().contains("broken, and will not run: "), "{}", ui.drawn());
        // the list stays open over it, and nothing is run or sent
        ui.press(KeyCode::Enter);
        ui.press(KeyCode::Enter);
        assert_eq!(ui.app.contexts(), [Context::Saved]);
        ui.press(KeyCode::Down);
    }
    assert!(!ui.drawn().contains("will not run"), "{}", ui.drawn());
    tokio::time::sleep(films::QUIET).await;
    assert_eq!(asked(&ui), [0; 4]);
    assert!(ui.app.history().ran().is_empty());
    assert_eq!(ui.app.tabs.tabs.len(), 1);
    // it is still put in the box, to be mended
    (0..broken.len()).for_each(|_| ui.press(KeyCode::Up));
    ui.press(KeyCode::Tab);
    assert_eq!(tab(&mut ui).query, broken[0].1);
    assert!(ui.app.history().ran().is_empty());
}

/// A read is run at once, in the tab that is open only if nothing would be lost there, and is told by its name
#[tokio::test]
async fn a_read_is_run_where_nothing_is_lost() {
    let dirs = Dirs::new();
    dirs.share(&format!("dune: SELECT * FROM Film WHERE id = {}\nall: SCAN Film\n", film(1, "").id));
    let mut ui = session(dirs.files()).await;
    list(&mut ui, 2).await;
    ui.press(KeyCode::Enter);
    until(&mut ui, "overview 1").await;
    assert_eq!(asked(&ui), [1, 0, 0, 0]);
    assert_eq!((ui.app.tabs.tabs.len(), tab(&mut ui).label.as_str()), (1, "dune"));
    assert_eq!(ui.app.history().ran().len(), 1);
    // from the rows, which stay in their tab
    assert!(ui.app.contexts().contains(&Context::Grid));
    typed(&mut ui, " g");
    assert_eq!(ui.app.contexts(), [Context::Saved]);
    ui.press(KeyCode::Esc);
    assert!(ui.app.contexts().contains(&Context::Grid));
    typed(&mut ui, " g");
    until(&mut ui, "Saved queries (2 found").await;
    // found by letters of its name and its text
    typed(&mut ui, "allscn");
    assert!(ui.drawn().contains("Saved queries (1 found"), "{}", ui.drawn());
    ui.press(KeyCode::Enter);
    assert_eq!((ui.app.tabs.tabs.len(), tab(&mut ui).query.as_str()), (2, "SCAN Film"));
    assert!(ui.app.tabs.tabs[0].grid.is_some());
    // put in the box, it is not run
    ui.app.perform(Action::NewTab);
    ui.app.perform(Action::FocusQuery);
    list(&mut ui, 2).await;
    ui.press(KeyCode::Tab);
    assert!(ui.app.query_focused && tab(&mut ui).query.starts_with("SELECT"));
    assert_eq!((ui.app.tabs.tabs.len(), asked(&ui)[0]), (3, 1));
}

/// A write is previewed by the first key and sent by the second, as one that is typed is, and a read-only session sends none
#[tokio::test]
async fn a_write_is_only_previewed() {
    let dirs = Dirs::new();
    dirs.share("drop it: DELETE FROM Film WHERE id = 5\n");
    let mut ui = session(dirs.files()).await;
    assert!(list(&mut ui, 1).await.contains("enter previews it"));
    ui.press(KeyCode::Enter);
    assert!(tab(&mut ui).previewing(), "{}", ui.drawn());
    assert_eq!(ui.app.contexts(), [Context::Preview, Context::QueryBox]);
    tokio::time::sleep(films::QUIET).await;
    assert_eq!(asked(&ui), [0; 4]);
    ui.press(KeyCode::Enter);
    until(&mut ui, "deleted one row of Film").await;
    assert_eq!(asked(&ui), [0, 0, 0, 1]);
    // a session that may not write refuses it, and may still save a query
    let settings = Settings { access: Access::ReadOnly { by: "a test".to_owned() }, ..Settings::default() };
    ui.app = App::with_settings(ui.shoal.clone(), settings).saving(dirs.files());
    list(&mut ui, 1).await;
    ui.press(KeyCode::Enter);
    assert!(ui.drawn().contains("this session is read-only"), "{}", ui.drawn());
    ui.press(KeyCode::Enter);
    ask(&mut ui, "SCAN Film");
    typed(&mut ui, "all");
    ui.press(KeyCode::Enter);
    until(&mut ui, "saved in").await;
    assert_eq!(asked(&ui), [0, 0, 0, 1]);
}

/// A name another query has is taken from it only by a second key, and a query is deleted only by one
#[tokio::test]
async fn what_is_lost_is_asked_about_first() {
    let dirs = Dirs::new();
    dirs.files().save(&saved(Whose::Mine, "all", "SCAN Film"), None).expect("saved");
    let mut ui = session(dirs.files()).await;
    let read = || dirs.files().read().queries.into_iter().map(|saved| saved.query).collect::<Vec<_>>();
    ask(&mut ui, "SCAN Film LIMIT 1");
    // what is pasted is typed, its line's end left out
    ui.app.handle_event(Event::Paste("all\n".to_owned()));
    ui.press(KeyCode::Enter);
    until(&mut ui, "this name is taken by SCAN Film").await;
    assert_eq!(read(), ["SCAN Film"]);
    // another name is not the one that was asked about
    typed(&mut ui, "x");
    assert!(!ui.drawn().contains("taken"));
    ui.press(KeyCode::Backspace);
    ui.press(KeyCode::Enter);
    until(&mut ui, "taken by").await;
    assert_eq!(read(), ["SCAN Film"]);
    ui.press(KeyCode::Enter);
    until(&mut ui, "saved in").await;
    assert_eq!(read(), ["SCAN Film LIMIT 1"]);
    // the first key asks, and moving away forgets that it did
    list(&mut ui, 1).await;
    ui.control('d');
    assert!(ui.drawn().contains("delete `all` (mine)? ctrl-d again deletes it"), "{}", ui.drawn());
    ui.press(KeyCode::Down);
    ui.control('d');
    assert_eq!(read(), ["SCAN Film LIMIT 1"]);
    ui.control('d');
    until(&mut ui, "no query was saved yet").await;
    assert!(read().is_empty());
}

/// Nothing is asked of a query that does not parse, an empty box or a cluster tab's line, nor is one saved with no name
#[tokio::test]
async fn only_a_query_with_a_name_is_saved() {
    let dirs = Dirs::new();
    let mut ui = session(dirs.files()).await;
    ui.control('s');
    assert!(ui.app.contexts().contains(&Context::QueryBox));
    ask(&mut ui, "SCAN Flim");
    assert!(ui.app.contexts().contains(&Context::QueryBox));
    assert!(tab(&mut ui).error.is_some());
    ask(&mut ui, "SCAN Film");
    typed(&mut ui, "  ");
    ui.press(KeyCode::Enter);
    assert!(ui.drawn().contains("not saved: it needs a name"), "{}", ui.drawn());
    ui.press(KeyCode::Esc);
    assert_eq!(tab(&mut ui).query, "SCAN Film");
    ui.app.perform(Action::OpenClusterTab);
    assert_eq!(tab(&mut ui).kind, TabKind::Cluster);
    ask(&mut ui, "status");
    assert_eq!(ui.app.contexts(), [Context::QueryBox]);
    assert!(dirs.files().read().queries.is_empty());
    assert!(!dirs.shared().exists() && !dirs.state.path().join("queries").exists());
    // the list opens over a log tab too, which has no query box, and runs in a tab of its own
    dirs.share("all: SCAN Film\n");
    ui.app.perform(Action::OpenLogTab);
    let tabs = ui.app.tabs.tabs.len();
    ui.app.perform(Action::OpenSaved);
    until(&mut ui, "Saved queries (1 found").await;
    ui.press(KeyCode::Enter);
    assert_eq!((ui.app.tabs.tabs.len(), tab(&mut ui).query.as_str()), (tabs + 1, "SCAN Film"));
}

/// A file that cannot be read is said to be so over what the other gave, and a directory that is no project's is not made one
#[tokio::test]
async fn a_file_that_cannot_be_read_stops_nothing() {
    let dirs = Dirs::new();
    dirs.files().save(&saved(Whose::Mine, "all", "SCAN Film"), None).expect("saved");
    dirs.share("all: {query: SCAN Film}\n");
    let mut ui = session(dirs.files()).await;
    ui.terminal.backend_mut().resize(240, 40);
    let drawn = list(&mut ui, 1).await;
    assert!(drawn.contains("queries.yml: `all` is not a query's text"), "{drawn}");
    // and it is not written over
    let refused = dirs.files().save(&saved(Whose::Project, "new", "SCAN Film"), None).unwrap_err();
    assert!(refused.contains("is not a query's text"), "{refused}");
    assert_eq!(std::fs::read_to_string(dirs.shared()).unwrap(), "all: {query: SCAN Film}\n");
    // nowhere is a project that has nothing of one
    let stray = tempfile::tempdir().expect("a temp dir");
    let mut ui = session(Files::open_in(dirs.state.path(), PROD, stray.path())).await;
    assert!(!list(&mut ui, 1).await.contains("no project"));
    ui.press(KeyCode::Esc);
    ask(&mut ui, "SCAN Film");
    typed(&mut ui, "all");
    ui.press(KeyCode::Tab);
    assert!(ui.drawn().contains("it cannot be saved here: "), "{}", ui.drawn());
    ui.press(KeyCode::Enter);
    until(&mut ui, "not saved: ").await;
    assert_eq!(std::fs::read_dir(stray.path()).unwrap().count(), 0);
    // a UI that was given no files says so, and opens all the same
    let mut ui = session(Files::default()).await;
    assert!(list(&mut ui, 0).await.contains("this program keeps none"));
}

/// The list and the prompt are drawn on a terminal of any size, following the cursor over more than they show
#[tokio::test]
async fn they_are_drawn_at_any_size() {
    let dirs = Dirs::new();
    let text: String = (0..30).map(|number| format!("é{number}: SCAN Fil{} -- {}\n", ["m", "n"][number % 2], "é".repeat(90))).collect();
    dirs.share(&text);
    let mut ui = session(dirs.files()).await;
    list(&mut ui, 30).await;
    (0..40).for_each(|_| ui.press(KeyCode::Down));
    assert!(ui.drawn().contains("é29 "), "{}", ui.drawn());
    let sizes = [(1, 1), (3, 5), (12, 9), (31, 12), (80, 24), (400, 60)];
    for (width, height) in sizes {
        ui.terminal.backend_mut().resize(width, height);
        let drawn = ui.drawn();
        // that one is broken is said wherever there is room to
        assert!(width < 31 || drawn.contains("broken"), "{drawn}");
    }
    ui.press(KeyCode::Esc);
    ask(&mut ui, "SCAN Film");
    typed(&mut ui, &"é".repeat(50));
    for (width, height) in sizes {
        ui.terminal.backend_mut().resize(width, height);
        ui.drawn();
    }
}

/// Who may read a file
///
/// # Arguments
///
/// * `path` - The file
fn mode(path: &Path) -> u32 {
    std::fs::metadata(path).expect("the file is there").permissions().mode() & 0o777
}

/// The user's own file is theirs alone, and the project's keeps who may read it, its comments and the link it is by
#[test]
fn a_file_keeps_what_is_not_the_edits() {
    let dirs = Dirs::new();
    let files = dirs.files();
    files.save(&saved(Whose::Mine, "a", "SCAN Film"), None).expect("saved");
    let mine = files.place(Whose::Mine).expect("there is one").to_owned();
    assert!(mine.ends_with("queries/clusters/prod.yml"), "{}", mine.display());
    assert_eq!((mode(&mine), mode(mine.parent().unwrap())), (0o600, 0o700));
    // the project's is another file by a link
    let real = dirs.project.path().join("shared.yml");
    std::fs::write(&real, "# ours\na: SCAN Film # all\n\n# next\nb: LIST Posters\n").unwrap();
    std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o664)).unwrap();
    std::os::unix::fs::symlink(&real, dirs.shared()).unwrap();
    assert!(matches!(files.save(&saved(Whose::Project, "c", "SCAN Film"), None), Ok(Kept::Saved(_))));
    files.remove(&saved(Whose::Project, "a", "SCAN Film")).expect("deleted");
    assert_eq!(std::fs::read_to_string(&real).unwrap(), "# ours\n\n# next\nb: LIST Posters\nc: SCAN Film\n");
    assert_eq!(mode(&real), 0o664);
    assert!(dirs.shared().is_symlink());
    // one that was changed since it was read is neither replaced nor deleted
    let old = files.save(&saved(Whose::Project, "b", "SCAN Film"), Some("LIST Other"));
    assert_eq!(old, Ok(Kept::Taken("LIST Posters".to_owned())));
    assert!(files.remove(&saved(Whose::Project, "b", "LIST Other")).unwrap_err().contains("changed since"));
    // a name that would not be on a line of its own is refused
    for name in ["a\nb".to_owned(), "é".repeat(61)] {
        assert!(files.save(&saved(Whose::Project, &name, "SCAN Film"), None).unwrap_err().contains("one line"));
    }
    // and a layout that is not lines of entries is left to its writer
    dirs.share("{a: SCAN Film}\n");
    let refused = files.save(&saved(Whose::Project, "b", "SCAN Film"), None).unwrap_err();
    assert!(refused.contains("by hand"), "{refused}");
    assert_eq!(std::fs::read_to_string(&real).unwrap(), "{a: SCAN Film}\n");
}

/// Sessions that save to one file at once lose none of each other's queries
#[test]
fn sessions_that_save_at_once_lose_nothing() {
    let dirs = Dirs::new();
    std::thread::scope(|scope| {
        for session in 0..4 {
            let files = dirs.files();
            scope.spawn(move || {
                for number in 0..25 {
                    let query = saved(Whose::Project, &format!("{session} {number}"), "SCAN Film");
                    files.save(&query, None).expect("saved");
                }
            });
        }
    });
    let read = dirs.files().read();
    assert_eq!((read.queries.len(), read.problems.len()), (100, 0));
}
