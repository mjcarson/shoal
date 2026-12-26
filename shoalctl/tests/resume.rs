//! Tests for the sessions kept: the tabs one had opened again with none of them run, the list they are picked from, and what is let go of
//!
//! They are run in a whole UI over the stub node the edits' own tests are of, its sessions in a directory of the test's.

mod films;

use crossterm::event::{Event, KeyCode};
use films::{Film, PATIENCE, QUIET, Session, film};
use shoalctl::app::App;
use shoalctl::components::{OCEAN, RowsAs, TabKind};
use shoalctl::history::Place;
use shoalctl::keymap::{Action, Context};
use shoalctl::resume::{KeptSession, Resume, SessionCap, Sessions, short};
use shoalctl::settings::Settings;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use uuid::Uuid;

/// A write that none of these tests runs
const INSERT: &str = "INSERT INTO Film (id, title) VALUES (9, 'Alien')";

/// The sessions of the cluster these tests are on
///
/// # Arguments
///
/// * `dir` - The state directory
fn sessions(dir: &Path) -> Sessions {
    Sessions::open_in(dir, Place::Cluster("prod"), SessionCap::default())
}

/// The films the node has
fn films() -> Vec<Film> {
    vec![film(1, "Dune"), film(2, "Heat")]
}

/// The statement that reads one of them
///
/// # Arguments
///
/// * `number` - Which
fn select(number: u64) -> String {
    format!("SELECT * FROM Film WHERE id = {}", film(number, "").id)
}

/// Open a UI that keeps its session, on a node of its own
///
/// # Arguments
///
/// * `sessions` - The sessions before it
/// * `resume` - What to resume
async fn open(sessions: &Sessions, resume: Option<Resume>) -> Session {
    let mut ui = Session::over(&films(), films(), true).await;
    ui.app = App::new(ui.shoal.clone()).keeping(sessions.clone(), resume);
    ui
}

/// Open a UI on a session, as `shoalctl resume <id>` does
///
/// # Arguments
///
/// * `sessions` - The sessions
/// * `id` - The session
async fn resumed(sessions: &Sessions, id: Uuid) -> Session {
    let claimed = sessions.claim(id).expect("the session is there");
    open(sessions, Some(Resume::One(Box::new(claimed)))).await
}

/// Have the UI's loop go round once more, for what is open to be kept
///
/// # Arguments
///
/// * `ui` - The UI
async fn turn(ui: &mut Session) {
    ui.app.events().send(shoalctl::AppEvent::Terminal(Event::FocusGained)).await.expect("the loop is there");
    ui.app.step(&mut ui.terminal).await.expect("failed to draw");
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

/// Put a query in the box of the active tab, in the place of what is there
///
/// # Arguments
///
/// * `ui` - The UI
/// * `query` - The query
fn write(ui: &mut Session, query: &str) {
    ui.app.perform(Action::FocusQuery);
    ui.app.perform(Action::ClearQuery);
    ui.app.handle_event(Event::Paste(query.to_owned()));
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

/// How many statements of any kind the node was sent
///
/// # Arguments
///
/// * `ui` - The UI
fn asked(ui: &Session) -> usize {
    let asked = ui.node.asked.lock().unwrap();
    asked.gets.len() + asked.reads.len() + asked.bundles.len() + asked.updates.len() + asked.deletes.len()
}

/// Keep a session of one tab for each query, and hand back its id
///
/// # Arguments
///
/// * `sessions` - The sessions
/// * `queries` - The queries, the last of which is open
async fn keep(sessions: &Sessions, queries: &[&str]) -> Uuid {
    let mut ui = open(sessions, None).await;
    for (at, query) in queries.iter().enumerate() {
        if at > 0 {
            ui.app.perform(Action::NewTab);
        }
        write(&mut ui, query);
    }
    turn(&mut ui).await;
    ui.app.kept().expect("the session is kept")
}

/// The sessions there are, the one changed last first
///
/// # Arguments
///
/// * `sessions` - The sessions
fn all(sessions: &Sessions) -> Vec<KeptSession> {
    sessions.read().sessions.into_iter().map(|listed| listed.session).collect()
}

/// A session's tabs come back as they were, each query in its box and none of them sent, until one is run
#[tokio::test]
async fn a_sessions_tabs_are_offered_after_a_restart_and_none_is_run() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let mut ui = open(&sessions, None).await;
    // a read that was run, a copy of its rows beside it, a write that was not, and a tab with no query of its own
    write(&mut ui, &select(1));
    ui.press(KeyCode::Enter);
    until(&mut ui, "Dune").await;
    ui.app.query_focused = false;
    ui.app.perform(Action::SplitBeside);
    ui.app.perform(Action::NewTab);
    write(&mut ui, INSERT);
    ui.app.perform(Action::OpenLogTab);
    ui.app.perform(Action::NewTab);
    write(&mut ui, &select(2));
    turn(&mut ui).await;
    let before = asked(&ui);
    assert_eq!(before, 1);
    let id = ui.app.kept().expect("the session is kept");
    drop(ui);
    // it is offered, by the query that was open last
    let kept = all(&sessions);
    assert_eq!((kept.len(), kept[0].id, kept[0].name()), (1, id, select(2)));
    assert!(kept[0].told().starts_with("5 tabs in 2 panes: Film"), "{}", kept[0].told());
    // and opened from the list
    let mut ui = open(&sessions, Some(Resume::Pick)).await;
    assert_eq!(ui.app.contexts(), [Context::Sessions]);
    let drawn = until(&mut ui, "Sessions (1 found").await;
    assert!(drawn.contains(&select(2)) && drawn.contains(&short(id)), "{drawn}");
    ui.press(KeyCode::Enter);
    let drawn = until(&mut ui, "not run since this session was resumed").await;
    let tabs: Vec<_> = ui.app.tabs.tabs.iter().map(|tab| (tab.kind, tab.query.clone())).collect();
    let query = |text: &str| (TabKind::Query, text.to_owned());
    // the copy stands after the tab it is of, and neither has rows
    assert_eq!(tabs, [query(&select(1)), query(&select(1)), query(INSERT), (TabKind::Log, String::new()), query(&select(2))]);
    assert!(ui.app.tabs.tabs.iter().all(|tab| tab.grid.is_none()), "{drawn}");
    assert_eq!(ui.app.tabs.active, 4);
    // laid out as it was
    turn(&mut ui).await;
    assert_eq!(ui.app.kept(), Some(id));
    let again = all(&sessions);
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].open, kept[0].open);
    assert_eq!(again[0].created, kept[0].created);
    // and nothing was sent for any of it
    tokio::time::sleep(QUIET).await;
    assert_eq!(asked(&ui), 0);
    assert!(ui.app.history().ran().is_empty());
    // until the query in the box is run
    ui.press(KeyCode::Enter);
    until(&mut ui, "Heat").await;
    assert_eq!(asked(&ui), 1);
}

/// A tab comes back called what it was, by the user or by its query, with its emoji, and a name given can still be cleared
#[tokio::test]
async fn a_tabs_name_and_emoji_come_back() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let mut ui = open(&sessions, None).await;
    // one called by its query, one by the user after its query ran, and one that ran nothing
    write(&mut ui, &select(1));
    ui.press(KeyCode::Enter);
    ui.app.perform(Action::NewTab);
    write(&mut ui, &select(2));
    ui.press(KeyCode::Enter);
    ui.app.tabs.get_active_mut().expect("a tab").name.give("mine");
    ui.app.perform(Action::NewTab);
    write(&mut ui, INSERT);
    let before: Vec<_> = ui.app.tabs.tabs.iter().map(|tab| tab.name.clone()).collect();
    let names: Vec<_> = before.iter().map(|name| name.plain()).collect();
    assert_eq!(names, ["Film", "mine", "New query"]);
    turn(&mut ui).await;
    let id = ui.app.kept().expect("the session is kept");
    drop(ui);
    let mut ui = resumed(&sessions, id).await;
    let after: Vec<_> = ui.app.tabs.tabs.iter().map(|tab| tab.name.clone()).collect();
    assert_eq!(after, before);
    // what it is called without the name is kept too
    ui.app.tabs.tabs[1].name.give("");
    assert_eq!(ui.app.tabs.tabs[1].name.plain(), "Film");
    // added to a UI that has one of its emoji already, that tab is given another, and not one a later tab is to have back
    drop(ui);
    let mut ui = Session::over(&films(), films(), true).await;
    let app = App::new(ui.shoal.clone()).keeping(sessions.clone(), None);
    ui.reopen(app);
    let coming = [before[1].emoji().unwrap(), before[2].emoji().unwrap()];
    // every other ocean animal is in use, so that one picked with no thought for those is one of them
    let used: Vec<_> = OCEAN.iter().copied().filter(|emoji| !coming.contains(emoji)).collect();
    for _ in 1..used.len() {
        ui.app.perform(Action::NewTab);
    }
    for (tab, emoji) in ui.app.tabs.tabs.iter_mut().zip(&used) {
        tab.name.wear(Some(*emoji));
    }
    ui.app.perform(Action::OpenSessions);
    until(&mut ui, "Sessions (1 found").await;
    ui.press(KeyCode::Enter);
    until(&mut ui, "not run since").await;
    let emoji: Vec<_> = ui.app.tabs.tabs.iter().filter_map(|tab| tab.name.emoji()).collect();
    let all = used.len() + 3;
    assert_eq!((emoji.len(), emoji.iter().collect::<std::collections::HashSet<_>>().len()), (all, all), "{emoji:?}");
    assert_eq!(emoji[used.len() + 1..], coming);
}

/// A session kept before a tab was named by its query is read, a label somebody gave told from one that nobody did
#[tokio::test]
async fn a_session_kept_before_names_is_still_read() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let id = keep(&sessions, &["SCAN Film", "SCAN Film LIMIT 1", "SCAN Film LIMIT 2", "SCAN Film LIMIT 3"]).await;
    // as that shoalctl wrote it: a label, and what the tab is about
    let path = sessions.place().unwrap().join(format!("{id}.json"));
    let mut kept: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let old = [("¯\\_(ツ)_/¯", Some("Film")), ("New Tab", None), ("Film", Some("Film")), ("dune", Some("dune"))];
    for (tab, (label, about)) in kept["open"]["tabs"].as_array_mut().expect("its tabs").iter_mut().zip(old) {
        let tab = tab.as_object_mut().expect("a tab");
        assert!(["given", "default", "emoji"].iter().all(|key| tab.remove(*key).is_some()), "{tab:?}");
        tab.insert("label".to_owned(), label.into());
        tab.insert("about".to_owned(), about.into());
    }
    std::fs::write(&path, kept.to_string()).unwrap();
    let ui = resumed(&sessions, id).await;
    let names: Vec<_> = ui.app.tabs.tabs.iter().map(|tab| (tab.name.plain(), tab.name.given())).collect();
    assert_eq!(names, [("Film", None), ("New query", None), ("Film", None), ("dune", Some("dune"))]);
    // each has an emoji all the same
    assert!(ui.app.tabs.tabs.iter().all(|tab| tab.name.emoji().is_some()));
}

/// A session is kept as it changes, so one that ends with no way out is there as it was a moment before
#[tokio::test]
async fn a_session_is_kept_without_an_exit() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let mut ui = open(&sessions, None).await;
    write(&mut ui, "SCAN Film LIMIT 5");
    turn(&mut ui).await;
    // the UI is still open, and is never told to end
    let kept = tokio::time::timeout(PATIENCE, async {
        loop {
            if let [kept] = &all(&sessions)[..] {
                break kept.clone();
            }
            tokio::time::sleep(QUIET).await;
        }
    })
    .await
    .expect("it was never written");
    assert_eq!(kept.name(), "SCAN Film LIMIT 5");
    // only its owner may read what the query holds
    let file = sessions.place().unwrap().join(format!("{}.json", kept.id));
    assert_eq!(std::fs::metadata(file).unwrap().permissions().mode() & 0o777, 0o600);
}

/// A session is named by the query that was open last, whatever is opened after it that has none
#[tokio::test]
async fn a_session_is_named_by_the_query_open_last() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let mut ui = open(&sessions, None).await;
    write(&mut ui, "SCAN Film LIMIT 5");
    turn(&mut ui).await;
    ui.app.perform(Action::NewTab);
    write(&mut ui, &select(1));
    turn(&mut ui).await;
    ui.app.perform(Action::OpenLogTab);
    turn(&mut ui).await;
    ui.app.kept();
    assert_eq!(all(&sessions)[0].name(), select(1));
}

/// A UI in which nothing was typed leaves nothing, and neither does one that is told to keep none
#[tokio::test]
async fn nothing_is_kept_where_there_is_nothing_to_keep() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let kept = sessions(dir.path());
    let mut ui = open(&kept, None).await;
    ui.app.perform(Action::NewTab);
    turn(&mut ui).await;
    assert_eq!(ui.app.kept(), None);
    let none = Sessions::open_in(dir.path(), Place::Cluster("prod"), SessionCap { keep: 0, max_age: None });
    let mut ui = open(&none, None).await;
    write(&mut ui, "SCAN Film");
    turn(&mut ui).await;
    assert_eq!(ui.app.kept(), None);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    // which the list says
    ui.app.perform(Action::OpenSessions);
    until(&mut ui, "keeps none").await;
}

/// A session open elsewhere is marked so, is not deleted, and is resumed as a copy, each going on in a file of its own
#[tokio::test]
async fn a_session_open_elsewhere_is_resumed_as_a_copy() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let id = keep(&sessions, &["SCAN Film LIMIT 5"]).await;
    let mut first = resumed(&sessions, id).await;
    let mut second = open(&sessions, Some(Resume::Pick)).await;
    let drawn = until(&mut second, "Sessions (1 found").await;
    assert!(drawn.contains("open elsewhere"), "{drawn}");
    second.control('d');
    second.control('d');
    until(&mut second, "is open in another shoalctl").await;
    second.press(KeyCode::Enter);
    until(&mut second, "not run since").await;
    // each changes its own
    write(&mut first, "SCAN Film LIMIT 6");
    turn(&mut first).await;
    write(&mut second, "SCAN Film LIMIT 7");
    turn(&mut second).await;
    assert_eq!(first.app.kept(), Some(id));
    let copy = second.app.kept().expect("the copy is kept");
    assert_ne!(copy, id);
    let mut names: Vec<_> = all(&sessions).iter().map(|kept| (kept.id == copy, kept.name())).collect();
    names.sort();
    assert_eq!(names, [(false, "SCAN Film LIMIT 6".to_owned()), (true, "SCAN Film LIMIT 7".to_owned())]);
    // and nobody holds either any more
    assert!(sessions.read().sessions.iter().all(|listed| !listed.open));
}

/// Resumed into a UI in use, a session's tabs are added after those open, which keep their rows and staged edits
#[tokio::test]
async fn a_session_resumed_into_a_ui_in_use_loses_nothing_there() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let id = keep(&sessions, &["SCAN Film LIMIT 5", INSERT]).await;
    let mut ui = Session::over(&films(), films(), true).await;
    let app = App::new(ui.shoal.clone()).keeping(sessions.clone(), None);
    ui.reopen(app);
    ui.edit(1, films::OVERVIEW, "Dune II");
    let staged = ui.updates();
    ui.app.perform(Action::OpenSessions);
    until(&mut ui, "Sessions (1 found").await;
    ui.press(KeyCode::Enter);
    until(&mut ui, "not run since").await;
    let queries: Vec<_> = ui.app.tabs.tabs.iter().map(|tab| tab.query.as_str()).collect();
    assert_eq!(queries[1..], ["SCAN Film LIMIT 5", INSERT]);
    assert_eq!(ui.app.tabs.active, 2);
    assert_eq!((ui.updates(), staged.len()), (staged, 1));
    tokio::time::sleep(QUIET).await;
    assert_eq!(asked(&ui), 0);
    // it is a session of its own still, and the other is as it was
    turn(&mut ui).await;
    assert_ne!(ui.app.kept().expect("it is kept"), id);
    let other = all(&sessions).into_iter().find(|kept| kept.id == id).expect("it is there");
    assert_eq!(other.open.tabs.len(), 2);
}

/// A session is found by what is typed, said what it is for and deleted on the second press, and the list is left
#[tokio::test]
async fn the_list_finds_describes_and_deletes() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let scan = keep(&sessions, &["SCAN Film LIMIT 5"]).await;
    let insert = keep(&sessions, &[INSERT]).await;
    let mut ui = open(&sessions, None).await;
    write(&mut ui, "SCAN Film LIMIT 6");
    turn(&mut ui).await;
    ui.app.perform(Action::OpenSessions);
    until(&mut ui, "found").await;
    typed(&mut ui, "limit 5");
    let drawn = ui.drawn();
    assert!(drawn.contains("Sessions (1 found") && !drawn.contains("Alien"), "{drawn}");
    // what it is for is said in the place of what its tabs tell
    ui.control('e');
    assert_eq!(ui.app.contexts(), [Context::DescribeSession]);
    typed(&mut ui, "the first five");
    ui.press(KeyCode::Enter);
    until(&mut ui, "· the first five").await;
    let described = |id| all(&sessions).into_iter().find(|kept| kept.id == id).map(|kept| (kept.description.clone(), kept.told()));
    assert_eq!(described(scan), Some((Some("the first five".to_owned()), "the first five".to_owned())));
    // typing it and giving up on it leaves it
    ui.control('e');
    typed(&mut ui, " or so");
    ui.press(KeyCode::Esc);
    assert_eq!(ui.app.contexts(), [Context::Sessions]);
    // an empty one goes back to what they tell
    ui.control('e');
    (0.."the first five".len()).for_each(|_| ui.press(KeyCode::Backspace));
    ui.press(KeyCode::Enter);
    until(&mut ui, "· 1 tab: Film").await;
    assert_eq!(described(scan), Some((None, "1 tab: Film".to_owned())));
    // one press asks, and a move takes that back
    ui.control('d');
    assert!(ui.drawn().contains(&format!("delete `{}`?", short(scan))), "{}", ui.drawn());
    ui.press(KeyCode::Down);
    ui.control('d');
    assert!(described(scan).is_some());
    ui.control('d');
    until(&mut ui, "no session matches this").await;
    assert_eq!((described(scan), described(insert).is_some()), (None, true));
    // the list is left with nothing opened
    ui.press(KeyCode::Esc);
    assert_eq!(ui.app.contexts(), [Context::QueryBox]);
    assert_eq!(ui.app.tabs.tabs.len(), 1);
}

/// What this session is for is kept with it, and it is neither deleted nor opened a second time from its own list
#[tokio::test]
async fn this_session_is_described_and_not_deleted() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let id = keep(&sessions, &["SCAN Film LIMIT 5"]).await;
    let mut ui = resumed(&sessions, id).await;
    ui.app.perform(Action::OpenSessions);
    let drawn = until(&mut ui, "Sessions (1 found").await;
    assert!(drawn.contains("this one"), "{drawn}");
    ui.control('d');
    assert!(ui.drawn().contains("is not deleted"), "{}", ui.drawn());
    ui.control('e');
    ui.app.handle_event(Event::Paste("films, five at a time".to_owned()));
    ui.press(KeyCode::Enter);
    until(&mut ui, "Sessions (1 found").await;
    ui.press(KeyCode::Enter);
    assert_eq!(ui.app.contexts(), [Context::QueryBox]);
    assert_eq!(ui.app.tabs.tabs.len(), 1);
    // it stays through a change of what is open
    write(&mut ui, "SCAN Film LIMIT 6");
    turn(&mut ui).await;
    assert_eq!(ui.app.kept(), Some(id));
    let kept = all(&sessions);
    assert_eq!((kept.len(), kept[0].name(), kept[0].told()), (1, "SCAN Film LIMIT 6".to_owned(), "films, five at a time".to_owned()));
}

/// Room is made for a session as it is first written, of those that changed longest ago
#[tokio::test]
async fn the_oldest_sessions_make_room() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let two = Sessions::open_in(dir.path(), Place::Cluster("prod"), SessionCap { keep: 2, max_age: None });
    let mut ids = Vec::new();
    for query in ["SCAN Film LIMIT 1", "SCAN Film LIMIT 2", "SCAN Film LIMIT 3"] {
        ids.push(keep(&two, &[query]).await);
        // no two changed in the same millisecond
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let left: Vec<_> = all(&two).iter().map(|kept| kept.id).collect();
    assert_eq!(left, [ids[2], ids[1]]);
}

/// A session whose layout does not fit its tabs is opened in one pane, and a cursor inside no query is put at its end
#[tokio::test]
async fn a_session_somebody_edited_is_still_opened() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    let id = keep(&sessions, &["SCAN Film LIMIT 5", "SCAN Film LIMIT 6"]).await;
    let file = sessions.place().unwrap().join(format!("{id}.json"));
    let mut json: shoal::serde_json::Value = shoal::serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    json["open"]["layout"] = shoal::serde_json::json!({"pane": 7});
    json["open"]["tabs"][1]["cursor"] = 4_000.into();
    json["open"]["tabs"][1]["rows_as"] = "detail".into();
    std::fs::write(&file, json.to_string()).unwrap();
    let mut ui = resumed(&sessions, id).await;
    let drawn = ui.drawn();
    assert!(drawn.contains("SCAN Film LIMIT 6"), "{drawn}");
    let tab = ui.app.tabs.get_active().expect("a tab is open");
    assert_eq!((tab.query_cursor, tab.kept().rows_as), ("SCAN Film LIMIT 6".len(), RowsAs::Detail));
    // and it can still be typed in and run
    typed(&mut ui, "0");
    assert_eq!(ui.app.tabs.get_active().unwrap().query, "SCAN Film LIMIT 60");
}

/// The list is drawn at any size a terminal has
#[tokio::test]
async fn the_list_is_drawn_at_any_size() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let sessions = sessions(dir.path());
    keep(&sessions, &["SCAN Film LIMIT 5"]).await;
    let mut ui = open(&sessions, Some(Resume::Pick)).await;
    until(&mut ui, "Sessions (1 found").await;
    for (width, height) in [(1, 1), (8, 5), (20, 9), (60, 12), (300, 80)] {
        ui.terminal = ratatui::Terminal::new(ratatui::backend::TestBackend::new(width, height)).expect("a terminal in memory");
        ui.drawn();
    }
}

/// A UI opened with the settings of a cluster takes them all, how many sessions are kept with them
#[tokio::test]
async fn a_ui_is_opened_with_settings_and_sessions() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let mut ui = Session::over(&films(), films(), true).await;
    let settings = Settings { sessions: SessionCap { keep: 5, max_age: None }, ..Settings::default() };
    let kept = Sessions::open_in(dir.path(), Place::Cluster("prod"), settings.sessions);
    ui.app = App::with_settings(ui.shoal.clone(), settings).keeping(kept.clone(), None);
    write(&mut ui, "SCAN Film");
    turn(&mut ui).await;
    assert!(ui.app.kept().is_some());
    assert_eq!(all(&kept).len(), 1);
}
