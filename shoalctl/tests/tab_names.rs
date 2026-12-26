//! Tests for what a tab is called: the table or the bucket its query reads, or what the user calls it, after an emoji of its own
//!
//! They are run in a whole UI over the stub node the edits' own tests are of, but for the name a statement has, which needs no node.

use crossterm::event::{Event, KeyCode, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoalctl::app::App;
use shoalctl::components::{NEW_QUERY, OCEAN, OTHERS, Statement, Tab, pick};
use shoalctl::keymap::{Action, Context, Keymap, KeysConfig, Preset};
use shoalctl::saved::{Files, PROJECT_FILE};
use shoalctl::settings::{Settings, TabEmoji};
use std::collections::HashSet;
use unicode_width::UnicodeWidthChar;

mod films;

use films::{EditDbClient, PATIENCE, Session, film};

/// A table read by its key
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "NameDb")]
pub struct Movie {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The title
    #[shoal(filter, update)]
    pub title: String,
}

/// A table with a declared order
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "NameDb", spread = 1)]
pub struct Reading {
    /// The sensor, which places a reading
    #[shoal(partition, place)]
    pub sensor: String,
    /// The day, which orders a sensor's
    #[shoal(partition, order = desc)]
    pub day: u32,
    /// What was read, which an entry covers
    #[shoal(cover)]
    pub value: u64,
}

/// Names the bucket the posters are in
pub struct Posters;

/// A schema with a table of each kind and a bucket
#[shoal::db(client)]
pub struct NameDb {
    /// The movies
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
    /// The readings
    pub reading: PersistentUnsortedTable<Reading, FileSystem>,
    /// The posters
    pub posters: Bucket<Posters>,
}

/// The names of the open tabs, without their emoji
///
/// # Arguments
///
/// * `ui` - The UI
fn names(ui: &Session) -> Vec<&str> {
    ui.app.tabs.tabs.iter().map(|tab| tab.name.plain()).collect()
}

/// The tab shown
///
/// # Arguments
///
/// * `ui` - The UI
fn tab(ui: &mut Session) -> &mut Tab<EditDbClient> {
    ui.app.tabs.get_active_mut().expect("a tab is open")
}

/// A UI with nothing in its first tab, on a node of its own that has one film
async fn blank() -> Session {
    let films = [film(1, "Dune")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    ui.app = App::new(ui.shoal.clone());
    ui
}

/// The statement that reads the film the node has
fn select() -> String {
    format!("SELECT * FROM Film WHERE id = {}", film(1, "").id)
}

/// Run a statement in the active tab, waiting for nothing, and leave the query box
///
/// # Arguments
///
/// * `ui` - The UI
/// * `statement` - The statement
fn run(ui: &mut Session, statement: &str) {
    ui.app.perform(Action::FocusQuery);
    let tab = tab(ui);
    tab.query = statement.to_owned();
    tab.query_cursor = statement.len();
    tab.completion.close();
    ui.press(KeyCode::Enter);
    ui.app.query_focused = false;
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

/// Press the left button somewhere, then draw as the event loop would
///
/// # Arguments
///
/// * `ui` - The UI
/// * `at` - The column and the row
fn click(ui: &mut Session, at: (u16, u16)) {
    let kind = MouseEventKind::Down(MouseButton::Left);
    ui.app.handle_event(Event::Mouse(MouseEvent { kind, column: at.0, row: at.1, modifiers: KeyModifiers::NONE }));
    ui.drawn();
}

/// A tab that ran nothing is said to be a new query, the first and those after it alike
#[tokio::test]
async fn a_tab_that_ran_nothing_is_a_new_query() {
    let mut ui = blank().await;
    ui.app.perform(Action::NewTab);
    assert_eq!(names(&ui), [NEW_QUERY; 2]);
    let drawn = ui.drawn();
    assert!(drawn.contains(NEW_QUERY) && !drawn.contains('ツ') && !drawn.contains("New Tab"), "{drawn}");
    // and typing one that is not run names nothing
    ui.app.perform(Action::FocusQuery);
    ui.app.handle_event(Event::Paste(select()));
    assert_eq!(names(&ui), [NEW_QUERY; 2]);
}

/// Every statement that is of a table or a bucket says which, one of another by what that is of
#[test]
fn a_statement_is_of_its_table_or_bucket() {
    let of = |query: &str| {
        let parsed = Statement::<NameDbClient>::parse(query);
        parsed.unwrap_or_else(|error| panic!("{query}: {}", error.message)).of()
    };
    for (query, name) in [
        ("SELECT * FROM Movie WHERE id = 1", "Movie"),
        ("SELECT COUNT(*) FROM Movie WHERE id = 1", "Movie"),
        ("SCAN Movie", "Movie"),
        ("SCAN COUNT(*) FROM Reading", "Reading"),
        ("SCAN Reading UNDER sensor = 'a'", "Reading"),
        ("SHOW LARGEST PARTITIONS OF Reading", "Reading"),
        ("LIST Posters", "Posters"),
        ("INSERT INTO Movie (id, title) VALUES (1, 'Heat')", "Movie"),
        ("UPDATE Movie SET title = 'Heat' WHERE id = 1", "Movie"),
        ("DELETE FROM Movie WHERE id = 1", "Movie"),
        ("IMPORT ./movies.csv INTO Movie", "Movie"),
        ("EXPLAIN SELECT * FROM Movie WHERE id = 1", "Movie"),
        ("WATCH 5s SCAN COUNT(*) FROM Movie", "Movie"),
        ("WATCH LIST Posters", "Posters"),
    ] {
        assert_eq!(of(query).as_deref(), Some(name), "{query}");
    }
    // these are of none, so a tab goes on being called what it was
    for query in ["SOURCE ./movies.shql", "SET", "SET LEVEL quorum"] {
        assert_eq!(of(query), None, "{query}");
    }
}

/// A query names its tab as it is run, and one that is refused, or a write only previewed, does not
#[tokio::test]
async fn a_query_names_its_tab_once_it_runs() {
    let mut ui = blank().await;
    run(&mut ui, "SELECT * FROM Flim WHERE id = 1");
    assert!(tab(&mut ui).error.is_some());
    assert_eq!(names(&ui), [NEW_QUERY]);
    run(&mut ui, "INSERT INTO Film (id, title, overview, score, runtime) VALUES (9, 'Alien', 'In space', 9, 117)");
    assert!(tab(&mut ui).preview.is_some(), "{}", ui.drawn());
    assert_eq!(names(&ui), [NEW_QUERY]);
    run(&mut ui, &select());
    assert_eq!(names(&ui), ["Film"]);
    // how the session is set is an answer of no table
    run(&mut ui, "SET");
    assert_eq!(names(&ui), ["Film"]);
}

/// A name the user gives stays whatever is run, and one that is emptied goes back to the table that was read last
#[tokio::test]
async fn a_name_given_stays_until_it_is_cleared() {
    for preset in [Preset::Vim, Preset::Plain] {
        let mut ui = blank().await;
        let keymap = Keymap::new(&KeysConfig { preset: Some(preset), ..KeysConfig::default() }).expect("a preset is refused");
        ui.app = App::with_keymap(ui.shoal.clone(), keymap);
        ui.app.query_focused = false;
        typed(&mut ui, " ,");
        assert_eq!(ui.app.contexts(), [Context::RenameTab], "{preset:?}");
        assert!(ui.app.hints().iter().any(|(key, does)| (key.as_str(), *does) == ("enter", "keep")), "{:?}", ui.app.hints());
        // it is typed in, and pasted into, and none of it is a key
        typed(&mut ui, "q x");
        ui.app.handle_event(Event::Paste("yz\n".to_owned()));
        assert!(ui.drawn().contains("with no name it is called New query"), "{}", ui.drawn());
        // leaving it changes nothing
        ui.press(KeyCode::Esc);
        assert_eq!(names(&ui), [NEW_QUERY]);
        typed(&mut ui, " ,");
        ui.app.handle_event(Event::Paste("  mine too ".to_owned()));
        ui.press(KeyCode::Enter);
        assert_eq!(names(&ui), ["mine too"]);
        run(&mut ui, &select());
        assert_eq!(names(&ui), ["mine too"]);
        // it is there to be changed, and none is the table's again
        typed(&mut ui, " ,");
        assert!(ui.drawn().contains("name: mine too"), "{}", ui.drawn());
        assert!(ui.drawn().contains("with no name it is called Film"), "{}", ui.drawn());
        (0..8).for_each(|_| ui.press(KeyCode::Backspace));
        ui.press(KeyCode::Enter);
        assert_eq!(names(&ui), ["Film"]);
    }
}

/// A tab opened from a saved query keeps that query's name, as one the user gave, and one the user named already keeps theirs
#[tokio::test]
async fn a_saved_querys_name_is_one_given() {
    let (state, project) = (tempfile::tempdir().expect("a temp dir"), tempfile::tempdir().expect("a temp dir"));
    std::fs::write(project.path().join("Cargo.toml"), "").expect("the project is written");
    std::fs::write(project.path().join(PROJECT_FILE), format!("dune: {}\n", select())).expect("the queries are written");
    for (before, after) in [(None, "dune"), (Some("mine"), "mine")] {
        let mut ui = blank().await;
        let files = Files::open_in(state.path(), shoalctl::history::Place::Cluster("prod"), project.path());
        ui.app = App::new(ui.shoal.clone()).saving(files);
        before.into_iter().for_each(|name| tab(&mut ui).name.give(name));
        // its file is read on a task
        ui.app.perform(Action::OpenSaved);
        let read = async {
            while !ui.drawn().contains("Saved queries (1 found") {
                ui.app.step(&mut ui.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, read).await.expect("the saved queries were never read");
        ui.press(KeyCode::Enter);
        assert_eq!(names(&ui), [after]);
        run(&mut ui, &select());
        assert_eq!(names(&ui), [after]);
        // and without it the tab is called by its table
        tab(&mut ui).name.give("");
        assert_eq!(names(&ui), ["Film"]);
    }
}

/// A copy of a tab's rows is called after the tab, and by its own query once it runs one
#[tokio::test]
async fn a_held_copy_is_named_after_its_tab() {
    let films = [film(1, "Dune")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    tab(&mut ui).name.give("mine");
    ui.drawn();
    ui.app.perform(Action::SplitBeside);
    assert_eq!(names(&ui), ["mine", "mine (held)"]);
    let emoji: HashSet<_> = ui.app.tabs.tabs.iter().filter_map(|tab| tab.name.emoji()).collect();
    assert_eq!(emoji.len(), 2);
    ui.app.perform(Action::NextPane);
    run(&mut ui, &select());
    assert_eq!(names(&ui), ["mine", "Film"]);
}

/// Every emoji is one character, two cells wide, and listed once
#[test]
fn an_emoji_is_two_cells_wide() {
    let all = [OCEAN, OTHERS].concat();
    assert!(all.iter().all(|emoji| emoji.width() == Some(2)), "{all:?}");
    assert_eq!(all.iter().collect::<HashSet<_>>().len(), all.len());
}

/// No two tabs of queries share an emoji while one is free, those of the ocean go first, and a closed tab's is free again
#[tokio::test]
async fn no_two_tabs_share_an_emoji() {
    let mut ui = blank().await;
    let all = OCEAN.len() + OTHERS.len();
    (1..all).for_each(|_| ui.app.perform(Action::NewTab));
    let given: Vec<char> = ui.app.tabs.tabs.iter().filter_map(|tab| tab.name.emoji()).collect();
    assert_eq!((given.len(), given.iter().collect::<HashSet<_>>().len()), (all, all));
    let (first, rest) = given.split_at(OCEAN.len());
    assert!(first.iter().all(|emoji| OCEAN.contains(emoji)) && rest.iter().all(|emoji| OTHERS.contains(emoji)), "{given:?}");
    // the one that is let go of is the only one there is to give
    ui.app.tabs.set_active(3);
    ui.app.perform(Action::CloseTab);
    ui.app.perform(Action::NewTab);
    assert_eq!(tab(&mut ui).name.emoji(), Some(given[3]));
    // and one more tab than there are has one all the same
    ui.app.perform(Action::NewTab);
    assert!(tab(&mut ui).name.emoji().is_some());
    // which one is given is not the same every time
    let picked: HashSet<char> = (0..200).map(|_| pick(&[])).collect();
    assert!(picked.len() > 1 && picked.iter().all(|emoji| OCEAN.contains(emoji)), "{picked:?}");
}

/// A tab with no query has no emoji, and none has where a setting says so
#[tokio::test]
async fn an_emoji_is_a_querys_and_can_be_turned_off() {
    let mut ui = blank().await;
    ui.app.perform(Action::OpenLogTab);
    assert_eq!(tab(&mut ui).name.emoji(), None);
    assert_eq!(tab(&mut ui).name.shown(), "Log");
    // it can be named, and goes back to what it was
    tab(&mut ui).name.give("errors");
    assert_eq!(names(&ui), [NEW_QUERY, "errors"]);
    tab(&mut ui).name.give("");
    assert_eq!(names(&ui), [NEW_QUERY, "Log"]);
    ui.app = App::with_settings(ui.shoal.clone(), Settings { tab_emoji: TabEmoji(false), ..Settings::default() });
    ui.app.perform(Action::NewTab);
    assert!(ui.app.tabs.tabs.iter().all(|tab| tab.name.emoji().is_none()));
    let drawn = ui.drawn();
    assert!(!drawn.contains(|c| OCEAN.contains(&c) || OTHERS.contains(&c)), "{drawn}");
}

/// Each cell of a tab in the bar opens it, whatever it and those before it are called, and none of the gap after it does
#[tokio::test]
async fn a_click_opens_the_tab_it_is_on() {
    let mut ui = blank().await;
    ui.app.query_focused = false;
    (0..2).for_each(|_| ui.app.perform(Action::NewTab));
    for (tab, name) in ui.app.tabs.tabs.iter_mut().zip(["one", "映画 🎬", "three"]) {
        tab.name.give(name);
    }
    ui.drawn();
    // where each tab is, by how wide it is said to be: an emoji and the blanks around it and the name
    let mut from = 1;
    for (at, wide) in [3, 7, 5].into_iter().enumerate() {
        let to = from + wide + 5;
        for x in from..to {
            ui.app.tabs.set_active((at + 1) % 3);
            click(&mut ui, (x, 1));
            assert_eq!(ui.app.tabs.active, at, "column {x}");
        }
        // what is drawn there begins with its emoji
        let emoji = ui.app.tabs.tabs[at].name.emoji().expect("a tab of queries has one").to_string();
        assert_eq!(ui.terminal.backend().buffer()[(from + 1, 1)].symbol(), emoji);
        ui.app.tabs.set_active((at + 1) % 3);
        click(&mut ui, (to, 1));
        assert_eq!(ui.app.tabs.active, (at + 1) % 3, "the gap at {to}");
        from = to + 1;
    }
}

/// A second click in the place of the first names the tab, and one in another tab only opens that
#[tokio::test]
async fn a_double_click_names_the_tab() {
    let mut ui = blank().await;
    ui.app.perform(Action::NewTab);
    ui.drawn();
    // the first tab is of an emoji, its name and three blanks, so the second begins past those
    let second = 1 + u16::try_from(NEW_QUERY.len()).unwrap() + 5 + 1;
    click(&mut ui, (3, 1));
    click(&mut ui, (second + 2, 1));
    assert_ne!(ui.app.contexts(), [Context::RenameTab]);
    click(&mut ui, (second + 2, 1));
    assert_eq!(ui.app.contexts(), [Context::RenameTab]);
    typed(&mut ui, "b");
    ui.press(KeyCode::Enter);
    assert_eq!(names(&ui), [NEW_QUERY, "b"]);
    // a third click is the first of another two
    click(&mut ui, (second + 2, 1));
    assert_ne!(ui.app.contexts(), [Context::RenameTab]);
}
