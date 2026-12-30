//! Tests for the palette: every action listed with its keys and done as they would do it, and the tables, the buckets and the
//! saved queries it opens
//!
//! These send a whole [`App`] a terminal's events, over a listener that answers the handshake and nothing after it, so a tab that
//! runs something goes on waiting for it.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::{ListedObject, Shoal};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self};
use shoal::traits::QuerySupport;
use shoalctl::app::{App, Mode};
use shoalctl::components::{Found, Grid, ListingState, Reach, ScanRead, Tab, TabKind};
use shoalctl::history::Place;
use shoalctl::keymap::{Action, Context, Keymap, KeysConfig, Preset};
use shoalctl::saved::{Files, PROJECT_FILE};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A table
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PaletteDb")]
pub struct Film {
    /// The partition key for this film
    #[shoal(partition)]
    pub id: u64,
    /// The title of this film
    #[shoal(filter, update)]
    pub title: String,
}

/// Names the bucket the films' posters are in
pub struct Posters;

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct PaletteDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// Their posters
    pub posters: Bucket<Posters>,
}

/// How long anything that should happen is waited for
const PATIENCE: Duration = Duration::from_secs(10);

/// The keys that are written by a name
const NAMED: &[(&str, KeyCode)] = &[
    ("space", KeyCode::Char(' ')),
    ("enter", KeyCode::Enter),
    ("tab", KeyCode::Tab),
    ("esc", KeyCode::Esc),
    ("backspace", KeyCode::Backspace),
    ("delete", KeyCode::Delete),
    ("insert", KeyCode::Insert),
    ("left", KeyCode::Left),
    ("right", KeyCode::Right),
    ("up", KeyCode::Up),
    ("down", KeyCode::Down),
    ("home", KeyCode::Home),
    ("end", KeyCode::End),
    ("pageup", KeyCode::PageUp),
    ("pagedown", KeyCode::PageDown),
    ("f1", KeyCode::F(1)),
    ("f2", KeyCode::F(2)),
];

/// Accept one connection's handshake, then read what it sends and answer none of it
///
/// # Arguments
///
/// * `sock` - The connection a client opened
async fn accept_and_ignore(mut sock: TcpStream) -> std::io::Result<()> {
    // read the client's hello and accept it, asking nothing of it
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: PaletteDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: protocol::DEFAULT_MAX_FRAME_BYTES,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: 0,
        max_body_log2: 0,
    };
    sock.write_all(&ack.frame(protocol::DEFAULT_MAX_FRAME_BYTES).expect("an ack frame")).await?;
    // drain the connection until the client goes away
    let mut sink = [0u8; 1024];
    while sock.read(&mut sink).await? > 0 {}
    Ok(())
}

/// A client connected to a listener that answers no query
async fn client() -> Arc<Shoal<PaletteDbClient>> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    // take every connection the client's pool opens
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_ignore(sock));
        }
    });
    Arc::new(Shoal::<PaletteDbClient>::new(&addr).await.expect("failed to connect"))
}

/// The keymap of a preset
///
/// # Arguments
///
/// * `preset` - The preset
fn preset(preset: Preset) -> Keymap {
    Keymap::new(&KeysConfig { preset: Some(preset), ..KeysConfig::default() }).expect("a preset is refused")
}

/// Press a key, as it is written
///
/// # Arguments
///
/// * `app` - The UI
/// * `written` - The key, with what is held down with it before it
fn press(app: &mut App<PaletteDbClient>, written: &str) {
    let mut rest = written;
    let mut modifiers = KeyModifiers::NONE;
    for (name, modifier) in [("ctrl-", KeyModifiers::CONTROL), ("alt-", KeyModifiers::ALT), ("shift-", KeyModifiers::SHIFT)] {
        if let Some(left) = rest.strip_prefix(name) {
            (rest, modifiers) = (left, modifiers | modifier);
        }
    }
    // a key with no name is the character it types
    let named = NAMED.iter().find(|(name, _)| *name == rest).map(|(_, code)| *code);
    // nor is one of the function keys, which is told by its number
    let function = rest.strip_prefix('f').and_then(|number| number.parse().ok()).map(KeyCode::F);
    let named = named.or(function);
    let code = named.unwrap_or_else(|| KeyCode::Char(rest.chars().next().expect("a key")));
    assert!(named.is_some() || rest.chars().count() == 1, "this test cannot press '{written}'");
    app.handle_event(Event::Key(KeyEvent::new(code, modifiers)));
}

/// Type some text a key at a time
///
/// # Arguments
///
/// * `app` - The UI
/// * `text` - The text
fn typed(app: &mut App<PaletteDbClient>, text: &str) {
    text.chars().for_each(|c| app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE))));
}

/// Draw the UI, and hand back its lines
///
/// # Arguments
///
/// * `app` - The UI
fn drawn(app: &mut App<PaletteDbClient>) -> String {
    let mut terminal = Terminal::new(TestBackend::new(140, 40)).expect("a terminal in memory");
    terminal.draw(|frame| app.render(frame)).expect("failed to draw");
    let buffer = terminal.backend().buffer();
    (0..40).map(|y| (0..140).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n").collect()
}

/// The tab shown
///
/// # Arguments
///
/// * `app` - The UI
fn tab(app: &App<PaletteDbClient>) -> &Tab<PaletteDbClient> {
    app.tabs.get_active().expect("a tab is open")
}

/// Put the palette's cursor on what has a name, opening it if it is not open
///
/// # Arguments
///
/// * `app` - The UI
/// * `name` - The name
fn seek(app: &mut App<PaletteDbClient>, name: &str) {
    if app.palette().is_none() {
        app.perform(Action::OpenPalette);
    }
    let listed = app.palette().expect("the palette is open").listed();
    let at = listed.iter().position(|(text, ..)| text == name).unwrap_or_else(|| panic!("'{name}' is not listed"));
    (0..at).for_each(|_| press(app, "down"));
}

/// Handle what is posted until the screen says something
///
/// # Arguments
///
/// * `app` - The UI
/// * `says` - What it is to say
async fn until(app: &mut App<PaletteDbClient>, says: &str) {
    let mut terminal = Terminal::new(TestBackend::new(140, 40)).expect("a terminal in memory");
    let said = tokio::time::timeout(PATIENCE, async {
        while !drawn(app).contains(says) {
            app.step(&mut terminal).await.expect("failed to draw");
        }
    })
    .await;
    assert!(said.is_ok(), "it never said {says:?}: {}", drawn(app));
}

/// Where the palette is opened from
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scene {
    /// The query box, over nothing
    Box,
    /// The query box, over rows
    BoxOverRows,
    /// Rows
    Rows,
    /// The sidebar, beside rows
    Sidebar,
    /// A bucket's tree
    Bucket,
    /// The cluster's figures
    Stats,
    /// What the cluster is running
    Running,
    /// Insert mode, over rows
    Insert,
    /// Rows, beside a copy of them in another pane
    Panes,
}

impl Scene {
    /// Every scene
    const ALL: [Scene; 9] =
        [Scene::Box, Scene::BoxOverRows, Scene::Rows, Scene::Sidebar, Scene::Bucket, Scene::Stats, Scene::Running, Scene::Insert, Scene::Panes];

    /// A UI at this scene
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client
    /// * `keymap` - The keys it is driven by
    fn open(self, shoal: &Arc<Shoal<PaletteDbClient>>, keymap: &Keymap) -> App<PaletteDbClient> {
        let mut app = App::with_keymap(shoal.clone(), keymap.clone());
        if matches!(self, Scene::BoxOverRows | Scene::Rows | Scene::Sidebar | Scene::Insert | Scene::Panes) {
            let mut grid = Grid::of_table(&["id", "title"], None);
            grid.push((1..=9).map(|id| vec![id.to_string(), format!("\"t{id}\"")]).collect());
            app.tabs.tabs[0].grid = Some(grid);
        }
        if self == Scene::Bucket {
            app.tabs.tabs[0].query = "LIST Posters".to_owned();
            app.perform(Action::RunQuery);
            let object = |path: &str| ListedObject {
                path: path.to_owned(),
                object: 1,
                content_version: 1,
                size: 5,
                created_ms: 1,
                modified_ms: 2,
                content_type: "text/plain".to_owned(),
            };
            let (id, alive) = (app.tabs.tabs[0].id, app.tabs.tabs[0].scan.alive.clone());
            app.handle_bucket_page(id, &alive, Ok(vec![object("a/b"), object("c")]), ScanRead::default(), ListingState::Done);
        }
        // a query to be moved in, changed and run
        app.tabs.tabs[0].query = "SCAN Film".to_owned();
        app.tabs.tabs[0].query_cursor = 4;
        app.tabs.tabs[0].completion.close();
        app.query_focused = matches!(self, Scene::Box | Scene::BoxOverRows);
        match self {
            Scene::Rows => {
                app.perform(Action::MoveDown);
                app.perform(Action::MoveDown);
            }
            Scene::Sidebar => app.perform(Action::FocusSidebar),
            Scene::Stats => app.perform(Action::OpenStatsTab),
            Scene::Running => app.perform(Action::OpenRunningTab),
            Scene::Insert => app.perform(Action::EnterInsert),
            Scene::Panes => {
                // a pane has a size to be split once it was drawn
                drawn(&mut app);
                app.perform(Action::SplitBeside);
                assert_eq!(app.tabs.tabs.len(), 2, "the rows were not split");
            }
            Scene::Box | Scene::BoxOverRows | Scene::Bucket => {}
        }
        app
    }
}

/// What an action can have changed in a UI, as text
///
/// # Arguments
///
/// * `app` - The UI
fn state(app: &App<PaletteDbClient>) -> String {
    let mut state = format!(
        "{:?} {:?} box {} sidebar {} {} {:?} quitting {} shown {}",
        app.contexts().into_iter().filter(|context| *context != Context::Completion).collect::<Vec<_>>(),
        app.mode,
        app.query_focused,
        app.sidebar_focused,
        app.sidebar.cursor(),
        app.sidebar.listed(),
        app.quitting(),
        app.tabs.active,
    );
    for tab in &app.tabs.tabs {
        let said = |grid: &Grid| format!("{:?} {:?} {:?}", grid.selection(), grid.sorted_by(), grid.note);
        let grid = tab.grid.as_ref().map(|grid| (grid.cursor(), said(grid), grid.rows_as));
        let browser = tab.browser.as_ref().map(|browser| format!("{:?} {:?}", browser.under_cursor(), browser.picked()));
        state += &format!(
            "\n{:?} {:?} {:?} {} {grid:?} {browser:?} export {} form {} error {} runs {}",
            tab.kind,
            tab.name.plain().to_owned(),
            tab.query,
            tab.query_cursor,
            tab.export_prompt.is_some(),
            tab.form.is_some(),
            tab.error.is_some(),
            tab.elapsed().is_some(),
        );
    }
    state
}

/// Every action is listed with its keys wherever the palette is opened, and one chosen does what those keys do where they work
#[tokio::test]
async fn every_action_is_listed_with_its_keys_and_does_what_they_do() {
    does_what_its_keys_do(Preset::Vim).await;
}

/// The same is so of the plain preset's keys, in a test of its own so that the two run at once
#[tokio::test]
async fn every_action_of_the_plain_preset_is_listed_and_does_what_its_keys_do() {
    does_what_its_keys_do(Preset::Plain).await;
}

/// Hold every action the palette lists in every scene to its keys, and each that it hands out to what those do
///
/// # Arguments
///
/// * `keys` - The preset
async fn does_what_its_keys_do(keys: Preset) {
    let shoal = client().await;
    let keymap = preset(keys);
    let mut done = HashSet::new();
    for scene in Scene::ALL {
        let mut app = scene.open(&shoal, &keymap);
        app.perform(Action::OpenPalette);
        let listed = app.palette().expect("the palette is open").listed();
        for action in Action::ALL {
            let name = action.description();
            let at = format!("{keys:?} {scene:?} {}", action.name());
            let rows: Vec<_> = listed.iter().filter(|(text, ..)| text == name).collect();
            // two actions may be told alike, and each has a line of its own
            let alike = Action::ALL.iter().filter(|other| other.description() == name).count();
            assert_eq!(rows.len(), alike, "{at}");
            // its keys are those of one context it is bound in, from the first on
            let (_, said, idle) = rows[0];
            let written = said.split(" (").next().unwrap_or_default();
            let bound = Context::ALL.iter().flat_map(|context| keymap.bindings(*context));
            let bound: Vec<_> = bound.filter(|(bound, _)| bound.description() == name).collect();
            let first = written.split(" / ").next().unwrap_or_default();
            // one with no keys anywhere is listed with none
            assert_eq!(written.is_empty(), bound.is_empty(), "{at}: {said}");
            assert!(bound.is_empty() || bound.iter().any(|(_, keys)| keys.iter().any(|key| key == first)), "{at}: {said}");
            if *idle || alike > 1 {
                continue;
            }
            done.insert(*action);
            // chosen from the palette of one UI, and by its keys in another, once the keys are where they work
            let mut chosen = scene.open(&shoal, &keymap);
            seek(&mut chosen, name);
            let Some(Found::Action(found, reach)) = chosen.palette().and_then(|palette| palette.found()) else {
                panic!("{at} is not handed out")
            };
            assert_eq!(found, *action, "{at}");
            press(&mut chosen, "enter");
            let mut pressed = scene.open(&shoal, &keymap);
            match (reach, scene) {
                (Reach::Here, _) => {}
                (Reach::Outside, Scene::Sidebar) => pressed.perform(Action::LeaveSidebar),
                (Reach::Outside, Scene::Insert) => pressed.perform(Action::LeaveInsert),
                (Reach::Outside, _) => pressed.perform(Action::LeaveQueryBox),
                (Reach::QueryBox, _) => {
                    pressed.perform(Action::FocusQuery);
                    // the menu that is offered there would take some of its keys
                    pressed.tabs.get_active_mut().expect("a tab is open").completion.close();
                }
            }
            // a key that another action's takes there, further in, is not its to press: over rows `i` edits the cell
            let taken = !keymap.continuations(&pressed.contexts(), &[]).iter().any(|(bound, _)| bound == action);
            match taken {
                true => pressed.perform(*action),
                false => first.split(' ').for_each(|key| press(&mut pressed, key)),
            }
            assert_eq!(said.contains(" ("), !bound.is_empty() && (taken || reach != Reach::Here), "{at}: {said}");
            assert_eq!(state(&chosen), state(&pressed), "{at} by {reach:?} and '{first}'");
        }
    }
    // these scenes come to most of them, so the test is not of an empty list
    assert!(done.len() > 100, "{} were done", done.len());
}

/// One key opens it wherever anything is typed or shown, and closing it leaves everything as it was
#[tokio::test]
async fn one_key_opens_it_and_another_closes_it() {
    let shoal = client().await;
    for keys in [Preset::Vim, Preset::Plain] {
        for scene in Scene::ALL {
            let mut app = scene.open(&shoal, &preset(keys));
            let before = state(&app);
            press(&mut app, "ctrl-k");
            assert_eq!(app.contexts(), [Context::Palette], "{scene:?}");
            typed(&mut app, "quit");
            press(&mut app, "esc");
            assert_eq!(state(&app), before, "{scene:?}");
        }
    }
    // a name half typed is still there after it
    let mut app = Scene::Rows.open(&shoal, &preset(Preset::Vim));
    app.perform(Action::Export);
    let prompt = |app: &App<PaletteDbClient>| format!("{:?}", tab(app).export_prompt);
    typed(&mut app, "x");
    let before = prompt(&app);
    press(&mut app, "ctrl-k");
    // and nothing is offered that would lose it, but to go on with it is
    let listed = app.palette().expect("the palette is open").listed();
    let idle = |action: Action| listed.iter().find(|(text, ..)| text == action.description()).expect("it is listed").2;
    assert!(idle(Action::FocusQuery) && idle(Action::MoveUp) && !idle(Action::StartExport));
    press(&mut app, "esc");
    assert_eq!((prompt(&app), app.contexts()), (before, vec![Context::Export]));
}

/// An action is found by some of its letters, and one of what is shown or of the query box is done there from the other
#[tokio::test]
async fn an_action_is_done_from_where_its_key_works() {
    let shoal = client().await;
    // over the rows, from the box
    let mut app = Scene::BoxOverRows.open(&shoal, &preset(Preset::Vim));
    press(&mut app, "ctrl-k");
    typed(&mut app, "exprow");
    let shown = drawn(&mut app);
    assert!(shown.contains("Export the rows, or the bucket's listing, to a file"), "{shown}");
    assert!(shown.contains("E (grid)") && shown.contains("enter does it, going to what is shown (`export`)"), "{shown}");
    press(&mut app, "enter");
    assert!(tab(&app).export_prompt.is_some());
    assert_eq!(app.contexts(), [Context::Export]);
    // in the box, from the rows
    let mut app = Scene::Rows.open(&shoal, &preset(Preset::Vim));
    typed(&mut app, " ?");
    typed(&mut app, "save the query under");
    assert!(drawn(&mut app).contains("enter does it, going to the query box (`save_query`)"), "{}", drawn(&mut app));
    press(&mut app, "enter");
    assert_eq!((app.contexts(), app.query_focused), (vec![Context::SaveQuery], true));
    // and out of insert mode, whose keys do nothing else
    let mut app = Scene::Insert.open(&shoal, &preset(Preset::Vim));
    seek(&mut app, Action::MoveDown.description());
    press(&mut app, "enter");
    assert_eq!((app.mode, tab(&app).grid.as_ref().map(Grid::cursor)), (Mode::Normal, Some((2, 0))));
}

/// An action with nothing here to be done to is listed after all that can be chosen, says what it is of, and is not done
#[tokio::test]
async fn an_action_with_nothing_to_be_done_to_is_not_done() {
    let shoal = client().await;
    let mut app = Scene::Rows.open(&shoal, &preset(Preset::Vim));
    app.perform(Action::OpenPalette);
    let listed = app.palette().expect("the palette is open").listed();
    let first = listed.iter().position(|(.., idle)| *idle).expect("some are idle");
    assert!(listed[first..].iter().all(|(.., idle)| *idle), "{listed:?}");
    // still so once something is typed, whichever matches it best
    typed(&mut app, "upload");
    let found = app.palette().expect("the palette is open").listed();
    assert!(found.is_sorted_by_key(|(.., idle)| *idle) && found.iter().any(|(.., idle)| *idle), "{found:?}");
    press(&mut app, "ctrl-c");
    press(&mut app, "ctrl-k");
    let before = state(&app);
    seek(&mut app, Action::StartUpload.description());
    let shown = drawn(&mut app);
    assert!(shown.contains("not from here: `start_upload` is of upload"), "{shown}");
    assert_eq!(app.palette().and_then(|palette| palette.found()), None);
    press(&mut app, "enter");
    assert_eq!(state(&app), before);
}

/// A user's own keys are the ones listed, and an action they left without any is listed with none and still done
#[tokio::test]
async fn a_users_own_keys_are_listed() {
    let shoal = client().await;
    let own = "bindings:\n  normal:\n    quit: []\n    next_tab: [alt-n]\n  palette:\n    choose_found: [ctrl-l]\n";
    let keymap = Keymap::new(&serde_yaml::from_str(own).expect("a config")).expect("the keys were refused");
    let mut app = Scene::Rows.open(&shoal, &keymap);
    seek(&mut app, Action::Quit.description());
    let listed = app.palette().expect("the palette is open").listed();
    let said = |action: Action| listed.iter().find(|(text, ..)| text == action.description()).expect("it is listed").1.clone();
    assert_eq!((said(Action::NextTab).as_str(), said(Action::Quit).as_str()), ("alt-n", ""));
    assert!(drawn(&mut app).contains("ctrl-l does it (`quit`)"), "{}", drawn(&mut app));
    press(&mut app, "enter");
    assert!(!app.quitting());
    press(&mut app, "ctrl-l");
    assert!(app.quitting());
}

/// A table opens its scan and a bucket its tree, in the tab that is open only if nothing would be lost there
#[tokio::test]
async fn a_table_opens_its_scan_and_a_bucket_its_browser() {
    let shoal = client().await;
    let mut app = App::with_keymap(shoal.clone(), preset(Preset::Vim));
    press(&mut app, "ctrl-k");
    // the table and the bucket are the best matches of their names, over every action with those letters
    typed(&mut app, "film");
    let listed = app.palette().expect("the palette is open").listed();
    assert_eq!(listed[0], ("Film".to_owned(), "table".to_owned(), false));
    assert!(drawn(&mut app).contains("enter runs SCAN Film"), "{}", drawn(&mut app));
    press(&mut app, "enter");
    assert_eq!((app.tabs.tabs.len(), tab(&app).query.as_str(), tab(&app).name.plain()), (1, "SCAN Film", "Film"));
    assert!(tab(&app).elapsed().is_some() && !app.query_focused);
    press(&mut app, "ctrl-k");
    typed(&mut app, "postr");
    assert_eq!(app.palette().expect("the palette is open").listed()[0].1, "bucket");
    press(&mut app, "enter");
    // the scan goes on in its own tab
    assert_eq!((app.tabs.tabs.len(), tab(&app).query.as_str()), (2, "LIST Posters"));
    assert!(app.tabs.tabs[0].elapsed().is_some());
    let (id, alive) = (tab(&app).id, tab(&app).scan.alive.clone());
    app.handle_bucket_page(id, &alive, Ok(Vec::new()), ScanRead::default(), ListingState::Done);
    assert!(app.contexts().contains(&Context::Bucket), "{:?}", app.contexts());
}

/// The palette and the sidebar open a table and a bucket alike, whatever the sidebar is filtered by
#[tokio::test]
async fn it_opens_what_the_sidebar_does() {
    let mut app = App::with_keymap(client().await, preset(Preset::Vim));
    let openings: Vec<_> = app.sidebar.openings().map(|(opened, _)| opened).collect();
    assert_eq!(openings.len(), 2);
    for opened in &openings {
        assert_eq!(app.sidebar.under_cursor().as_ref(), Some(opened));
        app.sidebar.move_cursor(1);
    }
    app.sidebar.type_char('z');
    assert_eq!(app.sidebar.openings().count(), 2);
}

/// A project with these saved queries, and where they are read from
///
/// # Arguments
///
/// * `queries` - What its file holds
fn sharing(queries: &str) -> (TempDir, Files) {
    let dir = tempfile::tempdir().expect("a temp dir");
    std::fs::write(dir.path().join("Cargo.toml"), "").expect("the project is written");
    std::fs::write(dir.path().join(PROJECT_FILE), queries).expect("the queries are written");
    let files = Files::open_in(&dir.path().join("state"), Place::Cluster("prod"), dir.path());
    (dir, files)
}

/// What the palette's title says once some saved queries are in it, beside every action, the table and the bucket
///
/// # Arguments
///
/// * `saved` - How many
fn with_saved(saved: usize) -> String {
    format!("({} found", Action::ALL.len() + 2 + saved)
}

/// A saved query is found by its name and run, one that writes is only previewed, and one that no longer parses is not run
#[tokio::test]
async fn a_saved_query_is_run_as_its_own_list_runs_it() {
    let shoal = client().await;
    let (_dir, files) = sharing("dunes: SCAN Film LIMIT 5\nwipe: DELETE FROM Film WHERE id = 5\nbad: SCAN Flim\n");
    let mut app = App::with_keymap(shoal, preset(Preset::Vim)).saving(files);
    press(&mut app, "ctrl-k");
    until(&mut app, &with_saved(3)).await;
    typed(&mut app, "dunes");
    assert!(drawn(&mut app).contains("enter runs SCAN Film LIMIT 5"), "{}", drawn(&mut app));
    // it is matched by its name, not its text
    press(&mut app, "ctrl-c");
    press(&mut app, "ctrl-k");
    until(&mut app, &with_saved(3)).await;
    typed(&mut app, "LIMIT 5");
    assert!(drawn(&mut app).contains("nothing matches this"), "{}", drawn(&mut app));
    press(&mut app, "esc");
    press(&mut app, "ctrl-k");
    until(&mut app, &with_saved(3)).await;
    typed(&mut app, "bad");
    assert!(drawn(&mut app).contains("broken, and will not run: "), "{}", drawn(&mut app));
    press(&mut app, "enter");
    assert_eq!((app.contexts(), app.tabs.tabs.len()), (vec![Context::Palette], 1));
    assert!(app.history().ran().is_empty());
    press(&mut app, "esc");
    press(&mut app, "ctrl-k");
    until(&mut app, &with_saved(3)).await;
    typed(&mut app, "wipe");
    assert!(drawn(&mut app).contains("enter previews DELETE"), "{}", drawn(&mut app));
    press(&mut app, "enter");
    assert!(tab(&app).previewing() && app.query_focused);
    assert!(app.history().ran().is_empty());
    press(&mut app, "ctrl-k");
    until(&mut app, &with_saved(3)).await;
    typed(&mut app, "dunes");
    press(&mut app, "enter");
    assert_eq!((app.tabs.tabs.len(), tab(&app).name.plain()), (2, "dunes"));
    assert!(tab(&app).elapsed().is_some());
}

/// Saved queries read late are added without moving the cursor off what it is on, and are not added to a palette opened since
#[tokio::test]
async fn saved_queries_that_come_late_leave_the_cursor_where_it_is() {
    let shoal = client().await;
    // the best match of what is typed is the query, once it is there
    let (_dir, files) = sharing("opnlg: SCAN Film\n");
    let mut app = App::with_keymap(shoal, preset(Preset::Vim)).saving(files);
    press(&mut app, "ctrl-k");
    typed(&mut app, "opnlg");
    let before = app.palette().and_then(|palette| palette.found());
    assert_eq!(before, Some(Found::Action(Action::OpenLogTab, Reach::Outside)));
    until(&mut app, "saved query").await;
    assert_eq!(app.palette().expect("the palette is open").listed()[0].0, "opnlg");
    assert_eq!(app.palette().and_then(|palette| palette.found()), before);
    press(&mut app, "enter");
    assert_eq!(tab(&app).kind, TabKind::Log);
}
