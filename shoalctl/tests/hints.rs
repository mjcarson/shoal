//! Tests for what says which keys work where the cursor is: the status bar's hints, the overlay of the keys that could come next, and
//! the list of every key
//!
//! What a key does is asked of [`Keymap::resolve`], which is what a press goes through, and never of what draws the keys.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::style::Color;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::{ListedObject, Shoal};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self};
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use shoalctl::components::{Grid, ListingState, ScanRead};
use shoalctl::keymap::{Action, Context, Keymap, KeysConfig, Preset, Resolved};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A table
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "HintDb")]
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
pub struct HintDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// Their posters
    pub posters: Bucket<Posters>,
}

/// What is behind the overlay in the theme these are drawn in
const OVERLAY: Color = Color::Rgb(60, 60, 60);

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
        schema_fingerprint: HintDbClient::SCHEMA_FINGERPRINT,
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
async fn client() -> Arc<Shoal<HintDbClient>> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    // take every connection the client's pool opens
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_ignore(sock));
        }
    });
    Arc::new(Shoal::<HintDbClient>::new(&addr).await.expect("failed to connect"))
}

/// The keymap of a preset
///
/// # Arguments
///
/// * `preset` - The preset
fn preset(preset: Preset) -> Keymap {
    Keymap::new(&KeysConfig { preset: Some(preset), ..KeysConfig::default() }).expect("a preset is refused")
}

/// The key press a key is, as it is written
///
/// # Arguments
///
/// * `written` - The key, with what is held down with it before it
fn key(written: &str) -> KeyEvent {
    let mut rest = written;
    let mut modifiers = KeyModifiers::NONE;
    for (name, modifier) in [("ctrl-", KeyModifiers::CONTROL), ("alt-", KeyModifiers::ALT), ("shift-", KeyModifiers::SHIFT)] {
        if let Some(left) = rest.strip_prefix(name).filter(|left| !left.is_empty()) {
            (rest, modifiers) = (left, modifiers | modifier);
        }
    }
    let function = rest.strip_prefix('f').and_then(|number| number.parse().ok()).map(KeyCode::F);
    let code = function.unwrap_or_else(|| match rest {
        "space" => KeyCode::Char(' '),
        "enter" => KeyCode::Enter,
        "tab" => KeyCode::Tab,
        "esc" => KeyCode::Esc,
        "backspace" => KeyCode::Backspace,
        "delete" => KeyCode::Delete,
        "insert" => KeyCode::Insert,
        "left" => KeyCode::Left,
        "right" => KeyCode::Right,
        "up" => KeyCode::Up,
        "down" => KeyCode::Down,
        "home" => KeyCode::Home,
        "end" => KeyCode::End,
        "pageup" => KeyCode::PageUp,
        "pagedown" => KeyCode::PageDown,
        one => {
            assert_eq!(one.chars().count(), 1, "this test cannot press '{written}'");
            KeyCode::Char(one.chars().next().expect("a character"))
        }
    });
    KeyEvent::new(code, modifiers)
}

/// Press some keys, as they are written
///
/// # Arguments
///
/// * `app` - The UI
/// * `written` - The keys, a space between them
fn press(app: &mut App<HintDbClient>, written: &str) {
    written.split(' ').for_each(|one| app.handle_event(Event::Key(key(one))));
}

/// What some keys come to where a UI's are, pressed one after another
///
/// # Arguments
///
/// * `keymap` - The keymap
/// * `contexts` - Where they are pressed
/// * `written` - The keys, a space between them
fn comes_to(keymap: &Keymap, contexts: &[Context], written: &str) -> Resolved {
    let mut pending = Vec::new();
    let mut came = Resolved::Unbound;
    for one in written.split(' ') {
        came = keymap.resolve(contexts, &mut pending, key(one));
    }
    came
}

/// Draw the UI, and hand back its lines, or only what is on the overlay of them
///
/// # Arguments
///
/// * `app` - The UI
/// * `size` - The terminal's width and height
/// * `overlay` - Whether only the overlay is wanted
fn drawn(app: &mut App<HintDbClient>, size: (u16, u16), overlay: bool) -> Vec<String> {
    let mut terminal = Terminal::new(TestBackend::new(size.0, size.1)).expect("a terminal in memory");
    terminal.draw(|frame| app.render(frame)).expect("failed to draw");
    let buffer = terminal.backend().buffer();
    let line = |y| (0..size.0).map(|x| &buffer[(x, y)]).filter(|cell| !overlay || cell.bg == OVERLAY).map(|cell| cell.symbol()).collect();
    (0..size.1).map(line).collect()
}

/// What the overlay lists: the keys and the description of each action, in no order, and its last line if some are left out
///
/// # Arguments
///
/// * `app` - The UI
/// * `size` - The terminal's width and height
fn overlay(app: &mut App<HintDbClient>, size: (u16, u16)) -> (BTreeSet<(String, String)>, Option<String>) {
    let (mut listed, mut more) = (BTreeSet::new(), None);
    for line in drawn(app, size, true) {
        let Some(line) = line.strip_prefix('│').and_then(|line| line.strip_suffix('│')) else { continue };
        if line.starts_with("and ") {
            more = Some(line.trim().to_owned());
            continue;
        }
        // each column is keys, a gap and a description
        for cell in line.split(" │ ") {
            if let Some((keys, does)) = cell.trim_end().split_once("  ") {
                assert!(listed.insert((keys.to_owned(), does.trim().to_owned())), "'{cell}' is listed twice");
            }
        }
    }
    (listed, more)
}

/// Where the keys are
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scene {
    /// The query box
    Box,
    /// Rows
    Rows,
    /// The sidebar
    Sidebar,
    /// A bucket's tree
    Bucket,
    /// A cluster tab, outside its box
    Cluster,
    /// A cluster tab's box
    ClusterBox,
    /// The cluster's figures
    Stats,
    /// What the cluster is running
    Running,
    /// The preview of a write, from the box
    Preview,
    /// A tab with nothing in it, outside its box
    Empty,
}

impl Scene {
    /// Every scene
    const ALL: [Scene; 10] = [
        Scene::Box,
        Scene::Rows,
        Scene::Sidebar,
        Scene::Bucket,
        Scene::Cluster,
        Scene::ClusterBox,
        Scene::Stats,
        Scene::Running,
        Scene::Preview,
        Scene::Empty,
    ];

    /// A UI at this scene
    ///
    /// # Arguments
    ///
    /// * `shoal` - The client
    /// * `keymap` - The keys it is driven by
    fn open(self, shoal: &Arc<Shoal<HintDbClient>>, keymap: &Keymap) -> App<HintDbClient> {
        let mut app = App::with_keymap(shoal.clone(), keymap.clone());
        app.query_focused = matches!(self, Scene::Box | Scene::Preview);
        match self {
            Scene::Box | Scene::Empty => {}
            Scene::Rows => {
                let mut grid = Grid::of_table(&["id", "title"], HintDbClient::table_fields("Film"));
                grid.table = Some("Film".to_owned());
                grid.push((1..=9).map(|id| vec![id.to_string(), format!("\"t{id}\"")]).collect());
                app.tabs.tabs[0].grid = Some(grid);
                // the title, which can be edited
                app.perform(Action::MoveRight);
            }
            Scene::Sidebar => app.perform(Action::FocusSidebar),
            Scene::Bucket => {
                app.tabs.tabs[0].query = "LIST Posters".to_owned();
                app.perform(Action::RunQuery);
                let object = ListedObject {
                    path: "a/b".to_owned(),
                    object: 1,
                    content_version: 1,
                    size: 5,
                    created_ms: 1,
                    modified_ms: 2,
                    content_type: "text/plain".to_owned(),
                };
                let (id, alive) = (app.tabs.tabs[0].id, app.tabs.tabs[0].scan.alive.clone());
                app.handle_bucket_page(id, &alive, Ok(vec![object]), ScanRead::default(), ListingState::Done);
                app.query_focused = false;
            }
            Scene::Cluster | Scene::ClusterBox => {
                app.perform(Action::OpenClusterTab);
                app.query_focused = self == Scene::ClusterBox;
            }
            Scene::Stats => app.perform(Action::OpenStatsTab),
            Scene::Running => app.perform(Action::OpenRunningTab),
            Scene::Preview => {
                app.tabs.tabs[0].query = "INSERT INTO Film (id, title) VALUES (1, 'Heat')".to_owned();
                app.perform(Action::RunQuery);
                assert!(app.contexts().contains(&Context::Preview), "nothing is previewed");
            }
        }
        // the menu that is offered in an empty box has keys and hints of its own
        app.tabs.get_active_mut().expect("a tab is open").completion.close();
        app
    }
}

/// The overlay lists every action a next key comes to in that context, each with every such key, and no other
#[tokio::test]
async fn the_overlay_lists_what_is_bound_and_no_more() {
    let shoal = client().await;
    let mut checked = 0;
    for keys in [Preset::Vim, Preset::Plain] {
        let keymap = preset(keys);
        for scene in Scene::ALL {
            let contexts = scene.open(&shoal, &keymap).contexts();
            // every key bound in any context that is active, and what it comes to there
            let bound = contexts.iter().flat_map(|context| keymap.bindings(*context));
            let bound: Vec<(Action, String)> = bound.flat_map(|(action, keys)| keys.into_iter().map(move |key| (action, key))).collect();
            let prefixes: BTreeSet<&str> = bound.iter().filter_map(|(_, keys)| Some(keys.split_once(' ')?.0)).collect();
            for prefix in prefixes {
                let mut app = scene.open(&shoal, &keymap);
                press(&mut app, prefix);
                let tab = app.tabs.get_active().expect("a tab is open");
                // a query the cell cannot be asked is the one thing bound that is not offered
                let reached = bound.iter().filter(|(action, keys)| {
                    comes_to(&keymap, &contexts, keys) == Resolved::Action(*action) && tab.offers(*action)
                });
                let mut expected: BTreeSet<(String, String)> = reached
                    .filter_map(|(action, keys)| Some((keys.split_once(' ').filter(|(first, _)| *first == prefix)?.1, action)))
                    .map(|(left, action)| (left.to_owned(), action.description().to_owned()))
                    .collect();
                expected.insert(("esc".to_owned(), "Forget the keys pressed so far".to_owned()));
                let (listed, more) = overlay(&mut app, (240, 70));
                let listed: BTreeSet<_> =
                    listed.iter().flat_map(|(keys, does)| keys.split(" / ").map(|key| (key.to_owned(), does.clone()))).collect();
                assert_eq!((listed, more), (expected, None), "{keys:?} {scene:?} '{prefix}'");
                checked += 1;
            }
        }
    }
    assert!(checked > 20, "{checked} overlays were checked");
}

/// A terminal too short for a line an action has them in columns, and one too small for that says how many it leaves out
#[tokio::test]
async fn no_key_is_left_off_the_overlay_unsaid() {
    let shoal = client().await;
    let mut app = Scene::Rows.open(&shoal, &preset(Preset::Plain));
    press(&mut app, "space");
    let (whole, _) = overlay(&mut app, (240, 70));
    let keys = |listed: &BTreeSet<(String, String)>| listed.iter().map(|(keys, _)| keys.clone()).collect::<BTreeSet<_>>();
    // in columns, each still has its keys though its description may be cut
    let (columns, more) = overlay(&mut app, (100, 24));
    assert_eq!((keys(&columns), more), (keys(&whole), None));
    // and here there is no room for all of them
    let (some, more) = overlay(&mut app, (60, 14));
    let left = whole.len() - some.len();
    assert!(left > 0);
    assert_eq!(more, Some(format!("and {left} more, which ? lists")));
}

/// The overlay is as wide as what it lists asks and no wider, and every description of a column starts in one place
#[tokio::test]
async fn the_overlay_hides_no_more_than_it_has_to() {
    let shoal = client().await;
    let mut app = Scene::Empty.open(&shoal, &preset(Preset::Vim));
    press(&mut app, "space");
    let lines: Vec<String> = drawn(&mut app, (240, 70), true).into_iter().filter(|line| line.starts_with('│')).collect();
    // some line reaches its right border, but for the gap a border leaves
    let blanks = |line: &String| line.trim_end_matches('│').chars().rev().take_while(|c| *c == ' ').count();
    assert_eq!(lines.iter().map(blanks).min(), Some(0), "{lines:#?}");
    let starts = |does: &str| lines.iter().find_map(|line| line.find(does)).unwrap_or_else(|| panic!("'{does}' is not listed: {lines:#?}"));
    assert_eq!(starts("Forget the keys pressed so far"), starts("Focus the query box"));
}

/// The hints are of where the keys are, and each key hinted does there what it is hinted to
#[tokio::test]
async fn the_hints_follow_the_cursor() {
    let shoal = client().await;
    for keys in [Preset::Vim, Preset::Plain] {
        let keymap = preset(keys);
        let mut seen = Vec::new();
        for scene in Scene::ALL {
            let mut app = scene.open(&shoal, &keymap);
            let (contexts, hints) = (app.contexts(), app.hints());
            let at = format!("{keys:?} {scene:?} {hints:?}");
            assert!(hints.len() > 2, "{at}");
            for (written, does) in &hints {
                let Resolved::Action(action) = comes_to(&keymap, &contexts, written) else { panic!("{at}: {written} does nothing") };
                let told = contexts.iter().flat_map(|context| context.hints()).any(|hint| *hint == (action, *does));
                assert!(told || (action, *does) == (Action::ShowKeys, "keys"), "{at}: {written} is {action:?}");
            }
            assert_eq!(hints.last().map(|(_, does)| *does), Some("keys"), "{at}");
            // all of them are on the rule over the status bar
            let lines = drawn(&mut app, (160, 40), false);
            let said: Vec<_> = hints.iter().map(|(key, does)| format!("{key} {does}")).collect();
            assert!(lines[38].starts_with(&format!("─ {} ─", said.join(" · "))), "{at}: {}", lines[38]);
            assert!(!seen.contains(&hints), "{at} is hinted elsewhere too");
            seen.push(hints);
        }
        // while a sequence waits, all there is to do beside finishing it is to give up on it
        let mut app = Scene::Rows.open(&shoal, &keymap);
        press(&mut app, "space");
        assert_eq!(app.hints(), [("esc".to_owned(), "forget")]);
    }
}

/// A key that is bound but would do nothing here is not hinted: a cell that is locked, an operation's history, an upload that is refused
#[tokio::test]
async fn a_key_that_would_do_nothing_is_not_hinted() {
    let shoal = client().await;
    let keymap = preset(Preset::Vim);
    let says = |app: &App<HintDbClient>, does: &str| app.hints().iter().any(|(_, hinted)| *hinted == does);
    // the title can be edited, and the key it is beside cannot
    let mut app = Scene::Rows.open(&shoal, &keymap);
    assert!(says(&app, "edit"), "{:?}", app.hints());
    app.perform(Action::MoveLeft);
    assert!(!says(&app, "edit"), "{:?}", app.hints());
    // an open menu takes its keys before the box it hangs over, and is hinted before it
    let mut app = Scene::Box.open(&shoal, &keymap);
    press(&mut app, "S");
    assert!(says(&app, "accept") && !says(&app, "run"), "{:?}", app.hints());
    // no operation run was kept
    assert!(says(&Scene::Box.open(&shoal, &keymap), "history"));
    assert!(!says(&Scene::ClusterBox.open(&shoal, &keymap), "history"));
    // a tab with no query box has none to go to
    assert!(!says(&Scene::Stats.open(&shoal, &keymap), "query"));
    assert!(says(&Scene::Bucket.open(&shoal, &keymap), "upload"));
}

/// Every action hinted has a key in each preset where it is hinted, or in what is around that
#[test]
fn every_hint_has_a_key() {
    for keys in [Preset::Vim, Preset::Plain] {
        let keymap = preset(keys);
        for context in Context::ALL {
            for (action, does) in context.hints() {
                let around = [*context, Context::Normal];
                let bound = around.iter().any(|around| keymap.bindings(*around).iter().any(|(bound, _)| bound == action));
                assert!(bound, "{keys:?} {context:?}: {does}");
            }
        }
    }
}

/// A hint names the user's own key, and an action they left with none is not hinted
#[tokio::test]
async fn a_users_own_keys_are_hinted() {
    let shoal = client().await;
    let own: KeysConfig = serde_yaml::from_str("bindings:\n  grid:\n    copy_tsv: [ctrl-y]\n    open_menu: []\n  normal:\n    show_keys: [f9]\n")
        .expect("the keys are read");
    let mut app = Scene::Rows.open(&shoal, &Keymap::new(&own).expect("the keys are taken"));
    let hints = app.hints();
    assert!(hints.contains(&("ctrl-y".to_owned(), "copy")), "{hints:?}");
    assert!(!hints.iter().any(|(_, does)| *does == "menu"), "{hints:?}");
    assert_eq!(hints.last(), Some(&("f9".to_owned(), "keys")));
    press(&mut app, "f9");
    assert_eq!(app.contexts(), [Context::Keys]);
}

/// The list has every binding there is, those of where it was opened first, and tells the keys that do something there
#[tokio::test]
async fn every_key_is_listed_by_where_it_works() {
    let shoal = client().await;
    for keys in [Preset::Vim, Preset::Plain] {
        let keymap = preset(keys);
        for scene in Scene::ALL {
            let mut app = scene.open(&shoal, &keymap);
            let contexts = app.contexts();
            app.perform(Action::ShowKeys);
            let listed = app.key_list().expect("the list is open").listed();
            // those active come first, and in the order they are asked
            let mut order: Vec<Context> = listed.iter().map(|(context, ..)| *context).collect();
            order.dedup();
            let active: Vec<Context> = contexts.iter().copied().filter(|context| !keymap.bindings(*context).is_empty()).collect();
            assert_eq!(order[..active.len()], active, "{keys:?} {scene:?}");
            let mut count = 0;
            for (context, action, written) in &listed {
                for (key, works) in written {
                    let does = contexts.contains(context) && comes_to(&keymap, &contexts, key) == Resolved::Action(*action);
                    // two contexts may give a key to one action, the inner one then having it
                    let inner = contexts.iter().take_while(|other| *other != context);
                    let twice = inner.into_iter().any(|other| keymap.bindings(*other).iter().any(|(_, keys)| keys.contains(key)));
                    assert_eq!(*works, does && !twice, "{keys:?} {scene:?} {context:?} {key}");
                    count += 1;
                }
            }
            let every: usize = Context::ALL.iter().flat_map(|context| keymap.bindings(*context)).map(|(_, keys)| keys.len()).sum();
            assert_eq!(count, every, "{keys:?} {scene:?}");
        }
    }
}

/// One key opens the list wherever the keys are, a popup among those, and closing it leaves all as it was
#[tokio::test]
async fn one_key_lists_the_keys_from_anywhere() {
    let shoal = client().await;
    let keymap = preset(Preset::Vim);
    for scene in Scene::ALL {
        let mut app = scene.open(&shoal, &keymap);
        let before = (app.contexts(), drawn(&mut app, (120, 40), false));
        press(&mut app, "f1");
        assert_eq!(app.contexts(), [Context::Keys], "{scene:?}");
        // what is typed is searched for, and reaches nothing under the list
        press(&mut app, "q u i t");
        assert_eq!(app.key_list().and_then(|list| list.listed().first().map(|(_, action, _)| *action)), Some(Action::Quit), "{scene:?}");
        press(&mut app, "esc");
        assert_eq!((app.contexts(), drawn(&mut app, (120, 40), false)), before, "{scene:?}");
    }
    // over a popup, which is still open under it
    let mut app = Scene::Rows.open(&shoal, &keymap);
    press(&mut app, "ctrl-k");
    press(&mut app, "f1");
    assert_eq!(app.contexts(), [Context::Keys]);
    press(&mut app, "f1");
    assert_eq!(app.contexts(), [Context::Palette]);
    // `?` is the figures' own, and lists the keys where nothing is typed
    let mut app = Scene::Stats.open(&shoal, &keymap);
    press(&mut app, "?");
    assert!(app.key_list().is_none());
    let mut app = Scene::Rows.open(&shoal, &keymap);
    press(&mut app, "?");
    assert!(app.key_list().is_some());
}

/// The list is scrolled to its end and no further by the keys and the wheel, and a click puts it away and does nothing else
#[tokio::test]
async fn the_list_is_scrolled_and_put_away() {
    let shoal = client().await;
    let mut app = Scene::Rows.open(&shoal, &preset(Preset::Vim));
    press(&mut app, "?");
    let size = (120, 40);
    let first = drawn(&mut app, size, false);
    assert!(first.iter().any(|line| line.contains("grid  here")), "{first:#?}");
    let mouse = |kind| Event::Mouse(MouseEvent { kind, column: 60, row: 20, modifiers: KeyModifiers::NONE });
    app.handle_event(mouse(MouseEventKind::ScrollDown));
    assert!(drawn(&mut app, size, false).iter().any(|line| line.contains("lines 4 to ")));
    (0..40).for_each(|_| press(&mut app, "pagedown"));
    let last = drawn(&mut app, size, false);
    let place = last.iter().find(|line| line.contains(" closes; ")).expect("its foot is drawn");
    let said = place.split("lines ").nth(1).expect("where it is").split(',').next().expect("a place").to_owned();
    let (_, ends) = said.split_once(" to ").expect("two lines");
    let (to, of) = ends.split_once(" of ").expect("of how many");
    assert_eq!(to, of);
    let cursor = app.tabs.tabs[0].grid.as_ref().map(Grid::cursor);
    app.handle_event(mouse(MouseEventKind::Down(MouseButton::Left)));
    assert!(app.key_list().is_none());
    assert_eq!(app.tabs.tabs[0].grid.as_ref().map(Grid::cursor), cursor);
}
