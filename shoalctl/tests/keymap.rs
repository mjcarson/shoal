//! Tests for the keymap: what each key does where, what a user's own bindings may change, and that no key
//! is handled anywhere else
//!
//! Most of these drive a whole [`App`] by the events a terminal sends it. Its client is connected to a
//! listener that answers the handshake and nothing after it, since no test here waits on an answer.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::shared::levels::LatencyLevel;
use shoal::shared::protocol;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::traits::QuerySupport;
use shoaladm::cluster::ClusterAction;
use shoalctl::app::{App, Mode};
use shoalctl::components::{Grid, RowsAs, Shape, TabKind};
use shoalctl::keymap::{Action, Chord, Context, Keymap, KeymapError, KeysConfig, Preset, Resolved};
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A row in the table the query box completes against
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "KeyDb")]
pub struct Movie {
    /// The partition key for this movie
    #[shoal(partition)]
    pub id: u64,
    /// The title of this movie
    #[shoal(filter)]
    pub title: String,
}

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct KeyDb {
    /// The only table in this schema
    pub movie: PersistentUnsortedTable<Movie, FileSystem>,
}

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
        schema_fingerprint: KeyDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: protocol::DEFAULT_MAX_FRAME_BYTES,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: 0,
        max_body_log2: 0,
    };
    sock.write_all(
        &ack.frame(protocol::DEFAULT_MAX_FRAME_BYTES)
            .expect("an ack frame"),
    )
    .await?;
    // drain the connection until the client goes away
    let mut sink = [0u8; 1024];
    while sock.read(&mut sink).await? > 0 {}
    Ok(())
}

/// A client connected to a listener that answers no query
async fn client() -> Arc<Shoal<KeyDbClient>> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("failed to bind a listener");
    let addr = listener
        .local_addr()
        .expect("a bound listener has an address")
        .to_string();
    // take every connection the client's pool opens
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_ignore(sock));
        }
    });
    Arc::new(
        Shoal::<KeyDbClient>::new(&addr)
            .await
            .expect("failed to connect"),
    )
}

/// Press one key
///
/// # Arguments
///
/// * `app` - The UI
/// * `code` - The key
/// * `modifiers` - What was held down with it
async fn press(app: &mut App<KeyDbClient>, code: KeyCode, modifiers: KeyModifiers) {
    app.handle_event(Event::Key(KeyEvent::new(code, modifiers)));
}

/// Closing a tab shows the one after it, or the one before it if it was the last (item 556)
#[tokio::test]
async fn closing_the_first_tab_shows_the_next() {
    let mut app = App::new(client().await);
    app.query_focused = false;
    // three tabs, told apart by their labels
    app.tabs.add_tab();
    app.tabs.add_tab();
    for (tab, label) in app.tabs.tabs.iter_mut().zip(["one", "two", "three"]) {
        tab.name.give(label);
    }
    // the first closed, the second is shown rather than the third
    app.tabs.set_active(0);
    press(&mut app, KeyCode::Char('-'), KeyModifiers::NONE).await;
    assert_eq!(
        app.tabs.get_active().map(|tab| tab.name.plain()),
        Some("two")
    );
    // the first of two closed, the other is shown
    press(&mut app, KeyCode::Char('-'), KeyModifiers::NONE).await;
    assert_eq!(
        app.tabs.get_active().map(|tab| tab.name.plain()),
        Some("three")
    );
    // and the last of several closed, the one before it is shown
    app.tabs.add_tab();
    press(&mut app, KeyCode::Char('-'), KeyModifiers::NONE).await;
    assert_eq!(
        app.tabs.get_active().map(|tab| tab.name.plain()),
        Some("three")
    );
}

/// Closing the first of two tabs shows the other (item 556)
#[tokio::test]
async fn closing_the_first_of_two_tabs_shows_the_other() {
    let mut app = App::new(client().await);
    app.query_focused = false;
    app.tabs.add_tab();
    app.tabs.set_active(0);
    press(&mut app, KeyCode::Char('-'), KeyModifiers::NONE).await;
    assert_eq!(
        app.tabs.get_active().map(|tab| tab.name.plain()),
        Some("New query")
    );
}

/// Type characters, each a key press of its own
///
/// # Arguments
///
/// * `app` - The UI
/// * `keys` - The characters, in order
async fn keys(app: &mut App<KeyDbClient>, keys: &str) {
    for key in keys.chars() {
        press(app, KeyCode::Char(key), KeyModifiers::NONE).await;
    }
}

/// A UI outside its query box, showing three rows of two columns
///
/// # Arguments
///
/// * `keymap` - The keys it is driven by
async fn over_rows(keymap: Keymap) -> App<KeyDbClient> {
    let mut app = App::with_keymap(client().await, keymap);
    let mut grid = Grid::of_table(&["id", "title"], None);
    grid.push(
        (1..=3)
            .map(|id| vec![id.to_string(), format!("\"t{id}\"")])
            .collect(),
    );
    app.tabs.tabs[0].grid = Some(grid);
    app.query_focused = false;
    app
}

/// Read a user's keys as the config file writes them
///
/// # Arguments
///
/// * `yaml` - What the file holds for them
fn config(yaml: &str) -> KeysConfig {
    serde_yaml::from_str(yaml).expect("the keys are not a config")
}

/// What one key means in one context of a keymap
///
/// # Arguments
///
/// * `keymap` - The keymap
/// * `context` - The context
/// * `code` - The key
/// * `modifiers` - What was held down with it
fn means(keymap: &Keymap, context: Context, code: KeyCode, modifiers: KeyModifiers) -> Resolved {
    keymap.resolve(&[context], &mut Vec::new(), KeyEvent::new(code, modifiers))
}

/// The lines of the shortcut overlay as it is drawn, each its keys and its description, if it is drawn
///
/// # Arguments
///
/// * `app` - The UI to draw
fn overlay(app: &mut App<KeyDbClient>) -> Vec<(String, String)> {
    let mut terminal =
        Terminal::new(TestBackend::new(100, 60)).expect("failed to build a terminal");
    terminal
        .draw(|frame| app.render(frame))
        .expect("failed to draw the UI");
    let buffer = terminal.backend().buffer().clone();
    // tall enough for every action to have a line of one column
    (0..60)
        .filter_map(|y| {
            // the overlay is the only thing drawn on its background
            let line: String = (0..100)
                .map(|x| &buffer[(x, y)])
                .filter(|cell| cell.bg == ratatui::style::Color::Rgb(60, 60, 60))
                .map(|cell| cell.symbol())
                .collect();
            // a row between its borders is keys, a gap and a description
            let line = line
                .strip_prefix('│')?
                .strip_suffix('│')?
                .trim_end()
                .to_owned();
            let (keys, description) = line.split_once("  ")?;
            Some((keys.to_owned(), description.trim().to_owned()))
        })
        .collect()
}

/// Every key the UI handled before it had a keymap reaches the action that does what it did
#[test]
fn every_key_handled_today_reaches_its_action() {
    use KeyCode::*;
    let (none, control, alt) = (KeyModifiers::NONE, KeyModifiers::CONTROL, KeyModifiers::ALT);
    let keymap = Keymap::default();
    let today = [
        // the completion menu's
        (Context::Completion, Tab, none, Action::NextCompletion),
        (Context::Completion, Down, none, Action::NextCompletion),
        (
            Context::Completion,
            Char('n'),
            control,
            Action::NextCompletion,
        ),
        (
            Context::Completion,
            BackTab,
            KeyModifiers::SHIFT,
            Action::PreviousCompletion,
        ),
        (Context::Completion, Up, none, Action::PreviousCompletion),
        (
            Context::Completion,
            Char('p'),
            control,
            Action::PreviousCompletion,
        ),
        (Context::Completion, Enter, none, Action::AcceptCompletion),
        (
            Context::Completion,
            Char('c'),
            control,
            Action::CloseCompletions,
        ),
        (Context::Completion, Esc, none, Action::CloseCompletions),
        // the query box's
        (
            Context::QueryBox,
            Char(' '),
            control,
            Action::ShowCompletions,
        ),
        (
            Context::QueryBox,
            Char('c'),
            control,
            Action::Cancel,
        ),
        (Context::QueryBox, Backspace, none, Action::DeleteBefore),
        (Context::QueryBox, Delete, none, Action::DeleteAt),
        (Context::QueryBox, Left, none, Action::CursorLeft),
        (Context::QueryBox, Right, none, Action::CursorRight),
        (Context::QueryBox, Home, none, Action::CursorStart),
        (Context::QueryBox, End, none, Action::CursorEnd),
        (Context::QueryBox, Enter, none, Action::RunQuery),
        (Context::QueryBox, Enter, alt, Action::NewLine),
        (Context::QueryBox, Char('j'), control, Action::NewLine),
        (Context::QueryBox, Left, control, Action::WordLeft),
        (Context::QueryBox, Char('b'), alt, Action::WordLeft),
        (Context::QueryBox, Right, control, Action::WordRight),
        (Context::QueryBox, Char('f'), alt, Action::WordRight),
        (Context::QueryBox, Char('w'), control, Action::DeleteWordBefore),
        (Context::QueryBox, Backspace, alt, Action::DeleteWordBefore),
        (Context::QueryBox, Char('d'), alt, Action::DeleteWordAt),
        (Context::QueryBox, Char('z'), control, Action::UndoQuery),
        (Context::QueryBox, Char('y'), control, Action::RedoQuery),
        (Context::QueryBox, Char('g'), control, Action::EditQuery),
        // a previewed write's, sent or forgotten
        (Context::Preview, Enter, none, Action::SendPreviewed),
        (Context::Preview, Esc, none, Action::ForgetPreview),
        (Context::ClusterTab, Esc, none, Action::ForgetPreview),
        // a cell's being edited, and the edits staged
        (Context::CellEdit, Enter, none, Action::StageEdit),
        (Context::CellEdit, Esc, none, Action::DropEdit),
        (Context::CellEdit, Char('n'), control, Action::SetNull),
        (Context::EditPreview, Enter, none, Action::SendPreviewed),
        (Context::EditPreview, Esc, none, Action::ForgetPreview),
        // a bucket's delete, previewed before it is sent
        (Context::Bucket, Char('d'), none, Action::DeleteObjects),
        (Context::DeletePreview, Enter, none, Action::SendPreviewed),
        (Context::DeletePreview, Esc, none, Action::ForgetPreview),
        (Context::Grid, Char('i'), none, Action::EditCell),
        (Context::Grid, Char('y'), none, Action::CopyTsv),
        (Context::Grid, Enter, none, Action::EditCell),
        (Context::Grid, Char('u'), none, Action::UndoEdit),
        // the path of an export, asked for over rows and a tree
        (Context::Grid, Char('E'), KeyModifiers::SHIFT, Action::Export),
        (Context::Bucket, Char('E'), KeyModifiers::SHIFT, Action::Export),
        (Context::Export, Enter, none, Action::StartExport),
        (Context::Export, Tab, none, Action::NextFormat),
        (Context::Export, Char('r'), control, Action::ToggleReplace),
        (Context::Export, Esc, none, Action::CloseExport),
        (Context::Export, Char('c'), control, Action::CloseExport),
        (Context::Grid, Char('w'), none, Action::CommitEdits),
        // insert mode's
        (Context::Insert, Esc, none, Action::LeaveInsert),
        // the schema's sidebar's
        (Context::Normal, Tab, none, Action::FocusSidebar),
        (Context::Sidebar, Down, none, Action::MoveDown),
        (Context::Sidebar, Up, none, Action::MoveUp),
        (Context::Sidebar, Right, none, Action::UnfoldEntry),
        (Context::Sidebar, Left, none, Action::FoldEntry),
        (Context::Sidebar, Enter, none, Action::OpenEntry),
        (Context::Sidebar, Char('t'), control, Action::CountEntry),
        (Context::Sidebar, Backspace, none, Action::DeleteBefore),
        (Context::Sidebar, Esc, none, Action::ClearFilter),
        (Context::Sidebar, Tab, none, Action::LeaveSidebar),
        // the grid's
        (Context::Grid, Char('j'), none, Action::MoveDown),
        (Context::Grid, Down, none, Action::MoveDown),
        (Context::Grid, Char('k'), none, Action::MoveUp),
        (Context::Grid, Up, none, Action::MoveUp),
        (Context::Grid, Char('h'), none, Action::MoveLeft),
        (Context::Grid, Left, none, Action::MoveLeft),
        (Context::Grid, Char('l'), none, Action::MoveRight),
        (Context::Grid, Right, none, Action::MoveRight),
        (Context::Grid, Char('f'), control, Action::PageDown),
        (Context::Grid, PageDown, none, Action::PageDown),
        (Context::Grid, Char('b'), control, Action::PageUp),
        (Context::Grid, PageUp, none, Action::PageUp),
        (Context::Grid, Char('G'), KeyModifiers::SHIFT, Action::GoToEnd),
        (Context::Grid, Char('v'), none, Action::ToggleSelecting),
        (Context::Grid, Char('x'), none, Action::SelectRow),
        (
            Context::Grid,
            Char('X'),
            KeyModifiers::SHIFT,
            Action::WidenToRows,
        ),
        (
            Context::Grid,
            Char('C'),
            KeyModifiers::SHIFT,
            Action::SelectColumn,
        ),
        (Context::Grid, Char('%'), none, Action::SelectAll),
        (Context::Grid, Char(';'), none, Action::DropSelection),
        (Context::Grid, Char(';'), alt, Action::SwapEnds),
        (Context::Grid, Esc, none, Action::ClearSelection),
        // a row's shown whole, beside the cells or in their place
        (Context::Grid, Char('r'), none, Action::ToggleDetail),
        (Context::Grid, Char('R'), KeyModifiers::SHIFT, Action::ToggleExpanded),
        (Context::Grid, Char('H'), KeyModifiers::SHIFT, Action::ToggleHistogram),
        (Context::Grid, Char('J'), KeyModifiers::SHIFT, Action::DetailDown),
        (Context::Grid, Char('K'), KeyModifiers::SHIFT, Action::DetailUp),
        // anywhere outside the query box
        (Context::Normal, Char('j'), none, Action::ScrollDown),
        (Context::Normal, Down, none, Action::ScrollDown),
        (Context::Normal, Char('k'), none, Action::ScrollUp),
        (Context::Normal, Up, none, Action::ScrollUp),
        (Context::Normal, Char('h'), none, Action::ScrollLeft),
        (Context::Normal, Left, none, Action::ScrollLeft),
        (Context::Normal, Char('l'), none, Action::ScrollRight),
        (Context::Normal, Right, none, Action::ScrollRight),
        (Context::Normal, Char('i'), none, Action::EnterInsert),
        (Context::Normal, Char('q'), none, Action::Quit),
        (Context::Normal, Char('n'), none, Action::NewTab),
        (Context::Normal, Char('+'), none, Action::NewTab),
        (Context::Normal, Char('='), none, Action::NewTab),
        (Context::Normal, Char('-'), none, Action::CloseTab),
        (Context::Grid, Char('D'), KeyModifiers::SHIFT, Action::CompareResults),
        (Context::Grid, Char('T'), KeyModifiers::SHIFT, Action::ScrollTogether),
        (Context::Grid, Char('}'), KeyModifiers::SHIFT, Action::NextDifference),
        (Context::Grid, Char('{'), KeyModifiers::SHIFT, Action::PreviousDifference),
        (Context::Grid, Char('W'), KeyModifiers::SHIFT, Action::ToggleWatch),
        (Context::Normal, Char(']'), none, Action::GrowPane),
        (Context::Normal, Char('['), none, Action::ShrinkPane),
    ];
    for (context, code, modifiers, action) in today {
        let meant = means(&keymap, context, code, modifiers);
        assert_eq!(
            meant,
            Resolved::Action(action),
            "{code:?} with {modifiers:?} in {}",
            context.name()
        );
    }
    // the shortcut mode's keys, each after a space, and the space again given up on
    let shortcuts = [
        (Char('q'), Action::FocusQuery),
        (Char('w'), Action::ClearQuery),
        (Char('c'), Action::OpenClusterTab),
        (Char('l'), Action::OpenLogTab),
        (Char('u'), Action::OpenSessions),
        (Char('a'), Action::OpenThemes),
        (Char('j'), Action::OpenNotice),
        (Char('p'), Action::CloseTab),
        (Esc, Action::CancelKeys),
    ];
    for (code, action) in shortcuts {
        let mut pending: Vec<Chord> = Vec::new();
        let space = keymap.resolve(
            &[Context::Normal],
            &mut pending,
            KeyEvent::new(Char(' '), none),
        );
        assert_eq!(space, Resolved::Pending);
        let meant = keymap.resolve(&[Context::Normal], &mut pending, KeyEvent::new(code, none));
        assert_eq!(meant, Resolved::Action(action), "space then {code:?}");
        assert!(pending.is_empty(), "space then {code:?} left keys pending");
    }
    // and any other character is typed, where text is taken
    assert_eq!(
        means(&keymap, Context::QueryBox, Char('j'), none),
        Resolved::Typed('j')
    );
    assert_eq!(
        means(&keymap, Context::QueryBox, Char('J'), KeyModifiers::SHIFT),
        Resolved::Typed('J')
    );
    assert_eq!(
        means(&keymap, Context::QueryBox, Char('@'), control | alt),
        Resolved::Typed('@')
    );
    assert_eq!(
        means(&keymap, Context::QueryBox, Char('l'), control),
        Resolved::Unbound
    );
}

/// The plain preset goes between the differences of two results with `f7`, and with shift to the one before
#[test]
fn the_plain_presets_keys_go_between_differences() {
    let plain = Keymap::new(&KeysConfig { preset: Some(Preset::Plain), ..KeysConfig::default() }).expect("a preset");
    for (modifiers, action) in [(KeyModifiers::NONE, Action::NextDifference), (KeyModifiers::SHIFT, Action::PreviousDifference)] {
        assert_eq!(means(&plain, Context::Grid, KeyCode::F(7), modifiers), Resolved::Action(action));
    }
}

/// The plain preset asks for an export's path with `Ctrl-e`, and types an `E` in it
#[tokio::test]
async fn the_plain_presets_key_exports() {
    let plain = Keymap::new(&KeysConfig { preset: Some(Preset::Plain), ..KeysConfig::default() }).expect("a preset");
    for context in [Context::Grid, Context::Bucket] {
        assert_eq!(means(&plain, context, KeyCode::Char('e'), KeyModifiers::CONTROL), Resolved::Action(Action::Export));
    }
    let mut app = over_rows(plain).await;
    app.tabs.tabs[0].grid.as_mut().expect("rows").statement = Some("SCAN Movie".to_owned());
    press(&mut app, KeyCode::Char('e'), KeyModifiers::CONTROL).await;
    assert!(app.tabs.tabs[0].export_prompt.is_some());
    assert_eq!(app.contexts()[0], Context::Export);
    press(&mut app, KeyCode::Char('E'), KeyModifiers::SHIFT).await;
    assert!(app.tabs.tabs[0].export_prompt.is_some(), "a letter typed closed it");
}

/// Every source file under a directory
///
/// # Arguments
///
/// * `dir` - The directory
fn sources(dir: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .expect("failed to read a source directory")
        .flat_map(|entry| {
            let path = entry.expect("failed to read a source directory").path();
            match path.is_dir() {
                true => sources(&path),
                false => vec![path],
            }
        })
        .collect()
}

/// No source of the UI but the keymap names a key, so nothing can handle one the keymap does not know of
///
/// A password is typed before there is a UI, and no key it is typed with can be bound.
#[test]
fn no_key_is_handled_outside_the_keymap() {
    let all = sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
    let mut naming = Vec::new();
    for path in all {
        let source = std::fs::read_to_string(&path).expect("failed to read a source");
        // a key is told from another only by its code or its modifiers
        if ["KeyCode", "KeyModifiers", "key.code", "key.modifiers"]
            .iter()
            .any(|name| source.contains(name))
        {
            naming.push(
                path.file_name()
                    .expect("a source has a name")
                    .to_string_lossy()
                    .into_owned(),
            );
        }
    }
    // a directory lists its files in no order
    naming.sort();
    assert_eq!(naming, ["keymap.rs", "password.rs"], "a key is handled outside the keymap");
}

/// An action has a name of its own and says what it does, and each preset binds every one but those a menu is for
#[test]
fn every_action_has_a_name_and_a_description() {
    let names: HashSet<_> = Action::ALL.iter().map(|action| action.name()).collect();
    assert_eq!(names.len(), Action::ALL.len(), "two actions share a name");
    for action in Action::ALL {
        assert!(
            !action.description().trim().is_empty(),
            "{} has no description",
            action.name()
        );
        assert_eq!(Action::named(action.name()), Some(*action));
    }
    for preset in [Preset::Vim, Preset::Plain] {
        let keymap = Keymap::new(&KeysConfig {
            preset: Some(preset),
            ..KeysConfig::default()
        })
        .expect("a preset is refused");
        let bound: HashSet<_> = Context::ALL
            .iter()
            .flat_map(|context| keymap.bindings(*context))
            .map(|(action, _)| action)
            .collect();
        let unbound: Vec<_> = Action::ALL
            .iter()
            .filter(|action| !bound.contains(action))
            .copied()
            .collect();
        // these are left to a cell's menu and the palette, which know them by the context they are of
        assert_eq!(unbound, [Action::CopyCsv, Action::CopyJson, Action::CopyInserts], "{preset:?}");
        for action in unbound {
            assert_eq!(keymap.homes(action), [Context::Grid], "{preset:?} {action:?}");
        }
    }
}

/// A user's keys take the place of the preset's, for that action and on those keys, in that context alone
#[tokio::test]
async fn a_users_binding_replaces_the_presets() {
    let none = KeyModifiers::NONE;
    let keymap = Keymap::new(&config(
        "preset: vim\nbindings:\n  grid:\n    select_row: [V, j]\n  normal:\n    quit: []\n    next_tab: [ctrl-n]\n    scroll_down: [g]\n",
    ))
    .expect("the keys were refused");
    // the new keys do it, and the old one no longer does
    assert_eq!(
        means(&keymap, Context::Grid, KeyCode::Char('V'), none),
        Resolved::Action(Action::SelectRow)
    );
    assert_eq!(
        means(&keymap, Context::Grid, KeyCode::Char('x'), none),
        Resolved::Unbound
    );
    // a key taken from another action leaves it its others
    assert_eq!(
        means(&keymap, Context::Grid, KeyCode::Char('j'), none),
        Resolved::Action(Action::SelectRow)
    );
    assert_eq!(
        means(&keymap, Context::Grid, KeyCode::Down, none),
        Resolved::Action(Action::MoveDown)
    );
    // no keys at all unbinds it
    assert_eq!(
        means(&keymap, Context::Normal, KeyCode::Char('q'), none),
        Resolved::Unbound
    );
    // a key that begun one of the preset's bindings takes it whole
    assert_eq!(
        means(&keymap, Context::Normal, KeyCode::Char('g'), none),
        Resolved::Action(Action::ScrollDown)
    );
    assert!(
        keymap
            .bindings(Context::Normal)
            .iter()
            .all(|(action, _)| *action != Action::PreviousTab)
    );
    // and the UI does what they say
    let mut app = over_rows(keymap).await;
    keys(&mut app, "V").await;
    let shape = app.tabs.tabs[0]
        .grid
        .as_ref()
        .and_then(|grid| grid.selection())
        .map(|selection| selection.shape);
    assert_eq!(shape, Some(Shape::Rows));
}

/// Two of a user's bindings that cannot both be reached are refused, by the context, the keys and both actions
#[test]
fn a_conflict_in_one_context_is_refused_by_name() {
    /// Why a user's keys are refused
    fn refused(bindings: &str) -> String {
        let error: KeymapError = Keymap::new(&config(&format!("bindings: {bindings}")))
            .expect_err("nothing was refused");
        error.to_string()
    }
    assert_eq!(
        refused("{grid: {select_row: [V], select_all: [V]}}"),
        "keys: grid: 'V' is bound to both select_all and select_row"
    );
    // the same key by another spelling
    assert_eq!(
        refused("{normal: {next_tab: [C-n], quit: [ctrl-n]}}"),
        "keys: normal: 'ctrl-n' is bound to both next_tab and quit"
    );
    // a key that begins another's could never be told from it
    assert_eq!(
        refused("{normal: {next_tab: [z n], quit: [z]}}"),
        "keys: normal: 'z n' (next_tab) and 'z' (quit) cannot both be bound, since one begins the other"
    );
    // the same key in two contexts is no conflict
    Keymap::new(&config(
        "bindings: {grid: {select_all: [V]}, normal: {quit: [V]}}",
    ))
    .expect("two contexts conflicted");
}

/// A later layer takes a key, or an action's keys, from an earlier one, where two bindings of one layer
/// would conflict
#[test]
fn a_later_layer_takes_an_earlier_ones_keys() {
    let first = config("preset: plain\nbindings: {grid: {select_row: [V], select_all: [A]}}");
    let second = config("bindings: {grid: {select_column: [V], select_all: [B]}}");
    let keymap = Keymap::layered(&[&first, &second]).expect("two layers conflicted");
    let grid = |c| {
        let key = KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE);
        keymap.resolve(&[Context::Grid], &mut Vec::new(), key)
    };
    // the key both gave is the later one's, and so are the keys of the action both bound
    assert_eq!(grid('V'), Resolved::Action(Action::SelectColumn));
    assert_eq!(grid('B'), Resolved::Action(Action::SelectAll));
    assert_eq!(grid('A'), Resolved::Unbound);
    // the preset is the last one named, which the second layer left alone
    assert_eq!(grid('x'), Resolved::Unbound);
    // no layers at all are the default preset
    assert_eq!(Keymap::layered(&[]), Ok(Keymap::default()));
}

/// Keys that name nothing, or could never be pressed where they are bound, are refused by name
#[test]
fn keys_that_cannot_be_bound_are_refused_by_name() {
    let refusals = [
        ("{gird: {quit: [q]}}", "keys: there is no context 'gird'"),
        (
            "{grid: {quti: [q]}}",
            "keys: grid: there is no action 'quti'",
        ),
        (
            "{grid: {quit: [retrun]}}",
            "keys: grid: quit: 'retrun' cannot be bound: there is no key 'retrun'",
        ),
        (
            "{grid: {quit: ['']}}",
            "keys: grid: quit: '' cannot be bound: it names no key",
        ),
        (
            "{query_box: {run_query: [r]}}",
            "keys: query_box: run_query: 'r' cannot be bound: 'r' is typed into the query there",
        ),
        (
            "{grid: {quit: [ctrl-i]}}",
            "keys: grid: quit: 'ctrl-i' cannot be bound: a terminal sends 'ctrl-i' as 'tab'",
        ),
        (
            "{grid: {quit: [shift-x]}}",
            "keys: grid: quit: 'shift-x' cannot be bound: 'shift-x' is written as the character shift makes, such as 'X'",
        ),
        (
            "{sequence: {cancel_keys: [g g]}}",
            "keys: sequence: cancel_keys: 'g g' cannot be bound: only one key can be bound there",
        ),
    ];
    for (bindings, why) in refusals {
        let error = Keymap::new(&config(&format!("bindings: {bindings}")))
            .expect_err("nothing was refused");
        assert_eq!(error.to_string(), why);
    }
    // a key of the config's own that there is none of is refused too
    assert!(serde_yaml::from_str::<KeysConfig>("presets: vim").is_err());
}

/// `Esc` takes back one thing at a time, the innermost first, until nothing is left
#[tokio::test]
async fn esc_leaves_one_thing_at_a_time() {
    let none = KeyModifiers::NONE;
    let mut app = over_rows(Keymap::default()).await;
    // a selection in the grid, then a query being typed over its menu
    keys(&mut app, "vj q").await;
    keys(&mut app, "SELECT * FROM Mov").await;
    assert!(app.query_focused && app.tabs.tabs[0].completion.is_open());
    // the menu, then the box, then the selection
    press(&mut app, KeyCode::Esc, none).await;
    assert!(app.query_focused && !app.tabs.tabs[0].completion.is_open());
    press(&mut app, KeyCode::Esc, none).await;
    assert!(!app.query_focused);
    let shape = |app: &App<KeyDbClient>| {
        app.tabs.tabs[0]
            .grid
            .as_ref()
            .unwrap()
            .selection()
            .unwrap()
            .shape
    };
    assert_eq!(shape(&app), Shape::Block);
    press(&mut app, KeyCode::Esc, none).await;
    assert_eq!(shape(&app), Shape::Cell);
    // then the row shown whole, back to the cells alone
    keys(&mut app, "r").await;
    let shown = |app: &App<KeyDbClient>| app.tabs.tabs[0].grid.as_ref().unwrap().rows_as;
    assert_eq!(shown(&app), RowsAs::Detail);
    press(&mut app, KeyCode::Esc, none).await;
    assert_eq!(shown(&app), RowsAs::Grid);
    // insert mode, which `i` enters where there is no cell to edit
    app.tabs.tabs[0].grid = None;
    keys(&mut app, "i").await;
    assert_eq!(app.mode, Mode::Insert);
    press(&mut app, KeyCode::Esc, none).await;
    assert_eq!(app.mode, Mode::Normal);
    // the query typed is still there, and nothing was typed by the keys pressed outside its box
    assert_eq!(app.tabs.tabs[0].query, "SELECT * FROM Mov");
}

/// A preview is forgotten by `Esc` before the box is left, and `Enter` sends it only from the box
#[tokio::test]
async fn a_preview_is_sent_or_forgotten_from_the_query_box() {
    let none = KeyModifiers::NONE;
    let mut app = App::new(client().await);
    app.query_focused = false;
    keys(&mut app, " c").await;
    assert!(app.query_focused, "a cluster tab opens on its command line");
    let pending = ClusterAction::parse("rebalance").expect("not an operation");
    let previewed = |app: &App<KeyDbClient>| {
        app.tabs
            .get_active()
            .is_some_and(|tab| tab.cluster.pending.is_some())
    };
    // the first enter previews it
    keys(&mut app, "rebalance").await;
    press(&mut app, KeyCode::Enter, none).await;
    assert_eq!(
        app.tabs
            .get_active()
            .and_then(|tab| tab.cluster.pending.clone()),
        Some(pending)
    );
    // which esc forgets, the box still focused
    press(&mut app, KeyCode::Esc, none).await;
    assert!(!previewed(&app) && app.query_focused);
    // previewed again and the box left by a click, enter does nothing
    press(&mut app, KeyCode::Enter, none).await;
    app.query_focused = false;
    press(&mut app, KeyCode::Enter, none).await;
    assert!(
        previewed(&app),
        "an operation was sent from outside the query box"
    );
    // back in the box, it sends it
    app.query_focused = true;
    press(&mut app, KeyCode::Enter, none).await;
    assert!(!previewed(&app));
}

/// `g n` and `g p` move between tabs, wrapping, and a key that finishes no binding does nothing at all
#[tokio::test]
async fn gn_and_gp_move_between_tabs() {
    let mut app = App::new(client().await);
    app.query_focused = false;
    keys(&mut app, "nn").await;
    assert_eq!((app.tabs.tabs.len(), app.tabs.active), (3, 2));
    keys(&mut app, "gn").await;
    assert_eq!(app.tabs.active, 0);
    keys(&mut app, "gp").await;
    assert_eq!(app.tabs.active, 2);
    // q quits, but not as the second key of a binding there is none of
    keys(&mut app, "gq").await;
    assert!(!app.quitting());
    // and the key after that is read afresh
    keys(&mut app, "q").await;
    assert!(app.quitting());
}

/// Over rows, `g g` and `g e` go to the first and the last of them and `g n` still to the next tab, and the plain
/// preset goes there and a screen at a time by keys of its own
#[tokio::test]
async fn the_ends_of_the_rows_are_a_key_away() {
    let row = |app: &App<KeyDbClient>| app.tabs.tabs[0].grid.as_ref().expect("a tab of rows").cursor().0;
    let mut app = over_rows(Keymap::default()).await;
    let last = app.tabs.tabs[0].grid.as_ref().expect("a tab of rows").last();
    assert!(last > 1);
    keys(&mut app, "ge").await;
    assert_eq!(row(&app), last);
    keys(&mut app, "gg").await;
    assert_eq!(row(&app), 1);
    keys(&mut app, "ngp").await;
    assert_eq!(app.tabs.active, 0);
    keys(&mut app, "gn").await;
    assert_eq!(app.tabs.active, 1);
    let plain = Keymap::new(&KeysConfig { preset: Some(Preset::Plain), ..KeysConfig::default() }).expect("a preset");
    let mut app = over_rows(plain).await;
    press(&mut app, KeyCode::End, KeyModifiers::CONTROL).await;
    assert_eq!(row(&app), last);
    press(&mut app, KeyCode::Home, KeyModifiers::CONTROL).await;
    assert_eq!(row(&app), 1);
    press(&mut app, KeyCode::PageDown, KeyModifiers::NONE).await;
    assert!(row(&app) > 1);
    press(&mut app, KeyCode::PageUp, KeyModifiers::NONE).await;
    assert_eq!(row(&app), 1);
}

/// The key press a listed key is, by the name the overlay gives it
///
/// # Arguments
///
/// * `written` - The key as it is listed
fn listed_key(written: &str) -> (KeyCode, KeyModifiers) {
    match written {
        "tab" => (KeyCode::Tab, KeyModifiers::NONE),
        "shift-tab" => (KeyCode::BackTab, KeyModifiers::SHIFT),
        "up" => (KeyCode::Up, KeyModifiers::NONE),
        "down" => (KeyCode::Down, KeyModifiers::NONE),
        "enter" => (KeyCode::Enter, KeyModifiers::NONE),
        "esc" => (KeyCode::Esc, KeyModifiers::NONE),
        // what is left is one character, with control held or not
        other => {
            let (character, modifiers) = match other.strip_prefix("ctrl-") {
                Some(character) => (character, KeyModifiers::CONTROL),
                None => (other, KeyModifiers::NONE),
            };
            assert_eq!(
                character.chars().count(),
                1,
                "the overlay lists '{other}', which this test cannot press"
            );
            (KeyCode::Char(character.chars().next().unwrap()), modifiers)
        }
    }
}

/// Every key the overlay lists does what is written beside it, in both presets
#[tokio::test]
async fn every_key_the_overlay_lists_does_what_it_says() {
    for preset in [Preset::Vim, Preset::Plain] {
        let keymap = Keymap::new(&KeysConfig {
            preset: Some(preset),
            ..KeysConfig::default()
        })
        .expect("a preset is refused");
        let mut app = over_rows(keymap.clone()).await;
        // nothing is drawn until a binding waits for its next key
        assert!(overlay(&mut app).is_empty());
        keys(&mut app, " ").await;
        let listed = overlay(&mut app);
        assert!(
            listed
                .iter()
                .any(|(keys, does)| keys == "t" && does == "Open a new tab"),
            "{listed:?}"
        );
        for (written, does) in &listed {
            for key in written.split(" / ") {
                // each key is pressed in a UI of its own, from the grid's second row in select mode
                let mut app = over_rows(keymap.clone()).await;
                app.tabs.act(Action::ToggleSelecting);
                app.tabs.act(Action::MoveDown);
                // a query to clear, and the key is pressed after the space
                app.tabs.tabs[0].query = "SELECT".to_owned();
                keys(&mut app, " ").await;
                // a pane has a size to be split once it was drawn
                overlay(&mut app);
                let (code, modifiers) = listed_key(key);
                press(&mut app, code, modifiers).await;
                // closing the only tab leaves none to look at
                if does == "Close the tab" {
                    assert!(app.quitting(), "{key} did not close the only tab");
                    continue;
                }
                let tab = &app.tabs.tabs[0];
                let grid = tab.grid.as_ref().expect("the first tab shows rows");
                let selection = grid.selection().expect("a grid of rows has a selection");
                let done = match does.as_str() {
                    "Focus the query box" => app.query_focused,
                    "Clear the query box" => tab.query.is_empty(),
                    "Open a new tab" => app.tabs.tabs.len() == 2 && !app.query_focused,
                    "Open a cluster tab" => app.tabs.tabs.len() == 2 && app.query_focused,
                    "Show or hide the schema" => app.sidebar_focused && !app.query_focused,
                    "List the saved queries" => app.contexts() == [Context::Saved],
                    "List the sessions kept, to resume one" => app.contexts() == [Context::Sessions],
                    "List the themes, each drawn as the cursor comes to it" => app.contexts() == [Context::Themes],
                    "Name the tab" => app.contexts() == [Context::RenameTab],
                    "Find an action, a table or a saved query" => app.contexts() == [Context::Palette],
                    "Open the log" => {
                        app.tabs.get_active().is_some_and(|tab| tab.kind == TabKind::Log) && !app.query_focused
                    }
                    // nothing ended out of sight, which is said
                    "Go to the tab where work ended last, out of sight" => {
                        grid.note.as_ref().is_some_and(|note| note.problem && note.text.contains("nothing ended"))
                    }
                    "Open the cluster's figures" => {
                        app.tabs.get_active().is_some_and(|tab| tab.kind == TabKind::Stats) && !app.query_focused
                    }
                    "Open what the cluster is running" => {
                        app.tabs.get_active().is_some_and(|tab| tab.kind == TabKind::Running) && !app.query_focused
                    }
                    // the copy is beside the rows, which keep the keys
                    "Hold a copy of these rows in a pane beside this one" | "Hold a copy of these rows in a pane under this one" => {
                        app.tabs.tabs.len() == 2 && app.tabs.active == 0 && app.tabs.tabs[1].grid.is_some()
                    }
                    // with one pane there is none to close or to go with, which is said
                    "Close the pane, its tab kept" => {
                        grid.note.as_ref().is_some_and(|note| note.problem && note.text.contains("the only pane"))
                    }
                    "Mark what differs from the pane left last, or stop" | "Scroll with the pane left last, or stop" => {
                        grid.note.as_ref().is_some_and(|note| note.problem && note.text.contains("no other pane"))
                    }
                    // rows no statement was run for cannot be read again, which is said
                    "Run these rows' query again every 2s, or stop" => {
                        grid.note.as_ref().is_some_and(|note| note.problem && note.text.contains("no statement"))
                    }
                    "Select the row, then the next" | "Widen the selection to whole rows" => {
                        selection.shape == Shape::Rows
                    }
                    "Select the column, then the next" => selection.shape == Shape::Columns,
                    "Drop the selection to the cursor" => selection.shape == Shape::Cell,
                    // select mode left, a move drops the block it had grown
                    "Enter or leave select mode" => {
                        app.tabs.act(Action::MoveUp);
                        app.tabs.tabs[0]
                            .grid
                            .as_ref()
                            .unwrap()
                            .selection()
                            .unwrap()
                            .shape
                            == Shape::Cell
                    }
                    "Sort the rows loaded by this column, then reverse, then stop" => grid.sorted_by() == Some((0, false)),
                    "Copy what is selected, as TSV" => {
                        grid.note.as_ref().is_some_and(|note| !note.problem && note.text.contains("as TSV"))
                    }
                    "List what can be done to the cell" => app.contexts() == [Context::Menu],
                    "Show the row whole beside the rows, or put it away" => grid.rows_as == RowsAs::Detail,
                    "Draw the column's values as a histogram, or put it away" => grid.rows_as == RowsAs::Histogram,
                    "Show where the row is held and the pages came from, or put it away" => grid.rows_as == RowsAs::Route,
                    "Show every row a field a line, or as cells" => grid.rows_as == RowsAs::Expanded,
                    // the cursor was on the second row, and is on the one the selection began on
                    "Swap which end of the selection moves" => grid.cursor() == (1, 0),
                    "Forget the keys pressed so far" => overlay(&mut app).is_empty(),
                    // each kind's default moves on to Critical first (F173)
                    "Move the tab's latency level on" => tab.latency == Some(LatencyLevel::Critical),
                    other => panic!("the overlay lists '{other}', which this test does not check"),
                };
                assert!(
                    done,
                    "{key} is listed as '{does}' in {preset:?} and did not do it"
                );
            }
        }
    }
}
