//! Tests for the schema's sidebar: what it lists, how it is filtered and walked, and what opening an entry runs
//!
//! These send a whole [`App`] a terminal's events, over a listener that answers the handshake and nothing after it, so a
//! tab that runs something goes on waiting for it. The TMDB schema's own is listed in
//! `examples/tmdb_dataset/tests/shoalctl_sidebar.rs`.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self};
use shoal::traits::QuerySupport;
use shoal::{ShoalProjection, ShoalSortedTable, ShoalUnsortedTable};
use shoalctl::app::App;
use shoalctl::components::{Grid, Sidebar};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A table with a field of each role but a sort key's and an order's
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SideDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// A field with two roles
    #[shoal(filter, update)]
    pub title: String,
    /// A field that may hold nothing
    #[shoal(update)]
    pub tagline: Option<String>,
    /// A field with no role
    pub runtime: u16,
}

/// Just enough of a film to list one
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq)]
#[rkyv(derive(Debug))]
#[shoal_projection(table = "Film")]
pub struct FilmName {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The film's title
    pub title: String,
}

/// A sorted table
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SideDb")]
pub struct Credit {
    /// Who is credited
    #[shoal(partition)]
    pub person: String,
    /// When, which orders their credits
    #[shoal(sort)]
    pub year: u32,
}

/// A table that declares an order, placed by two fields
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SideDb", spread = 2)]
pub struct Reading {
    /// The site, which places a partition
    #[shoal(partition, place)]
    pub site: String,
    /// The sensor, which places it too
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions, newest first
    #[shoal(partition, order = desc)]
    pub day: u32,
}

/// Names the bucket the films' posters are in
pub struct Posters;

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct SideDb {
    /// The films
    #[shoal(projections(FilmName))]
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// Who made them
    pub credit: PersistentSortedTable<Credit, FileSystem>,
    /// Their posters
    pub posters: Bucket<Posters>,
    /// Readings, in the order they declare
    pub reading: PersistentUnsortedTable<Reading, FileSystem>,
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
        schema_fingerprint: SideDbClient::SCHEMA_FINGERPRINT,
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

/// A UI outside its query box, on a client connected to a listener that answers no query
async fn ui() -> App<SideDbClient> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    // take every connection the client's pool opens
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_ignore(sock));
        }
    });
    let shoal = Shoal::<SideDbClient>::new(&addr).await.expect("failed to connect");
    let mut app = App::new(Arc::new(shoal));
    app.query_focused = false;
    app
}

/// Press one key
///
/// # Arguments
///
/// * `app` - The UI
/// * `code` - The key
fn press(app: &mut App<SideDbClient>, code: KeyCode) {
    app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
}

/// Press the key of each character in turn
///
/// # Arguments
///
/// * `app` - The UI
/// * `keys` - The characters
fn keys(app: &mut App<SideDbClient>, keys: &str) {
    for key in keys.chars() {
        press(app, KeyCode::Char(key));
    }
}

/// Send a mouse event at a place on the screen
///
/// # Arguments
///
/// * `app` - The UI
/// * `kind` - What the mouse did
/// * `at` - The column and the row
fn mouse(app: &mut App<SideDbClient>, kind: MouseEventKind, at: (u16, u16)) {
    app.handle_event(Event::Mouse(MouseEvent { kind, column: at.0, row: at.1, modifiers: KeyModifiers::NONE }));
}

/// Draw the UI, returning each line of the screen
///
/// # Arguments
///
/// * `app` - The UI
/// * `width` - How wide the terminal is
/// * `height` - How tall it is
fn drawn(app: &mut App<SideDbClient>, width: u16, height: u16) -> Vec<String> {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("failed to build a terminal");
    terminal.draw(|frame| app.render(frame)).expect("failed to draw the UI");
    let buffer = terminal.backend().buffer().clone();
    (0..height).map(|y| (0..width).map(|x| buffer[(x, y)].symbol()).collect()).collect()
}

/// Where some text is drawn first, by its column and its row
///
/// # Arguments
///
/// * `screen` - The lines of the screen
/// * `text` - The text
fn place(screen: &[String], text: &str) -> Option<(u16, u16)> {
    screen.iter().enumerate().find_map(|(y, line)| {
        let at = line.find(text)?;
        let x = line[..at].chars().count();
        Some((u16::try_from(x).ok()?, u16::try_from(y).ok()?))
    })
}

/// The query and the label of the active tab
///
/// # Arguments
///
/// * `app` - The UI
fn active(app: &App<SideDbClient>) -> (&str, &str) {
    let tab = app.tabs.get_active().expect("there is a tab");
    (&tab.query, tab.name.plain())
}

/// Every table a client may query is listed, then every bucket, and no table a bucket generated
#[test]
fn tables_and_buckets_are_listed_and_no_generated_table() {
    let sidebar = Sidebar::of::<SideDbClient>();
    assert!(!SideDbClient::generated_tables().is_empty());
    assert_eq!(sidebar.listed(), ["▸ Film", "▸ Credit", "▸ Reading", "  Posters (bucket)"]);
}

/// An unfolded table names each column with its type and every role it has, its projections and its declared order
#[tokio::test]
async fn a_table_names_its_columns_with_their_roles_and_types() {
    let mut app = ui().await;
    keys(&mut app, " b");
    press(&mut app, KeyCode::Right);
    let listed = app.sidebar.listed();
    assert_eq!(
        listed[..6],
        [
            "▾ Film",
            "   id       u64  partition",
            "   title    String  filter, update",
            "   tagline  String?  update",
            "   runtime  u16",
            "   projection FilmName",
        ]
    );
    // which is all the schema says of each
    for (line, info) in listed[1..].iter().zip(SideDbClient::table_columns("Film").expect("the schema has films")) {
        assert!(line.contains(info.name) && line.contains(&info.type_name), "{line}");
        assert!(info.roles.iter().all(|role| line.contains(&role.to_string())), "{line}");
    }
    // folded from a line under it, the cursor is back on the table
    press(&mut app, KeyCode::Down);
    press(&mut app, KeyCode::Down);
    press(&mut app, KeyCode::Left);
    assert_eq!((app.sidebar.listed().len(), app.sidebar.cursor()), (4, 0));
    // a sort key and an order are named too, the order as a line of its own
    keys(&mut app, "reading");
    press(&mut app, KeyCode::Right);
    let listed = app.sidebar.listed();
    assert_eq!(listed[3], "   day     u32  partition, order desc");
    assert_eq!(listed[4], "   order: site, sensor → day desc");
}

/// A table is opened by a `SCAN` of it, a bucket by a `LIST`, each run and left in the query box to be read
#[tokio::test]
async fn opening_a_table_scans_it_and_a_bucket_lists_it() {
    let mut app = ui().await;
    keys(&mut app, " b");
    press(&mut app, KeyCode::Enter);
    // the tab nothing was done in is the one used, and it waits for the first page
    assert_eq!((app.tabs.tabs.len(), active(&app)), (1, ("SCAN Film", "Film")));
    assert!(app.tabs.tabs[0].elapsed().is_some() && app.tabs.tabs[0].error.is_none());
    assert!(!app.sidebar_focused && !app.query_focused);
    // a tab that runs something is left to it
    press(&mut app, KeyCode::Tab);
    keys(&mut app, "poster");
    press(&mut app, KeyCode::Enter);
    assert_eq!((app.tabs.tabs.len(), active(&app)), (2, ("LIST Posters", "Posters")));
    assert!(app.tabs.tabs.iter().all(|tab| tab.elapsed().is_some() && tab.error.is_none()));
    // a column's line opens its table
    press(&mut app, KeyCode::Tab);
    press(&mut app, KeyCode::Esc);
    keys(&mut app, "year");
    press(&mut app, KeyCode::Down);
    press(&mut app, KeyCode::Enter);
    assert_eq!((app.tabs.tabs.len(), active(&app)), (3, ("SCAN Credit", "Credit")));
    // and a projection's its table cut to that projection (F197)
    press(&mut app, KeyCode::Tab);
    press(&mut app, KeyCode::Esc);
    keys(&mut app, "filmname");
    press(&mut app, KeyCode::Down);
    press(&mut app, KeyCode::Enter);
    assert_eq!((app.tabs.tabs.len(), active(&app)), (4, ("SCAN FilmName FROM Film", "Film")));
    assert!(app.tabs.tabs[3].elapsed().is_some() && app.tabs.tabs[3].error.is_none());
}

/// A table is counted from any line of it, by a statement left in the query box, and a bucket is not
#[tokio::test]
async fn counting_a_table_runs_its_count() {
    let count = |app: &mut App<SideDbClient>| {
        app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char('t'), KeyModifiers::CONTROL)));
    };
    let hint = |app: &mut App<SideDbClient>| place(&drawn(app, 120, 24), "ctrl-t counts");
    let mut app = ui().await;
    keys(&mut app, " b");
    assert!(hint(&mut app).is_some());
    count(&mut app);
    assert_eq!((app.tabs.tabs.len(), active(&app)), (1, ("SCAN COUNT(*) FROM Film", "Film")));
    assert!(app.tabs.tabs[0].elapsed().is_some() && app.tabs.tabs[0].error.is_none());
    assert!(!app.sidebar_focused && !app.query_focused);
    // a column's line counts its table, and so does an order's, each beside the count still running
    press(&mut app, KeyCode::Tab);
    keys(&mut app, "reading");
    press(&mut app, KeyCode::Right);
    press(&mut app, KeyCode::Down);
    count(&mut app);
    press(&mut app, KeyCode::Tab);
    (0..3).for_each(|_| press(&mut app, KeyCode::Down));
    assert!(app.sidebar.listed()[app.sidebar.cursor()].contains("order: "));
    count(&mut app);
    assert_eq!(app.tabs.tabs.len(), 3);
    for tab in &app.tabs.tabs[1..] {
        assert_eq!((tab.query.as_str(), tab.name.plain()), ("SCAN COUNT(*) FROM Reading", "Reading"));
        assert!(tab.elapsed().is_some() && tab.error.is_none());
    }
    // no statement counts a bucket's objects, so its line offers none and the key neither runs nor types anything
    press(&mut app, KeyCode::Tab);
    press(&mut app, KeyCode::Esc);
    keys(&mut app, "poster");
    assert!(hint(&mut app).is_none());
    count(&mut app);
    assert_eq!((app.tabs.tabs.len(), app.sidebar_focused, app.sidebar.filter()), (3, true, "poster"));
}

/// A declared order is offered as its ordered scan, written up to the first value it needs and not run
#[tokio::test]
async fn opening_an_order_writes_its_scan_and_runs_nothing() {
    let mut app = ui().await;
    keys(&mut app, " breading");
    press(&mut app, KeyCode::Right);
    (0..4).for_each(|_| press(&mut app, KeyCode::Down));
    press(&mut app, KeyCode::Enter);
    assert_eq!(active(&app), ("SCAN Reading UNDER site = , sensor = ", "Reading"));
    assert!(app.query_focused && app.tabs.tabs[0].elapsed().is_none() && app.tabs.tabs[0].error.is_none());
    // what is typed next is that value, and with the other it is the table's ordered scan
    keys(&mut app, "'north'");
    press(&mut app, KeyCode::Esc);
    app.query_focused = true;
    press(&mut app, KeyCode::End);
    keys(&mut app, "7");
    let query = app.tabs.tabs[0].query.clone();
    assert_eq!(query, "SCAN Reading UNDER site = 'north', sensor = 7");
    assert!(SideDbClient::parse_ordered(&query).is_ok());
}

/// A tab with rows, with a query typed or with an error is never opened over
#[tokio::test]
async fn a_tab_in_use_is_left_as_it_was() {
    for used in 0..3 {
        let mut app = ui().await;
        let tab = &mut app.tabs.tabs[0];
        match used {
            0 => {
                let mut grid = Grid::of_table(&["id"], None);
                grid.push(vec![vec!["1".to_owned()]]);
                tab.grid = Some(grid);
            }
            1 => tab.query = "SELECT".to_owned(),
            _ => tab.show_failure("nothing answered"),
        }
        keys(&mut app, " b");
        press(&mut app, KeyCode::Enter);
        assert_eq!((app.tabs.tabs.len(), active(&app)), (2, ("SCAN Film", "Film")), "{used}");
        let tab = &app.tabs.tabs[0];
        assert!(tab.name.plain() != "Film" && tab.elapsed().is_none(), "{used}");
        assert_eq!((tab.grid.is_some(), tab.error.is_some()), (used == 0, used == 2));
    }
}

/// Every character is the filter's, those bound elsewhere and those pasted among them, and `Esc` clears it before it leaves
#[tokio::test]
async fn typing_filters_the_schema() {
    let mut app = ui().await;
    keys(&mut app, " b");
    // `q` quits outside the sidebar, and no name has one
    keys(&mut app, "q");
    assert!(!app.quitting() && app.sidebar.listed().is_empty());
    press(&mut app, KeyCode::Enter);
    assert_eq!((app.tabs.tabs.len(), active(&app).0), (1, ""));
    press(&mut app, KeyCode::Backspace);
    // a name in any case, and a column's shows it under its table, which shows the rest once it is unfolded
    app.handle_event(Event::Paste("TAGL\n".to_owned()));
    assert_eq!((app.sidebar.filter(), app.sidebar.listed()), ("TAGL", vec!["▾ Film".to_owned(), "   tagline  String?  update".to_owned()]));
    press(&mut app, KeyCode::Right);
    assert_eq!(app.sidebar.listed().len(), 6);
    press(&mut app, KeyCode::Left);
    assert_eq!(app.sidebar.listed().len(), 2);
    // cleared, the table is folded as it was
    press(&mut app, KeyCode::Esc);
    // what is found by its own name is before what is found by a column's, wherever the schema has it
    keys(&mut app, "r");
    assert_eq!(app.sidebar.listed()[..3], ["▸ Credit", "▸ Reading", "  Posters (bucket)"]);
    assert_eq!(app.sidebar.listed()[3..], ["▾ Film", "   runtime  u16"]);
    press(&mut app, KeyCode::Esc);
    assert!(app.sidebar_focused && app.sidebar.listed().len() == 4);
    press(&mut app, KeyCode::Esc);
    assert!(!app.sidebar_focused);
    // and its keys are the results' again, with the sidebar still shown
    assert!(place(&drawn(&mut app, 100, 24), "Schema").is_some());
    keys(&mut app, "q");
    assert!(app.quitting());
}

/// The sidebar is hidden until its key shows it, takes its room from the results, and keeps its width while it is hidden
#[tokio::test]
async fn the_sidebar_is_shown_resized_and_hidden() {
    let mut app = ui().await;
    let results = |app: &mut App<SideDbClient>| place(&drawn(app, 100, 24), "Results").expect("the results are drawn").0;
    let alone = results(&mut app);
    assert!(place(&drawn(&mut app, 100, 24), "Schema").is_none());
    keys(&mut app, " b");
    let beside = results(&mut app);
    assert!(beside > alone && app.sidebar_focused);
    // outside it, the results are grown at its cost
    press(&mut app, KeyCode::Tab);
    keys(&mut app, "]");
    let grown = results(&mut app);
    assert!(grown < beside, "{grown} {beside}");
    // hidden and shown again by one key, it is as wide as it was
    keys(&mut app, " b");
    assert_eq!((results(&mut app), app.sidebar_focused), (alone, false));
    press(&mut app, KeyCode::Tab);
    assert_eq!((results(&mut app), app.sidebar_focused), (grown, true));
}

/// A click goes to the sidebar and to the line it is on, one elsewhere leaves it, and the wheel moves what it is over
#[tokio::test]
async fn the_mouse_reaches_the_sidebar() {
    let mut app = ui().await;
    keys(&mut app, " b");
    let left = MouseEventKind::Down(MouseButton::Left);
    let screen = drawn(&mut app, 100, 24);
    mouse(&mut app, left, place(&screen, "Reading").expect("the table is drawn"));
    assert_eq!((app.sidebar.cursor(), app.sidebar_focused), (2, true));
    // its foot is no line of the schema
    mouse(&mut app, left, place(&screen, "opens").expect("the foot is drawn"));
    assert_eq!(app.sidebar.cursor(), 2);
    mouse(&mut app, MouseEventKind::ScrollUp, place(&screen, "Reading").expect("the table is drawn"));
    assert_eq!(app.sidebar.cursor(), 0);
    mouse(&mut app, left, place(&screen, "Results").expect("the results are drawn"));
    assert!(!app.sidebar_focused && !app.query_focused);
    // the query box takes the keys from it, and it takes them back
    app.sidebar_focused = true;
    mouse(&mut app, left, (50, 4));
    assert!(app.query_focused && !app.sidebar_focused);
    mouse(&mut app, left, place(&screen, "Film").expect("the table is drawn"));
    assert!(!app.query_focused && app.sidebar_focused);
}

/// The cursor is always drawn, however short the terminal, and a terminal with no room for the sidebar is no failure
#[tokio::test]
async fn a_small_terminal_shows_the_cursor() {
    let mut app = ui().await;
    keys(&mut app, " b");
    press(&mut app, KeyCode::Right);
    (0..5).for_each(|_| press(&mut app, KeyCode::Down));
    assert!(place(&drawn(&mut app, 100, 16), "projection").is_some());
    for (width, height) in [(1, 1), (4, 8), (10, 12), (30, 3)] {
        drawn(&mut app, width, height);
    }
}
