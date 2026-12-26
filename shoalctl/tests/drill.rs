//! Tests for the queries a cell of the grid implies: what each writes, where it runs, and which cells it is offered on
//!
//! These send a whole [`App`] a terminal's keys, over a listener that answers the handshake and nothing after it, so a
//! tab that runs something goes on waiting for it.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self};
use shoal::traits::QuerySupport;
use shoal::{ShoalSortedTable, ShoalUnsortedTable};
use shoalctl::app::App;
use shoalctl::components::{Grid, RowsAs, Tab};
use shoalctl::keymap::{Action, Keymap, KeysConfig, Preset};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A table with a filter field of each kind of value
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DrillDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// A filter field of text, which an update sets too
    #[shoal(filter, update)]
    pub title: String,
    /// A filter field that is a number
    #[shoal(filter)]
    pub year: i32,
    /// A filter field that is true or false
    #[shoal(filter)]
    pub adult: bool,
    /// A filter field that may hold nothing
    #[shoal(filter)]
    pub tagline: Option<String>,
    /// A filter field that is a list
    #[shoal(filter)]
    pub genres: Vec<String>,
    /// A field with no role
    pub runtime: u16,
}

/// A sorted table
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DrillDb")]
pub struct Credit {
    /// Who is credited
    #[shoal(partition)]
    pub person: String,
    /// When, which orders their credits
    #[shoal(sort)]
    pub year: u32,
}

/// A table sorted by two fields
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DrillDb")]
pub struct Showing {
    /// Where it is shown
    #[shoal(partition)]
    pub cinema: String,
    /// The day, which orders its showings
    #[shoal(sort)]
    pub day: u32,
    /// The screen, which orders a day's
    #[shoal(sort)]
    pub screen: u32,
}

/// A table that declares an order, placed by two fields and keyed by three
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DrillDb", spread = 2)]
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
    /// What was read, which an entry covers
    #[shoal(cover)]
    pub level: u32,
}

/// A sorted table whose partitions are keyed by two fields
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DrillDb")]
pub struct Shelf {
    /// The warehouse
    #[shoal(partition)]
    pub warehouse: String,
    /// The aisle in it
    #[shoal(partition)]
    pub aisle: u64,
    /// The item, which orders an aisle's
    #[shoal(sort)]
    pub item: String,
}

/// A table with an optional field of no role, and one that is a filter
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "DrillDb")]
pub struct Notice {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// What it says, if anything, which has no role
    pub note: Option<String>,
    /// What it is tagged, if it is, which a filter names
    #[shoal(filter)]
    pub tagged: Option<String>,
}

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct DrillDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// Who made them
    pub credit: PersistentSortedTable<Credit, FileSystem>,
    /// Where they are shown
    pub showing: PersistentSortedTable<Showing, FileSystem>,
    /// Readings, in the order they declare
    pub reading: PersistentUnsortedTable<Reading, FileSystem>,
    /// What is on each aisle's shelves
    pub shelf: PersistentSortedTable<Shelf, FileSystem>,
    /// Notices, some of which say nothing
    pub notice: PersistentUnsortedTable<Notice, FileSystem>,
}

/// The columns of a film
const FILM: [&str; 7] = ["id", "title", "year", "adult", "tagline", "genres", "runtime"];

/// A film as an answer hands it out
const ALIEN: [&str; 7] = ["348", "\"It's \\\"Alien\\\"\"", "-1979", "true", "None", "[\"Horror\"]", "117"];

/// What the overlay says of each query a cell may be asked, beside the key that asks it
const OFFERS: [(&str, &str); 6] = [
    ("f", "Scan for the rows with this value"),
    ("c", "Count the rows with this value"),
    ("h", "Count the table's rows by this field's values"),
    ("p", "Read the partition with this key"),
    ("n", "Read the partition's rows after this one"),
    ("o", "Read on from this row in its table's order"),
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
        schema_fingerprint: DrillDbClient::SCHEMA_FINGERPRINT,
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
async fn client() -> Arc<Shoal<DrillDbClient>> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    // take every connection the client's pool opens
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_ignore(sock));
        }
    });
    Arc::new(Shoal::<DrillDbClient>::new(&addr).await.expect("failed to connect"))
}

/// A UI outside its query box, on a client that is never answered
async fn ui() -> App<DrillDbClient> {
    let mut app = App::new(client().await);
    app.query_focused = false;
    app
}

/// Press one key
///
/// # Arguments
///
/// * `app` - The UI
/// * `code` - The key
fn press(app: &mut App<DrillDbClient>, code: KeyCode) {
    app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
}

/// Press the key of each character in turn
///
/// # Arguments
///
/// * `app` - The UI
/// * `keys` - The characters
fn keys(app: &mut App<DrillDbClient>, keys: &str) {
    for key in keys.chars() {
        press(app, KeyCode::Char(key));
    }
}

/// Draw the UI, returning each line of the screen
///
/// # Arguments
///
/// * `app` - The UI
/// * `width` - How wide the terminal is
/// * `height` - How tall it is
fn drawn(app: &mut App<DrillDbClient>, width: u16, height: u16) -> Vec<String> {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).expect("failed to build a terminal");
    terminal.draw(|frame| app.render(frame)).expect("failed to draw the UI");
    let buffer = terminal.backend().buffer().clone();
    (0..height).map(|y| (0..width).map(|x| buffer[(x, y)].symbol()).collect()).collect()
}

/// The query and the label of the active tab
///
/// # Arguments
///
/// * `app` - The UI
fn active(app: &App<DrillDbClient>) -> (&str, &str) {
    let tab = app.tabs.get_active().expect("there is a tab");
    (&tab.query, tab.name.plain())
}

/// The first tab, which the rows are shown in
///
/// # Arguments
///
/// * `app` - The UI
fn first(app: &mut App<DrillDbClient>) -> &mut Tab<DrillDbClient> {
    &mut app.tabs.tabs[0]
}

/// A UI over one row of a table, the cursor on one of its columns
///
/// # Arguments
///
/// * `table` - The table's name
/// * `headers` - The name of each column
/// * `row` - The row's value in each
/// * `on` - The name of the column the cursor is on
async fn over(table: &str, headers: &[&str], row: &[&str], on: &str) -> App<DrillDbClient> {
    let mut app = ui().await;
    first(&mut app).show_rows(table, headers, vec![row.iter().map(ToString::to_string).collect()]);
    let at = headers.iter().position(|header| *header == on).expect("the answer has the column");
    (0..at).for_each(|_| assert!(app.tabs.act(Action::MoveRight)));
    app
}

/// Check that keys opened a statement in a tab of its own, which waits for its answer
///
/// # Arguments
///
/// * `app` - The UI
/// * `query` - The statement
/// * `label` - The tab's label
fn ran(app: &App<DrillDbClient>, query: &str, label: &str) {
    assert_eq!((app.tabs.tabs.len(), app.tabs.active, active(app)), (2, 1, (query, label)));
    let tab = &app.tabs.tabs[1];
    assert!(tab.elapsed().is_some() && tab.error.is_none(), "{query}: {:?}", tab.error);
    assert!(!app.query_focused);
}

/// Check that keys opened nothing, returning why as it is said under the rows
///
/// # Arguments
///
/// * `app` - The UI
fn refused(app: &App<DrillDbClient>) -> String {
    assert_eq!(app.tabs.tabs.len(), 1, "{:?} was opened", active(app));
    let grid = app.tabs.tabs[0].grid.as_ref().expect("the rows are still shown");
    let note = grid.note.as_ref().expect("nothing was said under the rows");
    assert!(note.problem);
    note.text.clone()
}

/// The keys of the queries the overlay offers once the prefix is pressed, the prefix given up on after
///
/// # Arguments
///
/// * `app` - The UI
/// * `prefix` - The prefix
fn offered(app: &mut App<DrillDbClient>, prefix: &str) -> String {
    keys(app, prefix);
    let screen = drawn(app, 120, 40).join("\n");
    press(app, KeyCode::Esc);
    OFFERS.iter().filter(|(_, does)| screen.contains(does)).map(|(key, _)| *key).collect()
}

/// A filter field's value is scanned for, quoted as SHQL quotes it, in a tab of its own
#[tokio::test]
async fn a_filter_value_is_scanned_for() {
    for (on, query) in [
        ("title", "SCAN Film WHERE title = 'It''s \"Alien\"'"),
        ("year", "SCAN Film WHERE year = -1979"),
        ("adult", "SCAN Film WHERE adult = true"),
        ("tagline", "SCAN Film WHERE tagline IS NULL"),
    ] {
        let mut app = over("Film", &FILM, &ALIEN, on).await;
        keys(&mut app, "ff");
        ran(&app, query, "Film");
        assert!(DrillDbClient::parse_scan(query).is_ok());
    }
}

/// A filter field's value has its rows counted by the nodes, in a tab of its own that holds the statement
#[tokio::test]
async fn a_filter_value_is_counted() {
    for (on, query) in [
        ("title", "SCAN COUNT(*) FROM Film WHERE title = 'It''s \"Alien\"'"),
        ("year", "SCAN COUNT(*) FROM Film WHERE year = -1979"),
        ("adult", "SCAN COUNT(*) FROM Film WHERE adult = true"),
        ("tagline", "SCAN COUNT(*) FROM Film WHERE tagline IS NULL"),
    ] {
        let mut app = over("Film", &FILM, &ALIEN, on).await;
        keys(&mut app, "fc");
        ran(&app, query, "Film");
        // it is an aggregate, so no row is read to be counted here
        assert!(DrillDbClient::parse_scan(query).is_ok_and(|scan| scan.aggregate.is_some()));
    }
    // a field with no role names nothing to count
    let mut app = over("Film", &FILM, &ALIEN, "runtime").await;
    keys(&mut app, "fc");
    assert_eq!(refused(&app), "'runtime' has no role: only a filter or a partition field's value can be counted by");
}

/// A cell with no value is scanned for and counted by a null test, whatever its field's role, and one with a value only
/// where its field is a filter ([F180](../../docs/src/features/null-tests.md))
#[tokio::test]
async fn an_empty_cell_is_tested_for_no_value() {
    const NOTICE: [&str; 3] = ["id", "note", "tagged"];
    for (row, on, test) in [
        (["1", "None", "None"], "note", "note IS NULL"),
        (["1", "None", "None"], "tagged", "tagged IS NULL"),
        // text that reads as an empty cell does is a value all the same
        (["1", "None", "Some(\"None\")"], "tagged", "tagged = 'None'"),
    ] {
        for (pressed, statement) in [("ff", "SCAN Notice WHERE"), ("fc", "SCAN COUNT(*) FROM Notice WHERE")] {
            let mut app = over("Notice", &NOTICE, &row, on).await;
            assert_eq!(offered(&mut app, "f"), "fch");
            keys(&mut app, pressed);
            let query = format!("{statement} {test}");
            ran(&app, &query, "Notice");
            assert!(DrillDbClient::parse_scan(&query).is_ok(), "{query}");
        }
    }
    // a value of a field that is no filter still cannot be scanned for
    for value in ["Some(\"late\")", "Some(\"None\")"] {
        let mut app = over("Notice", &NOTICE, &["1", value, "None"], "note").await;
        assert_eq!(offered(&mut app, "f"), "h");
        keys(&mut app, "ff");
        assert_eq!(refused(&app), "'note' has no role: only a filter field's value can be scanned for");
    }
}

/// A partition key's value has its partition's rows counted where they lie, a key of several fields named whole from any of
/// them ([F179](../../docs/src/features/partition-totals.md))
#[tokio::test]
async fn a_partition_is_counted() {
    let shelf: (&[&str], &[&str]) = (&["item", "aisle", "warehouse"], &["\"bolts\"", "4", "\"O'Hare\""]);
    let whole = "SELECT COUNT(*) FROM Shelf WHERE warehouse = 'O''Hare' AND aisle = 4";
    for (table, headers, row, on, query) in [
        ("Film", &FILM[..], &ALIEN[..], "id", "SELECT COUNT(*) FROM Film WHERE id = 348"),
        ("Credit", &["person", "year"], &["\"a\"", "1"], "person", "SELECT COUNT(*) FROM Credit WHERE person = 'a'"),
        ("Shelf", shelf.0, shelf.1, "warehouse", whole),
        ("Shelf", shelf.0, shelf.1, "aisle", whole),
    ] {
        let mut app = over(table, headers, row, on).await;
        keys(&mut app, "fc");
        ran(&app, query, table);
        // it is a total and no read of the partition's rows
        assert!(DrillDbClient::parse_total(query).is_ok(), "{query}");
        assert!(DrillDbClient::parse(query).is_err(), "{query}");
        // its answer is drawn as the one row it is, under what the statement asked
        app.tabs.tabs[1].show_total(vec!["12".to_owned()], 12, true);
        let screen = drawn(&mut app, 120, 24).join("\n");
        assert!(screen.contains("COUNT(*)") && screen.contains("12"), "{screen}");
    }
    // a key the answer shows in part names no partition
    let mut app = over("Shelf", &["item", "aisle"], &["\"bolts\"", "4"], "aisle").await;
    keys(&mut app, "fc");
    assert!(refused(&app).contains("does not show 'warehouse'"));
}

/// A field's values are counted by the nodes over its whole table, in a tab of its own whose histogram is up, and a field
/// whose values cannot be grouped by says so
#[tokio::test]
async fn a_fields_values_are_counted_by_group() {
    // whatever its role, and whatever its cell holds, since no value is named
    for (on, query) in [
        ("id", "SCAN COUNT(*) FROM Film GROUP BY id"),
        ("runtime", "SCAN COUNT(*) FROM Film GROUP BY runtime"),
        ("tagline", "SCAN COUNT(*) FROM Film GROUP BY tagline"),
    ] {
        let mut app = over("Film", &FILM, &ALIEN, on).await;
        keys(&mut app, "fh");
        ran(&app, query, "Film");
        // its first total is drawn as a histogram beside its groups, and the rows it was asked from are as they were
        app.tabs.tabs[1].show_folded(vec![vec!["7".to_owned(), "3".to_owned()]], Some(1), 3, true);
        assert_eq!(app.tabs.tabs[1].grid.as_ref().unwrap().rows_as, RowsAs::Histogram);
        assert_eq!(app.tabs.tabs[0].grid.as_ref().unwrap().rows_as, RowsAs::Grid);
    }
    // a list is no key
    let mut app = over("Film", &FILM, &ALIEN, "genres").await;
    keys(&mut app, "fh");
    let why = refused(&app);
    assert!(why.contains("'genres' cannot be grouped by"), "{why}");
    // and groups are no table's rows to be asked it of again
    let mut app = over("Film", &FILM, &ALIEN, "id").await;
    let scan = DrillDbClient::parse_scan("SCAN COUNT(*) FROM Film GROUP BY id").expect("the statement binds");
    first(&mut app).open_scan(&scan);
    first(&mut app).show_folded(vec![vec!["7".to_owned(), "3".to_owned()]], Some(1), 3, true);
    keys(&mut app, "fh");
    assert!(refused(&app).contains("no table's rows"));
}

/// A selection over several columns counts their values together, in the columns' order whichever end the cursor is on, and
/// one of whole rows counts the cursor's column alone
#[tokio::test]
async fn several_columns_are_counted_by_together() {
    // the first column selected whole, and then the next two
    for (on, pressed, query) in [
        ("title", "CC", "SCAN COUNT(*) FROM Film GROUP BY title, year"),
        ("title", "CCC", "SCAN COUNT(*) FROM Film GROUP BY title, year, adult"),
        // a block of cells, made from its right end
        ("year", "vh", "SCAN COUNT(*) FROM Film GROUP BY title, year"),
        ("title", "C", "SCAN COUNT(*) FROM Film GROUP BY title"),
        ("title", "x", "SCAN COUNT(*) FROM Film GROUP BY title"),
    ] {
        let mut app = over("Film", &FILM, &ALIEN, on).await;
        keys(&mut app, pressed);
        keys(&mut app, "fh");
        ran(&app, query, "Film");
        // its histogram is up as its first total comes, as one of a single field's is
        let cells = query.split(',').count() + 1;
        app.tabs.tabs[1].show_folded(vec![vec!["3".to_owned(); cells]], Some(1), 3, true);
        assert_eq!(app.tabs.tabs[1].grid.as_ref().unwrap().rows_as, RowsAs::Histogram, "{pressed}");
    }
    // a list among them is no key, said by its name
    let mut app = over("Film", &FILM, &ALIEN, "tagline").await;
    keys(&mut app, "CCfh");
    let why = refused(&app);
    assert!(why.contains("'genres' cannot be grouped by"), "{why}");
    // and more than a page groups by are too many
    let mut app = over("Film", &FILM, &ALIEN, "id").await;
    keys(&mut app, "CCCCCCCfh");
    let why = refused(&app);
    assert!(why.contains("GROUP BY takes at most 6 fields"), "{why}");
}

/// A partition key's value reads its partition
#[tokio::test]
async fn a_partition_key_is_selected() {
    let mut app = over("Film", &FILM, &ALIEN, "id").await;
    keys(&mut app, "fp");
    ran(&app, "SELECT * FROM Film WHERE id = 348", "Film");
    let mut app = over("Credit", &["person", "year"], &["\"O'Bannon\"", "1979"], "person").await;
    keys(&mut app, "fp");
    ran(&app, "SELECT * FROM Credit WHERE person = 'O''Bannon'", "Credit");
}

/// A key of several fields is named whole from any of them, by the row's own values, for its partition and its next rows
///
/// SHQL could name no such key until [Resolved #41](../../docs/src/appendix/resolved/shql-composite-partition-key.md).
#[tokio::test]
async fn a_key_of_several_fields_is_named_whole() {
    let query = "SELECT * FROM Reading WHERE site = 'north' AND sensor = 7 AND day = 20";
    for on in ["site", "sensor", "day"] {
        let mut app = over("Reading", &["day", "level", "site", "sensor"], &["20", "3", "\"north\"", "7"], on).await;
        keys(&mut app, "fp");
        ran(&app, query, "Reading");
    }
    // and beside a sort key, whose next rows are its partition's
    let mut app = over("Shelf", &["warehouse", "aisle", "item"], &["\"O'Hare\"", "4", "\"bolts\""], "item").await;
    keys(&mut app, "fn");
    ran(&app, "SELECT * FROM Shelf WHERE warehouse = 'O''Hare' AND aisle = 4 AND item > 'bolts'", "Shelf");
}

/// The rows after a sorted row are its partition's past its sort key, as many as the statement it came from was held to
#[tokio::test]
async fn the_next_rows_are_past_the_sort_key_with_the_same_limit() {
    let past = "SELECT * FROM Credit WHERE person = 'Ridley' AND year > 1979";
    let rows = || vec![vec!["\"Ridley\"".to_owned(), "1979".to_owned()]];
    for (from, limit) in [
        ("SELECT * FROM Credit WHERE person = 'Ridley' LIMIT 2", " LIMIT 2"),
        ("SELECT * FROM Credit WHERE person = 'Ridley'", ""),
        ("SCAN Credit LIMIT 7", " LIMIT 7"),
        ("SCAN Credit", ""),
    ] {
        let mut app = ui().await;
        first(&mut app).query = from.to_owned();
        app.perform(Action::RunQuery);
        // its answer comes once something else has been typed in the box
        let tab = first(&mut app);
        assert!(tab.error.is_none(), "{from}: {:?}", tab.error);
        tab.query = "SELECT * FROM Credit WHERE person = 'x' LIMIT 99".to_owned();
        match from.starts_with("SCAN") {
            true => tab.show_scan_page(Ok(rows()), true),
            false => tab.show_rows("Credit", &["person", "year"], rows()),
        }
        app.tabs.act(Action::MoveRight);
        keys(&mut app, "fn");
        ran(&app, &format!("{past}{limit}"), "Credit");
    }
}

/// A row of a declared order is read on from, whether it was shown whole or as an ordered scan's entry
#[tokio::test]
async fn a_declared_orders_row_is_read_on_from() {
    let row = ["\"north\"", "7", "20", "3"];
    let query = "SCAN Reading UNDER site = 'north', sensor = 7 FROM day = 20";
    for on in ["site", "sensor", "day"] {
        let mut app = over("Reading", &["site", "sensor", "day", "level"], &row, on).await;
        keys(&mut app, "fo");
        ran(&app, query, "Reading");
    }
    // an ordered scan's entries hold the same fields, under the headers its statement binds to
    let entries = DrillDbClient::parse_ordered(query).expect("the statement binds");
    let mut app = over("Reading", &entries.headers, &row, "day").await;
    keys(&mut app, "fo");
    ran(&app, query, "Reading");
}

/// The overlay offers a cell the queries its field's roles let it be asked and no other, and one asked anyway says why not
#[tokio::test]
async fn an_action_that_does_not_fit_is_not_offered() {
    let (credit, reading) = (["person", "year"], ["site", "sensor", "day", "level"]);
    let cells: [(&str, &[&str], &[&str], &str, &str); 10] = [
        ("Film", &FILM, &ALIEN, "id", "chp"),
        ("Film", &FILM, &ALIEN, "genres", "fc"),
        ("Film", &FILM, &ALIEN, "title", "fch"),
        ("Film", &FILM, &ALIEN, "runtime", "h"),
        ("Credit", &credit, &["\"a\"", "1"], "person", "chp"),
        ("Credit", &credit, &["\"a\"", "1"], "year", "hn"),
        ("Showing", &["cinema", "day", "screen"], &["\"a\"", "1", "2"], "day", "h"),
        ("Reading", &reading, &["\"a\"", "1", "2", "3"], "site", "chpo"),
        ("Reading", &reading, &["\"a\"", "1", "2", "3"], "day", "chpo"),
        ("Reading", &reading, &["\"a\"", "1", "2", "3"], "level", "h"),
    ];
    for (table, headers, row, on, fits) in cells {
        let mut app = over(table, headers, row, on).await;
        assert_eq!(offered(&mut app, "f"), fits, "{table}.{on}");
        // nothing is said of any until one that does not fit is asked for
        assert!(first(&mut app).grid.as_ref().unwrap().note.is_none());
        for (key, _) in OFFERS.iter().filter(|(key, _)| !fits.contains(key)) {
            keys(&mut app, &format!("f{key}"));
            assert!(!refused(&app).is_empty(), "{table}.{on} {key}");
        }
    }
    // why is said by the field and its roles, under the rows
    let mut app = over("Film", &FILM, &ALIEN, "title").await;
    keys(&mut app, "fp");
    assert_eq!(refused(&app), "'title' has role filter and update: only a partition field's value names a partition");
    assert!(drawn(&mut app, 120, 24).iter().any(|line| line.contains("only a partition field's value names a partition")));
    // and is of that key alone
    keys(&mut app, "l");
    assert!(first(&mut app).grid.as_ref().unwrap().note.is_none());
}

/// The plain preset has the same queries behind a prefix of its own
#[tokio::test]
async fn the_plain_preset_asks_the_same() {
    let config = KeysConfig { preset: Some(Preset::Plain), ..KeysConfig::default() };
    let mut plain = App::with_keymap(client().await, Keymap::new(&config).expect("the preset is refused"));
    plain.query_focused = false;
    first(&mut plain).show_rows("Film", &FILM, vec![ALIEN.iter().map(ToString::to_string).collect()]);
    (0..2).for_each(|_| assert!(plain.tabs.act(Action::MoveRight)));
    assert_eq!(offered(&mut plain, " f"), "fch");
    keys(&mut plain, " ff");
    ran(&plain, "SCAN Film WHERE year = -1979", "Film");
    // and its count, from rows of its own
    let mut plain = App::with_keymap(client().await, Keymap::new(&config).expect("the preset is refused"));
    plain.query_focused = false;
    first(&mut plain).show_rows("Film", &FILM, vec![ALIEN.iter().map(ToString::to_string).collect()]);
    (0..2).for_each(|_| assert!(plain.tabs.act(Action::MoveRight)));
    keys(&mut plain, " fc");
    ran(&plain, "SCAN COUNT(*) FROM Film WHERE year = -1979", "Film");
}

/// A list is named as any value is, since a read's `WHERE` takes one (F186)
#[tokio::test]
async fn a_list_is_scanned_for() {
    for (pressed, query) in [
        ("ff", "SCAN Film WHERE genres = ['Horror']"),
        ("fc", "SCAN COUNT(*) FROM Film WHERE genres = ['Horror']"),
    ] {
        let mut app = over("Film", &FILM, &ALIEN, "genres").await;
        keys(&mut app, pressed);
        ran(&app, query, "Film");
    }
}

/// What SHQL has no words for, and what the answer does not show, is refused by name and opens nothing
#[tokio::test]
async fn what_shql_cannot_name_is_refused_by_name() {
    let cells: [(&str, &[&str], &[&str], &str, &str, &str); 7] = [
        // a key of several fields that the answer shows in part
        ("Reading", &["site", "day"], &["\"a\"", "2"], "site", "fp", "does not show 'sensor'"),
        ("Shelf", &["aisle", "item"], &["1", "\"a\""], "item", "fn", "does not show 'warehouse'"),
        ("Showing", &["cinema", "day", "screen"], &["\"a\"", "1", "2"], "day", "fn", "a sort key of several fields: day, screen"),
        // a projection of a sorted row without its partition, and of a declared order without all of it
        ("Credit", &["year"], &["1979"], "year", "fn", "does not show 'person'"),
        ("Reading", &["site", "day"], &["\"a\"", "2"], "day", "fo", "does not show 'sensor'"),
        // a value that is none of its field's type is never written as one
        ("Film", &["id"], &["Odd { a: 1 }"], "id", "fp", "'id' holds a value that cannot be written"),
        ("Film", &["id"], &["\"348\""], "id", "fp", "'id' holds a value that cannot be written"),
    ];
    for (table, headers, row, on, pressed, why) in cells {
        let mut app = over(table, headers, row, on).await;
        keys(&mut app, pressed);
        let said = refused(&app);
        assert!(said.contains(why), "{table}.{on}: {said}");
    }
    // a total is of no table, and rows that found nothing have no cell
    let mut app = ui().await;
    let mut total = Grid::of_aggregate(&["COUNT(*)".to_owned()]);
    total.push(vec![vec!["3".to_owned()]]);
    first(&mut app).grid = Some(total);
    assert_eq!(offered(&mut app, "f"), "");
    keys(&mut app, "ff");
    assert!(refused(&app).contains("no table's rows"));
    first(&mut app).show_rows("Film", &FILM, Vec::new());
    keys(&mut app, "ff");
    assert!(refused(&app).contains("there is no cell"));
}

/// The tab a query was asked from keeps its rows, its cursor, its staged edits, its statement and its scan
#[tokio::test]
async fn the_rows_it_came_from_are_left_as_they_were() {
    let mut app = ui().await;
    first(&mut app).query = "SCAN Film".to_owned();
    app.perform(Action::RunQuery);
    first(&mut app).show_scan_page(Ok(vec![ALIEN.iter().map(ToString::to_string).collect()]), false);
    keys(&mut app, "l");
    // an edit is staged over the very cell that is asked about, whose value is still the one shown
    keys(&mut app, "i");
    keys(&mut app, "s");
    press(&mut app, KeyCode::Enter);
    assert_eq!(first(&mut app).grid.as_ref().map(|grid| grid.edits.count()), Some((1, 0)));
    keys(&mut app, "ff");
    ran(&app, "SCAN Film WHERE title = 'It''s \"Alien\"'", "Film");
    let tab = first(&mut app);
    assert_eq!(tab.query, "SCAN Film");
    assert!(tab.scan.running() && tab.error.is_none());
    let grid = tab.grid.as_ref().expect("the rows are still shown");
    assert_eq!((grid.rows.len(), grid.cursor(), grid.edits.count()), (1, (1, 1), (1, 0)));
}
