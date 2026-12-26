//! Rows holding a struct, a variant with data and a map keyed by numbers, one of them in the key, edited, copied, deleted
//! and opened in shoalctl over a node ([F186](../../../docs/src/features/typed-grid-values.md))
//!
//! What each type is shown as and read back from is tested with no engine in `shoal-proto`'s own tests. This is the same
//! rows as a node archives, finds and compares them.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::{Conf, DefaultStorageSettings, Networking, Resources, Storage};
use shoal::shared::traits::{RkyvSupport, SortKey};
use shoal::storage::fs::conf::{FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf};
use shoal::{FileSystem, PersistentSortedTable, ShoalPool, ShoalSortedTable};
use shoalctl::app::App;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

/// How long the node's start and each answer is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// Every field of a seat, in the order it holds them
const FIELDS: [&str; 5] = ["house", "spot", "holder", "state", "prices"];

/// Where a seat is in its house, which orders the house's seats
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, DeepSizeOf, Archive, Serialize, Deserialize, serde::Serialize, serde::Deserialize,
)]
#[rkyv(derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
pub struct Spot {
    /// The row it is in
    pub row: u32,
    /// Its number in the row
    pub number: u32,
}

impl RkyvSupport for Spot {}

impl SortKey for Spot {
    /// Both of its numbers are inline
    fn heap_bytes(&self) -> usize {
        0
    }
}

/// Who holds a seat
#[derive(Debug, Clone, PartialEq, DeepSizeOf, Archive, Serialize, Deserialize, serde::Serialize, serde::Deserialize)]
#[rkyv(compare(PartialEq), derive(Debug))]
pub struct Holder {
    /// Their name
    pub name: String,
    /// What they paid, if they did
    pub paid: Option<u32>,
}

/// What has become of a seat
#[derive(Debug, Clone, PartialEq, DeepSizeOf, Archive, Serialize, Deserialize, serde::Serialize, serde::Deserialize)]
#[rkyv(derive(Debug))]
pub enum State {
    /// Nobody has it
    Free,
    /// It is held for so many minutes
    Held(u32),
}

/// A seat, keyed by a list of bytes and a struct
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "HouseDb")]
pub struct Seat {
    /// The house's code
    #[shoal(partition)]
    pub house: Vec<u8>,
    /// Where it is in the house
    #[shoal(sort)]
    pub spot: Spot,
    /// Who holds it, which an edit is held to
    #[shoal(filter, update)]
    pub holder: Holder,
    /// What has become of it
    #[shoal(update)]
    pub state: State,
    /// What it costs, by the hour the show is at
    pub prices: BTreeMap<u64, String>,
}

/// The schema these tests run a node of
#[shoal::db]
pub struct HouseDb {
    /// The only table in this schema
    pub seat: PersistentSortedTable<Seat, FileSystem>,
}

/// The key of the seat the tests write, as a statement names it
const KEY: &str = "house = [1, 2] AND spot = {'number': 7, 'row': 3}";

/// The config of a standalone node of one shard on whatever port is free
///
/// # Arguments
///
/// * `dir` - Where it keeps its files
fn conf(dir: &TempDir) -> Conf {
    // both of the table storage's paths under the test's own directory
    let filesystem = FileSystemTableConf::default()
        .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir.path()))
        .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir.path()));
    let resources = Resources::default().cores(1).memory("100MiB").expect("a memory limit");
    Conf::default()
        .resources(resources)
        .networking(Networking::default().port(0))
        .storage(Storage::default().default_settings(DefaultStorageSettings::default().filesystem(filesystem)))
}

/// A UI typed into and drawn in memory
struct Screen {
    /// The UI
    app: App<HouseDbClient>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
}

impl Screen {
    /// A UI of its own over a node
    ///
    /// # Arguments
    ///
    /// * `addr` - Where the node is
    async fn over(addr: &str) -> Self {
        let shoal = Arc::new(Shoal::<HouseDbClient>::new(addr).await.expect("failed to connect"));
        let terminal = Terminal::new(TestBackend::new(200, 40)).expect("a terminal in memory");
        Screen { app: App::new(shoal), terminal }
    }

    /// Press a key
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    fn press(&mut self, code: KeyCode) {
        self.app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
    }

    /// Draw the UI, and hand back its screen, a line a row
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }

    /// Run the UI until its screen says something, and hand the screen back
    ///
    /// # Arguments
    ///
    /// * `says` - What it has to say
    async fn until(&mut self, says: &str) -> String {
        let waited = tokio::time::timeout(PATIENCE, async {
            loop {
                let shown = self.drawn();
                if self.app.tabs.tabs[0].elapsed().is_none() && shown.contains(says) {
                    return shown;
                }
                // a step is given up now and then, since what is waited for may be drawn already
                let _ = tokio::time::timeout(Duration::from_millis(100), self.app.step(&mut self.terminal)).await;
            }
        })
        .await;
        waited.unwrap_or_else(|_| panic!("the screen never said '{says}':\n{}", self.drawn()))
    }

    /// Type a statement in the query box and send it
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    fn submit(&mut self, statement: &str) {
        self.app.query_focused = true;
        self.app.tabs.clear_query();
        statement.chars().for_each(|c| self.press(KeyCode::Char(c)));
        self.app.tabs.tabs[0].completion.close();
        self.press(KeyCode::Enter);
    }

    /// Type some text, a key a character
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    fn keys(&mut self, text: &str) {
        text.chars().for_each(|c| self.press(KeyCode::Char(c)));
    }

    /// Run a write typed in the query box, and wait for the screen to say it landed
    ///
    /// # Arguments
    ///
    /// * `statement` - The write
    /// * `says` - What the screen has to say
    async fn write(&mut self, statement: &str, says: &str) {
        self.submit(statement);
        self.until("preview: Enter submits").await;
        self.press(KeyCode::Enter);
        self.until(says).await;
    }

    /// Read the seat the tests write, and hand back its fields as the grid holds them, or none where there is no such row
    ///
    /// # Arguments
    ///
    /// * `key` - The seat's key, as a `WHERE` names it
    async fn read(&mut self, key: &str) -> Vec<String> {
        self.submit(&format!("SELECT * FROM Seat WHERE {key}"));
        let shown = self.until("").await;
        self.app.query_focused = false;
        // a node answers the read of a row there is none of as a get that did not succeed
        if shown.contains("QueryDidNotSucceed") {
            return Vec::new();
        }
        assert!(!shown.contains("Error"), "{shown}");
        self.fields()
    }

    /// The fields of the first row the grid holds, as it holds them
    fn fields(&self) -> Vec<String> {
        let Some(grid) = self.app.tabs.tabs[0].grid.as_ref() else { return Vec::new() };
        FIELDS.iter().filter_map(|field| grid.shown(1, field).map(str::to_owned)).collect()
    }

    /// The writes that are previewed, as they are printed
    fn previewed(&self) -> Vec<String> {
        self.app.tabs.tabs[0].rows_preview.iter().flatten().map(ToString::to_string).collect()
    }

    /// Send what is previewed, and hand back the screen once it says what came of it
    ///
    /// # Arguments
    ///
    /// * `says` - What it has to say
    async fn send(&mut self, says: &str) -> String {
        assert!(self.app.tabs.tabs[0].rows_preview.is_some(), "{}", self.drawn());
        self.press(KeyCode::Enter);
        self.until(says).await
    }
}

/// Run a test over a standalone node of its own
///
/// # Arguments
///
/// * `test` - The test, given where the node is and a directory
fn over_a_node<F: AsyncFnOnce(&str, &Path)>(test: F) {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<HouseDb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(test(&addr, dir.path()));
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// Write the seat the tests are of
///
/// # Arguments
///
/// * `screen` - The UI to write it in
async fn seat(screen: &mut Screen) {
    let insert = "INSERT INTO Seat (house, spot, holder, state, prices) VALUES ([1, 2], {'row': 3, 'number': 7}, \
                  {'name': 'Ada', 'paid': 5}, {'Held': 10}, {'9': 'low', '20': 'high'})";
    screen.write(insert, "inserted one row into Seat").await;
}

/// The fields of that seat as the grid holds them
const SHOWN: [&str; 5] =
    ["[1, 2]", r#"{"number": 7, "row": 3}"#, r#"{"name": "Ada", "paid": 5}"#, r#"{"Held": 10}"#, r#"{"20": "high", "9": "low"}"#];

/// A row keyed by a list and a struct is read by them, edited held to a struct, read back after it, copied and opened by its
/// partition's key (F186)
#[test]
fn a_row_keyed_by_a_struct_is_edited_copied_and_opened() {
    over_a_node(async |addr, _| {
        let mut screen = Screen::over(addr).await;
        seat(&mut screen).await;
        assert_eq!(screen.read(KEY).await, SHOWN);
        // the fourth column, from the first, whose cell opens on its value as SHQL writes it
        (0..5).for_each(|_| screen.press(KeyCode::Left));
        (0..3).for_each(|_| screen.press(KeyCode::Right));
        screen.press(KeyCode::Char('i'));
        assert!(screen.app.tabs.tabs[0].editing(), "{}", screen.drawn());
        (0..4).for_each(|_| screen.press(KeyCode::Backspace));
        screen.keys(" 15}");
        screen.press(KeyCode::Enter);
        screen.press(KeyCode::Char('w'));
        let holder = "{'name': 'Ada', 'paid': 5}";
        let update = format!("UPDATE Seat SET state = {{'Held': 15}} WHERE {KEY} IF holder = {holder} AND state = {{'Held': 10}}");
        assert_eq!(screen.previewed(), [update]);
        // the row is read back by its key as it lands
        screen.send("updated 1 row").await;
        assert_eq!(screen.fields()[3], r#"{"Held": 15}"#);
        // a copy holds everything the row does, under a key of its own
        screen.press(KeyCode::Char('O'));
        (0..2).for_each(|_| screen.press(KeyCode::Backspace));
        screen.keys("4]");
        screen.press(KeyCode::Enter);
        let copy = format!(
            "INSERT INTO Seat (house, spot, holder, state, prices) VALUES ([1, 4], {{'number': 7, 'row': 3}}, {holder}, \
             {{'Held': 15}}, {{'20': 'high', '9': 'low'}}) IF NOT EXISTS"
        );
        assert_eq!(screen.previewed(), [copy]);
        screen.send("inserted one row into Seat").await;
        assert_eq!(screen.fields()[0], "[1, 4]");
        // and its partition is opened from its key's cell
        (0..5).for_each(|_| screen.press(KeyCode::Left));
        screen.keys("fp");
        assert_eq!(screen.app.tabs.tabs.last().expect("a tab").query, "SELECT * FROM Seat WHERE house = [1, 4]");
    });
}

/// A row whose struct another client changed since it was shown is refused `RowMismatch` when it is deleted, and is deleted
/// once it has been read again (F186)
#[test]
fn a_row_whose_struct_was_changed_since_is_not_deleted() {
    over_a_node(async |addr, _| {
        let mut screen = Screen::over(addr).await;
        seat(&mut screen).await;
        assert_eq!(screen.read(KEY).await, SHOWN);
        // the struct alone is changed, and by somebody else
        let mut other = Screen::over(addr).await;
        let update = format!("UPDATE Seat SET holder = {{'name': 'Ada', 'paid': null}} WHERE {KEY}");
        other.write(&update, "updated one row of Seat").await;
        screen.press(KeyCode::Char('d'));
        let delete = |paid| {
            format!(
                "DELETE FROM Seat WHERE {KEY} IF holder = {{'name': 'Ada', 'paid': {paid}}} AND state = {{'Held': 10}} AND \
                 prices = {{'20': 'high', '9': 'low'}}"
            )
        };
        assert_eq!(screen.previewed(), [delete("5")]);
        let shown = screen.drawn();
        assert!(shown.contains("refused if any field of its row has changed since it was shown"), "{shown}");
        screen.send("RowMismatch").await;
        // the row stays as the other client left it
        assert_eq!(screen.read(KEY).await[2], r#"{"name": "Ada", "paid": None}"#);
        screen.press(KeyCode::Char('d'));
        assert_eq!(screen.previewed(), [delete("null")]);
        screen.send("deleted 1 row").await;
        assert!(screen.read(KEY).await.is_empty());
    });
}
