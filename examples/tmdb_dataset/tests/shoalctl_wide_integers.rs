//! Rows keyed by an integer past 64 bits, read, edited, deleted and imported in shoalctl over a node
//! ([F183](../../../docs/src/features/shql-wide-integers.md))
//!
//! What a literal, a cell and a file's value are read as is tested with no engine in `shoal-proto`'s and shoalctl's own
//! tests. This is the same rows as a node archives and prints them.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::{Conf, DefaultStorageSettings, Networking, Resources, Storage};
use shoal::storage::fs::conf::{FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf};
use shoal::{FileSystem, PersistentSortedTable, ShoalPool, ShoalSortedTable};
use shoalctl::app::App;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

/// How long the node's start and each answer is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// The account the tests write to, one past the largest `u64`
const ACCOUNT: u128 = u64::MAX as u128 + 1;

/// The account beside it, which one float would hold with it
const BESIDE: u128 = ACCOUNT + 1;

/// The balance of an account as the tests put it, one below the least `i64`
const OWED: i128 = i64::MIN as i128 - 1;

/// An account, keyed by an integer of 128 bits in both of its keys
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "LedgerDb")]
pub struct Account {
    /// The account
    #[shoal(partition)]
    pub id: u128,
    /// The entry in it
    #[shoal(sort)]
    pub entry: i128,
    /// What was owed before it, which an edit is held to
    #[shoal(filter)]
    pub owed: i128,
    /// What is owed after it
    #[shoal(update)]
    pub owes: i128,
    /// Entries it settles
    pub settles: Vec<u128>,
}

/// The schema these tests run a node of
#[shoal::db]
pub struct LedgerDb {
    /// The only table in this schema
    pub account: PersistentSortedTable<Account, FileSystem>,
}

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
    app: App<LedgerDbClient>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
}

impl Screen {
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

    /// Run a read, and hand back each row's fields as the grid holds them
    ///
    /// # Arguments
    ///
    /// * `statement` - The read
    async fn rows(&mut self, statement: &str) -> Vec<Vec<String>> {
        self.submit(statement);
        let shown = self.until("").await;
        assert!(!shown.contains("Error"), "{shown}");
        self.app.query_focused = false;
        let Some(grid) = self.app.tabs.tabs[0].grid.as_ref() else { return Vec::new() };
        let fields = ["id", "entry", "owed", "owes", "settles"];
        (1..)
            .map_while(|row| fields.iter().map(|field| grid.shown(row, field).map(str::to_owned)).collect())
            .collect()
    }

    /// Read an account's rows by its key, and hand back each row's fields as the grid holds them
    ///
    /// # Arguments
    ///
    /// * `id` - The account
    async fn read(&mut self, id: u128) -> Vec<Vec<String>> {
        self.rows(&format!("SELECT * FROM Account WHERE id = {id}")).await
    }

    /// Send what is previewed, and wait for the screen to say what came of it
    ///
    /// # Arguments
    ///
    /// * `says` - What it has to say
    async fn send(&mut self, says: &str) {
        assert!(self.app.tabs.tabs[0].rows_preview.is_some(), "{}", self.drawn());
        self.press(KeyCode::Enter);
        self.until(says).await;
    }
}

/// A row of an account as the grid holds it
///
/// # Arguments
///
/// * `id` - The account
/// * `owes` - What is owed after its entry
fn row(id: u128, owes: i128) -> Vec<String> {
    [id.to_string(), i128::MIN.to_string(), OWED.to_string(), owes.to_string(), format!("[{}, 1]", u128::MAX)].to_vec()
}

/// A row keyed by integers past 64 bits is imported, read by its key, edited and deleted, and the one beside it, whose key
/// is the same float, is left alone (F183)
#[test]
fn a_row_keyed_past_64_bits_is_edited_and_deleted() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<LedgerDb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<LedgerDbClient>::new(&addr).await.expect("failed to connect"));
        let terminal = Terminal::new(TestBackend::new(200, 40)).expect("a terminal in memory");
        let mut screen = Screen { app: App::new(shoal), terminal };
        // one account of a line of JSON, and one of a CSV file
        let json = dir.path().join("accounts.ndjson");
        let line = format!(
            "{{\"id\":{ACCOUNT},\"entry\":{},\"owed\":{OWED},\"owes\":0,\"settles\":[{},1]}}\n",
            i128::MIN,
            u128::MAX
        );
        std::fs::write(&json, line).expect("a file");
        let csv = dir.path().join("accounts.csv");
        let lines = format!("id,entry,owed,owes,settles\n{BESIDE},{},{OWED},0,\"[{},1]\"\n", i128::MIN, u128::MAX);
        std::fs::write(&csv, lines).expect("a file");
        for path in [json, csv] {
            screen.submit(&format!("IMPORT {} INTO Account", path.display()));
            screen.until("preview: Enter submits").await;
            screen.press(KeyCode::Enter);
            screen.until("imported 1 row into Account").await;
        }
        // each is read by its key, every digit of it kept
        assert_eq!(screen.read(BESIDE).await, [row(BESIDE, 0)]);
        assert_eq!(screen.read(ACCOUNT).await, [row(ACCOUNT, 0)]);
        // the fourth column takes an integer past 64 bits, held to the filter field that is one
        (0..5).for_each(|_| screen.press(KeyCode::Left));
        (0..3).for_each(|_| screen.press(KeyCode::Right));
        screen.press(KeyCode::Char('i'));
        assert!(screen.app.tabs.tabs[0].editing(), "{}", screen.drawn());
        screen.press(KeyCode::Backspace);
        i128::MAX.to_string().chars().for_each(|c| screen.press(KeyCode::Char(c)));
        screen.press(KeyCode::Enter);
        let updates = screen.app.tabs.tabs[0].grid.as_ref().expect("rows").edits.updates();
        let update = format!(
            "UPDATE Account SET owes = {} WHERE id = {ACCOUNT} AND entry = {} IF owed = {OWED} AND owes = 0",
            i128::MAX,
            i128::MIN
        );
        assert_eq!(format!("{}", updates[0].1), update);
        screen.press(KeyCode::Char('w'));
        screen.send("updated 1 row").await;
        assert_eq!(screen.read(ACCOUNT).await, [row(ACCOUNT, i128::MAX)]);
        // the delete is held to every field shown, the list of them among them
        screen.press(KeyCode::Char('d'));
        screen.send("deleted 1 row").await;
        // and what is left of the table is the account beside it, as it was
        assert_eq!(screen.rows("SCAN Account").await, [row(BESIDE, 0)]);
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}
