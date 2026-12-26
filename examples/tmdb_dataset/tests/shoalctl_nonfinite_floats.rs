//! Rows holding an infinity or a `NaN`, copied, edited, deleted, exported and imported in shoalctl over a node
//! ([F184](../../../docs/src/features/shql-nonfinite-floats.md)), and held to a `NaN` one holds
//! ([F185](../../../docs/src/features/conditions-on-a-nan.md))
//!
//! What a literal, a cell and a file's value are read as is tested with no engine in `shoal-proto`'s and shoalctl's own
//! tests. This is the same rows as a node archives, compares and prints them.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::{Cluster, Conf, DefaultStorageSettings, Networking, Resources, Storage};
use shoal::server::{AdminKind, AdminRequest};
use shoal::shared::protocol::admin::AdminOutcome;
use shoal::shared::protocol::{HELD_WIRE_VERSION, NAN_HELD_WIRE_VERSION};
use shoal::shared::queries::parser::ParsedWrite;
use shoal::storage::fs::conf::{FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf};
use shoal::traits::QuerySupport;
use shoal::{FileSystem, PersistentUnsortedTable, ShoalPool, ShoalUnsortedTable};
use shoalctl::app::App;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// How long the node's start and each answer is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// The peer and control ports of the cluster of one, under 32768
const CLUSTER_PORTS: (u16, u16) = (24_825, 24_826);

/// Every field of a gauge, in the order it holds them
const FIELDS: [&str; 5] = ["id", "low", "high", "last", "readings"];

/// A gauge and what it read, with a float of each size and in each place a row holds one
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "GaugeDb")]
pub struct Gauge {
    /// The gauge
    #[shoal(partition)]
    pub id: u64,
    /// The least it read, which an edit and a delete are held to
    #[shoal(filter)]
    pub low: f64,
    /// The most it read
    #[shoal(update)]
    pub high: f32,
    /// What it read last, if anything
    #[shoal(update)]
    pub last: Option<f64>,
    /// Every reading
    pub readings: Vec<f64>,
}

/// The schema these tests run a node of
#[shoal::db]
pub struct GaugeDb {
    /// The only table in this schema
    pub gauge: PersistentUnsortedTable<Gauge, FileSystem>,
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
    app: App<GaugeDbClient>,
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
        let shoal = Arc::new(Shoal::<GaugeDbClient>::new(addr).await.expect("failed to connect"));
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

    /// Read a gauge by its key, and hand back its fields as the grid holds them, or none where there is no such row
    ///
    /// # Arguments
    ///
    /// * `id` - The gauge
    async fn read(&mut self, id: u64) -> Vec<String> {
        self.submit(&format!("SELECT * FROM Gauge WHERE id = {id}"));
        let shown = self.until("").await;
        self.app.query_focused = false;
        // a node answers the read of a row there is none of as a get that did not succeed
        if shown.contains("QueryDidNotSucceed") {
            return Vec::new();
        }
        assert!(!shown.contains("Error"), "{shown}");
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

    /// Export what the grid holds, and hand back the file
    ///
    /// # Arguments
    ///
    /// * `target` - Where to
    async fn export(&mut self, target: &Path) -> String {
        self.press(KeyCode::Char('E'));
        // in place of the path that is offered
        (0..200).for_each(|_| self.press(KeyCode::Backspace));
        self.keys(target.to_str().expect("a path of text"));
        self.press(KeyCode::Enter);
        self.until("1 row exported").await;
        std::fs::read_to_string(target).expect("the file")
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
    let mut pool = ShoalPool::<GaugeDb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(test(&addr, dir.path()));
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// A row holding an infinity is written, copied from the grid, and deleted held to it: once another client has changed the
/// infinity the delete is refused (F184)
#[test]
fn a_row_holding_an_infinity_is_copied_and_its_delete_held_to_it() {
    over_a_node(async |addr, _| {
        let mut screen = Screen::over(addr).await;
        let insert = "INSERT INTO Gauge (id, low, high, last, readings) VALUES (1, -inf, inf, Infinity, [inf, 1.5, -inf])";
        screen.write(insert, "inserted one row into Gauge").await;
        let held = ["-inf", "inf", "Some(inf)", "[inf, 1.5, -inf]"];
        assert_eq!(screen.read(1).await[1..], held);
        // a read finds it by its infinity
        screen.submit("SCAN Gauge WHERE low = -inf");
        assert!(screen.until("1.5").await.contains("-inf"));
        // its copy is given another key, and holds what it held
        screen.read(1).await;
        screen.press(KeyCode::Char('O'));
        screen.press(KeyCode::Backspace);
        screen.keys("2");
        screen.press(KeyCode::Enter);
        let copy = "INSERT INTO Gauge (id, low, high, last, readings) VALUES (2, -inf, inf, inf, [inf, 1.5, -inf]) IF NOT EXISTS";
        assert_eq!(screen.previewed(), [copy]);
        screen.send("inserted one row into Gauge").await;
        assert_eq!(screen.read(2).await[1..], held);
        // the delete of it is held to every field, and refused once another client has changed one that was infinite
        let mut other = Screen::over(addr).await;
        other.write("UPDATE Gauge SET high = 9.5 WHERE id = 2 IF high = inf", "updated one row of Gauge").await;
        screen.press(KeyCode::Char('d'));
        let delete = |id| format!("DELETE FROM Gauge WHERE id = {id} IF low = -inf AND high = inf AND last = inf AND readings = [inf, 1.5, -inf]");
        assert_eq!(screen.previewed(), [delete(2)]);
        screen.send("RowMismatch").await;
        assert_eq!(screen.read(2).await[2], "9.5");
        // while the row it was copied from, which nobody changed, goes
        screen.read(1).await;
        screen.press(KeyCode::Char('d'));
        assert_eq!(screen.previewed(), [delete(1)]);
        screen.send("deleted 1 row").await;
        assert!(screen.read(1).await.is_empty());
    });
}

/// A row holding a `NaN` is edited and deleted held to it, in the field that is edited, a filter field and a list (F185)
#[test]
fn a_row_holding_a_nan_is_edited_and_deleted_held_to_it() {
    over_a_node(async |addr, _| {
        let mut screen = Screen::over(addr).await;
        screen.write("INSERT INTO Gauge (id, low, high, last, readings) VALUES (1, NaN, nan, inf, [NaN])", "inserted one row into Gauge").await;
        assert_eq!(screen.read(1).await[1..], ["NaN", "NaN", "Some(inf)", "[NaN]"]);
        // the third column, from the first
        (0..5).for_each(|_| screen.press(KeyCode::Left));
        (0..2).for_each(|_| screen.press(KeyCode::Right));
        screen.press(KeyCode::Char('i'));
        assert!(screen.app.tabs.tabs[0].editing(), "{}", screen.drawn());
        (0..3).for_each(|_| screen.press(KeyCode::Backspace));
        screen.keys("-inf");
        screen.press(KeyCode::Enter);
        screen.press(KeyCode::Char('w'));
        assert_eq!(screen.previewed(), ["UPDATE Gauge SET high = -inf WHERE id = 1 IF low = NaN AND high = NaN"]);
        let shown = screen.drawn();
        assert!(!shown.contains("could not be read"), "{shown}");
        screen.send("updated 1 row").await;
        assert_eq!(screen.read(1).await[2], "-inf");
        // the delete is held to every field, those that are a NaN still among them
        screen.press(KeyCode::Char('d'));
        assert_eq!(screen.previewed(), ["DELETE FROM Gauge WHERE id = 1 IF low = NaN AND high = -inf AND last = inf AND readings = [NaN]"]);
        let shown = screen.drawn();
        assert!(shown.contains("refused if any field of its row has changed since it was shown"), "{shown}");
        screen.send("deleted 1 row").await;
        assert!(screen.read(1).await.is_empty());
    });
}

/// A row whose `NaN` another client changed since it was shown is neither deleted nor written over, and is deleted once it
/// has been read again (F185)
#[test]
fn a_row_whose_nan_was_changed_since_is_not_deleted() {
    over_a_node(async |addr, _| {
        let mut screen = Screen::over(addr).await;
        screen.write("INSERT INTO Gauge (id, low, high, last, readings) VALUES (1, 0.5, NaN, null, [])", "inserted one row into Gauge").await;
        assert_eq!(screen.read(1).await[1..], ["0.5", "NaN", "None", "[]"]);
        // the field that was a NaN is given a number, held to the NaN as it was
        let mut other = Screen::over(addr).await;
        other.write("UPDATE Gauge SET high = 9.5 WHERE id = 1 IF high = NaN", "updated one row of Gauge").await;
        screen.press(KeyCode::Char('d'));
        assert_eq!(screen.previewed(), ["DELETE FROM Gauge WHERE id = 1 IF low = 0.5 AND high = NaN AND last = null AND readings = []"]);
        screen.send("RowMismatch").await;
        // the row stays as the other client left it
        assert_eq!(screen.read(1).await[2], "9.5");
        screen.press(KeyCode::Char('d'));
        screen.send("deleted 1 row").await;
        assert!(screen.read(1).await.is_empty());
    });
}

/// Ask a cluster node for an admin change until it is applied
///
/// # Arguments
///
/// * `pool` - The node
/// * `kind` - The change
fn admin(pool: &ShoalPool<GaugeDb>, kind: AdminKind) {
    let op = shoal::uuid::Uuid::new_v4();
    let deadline = Instant::now() + PATIENCE;
    loop {
        let version = pool.topology().expect("a topology").version;
        let request = AdminRequest { op, expected_version: version, kind: kind.clone() };
        match pool.admin(request).expect("an admin answer").outcome {
            Ok(AdminOutcome::Applied { .. } | AdminOutcome::Repeated { .. }) => return,
            other => {
                assert!(Instant::now() < deadline, "{kind:?} was never applied: {other:?}");
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

/// Activate a wire version on a cluster of one, and wait until its map says so
///
/// # Arguments
///
/// * `pool` - The node
/// * `wire` - The version
fn activate(pool: &ShoalPool<GaugeDb>, wire: u8) {
    admin(pool, AdminKind::Activate { wire });
    let deadline = Instant::now() + PATIENCE;
    while pool.map().expect("a map").activated_wire < wire {
        assert!(Instant::now() < deadline, "wire {wire} was never activated");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A cluster below wire 35 refuses a write held to a `NaN` by that number and proposes nothing, while one held to any other
/// value lands, and takes it once the wire is activated (F185)
#[test]
fn a_write_held_to_a_nan_is_refused_below_wire_35() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let cluster = Cluster::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(CLUSTER_PORTS.0)
        .control_port(CLUSTER_PORTS.1);
    let mut pool = ShoalPool::<GaugeDb>::start(conf(&dir).cluster(cluster)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    // the wire a condition on any field needs, and no later one
    activate(&pool, HELD_WIRE_VERSION);
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Shoal::<GaugeDbClient>::new(&addr).await.expect("failed to connect");
        let bind = |statement: &str| {
            GaugeDbClient::bind_write(&ParsedWrite::new(statement).expect("a write")).expect("the write binds")
        };
        // a cluster's node admits no write until its map places its tablets
        let deadline = Instant::now() + PATIENCE;
        while let Err(error) = shoal.send_one(bind("INSERT INTO Gauge (id, low, high, last, readings) VALUES (1, NaN, 2.0, null, [])")).await {
            assert!(Instant::now() < deadline, "the row was never taken: {error:?}");
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        // refused by name, in the UI's delete and in a statement, and nothing is changed
        let mut screen = Screen::over(&addr).await;
        screen.read(1).await;
        screen.press(KeyCode::Char('d'));
        assert_eq!(screen.previewed(), ["DELETE FROM Gauge WHERE id = 1 IF low = NaN AND high = 2.0 AND last = null AND readings = []"]);
        screen.send("a write held to a NaN needs wire version 35 activated, and this cluster has activated 28").await;
        let held = "UPDATE Gauge SET high = 3.0 WHERE id = 1 IF low = NaN";
        let refused = shoal.send_one(bind(held)).await.err().map(|error| format!("{error:?}")).unwrap_or_default();
        assert!(refused.contains("needs wire version 35 activated"), "{refused}");
        assert_eq!(screen.read(1).await[2], "2.0");
        // one held to a field that is no filter, and no NaN, needs no more than it did
        shoal.send_one(bind("UPDATE Gauge SET high = 2.5 WHERE id = 1 IF high = 2.0")).await.expect("it lands at wire 28");
        // past the wire it lands, and a stale one is refused by the row
        tokio::task::block_in_place(|| activate(&pool, NAN_HELD_WIRE_VERSION));
        shoal.send_one(bind(held)).await.expect("it lands at wire 35");
        assert_eq!(screen.read(1).await[2], "3.0");
        let stale = shoal.send_one(bind("DELETE FROM Gauge WHERE id = 1 IF high = NaN")).await;
        assert!(format!("{:?}", stale.err()).contains("RowMismatch"));
        assert_eq!(screen.read(1).await[2], "3.0");
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// A row holding each float JSON has no number for is exported in every format and imported back as it was (F184)
#[test]
fn an_export_of_a_nonfinite_float_is_imported_back() {
    over_a_node(async |addr, dir| {
        let mut screen = Screen::over(addr).await;
        screen.write("INSERT INTO Gauge (id, low, high, last, readings) VALUES (1, -inf, NaN, inf, [NaN, 1.5, inf])", "inserted one row into Gauge").await;
        let held = screen.read(1).await;
        assert_eq!(held[1..], ["-inf", "NaN", "Some(inf)", "[NaN, 1.5, inf]"]);
        let line = r#"{"id":1,"low":"-inf","high":"NaN","last":"inf","readings":["NaN",1.5,"inf"]}"#;
        let csv = "id,low,high,last,readings\n1,-inf,NaN,inf,\"[\"\"NaN\"\",1.5,\"\"inf\"\"]\"\n";
        for (name, file) in [("a.ndjson", format!("{line}\n")), ("a.json", format!("[\n{line}\n]\n")), ("a.csv", csv.to_owned())] {
            let path = dir.join(name);
            assert_eq!(screen.read(1).await, held, "{name}");
            assert_eq!(screen.export(&path).await, file);
            // the row goes, so that what is read next is what was imported
            screen.write("DELETE FROM Gauge WHERE id = 1", "deleted one row of Gauge").await;
            assert!(screen.read(1).await.is_empty());
            screen.write(&format!("IMPORT {} INTO Gauge", path.display()), "imported 1 row into Gauge").await;
        }
        assert_eq!(screen.read(1).await, held);
    });
}
