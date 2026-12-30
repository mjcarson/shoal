//! Values edited in their cells in shoalctl, and rows inserted and deleted there, applied by a node and read back from it
//!
//! What a cell and a form take and what each sends is tested with no engine in shoalctl's own tests. This is the same
//! writes against a node, over a table keyed by a time: a cluster of one, whose writes mint a session token, and a
//! standalone node, whose writes mint none.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::conf::{Cluster, Conf, DefaultStorageSettings, Networking, Resources, Storage};
use shoal::server::{AdminKind, AdminRequest};
use shoal::shared::protocol::admin::AdminOutcome;
use shoal::shared::protocol::{CONDITIONAL_WIRE_VERSION, HELD_WIRE_VERSION};
use shoal::shared::queries::parser::ParsedWrite;
use shoal::storage::fs::conf::{
    FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
};
use shoal::traits::QuerySupport;
use shoal::{FileSystem, PersistentSortedTable, ShoalPool, ShoalSortedTable};
use shoalctl::app::App;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

/// How long the node's start and each answer is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// The peer and control ports of the cluster of one, under 32768
const CLUSTER_PORTS: (u16, u16) = (24_821, 24_822);

/// The same of the cluster that starts before the wire a condition on any field needs
const OLD_CLUSTER_PORTS: (u16, u16) = (24_823, 24_824);

/// A showing of a film, keyed by when it starts
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ShowDb")]
pub struct Showing {
    /// The cinema it is at
    #[shoal(partition)]
    pub cinema: u64,
    /// When it starts
    #[shoal(sort)]
    pub starts: shoal::time::UtcDateTime,
    /// The film showing, which an edit is held to
    #[shoal(filter)]
    pub film: String,
    /// How many seats are left
    #[shoal(update)]
    pub seats: u32,
    /// Anything else to know of it
    #[shoal(update)]
    pub note: String,
}

/// The schema these tests run a node of
#[shoal::db]
pub struct ShowDb {
    /// The only table in this schema
    pub showing: PersistentSortedTable<Showing, FileSystem>,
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

/// Ask a cluster node for an admin change until it is applied
///
/// # Arguments
///
/// * `pool` - The node
/// * `kind` - The change
fn admin(pool: &ShoalPool<ShowDb>, kind: AdminKind) {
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
fn activate(pool: &ShoalPool<ShowDb>, wire: u8) {
    admin(pool, AdminKind::Activate { wire });
    let deadline = Instant::now() + PATIENCE;
    while pool.map().expect("a map").activated_wire < wire {
        assert!(Instant::now() < deadline, "wire {wire} was never activated");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Write a statement as another client would, until the node takes it
///
/// A cluster's node admits no write until its map places its tablets.
///
/// # Arguments
///
/// * `shoal` - The other client
/// * `statement` - The write
async fn write(shoal: &Shoal<ShowDbClient>, statement: &str) {
    let parsed = ParsedWrite::new(statement).expect("a write");
    let deadline = Instant::now() + PATIENCE;
    loop {
        let bound = ShowDbClient::bind_write(&parsed).expect("the write binds");
        match shoal.send_one(bound).await {
            Ok(_) => return,
            Err(error) => {
                assert!(Instant::now() < deadline, "'{statement}' was never taken: {error:?}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// A UI typed into and drawn in memory
struct Screen {
    /// The UI
    app: App<ShowDbClient>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
}

impl Screen {
    /// Open a UI
    ///
    /// # Arguments
    ///
    /// * `shoal` - Its client
    fn new(shoal: Arc<Shoal<ShowDbClient>>) -> Self {
        let terminal = Terminal::new(TestBackend::new(170, 30)).expect("a terminal in memory");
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

    /// Run the UI until what it runs has answered, and hand back what it then shows
    async fn answered(&mut self) -> String {
        tokio::time::timeout(PATIENCE, async {
            loop {
                if self.app.tabs.tabs[0].elapsed().is_none() {
                    break;
                }
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        })
        .await
        .expect("the node never answered");
        self.drawn()
    }

    /// Draw the UI, and hand back its screen, a line a row
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }

    /// Read every showing of the one cinema, and put the keys on its rows
    async fn read(&mut self) -> String {
        self.app.query_focused = true;
        self.app.tabs.clear_query();
        for c in "SELECT * FROM Showing WHERE cinema = 1".chars() {
            self.press(KeyCode::Char(c));
        }
        self.app.tabs.tabs[0].completion.close();
        self.press(KeyCode::Enter);
        let shown = self.answered().await;
        self.app.query_focused = false;
        shown
    }

    /// Stage a value for the seats of the row under the cursor
    ///
    /// # Arguments
    ///
    /// * `seats` - What to type
    fn edit_seats(&mut self, seats: &str) {
        // the fourth column, whichever the cursor is on
        (0..5).for_each(|_| self.press(KeyCode::Left));
        (0..3).for_each(|_| self.press(KeyCode::Right));
        self.press(KeyCode::Char('i'));
        assert!(self.app.tabs.tabs[0].editing(), "{}", self.drawn());
        (0..10).for_each(|_| self.press(KeyCode::Backspace));
        seats.chars().for_each(|c| self.press(KeyCode::Char(c)));
        self.press(KeyCode::Enter);
    }

    /// Preview the delete of the row under the cursor and send it, and hand back what is shown once it is answered
    async fn delete(&mut self) -> String {
        self.press(KeyCode::Char('d'));
        assert!(self.app.tabs.tabs[0].rows_preview.is_some(), "{}", self.drawn());
        self.press(KeyCode::Enter);
        self.answered().await
    }

    /// Preview the staged edits and send them, and hand back what is shown once each is answered
    async fn commit(&mut self) -> String {
        self.press(KeyCode::Char('w'));
        assert!(self.app.tabs.tabs[0].rows_preview.is_some(), "{}", self.drawn());
        self.press(KeyCode::Enter);
        self.answered().await
    }
}

/// The two showings each test edits, a fraction of a second in one's key
const SHOWINGS: [&str; 2] = [
    "INSERT INTO Showing (cinema, starts, film, seats, note) VALUES (1, '2026-11-05T09:30:00Z', 'Heat', 40, '')",
    "INSERT INTO Showing (cinema, starts, film, seats, note) VALUES (1, '2026-11-05T21:00:00.25Z', 'Ronin', 50, '')",
];

/// An edited row of a cluster is read back as the node has it, another client's write to it and all
#[test]
fn an_edited_row_is_read_back() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let cluster = Cluster::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(CLUSTER_PORTS.0)
        .control_port(CLUSTER_PORTS.1);
    let mut pool = ShoalPool::<ShowDb>::start(conf(&dir).cluster(cluster)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    // a cluster of one, at the wire a condition on any field is read at
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    activate(&pool, HELD_WIRE_VERSION);
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<ShowDbClient>::new(&addr).await.expect("failed to connect"));
        for showing in SHOWINGS {
            write(&shoal, showing).await;
        }
        let mut screen = Screen::new(shoal.clone());
        let shown = screen.read().await;
        assert!(shown.contains("Heat") && shown.contains("Ronin"), "{shown}");
        // both rows are edited, one of them written to by another client since it was shown
        screen.edit_seats("39");
        screen.press(KeyCode::Down);
        screen.edit_seats("49");
        let other = "UPDATE Showing SET note = 'sold in pairs' WHERE cinema = 1 AND starts = '2026-11-05T21:00:00.25Z'";
        write(&shoal, other).await;
        let shown = screen.commit().await;
        assert!(shown.contains("updated 2 rows"), "{shown}");
        // what the other client wrote was never typed here, so the row was read back
        assert!(shown.contains("sold in pairs"), "{shown}");
        let grid = screen.app.tabs.tabs[0].grid.as_ref().expect("rows");
        assert_eq!((grid.shown(1, "seats"), grid.shown(2, "seats")), (Some("39"), Some("49")));
        assert!(grid.edits.is_empty());
        // and a read from the start finds the same, each looked for as a cell, since the node's port is on the screen too
        let shown = screen.read().await;
        assert!(shown.contains(" 39 ") && shown.contains(" 49 ") && !shown.contains(" 50 "), "{shown}");
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// An edit of a row whose filter field changed since it was shown is refused by name and stays staged, beside one
/// that lands, and changes nothing
#[test]
fn an_edit_of_a_changed_row_is_refused_and_kept() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<ShowDb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<ShowDbClient>::new(&addr).await.expect("failed to connect"));
        for showing in SHOWINGS {
            write(&shoal, showing).await;
        }
        let mut screen = Screen::new(shoal.clone());
        screen.read().await;
        screen.edit_seats("39");
        screen.press(KeyCode::Down);
        screen.edit_seats("49");
        // another film takes the first showing's place
        write(&shoal, &SHOWINGS[0].replace("'Heat', 40", "'Alien', 60")).await;
        let shown = screen.commit().await;
        assert!(shown.contains("updated 1 of 2 rows; row 1:") && shown.contains("RowMismatch"), "{shown}");
        // the one refused is kept, and the row it is of was not changed
        let grid = screen.app.tabs.tabs[0].grid.as_ref().expect("rows");
        assert_eq!((grid.edits.count(), grid.edits.updates().len()), ((1, 1), 1));
        assert_eq!(grid.shown(2, "seats"), Some("49"));
        // the edit is undone so that the query box runs again
        screen.press(KeyCode::Char('u'));
        let shown = screen.read().await;
        // as a cell, since the node's port is on the screen too
        assert!(shown.contains("Alien") && shown.contains(" 60 ") && !shown.contains(" 39 "), "{shown}");
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// Two operators edit one cell, and the second is refused by name rather than writing over the first unseen, then lands
/// once it is made on the value the first left (F190)
#[test]
fn the_second_edit_of_one_cell_is_refused() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<ShowDb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<ShowDbClient>::new(&addr).await.expect("failed to connect"));
        write(&shoal, SHOWINGS[0]).await;
        // both are shown the same 40 seats
        let mut first = Screen::new(shoal.clone());
        let mut second = Screen::new(shoal.clone());
        first.read().await;
        second.read().await;
        first.edit_seats("38");
        second.edit_seats("39");
        assert!(first.commit().await.contains("updated 1 row"));
        // no filter field changed, only the cell itself
        let shown = second.commit().await;
        assert!(shown.contains("updated 0 of 1 row; row 1:") && shown.contains("RowMismatch"), "{shown}");
        let grid = second.app.tabs.tabs[0].grid.as_ref().expect("rows");
        assert_eq!(grid.edits.count(), (1, 1));
        // the first operator's edit is what the row holds
        second.press(KeyCode::Char('u'));
        let shown = second.read().await;
        assert!(shown.contains(" 38 ") && !shown.contains(" 39 "), "{shown}");
        // and an edit made on it lands
        second.edit_seats("37");
        assert!(second.commit().await.contains("updated 1 row"));
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// An edit on a cluster that has not activated the wire its condition needs is refused naming it and kept, and lands
/// once the wire is activated (F190)
#[test]
fn an_edit_below_wire_28_is_refused_and_kept() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let cluster = Cluster::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(OLD_CLUSTER_PORTS.0)
        .control_port(OLD_CLUSTER_PORTS.1);
    let mut pool = ShoalPool::<ShowDb>::start(conf(&dir).cluster(cluster)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    activate(&pool, CONDITIONAL_WIRE_VERSION);
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<ShowDbClient>::new(&addr).await.expect("failed to connect"));
        write(&shoal, SHOWINGS[0]).await;
        let mut screen = Screen::new(shoal.clone());
        screen.read().await;
        // a delete is held to more than filter fields too, so it is refused by the same number and its row stays
        let shown = screen.delete().await;
        assert!(shown.contains("needs wire version 32 activated"), "{shown}");
        assert!(screen.read().await.contains("Heat"));
        screen.edit_seats("39");
        let shown = screen.commit().await;
        assert!(shown.contains("needs wire version 32 activated"), "{shown}");
        let grid = screen.app.tabs.tabs[0].grid.as_ref().expect("rows");
        assert_eq!((grid.edits.count(), grid.shown(1, "seats")), ((1, 1), Some("40")));
        // a write held to a filter field alone needs no more than it did
        write(&shoal, "UPDATE Showing SET note = 'x' WHERE cinema = 1 AND starts = '2026-11-05T09:30:00Z' IF film = 'Heat'").await;
        // the same edit is sent again past the wire
        tokio::task::block_in_place(|| activate(&pool, HELD_WIRE_VERSION));
        let shown = screen.commit().await;
        assert!(shown.contains("updated 1 row"), "{shown}");
        assert_eq!(screen.app.tabs.tabs[0].grid.as_ref().expect("rows").shown(1, "seats"), Some("39"));
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// A row another client changed since it was shown is not deleted, though no filter field of it changed, and is once it
/// has been read again (F190)
#[test]
fn a_delete_of_a_row_changed_since_is_refused() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<ShowDb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<ShowDbClient>::new(&addr).await.expect("failed to connect"));
        for showing in SHOWINGS {
            write(&shoal, showing).await;
        }
        let mut screen = Screen::new(shoal.clone());
        screen.read().await;
        // another client sells two seats, which is an update field and no filter
        write(&shoal, "UPDATE Showing SET seats = 38 WHERE cinema = 1 AND starts = '2026-11-05T09:30:00Z'").await;
        let shown = screen.delete().await;
        assert!(shown.contains("RowMismatch"), "{shown}");
        // the row stays, as the other client left it
        let shown = screen.read().await;
        assert!(shown.contains("Heat") && shown.contains(" 38 "), "{shown}");
        // and is deleted as it is shown now
        let shown = screen.delete().await;
        assert!(shown.contains("deleted 1 row"), "{shown}");
        let shown = screen.read().await;
        assert!(shown.contains("Ronin") && !shown.contains("Heat"), "{shown}");
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// A copy of a row is refused while its key is taken and goes in once it is not, and a deleted row is gone unless its
/// filter field changed since it was shown
#[test]
fn a_row_is_copied_and_deleted() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<ShowDb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<ShowDbClient>::new(&addr).await.expect("failed to connect"));
        for showing in SHOWINGS {
            write(&shoal, showing).await;
        }
        let mut screen = Screen::new(shoal.clone());
        screen.read().await;
        // a copy of the first showing has its key, a time read back out of the grid among it
        screen.press(KeyCode::Char('O'));
        screen.press(KeyCode::Enter);
        assert!(screen.app.tabs.tabs[0].rows_preview.is_some(), "{}", screen.drawn());
        screen.press(KeyCode::Enter);
        let shown = screen.answered().await;
        assert!(shown.contains("the insert was refused, RowExists"), "{shown}");
        // a later start is a showing of its own
        screen.press(KeyCode::Tab);
        (0..40).for_each(|_| screen.press(KeyCode::Backspace));
        "2026-11-06T09:30:00Z".chars().for_each(|c| screen.press(KeyCode::Char(c)));
        screen.press(KeyCode::Enter);
        screen.press(KeyCode::Enter);
        let shown = screen.answered().await;
        assert!(shown.contains("inserted one row into Showing") && shown.contains("2026-11-06"), "{shown}");
        assert!(!shown.contains("Ronin"), "{shown}");
        // all three are there, and another film takes the first one's place before they are deleted
        let shown = screen.read().await;
        assert!(shown.contains("2026-11-06") && shown.contains("Ronin"), "{shown}");
        write(&shoal, &SHOWINGS[0].replace("'Heat', 40", "'Alien', 60")).await;
        "%d".chars().for_each(|c| screen.press(KeyCode::Char(c)));
        assert_eq!(screen.app.tabs.tabs[0].rows_preview.as_ref().map(Vec::len), Some(3), "{}", screen.drawn());
        screen.press(KeyCode::Enter);
        let shown = screen.answered().await;
        assert!(shown.contains("deleted 2 of 3 rows; row 1:") && shown.contains("RowMismatch"), "{shown}");
        // a read from the start finds the changed one alone
        let shown = screen.read().await;
        assert!(shown.contains("Alien") && !shown.contains("Ronin") && !shown.contains("2026-11-06"), "{shown}");
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}
