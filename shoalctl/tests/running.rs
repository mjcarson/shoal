//! Tests for the running tab: what it lists, when it reads it, and how one operation is stopped from it
//! ([F192](../../docs/src/features/running-operations.md))
//!
//! The node is a stub. That a scan of one UI is listed in another's and stopped from it, on a real node, is
//! `examples/tmdb_dataset/tests/shoalctl_running.rs`.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::client::running::{ClusterOp, ClusterRunning, ClusterStop};
use shoal::shared::protocol::running::{RunningAnswer, RunningId, RunningKind, RunningOp, RunningProgress};
use shoalctl::AppEvent;
use shoalctl::app::App;
use shoalctl::components::{TabKind, Target};
use shoalctl::keymap::Context;
use shoalctl::session::{Deployed, Session};
use shoalctl::settings::Settings;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use uuid::Uuid;

mod stats_node;

use stats_node::{Node, id, start};

/// The one table of the schema these tests open the UI for
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "RanDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
}

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct RanDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
}

/// A scan a node says it is running
///
/// # Arguments
///
/// * `at` - Which, its id
/// * `principal` - Whose it is
/// * `age_ms` - How long it has run
fn scan(at: u128, principal: &str, age_ms: u64) -> RunningOp {
    RunningOp {
        id: RunningId::Scan(Uuid::from_u128(at)),
        kind: RunningKind::Scan,
        on: "Film".to_owned(),
        principal: Some(principal.to_owned()),
        client: Uuid::from_u128(900 + at),
        age_ms,
        idle_ms: 4_000,
        progress: RunningProgress::Pages { answered: 3, reading: 0, rows: 1_200, bytes: 2_048, tablets_left: 48, tablets_asked: 64 },
    }
}

/// A UI outside its query box, the terminal it is drawn on and the node it is on
struct Ui {
    /// The UI
    app: App<RanDbClient>,
    /// The terminal
    terminal: Terminal<TestBackend>,
    /// The node
    node: Arc<Mutex<Node>>,
}

impl Ui {
    /// Open the UI on a node of its own, at its running tab
    ///
    /// # Arguments
    ///
    /// * `operations` - What the node is running
    /// * `activated` - The wire its cluster has activated, if it is a cluster's
    /// * `settings` - The user's settings
    async fn open(operations: Vec<RunningOp>, activated: Option<u8>, settings: Settings) -> Self {
        let running = RunningAnswer { operations, ..RunningAnswer::default() };
        let (node, addr) = start::<RanDbClient>(Node { running, activated, ..Node::default() }).await;
        let shoal = Arc::new(Shoal::<RanDbClient>::new(addr.as_str()).await.expect("failed to connect"));
        // two of the members have names
        let nodes = BTreeMap::from([(id(1), "titan".to_owned()), (id(2), "hyperion".to_owned())]);
        let deployed = Deployed { name: "lab".to_owned(), nodes };
        let session = Session::new(shoal, settings.reads).of_deployed(Some(deployed));
        let mut app = App::with_session(session, settings);
        app.query_focused = false;
        let terminal = Terminal::new(TestBackend::new(150, 24)).expect("a terminal in memory");
        let mut ui = Self { app, terminal, node };
        ui.keys(" o");
        ui
    }

    /// Press a key, and draw
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    fn press(&mut self, code: KeyCode) {
        self.app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
        self.drawn();
    }

    /// Press each character of some text
    ///
    /// # Arguments
    ///
    /// * `keys` - The characters
    fn keys(&mut self, keys: &str) {
        keys.chars().for_each(|key| self.press(KeyCode::Char(key)));
    }

    /// Draw the UI, returning its lines
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw the UI");
        let buffer = self.terminal.backend().buffer();
        let line = |y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>();
        (0..buffer.area.height).map(line).collect::<Vec<_>>().join("\n")
    }

    /// Handle events until the UI holds some text
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    async fn until(&mut self, text: &str) {
        let waiting = async {
            while !self.drawn().contains(text) {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        let waited = tokio::time::timeout(Duration::from_secs(20), waiting).await;
        assert!(waited.is_ok(), "`{text}` never came: {}", self.drawn());
    }

    /// Handle whatever comes for a while
    ///
    /// # Arguments
    ///
    /// * `time` - How long
    async fn wait(&mut self, time: Duration) {
        let stepping = async {
            loop {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        let _ = tokio::time::timeout(time, stepping).await;
    }

    /// Hand the running tab a list, as the task that reads it does
    ///
    /// # Arguments
    ///
    /// * `answer` - What came of the read
    async fn settle(&mut self, answer: Result<ClusterRunning, String>) {
        let tab_id = self.tab();
        self.app.events().send(AppEvent::Running { tab_id, answer }).await.expect("the loop is gone");
        self.app.step(&mut self.terminal).await.expect("failed to draw");
    }

    /// The running tab's id
    fn tab(&self) -> Uuid {
        self.app.tabs.tabs.iter().find(|tab| tab.kind == TabKind::Running).expect("a running tab").id
    }

    /// What the node was told to stop
    fn stops(&self) -> Vec<RunningId> {
        self.node.lock().unwrap().stops.clone()
    }

    /// How often the node was asked what it is running
    fn listed(&self) -> usize {
        self.node.lock().unwrap().listed
    }

    /// The line the cursor is on, which is the one drawn on another background
    fn under_cursor(&mut self) -> String {
        self.drawn();
        let buffer = self.terminal.backend().buffer();
        let plain = buffer[(1, 4)].bg;
        let row = (5..buffer.area.height - 3).find(|y| buffer[(1, *y)].bg != plain).expect("a row under the cursor");
        (0..buffer.area.width).map(|x| buffer[(x, row)].symbol()).collect()
    }
}

/// A list with nothing missing, as a client folds it from its members
///
/// # Arguments
///
/// * `operations` - What is running, each on the first member
fn list(operations: Vec<RunningOp>) -> ClusterRunning {
    let operations = operations.into_iter().map(|op| ClusterOp { op, nodes: vec![id(1)] }).collect();
    ClusterRunning { operations, ..ClusterRunning::default() }
}

/// What is running is drawn a row an operation, and one is stopped by a key, its preview and a second key
#[tokio::test]
async fn an_operation_is_listed_and_stopped_once_previewed() {
    let mut ui = Ui::open(vec![scan(1, "alice", 90_000), scan(2, "bob", 5_000)], None, Settings::default()).await;
    ui.until("alice").await;
    let drawn = ui.drawn();
    for text in ["Running (2)", "1m 30s", "idle 4.", "16 of 64 tablets", "3 pages, 1,200 rows, 2.0 KiB", "titan"] {
        assert!(drawn.contains(text), "no `{text}`: {drawn}");
    }
    assert_eq!(ui.app.contexts()[0], Context::Running);
    // the second row's, forgotten once, then sent
    ui.keys("jd");
    assert_eq!(ui.app.contexts()[0], Context::StopPreview);
    let drawn = ui.drawn();
    assert!(drawn.contains("stop the scan of Film for bob") && drawn.contains("enter stops it, esc forgets"), "{drawn}");
    ui.press(KeyCode::Esc);
    assert_eq!(ui.app.contexts()[0], Context::Running);
    ui.keys("d");
    assert!(ui.stops().is_empty(), "a preview stopped something");
    ui.press(KeyCode::Enter);
    ui.until("stopped the scan of Film for bob").await;
    assert_eq!(ui.stops(), [RunningId::Scan(Uuid::from_u128(2))]);
    let drawn = ui.drawn();
    assert!(drawn.contains("Running (1)") && drawn.contains("alice"), "{drawn}");
}

/// A read-only session lists what is running, and previews and sends no stop
#[tokio::test]
async fn a_read_only_session_stops_nothing() {
    let mut ui = Ui::open(vec![scan(1, "alice", 90_000)], None, Settings::default().read_only()).await;
    ui.until("alice").await;
    assert!(!ui.app.hints().iter().any(|(_, does)| *does == "stop"), "{:?}", ui.app.hints());
    ui.keys("d");
    assert_eq!(ui.app.contexts()[0], Context::Running, "a stop was previewed");
    assert!(ui.drawn().contains("read-only"), "{}", ui.drawn());
    ui.press(KeyCode::Enter);
    assert!(ui.stops().is_empty());
}

/// The cursor stays on its operation as the rows move under it, and what was previewed is what is stopped
#[tokio::test]
async fn the_cursor_follows_its_operation() {
    let mut ui = Ui::open(Vec::new(), None, Settings::default()).await;
    ui.until("nothing is running").await;
    let (alice, bob, carol) = (scan(1, "alice", 3_000), scan(2, "bob", 2_000), scan(3, "carol", 1_000));
    ui.settle(Ok(list(vec![alice.clone(), bob.clone()]))).await;
    ui.keys("j");
    assert!(ui.under_cursor().contains("bob"));
    // a row over it, then it alone
    ui.settle(Ok(list(vec![carol.clone(), alice.clone(), bob.clone()]))).await;
    assert!(ui.under_cursor().contains("bob"));
    ui.keys("d");
    // a read under the preview changes the rows and not what is held, even with that one gone
    ui.settle(Ok(list(vec![carol, alice]))).await;
    assert!(ui.drawn().contains("stop the scan of Film for bob"), "{}", ui.drawn());
    ui.press(KeyCode::Enter);
    ui.until("nothing to stop, it had ended").await;
    assert_eq!(ui.stops(), [bob.id]);
}

/// Whatever a list is missing is said under it, and so is a stop some member never heard of
#[tokio::test]
async fn what_is_missing_is_said() {
    let mut ui = Ui::open(Vec::new(), None, Settings::default()).await;
    ui.until("nothing is running").await;
    let one = scan(1, "alice", 3_000);
    let mut partial = list(vec![one.clone()]);
    partial.left_out = 1_200;
    partial.silent_shards = vec![(id(1), 3)];
    partial.unreached = vec![(id(2), "no answer in 5s".to_owned())];
    ui.settle(Ok(partial)).await;
    let drawn = ui.drawn();
    for text in ["not known of hyperion: no answer in 5s", "1 shard did not answer in time", "1,200 more not listed"] {
        assert!(drawn.contains(text), "no `{text}`: {drawn}");
    }
    // a read that fails keeps the last list, and says so
    ui.settle(Err("it hung up".to_owned())).await;
    let drawn = ui.drawn();
    assert!(drawn.contains("alice") && drawn.contains("the last read failed: it hung up"), "{drawn}");
    // a member not reached may still run it, so the stop is no success
    let target = {
        ui.keys("d");
        let tab = ui.tab();
        let view = ui.app.tabs.tabs.iter_mut().find(|open| open.id == tab).and_then(|open| open.operations.as_mut());
        view.expect("a running tab").enter(&Settings::default().access).expect("a stop previewed")
    };
    let stop = ClusterStop { found: true, ended: 1, unreached: vec![(id(2), "no answer in 5s".to_owned())] };
    let stopped = AppEvent::Stopped { tab_id: ui.tab(), target: Target::clone(&target), outcome: Ok(stop) };
    ui.app.events().send(stopped).await.expect("the loop is gone");
    ui.until("stopped but on hyperion, which did not answer and may still run it").await;
}

/// A cluster that has not activated the wire is told what does it, and is not asked what it runs
#[tokio::test]
async fn a_cluster_below_the_wire_is_told_what_to_activate() {
    let mut ui = Ui::open(vec![scan(1, "alice", 90_000)], Some(29), Settings::default()).await;
    ui.until("--activate` activates it").await;
    assert_eq!(ui.listed(), 0);
}

/// The list is read every other second while the tab is shown, and never while it is not
#[tokio::test]
async fn what_is_running_is_read_only_while_shown() {
    let mut ui = Ui::open(vec![scan(1, "alice", 90_000)], None, Settings::default()).await;
    ui.until("alice").await;
    ui.wait(Duration::from_millis(4_500)).await;
    let shown = ui.listed();
    assert!((3..=4).contains(&shown), "read {shown} times in four seconds and a half");
    // another tab in its place
    ui.keys(" t");
    ui.wait(Duration::from_millis(500)).await;
    let hidden = ui.listed();
    ui.wait(Duration::from_millis(4_500)).await;
    assert_eq!(ui.listed(), hidden, "it was read behind another tab");
    // opened again, it is the same tab, read at once
    ui.press(KeyCode::Esc);
    ui.app.query_focused = false;
    ui.keys(" o");
    assert_eq!(ui.app.tabs.tabs.iter().filter(|tab| tab.kind == TabKind::Running).count(), 1);
    ui.wait(Duration::from_millis(1_000)).await;
    assert!(ui.listed() > hidden, "it was not read again");
}
