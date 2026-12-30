//! Tests for the stats tab: that it draws what `shoaladm stats` draws, when it reads the figures, and the keys it takes
//!
//! What each screen draws and what each command does are `shoaladm`'s own tests (`shoaladm/src/cluster/stats/`).

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseEvent, MouseEventKind};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::Shoal;
use shoal::serde_json::{self, Value, json};
use shoaladm::cluster::StatsModel;
use shoaladm::cluster::stats::screen::Screen;
use shoaladm::cluster::stats::view;
use shoalctl::AppEvent;
use shoalctl::app::App;
use shoalctl::components::TabKind;
use shoalctl::keymap::{Context, Keymap, KeysConfig, Preset};
use shoalctl::session::{Deployed, Session};
use shoalctl::settings::Settings;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

mod stats_node;

use stats_node::{Node, id, start};

/// The one table of the schema these tests open the UI for
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ChartedDb")]
pub struct Film {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
}

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct ChartedDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
}

/// How large the terminal is
const SIZE: (u16, u16) = (160, 48);

/// How long is waited to see that nothing more is read, which is past when two more reads would be
const PAST_READS: Duration = Duration::from_millis(4_500);

/// A leader's answer: itself busy, and a member that is down and was never heard from
///
/// # Arguments
///
/// * `at_ms` - When the leader derived its figures
/// * `inserts` - The inserts a second it applies
fn answer(at_ms: u64, inserts: f64) -> Value {
    json!({
        "source": "leader", "answered_by": id(1), "leader": id(1), "version": 31,
        "members": [
            { "node": id(1), "state": "up", "report_age_ms": 500, "stats": {
                "node": id(1), "at_ms": at_ms, "hostname": "titan", "memory_bytes": 1_073_741_824_u64,
                "memory_budget": 4_294_967_296_u64, "resident_bytes": 2_147_483_648_u64,
                "total": { "applied": { "inserts": { "r10s": inserts } } },
                "queries": { "sampled_every": 1, "p50_ms": 0.4, "p99_ms": 3.5,
                    "ops": [{ "op": "insert", "rate": { "r10s": inserts }, "p50_ms": 0.3, "p99_ms": 2.0 }] }
            } },
            { "node": id(2), "state": "down" }
        ],
        "plans": [{ "op": id(3), "kind": "rebalance", "phase": "running", "steps_total": 4, "moved": 2 }]
    })
}

/// What an inventory called the cluster and the member that is down
fn deployed() -> Deployed {
    Deployed { name: "lab".to_owned(), nodes: BTreeMap::from([(id(2), "hyperion".to_owned())]) }
}

/// A UI outside its query box, the terminal it is drawn on and the node it is on
struct Ui {
    /// The UI
    app: App<ChartedDbClient>,
    /// The terminal
    terminal: Terminal<TestBackend>,
    /// The node
    node: Arc<Mutex<Node>>,
    /// Where the node listens
    addr: String,
}

impl Ui {
    /// Open the UI on a node of its own
    ///
    /// # Arguments
    ///
    /// * `stats` - What the node answers, or none to say nothing
    /// * `keymap` - The keys
    /// * `deployed` - What an inventory calls the cluster, if one opened it
    async fn open(stats: Option<Value>, keymap: Keymap, deployed: Option<Deployed>) -> Self {
        let (node, addr) = start::<ChartedDbClient>(Node { stats, ..Node::default() }).await;
        let shoal = Arc::new(Shoal::<ChartedDbClient>::new(addr.as_str()).await.expect("failed to connect"));
        let settings = Settings { keymap, ..Settings::default() };
        let session = Session::new(shoal, settings.reads).of_deployed(deployed);
        let mut app = App::with_session(session, settings);
        app.query_focused = false;
        let terminal = Terminal::new(TestBackend::new(SIZE.0, SIZE.1)).expect("a terminal in memory");
        Self { app, terminal, node, addr }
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
        lines(self.terminal.backend().buffer())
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

    /// Hand the stats tab an answer, as the task that reads its figures does
    ///
    /// # Arguments
    ///
    /// * `answer` - What came of the read
    async fn settle(&mut self, answer: Result<StatsModel, String>) {
        let tab = self.app.tabs.tabs.iter().find(|tab| tab.kind == TabKind::Stats).expect("a stats tab");
        let event = AppEvent::Stats { tab_id: tab.id, answer };
        self.app.events().send(event).await.expect("the loop is gone");
        self.app.step(&mut self.terminal).await.expect("failed to draw");
    }

    /// How many reads the node was sent
    fn asked(&self) -> usize {
        self.node.lock().unwrap().asked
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
}

/// The lines of a buffer
///
/// # Arguments
///
/// * `buffer` - The buffer
fn lines(buffer: &Buffer) -> String {
    let line = |y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>();
    (0..buffer.area.height).map(line).collect::<Vec<_>>().join("\n")
}

/// Every screen of the tab is the cells `shoaladm stats` draws for the same answers at the same size, but for the keys it names
#[tokio::test]
async fn the_tab_draws_what_shoaladm_stats_draws() {
    // the node says nothing, so the only answers are the ones given here
    let mut ui = Ui::open(None, Keymap::default(), Some(deployed())).await;
    ui.keys(" s");
    let mut own = Screen::new("lab", Duration::from_secs(2));
    // nothing read yet, then figures, then a read that failed over them
    let steps = [None, Some(Ok((1_000, 100.0))), Some(Ok((3_000, 300.0))), Some(Err("it hung up".to_owned()))];
    for step in steps {
        if let Some(step) = step {
            let model = step.map(|(at_ms, inserts)| {
                let view = serde_json::from_value(answer(at_ms, inserts)).expect("an answer decodes");
                StatsModel::new(view, None).with_names(&deployed().nodes)
            });
            own.observe(model.clone(), Instant::now());
            ui.settle(model).await;
        }
        // each of the nine screens, then a chart on its own, a longer window and the help page, each by its key
        let keys = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "4", "l", " f", "]", "?"];
        for pressed in keys {
            ui.keys(pressed);
            for key in pressed.chars() {
                own.handle_key(KeyEvent::from(KeyCode::Char(key)), Instant::now());
            }
            // the tab's own keys are named, which are the user's to bind
            let named = own.keys.clone();
            compare(&mut ui, &mut own, pressed);
            own.keys = named;
        }
        // and back to the grid's first screen
        for code in [KeyCode::Esc, KeyCode::Esc, KeyCode::Char('['), KeyCode::Char('1')] {
            ui.press(code);
            own.handle_key(KeyEvent::from(code), Instant::now());
        }
        compare(&mut ui, &mut own, "home again");
    }
    // the member that is down is called what the inventory called it, and the failure is said over the figures
    let drawn = ui.drawn();
    assert!(drawn.contains("shoaladm stats · lab · from titan (leader) · version 31"), "{drawn}");
    assert!(drawn.contains("hyperion down") && drawn.contains("the last read failed: it hung up"), "{drawn}");
}

/// Hold what the tab shows to what `shoaladm stats` draws in as much room, every cell of it but the keys'
///
/// # Arguments
///
/// * `ui` - The UI
/// * `own` - The screen `shoaladm stats` would have
/// * `what` - What is shown, for a failure to name
fn compare(ui: &mut Ui, own: &mut Screen, what: &str) {
    // the tab bar is over the tab and the status bar under it, and it is inside a border
    let area = Rect::new(1, 4, SIZE.0 - 2, SIZE.1 - 7);
    let mut terminal = Terminal::new(TestBackend::new(area.width, area.height)).expect("a terminal in memory");
    terminal.draw(|frame| view::render(frame, frame.area(), own, Instant::now())).expect("failed to draw the view");
    ui.drawn();
    let (tab, own) = (ui.terminal.backend().buffer(), terminal.backend().buffer());
    for y in 0..area.height {
        let line = |buffer: &Buffer, dx: u16, dy: u16| {
            (0..area.width).map(|x| buffer[(x + dx, y + dy)].clone()).collect::<Vec<_>>()
        };
        let (drawn, wanted) = (line(tab, area.x, area.y), line(own, 0, 0));
        // the last line is the keys', on the help page too
        if y + 1 < area.height {
            let text = |cells: &[ratatui::buffer::Cell]| cells.iter().map(|cell| cell.symbol().to_owned()).collect::<String>();
            assert!(drawn == wanted, "{what}, line {y}:\n{}\n{}", text(&drawn), text(&wanted));
        }
    }
}

/// Nothing is asked for a stats tab that is behind another or closed, and it is asked again as the tab is shown again
#[tokio::test]
async fn a_tab_not_shown_asks_nothing() {
    let mut ui = Ui::open(Some(answer(1_000, 7.0)), Keymap::default(), None).await;
    ui.wait(Duration::from_millis(300)).await;
    assert_eq!(ui.asked(), 0, "it was never opened");
    ui.keys(" s");
    ui.until("from titan (leader)").await;
    // it is called by the address where no inventory named it, and is read again every other second while it is shown
    assert!(ui.drawn().contains(&format!("shoaladm stats · {}", ui.addr)), "{}", ui.drawn());
    ui.wait(Duration::from_millis(2_500)).await;
    assert_eq!(ui.asked(), 2);
    // behind another tab it is not
    ui.keys("gp");
    assert_eq!(ui.app.tabs.active, 0);
    ui.wait(PAST_READS).await;
    assert_eq!(ui.asked(), 2, "it was read behind another tab");
    // the key that opened it goes back to it, with the figures it had, and has it read at once
    ui.keys(" s");
    assert_eq!((ui.app.tabs.active, ui.app.tabs.tabs.len()), (1, 2));
    assert!(ui.drawn().contains("from titan (leader)"));
    ui.wait(Duration::from_millis(500)).await;
    assert_eq!(ui.asked(), 3);
    // closed while it was shown, it is never read again
    ui.keys(" p");
    assert_eq!(ui.app.tabs.tabs.len(), 1);
    ui.wait(PAST_READS).await;
    assert_eq!(ui.asked(), 3, "it was read after it was closed");
}

/// A node that goes silent is said to have, and is sent no second read while it owes the first
#[tokio::test]
async fn a_silent_node_is_waited_for() {
    let mut ui = Ui::open(None, Keymap::default(), None).await;
    ui.keys(" s");
    ui.until("the last read failed: no answer in 10s").await;
    ui.wait(PAST_READS).await;
    assert_eq!(ui.asked(), 1);
}

/// The tab has the keys `shoaladm stats` has in either preset, they are another tab's own elsewhere, and it has no query box
#[tokio::test]
async fn the_keys_are_the_tabs_while_it_is_shown() {
    for (preset, opens) in [(Preset::Vim, " s"), (Preset::Plain, " S")] {
        let keymap = Keymap::new(&KeysConfig { preset: Some(preset), ..KeysConfig::default() }).expect("a preset is refused");
        let mut ui = Ui::open(Some(answer(1_000, 7.0)), keymap, None).await;
        ui.keys(opens);
        ui.until("from titan (leader)").await;
        // `tab` goes to the next screen, and the sidebar is still a key away
        ui.press(KeyCode::Tab);
        assert!(!ui.app.sidebar_focused && !ui.drawn().contains("queries 7.0/s   reads"));
        ui.press(KeyCode::BackTab);
        assert!(ui.drawn().contains("queries 7.0/s   reads"), "{}", ui.drawn());
        // the query box cannot be gone to, there being none
        ui.keys(" q");
        assert!(!ui.app.query_focused);
        // the wheel scrolls the help page, which `esc` closes
        ui.keys("?");
        assert!(ui.drawn().contains("Reading the view"));
        for _ in 0..3 {
            ui.app.handle_event(Event::Mouse(MouseEvent {
                kind: MouseEventKind::ScrollDown,
                column: 80,
                row: 20,
                modifiers: KeyModifiers::NONE,
            }));
        }
        assert!(!ui.drawn().contains("Reading the view"), "{}", ui.drawn());
        ui.press(KeyCode::Esc);
        assert!(ui.drawn().contains("queries 7.0/s   reads"));
        ui.keys(" b");
        assert!(ui.app.sidebar_focused);
        // the sidebar has the keys now, and the tab has them again once it is left
        ui.press(KeyCode::Tab);
        assert_eq!(ui.app.contexts(), [Context::Stats, Context::Normal]);
        // in any other tab they are what they were
        ui.app.tabs.set_active(0);
        ui.press(KeyCode::Tab);
        assert!(ui.app.sidebar_focused);
    }
}

/// The foot, a chart on its own and the help page name the keys as the user has them bound, and none that is not
#[tokio::test]
async fn the_keys_named_are_the_users_own() {
    let bindings = BTreeMap::from([(
        "stats".to_owned(),
        BTreeMap::from([
            ("fill_screen".to_owned(), vec!["z".to_owned()]),
            ("freeze_stats".to_owned(), Vec::new()),
        ]),
    )]);
    let keymap = Keymap::new(&KeysConfig { bindings, ..KeysConfig::default() }).expect("the keys were refused");
    let mut ui = Ui::open(Some(answer(1_000, 7.0)), keymap, None).await;
    ui.keys(" s");
    let foot = "tab next screen  ← ↑ ↓ → select  z full screen  [ ] window  ? help";
    assert!(ui.drawn().contains(foot), "{}", ui.drawn());
    assert!(!ui.drawn().contains("freeze"));
    ui.until("from titan (leader)").await;
    ui.keys("z");
    assert!(ui.drawn().contains("· z back"), "{}", ui.drawn());
    ui.keys("?");
    ui.press(KeyCode::End);
    let page = ui.drawn();
    assert!(page.contains("z                     show the selected chart on its own"), "{page}");
    assert!(page.contains("scroll · esc closes") && !page.contains("freeze the picture"), "{page}");
}
