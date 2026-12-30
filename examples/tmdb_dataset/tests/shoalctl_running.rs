//! A scan of one shoalctl listed in another's running tab and stopped from it, on a standalone node
//! ([F192](../../../docs/src/features/running-operations.md))
//!
//! What the tab draws and how a stop is previewed is tested over a stub node in shoalctl's own tests. This is that
//! the UI whose scan it was is told, with its page still being read.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::Shoal;
use shoal::server::faults;
use shoal::shared::identity::TableId;
use shoal::shared::protocol::admin::WalkClass;
use shoalctl::app::App;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::{MovieRelease, Tmdb, TmdbClient};

mod posters;

/// How long the node's start, and each thing a UI is to say, is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// How many releases the node is given
const RELEASES: u64 = 200;

/// A UI of a client of its own, and the terminal it is drawn on
struct Screen {
    /// The UI
    app: App<TmdbClient>,
    /// The terminal
    terminal: Terminal<TestBackend>,
}

impl Screen {
    /// Open a UI on the node
    ///
    /// # Arguments
    ///
    /// * `addr` - The node
    async fn open(addr: &str) -> Self {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(addr).await.expect("failed to connect"));
        let mut app = App::new(shoal);
        app.query_focused = false;
        Self { app, terminal: Terminal::new(TestBackend::new(140, 30)).expect("a terminal in memory") }
    }

    /// Press a key
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    fn press(&mut self, code: KeyCode) {
        self.app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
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
        let waited = tokio::time::timeout(PATIENCE, waiting).await;
        assert!(waited.is_ok(), "`{text}` never came: {}", self.drawn());
    }
}

/// Put some releases, since a scan of nothing has nothing to read
///
/// # Arguments
///
/// * `addr` - The node
async fn fill(addr: &str) {
    let shoal = Shoal::<TmdbClient>::new(addr).await.expect("failed to connect");
    let release = |id| MovieRelease { year: 2001, month: 12, id, title: format!("Heist {id}"), popularity: 0.5 };
    let bundle = (0..RELEASES).fold(shoal.query(), |bundle, id| bundle.add(release(id)));
    let mut answers = shoal.send(bundle).await.expect("the releases are sent");
    while let Some(answer) = answers.next().await.expect("an answer") {
        assert!(answer.error().is_none(), "a release was refused");
    }
}

/// A scan one UI runs is a row of the other's running tab, which stops it, and the first is told that it was stopped
#[test]
fn a_scan_is_stopped_from_another_ui() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    // every page of releases waits at its reads, so the scan is in flight until it is stopped
    let hold = |held| faults::hold_walk_reads(TableId::of("MovieRelease").0, WalkClass::Scan, held);
    hold(true);
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UIs");
    runtime.block_on(async {
        fill(&addr).await;
        let (mut scanning, mut watching) = (Screen::open(&addr).await, Screen::open(&addr).await);
        scanning.app.tabs.get_active_mut().expect("a tab is open").query = "SCAN MovieRelease".to_owned();
        scanning.app.perform(shoalctl::keymap::Action::RunQuery);
        // listed in the other, which stops it once previewed
        " o".chars().for_each(|key| watching.press(KeyCode::Char(key)));
        watching.until("Running (1)").await;
        let drawn = watching.drawn();
        assert!(drawn.contains("MovieRelease") && drawn.contains("anyone") && drawn.contains("reading"), "{drawn}");
        watching.press(KeyCode::Char('d'));
        assert!(watching.drawn().contains("stop the scan of MovieRelease"), "{}", watching.drawn());
        watching.press(KeyCode::Enter);
        watching.until("stopped the scan of MovieRelease").await;
        // and the first is told so, its reads held still
        scanning.until("this scan was stopped by another").await;
    });
    hold(false);
    pool.exit().expect("the node stopped");
}
