//! An object of each kind previewed in shoalctl, on a standalone node
//!
//! How much a preview reads, and what it does when an object changes, is refused or is cancelled, are tested over a stub
//! node in shoalctl's own tests. This is what a node answers, drawn.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::Shoal;
use shoalctl::app::App;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::{Posters, Tmdb, TmdbClient};

mod posters;

/// How long the node's start and each answer is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// A UI typed into and drawn in memory
struct Screen {
    /// The UI
    app: App<TmdbClient>,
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

    /// Handle what is posted until the tab waits for nothing more
    async fn answered(&mut self) {
        let answered = async {
            while self.app.tabs.tabs[0].elapsed().is_some() {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, answered).await.expect("the node never answered");
    }

    /// Draw the UI, and hand back its screen, a line a row
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }
}

/// Each object opened shows everything the node's `stat` answers of it, and its bytes as what they are
#[test]
fn an_object_shows_its_stat_and_its_bytes() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect"));
        posters::fill_samples(&shoal).await;
        let terminal = Terminal::new(TestBackend::new(170, 50)).expect("a terminal in memory");
        let mut screen = Screen { app: App::new(shoal.clone()), terminal };
        screen.app.query_focused = true;
        screen.app.tabs.clear_query();
        "LIST Posters".chars().for_each(|c| screen.press(KeyCode::Char(c)));
        screen.app.tabs.tabs[0].completion.close();
        screen.press(KeyCode::Enter);
        screen.app.query_focused = false;
        screen.answered().await;
        // into the one directory, whose objects are in the order of their names
        screen.press(KeyCode::Enter);
        let content = [
            vec!["\"title\": \"Heat\",", "\"score\": 7.90,", "\"Robert De Niro\"", "JSON, all of it"],
            vec!["scene 1: notes on what is shot", "text, all of it"],
            vec!["00000010  10 11 12 13 14 15 16 17  18 19 1a 1b 1c 1d 1e 1f  ....", "hex, all of it"],
            vec!["JPEG, 640 by 360 pixels, "],
            vec!["PNG, 640 by 360 pixels, "],
        ];
        for ((path, attributes, bytes), content) in posters::samples().into_iter().zip(content) {
            screen.press(KeyCode::Enter);
            screen.answered().await;
            let mut shown = screen.drawn();
            // an image is drawn in half blocks, and what the node says of it is a key away
            if attributes.content_type.starts_with("image/") {
                assert!(shown.contains('▀') || shown.contains('▄'), "{path} is not drawn:\n{shown}");
                screen.press(KeyCode::PageDown);
                shown += &screen.drawn();
            }
            // what the node says of it, asked for apart from the UI
            let stat = shoal.bucket::<Posters>().stat(path).await.expect("a stat");
            assert_eq!((stat.size, stat.attributes.as_ref()), (bytes.len() as u64, Some(&attributes)));
            let mut said = vec![
                path.to_owned(),
                format!("({} bytes)", stat.size),
                format!("{:016x}", stat.checksum),
                stat.etag(),
                attributes.content_type,
                attributes.content_encoding,
                attributes.cache_control,
            ];
            said.extend(attributes.user.iter().chain(&attributes.tags).map(|(name, value)| format!("{name} = {value}")));
            said.extend(content.into_iter().map(str::to_owned));
            for text in said {
                assert!(shown.contains(&text), "{text} is not drawn:\n{shown}");
            }
            screen.press(KeyCode::Down);
        }
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}
