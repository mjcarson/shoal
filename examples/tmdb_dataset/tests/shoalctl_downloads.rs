//! Objects of a bucket downloaded in shoalctl, on a standalone node
//!
//! What is left by a download that is cancelled, refused or changed under is tested over a stub node in shoalctl's own tests.
//! This is that what a node was given is what the files hold.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::Shoal;
use shoalctl::app::App;
use std::path::Path;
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

    /// Press the key of each character in turn
    ///
    /// # Arguments
    ///
    /// * `keys` - The characters
    fn keys(&mut self, keys: &str) {
        keys.chars().for_each(|key| self.press(KeyCode::Char(key)));
    }

    /// Handle what is posted until neither the tab nor a download waits for anything more
    async fn answered(&mut self) {
        let answered = async {
            while self.app.tabs.tabs[0].elapsed().is_some() || self.app.transfers.running() > 0 {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, answered).await.expect("the node never answered");
    }

    /// Download what the cursor is on, or what is marked, and hand back the screen once that ended
    ///
    /// # Arguments
    ///
    /// * `target` - Where to
    async fn download(&mut self, target: &Path) -> String {
        self.keys("D");
        // in place of the path that is offered
        (0..200).for_each(|_| self.press(KeyCode::Backspace));
        self.keys(target.to_str().expect("a path of text"));
        self.press(KeyCode::Enter);
        self.answered().await;
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect()
    }
}

/// A genre of a thousand posters and a sample of each kind are downloaded as they were put, and not again once they are there
#[test]
fn what_is_downloaded_is_what_was_put() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let out = TempDir::new().expect("a directory for the files");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf_with_a_device(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect"));
        posters::fill(&shoal).await;
        posters::fill_samples(&shoal).await;
        let terminal = Terminal::new(TestBackend::new(170, 50)).expect("a terminal in memory");
        let mut screen = Screen { app: App::new(shoal.clone()), terminal };
        screen.app.query_focused = true;
        screen.app.tabs.clear_query();
        screen.keys("LIST Posters");
        screen.app.tabs.tabs[0].completion.close();
        screen.press(KeyCode::Enter);
        screen.app.query_focused = false;
        screen.answered().await;
        // `genre-0` is the first directory
        let genre = out.path().join("genre");
        let shown = screen.download(&genre).await;
        assert!(shown.contains("1000 objects downloaded, "), "{shown}");
        for at in (0..posters::POSTERS).step_by(posters::GENRES as usize) {
            let path = posters::path(at);
            let file = genre.join(path.strip_prefix("genre-0/").expect("a poster of the genre"));
            let bytes = std::fs::read(&file).expect("the poster's file");
            assert!(bytes == vec![0x5a; posters::size(at) as usize], "{path} is not what was put");
        }
        // again, each is there and none is read
        let shown = screen.download(&genre).await;
        assert!(shown.contains("0 objects downloaded, 1000 there already, 0 B read"), "{shown}");
        // the samples are the last directory, and marked they keep its name
        (0..posters::GENRES).for_each(|_| screen.press(KeyCode::Down));
        screen.press(KeyCode::Enter);
        for _ in posters::samples() {
            screen.keys("x");
        }
        let samples = out.path().join("samples");
        let shown = screen.download(&samples).await;
        assert!(shown.contains("5 objects downloaded, "), "{shown}");
        for (path, _, put) in posters::samples() {
            assert!(std::fs::read(out.path().join(path)).expect("the sample's file") == put, "{path} is not what was put");
        }
        // one on the node's device, whose `stat` has no checksum to tell its bytes by
        let long: Vec<u8> = (0..9u32 << 20).map(|at| (at.wrapping_mul(0x9e37_79b1) >> 24) as u8).collect();
        shoal.bucket::<Posters>().put("reel", &long).await.expect("the reel is put");
        let info = shoal.bucket::<Posters>().stat("reel").await.expect("the reel");
        assert_eq!((info.size, info.checksum), (long.len() as u64, 0), "it is not on the device");
        screen.app.query_focused = true;
        screen.press(KeyCode::Enter);
        screen.app.query_focused = false;
        screen.answered().await;
        // directories are before it
        screen.press(KeyCode::End);
        (0..=posters::GENRES).for_each(|_| screen.press(KeyCode::Down));
        let reel = out.path().join("reel");
        let shown = screen.download(&reel).await;
        assert!(shown.contains("1 object downloaded, 9.0 MiB read"), "{shown}");
        assert!(std::fs::read(&reel).expect("the reel's file") == long, "the reel is not what was put");
        // told to be there already by its bytes, and one of them changed is told too
        let shown = screen.download(&reel).await;
        assert!(shown.contains("0 objects downloaded, 1 there already"), "{shown}");
        let mut changed = long.clone();
        *changed.last_mut().expect("a byte") ^= 1;
        std::fs::write(&reel, &changed).expect("the reel's file");
        let shown = screen.download(&reel).await;
        assert!(shown.contains("is there and differs"), "{shown}");
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}
