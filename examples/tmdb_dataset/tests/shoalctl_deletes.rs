//! A directory whose bucket was not listed whole, downloaded and then deleted in shoalctl, on a standalone node
//!
//! What is previewed, refused and left by a cancel is tested over a stub node in shoalctl's own tests, which grants no listing.
//! This is that a download and a delete list the bucket for what the tree has yet to hear of, and take nothing beside it.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::Shoal;
use shoalctl::AppEvent;
use shoalctl::app::App;
use shoalctl::components::{Browser, ListingState};
use std::collections::BTreeSet;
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

    /// The tree on screen
    fn tree(&self) -> &Browser {
        self.app.tabs.tabs[0].browser.as_ref().expect("a bucket is browsed")
    }

    /// Handle what is posted until neither the tab nor a transfer waits for anything more, and hand back the screen
    async fn answered(&mut self) -> String {
        // the loop would have been woken by the key, which a test hands over by itself
        self.app.events().try_send(AppEvent::Tick).expect("the UI is gone");
        let answered = async {
            while self.app.tabs.tabs[0].elapsed().is_some() || self.app.transfers.running() > 0 {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, answered).await.expect("the node never answered");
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
}

/// The paths of every object of the bucket, by a listing of the test's own
///
/// # Arguments
///
/// * `shoal` - The client to list through
async fn listed(shoal: &Shoal<TmdbClient>) -> BTreeSet<String> {
    let mut listing = shoal.bucket::<Posters>().list().start().await.expect("a listing");
    let mut paths = BTreeSet::new();
    while let Some(object) = listing.next().await {
        paths.insert(object.expect("an object").path);
    }
    paths
}

/// A directory the tree has a part of is downloaded whole and then deleted whole, and every object beside it stays
#[test]
fn a_directory_read_in_part_is_downloaded_and_deleted_whole() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let out = TempDir::new().expect("a directory for the files");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect"));
        posters::fill(&shoal).await;
        let terminal = Terminal::new(TestBackend::new(170, 50)).expect("a terminal in memory");
        let mut screen = Screen { app: App::new(shoal.clone()), terminal };
        // paused with most of the bucket unread
        screen.app.tabs.tabs[0].bucket_pause = 2_000;
        screen.app.query_focused = true;
        screen.app.tabs.clear_query();
        screen.keys("LIST Posters");
        screen.app.tabs.tabs[0].completion.close();
        screen.press(KeyCode::Enter);
        screen.app.query_focused = false;
        screen.answered().await;
        assert_eq!(screen.tree().state, ListingState::Paused);
        let read = screen.tree().totals().0;
        assert!((2_000..posters::POSTERS / 2).contains(&read), "{read} were read");
        // whichever genre is first of those that were read
        let on = screen.tree().picked().expect("a genre is under the cursor");
        let genre = on.directories[0].clone();
        let of: Vec<u64> = (0..posters::POSTERS).filter(|at| posters::path(*at).starts_with(&genre)).collect();
        assert!(on.pages() && on.objects.len() < of.len(), "the tree has all of {genre}");
        // the download lists the bucket for the rest of it
        screen.keys("D");
        assert!(screen.drawn().contains("so the rest is listed as it downloads"), "{}", screen.drawn());
        (0..200).for_each(|_| screen.press(KeyCode::Backspace));
        let target = out.path().join("genre");
        screen.keys(target.to_str().expect("a path of text"));
        screen.press(KeyCode::Enter);
        let shown = screen.answered().await;
        assert!(shown.contains("1000 objects downloaded, "), "{shown}");
        for at in &of {
            let path = posters::path(*at);
            let bytes = std::fs::read(target.join(path.strip_prefix(&genre).expect("of the genre")));
            assert!(bytes.expect("the poster's file") == vec![0x5a; posters::size(*at) as usize], "{path} differs");
        }
        // and so does the delete, which says that it will
        screen.keys("d");
        let shown = screen.drawn();
        assert!(shown.contains(&format!("everything under {genre} is deleted")), "{shown}");
        screen.press(KeyCode::Enter);
        let shown = screen.answered().await;
        assert!(shown.contains("1000 objects deleted, "), "{shown}");
        assert!(!shown.contains("gone already") && !shown.contains("refused"), "{shown}");
        let stay = (0..posters::POSTERS).map(posters::path).filter(|path| !path.starts_with(&genre));
        assert!(listed(&shoal).await == stay.collect(), "what is left is not every other poster");
        // the rest of the tab's own listing brings none of them back
        screen.app.tabs.tabs[0].bucket_pause = u64::MAX;
        while screen.tree().state != ListingState::Done {
            screen.keys("m");
            screen.answered().await;
        }
        assert_eq!(screen.tree().totals().0, posters::POSTERS - 1_000);
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}
