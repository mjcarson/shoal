//! A bucket of 10,000 objects in 100 directories walked by directory in shoalctl, on a standalone node
//!
//! What a tree counts, how it is ordered and what its cursor is on are tested with no engine in shoalctl's own tests.
//! This is the same over a listing a node answers.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::Shoal;
use shoalctl::app::App;
use shoalctl::components::{Browser, Chosen, ListingState};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::{Posters, Tmdb, TmdbClient};

mod posters;

use posters::{GENRES, POSTERS, SHELVES};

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

    /// Run a statement, and leave the query box
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    fn run(&mut self, statement: &str) {
        self.app.query_focused = true;
        self.app.tabs.clear_query();
        statement.chars().for_each(|c| self.press(KeyCode::Char(c)));
        self.app.tabs.tabs[0].completion.close();
        self.press(KeyCode::Enter);
        self.app.query_focused = false;
    }

    /// Handle what the listing posts until it waits for nothing more
    async fn answered(&mut self) {
        let answered = async {
            while self.app.tabs.tabs[0].elapsed().is_some() {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, answered).await.expect("the node never answered");
    }

    /// The tree on screen
    fn tree(&self) -> &Browser {
        let tab = &self.app.tabs.tabs[0];
        tab.browser.as_ref().unwrap_or_else(|| panic!("no bucket is browsed: {:?}", tab.error))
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

/// The posters of a shelf, or of a whole genre, by their numbers
///
/// # Arguments
///
/// * `prefix` - What their paths begin with
fn under(prefix: &str) -> Vec<u64> {
    (0..POSTERS).filter(|at| posters::path(*at).starts_with(prefix)).collect()
}

/// Every directory of the bucket is walked into and out of, its count and bytes those of what was put there and its
/// objects each there once; and a listing paused part way reads on to its end at a key
#[test]
fn a_bucket_of_10000_objects_is_walked_by_directory() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect"));
        posters::fill(&shoal).await;
        let terminal = Terminal::new(TestBackend::new(140, 30)).expect("a terminal in memory");
        let mut screen = Screen { app: App::new(shoal.clone()), terminal };
        // the whole listing, read without a key pressed
        screen.run("LIST Posters");
        screen.answered().await;
        let bytes = |of: &[u64]| of.iter().map(|at| posters::size(*at)).sum::<u64>();
        let every: Vec<u64> = (0..POSTERS).collect();
        assert_eq!(screen.tree().state, ListingState::Done);
        assert_eq!(screen.tree().totals(), (POSTERS, bytes(&every)));
        let shown = screen.drawn();
        assert!(shown.contains("10000 objects") && !shown.contains("incomplete"), "{shown}");
        // down into each genre and each of its shelves, and back out to the next
        for genre in 0..GENRES {
            let named = format!("genre-{genre}/");
            let of = under(&named);
            let chosen = Chosen::Directory { path: named.clone(), objects: of.len() as u64, bytes: bytes(&of) };
            assert_eq!(screen.tree().under_cursor(), Some(chosen));
            screen.press(KeyCode::Enter);
            for shelf in 0..SHELVES {
                let shelved = format!("{named}shelf-{shelf}/");
                let of = under(&shelved);
                let chosen = Chosen::Directory { path: shelved.clone(), objects: of.len() as u64, bytes: bytes(&of) };
                assert_eq!(screen.tree().under_cursor(), Some(chosen));
                screen.press(KeyCode::Enter);
                assert_eq!(screen.tree().directory(), shelved);
                // its posters in the order of their names, which is that of their numbers
                for at in &of {
                    let chosen = Chosen::Object { path: posters::path(*at), size: posters::size(*at) };
                    assert_eq!(screen.tree().under_cursor(), Some(chosen));
                    screen.press(KeyCode::Down);
                }
                screen.press(KeyCode::Left);
                screen.press(KeyCode::Down);
            }
            screen.press(KeyCode::Left);
            screen.press(KeyCode::Down);
        }
        // a shelf by size, the largest first
        screen.press(KeyCode::Enter);
        screen.press(KeyCode::Enter);
        screen.press(KeyCode::Char('s'));
        screen.press(KeyCode::Char('s'));
        let shelf = screen.tree().directory();
        let largest = under(&shelf).into_iter().max_by_key(|at| posters::size(*at)).expect("a shelf has posters");
        (0..200).for_each(|_| screen.press(KeyCode::Up));
        let chosen = Chosen::Object { path: posters::path(largest), size: posters::size(largest) };
        assert_eq!(screen.tree().under_cursor(), Some(chosen));
        // an object is what a stat says it is, its times and type drawn
        let stat = shoal.bucket::<Posters>().stat(&posters::path(largest)).await.expect("a stat");
        assert_eq!(stat.size, posters::size(largest));
        let shown = screen.drawn();
        assert!(shown.contains("image/png") && shown.contains(&posters::path(largest)), "{shown}");
        // the same bucket read a part at a time: it stops at its bound, and a key a part reads the rest
        screen.app.tabs.tabs[0].bucket_pause = 4_000;
        screen.run("LIST Posters");
        let mut pauses = 0;
        loop {
            screen.answered().await;
            if screen.tree().state != ListingState::Paused {
                break;
            }
            pauses += 1;
            let (read, _) = screen.tree().totals();
            assert!(read >= pauses * 4_000 && read < POSTERS, "paused at {read}");
            let shown = screen.drawn();
            assert!(shown.contains(&format!("paused at {read} objects, m reads on")), "{shown}");
            screen.press(KeyCode::Char('m'));
        }
        assert_eq!((pauses, screen.tree().state), (2, ListingState::Done));
        assert_eq!(screen.tree().totals(), (POSTERS, bytes(&every)));
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}
