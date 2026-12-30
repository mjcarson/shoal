//! A table's largest and busiest partitions shown by shoalctl, and one opened from its row, on a standalone node
//! ([F193](../../../docs/src/features/hot-partitions.md))
//!
//! What a node says of its partitions is tested in shoal's own tests. This is that the statement's rows are drawn as
//! any other's are, read on from, and written by a script.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::Shoal;
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use shoalctl::script::{self, Output, Script, Shown};
use shoalctl::session::{Reads, Session};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::{MovieRelease, Tmdb, TmdbClient};

mod posters;

/// How long the node's start, and each thing a UI is to say, is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// How many releases the node is given
const RELEASES: u64 = 40;

/// The release whose title is ten times as long as any other's
const LARGE: u64 = 23;

/// A UI, and the terminal it is drawn on
struct Screen {
    /// The UI
    app: App<TmdbClient>,
    /// The terminal
    terminal: Terminal<TestBackend>,
}

impl Screen {
    /// Run a statement in the open tab
    ///
    /// # Arguments
    ///
    /// * `query` - The statement
    fn run(&mut self, query: &str) {
        self.app.tabs.get_active_mut().expect("a tab is open").query = query.to_owned();
        self.app.perform(shoalctl::keymap::Action::RunQuery);
        self.app.query_focused = false;
    }

    /// Draw the UI, returning its lines
    fn drawn(&mut self) -> String {
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw the UI");
        let buffer = self.terminal.backend().buffer();
        let line = |y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>();
        (0..buffer.area.height).map(line).collect::<Vec<_>>().join("\n")
    }

    /// Handle events until the UI holds some text, returning what it draws then
    ///
    /// # Arguments
    ///
    /// * `text` - The text
    async fn until(&mut self, text: &str) -> String {
        let waiting = async {
            while !self.drawn().contains(text) {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        let waited = tokio::time::timeout(PATIENCE, waiting).await;
        assert!(waited.is_ok(), "`{text}` never came: {}", self.drawn());
        self.drawn()
    }
}

/// What a script wrote, its results apart from what it said
#[derive(Default)]
struct Kept {
    /// Its results
    results: String,
    /// What it said beside them
    said: String,
}

impl Output for Kept {
    /// Keep some of a result
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    async fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.results.push_str(std::str::from_utf8(bytes).expect("text"));
        Ok(())
    }

    /// Keep what was said
    ///
    /// # Arguments
    ///
    /// * `said` - What was
    fn note(&mut self, said: &str) {
        self.said.push_str(said);
    }
}

/// A release, its title as long as is asked for
///
/// # Arguments
///
/// * `id` - Its id
/// * `long` - How long its title is
fn release(id: u64, long: usize) -> MovieRelease {
    MovieRelease { year: 2001, month: 12, id, title: "t".repeat(long), popularity: 0.5 }
}

/// The largest partition is the first row, which opens as the `SELECT` of its key; a script writes the rows; and a
/// partition that holds no row is said beside them
#[test]
fn a_tables_largest_partition_is_shown_and_opened() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect"));
        for id in 0..RELEASES {
            let long = if id == LARGE { 5000 } else { 500 };
            shoal.send_one(release(id, long)).await.expect("the release is written");
        }
        let mut screen = Screen {
            app: App::new(shoal.clone()),
            terminal: Terminal::new(TestBackend::new(140, 30)).expect("a terminal in memory"),
        };
        screen.run("SHOW LARGEST PARTITIONS OF MovieRelease LIMIT 5");
        let drawn = screen.until("5 rows, its LIMIT was reached").await;
        for heading in ["year", "month", "id", "bytes"] {
            assert!(drawn.contains(heading), "no {heading}: {drawn}");
        }
        // the cursor is on the first row, whose partition is read by its whole key
        for key in ['f', 'p'] {
            screen.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE)));
        }
        let opened = screen.until("tttttttt").await;
        assert!(opened.contains(&format!("SELECT * FROM MovieRelease WHERE year = 2001 AND month = 12 AND id = {LARGE}")), "{opened}");
        // and its rows are counted from one of them, by the same key (F195)
        for key in ['f', 'c'] {
            screen.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::NONE)));
        }
        let counted = screen.until("│ COUNT(*)").await;
        let count = format!("SELECT COUNT(*) FROM MovieRelease WHERE year = 2001 AND month = 12 AND id = {LARGE}");
        assert!(counted.contains(&count) && counted.contains("│1 │        1"), "{counted}");
        // where it would be sent is told of it as of any read
        screen.run(&format!("EXPLAIN {count}"));
        screen.until("Results").await;
        assert!(screen.app.tabs.get_active().expect("a tab").error.is_none(), "{}", screen.drawn());
        // a script writes the same rows, and what they do not say goes beside them
        let session = Session::new(shoal.clone(), Reads::default());
        let statements = "SHOW LARGEST PARTITIONS OF MovieRelease LIMIT 1; SHOW BUSIEST PARTITIONS OF MovieRelease OVER 2s";
        let script = Script::parse::<TmdbClient>(&[("-e".to_owned(), statements.to_owned())], false).expect("it parses");
        let (_asks, stop) = tokio::sync::watch::channel(false);
        let mut kept = Kept::default();
        let querying = async {
            // read until the count is over, and no such release
            loop {
                let missing = TmdbClient::parse("SELECT * FROM MovieRelease WHERE year = 1 AND month = 1 AND id = 1");
                let _ = shoal.send_one(missing.expect("it parses")).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        tokio::select! {
            ran = script::run(&session, &script, Shown::Csv, &mut kept, stop) => assert_eq!(ran, Ok(())),
            () = querying => {}
        }
        let lines: Vec<&str> = kept.results.lines().collect();
        assert_eq!(lines[0], "year,month,id,bytes");
        assert!(lines[1].starts_with(&format!("2001,12,{LARGE},")), "{lines:?}");
        assert_eq!(lines[2], "year,month,id,queries,reads,writes,per_second");
        assert!(lines[3].starts_with(",,,") && lines.len() == 4, "{lines:?}");
        assert!(kept.said.starts_with("1 with no key hold no row: "), "{}", kept.said);
    });
    pool.exit().expect("the node stopped");
}
