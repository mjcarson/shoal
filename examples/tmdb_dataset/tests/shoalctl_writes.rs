//! SHQL's writes typed into shoalctl's query box, applied by a standalone node and read back from it
//! ([F172](../../../docs/src/features/shql-writes.md))
//!
//! The binder is tested with no engine in `shoal-client-check`, and what the box sends in shoalctl's own tests.
//! This is the two of them against a node, over the dataset's own tables: a row of twenty-four fields, five of
//! them lists, and a sorted one.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoal::ShoalPool;
use shoal::client::Shoal;
use shoal::server::conf::{Conf, DefaultStorageSettings, Networking, Resources, Storage};
use shoal::shared::pools::{PoolSpec, Redundancy};
use shoal::storage::fs::conf::{
    FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
};
use shoalctl::app::App;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::{Tmdb, TmdbClient};

/// How long the node's start and each answer is waited for
const PATIENCE: Duration = Duration::from_secs(30);

/// A row of every field [`tmdb_dataset::Movie`] has, its lists written as lists
const INSERT_MOVIE: &str = "INSERT INTO Movie (id, title, vote_average, vote_count, status, release_date, revenue, \
     runtime, adult, backdrop_path, budget, homepage, imdb_id, original_language, original_title, overview, \
     popularity, poster_path, tagline, genres, production_companies, production_countries, spoken_languages, \
     keywords) VALUES (161, 'Ocean''s Eleven', 7.4, 11000, 'Released', '2001-12-07', 450717150, 116, false, '', \
     85000000, '', 'tt0240772', 'en', 'Ocean''s Eleven', 'A heist', 50.0, '', '', ['Thriller', 'Crime'], [], \
     ['United States of America'], ['English'], ['heist', 'las vegas, nevada'])";

/// The config of a standalone node of two shards on whatever port is free
///
/// # Arguments
///
/// * `dir` - Where it keeps its files
fn conf(dir: &TempDir) -> Conf {
    // both of the table storage's paths under the test's own directory
    let filesystem = FileSystemTableConf::default()
        .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir.path()))
        .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir.path()));
    // the schema's bucket has to be bound to a pool for the node to start
    let storage = Storage::default()
        .default_settings(DefaultStorageSettings::default().filesystem(filesystem))
        .pool("local", PoolSpec::new("ssd", Redundancy::Replicas(1)))
        .bind("Posters", "local");
    let resources = Resources::default()
        .cores(2)
        .memory("100MiB")
        .expect("a memory limit");
    Conf::default()
        .resources(resources)
        .networking(Networking::default().port(0))
        .storage(storage)
}

/// A UI typed into and drawn in memory
struct Screen {
    /// The UI
    app: App<TmdbClient>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
}

impl Screen {
    /// Type a statement into the query box in place of what it holds, and put its menu away
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    fn type_line(&mut self, statement: &str) {
        self.app.tabs.clear_query();
        for c in statement.chars() {
            self.press(KeyCode::Char(c));
        }
        self.app.tabs.tabs[0].completion.close();
    }

    /// Press a key
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    fn press(&mut self, code: KeyCode) {
        self.app
            .handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
    }

    /// Run the UI until what it runs has answered, and hand back what it then shows
    async fn answered(&mut self) -> String {
        tokio::time::timeout(PATIENCE, async {
            while self.app.tabs.tabs[0].waiting().is_some() {
                self.app
                    .step(&mut self.terminal)
                    .await
                    .expect("failed to draw");
            }
        })
        .await
        .expect("the node never answered");
        self.drawn()
    }

    /// Draw the UI, and hand back its screen, a line a row
    fn drawn(&mut self) -> String {
        self.terminal
            .draw(|frame| self.app.render(frame))
            .expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        (0..buffer.area.height)
            .map(|y| {
                (0..buffer.area.width)
                    .map(|x| buffer[(x, y)].symbol())
                    .collect::<String>()
                    + "\n"
            })
            .collect()
    }

    /// Enter a write and send it, holding that its first enter only previews it
    ///
    /// # Arguments
    ///
    /// * `statement` - The write
    async fn write(&mut self, statement: &str) -> String {
        self.type_line(statement);
        self.press(KeyCode::Enter);
        let tab = &self.app.tabs.tabs[0];
        assert!(
            tab.preview.is_some(),
            "'{statement}' was not previewed: {:?}",
            tab.error
        );
        assert!(
            tab.waiting().is_none(),
            "'{statement}' was sent by its first enter"
        );
        self.press(KeyCode::Enter);
        assert!(
            self.app.tabs.tabs[0].waiting().is_some(),
            "'{statement}' was not sent by its second"
        );
        self.answered().await
    }

    /// Run a read, and hand back what it shows
    ///
    /// # Arguments
    ///
    /// * `statement` - The read
    async fn read(&mut self, statement: &str) -> String {
        self.type_line(statement);
        self.press(KeyCode::Enter);
        self.answered().await
    }
}

/// Each write typed into the query box is applied by a node and read back, in both kinds of table, and a write to
/// a row that is not there says so
#[test]
fn a_write_in_the_query_box_is_read_back() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<Tmdb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect");
        let mut screen = Screen {
            app: App::new(Arc::new(shoal)),
            // wide enough for every column of a movie to be drawn
            terminal: Terminal::new(TestBackend::new(1000, 30)).expect("a terminal in memory"),
        };
        // a row of lists by its text
        let shown = screen.write(INSERT_MOVIE).await;
        assert!(shown.contains("inserted one row into Movie"), "{shown}");
        let shown = screen.read("SELECT * FROM Movie WHERE id = 161").await;
        for held in ["Ocean's Eleven", "A heist", "7.4", "Thriller", "Crime", "las vegas, nevada"] {
            assert!(shown.contains(held), "the row lacks '{held}': {shown}");
        }
        // its one update field, the rest of the row left as it was
        let shown = screen.write("UPDATE Movie SET overview = 'Eleven''s a crowd' WHERE id = 161").await;
        assert!(shown.contains("updated one row of Movie"), "{shown}");
        let shown = screen.read("SELECT * FROM Movie WHERE id = 161").await;
        assert!(shown.contains("Eleven's a crowd") && shown.contains("Thriller"), "{shown}");
        assert!(!shown.contains("A heist"), "{shown}");
        // and the row taken out, after which neither write finds it
        let shown = screen.write("DELETE FROM Movie WHERE id = 161").await;
        assert!(shown.contains("deleted one row of Movie"), "{shown}");
        let shown = screen.read("SELECT * FROM Movie WHERE id = 161").await;
        assert!(!shown.contains("Eleven's a crowd"), "{shown}");
        for (gone, kind) in [
            ("UPDATE Movie SET overview = 'x' WHERE id = 161", "update"),
            ("DELETE FROM Movie WHERE id = 161", "delete"),
        ] {
            let shown = screen.write(gone).await;
            let says = format!("no row of Movie has this key, so the {kind} did nothing");
            assert!(shown.contains(&says), "{shown}");
        }
        // a sorted table's row is found by its partition and sort keys together
        let sorted = |title: &str| {
            format!("INSERT INTO MovieByKeyword (keyword, order, title, id) VALUES ('heist', '{title}', '{title}', 1)")
        };
        for title in ["Heat", "Ronin"] {
            screen.write(&sorted(title)).await;
        }
        let shown = screen.write("DELETE FROM MovieByKeyword WHERE keyword = 'heist' AND order = 'Heat'").await;
        assert!(shown.contains("deleted one row of MovieByKeyword"), "{shown}");
        let shown = screen.read("SELECT * FROM MovieByKeyword WHERE keyword = 'heist'").await;
        assert!(shown.contains("Ronin") && !shown.contains("Heat"), "{shown}");
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// A write whose condition does not hold is refused by the name of what was found and changes nothing, and one
/// whose condition holds is applied ([F173](../../../docs/src/features/shql-conditions.md))
#[test]
fn each_refusal_is_shown_by_name() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let mut pool = ShoalPool::<Tmdb>::start(conf(&dir)).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect");
        let mut screen = Screen {
            app: App::new(Arc::new(shoal)),
            // wide enough for every column of a movie to be drawn
            terminal: Terminal::new(TestBackend::new(1000, 30)).expect("a terminal in memory"),
        };
        let read = "SELECT * FROM Movie WHERE id = 161";
        let (heist, crowd) = ("title = 'Ocean''s Eleven'", "title = 'Ocean''s Twelve'");
        // neither an update nor a delete finds the row before it is there
        for (write, kind) in [
            (format!("UPDATE Movie SET overview = 'x' WHERE id = 161 IF {heist}"), "update"),
            (format!("DELETE FROM Movie WHERE id = 161 IF {heist}"), "delete"),
        ] {
            let shown = screen.write(&write).await;
            assert!(shown.contains(&format!("the {kind} was refused, RowMissing:")), "{shown}");
        }
        // an insert goes in only the first time
        let shown = screen.write(&format!("{INSERT_MOVIE} IF NOT EXISTS")).await;
        assert!(shown.contains("inserted one row into Movie"), "{shown}");
        let again = INSERT_MOVIE.replace("A heist", "Another heist");
        let shown = screen.write(&format!("{again} IF NOT EXISTS")).await;
        assert!(shown.contains("the insert was refused, RowExists:"), "{shown}");
        // a row that is not as expected is neither updated nor deleted
        for (write, kind) in [
            (format!("UPDATE Movie SET overview = 'x' WHERE id = 161 IF {crowd}"), "update"),
            (format!("DELETE FROM Movie WHERE id = 161 IF {crowd}"), "delete"),
        ] {
            let shown = screen.write(&write).await;
            assert!(shown.contains(&format!("the {kind} was refused, RowMismatch:")), "{shown}");
        }
        // so the row is still the one first put in
        let shown = screen.read(read).await;
        assert!(shown.contains("A heist") && !shown.contains("Another heist"), "{shown}");
        // and one that is as expected is updated, then deleted
        let shown = screen.write(&format!("UPDATE Movie SET overview = 'A crowd' WHERE id = 161 IF {heist}")).await;
        assert!(shown.contains("updated one row of Movie"), "{shown}");
        assert!(screen.read(read).await.contains("A crowd"));
        let shown = screen.write(&format!("DELETE FROM Movie WHERE id = 161 IF {heist}")).await;
        assert!(shown.contains("deleted one row of Movie"), "{shown}");
        assert!(!screen.read(read).await.contains("A crowd"));
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}
