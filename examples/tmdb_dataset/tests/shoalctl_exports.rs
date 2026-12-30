//! Rows, a total and a whole bucket's listing exported in shoalctl, on a standalone node
//!
//! What is left by an export that is refused or cancelled, and how much of one is held, is tested over a stub node in shoalctl's
//! own tests. This is that what a node was given is what the files hold, in each format.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use serde_json::{Value, json};
use shoal::client::Shoal;
use shoal::shared::queries::parser::ParsedWrite;
use shoal::traits::QuerySupport;
use shoal::{FileSystem, PersistentUnsortedTable, ShoalPool, ShoalUnsortedTable};
use shoalctl::app::App;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::{Tmdb, TmdbClient};

mod posters;

/// How long the node's start and each answer is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// Held by the test whose node is running, since each takes whole cores
static ALONE: Mutex<()> = Mutex::new(());

/// How many movies are put
const MOVIES: u64 = 500;

/// How many days a sensor is read for, more than an ordered scan is asked for at a time
const DAYS: u32 = 1_200;

/// A sensor's reading of a day, kept in the days' order
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "SensorDb", spread = 1)]
pub struct Reading {
    /// The sensor, which places its partitions
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders them
    #[shoal(partition, order)]
    pub day: u32,
    /// What it read, which an entry covers
    #[shoal(cover)]
    pub value: i64,
}

/// A schema of a table with an order, which the dataset's have none of
#[shoal::db]
pub struct SensorDb {
    /// The only table in this schema
    pub reading: PersistentUnsortedTable<Reading, FileSystem>,
}

/// A UI typed into and drawn in memory
struct Screen<S: QuerySupport + Send + Sync> {
    /// The UI
    app: App<S>,
    /// What it is drawn on
    terminal: Terminal<TestBackend>,
}

impl<S: QuerySupport + Sync + Send> Screen<S>
where
    S::TableNames: Send,
    S::QueryKinds: Send,
    S::ResponseKinds: Send,
    for<'a> <S::ResponseKinds as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            rkyv::rancor::Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    <S::ResponseKinds as Archive>::Archived:
        Send + rkyv::Deserialize<S::ResponseKinds, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    /// Press a key
    ///
    /// # Arguments
    ///
    /// * `code` - The key
    fn press(&mut self, code: KeyCode) {
        self.app.handle_event(Event::Key(KeyEvent::new(code, KeyModifiers::NONE)));
    }

    /// Handle what is posted until neither the tab nor an export waits for anything more
    async fn answered(&mut self) {
        let answered = async {
            while self.app.tabs.tabs[0].elapsed().is_some() || self.app.transfers.running() > 0 {
                self.app.step(&mut self.terminal).await.expect("failed to draw");
            }
        };
        tokio::time::timeout(PATIENCE, answered).await.expect("the node never answered");
    }

    /// Run a statement, export what it answers, and hand back the file
    ///
    /// # Arguments
    ///
    /// * `statement` - The statement
    /// * `target` - Where to
    /// * `says` - What the export's line says once it ended
    async fn export(&mut self, statement: &str, target: &Path, says: &str) -> String {
        self.app.query_focused = true;
        self.app.tabs.clear_query();
        statement.chars().for_each(|key| self.press(KeyCode::Char(key)));
        self.app.tabs.tabs[0].completion.close();
        self.press(KeyCode::Enter);
        self.app.query_focused = false;
        self.answered().await;
        self.press(KeyCode::Char('E'));
        // in place of the path that is offered
        (0..200).for_each(|_| self.press(KeyCode::Backspace));
        target.to_str().expect("a path of text").chars().for_each(|key| self.press(KeyCode::Char(key)));
        self.press(KeyCode::Enter);
        self.answered().await;
        self.terminal.draw(|frame| self.app.render(frame)).expect("failed to draw");
        let buffer = self.terminal.backend().buffer();
        let shown: String = (0..buffer.area.height)
            .map(|y| (0..buffer.area.width).map(|x| buffer[(x, y)].symbol()).collect::<String>() + "\n")
            .collect();
        assert!(shown.contains(says), "{statement}:\n{shown}");
        std::fs::read_to_string(target).expect("the file")
    }
}

/// What a movie's overview is: a comma, a quote and a line's end in it
///
/// # Arguments
///
/// * `id` - The movie's id
fn overview(id: u64) -> String {
    format!("movie {id}, \"a heist\"\nin 'two' lines")
}

/// The genres of a movie, some with none
///
/// # Arguments
///
/// * `id` - The movie's id
fn genres(id: u64) -> Vec<&'static str> {
    ["Crime, Drama", "Thriller"].into_iter().take((id % 3) as usize).collect()
}

/// Every movie is in the file of each format as it was put, and so are a total and every path of a bucket
#[test]
fn what_is_exported_is_what_was_put() {
    let _alone = ALONE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let out = TempDir::new().expect("a directory for the files");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<TmdbClient>::new(&addr).await.expect("failed to connect"));
        posters::fill(&shoal).await;
        for id in 0..MOVIES {
            let genres: Vec<String> = genres(id).iter().map(|genre| format!("'{genre}'")).collect();
            let statement = format!(
                "INSERT INTO Movie (id, title, vote_average, vote_count, status, release_date, revenue, runtime, adult, \
                 backdrop_path, budget, homepage, imdb_id, original_language, original_title, overview, popularity, \
                 poster_path, tagline, genres, production_companies, production_countries, spoken_languages, keywords) \
                 VALUES ({id}, 'Heist {id}', 7.5, {id}, 'Released', '2001-12-07', 0, 116, {}, '', 0, '', '', 'en', '', \
                 '{}', 0.25, '', '', [{}], [], [], [], [])",
                id % 2 == 0,
                overview(id).replace('\'', "''"),
                genres.join(", ")
            );
            let parsed = ParsedWrite::new(&statement).expect("a write");
            shoal.send_one(TmdbClient::bind_write(&parsed).expect("the write binds")).await.expect("the movie is put");
        }
        let terminal = Terminal::new(TestBackend::new(170, 50)).expect("a terminal in memory");
        let mut screen = Screen { app: App::new(shoal.clone()), terminal };
        // the two of JSON hold each value with its kind
        let expected: BTreeMap<u64, Value> = (0..MOVIES)
            .map(|id| (id, json!([format!("Heist {id}"), 7.5, id, id % 2 == 0, overview(id), genres(id)])))
            .collect();
        let read = |rows: Vec<Value>| -> BTreeMap<u64, Value> {
            assert_eq!(rows.len() as u64, MOVIES, "a movie is missing or there twice");
            rows.iter()
                .map(|row| {
                    let fields = ["title", "vote_average", "vote_count", "adult", "overview", "genres"];
                    (row["id"].as_u64().expect("an id"), fields.iter().map(|field| row[field].clone()).collect())
                })
                .collect()
        };
        let file = screen.export("SCAN Movie", &out.path().join("movies.ndjson"), "500 rows exported").await;
        let lines = file.lines().map(|line| serde_json::from_str(line).expect("an object a line")).collect();
        assert_eq!(read(lines), expected);
        let file = screen.export("SCAN Movie", &out.path().join("movies.json"), "500 rows exported").await;
        assert_eq!(read(serde_json::from_str(&file).expect("an array of objects")), expected);
        // and CSV as text, a list as its JSON
        let file = screen.export("SCAN Movie", &out.path().join("movies.csv"), "500 rows exported").await;
        let mut reader = csv::Reader::from_reader(file.as_bytes());
        let rows: Vec<BTreeMap<String, String>> = reader.deserialize().map(|row| row.expect("a row")).collect();
        assert_eq!(rows.len() as u64, MOVIES);
        for row in rows {
            let id: u64 = row["id"].parse().expect("an id");
            assert_eq!((row["overview"].clone(), row["adult"].clone()), (overview(id), (id % 2 == 0).to_string()));
            assert_eq!(serde_json::from_str::<Vec<String>>(&row["genres"]).expect("a list"), genres(id));
        }
        // one row and a total
        let file = screen.export("SELECT * FROM Movie WHERE id = 7", &out.path().join("one.ndjson"), "1 row exported").await;
        assert_eq!(serde_json::from_str::<Value>(&file).expect("one object")["overview"], overview(7));
        let file = screen.export("SCAN COUNT(*) FROM Movie", &out.path().join("total.csv"), "1 row exported").await;
        assert_eq!(file, "COUNT(*)\n500\n");
        let total = "SELECT COUNT(*) FROM Movie WHERE id IN (1, 2, 3, 9999)";
        let file = screen.export(total, &out.path().join("some.csv"), "1 row exported").await;
        assert_eq!(file, "COUNT(*)\n3\n");
        // a bucket's tree is its whole listing, from inside whichever directory
        let file = screen.export("LIST Posters", &out.path().join("posters.csv"), "10,000 rows exported").await;
        let mut reader = csv::Reader::from_reader(file.as_bytes());
        let mut paths: Vec<String> = reader.records().map(|row| row.expect("a row")[0].to_owned()).collect();
        paths.sort();
        let mut put: Vec<String> = (0..posters::POSTERS).map(posters::path).collect();
        put.sort();
        assert!(paths == put, "the paths are not those put");
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}

/// An ordered scan is written in its order, past the first of the pages it is asked for in
///
/// Both of this binary's tests run a node, so this one waits for the other's by taking a lock.
#[test]
fn an_ordered_scan_is_written_in_its_order() {
    let _alone = ALONE.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let out = TempDir::new().expect("a directory for the file");
    // this schema has no bucket to bind
    let mut conf = posters::conf(dir.path());
    conf.storage.buckets.clear();
    let mut pool = ShoalPool::<SensorDb>::start(conf).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let runtime = tokio::runtime::Runtime::new().expect("a runtime for the UI");
    runtime.block_on(async {
        let shoal = Arc::new(Shoal::<SensorDbClient>::new(&addr).await.expect("failed to connect"));
        for sensor in [7, 8] {
            let mut queries = shoal.query();
            for day in 0..DAYS {
                queries = queries.add(Reading { sensor, day, value: -i64::from(day) });
            }
            shoal.exec(queries).await.expect("the readings are put");
        }
        let terminal = Terminal::new(TestBackend::new(170, 50)).expect("a terminal in memory");
        let mut screen = Screen { app: App::new(shoal), terminal };
        let path = out.path().join("readings.csv");
        let file = screen.export("SCAN Reading UNDER sensor = 7 ROWS", &path, "1,200 rows exported").await;
        let expected: String = (0..DAYS).map(|day| format!("7,{day},{}\n", -i64::from(day))).collect();
        assert_eq!(file, format!("sensor,day,value\n{expected}"));
    });
    // the client goes before its node does
    drop(runtime);
    pool.exit().expect("the node stopped");
}
