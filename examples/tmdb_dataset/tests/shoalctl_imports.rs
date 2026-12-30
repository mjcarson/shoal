//! Files imported by the loader's own `tui -e`, as a shell would run it, on a standalone node
//!
//! What becomes of each row a node refuses is tested over a stub node in shoalctl's own tests. This is that every row of a long file
//! is on the node, and that what an export wrote is read back as the rows it was of, in each format.

use shoal::ShoalPool;
use std::fmt::Write;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tmdb_dataset::Tmdb;

mod posters;

/// How long the node's start is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// Held by the test whose node is running, since each takes whole cores
static ALONE: Mutex<()> = Mutex::new(());

/// How many rows the long file has
const ROWS: u64 = 100_000;

/// How many movies are exported and imported again
const MOVIES: u64 = 60;

/// Run the loader's `tui` with these arguments, as a command that has to succeed
///
/// # Arguments
///
/// * `home` - A home with no config of the user's in it
/// * `addr` - The node
/// * `args` - The arguments after `tui`
fn tui(home: &Path, addr: &str, args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tmdb-dataset-loader"));
    command.args(["tui", "--addr", addr]).args(args);
    command.envs(["HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"].map(|name| (name, home)));
    let ran = command.current_dir(home).output().expect("the loader runs");
    assert!(ran.status.success(), "{args:?}: {}", String::from_utf8_lossy(&ran.stderr));
    ran
}

/// A file of a hundred thousand rows is imported whole, and the node counts as many
#[test]
fn a_hundred_thousand_rows_are_imported_and_counted() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let home = TempDir::new().expect("a home");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    // a thousand keywords of a hundred movies each
    let mut text = String::from("keyword,order,title,id\n");
    for id in 0..ROWS {
        writeln!(text, "keyword {},{id:08},\"Heist, {id}\",{id}", id % 1_000).expect("a string is written");
    }
    std::fs::write(home.path().join("keywords.csv"), text).expect("a file");
    let began = Instant::now();
    let ran = tui(home.path(), &addr, &["-e", "IMPORT keywords.csv INTO MovieByKeyword IF NOT EXISTS"]);
    println!("{ROWS} rows were checked and imported in {:?}", began.elapsed());
    assert_eq!(String::from_utf8_lossy(&ran.stderr), "imported 100,000 rows into MovieByKeyword\n");
    // counted by the node, and one partition read back by its rows
    let ran = tui(home.path(), &addr, &["-e", "SCAN COUNT(*) FROM MovieByKeyword"]);
    assert_eq!(String::from_utf8_lossy(&ran.stdout), format!("COUNT(*)\n{ROWS}\n"));
    let ran = tui(home.path(), &addr, &["-e", "SELECT * FROM MovieByKeyword WHERE keyword = 'keyword 7'"]);
    let ids: Vec<u64> = csv::Reader::from_reader(&ran.stdout[..])
        .records()
        .map(|row| row.expect("a row")[3].parse().expect("an id"))
        .collect();
    assert_eq!(ids, (0..100).map(|at| at * 1_000 + 7).collect::<Vec<_>>());
    pool.exit().expect("the node stopped");
}

/// What a scan is exported as, in any format, is imported as the rows it was of
#[test]
fn an_export_is_imported_as_the_same_rows() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let home = TempDir::new().expect("a home");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    // text that a careless reader would take for something else: a number, a list, quotes, a line's end and nothing at all
    let texts = ["1917", "[Rec]", "true", "null", "\"quoted\", é", "two\nlines", "", " 42 ", "NaN"];
    let movie = |id: u64| {
        let text = texts[id as usize % texts.len()];
        serde_json::json!({
            "id": id, "title": text, "vote_average": id as f64 / 7.0, "vote_count": u64::MAX - id, "status": "Released",
            "release_date": "2001-12-07", "revenue": 0, "runtime": 116, "adult": id % 2 == 0, "backdrop_path": text,
            "budget": 0, "homepage": "", "imdb_id": "", "original_language": "en", "original_title": text, "overview": text,
            "popularity": 0.1, "poster_path": "", "tagline": text, "genres": [text, "Crime"], "production_companies": [],
            "production_countries": [], "spoken_languages": [], "keywords": [text],
        })
        .to_string()
    };
    std::fs::write(home.path().join("first.ndjson"), (0..MOVIES).map(movie).collect::<Vec<_>>().join("\n")).expect("a file");
    tui(home.path(), &addr, &["-e", "IMPORT first.ndjson INTO Movie IF NOT EXISTS"]);
    // the rows as a scan writes them, in an order of their own
    let scanned = || {
        let ran = tui(home.path(), &addr, &["-e", "SCAN Movie", "--format", "ndjson"]);
        let mut rows: Vec<String> = String::from_utf8(ran.stdout).expect("text").lines().map(str::to_owned).collect();
        rows.sort_unstable();
        rows
    };
    let first = scanned();
    assert_eq!(first.len() as u64, MOVIES);
    let deletes: String = (0..MOVIES).map(|id| format!("DELETE FROM Movie WHERE id = {id};")).collect();
    for format in ["csv", "json", "ndjson"] {
        let exported = tui(home.path(), &addr, &["-e", "SCAN Movie", "--format", format]).stdout;
        std::fs::write(home.path().join(format!("movies.{format}")), exported).expect("a file");
        // every row is gone before it is put again
        tui(home.path(), &addr, &["-e", &deletes]);
        assert!(scanned().is_empty(), "{format}");
        tui(home.path(), &addr, &["-e", &format!("IMPORT movies.{format} INTO Movie IF NOT EXISTS")]);
        assert_eq!(scanned(), first, "{format}");
    }
    pool.exit().expect("the node stopped");
}
