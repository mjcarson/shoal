//! Statements run by the loader's own `tui -e` and `tui -f`, as a shell would run them, on a standalone node
//!
//! Where a script stops, and what each of its failures says, is tested over a stub node in shoalctl's own tests. This is that
//! what a script writes is on the node, that what it reads back is what was written, and that a statement the node refuses ends it.

use shoal::ShoalPool;
use std::path::Path;
use std::process::{Command, Output};
use std::time::Duration;
use tempfile::TempDir;
use tmdb_dataset::Tmdb;

mod posters;

/// How long the node's start is waited for
const PATIENCE: Duration = Duration::from_secs(60);

/// How many movies the script puts, more than a scan reads in one page
const MOVIES: u64 = 300;

/// An `INSERT` of a movie nothing may have the id of yet
///
/// # Arguments
///
/// * `id` - Its id
fn insert(id: u64) -> String {
    format!(
        "INSERT INTO Movie (id, title, vote_average, vote_count, status, release_date, revenue, runtime, adult, \
         backdrop_path, budget, homepage, imdb_id, original_language, original_title, overview, popularity, poster_path, \
         tagline, genres, production_companies, production_countries, spoken_languages, keywords)\n\
         VALUES ({id}, 'Heist; {id}', 7.5, {id}, 'Released', '2001-12-07', 0, 116, true, '', 0, '', '', 'en', '', \
         'it''s -- one', 0.25, '', '', ['Crime'], [], [], [], [])\nIF NOT EXISTS;\n"
    )
}

/// Run the loader's `tui` with these arguments, as a command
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
    command.current_dir(home).output().expect("the loader runs")
}

/// A stream as text
///
/// # Arguments
///
/// * `bytes` - What was written to it
fn text(bytes: &[u8]) -> &str {
    std::str::from_utf8(bytes).expect("text")
}

/// What a file of statements writes is read back by `-e`, and the same file run again stops at its first statement
#[test]
fn a_script_writes_and_reads_a_node() {
    // a directory on a real filesystem, since direct IO is off on a tmpfs
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let home = TempDir::new().expect("a home");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    // the writes, then a total of them, a comment over it
    let path = home.path().join("movies.shql");
    let inserts: String = (0..MOVIES).map(insert).collect();
    std::fs::write(&path, format!("{inserts}-- it's how many there are\nSCAN COUNT(*) FROM Movie;\n")).expect("a file");
    let path = path.to_str().expect("a path of text");
    let ran = tui(home.path(), &addr, &["-f", path]);
    assert!(ran.status.success(), "{}", text(&ran.stderr));
    assert_eq!(text(&ran.stdout), format!("COUNT(*)\n{MOVIES}\n"));
    assert_eq!(text(&ran.stderr), "inserted one row into Movie\n".repeat(MOVIES as usize));
    // one row by its key, then every row
    let ran = tui(home.path(), &addr, &["-e", "SELECT * FROM Movie WHERE id = 7", "--format", "ndjson"]);
    let row: serde_json::Value = serde_json::from_slice(&ran.stdout).expect("one object");
    assert_eq!((&row["title"], &row["overview"]), (&"Heist; 7".into(), &"it's -- one".into()));
    let ran = tui(home.path(), &addr, &["-e", "SCAN Movie"]);
    assert!(ran.status.success(), "{}", text(&ran.stderr));
    let mut ids: Vec<u64> = csv::Reader::from_reader(&ran.stdout[..])
        .records()
        .map(|row| row.expect("a row")[0].parse().expect("an id"))
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, (0..MOVIES).collect::<Vec<_>>());
    // run again, its first insert is refused by the node, and nothing after it is sent
    let ran = tui(home.path(), &addr, &["-f", path]);
    assert_eq!((ran.status.code(), text(&ran.stdout)), (Some(1), ""));
    assert!(text(&ran.stderr).starts_with(&format!("{path}:1: the insert was refused, RowExists")), "{}", text(&ran.stderr));
    pool.exit().expect("the node stopped");
}
