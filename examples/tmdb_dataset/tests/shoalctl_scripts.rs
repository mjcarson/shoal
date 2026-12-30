//! Statements run by the loader's own `tui -e` and `tui -f`, as a shell would run them, on a standalone node
//!
//! Where a script stops, and what each of its failures says, is tested over a stub node in shoalctl's own tests. This is that
//! what a script writes is on the node, that what it reads back is what was written, and that a statement the node refuses ends it.

use shoal::ShoalPool;
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Output, Stdio};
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
    // a total of some by their keys, of those that are there (F195)
    let ran = tui(home.path(), &addr, &["-e", "SELECT COUNT(*), SUM(vote_count) FROM Movie WHERE id IN (7, 8, 9, 100000)"]);
    assert!(ran.status.success(), "{}", text(&ran.stderr));
    assert_eq!(text(&ran.stdout), "COUNT(*),SUM(vote_count)\n3,24\n");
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

/// Open the loader's `tui` in a terminal, press `q` once it draws, and return what it wrote and whether it ended well
///
/// # Arguments
///
/// * `home` - A home with no config of the user's in it, which is the working directory too
/// * `args` - The arguments after `tui`
fn opened(home: &Path, args: &str) -> (String, bool) {
    let program = env!("CARGO_BIN_EXE_tmdb-dataset-loader");
    // util-linux's `script` is a terminal for whatever it runs, and ends as that did; one that never leaves is stopped
    let mut command = Command::new("script");
    command.args(["-qec", &format!("stty rows 40 cols 120; exec timeout --foreground 30 '{program}' tui {args}"), "/dev/null"]);
    command.envs(["HOME", "XDG_CONFIG_HOME", "XDG_STATE_HOME"].map(|name| (name, home))).env("TERM", "xterm-256color");
    let command = command.current_dir(home).stdin(Stdio::piped()).stdout(Stdio::piped());
    let mut child = command.spawn().expect("util-linux's script runs");
    let mut keys = child.stdin.take().expect("its keys");
    let mut screen = child.stdout.take().expect("its screen");
    let mut wrote = Vec::new();
    let mut some = [0u8; 4096];
    // until it exits, which it does once its status bar is drawn and it is told to
    while let Ok(read @ 1..) = screen.read(&mut some) {
        let before = wrote.len();
        wrote.extend_from_slice(&some[..read]);
        let drawn = |wrote: &[u8]| wrote.windows(6).any(|part| part == b"NORMAL" || part == b"INSERT");
        if drawn(&wrote) && !drawn(&wrote[..before]) {
            // out of the query box first, where a `q` would only be typed: one escape closes its menu, and the next leaves it
            for key in [b"\x1b", b"\x1b", b"q"] {
                std::thread::sleep(Duration::from_millis(300));
                keys.write_all(key).expect("a key");
            }
        }
    }
    let ended = child.wait().expect("it ended");
    (String::from_utf8_lossy(&wrote).into_owned(), ended.success())
}

/// The UI opens on a node named by its address where no project and no config names an inventory (item 555)
#[test]
fn the_ui_opens_where_nothing_names_an_inventory() {
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let home = TempDir::new().expect("a home");
    let mut pool = ShoalPool::<Tmdb>::start(posters::conf(dir.path())).expect("the node started");
    let addr = pool.ready(PATIENCE).expect("the node is ready").to_string();
    let (wrote, well) = opened(home.path(), &format!("--addr {addr}"));
    assert!(well && !wrote.contains("Error"), "{wrote}");
    pool.exit().expect("the node stopped");
}

/// And on the default address, with nothing named at all
///
/// That port is fixed, so where something has it already this says so and tests nothing.
#[test]
fn the_ui_opens_on_the_default_address() {
    if std::net::TcpListener::bind("127.0.0.1:12000").is_err() {
        eprintln!("SKIPPING the_ui_opens_on_the_default_address: port 12000 is taken");
        return;
    }
    let dir = TempDir::new_in(env!("CARGO_TARGET_TMPDIR")).expect("a directory for the node");
    let home = TempDir::new().expect("a home");
    let mut conf = posters::conf(dir.path());
    conf.networking = conf.networking.port(12000);
    let mut pool = ShoalPool::<Tmdb>::start(conf).expect("the node started");
    pool.ready(PATIENCE).expect("the node is ready");
    let (wrote, well) = opened(home.path(), "");
    assert!(well && !wrote.contains("Error"), "{wrote}");
    pool.exit().expect("the node stopped");
}
