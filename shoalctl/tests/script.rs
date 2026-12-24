//! Tests for statements run from a script: what a command writes and exits with, where a run stops, and a `SOURCE` in the UI
//!
//! A command's streams and its status are a process's, so those tests run themselves again as a child that is one, over a stub node
//! in the parent. The same is done on a node in `examples/tmdb_dataset/tests/shoalctl_scripts.rs`.

mod films;
mod shelf;

use clap::Parser;
use crossterm::event::{Event, KeyCode, KeyModifiers, MouseEvent, MouseEventKind};
use films::{EditDbClient, Film, PATIENCE, QUIET, Session, film};
use shoal::client::Shoal;
use shoalctl::AppEvent;
use shoalctl::app::App;
use shoalctl::cli::{self, Cli};
use shoalctl::guard::Access;
use shoalctl::history::{History, HistoryCap, How, Place};
use shoalctl::keymap::Action;
use shoalctl::script::{self, Failure, Halt, Output, Script, Shown};
use shoalctl::settings::Settings;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use tempfile::TempDir;
use tokio::sync::{Semaphore, watch};

/// Set in the child a test runs itself again as, to the arguments of the command it is
const CHILD: &str = "SHOALCTL_SCRIPT_CHILD";

/// What the child writes before the command begins, since the test harness writes to stdout too
const BEGINS: &str = "=== the command begins ===\n";

/// What parts one argument from the next
const PART: &str = "\u{1f}";

/// What a command came to
struct Came {
    /// Its exit status
    status: Option<i32>,
    /// What it wrote to stdout
    stdout: String,
    /// What it wrote to stderr
    stderr: String,
}

/// Be the command, if this is the child
async fn command() {
    let Ok(args) = std::env::var(CHILD) else { return };
    let cli = Cli::parse_from(std::iter::once("shoalctl").chain(args.split(PART)));
    print!("{BEGINS}");
    std::io::Write::flush(&mut std::io::stdout()).expect("stdout is open");
    cli::run::<EditDbClient>(&cli.project, cli.tui).await.expect("it ran");
    // the harness is given no chance to say that the test passed
    std::process::exit(0);
}

/// Run a test of this file again as a command
///
/// # Arguments
///
/// * `test` - The test
/// * `addr` - The node to connect to
/// * `args` - The command's arguments
/// * `stdin` - What it is given on stdin
async fn shoalctl(test: &str, addr: &str, args: &[&str], stdin: &str) -> Came {
    let home = TempDir::new().expect("a directory");
    let given = home.path().join("stdin");
    std::fs::write(&given, stdin).expect("a file");
    let args = [&["--addr", addr], args].concat().join(PART);
    let mut child = Command::new(std::env::current_exe().expect("this program"));
    child
        .args(["--exact", test, "--nocapture", "--test-threads", "1"])
        .env(CHILD, args)
        // a config or a history of the user's own is none of the test's
        .envs(["XDG_STATE_HOME", "XDG_CONFIG_HOME", "HOME"].map(|name| (name, home.path())))
        .stdin(Stdio::from(std::fs::File::open(&given).expect("the file")));
    // the node is this process's, so waiting for the child must not hold a thread of the runtime
    let ran = tokio::task::spawn_blocking(move || child.output()).await.expect("no panic").expect("it ran");
    let stdout = String::from_utf8(ran.stdout).expect("text");
    let stderr = String::from_utf8(ran.stderr).expect("text");
    let (_, stdout) = stdout.split_once(BEGINS).unwrap_or_else(|| panic!("it never began: {stdout}{stderr}"));
    Came { status: ran.status.code(), stdout: stdout.to_owned(), stderr }
}

/// An `INSERT` of a film
///
/// # Arguments
///
/// * `id` - Its id
/// * `title` - Its title
fn insert(id: u64, title: &str) -> String {
    format!(
        "INSERT INTO Film (id, title, overview, score, tagline, runtime) VALUES ({id}, '{title}', '', 1, null, 90) \
         IF NOT EXISTS"
    )
}

/// The ids of the films a node was asked to insert
///
/// # Arguments
///
/// * `ui` - The session the node is of
fn inserted(ui: &Session) -> Vec<u64> {
    ui.node.asked.lock().unwrap().inserts.iter().map(|(_, film)| film.id).collect()
}

/// A film a statement can name in few digits
///
/// # Arguments
///
/// * `id` - Its id
/// * `title` - Its title
fn numbered(id: u64, title: &str) -> Film {
    Film { id, ..film(0, title) }
}

/// Write a script, handing back its path
///
/// # Arguments
///
/// * `dir` - The directory it goes in
/// * `text` - The script
fn file(dir: &TempDir, text: &str) -> PathBuf {
    let path = dir.path().join("films.shql");
    std::fs::write(&path, text).expect("a file");
    path
}

/// `-e` with a `SELECT` writes its rows as CSV where stdout is no terminal, nothing else, and exits 0
#[tokio::test(flavor = "multi_thread")]
async fn a_select_is_written_as_csv() {
    command().await;
    let test = "a_select_is_written_as_csv";
    let film = Film { tagline: None, ..numbered(7, "Dune, \"part\" two") };
    let ui = Session::over(&[], vec![film], true).await;
    let addr = ui.addr.as_str();
    let head = "id,title,overview,score,tagline,runtime\n";
    let row = "7,\"Dune, \"\"part\"\" two\",overview 0,7,,100\n";
    let came = shoalctl(test, addr, &["-e", "SELECT * FROM Film WHERE id = 7"], "").await;
    assert_eq!((came.status, came.stderr.as_str()), (Some(0), ""));
    assert_eq!(came.stdout, format!("{head}{row}"));
    // one that finds nothing is no failure, and its columns are still said
    let came = shoalctl(test, addr, &["-e", "SELECT * FROM Film WHERE id = 8"], "").await;
    assert_eq!((came.status, came.stdout.as_str(), came.stderr.as_str()), (Some(0), head, ""));
    // and the format can be said, of statements on stdin as of any
    let args = ["-f", "-", "--format", "ndjson"];
    let came = shoalctl(test, addr, &args, "-- it's one film\nSELECT * FROM Film WHERE id = 7;\n").await;
    let json = "{\"id\":7,\"title\":\"Dune, \\\"part\\\" two\",\"overview\":\"overview 0\",\"score\":7,\"tagline\":null,\
                \"runtime\":100}\n";
    assert_eq!((came.status, came.stdout.as_str(), came.stderr.as_str()), (Some(0), json, ""));
}

/// A file whose second statement fails runs the first, names the second and its line, sends no third, and exits 1
#[tokio::test(flavor = "multi_thread")]
async fn a_file_stops_at_the_statement_that_fails() {
    command().await;
    let test = "a_file_stops_at_the_statement_that_fails";
    let ui = Session::over(&[], vec![numbered(7, "Dune")], true).await;
    let dir = TempDir::new().expect("a directory");
    let text = format!("{};\n\n-- it is there\n{};\n{};\n", insert(1, "Alien"), insert(7, "Dune"), insert(2, "Heat"));
    let path = file(&dir, &text);
    let path = path.to_str().expect("text");
    let came = shoalctl(test, &ui.addr, &["-f", path], "").await;
    assert_eq!((came.status, came.stdout.as_str()), (Some(1), ""));
    let (did, failed) = came.stderr.split_once('\n').expect("a line of what the first did");
    assert_eq!(did, "inserted one row into Film");
    assert!(failed.starts_with(&format!("{path}:4: the insert was refused, RowExists")), "{failed}");
    assert!(failed.contains("\n    INSERT INTO Film") && failed.contains("'Dune'"), "{failed}");
    assert_eq!(inserted(&ui), [1, 7]);
}

/// Nothing is sent of a file with a statement that does not parse, or in a session that may not write
#[tokio::test(flavor = "multi_thread")]
async fn a_script_that_is_refused_sends_nothing() {
    command().await;
    let test = "a_script_that_is_refused_sends_nothing";
    let ui = Session::over(&[], Vec::new(), true).await;
    let dir = TempDir::new().expect("a directory");
    let text = format!("{};\nSELECT *\nFROM Film\nWHERE idd = 1;\n", insert(1, "Alien"));
    let path = file(&dir, &text);
    let path = path.to_str().expect("text");
    // the line is that of the word that is wrong, and no node is needed to say so
    let came = shoalctl(test, "127.0.0.1:1", &["-f", path], "").await;
    assert_eq!((came.status, came.stdout.as_str()), (Some(1), ""));
    assert!(came.stderr.starts_with(&format!("{path}:4: ")) && came.stderr.contains("idd"), "{}", came.stderr);
    let came = shoalctl(test, &ui.addr, &["--read-only", "-e", &insert(1, "Alien")], "").await;
    assert_eq!(came.status, Some(1));
    assert!(came.stderr.contains("the script was not sent: `--read-only` was given"), "{}", came.stderr);
    // a file that is not there, and a format of nothing
    let came = shoalctl(test, &ui.addr, &["-f", "/nowhere/at.all"], "").await;
    assert!(came.status == Some(1) && came.stderr.starts_with("/nowhere/at.all: "), "{}", came.stderr);
    let came = shoalctl(test, &ui.addr, &["--format", "csv"], "").await;
    assert!(came.status == Some(1) && came.stderr.contains("neither was given"), "{}", came.stderr);
    assert!(inserted(&ui).is_empty());
}

/// What a script came to, kept in memory
#[derive(Default)]
struct Kept {
    /// Its results
    text: String,
    /// How many times it was written to
    writes: usize,
    /// The write it is closed at, counted from one, zero for none
    closes: usize,
}

impl Output for Kept {
    /// Keep some of a result, or be closed
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    async fn write(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        self.writes += 1;
        if self.writes == self.closes {
            return Err(std::io::ErrorKind::BrokenPipe.into());
        }
        self.text.push_str(std::str::from_utf8(bytes).expect("text"));
        Ok(())
    }

    /// Keep what a write did
    ///
    /// # Arguments
    ///
    /// * `said` - What it did
    fn note(&mut self, said: &str) {
        self.text.push_str(said);
    }
}

/// A scan is written whole, past what a tab keeps, and one whose reader has gone ends the script
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_is_written_whole() {
    let screen = shelf::Screen::over(12_500).await;
    let shoal = Shoal::<shelf::ShelfDbClient>::new(&screen.addr).await.expect("failed to connect");
    let texts = [("-e".to_owned(), "SCAN Book; SCAN COUNT(*) FROM Book".to_owned())];
    let script = Script::parse::<shelf::ShelfDbClient>(&texts).expect("it parses");
    let (_asks, stop) = watch::channel(false);
    let mut kept = Kept::default();
    assert_eq!(script::run(&shoal, &script, Shown::Ndjson, &mut kept, stop.clone()).await, Ok(()));
    let mut lines: Vec<&str> = kept.text.lines().collect();
    assert_eq!(lines.pop(), Some("{\"COUNT(*)\":12500}"));
    assert_eq!(lines.len(), 12_500);
    // pages are written as they come, and not at the end
    assert!(kept.writes > 10, "{}", kept.writes);
    // closed at its third page, no more is asked than was read ahead, and the count is never sent
    let before = screen.node.pages.load(std::sync::atomic::Ordering::SeqCst);
    let mut kept = Kept { closes: 3, ..Kept::default() };
    assert_eq!(script::run(&shoal, &script, Shown::Csv, &mut kept, stop).await, Err(Halt::Closed));
    assert_eq!(kept.writes, 3);
    let after = screen.node.pages.load(std::sync::atomic::Ordering::SeqCst);
    assert!(after - before < before / 2, "{before} pages, then {}", after - before);
}

/// A script cannot run another
#[test]
fn a_script_runs_no_other() {
    let texts = [("a.shql".to_owned(), "\nSOURCE b.shql;".to_owned())];
    let Failure { line, why, .. } = Script::parse::<EditDbClient>(&texts).expect_err("it was taken");
    assert!(line == 2 && why.contains("cannot run another"), "{line}: {why}");
}

/// Put a `SOURCE` of a file in the box and press `Enter`
///
/// # Arguments
///
/// * `ui` - The UI
/// * `path` - The file
fn source(ui: &mut Session, path: &Path) {
    ui.app.perform(Action::FocusQuery);
    ui.app.perform(Action::ClearQuery);
    ui.app.handle_event(Event::Paste(format!("SOURCE '{}'", path.display())));
    ui.app.tabs.tabs[0].completion.close();
    ui.press(KeyCode::Enter);
}

/// Run the UI until its screen says something, and hand it back
///
/// # Arguments
///
/// * `ui` - The UI
/// * `says` - What
async fn until(ui: &mut Session, says: &str) -> String {
    let said = async {
        loop {
            let shown = ui.drawn();
            if shown.contains(says) {
                return shown;
            }
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    let said = tokio::time::timeout(PATIENCE, said).await;
    match said {
        Ok(shown) => shown,
        Err(_) => panic!("it never said {says}:\n{}", ui.drawn()),
    }
}

/// A file that only reads runs at the first `Enter`, its tables shown under its statements, and is one query of the history
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_reads_runs_at_once() {
    let dir = TempDir::new().expect("a directory");
    let mut ui = Session::over(&[film(1, "Heat")], vec![numbered(7, "Dune")], true).await;
    ui.app = App::new(ui.shoal.clone()).remembering(History::open_in(dir.path(), Place::Cluster("prod"), HistoryCap::default()));
    let path = file(&dir, "SELECT * FROM Film WHERE id = 7;\n-- and one that is not there\nSELECT *\n  FROM Film WHERE id = 8;\n");
    source(&mut ui, &path);
    let shown = until(&mut ui, "(0 rows)").await;
    let lines: Vec<&str> = shown.lines().map(|line| line.trim_matches(['│', ' '])).collect();
    let at = lines.iter().position(|line| *line == "> SELECT * FROM Film WHERE id = 7").expect("the first statement");
    assert!(lines[at + 1].starts_with("id │ title │ overview"), "{shown}");
    assert!(lines[at + 3].starts_with("7 │ Dune"), "{shown}");
    assert_eq!(lines[at + 5], "> SELECT * FROM Film WHERE id = 8");
    // it ends, and nothing more is waited for
    let ended = async {
        while ui.app.tabs.tabs[0].elapsed().is_some() {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(PATIENCE, ended).await.expect("it never ended");
    let kept = History::open_in(dir.path(), Place::Cluster("prod"), HistoryCap::default());
    assert_eq!(kept.ran().len(), 1);
    assert!(kept.ran()[0].query.starts_with("SOURCE '"));
    assert_eq!(kept.ran()[0].ended.as_ref().map(|ended| &ended.how), Some(&How::Done));
}

/// A file that writes is previewed, and what was previewed is sent by a second `Enter` whatever the file holds by then
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_writes_waits_for_a_second_enter() {
    let dir = TempDir::new().expect("a directory");
    let mut ui = Session::over(&[film(1, "Heat")], vec![numbered(7, "Dune")], true).await;
    let text = format!("{};\n{};\n{};\n", insert(1, "Alien"), insert(7, "Dune"), insert(2, "Heat"));
    let path = file(&dir, &text);
    source(&mut ui, &path);
    let shown = until(&mut ui, "preview: Enter submits").await;
    assert!(shown.contains("has 3 statements, 3 of which write:") && shown.contains("line 2:"), "{shown}");
    assert!(inserted(&ui).is_empty());
    // Esc forgets it, and it is previewed again
    ui.press(KeyCode::Esc);
    assert!(!ui.drawn().contains("preview:"));
    source(&mut ui, &path);
    until(&mut ui, "preview: Enter submits").await;
    assert!(inserted(&ui).is_empty());
    std::fs::write(&path, insert(9, "Other")).expect("a file");
    ui.press(KeyCode::Enter);
    let shown = until(&mut ui, "Results (failed)").await;
    assert!(shown.contains("inserted one row into Film") && shown.contains("films.shql:2: the insert was refused"), "{shown}");
    assert_eq!(inserted(&ui), [1, 7]);
    // a read-only session previews none of it
    let settings = Settings { access: Access::ReadOnly { by: "`--read-only` was given".to_owned() }, ..Settings::default() };
    ui.app = App::with_settings(ui.shoal.clone(), settings);
    source(&mut ui, &path);
    let shown = until(&mut ui, "the script was not sent").await;
    assert!(!shown.contains("preview:"), "{shown}");
    // and a file that is not there is said
    source(&mut ui, Path::new("/nowhere/at.all"));
    until(&mut ui, "/nowhere/at.all: ").await;
}

/// A script that is cancelled sends nothing after the write it was at, and what it came to is left up
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_sends_nothing_more() {
    let dir = TempDir::new().expect("a directory");
    // the node never answers
    let mut ui = Session::over(&[], Vec::new(), false).await;
    let path = file(&dir, &format!("{};\n{};\n", insert(1, "Alien"), insert(2, "Heat")));
    source(&mut ui, &path);
    until(&mut ui, "preview: Enter submits").await;
    ui.press(KeyCode::Enter);
    // a key pressed past the loop has nothing drawn after it, which is what begins the ticks
    ui.app.events().try_send(AppEvent::Tick).expect("the UI is gone");
    until(&mut ui, "> INSERT INTO Film").await;
    // another query would lose what became of it
    ui.press(KeyCode::Enter);
    assert!(ui.drawn().contains("the script before this has yet to answer"), "{}", ui.drawn());
    ui.control('c');
    let shown = until(&mut ui, "none after it is sent").await;
    assert!(shown.contains("> INSERT INTO Film"), "{shown}");
    tokio::time::sleep(QUIET).await;
    assert_eq!(inserted(&ui), [1]);
    assert!(ui.app.tabs.tabs[0].elapsed().is_none());
}

/// A scan in a script is stopped where it waits, and a long transcript is followed until it is scrolled up
#[tokio::test(flavor = "multi_thread")]
async fn a_transcript_is_followed_and_its_scan_cancelled() {
    let dir = TempDir::new().expect("a directory");
    let path = file(&dir, "SCAN Book;\nSCAN COUNT(*) FROM Book;\n");
    let mut screen = shelf::Screen::over(12_500).await;
    let answers = screen.node.answers.clone();
    answers.forget_permits(Semaphore::MAX_PERMITS);
    answers.add_permits(12);
    screen.app.query_focused = true;
    screen.tab().query = format!("SOURCE {}", path.display());
    screen.tab().query_cursor = screen.tab().query.len();
    screen.tab().completion.close();
    screen.press(KeyCode::Enter);
    // the first thousand rows are held to measure the table by
    let some = async {
        while !screen.drawn().contains("book ") {
            screen.app.step(&mut screen.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(shelf::PATIENCE, some).await.expect("no row was shown");
    let at = screen.tab().scroll_y;
    assert!(at > 900, "it is at line {at}");
    // scrolled up, it stays where it is
    screen.press(KeyCode::Esc);
    let wheel = MouseEvent { kind: MouseEventKind::ScrollUp, column: 5, row: 20, modifiers: KeyModifiers::NONE };
    (0..5).for_each(|_| screen.app.handle_event(Event::Mouse(wheel)));
    let held = screen.tab().scroll_y;
    assert!(held < at);
    answers.add_permits(4);
    let more = async {
        while screen.tab().content.lines().count() < at + 500 {
            screen.app.step(&mut screen.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(shelf::PATIENCE, more).await.expect("no more rows were shown");
    assert_eq!(screen.tab().scroll_y, held);
    // and with no page to come, a cancel ends it
    screen.control('c');
    screen.app.step(&mut screen.terminal).await.expect("failed to draw");
    assert!(!screen.tab().scan.running() && screen.tab().elapsed().is_none());
    assert!(screen.tab().content.contains("films.shql was cancelled after"), "{}", screen.tab().content);
    let before = screen.node.pages.load(std::sync::atomic::Ordering::SeqCst);
    answers.add_permits(1_000_000);
    tokio::time::sleep(QUIET).await;
    assert!(screen.node.pages.load(std::sync::atomic::Ordering::SeqCst) <= before + 2, "it read on");
}
