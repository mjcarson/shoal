//! Tests for rows exported to files: whose rows they are, whether they are read again, and what is left by an export that is
//! refused or cancelled
//!
//! These run a whole [`App`](shoalctl::app::App) over the stub node of `shelf/mod.rs`. That a scan is held a page at a time is
//! tested in `exports_memory.rs`, and the same is done on a node in `examples/tmdb_dataset/tests/shoalctl_exports.rs`.

use crossterm::event::{Event, KeyCode};
use shoalctl::components::{FRESH, SCAN_VIEW_ROWS};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::sync::Semaphore;

mod shelf;

use shelf::{Screen, title};

/// The rows of a CSV file, read as another program would
///
/// # Arguments
///
/// * `path` - The file
fn read_csv(path: &Path) -> Vec<Vec<String>> {
    let mut reader = csv::ReaderBuilder::new().has_headers(false).from_path(path).expect("the file");
    reader.records().map(|row| row.expect("a row").iter().map(str::to_owned).collect()).collect()
}

/// How many files are in a directory
///
/// # Arguments
///
/// * `directory` - The directory
fn files(directory: &TempDir) -> usize {
    std::fs::read_dir(directory.path()).expect("the directory").count()
}

/// Make the rows shown as old as this
///
/// # Arguments
///
/// * `screen` - The UI
/// * `age` - How old
fn age(screen: &mut Screen, age: Duration) {
    let answered = Instant::now().checked_sub(age).expect("this machine has been up as long");
    screen.tab().grid.as_mut().expect("rows").answered = answered;
}

/// Every row of a scan is written, past those its grid keeps, and each value is read back as it was
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_is_written_past_what_its_grid_keeps() {
    let out = TempDir::new().expect("a directory");
    let path = out.path().join("books.csv");
    let books = SCAN_VIEW_ROWS as u64 + 2_500;
    let mut screen = Screen::over(books).await;
    screen.run("SCAN Book").await;
    // what the box holds by now is not what is shown
    screen.tab().query = "SELECT * FROM Book WHERE id = 7".to_owned();
    screen.export(&path);
    let shown = screen.ended().await;
    assert!(shown.contains("12,500 rows exported"), "{shown}");
    let mut rows = read_csv(&path);
    assert_eq!(rows.remove(0), ["id", "title", "note"]);
    rows.sort_by_key(|row| row[0].parse::<u64>().expect("an id"));
    assert_eq!(rows.len() as u64, books);
    for (id, row) in (0..).zip(&rows) {
        assert_eq!((row[0].as_str(), &row[1]), (id.to_string().as_str(), &title(id)));
    }
    // a note that is empty is quoted, and one there is none of is not
    let file = std::fs::read_to_string(&path).expect("the file");
    assert_eq!(file.matches(",\"\"\n").count() as u64, books / 2);
    assert_eq!(screen.node.gets.load(Ordering::SeqCst), 0);
}

/// A scan held to a limit is written to that limit
#[tokio::test(flavor = "multi_thread")]
async fn a_limit_is_kept() {
    let out = TempDir::new().expect("a directory");
    let path = out.path().join("books.jsonl");
    let mut screen = Screen::over(5_000).await;
    screen.run("SCAN Book LIMIT 1234").await;
    screen.export(&path);
    screen.ended().await;
    assert_eq!(std::fs::read_to_string(&path).expect("the file").lines().count(), 1_234);
}

/// An answer held whole is written as it is shown for ten minutes, and read again after
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_is_read_again_once_it_is_old() {
    let out = TempDir::new().expect("a directory");
    let mut screen = Screen::over(0).await;
    screen.run("SELECT * FROM Book WHERE id = 7").await;
    let gets = screen.node.gets.clone();
    assert_eq!(gets.load(Ordering::SeqCst), 1);
    // ten minutes but a little, and then a little more
    for (name, old, says, title, asked) in [
        ("fresh.json", FRESH - Duration::from_secs(30), "the rows shown are written", "read 1", 1),
        ("old.json", FRESH + Duration::from_secs(1), "run again to its end: SELECT * FROM Book", "read 2", 2),
    ] {
        age(&mut screen, old);
        let path = out.path().join(name);
        screen.type_target(path.to_str().expect("text"));
        let prompt = screen.drawn();
        assert!(prompt.contains(says), "{prompt}");
        screen.press(KeyCode::Enter);
        screen.ended().await;
        let file = std::fs::read_to_string(&path).expect("the file");
        assert_eq!(file, format!("[\n{{\"id\":7,\"title\":\"{title}\",\"note\":null}}\n]\n"));
        assert_eq!(gets.load(Ordering::SeqCst), asked, "{name}");
    }
    // a row that has gone since leaves the file it would have replaced as it was
    screen.node.gone_after.store(2, Ordering::SeqCst);
    age(&mut screen, FRESH + Duration::from_secs(1));
    let path = out.path().join("old.json");
    screen.type_target(path.to_str().expect("text"));
    screen.control('r');
    screen.press(KeyCode::Enter);
    let shown = screen.ended().await;
    assert!(shown.contains("run again, it found no row, no file written"), "{shown}");
    assert!(std::fs::read_to_string(&path).expect("the file").contains("read 2"));
}

/// A total is written as it is shown once it is whole, and folded again once it is old
#[tokio::test(flavor = "multi_thread")]
async fn a_total_is_written() {
    let out = TempDir::new().expect("a directory");
    let mut screen = Screen::over(3_000).await;
    screen.run("SCAN COUNT(*) FROM Book").await;
    let pages = screen.node.pages.load(Ordering::SeqCst);
    for (name, old, again) in [("fresh.csv", Duration::ZERO, false), ("old.csv", FRESH + Duration::from_secs(1), true)] {
        age(&mut screen, old);
        let path = out.path().join(name);
        screen.export(&path);
        screen.ended().await;
        assert_eq!(std::fs::read_to_string(&path).expect("the file"), "COUNT(*)\n3000\n", "{name}");
        assert_eq!(screen.node.pages.load(Ordering::SeqCst) > pages, again, "{name}");
    }
}

/// A file that is there is left as it is unless it is to be replaced, and nothing is read for one that is refused
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_there_is_refused_or_replaced() {
    let out = TempDir::new().expect("a directory");
    let path = out.path().join("books.csv");
    std::fs::write(&path, "mine").expect("a file");
    let mut screen = Screen::over(10).await;
    screen.run("SCAN Book").await;
    let pages = screen.node.pages.load(Ordering::SeqCst);
    screen.export(&path);
    let shown = screen.ended().await;
    assert!(shown.contains("a file is there already, no file written"), "{shown}");
    assert_eq!(std::fs::read_to_string(&path).expect("the file"), "mine");
    assert_eq!(screen.node.pages.load(Ordering::SeqCst), pages);
    // the same path, a file there replaced
    screen.type_target(path.to_str().expect("text"));
    screen.control('r');
    screen.press(KeyCode::Enter);
    screen.ended().await;
    assert_eq!(read_csv(&path).len(), 11);
    assert_eq!(files(&out), 1);
    // and those that ended are put away by a key
    screen.press(KeyCode::Esc);
    assert!(!screen.app.transfers.exports());
}

/// An export that is cancelled, or whose scan is refused part way, leaves no file of any name
#[tokio::test(flavor = "multi_thread")]
async fn an_export_that_does_not_end_leaves_no_file() {
    let out = TempDir::new().expect("a directory");
    let path = out.path().join("books.ndjson");
    let mut screen = Screen::over(50_000).await;
    screen.run("SCAN Book").await;
    // the scan shown stands until the cursor moves on, and is not what a cancel is of
    assert!(screen.tab().scan.running());
    // some pages are answered and the rest are not
    let answers = &screen.node.answers;
    answers.forget_permits(Semaphore::MAX_PERMITS);
    answers.add_permits(20);
    screen.export(&path);
    let part_way = async {
        while !screen.drawn().contains("% read") || files(&out) == 0 {
            screen.app.step(&mut screen.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(shelf::PATIENCE, part_way).await.expect("it never began");
    assert!(!path.exists(), "a file is at its path before it is whole");
    screen.control('c');
    let shown = screen.drawn();
    assert!(shown.contains("no file left") && screen.tab().scan.running(), "{shown}");
    let gone = async {
        while files(&out) > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(shelf::PATIENCE, gone).await.expect("its temporary file is still there");
    // and one refused a few pages on
    let node = &screen.node;
    node.answers.add_permits(1_000_000);
    node.refuses.store(node.pages.load(Ordering::SeqCst) + 5, Ordering::SeqCst);
    screen.export(&path);
    let shown = screen.ended().await;
    assert!(shown.contains("no file written") && !shown.contains("written in"), "{shown}");
    assert_eq!(files(&out), 0);
    // with none running, a cancel is the scan's again
    screen.control('c');
    assert!(!screen.tab().scan.running());
}

/// The format is the path's extension, which a key goes through, and a path that names none is refused
#[tokio::test(flavor = "multi_thread")]
async fn a_path_names_its_format() {
    let mut screen = Screen::over(10).await;
    // with nothing shown there is nothing to export
    screen.app.query_focused = false;
    screen.press(KeyCode::Char('E'));
    assert!(screen.tab().export_prompt.is_none());
    screen.run("SCAN Book").await;
    screen.press(KeyCode::Char('E'));
    for name in ["./Book.csv", "./Book.json", "./Book.ndjson", "./Book.csv"] {
        let shown = screen.drawn();
        assert!(shown.contains(name), "{name}:\n{shown}");
        screen.press(KeyCode::Tab);
    }
    screen.press(KeyCode::Esc);
    assert!(screen.tab().export_prompt.is_none());
    // a part of a name that is no format is kept
    screen.type_target("./books.v2");
    screen.press(KeyCode::Enter);
    let shown = screen.drawn();
    assert!(shown.contains("names the format"), "{shown}");
    assert_eq!(screen.app.transfers.running(), 0);
    screen.press(KeyCode::Tab);
    let shown = screen.drawn();
    assert!(shown.contains("./books.v2.csv") && !shown.contains("names the format"), "{shown}");
    // and a path that is pasted is typed
    screen.app.handle_event(Event::Paste("x".to_owned()));
    let shown = screen.drawn();
    assert!(shown.contains("./books.v2.csvx"), "{shown}");
}

/// An export goes on once its tab is closed, and is said in the status bar
#[tokio::test(flavor = "multi_thread")]
async fn an_export_outlives_its_tab() {
    let out = TempDir::new().expect("a directory");
    let path = out.path().join("books.csv");
    let mut screen = Screen::over(20_000).await;
    screen.run("SCAN Book").await;
    screen.node.answers.forget_permits(Semaphore::MAX_PERMITS);
    screen.export(&path);
    screen.press(KeyCode::Char('n'));
    screen.app.tabs.set_active(0);
    screen.app.tabs.close_active_tab();
    let shown = screen.drawn();
    assert!(shown.contains("1 export"), "{shown}");
    screen.node.answers.add_permits(1_000_000);
    screen.ended().await;
    assert_eq!(read_csv(&path).len(), 20_001);
}
