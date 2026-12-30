//! Tests for `IMPORT`: what refuses a file before any of it is sent, what becomes of each row a node refuses, and the UI's preview,
//! progress and cancel of one
//!
//! They run over a stub node that says what it was sent. A hundred thousand rows on a node, and what an export wrote read back, are
//! in `examples/tmdb_dataset/tests/shoalctl_imports.rs`.

mod command;
mod films;

use command::{command, shoalctl};
use crossterm::event::{Event, KeyCode};
use films::{EditDbClient, Film, PATIENCE, QUIET, Session};
use shoal::shared::protocol::error::ErrorCode;
use shoalctl::AppEvent;
use shoalctl::app::App;
use shoalctl::exports::Format;
use shoalctl::guard::Access;
use shoalctl::imports::pace::ROWS_AT_FIRST;
use shoalctl::imports::{Import, ROWS_A_BUNDLE};
use shoalctl::keymap::Action;
use shoalctl::settings::Settings;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Semaphore;

/// The first line of a CSV file of films
const HEAD: &str = "id,title,overview,score,tagline,runtime\n";

/// A line of CSV that is a film
///
/// # Arguments
///
/// * `id` - Its id
/// * `title` - Its title
fn line(id: u64, title: &str) -> String {
    format!("{id},{title},\"\",1,,90\n")
}

/// Write a file, handing back its path
///
/// # Arguments
///
/// * `dir` - The directory it goes in
/// * `name` - Its name
/// * `text` - What it holds
fn file(dir: &TempDir, name: &str, text: &str) -> PathBuf {
    let path = dir.path().join(name);
    std::fs::write(&path, text).expect("a file");
    path
}

/// An `IMPORT` of a file into the films
///
/// # Arguments
///
/// * `path` - The file
/// * `rest` - What follows the table
fn import(path: &Path, rest: &str) -> String {
    format!("IMPORT {} INTO Film {rest}", path.display())
}

/// The ids of the films a node was asked to insert, in order
///
/// # Arguments
///
/// * `ui` - The session the node is of
fn inserted(ui: &Session) -> Vec<u64> {
    let mut ids: Vec<u64> = ui.node.asked.lock().unwrap().inserts.iter().map(|(_, film)| film.id).collect();
    ids.sort_unstable();
    ids
}

/// An `IMPORT` names a file, whose extension says its format, and a table of rows
#[test]
fn an_import_names_a_file_and_a_table() {
    for (query, path, if_absent) in [
        ("IMPORT ./a.csv INTO Film", "./a.csv", false),
        (" import /x/put into it.CSV\n into  Film if not  exists ;", "/x/put into it.CSV", true),
        ("IMPORT '/x/it''s INTO a.jsonl' INTO Film;", "/x/it's INTO a.jsonl", false),
    ] {
        let read = Import::parse::<EditDbClient>(query).expect("it is an IMPORT").expect("it is whole");
        let format = if path.ends_with("jsonl") { Format::Ndjson } else { Format::Csv };
        assert_eq!(read, Import { path: path.into(), format, table: "Film".to_owned(), if_absent }, "{query}");
    }
    for (query, blamed, says) in [
        ("IMPORT ./a.csv", "IMPORT ./a.csv", "a file and a table"),
        ("IMPORT 'a.csv INTO Film", "IMPORT 'a.csv INTO Film", "a file and a table"),
        ("IMPORT a.csv INTO Movie", "Movie", "no table 'Movie'"),
        ("IMPORT a.csv INTO Film WHERE id = 1", "WHERE id = 1", "IF NOT EXISTS"),
        ("IMPORT a.txt INTO Film", "a.txt INTO Film", "extension"),
    ] {
        let error = Import::parse::<EditDbClient>(query).expect("it is an IMPORT").expect_err("it was taken");
        assert_eq!(&query[error.start..error.end], blamed);
        assert!(error.message.contains(says), "{}", error.message);
    }
    assert!(Import::parse::<EditDbClient>("IMPORTS a.csv INTO Film").is_none());
}

/// A file with a column no field has is refused before any row is sent, naming the column and its line, whatever was said of bad rows
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_column_is_refused_before_anything_is_sent() {
    command().await;
    let test = "an_unknown_column_is_refused_before_anything_is_sent";
    let ui = Session::over(&[], Vec::new(), true).await;
    let dir = TempDir::new().expect("a directory");
    let csv = file(&dir, "a.csv", &format!("{}{}", HEAD.replace("title", "titel"), line(1, "Alien")));
    // an object names its own fields, so the last of many may be the one that is wrong
    let object = |id: u64, title: &str| format!("{{\"id\":{id},\"{title}\":\"x\",\"overview\":\"\",\"score\":1,\"runtime\":9}}\n");
    let many: String = (0..5_000).map(|id| object(id, "title")).collect();
    let ndjson = file(&dir, "a.ndjson", &(many + &object(5_000, "titel")));
    let missing = file(&dir, "b.csv", "id,title\n1,Alien\n");
    let twice = file(&dir, "c.csv", "id,title,id\n1,Alien,1\n");
    for (path, line, says) in [
        (&csv, 1, "Film has no field 'titel'"),
        (&ndjson, 5_001, "Film has no field 'titel'"),
        (&missing, 1, "lacks 'overview', 'score', 'runtime'"),
        (&twice, 1, "'id' is given twice"),
    ] {
        let statement = import(path, "");
        let (plain, skip) = (["-e", &statement], ["--skip-bad-rows", "-e", &statement]);
        let (plain, skip) = tokio::join!(shoalctl(test, &ui.addr, &plain, ""), shoalctl(test, &ui.addr, &skip, ""));
        for came in [plain, skip] {
            assert_eq!((came.status, came.stdout.as_str()), (Some(1), ""));
            assert!(came.stderr.contains(&format!("{}:{line}: ", path.display())) && came.stderr.contains(says), "{}", came.stderr);
        }
    }
    // the writes above it in a script are not sent either
    let script = format!("{}; {}", import(&file(&dir, "d.csv", &(HEAD.to_owned() + &line(1, "Alien"))), ""), import(&csv, ""));
    assert_eq!(shoalctl(test, &ui.addr, &["-e", &script], "").await.status, Some(1));
    assert!(inserted(&ui).is_empty());
}

/// Rows a node refuses as existing are written to the refused file with why, the others land, and that file is imported once it is put
/// right
#[tokio::test(flavor = "multi_thread")]
async fn rows_that_exist_are_written_to_the_refused_file() {
    command().await;
    let test = "rows_that_exist_are_written_to_the_refused_file";
    let there = |id| Film { id, ..films::film(0, "there") };
    let ui = Session::over(&[], vec![there(7), there(230)], true).await;
    let dir = TempDir::new().expect("a directory");
    let rows: String = (0..250).map(|id| line(id, "\"a, b\"")).collect();
    let path = file(&dir, "films.csv", &(HEAD.to_owned() + &rows));
    let came = shoalctl(test, &ui.addr, &["-e", &import(&path, "IF NOT EXISTS")], "").await;
    let refused = dir.path().join("films.refused.csv");
    assert_eq!((came.status, came.stdout.as_str()), (Some(1), ""));
    let said = format!("imported 248 rows into Film, 2 refused: {}", refused.display());
    assert!(came.stderr.contains(&said), "{}", came.stderr);
    // each has all it came with, and the line it was on
    let text = std::fs::read_to_string(&refused).expect("the refused file");
    let mut lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.remove(0), "id,title,overview,score,tagline,runtime,refusal");
    lines.sort_unstable();
    assert_eq!(lines, ["230,\"a, b\",\"\",1,,90,line 232: RowExists", "7,\"a, b\",\"\",1,,90,line 9: RowExists"]);
    assert_eq!(inserted(&ui), (0..250).collect::<Vec<_>>());
    // given keys nothing has, it is taken as it is, its last column passed over
    std::fs::write(&refused, text.replace("\n7,", "\n1007,").replace("\n230,", "\n1230,")).expect("it is written");
    let came = shoalctl(test, &ui.addr, &["-e", &import(&refused, "IF NOT EXISTS")], "").await;
    assert_eq!((came.status, came.stderr.as_str()), (Some(0), "imported 2 rows into Film\n"));
    let rows = ui.node.rows.lock().unwrap();
    let put = rows.iter().find(|film| film.id == 1007).expect("it was put");
    assert_eq!((put.title.as_str(), put.overview.as_str(), &put.tagline), ("a, b", "", &None));
}

/// A row that cannot be read refuses its file by default, and is skipped and kept where that was asked for
#[tokio::test(flavor = "multi_thread")]
async fn bad_rows_refuse_a_file_unless_they_are_skipped() {
    command().await;
    let test = "bad_rows_refuse_a_file_unless_they_are_skipped";
    let ui = Session::over(&[], Vec::new(), true).await;
    let dir = TempDir::new().expect("a directory");
    let path = file(&dir, "a.csv", &format!("{HEAD}{}2,Heat,x,many,,90\n{}", line(1, "Alien"), line(3, "Ronin")));
    let script = format!("{}; SELECT * FROM Film WHERE id = 3", import(&path, ""));
    let came = shoalctl(test, &ui.addr, &["-e", &script], "").await;
    assert_eq!(came.status, Some(1));
    for says in ["1 of 3 rows cannot be read, so nothing was sent: line 3: ", "score", "--skip-bad-rows"] {
        assert!(came.stderr.contains(says), "{}", came.stderr);
    }
    assert!(inserted(&ui).is_empty() && !dir.path().join("a.refused.csv").exists());
    // the rows left out were asked to be, so what is after the import still runs
    let came = shoalctl(test, &ui.addr, &["--skip-bad-rows", "-e", &script], "").await;
    let refused = dir.path().join("a.refused.csv");
    let said = format!("imported 2 rows into Film, 1 skipped: {}\n", refused.display());
    assert_eq!((came.status, came.stderr), (Some(0), said));
    assert!(came.stdout.contains("3,Ronin,"), "{}", came.stdout);
    assert_eq!(inserted(&ui), [1, 3]);
    let text = std::fs::read_to_string(refused).expect("the refused file");
    assert!(text.contains("\n2,Heat,x,many,,90,") && text.contains("line 3: "), "{text}");
}

/// A row its node did not run is sent again, one whose fate is unknown only where that is safe, and a failure of all ends the import
#[tokio::test(flavor = "multi_thread")]
async fn only_what_is_safe_is_sent_again() {
    command().await;
    let test = "only_what_is_safe_is_sent_again";
    let ui = Session::over(&[], Vec::new(), true).await;
    let dir = TempDir::new().expect("a directory");
    let path = file(&dir, "a.csv", &(HEAD.to_owned() + &(0..150).map(|id| line(id, "x")).collect::<String>()));
    for (code, rest, tries, status) in [
        (ErrorCode::Shedding, "IF NOT EXISTS", 2, 0),
        (ErrorCode::OutcomeUnknown, "", 2, 0),
        (ErrorCode::OutcomeUnknown, "IF NOT EXISTS", 1, 1),
        (ErrorCode::Unauthorized, "", 1, 1),
    ] {
        ui.node.rows.lock().unwrap().clear();
        ui.node.asked.lock().unwrap().inserts.clear();
        ui.node.fails.lock().unwrap().insert(5, code);
        let came = shoalctl(test, &ui.addr, &["-e", &import(&path, rest)], "").await;
        assert_eq!(came.status, Some(status), "{code:?} {rest}: {}", came.stderr);
        assert_eq!(inserted(&ui).iter().filter(|id| **id == 5).count(), tries, "{code:?} {rest}");
        if status == 0 {
            // that row alone was sent again
            assert_eq!((came.stderr.as_str(), inserted(&ui).len()), ("imported 150 rows into Film\n", 151));
            continue;
        }
        let refused = came.stderr.rsplit(": ").next().and_then(|rest| rest.lines().next()).expect("the refused file");
        let text = std::fs::read_to_string(refused.split(';').next().expect("a path")).expect("the refused file");
        assert!(text.contains(&format!("{code:?}")) && came.stderr.contains("the import stopped, "), "{}{text}", came.stderr);
        assert_eq!(text.contains("it may have been inserted"), code == ErrorCode::OutcomeUnknown, "{text}");
    }
}

/// The later of two rows of one key is the one that stays, the two never being in flight together
#[tokio::test(flavor = "multi_thread")]
async fn the_later_row_of_a_key_stays() {
    command().await;
    let test = "the_later_row_of_a_key_stays";
    let ui = Session::over(&[], Vec::new(), true).await;
    let dir = TempDir::new().expect("a directory");
    // one key again and again, among rows of others
    let rows: String = (0..600).map(|at| line(if at % 50 == 0 { 0 } else { at }, &format!("t{at}"))).collect();
    let path = file(&dir, "a.csv", &(HEAD.to_owned() + &rows));
    let came = shoalctl(test, &ui.addr, &["-e", &import(&path, "")], "").await;
    assert_eq!((came.status, came.stderr.as_str()), (Some(0), "imported 600 rows into Film\n"));
    let asked = ui.node.asked.lock().unwrap();
    let titles: Vec<&str> = asked.inserts.iter().filter(|(_, film)| film.id == 0).map(|(_, film)| film.title.as_str()).collect();
    assert_eq!(titles, (0..12).map(|at| format!("t{}", at * 50)).collect::<Vec<_>>());
    assert!(asked.bundles.iter().all(|ids| ids.iter().filter(|id| **id == 0).count() <= 1));
}

/// The rows in flight grow past what an import starts with for as long as more of them land more a second
#[tokio::test(flavor = "multi_thread")]
async fn the_rows_in_flight_grow_past_the_first() {
    command().await;
    let test = "the_rows_in_flight_grow_past_the_first";
    let ui = Session::over(&[], Vec::new(), true).await;
    *ui.node.load.takes.lock().unwrap() = Duration::from_millis(40);
    let dir = TempDir::new().expect("a directory");
    let path = file(&dir, "a.csv", &(HEAD.to_owned() + &(0..20_000).map(|id| line(id, "x")).collect::<String>()));
    let came = shoalctl(test, &ui.addr, &["-e", &import(&path, "")], "").await;
    assert_eq!((came.status, came.stderr.as_str()), (Some(0), "imported 20,000 rows into Film\n"));
    let came = ui.node.load.came.lock().unwrap();
    let most = |bundles: &[(usize, bool)]| bundles.iter().map(|(waiting, _)| *waiting).max().unwrap_or(0);
    // none is sent past the first until some have landed
    assert_eq!(most(&came[..ROWS_AT_FIRST / ROWS_A_BUNDLE]), ROWS_AT_FIRST);
    assert!(most(&came) >= 4 * ROWS_AT_FIRST, "{}", most(&came));
}

/// A node that has no room or time for a write is given fewer rows at once, and more again once it takes them
#[tokio::test(flavor = "multi_thread")]
async fn a_shed_write_shrinks_the_rows_in_flight() {
    command().await;
    let test = "a_shed_write_shrinks_the_rows_in_flight";
    let dir = TempDir::new().expect("a directory");
    let path = file(&dir, "a.csv", &(HEAD.to_owned() + &(0..40_000).map(|id| line(id, "x")).collect::<String>()));
    for code in [ErrorCode::Shedding, ErrorCode::OutcomeUnknown] {
        let ui = Session::over(&[], Vec::new(), true).await;
        let load = ui.node.load.clone();
        *load.takes.lock().unwrap() = Duration::from_millis(40);
        *load.fails.lock().unwrap() = code;
        // it has room for less than the import would come to
        let room = ROWS_AT_FIRST + 4 * ROWS_A_BUNDLE;
        load.room.store(room, Ordering::SeqCst);
        // and for anything once it was sent some more bundles after the first it turned away
        let freed = async {
            loop {
                let since = {
                    let came = load.came.lock().unwrap();
                    came.iter().position(|(_, taken)| !taken).map(|first| came.len() - first)
                };
                if since.is_some_and(|since| since >= 40) {
                    load.room.store(usize::MAX, Ordering::SeqCst);
                    return load.came.lock().unwrap().len();
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        let statement = import(&path, "");
        let args = ["-e", statement.as_str()];
        let (came, freed) = tokio::join!(shoalctl(test, &ui.addr, &args, ""), async {
            tokio::time::timeout(PATIENCE, freed).await.expect("no write was turned away")
        });
        assert_eq!((came.status, came.stderr.as_str()), (Some(0), "imported 40,000 rows into Film\n"), "{code:?}");
        // every row landed, and only once
        assert_eq!(inserted(&ui), (0..40_000).collect::<Vec<_>>());
        let came = load.came.lock().unwrap();
        let first = came.iter().position(|(_, taken)| !taken).expect("one was turned away");
        // once the first are done with, the node is not given as many again: a window that was not cut comes back to 1,600 rows
        let burst = came[first..freed].iter().position(|(_, taken)| *taken).expect("the node took rows again");
        let again = came[first + burst..freed].iter().map(|(waiting, _)| *waiting).max().unwrap_or(0);
        assert!(again < 2 * ROWS_AT_FIRST, "{code:?}: {:?}", &came[first..freed]);
        let most = came[freed..].iter().map(|(waiting, _)| *waiting).max().unwrap_or(0);
        assert!(most > room, "{code:?}: {most}");
    }
}

/// Rows that were turned away are sent again no faster than the node takes them, so one that comes to have less room while many are in
/// flight is not sent them all again and again
#[tokio::test(flavor = "multi_thread")]
async fn rows_are_sent_again_as_fast_as_they_are_taken() {
    command().await;
    let test = "rows_are_sent_again_as_fast_as_they_are_taken";
    let ui = Session::over(&[], Vec::new(), true).await;
    let load = ui.node.load.clone();
    *load.takes.lock().unwrap() = Duration::from_millis(40);
    // it has room for anything until four times the first rows are in flight, and then for two bundles
    let short = async {
        while load.waiting.load(Ordering::SeqCst) < 4 * ROWS_AT_FIRST {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        load.room.store(2 * ROWS_A_BUNDLE, Ordering::SeqCst);
        load.came.lock().unwrap().len()
    };
    let dir = TempDir::new().expect("a directory");
    let path = file(&dir, "a.csv", &(HEAD.to_owned() + &(0..20_000).map(|id| line(id, "x")).collect::<String>()));
    let statement = import(&path, "IF NOT EXISTS");
    let args = ["-e", statement.as_str()];
    let (came, short) = tokio::join!(shoalctl(test, &ui.addr, &args, ""), async {
        tokio::time::timeout(PATIENCE, short).await.expect("the rows in flight never grew")
    });
    assert_eq!((came.status, came.stderr.as_str()), (Some(0), "imported 20,000 rows into Film\n"));
    let came = load.came.lock().unwrap();
    let turned = came[short..].iter().filter(|(_, taken)| !taken).count();
    assert!(turned * 5 <= (came.len() - short) * 2, "{turned} of {} bundles were turned away", came.len() - short);
}

/// Put a statement in the box and press `Enter`
///
/// # Arguments
///
/// * `ui` - The UI
/// * `statement` - The statement
fn submit(ui: &mut Session, statement: &str) {
    ui.app.perform(Action::FocusQuery);
    ui.app.perform(Action::ClearQuery);
    ui.app.handle_event(Event::Paste(statement.to_owned()));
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

/// The box previews an import by its file, sends it on the second `Enter`, and refuses one whose file has changed since
#[tokio::test(flavor = "multi_thread")]
async fn an_import_is_previewed_and_sent() {
    let dir = TempDir::new().expect("a directory");
    let mut ui = Session::over(&[], Vec::new(), true).await;
    let path = file(&dir, "a.csv", &format!("{HEAD}{}{}", line(1, "Alien"), line(2, "Heat")));
    submit(&mut ui, &import(&path, ""));
    let shown = until(&mut ui, "preview: Enter submits").await;
    assert!(shown.contains("a.csv has 2 rows for Film") && shown.contains("is there already is replaced"), "{shown}");
    assert!(inserted(&ui).is_empty());
    ui.press(KeyCode::Enter);
    until(&mut ui, "imported 2 rows into Film").await;
    assert_eq!(inserted(&ui), [1, 2]);
    // what is sent is what was previewed, or nothing
    submit(&mut ui, &import(&path, "IF NOT EXISTS"));
    let shown = until(&mut ui, "preview: Enter submits").await;
    assert!(shown.contains("is there already is refused"), "{shown}");
    std::fs::write(&path, format!("{HEAD}{}", line(3, "Ronin"))).expect("it is written");
    ui.press(KeyCode::Enter);
    until(&mut ui, "was changed since it was checked").await;
    assert_eq!(inserted(&ui), [1, 2]);
    // a UI told to skip bad rows says which before it does
    let path = file(&dir, "b.csv", &format!("{HEAD}{}x,Heat,,1,,90\n", line(4, "Alien")));
    submit(&mut ui, &import(&path, ""));
    until(&mut ui, "1 of 2 rows cannot be read, so nothing was sent").await;
    ui.app = App::with_settings(ui.shoal.clone(), Settings::default().skip_bad_rows(true));
    submit(&mut ui, &import(&path, ""));
    let shown = until(&mut ui, "preview: Enter submits").await;
    assert!(shown.contains("1 row cannot be read and will be skipped") && shown.contains("line 3: "), "{shown}");
    // and a read-only one takes none
    let settings = Settings { access: Access::ReadOnly { by: "`--read-only` was given".to_owned() }, ..Settings::default() };
    ui.app = App::with_settings(ui.shoal.clone(), settings);
    submit(&mut ui, &import(&path, ""));
    until(&mut ui, "the import was not sent").await;
    assert_eq!(inserted(&ui), [1, 2]);
}

/// An import says how far it has got, and one that is cancelled sends no more and says what the rows it had sent came to
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_import_says_what_it_had_sent() {
    let dir = TempDir::new().expect("a directory");
    let mut ui = Session::over(&[], Vec::new(), true).await;
    let gate = ui.node.gate.clone();
    gate.forget_permits(Semaphore::MAX_PERMITS);
    let many = ROWS_AT_FIRST + 20 * ROWS_A_BUNDLE;
    let rows: String = (0..many as u64).map(|id| line(id, "x")).collect();
    let path = file(&dir, "a.csv", &(HEAD.to_owned() + &rows));
    submit(&mut ui, &import(&path, ""));
    until(&mut ui, "preview: Enter submits").await;
    ui.press(KeyCode::Enter);
    // one bundle is answered, and one more takes its place
    gate.add_permits(1);
    ui.app.events().try_send(AppEvent::Tick).expect("the UI is gone");
    until(&mut ui, "importing: 100 of 2,800 rows, 3%").await;
    let full = async {
        while ui.node.asked.lock().unwrap().bundles.len() < ROWS_AT_FIRST / ROWS_A_BUNDLE + 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(PATIENCE, full).await.expect("no bundles were in flight together");
    ui.control('c');
    until(&mut ui, "none after them is sent").await;
    gate.add_permits(1_000);
    let sent = ROWS_AT_FIRST + ROWS_A_BUNDLE;
    let shown = until(&mut ui, "on were not sent").await;
    let said = format!("imported 900 rows into Film; the rows from line {} on were not sent", sent + 2);
    assert!(shown.contains(&said), "{shown}");
    tokio::time::sleep(QUIET).await;
    assert_eq!(inserted(&ui), (0..sent as u64).collect::<Vec<_>>());
}
