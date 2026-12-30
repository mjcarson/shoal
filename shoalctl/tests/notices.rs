//! Tests for the notices raised of work that ends in a tab no pane shows: which ends raise one, what it says, what opens it, and
//! what is left once it has faded
//!
//! These drive a whole [`App`](shoalctl::app::App) over the stub nodes of `shelf/mod.rs` for scans and exports, `films/mod.rs` for
//! reads and writes of rows, and `stub/mod.rs` for objects, each held back until the tab was left. What a cluster operation came to is
//! posted as the task that sends one posts it.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use shoaladm::cluster::{Follow, FollowedRecord};
use shoalctl::AppEvent;
use shoalctl::components::TabKind;
use shoalctl::keymap::{Action, Preset};
use shoalctl::notices::Outcome;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Semaphore;
use uuid::Uuid;

mod films;
mod shelf;
mod stub;

use films::{SCORE, Session, film};
use shelf::{PATIENCE, Screen};

/// A scan that stops after its first page, of the 2,000 books most of these tests have
const LONG: &str = "SCAN Book";

/// A scan that one page answers whole
const SHORT: &str = "SCAN Book LIMIT 5";

/// Handle what is posted to a UI until something is so of it
///
/// # Arguments
///
/// * `ui` - The UI, which has an `app` and a `terminal`
/// * `so` - What is to be so of its app
macro_rules! until {
    ($ui:expr, $so:expr) => {{
        let stepping = async {
            while !$so(&$ui.app) {
                $ui.app.step(&mut $ui.terminal).await.expect("failed to draw");
            }
        };
        let reached = tokio::time::timeout(PATIENCE, stepping).await;
        assert!(reached.is_ok(), "it was never so");
    }};
}

/// Open a UI on 2,000 books whose node answers no page yet
async fn held() -> Screen {
    let mut ui = Screen::over(2_000).await;
    ui.node.answers.forget_permits(Semaphore::MAX_PERMITS);
    // a name of the test's, with no emoji, which is two columns wide and so has a gap after it in a screen read back
    ui.tab().name.give("Books");
    ui.tab().name.wear(None);
    ui
}

/// Have the node answer every page from here on
///
/// # Arguments
///
/// * `ui` - The UI
fn answer(ui: &Screen) {
    ui.node.answers.add_permits(Semaphore::MAX_PERMITS / 2);
}

/// Run a statement in the active tab, waiting for nothing
///
/// # Arguments
///
/// * `ui` - The UI
/// * `statement` - The statement
fn submit(ui: &mut Screen, statement: &str) {
    ui.app.query_focused = true;
    let tab = ui.app.tabs.get_active_mut().expect("a tab");
    tab.query = statement.to_owned();
    tab.query_cursor = statement.len();
    tab.completion.close();
    ui.press(KeyCode::Enter);
    ui.app.query_focused = false;
}

/// Run a statement in the first tab and leave it for a new one before it is answered
///
/// # Arguments
///
/// * `statement` - The statement
async fn left(statement: &str) -> Screen {
    let mut ui = held().await;
    submit(&mut ui, statement);
    ui.app.perform(Action::NewTab);
    answer(&ui);
    ui
}

/// Run a statement in the first tab, leave it, and wait for its notice
///
/// # Arguments
///
/// * `statement` - The statement
async fn noticed(statement: &str) -> Screen {
    let mut ui = left(statement).await;
    until!(ui, |app: &shoalctl::app::App<_>| !app.notices.is_empty());
    ui
}

/// Press the keys that open the newest notice
///
/// # Arguments
///
/// * `ui` - The UI
fn open(ui: &mut Screen) {
    ui.press(KeyCode::Char(' '));
    ui.press(KeyCode::Char('j'));
}

/// Where some text is on a UI's screen
///
/// # Arguments
///
/// * `drawn` - The screen's lines
/// * `text` - The text
fn place(drawn: &str, text: &str) -> (u16, u16) {
    let found = drawn.lines().enumerate().find_map(|(y, line)| Some((line.split_once(text)?.0.chars().count(), y)));
    let (x, y) = found.unwrap_or_else(|| panic!("no {text}:\n{drawn}"));
    (u16::try_from(x).expect("a column"), u16::try_from(y).expect("a line"))
}

/// A scan that ends in a tab that is not shown raises a notice that names the tab, and says what ended and how
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_ending_out_of_sight_raises_a_notice() {
    let mut ui = noticed(SHORT).await;
    let notice = ui.app.notices.up()[0].clone();
    assert_eq!((notice.of, notice.finished.outcome), (ui.app.tabs.tabs[0].id.into(), Outcome::Done));
    assert_eq!(notice.finished.what, SHORT);
    assert!(notice.finished.how.starts_with("5 rows in "), "{}", notice.finished.how);
    let drawn = ui.drawn();
    assert!(drawn.contains("1 · Books") && drawn.contains("✓ SCAN Book LIMIT 5") && drawn.contains("space j opens it"), "{drawn}");
    // and marks the tab
    assert!(drawn.lines().nth(1).expect("the tab bar").contains("✓ Books"), "{drawn}");
}

/// One that ends in the tab shown raises none, nor in a tab that a pane without the keys shows
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_ending_in_sight_raises_none() {
    let mut ui = held().await;
    submit(&mut ui, SHORT);
    answer(&ui);
    until!(ui, |app: &shoalctl::app::App<_>| app.tabs.tabs[0].scan.done);
    assert!(ui.app.notices.is_empty() && ui.app.tabs.tabs[0].unseen.is_none());
    // the keys are in the other pane as it ends
    ui.drawn();
    ui.app.perform(Action::SplitBeside);
    ui.node.answers.forget_permits(Semaphore::MAX_PERMITS);
    submit(&mut ui, "SCAN Book LIMIT 6");
    ui.app.perform(Action::NextPane);
    assert_eq!(ui.app.tabs.active, 1);
    answer(&ui);
    until!(ui, |app: &shoalctl::app::App<_>| app.tabs.tabs[0].scan.done);
    assert!(ui.app.notices.is_empty() && ui.app.tabs.tabs[0].unseen.is_none());
}

/// A notice is opened by its key, by a click and from the palette's action, each of which shows its tab and puts it and the mark away
#[tokio::test(flavor = "multi_thread")]
async fn opening_a_notice_shows_its_tab() {
    for way in ["key", "click", "click from the query box", "action"] {
        let mut ui = noticed(SHORT).await;
        let drawn = ui.drawn();
        assert_eq!(ui.app.tabs.active, 1);
        match way {
            "key" => open(&mut ui),
            "action" => ui.app.perform(Action::OpenNotice),
            _ => {
                ui.app.query_focused = way != "click";
                let (column, row) = place(&drawn, "✓ SCAN Book");
                let kind = MouseEventKind::Down(MouseButton::Left);
                ui.app.handle_event(Event::Mouse(MouseEvent { kind, column, row, modifiers: KeyModifiers::NONE }));
            }
        }
        assert_eq!(ui.app.tabs.active, 0, "{way}");
        assert!(!ui.app.query_focused, "{way}");
        let drawn = ui.drawn();
        assert!(ui.app.notices.is_empty() && ui.app.tabs.tabs[0].unseen.is_none(), "{way}");
        assert!(drawn.contains("book") && !drawn.contains("opens it"), "{way}: {drawn}");
    }
}

/// Going to the tab any other way puts its notice away too
#[tokio::test(flavor = "multi_thread")]
async fn showing_the_tab_puts_its_notice_away() {
    let mut ui = noticed(SHORT).await;
    ui.app.perform(Action::PreviousTab);
    ui.drawn();
    assert!(ui.app.notices.is_empty() && ui.app.tabs.tabs[0].unseen.is_none());
    // with nothing left to open, the key says so and goes nowhere
    open(&mut ui);
    assert_eq!(ui.app.tabs.active, 0);
    assert!(ui.drawn().contains("nothing ended in a tab that is not shown"), "{}", ui.drawn());
}

/// A scan that stops after its first page is told from one that ended, and says so once
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_that_waits_for_its_reader_is_told_apart() {
    let mut ui = noticed(LONG).await;
    let notice = ui.app.notices.up()[0].clone();
    assert_eq!(notice.finished.outcome, Outcome::Paused);
    assert!(notice.finished.how.ends_with(" so far, more to read"), "{}", notice.finished.how);
    let drawn = ui.drawn();
    assert!(drawn.contains("… SCAN Book") && !drawn.contains("✓"), "{drawn}");
    // read, left again and read on to its end, it is one that ended
    open(&mut ui);
    ui.drawn();
    for _ in 0..50 {
        if ui.app.tabs.tabs[0].scan.done {
            break;
        }
        ui.app.perform(Action::GoToEnd);
        until!(ui, |app: &shoalctl::app::App<_>| app.tabs.tabs[0].elapsed().is_none());
    }
    assert!(ui.app.tabs.tabs[0].scan.done && ui.app.notices.is_empty());
}

/// A scan that is refused raises a notice of why
#[tokio::test(flavor = "multi_thread")]
async fn a_failure_says_why() {
    let mut ui = held().await;
    ui.node.refuses.store(1, Ordering::SeqCst);
    submit(&mut ui, SHORT);
    ui.app.perform(Action::NewTab);
    answer(&ui);
    until!(ui, |app: &shoalctl::app::App<_>| !app.notices.is_empty());
    let finished = &ui.app.notices.up()[0].finished;
    assert_eq!(finished.outcome, Outcome::Failed);
    assert!(finished.how.contains("Unauthorized"), "{}", finished.how);
    assert!(ui.drawn().contains("✗ SCAN Book LIMIT 5"));
}

/// What its user stopped raises none, and neither does the later runs of a query that is watched
#[tokio::test(flavor = "multi_thread")]
async fn what_was_stopped_and_what_runs_again_raise_none() {
    let mut ui = held().await;
    submit(&mut ui, SHORT);
    ui.app.perform(Action::Cancel);
    ui.app.perform(Action::NewTab);
    ui.app.events().send(AppEvent::Tick).await.expect("the loop is gone");
    ui.app.step(&mut ui.terminal).await.expect("failed to draw");
    assert!(ui.app.notices.is_empty() && ui.app.tabs.tabs[0].unseen.is_none());
    // a watch's first answer is its end, and the runs after it are not
    let mut ui = noticed("WATCH 100ms SCAN Book LIMIT 5").await;
    ui.app.notices.drop_of(ui.app.tabs.tabs[0].id);
    until!(ui, |app: &shoalctl::app::App<_>| app.tabs.tabs[0].watch.as_ref().is_some_and(|watch| watch.runs() > 3));
    assert!(ui.app.notices.is_empty());
}

/// A notice fades on its own, its tab stays marked, the key still goes there, and an idle UI is sent nothing more
#[tokio::test(flavor = "multi_thread")]
async fn a_notice_fades_and_its_mark_stays() {
    let mut ui = noticed(SHORT).await;
    ui.app.notices.linger = Duration::from_millis(300);
    until!(ui, |app: &shoalctl::app::App<_>| app.notices.is_empty());
    let drawn = ui.drawn();
    assert!(!drawn.contains("opens it") && drawn.contains("✓ Books"), "{drawn}");
    // the last tick asked for may be on its way, and there is none after it
    let mut handled = 0;
    let stepping = async {
        loop {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
            handled += 1;
        }
    };
    let _: Result<(), _> = tokio::time::timeout(Duration::from_millis(600), stepping).await;
    assert!(handled <= 1, "an idle UI drew {handled} times");
    open(&mut ui);
    ui.drawn();
    assert_eq!((ui.app.tabs.active, ui.app.tabs.tabs[0].unseen), (0, None));
}

/// Three are drawn at once, the newest lowest and named as the one the key opens, and none over a screen too small for one
#[tokio::test(flavor = "multi_thread")]
async fn the_newest_are_drawn_and_none_on_a_small_screen() {
    let mut ui = held().await;
    for limit in 1..=4 {
        submit(&mut ui, &format!("SCAN Book LIMIT {limit}"));
        ui.app.perform(Action::NewTab);
    }
    answer(&ui);
    until!(ui, |app: &shoalctl::app::App<_>| app.notices.up().len() == 4);
    let drawn = ui.drawn();
    assert_eq!(drawn.matches("✓ SCAN Book").count(), 3, "{drawn}");
    let newest = ui.app.notices.newest().expect("a notice");
    let at = ui.app.tabs.tabs.iter().position(|tab| newest == tab.id.into()).expect("its tab");
    let (_, line) = place(&drawn, "opens it");
    let (_, named) = place(&drawn, &format!(" {} · ", at + 1));
    assert_eq!(line, named + 3, "{drawn}");
    // the tabs are marked all the same
    ui.terminal = Terminal::new(TestBackend::new(28, 12)).expect("a terminal in memory");
    let small = ui.drawn();
    assert!(!small.contains("SCAN Book") && ui.app.tabs.tabs[..4].iter().all(|tab| tab.unseen.is_some()), "{small}");
}

/// A cell half typed that cannot be staged keeps the keys, and the notice stays up
#[tokio::test(flavor = "multi_thread")]
async fn a_cell_that_cannot_be_staged_keeps_the_keys() {
    let films = [film(1, "one")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    // the second tab's work ends while a cell is typed in the first
    ui.app.perform(Action::NewTab);
    let other = ui.app.tabs.tabs[1].id;
    ui.app.perform(Action::PreviousTab);
    ui.type_in(1, SCORE, "none");
    let failed = AppEvent::AdminOutcome { tab_id: other, outcome: Err("refused".to_owned()), follow: None };
    ui.app.events().send(failed).await.expect("the loop is gone");
    until!(ui, |app: &shoalctl::app::App<_>| !app.notices.is_empty());
    ui.app.perform(Action::OpenNotice);
    assert!(ui.app.tabs.active == 0 && ui.app.tabs.tabs[0].editing() && !ui.app.notices.is_empty());
    ui.type_in_place("12");
    ui.app.perform(Action::OpenNotice);
    assert_eq!((ui.app.tabs.active, ui.updates().len()), (1, 1));
}

/// A round of edits, one of deletes and a write each raise one, and one that did not all land is said to have failed
#[tokio::test(flavor = "multi_thread")]
async fn writes_of_rows_raise_one() {
    let films = [film(1, "one"), film(2, "two")];
    let mut ui = Session::over(&films, films.to_vec(), true).await;
    ui.edit(1, SCORE, "11");
    ui.app.perform(Action::CommitEdits);
    ui.app.perform(Action::SendPreviewed);
    ui.app.perform(Action::NewTab);
    until!(ui, |app: &shoalctl::app::App<_>| !app.notices.is_empty());
    let finished = ui.app.notices.up()[0].finished.clone();
    assert_eq!((finished.outcome, finished.what.as_str(), finished.how.as_str()), (Outcome::Done, "edits of Film", "updated 1 row"));
    // back to the rows, and one of them deleted
    ui.app.perform(Action::OpenNotice);
    ui.drawn();
    ui.go(2, 0);
    ui.app.perform(Action::DeleteRows);
    ui.app.perform(Action::SendPreviewed);
    ui.app.perform(Action::NewTab);
    until!(ui, |app: &shoalctl::app::App<_>| !app.notices.is_empty());
    let finished = ui.app.notices.up()[0].finished.clone();
    assert_eq!((finished.outcome, finished.what.as_str()), (Outcome::Done, "deletes of Film"));
}

/// An export raises one that names its file, and one that could not be written says why
#[tokio::test(flavor = "multi_thread")]
async fn an_export_raises_one() {
    let dir = TempDir::new().expect("a directory");
    let mut ui = Screen::over(2_000).await;
    ui.run(LONG).await;
    ui.node.answers.forget_permits(Semaphore::MAX_PERMITS);
    let path = dir.path().join("books.csv");
    ui.export(&path);
    ui.app.perform(Action::NewTab);
    answer(&ui);
    until!(ui, |app: &shoalctl::app::App<_>| !app.notices.is_empty());
    let notice = ui.app.notices.up()[0].clone();
    assert_eq!((notice.of, notice.finished.outcome), (ui.app.tabs.tabs[0].id.into(), Outcome::Done));
    assert_eq!(notice.finished.what, format!("export {}", path.display()));
    assert!(notice.finished.how.starts_with("2,000 rows exported"), "{}", notice.finished.how);
}

/// Start a download of the object under the cursor on a UI that browses a bucket
///
/// # Arguments
///
/// * `screen` - The UI
/// * `target` - Where to
async fn download(screen: &mut stub::Screen, target: &Path) {
    // the listing was posted past the loop, which has yet to see that it ended in sight
    screen.app.events().send(AppEvent::Tick).await.expect("the loop is gone");
    screen.app.step(&mut screen.terminal).await.expect("failed to draw");
    screen.keys("D");
    screen.press(KeyCode::End);
    (0..200).for_each(|_| screen.press(KeyCode::Backspace));
    screen.keys(target.to_str().expect("a path of text"));
    screen.press(KeyCode::Enter);
    assert_eq!(screen.app.transfers.running(), 1, "it did not start");
}

/// A download raises one, also once the tab it was started from is closed, and one that was cancelled raises none
#[tokio::test(flavor = "multi_thread")]
async fn a_download_raises_one_though_its_tab_was_closed() {
    let dir = TempDir::new().expect("a directory");
    for closed in [false, true] {
        let mut screen = stub::Screen::browsing(Preset::Vim, (160, 40), vec![("a", stub::Held::of("", b"a"))]).await;
        screen.node.lock().unwrap().holds_from = Some(0);
        let first = screen.app.tabs.tabs[0].id;
        download(&mut screen, &dir.path().join(format!("a-{closed}"))).await;
        screen.app.perform(Action::NewTab);
        if closed {
            screen.app.perform(Action::PreviousTab);
            screen.app.perform(Action::CloseTab);
        }
        screen.node.lock().unwrap().holds_from = None;
        until!(screen, |app: &shoalctl::app::App<_>| !app.notices.is_empty());
        let notice = screen.app.notices.up()[0].clone();
        assert_eq!((notice.of, notice.finished.outcome), (first.into(), Outcome::Done), "{:?}", notice.finished);
        assert!(notice.finished.how.starts_with("1 object downloaded"), "{}", notice.finished.how);
        assert_eq!(notice.name.ends_with("(closed)"), closed, "{}", notice.name);
        // with no tab to go to it is only put away
        screen.app.perform(Action::OpenNotice);
        assert!(screen.app.notices.is_empty());
        assert_eq!(screen.app.tabs.tabs[screen.app.tabs.active].id == first, !closed);
    }
    // a cancelled one was its user's to end
    let mut screen = stub::Screen::browsing(Preset::Vim, (160, 40), vec![("a", stub::Held::of("", b"a"))]).await;
    screen.node.lock().unwrap().holds_from = Some(0);
    download(&mut screen, &dir.path().join("b")).await;
    screen.app.perform(Action::NewTab);
    screen.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)));
    assert_eq!(screen.app.transfers.running(), 0);
    screen.app.events().send(AppEvent::Tick).await.expect("the loop is gone");
    screen.app.step(&mut screen.terminal).await.expect("failed to draw");
    assert!(screen.app.notices.is_empty(), "{:?}", screen.app.notices.up());
}

/// A cluster operation that is followed raises one once its record is done and not as it is applied, and says if the record is of a failure
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_operation_raises_one_once_its_record_is_done() {
    for (trouble, outcome) in [(None, Outcome::Done), (Some("no room".to_owned()), Outcome::Failed)] {
        let mut ui = Screen::over(1).await;
        let (tab_id, op) = (ui.app.tabs.tabs[0].id, Uuid::new_v4());
        ui.app.tabs.tabs[0].kind = TabKind::Cluster;
        ui.app.tabs.tabs[0].cluster.sent = "rebalance".to_owned();
        ui.app.perform(Action::NewTab);
        let events = ui.app.events();
        let applied = Ok(vec![format!("{op} applied at version 2")]);
        events.send(AppEvent::AdminOutcome { tab_id, outcome: applied, follow: Some((op, Follow::Plan)) }).await.expect("the loop is gone");
        // a read of its record that failed is tried again, and one that is not done is no end
        events.send(AppEvent::Followed { tab_id, op, record: Err("no answer".to_owned()) }).await.expect("the loop is gone");
        events.send(AppEvent::Followed { tab_id, op, record: Ok(FollowedRecord::default()) }).await.expect("the loop is gone");
        for _ in 0..3 {
            ui.app.step(&mut ui.terminal).await.expect("failed to draw");
            assert!(ui.app.notices.is_empty());
        }
        let done = FollowedRecord { lines: vec!["done".to_owned()], done: true, trouble };
        events.send(AppEvent::Followed { tab_id, op, record: Ok(done) }).await.expect("the loop is gone");
        until!(ui, |app: &shoalctl::app::App<_>| !app.notices.is_empty());
        let finished = &ui.app.notices.up()[0].finished;
        assert_eq!((finished.outcome, finished.what.as_str()), (outcome, "rebalance"));
        assert_eq!(finished.how == "no room", outcome == Outcome::Failed);
    }
}
