//! Tests for objects deleted from a bucket's tree: what is previewed before anything is sent, what is said of one that is gone
//! already, and what the tree has as each delete is answered
//!
//! These run a whole [`App`](shoalctl::app::App) over the stub node of `stub/mod.rs`, whose writes are held back to look at a
//! delete part way. It grants no listing, so a directory of a tree that was not read whole is deleted on a node, in
//! `examples/tmdb_dataset/tests/shoalctl_deletes.rs`.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use shoal::shared::protocol::object::{ObjectOpKind, ObjectOutcome};
use shoalctl::AppEvent;
use shoalctl::components::{Chosen, ListingState};
use shoalctl::deletes::AT_ONCE;
use shoalctl::guard::Access;
use shoalctl::keymap::Preset;
use shoalctl::settings::Settings;
use std::time::Duration;
use tempfile::TempDir;

mod stub;

use stub::{Held, PATIENCE, Screen};

/// The screen every test is of
const SIZE: (u16, u16) = (170, 44);

/// The UI as it is drawn
///
/// # Arguments
///
/// * `screen` - The UI
fn drawn(screen: &mut Screen) -> String {
    screen.drawn().join("\n")
}

/// Browse a bucket of objects of three bytes each, by the vim preset
///
/// # Arguments
///
/// * `paths` - Their paths
async fn browsing(paths: &[&str]) -> Screen {
    Screen::browsing(Preset::Vim, SIZE, paths.iter().map(|path| (*path, Held::of("", b"abc"))).collect()).await
}

/// Handle what is posted until something is so
///
/// # Arguments
///
/// * `screen` - The UI
/// * `what` - What is waited for
/// * `so` - Whether it is
async fn until(screen: &mut Screen, what: &str, so: impl Fn(&Screen) -> bool) {
    let waited = async {
        while !so(screen) {
            screen.app.step(&mut screen.terminal).await.expect("failed to draw");
            // the task that sends runs beside this one
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(PATIENCE, waited).await.unwrap_or_else(|_| panic!("it never was so that {what}"));
}

/// Send what is previewed
///
/// # Arguments
///
/// * `screen` - The UI
fn send(screen: &mut Screen) {
    assert!(screen.app.tabs.tabs[0].previewing_delete(), "nothing is previewed");
    screen.press(KeyCode::Enter);
    // the loop would have been woken by the key, which the test hands over by itself
    screen.app.events().try_send(AppEvent::Tick).expect("the UI is gone");
}

/// Send what is previewed, and hand back the screen once it ended
///
/// # Arguments
///
/// * `screen` - The UI
async fn sent(screen: &mut Screen) -> String {
    send(screen);
    until(screen, "the delete ended", |screen| screen.app.transfers.running() == 0).await;
    drawn(screen)
}

/// The paths of what the node was asked to delete, in the order of their bytes, nothing else having been asked of it
///
/// # Arguments
///
/// * `screen` - The UI
fn deleted(screen: &Screen) -> Vec<String> {
    let node = screen.node.lock().unwrap();
    let mut paths: Vec<String> = node.asked.iter().map(|(_, path, ..)| path.clone()).collect();
    assert!(node.asked.iter().all(|(kind, ..)| *kind == ObjectOpKind::Delete), "more than deletes were sent");
    paths.sort();
    paths
}

/// The paths of the objects the node holds, in the order of their bytes
///
/// # Arguments
///
/// * `screen` - The UI
fn held(screen: &Screen) -> Vec<String> {
    let mut paths: Vec<String> = screen.node.lock().unwrap().objects.keys().cloned().collect();
    paths.sort();
    paths
}

/// Every path a directory's delete would remove is previewed, however many there are, before any is sent
#[tokio::test(flavor = "multi_thread")]
async fn a_directorys_delete_previews_every_path_before_any_is_sent() {
    let paths: Vec<String> = (0..100).map(|at| format!("genre/shelf-{}/film-{at:03}", at % 3)).collect();
    let mut all: Vec<&str> = paths.iter().map(String::as_str).collect();
    all.push("genre-2/other");
    let mut screen = browsing(&all).await;
    screen.keys("d");
    let shown = drawn(&mut screen);
    assert!(shown.contains("--- preview: enter deletes, esc forgets ---"), "{shown}");
    assert!(shown.contains("100 objects, 300 B, of Posters/genre/"), "{shown}");
    assert!(shown.contains("whatever is at a path by then is deleted, and nothing brings it back"), "{shown}");
    assert!(!shown.contains("incomplete"), "{shown}");
    // scrolled to its end, it has named each
    let mut seen = String::new();
    for _ in 0..100 {
        seen += &drawn(&mut screen);
        screen.keys("j");
    }
    for path in &paths {
        assert!(seen.contains(path), "{path} was not previewed");
    }
    assert!(drawn(&mut screen).contains(" to 100 of 100)"));
    // in the order of their paths, so the last one drawn is the last there is
    let picked = screen.app.tabs.tabs[0].browser.as_ref().and_then(|browser| browser.picked()).expect("a directory");
    assert!(picked.objects.is_sorted_by(|a, b| a.path < b.path), "they are in no order");
    assert!(!seen.contains("genre-2/other"), "a path that would stay was previewed");
    assert!(deleted(&screen).is_empty(), "one was sent before it was asked for");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("100 objects deleted, 300 B freed"), "{shown}");
    let mut sorted = paths.clone();
    sorted.sort();
    assert_eq!(deleted(&screen), sorted, "what was sent is not what was previewed");
    assert_eq!(held(&screen), ["genre-2/other"]);
    // and the tree has let go of them, and of the directory, with no listing read again
    assert!(shown.contains("Posters/  1 object, 3 B"), "{shown}");
    let on = screen.app.tabs.tabs[0].browser.as_ref().and_then(|browser| browser.under_cursor());
    assert!(matches!(on, Some(Chosen::Directory { path, .. }) if path == "genre-2/"), "{shown}");
}

/// A delete that finds nothing at a path is done, says so, and has the tree let go of it
#[tokio::test(flavor = "multi_thread")]
async fn an_object_already_gone_is_said_to_be_gone() {
    let mut screen = browsing(&["in/gone", "in/there", "stays"]).await;
    // another writer was there first
    screen.node.lock().unwrap().objects.remove("in/gone");
    screen.keys("d");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("1 object deleted, 1 gone already, 3 B freed"), "{shown}");
    assert!(!shown.contains("refused"), "{shown}");
    assert!(shown.contains("✓ Posters/in/"), "it is not drawn as done:\n{shown}");
    assert!(shown.contains("Posters/  1 object, 3 B"), "{shown}");
}

/// What is marked is deleted, wherever it is, once each and nothing beside it
#[tokio::test(flavor = "multi_thread")]
async fn what_is_marked_is_deleted_once_each() {
    let mut screen = browsing(&["a/one", "a/two", "b/one", "b/two", "c"]).await;
    // `a/one`, then `a/` that it is in, then `c`
    screen.press(KeyCode::Enter);
    screen.keys("xhx");
    screen.press(KeyCode::Down);
    screen.keys("x");
    screen.keys("d");
    let shown = drawn(&mut screen);
    assert!(shown.contains("3 objects, 9 B, of Posters/"), "{shown}");
    let shown = sent(&mut screen).await;
    assert_eq!(deleted(&screen), ["a/one", "a/two", "c"]);
    assert_eq!(held(&screen), ["b/one", "b/two"]);
    assert!(!shown.contains("marked"), "its marks were kept:\n{shown}");
}

/// The tree lets go of an object as its delete is answered, and a directory comes back once something lands in it
#[tokio::test(flavor = "multi_thread")]
async fn the_tree_drops_each_as_it_is_answered() {
    let mut screen = browsing(&["in/a", "in/b", "in/c"]).await;
    screen.press(KeyCode::Enter);
    screen.press(KeyCode::Enter);
    screen.answered().await;
    screen.node.lock().unwrap().asked.clear();
    // the open object is one of them, and is closed with it
    assert!(drawn(&mut screen).contains("in/a"));
    screen.press(KeyCode::Char('h'));
    screen.node.lock().unwrap().holds_writes = Some(2);
    screen.keys("d");
    send(&mut screen);
    until(&mut screen, "two are gone", |screen| {
        screen.app.tabs.tabs[0].browser.as_ref().is_some_and(|browser| browser.totals() == (1, 3))
    })
    .await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("2 of 3 objects"), "{shown}");
    assert!(shown.contains("1 delete, 66%"), "the status bar does not count it:\n{shown}");
    screen.node.lock().unwrap().holds_writes = None;
    until(&mut screen, "the delete ended", |screen| screen.app.transfers.running() == 0).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("Posters/  0 objects") && shown.contains("there are no objects here"), "{shown}");
    assert!(screen.app.tabs.tabs[0].browser.as_ref().is_some_and(|browser| browser.preview.is_none()));
    // a file uploaded to the directory brings it back
    let dir = TempDir::new().expect("a directory");
    let path = dir.path().join("in");
    std::fs::create_dir(&path).expect("a directory");
    std::fs::write(path.join("d"), "d").expect("a file");
    screen.app.handle_event(Event::Paste(path.to_str().expect("a path of text").to_owned()));
    until(&mut screen, "it is previewed", |screen| screen.app.tabs.tabs[0].previewing_upload()).await;
    screen.press(KeyCode::Enter);
    until(&mut screen, "the upload ended", |screen| screen.app.transfers.running() == 0).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("Posters/  1 object, 1 B") && shown.contains("in/"), "{shown}");
}

/// A cancel waits for those that were sent and begins no more, and no more than so many are sent at once
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_delete_waits_for_what_it_sent() {
    let paths: Vec<String> = (0..3 * AT_ONCE).map(|at| format!("in/{at:03}")).collect();
    let mut screen = browsing(&paths.iter().map(String::as_str).collect::<Vec<_>>()).await;
    screen.node.lock().unwrap().holds_writes = Some(0);
    screen.keys("d");
    send(&mut screen);
    screen.asked_while_stepping(AT_ONCE).await;
    // time for one more to be sent, were it to be
    for _ in 0..3 {
        screen.app.step(&mut screen.terminal).await.expect("failed to draw");
    }
    assert_eq!(deleted(&screen).len(), AT_ONCE);
    let key = KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
    screen.app.handle_event(Event::Key(key));
    let shown = drawn(&mut screen);
    assert!(shown.contains("cancelling: the deletes that were sent are waited for"), "{shown}");
    assert_eq!(screen.app.transfers.running(), 1, "what it sent was not waited for");
    screen.node.lock().unwrap().holds_writes = None;
    until(&mut screen, "the delete ended", |screen| screen.app.transfers.running() == 0).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains(&format!("cancelled with {AT_ONCE} objects deleted")), "{shown}");
    assert_eq!(deleted(&screen).len(), AT_ONCE, "more were sent once it was cancelled");
    assert_eq!(held(&screen).len(), 2 * AT_ONCE);
    assert!(shown.contains(&format!("Posters/  {} objects", 2 * AT_ONCE)), "{shown}");
}

/// Quitting does not wait for a delete, which leaves nothing half written
#[tokio::test(flavor = "multi_thread")]
async fn quitting_does_not_wait_for_a_delete() {
    let mut screen = browsing(&["a"]).await;
    screen.node.lock().unwrap().holds_writes = Some(0);
    screen.keys("d");
    send(&mut screen);
    screen.asked_while_stepping(1).await;
    screen.keys("q");
    assert!(screen.app.quitting());
}

/// One that is refused is named and stays, the others going, and a bucket that takes no write ends the delete
#[tokio::test(flavor = "multi_thread")]
async fn one_that_is_refused_does_not_stop_the_others() {
    let mut screen = browsing(&["in/a", "in/b", "in/c"]).await;
    screen.node.lock().unwrap().refuses_paths.insert("in/b".to_owned(), ObjectOutcome::BadPath);
    screen.keys("d");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("2 objects deleted, 1 refused"), "{shown}");
    assert!(shown.contains("in/b: BadPath: it takes no write"), "{shown}");
    assert!(shown.contains("Posters/  1 object, 3 B"), "{shown}");
    let paths: Vec<String> = (0..3 * AT_ONCE).map(|at| format!("{at}")).collect();
    let mut screen = browsing(&paths.iter().map(String::as_str).collect::<Vec<_>>()).await;
    screen.node.lock().unwrap().refuses_writes = Some(ObjectOutcome::UnknownBucket);
    paths.iter().for_each(|_| screen.keys("x"));
    screen.keys("d");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("UnknownBucket: it takes no write, with 0 objects deleted"), "{shown}");
    assert!(deleted(&screen).len() <= AT_ONCE, "{} were tried", deleted(&screen).len());
}

/// A preview that is forgotten deletes nothing, and a session that may not write is refused before there is one
#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_deleted_that_was_not_confirmed() {
    let mut screen = browsing(&["a", "b"]).await;
    screen.keys("d");
    screen.press(KeyCode::Esc);
    assert!(!screen.app.tabs.tabs[0].previewing_delete(), "it was not forgotten");
    // nor does the query box, once it has the keys, leave one behind to be sent
    screen.keys("d");
    screen.keys(" q");
    assert!(!screen.app.tabs.tabs[0].previewing_delete(), "it was left under the query box");
    let access: Access = Settings::default().read_only().access;
    let objects = vec![("a", Held::of("", b"a"))];
    let mut screen_read_only = Screen::browsing_as(access, Preset::Plain, SIZE, objects).await;
    screen_read_only.press(KeyCode::Delete);
    assert!(!screen_read_only.app.tabs.tabs[0].previewing_delete());
    let shown = drawn(&mut screen_read_only);
    assert!(shown.contains("this session is read-only, so the object delete was not sent"), "{shown}");
    assert!(deleted(&screen).is_empty() && deleted(&screen_read_only).is_empty());
}

/// Where the tree was not read whole the preview says the whole directory goes, and a listing that is refused is told of
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_read_in_part_goes_whole() {
    let mut screen = browsing(&["in/a", "in/b", "out"]).await;
    let part = |screen: &mut Screen| {
        let browser = screen.app.tabs.tabs[0].browser.as_mut().expect("a tree");
        browser.state = ListingState::Paused;
    };
    part(&mut screen);
    screen.keys("d");
    let shown = drawn(&mut screen);
    assert!(shown.contains("2 objects, 6 B read so far, of Posters/in/"), "{shown}");
    assert!(shown.contains("everything under in/ is deleted, those among it"), "{shown}");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("the bucket could not be listed for the rest"), "{shown}");
    assert!(deleted(&screen).is_empty(), "{shown}");
    // an object by itself needs no listing
    screen.press(KeyCode::Down);
    screen.keys("d");
    let shown = drawn(&mut screen);
    assert!(shown.contains("1 object, 3 B, of Posters/out") && !shown.contains("is deleted, those"), "{shown}");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("1 object deleted"), "{shown}");
    assert_eq!(deleted(&screen), ["out"]);
}
