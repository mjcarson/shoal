//! Tests for files uploaded into a bucket's tree: what is refused before anything is sent, how much of a file is held, and what
//! is left by an upload that is cancelled or that another writer got in the way of
//!
//! These run a whole [`App`](shoalctl::app::App) over the stub node of `stub/mod.rs`, whose writes are held back to look at an
//! upload part way. The same is done on a node in `examples/tmdb_dataset/tests/shoalctl_uploads.rs`.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use shoal::client::ListedObject;
use shoal::shared::checksum::crc64;
use shoal::shared::objects::MAX_PATH_BYTES;
use shoal::shared::protocol::object::{ObjectOpKind, ObjectOutcome};
use shoalctl::AppEvent;
use shoalctl::components::{ListingState, ScanRead};
use shoalctl::guard::Access;
use shoalctl::keymap::Preset;
use shoalctl::settings::Settings;
use shoalctl::uploads::{AT_ONCE, CHUNK};
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;

mod stub;

use stub::{Held, PATIENCE, Screen};

/// The screen every test is of
const SIZE: (u16, u16) = (170, 44);

/// Press a key with control held
///
/// # Arguments
///
/// * `screen` - The UI
/// * `key` - The key
fn control(screen: &mut Screen, key: char) {
    screen.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::CONTROL)));
}

/// Paste some text
///
/// # Arguments
///
/// * `screen` - The UI
/// * `text` - The text
fn paste(screen: &mut Screen, text: &str) {
    screen.app.handle_event(Event::Paste(text.to_owned()));
}

/// The UI as it is drawn
///
/// # Arguments
///
/// * `screen` - The UI
fn drawn(screen: &mut Screen) -> String {
    screen.drawn().join("\n")
}

/// A path as it is typed
///
/// # Arguments
///
/// * `path` - The path
fn text(path: &Path) -> &str {
    path.to_str().expect("a path of text")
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
            // an idle UI is sent nothing, and what is waited for may be the node's, so a step is always given an event: one
            // that is given up on would lose the event it was handed
            screen.app.events().send(AppEvent::Tick).await.expect("the UI is there");
            screen.app.step(&mut screen.terminal).await.expect("failed to draw");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(PATIENCE, waited).await;
    assert!(waited.is_ok(), "never so: {what}\n{}", drawn(screen));
}

/// Handle what is posted until the files of a path were looked for
///
/// # Arguments
///
/// * `screen` - The UI
async fn looked(screen: &mut Screen) {
    let tab = |screen: &Screen| screen.app.tabs.tabs[0].previewing_upload();
    let until = async {
        while !tab(screen) && drawn(screen).contains("looking for its files") {
            screen.app.step(&mut screen.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(PATIENCE, until).await.expect("its files were never found");
}

/// Ask to upload a path, and wait for its files to be previewed or refused
///
/// # Arguments
///
/// * `screen` - The UI
/// * `path` - The path
async fn ask(screen: &mut Screen, path: &Path) {
    screen.keys("U");
    assert!(screen.app.tabs.tabs[0].uploading_from(), "no path is asked for");
    screen.keys(text(path));
    screen.press(KeyCode::Enter);
    looked(screen).await;
}

/// Send what is previewed
///
/// # Arguments
///
/// * `screen` - The UI
fn send(screen: &mut Screen) {
    assert!(screen.app.tabs.tabs[0].previewing_upload(), "nothing is previewed:\n{}", drawn(screen));
    screen.press(KeyCode::Enter);
    assert_eq!(screen.app.transfers.uploading(), 1, "it did not start");
}

/// Handle what is posted until no upload is running
///
/// # Arguments
///
/// * `screen` - The UI
async fn ended(screen: &mut Screen) {
    until(screen, "the uploads ended", |screen| screen.app.transfers.uploading() == 0).await;
}

/// Send what is previewed, and hand back the screen once it ended
///
/// # Arguments
///
/// * `screen` - The UI
async fn sent(screen: &mut Screen) -> String {
    send(screen);
    ended(screen).await;
    drawn(screen)
}

/// The bytes of an object the node holds, if it holds it
///
/// # Arguments
///
/// * `screen` - The UI
/// * `path` - The object's path
fn held(screen: &Screen, path: &str) -> Option<Vec<u8>> {
    screen.node.lock().unwrap().objects.get(path).map(|held| held.bytes.clone())
}

/// The kinds of what the node was asked, in order
///
/// # Arguments
///
/// * `screen` - The UI
fn kinds(screen: &Screen) -> Vec<ObjectOpKind> {
    screen.node.lock().unwrap().asked.iter().map(|(kind, ..)| *kind).collect()
}

/// A file of two chunks and a bit, no two of its chunks the same
fn large() -> Vec<u8> {
    (0..2 * CHUNK + 12_345).map(|at| ((at as u32).wrapping_mul(0x9e37_79b1) >> 24) as u8).collect()
}

/// An object that is there and differs is refused until it is to be replaced, and one that is the same is not sent again
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_over_an_object_is_refused_unless_it_is_to_be_replaced() {
    let dir = TempDir::new().expect("a directory");
    for (name, bytes) in [("differs", "new"), ("fresh", "fresh"), ("longer", "new"), ("same", "same")] {
        std::fs::write(dir.path().join(name), bytes).expect("a file");
    }
    let name = dir.path().file_name().and_then(|name| name.to_str()).expect("its name").to_owned();
    let at = |file: &str| format!("{name}/{file}");
    let (differs, longer, same) = (at("differs"), at("longer"), at("same"));
    let objects = vec![
        (differs.as_str(), Held::of("", b"old")),
        (longer.as_str(), Held::of("", b"older")),
        (same.as_str(), Held::of("", b"same")),
    ];
    let mut screen = Screen::browsing(Preset::Vim, SIZE, objects).await;
    ask(&mut screen, dir.path()).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("3 in the tree already: skipped if the same and refused if not, ctrl-r replaces them"), "{shown}");
    assert!(kinds(&screen).is_empty(), "the preview asked the node something");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("1 object uploaded, 1 there already, 2 refused, 5 B sent"), "{shown}");
    assert!(shown.contains("an object is there and differs"), "{shown}");
    assert_eq!(held(&screen, &differs).as_deref(), Some(&b"old"[..]));
    assert_eq!(held(&screen, &at("fresh")).as_deref(), Some(&b"fresh"[..]));
    let puts = kinds(&screen).iter().filter(|kind| kind.writes()).count();
    assert_eq!(puts, 1, "an object that was there was written");
    // the same again, replaced: over the preview it is another write, so it is previewed again
    ask(&mut screen, dir.path()).await;
    control(&mut screen, 'r');
    let shown = drawn(&mut screen);
    assert!(shown.contains("4 in the tree already: replaced if they differ, ctrl-r refuses them"), "{shown}");
    assert_eq!(kinds(&screen).iter().filter(|kind| kind.writes()).count(), puts, "it was sent by being changed");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("2 objects uploaded, 2 there already, 6 B sent"), "{shown}");
    for path in [&differs, &longer] {
        assert_eq!(held(&screen, path).as_deref(), Some(&b"new"[..]));
    }
    // the tree has each once, at the size it has now
    screen.press(KeyCode::Enter);
    let shown = drawn(&mut screen);
    assert!(shown.contains(&format!("Posters/{name}/  4 objects, 15 B")), "{shown}");
}

/// A path that is pasted over the tree is previewed, and is sent by the next key and not before
#[tokio::test(flavor = "multi_thread")]
async fn a_pasted_path_is_previewed_then_uploaded() {
    let dir = TempDir::new().expect("a directory");
    let (still, quoted) = (dir.path().join("still.png"), dir.path().join("it's here.txt"));
    std::fs::write(&still, "a still").expect("a file");
    std::fs::write(&quoted, "notes").expect("a file");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, vec![("genre/film", Held::of("", b"film"))]).await;
    // under the directory shown
    screen.press(KeyCode::Enter);
    paste(&mut screen, &format!("{}\n", text(&still)));
    looked(&mut screen).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("1 file, 7 B, to Posters/genre/") && shown.contains("genre/still.png"), "{shown}");
    assert!(kinds(&screen).is_empty(), "it was sent before it was asked for");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("1 object uploaded, 7 B sent"), "{shown}");
    assert_eq!(held(&screen, "genre/still.png").as_deref(), Some(&b"a still"[..]));
    let said = screen.node.lock().unwrap().objects["genre/still.png"].attributes.content_type.clone();
    assert_eq!(said, "image/png");
    // a name as terminals write it: as it is, quoted, escaped, or as a URL, and two at once
    let url = format!("file://{}", text(&quoted).replace('\'', "%27").replace(' ', "%20"));
    let single = format!("'{}'", text(&quoted).replace('\'', r"'\''"));
    let escaped = text(&quoted).replace('\'', r"\'").replace(' ', r"\ ");
    for (pasted, files) in [
        (text(&quoted).to_owned(), 1),
        (format!("{single} "), 1),
        (escaped, 1),
        (url.clone(), 1),
        (format!("{single} {}", text(&still)), 2),
        (format!("{url}\r\nfile://{}", text(&still)), 2),
    ] {
        paste(&mut screen, &pasted);
        looked(&mut screen).await;
        let shown = drawn(&mut screen);
        assert!(shown.contains("genre/it's here.txt"), "{pasted}\n{shown}");
        assert!(shown.contains(&format!("of {files})")), "{pasted}\n{shown}");
        screen.press(KeyCode::Esc);
        assert!(!screen.app.tabs.tabs[0].previewing_upload(), "it was not forgotten");
    }
    // one that names nothing says so, under what was pasted
    paste(&mut screen, &format!("{} /no/such/file", text(&still)));
    looked(&mut screen).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("/no/such/file: No such file or directory"), "{shown}");
    assert!(screen.app.tabs.tabs[0].uploading_from() && !screen.app.tabs.tabs[0].previewing_upload());
    assert_eq!(kinds(&screen).iter().filter(|kind| kind.writes()).count(), 1, "more was sent than was asked for");
}

/// What is pasted where text is typed is typed there, its lines as one and nothing of it run
#[tokio::test(flavor = "multi_thread")]
async fn a_paste_is_typed_where_text_is() {
    let dir = TempDir::new().expect("a directory");
    std::fs::write(dir.path().join("a"), "a").expect("a file");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, vec![("b", Held::of("", b"b"))]).await;
    // the path of an upload
    screen.keys("U");
    paste(&mut screen, text(&dir.path().join("a")));
    assert!(kinds(&screen).is_empty());
    screen.press(KeyCode::Enter);
    looked(&mut screen).await;
    assert!(screen.app.tabs.tabs[0].previewing_upload(), "{}", drawn(&mut screen));
    // over the preview it is nothing's
    paste(&mut screen, text(&dir.path().join("a")));
    assert!(!screen.app.tabs.tabs[0].uploading_from());
    screen.press(KeyCode::Esc);
    // the path of a download
    screen.keys("D");
    paste(&mut screen, "pasted");
    assert!(drawn(&mut screen).contains("./bpasted"));
    screen.press(KeyCode::Esc);
    // and the query box, whose `Enter` is the user's to press
    screen.app.query_focused = true;
    screen.app.tabs.clear_query();
    paste(&mut screen, "SELECT * FROM Film\r\nWHERE id = 1\n");
    assert_eq!(screen.app.tabs.tabs[0].query, "SELECT * FROM Film\nWHERE id = 1");
    assert!(screen.app.tabs.tabs[0].browser.is_some(), "it was run");
}

/// A directory's files keep their paths under its name, and what is no file is left out
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_keeps_its_relative_paths() {
    let dir = TempDir::new().expect("a directory");
    let stills = dir.path().join("stills");
    std::fs::create_dir_all(stills.join("deep/er")).expect("directories");
    for name in ["one", "deep/two", "deep/er/three"] {
        std::fs::write(stills.join(name), name).expect("a file");
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(&stills, stills.join("deep/loop")).expect("a link");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
    ask(&mut screen, &stills).await;
    #[cfg(unix)]
    assert!(drawn(&mut screen).contains("1 of its entries left out, being links or no files"));
    let shown = sent(&mut screen).await;
    assert!(shown.contains("3 objects uploaded"), "{shown}");
    for name in ["one", "deep/two", "deep/er/three"] {
        assert_eq!(held(&screen, &format!("stills/{name}")).as_deref(), Some(name.as_bytes()));
    }
    assert_eq!(screen.node.lock().unwrap().objects.len(), 3);
    // and they are in the tree with no listing read again
    assert!(shown.contains("Posters/  3 objects"), "{shown}");
}

/// A directory with one path too long for a bucket is refused whole, before anything is sent
#[tokio::test(flavor = "multi_thread")]
async fn a_path_too_long_is_refused_before_any_is_sent() {
    let dir = TempDir::new().expect("a directory");
    let root = dir.path().join("d");
    // a name may be 255 bytes, so it takes a few of them
    let name = "n".repeat(250);
    let mut deep = root.clone();
    (0..MAX_PATH_BYTES / 251).for_each(|_| deep.push(&name));
    std::fs::create_dir_all(&deep).expect("directories");
    std::fs::write(root.join("fine"), "fine").expect("a file");
    std::fs::write(deep.join("a-name-that-is-one-too-many"), "long").expect("a file");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
    ask(&mut screen, &root).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("nothing was sent"), "{shown}");
    assert!(!screen.app.tabs.tabs[0].previewing_upload());
    assert!(kinds(&screen).is_empty(), "something was sent");
    // without that one the rest may go
    std::fs::remove_dir_all(root.join(&name)).expect("removed");
    screen.press(KeyCode::Enter);
    looked(&mut screen).await;
    let shown = sent(&mut screen).await;
    assert!(shown.contains("1 object uploaded"), "{shown}");
}

/// A large file is put and appended a chunk at a time, each answered before the next, and is what was read
#[tokio::test(flavor = "multi_thread")]
async fn a_large_file_is_sent_a_chunk_at_a_time() {
    let dir = TempDir::new().expect("a directory");
    let (path, bytes) = (dir.path().join("reel"), large());
    std::fs::write(&path, &bytes).expect("a file");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
    screen.node.lock().unwrap().holds_writes = Some(2);
    ask(&mut screen, &path).await;
    send(&mut screen);
    until(&mut screen, "two chunks are there", |screen| screen.node.lock().unwrap().written == 2).await;
    until(&mut screen, "it says so", |screen| screen.app.transfers.summary().is_some_and(|said| said == "1 upload, 99%")).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("0 of 1 object, 32.0 MiB of 32.0 MiB"), "{shown}");
    screen.node.lock().unwrap().holds_writes = None;
    ended(&mut screen).await;
    let node = screen.node.lock().unwrap();
    let writes: Vec<_> = node.asked.iter().filter(|(kind, ..)| kind.writes()).map(|(kind, _, _, length)| (*kind, *length)).collect();
    let chunk = CHUNK as u64;
    assert_eq!(writes, [(ObjectOpKind::Put, chunk), (ObjectOpKind::Append, chunk), (ObjectOpKind::Append, 12_345)]);
    assert_eq!(node.most_writing, 1, "a chunk was sent before the last was answered");
    assert_eq!(node.objects["reel"].checksum(), crc64(&bytes));
}

/// A cancel waits for what is being sent, then deletes what was written, and takes a replaced object out of the tree
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_upload_deletes_what_it_wrote() {
    let dir = TempDir::new().expect("a directory");
    let path = dir.path().join("reel");
    std::fs::write(&path, large()).expect("a file");
    let objects = vec![("reel", Held::of("", b"old")), ("still", Held::of("", b"still"))];
    let mut screen = Screen::browsing(Preset::Vim, SIZE, objects).await;
    // `still` is marked, and stays so whatever becomes of the one before it
    screen.press(KeyCode::Down);
    screen.keys("x");
    ask(&mut screen, &path).await;
    control(&mut screen, 'r');
    let shown = drawn(&mut screen);
    assert!(shown.contains("a cancel or a failure leaves nothing at its path"), "{shown}");
    screen.node.lock().unwrap().holds_writes = Some(1);
    send(&mut screen);
    until(&mut screen, "an append is on its way", |screen| kinds(screen).last() == Some(&ObjectOpKind::Append)).await;
    control(&mut screen, 'c');
    // it is asked to stop and has not, since the append may still land
    for _ in 0..5 {
        screen.app.step(&mut screen.terminal).await.expect("failed to draw");
    }
    assert_eq!(kinds(&screen).last(), Some(&ObjectOpKind::Append), "it was cleaned up under a write on its way");
    let shown = drawn(&mut screen);
    assert!(shown.contains("cancelling: what was being sent is waited for, then deleted"), "{shown}");
    screen.node.lock().unwrap().holds_writes = None;
    ended(&mut screen).await;
    assert_eq!(held(&screen, "reel"), None, "a part of it is left");
    assert_eq!(kinds(&screen).last(), Some(&ObjectOpKind::Delete));
    assert!(screen.app.transfers.left_in_part().is_empty());
    let shown = drawn(&mut screen);
    assert!(shown.contains("cancelled with 0 objects uploaded"), "{shown}");
    assert!(shown.contains("Posters/  1 object, 5 B  1 object marked, 5 B"), "{shown}");
}

/// A listing still being read when a file lands may hand it out as well, or as it was, and the tree has it once as it is
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_read_beside_an_upload_counts_it_once() {
    let dir = TempDir::new().expect("a directory");
    let path = dir.path().join("a");
    std::fs::write(&path, "landed").expect("a file");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
    ask(&mut screen, &path).await;
    let shown = sent(&mut screen).await;
    assert!(shown.contains("Posters/  1 object, 6 B"), "{shown}");
    let listed = |path: &str, size| ListedObject {
        path: path.to_owned(),
        object: 7,
        content_version: 1,
        size,
        created_ms: 1_000,
        modified_ms: 61_000,
        content_type: String::new(),
    };
    let (id, alive) = (screen.app.tabs.tabs[0].id, screen.app.tabs.tabs[0].scan.alive.clone());
    screen.app.handle_bucket_page(id, &alive, Ok(vec![listed("a", 3), listed("b", 1)]), ScanRead::default(), ListingState::Done);
    let shown = drawn(&mut screen);
    assert!(shown.contains("Posters/  2 objects, 7 B"), "{shown}");
}

/// An object another writer put at the path part way is neither deleted nor taken for this upload's
#[tokio::test(flavor = "multi_thread")]
async fn another_writers_object_is_left_alone() {
    let dir = TempDir::new().expect("a directory");
    let path = dir.path().join("reel");
    std::fs::write(&path, large()).expect("a file");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
    screen.node.lock().unwrap().holds_writes = Some(1);
    ask(&mut screen, &path).await;
    send(&mut screen);
    until(&mut screen, "an append is on its way", |screen| kinds(screen).last() == Some(&ObjectOpKind::Append)).await;
    {
        let mut node = screen.node.lock().unwrap();
        node.objects.insert("reel".to_owned(), Held { object: 99, ..Held::of("", b"theirs") });
        node.holds_writes = None;
    }
    ended(&mut screen).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("another object was put at its path while it was sent"), "{shown}");
    assert!(held(&screen, "reel").is_some_and(|bytes| bytes.starts_with(b"theirs")), "their object is gone");
    assert!(!kinds(&screen).contains(&ObjectOpKind::Delete));
}

/// A file that changes between its preview and its turn is refused, and nothing of it is sent
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_changed_since_it_was_previewed_is_refused() {
    let dir = TempDir::new().expect("a directory");
    let path = dir.path().join("notes");
    std::fs::write(&path, "as previewed").expect("a file");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
    ask(&mut screen, &path).await;
    std::fs::write(&path, "and then some more").expect("a file");
    let shown = sent(&mut screen).await;
    assert!(shown.contains("1 refused") && shown.contains("changed since it was previewed"), "{shown}");
    assert!(kinds(&screen).is_empty(), "something of it was sent");
}

/// A bucket that takes no write ends the upload rather than being asked for each file
#[tokio::test(flavor = "multi_thread")]
async fn a_bucket_that_takes_no_write_ends_the_upload() {
    let dir = TempDir::new().expect("a directory");
    for at in 0..50 {
        std::fs::write(dir.path().join(format!("{at}")), "a file").expect("a file");
    }
    let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
    screen.node.lock().unwrap().refuses_writes = Some(ObjectOutcome::UnknownBucket);
    ask(&mut screen, dir.path()).await;
    let shown = sent(&mut screen).await;
    assert!(shown.contains("UnknownBucket: it takes no write, with 0 objects uploaded"), "{shown}");
    let puts = kinds(&screen).iter().filter(|kind| kind.writes()).count();
    assert!(puts <= AT_ONCE, "{puts} files were tried");
}

/// Quitting waits for an upload to delete what it wrote, unless it is asked for again
#[tokio::test(flavor = "multi_thread")]
async fn quitting_cleans_up_first() {
    for again in [false, true] {
        let dir = TempDir::new().expect("a directory");
        let path = dir.path().join("reel");
        std::fs::write(&path, large()).expect("a file");
        let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
        screen.node.lock().unwrap().holds_writes = Some(1);
        ask(&mut screen, &path).await;
        send(&mut screen);
        until(&mut screen, "an append is on its way", |screen| kinds(screen).last() == Some(&ObjectOpKind::Append)).await;
        screen.keys("q");
        assert!(!screen.app.quitting(), "it did not wait");
        let shown = drawn(&mut screen);
        assert!(shown.contains("cleaning up after the uploads, then exiting; q exits now"), "{shown}");
        if again {
            screen.keys("q");
            assert!(screen.app.quitting());
            // and what is left is told
            assert_eq!(screen.app.transfers.left_in_part(), ["reel"]);
            continue;
        }
        screen.node.lock().unwrap().holds_writes = None;
        until(&mut screen, "it exits", |screen| screen.app.quitting()).await;
        assert_eq!(held(&screen, "reel"), None, "a part of it is left");
        assert!(screen.app.transfers.left_in_part().is_empty());
    }
    // with nothing being uploaded there is nothing to wait for
    let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
    screen.keys("q");
    assert!(screen.app.quitting());
}

/// Closing the last tab waits as quitting does, takes any key while there is no tab, and exits at once if it is asked for again
#[tokio::test(flavor = "multi_thread")]
async fn closing_the_last_tab_cleans_up_first() {
    for again in [false, true] {
        let dir = TempDir::new().expect("a directory");
        let path = dir.path().join("reel");
        std::fs::write(&path, large()).expect("a file");
        let mut screen = Screen::browsing(Preset::Vim, SIZE, Vec::new()).await;
        screen.node.lock().unwrap().holds_writes = Some(1);
        ask(&mut screen, &path).await;
        send(&mut screen);
        until(&mut screen, "an append is on its way", |screen| kinds(screen).last() == Some(&ObjectOpKind::Append)).await;
        screen.keys("-");
        assert!(screen.app.tabs.tabs.is_empty() && !screen.app.quitting(), "it did not wait");
        let shown = drawn(&mut screen);
        assert!(shown.contains("cleaning up after the uploads"), "{shown}");
        // none of these has a tab to act on
        screen.keys("jxUDi");
        screen.press(KeyCode::Esc);
        screen.press(KeyCode::Enter);
        paste(&mut screen, text(&path));
        assert!(!screen.app.quitting(), "one of them exited");
        if again {
            screen.keys("-");
            assert!(screen.app.quitting(), "asked for again, it still waited");
            continue;
        }
        screen.node.lock().unwrap().holds_writes = None;
        until(&mut screen, "it exits", |screen| screen.app.quitting()).await;
        assert_eq!(held(&screen, "reel"), None, "a part of it is left");
    }
}

/// A session that may not write is refused before a path is typed, and a paste is refused too
#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_session_uploads_nothing() {
    let dir = TempDir::new().expect("a directory");
    let path = dir.path().join("a");
    std::fs::write(&path, "a").expect("a file");
    let access: Access = Settings::default().read_only().access;
    let mut screen = Screen::browsing_as(access, Preset::Plain, SIZE, vec![("b", Held::of("", b"b"))]).await;
    for pasted in [false, true] {
        match pasted {
            true => paste(&mut screen, text(&path)),
            false => control(&mut screen, 'u'),
        }
        assert!(!screen.app.tabs.tabs[0].uploading_from());
        let shown = drawn(&mut screen);
        assert!(shown.contains("this session is read-only, so the upload was not sent"), "{shown}");
        screen.app.tabs.tabs[0].error = None;
    }
    assert!(kinds(&screen).is_empty());
}

/// A large object is told from a file by its bytes, since its node knows no checksum of it
#[tokio::test(flavor = "multi_thread")]
async fn a_large_object_is_told_from_a_file_by_its_bytes() {
    let dir = TempDir::new().expect("a directory");
    let (path, bytes) = (dir.path().join("reel"), large());
    std::fs::write(&path, &bytes).expect("a file");
    let mut other = bytes.clone();
    *other.last_mut().expect("a byte") ^= 1;
    for (there, said) in [(&bytes, "1 there already"), (&other, "an object is there and differs")] {
        let mut screen = Screen::browsing(Preset::Vim, SIZE, vec![("reel", Held::of("", there))]).await;
        ask(&mut screen, &path).await;
        let shown = sent(&mut screen).await;
        assert!(shown.contains(said), "{shown}");
        assert!(!kinds(&screen).iter().any(|kind| kind.writes()), "it was sent");
    }
}
