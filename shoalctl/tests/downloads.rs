//! Tests for objects of a bucket's tree downloaded to files: how much is held of one, what is left by one that is
//! cancelled, and that nothing is written outside the target
//!
//! These run a whole [`App`](shoalctl::app::App) over the stub node of `stub/mod.rs`, whose reads are held back to look at a
//! download part way. The same is done on a node in `examples/tmdb_dataset/tests/shoalctl_downloads.rs`.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use shoal::shared::checksum::{Crc64, crc64};
use shoal::shared::protocol::object::ObjectOpKind;
use shoalctl::downloads::{AT_ONCE, RANGE};
use shoalctl::keymap::Preset;
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::TempDir;

mod stub;

use stub::{Held, PATIENCE, Screen};

/// The screen every test but one is of
const SIZE: (u16, u16) = (160, 40);

/// Press a key with control held
///
/// # Arguments
///
/// * `screen` - The UI
/// * `key` - The key
fn control(screen: &mut Screen, key: char) {
    screen.app.handle_event(Event::Key(KeyEvent::new(KeyCode::Char(key), KeyModifiers::CONTROL)));
}

/// Ask to download what is marked or under the cursor, and type where to in place of what is offered
///
/// # Arguments
///
/// * `screen` - The UI
/// * `target` - The path
fn type_target(screen: &mut Screen, target: &str) {
    screen.keys("D");
    assert!(screen.app.tabs.tabs[0].prompting(), "no path is asked for");
    screen.press(KeyCode::End);
    (0..200).for_each(|_| screen.press(KeyCode::Backspace));
    screen.keys(target);
}

/// Start a download
///
/// # Arguments
///
/// * `screen` - The UI
/// * `target` - Where to
fn download(screen: &mut Screen, target: &Path) {
    type_target(screen, target.to_str().expect("a path of text"));
    screen.press(KeyCode::Enter);
    let shown = drawn(screen);
    assert_eq!(screen.app.transfers.running(), 1, "it did not start:\n{shown}");
}

/// Handle what is posted until no download is running
///
/// # Arguments
///
/// * `screen` - The UI
async fn ended(screen: &mut Screen) {
    let ended = async {
        while screen.app.transfers.running() > 0 {
            screen.app.step(&mut screen.terminal).await.expect("failed to draw");
        }
    };
    tokio::time::timeout(PATIENCE, ended).await.expect("the download never ended");
}

/// Wait until something is so
///
/// # Arguments
///
/// * `what` - What is waited for
/// * `so` - Whether it is
async fn until(what: &str, so: impl Fn() -> bool) {
    let waited = async {
        while !so() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(PATIENCE, waited).await.unwrap_or_else(|_| panic!("never so: {what}"));
}

/// Every file under a directory, by its path from it, in order
///
/// # Arguments
///
/// * `root` - The directory
fn files(root: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut within = vec![root.to_owned()];
    while let Some(directory) = within.pop() {
        for entry in std::fs::read_dir(&directory).expect("a directory").map(|entry| entry.expect("an entry").path()) {
            match entry.is_dir() && !entry.is_symlink() {
                true => within.push(entry),
                false => found.push(entry.strip_prefix(root).expect("under it").to_str().expect("text").to_owned()),
            }
        }
    }
    found.sort();
    found
}

/// The CRC-64/NVME of a file, read back from disk
///
/// # Arguments
///
/// * `path` - The file
fn checksum(path: &Path) -> u64 {
    let mut crc = Crc64::new();
    std::fs::read(path).expect("the file").chunks(1 << 20).for_each(|piece| crc.update(piece));
    crc.finish()
}

/// The downloads as they are drawn
///
/// # Arguments
///
/// * `screen` - The UI
fn drawn(screen: &mut Screen) -> String {
    screen.drawn().join("\n")
}

/// An object of four ranges and a bit, no two of its ranges the same
fn large() -> Held {
    let bytes: Vec<u8> = (0..4 * RANGE + 12_345).map(|at| (at / 7 + at / RANGE) as u8).collect();
    Held::of("", &bytes)
}

/// A download is written as it is read, a range at a time, and its file matches its object's checksum
#[tokio::test(flavor = "multi_thread")]
async fn a_download_is_streamed_and_its_file_matches() {
    let dir = TempDir::new().expect("a directory");
    let target = dir.path().join("a.bin");
    let held = large();
    let mut screen = Screen::browsing(Preset::Vim, SIZE, vec![("a.bin", held.clone())]).await;
    // nothing past the second range is answered
    screen.node.lock().unwrap().holds_from = Some(2 * RANGE as u64);
    download(&mut screen, &target);
    // so what was answered is in a file, which is not the target's yet
    let partial = || files(dir.path()).into_iter().map(|name| dir.path().join(name)).next();
    until("two ranges are in the partial file", || {
        partial().is_some_and(|path| path.metadata().is_ok_and(|file| file.len() == 2 * RANGE as u64))
    })
    .await;
    assert!(!target.exists(), "a file part way is at its own path");
    let name = files(dir.path()).pop().expect("a partial file");
    assert!(name.starts_with(".shoalctl-") && name.ends_with(".part"), "{name}");
    // it says how far it has got
    let shown = drawn(&mut screen);
    assert!(shown.contains("0 of 1 object, 8.0 MiB of 16.0 MiB"), "{shown}");
    assert!(shown.contains("1 download, 49%"), "{shown}");
    screen.node.lock().unwrap().holds_from = None;
    ended(&mut screen).await;
    let shown = drawn(&mut screen);
    assert_eq!(files(dir.path()), ["a.bin"], "{shown}");
    assert_eq!(checksum(&target), held.checksum());
    // each range was asked for once, and none was more than a node answers at once
    let asked: Vec<_> = screen.requests().into_iter().filter(|(kind, ..)| *kind == ObjectOpKind::Read).collect();
    let expected: Vec<_> =
        (0..5).map(|at| (ObjectOpKind::Read, at * RANGE as u64, RANGE as u64)).collect();
    assert_eq!(asked, expected);
    let shown = drawn(&mut screen);
    assert!(shown.contains("1 object downloaded, 16.0 MiB read in "), "{shown}");
    // the file is as open as any other the user makes
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let other = dir.path().join("other");
        std::fs::write(&other, "").expect("a file");
        let mode = |path: &Path| path.metadata().expect("a file").permissions().mode();
        assert_eq!(mode(&target), mode(&other));
    }
}

/// A download that is cancelled, or whose UI is closed, leaves neither its partial file nor its target
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_download_leaves_no_file() {
    for closed in [false, true] {
        let dir = TempDir::new().expect("a directory");
        let mut screen = Screen::browsing(Preset::Vim, SIZE, vec![("a.bin", large())]).await;
        screen.node.lock().unwrap().holds_from = Some(RANGE as u64);
        download(&mut screen, &dir.path().join("a.bin"));
        until("a range is in the partial file", || {
            let part = files(dir.path()).pop().map(|name| dir.path().join(name));
            part.is_some_and(|path| path.metadata().is_ok_and(|file| file.len() == RANGE as u64))
        })
        .await;
        if closed {
            drop(screen);
        } else {
            control(&mut screen, 'c');
            assert_eq!(screen.app.transfers.running(), 0);
            let shown = drawn(&mut screen);
            assert!(shown.contains("cancelled with 0 objects downloaded"), "{shown}");
            // the listing it is from was not what was cancelled
            assert!(!shown.contains("the listing was cancelled"), "{shown}");
        }
        until("nothing is left", || files(dir.path()).is_empty()).await;
    }
}

/// A directory's paths are made again under the target, and each that could leave it is refused with the rest landing
#[tokio::test(flavor = "multi_thread")]
async fn a_path_that_would_leave_the_target_is_refused() {
    let dir = TempDir::new().expect("a directory");
    let (target, outside) = (dir.path().join("out"), dir.path().join("outside"));
    std::fs::create_dir(&target).expect("the target");
    std::fs::create_dir(&outside).expect("a directory beside it");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, target.join("link")).expect("a link");
    let bad = ["d/../up", "d/../../further", "d/x//y", "d//rooted", "d/ends/", "d/./same", "d/link/through"];
    let good = ["d/one", "d/deep/er/two", "d/deep/three"];
    let objects = good.iter().chain(&bad).map(|path| (*path, Held::of("", path.as_bytes()))).collect();
    let mut screen = Screen::browsing(Preset::Vim, SIZE, objects).await;
    download(&mut screen, &target);
    ended(&mut screen).await;
    let mut landed = vec!["deep/er/two", "deep/three", "one"];
    #[cfg(unix)]
    landed.insert(2, "link");
    assert_eq!(files(&target), landed);
    for path in good {
        assert_eq!(std::fs::read(target.join(&path[2..])).expect("the file"), path.as_bytes());
    }
    // nothing is anywhere else
    assert!(files(&outside).is_empty());
    assert!(!dir.path().join("up").exists());
    let shown = drawn(&mut screen);
    assert!(shown.contains("3 objects downloaded, 7 refused"), "{shown}");
    assert!(shown.contains("in its path is no file's name"), "{shown}");
    assert!(shown.contains("and 4 more, in the log"), "{shown}");
    // and none that is refused was read
    let node = screen.node.lock().unwrap();
    assert!(node.asked.iter().all(|(_, path, ..)| good.contains(&path.as_str())), "{:?}", node.asked);
}

/// A file that is there and the same is not read again, and one that differs is refused until it is to be replaced
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_is_there_is_skipped_refused_or_replaced() {
    let dir = TempDir::new().expect("a directory");
    let objects = vec![("d/differs", Held::of("", b"new")), ("d/longer", Held::of("", b"new")), ("d/same", Held::of("", b"same"))];
    let mut screen = Screen::browsing(Preset::Vim, SIZE, objects).await;
    for (name, bytes) in [("differs", "old"), ("longer", "older"), ("same", "same")] {
        std::fs::write(dir.path().join(name), bytes).expect("a file");
    }
    download(&mut screen, dir.path());
    ended(&mut screen).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("0 objects downloaded, 1 there already, 2 refused, 0 B read"), "{shown}");
    assert!(shown.contains("differs is there and differs"), "{shown}");
    assert!(screen.requests().iter().all(|(kind, ..)| *kind == ObjectOpKind::Stat), "a file that is there was read");
    assert_eq!(std::fs::read(dir.path().join("differs")).expect("the file"), b"old");
    // the same again with the key that replaces them
    type_target(&mut screen, dir.path().to_str().expect("text"));
    control(&mut screen, 'r');
    let shown = drawn(&mut screen);
    assert!(shown.contains("a file there that differs is replaced, ctrl-r refuses it"), "{shown}");
    screen.press(KeyCode::Enter);
    ended(&mut screen).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("2 objects downloaded, 1 there already, 6 B read"), "{shown}");
    for name in ["differs", "longer"] {
        assert_eq!(std::fs::read(dir.path().join(name)).expect("the file"), b"new");
    }
    assert_eq!(files(dir.path()), ["differs", "longer", "same"]);
}

/// An object that changes while it is read is read again from its start, and one whose bytes are not what its checksum is
/// of is left out
#[tokio::test(flavor = "multi_thread")]
async fn bytes_that_do_not_match_are_never_kept() {
    let dir = TempDir::new().expect("a directory");
    let (before, after) = (large(), Held { version: 2, ..Held::of("", &vec![9; 2 * RANGE]) });
    let wrong = Held { checksum: Some(1), ..Held::of("", b"wrong") };
    let objects = vec![("a", before), ("b", wrong)];
    let mut screen = Screen::browsing(Preset::Vim, SIZE, objects).await;
    screen.node.lock().unwrap().holds_from = Some(RANGE as u64);
    let target = dir.path().join("a");
    download(&mut screen, &target);
    // the second range is asked for of the object as it was, and answered of it as it is by then
    screen.asked(3).await;
    {
        let mut node = screen.node.lock().unwrap();
        node.objects.insert("a".to_owned(), after.clone());
        node.holds_from = None;
    }
    ended(&mut screen).await;
    assert_eq!(checksum(&target), after.checksum());
    screen.press(KeyCode::Down);
    download(&mut screen, &dir.path().join("b"));
    ended(&mut screen).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("b: the bytes read do not match its checksum"), "{shown}");
    assert_eq!(files(dir.path()), ["a"]);
}

/// Two downloads together read no more objects at once than one does
#[tokio::test(flavor = "multi_thread")]
async fn no_more_than_eight_objects_are_read_at_once() {
    let dir = TempDir::new().expect("a directory");
    let names: Vec<String> = (0..40).map(|at| format!("{}/{at:02}", if at < 20 { "a" } else { "b" })).collect();
    let objects = names.iter().map(|name| (name.as_str(), Held::of("", name.as_bytes()))).collect();
    let mut screen = Screen::browsing(Preset::Vim, SIZE, objects).await;
    screen.node.lock().unwrap().holds_from = Some(0);
    download(&mut screen, &dir.path().join("a"));
    screen.press(KeyCode::Down);
    type_target(&mut screen, dir.path().join("b").to_str().expect("text"));
    screen.press(KeyCode::Enter);
    assert_eq!(screen.app.transfers.running(), 2);
    // a stat and a read of each that has a turn, and nothing of any other however long it is waited for
    screen.asked(2 * AT_ONCE).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let asked: HashSet<String> = screen.node.lock().unwrap().asked.iter().map(|(_, path, ..)| path.clone()).collect();
    assert_eq!(asked.len(), AT_ONCE);
    screen.node.lock().unwrap().holds_from = None;
    ended(&mut screen).await;
    assert_eq!(files(dir.path()), names);
}

/// What is marked is downloaded once from wherever it was marked, under the deepest directory that has all of it
#[tokio::test(flavor = "multi_thread")]
async fn marks_are_kept_across_directories() {
    for (preset, mark, drop_marks) in [(Preset::Vim, "x", "X"), (Preset::Plain, " x", " X")] {
        let dir = TempDir::new().expect("a directory");
        let paths = ["r/a/1", "r/a/2", "r/b/3", "r/b/4", "r/5", "other"];
        let objects = paths.iter().map(|path| (*path, Held::of("", path.as_bytes()))).collect();
        let mut screen = Screen::browsing(preset, SIZE, objects).await;
        // the first object of `r/a`, then all of `r/a`, then `r/5`, one mark in another
        screen.press(KeyCode::Enter);
        screen.press(KeyCode::Enter);
        screen.keys(mark);
        assert!(drawn(&mut screen).contains("* 1"));
        screen.press(KeyCode::Backspace);
        assert!(drawn(&mut screen).contains("1 object marked, 5 B"));
        screen.keys(mark);
        screen.press(KeyCode::Down);
        screen.keys(mark);
        // the marks are said wherever the tree is
        screen.press(KeyCode::Backspace);
        let shown = drawn(&mut screen);
        assert!(shown.contains("3 objects marked, 13 B"), "{shown}");
        // a key drops them all, so they are made again
        let marks = |screen: &Screen| screen.app.tabs.tabs[0].browser.as_ref().expect("a tree").marked();
        screen.keys(drop_marks);
        assert_eq!(marks(&screen), None);
        screen.press(KeyCode::Enter);
        screen.keys(mark);
        screen.press(KeyCode::Down);
        screen.keys(mark);
        assert_eq!(marks(&screen), Some((3, 13)));
        match preset {
            Preset::Vim => screen.keys("D"),
            Preset::Plain => control(&mut screen, 'd'),
        }
        // several entries have no name of their own to offer
        assert!(drawn(&mut screen).contains("Download 3 objects, 13 B, to"));
        screen.press(KeyCode::Backspace);
        screen.press(KeyCode::Backspace);
        // with no path there is nowhere to download to
        screen.press(KeyCode::Enter);
        assert!(drawn(&mut screen).contains("type the path to download to"));
        screen.keys(dir.path().to_str().expect("text"));
        screen.press(KeyCode::Enter);
        ended(&mut screen).await;
        assert_eq!(files(dir.path()), ["5", "a/1", "a/2"]);
        assert_eq!(marks(&screen), None, "the marks outlived their download");
    }
}

/// An object goes in a directory that is there or that the path is written as, and a parent that is not there is not made
#[tokio::test(flavor = "multi_thread")]
async fn a_target_is_a_file_or_a_directory() {
    let dir = TempDir::new().expect("a directory");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, vec![("d/a.txt", Held::of("", b"a"))]).await;
    screen.press(KeyCode::Enter);
    // its own name is offered
    screen.keys("D");
    assert!(drawn(&mut screen).contains("./a.txt"));
    screen.press(KeyCode::Esc);
    assert!(!screen.app.tabs.tabs[0].prompting());
    let mut slashed = dir.path().join("new").into_os_string();
    slashed.push("/");
    for target in [dir.path().join("b.txt"), dir.path().to_owned(), PathBuf::from(slashed)] {
        download(&mut screen, &target);
        ended(&mut screen).await;
    }
    assert_eq!(files(dir.path()), ["a.txt", "b.txt", "new/a.txt"]);
    // a path mistyped higher up is told, with nothing made of it
    download(&mut screen, &dir.path().join("mistyped/a.txt"));
    ended(&mut screen).await;
    let shown = drawn(&mut screen);
    assert!(shown.contains("1 refused") && shown.contains("No such file or directory"), "{shown}");
    assert!(!dir.path().join("mistyped").exists());
}

/// A download goes on once its tab has shown something else or closed, is said in every tab, and is cancelled from any
#[tokio::test(flavor = "multi_thread")]
async fn a_download_outlives_its_tab() {
    let dir = TempDir::new().expect("a directory");
    let objects = vec![("a", Held::of("", b"a")), ("b", Held::of("", b"b"))];
    let mut screen = Screen::browsing(Preset::Vim, SIZE, objects).await;
    screen.node.lock().unwrap().holds_from = Some(0);
    download(&mut screen, &dir.path().join("a"));
    screen.press(KeyCode::Down);
    type_target(&mut screen, dir.path().join("b").to_str().expect("text"));
    screen.press(KeyCode::Enter);
    // another tab, and the first closed
    screen.keys("n");
    screen.app.tabs.set_active(0);
    screen.keys("-");
    assert_eq!(screen.app.tabs.tabs.len(), 1);
    let shown = drawn(&mut screen);
    assert!(shown.contains("2 downloads, 0%") && !shown.contains("Transfers ("), "{shown}");
    // the latest is cancelled where the tab runs nothing itself
    control(&mut screen, 'c');
    assert_eq!(screen.app.transfers.running(), 1);
    screen.node.lock().unwrap().holds_from = None;
    ended(&mut screen).await;
    assert_eq!(files(dir.path()), ["a"]);
    assert!(!drawn(&mut screen).contains("1 download"));
}

/// The downloads that ended are drawn until a key clears them, once there is no object open for it to close
#[tokio::test(flavor = "multi_thread")]
async fn ended_downloads_are_cleared_by_a_key() {
    let dir = TempDir::new().expect("a directory");
    let mut screen = Screen::browsing(Preset::Vim, SIZE, vec![("a", Held::of("", b"a"))]).await;
    download(&mut screen, &dir.path().join("a"));
    ended(&mut screen).await;
    assert_eq!(crc64(b"a"), checksum(&dir.path().join("a")));
    screen.open().await;
    assert!(drawn(&mut screen).contains("Transfers (esc clears them)"));
    screen.press(KeyCode::Esc);
    let shown = drawn(&mut screen);
    assert!(shown.contains("Transfers (esc clears them)") && !shown.contains("text, all of it"), "{shown}");
    screen.press(KeyCode::Esc);
    assert!(!drawn(&mut screen).contains("Downloads"));
}
