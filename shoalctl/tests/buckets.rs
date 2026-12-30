//! Tests for a bucket browsed as a tree of its paths: what its directories count, how they are ordered, and what the
//! cursor is on
//!
//! These post a listing's pages as its task does and send a whole [`App`] a terminal's events, over a listener that
//! answers the handshake and nothing after it, so none of it needs a server or a real terminal. The same is walked on a
//! node in `examples/tmdb_dataset/tests/shoalctl_buckets.rs`.

use crossterm::event::{Event, KeyCode, KeyEvent, KeyModifiers};
use deepsize2::DeepSizeOf;
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::ShoalUnsortedTable;
use shoal::client::{ListedObject, Shoal};
use shoal::shared::protocol::handshake::{self, HelloAck, RefusalReason};
use shoal::shared::protocol::{self};
use shoal::traits::QuerySupport;
use shoalctl::app::App;
use shoalctl::components::{Browser, Chosen, Grid, ListingState, ScanRead, SortBy};
use shoalctl::keymap::{Keymap, KeysConfig, Preset};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// A table, which a schema needs one of
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "BucketDb")]
pub struct Film {
    /// The partition key for this film
    #[shoal(partition)]
    pub id: u64,
    /// The title of this film
    #[shoal(filter)]
    pub title: String,
}

/// Names the bucket the films' posters are in
pub struct Posters;

/// The schema these tests open the UI for
#[shoal::db(client)]
pub struct BucketDb {
    /// The films
    pub film: PersistentUnsortedTable<Film, FileSystem>,
    /// Their posters
    pub posters: Bucket<Posters>,
}

/// Accept one connection's handshake, then read what it sends and answer none of it
///
/// # Arguments
///
/// * `sock` - The connection a client opened
async fn accept_and_ignore(mut sock: TcpStream) -> std::io::Result<()> {
    // read the client's hello and accept it, asking nothing of it
    let mut hello = [0u8; handshake::HANDSHAKE_FRAME_LEN];
    sock.read_exact(&mut hello).await?;
    let ack = HelloAck {
        schema_fingerprint: BucketDbClient::SCHEMA_FINGERPRINT,
        max_frame_bytes: protocol::DEFAULT_MAX_FRAME_BYTES,
        reason: RefusalReason::Accepted,
        mechanism: None,
        caps: 0,
        max_body_log2: 0,
    };
    sock.write_all(&ack.frame(protocol::DEFAULT_MAX_FRAME_BYTES).expect("an ack frame")).await?;
    // drain the connection until the client goes away
    let mut sink = [0u8; 1024];
    while sock.read(&mut sink).await? > 0 {}
    Ok(())
}

/// A UI on a client connected to a listener that answers no query
///
/// # Arguments
///
/// * `preset` - The keys it is driven by
async fn ui(preset: Preset) -> App<BucketDbClient> {
    // listen on whatever port the kernel hands out
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
    let addr = listener.local_addr().expect("a bound listener has an address").to_string();
    // take every connection the client's pool opens
    tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            tokio::spawn(accept_and_ignore(sock));
        }
    });
    let shoal = Shoal::<BucketDbClient>::new(&addr).await.expect("failed to connect");
    let keymap = Keymap::new(&KeysConfig { preset: Some(preset), ..KeysConfig::default() }).expect("a preset is refused");
    App::with_keymap(Arc::new(shoal), keymap)
}

/// Press one key
///
/// # Arguments
///
/// * `app` - The UI
/// * `code` - The key
/// * `modifiers` - What is held down with it
fn press(app: &mut App<BucketDbClient>, code: KeyCode, modifiers: KeyModifiers) {
    app.handle_event(Event::Key(KeyEvent::new(code, modifiers)));
}

/// Press the key of each character in turn
///
/// # Arguments
///
/// * `app` - The UI
/// * `keys` - The characters
fn keys(app: &mut App<BucketDbClient>, keys: &str) {
    for key in keys.chars() {
        press(app, KeyCode::Char(key), KeyModifiers::NONE);
    }
}

/// Run a statement in the query box, and leave the box
///
/// # Arguments
///
/// * `app` - The UI
/// * `statement` - The statement
fn run(app: &mut App<BucketDbClient>, statement: &str) {
    app.query_focused = true;
    app.tabs.clear_query();
    keys(app, statement);
    // a menu that opened over it would take the enter
    app.tabs.tabs[0].completion.close();
    press(app, KeyCode::Enter, KeyModifiers::NONE);
    app.query_focused = false;
}

/// An object as a listing hands it out, created a second before it was changed
///
/// # Arguments
///
/// * `path` - Its path
/// * `size` - Its length
/// * `modified_ms` - When it was changed
fn object(path: &str, size: u64, modified_ms: u64) -> ListedObject {
    ListedObject {
        path: path.to_owned(),
        object: 1,
        content_version: 1,
        size,
        created_ms: modified_ms.saturating_sub(1_000),
        modified_ms,
        content_type: "image/png".to_owned(),
    }
}

/// Post objects of the listing the UI's tab is running
///
/// # Arguments
///
/// * `app` - The UI
/// * `objects` - The objects
/// * `state` - How far the listing has got
fn post(app: &mut App<BucketDbClient>, objects: Vec<ListedObject>, state: ListingState) {
    let (id, alive) = (app.tabs.tabs[0].id, app.tabs.tabs[0].scan.alive.clone());
    app.handle_bucket_page(id, &alive, Ok(objects), ScanRead::default(), state);
}

/// A UI browsing a bucket of these objects, its listing ended
///
/// # Arguments
///
/// * `preset` - The keys it is driven by
/// * `objects` - The objects
async fn browsing(preset: Preset, objects: Vec<ListedObject>) -> App<BucketDbClient> {
    let mut app = ui(preset).await;
    run(&mut app, "LIST Posters");
    post(&mut app, objects, ListingState::Done);
    app
}

/// The tree the UI shows
///
/// # Arguments
///
/// * `app` - The UI
fn tree(app: &App<BucketDbClient>) -> &Browser {
    app.tabs.tabs[0].browser.as_ref().expect("the tab browses a bucket")
}

/// The path of what the cursor is on
///
/// # Arguments
///
/// * `app` - The UI
fn on(app: &App<BucketDbClient>) -> String {
    match tree(app).under_cursor().expect("the cursor is on an entry") {
        Chosen::Object { path, .. } | Chosen::Directory { path, .. } => path,
    }
}

/// Draw the UI, and hand back the lines inside the pane its results are in, each without what pads it
///
/// # Arguments
///
/// * `app` - The UI
fn drawn(app: &mut App<BucketDbClient>) -> Vec<String> {
    let mut terminal = Terminal::new(TestBackend::new(130, 24)).expect("a terminal in memory");
    terminal.draw(|frame| app.render(frame)).expect("failed to draw");
    let buffer = terminal.backend().buffer();
    let lines: Vec<String> = (0..24)
        .map(|y| (1..129).map(|x| buffer[(x, y)].symbol()).collect::<String>().trim_end().to_owned())
        .collect();
    // the pane opens under a border with its title, and closes over the status bar
    let from = lines.iter().position(|line| line.starts_with("Results")).expect("the results are drawn");
    lines[from..22].to_vec()
}

/// The names drawn, in their order
///
/// # Arguments
///
/// * `app` - The UI
fn names(app: &mut App<BucketDbClient>) -> Vec<String> {
    // the title, where this is and the headings are over them, and the path and the border under them
    let lines = drawn(app);
    lines[3..lines.len() - 2]
        .iter()
        .filter_map(|line| line.split("  ").next().filter(|name| !name.is_empty()).map(str::to_owned))
        .collect()
}

/// A listing's pages build a tree whose directories count what has been read, which says it is not all of it until the
/// listing ends
#[tokio::test]
async fn pages_build_a_tree_that_counts_its_objects() {
    let mut app = ui(Preset::Vim).await;
    run(&mut app, "LIST Posters");
    assert!(app.tabs.tabs[0].browser.is_none(), "a tree is shown before anything was read");
    // a page that reaches three directories, one in another, and the bucket's own
    let page = vec![object("a/b/1", 1_024, 5_000), object("a/2", 1_024, 9_000), object("c/3", 512, 7_000), object("4", 1, 1_000)];
    post(&mut app, page, ListingState::Reading);
    assert_eq!(tree(&app).totals(), (4, 2_561));
    let lines = drawn(&mut app);
    assert_eq!(lines[1], "Posters/  4 objects, 2.5 KiB  incomplete: 4 objects read so far");
    let columns = |line: &str| line.split_whitespace().map(str::to_owned).collect::<Vec<_>>();
    assert_eq!(columns(&lines[2])[..4], ["name", "▲", "objects", "size"]);
    // a directory counts what is under it at any depth, and was changed when the latest of that was
    assert_eq!(columns(&lines[3]), ["a/", "2", "2.0", "KiB", "1970-01-01", "00:00:09"]);
    assert_eq!(columns(&lines[4]), ["c/", "1", "512", "B", "1970-01-01", "00:00:07"]);
    // an object has both its times and its type
    let object_line = ["4", "1", "B", "1970-01-01", "00:00:01", "1970-01-01", "00:00:00", "image/png"];
    assert_eq!(columns(&lines[5]), object_line);
    // the last page adds to them, and nothing is said to be missing any more
    post(&mut app, vec![object("a/b/5", 2_048, 2_000), object("d/6", 7, 1)], ListingState::Done);
    let lines = drawn(&mut app);
    assert_eq!(lines[0].trim_end_matches('─'), "Results");
    assert_eq!(lines[1], "Posters/  6 objects, 4.5 KiB");
    assert_eq!(columns(&lines[3]), ["a/", "3", "4.0", "KiB", "1970-01-01", "00:00:09"]);
    assert_eq!(names(&mut app), ["a/", "c/", "d/", "4"]);
    // and one in another counts its own alone
    keys(&mut app, "ll");
    assert_eq!(tree(&app).directory(), "a/b/");
    assert_eq!(tree(&app).totals(), (2, 3_072));
}

/// A directory is ordered by any of its columns, its directories first whichever way round it is
#[tokio::test]
async fn a_directory_is_ordered_by_any_column() {
    // the order of each column differs from every other's
    let objects = vec![
        object("small", 1, 3_000_000),
        object("large", 900, 1_000_000),
        object("middle", 50, 2_000_000),
        object("x/1", 5, 1),
        object("y/1", 1, 9),
        object("y/2", 1, 2),
    ];
    for preset in [Preset::Vim, Preset::Plain] {
        let (next, reverse) = match preset {
            Preset::Vim => ("s", "S"),
            Preset::Plain => (" s", " r"),
        };
        let mut app = browsing(preset, objects.clone()).await;
        assert_eq!(tree(&app).sorted(), (SortBy::Name, false));
        assert_eq!(names(&mut app), ["x/", "y/", "large", "middle", "small"]);
        keys(&mut app, reverse);
        assert_eq!(names(&mut app), ["y/", "x/", "small", "middle", "large"]);
        // the most objects first, which the objects themselves are all alike in
        keys(&mut app, next);
        assert_eq!(tree(&app).sorted(), (SortBy::Objects, true));
        assert_eq!(names(&mut app), ["y/", "x/", "large", "middle", "small"]);
        // the largest first
        keys(&mut app, next);
        assert_eq!(tree(&app).sorted(), (SortBy::Size, true));
        assert_eq!(names(&mut app), ["x/", "y/", "large", "middle", "small"]);
        keys(&mut app, reverse);
        assert_eq!(names(&mut app), ["y/", "x/", "small", "middle", "large"]);
        // the newest first
        keys(&mut app, next);
        assert_eq!(tree(&app).sorted(), (SortBy::Modified, true));
        assert_eq!(names(&mut app), ["y/", "x/", "small", "middle", "large"]);
        // the order is kept in the directory gone into, and around again to the names
        keys(&mut app, next);
        assert_eq!(tree(&app).sorted(), (SortBy::Created, true));
        assert_eq!(names(&mut app), ["x/", "y/", "small", "middle", "large"]);
        keys(&mut app, next);
        assert_eq!(tree(&app).sorted(), (SortBy::ContentType, false));
        assert_eq!(names(&mut app), ["x/", "y/", "large", "middle", "small"]);
        keys(&mut app, next);
        assert_eq!(tree(&app).sorted(), (SortBy::Name, false));
    }
}

/// Every path a bucket can hold is reached by its directories and named whole, the odd ones apart from one another
#[tokio::test]
async fn an_odd_path_is_named_as_it_is() {
    let paths = ["a", "a/", "a//b", "/a", "//", "a/b", "映/\u{1b}[2J"];
    let mut app = browsing(Preset::Vim, paths.iter().map(|path| object(path, 1, 1)).collect()).await;
    // walk every directory there is, gathering the objects in each
    let (mut left, mut found) = (vec![String::new()], Vec::new());
    while let Some(directory) = left.pop() {
        // go down to it from the bucket's own
        while !tree(&app).directory().is_empty() {
            keys(&mut app, "h");
        }
        while tree(&app).directory() != directory {
            for _ in 0..10 {
                keys(&mut app, "k");
            }
            let within = |on: Option<Chosen>| matches!(on, Some(Chosen::Directory { path, .. }) if directory.starts_with(&path));
            for _ in 0..10 {
                if within(tree(&app).under_cursor()) {
                    break;
                }
                keys(&mut app, "j");
            }
            assert!(within(tree(&app).under_cursor()), "no way down to {directory:?}");
            keys(&mut app, "l");
        }
        // nothing drawn of it is sent to the terminal as an escape
        assert!(drawn(&mut app).iter().all(|line| !line.contains('\u{1b}')));
        // then read it from its first entry to its last
        for _ in 0..10 {
            keys(&mut app, "k");
        }
        let mut last = None;
        while last != tree(&app).under_cursor() {
            last = tree(&app).under_cursor();
            match last.clone().expect("a directory has an entry") {
                Chosen::Object { path, .. } => found.push(path),
                Chosen::Directory { path, .. } => left.push(path),
            }
            keys(&mut app, "j");
        }
    }
    found.sort();
    let mut expected = paths.map(str::to_owned).to_vec();
    expected.sort();
    assert_eq!(found, expected);
}

/// The cursor stays on the entry it was put on as pages come in before it, and leaving a directory puts it back on that
/// directory
#[tokio::test]
async fn the_cursor_stays_on_its_entry() {
    let mut app = ui(Preset::Vim).await;
    run(&mut app, "LIST Posters");
    post(&mut app, vec![object("m/1", 1, 1), object("p/1", 1, 1), object("q", 1, 1)], ListingState::Reading);
    // a cursor nobody has moved is on whatever is first
    post(&mut app, vec![object("k/1", 1, 1)], ListingState::Reading);
    assert_eq!(on(&app), "k/");
    keys(&mut app, "jj");
    assert_eq!(on(&app), "p/");
    // more than a screen of directories before it, and it is still what is on screen and what is acted on
    let before = (0..50).map(|at| object(&format!("a{at:02}/1"), 1, 1)).collect();
    post(&mut app, before, ListingState::Reading);
    assert!(names(&mut app).contains(&"p/".to_owned()));
    assert_eq!(on(&app), "p/");
    keys(&mut app, "s");
    assert_eq!(on(&app), "p/");
    // into it and out again, past what came meanwhile
    keys(&mut app, "l");
    assert_eq!(on(&app), "p/1");
    post(&mut app, vec![object("b/1", 1, 1)], ListingState::Done);
    assert_eq!(on(&app), "p/1");
    keys(&mut app, "h");
    assert_eq!(on(&app), "p/");
    // an object has nothing in it, and the bucket's own directory is in no other
    keys(&mut app, &"j".repeat(80));
    assert_eq!(on(&app), "q");
    keys(&mut app, "lh");
    assert_eq!((tree(&app).directory(), on(&app)), (String::new(), "q".to_owned()));
}

/// A `LIST` with no limit is browsed and one with a limit is rows, and what was shown before stays up until the first
/// page of either
#[tokio::test]
async fn a_whole_listing_is_a_tree_and_a_limited_one_rows() {
    let mut app = ui(Preset::Vim).await;
    let mut grid = Grid::of_table(&["id"], None);
    grid.push(vec![vec!["1".to_owned()]]);
    app.tabs.tabs[0].grid = Some(grid);
    run(&mut app, "LIST Posters");
    assert!(app.tabs.tabs[0].grid.is_some());
    assert!(app.tabs.tabs[0].title().starts_with("Results (listing Posters..."), "{}", app.tabs.tabs[0].title());
    post(&mut app, vec![object("a/1", 1, 1)], ListingState::Reading);
    assert!(app.tabs.tabs[0].grid.is_none() && app.tabs.tabs[0].browser.is_some());
    assert!(app.tabs.tabs[0].title().starts_with("Results (reading the listing..."), "{}", app.tabs.tabs[0].title());
    // one with a limit takes the tree's place with its first page
    let alive = app.tabs.tabs[0].scan.alive.clone();
    run(&mut app, "LIST Posters LIMIT 5");
    assert!(app.tabs.tabs[0].browser.is_some());
    let row = ["a/1", "1", "e", "1", "image/png"].map(str::to_owned).to_vec();
    app.tabs.tabs[0].show_scan_page(Ok(vec![row]), true);
    assert!(app.tabs.tabs[0].grid.is_some() && app.tabs.tabs[0].browser.is_none());
    // and what the listing before it still had to say is dropped, as is a listing's that is no tab's
    let id = app.tabs.tabs[0].id;
    for stray in [alive, Arc::new(AtomicBool::new(true))] {
        app.handle_bucket_page(id, &stray, Ok(vec![object("a/2", 1, 1)]), ScanRead::default(), ListingState::Done);
        assert!(app.tabs.tabs[0].browser.is_none());
    }
}

/// A listing that was cancelled, or refused part way, keeps the tree there is and says that it is not all of it
#[tokio::test]
async fn a_listing_cut_short_says_so() {
    let mut app = ui(Preset::Vim).await;
    run(&mut app, "LIST Posters");
    let alive = app.tabs.tabs[0].scan.alive.clone();
    post(&mut app, vec![object("a/1", 1, 1)], ListingState::Reading);
    press(&mut app, KeyCode::Char('c'), KeyModifiers::CONTROL);
    assert!(!alive.load(Ordering::SeqCst), "the listing goes on after it was cancelled");
    let lines = drawn(&mut app);
    assert!(lines[0].starts_with("Results (the listing was cancelled after "), "{}", lines[0]);
    assert_eq!(lines[1], "Posters/  1 object, 1 B  incomplete: the listing stopped at 1 object");
    // refused after its first page, its error is over the tree
    run(&mut app, "LIST Posters");
    post(&mut app, vec![object("b/1", 1, 1)], ListingState::Reading);
    let (id, alive) = (app.tabs.tabs[0].id, app.tabs.tabs[0].scan.alive.clone());
    app.handle_bucket_page(id, &alive, Err("Forbidden".to_owned()), ScanRead::default(), ListingState::Stopped);
    assert!(app.tabs.tabs[0].error.is_some());
    assert_eq!(names(&mut app), ["b/"]);
    assert_eq!(tree(&app).state, ListingState::Stopped);
}

/// A listing paused at its bound waits for the key that its view names, and reads on once at that key
#[tokio::test]
async fn a_paused_listing_reads_on_at_a_key() {
    for (preset, key, named) in [(Preset::Vim, "m", "m"), (Preset::Plain, " m", "space m")] {
        let mut app = ui(preset).await;
        run(&mut app, "LIST Posters");
        post(&mut app, vec![object("a", 1, 1)], ListingState::Reading);
        // a listing that is not paused has nothing to be asked
        keys(&mut app, key);
        let asked = |app: &App<BucketDbClient>| app.tabs.tabs[0].scan.wanted.load(Ordering::SeqCst);
        assert_eq!(asked(&app), 0);
        post(&mut app, vec![object("b", 1, 1)], ListingState::Paused);
        // nothing is being waited for while it is
        assert!(app.tabs.tabs[0].elapsed().is_none());
        let line = drawn(&mut app)[1].clone();
        assert_eq!(line, format!("Posters/  2 objects, 2 B  incomplete: paused at 2 objects, {named} reads on"));
        keys(&mut app, key);
        assert_eq!(asked(&app), 2);
        assert_eq!(tree(&app).state, ListingState::Reading);
        assert!(app.tabs.tabs[0].elapsed().is_some());
    }
}

/// The wheel moves the entries on screen and carries the cursor along, held to the first and the last
#[tokio::test]
async fn a_long_directory_scrolls_to_its_ends() {
    let objects = (0..200).map(|at| object(&format!("{at:03}"), 1, 1)).collect();
    let mut app = browsing(Preset::Vim, objects).await;
    let shown = names(&mut app);
    assert_eq!(shown.first().map(String::as_str), Some("000"));
    app.tabs.scroll(3, 0);
    assert_eq!(names(&mut app)[0], "003");
    assert_eq!(on(&app), "003");
    app.tabs.scroll(i16::MAX, 0);
    let last = names(&mut app);
    assert_eq!((last.len(), last.last().map(String::as_str)), (shown.len(), Some("199")));
    app.tabs.scroll(i16::MIN, 0);
    assert_eq!(names(&mut app), shown);
}
