//! How much is held of a scan that is exported
//!
//! A binary of its own, since it counts what every thread of the process holds. The stub node is in the process too, and makes each
//! page as it is asked, so what the two hold together is a few pages however many rows there are.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{BufRead, BufReader};
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::TempDir;

mod shelf;

use shelf::{Screen, title};

/// The bytes the process holds
static HELD: AtomicUsize = AtomicUsize::new(0);

/// The most it has held since this was last set
static MOST: AtomicUsize = AtomicUsize::new(0);

/// The system's allocator, the bytes given out and not freed counted
struct Counting;

/// Count bytes that were given out
///
/// # Arguments
///
/// * `bytes` - How many
fn given(bytes: usize) {
    let held = HELD.fetch_add(bytes, Ordering::Relaxed) + bytes;
    MOST.fetch_max(held, Ordering::Relaxed);
}

// SAFETY: every call is the system allocator's own, with the layout and pointer it was given, and counting allocates nothing
unsafe impl GlobalAlloc for Counting {
    /// Allocate, counted
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        given(layout.size());
        // SAFETY: the caller's layout, as the trait requires
        unsafe { System.alloc(layout) }
    }

    /// Free, counted
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: a pointer this allocator gave out with this layout, as the trait requires
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// The allocator this binary counts by
#[global_allocator]
static COUNTING: Counting = Counting;

/// Export a scan of so many books to NDJSON, and hand back how much more was held at most than before it
///
/// # Arguments
///
/// * `books` - How many
async fn exported(books: u64) -> usize {
    let out = TempDir::new().expect("a directory for the file");
    let path = out.path().join("books.ndjson");
    let mut screen = Screen::over(books).await;
    screen.run("SCAN Book").await;
    // from here on, what is held is the export's
    let before = HELD.load(Ordering::Relaxed);
    MOST.store(before, Ordering::Relaxed);
    screen.export(&path);
    let shown = screen.ended().await;
    let most = MOST.load(Ordering::Relaxed) - before;
    assert!(shown.contains("rows exported"), "it did not end well:\n{shown}");
    // every book is there once, whole
    let mut seen = vec![false; usize::try_from(books).expect("few books")];
    for line in BufReader::new(std::fs::File::open(&path).expect("the file")).lines() {
        let row: serde_json::Value = serde_json::from_str(&line.expect("a line")).expect("an object a line");
        let id = row["id"].as_u64().expect("an id");
        assert_eq!(row["title"], title(id));
        let at = usize::try_from(id).expect("a small id");
        assert!(!std::mem::replace(&mut seen[at], true), "book {id} is there twice");
    }
    assert!(seen.iter().all(|seen| *seen), "a book is missing");
    most
}

/// A scan of 100,000 rows is written whole, and holds no more at once than one of a tenth as many
#[tokio::test(flavor = "multi_thread")]
async fn a_whole_scan_is_written_a_page_at_a_time() {
    let (few, many) = (exported(10_000).await, exported(100_000).await);
    println!("held at most: {few} bytes of 10,000 rows, {many} of 100,000");
    // the rows alone are over 20 MB of text, and a page of them is about a tenth of one
    assert!(many < few + 4_000_000, "100,000 rows held {many} bytes and 10,000 held {few}");
}
