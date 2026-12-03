//! How often a client copies a row it reads from a scan, in rows and in partitions
//! ([O177](../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page))
//!
//! A binary of its own, since it counts every allocation each thread of the process makes: the client
//! runs on the test's own thread, so what that thread allocated while a scan was read is the client's.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

mod utils;

use utils::TestError;

thread_local! {
    /// The allocations this thread has made, a reallocation counted as one
    static MADE: Cell<u64> = const { Cell::new(0) };
}

/// The system's allocator, each allocation counted on the thread that made it
struct Counting;

// SAFETY: every call is the system allocator's own, with the layout and pointer it was given; the
// count is a thread local of a const initializer, which never allocates
unsafe impl GlobalAlloc for Counting {
    /// Allocate, counted
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // counted, then the system's
        MADE.with(|made| made.set(made.get() + 1));
        // SAFETY: the caller's layout, as the trait requires
        unsafe { System.alloc(layout) }
    }

    /// Allocate zeroed, counted
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // counted, then the system's
        MADE.with(|made| made.set(made.get() + 1));
        // SAFETY: the caller's layout, as the trait requires
        unsafe { System.alloc_zeroed(layout) }
    }

    /// Free, uncounted
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: a pointer this allocator gave out with this layout, as the trait requires
        unsafe { System.dealloc(ptr, layout) }
    }

    /// Reallocate, counted as one allocation
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // counted, then the system's
        MADE.with(|made| made.set(made.get() + 1));
        // SAFETY: a pointer this allocator gave out with this layout, as the trait requires
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

/// This binary's allocator
#[global_allocator]
static COUNTING: Counting = Counting;

/// The allocations this thread has made so far
fn made() -> u64 {
    MADE.with(Cell::get)
}

/// A note whose title and body both lie out of line, so a copy of it allocates twice
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "CopiesDb")]
pub struct Note {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// Its title, past the eight bytes rkyv keeps in line
    pub title: String,
    /// Some bytes, so a row has a size
    pub body: String,
}

/// A schema of one table
#[db]
pub struct CopiesDb {
    /// The notes the scans read
    pub notes: PersistentUnsortedTable<Note, FileSystem>,
}

/// A note of an id
///
/// # Arguments
///
/// * `id` - The note
fn note(id: u64) -> Note {
    Note {
        id,
        title: format!("note number {id}"),
        body: "n".repeat(64),
    }
}

/// Read the table whole through the client at the largest page, in rows or in partitions, and say the
/// rows it handed out, in their ids' order, and the allocations this thread made reading them
///
/// # Arguments
///
/// * `client` - The client
/// * `partitions` - Whether its pages are answered in partitions
async fn read_whole(client: &Shoal<CopiesDbClient>, partitions: bool) -> Result<(Vec<Note>, u64), TestError> {
    // the scan as its way asks it, every row in one page
    let ask = if partitions { NoteScan::new().partitions() } else { NoteScan::new() };
    let mut scan = client.scan(ask).page(10_000, 4 << 20, 4 << 20).start().await?;
    // every page taken, the allocations counted from the first page asked to the last handed out
    let mut rows = Vec::new();
    let before = made();
    while let Some(page) = scan.next_page().await {
        rows.extend(page?);
    }
    let allocations = made() - before;
    rows.sort_by_key(|row| row.id);
    Ok((rows, allocations))
}

/// A client reading a scan in partitions allocates no more a row than one reading it in rows, and
/// hands out the same rows: each row is copied once out of the page it came in, never deserialized
/// and then copied again (O177)
#[tokio::test]
async fn a_row_read_in_partitions_allocates_as_one_read_in_rows() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = utils::build_single_shard_config(&temp_dir);
    let (client, pool) = utils::start_with_conf::<CopiesDb>(conf).await?;
    // the notes, written a bundle at a time
    let count = 5_000u64;
    let notes: Vec<Note> = (0..count).map(note).collect();
    for chunk in notes.chunks(500) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    // each way read once first, so neither counts what the client's first scan sets up
    read_whole(&client, false).await?;
    read_whole(&client, true).await?;
    // then each counted
    let (in_rows, rows_made) = read_whole(&client, false).await?;
    let (in_partitions, partitions_made) = read_whole(&client, true).await?;
    assert_eq!(in_rows, notes, "a scan in rows did not hand out every note once");
    assert_eq!(in_partitions, notes, "a scan in partitions did not hand out every note once");
    // a row in partitions is copied out of its page once, as one in rows is: two strings, and a
    // tenth of an allocation a row to spare for what each page's reading allocates of its own
    #[allow(clippy::cast_precision_loss)]
    let each = |made: u64| made as f64 / count as f64;
    println!(
        "in rows {rows_made} allocations for {count} rows ({:.2} a row), in partitions {partitions_made} ({:.2} a row)",
        each(rows_made),
        each(partitions_made),
    );
    assert!(
        partitions_made <= rows_made + count / 10,
        "in partitions {partitions_made} allocations for {count} rows ({:.2} a row), in rows {rows_made} ({:.2} a row)",
        each(partitions_made),
        each(rows_made),
    );
    pool.exit()?;
    drop(client);
    Ok(())
}
