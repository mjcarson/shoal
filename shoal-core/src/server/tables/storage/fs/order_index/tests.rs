//! The order index's tests: what it answers held to a model across commits, merges and reopens, its
//! commits in any order and after a failure, its files when they are wrong, what an entry allocates,
//! and that its work gives the shard up a page at a time
//! ([F162](../../../../../../../docs/src/features/order-index-storage.md))

use glommio::LocalExecutor;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;
use tempfile::TempDir;

use super::manifest::MOST_RUNS;
use super::merge::{StepCosts, Unit, CHECK_ENTRIES};
use super::{OrderIndex, OrderRefusal, Probe, RangeRead, Through, CACHE_PAGES, MAX_COVER, MAX_KEY, STEP};
use crate::server::step_clock::{thread_cpu_ns, CountedCpu, PollTime};

/// A temp dir on a filesystem that reads directly, which `/tmp` usually does not
fn test_dir() -> TempDir {
    let base = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/shoal-test-tmp");
    std::fs::create_dir_all(&base).expect("a test tmp dir");
    TempDir::new_in(&base).expect("a temp dir")
}

/// An encoding as the derive writes one: a tablet's two bytes, a placement value and a day
///
/// # Arguments
///
/// * `value` - The placement value
/// * `day` - The order position
fn key(value: u64, day: u32) -> Vec<u8> {
    let mut key = vec![0, 7];
    key.extend_from_slice(&value.to_be_bytes());
    key.extend_from_slice(&day.to_be_bytes());
    key
}

/// A cheap deterministic stream, so a test's operations are the same on every run
struct Stream(u64);

impl Stream {
    /// The next number
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

/// What the model says an encoding holds: a live partition and its cover, or a removal
type Model = BTreeMap<Vec<u8>, Option<(u64, Vec<u8>)>>;

/// Every live entry of a range, asked again from where it stopped until it answers to its end
///
/// # Arguments
///
/// * `index` - The index
/// * `lower` - The lower bound
/// * `upper` - The upper bound
/// * `limit` - Each range's limit
async fn whole(index: &OrderIndex, lower: &[u8], upper: &[u8], limit: usize) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
    let mut read = RangeRead::default();
    let mut from = lower.to_vec();
    let mut all = Vec::new();
    loop {
        index.range(&from, upper, limit, &mut read).await.expect("a range");
        assert!(read.len() <= limit);
        for at in 0..read.len() {
            all.push((read.key(at).to_vec(), read.id(at), read.cover(at).to_vec()));
        }
        match read.resume() {
            Some(resume) => from = resume.to_vec(),
            None => return all,
        }
    }
}

/// The model's live entries in key order
///
/// # Arguments
///
/// * `model` - The model
fn live(model: &Model) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
    model
        .iter()
        .filter_map(|(key, held)| held.as_ref().map(|(id, cover)| (key.clone(), *id, cover.clone())))
        .collect()
}

/// Check an index against the model: a whole range in small pieces, a range of one value, and probes
///
/// # Arguments
///
/// * `index` - The index
/// * `model` - The model
async fn agrees(index: &OrderIndex, model: &Model) {
    // the whole index, in pieces of 97
    assert_eq!(whole(index, &[], &[0xff; 16], 97).await, live(model), "the whole range");
    // one value's days, the ranges a declared order asks
    let one: Model = model.range(key(3, 0)..key(4, 0)).map(|(key, held)| (key.clone(), held.clone())).collect();
    assert_eq!(whole(index, &key(3, 0), &key(4, 0), 10).await, live(&one), "one value's days");
    // a probe never says what the model does not
    for (key, held) in model.iter().step_by(7) {
        let probe = index.probe(key);
        match held {
            Some((id, _)) => assert!(probe == Probe::Live(*id) || probe == Probe::Unknown, "{probe:?} for a live key"),
            None => assert!(matches!(probe, Probe::Removed | Probe::Absent | Probe::Unknown), "{probe:?} for a removed key"),
        }
    }
    assert!(matches!(index.probe(&key(999, 0)), Probe::Absent | Probe::Unknown));
}

/// Random puts and removes over generations, commits, merges and reopens agree with a model of the
/// live state throughout, wherever each entry lies: in an open map, a sealed one, or any run
#[test]
fn a_range_is_its_live_entries_in_order_wherever_they_lie() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let mut index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        let mut model = Model::new();
        let mut stream = Stream(0x9e37_79b9_7f4a_7c15);
        let (mut generation, mut merges) = (1u64, 0u64);
        for op in 1..=30_000u64 {
            // a put or a removal of one of fifty values' four hundred days
            let (value, day) = (stream.next() % 50, (stream.next() % 400) as u32);
            let encoding = key(value, day);
            if stream.next() % 10 < 7 {
                let id = value << 32 | u64::from(day);
                let cover = (op as u32).to_be_bytes().to_vec();
                index.put(&encoding, id, &cover, generation).expect("a put");
                model.insert(encoding, Some((id, cover)));
            } else {
                index.remove(&encoding, generation).expect("a removal");
                model.insert(encoding, None);
            }
            // a new generation, a commit of the last ones and the merges it is due, and now and then a reopen
            if op % 1_000 == 0 {
                generation += 1;
            }
            if op % 3_000 == 0 {
                index.commit(Through::Generation(generation - 1)).await.expect("a commit");
                while index.merge_due().await.expect("a merge").is_some() {}
                agrees(&index, &model).await;
            }
            if op % 10_000 == 0 {
                index.commit(Through::All).await.expect("a commit of everything");
                merges += index.figures().merges;
                index.close().await.expect("a close");
                index = OrderIndex::open(&maps, "Shard-0").await.expect("an index reopened");
                agrees(&index, &model).await;
            }
        }
        // the commits made levels, and merges between them
        assert!(merges > 0, "no merge in {} commits", 30_000 / 3_000);
        index.close().await.expect("a close");
    });
}

/// A commit takes only the maps at or below its generation, in whatever order commits come, and two
/// at once both commit; what no commit took is gone after a reopen, and what one took is not
#[test]
fn a_commit_takes_only_its_generations_in_any_order() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // days of value 1 in generations 3, 5 and 20, and a late write of generation 2 after 5's commit
        for (generation, day) in [(3u64, 3u32), (5, 5), (20, 20)] {
            index.put(&key(1, day), u64::from(day), &[], generation).expect("a put");
        }
        let report = index.commit(Through::Generation(5)).await.expect("a commit");
        assert_eq!((report.entries, report.maps), (2, 2));
        index.put(&key(1, 2), 2, &[], 2).expect("a late put");
        index.commit(Through::Generation(2)).await.expect("a commit below the last");
        // two commits at once, each waiting for the other rather than skipping
        index.put(&key(1, 8), 8, &[], 8).expect("a put");
        index.put(&key(1, 9), 9, &[], 9).expect("a put");
        let (first, second) = futures::join!(index.commit(Through::Generation(8)), index.commit(Through::Generation(9)));
        assert_eq!(first.expect("the first").entries + second.expect("the second").entries, 2);
        // generation 20's write alone was never committed, and is gone once the index is opened again
        index.close().await.expect("a close");
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index reopened");
        let days: Vec<u64> = whole(&index, &key(1, 0), &key(2, 0), 100).await.into_iter().map(|(_, id, _)| id).collect();
        assert_eq!(days, vec![2, 3, 5, 8, 9]);
        // and everything is committed by all
        index.put(&key(1, 10), 10, &[], 1).expect("a put");
        assert_eq!(index.commit(Through::All).await.expect("a commit of everything").entries, 1);
        index.close().await.expect("a close");
    });
}

/// A commit that fails once its run is written leaves its entries readable and no file behind, and the
/// commit that retries it writes them
#[test]
fn a_failed_commit_keeps_its_entries_for_its_retry() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        for day in 0..500u32 {
            index.put(&key(2, day), u64::from(day), &day.to_be_bytes(), 4).expect("a put");
        }
        index.fail_next_commits(1);
        assert!(index.commit(Through::Generation(4)).await.is_err(), "the commit was failed");
        // its entries still read, from the map it sealed, and no run file is left
        assert_eq!(whole(&index, &key(2, 0), &key(3, 0), 64).await.len(), 500);
        assert_eq!(run_files(&maps), 0, "a failed commit left its run");
        // a write of the same generation after the failure lands in a map of its own, and both commit
        index.put(&key(2, 600), 600, &[], 4).expect("a put");
        let report = index.commit(Through::Generation(4)).await.expect("the retry");
        assert_eq!((report.entries, report.maps), (501, 2));
        index.close().await.expect("a close");
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index reopened");
        assert_eq!(whole(&index, &key(2, 0), &key(3, 0), 64).await.len(), 501);
        index.close().await.expect("a close");
    });
}

/// How many of an index's run files a directory holds
///
/// # Arguments
///
/// * `dir` - The directory
fn run_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .expect("the directory")
        .flatten()
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("Shard-0.order-run-"))
        .count()
}

/// A run file no manifest names is removed when the index is opened, and one it names is kept
#[test]
fn a_run_no_manifest_names_is_removed_at_open() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        index.put(&key(1, 1), 1, &[], 1).expect("a put");
        index.commit(Through::All).await.expect("a commit");
        index.close().await.expect("a close");
        // a run a crash left, and a temp manifest a save never renamed
        std::fs::write(maps.join("Shard-0.order-run-99"), vec![0u8; 8192]).expect("a stray run");
        std::fs::write(maps.join("Shard-0.order-manifest.tmp"), b"torn").expect("a stray manifest");
        std::fs::write(maps.join("Shard-1.order-run-99"), b"another shard's").expect("another shard's run");
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index reopened");
        assert_eq!(run_files(&maps), 1);
        assert!(!maps.join("Shard-0.order-manifest.tmp").exists());
        assert!(maps.join("Shard-1.order-run-99").exists(), "another shard's file was touched");
        assert_eq!(whole(&index, &[], &[0xff], 10).await.len(), 1);
        index.close().await.expect("a close");
    });
}

/// A run whose trailer, directory or filter was changed is refused at open, its file closed, and a
/// changed data page is refused by the range that reads it
#[test]
fn a_corrupt_run_is_refused_where_it_is_read() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        for day in 0..2_000u32 {
            index.put(&key(5, day), u64::from(day), &[1, 2, 3], 1).expect("a put");
        }
        index.commit(Through::All).await.expect("a commit");
        index.close().await.expect("a close");
        let run = std::fs::read_dir(&maps)
            .expect("the directory")
            .flatten()
            .map(|entry| entry.path())
            .find(|path| path.to_string_lossy().contains("order-run-"))
            .expect("a run");
        let clean = std::fs::read(&run).expect("the run");
        let pages = clean.len() / 4096;
        // the trailer, a directory page and a filter page, each flipped: the last pages hold them
        for page in [pages - 1, pages - 2, pages - 3] {
            for at in [0usize, 9, 17, 40, 4095] {
                let mut flipped = clean.clone();
                flipped[page * 4096 + at] ^= 0x40;
                std::fs::write(&run, &flipped).expect("a flipped run");
                assert!(OrderIndex::open(&maps, "Shard-0").await.is_err(), "page {page} flipped at {at} was opened");
            }
        }
        // a run that is not whole pages
        std::fs::write(&run, &clean[..clean.len() - 1]).expect("a short run");
        assert!(OrderIndex::open(&maps, "Shard-0").await.is_err());
        // a data page flipped opens, and is refused by the range that reads it
        let mut flipped = clean.clone();
        flipped[100] ^= 0x01;
        std::fs::write(&run, &flipped).expect("a flipped data page");
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("a run whose data pages are read later");
        let mut read = RangeRead::default();
        assert!(index.range(&key(5, 0), &key(6, 0), 10, &mut read).await.is_err());
        index.close().await.expect("a close");
    });
}

/// An entry within its inline bounds allocates nothing of its own: an overwrite nothing at all, and
/// fresh puts no more than the tree's nodes; a long key allocates once
#[test]
fn an_inline_entry_allocates_nothing_beyond_its_trees_nodes() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // the generation's map made, then fresh inline puts counted
        index.put(&key(0, 0), 0, &[0; 8], 1).expect("a put");
        let keys: Vec<Vec<u8>> = (1..10_001u32).map(|day| key(1, day)).collect();
        let ((), made) = crate::server::alloc_count::allocations_of(|| {
            for (at, encoding) in keys.iter().enumerate() {
                index.put(encoding, at as u64, &[0; 8], 1).expect("a put");
            }
        });
        assert!(made <= 10_000 / 4, "10,000 fresh puts allocated {made} times");
        // overwrites of those entries allocate nothing
        let ((), made) = crate::server::alloc_count::allocations_of(|| {
            for (at, encoding) in keys.iter().enumerate() {
                index.put(encoding, at as u64 + 1, &[1; 22], 1).expect("an overwrite");
            }
        });
        assert_eq!(made, 0, "overwrites allocated");
        // a key past the inline bound allocates once
        let long = vec![3u8; 64];
        let ((), made) = crate::server::alloc_count::allocations_of(|| index.put(&long, 1, &[], 1).expect("a long put"));
        assert!((1..=2).contains(&made), "a long key allocated {made} times");
        // a commit gives its maps' leaves back to the pool, and the next generation's puts take them: only its
        // vectors of leaves and first keys grow
        index.commit(Through::All).await.expect("a commit");
        assert!(index.figures().pooled_leaves > 10_000 / 32, "{:?}", index.figures());
        let ((), made) = crate::server::alloc_count::allocations_of(|| {
            for (at, encoding) in keys.iter().enumerate() {
                index.put(encoding, at as u64, &[2; 8], 2).expect("a put of the next generation");
            }
        });
        assert!(made <= 40, "10,000 puts from a full pool allocated {made} times");
        index.close().await.expect("a close");
    });
}

/// An encoding or a cover past its bound is refused by name, and the bounds themselves round-trip
/// through a run
#[test]
fn an_entry_at_its_bounds_round_trips_and_past_them_is_refused() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        assert_eq!(
            index.put(&vec![0; MAX_KEY + 1], 1, &[], 1),
            Err(OrderRefusal::KeyTooLong { len: MAX_KEY + 1 })
        );
        assert_eq!(
            index.put(&[0; 4], 1, &vec![0; MAX_COVER + 1], 1),
            Err(OrderRefusal::CoverTooLong { len: MAX_COVER + 1 })
        );
        // the longest key and cover, a handful of them, committed and read back
        let cover = vec![0xcd; MAX_COVER];
        for at in 0..7u8 {
            index.put(&vec![at; MAX_KEY], u64::from(at), &cover, 1).expect("a put at the bounds");
        }
        index.commit(Through::All).await.expect("a commit");
        let read = whole(&index, &[], &[0xff; 2], 3).await;
        assert_eq!(read.len(), 7);
        assert!(read.iter().all(|(key, _, held)| key.len() == MAX_KEY && *held == cover));
        index.close().await.expect("a close");
    });
}

/// A range stops at its share of removals or of a map and says where to ask again, and asked again
/// from there answers the rest
#[test]
fn a_range_stops_at_its_share_and_resumes() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // 3,000 removals in a run, then live days above them in the delta
        for day in 0..3_000u32 {
            index.remove(&key(4, day), 1).expect("a removal");
        }
        index.commit(Through::All).await.expect("a commit");
        for day in 3_000..3_050u32 {
            index.put(&key(4, day), u64::from(day), &[], 2).expect("a put");
        }
        // the first range passes over its share of removals and stops with nothing live
        let mut read = RangeRead::default();
        index.range(&key(4, 0), &key(5, 0), 10, &mut read).await.expect("a range");
        assert!(read.is_empty());
        assert!(read.resume().is_some());
        // asked again from where each stopped, the live days come out in order
        let days: Vec<u64> = whole(&index, &key(4, 0), &key(5, 0), 10).await.into_iter().map(|(_, id, _)| id).collect();
        assert_eq!(days, (3_000..3_050u64).collect::<Vec<_>>());
        // a run's entries overwritten by a map larger than a range's share: every piece answers the map's
        for day in 0..5_000u32 {
            index.put(&key(6, day), 1, &[], 3).expect("a put");
        }
        index.commit(Through::All).await.expect("a commit");
        for day in 0..5_000u32 {
            index.put(&key(6, day), 2, &[], 4).expect("an overwrite");
        }
        index.range(&key(6, 0), &key(7, 0), 3_000, &mut read).await.expect("a range");
        assert_eq!(read.len(), 3_000);
        assert!(read.resume().is_some());
        let ids: Vec<u64> = whole(&index, &key(6, 0), &key(7, 0), 3_000).await.into_iter().map(|(_, id, _)| id).collect();
        assert_eq!(ids, vec![2; 5_000]);
        index.close().await.expect("a close");
    });
}

/// A range held to a time stops once it has taken its fewest keys and its time is up, saying where to ask again as a full
/// answer does, and asked again from there answers the rest, every live entry once and in order; held to a second it
/// answers its limit, and a snapshot taken into the same buffers reads its range whole
/// ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
#[test]
fn a_range_held_to_its_time_stops_past_its_fewest_keys_and_resumes() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // a run's live days, a map's removals of every third of them, and a newer map's days above them
        let mut model = Model::new();
        for day in 0..2_000u32 {
            index.put(&key(4, day), u64::from(day), &[1; 4], 1).expect("a put");
            model.insert(key(4, day), Some((u64::from(day), vec![1; 4])));
        }
        index.commit(Through::All).await.expect("a commit");
        for day in (0..2_000u32).step_by(3) {
            index.remove(&key(4, day), 2).expect("a removal");
            model.insert(key(4, day), None);
        }
        for day in 2_000..2_500u32 {
            index.put(&key(4, day), u64::from(day), &[2; 4], 3).expect("a put");
            model.insert(key(4, day), Some((u64::from(day), vec![2; 4])));
        }
        let one: Model = model.range(key(4, 0)..key(5, 0)).map(|(key, held)| (key.clone(), held.clone())).collect();
        // held to no time at all, each range stops at its sixteenth key, asked again from just above it
        let mut read = RangeRead::default();
        read.hold_to(Duration::ZERO, 16);
        let (mut from, mut answered, mut ranges) = (key(4, 0), Vec::new(), 0u64);
        loop {
            index.range(&from, &key(5, 0), 1_000, &mut read).await.expect("a range");
            ranges += 1;
            for at in 0..read.len() {
                answered.push((read.key(at).to_vec(), read.id(at), read.cover(at).to_vec()));
            }
            let looked = read.len() as u64 + read.removed;
            match read.resume() {
                Some(resume) => {
                    assert!(read.timed_out, "a range of {looked} keys stopped short of its limit, not for its time");
                    assert_eq!(looked, 16, "a range held to no time looks at its fewest keys");
                    from = resume.to_vec();
                }
                None => {
                    assert!(!read.timed_out && looked <= 16, "the last range of {looked} keys ran to its end");
                    break;
                }
            }
        }
        assert_eq!(answered, live(&one), "every live entry once, in order");
        assert!(ranges >= 2_500 / 16, "{ranges} ranges for 2,500 keys at 16 each");
        // held to a second, a range answers its limit
        read.hold_to(Duration::from_secs(1), 16);
        index.range(&key(4, 0), &key(5, 0), 1_000, &mut read).await.expect("a range");
        assert_eq!(read.len(), 1_000);
        assert!(!read.timed_out);
        // a snapshot into buffers held to no time reads its range whole
        read.hold_to(Duration::ZERO, 16);
        let pinned = index.snapshot(&key(4, 0), &key(5, 0), &mut read).expect("a range to read");
        index.read_snapshot(pinned, &key(4, 0), &key(5, 0), &mut read).await.expect("a snapshot");
        assert_eq!(read.len(), live(&one).len());
        assert!(read.resume().is_none() && !read.timed_out);
        index.close().await.expect("a close");
    });
}

/// A read of a run's page into a full cache copies the page into the buffer of the page the cache lets go of, so a range
/// over a run of more pages than the cache keeps makes no buffer once the cache is full: none of a page's size is asked
/// of the allocator, nor given back to it, the calls a Zen1 host's allocator returned its memory to the kernel inside
/// ([item 487](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
#[test]
fn a_page_read_into_a_full_cache_makes_no_buffer() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // one run of more pages than the cache keeps: a sensor's days, each with a cover of 64 bytes
        let days = 32_000u32;
        for day in 0..days {
            index.put(&key(3, day), u64::from(day), &[9; 64], 1).expect("a put");
        }
        index.commit(Through::All).await.expect("a commit");
        // read whole once, which fills the cache, a buffer made for each page until it is full
        let all = whole(&index, &key(3, 0), &key(4, 0), 4_096).await;
        assert_eq!(all.len(), days as usize);
        let first = index.figures().page_reads;
        assert!(first > CACHE_PAGES as u64 + 64, "{first} pages read, past the {CACHE_PAGES} the cache keeps");
        // read whole again: every page read off the run again into a full cache, and no buffer made for any
        let made = super::page_buffers();
        assert_eq!(whole(&index, &key(3, 0), &key(4, 0), 4_096).await, all);
        let reads = index.figures().page_reads - first;
        assert_eq!(reads, first, "a pass over more pages than the cache keeps reads each again");
        let buffers = super::page_buffers() - made;
        assert_eq!(buffers, 0, "{buffers} buffers made for {reads} pages read into a full cache");
        index.close().await.expect("a close");
    });
}

/// A range copies no more of each of the delta's maps than it can answer: a range of 256 over maps of 2,000 live
/// entries copies 256 of each, never a share for removals it meets none of beside them
/// ([item 462](../../../../../../../docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md))
#[test]
fn a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // one map of a sensor's 2,000 live days
        for day in 0..2_000u32 {
            index.put(&key(5, day), u64::from(day), &[9; 8], 1).expect("a put");
        }
        let mut read = RangeRead::default();
        index.range(&key(5, 0), &key(6, 0), 256, &mut read).await.expect("a range");
        let days: Vec<u64> = (0..read.len()).map(|at| read.id(at)).collect();
        assert_eq!(days, (0..256u64).collect::<Vec<_>>());
        assert!(read.resume().is_some());
        let copied = read.copied_len();
        assert!(copied <= 256, "a range of 256 over one map of 2,000 copied {copied} of its entries");
        // two maps, another sensor's even days in one and its odd days in the next
        for day in (0..4_000u32).step_by(2) {
            index.put(&key(7, day), u64::from(day), &[9; 8], 2).expect("a put");
        }
        for day in (1..4_000u32).step_by(2) {
            index.put(&key(7, day), u64::from(day), &[9; 8], 3).expect("a put");
        }
        index.range(&key(7, 0), &key(8, 0), 256, &mut read).await.expect("a range");
        let days: Vec<u64> = (0..read.len()).map(|at| read.id(at)).collect();
        assert_eq!(days, (0..256u64).collect::<Vec<_>>());
        let copied = read.copied_len();
        assert!(copied <= 2 * 256, "a range of 256 over two maps of 2,000 copied {copied} of their entries");
        // and every day of each, in order, asked again from where each range stopped
        let whole_range = whole(&index, &key(7, 0), &key(8, 0), 256).await;
        let days: Vec<u64> = whole_range.into_iter().map(|(_, id, _)| id).collect();
        assert_eq!(days, (0..4_000u64).collect::<Vec<_>>());
        index.close().await.expect("a close");
    });
}

/// A range over a run's and an older map's live entries that a newer map's removals shadow answers every live
/// entry whatever its limit, each range moving on from where the last stopped (item 462)
#[test]
fn a_range_over_a_newer_maps_removals_answers_the_whole_range() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // a sensor's first 1,500 live days in a run, and its next 1,500 in a map
        for day in 0..1_500u32 {
            index.put(&key(8, day), u64::from(day), &[1; 8], 1).expect("a put");
        }
        index.commit(Through::All).await.expect("a commit");
        for day in 1_500..3_000u32 {
            index.put(&key(8, day), u64::from(day), &[2; 8], 2).expect("a put");
        }
        // a newer map's removals of its first 1,200 days and of every third day after them
        for day in (0..1_200u32).chain((1_200..3_000u32).filter(|day| day % 3 == 0)) {
            index.remove(&key(8, day), 3).expect("a removal");
        }
        let expected: Vec<u64> = (1_200..3_000u64).filter(|day| day % 3 != 0).collect();
        for limit in [1usize, 10, 256, 4_096] {
            // every range from where the last stopped, each moving on
            let mut read = RangeRead::default();
            let mut from = key(8, 0);
            let mut days = Vec::new();
            loop {
                index.range(&from, &key(9, 0), limit, &mut read).await.expect("a range");
                assert!(read.len() <= limit);
                days.extend((0..read.len()).map(|at| read.id(at)));
                match read.resume() {
                    Some(resume) => {
                        assert!(resume > from.as_slice(), "a range of {limit} did not move on from {from:?}");
                        from = resume.to_vec();
                    }
                    None => break,
                }
            }
            assert_eq!(days, expected, "a range of {limit}");
        }
        index.close().await.expect("a close");
    });
}

/// A range's copy of the delta is held to what it can answer however many maps hold the range: over 270 open
/// generations of a sensor's days, each the next hundred as a load leaves them, and over 64 whose days interleave, a
/// range of 256 or of 16 copies no more entries than its limit, where it copied every map's share
/// ([item 486](../../../../../../../docs/src/appendix/resolved/ordered-range-merged-over-its-maps.md))
#[test]
fn a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // a sensor's 27,000 days, the next hundred in each of 270 generations, as a load leaves them
        for generation in 0..270u32 {
            for day in generation * 100..(generation + 1) * 100 {
                index.put(&key(5, day), u64::from(day), &[9; 8], u64::from(generation) + 1).expect("a put");
            }
        }
        // another sensor's 6,400 days over 64 generations, each every 64th day from its own offset
        for generation in 0..64u32 {
            for day in (generation..6_400u32).step_by(64) {
                index.put(&key(7, day), u64::from(day), &[9; 8], u64::from(generation) + 271).expect("a put");
            }
        }
        assert_eq!(index.figures().open_generations, 334, "every generation's map open");
        // a range of 256 and one of 16 over each sensor, from its first day
        let mut read = RangeRead::default();
        for (sensor, maps_held) in [(5u64, 270usize), (7, 64)] {
            for limit in [256usize, 16] {
                index.range(&key(sensor, 0), &key(sensor + 1, 0), limit, &mut read).await.expect("a range");
                let days: Vec<u64> = (0..read.len()).map(|at| read.id(at)).collect();
                assert_eq!(days, (0..limit as u64).collect::<Vec<_>>(), "a range of {limit} over {maps_held} maps");
                assert!(read.resume().is_some());
                let copied = read.copied_len();
                assert!(copied <= limit, "a range of {limit} over {maps_held} maps copied {copied} of their entries");
            }
        }
        // and every day of each, in order, asked again from where each range stopped
        for (sensor, days) in [(5u64, 27_000u64), (7, 6_400)] {
            let all: Vec<u64> = whole(&index, &key(sensor, 0), &key(sensor + 1, 0), 256)
                .await
                .into_iter()
                .map(|(_, id, _)| id)
                .collect();
            assert_eq!(all, (0..days).collect::<Vec<_>>(), "sensor {sensor}'s days");
        }
        index.close().await.expect("a close");
    });
}

/// A range over many open maps answers the newest map's entry of each key, a newer map's removal shadowing an older
/// map's entry or a run's, at any limit and in a snapshot: 120 generations of random puts and removals and of a few
/// days overwritten in every one, the oldest committed to runs now and then, held to the model (item 486)
#[test]
fn a_range_over_many_maps_answers_the_newest_of_each_key() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        let mut model = Model::new();
        let mut stream = Stream(0x2545_f491_4f6c_dd1d);
        for generation in 1..=120u64 {
            // a hundred puts or removals of three values' three hundred days
            for op in 0..100u64 {
                let (value, day) = (3 + stream.next() % 3, (stream.next() % 300) as u32);
                let encoding = key(value, day);
                if stream.next() % 10 < 7 {
                    let id = value << 32 | u64::from(day);
                    let cover = (generation * 1_000 + op).to_be_bytes().to_vec();
                    index.put(&encoding, id, &cover, generation).expect("a put");
                    model.insert(encoding, Some((id, cover)));
                } else {
                    index.remove(&encoding, generation).expect("a removal");
                    model.insert(encoding, None);
                }
            }
            // eight days overwritten in every generation, so every map holds them
            for day in 0..8u32 {
                let (encoding, id) = (key(4, day), 4u64 << 32 | u64::from(day));
                let cover = generation.to_be_bytes().to_vec();
                index.put(&encoding, id, &cover, generation).expect("an overwrite");
                model.insert(encoding, Some((id, cover)));
            }
            // the oldest generations committed now and then, so runs lie under the open maps
            if generation % 40 == 0 {
                index.commit(Through::Generation(generation / 4)).await.expect("a commit");
            }
        }
        assert_eq!(index.figures().open_generations, 90, "generations 31 to 120 open");
        // the whole index at every limit, each range asked again from where the last stopped
        let expected = live(&model);
        for limit in [1usize, 10, 256, 4_096] {
            assert_eq!(whole(&index, &[], &[0xff; 16], limit).await, expected, "a range of {limit}");
        }
        // one value's days alone, as a declared order's range asks
        let one: Model = model.range(key(4, 0)..key(5, 0)).map(|(key, held)| (key.clone(), held.clone())).collect();
        assert_eq!(whole(&index, &key(4, 0), &key(5, 0), 10).await, live(&one), "one value's days");
        // a snapshot reads every live entry at once
        let mut read = RangeRead::default();
        let pinned = index.snapshot(&[], &[0xff; 16], &mut read).expect("a snapshot");
        index.read_snapshot(pinned, &[], &[0xff; 16], &mut read).await.expect("its read");
        let snapped: Vec<(Vec<u8>, u64, Vec<u8>)> =
            (0..read.len()).map(|at| (read.key(at).to_vec(), read.id(at), read.cover(at).to_vec())).collect();
        assert_eq!(snapped, expected, "a snapshot");
        assert!(read.resume().is_none());
        index.close().await.expect("a close");
    });
}

/// A range read into buffers a range of as many entries filled before asks the allocator for nothing, over the
/// delta's maps and a run's pages alike (item 462)
#[test]
fn a_warmed_range_read_allocates_nothing() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // a sensor's 2,000 days in a run, every other one of them overwritten in one map of the delta and every third in
        // the next, so a range merges two maps (item 486)
        for day in 0..2_000u32 {
            index.put(&key(5, day), u64::from(day), &[1; 8], 1).expect("a put");
        }
        index.commit(Through::All).await.expect("a commit");
        for day in (0..2_000u32).step_by(2) {
            index.put(&key(5, day), u64::from(day) + 1, &[2; 8], 2).expect("an overwrite");
        }
        for day in (0..2_000u32).step_by(3) {
            index.put(&key(5, day), u64::from(day) + 2, &[3; 8], 3).expect("an overwrite");
        }
        // a first range fills the buffers and caches the run's pages it reads
        let (lower, upper) = (key(5, 0), key(6, 0));
        let mut read = RangeRead::default();
        index.range(&lower, &upper, 256, &mut read).await.expect("a range");
        assert_eq!(read.len(), 256);
        assert!(read.page_reads > 0, "the run's pages were read");
        // the same range again, every page it reads cached, so nothing in it awaits a device
        let before = crate::server::alloc_count::made();
        index.range(&lower, &upper, 256, &mut read).await.expect("a range");
        let made = crate::server::alloc_count::made() - before;
        assert_eq!(read.len(), 256);
        assert_eq!(read.page_reads, 0, "every page was cached");
        assert_eq!(made, 0, "a warmed range of 256 over a map and a run allocated {made} times");
        index.close().await.expect("a close");
    });
}

/// A range's merge over many runs searches each run's page for its lower bound once, as it takes the page, never
/// again for each entry it takes: a step's cost a key is then its runs' heads, not their pages' searches
/// ([item 468](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
#[test]
fn a_ranges_merge_positions_each_page_once() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // eight runs, each a sensor's every eighth day from its own offset, so a range's entries come from all of them
        // in turn, and no merge started
        for run in 0..8u32 {
            for day in (run..16_000u32).step_by(8) {
                index.put(&key(5, day), u64::from(day), &[1; 8], u64::from(run) + 1).expect("a put");
            }
            index.commit(Through::All).await.expect("a commit");
        }
        assert_eq!(index.figures().runs, 8, "eight runs and no merge");
        // a first range caches the pages it reads; the same range again reads every page cached
        let (lower, upper) = (key(5, 0), key(6, 0));
        let mut read = RangeRead::default();
        index.range(&lower, &upper, 256, &mut read).await.expect("a range");
        let before = super::lower_bounds();
        index.range(&lower, &upper, 256, &mut read).await.expect("a range");
        let searched = super::lower_bounds() - before;
        let days: Vec<u64> = (0..read.len()).map(|at| read.id(at)).collect();
        assert_eq!(days, (0..256u64).collect::<Vec<_>>());
        assert_eq!(read.page_reads, 0, "every page was cached");
        // a page a run's cursor takes searched once: each run's first page and at most one after it
        let pages = read.page_hits;
        assert!(
            searched <= pages,
            "a range of 256 over eight runs searched their pages {searched} times for {pages} pages taken"
        );
        index.close().await.expect("a close");
    });
}

/// What a key an ordered page's step looks at costs is learned from the steps that read their range: the first says
/// it, each after moves it a quarter of the way, a slow one at most four times what it was, and a step of fewer than
/// sixteen keys says nothing; a step then takes what its time holds at that cost, between its fewest and its most
/// ([item 468](../../../../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
#[test]
fn an_index_steps_key_cost_is_learned_a_quarter_at_a_time() {
    use super::KeyCost;
    let time = Duration::from_micros(50);
    // nothing shown: a step takes its most
    let mut cost = KeyCost::default();
    assert_eq!(cost.nanos(), None);
    assert_eq!(cost.entries(time, 16, 256), 256);
    // a step of fifteen keys says nothing, the first of sixteen or more says it whole
    cost.learn(1_500_000, 15);
    assert_eq!(cost.nanos(), None, "fifteen keys say more about a step's seeks than a key");
    cost.learn(25_600, 256);
    assert_eq!(cost.nanos(), Some(100));
    assert_eq!(cost.entries(time, 16, 256), 256, "500 keys in 50 us, held to the most a step takes");
    // a slow hold counted at most four times what a key cost, a quarter of the way
    cost.learn(256_000_000, 256);
    assert_eq!(cost.nanos(), Some((300 + 400) / 4));
    // holds at 1 us a key bring it there, a step then taking 50
    for _ in 0..40 {
        cost.learn(256_000, 256);
    }
    let nanos = cost.nanos().expect("a cost");
    assert!((990..=1_000).contains(&nanos), "{nanos} ns a key after forty holds at 1,000");
    assert_eq!(cost.entries(time, 16, 256), 50_000 / nanos);
    // a key dearer than the step's time over sixteen: the step takes its fewest, never fewer
    for _ in 0..40 {
        cost.learn(2_560_000, 256);
    }
    assert_eq!(cost.entries(time, 16, 256), 16);
    // and a page of whole rows' smaller most bounds it as well
    assert_eq!(cost.entries(time, 16, 8), 8);
    // cheap holds bring it back down a quarter of the way at a time
    for _ in 0..60 {
        cost.learn(2_560, 256);
    }
    assert_eq!(cost.entries(time, 16, 256), 256, "{:?} ns a key after cheap holds", cost.nanos());
}

/// The index's figures count every page its ranges read from a device and every one they found cached, as each
/// range's own counts do, so what its runs cost a read is seen on the index and not only by the scan that read it
/// ([item 484](../../../../../../../docs/src/appendix/resolved/order-index-page-reads-counted.md))
#[test]
fn an_indexs_range_reads_are_counted_in_its_figures() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // a sensor's 2,000 days in each of two runs, so a range reads a page of each
        for generation in 1..=2u64 {
            for day in 0..2_000u32 {
                index.put(&key(5, day), u64::from(day) + generation, &[1; 8], generation).expect("a put");
            }
            index.commit(Through::All).await.expect("a commit");
        }
        // a first range reads its pages from the device, and the same range again finds them cached
        let (lower, upper) = (key(5, 0), key(6, 0));
        let mut read = RangeRead::default();
        let (mut reads, mut hits) = (0u64, 0u64);
        for _ in 0..2 {
            index.range(&lower, &upper, 256, &mut read).await.expect("a range");
            reads += read.page_reads;
            hits += read.page_hits;
        }
        assert!(reads > 0 && hits > 0, "{reads} pages read and {hits} found cached");
        // the index counts what its ranges did, the reads and the hits apart
        let figures = index.figures();
        assert_eq!((figures.page_reads, figures.page_hits), (reads, hits), "the index's figures against its ranges'");
        index.close().await.expect("a close");
    });
}

/// A commit and a merge give the shard up at least once a page at a step of zero, so neither ever
/// holds it for more than a page's work
#[test]
fn a_commit_and_a_merge_give_the_shard_up_a_page_at_a_time() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        index.set_step(Duration::ZERO);
        // four commits of about two hundred pages each, every poll counted
        let polls = Rc::new(Cell::new(0u64));
        let mut pages = 0u64;
        for generation in 1..=4u64 {
            for day in 0..20_000u32 {
                index.put(&key(generation, day), u64::from(day), &[9; 8], generation).expect("a put");
            }
            let counted = polls.clone();
            let before = polls.get();
            let report = CountedCpu::new(Box::pin(index.commit(Through::Generation(generation))), move |_| {
                counted.set(counted.get() + 1);
            })
            .await
            .expect("a commit");
            let commit_pages = report.bytes / 4096;
            pages += commit_pages;
            assert!(polls.get() - before >= commit_pages, "{} polls wrote {commit_pages} pages", polls.get() - before);
        }
        // the four merge into one, every page of the merge a poll at least
        let counted = polls.clone();
        let before = polls.get();
        let merged = CountedCpu::new(Box::pin(index.merge_due()), move |_| counted.set(counted.get() + 1))
            .await
            .expect("a merge")
            .expect("four of a level are due");
        assert_eq!(merged.inputs, 4);
        assert!(polls.get() - before >= merged.bytes / 4096, "{} polls merged {pages} pages", polls.get() - before);
        assert!(index.figures().yields > pages);
        index.close().await.expect("a close");
    });
}

/// A unit whose cost leaves its step no room waits for the next step, even where the step has run far less
/// than its length, so a commit and a merge whose units each cost a whole step take one unit a poll
#[test]
fn a_unit_its_step_has_no_room_for_waits_for_the_next() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // a step of a whole millisecond, which every unit's held cost fills: a step that only measured itself
        // after each unit would take dozens of them a poll
        let step = Duration::from_millis(1);
        index.set_step(step);
        index.set_step_costs(StepCosts::every(u64::try_from(step.as_nanos()).expect("a step's nanoseconds")));
        let polls = Rc::new(Cell::new(0u64));
        let mut written = 0u64;
        for generation in 1..=4u64 {
            for day in 0..5_000u32 {
                index.put(&key(generation, day), u64::from(day), &[9; 8], generation).expect("a put");
            }
            let counted = polls.clone();
            let before = polls.get();
            let report = CountedCpu::new(Box::pin(index.commit(Through::Generation(generation))), move |_| {
                counted.set(counted.get() + 1);
            })
            .await
            .expect("a commit");
            // a poll for every run of entries and every page at least
            let units = report.entries / CHECK_ENTRIES as u64 + report.bytes / 4096;
            assert!(polls.get() - before >= units, "{} polls held {units} units", polls.get() - before);
            written += report.entries;
        }
        // and the merge of the four the same: a run of merged entries or a page a poll
        let counted = polls.clone();
        let before = polls.get();
        let merged = CountedCpu::new(Box::pin(index.merge_due()), move |_| counted.set(counted.get() + 1))
            .await
            .expect("a merge")
            .expect("four of a level are due");
        assert_eq!(merged.merged, written);
        let units = merged.merged / CHECK_ENTRIES as u64 + merged.bytes / 4096;
        assert!(polls.get() - before >= units, "{} polls held {units} units of the merge", polls.get() - before);
        // the held costs were never learned over
        assert_eq!(index.step_costs(), StepCosts::every(u64::try_from(step.as_nanos()).expect("nanoseconds")));
        index.close().await.expect("a close");
    });
}

/// An index learns what each kind of its steps' units costs from its commits and merges, every cost within
/// the step, and keeps what it learned for the next
#[test]
fn an_index_learns_its_units_costs_within_its_step() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        assert_eq!(index.step_costs(), StepCosts::SEED);
        // four commits and their merge, under the step every index takes
        for generation in 1..=4u64 {
            for day in 0..5_000u32 {
                index.put(&key(generation, day), u64::from(day), &[9; 8], generation).expect("a put");
            }
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        index.merge_due().await.expect("a merge").expect("four of a level are due");
        // every kind a commit and a merge do learned from its seed, and none past the step
        let learned = index.step_costs();
        let step = u64::try_from(STEP.as_nanos()).expect("a step's nanoseconds");
        for unit in [Unit::Entries, Unit::Merged, Unit::Page, Unit::Enter, Unit::Chunk, Unit::Meta, Unit::Drain] {
            assert_ne!(learned.of(unit), StepCosts::SEED.of(unit), "{unit:?} was never learned");
            assert!(learned.of(unit) <= step, "{unit:?} costs {} ns, past the step", learned.of(unit));
        }
        index.close().await.expect("a close");
    });
}

/// A commit that lands while a merge is under way strands no run: three runs of level 1 and four of level 0
/// merge, a fifth commit lands newer than the merge's inputs, and the four of level 1 the merge leaves are still
/// merged, every entry answered as before ([item 447](../../../../../../../docs/src/appendix/known-issues.md))
#[test]
fn a_commit_during_a_merge_strands_no_run() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        index.set_step(Duration::ZERO);
        // tiering's shapes, the oldest run taking nothing in (O193)
        index.set_absorb_ratio(0);
        // a generation's 500 days of its own value, committed
        let mut model = Model::new();
        let mut write = |index: &OrderIndex, generation: u64| {
            for day in 0..500u32 {
                let encoding = key(generation, day);
                index.put(&encoding, u64::from(day), &[], generation).expect("a put");
                model.insert(encoding, Some((u64::from(day), Vec::new())));
            }
        };
        // twelve commits and every merge they are due, three runs of level 1, then four of level 0 unmerged
        for generation in 1..=16u64 {
            write(&index, generation);
            index.commit(Through::Generation(generation)).await.expect("a commit");
            if generation <= 12 {
                while index.merge_due().await.expect("a merge").is_some() {}
            }
        }
        assert_eq!(index.figures().runs, 7);
        // the four of level 0 merge while a seventeenth commit lands newer than them
        write(&index, 17);
        let merged = index.merge_due();
        let committed = async {
            index.commit(Through::Generation(17)).await.expect("a commit");
        };
        let (merged, ()) = futures::join!(merged, committed);
        assert!(merged.expect("a merge").is_some(), "four of level 0 were due");
        // the merge left four of level 1 under the seventeenth's run, which the merges after it take
        while index.merge_due().await.expect("a merge").is_some() {}
        assert_eq!(index.figures().runs, 2, "the newest commit's run and one of level 2");
        agrees(&index, &model).await;
        index.close().await.expect("a close");
    });
}

/// A merge of a high level under way leaves the runs commits land beside it to a merge of their own level: four
/// commits land while four runs of level 1 merge, held before their install, each removing days those runs hold, and
/// a second merge takes the four of level 0 at once, every entry answered as the model says
/// ([item 448](../../../../../../../docs/src/appendix/known-issues.md))
#[test]
fn a_commit_under_a_large_merge_is_merged_with_its_level() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        index.set_step(Duration::ZERO);
        // tiering's shapes, the oldest run taking nothing in (O193)
        index.set_absorb_ratio(0);
        let mut model = Model::new();
        // sixteen generations of 300 days of their own value, every four merged into a run of level 1
        for generation in 1..=16u64 {
            for day in 0..300u32 {
                let encoding = key(generation, day);
                index.put(&encoding, u64::from(day), &[], generation).expect("a put");
                model.insert(encoding, Some((u64::from(day), Vec::new())));
            }
            index.commit(Through::Generation(generation)).await.expect("a commit");
            if generation % 4 == 0 {
                index.merge_due().await.expect("a merge").expect("four of level 0 are due");
            }
        }
        assert_eq!(index.figures().runs, 4, "four runs of level 1");
        // the four of level 1 merge, held before their install
        let shut = Rc::new(Cell::new(true));
        index.gate_merges(1, shut.clone());
        let large = index.merge_due();
        let beside = async {
            // four commits land beside it, each removing days its inputs hold
            for generation in 17..=20u64 {
                for day in 0..100u32 {
                    let removed = key(generation - 16, day * 3);
                    index.remove(&removed, generation).expect("a removal");
                    model.insert(removed, None);
                }
                index.commit(Through::Generation(generation)).await.expect("a commit");
            }
            // and the merge of their own level is not held behind the large one
            let small = index.merge_due().await.expect("a merge");
            shut.set(false);
            small
        };
        let (large, small) = futures::join!(large, beside);
        let large = large.expect("the large merge").expect("four of level 1 were due");
        assert_eq!(large.level, 2);
        let small = small.expect("four of level 0 were due beside a merge of level 1 under way");
        assert_eq!((small.level, small.inputs), (1, 4));
        // every merge after them taken, and every entry answered as the model says
        while index.merge_due().await.expect("a merge").is_some() {}
        agrees(&index, &model).await;
        index.close().await.expect("a close");
    });
}

/// A commit never adds a run past what a manifest names: with every merge held before its install, a commit that
/// would make the 257th run waits for a merge rather than being refused, and every commit lands once the merges are
/// let go ([item 448](../../../../../../../docs/src/appendix/known-issues.md))
#[test]
fn a_commit_past_a_full_manifest_waits_for_a_merge() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        let mut model = Model::new();
        let mut write = |index: &OrderIndex, generation: u64| {
            for day in 0..4u32 {
                let encoding = key(generation, day);
                index.put(&encoding, u64::from(day), &[], generation).expect("a put");
                model.insert(encoding, Some((u64::from(day), Vec::new())));
            }
        };
        // four commits, then every merge held before its install from the first
        for generation in 1..=4u64 {
            write(&index, generation);
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        let shut = Rc::new(Cell::new(true));
        index.gate_merges(0, shut.clone());
        let merged = index.merge_due();
        // commits past what a manifest names, each landing or failing the test by name
        let committed = async {
            for generation in 5..=300u64 {
                write(&index, generation);
                if let Err(error) = index.commit(Through::Generation(generation)).await {
                    panic!("commit {generation} was refused at {} runs: {error:?}", index.figures().runs);
                }
            }
        };
        // and the gate let go once a commit waits for a merge, never before
        let opened = async {
            let deadline = std::time::Instant::now() + Duration::from_secs(120);
            while index.figures().holds == 0 {
                assert!(std::time::Instant::now() < deadline, "no commit waited for a merge");
                glommio::timer::sleep(Duration::from_millis(1)).await;
            }
            assert_eq!(index.figures().runs, MOST_RUNS as u64, "a commit waited before the manifest was full");
            shut.set(false);
        };
        let (merged, (), ()) = futures::join!(merged, committed, opened);
        merged.expect("the merge").expect("four of level 0 were due");
        // no manifest named more runs than it can, and every entry is answered
        assert!(index.figures().runs_max <= MOST_RUNS as u64, "{} runs at once", index.figures().runs_max);
        while index.merge_due().await.expect("a merge").is_some() {}
        agrees(&index, &model).await;
        index.close().await.expect("a close");
    });
}

/// A commit past its hold with no merge due and none under way goes on rather than waiting for a merge that never
/// comes: three runs of level 0 under a hold of two
/// ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
#[test]
fn a_commit_with_nothing_to_merge_goes_on_past_its_hold() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        index.hold_commits_at(2);
        let mut model = Model::new();
        // three commits, the third past the hold with fewer than four runs of any level
        for generation in 1..=3u64 {
            for day in 0..10u32 {
                let encoding = key(generation, day);
                index.put(&encoding, u64::from(day), &[], generation).expect("a put");
                model.insert(encoding, Some((u64::from(day), Vec::new())));
            }
            let committed = glommio::timer::timeout(Duration::from_secs(30), async {
                Ok(index.commit(Through::Generation(generation)).await)
            });
            committed.await.expect("a commit with nothing to merge went on").expect("a commit");
        }
        let figures = index.figures();
        assert_eq!((figures.runs, figures.holds, figures.merging), (3, 1, 0));
        agrees(&index, &model).await;
        index.close().await.expect("a close");
    });
}

/// A merge dropped under way, and one that fails, each give their stretch back, so the next merge of their level
/// takes it ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
#[test]
fn a_merge_dropped_or_failed_gives_its_stretch_back() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        let mut model = Model::new();
        // four runs of level 0
        for generation in 1..=4u64 {
            for day in 0..50u32 {
                let encoding = key(generation, day);
                index.put(&encoding, u64::from(day), &[], generation).expect("a put");
                model.insert(encoding, Some((u64::from(day), Vec::new())));
            }
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        // a merge held at its gate and dropped there gives its stretch back
        let shut = Rc::new(Cell::new(true));
        index.gate_merges(0, shut.clone());
        let merge = index.merge_due();
        let dropped = glommio::timer::timeout(Duration::from_millis(200), async { Ok(merge.await) }).await;
        assert!(dropped.is_err(), "the merge waited at its gate");
        assert_eq!(index.figures().merging, 0, "a dropped merge's stretch is free");
        shut.set(false);
        // and a merge that fails gives it back too
        index.fail_next_merges(1);
        assert!(index.merge_due().await.is_err(), "the test failed this merge");
        assert_eq!(index.figures().merging, 0, "a failed merge's stretch is free");
        // so the next merge of their level takes the four
        let merged = index.merge_due().await.expect("a merge").expect("four of level 0 are due");
        assert_eq!((merged.level, merged.inputs), (1, 4));
        assert_eq!((index.figures().runs, index.figures().merging_max), (1, 1));
        agrees(&index, &model).await;
        index.close().await.expect("a close");
    });
}

/// Merges of two levels run at once, each on a task of its own: one of level 1 held at its gate while one of level
/// 0 runs to its end beside it, and ending the merges waits for both and starts none after
/// ([Resolved #448](../../../../../../../docs/src/appendix/resolved/order-index-merges-a-level-at-once.md))
#[test]
fn merges_of_two_levels_run_at_once_on_tasks_of_their_own() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = Rc::new(OrderIndex::open(&maps, "Shard-0").await.expect("an index"));
        index.set_step(Duration::ZERO);
        // tiering's shapes, the oldest run taking nothing in (O193)
        index.set_absorb_ratio(0);
        let mut model = Model::new();
        let write = |index: &OrderIndex, model: &mut Model, generation: u64| {
            for day in 0..200u32 {
                let encoding = key(generation, day);
                index.put(&encoding, u64::from(day), &[], generation).expect("a put");
                model.insert(encoding, Some((u64::from(day), Vec::new())));
            }
        };
        // sixteen commits, every four merged into a run of level 1, then four more of level 0
        for generation in 1..=20u64 {
            write(&index, &mut model, generation);
            index.commit(Through::Generation(generation)).await.expect("a commit");
            if generation % 4 == 0 && generation <= 16 {
                index.merge_due().await.expect("a merge").expect("four of level 0 are due");
            }
        }
        assert_eq!((index.figures().runs, index.figures().merges), (8, 4));
        // both begun at once, the merge of level 1 held at its gate
        let shut = Rc::new(Cell::new(true));
        index.gate_merges(1, shut.clone());
        OrderIndex::start_merges(&index);
        assert_eq!(index.figures().merging, 2, "a merge of each level begun");
        // the merge of level 0 runs to its end beside the held one
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        while index.figures().merges < 5 {
            assert!(std::time::Instant::now() < deadline, "the merge of level 0 never installed");
            glommio::timer::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!((index.figures().merging, index.figures().runs), (1, 5), "the merge of level 1 still held");
        // ending the merges waits for the held one once its gate opens
        shut.set(false);
        index.end_merges().await;
        let figures = index.figures();
        assert_eq!((figures.merging, figures.merging_max, figures.merges, figures.runs), (0, 2, 6, 2));
        agrees(&index, &model).await;
        // and no merge starts after, whether a task's or one asked for
        for generation in 21..=24u64 {
            write(&index, &mut model, generation);
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        OrderIndex::start_merges(&index);
        assert_eq!(index.figures().merging, 0);
        assert!(index.merge_due().await.expect("no merge").is_none());
        index.close().await.expect("a close");
    });
}

/// Write a generation's puts of its own days and its removals of an older generation's, into a model too
///
/// # Arguments
///
/// * `index` - The index
/// * `model` - The model
/// * `generation` - The generation, whose value the puts are of
/// * `puts` - How many days it puts
/// * `removes` - An older generation and how many of its days it removes, if any
fn put_and_remove(index: &OrderIndex, model: &mut Model, generation: u64, puts: u32, removes: Option<(u64, u32)>) {
    // its own days, then the older one's removals
    for day in 0..puts {
        let encoding = key(generation, day);
        index.put(&encoding, u64::from(day), &[], generation).expect("a put");
        model.insert(encoding, Some((u64::from(day), Vec::new())));
    }
    if let Some((older, days)) = removes {
        for day in 0..days {
            let encoding = key(older, day);
            index.remove(&encoding, generation).expect("a removal");
            model.insert(encoding, None);
        }
    }
}

/// A stretch of four runs right above the oldest run, holding a quarter of its entries or more, is taken into it: the
/// merge keeps the oldest run's level and drops the removals, and the index answers as the model does; a stretch
/// holding less than a quarter of it is merged above it as tiering has it, and the shape survives a reopen
/// ([O193](../../../../../../../docs/src/appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits))
#[test]
fn a_stretch_above_the_oldest_run_is_taken_into_it() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        index.set_step(Duration::ZERO);
        index.set_absorb_ratio(super::merge::ABSORB_RATIO);
        let mut model = Model::new();
        // four commits of 500 days each, merged as tiering has it into the oldest run, of level 1
        for generation in 1..=4u64 {
            put_and_remove(&index, &mut model, generation, 500, None);
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        index.merge_due().await.expect("a merge").expect("four of level 0 are due");
        assert_eq!(index.run_shape(), vec![(1, 2_000)]);
        // four more of 200 days each and 100 removals of an older generation's, 1,200 entries against its 2,000
        for generation in 5..=8u64 {
            put_and_remove(&index, &mut model, generation, 200, Some((generation - 4, 100)));
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        assert_eq!(index.run_shape(), vec![(0, 300), (0, 300), (0, 300), (0, 300), (1, 2_000)]);
        // taken into the oldest run, its level kept and every removal dropped with the days it removed
        index.merge_due().await.expect("a merge").expect("the stretch is due");
        assert_eq!(index.run_shape(), vec![(1, 2_000 + 800 - 400)]);
        assert!(index.merge_due().await.expect("no merge").is_none());
        agrees(&index, &model).await;
        // four commits of 10 days each, 40 entries against its 2,400, merged above it as tiering has it
        for generation in 9..=12u64 {
            put_and_remove(&index, &mut model, generation, 10, None);
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        index.merge_due().await.expect("a merge").expect("four of level 0 are due");
        assert_eq!(index.run_shape(), vec![(1, 40), (1, 2_400)]);
        agrees(&index, &model).await;
        // the shape and the answers survive a reopen
        index.close().await.expect("a close");
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index reopened");
        assert_eq!(index.run_shape(), vec![(1, 40), (1, 2_400)]);
        agrees(&index, &model).await;
        index.close().await.expect("a close");
    });
}

/// A merge taking a stretch into the oldest run while a commit lands newer than it strands nothing: the commit's run
/// lies above the merged oldest, levels never fall, the next stretch is taken in too, and every entry is answered as
/// the model says ([O193](../../../../../../../docs/src/appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits))
#[test]
fn a_merge_into_the_oldest_under_a_commit_strands_nothing() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        index.set_step(Duration::ZERO);
        index.set_absorb_ratio(super::merge::ABSORB_RATIO);
        let mut model = Model::new();
        // the oldest run of level 1, and a stretch of four above it holding its share
        for generation in 1..=4u64 {
            put_and_remove(&index, &mut model, generation, 400, None);
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        index.merge_due().await.expect("a merge").expect("four of level 0 are due");
        for generation in 5..=8u64 {
            put_and_remove(&index, &mut model, generation, 300, Some((generation - 4, 50)));
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        // the merge into the oldest held at its gate while a ninth commit lands newer than its inputs
        let shut = Rc::new(Cell::new(true));
        index.gate_merges(0, shut.clone());
        put_and_remove(&index, &mut model, 9, 300, None);
        let merged = index.merge_due();
        let committed = async {
            index.commit(Through::Generation(9)).await.expect("a commit");
            shut.set(false);
        };
        let (merged, ()) = futures::join!(merged, committed);
        assert!(merged.expect("a merge").is_some(), "the stretch was due");
        assert_eq!(index.run_shape(), vec![(0, 300), (1, 1_600 + 1_200 - 200)]);
        agrees(&index, &model).await;
        // three more commits, and the four of level 0 are taken in too
        for generation in 10..=12u64 {
            put_and_remove(&index, &mut model, generation, 300, None);
            index.commit(Through::Generation(generation)).await.expect("a commit");
        }
        while index.merge_due().await.expect("a merge").is_some() {}
        assert_eq!(index.run_shape(), vec![(1, 2_600 + 1_200)]);
        agrees(&index, &model).await;
        index.close().await.expect("a close");
    });
}

/// A range answers as of its start while a commit and a merge complete under it, and the runs the
/// merge retired are closed once the range lets them go
#[test]
fn a_range_answers_as_of_its_start_under_a_commit_and_a_merge() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        index.set_step(Duration::ZERO);
        // three runs of level 0, and a fourth generation in the delta
        let mut model = Model::new();
        for generation in 1..=4u64 {
            for day in 0..3_000u32 {
                let encoding = key(9, day * 4 + generation as u32);
                index.put(&encoding, generation, &[], generation).expect("a put");
                model.insert(encoding, Some((generation, Vec::new())));
            }
            if generation < 4 {
                index.commit(Through::Generation(generation)).await.expect("a commit");
            }
        }
        // the range reads its runs' pages cold while the fourth commits and the four merge
        let mut read = RangeRead::default();
        let (lower, upper) = (key(9, 0), key(10, 0));
        let range = index.range(&lower, &upper, 20_000, &mut read);
        let changes = async {
            index.commit(Through::Generation(4)).await.expect("a commit");
            index.merge_due().await.expect("a merge").expect("four of a level are due");
        };
        let (answered, ()) = futures::join!(range, changes);
        answered.expect("the range");
        assert_eq!(read.len(), 12_000);
        assert!((0..read.len()).all(|at| model.get(read.key(at)) == Some(&Some((read.id(at), Vec::new())))));
        // the merge retired its inputs; the next merge's reap closes them, none held now
        assert_eq!(index.figures().runs, 1);
        assert!(index.merge_due().await.expect("no merge").is_none());
        index.close().await.expect("a close");
    });
}

/// The 100 ns buckets a poll's or a stretch's own cpu is counted in, to 2 ms
const BUCKETS: usize = 20_000;

/// Own cpu counted by 100 ns: how many, their sum, the longest, and how many fell in each bucket
#[derive(Debug, Clone)]
struct Spread {
    /// How many were counted
    count: u64,
    /// Their sum, nanoseconds
    sum: u64,
    /// The longest, nanoseconds
    longest: u64,
    /// How many fell in each 100 ns, the last holding every one past it
    buckets: Vec<u64>,
}

impl Spread {
    /// Nothing counted yet
    fn new() -> Self {
        // the buckets made before anything is timed
        Spread {
            count: 0,
            sum: 0,
            longest: 0,
            buckets: vec![0; BUCKETS],
        }
    }

    /// Count one
    ///
    /// # Arguments
    ///
    /// * `ns` - Its own cpu, nanoseconds
    fn add(&mut self, ns: u64) {
        // its bucket, the last for anything past the buckets
        let at = usize::try_from(ns / 100).unwrap_or(BUCKETS - 1).min(BUCKETS - 1);
        self.buckets[at] += 1;
        self.count += 1;
        self.sum += ns;
        self.longest = self.longest.max(ns);
    }

    /// The least bucket's top at or below which a share of them fell, nanoseconds
    ///
    /// # Arguments
    ///
    /// * `share` - The share, from 0 to 1
    fn quantile(&self, share: f64) -> u64 {
        // the first bucket the running count reaches the share in
        let wanted = (self.count as f64 * share).ceil() as u64;
        let mut seen = 0;
        for (at, count) in self.buckets.iter().enumerate() {
            seen += count;
            if seen >= wanted.max(1) {
                return (at as u64 + 1) * 100;
            }
        }
        self.longest
    }

    /// How many passed a bound
    ///
    /// # Arguments
    ///
    /// * `ns` - The bound, nanoseconds, a multiple of 100
    fn past(&self, ns: u64) -> u64 {
        // every bucket wholly above it
        let from = usize::try_from(ns / 100).unwrap_or(BUCKETS).min(BUCKETS);
        self.buckets[from..].iter().sum()
    }

    /// One line of its figures, in microseconds
    fn line(&self) -> String {
        // the median, the tail, and how many passed the bounds a step is judged by
        format!(
            "{} counted, p50 {:.1} p99 {:.1} p99.9 {:.1} longest {:.1} µs, past 25/50/100 µs {}/{}/{}",
            self.count,
            self.quantile(0.5) as f64 / 1e3,
            self.quantile(0.99) as f64 / 1e3,
            self.quantile(0.999) as f64 / 1e3,
            self.longest as f64 / 1e3,
            self.past(25_000),
            self.past(50_000),
            self.past(100_000)
        )
    }
}

/// Run a future with each poll's own cpu counted
///
/// # Arguments
///
/// * `future` - The future
/// * `spread` - Where each poll is counted
async fn timed<T>(future: impl std::future::Future<Output = T>, spread: Rc<std::cell::RefCell<Spread>>) -> T {
    // each poll counted once its own cpu is read, so the count is never inside what it times
    CountedCpu::new(Box::pin(future), move |time: PollTime| spread.borrow_mut().add(time.cpu_ns)).await
}

/// A control beside the index: a stretch of fixed arithmetic, about the index's step, its own cpu counted,
/// then a yield, until told to stop; what it is counted past its work is what the host adds to a stretch
/// that allocates nothing and does no I/O
///
/// # Arguments
///
/// * `spins` - The multiplies a stretch takes
/// * `stop` - Whether to stop
/// * `spread` - Where each stretch is counted
async fn control(spins: u64, stop: Rc<Cell<bool>>, spread: Rc<std::cell::RefCell<Spread>>) {
    while !stop.get() {
        // the work, each multiply kept from the compiler's folding
        let before = thread_cpu_ns().unwrap_or(0);
        let mut acc = before;
        for at in 0..spins {
            acc = std::hint::black_box(acc.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(at));
        }
        let cpu = thread_cpu_ns().unwrap_or(0).saturating_sub(before);
        spread.borrow_mut().add(cpu);
        glommio::executor().yield_now().await;
    }
}

/// The multiplies a control stretch takes for the step's length on this host, the fastest of five samples
fn control_spins() -> u64 {
    // a long sample's cost, its fastest of five
    let mut fastest = u64::MAX;
    for _ in 0..5 {
        let before = thread_cpu_ns().unwrap_or(0);
        let mut acc = before;
        for at in 0..1_000_000u64 {
            acc = std::hint::black_box(acc.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(at));
        }
        fastest = fastest.min(thread_cpu_ns().unwrap_or(0).saturating_sub(before));
    }
    let step = u64::try_from(STEP.as_nanos()).unwrap_or(u64::MAX);
    (step.saturating_mul(1_000_000) / fastest.max(1)).max(1)
}

/// What a commit and a merge of a million entries hold their shard for, each poll's own cpu, beside a
/// control task of fixed work as long as a step polled in turn with them, which counts what the host adds
/// ([O196](../../../../../../../docs/src/appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)).
/// Run in release, alone on a core, its files where `SHOAL_ORDER_INDEX_DIR` names, a filesystem a node's map
/// root would be on (the repository's own btrfs closes a file far more dearly than XFS):
/// `SHOAL_ORDER_INDEX_DIR=/optane/f162 taskset -c 12 cargo test --release -p shoal-core --lib --
/// --ignored --nocapture the_longest_poll_of_a_merge`
#[test]
#[ignore = "a timing, run in release alone on a core"]
fn the_longest_poll_of_a_merge_of_a_million_entries() {
    let dir = match std::env::var_os("SHOAL_ORDER_INDEX_DIR") {
        Some(base) => TempDir::new_in(base).expect("a temp dir where SHOAL_ORDER_INDEX_DIR names"),
        None => test_dir(),
    };
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // a warm-up commit, as a node's first commit is long before anything is measured: the executor's
        // first stream writer maps its buffers in a poll of its own
        for at in 0..1_000u64 {
            index.put(&key(1_000_000 + at, 0), at, &[7; 8], 0).expect("a put");
        }
        index.commit(Through::Generation(0)).await.expect("a warm-up commit");
        // the control, polled in turn with the index's commits and merge
        let spins = control_spins();
        let stop = Rc::new(Cell::new(false));
        let stretches = Rc::new(std::cell::RefCell::new(Spread::new()));
        let beside = glommio::spawn_local(control(spins, stop.clone(), stretches.clone()));
        let polls = Rc::new(std::cell::RefCell::new(Spread::new()));
        // four commits of 250,000 entries each, X21's row shape: a u64 placing, a u32 ordering, an f64 covered
        for generation in 1..=4u64 {
            for at in 0..250_000u64 {
                index.put(&key(at % 50_000, (at / 50_000) as u32 * 4 + generation as u32), at, &[7; 8], generation).expect("a put");
            }
            let commit = Rc::new(std::cell::RefCell::new(Spread::new()));
            let report = timed(index.commit(Through::Generation(generation)), commit.clone()).await.expect("a commit");
            let commit = commit.borrow();
            println!(
                "\ncommit {generation}: {} entries, {} bytes, {:.1} ms, {:.0} ns of cpu an entry\n  polls: {}",
                report.entries,
                report.bytes,
                report.wall_ns as f64 / 1e6,
                commit.sum as f64 / report.entries as f64,
                commit.line()
            );
            let mut all = polls.borrow_mut();
            for (at, count) in commit.buckets.iter().enumerate() {
                all.buckets[at] += count;
            }
            all.count += commit.count;
            all.sum += commit.sum;
            all.longest = all.longest.max(commit.longest);
        }
        let merge = Rc::new(std::cell::RefCell::new(Spread::new()));
        let merged = timed(index.merge_due(), merge.clone()).await.expect("a merge").expect("four of a level are due");
        {
            let merge = merge.borrow();
            println!(
                "merge: {} entries into {} bytes in {:.1} ms, {:.0} ns of cpu an entry rewritten\n  polls: {}",
                merged.merged,
                merged.bytes,
                merged.wall_ns as f64 / 1e6,
                merge.sum as f64 / merged.merged as f64,
                merge.line()
            );
            let mut all = polls.borrow_mut();
            for (at, count) in merge.buckets.iter().enumerate() {
                all.buckets[at] += count;
            }
            all.count += merge.count;
            all.sum += merge.sum;
            all.longest = all.longest.max(merge.longest);
        }
        stop.set(true);
        beside.await;
        // what a put costs an apply, the entries of one more generation timed together
        let started = std::time::Instant::now();
        for at in 0..250_000u64 {
            index.put(&key(at % 50_000, (at / 50_000) as u32 * 4 + 1_000), at, &[7; 8], 5).expect("a put");
        }
        println!("put: {:.0} ns an entry by the wall", started.elapsed().as_nanos() as f64 / 250_000.0);
        let all = polls.borrow().clone();
        let control = stretches.borrow().clone();
        println!("\nevery commit and merge poll: {}", all.line());
        println!("the control ({spins} multiplies): {}", control.line());
        println!("the costs learned: {:?}", index.step_costs());
        index.close().await.expect("a close");
        // a step holds its length: its median within half a microsecond of it, its tail within the control's
        let step = u64::try_from(STEP.as_nanos()).unwrap_or(u64::MAX);
        assert!(all.quantile(0.5) <= step + 500, "a poll's median {} ns, past the step", all.quantile(0.5));
        assert!(
            all.quantile(0.99) <= control.quantile(0.99),
            "a poll's 99th percentile {} ns, past the control's {}",
            all.quantile(0.99),
            control.quantile(0.99)
        );
        assert!(all.longest < 100_000, "a poll held its thread {} µs", all.longest / 1000);
    });
}

/// An encoding in a tablet of the test's choosing, a placement value and a day after its two bytes
///
/// # Arguments
///
/// * `tablet` - The tablet
/// * `value` - The placement value
/// * `day` - The order position
fn key_in(tablet: u16, value: u64, day: u32) -> Vec<u8> {
    let mut key = tablet.to_be_bytes().to_vec();
    key.extend_from_slice(&value.to_be_bytes());
    key.extend_from_slice(&day.to_be_bytes());
    key
}

/// A tablet's marks survive the index's reopen until they are cleared, and a file of them that does not
/// check refuses the open (F165)
#[test]
fn a_tablets_marks_survive_a_reopen_until_cleared() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        // an index never committed opens fresh, with nothing marked
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        assert!(index.opened_fresh());
        assert!(index.pending().is_empty());
        index.mark_pending(&[3, 4095]).await.expect("marks");
        index.mark_pending(&[0, 3]).await.expect("more marks");
        assert!(index.is_pending(4095) && index.is_pending(0) && !index.is_pending(5));
        index.put(&key_in(3, 1, 1), 1, &[], 1).expect("a put");
        index.commit(Through::All).await.expect("a commit");
        index.close().await.expect("a close");
        // opened again: its manifest found, its marks kept
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index reopened");
        assert!(!index.opened_fresh());
        assert_eq!(index.pending(), vec![0, 3, 4095]);
        index.clear_pending(&[0, 3, 4095]).await.expect("cleared");
        index.close().await.expect("a close");
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index reopened");
        assert!(index.pending().is_empty());
        assert!(!maps.join("Shard-0.order-pending").exists(), "no marks is no file");
        // a mark's file whose byte is flipped refuses the open by name
        index.mark_pending(&[9]).await.expect("a mark");
        index.close().await.expect("a close");
        let path = maps.join("Shard-0.order-pending");
        let mut bytes = std::fs::read(&path).expect("the marks");
        bytes[100] ^= 1;
        std::fs::write(&path, bytes).expect("written");
        assert!(OrderIndex::open(&maps, "Shard-0").await.is_err(), "a flipped mark was read");
        // and every file an index keeps is named for its removal
        let files = OrderIndex::files(&maps, "Shard-0");
        assert!(files.iter().any(|file| file.ends_with("Shard-0.order-pending")), "{files:?}");
        assert!(files.iter().any(|file| file.ends_with("Shard-0.order-manifest")), "{files:?}");
        assert!(OrderIndex::files(&maps, "Shard-1").is_empty());
    });
}

/// A reconcile makes a tablet's entries what its archives make them, every entry put, removed or
/// corrected and none of another tablet touched, durably, and a write after it outranks what it put
/// (F165)
#[test]
fn a_reconcile_makes_its_tablets_what_their_archives_hold() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // tablet 5 holds days 0..100 of value 1 across a run and the delta; tablet 6 days of value 2
        for day in 0..100u32 {
            index.put(&key_in(5, 1, day), u64::from(day), &[1], 1 + u64::from(day / 50)).expect("a put");
            index.put(&key_in(6, 2, day), 1000 + u64::from(day), &[2], 1).expect("a put");
            if day == 49 {
                index.commit(Through::Generation(1)).await.expect("a commit");
            }
        }
        // what tablet 5's archives hold: the even days, day 10 with another cover and day 20 another
        // identity, and days 100..120 the index never had
        let mut expected: Vec<(Vec<u8>, u64, Vec<u8>)> = (0..100u32)
            .filter(|day| day % 2 == 0)
            .map(|day| {
                let cover = if day == 10 { vec![9] } else { vec![1] };
                let id = if day == 20 { 777 } else { u64::from(day) };
                (key_in(5, 1, day), id, cover)
            })
            .collect();
        expected.extend((100..120u32).map(|day| (key_in(5, 1, day), u64::from(day), vec![1])));
        expected.reverse();
        let (put, removed) = index.reconcile(&[5], expected.clone()).await.expect("a reconcile");
        assert_eq!((put, removed), (22, 50));
        expected.sort();
        let mut tablet5 = whole(&index, &key_in(5, 0, 0), &key_in(6, 0, 0), 1000).await;
        tablet5.sort();
        assert_eq!(tablet5, expected);
        // tablet 6 untouched, and the reconcile made again changes nothing
        assert_eq!(whole(&index, &key_in(6, 0, 0), &key_in(7, 0, 0), 1000).await.len(), 100);
        assert_eq!(index.reconcile(&[5], expected.clone()).await.expect("again"), (0, 0));
        // a write of the next generation outranks what the reconcile put, committed or not
        index.remove(&key_in(5, 1, 0), 2).expect("a removal");
        index.put(&key_in(5, 1, 2), 2, &[3], 2).expect("a put");
        let after = whole(&index, &key_in(5, 1, 0), &key_in(5, 1, 3), 10).await;
        assert_eq!(after, vec![(key_in(5, 1, 2), 2, vec![3])]);
        index.commit(Through::All).await.expect("a commit");
        index.close().await.expect("a close");
        // and all of it survives a reopen
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index reopened");
        assert_eq!(whole(&index, &key_in(5, 1, 0), &key_in(5, 1, 3), 10).await, after);
        assert_eq!(whole(&index, &key_in(5, 0, 0), &key_in(6, 0, 0), 1000).await.len(), expected.len() - 1);
        let stats = index.stats();
        assert_eq!((stats.reconciled_tablets, stats.reconciled_entries), (0, 0), "counted since the open");
    });
}

/// A snapshot of a tablet's entries reads them as they stood when it was taken, every one however many
/// removals lie between, whatever a commit or a merge does after (F165)
#[test]
fn a_snapshot_reads_its_entries_as_they_stood() {
    let dir = test_dir();
    let maps = dir.path().to_path_buf();
    LocalExecutor::default().run(async move {
        let index = OrderIndex::open(&maps, "Shard-0").await.expect("an index");
        // three thousand days, every other one removed, committed in parts
        for day in 0..3000u32 {
            index.put(&key_in(9, 4, day), u64::from(day), &[], 1).expect("a put");
        }
        index.commit(Through::All).await.expect("a commit");
        for day in (0..3000u32).filter(|day| day % 2 == 1) {
            index.remove(&key_in(9, 4, day), 2).expect("a removal");
        }
        let mut read = RangeRead::default();
        let pinned = index.snapshot(&9u16.to_be_bytes(), &10u16.to_be_bytes(), &mut read).expect("a snapshot");
        // changes after it are not in it
        index.put(&key_in(9, 4, 1), 1, &[], 3).expect("a put");
        index.commit(Through::All).await.expect("a commit");
        while index.merge_due().await.expect("a merge").is_some() {}
        index.read_snapshot(pinned, &9u16.to_be_bytes(), &10u16.to_be_bytes(), &mut read).await.expect("its read");
        let days: Vec<u64> = (0..read.len()).map(|at| read.id(at)).collect();
        assert_eq!(days, (0..3000u64).filter(|day| day % 2 == 0).collect::<Vec<_>>());
        assert!(read.resume().is_none());
    });
}
