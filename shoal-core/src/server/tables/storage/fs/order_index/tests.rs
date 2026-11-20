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

use super::{OrderIndex, OrderRefusal, Probe, RangeRead, Through, MAX_COVER, MAX_KEY};
use crate::server::step_clock::CountedCpu;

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

/// Each poll's own cpu over a future, counted: how many polls, the longest and which one it was, and
/// how many passed 50 and 100 µs
#[derive(Debug, Default, Clone, Copy)]
struct Polls {
    /// Polls taken
    polls: u64,
    /// The longest's own cpu, nanoseconds
    longest: u64,
    /// Which poll it was
    longest_at: u64,
    /// Polls past 50 µs
    past_50: u64,
    /// Polls past 100 µs
    past_100: u64,
    /// Every poll's own cpu, nanoseconds
    cpu: u64,
}

/// Run a future with each poll's own cpu counted
///
/// # Arguments
///
/// * `future` - The future
async fn timed<T>(future: impl std::future::Future<Output = T>) -> (T, Polls) {
    // the counts beside the future, read once it ends
    let counts = Rc::new(Cell::new(Polls::default()));
    let held = counts.clone();
    let output = CountedCpu::new(Box::pin(future), move |cpu| {
        let mut polls = held.get();
        polls.polls += 1;
        if cpu > polls.longest {
            polls.longest = cpu;
            polls.longest_at = polls.polls;
        }
        polls.past_50 += u64::from(cpu > 50_000);
        polls.past_100 += u64::from(cpu > 100_000);
        polls.cpu += cpu;
        held.set(polls);
    })
    .await;
    (output, counts.get())
}

/// What a commit and a merge of a million entries hold their shard for, each poll's own cpu: run in
/// release, alone on a core, its files where `SHOAL_ORDER_INDEX_DIR` names, a filesystem a node's map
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
        // four commits of 250,000 entries each, X21's row shape: a u64 placing, a u32 ordering, an f64 covered
        let mut longest = 0u64;
        for generation in 1..=4u64 {
            for at in 0..250_000u64 {
                index.put(&key(at % 50_000, (at / 50_000) as u32 * 4 + generation as u32), at, &[7; 8], generation).expect("a put");
            }
            let (report, polls) = timed(index.commit(Through::Generation(generation))).await;
            let report = report.expect("a commit");
            println!(
                "\ncommit {generation}: {} entries, {} bytes, {:.1} ms, {:.0} ns of cpu an entry, {polls:?}",
                report.entries,
                report.bytes,
                report.wall_ns as f64 / 1e6,
                polls.cpu as f64 / report.entries as f64
            );
            longest = longest.max(polls.longest);
        }
        let (merged, polls) = timed(index.merge_due()).await;
        let merged = merged.expect("a merge").expect("four of a level are due");
        println!(
            "merge: {} entries into {} bytes in {:.1} ms, {:.0} ns of cpu an entry, {polls:?}",
            merged.merged,
            merged.bytes,
            merged.wall_ns as f64 / 1e6,
            polls.cpu as f64 / merged.merged as f64
        );
        longest = longest.max(polls.longest);
        // what a put costs an apply, the entries of one more generation timed together
        let started = std::time::Instant::now();
        for at in 0..250_000u64 {
            index.put(&key(at % 50_000, (at / 50_000) as u32 * 4 + 1_000), at, &[7; 8], 5).expect("a put");
        }
        println!("put: {:.0} ns an entry by the wall", started.elapsed().as_nanos() as f64 / 250_000.0);
        let ((), polls) = timed(async { index.close().await.expect("a close") }).await;
        println!("close: {polls:?}");
        assert!(longest < 100_000, "a poll held its thread {} µs", longest / 1000);
    });
}
