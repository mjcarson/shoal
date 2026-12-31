//! X24's holder in process, driven through the writer's lanes
//!
//! Each test runs a holder on an executor of its own, on a fresh directory under the target's
//! scratch space ([`common`]), and removes the directory once every apply has settled. The
//! acceptance test runs over mutual kTLS with an authority and two leaves minted by rcgen, at X24's
//! geometry and at X25's two others; the rest over plain TCP.

mod common;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use common::{certificates, fresh_dir, settled, start_at};
use shoal_spike_lane::bytes::{fill_blocks, make_block, mix};
use shoal_spike_lane::holder::{self, Geometry, InPlaceSync};
use shoal_spike_lane::lane::{LaneTls, Pool};
use shoal_spike_lane::list::{self, ListConf};
use shoal_spike_lane::wire::{made_write_frame, Kind, Label, ReadHead, WriteHead, BLOCKS, FUA};

/// The journal every test's holder runs with: small enough that 32 lanes of writes wrap it and wait
const RING: u64 = 2 << 20;

/// The volume every test writes
const VOLUME: u64 = 1;

/// The writer number every test's writes carry
const WRITER: u64 = 7;

/// The acceptance test's writes, a holder
const WRITES: u64 = 2048;

/// The acceptance test's lanes and tasks: depth 32
const DEPTH: usize = 32;

/// The stripes the acceptance test's writes land in
const STRIPES: u64 = 8;

/// The acceptance test's flush, every this many writes
const FLUSH_EVERY: u64 = 64;

/// A holder over plain TCP with one lane to it, applying `each`, at X24's geometry
///
/// # Arguments
///
/// * `name` - What the test calls its directory
async fn plain(name: &str) -> (PathBuf, Arc<Pool>) {
    plain_at(name, Geometry::OneMib4k).await
}

/// A holder over plain TCP with one lane to it, applying `each`, at a geometry
///
/// # Arguments
///
/// * `name` - What the test calls its directory
/// * `geometry` - How it cuts every stripe
async fn plain_at(name: &str, geometry: Geometry) -> (PathBuf, Arc<Pool>) {
    let dir = fresh_dir(name);
    let addr = start_at(&dir, RING, InPlaceSync::Each, None, geometry);
    let pool = Pool::open("holder", addr, 1, None).await.expect("a lane opens");
    (dir, Arc::new(pool))
}

/// Wait for every apply, then remove the holder's directory
///
/// # Arguments
///
/// * `dir` - The holder's directory
/// * `pool` - The lanes to it
async fn finish(dir: &Path, pool: &Arc<Pool>) {
    // nothing writes into the directory once nothing is pending
    settled(pool).await;
    std::fs::remove_dir_all(dir).expect("the holder's directory is removed");
}

/// Read every block of every stripe written and check it against the highest label answered for it
///
/// # Arguments
///
/// * `pool` - The lanes to the holder
/// * `geometry` - The holder's geometry
/// * `answered` - The highest label answered for each written block, by stripe and block
/// * `when` - When this read is, for the messages
async fn reads_match(pool: &Arc<Pool>, geometry: Geometry, answered: &HashMap<(u64, u32), Label>, when: &str) {
    for stripe in 0..STRIPES {
        // a whole stripe, in reads of at most a run's blocks
        let mut blocks = Vec::new();
        for first in (0..geometry.stripe_blocks()).step_by(BLOCKS as usize) {
            let piece = pool
                .read(&ReadHead::new(VOLUME, stripe, first, BLOCKS))
                .await
                .expect("a stripe is read");
            blocks.extend(piece);
        }
        assert_eq!(blocks.len(), geometry.stripe_blocks() as usize);
        for (block, (label, bytes)) in blocks.iter().enumerate() {
            let block = block as u32;
            let expected = answered.get(&(stripe, block)).copied().unwrap_or(Label::NONE);
            assert_eq!(*label, expected, "stripe {stripe} block {block} {when}");
            if expected.is_none() {
                assert!(bytes.iter().all(|byte| *byte == 0), "stripe {stripe} block {block} is zeros {when}");
            } else {
                assert!(
                    *bytes == make_block(VOLUME, stripe, expected, block),
                    "stripe {stripe} block {block} holds {expected}'s bytes {when}"
                );
            }
        }
    }
}

/// The acceptance test's run on one holder: writes from 32 tasks, read back twice
///
/// # Arguments
///
/// * `in_place` - How the holder's applies are made durable
/// * `geometry` - How the holder cuts every stripe
async fn writes_read_back(in_place: InPlaceSync, geometry: Geometry) {
    // a holder over mutual kTLS, and a lane a task to it
    let dir = fresh_dir(&format!("accept-{}-{geometry}", in_place.name()));
    let certificates =
        certificates(&fresh_dir(&format!("certs-{}-{geometry}", in_place.name())), &["holder", "writer"]);
    let addr = start_at(&dir, RING, in_place, Some(certificates.leaf("holder")), geometry);
    let tls = LaneTls::load(&certificates.leaf("writer")).expect("the writer's tls");
    let pool = Arc::new(Pool::open("holder", addr, DEPTH, Some(&tls)).await.expect("the lanes open"));
    // the write numbers, the highest label answered for each block, and the blocks sent
    let next = Arc::new(AtomicU64::new(1));
    let answered = Arc::new(Mutex::new(HashMap::<(u64, u32), Label>::new()));
    let sent = Arc::new(AtomicU64::new(0));
    let tasks: Vec<_> = (0..DEPTH)
        .map(|_| {
            let (pool, next, answered, sent) = (pool.clone(), next.clone(), answered.clone(), sent.clone());
            tokio::spawn(async move {
                loop {
                    // the next write number, until every write is sent
                    let write = next.fetch_add(1, Ordering::Relaxed);
                    if write > WRITES {
                        break;
                    }
                    // its stripe, blocks and place from its number alone; every other one FUA
                    let draw = mix(write ^ 0x5EED);
                    let stripe = draw % STRIPES;
                    let blocks = 1 + ((draw >> 8) as u32 % 16);
                    let first = (draw >> 16) as u32 % (geometry.stripe_blocks() - blocks + 1);
                    let label = Label::new(WRITER, write);
                    let mut head = WriteHead::new(VOLUME, stripe, first, blocks, label);
                    if write % 2 == 0 {
                        head.flags = FUA;
                    }
                    pool.call(&made_write_frame(&head), Kind::Written)
                        .await
                        .expect("a write is answered");
                    sent.fetch_add(u64::from(blocks), Ordering::Relaxed);
                    // once answered, the label each block must read back at least
                    {
                        let mut answered = answered.lock().expect("not poisoned");
                        for block in first..first + blocks {
                            let held = answered.entry((stripe, block)).or_insert(label);
                            *held = (*held).max(label);
                        }
                    }
                    if write % FLUSH_EVERY == 0 {
                        pool.flush().await.expect("a flush is answered");
                    }
                }
            })
        })
        .collect();
    for task in tasks {
        task.await.expect("a writing task ends");
    }
    let answered = answered.lock().expect("not poisoned").clone();
    // every block read back once every write is answered, whatever the applier has done
    reads_match(&pool, geometry, &answered, "once every write is answered").await;
    // and again once every record is applied and synced
    let stats = settled(&pool).await;
    reads_match(&pool, geometry, &answered, "once every apply is synced").await;
    eprintln!("{} {geometry} holder after {WRITES} writes at depth {DEPTH}: {stats:?}", in_place.name());
    // what the holder did: every write journalled, applied and its chunk made once
    let stripes: HashSet<u64> = answered.keys().map(|(stripe, _)| *stripe).collect();
    assert_eq!(stats.writes, WRITES);
    assert_eq!(stats.fua_writes, WRITES / 2);
    assert_eq!(stats.records_applied, WRITES);
    assert_eq!(stats.chunks_made, stripes.len() as u64);
    assert_eq!(stats.blocks_laid + stats.blocks_skipped, sent.load(Ordering::Relaxed));
    assert_eq!(stats.flushes, WRITES / FLUSH_EVERY);
    assert!(stats.ring_waits > 0, "a ring of {RING} bytes under {DEPTH} lanes wrapped and waited");
    assert!(stats.ring_high_water <= RING);
    assert_eq!(stats.ktls, 1, "the lanes are kTLS");
    // its geometry, and units read before a write only where a unit is wider than a block
    let (stripe_blocks, unit_blocks) = (u64::from(geometry.stripe_blocks()), u64::from(geometry.unit_blocks()));
    assert_eq!((stats.stripe_blocks, stats.unit_blocks), (stripe_blocks, unit_blocks));
    if geometry.unit_blocks() == 1 {
        assert_eq!((stats.apply_reads, stats.apply_read_bytes), (0, 0));
    } else {
        assert!(stats.apply_reads > 0, "writes of 1 to 16 blocks lay into units they do not fill");
        assert_eq!(stats.apply_read_bytes, stats.apply_reads * geometry.unit_bytes());
    }
    assert_eq!(stats.read_retries, 0, "no read raced an apply into another checksum");
    // and its applies made durable the way it was asked
    match in_place {
        InPlaceSync::Each => {
            assert!(stats.chunk_syncs > 0);
            assert_eq!((stats.in_place_syncs, stats.batched), (0, 0));
        }
        InPlaceSync::Batch => {
            assert!(stats.in_place_syncs > 0);
            assert_eq!((stats.chunk_syncs, stats.batched), (0, 1));
        }
    }
    std::fs::remove_dir_all(&dir).expect("the holder's directory is removed");
    std::fs::remove_dir_all(&certificates.dir).expect("the certificates are removed");
}

/// Every write answered reads back with the bytes that were sent and the highest label answered,
/// once answered and once applied, over kTLS at depth 32, under both ways of making applies durable
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_answered_reads_back_with_the_bytes_that_were_sent() {
    for in_place in [InPlaceSync::Each, InPlaceSync::Batch] {
        writes_read_back(in_place, Geometry::OneMib4k).await;
    }
}

/// The same at X25's two other geometries: 4 MiB stripes of 64 KiB units, whose applies read the
/// rest of each unit they lay a block into, and of 4 KiB units, seven entry blocks a chunk
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_geometrys_writes_read_back_with_the_bytes_that_were_sent() {
    for geometry in [Geometry::FourMib64k, Geometry::FourMib4k] {
        writes_read_back(InPlaceSync::Each, geometry).await;
    }
}

/// A block laid into a 64 KiB unit leaves the unit's other blocks as they were: an apply reads the
/// unit first when another of its blocks was written and checksums it whole, a unit laid whole or
/// never written is not read, and a read verifies whole units
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_into_a_64k_unit_keeps_its_neighbours() {
    let (dir, pool) = plain_at("unit-neighbours", Geometry::FourMib64k).await;
    // blocks 0 and 1 of unit 0, each applied before the next: the first into zeros, read by nothing,
    // the second reading the unit block 0 is in
    let (first, second, whole) = (Label::new(WRITER, 1), Label::new(WRITER, 2), Label::new(WRITER, 3));
    for (block, label) in [(0, first), (1, second)] {
        pool.call(&made_write_frame(&WriteHead::new(VOLUME, 0, block, 1, label)), Kind::Written)
            .await
            .expect("a write is answered");
        settled(&pool).await;
    }
    // unit 1 laid whole by one write, which reads nothing first
    pool.call(&made_write_frame(&WriteHead::new(VOLUME, 0, 16, 16, whole)), Kind::Written)
        .await
        .expect("a write is answered");
    let applied = settled(&pool).await;
    assert_eq!((applied.apply_reads, applied.apply_read_bytes), (1, 65_536));
    assert_eq!((applied.blocks_laid, applied.blocks_skipped), (18, 0));
    // each block its own label and bytes, the unit's other blocks absent and zeros
    let blocks = pool.read(&ReadHead::new(VOLUME, 0, 0, 32)).await.expect("the blocks are read");
    for (block, (label, bytes)) in blocks.iter().enumerate() {
        let want = match block {
            0 => first,
            1 => second,
            16..=31 => whole,
            _ => Label::NONE,
        };
        assert_eq!(*label, want, "block {block}");
        if want.is_none() {
            assert!(bytes.iter().all(|byte| *byte == 0), "block {block} is zeros");
        } else {
            assert!(*bytes == make_block(VOLUME, 0, want, block as u32), "block {block} holds {want}'s bytes");
        }
    }
    // the two units read whole in one device read, each verified once, no retry
    let read = pool.stats().await.expect("the holder's counters").since(&applied);
    assert_eq!((read.device_reads, read.device_read_bytes, read.read_retries), (1, 2 * 65_536, 0));
    assert_eq!((read.read_chunk, read.read_zeros), (18, 14));
    finish(&dir, &pool).await;
}

/// A holder refuses a write or a read past its own stripe that the wire lets through, by name
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_holder_refuses_a_run_past_its_stripe() {
    let (dir, pool) = plain("past-stripe").await;
    // a read from block 256 of a 1 MiB stripe is answered with why, and the lane goes on
    let read = pool.read(&ReadHead::new(VOLUME, 0, BLOCKS, 1)).await;
    let error = read.err().expect("the read is refused");
    assert!(format!("{error:#}").contains("run past a 1m4k stripe"), "{error:#}");
    assert_eq!(pool.stats().await.expect("the lane still serves").reads, 0);
    // a write there is refused with why, and nothing journalled
    let head = WriteHead::new(VOLUME, 0, 250, 7, Label::new(WRITER, 1));
    let refused = pool.call(&made_write_frame(&head), Kind::Written).await;
    let error = refused.err().expect("the write is refused");
    assert!(format!("{error:#}").contains("run past a 1m4k stripe"), "{error:#}");
    std::fs::remove_dir_all(&dir).expect("the holder's directory is removed");
}

/// A listing of a holder's chunks at its geometry finds every chunk it made and every block it
/// laid, and at any other geometry refuses every chunk
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listing_counts_what_the_holder_made() {
    for geometry in Geometry::ALL {
        let (dir, pool) = plain_at(&format!("list-{geometry}"), geometry).await;
        // 64 writes of one to four blocks over five stripes, every one applied
        let mut written = HashMap::<(u64, u32), Label>::new();
        for write in 1..=64u64 {
            let draw = mix(write ^ 0x115);
            let stripe = draw % 5;
            let blocks = 1 + ((draw >> 8) as u32 % 4);
            let first = (draw >> 16) as u32 % (geometry.stripe_blocks() - blocks + 1);
            let label = Label::new(WRITER, write);
            pool.call(&made_write_frame(&WriteHead::new(VOLUME, stripe, first, blocks, label)), Kind::Written)
                .await
                .expect("a write is answered");
            for block in first..first + blocks {
                let held = written.entry((stripe, block)).or_insert(label);
                *held = (*held).max(label);
            }
        }
        let stats = settled(&pool).await;
        // the listing at the holder's geometry: every chunk, every labelled block, the highest label
        let conf = ListConf {
            dir: dir.join("chunks"),
            geometry,
            depth: 4,
            cpu: None,
            io_memory: 1 << 20,
        };
        let listed = {
            let conf = conf.clone();
            tokio::task::spawn_blocking(move || list::run(&conf)).await.expect("joined").expect("a listing")
        };
        assert_eq!((listed.stripes, listed.refused), (stats.chunks_made, 0), "{geometry}");
        assert_eq!(listed.labelled_blocks, written.len() as u64, "{geometry}");
        let highest = written.values().max().copied().expect("a write");
        assert_eq!(listed.highest_label, highest.to_string(), "{geometry}");
        assert_eq!(listed.bytes_read, listed.stripes * geometry.units_at());
        assert_eq!(listed.file_bytes, listed.stripes * geometry.chunk_len());
        assert!(listed.secs > 0.0 && listed.secs_a_tib > 0.0 && listed.allocated_bytes > 0);
        // at any other geometry, every chunk refused
        let other = Geometry::ALL.into_iter().find(|other| *other != geometry).expect("another");
        let refused = tokio::task::spawn_blocking(move || list::run(&ListConf { geometry: other, ..conf }))
            .await
            .expect("joined")
            .expect("a listing");
        assert_eq!((refused.stripes, refused.refused), (0, stats.chunks_made), "{geometry} read as {other}");
        finish(&dir, &pool).await;
    }
}

/// A write sent after a higher-labelled write to the same block never lays over it, before or after
/// the apply
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_writes_leave_the_higher_label() {
    let (dir, pool) = plain("overlap").await;
    // 7.2 sent and answered before 7.1, on one lane, to block 9 of stripe 0
    let higher = Label::new(WRITER, 2);
    for label in [higher, Label::new(WRITER, 1)] {
        let head = WriteHead::new(VOLUME, 0, 9, 1, label);
        pool.call(&made_write_frame(&head), Kind::Written)
            .await
            .expect("a write is answered");
    }
    // the block reads 7.2 at once, and again once both records are applied
    let read = ReadHead::new(VOLUME, 0, 9, 1);
    for when in ["at once", "once applied"] {
        if when == "once applied" {
            settled(&pool).await;
        }
        let blocks = pool.read(&read).await.expect("the block is read");
        assert_eq!(blocks[0].0, higher, "{when}");
        assert!(blocks[0].1 == make_block(VOLUME, 0, higher, 9), "7.2's bytes {when}");
    }
    // the lower record's block was carried and never laid
    let stats = pool.stats().await.expect("the holder's counters");
    assert_eq!((stats.records_applied, stats.blocks_laid, stats.blocks_skipped), (2, 1, 1));
    finish(&dir, &pool).await;
}

/// A write-back write is answered with no sync of the journal, and a flush syncs it
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_back_write_waits_for_no_sync_and_a_flush_syncs_it() {
    let (dir, pool) = plain("write-back").await;
    // a write-back write of four blocks, answered with nothing synced
    let head = WriteHead::new(VOLUME, 2, 0, 4, Label::new(WRITER, 1));
    pool.call(&made_write_frame(&head), Kind::Written)
        .await
        .expect("a write is answered");
    let written = pool.stats().await.expect("the holder's counters");
    assert_eq!((written.writes, written.fua_writes), (1, 0));
    assert_eq!((written.journal_syncs, written.journal_synced), (0, 0), "nothing synced the journal");
    assert_eq!(written.ktls, 0, "plain TCP");
    // a flush is one sync of the journal, covering the write
    pool.flush().await.expect("a flush is answered");
    let flushed = pool.stats().await.expect("the holder's counters");
    assert_eq!((flushed.flushes, flushed.journal_syncs, flushed.journal_synced), (1, 1, 1));
    // and the write reads back
    let blocks = pool.read(&ReadHead::new(VOLUME, 2, 0, 4)).await.expect("the blocks are read");
    for (block, (label, bytes)) in blocks.iter().enumerate() {
        assert_eq!(*label, head.label);
        assert!(*bytes == make_block(VOLUME, 2, head.label, block as u32));
    }
    finish(&dir, &pool).await;
}

/// A write marked FUA is answered only once the journal's sync covers it
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fua_write_is_answered_after_its_journal_syncs() {
    let (dir, pool) = plain("fua").await;
    // two blocks marked FUA, sent through the lane's write
    let head = WriteHead::new(VOLUME, 4, 100, 2, Label::new(WRITER, 1));
    let mut payload = vec![0u8; head.payload_len()];
    fill_blocks(VOLUME, 4, head.label, 100, &mut payload);
    pool.write(&head, &payload, true).await.expect("a FUA write is answered");
    // by its answer the committer has synced the journal once, for it
    let stats = pool.stats().await.expect("the holder's counters");
    assert_eq!((stats.writes, stats.fua_writes), (1, 1));
    assert_eq!((stats.journal_syncs, stats.journal_synced), (1, 1), "the write's sync came before its answer");
    // and the device's sync floor answers
    let probe = pool.probe(3).await.expect("a probe");
    assert!(probe.p50_ns > 0 && probe.max_ns >= probe.p50_ns, "{probe:?}");
    finish(&dir, &pool).await;
}

/// A block never written reads as zeros with label 0.0 and no device read, in a stripe with no chunk
/// and in one whose chunk holds another block
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unwritten_block_reads_as_zeros_without_a_device_read() {
    let (dir, pool) = plain("zeros").await;
    // a stripe no write has touched
    let blocks = pool.read(&ReadHead::new(VOLUME, 3, 0, 16)).await.expect("the blocks are read");
    for (label, bytes) in &blocks {
        assert_eq!(*label, Label::NONE);
        assert!(bytes.iter().all(|byte| *byte == 0));
    }
    let untouched = pool.stats().await.expect("the holder's counters");
    assert_eq!((untouched.device_reads, untouched.read_zeros), (0, 16));
    // a stripe whose chunk holds block 5 alone, applied and synced
    let label = Label::new(WRITER, 1);
    pool.call(&made_write_frame(&WriteHead::new(VOLUME, 0, 5, 1, label)), Kind::Written)
        .await
        .expect("a write is answered");
    settled(&pool).await;
    let blocks = pool.read(&ReadHead::new(VOLUME, 0, 0, 16)).await.expect("the blocks are read");
    for (block, (read, bytes)) in blocks.iter().enumerate() {
        if block == 5 {
            assert_eq!(*read, label);
            assert!(*bytes == make_block(VOLUME, 0, label, 5));
        } else {
            assert_eq!(*read, Label::NONE, "block {block}");
            assert!(bytes.iter().all(|byte| *byte == 0), "block {block}");
        }
    }
    // one device read, for block 5's unit, and fifteen more blocks answered as zeros
    let read = pool.stats().await.expect("the holder's counters").since(&untouched);
    assert_eq!((read.device_reads, read.read_chunk, read.read_zeros), (1, 1, 15));
    finish(&dir, &pool).await;
}

/// A holder refuses a directory that holds anything, and leaves what it holds untouched
#[test]
fn a_holder_refuses_a_directory_that_holds_anything() {
    let dir = fresh_dir("refuse");
    std::fs::create_dir_all(&dir).expect("a directory");
    std::fs::write(dir.join("kept"), b"kept").expect("a file in it");
    // refused before any executor starts
    let refused = holder::spawn(common::conf(&dir, RING, InPlaceSync::Each, None, Geometry::OneMib4k));
    let error = refused.err().expect("the directory is refused");
    assert!(format!("{error:#}").contains("holds something"), "{error:#}");
    // and nothing in it moved
    let names: Vec<_> = std::fs::read_dir(&dir)
        .expect("the directory is read")
        .map(|entry| entry.expect("an entry").file_name())
        .collect();
    assert_eq!(names, vec![std::ffi::OsString::from("kept")]);
    assert_eq!(std::fs::read(dir.join("kept")).expect("the file is read"), b"kept");
    std::fs::remove_dir_all(&dir).expect("the directory is removed");
}
