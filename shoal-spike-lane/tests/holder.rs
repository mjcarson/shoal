//! X24's holder in process, driven through the writer's lanes
//!
//! Each test runs a holder on an executor of its own, on a fresh directory under the target's
//! scratch space (`target/` takes direct I/O; a tmpfs scratchpad does not), with a small
//! `io_memory`, and removes the directory once every apply has settled. The acceptance test runs
//! over mutual kTLS with an authority and two leaves minted by rcgen; the rest over plain TCP.

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use shoal::shared::tls::PeerTlsOptions;
use shoal_spike_lane::bytes::{fill_blocks, make_block, mix};
use shoal_spike_lane::holder::{self, HolderConf, InPlaceSync};
use shoal_spike_lane::lane::{LaneTls, Pool};
use shoal_spike_lane::wire::{made_write_frame, HolderStats, Kind, Label, ReadHead, WriteHead, BLOCKS, FUA};

/// The journal every test's holder runs with: small enough that 32 lanes of writes wrap it and wait
const RING: u64 = 2 << 20;

/// The memory a test's executor registers for I/O buffers; past it, buffers come from the heap
const IO_MEMORY: usize = 1 << 20;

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

/// A directory under the target's scratch space no other run names, not yet made
///
/// # Arguments
///
/// * `name` - What the test calls it
fn fresh_dir(name: &str) -> PathBuf {
    // the process and the moment, so two runs or two tests never share one
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("after the epoch")
        .as_nanos();
    PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("x24-{name}-{}-{nanos}", std::process::id()))
}

/// A holder's configuration on a fresh directory at any free port
///
/// # Arguments
///
/// * `dir` - Its directory
/// * `in_place` - How its applies are made durable
/// * `tls` - Its TLS, or none for plain TCP
fn conf(dir: &Path, in_place: InPlaceSync, tls: Option<PeerTlsOptions>) -> HolderConf {
    HolderConf {
        listen: "127.0.0.1:0".parse().expect("an address"),
        dir: dir.to_path_buf(),
        cpu: None,
        ring_bytes: RING,
        io_memory: IO_MEMORY,
        in_place,
        tls,
    }
}

/// Start a holder in process, answering where it listens
///
/// # Arguments
///
/// * `dir` - Its directory
/// * `in_place` - How its applies are made durable
/// * `tls` - Its TLS, or none for plain TCP
fn start(dir: &Path, in_place: InPlaceSync, tls: Option<PeerTlsOptions>) -> SocketAddr {
    // its executor runs on until the test binary ends
    let (addr, _executor) = holder::spawn(conf(dir, in_place, tls)).expect("the holder starts");
    addr
}

/// A holder over plain TCP with one lane to it, applying `each`
///
/// # Arguments
///
/// * `name` - What the test calls its directory
async fn plain(name: &str) -> (PathBuf, Arc<Pool>) {
    let dir = fresh_dir(name);
    let addr = start(&dir, InPlaceSync::Each, None);
    let pool = Pool::open("holder", addr, 1, None).await.expect("a lane opens");
    (dir, Arc::new(pool))
}

/// The holder's counters once nothing is pending: every record applied and synced
///
/// # Arguments
///
/// * `pool` - The lanes to the holder
async fn settled(pool: &Arc<Pool>) -> HolderStats {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // asked again until the applier has caught up
        let stats = pool.stats().await.expect("the holder's counters");
        if stats.pending_now == 0 {
            return stats;
        }
        assert!(Instant::now() < deadline, "{} records still pending after a minute", stats.pending_now);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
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

/// The lanes' mutual TLS: an authority, and a leaf each for the holder and the writer
struct Certificates {
    /// Where the files are
    dir: PathBuf,
    /// The holder's leaf, key and authority
    holder: PeerTlsOptions,
    /// The writer's leaf, key and authority
    writer: PeerTlsOptions,
}

/// Mint an authority and two leaves for 127.0.0.1, written to a directory of their own
///
/// # Arguments
///
/// * `dir` - Where the files go, apart from any holder's directory
fn certificates(dir: &Path) -> Certificates {
    std::fs::create_dir_all(dir).expect("a directory for the certificates");
    // the authority both leaves chain to
    let ca_key = rcgen::KeyPair::generate().expect("an authority's key");
    let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("an authority's params");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).expect("an authority");
    let ca_path = dir.join("ca.pem");
    std::fs::write(&ca_path, ca.pem()).expect("the authority is written");
    // a leaf named for the loopback address a lane dials, signed by the authority
    let leaf = |name: &str| {
        let key = rcgen::KeyPair::generate().expect("a leaf's key");
        let params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string(), "localhost".to_string()])
            .expect("a leaf's params");
        let cert = params.signed_by(&key, &ca, &ca_key).expect("a leaf");
        let cert_path = dir.join(format!("{name}.pem"));
        let key_path = dir.join(format!("{name}-key.pem"));
        std::fs::write(&cert_path, cert.pem()).expect("the leaf is written");
        std::fs::write(&key_path, key.serialize_pem()).expect("the key is written");
        PeerTlsOptions {
            cert: cert_path,
            key: key_path,
            ca: ca_path.clone(),
            bind_identity: false,
        }
    };
    Certificates {
        dir: dir.to_path_buf(),
        holder: leaf("holder"),
        writer: leaf("writer"),
    }
}

/// Read every block of every stripe written and check it against the highest label answered for it
///
/// # Arguments
///
/// * `pool` - The lanes to the holder
/// * `answered` - The highest label answered for each written block, by stripe and block
/// * `when` - When this read is, for the messages
async fn reads_match(pool: &Arc<Pool>, answered: &HashMap<(u64, u32), Label>, when: &str) {
    for stripe in 0..STRIPES {
        // a whole stripe in one read
        let blocks = pool
            .read(&ReadHead::new(VOLUME, stripe, 0, BLOCKS))
            .await
            .expect("a stripe is read");
        assert_eq!(blocks.len(), BLOCKS as usize);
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
async fn writes_read_back(in_place: InPlaceSync) {
    // a holder over mutual kTLS, and a lane a task to it
    let dir = fresh_dir(&format!("accept-{}", in_place.name()));
    let certificates = certificates(&fresh_dir(&format!("certs-{}", in_place.name())));
    let addr = start(&dir, in_place, Some(certificates.holder.clone()));
    let tls = LaneTls::load(&certificates.writer).expect("the writer's tls");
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
                    let first = (draw >> 16) as u32 % (BLOCKS - blocks + 1);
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
    reads_match(&pool, &answered, "once every write is answered").await;
    // and again once every record is applied and synced
    let stats = settled(&pool).await;
    reads_match(&pool, &answered, "once every apply is synced").await;
    eprintln!("{} holder after {WRITES} writes at depth {DEPTH}: {stats:?}", in_place.name());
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
        writes_read_back(in_place).await;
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
    let refused = holder::spawn(conf(&dir, InPlaceSync::Each, None));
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
