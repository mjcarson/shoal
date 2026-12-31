//! X24's writer in process: both ways of sending against holders in process, and the forward
//!
//! Each test runs its holders on executors of their own, on fresh directories under the target's
//! scratch space ([`common`]), and removes them once every apply has settled. The acceptance test
//! runs the writer's library over mutual kTLS, a leaf each for six holders and the writer, so the
//! via holder's lanes to its peers are kTLS too; the rest drive the forward over plain TCP, and X25's
//! fill, random writes and reads at its two other geometries.

mod common;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use common::{certificates, fresh_dir, settled, start, start_at};
use shoal_spike_lane::bytes::{fill_blocks, make_block};
use shoal_spike_lane::holder::InPlaceSync;
use shoal_spike_lane::lane::{LaneTls, Pool};
use shoal_spike_lane::wire::{Geometry, Label, PositionStatus, ReadHead, WriteHead, BLOCK, BLOCKS, HEADER_LEN};
use shoal_spike_lane::writer::{self, HolderAddr, Mode, Op, Placing, Report, Sending, WriterConf};

/// The journal every test's holder runs with: room for every write in flight, so no write waits
const RING: u64 = 8 << 20;

/// The volume every test writes
const VOLUME: u64 = 1;

/// The writer number every test's writes carry
const WRITER: u64 = 7;

/// The acceptance test's writes
const WRITES: u64 = 512;

/// The acceptance test's blocks a write
const BLOCKS_A_WRITE: u32 = 4;

/// The stripes the acceptance test's writes land in
const STRIPES: u64 = 4;

/// The acceptance test's depth
const DEPTH: usize = 16;

/// The acceptance test's flush, every this many writes
const FLUSH_EVERY: u64 = 32;

/// Holders in process, each on a fresh directory
struct Holders {
    /// Their directories, removed at the end
    dirs: Vec<PathBuf>,
    /// Their names and addresses, as the writer names them
    named: Vec<HolderAddr>,
}

/// Start holders, applying `each`, a leaf each from `tls`
///
/// # Arguments
///
/// * `names` - Their names, which their directories and leaves are named by too
/// * `tls` - Each holder's TLS by its name, or none for plain TCP
fn holders(names: &[&str], tls: impl Fn(&str) -> Option<shoal::shared::tls::PeerTlsOptions>) -> Holders {
    let mut dirs = Vec::new();
    let mut named = Vec::new();
    for name in names {
        // a fresh directory, and the holder on it
        let dir = fresh_dir(&format!("writer-{name}"));
        let addr = start(&dir, RING, InPlaceSync::Each, tls(name));
        dirs.push(dir);
        named.push(HolderAddr {
            name: (*name).to_string(),
            addr,
        });
    }
    Holders { dirs, named }
}

/// Wait for every holder's applies, then remove its directory
///
/// # Arguments
///
/// * `holders` - The holders
/// * `pools` - A lane to each, in the same order
async fn finish(holders: &Holders, pools: &[Arc<Pool>]) {
    for (dir, pool) in holders.dirs.iter().zip(pools) {
        // nothing writes into the directory once nothing is pending
        settled(pool).await;
        std::fs::remove_dir_all(dir).expect("the holder's directory is removed");
    }
}

/// The acceptance test's writer: 512 writes of four blocks over four stripes at depth 16,
/// write-back with a flush every 32, through the first holder when forwarded
///
/// # Arguments
///
/// * `holders` - The holders
/// * `sending` - How a write reaches them
/// * `tls` - The writer's leaf
fn accept_conf(holders: &Holders, sending: Sending, tls: shoal::shared::tls::PeerTlsOptions) -> WriterConf {
    WriterConf {
        holders: holders.named.clone(),
        sending,
        via: 0,
        mode: Mode::Back,
        flush_every: FLUSH_EVERY,
        depth: DEPTH,
        writer_number: WRITER,
        seed: 0x5EED,
        volume: VOLUME,
        stripes: STRIPES,
        blocks: BLOCKS_A_WRITE,
        geometry: Geometry::OneMib4k,
        placing: Placing::Random,
        op: Op::Write,
        warmup: Duration::ZERO,
        window: Duration::from_secs(600),
        writes: Some(WRITES),
        read_back: true,
        iface: None,
        tls: Some(tls),
    }
}

/// A counter of a holder's part of a report
///
/// # Arguments
///
/// * `report` - The report
/// * `holder` - The holder's place in it
/// * `name` - The counter
fn counter(report: &Report, holder: usize, name: &str) -> u64 {
    report.holders[holder].stats.get(name).copied().unwrap_or_else(|| panic!("no counter {name}"))
}

/// The same writes fanned out to three holders and forwarded through the first of three others
/// leave every holder of both with the same labels and bytes, the run replayed from its numbers,
/// with every write journalled at every holder and every copy forwarded
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_ways_of_sending_leave_the_same_labels_at_every_holder() {
    // a leaf each for six holders and the writer, and two sets of three holders over kTLS
    let certs = certificates(
        &fresh_dir("writer-certs"),
        &["fan0", "fan1", "fan2", "fwd0", "fwd1", "fwd2", "writer"],
    );
    let fan = holders(&["fan0", "fan1", "fan2"], |name| Some(certs.leaf(name)));
    let forward = holders(&["fwd0", "fwd1", "fwd2"], |name| Some(certs.leaf(name)));
    // the same writer number and writes, sent both ways
    let fan_conf = accept_conf(&fan, Sending::Fan, certs.leaf("writer"));
    let fanned = writer::run(fan_conf.clone()).await.expect("the fan runs");
    eprintln!("{}", fanned.show());
    let forwarded = writer::run(accept_conf(&forward, Sending::Forward, certs.leaf("writer")))
        .await
        .expect("the forward runs");
    eprintln!("{}", forwarded.show());
    // each run took every write at every holder and read every block back as written
    for report in [&fanned, &forwarded] {
        assert!(report.passed(), "{}", report.show());
        assert_eq!((report.writes, report.completed, report.failures), (WRITES, WRITES, 0));
        assert_eq!(report.flushes, WRITES / FLUSH_EVERY);
        let read = report.read_back.as_ref().expect("read back");
        assert_eq!((read.holders, read.mismatches), (3, 0));
        assert_eq!(read.blocks, read.stripes * u64::from(BLOCKS) * 3);
    }
    assert_eq!(forwarded.via.as_deref(), Some("fwd0"));
    // every stripe read from all six holders: the same labels and bytes, the replay's
    let tls = LaneTls::load(&certs.leaf("writer")).expect("the writer's tls");
    let mut pools = Vec::new();
    for holder in fan.named.iter().chain(&forward.named) {
        let pool = Pool::open(&holder.name, holder.addr, 1, Some(&tls)).await.expect("a lane opens");
        pools.push(Arc::new(pool));
    }
    let expected = writer::expected(&fan_conf, WRITES);
    for stripe in 0..STRIPES {
        let mut first: Option<Vec<(Label, Vec<u8>)>> = None;
        for pool in &pools {
            let blocks = pool
                .read(&ReadHead::new(VOLUME, stripe, 0, BLOCKS))
                .await
                .expect("a stripe is read");
            for (block, (label, bytes)) in blocks.iter().enumerate() {
                let block = block as u32;
                let want = expected.get(&(stripe, block)).copied().unwrap_or(Label::NONE);
                assert_eq!(*label, want, "{} stripe {stripe} block {block}", pool.name);
                if want.is_none() {
                    assert!(bytes.iter().all(|byte| *byte == 0), "{} stripe {stripe} block {block}", pool.name);
                } else {
                    assert!(
                        *bytes == make_block(VOLUME, stripe, want, block),
                        "{} stripe {stripe} block {block} holds {want}'s bytes",
                        pool.name
                    );
                }
            }
            // and every holder holds what the first one read
            match &first {
                None => first = Some(blocks),
                Some(first) => assert!(*first == blocks, "{} stripe {stripe} matches the first holder", pool.name),
            }
        }
    }
    // every holder journalled every write and every flush, over kTLS
    for report in [&fanned, &forwarded] {
        for holder in 0..3 {
            assert_eq!(counter(report, holder, "writes"), WRITES, "{}", report.holders[holder].name);
            assert_eq!(counter(report, holder, "flushes"), WRITES / FLUSH_EVERY);
            assert_eq!(counter(report, holder, "ktls"), 1);
            assert_eq!(report.holders[holder].misses, 0);
        }
    }
    // the via holder forwarded each write to both peers, over lanes it opened; nothing else forwarded
    assert_eq!(forwarded.holders[0].position, 0);
    assert_eq!(counter(&forwarded, 0, "forwards"), WRITES);
    assert_eq!(counter(&forwarded, 0, "forward_copies"), 2 * WRITES);
    assert_eq!(counter(&forwarded, 0, "forward_misses"), 0);
    let frame = (HEADER_LEN + WriteHead::LEN) as u64 + u64::from(BLOCKS_A_WRITE) * BLOCK;
    assert_eq!(counter(&forwarded, 0, "forward_bytes"), 2 * WRITES * frame);
    let lanes = counter(&forwarded, 0, "peer_lanes");
    assert!((2..=2 * DEPTH as u64).contains(&lanes), "{lanes} lanes to two peers at depth {DEPTH}");
    for holder in 1..3 {
        assert_eq!(counter(&forwarded, holder, "forwards"), 0);
    }
    for holder in 0..3 {
        assert_eq!(counter(&fanned, holder, "forwards"), 0);
    }
    finish(&fan, &pools[..3]).await;
    finish(&forward, &pools[3..]).await;
    std::fs::remove_dir_all(&certs.dir).expect("the certificates are removed");
}

/// A writer over one holder at a geometry, over plain TCP: `writes` of `blocks` at `depth`,
/// write-through, read back after
///
/// # Arguments
///
/// * `holder` - The holder
/// * `geometry` - Its geometry
/// * `stripes` - The volume's stripes
/// * `writer_number` - The run's writer number
fn one_holder(holder: &HolderAddr, geometry: Geometry, stripes: u64, writer_number: u64) -> WriterConf {
    WriterConf {
        holders: vec![holder.clone()],
        sending: Sending::Fan,
        via: 0,
        mode: Mode::Through,
        flush_every: 0,
        depth: 8,
        writer_number,
        seed: 0x25,
        volume: VOLUME,
        stripes,
        blocks: 1,
        geometry,
        placing: Placing::Random,
        op: Op::Write,
        warmup: Duration::ZERO,
        window: Duration::from_secs(600),
        writes: Some(256),
        read_back: true,
        iface: None,
        tls: None,
    }
}

/// At X25's two other geometries a fill writes every block of a volume once, random writes then
/// read back over it, and reads of it each find a label and its bytes, the holder reading whole
/// units for them and, at 64 KiB units, before its applies
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_geometry_fills_writes_and_reads_back() {
    for geometry in [Geometry::FourMib64k, Geometry::FourMib4k] {
        // one holder at the geometry, and a volume of three stripes
        let set = {
            let dir = fresh_dir(&format!("writer-{geometry}"));
            let addr = start_at(&dir, RING, InPlaceSync::Each, None, geometry);
            Holders {
                dirs: vec![dir],
                named: vec![HolderAddr {
                    name: geometry.name().to_string(),
                    addr,
                }],
            }
        };
        let holder = &set.named[0];
        let stripes = 3;
        // the fill: whole runs in order, every block once, write-back, no unit read before its write
        let per_stripe = u64::from(geometry.stripe_blocks() / BLOCKS);
        let fill = WriterConf {
            placing: Placing::Fill,
            blocks: BLOCKS,
            mode: Mode::Back,
            depth: 4,
            writes: Some(stripes * per_stripe),
            ..one_holder(holder, geometry, stripes, WRITER)
        };
        let filled = writer::run(fill).await.expect("the fill runs");
        assert!(filled.passed(), "{}", filled.show());
        let read = filled.read_back.as_ref().expect("read back");
        assert_eq!(read.written, stripes * u64::from(geometry.stripe_blocks()), "every block once");
        assert_eq!(counter(&filled, 0, "apply_reads"), 0, "a fill lays whole units");
        assert_eq!(counter(&filled, 0, "chunks_made"), stripes);
        // random write-through writes of one block over it, a later writer, read back
        let random = writer::run(one_holder(holder, geometry, stripes, WRITER + 1)).await.expect("random writes run");
        assert!(random.passed(), "{}", random.show());
        assert_eq!((random.writes, random.failures), (256, 0));
        let reads = counter(&random, 0, "apply_reads");
        if geometry.unit_blocks() == 1 {
            assert_eq!(reads, 0, "{geometry} reads nothing before a write");
            assert_eq!(random.holders[0].device_read_bytes_per_byte, 0.0);
        } else {
            assert!(reads > 0, "{geometry} reads a unit before laying a block into it");
            assert_eq!(counter(&random, 0, "apply_read_bytes"), reads * geometry.unit_bytes());
        }
        // reads of the filled volume, each one block, each a label and its bytes
        let reading = WriterConf {
            op: Op::Read,
            read_back: false,
            ..one_holder(holder, geometry, stripes, WRITER + 2)
        };
        let reads = writer::run(reading).await.expect("the reads run");
        assert!(reads.passed(), "{}", reads.show());
        assert_eq!((reads.op, reads.completed, reads.failures), ("read", 256, 0));
        assert!(reads.read_back.is_none());
        assert_eq!(counter(&reads, 0, "reads"), 256);
        assert_eq!(counter(&reads, 0, "writes"), 0);
        // every read a whole unit from the chunk: sixteen blocks' bytes a block at 64 KiB units
        assert_eq!(counter(&reads, 0, "device_read_bytes"), 256 * geometry.unit_bytes());
        assert_eq!(reads.holders[0].device_read_bytes_per_byte, f64::from(geometry.unit_blocks()));
        let pools = lanes(&set).await;
        finish(&set, &pools).await;
    }
}

/// A writer told one geometry refuses holders that report another, before it sends anything
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_refuses_holders_of_another_geometry() {
    let set = holders(&["one-mib"], |_| None);
    let conf = one_holder(&set.named[0], Geometry::FourMib4k, 2, WRITER);
    let error = writer::run(conf).await.err().expect("the run is refused");
    assert!(format!("{error:#}").contains("not 4m4k's"), "{error:#}");
    let pools = lanes(&set).await;
    assert_eq!(pools[0].stats().await.expect("the holder's counters").writes, 0, "nothing was sent");
    finish(&set, &pools).await;
}

/// A forward's blocks, made from its stripe and label
///
/// # Arguments
///
/// * `head` - The write's head
fn payload(head: &WriteHead) -> Vec<u8> {
    let mut payload = vec![0u8; head.payload_len()];
    fill_blocks(head.volume, head.stripe, head.label, head.first, &mut payload);
    payload
}

/// A lane to each holder, over plain TCP
///
/// # Arguments
///
/// * `holders` - The holders
async fn lanes(holders: &Holders) -> Vec<Arc<Pool>> {
    let mut pools = Vec::new();
    for holder in &holders.named {
        let pool = Pool::open(&holder.name, holder.addr, 1, None).await.expect("a lane opens");
        pools.push(Arc::new(pool));
    }
    pools
}

/// A forwarded write marked FUA is answered only once every position's journal sync covers it,
/// and a write-back forward syncs none
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forwarded_write_through_write_is_fua_at_every_position() {
    let set = holders(&["via", "peer1", "peer2"], |_| None);
    let pools = lanes(&set).await;
    let peers: Vec<SocketAddr> = set.named[1..].iter().map(|holder| holder.addr).collect();
    // a write-through forward of two blocks, written at every position
    let head = WriteHead::new(VOLUME, 3, 10, 2, Label::new(WRITER, 1));
    let positions = pools[0].forward(&head, &payload(&head), true, &peers).await.expect("a forward");
    assert_eq!(positions.len(), 3);
    for position in &positions {
        assert_eq!(position.status, PositionStatus::Written);
        assert!(position.took_ns > 0);
    }
    // every holder journalled it FUA, its sync before its answer
    for pool in &pools {
        let stats = pool.stats().await.expect("the holder's counters");
        assert_eq!((stats.writes, stats.fua_writes), (1, 1), "{}", pool.name);
        assert!(stats.journal_syncs >= 1, "{}", pool.name);
        let blocks = pool.read(&ReadHead::new(VOLUME, 3, 10, 2)).await.expect("the blocks are read");
        for (block, (label, bytes)) in blocks.iter().enumerate() {
            assert_eq!(*label, head.label, "{}", pool.name);
            assert!(*bytes == make_block(VOLUME, 3, head.label, 10 + block as u32), "{}", pool.name);
        }
    }
    // the via holder sent both copies whole, on a lane it opened to each
    let via = pools[0].stats().await.expect("the via holder's counters");
    let frame = (HEADER_LEN + WriteHead::LEN) as u64 + 2 * BLOCK;
    assert_eq!((via.forwards, via.forward_copies, via.forward_misses), (1, 2, 0));
    assert_eq!((via.forward_bytes, via.peer_lanes), (2 * frame, 2));
    // a write-back forward next, which no position syncs, on the lanes kept
    let back = WriteHead::new(VOLUME, 3, 12, 1, Label::new(WRITER, 2));
    let positions = pools[0].forward(&back, &payload(&back), false, &peers).await.expect("a forward");
    assert!(positions.iter().all(|position| position.status == PositionStatus::Written));
    for pool in &pools {
        let stats = pool.stats().await.expect("the holder's counters");
        assert_eq!((stats.writes, stats.fua_writes), (2, 1), "{}", pool.name);
    }
    assert_eq!(pools[0].stats().await.expect("the via holder's counters").peer_lanes, 2, "the lanes were kept");
    finish(&set, &pools).await;
}

/// A forward naming a peer nothing listens at answers that position unreachable, and the via
/// holder and the peer that could be reached journal it
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_forward_to_an_unreachable_peer_answers_it_unreachable_and_the_rest_journal_it() {
    let set = holders(&["via", "reachable"], |_| None);
    let pools = lanes(&set).await;
    // a port bound and let go, so nothing listens there
    let unreachable = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
        listener.local_addr().expect("its address")
    };
    // the forward: the via holder and the reachable peer written, the other unreachable
    let head = WriteHead::new(VOLUME, 0, 0, 1, Label::new(WRITER, 1));
    let peers = [set.named[1].addr, unreachable];
    let positions = pools[0].forward(&head, &payload(&head), false, &peers).await.expect("a forward");
    let statuses: Vec<_> = positions.iter().map(|position| position.status).collect();
    assert_eq!(statuses, [PositionStatus::Written, PositionStatus::Written, PositionStatus::Unreachable]);
    // the via holder journalled it, sent one copy, and counted the miss; the lane still serves
    let via = pools[0].stats().await.expect("the via holder's counters");
    assert_eq!((via.writes, via.forwards, via.forward_copies, via.forward_misses), (1, 1, 1, 1));
    assert_eq!(pools[1].stats().await.expect("the peer's counters").writes, 1);
    for pool in &pools {
        let blocks = pool.read(&ReadHead::new(VOLUME, 0, 0, 1)).await.expect("the block is read");
        assert_eq!(blocks[0].0, head.label, "{}", pool.name);
    }
    finish(&set, &pools).await;
}
