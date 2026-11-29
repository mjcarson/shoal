//! A get's load of a sorted partition in pieces holds its shard a piece at a time
//! ([O165](../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call))
//!
//! A large partition is read by a get as its pieces, each a record of at most `max_record_bytes`
//! ([F133](../../docs/src/features/bounded-records.md)). Each piece is checked in the loader's task,
//! which sleeps between pieces so the reactor is polled and every other queue runs, so a resident get
//! on the same shard is answered between them rather than after all of them. Every piece's check is stretched here through
//! `faults::stretch_piece_checks`, which is process wide, so this is a binary of its own.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::conf::Conf;
use shoal::server::faults;
use shoal::storage::FileSystem;
use shoal::tables::PersistentSortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

mod utils;

use utils::TestError;

/// A line of a document: a sorted table whose partitions grow past a record's bound
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "ChecksDb")]
pub struct Line {
    /// The document the line belongs to
    #[shoal(partition)]
    pub doc: String,
    /// Where the line falls in its document, zero padded so it sorts as its number
    #[shoal(sort)]
    pub seq: String,
    /// What the line holds
    #[shoal(update)]
    pub body: String,
}

/// A schema of one sorted table
#[db]
pub struct ChecksDb {
    /// The documents' lines
    pub lines: PersistentSortedTable<Line, FileSystem>,
}

/// The client this database is spoken to with
type Client = shoal::client::Shoal<ChecksDbClient>;

/// The record bound: the smallest a table takes, so a document of a couple of thousand lines is
/// written in more than a dozen records
const BOUND: usize = 64 << 10;

/// How long every piece's check is held on the shard's cpu, as a large piece's validation would be
const STRETCH: Duration = Duration::from_millis(20);

/// The lines of the large document
const BIG_LINES: usize = 2_000;

/// The lines of the small document the shard holds resident
const CELL_LINES: usize = 20;

/// One shard and a record bound
///
/// # Arguments
///
/// * `temp_dir` - The server's storage directory
fn conf(temp_dir: &TempDir) -> Conf {
    // a single shard, so the cell and the large document share its loop
    let mut conf = utils::build_single_shard_config(temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(BOUND);
    conf
}

/// A line of a document
///
/// # Arguments
///
/// * `doc` - The document
/// * `seq` - Where it falls
fn line(doc: &str, seq: usize) -> Line {
    Line {
        doc: doc.to_owned(),
        seq: format!("{seq:06}"),
        body: format!("{doc}:{}", "b".repeat(400)),
    }
}

/// Write lines a hundred to a bundle, each bundle answered before the next
///
/// # Arguments
///
/// * `client` - The client to write through
/// * `lines` - The lines
async fn write_lines(client: &Client, lines: Vec<Line>) -> Result<(), TestError> {
    for chunk in lines.chunks(100) {
        let mut query = client.query();
        for line in chunk {
            query = query.add(line.clone());
        }
        let mut stream = client.send(query).await?;
        while stream.next().await?.is_some() {}
    }
    Ok(())
}

/// How many lines a get answered
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `get` - The get
async fn count(client: &Client, get: LineGet) -> Result<usize, TestError> {
    // the rows it found, counted where they lie
    let response = client.send_one(get).await?;
    Ok(response.access::<Line>()?.map_or(0, |found| found.iter().count()))
}

/// Stop a server and let its port go
///
/// # Arguments
///
/// * `pool` - The server
async fn stop(pool: ShoalPool<ChecksDb>) -> Result<(), TestError> {
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// A get's load of a partition in pieces, every piece's check stretched, leaves its shard answering
/// a resident get between pieces: the longest such get waits for a few pieces, one for each queue its
/// path through the shard hops, and never for the whole load (O165)
#[tokio::test(flavor = "multi_thread")]
async fn a_gets_load_of_a_partition_in_pieces_holds_its_shard_a_piece_at_a_time() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    // a large document and a small one, archived by the next start
    let (client, pool) = utils::start_with_conf::<ChecksDb>(conf.clone()).await?;
    write_lines(&client, (0..BIG_LINES).map(|seq| line("big", seq)).collect()).await?;
    write_lines(&client, (0..CELL_LINES).map(|seq| line("cell", seq)).collect()).await?;
    stop(pool).await?;
    let (_client, pool) = utils::start_with_conf::<ChecksDb>(conf.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop(pool).await?;
    // nothing resident after a start, the cell read once so it stays
    let (client, pool) = utils::start_with_conf::<ChecksDb>(conf.clone()).await?;
    let client = Arc::new(client);
    let cell = || LineGet::new(vec!["cell".to_owned()]);
    assert_eq!(count(&client, cell()).await?, CELL_LINES, "the cell's lines");
    // every piece's check held on the shard's cpu from here
    faults::stretch_piece_checks(Some(STRETCH));
    let checked_before = faults::piece_checks_stretched();
    // one line of the large document, whose get loads every piece of it
    let big = tokio::spawn({
        let client = client.clone();
        async move { count(&client, LineGet::new(vec!["big".to_owned()]).sort_keys(vec![format!("{:06}", 100)])).await }
    });
    // the cell got back to back while the large get loads
    let mut waits = Vec::new();
    while !big.is_finished() {
        let asked = Instant::now();
        assert_eq!(count(&client, cell()).await?, CELL_LINES, "the cell's lines beside the load");
        waits.push(asked.elapsed());
    }
    let big_lines = big.await.expect("the large get's task")?;
    faults::stretch_piece_checks(None);
    let stretched = faults::piece_checks_stretched() - checked_before;
    stop(pool).await?;
    // the large get answered its line, after checking every piece of its partition
    assert_eq!(big_lines, 1, "the large get's line");
    assert!(stretched >= 8, "the load checked {stretched} pieces, fewer than the partition holds");
    // the cell answered throughout, each get waiting for a piece at most and never for the whole load
    let total = STRETCH * u32::try_from(stretched).unwrap_or(u32::MAX);
    let longest = waits.iter().max().copied().unwrap_or_default();
    println!("{} gets of the cell beside a load of {stretched} pieces checked in {total:?}, the longest {longest:?}", waits.len());
    assert!(waits.len() >= 3, "only {} gets of the cell landed beside a load of {total:?}", waits.len());
    assert!(
        longest < total / 2,
        "a get of the cell waited {longest:?} beside a load of {stretched} pieces checked in {total:?}: the load held its shard for all of them"
    );
    Ok(())
}
