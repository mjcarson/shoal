//! A get's merge of a sorted partition in pieces under its resident rows holds its shard a piece at a time
//! ([O201](../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
//!
//! A sorted partition written to before its archive was read is held as its new rows alone, over the
//! archive (`check_disk`), and the next get of it reads the archive and merges it under them. A large
//! partition is read as its pieces ([F133](../../docs/src/features/bounded-records.md)), each checked in
//! the loader's task (O165) and, for such a merge, decoded there too, a step a piece, so the shard's loop
//! only replays its resident rows over the decoded copy. Since item 453 a client's insert reads an
//! evicted partition before it lands, so these tests arm `faults::blind_sorted_inserts` to write the
//! layout, and stretch every piece's decode through `faults::stretch_piece_decodes`. Both are process
//! wide, so this is a binary of its own, and its tests take turns.
//!
//! A partition in pieces with a fragment over it is read decoded whatever the get, each piece decoded and then the
//! fragment folded over them in the loader's task, a step a record
//! ([O228](../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each)).
//!
//! A delete's tombstone over a partition in pieces outlives the marking of its merge while a read of the partition
//! looked up before that merge is in flight, since that read lands with the archive as it was
//! ([item 506](../../docs/src/appendix/resolved/tombstones-swept-under-a-read.md)).

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::conf::Conf;
use shoal::server::faults;
use shoal::shared::identity::TableId;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::queries::{ConditionRefusal, ConditionalInsert};
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::fs::conf::{FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf};
use shoal::storage::fs::{record_checksum, ArchiveMap, ChainEntry};
use shoal::storage::FileSystem;
use shoal::tables::PersistentSortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable};
use std::collections::BTreeMap;
use std::path::Path;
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
#[shoal_table(db = "MergesDb")]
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
pub struct MergesDb {
    /// The documents' lines
    pub lines: PersistentSortedTable<Line, FileSystem>,
}

/// The client this database is spoken to with
type Client = shoal::client::Shoal<MergesDbClient>;

/// The record bound: the smallest a table takes, so a document of a couple of thousand lines is
/// written in more than a dozen records
const BOUND: usize = 64 << 10;

/// How long every piece's decode is held on the shard's cpu, as a large piece's deserialization would be
const STRETCH: Duration = Duration::from_millis(20);

/// The lines of the large document
const BIG_LINES: usize = 2_000;

/// The lines of the small document the shard holds resident
const CELL_LINES: usize = 20;

/// The turn each test takes, since both arm process-wide faults
static TURN: std::sync::Mutex<()> = std::sync::Mutex::new(());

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
async fn stop(pool: ShoalPool<MergesDb>) -> Result<(), TestError> {
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// Write a large document and the cell, then start twice, so both are archived and nothing is resident
///
/// # Arguments
///
/// * `conf` - The server's settings
async fn archived(conf: &Conf) -> Result<(), TestError> {
    // a large document and a small one, archived by the next start
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    write_lines(&client, (0..BIG_LINES).map(|seq| line("big", seq)).collect()).await?;
    write_lines(&client, (0..CELL_LINES).map(|seq| line("cell", seq)).collect()).await?;
    stop(pool).await?;
    // a start's merge and the passes behind it given a moment
    let (_client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop(pool).await
}

/// Every partition's chain in the single shard's map, read as a start opens it
///
/// # Arguments
///
/// * `dir` - The server's storage directory
fn chains_on_disk(dir: &Path) -> BTreeMap<u64, ChainEntry> {
    let dir = dir.to_path_buf();
    // the map is read through direct I/O, on an executor of its own
    std::thread::spawn(move || {
        shoal::glommio::LocalExecutor::default().run(async move {
            let conf = FileSystemTableConf::default()
                .latency_sensitive(FileSystemLatencyWriterConf::default().path(dir.as_path()))
                .throughput_sensitive(FileSystemThroughputWriterConf::default().path(dir.as_path()));
            // the single shard's map, opened as a start opens it
            let map = ArchiveMap::new("Shard-0", "Line", &conf)
                .await
                .expect("the table's map opens");
            let mut chains = BTreeMap::new();
            let mut scan = map.scan_all();
            while let Some((key, chain)) = scan.next().await.expect("the map scans") {
                chains.insert(key, chain);
            }
            drop(scan);
            map.close_all().await.expect("the map closes");
            chains
        })
    })
    .join()
    .expect("the map's reader")
}

/// A get's merge of a partition in pieces under a resident row, every piece's decode stretched, leaves its
/// shard answering a resident get between pieces: the longest such get waits for a few pieces, one for each
/// queue its path through the shard hops, and never for the whole merge; and the merged partition answers
/// both its archived lines and the one written over them (O201)
#[tokio::test(flavor = "multi_thread")]
async fn a_gets_merge_of_a_partition_in_pieces_holds_its_shard_a_piece_at_a_time() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    archived(&conf).await?;
    // nothing resident after a start, the cell read once so it stays
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    let client = Arc::new(client);
    let cell = || LineGet::new(vec!["cell".to_owned()]);
    assert_eq!(count(&client, cell()).await?, CELL_LINES, "the cell's lines");
    // a line written over the large document's archive before anything read it, held alone over it
    faults::blind_sorted_inserts(TableId::of("Line").0, true);
    write_lines(&client, vec![line("big", BIG_LINES)]).await?;
    faults::blind_sorted_inserts(TableId::of("Line").0, false);
    // every piece's decode held on the shard's cpu from here
    faults::stretch_piece_decodes(Some(STRETCH));
    let decoded_before = faults::piece_decodes_stretched();
    // an archived line of the large document and the resident one, whose get merges every piece under it
    let big = tokio::spawn({
        let client = client.clone();
        async move {
            let keys = vec![format!("{:06}", 100), format!("{BIG_LINES:06}")];
            count(&client, LineGet::new(vec!["big".to_owned()]).sort_keys(keys)).await
        }
    });
    // the cell got back to back while the large get merges
    let mut waits = Vec::new();
    while !big.is_finished() {
        let asked = Instant::now();
        assert_eq!(count(&client, cell()).await?, CELL_LINES, "the cell's lines beside the merge");
        waits.push(asked.elapsed());
    }
    let big_lines = big.await.expect("the large get's task")?;
    faults::stretch_piece_decodes(None);
    let stretched = faults::piece_decodes_stretched() - decoded_before;
    // the whole document still reads after the merge, its archived lines and the resident one
    let whole = count(&client, LineGet::new(vec!["big".to_owned()])).await?;
    stop(pool).await?;
    // the large get answered both its lines, after decoding every piece of its partition
    assert_eq!(big_lines, 2, "the large get's archived line and its resident one");
    assert_eq!(whole, BIG_LINES + 1, "the merged document's lines");
    assert!(stretched >= 8, "the merge decoded {stretched} pieces, fewer than the partition holds");
    // the cell answered throughout, each get waiting for a piece at most and never for the whole merge
    let total = STRETCH * u32::try_from(stretched).unwrap_or(u32::MAX);
    let longest = waits.iter().max().copied().unwrap_or_default();
    println!(
        "{} gets of the cell beside a merge of {stretched} pieces decoded in {total:?}, the longest {longest:?}",
        waits.len()
    );
    assert!(waits.len() >= 3, "only {} gets of the cell landed beside a merge of {total:?}", waits.len());
    assert!(
        longest < total / 2,
        "a get of the cell waited {longest:?} beside a merge of {stretched} pieces decoded in {total:?}: the merge held its shard for all of them"
    );
    Ok(())
}

/// Get the cell back to back until a task beside it ends, and say how long each get waited
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `beside` - The task the gets run beside
async fn cell_waits_beside<T>(client: &Client, beside: &tokio::task::JoinHandle<T>) -> Result<Vec<Duration>, TestError> {
    let mut waits = Vec::new();
    while !beside.is_finished() {
        let asked = Instant::now();
        assert_eq!(
            count(client, LineGet::new(vec!["cell".to_owned()])).await?,
            CELL_LINES,
            "the cell's lines beside the work"
        );
        waits.push(asked.elapsed());
    }
    Ok(waits)
}

/// Judge the cell's gets beside work its shard did a stretched piece at a time: the longest waited for a few pieces,
/// one for each queue its path through the shard hops, and never for half of them
///
/// # Arguments
///
/// * `waits` - How long each get of the cell waited
/// * `pieces` - How many stretched pieces the work took
/// * `stretch` - How long each piece was stretched
/// * `what` - The work, as the assertions name it
fn assert_a_piece_at_a_time(waits: &[Duration], pieces: u64, stretch: Duration, what: &str) {
    // the work's pieces together, and the longest get beside them
    let total = stretch * u32::try_from(pieces).unwrap_or(u32::MAX);
    let longest = waits.iter().max().copied().unwrap_or_default();
    println!("{} gets of the cell beside {what} of {pieces} pieces in {total:?}, the longest {longest:?}", waits.len());
    assert!(pieces >= 8, "{what} took {pieces} stretched pieces, fewer than the partition holds");
    assert!(
        longest < total / 2,
        "a get of the cell waited {longest:?} beside {what} of {pieces} pieces in {total:?}: it held its shard for all of them"
    );
    assert!(waits.len() >= 3, "only {} gets of the cell landed beside {what} of {total:?}", waits.len());
}

/// A write into a partition held in place in pieces, every piece's decode stretched, leaves its shard answering a
/// resident get between pieces: the longest such get waits for a few pieces and never for the whole decode; and the
/// partition then answers every archived line and the one the write added
/// ([O227](../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call))
#[tokio::test(flavor = "multi_thread")]
async fn a_write_into_a_partition_held_in_place_holds_its_shard_a_piece_at_a_time() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    archived(&conf).await?;
    // nothing resident after a start: the cell read once so it stays, and the large document read once, so it is
    // held where it lies, in pieces
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    let client = Arc::new(client);
    assert_eq!(count(&client, LineGet::new(vec!["cell".to_owned()])).await?, CELL_LINES, "the cell's lines");
    assert_eq!(count(&client, LineGet::new(vec!["big".to_owned()])).await?, BIG_LINES, "the large document's lines");
    // every piece's decode held on the shard's cpu from here
    faults::stretch_piece_decodes(Some(STRETCH));
    let decoded_before = faults::piece_decodes_stretched();
    // one line inserted into the large document, which decodes every piece held in place before it lands
    let write = tokio::spawn({
        let client = client.clone();
        async move { write_lines(&client, vec![line("big", BIG_LINES)]).await }
    });
    // the cell got back to back while the write decodes
    let waits = cell_waits_beside(&client, &write).await?;
    write.await.expect("the write's task")?;
    faults::stretch_piece_decodes(None);
    let stretched = faults::piece_decodes_stretched() - decoded_before;
    // the whole document reads after the write, its archived lines and the new one
    let whole = count(&client, LineGet::new(vec!["big".to_owned()])).await?;
    stop(pool).await?;
    assert_eq!(whole, BIG_LINES + 1, "the written document's lines");
    // the cell answered throughout, each get waiting for a piece or so and never for the whole decode
    assert_a_piece_at_a_time(&waits, stretched, STRETCH, "a write's decode");
    Ok(())
}

/// An insert into a partition in pieces that nothing holds reads it decoded, every piece checked and then decoded
/// in the loader's task a step at a time, so its shard answers a resident get between pieces, and the partition
/// then answers every archived line and the inserted one (O227)
#[tokio::test(flavor = "multi_thread")]
async fn an_insert_into_an_evicted_partition_in_pieces_is_decoded_by_its_read() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    archived(&conf).await?;
    // nothing resident after a start but the cell, read once so it stays
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    let client = Arc::new(client);
    assert_eq!(count(&client, LineGet::new(vec!["cell".to_owned()])).await?, CELL_LINES, "the cell's lines");
    // every piece's decode held on the shard's cpu from here
    faults::stretch_piece_decodes(Some(STRETCH));
    let decoded_before = faults::piece_decodes_stretched();
    // one line inserted into the large document, which reads it first since item 453, decoded
    let write = tokio::spawn({
        let client = client.clone();
        async move { write_lines(&client, vec![line("big", BIG_LINES)]).await }
    });
    // the cell got back to back while the read decodes
    let waits = cell_waits_beside(&client, &write).await?;
    write.await.expect("the write's task")?;
    faults::stretch_piece_decodes(None);
    let stretched = faults::piece_decodes_stretched() - decoded_before;
    // the whole document reads after the write, its archived lines and the new one
    let whole = count(&client, LineGet::new(vec!["big".to_owned()])).await?;
    stop(pool).await?;
    assert_eq!(whole, BIG_LINES + 1, "the written document's lines");
    assert_a_piece_at_a_time(&waits, stretched, STRETCH, "a write's decoded read");
    Ok(())
}

/// The body a line of a document holds, if it holds the line
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `doc` - The document
/// * `seq` - Where the line falls
async fn body_of(client: &Client, doc: &str, seq: usize) -> Result<Option<String>, TestError> {
    // the one line asked by its sort key, through a stream, since a get that finds nothing fails `send_one`
    let get = LineGet::new(vec![doc.to_owned()]).sort_keys(vec![format!("{seq:06}")]);
    let mut stream = client.send(client.query().add(get)).await?;
    let mut body = None;
    while let Some(response) = stream.next().await? {
        // a found line's body, and none where the get found nothing
        if let Some(rows) = response.access::<Line>()? {
            body = body.or_else(|| rows.iter().next().map(|row| row.body.as_str().to_owned()));
        }
    }
    Ok(body)
}

/// Every write of one bundle into a partition held in place in pieces parks behind the first one's decode and
/// replays over the decoded copy in the bundle's order: an insert and a delete of the same new line leave it
/// absent, a delete and an update of archived lines land, an insert-if-absent of an archived line is refused and
/// one of a new line applied, and a get after them in the bundle parks behind them and finds what they wrote
/// rather than reading the held copy under them; and all of it is still so after a restart (O227)
#[tokio::test(flavor = "multi_thread")]
async fn writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    archived(&conf).await?;
    // the large document read once, so it is held where it lies, in pieces
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    assert_eq!(count(&client, LineGet::new(vec!["big".to_owned()])).await?, BIG_LINES, "the large document's lines");
    // one bundle of writes, every one of the large document
    let mut bundle = client.query();
    bundle.add_mut(line("big", BIG_LINES));
    bundle.add_mut(LineDelete::new("big".to_owned(), format!("{BIG_LINES:06}")));
    bundle.add_mut(LineDelete::new("big".to_owned(), format!("{:06}", 10)));
    bundle.add_mut(LineUpdate {
        partition_key: "big".to_owned(),
        sort_key: format!("{:06}", 20),
        body: Some("updated".to_owned()),
    });
    bundle.add_mut(line("big", 30).if_absent());
    bundle.add_mut(line("big", BIG_LINES + 5).if_absent());
    // and a get of what the writes before it made and changed
    bundle.add_mut(LineGet::new(vec!["big".to_owned()]).sort_keys(vec![format!("{:06}", BIG_LINES + 5), format!("{:06}", 20)]));
    let mut stream = client.send(bundle).await?;
    // each write's refusal by its place in the bundle, and the get's rows
    let mut refusals = vec![None; 6];
    let mut got = Vec::new();
    while let Some(response) = stream.next().await? {
        match response.get_index() {
            6 => got.extend(response.access::<Line>()?.into_iter().flat_map(|rows| {
                rows.iter().map(|row| (row.seq.as_str().to_owned(), row.body.as_str().to_owned())).collect::<Vec<_>>()
            })),
            index => refusals[index] = Some(response.refusal()),
        }
    }
    assert_eq!(
        refusals,
        vec![Some(None), Some(None), Some(None), Some(None), Some(Some(ConditionRefusal::RowExists)), Some(None)],
        "each write's answer"
    );
    got.sort();
    assert_eq!(
        got,
        vec![(format!("{:06}", 20), "updated".to_owned()), (format!("{:06}", BIG_LINES + 5), line("big", BIG_LINES + 5).body)],
        "a get after the writes in their bundle read what they wrote"
    );
    // the document as the bundle's order left it, and still so after a restart
    assert_ordered_writes(&client, "after its writes").await?;
    stop(pool).await?;
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf).await?;
    assert_ordered_writes(&client, "after a restart").await?;
    stop(pool).await?;
    Ok(())
}

/// Judge the large document as the ordered bundle's writes leave it
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `when` - When it is read, as the assertions name it
async fn assert_ordered_writes(client: &Client, when: &str) -> Result<(), TestError> {
    // each line the bundle wrote, as its order leaves it
    assert_eq!(body_of(client, "big", BIG_LINES).await?, None, "the new line, inserted then deleted, {when}");
    assert_eq!(body_of(client, "big", 10).await?, None, "the deleted line {when}");
    assert_eq!(body_of(client, "big", 20).await?.as_deref(), Some("updated"), "the updated line {when}");
    assert_eq!(body_of(client, "big", 30).await?, Some(line("big", 30).body), "the line an insert-if-absent met {when}");
    assert_eq!(
        body_of(client, "big", BIG_LINES + 5).await?,
        Some(line("big", BIG_LINES + 5).body),
        "the line an insert-if-absent made {when}"
    );
    // one line gone and one made, so as many as were archived
    assert_eq!(count(client, LineGet::new(vec!["big".to_owned()])).await?, BIG_LINES, "the document's lines {when}");
    Ok(())
}

/// How long a start's merge of the log its stop left is waited for
const MERGE_DEADLINE: Duration = Duration::from_secs(60);

/// Wait until the single shard's table has no rotated intent log left, so the start's merge of the log its
/// stop left has landed in the archive and removed it
///
/// # Arguments
///
/// * `dir` - The server's storage directory
async fn wait_logs_merged(dir: &Path) -> Result<(), TestError> {
    // where the table's intent logs are kept
    let intents = dir.join("Line").join("intents");
    let deadline = Instant::now() + MERGE_DEADLINE;
    loop {
        // the shard's rotated logs still waiting for their merge
        let waiting = std::fs::read_dir(&intents)?
            .filter_map(Result::ok)
            .filter(|entry| entry.file_name().to_string_lossy().starts_with("Shard-0-inactive-"))
            .count();
        if waiting == 0 {
            return Ok(());
        }
        // a merge that never lands is a failure of its own, never a pass
        assert!(Instant::now() < deadline, "the start's merge left {waiting} rotated logs after {MERGE_DEADLINE:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Judge the large document as one delete of an archived line leaves it
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `when` - When it is read, as the assertions name it
async fn assert_deleted(client: &Client, when: &str) -> Result<(), TestError> {
    // the deleted line is gone, and its neighbours are not
    assert_eq!(body_of(client, "big", 10).await?, None, "the deleted line {when}");
    assert_eq!(body_of(client, "big", 11).await?, Some(line("big", 11).body), "the line after the deleted one {when}");
    // and the document counts one line fewer
    assert_eq!(count(client, LineGet::new(vec!["big".to_owned()])).await?, BIG_LINES - 1, "the document's lines {when}");
    Ok(())
}

/// A delete of an archived line of a partition in pieces, with nothing read first, holds across a restart: the next
/// start replays the delete's log and merges it into the partition's pieces, a get asked as soon as it has started
/// reads the partition while that merge lands, and the line is gone for it, once the merge has landed, and at a third
/// start, which reads the merged pieces with no log over them (item 506)
///
/// The get's read races the start's merge. Where the merge's syncs are quick, as on the Optane's XFS that the
/// workspace run's directory is on, the merge lands while the read is in flight, and this row failed there unfixed;
/// where they are slow, as on btrfs, it lands after the read, and the row passed unfixed.
/// `a_read_looked_up_before_a_merge_lands_under_the_deletes_it_merged` holds that order on any filesystem.
#[tokio::test(flavor = "multi_thread")]
async fn a_delete_merged_into_pieces_holds_across_a_restart() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    archived(&conf).await?;
    // one delete of an archived line, nothing read before it
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    client.send_one(LineDelete::new("big".to_owned(), format!("{:06}", 10))).await?;
    assert_deleted(&client, "after the delete").await?;
    stop(pool).await?;
    // the next start replays the delete's log and merges it into the pieces, as a get reads them
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    assert_deleted(&client, "right after a restart").await?;
    // and once that merge has landed
    wait_logs_merged(temp_dir.path()).await?;
    assert_deleted(&client, "once a restart merged it").await?;
    stop(pool).await?;
    // and a third start reads the merged pieces alone
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf).await?;
    assert_deleted(&client, "at the start after its merge").await?;
    stop(pool).await?;
    Ok(())
}

/// Lets every hold a row armed go however the row ends, so the rows after it in the binary run unheld
struct HoldsLetGo;

impl Drop for HoldsLetGo {
    /// Let the merges and the table's read landings go
    fn drop(&mut self) {
        faults::hold_merges(false);
        faults::hold_read_landings(TableId::of("Line").0, false);
    }
}

/// Wait until something a row arranged is so, with a deadline
///
/// # Arguments
///
/// * `what` - What is waited for, as the failure names it
/// * `done` - Whether it is so yet
async fn wait_until(what: &str, done: impl Fn() -> bool) {
    let deadline = Instant::now() + MERGE_DEADLINE;
    // asked again every 20 ms until it is so
    while !tokio::task::block_in_place(&done) {
        assert!(Instant::now() < deadline, "{what} never happened in {MERGE_DEADLINE:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A read of a partition in pieces looked up before the merge of a delete over it lands with the archive as it was,
/// the deleted line in it, and the delete's tombstone is still there to hide the line: the merge's marking passes
/// over a partition a read is in flight for, neither sweeping its tombstones nor putting it on the eviction list,
/// and the partition is listed once that read has landed; and a start after it reads the merged pieces alone
/// (item 506)
///
/// The start's merge is held while a get's read is looked up, and the read is held once it has read the pieces
/// while the merge lands and is marked, so the order the Optane's quick syncs gave by chance is kept on any
/// filesystem.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_looked_up_before_a_merge_lands_under_the_deletes_it_merged() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let _let_go = HoldsLetGo;
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    archived(&conf).await?;
    // one delete of an archived line, nothing read before it
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    client.send_one(LineDelete::new("big".to_owned(), format!("{:06}", 10))).await?;
    stop(pool).await?;
    // the next start's merge of that log held, so a get's read of the partition is looked up before it lands
    faults::hold_merges(true);
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    let client = Arc::new(client);
    // and the read held once it has read the pieces, the line in them
    faults::hold_read_landings(TableId::of("Line").0, true);
    let held = faults::read_landings_waiting();
    let counted = tokio::spawn({
        let client = client.clone();
        async move { count(&client, LineGet::new(vec!["big".to_owned()])).await }
    });
    wait_until("the get's read held once read", || faults::read_landings_waiting() > held).await;
    // the merge let go, its log merged and removed, and its marking handed to the shard while the read is held
    let marked = faults::markings().3;
    faults::hold_merges(false);
    wait_logs_merged(temp_dir.path()).await?;
    wait_until("the merge's marking", || faults::markings().3 > marked).await;
    // the eviction lists as that marking left them, the read still held
    assert!(!counted.is_finished(), "the get answered before its read was let go");
    let listed = tokio::task::block_in_place(|| evictable_partitions(&pool));
    // the read let go lands with the line, under the tombstone that hides it
    faults::hold_read_landings(TableId::of("Line").0, false);
    assert_eq!(
        counted.await.expect("the get's task")?,
        BIG_LINES - 1,
        "the document's lines, read from before the merge"
    );
    assert_deleted(&client, "once a read from before the merge landed").await?;
    // and the marking left the partition off the eviction list while the read was held, since evicted then the read
    // would have been held as it came
    assert_eq!(listed, 0, "partitions listed while a read from before their merge was in flight");
    // and the partition is listed once that read has landed and its get replayed
    wait_listed(&pool, 1).await;
    stop(pool).await?;
    // and a start after it reads the merged pieces alone
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf).await?;
    assert_deleted(&client, "at the start after its merge").await?;
    stop(pool).await?;
    Ok(())
}

/// The data and control ports of the cluster of one a row starts: fixed, and under 32768 so no client's ephemeral
/// port can hold them
const CLUSTER_PORTS: (u16, u16) = (23_891, 23_892);

/// One shard in a cluster of one at the record bound, every partition merged into its pieces with nothing over them
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
fn cluster_conf(temp_dir: &TempDir) -> Conf {
    use shoal::server::conf::Cluster as ClusterConf;
    // a single shard at the bound, writing no fragments over the pieces
    let mut conf = conf(temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().fragment_max_chain(0);
    // a cluster of one, its control thread sharing cpu 0
    let cluster = ClusterConf::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(CLUSTER_PORTS.0)
        .control_port(CLUSTER_PORTS.1);
    conf.cluster(cluster)
}

/// Ask a cluster node's control plane for an operation as the process, again under the same operation while it has
/// no leader or its view is behind, as the cluster fixture's children ask
///
/// # Arguments
///
/// * `pool` - The node
/// * `kind` - The operation
fn admin(pool: &ShoalPool<MergesDb>, kind: shoal::server::AdminKind) {
    use shoal::shared::protocol::admin::AdminOutcome;
    let op = shoal::uuid::Uuid::new_v4();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // asked at the version the node sees now
        let version = pool.topology().expect("a topology").version;
        let response = pool
            .admin(shoal::server::AdminRequest {
                op,
                expected_version: version,
                kind: kind.clone(),
            })
            .expect("an admin answer");
        match response.outcome {
            Ok(AdminOutcome::Applied { .. } | AdminOutcome::Repeated { .. }) => return,
            other => {
                assert!(Instant::now() < deadline, "{kind:?} was never applied: {other:?}");
                std::thread::sleep(Duration::from_millis(200));
            }
        }
    }
}

/// Wait for a node's shards to route with a map that has a wire version activated
///
/// # Arguments
///
/// * `pool` - The node
/// * `wire` - The wire version
fn wait_activated(pool: &ShoalPool<MergesDb>, wire: u8) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while pool.map().expect("a map").activated_wire < wire {
        assert!(Instant::now() < deadline, "wire {wire} was never activated on the node's map");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Seal the node's WAL segments and merge them until the table's map names a partition in more than eight records
///
/// # Arguments
///
/// * `pool` - The node
fn merged_into_pieces(pool: &ShoalPool<MergesDb>) -> Result<(), TestError> {
    use shoal::server::replication::ReplicationVerb;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // every segment sealed and handed to its compactor, then a moment for the merge
        pool.replication_verb(ReplicationVerb::Rotate)?;
        pool.replication_verb(ReplicationVerb::Compact)?;
        std::thread::sleep(Duration::from_millis(500));
        let mut most = 0;
        for answer in pool.replication_verb(ReplicationVerb::FieldsRecords { table: TableId::of("Line") })? {
            let answer = answer.expect("a shard reads its map");
            most = most.max(answer["most_records"].as_u64().unwrap_or(0));
        }
        if most > 8 {
            return Ok(());
        }
        assert!(Instant::now() < deadline, "no partition passed eight records: {most}");
    }
}

/// A cluster's write into a partition held in place in pieces is applied over the decoded copy, its pieces decoded
/// by the loader a step each while the shard answers a resident get between them; and the writes applied through
/// its group after it read back as written (O227)
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_applies_writes_into_a_partition_held_in_place_on_its_decoded_copy() -> Result<(), TestError> {
    use shoal::server::AdminKind;
    use shoal::shared::protocol::PAGED_FOOTER_WIRE_VERSION;
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = cluster_conf(&temp_dir);
    // a cluster of one, its tablets placed on it, at the newest wire
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    admin(&pool, AdminKind::Activate { wire: PAGED_FOOTER_WIRE_VERSION });
    wait_activated(&pool, PAGED_FOOTER_WIRE_VERSION);
    // writes admitted once its map places the tablets, then the large document and the cell
    let deadline = Instant::now() + Duration::from_secs(60);
    while let Err(error) = write_lines(&client, vec![line("cell", 0)]).await {
        assert!(Instant::now() < deadline, "writes were never admitted: {error:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    write_lines(&client, (0..BIG_LINES).map(|seq| line("big", seq)).collect()).await?;
    write_lines(&client, (1..CELL_LINES).map(|seq| line("cell", seq)).collect()).await?;
    // merged into its pieces, then the node started again, so nothing is resident
    tokio::task::block_in_place(|| merged_into_pieces(&pool))?;
    drop(client);
    stop(pool).await?;
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf).await?;
    let client = Arc::new(client);
    // the cell read once so it stays, once the node serves reads again, and the large document read once, so it
    // is held where it lies, in pieces
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match count(&client, LineGet::new(vec!["cell".to_owned()])).await {
            Ok(lines) if lines == CELL_LINES => break,
            other => assert!(Instant::now() < deadline, "the cell never read back: {other:?}"),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(count(&client, LineGet::new(vec!["big".to_owned()])).await?, BIG_LINES, "the large document's lines");
    // one line inserted through the group, every piece's decode held on the shard's cpu
    faults::stretch_piece_decodes(Some(STRETCH));
    let decoded_before = faults::piece_decodes_stretched();
    let write = tokio::spawn({
        let client = client.clone();
        async move { write_lines(&client, vec![line("big", BIG_LINES)]).await }
    });
    let waits = cell_waits_beside(&client, &write).await?;
    write.await.expect("the write's task")?;
    faults::stretch_piece_decodes(None);
    let stretched = faults::piece_decodes_stretched() - decoded_before;
    // a delete and an update applied through the group after it, over the decoded copy
    client.send_one(LineDelete::new("big".to_owned(), format!("{:06}", 10))).await?;
    client
        .send_one(LineUpdate {
            partition_key: "big".to_owned(),
            sort_key: format!("{:06}", 20),
            body: Some("updated".to_owned()),
        })
        .await?;
    // the document as the group's writes left it
    let inserted = body_of(&client, "big", BIG_LINES).await?;
    let deleted = body_of(&client, "big", 10).await?;
    let updated = body_of(&client, "big", 20).await?;
    let whole = count(&client, LineGet::new(vec!["big".to_owned()])).await?;
    drop(client);
    stop(pool).await?;
    assert_eq!(inserted, Some(line("big", BIG_LINES).body), "the inserted line");
    assert_eq!(deleted, None, "the deleted line");
    assert_eq!(updated.as_deref(), Some("updated"), "the updated line");
    assert_eq!(whole, BIG_LINES, "the document's lines");
    assert_a_piece_at_a_time(&waits, stretched, STRETCH, "an applied write's decode");
    Ok(())
}

/// The partitions the node's shards' eviction lists name, summed
///
/// # Arguments
///
/// * `pool` - The node
fn evictable_partitions(pool: &ShoalPool<MergesDb>) -> u64 {
    use shoal::server::replication::ReadVerb;
    // every shard's figures in one ask
    pool.read_verb(None, ReadVerb::Evictions)
        .expect("the shards answered")
        .into_iter()
        .map(|answer| answer.expect("a shard's evictions")["evictable_partitions"].as_u64().unwrap_or(0))
        .sum()
}

/// A partition a cluster's apply read for a write that wrote nothing is put back on its shard's eviction list where
/// its read lands, as a get's read is once the get replays: a refused insert-if-absent into a partition in pieces no
/// copy of which is resident leaves it resident and evictable, not resident until a write to it is compacted (item
/// 504)
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_an_apply_read_for_a_refused_write_stays_evictable() -> Result<(), TestError> {
    use shoal::server::AdminKind;
    use shoal::shared::protocol::PAGED_FOOTER_WIRE_VERSION;
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = cluster_conf(&temp_dir);
    // a cluster of one, its tablets placed on it, at the newest wire
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    admin(&pool, AdminKind::Activate { wire: PAGED_FOOTER_WIRE_VERSION });
    wait_activated(&pool, PAGED_FOOTER_WIRE_VERSION);
    // writes admitted once its map places the tablets, then the large document
    let deadline = Instant::now() + Duration::from_secs(60);
    while let Err(error) = write_lines(&client, vec![line("cell", 0)]).await {
        assert!(Instant::now() < deadline, "writes were never admitted: {error:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    write_lines(&client, (0..BIG_LINES).map(|seq| line("big", seq)).collect()).await?;
    // merged into its pieces, then the node started again, so nothing is resident
    tokio::task::block_in_place(|| merged_into_pieces(&pool))?;
    drop(client);
    stop(pool).await?;
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf).await?;
    // the cell read once the node serves reads again, which its replay puts on the eviction list
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match count(&client, LineGet::new(vec!["cell".to_owned()])).await {
            Ok(1) => break,
            other => assert!(Instant::now() < deadline, "the cell never read back: {other:?}"),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let before = evictable_partitions(&pool);
    // an insert-if-absent of an archived line, which its apply reads the document for and refuses
    let mut bundle = client.query();
    bundle.add_mut(line("big", 30).if_absent());
    let mut stream = client.send(bundle).await?;
    let mut refusal = None;
    while let Some(response) = stream.next().await? {
        refusal = response.refusal();
    }
    assert_eq!(refusal, Some(ConditionRefusal::RowExists), "the insert-if-absent's answer");
    // a moment for anything that would mark it later, of which there is none, since nothing was written
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after = evictable_partitions(&pool);
    drop(client);
    stop(pool).await?;
    assert_eq!(after, before + 1, "the document the refused write read is evictable beside the {before} listed before");
    Ok(())
}

/// Wait for a node's eviction lists to name at least so many partitions
///
/// # Arguments
///
/// * `pool` - The node
/// * `partitions` - The partitions to wait for
async fn wait_listed(pool: &ShoalPool<MergesDb>, partitions: u64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // every shard's list, summed
        let listed = tokio::task::block_in_place(|| evictable_partitions(pool));
        if listed >= partitions {
            return;
        }
        assert!(Instant::now() < deadline, "the eviction lists named {listed} partitions, never {partitions}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// An eviction of a loaded partition past a piece of rows frees its tree on its shard's own task, a piece a poll, so
/// the shard answers a resident get between pieces, where its loop dropped the whole tree in one call
/// ([O229](../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
#[tokio::test(flavor = "multi_thread")]
async fn an_evicted_loaded_partition_is_freed_a_piece_at_a_time() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    // a budget the cell fits in and the large document loaded does not, and an intent log that rotates at every
    // write, so a write is merged and its partition listed at once
    let mut conf = conf(&temp_dir);
    conf.resources.memory = 256 << 10;
    let latency = &mut conf.storage.default.filesystem.latency_sensitive;
    *latency = latency.clone().intent_log_size(1);
    archived(&conf).await?;
    // nothing evicted until the large document and the cell are both listed, the document first
    faults::hold_evictions(true);
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    let client = Arc::new(client);
    // one line inserted into the large document, which holds it loaded, listed once its write is merged
    write_lines(&client, vec![line("big", BIG_LINES)]).await?;
    wait_listed(&pool, 1).await;
    // the cell read, and listed after it
    assert_eq!(count(&client, LineGet::new(vec!["cell".to_owned()])).await?, CELL_LINES, "the cell's lines");
    wait_listed(&pool, 2).await;
    // each piece of the tree a hundred rows, stretched on the shard's cpu
    faults::set_free_piece_rows(Some(100));
    faults::stretch_free_pieces(Some(STRETCH));
    let freed_before = faults::free_pieces_stretched();
    let pieces = (BIG_LINES as u64 + 1).div_ceil(100);
    // the evictions let go, which take the large document, the least recently listed, beside the cell's gets
    let freeing = tokio::spawn(async move {
        faults::hold_evictions(false);
        let deadline = Instant::now() + Duration::from_secs(30);
        while faults::free_pieces_stretched() - freed_before < pieces {
            assert!(Instant::now() < deadline, "the evicted tree was never freed");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let waits = cell_waits_beside(&client, &freeing).await?;
    freeing.await.expect("the freeing's watch");
    faults::stretch_free_pieces(None);
    faults::set_free_piece_rows(None);
    let stretched = faults::free_pieces_stretched() - freed_before;
    // the cell still answers whole
    let cell = count(&client, LineGet::new(vec!["cell".to_owned()])).await?;
    stop(pool).await?;
    assert_eq!(cell, CELL_LINES, "the cell's lines after the eviction");
    assert_a_piece_at_a_time(&waits, stretched, STRETCH, "an eviction's free");
    Ok(())
}

/// One figure of a node's evictions, every shard's summed
///
/// # Arguments
///
/// * `pool` - The node
/// * `figure` - The figure's name
fn eviction_figure(pool: &ShoalPool<MergesDb>, figure: &str) -> u64 {
    use shoal::server::replication::ReadVerb;
    // every shard's figures in one ask
    pool.read_verb(None, ReadVerb::Evictions)
        .expect("the shards answered")
        .into_iter()
        .map(|answer| answer.expect("a shard's evictions")[figure].as_u64().unwrap_or(0))
        .sum()
}

/// A memory check that finds the node past its memory while an evicted tree is still being freed puts the eviction
/// it would have made off to the next check, since the memory the tree holds is on its way back, and the shard counts
/// the tree, its pieces and the check
/// ([O229](../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
#[tokio::test(flavor = "multi_thread")]
async fn a_check_while_an_evicted_tree_is_freed_puts_its_eviction_off() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    // the timing row's settings: the cell fits, the large document loaded does not, every write merged at once
    let mut conf = conf(&temp_dir);
    conf.resources.memory = 256 << 10;
    let latency = &mut conf.storage.default.filesystem.latency_sensitive;
    *latency = latency.clone().intent_log_size(1);
    archived(&conf).await?;
    faults::hold_evictions(true);
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    let client = Arc::new(client);
    // the large document loaded and listed, then the cell
    write_lines(&client, vec![line("big", BIG_LINES)]).await?;
    wait_listed(&pool, 1).await;
    assert_eq!(count(&client, LineGet::new(vec!["cell".to_owned()])).await?, CELL_LINES, "the cell's lines");
    wait_listed(&pool, 2).await;
    // its tree freed in 21 pieces of 50 ms, past four memory checks
    faults::set_free_piece_rows(Some(100));
    faults::stretch_free_pieces(Some(Duration::from_millis(50)));
    let freed_before = faults::free_pieces_stretched();
    let pieces = (BIG_LINES as u64 + 1).div_ceil(100);
    // the evictions let go, and the node judged past its memory while the tree is freed
    let freeing = tokio::spawn(async move {
        faults::hold_evictions(false);
        faults::override_node_memory(Some(1));
        let deadline = Instant::now() + Duration::from_secs(30);
        while faults::free_pieces_stretched() - freed_before < pieces {
            assert!(Instant::now() < deadline, "the evicted tree was never freed");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    // the cell got meanwhile, so the shard's loop runs its checks
    cell_waits_beside(&client, &freeing).await?;
    freeing.await.expect("the freeing's watch");
    faults::override_node_memory(None);
    faults::stretch_free_pieces(None);
    faults::set_free_piece_rows(None);
    // a check past the node's memory taken after the last piece, which counts what the task freed
    tokio::time::sleep(Duration::from_millis(300)).await;
    faults::override_node_memory(Some(1));
    tokio::time::sleep(Duration::from_millis(300)).await;
    count(&client, LineGet::new(vec!["cell".to_owned()])).await?;
    faults::override_node_memory(None);
    let figures = tokio::task::block_in_place(|| {
        ["freed_trees", "freed_pieces", "freeing_deferrals"].map(|figure| eviction_figure(&pool, figure))
    });
    stop(pool).await?;
    let [trees, freed_pieces, deferrals] = figures;
    assert_eq!(trees, 1, "the trees evictions handed over");
    assert_eq!(freed_pieces, pieces, "the pieces the tree was freed in");
    assert!(deferrals >= 1, "no check put its eviction off while the tree was freed");
    Ok(())
}

/// A piece that verifies against its checksum and does not validate as the table's partition type, read
/// for a get's merge under a resident row, is refused to the get by name, never merged from the pieces
/// before it, and the partition beside it still reads (O201)
#[tokio::test(flavor = "multi_thread")]
async fn a_piece_that_fails_its_check_on_a_merge_read_is_refused_by_name() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir);
    archived(&conf).await?;
    // the root of the partition's second record pointed nowhere, and the record's checksum made again
    // over what it now holds, so the read verifies it and only its check can refuse it
    let key = line("big", 0).get_partition_key();
    let chain = chains_on_disk(temp_dir.path())[&key].clone();
    assert!(chain.fragments.is_empty() && chain.pieces.len() >= 2, "{chain:?}");
    let piece = chain.pieces.first().expect("a piece");
    let path = temp_dir.path().join("Line").join("archives").join(piece.archive.to_string());
    let mut bytes = std::fs::read(&path)?;
    let offset = usize::try_from(piece.offset).unwrap();
    let end = offset + piece.size;
    bytes[end - 8..end].fill(0xff);
    let checksum = record_checksum(&bytes[offset..end]);
    bytes[offset - 8..offset].copy_from_slice(&checksum.to_le_bytes());
    std::fs::write(&path, &bytes)?;
    // a line written over the archive before anything read it, so the next get merges its pieces
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    faults::blind_sorted_inserts(TableId::of("Line").0, true);
    write_lines(&client, vec![line("big", BIG_LINES)]).await?;
    faults::blind_sorted_inserts(TableId::of("Line").0, false);
    // a get of it is refused by name, never answered with the pieces that checked
    match client.send_one(LineGet::new(vec!["big".to_owned()])).await {
        Err(shoal::client::Errors::Server { code: ErrorCode::CorruptArchive, .. }) => (),
        Err(other) => panic!("a merge of a partition with a piece that fails its check was refused as {other:?}"),
        Ok(_) => panic!("a merge of a partition with a piece that fails its check was answered"),
    }
    // and the cell beside it reads as it was written
    assert_eq!(
        count(&client, LineGet::new(vec!["cell".to_owned()])).await?,
        CELL_LINES,
        "the cell beside a piece that failed its check"
    );
    stop(pool).await?;
    Ok(())
}

/// Start a server, give its start's merge and the passes behind it a moment, and stop it
///
/// # Arguments
///
/// * `conf` - The server's settings
async fn cycle(conf: &Conf) -> Result<(), TestError> {
    let (_client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop(pool).await
}

/// An archive pass that moves a partition with a fragment over its record folds the fragment in and keeps the
/// live rows the fold left, counted from the folded record, while the small partitions it moves alone keep the
/// counts their entries held
/// ([O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_counts_a_chain_it_folds() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    // an archive pass with no wait, so each start's passes run behind its merge
    let mut conf = conf(&temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().archive_pass_interval(Duration::ZERO);
    // fillers small enough to be rewritten whole, never as a fragment, so their archive dies with each rewrite
    let fillers = || -> Vec<Line> {
        (0..400).flat_map(|doc| (0..5).map(move |seq| line(&format!("filler-{doc:03}"), seq))).collect()
    };
    let folded_key = line("folded", 0).get_partition_key();
    // a document past the smallest record a fragment is written over, and the fillers, in one archive
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    write_lines(&client, (0..20).map(|seq| line("folded", seq * 2)).collect()).await?;
    write_lines(&client, fillers()).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    let first = chains_on_disk(temp_dir.path())[&folded_key].clone();
    assert!(first.is_single(), "{first:?}");
    assert_eq!(first.rows, Some(20), "a whole merge keeps its partition's rows: {first:?}");
    // five lines more of it written over its archive unread, a fragment over its record once merged, each
    // session's writes of their own, since a session's rewrite of the fillers beside them reads the partition
    // back whole
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    faults::blind_sorted_inserts(TableId::of("Line").0, true);
    write_lines(&client, (0..5).map(|seq| line("folded", seq * 2 + 1)).collect()).await?;
    faults::blind_sorted_inserts(TableId::of("Line").0, false);
    stop(pool).await?;
    cycle(&conf).await?;
    let fragmented = chains_on_disk(temp_dir.path())[&folded_key].clone();
    assert_eq!(fragmented.fragments.len(), 1, "the second batch was written as a fragment: {fragmented:?}");
    assert_eq!(fragmented.rows, Some(20), "a fragment keeps its base's count: {fragmented:?}");
    // the fillers written again elsewhere, so its record's archive holds it and little else live, and a pass of
    // that archive folds the fragment into one record, its count the fold's
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    write_lines(&client, fillers()).await?;
    stop(pool).await?;
    let mut folded = None;
    for _ in 0..6 {
        cycle(&conf).await?;
        let now = chains_on_disk(temp_dir.path())[&folded_key].clone();
        if now.fragments.is_empty() && now.base.archive != fragmented.base.archive {
            folded = Some(now);
            break;
        }
    }
    let folded = folded.expect("no pass folded the chain");
    assert!(folded.is_single(), "{folded:?}");
    assert_eq!(folded.rows, Some(25), "the folded record's live rows: {folded:?}");
    // and every filler, moved alone or merged whole, keeps its five
    let chains = chains_on_disk(temp_dir.path());
    assert_eq!(chains.len(), 401);
    let uncounted: Vec<&ChainEntry> = chains.values().filter(|chain| chain.base.key != folded_key && chain.rows != Some(5)).collect();
    assert!(uncounted.is_empty(), "fillers that do not keep their five rows: {uncounted:?}");
    // and it reads back as written
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf).await?;
    assert_eq!(count(&client, LineGet::new(vec!["folded".to_owned()])).await?, 25, "the folded document's lines");
    stop(pool).await?;
    Ok(())
}

/// An archive pass holds a record from an archive written before checksums to its table's partition type
/// before it writes it under a checksum, since a walk reads a record its read verified with no validation:
/// a record that is not one stays where it lies, its archive with it, and is refused to a get by name, while
/// the records beside it move under checksums and read as they were written
/// ([O225](../../docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step))
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_holds_a_record_from_before_checksums_to_its_type() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    // an archive pass with no wait, so each start's passes run behind its merge
    let mut conf = conf(&temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().archive_pass_interval(Duration::ZERO);
    // documents of five lines each, a record apiece, archived together by the next start
    let docs: Vec<String> = (0..8).map(|doc| format!("doc-{doc}")).collect();
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    write_lines(&client, docs.iter().flat_map(|doc| (0..5).map(move |seq| line(doc, seq))).collect()).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    // the archive the first document lies in, and the documents beside it there
    let chains = chains_on_disk(temp_dir.path());
    let rotten_key = line(&docs[0], 0).get_partition_key();
    let rotten = chains[&rotten_key].clone();
    assert!(rotten.is_single(), "{rotten:?}");
    let old = rotten.base.archive;
    let beside: Vec<u64> = chains
        .values()
        .filter(|chain| chain.base.archive == old && chain.base.key != rotten_key)
        .map(|chain| chain.base.key)
        .collect();
    assert!(!beside.is_empty(), "the first document's archive holds no other: {chains:?}");
    // made an archive from before checksums: its sixteen byte header gone, so it opens as format 1 with
    // every payload still where its entry names it, and the first document's record rotted, the root of
    // its partition pointed nowhere, which no checksum is left to catch
    let path = temp_dir.path().join("Line").join("archives").join(old.to_string());
    let mut bytes = std::fs::read(&path)?;
    bytes[..16].fill(0);
    let offset = usize::try_from(rotten.base.offset).unwrap();
    let end = offset + rotten.base.size;
    bytes[end - 8..end].fill(0xff);
    std::fs::write(&path, &bytes)?;
    // a start's pass rewrites every archive from before checksums whatever it holds, so the records
    // beside the rotten one move
    let mut moved = false;
    for _ in 0..6 {
        cycle(&conf).await?;
        let now = chains_on_disk(temp_dir.path());
        if beside.iter().all(|key| now[key].base.archive != old) {
            moved = true;
            break;
        }
    }
    assert!(moved, "no pass moved the records beside the rotten one out of {old}");
    // and the rotten one stays where it lies, never written under a checksum, its archive with it
    let now = chains_on_disk(temp_dir.path());
    assert_eq!(
        now[&rotten_key].base.archive, old,
        "a record from before checksums that is not its table's partition was moved under a checksum: {:?}",
        now[&rotten_key]
    );
    assert!(path.exists(), "the archive holding the rotten record was removed");
    // a get of it is refused by name, and every document beside it reads as it was written
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf).await?;
    match client.send_one(LineGet::new(vec![docs[0].clone()])).await {
        Err(shoal::client::Errors::Server { code: ErrorCode::CorruptArchive, .. }) => (),
        Err(other) => panic!("a get of a rotten record from before checksums was refused as {other:?}"),
        Ok(_) => panic!("a get of a rotten record from before checksums was answered"),
    }
    for doc in &docs[1..] {
        assert_eq!(count(&client, LineGet::new(vec![doc.clone()])).await?, 5, "{doc}'s lines");
    }
    stop(pool).await?;
    Ok(())
}

/// The archived line of the large document the fragment over its pieces writes again, with a body of its own (O228)
const REWRITTEN: usize = 100;

/// The body the fragment over the large document's pieces gives a line (O228)
///
/// # Arguments
///
/// * `doc` - The document
fn late_body(doc: &str) -> String {
    format!("{doc}:late")
}

/// One shard at the record bound, a merge writing a small batch over a partition as a fragment, and no archive pass
/// due while a row runs, so a chain keeps its fragment until a merge folds it
/// ([O228](../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
///
/// # Arguments
///
/// * `temp_dir` - The server's storage directory
fn chain_conf(temp_dir: &TempDir) -> Conf {
    let mut conf = conf(temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().fragment_max_chain(16).archive_pass_interval(Duration::from_secs(3600));
    conf
}

/// Write the large document in pieces and the cell, archived, then a fragment over the large document's pieces: a
/// line past every archived one and a line written again, written before anything read the document and merged by
/// the next start; and judge that the document lies so (O228)
///
/// # Arguments
///
/// * `conf` - The server's settings, a small batch written as a fragment
/// * `dir` - The server's storage directory
async fn archived_under_a_fragment(conf: &Conf, dir: &Path) -> Result<(), TestError> {
    // the large document in pieces and the cell, archived, nothing resident
    archived(conf).await?;
    // two lines written over the large document's pieces unread, as a log's replay writes them
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    faults::blind_sorted_inserts(TableId::of("Line").0, true);
    let rewritten = Line {
        body: late_body("big"),
        ..line("big", REWRITTEN)
    };
    let written = write_lines(&client, vec![line("big", BIG_LINES), rewritten]).await;
    faults::blind_sorted_inserts(TableId::of("Line").0, false);
    written?;
    stop(pool).await?;
    // merged by the next start as a fragment over the pieces
    cycle(conf).await?;
    // the large document is its pieces with one fragment over them
    let chain = chains_on_disk(dir)[&line("big", 0).get_partition_key()].clone();
    assert!(chain.pieces.len() >= 8, "the large document lies in too few pieces: {chain:?}");
    assert_eq!(chain.fragments.len(), 1, "the lines over the large document were not one fragment: {chain:?}");
    Ok(())
}

/// A get of a partition in pieces with a fragment over it, every piece's and the fragment's decode stretched, leaves
/// its shard answering a resident get between them: the longest such get waits for a few records and never for the
/// whole chain, which the loader once folded in one poll before the loop deserialized the fold whole; and the
/// partition answers its archived lines, the fragment's new line, and the fragment's line over an archived one
/// ([O228](../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each))
#[tokio::test(flavor = "multi_thread")]
async fn a_get_of_pieces_under_a_fragment_holds_its_shard_a_piece_at_a_time() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = chain_conf(&temp_dir);
    archived_under_a_fragment(&conf, temp_dir.path()).await?;
    // nothing resident after a start, the cell read once so it stays
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    let client = Arc::new(client);
    assert_eq!(count(&client, LineGet::new(vec!["cell".to_owned()])).await?, CELL_LINES, "the cell's lines");
    // every record's decode held on the shard's cpu from here
    faults::stretch_piece_decodes(Some(STRETCH));
    let decoded_before = faults::piece_decodes_stretched();
    // an archived line of the large document and the fragment's new one, whose get reads every piece and the fragment
    let big = tokio::spawn({
        let client = client.clone();
        async move {
            let keys = vec![format!("{:06}", 200), format!("{BIG_LINES:06}")];
            count(&client, LineGet::new(vec!["big".to_owned()]).sort_keys(keys)).await
        }
    });
    // the cell got back to back while the large get reads
    let waits = cell_waits_beside(&client, &big).await?;
    let big_lines = big.await.expect("the large get's task")?;
    faults::stretch_piece_decodes(None);
    let stretched = faults::piece_decodes_stretched() - decoded_before;
    // the whole document reads after, and the line the fragment wrote again holds the fragment's body
    let whole = count(&client, LineGet::new(vec!["big".to_owned()])).await?;
    let rewritten = body_of(&client, "big", REWRITTEN).await?;
    stop(pool).await?;
    assert_eq!(big_lines, 2, "the large get's archived line and the fragment's");
    assert_eq!(whole, BIG_LINES + 1, "the document's lines under its fragment");
    assert_eq!(rewritten, Some(late_body("big")), "the line the fragment wrote over an archived one");
    assert_a_piece_at_a_time(&waits, stretched, STRETCH, "a get's read of pieces under a fragment");
    Ok(())
}

/// A get's merge of a partition in pieces with a fragment over it under a resident row, every piece's and the
/// fragment's decode stretched, leaves its shard answering a resident get between them, and the merged partition
/// answers its archived lines, the fragment's, and the resident one over all of them (O228)
#[tokio::test(flavor = "multi_thread")]
async fn a_gets_merge_of_pieces_under_a_fragment_holds_its_shard_a_piece_at_a_time() -> Result<(), TestError> {
    let _turn = TURN.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp_dir = utils::test_dir();
    let conf = chain_conf(&temp_dir);
    archived_under_a_fragment(&conf, temp_dir.path()).await?;
    // nothing resident after a start, the cell read once so it stays
    let (client, pool) = utils::start_with_conf::<MergesDb>(conf.clone()).await?;
    let client = Arc::new(client);
    assert_eq!(count(&client, LineGet::new(vec!["cell".to_owned()])).await?, CELL_LINES, "the cell's lines");
    // a line written over the chain before anything read it, held alone over it, so its get is a merge
    faults::blind_sorted_inserts(TableId::of("Line").0, true);
    let written = write_lines(&client, vec![line("big", BIG_LINES + 1)]).await;
    faults::blind_sorted_inserts(TableId::of("Line").0, false);
    written?;
    // every record's decode held on the shard's cpu from here
    faults::stretch_piece_decodes(Some(STRETCH));
    let decoded_before = faults::piece_decodes_stretched();
    // an archived line, the fragment's and the resident one, whose get merges the chain under the resident line
    let big = tokio::spawn({
        let client = client.clone();
        async move {
            let keys = vec![format!("{:06}", 200), format!("{BIG_LINES:06}"), format!("{:06}", BIG_LINES + 1)];
            count(&client, LineGet::new(vec!["big".to_owned()]).sort_keys(keys)).await
        }
    });
    // the cell got back to back while the large get merges
    let waits = cell_waits_beside(&client, &big).await?;
    let big_lines = big.await.expect("the large get's task")?;
    faults::stretch_piece_decodes(None);
    let stretched = faults::piece_decodes_stretched() - decoded_before;
    // the whole document reads after the merge, the fragment's line over an archived one among it
    let whole = count(&client, LineGet::new(vec!["big".to_owned()])).await?;
    let rewritten = body_of(&client, "big", REWRITTEN).await?;
    stop(pool).await?;
    assert_eq!(big_lines, 3, "the large get's archived line, the fragment's and the resident one");
    assert_eq!(whole, BIG_LINES + 2, "the merged document's lines");
    assert_eq!(rewritten, Some(late_body("big")), "the line the fragment wrote over an archived one");
    assert_a_piece_at_a_time(&waits, stretched, STRETCH, "a get's merge of pieces under a fragment");
    Ok(())
}
