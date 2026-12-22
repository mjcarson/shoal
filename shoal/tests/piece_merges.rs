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

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::conf::Conf;
use shoal::server::faults;
use shoal::shared::identity::TableId;
use shoal::shared::protocol::error::ErrorCode;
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
