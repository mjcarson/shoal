//! Integration tests for large sorted partitions written as bounded records (F133)
//!
//! A merge writes a sorted partition past `max_record_bytes` as a base and the pieces its rows
//! continue in, each a record of at most the bound, so no reader verifies or folds more than one
//! record without a yield between them ([F133](../../docs/src/features/bounded-records.md)). These
//! drive a standalone node of one shard through its writes, restarts, archive passes and walks, and
//! read the table's map off disk between them to see what a merge wrote.
//!
//! The timing of what a page of a large partition holds its shard for, which F133 measured here, is
//! `page_holds`'s since [Resolved #375](../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md): a binary of its own, whose
//! allocator a run chooses.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::server::conf::Conf;
use shoal::server::shard::walk::{WalkAsk, WalkPage};
use shoal::shared::identity::TableId;
use shoal::shared::placement::tablet_of;
use shoal::shared::protocol::admin::WalkClass;
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::queries::SortRange;
use shoal::shared::traits::{PartitionKeySupport, RkyvSupport};
use shoal::storage::fs::conf::{
    FileSystemLatencyWriterConf, FileSystemTableConf, FileSystemThroughputWriterConf,
};
use shoal::storage::fs::{record_checksum, ArchiveMap, ChainEntry, UNPACKED_BASE_RECORDS};
use shoal::storage::FileSystem;
use shoal::tables::walk::walked_sorted;
use shoal::tables::PersistentSortedTable;
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable};
use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::Path;
use std::time::{Duration, Instant};
use tempfile::TempDir;

mod utils;

use utils::TestError;

/// A line of a document: a sorted table whose partitions grow past a record's bound
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "PiecesDb")]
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
pub struct PiecesDb {
    /// The documents' lines
    pub lines: PersistentSortedTable<Line, FileSystem>,
}

/// The client this database is spoken to with
type Client = shoal::client::Shoal<PiecesDbClient>;

/// The record bound the tests cut at: the smallest a table takes, so a partition of a few hundred
/// lines is written in several records
const BOUND: usize = 64 << 10;

/// The lines, each a model of what the table holds: by document, then sort key, the line's body
type Model = BTreeMap<String, BTreeMap<String, String>>;

/// One shard, a record bound, chains of three fragments, and an archive pass with no wait
///
/// # Arguments
///
/// * `temp_dir` - The server's storage directory
/// * `bound` - The most bytes a merge writes in one record
fn conf(temp_dir: &TempDir, bound: usize) -> Conf {
    // a single shard, so every partition is in one map and one merge writes it
    let mut conf = utils::build_single_shard_config(temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput
        .clone()
        .max_record_bytes(bound)
        .fragment_max_chain(3)
        .archive_pass_interval(Duration::ZERO);
    conf
}

/// A line of a document
///
/// # Arguments
///
/// * `doc` - The document
/// * `seq` - Where it falls
/// * `body` - What it holds
fn line(doc: &str, seq: usize, body: &str) -> Line {
    Line {
        doc: doc.to_owned(),
        seq: format!("{seq:06}"),
        body: body.to_owned(),
    }
}

/// Write lines a hundred to a bundle, each bundle answered before the next, and hold them in the
/// model
///
/// # Arguments
///
/// * `client` - The client to write through
/// * `model` - What the table holds
/// * `lines` - The lines
async fn write_lines(client: &Client, model: &mut Model, lines: Vec<Line>) -> Result<(), TestError> {
    for chunk in lines.chunks(100) {
        let mut query = client.query();
        for line in chunk {
            query = query.add(line.clone());
            model
                .entry(line.doc.clone())
                .or_default()
                .insert(line.seq.clone(), line.body.clone());
        }
        let mut stream = client.send(query).await?;
        while stream.next().await?.is_some() {}
    }
    Ok(())
}

/// The lines a get answered, as sort key and body, in the order it answered them
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `get` - The get
async fn lines_of(client: &Client, get: LineGet) -> Result<Vec<(String, String)>, TestError> {
    // a get that found nothing answers as one that did not succeed
    let response = match client.send_one(get).await {
        Ok(response) => response,
        Err(shoal::client::Errors::QueryDidNotSucceed { .. }) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut lines = Vec::new();
    if let Some(found) = response.access::<Line>()? {
        for access in found.iter() {
            let line = Line::deserialize(access).unwrap();
            lines.push((line.seq, line.body));
        }
    }
    Ok(lines)
}

/// Fail unless every way a get or an exists selects a document's lines answers as the model does
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `model` - What the table holds
/// * `doc` - The document
/// * `when` - When this is asked, for a failure's message
async fn assert_reads(client: &Client, model: &Model, doc: &str, when: &str) -> Result<(), TestError> {
    let held: Vec<(String, String)> = model
        .get(doc)
        .map(|lines| lines.iter().map(|(seq, body)| (seq.clone(), body.clone())).collect())
        .unwrap_or_default();
    let get = || LineGet::new(vec![doc.to_owned()]);
    // every line, in sort order
    assert_eq!(lines_of(client, get()).await?, held, "{doc}'s lines {when}");
    // a limit spanning records
    let limit = held.len() * 2 / 3;
    assert_eq!(lines_of(client, get().limit(limit)).await?, held[..limit].to_vec(), "{doc} limited {when}");
    // named lines from every record, and one it does not hold, each in the record that holds it,
    // answered in sort order as a get of named keys always is
    let named: Vec<String> = [held.len() - 1, 0, held.len() / 2, held.len() / 4]
        .iter()
        .map(|at| held[*at].0.clone())
        .chain(["999999".to_owned()])
        .collect();
    let expected: Vec<(String, String)> = held
        .iter()
        .filter(|(seq, _)| named.contains(seq))
        .cloned()
        .collect();
    assert_eq!(lines_of(client, get().sort_keys(named.clone())).await?, expected, "{doc} named {when}");
    // a range spanning records
    let (low, high) = (held[held.len() / 5].0.clone(), held[held.len() * 4 / 5].0.clone());
    let expected: Vec<(String, String)> = held
        .iter()
        .filter(|(seq, _)| *seq > low && *seq <= high)
        .cloned()
        .collect();
    let range = SortRange::new(Bound::Excluded(low), Bound::Included(high));
    assert_eq!(lines_of(client, get().sort_range(range)).await?, expected, "{doc} ranged {when}");
    // and an exists of a line in a late record and of one held nowhere
    let late = LineExists::new(vec![doc.to_owned()]).sort_keys(vec![held[held.len() - 2].0.clone()]);
    assert!(client.exists(late).await?, "{doc}'s late line {when}");
    let none = LineExists::new(vec![doc.to_owned()]).sort_keys(vec!["999999".to_owned()]);
    assert!(!client.exists(none).await?, "{doc}'s missing line {when}");
    Ok(())
}

/// Every partition of the table and its chain, read from its map on disk once its server stopped
///
/// # Arguments
///
/// * `dir` - The storage directory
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

/// A document's partition key, as its map names it
///
/// # Arguments
///
/// * `doc` - The document
fn key_of(doc: &str) -> u64 {
    // any line of it names its partition
    line(doc, 0, "").get_partition_key()
}

/// Start a server, give its start's merge and the passes behind it a moment, and stop it
///
/// # Arguments
///
/// * `conf` - The server's settings
async fn cycle(conf: &Conf) -> Result<(), TestError> {
    let (_client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    tokio::time::sleep(Duration::from_secs(2)).await;
    pool.exit()?;
    // the threads gone and the port released
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// Stop a server and let its port go
///
/// # Arguments
///
/// * `pool` - The server
async fn stop(pool: ShoalPool<PiecesDb>) -> Result<(), TestError> {
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// A body of a line, sized so a document of a few hundred lines passes the bound several times
///
/// # Arguments
///
/// * `tag` - What the body says it is
fn body(tag: &str) -> String {
    format!("{tag}:{}", "b".repeat(400))
}

/// A partition past the bound is written as a base and its pieces, each at most the bound, and
/// read back whole in place by every selection a get and an exists makes; fragments over its
/// pieces, an update that rewrites it, and a delete in one of its records all read back as a
/// model says (F133)
#[tokio::test]
async fn a_partition_past_the_bound_is_written_in_bounded_records() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, BOUND);
    let mut model = Model::new();
    // a large document and a small one, compacted by the next start
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let lines = (0..600).map(|seq| line("big", seq * 2, &body("first"))).collect();
    write_lines(&client, &mut model, lines).await?;
    let lines = (0..20).map(|seq| line("small", seq, &body("small"))).collect();
    write_lines(&client, &mut model, lines).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    // the large one is a base and its pieces, none past the bound; the small one one record
    let chains = chains_on_disk(temp_dir.path());
    let big = &chains[&key_of("big")];
    assert!(big.pieces.len() >= 3, "the large partition is {} records", 1 + big.pieces.len());
    assert!(big.fragments.is_empty());
    assert!(big.base_records().all(|record| record.size <= BOUND), "{big:?}");
    assert!(chains[&key_of("small")].is_single());
    // read off disk, nothing resident after a start, in place a record after another
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "in pieces").await?;
    assert_reads(&client, &model, "small", "whole").await?;
    // new lines between and after the old, and lines deleted from early and late records: a
    // fragment over the pieces
    let lines = (0..40).map(|seq| line("big", seq * 31 + 1, &body("second"))).collect();
    write_lines(&client, &mut model, lines).await?;
    for seq in [4usize, 600, 1180] {
        let seq = format!("{seq:06}");
        client.send_one(LineDelete::new("big".to_owned(), seq.clone())).await?;
        model.get_mut("big").expect("the document").remove(&seq);
    }
    stop(pool).await?;
    cycle(&conf).await?;
    let chains = chains_on_disk(temp_dir.path());
    let big = &chains[&key_of("big")];
    assert!(big.pieces.len() >= 3, "a fragment kept the pieces it was written over: {big:?}");
    assert_eq!(big.fragments.len(), 1, "the batch was written as a fragment: {big:?}");
    assert!(big.records().all(|record| record.size <= BOUND), "{big:?}");
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "with a fragment over its pieces").await?;
    // an update rewrites the partition whole, in fresh pieces, which ends its chain
    let target = model["big"].keys().nth(300).cloned().expect("a line");
    client
        .send_one(LineUpdate {
            partition_key: "big".to_owned(),
            sort_key: target.clone(),
            body: Some("updated".to_owned()),
        })
        .await?;
    model.get_mut("big").expect("the document").insert(target, "updated".to_owned());
    stop(pool).await?;
    cycle(&conf).await?;
    let chains = chains_on_disk(temp_dir.path());
    let big = &chains[&key_of("big")];
    assert!(big.pieces.len() >= 3 && big.fragments.is_empty(), "{big:?}");
    assert!(big.base_records().all(|record| record.size <= BOUND), "{big:?}");
    // and it all reads back after another restart, as written
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "rewritten whole").await?;
    assert_reads(&client, &model, "small", "beside it").await?;
    stop(pool).await?;
    Ok(())
}

/// An archive pass moves a partition in pieces record for record, and cuts one a build before
/// bounded records wrote whole as it moves it, so old data converges on bounded records (F133)
#[tokio::test]
async fn an_archive_pass_moves_pieces_and_cuts_a_whole_record() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // first without a bound to speak of, as a build before F133 wrote every partition, and with
    // no fragments, so a rewrite leaves its old records dead rather than lies over them
    let no_fragments = |mut conf: Conf| {
        let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
        *throughput = throughput.clone().fragment_max_chain(0);
        conf
    };
    let whole = no_fragments(conf(&temp_dir, 512 << 20));
    let bounded = no_fragments(conf(&temp_dir, BOUND));
    let mut model = Model::new();
    let fillers = |tag: &str| -> Vec<Line> {
        (0..40)
            .flat_map(|doc| (0..30).map(move |seq| (doc, seq)))
            .map(|(doc, seq)| line(&format!("filler-{doc:02}"), seq, &body(tag)))
            .collect()
    };
    let (client, pool) = utils::start_with_conf::<PiecesDb>(whole.clone()).await?;
    let lines = (0..600).map(|seq| line("legacy", seq, &body("legacy"))).collect();
    write_lines(&client, &mut model, lines).await?;
    write_lines(&client, &mut model, fillers("one")).await?;
    stop(pool).await?;
    cycle(&whole).await?;
    let legacy = chains_on_disk(temp_dir.path())[&key_of("legacy")].clone();
    assert!(legacy.is_single() && legacy.base.size > BOUND, "{legacy:?}");
    // the fillers rewritten under the bound, so the legacy partition's archive is mostly dead and
    // a pass moves what lives in it; a large document written now is written in pieces
    let (client, pool) = utils::start_with_conf::<PiecesDb>(bounded.clone()).await?;
    write_lines(&client, &mut model, fillers("two")).await?;
    let lines = (0..600).map(|seq| line("pieced", seq, &body("pieced"))).collect();
    write_lines(&client, &mut model, lines).await?;
    stop(pool).await?;
    let mut cut = None;
    for _ in 0..6 {
        cycle(&bounded).await?;
        let now = chains_on_disk(temp_dir.path())[&key_of("legacy")].clone();
        if !now.pieces.is_empty() {
            cut = Some(now);
            break;
        }
    }
    let cut = cut.expect("no pass cut the whole record into bounded records");
    assert!(cut.base_records().all(|record| record.size <= BOUND), "{cut:?}");
    let pieced = chains_on_disk(temp_dir.path())[&key_of("pieced")].clone();
    assert!(!pieced.pieces.is_empty(), "{pieced:?}");
    // the fillers rewritten again, so the pieced partition's archive is mostly dead too, and a
    // pass moves its records as they are
    let (client, pool) = utils::start_with_conf::<PiecesDb>(bounded.clone()).await?;
    write_lines(&client, &mut model, fillers("three")).await?;
    stop(pool).await?;
    let mut moved = None;
    for _ in 0..6 {
        cycle(&bounded).await?;
        let now = chains_on_disk(temp_dir.path())[&key_of("pieced")].clone();
        if now.base.archive != pieced.base.archive {
            moved = Some(now);
            break;
        }
    }
    let moved = moved.expect("no pass moved the partition in pieces");
    assert_eq!(moved.pieces.len(), pieced.pieces.len(), "its records moved as they lay");
    let sizes = |chain: &ChainEntry| chain.base_records().map(|record| record.size).collect::<Vec<_>>();
    assert_eq!(sizes(&moved), sizes(&pieced));
    // and everything reads back as written
    let (client, pool) = utils::start_with_conf::<PiecesDb>(bounded).await?;
    for doc in ["legacy", "pieced", "filler-00", "filler-39"] {
        assert_reads(&client, &model, doc, "after the passes").await?;
    }
    stop(pool).await?;
    Ok(())
}

/// One page of a walk of a document's tablet, as a scan's page is asked
///
/// # Arguments
///
/// * `pool` - The node
/// * `doc` - The document whose tablet is walked
fn scan_page(pool: &ShoalPool<PiecesDb>, doc: &str) -> WalkPage {
    let mut ask = WalkAsk::tablet(TableId::of("Line"), tablet_of(key_of(doc)) as u16);
    ask.class = WalkClass::Scan;
    ask.plan = true;
    match pool.walk(ask) {
        Ok(Ok(page)) => page,
        other => panic!("a page was refused: {other:?}"),
    }
}

/// The lines a page handed out of a document's partition, every piece read, and each piece's size
///
/// # Arguments
///
/// * `page` - The page
/// * `doc` - The document
fn walked_lines(page: &WalkPage, doc: &str) -> (Vec<(String, String)>, Vec<usize>) {
    let partition = page
        .partitions
        .iter()
        .find(|partition| partition.key == key_of(doc))
        .expect("the document's partition was handed out");
    // each piece names its live rows, and they add up to the partition's
    let mut rows = Vec::new();
    let mut sizes = Vec::new();
    for piece in partition.pieces() {
        sizes.push(piece.len());
        for line in walked_sorted::<Line>(piece).expect("a piece reads back") {
            rows.push((line.seq, line.body));
        }
    }
    assert_eq!(rows.len(), partition.rows as usize, "the pieces hold the partition's rows");
    (rows, sizes)
}

/// A scan's page hands out a partition in pieces a record at a time, each record read and folded
/// alone and handed out as it lies; one with a fragment over its pieces in folds of a step; and an
/// overlay over its pieces as the model holds it (F133,
/// [item 373](../../docs/src/appendix/resolved/whole-record-holds.md))
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_page_folds_a_partition_in_pieces_a_record_at_a_time() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, BOUND);
    let mut model = Model::new();
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let lines = (0..600).map(|seq| line("big", seq * 2, &body("first"))).collect();
    write_lines(&client, &mut model, lines).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    let chain = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    assert!(chain.pieces.len() >= 3, "{chain:?}");
    let held = |model: &Model| -> Vec<(String, String)> {
        model["big"].iter().map(|(seq, body)| (seq.clone(), body.clone())).collect()
    };
    // archived alone: a piece a record, read a record at a time
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let page = scan_page(&pool, "big");
    let (rows, sizes) = walked_lines(&page, "big");
    assert_eq!(rows, held(&model), "the pieces' lines");
    assert_eq!(sizes.len(), 1 + chain.pieces.len(), "a piece handed out a record");
    assert!(sizes.iter().all(|size| *size <= BOUND), "{sizes:?}");
    assert_eq!(page.archived, 1);
    assert!(page.reads >= chain.records().count() as u64, "each record read: {}", page.reads);
    // resident rows over its pieces: an overlay, folded over every record
    let lines = (0..30).map(|seq| line("big", seq * 41 + 1, &body("overlay"))).collect();
    write_lines(&client, &mut model, lines).await?;
    let (rows, _) = walked_lines(&scan_page(&pool, "big"), "big");
    assert_eq!(rows, held(&model), "an overlay over the pieces");
    stop(pool).await?;
    // compacted as a fragment over the pieces, then folded a step at a time
    cycle(&conf).await?;
    let chain = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    assert!(!chain.pieces.is_empty() && chain.fragments.len() == 1, "{chain:?}");
    let (_client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let (rows, sizes) = walked_lines(&scan_page(&pool, "big"), "big");
    assert_eq!(rows, held(&model), "a fragment over the pieces");
    assert!(sizes.len() > 1 && sizes.iter().all(|size| *size <= BOUND), "{sizes:?}");
    stop(pool).await?;
    Ok(())
}

/// One page of a walk of a document's tablet, as a scan's page is asked, or why it was refused
///
/// # Arguments
///
/// * `pool` - The node
/// * `doc` - The document whose tablet is walked
fn try_scan_page(pool: &ShoalPool<PiecesDb>, doc: &str) -> Result<WalkPage, (ErrorCode, String)> {
    let mut ask = WalkAsk::tablet(TableId::of("Line"), tablet_of(key_of(doc)) as u16);
    ask.class = WalkClass::Scan;
    ask.plan = true;
    match pool.walk(ask) {
        Ok(Ok(page)) => Ok(page),
        Ok(Err(refusal)) => Err((refusal.code, refusal.msg)),
        Err(error) => Err((ErrorCode::Unknown, format!("{error:?}"))),
    }
}

/// A piece that fails its checksum is refused by name, by a scan's page and by a get alike, and the
/// other pieces of its partition are never handed out without it (F133)
#[tokio::test(flavor = "multi_thread")]
async fn a_corrupt_piece_is_refused_by_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, BOUND);
    let mut model = Model::new();
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let lines = (0..600).map(|seq| line("big", seq, &body("big"))).collect();
    write_lines(&client, &mut model, lines).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    // a byte flipped in the middle of the partition's second record
    let chain = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    let piece = chain.pieces.first().expect("a piece");
    let path = temp_dir.path().join("Line").join("archives").join(piece.archive.to_string());
    let mut bytes = std::fs::read(&path)?;
    let at = usize::try_from(piece.offset).unwrap() + piece.size / 2;
    bytes[at] ^= 0xff;
    std::fs::write(&path, &bytes)?;
    // a scan's page refuses the partition by name, handing out nothing of it
    let (_client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    match try_scan_page(&pool, "big") {
        Err((ErrorCode::CorruptArchive, msg)) => assert!(msg.contains(&format!("{:016x}", key_of("big"))), "{msg}"),
        other => panic!("a page over a corrupt piece answered {:?}", other.map(|page| page.partitions.len())),
    }
    stop(pool).await?;
    // and a get of it, on a node started again, is refused, never answered with the pieces that verified
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    match client.send_one(LineGet::new(vec!["big".to_owned()])).await {
        Err(shoal::client::Errors::Server { code: ErrorCode::CorruptArchive, .. }) => (),
        Err(other) => panic!("a get of a partition with a corrupt piece was refused as {other:?}"),
        Ok(_) => panic!("a get of a partition with a corrupt piece was answered"),
    }
    stop(pool).await?;
    Ok(())
}

/// A piece that verifies against its checksum and does not validate as the table's partition type,
/// which the loader's check of it finds, is refused to a get by name, never answered with the pieces
/// before it, and the partition beside it still reads
/// ([O165](../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call))
#[tokio::test(flavor = "multi_thread")]
async fn a_piece_that_fails_its_check_is_refused_by_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, BOUND);
    let mut model = Model::new();
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let lines = (0..600).map(|seq| line("big", seq, &body("big"))).collect();
    write_lines(&client, &mut model, lines).await?;
    let lines = (0..20).map(|seq| line("small", seq, &body("small"))).collect();
    write_lines(&client, &mut model, lines).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    // the root of the partition's second record pointed nowhere, and the record's checksum made again
    // over what it now holds, so the read verifies it and only its check can refuse it
    let chain = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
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
    // a get of it is refused by name, never answered with the pieces that checked
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    match client.send_one(LineGet::new(vec!["big".to_owned()])).await {
        Err(shoal::client::Errors::Server { code: ErrorCode::CorruptArchive, .. }) => (),
        Err(other) => panic!("a get of a partition with a piece that fails its check was refused as {other:?}"),
        Ok(_) => panic!("a get of a partition with a piece that fails its check was answered"),
    }
    // and the small partition beside it reads as it was written
    assert_reads(&client, &model, "small", "beside a piece that failed its check").await?;
    stop(pool).await?;
    Ok(())
}

/// Every shard's canonical cut and digest of the table, which every layout of the same rows agrees on
///
/// # Arguments
///
/// * `pool` - The node
fn cuts_and_digest(pool: &ShoalPool<PiecesDb>) -> Result<(Vec<(u64, u64)>, (u64, u64)), TestError> {
    use shoal::shared::placement::TABLET_COUNT;
    // each shard's cut of every tablet, every record of it verified
    let answers = pool.replication_verb(shoal::server::replication::ReplicationVerb::Cut {
        table: TableId::of("Line"),
        tablets: (0..TABLET_COUNT).map(|tablet| tablet as u16).collect(),
    })?;
    let mut cuts = Vec::new();
    for answer in answers {
        let answer = answer.expect("a shard takes and reads its cut");
        assert_eq!(answer["integrity"], serde_json::json!("Verified"), "{answer}");
        cuts.push((answer["rows"].as_u64().unwrap_or(0), answer["digest"].as_u64().unwrap_or(0)));
    }
    // and the table's digest, every shard's summed
    let answers = pool.replication_verb(shoal::server::replication::ReplicationVerb::Digest {
        table: TableId::of("Line"),
    })?;
    let mut digest = (0u64, 0u64);
    for answer in answers {
        let answer = answer.expect("a shard digests");
        digest.0 += answer["rows"].as_u64().unwrap_or(0);
        digest.1 = digest.1.wrapping_add(answer["hash"].as_u64().unwrap_or(0));
    }
    Ok((cuts, digest))
}

/// A partition in pieces, with a fragment over them, cuts and digests as the same rows written whole
/// do, its pieces folded through the cut's own handles (F133)
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_in_pieces_cuts_and_digests_as_it_does_whole() -> Result<(), TestError> {
    let mut seen = Vec::new();
    let mut held = 0;
    for bound in [BOUND, 1 << 30] {
        let temp_dir = utils::test_dir();
        let conf = conf(&temp_dir, bound);
        let mut model = Model::new();
        let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
        let lines = (0..600).map(|seq| line("big", seq * 2, &body("big"))).collect();
        write_lines(&client, &mut model, lines).await?;
        stop(pool).await?;
        cycle(&conf).await?;
        // a fragment over it, compacted by the next start
        let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
        let lines = (0..20).map(|seq| line("big", seq * 61 + 1, &body("late"))).collect();
        write_lines(&client, &mut model, lines).await?;
        stop(pool).await?;
        cycle(&conf).await?;
        let chain = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
        assert_eq!(chain.pieces.is_empty(), bound > BOUND, "{chain:?}");
        let (_client, pool) = utils::start_with_conf::<PiecesDb>(conf).await?;
        seen.push(cuts_and_digest(&pool)?);
        stop(pool).await?;
        held = model["big"].len() as u64;
    }
    assert_eq!(seen[0], seen[1], "in pieces against whole");
    assert_eq!(seen[0].1 .0, held, "every row digested");
    Ok(())
}

/// A rehome to fewer executors copies every record of a partition in pieces, and it reads back whole
/// from the executor it moved to (F133)
#[tokio::test(flavor = "multi_thread")]
async fn a_rehome_moves_every_record_of_a_partition_in_pieces() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let at_cores = |cores: usize| {
        let mut conf = conf(&temp_dir, BOUND);
        conf.resources.cores = Some(cores);
        conf
    };
    let mut model = Model::new();
    // documents enough to land on every executor of four, each past the bound
    let docs: Vec<String> = (0..8).map(|doc| format!("doc-{doc}")).collect();
    let (client, pool) = utils::start_with_conf::<PiecesDb>(at_cores(4)).await?;
    for doc in &docs {
        let lines = (0..400).map(|seq| line(doc, seq, &body(doc))).collect();
        write_lines(&client, &mut model, lines).await?;
    }
    stop(pool).await?;
    // a start at four merges them in pieces, and one at two rehomes the vanished executors' records
    cycle(&at_cores(4)).await?;
    let (client, pool) = utils::start_with_conf::<PiecesDb>(at_cores(2)).await?;
    assert!(pool.rehome().is_some(), "the start at two executors ran no rehome");
    for doc in &docs {
        assert_reads(&client, &model, doc, "after a rehome").await?;
    }
    stop(pool).await?;
    Ok(())
}

/// A body wide enough that a document of a few thousand lines passes 128 records at the bound
///
/// # Arguments
///
/// * `tag` - What the body says it is
fn wide_body(tag: &str) -> String {
    format!("{tag}:{}", "w".repeat(4000))
}

/// A document's lines held in the model, in sort order
///
/// # Arguments
///
/// * `model` - What the table holds
/// * `doc` - The document
fn held_lines(model: &Model, doc: &str) -> Vec<(String, String)> {
    model[doc].iter().map(|(seq, body)| (seq.clone(), body.clone())).collect()
}

/// A partition past 128 records at its bound is written in as many records as hold it within the
/// bound, its pieces packed in its index's slot, and every read takes it back whole: a get and an
/// exists in place, a scan's page a record at a time, after a restart, and with a fragment over its
/// pieces ([O164](../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones))
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_past_128_records_keeps_its_bound() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let mut conf = conf(&temp_dir, BOUND);
    // room for the partition resident and for a scan's page holding all of it
    conf.resources.memory = 1 << 30;
    conf.resources.scan_memory = Some(64 << 20);
    let mut model = Model::new();
    // about 20 MiB of lines in one partition, three hundred records at the bound
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let lines = (0..5000).map(|seq| line("huge", seq * 2, &wide_body("first"))).collect();
    write_lines(&client, &mut model, lines).await?;
    stop(pool).await?;
    cycle(&conf).await?;
    // more records than a slot names a cell each, none past the bound
    let chain = chains_on_disk(temp_dir.path())[&key_of("huge")].clone();
    assert!(1 + chain.pieces.len() > UNPACKED_BASE_RECORDS, "the partition is {} records", 1 + chain.pieces.len());
    assert!(chain.fragments.is_empty());
    let past: Vec<usize> = chain.base_records().map(|record| record.size).filter(|size| *size > BOUND).collect();
    assert!(past.is_empty(), "records past the bound: {past:?}");
    // read off disk in place, then by a scan's page a record at a time
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "huge", "in packed pieces").await?;
    let (rows, sizes) = walked_lines(&scan_page(&pool, "huge"), "huge");
    assert_eq!(rows, held_lines(&model, "huge"), "a scan's page of the packed pieces");
    assert_eq!(sizes.len(), 1 + chain.pieces.len(), "a piece handed out a record");
    // new lines between the old and lines deleted from early and late records, a batch within the
    // bound: a fragment over the packed pieces
    let lines = (0..10).map(|seq| line("huge", seq * 997 + 1, &body("second"))).collect();
    write_lines(&client, &mut model, lines).await?;
    for seq in [4usize, 5000, 9990] {
        let seq = format!("{seq:06}");
        client.send_one(LineDelete::new("huge".to_owned(), seq.clone())).await?;
        model.get_mut("huge").expect("the document").remove(&seq);
    }
    stop(pool).await?;
    cycle(&conf).await?;
    let over = chains_on_disk(temp_dir.path())[&key_of("huge")].clone();
    assert_eq!(over.pieces, chain.pieces, "a fragment kept the packed pieces it was written over");
    assert_eq!(over.fragments.len(), 1, "the batch was written as a fragment: {:?}", over.fragments);
    // and it reads back whole, in place and by a scan's page, after another restart
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "huge", "with a fragment over its packed pieces").await?;
    let (rows, _) = walked_lines(&scan_page(&pool, "huge"), "huge");
    assert_eq!(rows, held_lines(&model, "huge"), "a scan's page of a fragment over packed pieces");
    stop(pool).await?;
    Ok(())
}

/// The data and control ports of the cluster of one's block: fixed, and under 32768 so no client's
/// ephemeral port can hold them
const CLUSTER_PORTS: (u16, u16) = (23_791, 23_792);

/// Ask a cluster node's control plane for an operation as the process, again under the same
/// operation while it has no leader or its view is behind, as the cluster fixture's children ask
///
/// # Arguments
///
/// * `pool` - The node
/// * `kind` - The operation
fn admin(pool: &ShoalPool<PiecesDb>, kind: shoal::server::AdminKind) {
    use shoal::shared::protocol::admin::AdminOutcome;
    let op = shoal::uuid::Uuid::new_v4();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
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
fn wait_activated(pool: &ShoalPool<PiecesDb>, wire: u8) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while pool.map().expect("a map").activated_wire < wire {
        assert!(Instant::now() < deadline, "wire {wire} was never activated on the node's map");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Seal the node's WAL segments and merge them, until the table's map names a partition in more
/// records than `more_than`, and answer the most records any partition is in
///
/// # Arguments
///
/// * `pool` - The node
/// * `more_than` - The records a partition has to pass
fn merged_past(pool: &ShoalPool<PiecesDb>, more_than: u64) -> Result<u64, TestError> {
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
        if most > more_than {
            return Ok(most);
        }
        assert!(Instant::now() < deadline, "no partition passed {more_than} records: {most}");
    }
}

/// A cluster node cuts a partition into no more records than a slot names a cell each until the
/// wire that packs them is activated, since a build before it cannot read a packed slot, and into
/// as many as hold it within the bound after
/// ([O164](../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones))
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_packs_pieces_only_once_its_wire_is_activated() -> Result<(), TestError> {
    use shoal::server::conf::Cluster as ClusterConf;
    use shoal::server::AdminKind;
    use shoal::shared::protocol::{ORDERED_WIRE_VERSION, PACKED_PIECES_WIRE_VERSION};
    let temp_dir = utils::test_dir();
    // a cluster of one, its control thread sharing cpu 0
    let cluster = ClusterConf::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(CLUSTER_PORTS.0)
        .control_port(CLUSTER_PORTS.1);
    let mut conf = conf(&temp_dir, BOUND).cluster(cluster);
    conf.resources.memory = 1 << 30;
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf).await?;
    // its tablets placed on it, activated to the wire before O164's
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    admin(&pool, AdminKind::Activate { wire: ORDERED_WIRE_VERSION });
    wait_activated(&pool, ORDERED_WIRE_VERSION);
    // writes admitted once its map places the tablets
    let mut model = Model::new();
    let deadline = Instant::now() + Duration::from_secs(60);
    while let Err(error) = write_lines(&client, &mut model, vec![line("probe", 0, "probe")]).await {
        assert!(Instant::now() < deadline, "writes were never admitted: {error:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // a partition three hundred records hold at the bound is cut into the 128 a slot names
    let lines = (0..5000).map(|seq| line("huge", seq * 2, &wide_body("first"))).collect();
    write_lines(&client, &mut model, lines).await?;
    let most = tokio::task::block_in_place(|| merged_past(&pool, 1))?;
    assert!(
        most <= UNPACKED_BASE_RECORDS as u64 && most > UNPACKED_BASE_RECORDS as u64 / 2,
        "below wire 23 a partition is cut into at most a slot's count, and fills it: {most}"
    );
    // once the wire is activated, an update rewrites it whole in as many as hold it at the bound
    admin(&pool, AdminKind::Activate { wire: PACKED_PIECES_WIRE_VERSION });
    wait_activated(&pool, PACKED_PIECES_WIRE_VERSION);
    let target = model["huge"].keys().nth(2500).cloned().expect("a line");
    client
        .send_one(LineUpdate {
            partition_key: "huge".to_owned(),
            sort_key: target.clone(),
            body: Some("updated".to_owned()),
        })
        .await?;
    model.get_mut("huge").expect("the document").insert(target, "updated".to_owned());
    let most = tokio::task::block_in_place(|| merged_past(&pool, UNPACKED_BASE_RECORDS as u64))?;
    assert!(most > UNPACKED_BASE_RECORDS as u64, "{most} records");
    // and it reads back whole
    assert_reads(&client, &model, "huge", "packed on a cluster node").await?;
    stop(pool).await?;
    Ok(())
}
