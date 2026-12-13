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

/// Hold every chain read off disk to the live rows it keeps, and answer how many it held: every chain here was
/// written by a node that counts them, so one with nothing over its base and pieces keeps every line the model
/// holds of its document, and one with fragments over them still keeps its base's and pieces' count
/// ([O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
///
/// # Arguments
///
/// * `chains` - The chains on disk, by partition key
/// * `model` - What the table holds
/// * `when` - What the chains were last written by, for a failure
fn assert_counts(chains: &BTreeMap<u64, ChainEntry>, model: &Model, when: &str) -> usize {
    let mut held = 0;
    for (doc, lines) in model {
        // a document of no lines is pruned, and one of another shard's map is not read here
        let Some(chain) = chains.get(&key_of(doc)) else {
            continue;
        };
        if chain.fragments.is_empty() {
            assert_eq!(chain.rows, Some(lines.len() as u32), "{doc}'s live rows {when}: {chain:?}");
        } else {
            assert!(chain.rows.is_some(), "{doc}'s base and pieces counted under its fragments {when}: {chain:?}");
        }
        held += 1;
    }
    held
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
    // each whole merge kept its partition's live rows, in pieces and in one record (O203)
    assert_eq!(assert_counts(&chains, &model, "by a whole merge"), 2);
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
    // and the count of the base and pieces under it, which a fragment never moves (O203)
    assert_eq!(big.rows, Some(600), "a fragment kept its base's count: {big:?}");
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "with a fragment over its pieces").await?;
    // an update ends its chain: its fragment's rows and the update merged into the pieces they land in,
    // which this fragment's spread writes make every piece (O167)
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
    // the count less the rewritten pieces' rows before and plus theirs after, its fragment's among them (O203)
    assert_eq!(assert_counts(&chains, &model, "by a piece merge over a fragment"), 2);
    // and it all reads back after another restart, as written
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "its chain merged").await?;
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
    // every partition the passes moved keeps its count: one cut from a whole record, records moved as they lay,
    // and single records gathered alone (O203)
    assert_eq!(assert_counts(&chains_on_disk(temp_dir.path()), &model, "by the passes"), 42);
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

/// A body past a step's bytes, which an encode step takes as a piece alone and a merge writes as a
/// record alone at the bound
///
/// # Arguments
///
/// * `tag` - What the body says it is
fn lone_body(tag: &str) -> String {
    format!("{tag}:{}", "L".repeat(200_000))
}

/// Hold a scan's page of a document to the lines the model holds and a get reads, and, unless a
/// fragment may hold one, each line past a step's bytes to a piece of its own, handed out where it lay
///
/// # Arguments
///
/// * `pool` - The node
/// * `client` - The client to read through
/// * `model` - What the table holds
/// * `doc` - The document
/// * `alone` - Whether each line past a step's bytes is a piece of its own
/// * `when` - What the table holds now, for an assertion's message
async fn assert_lone_walk(
    pool: &ShoalPool<PiecesDb>,
    client: &Client,
    model: &Model,
    doc: &str,
    alone: bool,
    when: &str,
) -> Result<(), TestError> {
    let page = scan_page(pool, doc);
    let (rows, _) = walked_lines(&page, doc);
    assert_eq!(rows, held_lines(model, doc), "{when}: a scan's page");
    assert_reads(client, model, doc, when).await?;
    if alone {
        // every piece holding a line past a step holds that line alone
        let partition = page
            .partitions
            .iter()
            .find(|partition| partition.key == key_of(doc))
            .expect("the document's partition was handed out");
        let lone = model[doc].values().filter(|body| body.len() > 100_000).count();
        let mut pieces = 0;
        for piece in partition.pieces() {
            let lines = walked_sorted::<Line>(piece).expect("a piece reads back");
            if lines.iter().any(|line| line.body.len() > 100_000) {
                assert_eq!(lines.len(), 1, "{when}: a line past a step shares a piece of {} lines", lines.len());
                pieces += 1;
            }
        }
        assert_eq!(pieces, lone, "{when}: lines past a step in pieces of their own");
    }
    Ok(())
}

/// A partition holding a line past a step's bytes, which every walk hands out where it lies rather
/// than writing it again, hands out the lines a get reads: resident beside a deleted line, archived as
/// a record of its own, under new lines written over its archive, hidden by a small line written over
/// it while a new such line lies over the archive, and with a fragment over its pieces
/// ([item 377](../../docs/src/appendix/resolved/resident-row-held-once.md))
#[tokio::test(flavor = "multi_thread")]
async fn every_walk_of_a_lone_row_past_a_step_hands_out_what_a_get_reads() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, BOUND);
    let mut model = Model::new();
    // two hundred lines at even places, a line past a step's bytes at an odd one among them, and a
    // line deleted, all resident
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let lines = (0..200).map(|seq| line("lone", seq * 2, &body("first"))).collect();
    write_lines(&client, &mut model, lines).await?;
    write_lines(&client, &mut model, vec![line("lone", 101, &lone_body("first"))]).await?;
    let gone = format!("{:06}", 40);
    client.send_one(LineDelete::new("lone".to_owned(), gone.clone())).await?;
    model.get_mut("lone").expect("the document").remove(&gone);
    assert_lone_walk(&pool, &client, &model, "lone", true, "resident").await?;
    stop(pool).await?;
    // archived by a start, its lone line a record of its own
    cycle(&conf).await?;
    let chain = chains_on_disk(temp_dir.path())[&key_of("lone")].clone();
    assert!(chain.pieces.len() >= 2, "{chain:?}");
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_lone_walk(&pool, &client, &model, "lone", true, "archived").await?;
    // lines written over its archive either side of the lone one, an overlay
    let lines = vec![line("lone", 51, &body("overlay")), line("lone", 151, &body("overlay"))];
    write_lines(&client, &mut model, lines).await?;
    assert_lone_walk(&pool, &client, &model, "lone", true, "an archived lone line under new lines").await?;
    // a new lone line over the archive, and the archived one written again small, which hides it
    let lines = vec![line("lone", 251, &lone_body("new")), line("lone", 101, &body("again"))];
    write_lines(&client, &mut model, lines).await?;
    assert_lone_walk(&pool, &client, &model, "lone", true, "a new lone line over the archive").await?;
    stop(pool).await?;
    // merged by a start, then read with whatever fragment the merge left over its pieces
    cycle(&conf).await?;
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_lone_walk(&pool, &client, &model, "lone", false, "merged").await?;
    stop(pool).await?;
    drop(client);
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

/// A rehome to fewer executors copies every record of a partition in pieces, its pieces over two archives
/// once a merge rewrote one of them (O167), and it reads back whole from the executor it moved to (F133)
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
    // a start at four merges them in pieces
    cycle(&at_cores(4)).await?;
    // and a line of each updated, so the next start's merge rewrites its piece alone and each partition
    // lies over two archives (O167)
    let (client, pool) = utils::start_with_conf::<PiecesDb>(at_cores(4)).await?;
    for doc in &docs {
        let middle = model[doc].keys().nth(200).cloned().expect("a line");
        update_line(&client, &mut model, doc, &middle, "updated").await?;
    }
    stop(pool).await?;
    cycle(&at_cores(4)).await?;
    // then one at two rehomes the vanished executors' records
    let (client, pool) = utils::start_with_conf::<PiecesDb>(at_cores(2)).await?;
    assert!(pool.rehome().is_some(), "the start at two executors ran no rehome");
    for doc in &docs {
        assert_reads(&client, &model, doc, "after a rehome").await?;
    }
    stop(pool).await?;
    // and the first executor's partitions, those it took in among them, keep their counts (O203)
    assert!(assert_counts(&chains_on_disk(temp_dir.path()), &model, "by a rehome") > 0);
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
///
/// Returns the operation's id, which a backup's or a restore's record is read by.
fn admin(pool: &ShoalPool<PiecesDb>, kind: shoal::server::AdminKind) -> shoal::uuid::Uuid {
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
            Ok(AdminOutcome::Applied { .. } | AdminOutcome::Repeated { .. }) => return op,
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

/// The ports of the clusters of one the snapshot rows start, each a pair of its own under 32768, so no
/// row's node waits on another's or on a port a closed one left in `TIME_WAIT`
/// ([O166](../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record))
const SNAPSHOT_PORTS: [(u16, u16); 5] = [
    (23_793, 23_794),
    (23_795, 23_796),
    (23_797, 23_798),
    (23_799, 23_800),
    (23_801, 23_802),
];

/// A record bound four times the tests' own, which a receiver cuts a partition again at when its
/// snapshot carries the partition whole
const LARGER_BOUND: usize = BOUND * 4;

/// One shard in a cluster of one at a record bound, every partition merged whole, so a partition past
/// the bound is a base and its pieces with nothing written over them
///
/// # Arguments
///
/// * `temp_dir` - The node's storage directory
/// * `bound` - The most bytes a merge writes in one record
/// * `ports` - The cluster's data and control ports
fn cluster_conf(temp_dir: &TempDir, bound: usize, ports: (u16, u16)) -> Conf {
    use shoal::server::conf::Cluster as ClusterConf;
    // a single shard, its throughput writer at the bound and writing no fragments
    let mut conf = utils::build_single_shard_config(temp_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(bound).fragment_max_chain(0);
    conf.resources.memory = 1 << 30;
    // a cluster of one, its control thread sharing cpu 0
    let cluster = ClusterConf::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(ports.0)
        .control_port(ports.1);
    conf.cluster(cluster)
}

/// Start a cluster of one, place its tablets on it and activate a wire version
///
/// # Arguments
///
/// * `conf` - Its configuration
/// * `wire` - The wire version to activate
async fn cluster_of_one(conf: Conf, wire: u8) -> Result<(Client, ShoalPool<PiecesDb>), TestError> {
    use shoal::server::AdminKind;
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf).await?;
    admin(&pool, AdminKind::Initialize { nodes: vec![pool.identity().node] });
    admin(&pool, AdminKind::Activate { wire });
    wait_activated(&pool, wire);
    Ok((client, pool))
}

/// Write a document past the bound and a small one through a cluster of one, once its writes are
/// admitted, and merge them until the large one is in pieces
///
/// # Arguments
///
/// * `client` - The client to write through
/// * `pool` - The node
/// * `model` - What the table holds
///
/// Returns the most records any partition is written in.
async fn fill(client: &Client, pool: &ShoalPool<PiecesDb>, model: &mut Model) -> Result<u64, TestError> {
    // writes admitted once its map places the tablets
    let deadline = Instant::now() + Duration::from_secs(60);
    while let Err(error) = write_lines(client, model, vec![line("small", 0, "small")]).await {
        assert!(Instant::now() < deadline, "writes were never admitted: {error:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // about 4 MiB of lines in one document, some sixty records at the bound
    let lines = (0..1000).map(|seq| line("huge", seq * 2, &wide_body("first"))).collect();
    write_lines(client, model, lines).await?;
    tokio::task::block_in_place(|| merged_past(pool, 16))
}

/// Read a cluster node's operation record by its status verb until every group of it is done
///
/// # Arguments
///
/// * `pool` - The node
/// * `status` - The status verb of the operation, a backup's or a restore's
fn wait_done(pool: &ShoalPool<PiecesDb>, status: shoal::server::AdminKind) -> serde_json::Value {
    use shoal::shared::protocol::admin::AdminOutcome;
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let version = pool.topology().expect("a topology").version;
        let response = pool
            .admin(shoal::server::AdminRequest {
                op: shoal::uuid::Uuid::new_v4(),
                expected_version: version,
                kind: status.clone(),
            })
            .expect("an admin answer");
        if let Ok(AdminOutcome::Read(record)) = &response.outcome {
            // every group of it at its last phase
            let done = record["groups"].as_object().is_some_and(|groups| {
                !groups.is_empty() && groups.values().all(|group| group["phase"] == "Done")
            });
            // and a backup's record beside its files, which a restore reads first (item 322)
            let recorded = !matches!(status, shoal::server::AdminKind::BackupStatus { .. })
                || record["path"].as_str().is_some_and(|path| {
                    let op = match &status {
                        shoal::server::AdminKind::BackupStatus { op } => op.to_string(),
                        _ => String::new(),
                    };
                    Path::new(path).join(op).join("backup.json").is_file()
                });
            if done && recorded {
                return record.clone();
            }
        }
        assert!(Instant::now() < deadline, "{status:?} never finished: {:?}", response.outcome);
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Back a cluster of one's tables up under a directory, and answer the backup's directory and how
/// many records its files hold together
///
/// # Arguments
///
/// * `pool` - The node
/// * `under` - The directory backups go under
fn back_up(pool: &ShoalPool<PiecesDb>, under: &Path) -> (std::path::PathBuf, u64) {
    use shoal::server::AdminKind;
    let op = admin(pool, AdminKind::Backup { table: None, path: under.display().to_string() });
    let record = wait_done(pool, AdminKind::BackupStatus { op });
    // the records of every file the backup wrote
    let mut records = 0;
    for (group, progress) in record["groups"].as_object().expect("groups") {
        let written = &progress["outcome"]["Written"];
        assert!(written.is_object(), "group {group} came to {}", progress["outcome"]);
        records += written["records"].as_u64().expect("a count of records");
    }
    (under.join(op.to_string()), records)
}

/// Each group's outcome in an operation's record
///
/// # Arguments
///
/// * `record` - The record
fn outcomes(record: &serde_json::Value) -> Vec<serde_json::Value> {
    record["groups"]
        .as_object()
        .expect("groups")
        .values()
        .map(|progress| progress["outcome"].clone())
        .collect()
}

/// Restore a backup into a cluster of one, and answer the restore's id and each group's outcome
///
/// # Arguments
///
/// * `pool` - The node
/// * `backup` - The backup's directory
fn restore(pool: &ShoalPool<PiecesDb>, backup: &Path) -> (shoal::uuid::Uuid, Vec<serde_json::Value>) {
    use shoal::server::AdminKind;
    let op = admin(pool, AdminKind::Restore { path: backup.display().to_string() });
    let record = wait_done(pool, AdminKind::RestoreStatus { op });
    (op, outcomes(&record))
}

/// Drive every group a finished restore failed again, a cluster restoring once, and answer each
/// group's outcome once every one is restored
///
/// # Arguments
///
/// * `pool` - The node
/// * `op` - The restore
fn retry_restore(pool: &ShoalPool<PiecesDb>, op: shoal::uuid::Uuid) -> Vec<serde_json::Value> {
    use shoal::server::AdminKind;
    admin(pool, AdminKind::RetryRestore { restore: op });
    // done again, and this time restored, since the record reads done until the retry drives it
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let outcomes = outcomes(&wait_done(pool, AdminKind::RestoreStatus { op }));
        if outcomes.iter().all(|outcome| outcome["Restored"].is_object()) {
            return outcomes;
        }
        assert!(Instant::now() < deadline, "the retried restore came to {outcomes:?}");
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// Every line of a document a get answers, held to the model: `assert_reads` for a document of one
/// line, which it cannot cut into ranges
///
/// # Arguments
///
/// * `client` - The client to read through
/// * `model` - What the table holds
/// * `doc` - The document
async fn assert_lines(client: &Client, model: &Model, doc: &str) -> Result<(), TestError> {
    assert_eq!(lines_of(client, LineGet::new(vec![doc.to_owned()])).await?, held_lines(model, doc), "{doc}'s lines");
    Ok(())
}

/// The most records any partition of the table is written in on a node, read from its map
///
/// # Arguments
///
/// * `pool` - The node
fn most_records(pool: &ShoalPool<PiecesDb>) -> Result<u64, TestError> {
    use shoal::server::replication::ReplicationVerb;
    let mut most = 0;
    for answer in pool.replication_verb(ReplicationVerb::FieldsRecords { table: TableId::of("Line") })? {
        let answer = answer.expect("a shard reads its map");
        most = most.max(answer["most_records"].as_u64().unwrap_or(0));
    }
    Ok(most)
}

/// How many partitions of the table a node's maps keep the live rows of, and the rows they keep
/// ([O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
///
/// # Arguments
///
/// * `pool` - The node
fn counted_of(pool: &ShoalPool<PiecesDb>) -> Result<(u64, u64), TestError> {
    use shoal::server::replication::ReplicationVerb;
    let mut counted = (0, 0);
    for answer in pool.replication_verb(ReplicationVerb::FieldsRecords { table: TableId::of("Line") })? {
        let answer = answer.expect("a shard reads its map");
        counted.0 += answer["counted"].as_u64().unwrap_or(0);
        counted.1 += answer["counted_rows"].as_u64().unwrap_or(0);
    }
    Ok(counted)
}

/// Seal the node's WAL segments and merge them until its maps keep the live rows of at least some partitions,
/// and answer what they keep
///
/// # Arguments
///
/// * `pool` - The node
/// * `partitions` - The partitions to wait for
fn counted_at_least(pool: &ShoalPool<PiecesDb>, partitions: u64) -> Result<(u64, u64), TestError> {
    use shoal::server::replication::ReplicationVerb;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        // every segment sealed and handed to its compactor, then a moment for the merge
        pool.replication_verb(ReplicationVerb::Rotate)?;
        pool.replication_verb(ReplicationVerb::Compact)?;
        std::thread::sleep(Duration::from_millis(500));
        let counted = counted_of(pool)?;
        if counted.0 >= partitions {
            return Ok(counted);
        }
        assert!(Instant::now() < deadline, "the maps never counted {partitions} partitions: {counted:?}");
    }
}

/// The ports of the cluster of one the counted rows' row starts, under 32768 (O203)
const COUNTED_PORTS: (u16, u16) = (23_805, 23_806);

/// A cluster node keeps no partition's live rows in its map until the wire that counts them is activated,
/// since a build before it ends its map's intent log at a counted chain's intent and strides a page of
/// counted slots wrong, and keeps them for every partition it writes whole after, in pieces and in one
/// record, each read back as written; a partition in pieces written before the wire stays uncounted through a
/// merge of some of its pieces, which has no count to carry
/// ([O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
#[tokio::test(flavor = "multi_thread")]
async fn a_cluster_counts_rows_only_once_its_wire_is_activated() -> Result<(), TestError> {
    use shoal::server::AdminKind;
    use shoal::shared::protocol::{KEY_NAMED_WIRE_VERSION, ROW_COUNTS_WIRE_VERSION};
    let temp_dir = utils::test_dir();
    let conf = cluster_conf(&temp_dir, BOUND, COUNTED_PORTS);
    // the wire before O203's: a partition in pieces and a small one merged, and nothing counted
    let (client, pool) = cluster_of_one(conf, KEY_NAMED_WIRE_VERSION).await?;
    let mut model = Model::new();
    fill(&client, &pool, &mut model).await?;
    assert_eq!(counted_of(&pool)?, (0, 0), "below wire 27 a partition's rows were kept");
    // once it is activated, a partition in pieces and a small one written now are counted as merged
    admin(&pool, AdminKind::Activate { wire: ROW_COUNTS_WIRE_VERSION });
    wait_activated(&pool, ROW_COUNTS_WIRE_VERSION);
    let lines = (0..1000).map(|seq| line("after", seq * 2, &wide_body("after"))).collect();
    write_lines(&client, &mut model, lines).await?;
    write_lines(&client, &mut model, vec![line("after-small", 0, "small")]).await?;
    let counted = tokio::task::block_in_place(|| counted_at_least(&pool, 2))?;
    assert_eq!(counted, (2, 1001), "the partitions merged past the wire keep their rows, and no other");
    // and one line of the partition in pieces written before it updated: its piece merge has no count to carry
    let middle = model["huge"].keys().nth(500).cloned().expect("a line");
    update_line(&client, &mut model, "huge", &middle, "updated").await?;
    tokio::task::block_in_place(|| merged_past(&pool, 16))?;
    assert_eq!(counted_of(&pool)?, (2, 1001), "a piece merge counted a chain it held no count of");
    for doc in ["huge", "after"] {
        assert_reads(&client, &model, doc, "counted past the wire").await?;
    }
    assert_lines(&client, &model, "after-small").await?;
    drop(client);
    stop(pool).await?;
    Ok(())
}

/// A backup cut once wire 24 is activated carries a partition in pieces as its records, and a restore
/// writes them as they came: a receiver whose bound is four times the sender's holds the sender's
/// records, where cutting the partition again would have made a quarter as many, and reads every line
/// back. A receiver that has not activated the wire refuses the backup by name, since a member before
/// it would keep the last piece alone
/// ([O166](../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)).
/// Restored past wire 27, each partition installed keeps the live rows of the records it validated
/// ([O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
#[tokio::test(flavor = "multi_thread")]
async fn a_backup_carries_a_partition_in_pieces_and_its_restore_keeps_them() -> Result<(), TestError> {
    use shoal::server::AdminKind;
    use shoal::shared::protocol::{PACKED_PIECES_WIRE_VERSION, ROW_COUNTS_WIRE_VERSION, SNAPSHOT_PIECES_WIRE_VERSION};
    let backups = utils::test_dir();
    // the source at the bound, past the wire, its large partition in pieces
    let source_dir = utils::test_dir();
    let conf = cluster_conf(&source_dir, BOUND, SNAPSHOT_PORTS[0]);
    let (client, pool) = cluster_of_one(conf, SNAPSHOT_PIECES_WIRE_VERSION).await?;
    let mut model = Model::new();
    let cut = fill(&client, &pool, &mut model).await?;
    // its backup holds every record of the pieces and the small partition's one
    let (backup, records) = tokio::task::block_in_place(|| back_up(&pool, backups.path()));
    assert_eq!(records, cut + 1, "the backup's records against the {cut} records of the partition in pieces");
    drop(client);
    stop(pool).await?;
    // a receiver at a larger bound, before the wire, refuses the backup by name
    let receiver_dir = utils::test_dir();
    let conf = cluster_conf(&receiver_dir, LARGER_BOUND, SNAPSHOT_PORTS[1]);
    let (client, pool) = cluster_of_one(conf, PACKED_PIECES_WIRE_VERSION).await?;
    let (op, refused) = tokio::task::block_in_place(|| restore(&pool, &backup));
    let reasons: Vec<&str> = refused.iter().filter_map(|outcome| outcome["Failed"]["reason"].as_str()).collect();
    assert!(
        reasons.iter().any(|reason| reason.contains("in pieces") && reason.contains("wire 24")),
        "a receiver before the wire restored a backup in pieces: {refused:?}"
    );
    // and past it, the same restore driven again restores it with the sender's records kept, at the wire
    // that counts rows, so each partition it installs keeps the live rows of the records it validated
    // ([O203](../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
    admin(&pool, AdminKind::Activate { wire: ROW_COUNTS_WIRE_VERSION });
    wait_activated(&pool, ROW_COUNTS_WIRE_VERSION);
    let outcomes = tokio::task::block_in_place(|| retry_restore(&pool, op));
    let restored: u64 = outcomes.iter().filter_map(|outcome| outcome["Restored"]["records"].as_u64()).sum();
    assert_eq!(restored, records, "the restore's records against the backup's");
    assert_eq!(most_records(&pool)?, cut, "the receiver cut the sender's pieces again");
    let lines: usize = model.values().map(BTreeMap::len).sum();
    assert_eq!(counted_of(&pool)?, (2, lines as u64), "an install counts the partitions it writes, in pieces and whole");
    assert_reads(&client, &model, "huge", "restored from its pieces").await?;
    assert_lines(&client, &model, "small").await?;
    drop(client);
    stop(pool).await?;
    Ok(())
}

/// A backup cut before wire 24 is activated folds a partition in pieces into one record, as every
/// build before O166 cut one, and its restore cuts it again at the receiver's own bound
/// ([O166](../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record))
#[tokio::test(flavor = "multi_thread")]
async fn a_backup_below_wire_24_folds_and_its_restore_cuts_again() -> Result<(), TestError> {
    use shoal::shared::protocol::PACKED_PIECES_WIRE_VERSION;
    let backups = utils::test_dir();
    // the source at the bound, before the wire
    let source_dir = utils::test_dir();
    let conf = cluster_conf(&source_dir, BOUND, SNAPSHOT_PORTS[2]);
    let (client, pool) = cluster_of_one(conf, PACKED_PIECES_WIRE_VERSION).await?;
    let mut model = Model::new();
    let cut = fill(&client, &pool, &mut model).await?;
    // a record a partition
    let (backup, records) = tokio::task::block_in_place(|| back_up(&pool, backups.path()));
    assert_eq!(records, 2, "a backup before the wire carried {records} records of two partitions");
    drop(client);
    stop(pool).await?;
    // a receiver at four times the bound cuts it again, into about a quarter as many records
    let receiver_dir = utils::test_dir();
    let conf = cluster_conf(&receiver_dir, LARGER_BOUND, SNAPSHOT_PORTS[3]);
    let (client, pool) = cluster_of_one(conf, PACKED_PIECES_WIRE_VERSION).await?;
    let (_, outcomes) = tokio::task::block_in_place(|| restore(&pool, &backup));
    for outcome in &outcomes {
        assert!(outcome["Restored"].is_object(), "a group came to {outcome}");
    }
    let most = most_records(&pool)?;
    assert!(most > 1 && most < cut, "the receiver holds {most} records where the sender held {cut}");
    assert_reads(&client, &model, "huge", "restored from one record").await?;
    drop(client);
    stop(pool).await?;
    Ok(())
}

/// A standalone node's export carries a partition in pieces as its records, its base and each piece
/// in sort order, and a cluster restores every line of it
/// ([O166](../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record))
#[tokio::test(flavor = "multi_thread")]
async fn an_export_carries_a_partition_in_pieces() -> Result<(), TestError> {
    use shoal::server::export::export_standalone;
    use shoal::shared::protocol::SNAPSHOT_PIECES_WIRE_VERSION;
    // a standalone node at the bound, merging every partition whole
    let source_dir = utils::test_dir();
    let mut conf = utils::build_single_shard_config(&source_dir);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().max_record_bytes(BOUND).fragment_max_chain(0);
    conf.resources.memory = 1 << 30;
    let mut model = Model::new();
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    write_lines(&client, &mut model, vec![line("small", 0, "small")]).await?;
    let lines = (0..1000).map(|seq| line("huge", seq * 2, &wide_body("first"))).collect();
    write_lines(&client, &mut model, lines).await?;
    drop(client);
    stop(pool).await?;
    cycle(&conf).await?;
    // the partition in pieces with nothing over them, as the export reads it
    let chain = chains_on_disk(source_dir.path())[&key_of("huge")].clone();
    assert!(!chain.pieces.is_empty() && chain.fragments.is_empty(), "{chain:?}");
    let cut = 1 + chain.pieces.len() as u64;
    // the export carries every record
    let target = utils::test_dir();
    let export = target.path().join("export");
    let report = export_standalone::<PiecesDb>(&conf, &export)?;
    assert_eq!(report.tables, vec![("Line".to_owned(), cut + 1)], "{report:?}");
    // and a cluster restores every line of it
    let receiver_dir = utils::test_dir();
    let receiver = cluster_conf(&receiver_dir, BOUND, SNAPSHOT_PORTS[4]);
    let (client, pool) = cluster_of_one(receiver, SNAPSHOT_PIECES_WIRE_VERSION).await?;
    let (_, outcomes) = tokio::task::block_in_place(|| restore(&pool, &export));
    for outcome in &outcomes {
        assert!(outcome["Restored"].is_object(), "a group came to {outcome}");
    }
    assert_eq!(most_records(&pool)?, cut, "the restore cut the export's pieces again");
    assert_reads(&client, &model, "huge", "restored from an export's pieces").await?;
    assert_lines(&client, &model, "small").await?;
    drop(client);
    stop(pool).await?;
    Ok(())
}

/// The places among a chain's base and pieces of every record it still names where an earlier chain of
/// the same partition named it: the pieces a merge kept where they lay
/// ([O167](../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
///
/// # Arguments
///
/// * `before` - The earlier chain
/// * `after` - The chain now
fn kept_of(before: &ChainEntry, after: &ChainEntry) -> Vec<usize> {
    let old: Vec<(shoal::uuid::Uuid, u64, usize)> =
        before.base_records().map(|record| (record.archive, record.offset, record.size)).collect();
    after
        .base_records()
        .enumerate()
        .filter(|(_, record)| old.contains(&(record.archive, record.offset, record.size)))
        .map(|(at, _)| at)
        .collect()
}

/// Update one line of a document, and hold it in the model
///
/// # Arguments
///
/// * `client` - The client to write through
/// * `model` - What the table holds
/// * `doc` - The document
/// * `seq` - The line's sort key
/// * `body` - What it holds now
async fn update_line(client: &Client, model: &mut Model, doc: &str, seq: &str, body: &str) -> Result<(), TestError> {
    client
        .send_one(LineUpdate {
            partition_key: doc.to_owned(),
            sort_key: seq.to_owned(),
            body: Some(body.to_owned()),
        })
        .await?;
    model.get_mut(doc).expect("the document").insert(seq.to_owned(), body.to_owned());
    Ok(())
}

/// Delete lines of a document a hundred to a bundle, and take them out of the model
///
/// # Arguments
///
/// * `client` - The client to write through
/// * `model` - What the table holds
/// * `doc` - The document
/// * `seqs` - The lines' sort keys
async fn delete_lines(client: &Client, model: &mut Model, doc: &str, seqs: &[String]) -> Result<(), TestError> {
    for chunk in seqs.chunks(100) {
        let mut query = client.query();
        for seq in chunk {
            query = query.add(LineDelete::new(doc.to_owned(), seq.clone()));
            model.get_mut(doc).expect("the document").remove(seq);
        }
        let mut stream = client.send(query).await?;
        while stream.next().await?.is_some() {}
    }
    Ok(())
}

/// A document of 2,000 lines written in pieces, merged by the next start
///
/// # Arguments
///
/// * `conf` - The node's settings
/// * `model` - What the table holds
async fn write_big(conf: &Conf, model: &mut Model) -> Result<(), TestError> {
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let lines = (0..2000).map(|seq| line("big", seq * 2, &body("first"))).collect();
    write_lines(&client, model, lines).await?;
    stop(pool).await?;
    cycle(conf).await
}

/// A merge of a batch a fragment cannot carry rewrites only the pieces its writes land in and keeps every
/// other piece's record where it lay: an update of one line in the middle rewrites that line's piece, and
/// updates of the first and the last lines the base and the last piece, and every line reads back by a
/// get, an exists and a scan's page after restarts
/// ([O167](../../docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole))
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_rewrites_only_the_pieces_its_batch_lands_in() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, BOUND);
    let mut model = Model::new();
    write_big(&conf, &mut model).await?;
    let before = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    let records = 1 + before.pieces.len();
    assert!(records >= 8 && before.fragments.is_empty(), "{before:?}");
    // one line in the middle updated, merged by the next start
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let middle = model["big"].keys().nth(1000).cloned().expect("a line");
    update_line(&client, &mut model, "big", &middle, "updated").await?;
    stop(pool).await?;
    cycle(&conf).await?;
    let after = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    assert!(after.fragments.is_empty(), "{after:?}");
    assert_eq!(1 + after.pieces.len(), records, "the rewritten piece holds the rows it held: {after:?}");
    let kept = kept_of(&before, &after);
    assert_eq!(kept.len(), records - 1, "every piece but the updated line's was kept where it lay: {after:?}");
    assert!(after.base_records().all(|record| record.size <= BOUND), "{after:?}");
    // its count carried past the pieces it kept, never read (O203)
    assert_eq!(assert_counts(&chains_on_disk(temp_dir.path()), &model, "by a piece merge"), 1);
    // read back in place and by a scan's page, the kept pieces and the new one together
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "rewritten in one piece").await?;
    let (rows, sizes) = walked_lines(&scan_page(&pool, "big"), "big");
    assert_eq!(rows, held_lines(&model, "big"), "a scan's page of kept and rewritten pieces");
    assert_eq!(sizes.len(), records);
    // the first line and the last updated: the base and the last piece rewritten, the rest kept
    let first = model["big"].keys().next().cloned().expect("a line");
    let last = model["big"].keys().next_back().cloned().expect("a line");
    update_line(&client, &mut model, "big", &first, "first updated").await?;
    update_line(&client, &mut model, "big", &last, "last updated").await?;
    stop(pool).await?;
    cycle(&conf).await?;
    let again = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    let kept = kept_of(&after, &again);
    assert_eq!(kept, (1..records - 1).collect::<Vec<_>>(), "the base and the last piece were rewritten alone: {again:?}");
    assert_eq!(assert_counts(&chains_on_disk(temp_dir.path()), &model, "by a merge of its base and last piece"), 1);
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "its base and last piece rewritten").await?;
    let (rows, _) = walked_lines(&scan_page(&pool, "big"), "big");
    assert_eq!(rows, held_lines(&model, "big"));
    stop(pool).await?;
    Ok(())
}

/// A chain of fragments over pieces that fills merges its fragments' rows and its batch into the pieces
/// they land in alone: lines appended past the last, three batches as fragments and a fourth merged, rewrite
/// the last piece and keep every other where it lay (O167)
#[tokio::test(flavor = "multi_thread")]
async fn a_full_chain_over_pieces_rewrites_the_pieces_its_fragments_touch() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let conf = conf(&temp_dir, BOUND);
    let mut model = Model::new();
    write_big(&conf, &mut model).await?;
    let before = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    let records = 1 + before.pieces.len();
    // three batches past the last line are fragments, the chain's three, and a fourth merges it
    for round in 0..4usize {
        let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
        let lines = (0..20).map(|at| line("big", 4000 + round * 40 + at * 2, &body("appended"))).collect();
        write_lines(&client, &mut model, lines).await?;
        stop(pool).await?;
        cycle(&conf).await?;
        let now = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
        if round < 3 {
            assert_eq!(now.fragments.len(), round + 1, "round {round} was written as a fragment: {now:?}");
            assert_eq!(now.pieces, before.pieces, "a fragment keeps the pieces it lies over");
            assert_eq!(now.rows, before.rows, "a fragment keeps the count of the pieces it lies over (O203)");
        }
    }
    let after = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    assert!(after.fragments.is_empty(), "the full chain was merged: {after:?}");
    assert_eq!(kept_of(&before, &after), (0..records - 1).collect::<Vec<_>>(), "only the last piece was rewritten: {after:?}");
    // the three fragments' rows and the fourth batch's counted into the piece they landed in (O203)
    assert_eq!(assert_counts(&chains_on_disk(temp_dir.path()), &model, "by a merge of a full chain"), 1);
    assert!(after.base_records().all(|record| record.size <= BOUND), "{after:?}");
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "its fragments merged into its last piece").await?;
    stop(pool).await?;
    Ok(())
}

/// A merge drops a piece its deletes emptied, the base among them, and rewrites a partition whole once
/// its deletes thinned it into more records than its bytes need: the next piece is the base, every piece
/// nothing touched is kept, and every line reads back (O167)
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_drops_emptied_pieces_and_rewrites_a_thinned_partition_whole() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // no pass, which would move the pieces its deletes leave alone out of their sparse archive
    let mut conf = conf(&temp_dir, BOUND);
    let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
    *throughput = throughput.clone().archive_pass_live_percent(1);
    let mut model = Model::new();
    write_big(&conf, &mut model).await?;
    let before = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    let records = 1 + before.pieces.len();
    // the first quarter of the lines and a stretch in the middle deleted, with an update, which a
    // fragment cannot carry, so the batch is merged
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    let held: Vec<String> = model["big"].keys().cloned().collect();
    let gone: Vec<String> = held[..500].iter().chain(held[900..1300].iter()).cloned().collect();
    delete_lines(&client, &mut model, "big", &gone).await?;
    update_line(&client, &mut model, "big", &held[1500], "updated").await?;
    stop(pool).await?;
    cycle(&conf).await?;
    let after = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    assert!(after.fragments.is_empty(), "{after:?}");
    assert!(1 + after.pieces.len() < records, "emptied pieces left the chain: {} of {records}", 1 + after.pieces.len());
    assert_ne!(after.base, before.base, "the base was emptied and another record is the base");
    let kept = kept_of(&before, &after);
    assert!(kept.len() >= records / 3, "the pieces nothing touched were kept: {kept:?} of {after:?}");
    // its emptied pieces' rows taken off its count (O203)
    assert_eq!(assert_counts(&chains_on_disk(temp_dir.path()), &model, "by a merge that emptied pieces"), 1);
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
    assert_reads(&client, &model, "big", "its emptied pieces dropped").await?;
    // three lines in four of what is left deleted throughout: every piece thinned to a quarter, more
    // records than its bytes need, so it is rewritten whole and cut again
    let held: Vec<String> = model["big"].keys().cloned().collect();
    let gone: Vec<String> = held.iter().enumerate().filter(|(at, _)| at % 4 != 0).map(|(_, seq)| seq.clone()).collect();
    delete_lines(&client, &mut model, "big", &gone).await?;
    update_line(&client, &mut model, "big", &held[0], "updated again").await?;
    stop(pool).await?;
    cycle(&conf).await?;
    let thinned = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    assert!(kept_of(&after, &thinned).is_empty(), "a thinned partition is rewritten whole: {thinned:?}");
    let bytes: usize = thinned.base_records().map(|record| record.size).sum();
    assert!(1 + thinned.pieces.len() <= bytes.div_ceil(BOUND) + 1, "and cut again at the bound: {thinned:?}");
    // counted again whole as it was cut (O203)
    assert_eq!(assert_counts(&chains_on_disk(temp_dir.path()), &model, "by a merge of a thinned partition"), 1);
    let (client, pool) = utils::start_with_conf::<PiecesDb>(conf).await?;
    assert_reads(&client, &model, "big", "rewritten whole once thinned").await?;
    stop(pool).await?;
    Ok(())
}

/// The ports of the cluster of one the conditional row starts, under 32768 (O167)
const CONDITIONAL_PORTS: (u16, u16) = (23_803, 23_804);

/// The most runs of records written back to back any partition's base and pieces lie in on a node
///
/// # Arguments
///
/// * `pool` - The node
fn most_runs(pool: &ShoalPool<PiecesDb>) -> Result<u64, TestError> {
    use shoal::server::replication::ReplicationVerb;
    let mut most = 0;
    for answer in pool.replication_verb(ReplicationVerb::FieldsRecords { table: TableId::of("Line") })? {
        let answer = answer.expect("a shard reads its map");
        most = most.max(answer["most_runs"].as_u64().unwrap_or(0));
    }
    Ok(most)
}

/// Seal a cluster node's WAL segments and merge them until some partition's base and pieces lie in more
/// than one run of records written back to back, as a merge that kept some pieces where they lay leaves
/// them (O167)
///
/// # Arguments
///
/// * `pool` - The node
fn merged_in_pieces(pool: &ShoalPool<PiecesDb>) -> Result<(), TestError> {
    use shoal::server::replication::ReplicationVerb;
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        pool.replication_verb(ReplicationVerb::Rotate)?;
        pool.replication_verb(ReplicationVerb::Compact)?;
        std::thread::sleep(Duration::from_millis(500));
        if most_runs(pool)? > 1 {
            return Ok(());
        }
        assert!(Instant::now() < deadline, "no merge kept a piece where it lay");
    }
}

/// A conditional write a cluster's log carries is judged at its merge against the piece its row lands in,
/// which holds every row from that piece's first sort key up to the next piece's: an insert expecting no
/// row between two others is applied and one expecting none where a row is stays refused, merged into
/// their pieces with every other piece kept where it lay (O167)
#[tokio::test(flavor = "multi_thread")]
async fn a_conditional_write_is_judged_in_its_piece() -> Result<(), TestError> {
    use shoal::shared::protocol::SNAPSHOT_PIECES_WIRE_VERSION;
    use shoal::shared::queries::{ConditionRefusal, ConditionalInsert};
    let temp_dir = utils::test_dir();
    let conf = cluster_conf(&temp_dir, BOUND, CONDITIONAL_PORTS);
    let (client, pool) = cluster_of_one(conf, SNAPSHOT_PIECES_WIRE_VERSION).await?;
    let mut model = Model::new();
    fill(&client, &pool, &mut model).await?;
    assert_eq!(most_runs(&pool)?, 1, "the partition was merged whole, its records back to back");
    // a line between two others is absent, and one that is there is not
    let absent = line("huge", 1001, "held");
    client.send_one(absent.clone().if_absent()).await?;
    model.get_mut("huge").expect("the document").insert(absent.seq.clone(), absent.body.clone());
    let present = line("huge", 1600, "clobbered");
    match client.send_one(present.if_absent()).await {
        Err(shoal::client::Errors::Refused { reason, .. }) => assert_eq!(reason, ConditionRefusal::RowExists),
        other => panic!("an insert over a line was not refused: {other:?}"),
    }
    // merged into their pieces, and every line as the model holds it
    tokio::task::block_in_place(|| merged_in_pieces(&pool))?;
    assert_reads(&client, &model, "huge", "its conditions merged in their pieces").await?;
    drop(client);
    stop(pool).await?;
    Ok(())
}

/// A partition whose pieces a merge kept and rewrote lies in several archives, and cuts and digests as the
/// same rows written in one record do, every piece read through the cut's own handles (O167)
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_over_several_archives_cuts_and_digests_as_it_does_whole() -> Result<(), TestError> {
    let mut seen = Vec::new();
    for bound in [BOUND, 1 << 30] {
        let temp_dir = utils::test_dir();
        let conf = conf(&temp_dir, bound);
        let mut model = Model::new();
        write_big(&conf, &mut model).await?;
        let (client, pool) = utils::start_with_conf::<PiecesDb>(conf.clone()).await?;
        let middle = model["big"].keys().nth(1000).cloned().expect("a line");
        update_line(&client, &mut model, "big", &middle, "updated").await?;
        stop(pool).await?;
        cycle(&conf).await?;
        let chain = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
        let archives: std::collections::HashSet<_> = chain.base_records().map(|record| record.archive).collect();
        assert_eq!(archives.len() > 1, bound == BOUND, "{chain:?}");
        let (_client, pool) = utils::start_with_conf::<PiecesDb>(conf).await?;
        seen.push(cuts_and_digest(&pool)?);
        stop(pool).await?;
    }
    assert_eq!(seen[0], seen[1], "over several archives against one record");
    Ok(())
}

/// An archive pass moves only a partition's pieces that lie in an archive it empties, keeping the pieces
/// elsewhere where they lie: after a merge rewrote one piece into a newer archive, a pass of the older one
/// moves every other piece and leaves the rewritten one where it was written (O167)
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_moves_only_the_pieces_in_its_archives() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // every batch merged, and a pass that leaves alone any archive with a live record until it is asked
    let at = |live_percent: u8| {
        let mut conf = conf(&temp_dir, BOUND);
        let throughput = &mut conf.storage.default.filesystem.throughput_sensitive;
        *throughput = throughput.clone().fragment_max_chain(0).archive_pass_live_percent(live_percent);
        conf
    };
    let (held, passing) = (at(1), at(50));
    let mut model = Model::new();
    let fillers = |tag: &str| -> Vec<Line> {
        (0..150)
            .flat_map(|doc| (0..30).map(move |seq| (doc, seq)))
            .map(|(doc, seq)| line(&format!("filler-{doc:03}"), seq, &body(tag)))
            .collect()
    };
    // the document and the fillers in one archive
    let (client, pool) = utils::start_with_conf::<PiecesDb>(held.clone()).await?;
    let lines = (0..2000).map(|seq| line("big", seq * 2, &body("first"))).collect();
    write_lines(&client, &mut model, lines).await?;
    write_lines(&client, &mut model, fillers("one")).await?;
    stop(pool).await?;
    cycle(&held).await?;
    let before = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    let old = before.base.archive;
    assert!(before.base_records().all(|record| record.archive == old), "{before:?}");
    // one line updated and the fillers written again, so the old archive holds the document's other
    // pieces and little else live
    let (client, pool) = utils::start_with_conf::<PiecesDb>(held.clone()).await?;
    let middle = model["big"].keys().nth(1000).cloned().expect("a line");
    update_line(&client, &mut model, "big", &middle, "updated").await?;
    write_lines(&client, &mut model, fillers("two")).await?;
    stop(pool).await?;
    cycle(&held).await?;
    let merged = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
    let kept = kept_of(&before, &merged);
    assert_eq!(kept.len(), merged.base_records().count() - 1, "one piece rewritten: {merged:?}");
    let rewritten = *merged
        .base_records()
        .enumerate()
        .find(|(at, _)| !kept.contains(at))
        .map(|(_, record)| record)
        .expect("a rewritten piece");
    assert_ne!(rewritten.archive, old);
    // a pass of the old archive moves the kept pieces and leaves the rewritten one where it lies
    let mut moved = None;
    for _ in 0..6 {
        cycle(&passing).await?;
        let now = chains_on_disk(temp_dir.path())[&key_of("big")].clone();
        if now.base_records().all(|record| record.archive != old) {
            moved = Some(now);
            break;
        }
    }
    let moved = moved.expect("no pass emptied the old archive");
    assert!(moved.base_records().any(|record| *record == rewritten), "the rewritten piece moved: {moved:?}");
    // the count it held, carried by a pass that moved some of its pieces (O203)
    assert!(assert_counts(&chains_on_disk(temp_dir.path()), &model, "by a pass of some pieces") > 1);
    let sizes = |chain: &ChainEntry| chain.base_records().map(|record| record.size).collect::<Vec<_>>();
    assert_eq!(sizes(&moved), sizes(&merged), "every piece moved as it lay");
    let (client, pool) = utils::start_with_conf::<PiecesDb>(passing).await?;
    assert_reads(&client, &model, "big", "its pieces moved by a pass").await?;
    stop(pool).await?;
    Ok(())
}
