//! A row an update grows is held to its node's row bound, so every row a node holds fits its scan
//! budget's floor ([item 378](../../docs/src/appendix/resolved/update-row-bound.md))
//!
//! A node floors its scan budget at the largest row it admits
//! ([F135](../../docs/src/features/scan-budget-floor.md)). An insert's row is no larger than the bundle
//! it came in, but an update sets a row's fields one bundle at a time, so a row of two large fields
//! could pass any one bundle and then be refused by every scan of its table. These grow a row by two
//! updates of 700 KiB under a frame of 1 MiB, on a standalone node and on a cluster of one, sorted and
//! unsorted.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::{Errors, Shoal};
use shoal::server::conf::Conf;
use shoal::server::shard::walk::{WalkAsk, WalkPage, WalkRefusal};
use shoal::shared::identity::TableId;
use shoal::shared::placement::tablet_of;
use shoal::shared::queries::{ConditionRefusal, ConditionalWrite};
use shoal::shared::traits::RkyvSupport;
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::FileSystem;
use shoal::tables::{PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::collections::HashSet;
use std::time::{Duration, Instant};

mod utils;
use utils::TestError;

/// An unsorted row of two fields an update sets
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "BoundDb")]
pub struct Note {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The version a conditional update expects to find
    #[shoal(filter, update)]
    pub version: u64,
    /// The first field an update grows
    #[shoal(update)]
    pub head: String,
    /// The second field an update grows
    #[shoal(update)]
    pub tail: String,
}

/// A sorted row of two fields an update sets
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "BoundDb")]
pub struct Line {
    /// The partition key
    #[shoal(partition)]
    pub doc: u64,
    /// The sort key
    #[shoal(sort)]
    pub seq: u64,
    /// The first field an update grows
    #[shoal(update)]
    pub head: String,
    /// The second field an update grows
    #[shoal(update)]
    pub tail: String,
}

/// A schema of one table of each kind
#[db]
pub struct BoundDb {
    /// The unsorted table
    pub note: PersistentUnsortedTable<Note, FileSystem>,
    /// The sorted table
    pub line: PersistentSortedTable<Line, FileSystem>,
}

/// The client of the schema
type Client = Shoal<BoundDbClient>;

/// The largest frame every node here takes: a field of [`FIELD_BYTES`] fits a bundle, two do not
const FRAME_BYTES: u32 = 1 << 20;

/// The bytes each update sets a field to: under the frame alone, past it together
const FIELD_BYTES: usize = 700 << 10;

/// A node's conf here: a frame of [`FRAME_BYTES`], every loop evicting what has been compacted so a
/// partition written before a start is read from its archive after it, and a scan budget named under
/// its floor, so the node keeps the floor alone: the largest row it admits and a row's slack (F135)
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
fn conf(temp_dir: &tempfile::TempDir) -> Conf {
    let mut conf = utils::build_config(temp_dir);
    conf.resources.memory = 1;
    conf.resources.scan_memory = Some(1);
    conf.networking.max_frame_bytes = FRAME_BYTES;
    conf
}

/// The tablet a partition key lies in
///
/// # Arguments
///
/// * `key` - The partition key
fn tablet(key: u64) -> u16 {
    u16::try_from(tablet_of(key)).expect("a tablet is twelve bits")
}

/// Ask one page of a scan of a table's tablet from its start
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table's name
/// * `tablet` - The tablet
fn scan_page(pool: &ShoalPool<BoundDb>, table: &str, tablet: u16) -> Result<WalkPage, WalkRefusal> {
    let ask = WalkAsk::tablet(TableId::of(table), tablet).as_scan();
    pool.walk(ask).expect("the node took the page")
}

/// Wait until a driver's walk of a table's tablet finds nothing of it in memory, so a scan after reads
/// its partitions from their archives
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table's name
/// * `tablet` - The tablet
fn until_evicted(pool: &ShoalPool<BoundDb>, table: &str, tablet: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        // every page of the tablet, as a driver walks it, counting what came from memory
        let mut resident = 0u32;
        let mut ask = WalkAsk::tablet(TableId::of(table), tablet);
        loop {
            let page = pool.walk(ask).expect("the node took the page").expect("a driver's page");
            resident += page.resident;
            match page.next {
                Some(next) => ask.after = Some(next),
                None => break,
            }
        }
        if resident == 0 {
            return;
        }
        assert!(Instant::now() < deadline, "{resident} partitions never left memory");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Scan a row's tablet from its archive and hold its page to the frame: the row alone, under the frame,
/// and holding the field an update grew
///
/// # Arguments
///
/// * `pool` - The node, started again since the row was written
/// * `table` - The table's name
/// * `key` - The row's partition key, alone in its tablet
fn assert_scanned_within_frame(pool: &ShoalPool<BoundDb>, table: &str, key: u64) -> Result<(), TestError> {
    // wait for the row to leave memory, so the scan reads it from its archive
    until_evicted(pool, table, tablet(key));
    // one page of its tablet, refused by name if the row passed the scan budget's floor
    let page = scan_page(pool, table, tablet(key)).map_err(|refusal| {
        TestError::from(std::io::Error::other(format!(
            "a scan of {table} was refused: {:?} {}",
            refusal.code, refusal.msg
        )))
    })?;
    // the row is handed out within the frame, its grown field still in it
    assert_eq!(page.partitions.len(), 1, "a scan of {table} handed out no partition");
    assert!(page.bytes < u64::from(FRAME_BYTES), "{table}'s row holds {} bytes, past the frame", page.bytes);
    assert!(page.bytes >= FIELD_BYTES as u64, "{table}'s row lost its grown field: {} bytes", page.bytes);
    Ok(())
}

/// Send one write and return why it was refused, or `None` if it was applied
///
/// # Arguments
///
/// * `client` - The client
/// * `query` - The write
async fn refusal_of<Q: Into<BoundDbQueryKinds>>(client: &Client, query: Q) -> Result<Option<ConditionRefusal>, TestError> {
    match client.send_one(query).await {
        Ok(_) => Ok(None),
        Err(Errors::Refused { reason, .. }) => Ok(Some(reason)),
        Err(error) => Err(error.into()),
    }
}

/// An unsorted update setting one field or the other to its bytes
///
/// # Arguments
///
/// * `id` - The row's key
/// * `head` - What to set its first field to, if anything
/// * `tail` - What to set its second field to, if anything
fn note_update(id: u64, head: Option<String>, tail: Option<String>) -> NoteUpdate {
    NoteUpdate {
        partition_key: id,
        version: None,
        head,
        tail,
    }
}

/// A sorted update setting one field or the other to its bytes
///
/// # Arguments
///
/// * `doc` - The row's partition
/// * `seq` - Its sort key
/// * `head` - What to set its first field to, if anything
/// * `tail` - What to set its second field to, if anything
fn line_update(doc: u64, seq: u64, head: Option<String>, tail: Option<String>) -> LineUpdate {
    LineUpdate {
        partition_key: doc,
        sort_key: seq,
        head,
        tail,
    }
}

/// A standalone update that would take a row past its node's row bound is refused by name and leaves
/// its row as it was, so the row is served by a scan of its archive after a restart, unsorted and
/// sorted ([item 378](../../docs/src/appendix/resolved/update-row-bound.md))
#[tokio::test(flavor = "multi_thread")]
async fn an_update_past_the_row_bound_is_refused_by_name() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf(&temp_dir)).await?;
    // a row of each kind with both fields empty
    let note = Note { id: 7, version: 0, head: String::new(), tail: String::new() };
    let line = Line { doc: 9, seq: 1, head: String::new(), tail: String::new() };
    let (note_key, line_key) = (note.get_partition_key(), line.get_partition_key());
    assert_eq!(refusal_of(&client, note.clone()).await?, None);
    assert_eq!(refusal_of(&client, line.clone()).await?, None);
    // the first field grown under the bound, alone
    let head = "h".repeat(FIELD_BYTES);
    assert_eq!(refusal_of(&client, note_update(7, Some(head.clone()), None)).await?, None);
    assert_eq!(refusal_of(&client, line_update(9, 1, Some(head.clone()), None)).await?, None);
    // the second grown beside it would take each row past the bound, so it is refused by name
    let tail = "t".repeat(FIELD_BYTES);
    assert_eq!(
        refusal_of(&client, note_update(7, None, Some(tail.clone()))).await?,
        Some(ConditionRefusal::RowTooLarge),
        "an unsorted update past the bound was not refused"
    );
    assert_eq!(
        refusal_of(&client, line_update(9, 1, None, Some(tail))).await?,
        Some(ConditionRefusal::RowTooLarge),
        "a sorted update past the bound was not refused"
    );
    // a start compacts every intent log, and every loop evicts what it compacted
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf(&temp_dir)).await?;
    // each row is read from its archive as the refusal left it, and fits a page alone
    for (table, key) in [("Note", note_key), ("Line", line_key)] {
        assert_scanned_within_frame(&pool, table, key)?;
    }
    drop(client);
    pool.exit()?;
    Ok(())
}

/// A standalone conditional update whose condition holds is refused by the bound all the same, and
/// one that keeps its row within the bound is applied (item 378)
#[tokio::test(flavor = "multi_thread")]
async fn a_conditional_update_past_the_bound_is_refused() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf(&temp_dir)).await?;
    // a row at version 1 with its first field grown under the bound
    let note = Note { id: 3, version: 1, head: "h".repeat(FIELD_BYTES), tail: String::new() };
    assert_eq!(refusal_of(&client, note).await?, None);
    // a writer that read version 1 grows the second field: its condition holds, its row would not fit
    let mut grow = note_update(3, None, Some("t".repeat(FIELD_BYTES)));
    grow.version = Some(2);
    assert_eq!(
        refusal_of(&client, grow.if_matches(NoteFilter { version: Some(vec![1]) })).await?,
        Some(ConditionRefusal::RowTooLarge)
    );
    // one within the bound is applied, and the row says which landed
    let mut small = note_update(3, None, Some("t".repeat(1024)));
    small.version = Some(2);
    assert_eq!(refusal_of(&client, small.if_matches(NoteFilter { version: Some(vec![1]) })).await?, None);
    let row = get_note(&client, 3).await?.expect("the row");
    assert_eq!((row.version, row.head.len(), row.tail.len()), (2, FIELD_BYTES, 1024));
    drop(client);
    pool.exit()?;
    Ok(())
}

/// The field lengths a row's two updates leave, the one applied grown and the other empty
///
/// # Arguments
///
/// * `pair` - What its head's update and its tail's were answered, in that order
fn grown_by(pair: &[Option<ConditionRefusal>]) -> (usize, usize) {
    // the update answered with no refusal is the one its row holds
    if pair[0].is_none() {
        (FIELD_BYTES, 0)
    } else {
        (0, FIELD_BYTES)
    }
}

/// Updates of one row sent together, each within the row bound alone and past it together, are judged
/// in turn: a shard handles one query at a time and a standalone write holds its partition through its
/// log's await, so a row's second update is judged against the row its first left and refused by name,
/// unsorted and sorted, and every row is served by a scan of its archive after a restart
/// ([Resolved #482](../../docs/src/appendix/resolved/updates-judged-in-turn.md))
#[tokio::test(flavor = "multi_thread")]
async fn updates_of_one_row_in_flight_together_are_judged_in_turn() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf(&temp_dir)).await?;
    // four rows of each kind with both fields empty
    let ids: [u64; 4] = [11, 12, 13, 14];
    let notes: Vec<Note> = ids
        .iter()
        .map(|id| Note { id: *id, version: 0, head: String::new(), tail: String::new() })
        .collect();
    let lines: Vec<Line> = ids
        .iter()
        .map(|doc| Line { doc: *doc, seq: 1, head: String::new(), tail: String::new() })
        .collect();
    // each row of a table in a tablet of its own, so a scan of its tablet hands out it alone
    let note_keys: Vec<u64> = notes.iter().map(PartitionKeySupport::get_partition_key).collect();
    let line_keys: Vec<u64> = lines.iter().map(PartitionKeySupport::get_partition_key).collect();
    for keys in [&note_keys, &line_keys] {
        let tablets: HashSet<u16> = keys.iter().map(|key| tablet(*key)).collect();
        assert_eq!(tablets.len(), keys.len(), "two rows share a tablet; pick other keys");
    }
    for note in &notes {
        assert_eq!(refusal_of(&client, note.clone()).await?, None);
    }
    for line in &lines {
        assert_eq!(refusal_of(&client, line.clone()).await?, None);
    }
    // both fields of every row grown at once, its head's update and its tail's side by side: either
    // alone fits the bound and the two together do not, and each answer waits on its log's sync, so a
    // row's second update reaches its shard while its first is still in flight
    let (head, tail) = ("h".repeat(FIELD_BYTES), "t".repeat(FIELD_BYTES));
    let mut updates: Vec<BoundDbQueryKinds> = Vec::with_capacity(ids.len() * 4);
    for id in ids {
        updates.push(note_update(id, Some(head.clone()), None).into());
        updates.push(note_update(id, None, Some(tail.clone())).into());
    }
    for id in ids {
        updates.push(line_update(id, 1, Some(head.clone()), None).into());
        updates.push(line_update(id, 1, None, Some(tail.clone())).into());
    }
    let answers = futures::future::join_all(updates.into_iter().map(|query| refusal_of(&client, query)))
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    // every row took exactly one of its two updates, the other refused by name
    for (row, pair) in answers.chunks(2).enumerate() {
        let applied = pair.iter().filter(|answer| answer.is_none()).count();
        let refused = pair
            .iter()
            .filter(|answer| **answer == Some(ConditionRefusal::RowTooLarge))
            .count();
        assert_eq!((applied, refused), (1, 1), "row {row}'s two updates were answered {pair:?}");
    }
    // and holds the field of the one it took, the other left empty
    let (note_answers, line_answers) = answers.split_at(ids.len() * 2);
    for (id, pair) in ids.iter().zip(note_answers.chunks(2)) {
        let note = get_note(&client, *id).await?.expect("the note");
        assert_eq!((note.head.len(), note.tail.len()), grown_by(pair), "note {id}'s fields");
    }
    for (doc, pair) in ids.iter().zip(line_answers.chunks(2)) {
        let line = get_line(&client, *doc).await?.expect("the line");
        assert_eq!((line.head.len(), line.tail.len()), grown_by(pair), "line {doc}'s fields");
    }
    // a start compacts every intent log, and every loop evicts what it compacted
    pool.exit()?;
    drop(client);
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf(&temp_dir)).await?;
    // every row is read from its archive as its updates left it, and fits a page alone
    for key in note_keys {
        assert_scanned_within_frame(&pool, "Note", key)?;
    }
    for key in line_keys {
        assert_scanned_within_frame(&pool, "Line", key)?;
    }
    drop(client);
    pool.exit()?;
    Ok(())
}

/// The ports of the cluster of one [`a_clusters_update_is_bounded_only_past_its_wire`] starts, under 32768
const CLUSTER_PORTS: (u16, u16) = (24_811, 24_812);

/// A cluster of one's conf: a single shard at a frame of [`FRAME_BYTES`], with its appends and snapshot
/// chunks under it, as a cluster node's frame has to hold them
///
/// # Arguments
///
/// * `temp_dir` - The node's storage
/// * `ports` - Its peer and control ports
fn cluster_conf(temp_dir: &tempfile::TempDir, ports: (u16, u16)) -> Conf {
    use shoal::server::conf::Cluster as ClusterConf;
    // a single shard at the frame
    let mut conf = utils::build_single_shard_config(temp_dir);
    conf.networking.max_frame_bytes = FRAME_BYTES;
    // a cluster of one, its control thread sharing cpu 0, framing no batch or chunk past its frame
    let mut cluster = ClusterConf::default()
        .bootstrap(true)
        .control_core(0)
        .control_core_shared(true)
        .replication_factor(1)
        .port(ports.0)
        .control_port(ports.1);
    cluster.replication.append_batch_bytes = 256 << 10;
    cluster.replication.snapshot_chunk_bytes = 256 << 10;
    conf.cluster(cluster)
}

/// Ask a cluster node for an admin change until it is applied
///
/// # Arguments
///
/// * `pool` - The node
/// * `kind` - The change
fn admin(pool: &ShoalPool<BoundDb>, kind: shoal::server::AdminKind) {
    use shoal::shared::protocol::admin::AdminOutcome;
    let op = shoal::uuid::Uuid::new_v4();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let version = pool.topology().expect("a topology").version;
        let response = pool
            .admin(shoal::server::AdminRequest { op, expected_version: version, kind: kind.clone() })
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

/// Activate a wire version on a cluster node and wait for its shards to route with it
///
/// # Arguments
///
/// * `pool` - The node
/// * `wire` - The wire version
fn activate(pool: &ShoalPool<BoundDb>, wire: u8) {
    admin(pool, shoal::server::AdminKind::Activate { wire });
    let deadline = Instant::now() + Duration::from_secs(30);
    while pool.map().expect("a map").activated_wire < wire {
        assert!(Instant::now() < deadline, "wire {wire} was never activated on the node's map");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Write a row through a client until the node admits writes, as a cluster's does once its map places
/// its tablets
///
/// # Arguments
///
/// * `client` - The client
/// * `row` - The row
async fn insert_once_admitted<Q: Into<BoundDbQueryKinds> + Clone>(client: &Client, row: Q) -> Result<(), TestError> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match refusal_of(client, row.clone()).await {
            Ok(None) => return Ok(()),
            other => {
                assert!(Instant::now() < deadline, "a write was never admitted: {other:?}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// Read a note back, if one is stored
///
/// # Arguments
///
/// * `client` - The client
/// * `id` - Its key
async fn get_note(client: &Client, id: u64) -> Result<Option<Note>, TestError> {
    match client.send_one(NoteGet::new(vec![id])).await {
        Ok(response) => Ok(response
            .access::<Note>()?
            .and_then(|rows| rows.first())
            .map(|row| <Note as RkyvSupport>::deserialize(row).expect("a row"))),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Read a line back, if one is stored
///
/// # Arguments
///
/// * `client` - The client
/// * `doc` - Its partition
async fn get_line(client: &Client, doc: u64) -> Result<Option<Line>, TestError> {
    match client.send_one(LineGet::new(vec![doc])).await {
        Ok(response) => Ok(response
            .access::<Line>()?
            .and_then(|rows| rows.first())
            .map(|row| <Line as RkyvSupport>::deserialize(row).expect("a row"))),
        Err(Errors::QueryDidNotSucceed { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Read a row through a client until the node answers reads after a start, as a cluster's does once its
/// groups lead again
///
/// # Arguments
///
/// * `read` - The read, asked again until it answers
async fn once_readable<T, F, Fut>(mut read: F) -> Result<T, TestError>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, TestError>>,
{
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        match read().await {
            Ok(found) => return Ok(found),
            Err(error) => {
                assert!(Instant::now() < deadline, "a read was never answered: {error:?}");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    }
}

/// A cluster's update carries its bound only once the wire every member reads it at is activated:
/// below it a row grows past the bound as before; past it an update that would grow a row past the
/// bound is refused by name, unsorted, sorted and conditional, one that keeps an oversized row no
/// larger is applied, and a refused one is still absent once the log is folded and the node started
/// again (item 378)
#[tokio::test(flavor = "multi_thread")]
async fn a_clusters_update_is_bounded_only_past_its_wire() -> Result<(), TestError> {
    use shoal::server::replication::ReplicationVerb;
    use shoal::shared::protocol::{ROW_BOUND_WIRE_VERSION, SNAPSHOT_PIECES_WIRE_VERSION};
    let temp_dir = utils::test_dir();
    let conf = cluster_conf(&temp_dir, CLUSTER_PORTS);
    // a cluster of one at the wire before the bound
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf.clone()).await?;
    admin(&pool, shoal::server::AdminKind::Initialize { nodes: vec![pool.identity().node] });
    activate(&pool, SNAPSHOT_PIECES_WIRE_VERSION);
    insert_once_admitted(&client, Note { id: 7, version: 0, head: String::new(), tail: String::new() }).await?;
    insert_once_admitted(&client, Line { doc: 9, seq: 1, head: String::new(), tail: String::new() }).await?;
    // below it, two fields of 700 KiB grow a row past the frame, as before
    let (head, tail) = ("h".repeat(FIELD_BYTES), "t".repeat(FIELD_BYTES));
    assert_eq!(refusal_of(&client, note_update(7, Some(head.clone()), None)).await?, None);
    assert_eq!(refusal_of(&client, note_update(7, None, Some(tail.clone()))).await?, None, "an update below the wire was refused");
    // past it, an update growing that oversized row further is refused by name
    activate(&pool, ROW_BOUND_WIRE_VERSION);
    assert_eq!(
        refusal_of(&client, note_update(7, Some("h".repeat(FIELD_BYTES + 4096)), None)).await?,
        Some(ConditionRefusal::RowTooLarge),
        "an update growing an oversized row was not refused"
    );
    // one leaving it no larger is applied, and one shrinking it under the bound
    assert_eq!(refusal_of(&client, note_update(7, Some("H".repeat(FIELD_BYTES)), None)).await?, None);
    assert_eq!(refusal_of(&client, note_update(7, None, Some(String::new()))).await?, None);
    // a sorted row is held to it the same
    assert_eq!(refusal_of(&client, line_update(9, 1, Some(head.clone()), None)).await?, None);
    assert_eq!(
        refusal_of(&client, line_update(9, 1, None, Some(tail.clone()))).await?,
        Some(ConditionRefusal::RowTooLarge),
        "a sorted update past the bound was not refused"
    );
    // and a conditional update whose condition holds
    let mut grow = note_update(7, None, Some(tail.clone()));
    grow.version = Some(1);
    assert_eq!(
        refusal_of(&client, grow.if_matches(NoteFilter { version: Some(vec![0]) })).await?,
        Some(ConditionRefusal::RowTooLarge),
        "a conditional update past the bound was not refused"
    );
    // each row as the refusals left it
    let note = get_note(&client, 7).await?.expect("the note");
    assert_eq!((note.version, note.head.as_str(), note.tail.len()), (0, "H".repeat(FIELD_BYTES).as_str(), 0));
    let line = get_line(&client, 9).await?.expect("the line");
    assert_eq!((line.head.len(), line.tail.len()), (FIELD_BYTES, 0));
    // the log folded into archives, and the node started again
    tokio::task::block_in_place(|| -> Result<(), TestError> {
        pool.replication_verb(ReplicationVerb::Rotate)?;
        pool.replication_verb(ReplicationVerb::Compact)?;
        std::thread::sleep(Duration::from_millis(500));
        Ok(())
    })?;
    drop(client);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf).await?;
    // still as the refusals left them
    let note = once_readable(|| async {
        get_note(&client, 7)
            .await?
            .ok_or_else(|| TestError::from(std::io::Error::other("no note yet")))
    })
    .await?;
    assert_eq!((note.version, note.head.as_str(), note.tail.len()), (0, "H".repeat(FIELD_BYTES).as_str(), 0));
    let line = get_line(&client, 9).await?.expect("the line");
    assert_eq!((line.head.len(), line.tail.len()), (FIELD_BYTES, 0));
    drop(client);
    pool.exit()?;
    Ok(())
}

/// The data and control ports of the cluster of one the refused apply's row starts, a pair of its own under 32768
const REFUSED_READ_PORTS: (u16, u16) = (24_813, 24_814);

/// An unsorted partition a cluster's apply read for a write that wrote nothing is put back on its shard's eviction
/// list where its read lands, as a get's read is once the get replays: a refused insert-if-absent of a row no copy of
/// which is resident leaves it resident and evictable, not resident until a write to it is compacted (item 504)
#[tokio::test(flavor = "multi_thread")]
async fn an_unsorted_partition_an_apply_read_for_a_refused_write_stays_evictable() -> Result<(), TestError> {
    use shoal::server::replication::{ReadVerb, ReplicationVerb};
    use shoal::shared::protocol::PAGED_FOOTER_WIRE_VERSION;
    use shoal::shared::queries::ConditionalInsert;
    let temp_dir = utils::test_dir();
    let conf = cluster_conf(&temp_dir, REFUSED_READ_PORTS);
    // a cluster of one at the newest wire, holding two notes
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf.clone()).await?;
    admin(&pool, shoal::server::AdminKind::Initialize { nodes: vec![pool.identity().node] });
    activate(&pool, PAGED_FOOTER_WIRE_VERSION);
    let note = |id| Note { id, version: 0, head: String::new(), tail: String::new() };
    insert_once_admitted(&client, note(7)).await?;
    insert_once_admitted(&client, note(8)).await?;
    // the log folded into archives, and the node started again, so neither is resident
    tokio::task::block_in_place(|| -> Result<(), TestError> {
        pool.replication_verb(ReplicationVerb::Rotate)?;
        pool.replication_verb(ReplicationVerb::Compact)?;
        std::thread::sleep(Duration::from_millis(500));
        Ok(())
    })?;
    drop(client);
    pool.exit()?;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (client, pool) = utils::start_with_conf::<BoundDb>(conf).await?;
    // the node's eviction lists, every shard's summed
    let evictable = |pool: &ShoalPool<BoundDb>| -> u64 {
        pool.read_verb(None, ReadVerb::Evictions)
            .expect("the shards answered")
            .into_iter()
            .map(|answer| answer.expect("a shard's evictions")["evictable_partitions"].as_u64().unwrap_or(0))
            .sum()
    };
    // one note read once the node serves reads again, which its replay lists
    once_readable(|| async {
        get_note(&client, 8)
            .await?
            .ok_or_else(|| TestError::from(std::io::Error::other("no note yet")))
    })
    .await?;
    let before = evictable(&pool);
    // an insert-if-absent of the other, which its apply reads and refuses
    assert_eq!(refusal_of(&client, note(7).if_absent()).await?, Some(ConditionRefusal::RowExists));
    // a moment for anything that would list it later, of which there is none, since nothing was written
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after = evictable(&pool);
    drop(client);
    pool.exit()?;
    assert_eq!(after, before + 1, "the note the refused write read is evictable beside the {before} listed before");
    Ok(())
}

/// Time what an update's judgment costs: the row measured with the update's values swapped in and back
/// out, as every update a bound holds is judged, beside the clone of its values an update's apply makes,
/// for rows of a few fields at four widths and one of a hundred thousand short strings (item 378)
///
/// Run in release: `cargo test --release -p shoal --test row_bound -- --ignored --nocapture what_an_update_costs`.
#[test]
#[ignore]
fn what_an_update_costs() {
    use shoal::shared::traits::{archived_len, ShoalTableSupport};
    /// The median nanoseconds of one step, over many rounds of a thousand steps each, so the clock's
    /// own cost is a thousandth of a figure
    ///
    /// # Arguments
    ///
    /// * `rounds` - How many rounds
    /// * `step` - The step, which returns something kept from the optimizer
    fn median_ns(rounds: usize, mut step: impl FnMut() -> usize) -> (f64, usize) {
        // a round's time each, and what the steps said so nothing is optimized away
        const BATCH: usize = 1_000;
        let mut times = Vec::with_capacity(rounds);
        let mut kept = 0usize;
        for _ in 0..rounds {
            let started = Instant::now();
            for _ in 0..BATCH {
                kept = kept.wrapping_add(std::hint::black_box(step()));
            }
            times.push(started.elapsed().as_nanos() as f64 / BATCH as f64);
        }
        times.sort_by(f64::total_cmp);
        (times[rounds / 2], kept)
    }
    for width in [100usize, 1 << 10, 64 << 10, 16 << 20] {
        // a note whose first field is the width, and an update setting its second to a kibibyte
        let mut row = Note { id: 1, version: 0, head: "h".repeat(width), tail: String::new() };
        let mut update = NoteUpdateData { version: None, head: None, tail: Some("t".repeat(1024)) };
        let rounds = 201;
        // the judgment: swap, measure, swap
        let (judged, kept) = median_ns(rounds, || {
            // hidden from the optimizer each step, so no step's work is carried over to the next
            let (row, update) = (std::hint::black_box(&mut row), std::hint::black_box(&mut update));
            row.swap_update(update);
            let len = row.archived_len().expect("a row is measured");
            row.swap_update(update);
            len
        });
        // and the clone of its values an apply makes, for scale
        let (cloned, _) = median_ns(rounds, || std::hint::black_box(&update).tail.clone().map_or(0, |tail| tail.len()));
        println!("width {width:>9}: judgment {judged:>8.1} ns, an apply's clone {cloned:>6.1} ns (kept {kept})");
    }
    // a hundred thousand strings of sixteen bytes, each written out of line
    let many: Vec<String> = (0..100_000).map(|i| format!("{i:016}")).collect();
    let (measured, _) = median_ns(11, || archived_len(&many).expect("measured"));
    let counted = archived_len(&many).expect("measured");
    let exact = shoal::rkyv::to_bytes::<shoal::rkyv::rancor::Error>(&many).expect("archived").len();
    println!("100k strings: measure {measured:.0} ns, counted {counted} bytes, exact {exact} bytes");
}
