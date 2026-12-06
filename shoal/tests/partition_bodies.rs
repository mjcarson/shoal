//! A page's partitions as a scan's answer in partitions: written by the shard as a body of chunks,
//! read by the client's reader, and handed out as the rows written
//! ([F132](../../docs/src/features/whole-partitions-in-answers.md))
//!
//! A node in process walks every tablet its tables' rows lie in, a scan's pages and a driver's,
//! with the rows resident, archived after a restart, and changed over their archives; every page's
//! partitions go through `WalkPage::partition_body` and `PartitionPage::read` exactly as M24's
//! frames will carry them, and the rows that come out are the rows the walk's own decoders read and
//! the rows the test wrote.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::client::Shoal;
use shoal::server::shard::walk::WalkAsk;
use shoal::shared::identity::TableId;
use shoal::shared::partitions::PartitionedRow;
use shoal::shared::placement::tablet_of;
use shoal::shared::protocol::admin::WalkClass;
use shoal::shared::protocol::scan::{PageExpect, PageKeys, PartitionPage};
use shoal::shared::traits::PartitionKeySupport;
use shoal::storage::FileSystem;
use shoal::tables::walk::{walked_rows, walked_unsorted, WalkedPartition};
use shoal::tables::{EphemeralSortedTable, PersistentSortedTable, PersistentUnsortedTable};
use shoal::ShoalPool;
use shoal_derive::{db, ShoalSortedTable, ShoalUnsortedTable};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::time::{Duration, Instant};

mod utils;
use utils::TestError;

/// A row of a sorted table, its body sized so one group fills several encode steps
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "BodyDb")]
pub struct Entry {
    /// The partition key
    #[shoal(partition)]
    pub group: u64,
    /// The sort key, zero padded so it sorts as its number
    #[shoal(sort)]
    pub seq: String,
    /// The version a test wrote it at
    pub version: u64,
    /// Its bytes
    pub body: String,
}

/// A row of an unsorted table
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "BodyDb")]
pub struct Item {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The version a test wrote it at
    pub version: u64,
    /// Its name
    pub name: String,
}

/// A row of an ephemeral sorted table, sorted by an integer
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "BodyDb")]
pub struct Volatile {
    /// The partition key
    #[shoal(partition)]
    pub group: u64,
    /// The sort key
    #[shoal(sort)]
    pub seq: u64,
    /// Its bytes
    pub note: String,
}

/// A schema of every kind of table a scan may ask partitions of
#[db]
pub struct BodyDb {
    /// A persistent sorted table
    pub entries: PersistentSortedTable<Entry, FileSystem>,
    /// A persistent unsorted table
    pub items: PersistentUnsortedTable<Item, FileSystem>,
    /// An ephemeral sorted table
    pub volatile: EphemeralSortedTable<Volatile>,
}

/// The group large enough that a scan's page folds it in pieces
const BIG: u64 = 7;

/// How many kibibyte rows the big group holds, several steps of 64 KiB
const BIG_ROWS: u64 = 300;

/// The small groups, three rows each
const SMALL: std::ops::Range<u64> = 100..140;

/// An entry of a group at a version, a kibibyte of body in the big group and a hundred bytes in
/// any other
///
/// # Arguments
///
/// * `group` - Its group
/// * `seq` - Its place in the group
/// * `version` - The version it is written at
fn entry(group: u64, seq: u64, version: u64) -> Entry {
    let stem = format!("{group}-{seq}-{version}-");
    let size = if group == BIG { 1_000 } else { 100 };
    Entry {
        group,
        seq: format!("{seq:06}"),
        version,
        body: stem.repeat(size / stem.len() + 1)[..size].to_string(),
    }
}

/// An item at a version
///
/// # Arguments
///
/// * `id` - Its id
/// * `version` - The version it is written at
fn item(id: u64, version: u64) -> Item {
    Item {
        id,
        version,
        name: format!("item {id} at {version}"),
    }
}

/// A volatile row, four hundred bytes so a group of two hundred fills more than a step
///
/// # Arguments
///
/// * `group` - Its group
/// * `seq` - Its place in the group
fn volatile(group: u64, seq: u64) -> Volatile {
    let stem = format!("{group}/{seq}-");
    Volatile {
        group,
        seq,
        note: stem.repeat(400 / stem.len() + 1)[..400].to_string(),
    }
}

/// Add one row to a bundle, whatever table it is of
trait AddRow<R> {
    /// The bundle with the row's insert added
    ///
    /// # Arguments
    ///
    /// * `row` - The row
    fn add_row(self, row: R) -> Self;
}

impl AddRow<Entry> for shoal::shared::queries::Queries<BodyDbClient> {
    /// The bundle with the entry's insert added
    fn add_row(self, row: Entry) -> Self {
        self.add(row)
    }
}

impl AddRow<Item> for shoal::shared::queries::Queries<BodyDbClient> {
    /// The bundle with the item's insert added
    fn add_row(self, row: Item) -> Self {
        self.add(row)
    }
}

impl AddRow<Volatile> for shoal::shared::queries::Queries<BodyDbClient> {
    /// The bundle with the volatile row's insert added
    fn add_row(self, row: Volatile) -> Self {
        self.add(row)
    }
}

/// Write rows, five hundred a bundle, every one acknowledged
///
/// # Arguments
///
/// * `client` - The client
/// * `rows` - The rows
async fn insert_all<R: Clone>(client: &Shoal<BodyDbClient>, rows: &[R]) -> Result<(), TestError>
where
    shoal::shared::queries::Queries<BodyDbClient>: AddRow<R>,
{
    for chunk in rows.chunks(500) {
        let mut bundle = client.query();
        for row in chunk {
            bundle = bundle.add_row(row.clone());
        }
        let mut answers = client.send(bundle).await?;
        while let Some(answer) = answers.next().await? {
            assert!(answer.error().is_none(), "a write failed");
        }
    }
    Ok(())
}

/// What the rows of a sorted table should read as: each partition's rows in sort order
type Groups<R> = BTreeMap<u64, Vec<R>>;

/// Group sorted rows by partition, each partition's in sort order
///
/// # Arguments
///
/// * `rows` - The rows, keyed by their sort key so a later write replaces an earlier
fn groups_of<R: PartitionKeySupport + Clone>(rows: &BTreeMap<(u64, String), R>) -> Groups<R> {
    let mut groups = Groups::new();
    for row in rows.values() {
        groups
            .entry(row.get_partition_key())
            .or_default()
            .push(row.clone());
    }
    groups
}

/// What one walk of a table's tablets in bodies came to
struct Walk<R> {
    /// Every partition's rows, as the client's reader handed them out
    rows: Groups<R>,
    /// The chunks every body held
    chunks: u32,
    /// The partitions every body held
    partitions: u32,
    /// The largest piece a body carried, in bytes
    largest: usize,
    /// How many partitions came from memory
    resident: u32,
    /// How many came from an archive
    archived: u32,
}

/// Walk a table's tablets page by page, each page written as an answer's body in partitions and
/// read by the client's reader, its rows held to the walk's own decoders
///
/// # Arguments
///
/// * `pool` - The node
/// * `table` - The table's name
/// * `tablets` - The tablets to walk
/// * `class` - A scan's pages or a driver's
/// * `engine` - The walk's own decoder of a partition into rows, which the reader is held to
fn walk_bodies<R>(
    pool: &ShoalPool<BodyDb>,
    table: &str,
    tablets: &BTreeSet<u16>,
    class: WalkClass,
    engine: fn(&WalkedPartition) -> Vec<R>,
) -> Walk<R>
where
    R: PartitionedRow + PartitionKeySupport + Clone + PartialEq + Debug,
    <R as Archive>::Archived:
        rkyv::Deserialize<R, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    let mut walk = Walk {
        rows: Groups::new(),
        chunks: 0,
        partitions: 0,
        largest: 0,
        resident: 0,
        archived: 0,
    };
    for tablet in tablets {
        let mut ask = WalkAsk::tablet(TableId::of(table), *tablet);
        ask.class = class;
        loop {
            let mut page = match pool.walk(ask) {
                Ok(Ok(page)) => page,
                other => panic!("a page of {table} was refused: {other:?}"),
            };
            walk.resident += page.resident;
            walk.archived += page.archived;
            // what the walk's own decoders read of each partition, before the body takes them
            let decoded: Vec<(u64, Vec<R>)> = page
                .partitions
                .iter()
                .map(|partition| (partition.key, engine(partition)))
                .collect();
            for partition in &page.partitions {
                walk.largest = walk.largest.max(
                    partition
                        .pieces()
                        .map(|piece| piece.len())
                        .max()
                        .unwrap_or(0),
                );
            }
            // the page's partitions as the shard writes them for an answer, its draw going with them
            let partitions = page.partitions.len();
            let body = page
                .partition_body()
                .expect("a page's partitions are written as a body");
            assert!(
                page.partitions.is_empty() && page.drawn.is_empty(),
                "the page kept what its body took"
            );
            if class == WalkClass::Scan && partitions > 0 {
                assert!(body.drawn() > 0, "a scan's body holds no draw");
            }
            walk.chunks += body.chunks();
            walk.partitions += body.partitions();
            // read as a client reads it, from one buffer aligned to sixteen
            let expect = PageExpect {
                layout: body.layout(),
                body_len: body.len(),
                chunks: body.chunks(),
                partitions: body.partitions(),
                rows: body.rows(),
                reached: page.next.or(body.keys().last()),
                max_body: body.len(),
                cut: false,
                keys: PageKeys::ANY,
            };
            let read = PartitionPage::<R>::read(body.to_aligned(), &expect)
                .unwrap_or_else(|error| panic!("a body of {table} was refused: {error}"));
            let keys: Vec<u64> = body.keys().collect();
            assert_eq!(
                read.partition_keys(),
                keys.as_slice(),
                "the archived keys are not the walked keys"
            );
            drop(body);
            // its rows, by partition, the same the walk's decoders read
            let mut rows: Groups<R> = Groups::new();
            for row in read.into_rows().expect("validated rows deserialize") {
                rows.entry(row.get_partition_key()).or_default().push(row);
            }
            for (key, decoded) in decoded {
                assert_eq!(
                    rows.get(&key),
                    Some(&decoded),
                    "{table}'s partition {key:016x} read otherwise"
                );
            }
            for (key, rows) in rows {
                assert!(
                    walk.rows.insert(key, rows).is_none(),
                    "{table}'s partition {key:016x} handed out twice"
                );
            }
            // on to the next page, until the tablet is walked
            match page.next {
                Some(next) => ask.after = Some(next),
                None => break,
            }
        }
    }
    walk
}

/// The walk's own decoder of an entry partition, every piece
///
/// # Arguments
///
/// * `partition` - The walked partition
fn entries_of(partition: &WalkedPartition) -> Vec<Entry> {
    walked_rows::<Entry>(partition).expect("an entry partition reads back")
}

/// The walk's own decoder of an item partition
///
/// # Arguments
///
/// * `partition` - The walked partition
fn items_of(partition: &WalkedPartition) -> Vec<Item> {
    vec![walked_unsorted::<Item>(&partition.bytes).expect("an item reads back")]
}

/// The walk's own decoder of a volatile partition, every piece
///
/// # Arguments
///
/// * `partition` - The walked partition
fn volatiles_of(partition: &WalkedPartition) -> Vec<Volatile> {
    walked_rows::<Volatile>(partition).expect("a volatile partition reads back")
}

/// The tablets some rows lie in, and two that hold none
///
/// # Arguments
///
/// * `keys` - The rows' partition keys
fn tablets_of(keys: impl Iterator<Item = u64>) -> BTreeSet<u16> {
    // a tablet id is twelve bits, so each fits
    let mut tablets: BTreeSet<u16> = keys.map(|key| tablet_of(key) as u16).collect();
    // and two tablets of nothing, whose pages hand out an empty body
    let empty: Vec<u16> = (0..4096u16)
        .filter(|tablet| !tablets.contains(tablet))
        .take(2)
        .collect();
    tablets.extend(empty);
    tablets
}

/// Every table walked in bodies, both classes, held to what it should hold
///
/// Returns how many chunks and partitions a scan's pages of entries held, and the largest piece
/// any entry page carried.
///
/// # Arguments
///
/// * `pool` - The node
/// * `entries` - What the entry table should read as
/// * `items` - What the item table should read as
/// * `volatiles` - What the volatile table should read as
fn walk_every_table(
    pool: &ShoalPool<BodyDb>,
    entries: &Groups<Entry>,
    items: &BTreeMap<u64, Item>,
    volatiles: &Groups<Volatile>,
) -> (Walk<Entry>, Walk<Entry>) {
    let entry_tablets = tablets_of(entries.keys().copied());
    let item_tablets = tablets_of(items.keys().copied());
    let volatile_tablets = tablets_of(volatiles.keys().copied());
    let items: Groups<Item> = items
        .iter()
        .map(|(key, row)| (*key, vec![row.clone()]))
        .collect();
    let mut scans = None;
    let mut drivers = None;
    for class in [WalkClass::Scan, WalkClass::Driver] {
        let walk = walk_bodies(pool, "Entry", &entry_tablets, class, entries_of);
        assert_eq!(
            &walk.rows, entries,
            "entries walked as {class:?} read otherwise"
        );
        let item_walk = walk_bodies(pool, "Item", &item_tablets, class, items_of);
        assert_eq!(
            item_walk.rows, items,
            "items walked as {class:?} read otherwise"
        );
        let volatile_walk = walk_bodies(pool, "Volatile", &volatile_tablets, class, volatiles_of);
        assert_eq!(
            &volatile_walk.rows, volatiles,
            "volatile rows walked as {class:?} read otherwise"
        );
        match class {
            WalkClass::Scan => scans = Some(walk),
            WalkClass::Driver => drivers = Some(walk),
        }
    }
    (
        scans.expect("scans walked"),
        drivers.expect("drivers walked"),
    )
}

/// Walk entries until none is resident, or fail after thirty seconds
///
/// # Arguments
///
/// * `pool` - The node
/// * `entries` - What the entry table holds
fn until_evicted(pool: &ShoalPool<BodyDb>, entries: &Groups<Entry>) {
    let tablets = tablets_of(entries.keys().copied());
    let deadline = Instant::now() + Duration::from_secs(30);
    while walk_bodies(pool, "Entry", &tablets, WalkClass::Driver, entries_of).resident > 0 {
        assert!(Instant::now() < deadline, "the entries never left memory");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A scan's answer in partitions hands out the rows written, as the walk's own decoders read them,
/// of every kind of table: resident, a partition in pieces, archived whole past 64 KiB, deleted
/// rows and partitions left out, and new rows over their archives
#[tokio::test(flavor = "multi_thread")]
async fn walked_partitions_read_on_the_client_as_the_rows_written() -> Result<(), TestError> {
    let temp_dir = utils::test_dir();
    // a node that evicts whatever is compacted, its intent log the default's so nothing written
    // before a restart is compacted before it
    let mut conf = utils::build_config(&temp_dir);
    conf.resources.memory = 1;
    let (client, pool) = utils::start_with_conf::<BodyDb>(conf.clone()).await?;
    // the big group, the small ones, items and volatile rows, a big volatile group among them
    let mut entries: BTreeMap<(u64, String), Entry> = BTreeMap::new();
    let written: Vec<Entry> = (0..BIG_ROWS)
        .map(|seq| entry(BIG, seq, 1))
        .chain(SMALL.flat_map(|group| (0..3).map(move |seq| entry(group, seq, 1))))
        .collect();
    insert_all(&client, &written).await?;
    for row in written {
        entries.insert((row.group, row.seq.clone()), row);
    }
    let written: Vec<Item> = (0..200).map(|id| item(id, 1)).collect();
    insert_all(&client, &written).await?;
    let mut items: BTreeMap<u64, Item> = written
        .into_iter()
        .map(|row| (row.get_partition_key(), row))
        .collect();
    let written: Vec<Volatile> = (0..30)
        .flat_map(|group| (0..3).map(move |seq| volatile(group, seq)))
        .chain((0..200).map(|seq| volatile(99, seq)))
        .collect();
    insert_all(&client, &written).await?;
    let mut volatiles: BTreeMap<(u64, String), Volatile> = written
        .into_iter()
        .map(|row| ((row.group, format!("{:020}", row.seq)), row))
        .collect();
    // deleted rows and partitions, resident tombstones the bodies must leave out
    for group in SMALL.step_by(4) {
        client
            .send_one(EntryDelete::new(group, format!("{:06}", 1)))
            .await?;
        entries.remove(&(group, format!("{:06}", 1)));
    }
    for id in (0..200).step_by(7) {
        client.send_one(ItemDelete::new(id)).await?;
        items.remove(&item(id, 1).get_partition_key());
    }
    // resident: a scan's page folds the big groups in pieces, and every body reads as written
    let (scans, _) = walk_every_table(&pool, &groups_of(&entries), &items, &groups_of(&volatiles));
    assert!(
        scans.chunks > scans.partitions,
        "no partition came in pieces: {} chunks of {} partitions",
        scans.chunks,
        scans.partitions
    );
    pool.exit()?;
    drop(client);
    // archived: a start compacts every intent log and the node evicts it all, the volatile table
    // empty; a partition read from its archive is handed out whole, the big group past 64 KiB
    let (client, pool) = utils::start_with_conf::<BodyDb>(conf).await?;
    volatiles.clear();
    until_evicted(&pool, &groups_of(&entries));
    let (scans, drivers) =
        walk_every_table(&pool, &groups_of(&entries), &items, &groups_of(&volatiles));
    assert!(
        scans.archived > 0 && drivers.archived > 0,
        "no partition came from an archive"
    );
    assert!(
        scans.largest > 64 << 10,
        "no archived partition past 64 KiB was handed out, the largest {} bytes",
        scans.largest
    );
    // changed over their archives: the big group and every third small group gain a row held alone
    // in memory, the next third lose a row, and items are rewritten and deleted
    for group in std::iter::once(BIG).chain(SMALL.step_by(3)) {
        let row = entry(group, 1_000, 2);
        client.send_one(row.clone()).await?;
        entries.insert((group, row.seq.clone()), row);
    }
    for group in SMALL.skip(1).step_by(3) {
        client
            .send_one(EntryDelete::new(group, format!("{:06}", 2)))
            .await?;
        entries.remove(&(group, format!("{:06}", 2)));
    }
    let rewritten: Vec<Item> = (1..200).step_by(5).map(|id| item(id, 2)).collect();
    insert_all(&client, &rewritten).await?;
    for row in rewritten {
        items.insert(row.get_partition_key(), row);
    }
    // only rows that are there, since a delete of one already gone does not succeed
    for id in (3..200).step_by(11).filter(|id| id % 7 != 0) {
        client.send_one(ItemDelete::new(id)).await?;
        items.remove(&item(id, 1).get_partition_key());
    }
    let (scans, _) = walk_every_table(&pool, &groups_of(&entries), &items, &groups_of(&volatiles));
    assert!(
        scans.chunks > scans.partitions,
        "the big group's overlay came in no pieces: {} chunks of {} partitions",
        scans.chunks,
        scans.partitions
    );
    pool.exit()?;
    drop(client);
    Ok(())
}

/// What the client's reader costs a row, printed for the feature page beside X17's figures
///
/// Pages built as the walk would hand them out, from `shoal-proto`'s layouts alone: one of a
/// kibibyte row a partition, as `Big` is, and one of small rows several a partition, as
/// `Keyword` is. Each is read three ways, best of seven passes after one to warm: validated and
/// judged alone, validated and every row's bytes touched in place, and validated and deserialized.
/// Run it in release on a pinned core:
/// `taskset -c 12 cargo test --release -p shoal --test partition_bodies -- --ignored --nocapture`.
#[test]
#[ignore = "a timing for the feature page, run in release on a pinned core"]
fn the_readers_cost_a_row() {
    use shoal::rkyv::util::AlignedVec;
    use shoal::shared::partitions::{MaybeRow, SortedPartitionLayout, PARTITION_LAYOUT};
    use shoal::shared::protocol::scan::{padding_of, ChunkHead};
    for (shape, partitions, rows_each, size) in [
        ("a kibibyte row a partition", 2_000u64, 1u64, 1_000usize),
        ("small rows, twenty a partition", 500, 20, 150),
    ] {
        // the page, a chunk a partition, each a sorted partition of its rows
        let mut body = AlignedVec::new();
        for key in 0..partitions {
            let rows: BTreeMap<String, MaybeRow<Entry>> = (0..rows_each)
                .map(|seq| {
                    let stem = format!("{key}-{seq}-");
                    let row = Entry {
                        group: key,
                        seq: format!("{seq:06}"),
                        version: 1,
                        body: stem.repeat(size / stem.len() + 1)[..size].to_string(),
                    };
                    (row.seq.clone(), MaybeRow::Row(row))
                })
                .collect();
            let root =
                shoal::rkyv::to_bytes::<shoal::rkyv::rancor::Error>(&SortedPartitionLayout {
                    key,
                    rows,
                    size: 0,
                    check_disk: false,
                    tombstones: 0,
                })
                .unwrap();
            body.extend_from_slice(
                &ChunkHead::partition(root.len() as u32, rows_each as u32, key).encode(),
            );
            body.extend_from_slice(&root);
            body.extend_from_slice(&[0u8; 16][..padding_of(root.len())]);
        }
        let rows = (partitions * rows_each) as u32;
        let expect = PageExpect {
            layout: PARTITION_LAYOUT,
            body_len: body.len() as u64,
            chunks: partitions as u32,
            partitions: partitions as u32,
            rows,
            reached: Some(partitions),
            max_body: body.len() as u64,
            cut: false,
            keys: PageKeys::ANY,
        };
        // the best of seven passes of a way of reading it, after one to warm
        let best = |read: &dyn Fn(AlignedVec) -> usize| {
            let mut best = Duration::MAX;
            for pass in 0..8 {
                let copy = body.clone();
                let start = Instant::now();
                let touched = std::hint::black_box(read(copy));
                let took = start.elapsed();
                assert!(touched > 0);
                if pass > 0 {
                    best = best.min(took);
                }
            }
            best.as_nanos() as f64 / f64::from(rows)
        };
        let validated =
            best(&|copy| PartitionPage::<Entry>::read(copy, &expect).unwrap().len() as usize);
        let touched = best(&|copy| {
            let page = PartitionPage::<Entry>::read(copy, &expect).unwrap();
            page.rows().map(|row| row.body.len() + row.seq.len()).sum()
        });
        let owned = best(&|copy| {
            let page = PartitionPage::<Entry>::read(copy, &expect).unwrap();
            page.into_rows().unwrap().len()
        });
        println!(
            "{shape}: {} bytes a row; validated {validated:.1} ns a row, rows touched in place \
             {touched:.1}, deserialized {owned:.1}",
            body.len() / rows as usize
        );
    }
}
