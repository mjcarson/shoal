//! A declared order in a schema ([F163](../../docs/src/features/declared-order.md)): a declared table's
//! identity, its entries and an ordered scan's bounds, with no server in sight
//!
//! A table that declares an order places each partition by its placement fields' hash and keeps the
//! rest of its whole key's hash below that, so one placement value's partitions share a tablet, or a
//! spread's few, and a client computes the same identity a node does. These rows hold the identity to
//! its rule and to frozen values, each entry to the bytes it reads back from, and an ordered scan's
//! bounds to the entries they cover.

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::order::{OrderedTable, ORDER_TABLET_BYTES};
use shoal::shared::placement::tablet_of;
use shoal::shared::traits::{PartitionKeySupport, ShoalUnsortedTable};
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};

/// One sensor's reading for one day, kept in day order under its sensor: W8's telemetry row
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OrderDb", spread = 1)]
pub struct Reading {
    /// The sensor, whose hash places the partition
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions in its tablet
    #[shoal(partition, order)]
    pub day: u32,
    /// What the sensor read that day, which an entry covers
    #[shoal(update, cover)]
    pub value: f64,
    /// A note, which no entry covers
    pub note: String,
}

/// The same row placed by its whole key, as every table was before a declared order
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OrderDb")]
pub struct Placed {
    /// The sensor
    #[shoal(partition)]
    pub sensor: u64,
    /// The day
    #[shoal(partition)]
    pub day: u32,
    /// What the sensor read that day
    #[shoal(update)]
    pub value: f64,
    /// A note
    pub note: String,
}

/// A tenant's documents by name, newest revision first, spread over four tablets a tenant
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OrderDb", spread = 4)]
pub struct Doc {
    /// The tenant, whose hash places the partition
    #[shoal(partition, place)]
    pub tenant: String,
    /// The document's name, ascending
    #[shoal(partition, order)]
    pub name: String,
    /// Its revision, descending, so the newest of a name comes first
    #[shoal(partition, order = desc)]
    pub revision: i64,
    /// Its title, covered
    #[shoal(cover)]
    pub title: String,
    /// Its size, covered
    #[shoal(cover)]
    pub size: Option<u32>,
}

/// A declared table whose fields are named as the derive's own locals were, each of which a field's local
/// once shadowed ([Resolved #440](../../docs/src/appendix/resolved/ordered-scan-review-edges.md))
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "OrderDb", spread = 1)]
pub struct Shadowed {
    /// A placement field named as the encoding's reader was
    #[shoal(partition, place)]
    pub reader: u64,
    /// An order field named as the encoding was
    #[shoal(partition, order)]
    pub encoding: u32,
    /// A covered field named as the covered bytes were
    #[shoal(cover)]
    pub cover: u16,
    /// A covered field after it, read from those bytes
    #[shoal(cover)]
    pub after: i8,
}

/// The schema every row here belongs to
#[db]
pub struct OrderDb {
    /// The readings, in day order under each sensor
    pub readings: PersistentUnsortedTable<Reading, FileSystem>,
    /// The same readings placed by their whole key
    pub placed: PersistentUnsortedTable<Placed, FileSystem>,
    /// The documents, spread
    pub docs: PersistentUnsortedTable<Doc, FileSystem>,
    /// A table whose fields are named as the derive's locals
    pub shadowed: PersistentUnsortedTable<Shadowed, FileSystem>,
}

/// A reading of a sensor and a day
///
/// # Arguments
///
/// * `sensor` - The sensor
/// * `day` - The day
fn reading(sensor: u64, day: u32) -> Reading {
    Reading {
        sensor,
        day,
        value: f64::from(day) * 0.5,
        note: format!("day {day}"),
    }
}

/// A declared table's identity is its placement's tablet over its whole key's low bits, the same from
/// a row and from its key, and frozen; every undeclared table's hash is unchanged
#[test]
fn a_declared_identity_places_a_value_in_its_tablets() {
    // the low bits of each partition's identity are its whole key's, the undeclared twin's
    let low = u64::MAX >> shoal::shared::placement::TABLET_BITS;
    for sensor in [0u64, 7, u64::MAX] {
        for day in 0..200u32 {
            let row = reading(sensor, day);
            let id = row.get_partition_key();
            let twin = Placed {
                sensor,
                day,
                value: row.value,
                note: row.note.clone(),
            };
            assert_eq!(id & low, twin.get_partition_key() & low, "{sensor} {day}");
            // the same from the key's values, as a get or a delete computes it
            assert_eq!(id, Reading::get_partition_key_from_values(&(sensor, day)));
            // and every day of a sensor in the one tablet its placement names
            let placement = ReadingPlacement { sensor };
            assert_eq!(Reading::placement_tablets(&placement), vec![tablet_of(id) as u16]);
        }
    }
    // a spread of four scatters a tenant over at most four tablets, every one of them its placement's
    let tenant = DocPlacement { tenant: "acme".to_owned() };
    let tablets = Doc::placement_tablets(&tenant);
    assert!(!tablets.is_empty() && tablets.len() <= 4, "{tablets:?}");
    let mut seen = std::collections::BTreeSet::new();
    for name in 0..64 {
        let doc = doc("acme", &format!("doc-{name}"), name);
        let tablet = tablet_of(doc.get_partition_key()) as u16;
        assert!(tablets.contains(&tablet), "{tablet} is none of {tablets:?}");
        seen.insert(tablet);
        assert_eq!(
            doc.get_partition_key(),
            Doc::get_partition_key_from_values(&(doc.tenant.clone(), doc.name.clone(), doc.revision))
        );
    }
    assert_eq!(seen.len(), tablets.len(), "64 names reach every tablet of the spread");
    // frozen: the identity is a persistence format, as a partition key's hash is
    assert_eq!(reading(7, 300).get_partition_key(), FROZEN_READING);
    assert_eq!(doc("acme", "a", 1).get_partition_key(), FROZEN_DOC);
}

/// The identity of `reading(7, 300)` when this test was written, a persistence format
const FROZEN_READING: u64 = 1_781_422_760_716_821_921;

/// The identity of `doc("acme", "a", 1)` when this test was written, a persistence format
const FROZEN_DOC: u64 = 16_467_606_594_901_438_266;

/// A document of a tenant, a name and a revision
///
/// # Arguments
///
/// * `tenant` - The tenant
/// * `name` - The name
/// * `revision` - The revision
fn doc(tenant: &str, name: &str, revision: i64) -> Doc {
    Doc {
        tenant: tenant.to_owned(),
        name: name.to_owned(),
        revision,
        title: format!("{name} at {revision}"),
        size: u32::try_from(revision).ok(),
    }
}

/// Every row's entry reads back as its fields, live and archived alike, and orders as its order fields
#[test]
fn an_entry_reads_back_as_its_rows_fields() {
    let (mut key, mut cover) = (Vec::new(), Vec::new());
    let (mut archived_key, mut archived_cover) = (Vec::new(), Vec::new());
    // a reading's entry: its tablet, its sensor, its day, and its value covered
    let row = reading(7, 300);
    let id = row.get_partition_key();
    assert!(row.order_entry(id, &mut key, &mut cover).expect("an entry"));
    assert_eq!(usize::from(u16::from_be_bytes([key[0], key[1]])), tablet_of(id));
    let entry = Reading::decode_entry(&key[ORDER_TABLET_BYTES..], &cover).expect("it reads back");
    assert_eq!(entry, ReadingEntry { sensor: 7, day: 300, value: 150.0 });
    assert_eq!(Reading::entry_placement(&entry), ReadingPlacement { sensor: 7 });
    // the archived row writes the same bytes
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&row).expect("it archives");
    let archived = rkyv::access::<ArchivedReading, rkyv::rancor::Error>(&bytes).expect("it validates");
    assert!(Reading::order_entry_archived(archived, id, &mut archived_key, &mut archived_cover).expect("an entry"));
    assert_eq!((&archived_key, &archived_cover), (&key, &cover));
    // an undeclared row keeps no entry
    let placed = Placed { sensor: 7, day: 300, value: 1.0, note: String::new() };
    assert!(!placed.order_entry(placed.get_partition_key(), &mut key, &mut cover).expect("no entry"));
    assert!(!<Placed as ShoalUnsortedTable>::DECLARED_ORDER && <Reading as ShoalUnsortedTable>::DECLARED_ORDER);
    // a document's entries: names ascending, a name's revisions descending, under one tablet's prefix
    let mut docs = vec![doc("acme", "b", 1), doc("acme", "a", 1), doc("acme", "a", 3), doc("acme", "ab", 2)];
    let mut encoded: Vec<(Vec<u8>, Doc)> = docs
        .drain(..)
        .map(|doc| {
            let (mut key, mut cover) = (Vec::new(), Vec::new());
            doc.order_entry(doc.get_partition_key(), &mut key, &mut cover).expect("an entry");
            let entry = Doc::decode_entry(&key[ORDER_TABLET_BYTES..], &cover).expect("it reads back");
            assert_eq!((entry.title.as_str(), entry.size), (doc.title.as_str(), doc.size));
            (key[ORDER_TABLET_BYTES..].to_vec(), doc)
        })
        .collect();
    encoded.sort_by(|left, right| left.0.cmp(&right.0));
    let order: Vec<(&str, i64)> = encoded.iter().map(|(_, doc)| (doc.name.as_str(), doc.revision)).collect();
    assert_eq!(order, vec![("a", 3), ("a", 1), ("ab", 2), ("b", 1)]);
    // and a cover past its bound is refused by name, never kept cut
    let mut long = doc("acme", "c", 1);
    long.title = "t".repeat(400);
    let refused = long.order_entry(long.get_partition_key(), &mut key, &mut cover).expect_err("too long");
    assert!(refused.to_string().contains("covered fields"), "{refused}");
}

/// Hold a row's key to the names its key's values give, live and archived, and return its key's encoding
///
/// # Arguments
///
/// * `row` - The row
/// * `values` - Its key's values
fn named_as_its_row<R>(row: &R, values: &<R as PartitionKeySupport>::PartitionKey) -> Vec<u8>
where
    R: ShoalUnsortedTable,
    <R as rkyv::Archive>::Archived: for<'a> rkyv::bytecheck::CheckBytes<
        rkyv::rancor::Strategy<
            rkyv::validation::Validator<
                rkyv::validation::archive::ArchiveValidator<'a>,
                rkyv::validation::shared::SharedValidator,
            >,
            rkyv::rancor::Error,
        >,
    >,
{
    use shoal::shared::key_names::{name_key, KeyNamesSupport};
    // the row's key encoded live, and where it lies archived, the same bytes
    let id = row.get_partition_key();
    assert_eq!(R::get_partition_key_from_values(values), id, "a row and its key share an identity");
    let (mut live, mut archived) = (Vec::new(), Vec::new());
    assert!(row.order_key(id, &mut live));
    let bytes = shoal::shared::traits::RkyvSupport::serialize(row).expect("it archives");
    let access = rkyv::access::<<R as rkyv::Archive>::Archived, rkyv::rancor::Error>(&bytes).expect("it validates");
    assert!(R::order_key_archived(access, id, &mut archived));
    assert_eq!(live, archived);
    // the names its key's values give name it, and its entry's encoding is the same bytes
    let names = name_key::<R>(values, id);
    assert!(names.covers(&[id]) && names.names(id, &live));
    let (mut entry, mut cover) = (Vec::new(), Vec::new());
    assert!(row.order_entry(id, &mut entry, &mut cover).expect("an entry"));
    assert_eq!(entry, live);
    live
}

/// Every query of a declared table names its key by the bytes its row's key encodes to, live and
/// archived, ascending and descending, at a spread of one and of four, and holds no other key to it; an
/// undeclared table's queries name nothing
/// ([item 441](../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
#[test]
fn a_key_is_named_as_its_row_encodes_it() {
    use shoal::shared::key_names::{name_key, name_keys, KeyNamesSupport};
    use shoal::shared::queries::UnsortedQuery;
    // a reading, ascending at a spread of one, and a document, ascending then descending at four
    let first = named_as_its_row(&reading(7, 300), &(7, 300));
    named_as_its_row(&doc("acme", "report", 3), &("acme".to_owned(), "report".to_owned(), 3));
    // another key under the same identity, as a colliding key is, is not named
    let id = reading(7, 300).get_partition_key();
    let names = name_key::<Reading>(&(7, 301), id);
    assert!(names.covers(&[id]) && !names.names(id, &first));
    // a get of several keys names each, in whatever order they were asked for, a repeat once
    let keys = vec![(7u64, 302u32), (7, 300), (9, 1), (7, 300)];
    let ids: Vec<u64> = keys.iter().map(Reading::get_partition_key_from_values).collect();
    let names = name_keys::<Reading>(keys.iter().zip(ids.iter().copied()));
    assert!(names.covers(&ids) && names.names(id, &first) && names.len() == 3);
    // and so does each query the client builds: a get, a delete, an exists and an update
    for query in [
        OrderDbQueryKinds::from(ReadingGet::new(keys.clone())),
        OrderDbQueryKinds::from(ReadingDelete::new(7, 300)),
        OrderDbQueryKinds::from(ReadingExists::new((7, 300))),
        OrderDbQueryKinds::from(ReadingUpdate { partition_key: (7, 300), value: Some(1.0) }),
    ] {
        let OrderDbQueryKinds::Reading(query) = query else {
            panic!("a reading's query");
        };
        assert_eq!(query.names_error(), None, "{query:?}");
        match &query {
            UnsortedQuery::Get(get) => assert!(get.names.covers(&ids) && get.names.names(id, &first)),
            UnsortedQuery::Delete { key, names } => assert!(names.covers(&[*key]) && names.names(id, &first)),
            UnsortedQuery::Exists(exists) => assert!(exists.names.names(id, &first)),
            UnsortedQuery::Update(update) => assert!(update.names.names(id, &first)),
            other => panic!("not a query built here: {other:?}"),
        }
    }
    // an undeclared table's plain intents name nothing, in a type of no size, so they archive as they did; its
    // queries name their keys as every table's do since item 453
    assert_eq!(std::mem::size_of::<<Placed as ShoalUnsortedTable>::KeyNames>(), 0);
}

/// A declared table whose fields are named `reader`, `encoding` and `cover` reads its entries back as any
/// other does ([Resolved #440](../../docs/src/appendix/resolved/ordered-scan-review-edges.md))
#[test]
fn fields_named_as_the_derives_locals_read_back() {
    let row = Shadowed { reader: 3, encoding: 9, cover: 513, after: -2 };
    let (mut key, mut cover) = (Vec::new(), Vec::new());
    assert!(row.order_entry(row.get_partition_key(), &mut key, &mut cover).expect("an entry"));
    let entry = Shadowed::decode_entry(&key[ORDER_TABLET_BYTES..], &cover).expect("it reads back");
    assert_eq!((entry.reader, entry.encoding, entry.cover, entry.after), (3, 9, 513, -2));
}

/// An ordered scan's bounds past an encoding's most are cut to it, and cover the same entries: a name longer than
/// an entry may hold bounds no entry past it, as its cut does ([Resolved #439](../../docs/src/appendix/resolved/ordered-stream-edges.md))
#[test]
fn an_ordered_scans_long_bounds_are_cut_to_an_encodings_most() {
    let long = "n".repeat(3_000);
    let scan = DocScan::under(DocPlacement { tenant: "acme".to_string() })
        .from(DocOrder { name: long.clone(), revision: 0 })
        .to(DocOrder { name: format!("{long}z"), revision: 0 });
    for tablet in scan.tablets() {
        let (lower, upper) = scan.bounds(tablet);
        assert!(lower.len() <= shoal::shared::order::MAX_ORDER_BOUND && upper.len() <= shoal::shared::order::MAX_ORDER_BOUND);
        // an entry of the longest name an entry holds, under the cut name, is outside the range either way
        let row = Doc { title: String::new(), ..doc("acme", &"n".repeat(900), 1) };
        let (mut key, mut cover) = (Vec::new(), Vec::new());
        row.order_entry(row.get_partition_key(), &mut key, &mut cover).expect("an entry");
        if u16::from_be_bytes([key[0], key[1]]) == tablet {
            assert!(key < lower, "an entry below the bounds is inside the cut ones");
        }
    }
}

/// An ordered scan's bounds cover exactly its placement value's entries between its order bounds
#[test]
fn an_ordered_scans_bounds_cover_its_placements_entries() {
    // every day of two sensors that may share a tablet, and one scan of a sensor's days 100 to 199
    let scan = ReadingScan::under(ReadingPlacement { sensor: 7 })
        .from(ReadingOrder { day: 100 })
        .to(ReadingOrder { day: 200 });
    let tablet = scan.tablets()[0];
    let (lower, upper) = scan.bounds(tablet);
    let whole = ReadingScan::under(ReadingPlacement { sensor: 7 });
    let (all_lower, all_upper) = whole.bounds(tablet);
    for sensor in [7u64, 8] {
        for day in [0u32, 99, 100, 150, 199, 200, u32::MAX] {
            let row = reading(sensor, day);
            let (mut key, mut cover) = (Vec::new(), Vec::new());
            row.order_entry(row.get_partition_key(), &mut key, &mut cover).expect("an entry");
            // a page of the tablet covers this key only if it is the sensor's and between the bounds
            let inside = key.as_slice() >= lower.as_slice() && key.as_slice() < upper.as_slice();
            assert_eq!(inside, sensor == 7 && (100..200).contains(&day), "{sensor} {day}");
            // and a page of the whole placement covers every day of the sensor and none of another's
            let anywhere = key.as_slice() >= all_lower.as_slice() && key.as_slice() < all_upper.as_slice();
            assert_eq!(anywhere, sensor == 7, "{sensor} {day}");
        }
    }
}
