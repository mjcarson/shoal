//! Integration tests for a row's map fields, read from bytes a peer sent
//!
//! A row may hold a `BTreeMap` or a `HashMap`, which archive as rkyv's own B-tree and swiss table.
//! rkyv 0.8.12's check of either never compared its stored count with the entries it holds, and
//! both iterators count down from it: a B-tree's count below its entries overflowed its iterator
//! (item 368), and a hash table's count above its full buckets let its iterator read past its
//! control bytes (item 470). Every bundle a server reads is validated by `Queries::access` and
//! every answer a client reads by `RkyvSupport::access`, so a client's crafted insert or a node's
//! crafted answer reached either. Since rkyv 0.8.18 the check counts them, and these tests hold a
//! row's maps to it on both paths
//! ([Resolved #368 and #470](../../docs/src/appendix/resolved/archived-map-counts.md)).

use deepsize2::DeepSizeOf;
use rkyv::option::ArchivedOption;
use rkyv::rancor::Error;
use rkyv::util::AlignedVec;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::queries::{ArchivedUnsortedQuery, Queries};
use shoal::shared::responses::{ArchivedResponseAction, GetRows, Response, ResponseAction};
use shoal::shared::traits::RkyvSupport;
use shoal::storage::FileSystem;
use shoal::tables::PersistentUnsortedTable;
use shoal_derive::{db, ShoalUnsortedTable};
use std::collections::{BTreeMap, HashMap};
use uuid::Uuid;

/// How many entries each of a row's maps holds
///
/// Forty puts a B-tree past one leaf, so its inner nodes' entries are counted too, and leaves a hash
/// table's capacity several buckets above its count, so a count raised by one is still below it.
const ENTRIES: u64 = 40;

/// A row whose fields are maps
#[derive(
    Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, Eq, DeepSizeOf,
)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "MapDb")]
pub struct Tallies {
    /// The partition key
    #[shoal(partition)]
    pub key: u64,
    /// A count by value, which archives as rkyv's B-tree
    pub counts: BTreeMap<u64, u64>,
    /// When each value was last seen, which archives as rkyv's swiss table
    pub seen: HashMap<u64, u64>,
}

/// A schema of one table whose rows hold maps
#[db]
pub struct MapDb {
    /// The table of maps
    pub tallies: PersistentUnsortedTable<Tallies, FileSystem>,
}

/// A row holding [`ENTRIES`] entries in each of its maps
fn tallies() -> Tallies {
    // the same entries in both maps
    let counts: BTreeMap<u64, u64> = (0..ENTRIES).map(|value| (value, value * 3)).collect();
    let seen: HashMap<u64, u64> = counts.iter().map(|(value, count)| (*value, *count)).collect();
    Tallies {
        key: 9,
        counts,
        seen,
    }
}

/// Where a map's stored count lies in the archive holding it, checked to hold the count it should
///
/// Both maps archive as a four byte relative pointer and then their count: the B-tree's to its
/// root, the hash table's to its buckets.
///
/// # Arguments
///
/// * `bytes` - The archive the map lies in
/// * `map` - The archived map, wherever it lies in `bytes`
fn count_at<M>(bytes: &[u8], map: &M) -> usize {
    // the map's offset in its archive, its count four bytes past it
    let at = std::ptr::from_ref(map) as usize - bytes.as_ptr() as usize + 4;
    assert_eq!(
        bytes[at..at + 4],
        (ENTRIES as u32).to_le_bytes(),
        "a map's count lies after its pointer"
    );
    at
}

/// Change a map's stored count, one below its entries and one above, and assert each is refused
///
/// # Arguments
///
/// * `bytes` - A valid archive
/// * `at` - Where one of its maps' count lies
/// * `validate` - The check a peer runs on what it reads
/// * `why` - What rkyv's refusal says
fn refused(bytes: &AlignedVec, at: usize, validate: fn(&[u8]) -> Result<(), Error>, why: &str) {
    // a count one below its entries, and one above
    for count in [ENTRIES - 1, ENTRIES + 1] {
        let mut changed = bytes.clone();
        changed[at..at + 4].copy_from_slice(&(count as u32).to_le_bytes());
        match validate(&changed) {
            Ok(()) => panic!("a map holding {ENTRIES} entries and counting {count} validated"),
            Err(error) => {
                let said = error.to_string();
                assert!(said.contains(why), "a count of {count} refused for {said:?}, not {why:?}");
            }
        }
    }
}

/// The server's check of a bundle off the wire, its result alone
///
/// # Arguments
///
/// * `raw` - The bundle's bytes
fn bundle_validates(raw: &[u8]) -> Result<(), Error> {
    // the check every bundle a node reads goes through before anything is routed
    Queries::<MapDbClient>::access(raw).map(|_| ())
}

/// The client's check of an answer off the wire, its result alone
///
/// # Arguments
///
/// * `raw` - The answer's bytes
fn answer_validates(raw: &[u8]) -> Result<(), Error> {
    // the check `ShoalResponse::new` runs on every answer a client reads
    <MapDbResponseKinds as RkyvSupport>::access(raw).map(|_| ())
}

/// An insert whose row's map counts are not its entries is refused at the server's check
///
/// rkyv 0.8.12 validated it, and a shard built with overflow checks would have panicked when its
/// insert iterated the B-tree, or read past the hash table's control bytes.
#[test]
fn an_insert_whose_maps_miscount_their_entries_is_refused() {
    // a bundle of one insert, archived as a client sends it
    let bundle = Queries::<MapDbClient>::default().add(tallies());
    let bytes = rkyv::to_bytes::<Error>(&bundle).expect("a bundle archives");
    // the insert's row, found where it lies in the bundle
    let archived = Queries::<MapDbClient>::access(&bytes).expect("a valid bundle validates");
    let ArchivedMapDbQueryKinds::Tallies(query) = &archived.queries[0];
    let ArchivedUnsortedQuery::Insert { row, .. } = &**query else {
        panic!("the bundle's query is not its insert: {query:?}");
    };
    assert_eq!(row.counts.iter().count(), ENTRIES as usize);
    assert_eq!(row.seen.iter().count(), ENTRIES as usize);
    // each map's count, lowered and raised
    let counts = count_at(&bytes, &row.counts);
    let seen = count_at(&bytes, &row.seen);
    refused(&bytes, counts, bundle_validates, "B-tree map claimed to have");
    refused(&bytes, seen, bundle_validates, "different number of elements");
}

/// An answer whose rows' map counts are not their entries is refused at the client's check
#[test]
fn an_answer_whose_maps_miscount_their_entries_is_refused() {
    // a get's answer of one row, archived as a node sends it
    let answer = MapDbResponseKinds::Tallies(Response {
        id: Uuid::nil(),
        index: 0,
        data: ResponseAction::Get(Some(GetRows::single(9, vec![tallies()]))),
        end: true,
    });
    let bytes = rkyv::to_bytes::<Error>(&answer).expect("an answer archives");
    // the answer's row, found where it lies
    let archived = <MapDbResponseKinds as RkyvSupport>::access(&bytes).expect("a valid answer validates");
    let ArchivedMapDbResponseKinds::Tallies(response) = archived;
    let ArchivedResponseAction::Get(ArchivedOption::Some(rows)) = &response.data else {
        panic!("the answer is not a get's rows");
    };
    let row = &rows.rows[0];
    // each map's count, lowered and raised
    let counts = count_at(&bytes, &row.counts);
    let seen = count_at(&bytes, &row.seen);
    refused(&bytes, counts, answer_validates, "B-tree map claimed to have");
    refused(&bytes, seen, answer_validates, "different number of elements");
}
