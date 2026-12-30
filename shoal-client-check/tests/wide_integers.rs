//! SHQL binds an integer past 64 bits in a build with no engine
//! ([F183](../../docs/src/features/shql-wide-integers.md))

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::queries::SortRange;
use shoal::traits::{QuerySupport, RkyvSupport};
use shoal::ShoalSortedTable;
use std::ops::Bound;

/// A row with an integer of 128 bits in each role a field has, and a float
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalSortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "WideDb")]
pub struct Wide {
    /// The partition key
    #[shoal(partition)]
    pub id: u128,
    /// The sort key
    #[shoal(sort)]
    pub at: i128,
    /// A field a read may keep rows by
    #[shoal(filter)]
    pub kind: u128,
    /// A field an update may set
    #[shoal(update)]
    pub total: Option<i128>,
    /// A narrower integer
    #[shoal(filter, update)]
    pub count: u64,
    /// A float
    #[shoal(filter)]
    pub share: f64,
}

/// The schema of that row alone
#[shoal::db(client)]
pub struct WideDb {
    /// The only table in this schema
    pub wide: PersistentSortedTable<Wide, FileSystem>,
}

/// The bytes a query goes on the wire as
///
/// # Arguments
///
/// * `query` - The query to serialize
fn wire(query: &WideDbQueryKinds) -> Vec<u8> {
    RkyvSupport::serialize(query).expect("a query this test built archives").to_vec()
}

/// A wide integer names a row by its keys, bounds and filters a read, and is written, each as the typed query has it
#[test]
fn a_wide_integer_binds_wherever_its_field_does() {
    let (id, at) = (u128::MAX, i128::MIN);
    // a read's keys, and its filter
    let query = format!("SELECT * FROM Wide WHERE id IN ({id}, 1) AND at = {at} AND kind = {id}");
    let bound = WideDbClient::parse(&query).unwrap_or_else(|error| panic!("'{query}': {error}"));
    let filter = WideFilter { kind: Some(vec![id]), ..WideFilter::default() };
    assert_eq!(wire(&bound), wire(&WideGet::new(vec![id, 1]).sort_keys(vec![at]).filters(filter).into()), "{query}");
    // both ends of a range
    let query = format!("SELECT * FROM Wide WHERE id = {id} AND at >= {at} AND at < {}", i128::MAX);
    let bound = WideDbClient::parse(&query).unwrap_or_else(|error| panic!("'{query}': {error}"));
    let range = SortRange::new(Bound::Included(at), Bound::Excluded(i128::MAX));
    assert_eq!(wire(&bound), wire(&WideGet::new(vec![id]).sort_range(range).into()), "{query}");
    // and a write's row, with a float given a whole number no 64 bits hold
    let statement = format!("INSERT INTO Wide (id, at, kind, total, count, share) VALUES ({id}, {at}, {id}, {at}, 1, {})", 1u128 << 64);
    let bound = WideDbClient::parse_write(&statement).unwrap_or_else(|error| panic!("'{statement}': {error}"));
    let typed = Wide { id, at, kind: id, total: Some(at), count: 1, share: 18_446_744_073_709_551_616.0 };
    assert_eq!(wire(&bound), wire(&typed.into()), "{statement}");
}

/// An integer past what its field holds is refused where it is written, naming the field's type, in a read and in a write
#[test]
fn an_integer_past_its_field_names_the_fields_type() {
    let refused = [
        ("SELECT * FROM Wide WHERE id = -1", "-1", "u128"),
        ("SELECT * FROM Wide WHERE id = 1 AND at = 340282366920938463463374607431768211455", "340282366920938463463374607431768211455", "i128"),
        ("SELECT * FROM Wide WHERE id = 1 AND count = 18446744073709551616", "18446744073709551616", "expected u64"),
        ("UPDATE Wide SET count = 18446744073709551616 WHERE id = 1 AND at = 1", "18446744073709551616", "expected u64"),
        ("DELETE FROM Wide WHERE id = 1 AND at = 1 IF count = -9223372036854775809", "-9223372036854775809", "expected u64"),
        ("DELETE FROM Wide WHERE id = 340282366920938463463374607431768211456 AND at = 1", "340282366920938463463374607431768211456", "larger than any integer type holds"),
    ];
    for (statement, blamed, says) in refused {
        // a read and a write are bound by different code
        let error = match statement.starts_with("SELECT") {
            true => WideDbClient::parse(statement).map(|_| ()),
            false => WideDbClient::parse_write(statement).map(|_| ()),
        }
        .expect_err("it bound");
        assert_eq!(&statement[error.start..error.end], blamed, "{error}");
        assert!(error.message.contains(says), "'{statement}': {error}");
    }
}
