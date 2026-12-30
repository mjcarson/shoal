//! A row's struct is shown as the value SHQL takes, and named in a read's `WHERE`, in a build with no engine
//! ([F186](../../docs/src/features/typed-grid-values.md))

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::queries::parser::read_typed;
use shoal::shared::traits::TableRowFormat;
use shoal::traits::{QuerySupport, RkyvSupport};
use shoal::ShoalUnsortedTable;
use std::collections::BTreeMap;

/// Where a stop is
#[derive(Debug, Clone, PartialEq, DeepSizeOf, Archive, Serialize, Deserialize, serde::Serialize, serde::Deserialize)]
#[rkyv(compare(PartialEq), derive(Debug))]
pub struct Place {
    /// The street it is on
    pub street: String,
    /// How far along it
    pub at: f64,
}

/// A row with a struct a read may keep rows by, and a map keyed by numbers
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "TypedDb")]
pub struct Stop {
    /// The stop's code
    #[shoal(partition)]
    pub code: Vec<u8>,
    /// Where it is
    #[shoal(filter)]
    pub place: Place,
    /// Who stops there, by the line's number
    pub lines: BTreeMap<u64, String>,
}

/// The schema of that row alone
#[shoal::db(client)]
pub struct TypedDb {
    /// The only table in this schema
    pub stop: PersistentUnsortedTable<Stop, FileSystem>,
}

/// A row's fields as a grid shows them
///
/// # Arguments
///
/// * `row` - The row
fn shown(row: &Stop) -> Vec<String> {
    let bytes = RkyvSupport::serialize(row).expect("a row archives");
    <Stop as RkyvSupport>::access(&bytes).expect("a row is read back").row_values()
}

/// What a row shows is read back by its field's type, and names the row in a statement bound to the typed query's bytes
#[test]
fn a_struct_is_shown_and_named_as_shql_takes_it() {
    let place = Place { street: "Main".to_owned(), at: 0.5 };
    let mut row = Stop { code: vec![1, 2], place, lines: BTreeMap::from([(7, "Tram".to_owned())]) };
    let shown = shown(&row);
    assert_eq!(shown, ["[1, 2]", r#"{"at": 0.5, "street": "Main"}"#, r#"{"7": "Tram"}"#]);
    // each is a value of its field
    for (field, text) in ["code", "place", "lines"].into_iter().zip(&shown) {
        assert!(read_typed(text, TypedDbClient::table_field_validator("Stop", field)).is_some(), "{field}: {text}");
    }
    // one holding a `NaN` equals nothing, itself included, unless its type says otherwise, so a write held to it would always
    // be refused and it is not read back
    row.place.at = f64::NAN;
    let text = &self::shown(&row)[1];
    assert_eq!(read_typed(text, TypedDbClient::table_field_validator("Stop", "place")), None, "{text}");
    // and a read's keys and filters name them as they are printed
    let query = "SELECT * FROM Stop WHERE code IN ([1, 2], []) AND place = {'at': 0.5, 'street': 'Main'}";
    let bound = TypedDbClient::parse(query).unwrap_or_else(|error| panic!("'{query}': {error}"));
    let filter = StopFilter { place: Some(vec![Place { street: "Main".to_owned(), at: 0.5 }]) };
    let typed: TypedDbQueryKinds = StopGet::new(vec![vec![1, 2], vec![]]).filters(filter).into();
    let wire = |query: &TypedDbQueryKinds| RkyvSupport::serialize(query).expect("a query archives").to_vec();
    assert_eq!(wire(&bound), wire(&typed));
    // one that lacks a field is refused where it is written
    let query = "SELECT * FROM Stop WHERE code = [1] AND place = {'at': 0.5}";
    let error = TypedDbClient::parse(query).expect_err("half a place bound");
    assert_eq!(&query[error.start..error.end], "{'at': 0.5}", "{error}");
}
