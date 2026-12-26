//! SHQL binds an infinity and a `NaN` in a build with no engine
//! ([F184](../../docs/src/features/shql-nonfinite-floats.md))

use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};
use shoal::shared::queries::{Conditional, ConditionalWrite, WriteCondition};
use shoal::traits::{QuerySupport, RkyvSupport};
use shoal::ShoalUnsortedTable;

/// A row with a float of each size, and a field of each type that is none
#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
#[rkyv(derive(Debug))]
#[shoal_table(db = "GaugeDb")]
pub struct Gauge {
    /// The partition key
    #[shoal(partition)]
    pub id: u64,
    /// The least it read, which a read may keep rows by
    #[shoal(filter, update)]
    pub low: f64,
    /// The most it read, which there may be none of
    #[shoal(filter, update)]
    pub high: Option<f32>,
    /// What it is called
    #[shoal(filter, update)]
    pub name: String,
    /// Whether it is on
    #[shoal(filter, update)]
    pub on: bool,
    /// Every reading
    pub readings: Vec<f64>,
}

/// The schema of that row alone
#[shoal::db(client)]
pub struct GaugeDb {
    /// The only table in this schema
    pub gauge: PersistentUnsortedTable<Gauge, FileSystem>,
}

/// The bytes a query goes on the wire as
///
/// # Arguments
///
/// * `query` - The query to serialize
fn wire(query: &GaugeDbQueryKinds) -> Vec<u8> {
    RkyvSupport::serialize(query).expect("a query this test built archives").to_vec()
}

/// An infinity and a `NaN` are read by and written, each as the typed query has it, in a float of either size
#[test]
fn a_nonfinite_float_binds_wherever_a_float_does() {
    for (text, float, narrow) in [
        ("inf", f64::INFINITY, f32::INFINITY),
        ("-infinity", f64::NEG_INFINITY, f32::NEG_INFINITY),
        ("NaN", f64::NAN, f32::NAN),
    ] {
        // a read's filters
        let query = format!("SELECT * FROM Gauge WHERE id = 1 AND low IN ({text}, 1.5) AND high = {text}");
        let bound = GaugeDbClient::parse(&query).unwrap_or_else(|error| panic!("'{query}': {error}"));
        let filter = GaugeFilter { low: Some(vec![float, 1.5]), high: Some(vec![Some(narrow)]), ..GaugeFilter::default() };
        assert_eq!(wire(&bound), wire(&GaugeGet::new(vec![1]).filters(filter).into()), "{query}");
        // and a write's row, inside a list too
        let statement =
            format!("INSERT INTO Gauge (id, low, high, name, on, readings) VALUES (1, {text}, {text}, 'inf', true, [{text}, 2.0])");
        let bound = GaugeDbClient::parse_write(&statement).unwrap_or_else(|error| panic!("'{statement}': {error}"));
        let typed = Gauge { id: 1, low: float, high: Some(narrow), name: "inf".to_owned(), on: true, readings: vec![float, 2.0] };
        assert_eq!(wire(&bound), wire(&typed.into()), "{statement}");
    }
}

/// A field that is no float refuses each where it is written, naming the field's type, in a read and in a write
#[test]
fn a_nonfinite_float_names_the_type_that_refuses_it() {
    for float in ["inf", "-inf", "NaN"] {
        for (statement, says) in [
            (format!("SELECT * FROM Gauge WHERE id = {float}"), "expected u64"),
            // the word is never taken for a string, even where only a string would do
            (format!("SELECT * FROM Gauge WHERE id = 1 AND name = {float}"), "expected a string"),
            (format!("SELECT * FROM Gauge WHERE id = 1 AND on = {float}"), "expected a boolean"),
            (format!("UPDATE Gauge SET name = {float} WHERE id = 1"), "expected a string"),
            (format!("DELETE FROM Gauge WHERE id = 1 IF on = {float}"), "expected a boolean"),
        ] {
            // a read and a write are bound by different code
            let error = match statement.starts_with("SELECT") {
                true => GaugeDbClient::parse(&statement).map(|_| ()),
                false => GaugeDbClient::parse_write(&statement).map(|_| ()),
            }
            .expect_err("it bound");
            assert_eq!(&statement[error.start..error.end], float, "{error}");
            assert!(error.message.contains(says), "'{statement}': {error}");
        }
    }
}

/// An `IF` that names a `NaN`, in a filter field alone or beside others, binds to the values the row has to hold, and any
/// other to what it always did (F185)
#[test]
fn an_if_on_a_nan_binds_to_the_kind_that_holds_one() {
    let delete = || GaugeDelete::new(1);
    let none = GaugeHeld::default;
    for (condition, held) in [
        ("low = NaN", GaugeHeld { low: Some(f64::NAN), ..none() }),
        ("low = 1.5 AND high = NaN", GaugeHeld { low: Some(1.5), high: Some(Some(f32::NAN)), ..none() }),
        ("readings = [1.5, NaN]", GaugeHeld { readings: Some(vec![1.5, f64::NAN]), ..none() }),
    ] {
        let statement = format!("DELETE FROM Gauge WHERE id = 1 IF {condition}");
        let bound = GaugeDbClient::parse_write(&statement).unwrap_or_else(|error| panic!("'{statement}': {error}"));
        let typed = delete().if_holds(held.clone());
        assert!(matches!(typed.condition, WriteCondition::HoldsSame(_)), "{statement}");
        assert_eq!(wire(&bound), wire(&typed.into()), "{statement}");
        // which is not the kind that a `NaN` never meets
        let older = Conditional { write: delete(), condition: WriteCondition::Holds(Box::new(held)) };
        assert_ne!(wire(&bound), wire(&older.into()), "{statement}");
    }
    // an infinity is a filter's still, and a field that is no filter's is held as before
    let bound = GaugeDbClient::parse_write("DELETE FROM Gauge WHERE id = 1 IF low = inf").expect("it binds");
    let filter = GaugeFilter { low: Some(vec![f64::INFINITY]), ..GaugeFilter::default() };
    assert_eq!(wire(&bound), wire(&delete().if_matches(filter).into()));
    let bound = GaugeDbClient::parse_write("DELETE FROM Gauge WHERE id = 1 IF readings = [inf]").expect("it binds");
    let older = Conditional {
        write: delete(),
        condition: WriteCondition::Holds(Box::new(GaugeHeld { readings: Some(vec![f64::INFINITY]), ..none() })),
    };
    assert_eq!(wire(&bound), wire(&older.into()));
}
