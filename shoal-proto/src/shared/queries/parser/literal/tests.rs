//! Tests for the value of a SHQL literal, and for what each type makes of one

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::Literal;

/// A struct of one unnamed field
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Meters(u64);

/// A struct of two unnamed fields
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Pair(u8, String);

/// A struct of nothing
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Nothing;

/// A struct of named fields, one of which may be left out
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Place {
    /// A field that has to be there
    name: String,
    /// One that does not
    height: Option<f32>,
}

/// A struct that takes no field but its own
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Strict {
    /// Its only field
    name: String,
}

/// An enum with a variant of each kind
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
enum Shape {
    /// One of nothing
    Point,
    /// One of a value
    Circle(u32),
    /// One of a tuple
    Box(u32, u32),
    /// One of named fields
    Named {
        /// Its only field
        side: u32,
    },
}

/// An enum told by what it holds alone
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
enum Either {
    /// A number
    Number(u64),
    /// A string
    Text(String),
}

/// Every kind of value JSON can hold, each at the edges where a type stops taking it
fn every_json() -> Vec<Value> {
    vec![
        json!(null),
        json!(true),
        json!(0),
        json!(7),
        json!(-7),
        json!(255),
        json!(256),
        json!(-129),
        json!(i64::MIN),
        json!(i64::MAX),
        json!(u64::MAX),
        json!(0.5),
        json!(-0.0),
        json!(2.0),
        json!(1e300),
        json!(""),
        json!("a"),
        json!("it's"),
        json!("Point"),
        json!("Circle"),
        json!("Box"),
        json!("Named"),
        json!("Oval"),
        json!("67e55044-10b1-426f-9247-bb680e5fe0c8"),
        json!([]),
        json!([1]),
        json!([1, "a"]),
        json!([1, "a", 2]),
        json!([[1], [2, 3]]),
        json!(["a", 0.5]),
        json!([null, 1]),
        json!({}),
        json!({ "name": "Ararat" }),
        json!({ "name": "Ararat", "height": 5137 }),
        json!({ "name": "Ararat", "height": null, "odd": [1] }),
        json!({ "name": 1 }),
        json!({ "Point": null }),
        json!({ "Point": 1 }),
        json!({ "Circle": 3 }),
        json!({ "Circle": "3" }),
        json!({ "Box": [1, 2] }),
        json!({ "Box": [] }),
        json!({ "Box": [1, 2, 3] }),
        json!({ "Box": 1 }),
        json!({ "Named": { "side": 4 } }),
        json!({ "Named": [4] }),
        json!({ "Point": null, "Circle": 3 }),
        json!({ "1": 1, "2": 2 }),
        json!({ "-1": 1 }),
        json!({ "1.5": 1 }),
        json!({ " 1": 1 }),
        json!({ "1 ": 1 }),
        json!({ "1x": 1 }),
        json!({ "": 1 }),
        json!({ "true": 1 }),
        json!({ "300": 1 }),
    ]
}

/// Hold what a type makes of every JSON value to what it makes of the same literal, refusals and their words included
fn reads_as_json_does<T: DeserializeOwned + Debug>() {
    for value in every_json() {
        let of = std::any::type_name::<T>();
        let read = Literal::from(value.clone()).read::<T>();
        // the values are compared as they print, since not every type here compares
        let said = |read: Result<T, serde_json::Error>| format!("{:?}", read.map_err(|error| error.to_string()));
        assert_eq!(said(read), said(serde_json::from_value::<T>(value.clone())), "{value} as {of}");
    }
}

/// A literal JSON can hold is read as every type exactly as its JSON is
#[test]
fn a_literal_is_read_as_its_json_is() {
    // every number
    reads_as_json_does::<u8>();
    reads_as_json_does::<u16>();
    reads_as_json_does::<u32>();
    reads_as_json_does::<u64>();
    reads_as_json_does::<u128>();
    reads_as_json_does::<i8>();
    reads_as_json_does::<i16>();
    reads_as_json_does::<i32>();
    reads_as_json_does::<i64>();
    reads_as_json_does::<i128>();
    reads_as_json_does::<f32>();
    reads_as_json_does::<f64>();
    // every other scalar
    reads_as_json_does::<bool>();
    reads_as_json_does::<char>();
    reads_as_json_does::<String>();
    reads_as_json_does::<()>();
    reads_as_json_does::<uuid::Uuid>();
    // what holds others
    reads_as_json_does::<Option<u8>>();
    reads_as_json_does::<Option<Option<String>>>();
    reads_as_json_does::<Vec<u8>>();
    reads_as_json_does::<Vec<Option<u32>>>();
    reads_as_json_does::<Vec<Vec<u8>>>();
    reads_as_json_does::<(u8, String)>();
    reads_as_json_does::<[u8; 1]>();
    reads_as_json_does::<Value>();
    // a map's keys are strings, whatever type they are read as
    reads_as_json_does::<BTreeMap<String, u8>>();
    reads_as_json_does::<BTreeMap<u8, u8>>();
    reads_as_json_does::<BTreeMap<i64, u8>>();
    reads_as_json_does::<BTreeMap<u128, u8>>();
    reads_as_json_does::<BTreeMap<bool, u8>>();
    reads_as_json_does::<BTreeMap<Option<u8>, u8>>();
    reads_as_json_does::<BTreeMap<char, u8>>();
    reads_as_json_does::<BTreeMap<Shape, u32>>();
    // and what a program declares
    reads_as_json_does::<Meters>();
    reads_as_json_does::<Pair>();
    reads_as_json_does::<Nothing>();
    reads_as_json_does::<Place>();
    reads_as_json_does::<Strict>();
    reads_as_json_does::<Shape>();
    reads_as_json_does::<Either>();
}

/// Hold the literal of a value to what serde_json makes of it, and to being read back as the value
fn writes_as_json_does<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
    let literal = Literal::of(value).expect("a value that is written");
    assert_eq!(literal, Literal::from(serde_json::to_value(value).expect("a value JSON holds")), "{value:?}");
    assert_eq!(literal.read::<T>().expect("a value of its type"), *value);
}

/// The literal of a value says what its JSON does, and reads back as it
/// ([F186](../../../../../../docs/src/features/typed-grid-values.md))
#[test]
fn a_literal_of_a_value_is_its_json() {
    // every scalar
    writes_as_json_does(&(1u8, -1i16, 0.5f64, true, 'c', "it's".to_owned()));
    writes_as_json_does(&(u64::MAX, i64::MIN, None::<u8>, Some(1u32), ()));
    writes_as_json_does(&uuid::Uuid::from_u128(7));
    // what holds others
    writes_as_json_does(&vec![Some(vec![1u8]), None]);
    writes_as_json_does(&BTreeMap::from([(1u8, 'a'), (20, 'b')]));
    writes_as_json_does(&BTreeMap::from([(true, 1u8), (false, 0)]));
    writes_as_json_does(&BTreeMap::from([('k', 1u8)]));
    writes_as_json_does(&BTreeMap::from([(Shape::Point, 1u32)]));
    // and what a program declares
    writes_as_json_does(&Meters(3));
    writes_as_json_does(&Pair(1, "a".to_owned()));
    writes_as_json_does(&Nothing);
    writes_as_json_does(&Place { name: "Ararat".to_owned(), height: Some(5137.5) });
    writes_as_json_does(&vec![Shape::Point, Shape::Circle(3), Shape::Box(1, 2), Shape::Named { side: 4 }]);
    writes_as_json_does(&vec![Either::Number(1), Either::Text("a".to_owned())]);
}

/// A value JSON has no number for keeps it in its literal, and a short float its digits (F186)
#[test]
fn a_literal_of_a_value_keeps_its_numbers() {
    assert_eq!(Literal::of(&[u128::MAX]).unwrap(), Literal::List(vec![Literal::from(u128::MAX)]));
    let nan = Literal::of(&(f64::NAN, Some(f32::NEG_INFINITY))).unwrap();
    assert_eq!(nan, Literal::List(vec![Literal::from(f64::NAN), Literal::from(f64::NEG_INFINITY)]));
    assert_eq!(Literal::of(&BTreeMap::from([(u128::MAX, 1u8)])).unwrap().to_json(), format!("{{\"{}\":1}}", u128::MAX));
    // the digits a float of 32 bits is shown by, and it is still that float
    for float in [0.1f32, f32::MIN_POSITIVE, f32::MAX, 16_777_216.0, -0.0] {
        let literal = Literal::of(&float).unwrap();
        assert_eq!(literal.read::<f32>().unwrap().to_bits(), float.to_bits());
    }
    assert_eq!(Literal::of(&0.1f32).unwrap(), Literal::from(0.1f64));
    // a key that no string says is refused, and never made into one that is read as another
    assert!(Literal::of(&BTreeMap::from([(vec![1u8], 1u8)])).is_err());
    assert!(Literal::of(&BTreeMap::from([(None::<u8>, 1u8)])).is_err());
}

/// An integer past 64 bits is read by every type that holds it, wherever it is
#[test]
fn a_wide_integer_is_read_where_it_fits() {
    // the edges of both types, each held one way however it was made
    assert_eq!(Literal::from(u128::MAX).read::<u128>().unwrap(), u128::MAX);
    assert_eq!(Literal::from(i128::MIN).read::<i128>().unwrap(), i128::MIN);
    assert_eq!(Literal::from(i128::MAX.unsigned_abs()), Literal::from(i128::MAX));
    let wide = u128::from(u64::MAX) + 1;
    assert_eq!(Literal::from(wide).read::<u128>().unwrap(), wide);
    assert_eq!(Literal::from(wide).read::<i128>().unwrap().unsigned_abs(), wide);
    // inside an option, a list and a map, and as a map's key
    assert_eq!(Literal::from(wide).read::<Option<u128>>().unwrap(), Some(wide));
    let list = Literal::List(vec![Literal::from(1u8), Literal::from(wide)]);
    assert_eq!(list.read::<Vec<u128>>().unwrap(), [1, wide]);
    let map = Literal::Map(BTreeMap::from([(wide.to_string(), Literal::from(wide))]));
    assert_eq!(map.read::<HashMap<u128, u128>>().unwrap(), HashMap::from([(wide, wide)]));
    // a float takes any whole number, as the nearest one to it
    assert_eq!(Literal::from(wide).read::<f64>().unwrap(), 18_446_744_073_709_551_616.0);
    assert_eq!(Literal::from(-i128::from(u64::MAX) - 1).read::<Option<f32>>().unwrap(), Some(-18_446_744_073_709_551_616.0));
    // and what does not hold it says which integer it was
    for (error, says) in [
        (Literal::from(wide).read::<u64>().unwrap_err(), "integer `18446744073709551616` as u128, expected u64"),
        (Literal::from(wide).read::<String>().unwrap_err(), "integer `18446744073709551616` as u128, expected a string"),
        (Literal::from(i128::MIN).read::<bool>().unwrap_err(), "as i128, expected a boolean"),
    ] {
        assert!(error.to_string().contains(says), "{error}");
    }
}

/// A literal is written as the JSON it is, every digit of an integer kept
#[test]
fn a_literal_is_written_as_json() {
    for value in every_json() {
        assert_eq!(Literal::from(value.clone()).to_json(), value.to_string());
    }
    let wide = Literal::List(vec![Literal::from(u128::MAX), Literal::from(i128::MIN)]);
    assert_eq!(wide.to_json(), format!("[{},{}]", u128::MAX, i128::MIN));
}

/// A float JSON has no number for is written as its text, wherever it is, and never as a null
/// ([F184](../../../../../../docs/src/features/shql-nonfinite-floats.md))
#[test]
fn a_nonfinite_float_is_written_as_its_text() {
    let floats = [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, 0.5].map(Literal::from).to_vec();
    assert_eq!(Literal::List(floats.clone()).to_json(), r#"["inf","-inf","NaN",0.5]"#);
    // a NaN is found at any depth, and nothing else is taken for one
    let map = |value: Literal| Literal::Map(BTreeMap::from([("a".to_owned(), Literal::List(vec![value]))]));
    assert!(Literal::List(floats).holds_nan() && map(Literal::from(f64::NAN)).holds_nan());
    assert!(!map(Literal::from(f64::INFINITY)).holds_nan() && !Literal::from("NaN").holds_nan());
    // and one says what another does, which is how a write that is previewed is told to be the one that is sent
    assert_eq!(map(Literal::from(f64::NAN)), map(Literal::from(-f64::NAN)));
    assert_ne!(Literal::from(f64::NAN), Literal::from(f64::INFINITY));
    assert_ne!(Literal::from(f64::INFINITY), Literal::from(f64::NEG_INFINITY));
}
