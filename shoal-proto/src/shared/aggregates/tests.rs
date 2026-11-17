//! Tests of an aggregate's terms, values, fields and folds

use super::*;

/// A term of each op, over fields at a few positions
fn terms() -> Vec<AggregateTerm> {
    vec![
        AggregateTerm {
            op: AggregateOp::Sum,
            field: 3,
        },
        AggregateTerm {
            op: AggregateOp::Min,
            field: 700,
        },
        AggregateTerm {
            op: AggregateOp::Max,
            field: 3,
        },
    ]
}

/// A row of every kind of field a term may name, archived and accessed as a page reads one
#[derive(rkyv::Archive, rkyv::Serialize)]
struct Fields {
    /// An unsigned byte
    small: u8,
    /// A signed integer
    signed: i32,
    /// A large unsigned integer
    big: u64,
    /// An option with a value
    maybe: Option<i64>,
    /// An option with none
    none: Option<u16>,
    /// A float
    float: f32,
    /// A double
    double: f64,
}

#[test]
fn terms_round_trip_padded_to_sixteen_bytes() {
    // three terms take twelve bytes and four of padding
    let mut bytes = Vec::new();
    write_terms(&mut bytes, &terms());
    assert_eq!(bytes.len(), 16);
    assert_eq!(terms_len(3), 16);
    assert_eq!(terms_len(4), 16);
    assert_eq!(terms_len(5), 32);
    assert_eq!(terms_len(0), 0);
    // each reads back as it was written, and the padding is zeros
    let read: Vec<_> = bytes[..12]
        .chunks_exact(AGGREGATE_TERM_BYTES)
        .map(|raw| AggregateTerm::read(raw).unwrap())
        .collect();
    assert_eq!(read, terms());
    assert!(bytes[12..].iter().all(|byte| *byte == 0));
}

#[test]
fn a_term_of_an_unknown_op_or_a_reserved_byte_is_refused() {
    // no op zero, none past max
    for op in [0u8, 4, 255] {
        assert!(AggregateTerm::read(&[op, 0, 1, 0]).is_err());
    }
    // the byte after the op is reserved
    assert!(AggregateTerm::read(&[1, 1, 1, 0]).is_err());
    assert!(AggregateTerm::read(&[1, 0, 1, 0]).is_ok());
}

#[test]
fn values_round_trip_as_thirty_two_bytes() {
    let values = [
        TermValue::default(),
        TermValue {
            counted: 7,
            value: Some(Number::Int(-(1i128 << 100))),
        },
        TermValue {
            counted: 2,
            value: Some(Number::Int(i128::MAX)),
        },
        TermValue {
            counted: 9,
            value: Some(Number::Float(-2.5)),
        },
    ];
    for value in values {
        let mut bytes = Vec::new();
        value.write(&mut bytes);
        assert_eq!(bytes.len(), AGGREGATE_VALUE_BYTES);
        assert_eq!(TermValue::read(&bytes).unwrap(), value);
    }
    // a NaN keeps its bits
    let mut bytes = Vec::new();
    TermValue {
        counted: 1,
        value: Some(Number::Float(f64::NAN)),
    }
    .write(&mut bytes);
    match TermValue::read(&bytes).unwrap().value {
        Some(Number::Float(read)) => assert!(read.is_nan()),
        other => panic!("a NaN read back as {other:?}"),
    }
}

#[test]
fn a_value_no_node_writes_is_refused() {
    // a value's bytes, for each case to break
    let mut float = Vec::new();
    TermValue {
        counted: 1,
        value: Some(Number::Float(1.0)),
    }
    .write(&mut float);
    let mut none = Vec::new();
    TermValue::default().write(&mut none);
    // a flag this build does not read
    let mut flagged = none.clone();
    flagged[24] = 1 << 2;
    assert!(TermValue::read(&flagged).is_err());
    // a reserved byte
    let mut reserved = none.clone();
    reserved[31] = 1;
    assert!(TermValue::read(&reserved).is_err());
    // a float with no value
    let mut floating = none.clone();
    floating[24] = VALUE_FLOAT;
    assert!(TermValue::read(&floating).is_err());
    // a float with bits above its eight bytes
    let mut high = float.clone();
    high[12] = 1;
    assert!(TermValue::read(&high).is_err());
    // bytes where no value is
    let mut stray = none;
    stray[3] = 1;
    assert!(TermValue::read(&stray).is_err());
}

#[test]
fn every_kind_of_field_is_read_where_it_lies() {
    let row = Fields {
        small: 200,
        signed: -12,
        big: u64::MAX,
        maybe: Some(-9),
        none: None,
        float: 1.5,
        double: -0.25,
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&row).unwrap();
    let archived = rkyv::access::<ArchivedFields, rkyv::rancor::Error>(&bytes).unwrap();
    // integers widened exactly, floats to 64 bits, an empty option to nothing
    assert_eq!(u8::number(&archived.small), Some(Number::Int(200)));
    assert_eq!(i32::number(&archived.signed), Some(Number::Int(-12)));
    assert_eq!(u64::number(&archived.big), Some(Number::Int(i128::from(u64::MAX))));
    assert_eq!(<Option<i64>>::number(&archived.maybe), Some(Number::Int(-9)));
    assert_eq!(<Option<u16>>::number(&archived.none), None);
    assert_eq!(f32::number(&archived.float), Some(Number::Float(1.5)));
    assert_eq!(f64::number(&archived.double), Some(Number::Float(-0.25)));
    // an option is its value's kind
    assert_eq!(<Option<i64>>::KIND, AggregateKind::Signed(64));
    assert_eq!(<Option<f32>>::KIND, AggregateKind::Float(32));
}

#[test]
fn a_kinds_bounds_are_its_types() {
    assert_eq!(AggregateKind::Unsigned(8).least(), Some(0));
    assert_eq!(AggregateKind::Unsigned(8).greatest(), Some(255));
    assert_eq!(AggregateKind::Signed(8).least(), Some(-128));
    assert_eq!(AggregateKind::Signed(8).greatest(), Some(127));
    assert_eq!(AggregateKind::Unsigned(64).greatest(), Some(i128::from(u64::MAX)));
    assert_eq!(AggregateKind::Signed(64).least(), Some(i128::from(i64::MIN)));
    assert_eq!(AggregateKind::Float(64).least(), None);
}

#[test]
fn an_integer_sum_past_128_bits_is_an_error_never_wrapped() {
    let mut value = TermValue {
        counted: 1,
        value: Some(Number::Int(i128::MAX)),
    };
    assert_eq!(
        value.add(AggregateOp::Sum, Number::Int(1)),
        Err(AggregateError::Overflow)
    );
    // a least or a greatest never overflows
    let mut least = TermValue {
        counted: 1,
        value: Some(Number::Int(i128::MAX)),
    };
    least.add(AggregateOp::Min, Number::Int(1)).unwrap();
    assert_eq!(least.value, Some(Number::Int(1)));
    assert_eq!(least.counted, 2);
}

#[test]
fn a_float_follows_ieee_a_least_and_a_greatest_skipping_nan() {
    // a sum of a NaN is NaN
    let mut sum = TermValue::default();
    sum.add(AggregateOp::Sum, Number::Float(1.0)).unwrap();
    sum.add(AggregateOp::Sum, Number::Float(f64::NAN)).unwrap();
    assert!(sum.value.unwrap().as_f64().is_nan());
    // a least and a greatest skip it
    let mut least = TermValue::default();
    let mut greatest = TermValue::default();
    for number in [3.0, f64::NAN, -1.0] {
        least.add(AggregateOp::Min, Number::Float(number)).unwrap();
        greatest.add(AggregateOp::Max, Number::Float(number)).unwrap();
    }
    assert_eq!(least.value, Some(Number::Float(-1.0)));
    assert_eq!(greatest.value, Some(Number::Float(3.0)));
    assert_eq!(least.counted, 3);
    // an integer is never folded with a float
    assert!(Number::Int(1).fold(AggregateOp::Sum, Number::Float(1.0)).is_err());
}

#[test]
fn partials_fold_their_rows_and_each_term() {
    // two pages of a sum, a least and a greatest of one field, the second with no value for it
    let mut first = Partial::empty(&terms());
    let mut second = Partial::empty(&terms());
    for value in [5i128, -3, 11] {
        first
            .add_row(|field| Ok((field == 3).then_some(Number::Int(value))))
            .unwrap();
    }
    second.add_row(|_| Ok(None)).unwrap();
    first.fold(&second).unwrap();
    assert_eq!(first.rows, 4);
    let sum = first.term(AggregateOp::Sum, 3).unwrap();
    assert_eq!(sum.value, Some(Number::Int(13)));
    assert_eq!(sum.counted, 3);
    assert_eq!(first.term(AggregateOp::Max, 3).unwrap().value, Some(Number::Int(11)));
    // the term over a field no row had a value for counted nothing
    assert_eq!(first.term(AggregateOp::Min, 700).unwrap(), &TermValue::default());
    // partials of other terms never fold
    let other = Partial::empty(&terms()[..1]);
    assert!(first.fold(&other).is_err());
    // a field that does not aggregate is the row's error
    assert!(Partial::empty(&terms())
        .add_row(|_| Err(AggregateError::Mismatch("no such field")))
        .is_err());
}

#[test]
fn a_hostile_answer_is_refused_before_it_is_folded() {
    let kinds = |field: u16| match field {
        3 => Some(AggregateKind::Unsigned(8)),
        700 => Some(AggregateKind::Float(64)),
        _ => None,
    };
    let honest = vec![
        TermValue {
            counted: 2,
            value: Some(Number::Int(510)),
        },
        TermValue {
            counted: 1,
            value: Some(Number::Float(0.5)),
        },
        TermValue {
            counted: 2,
            value: Some(Number::Int(255)),
        },
    ];
    assert!(Partial::from_answer(2, &terms(), honest.clone(), kinds).is_ok());
    // a value for each way it can be wrong, put in turn where the honest one was
    let cases: [(usize, TermValue); 6] = [
        // counted more rows than the page kept
        (0, TermValue { counted: 3, value: Some(Number::Int(3)) }),
        // counted rows and holds nothing
        (0, TermValue { counted: 1, value: None }),
        // holds a value and counted nothing
        (0, TermValue { counted: 0, value: Some(Number::Int(0)) }),
        // a sum past what two bytes could add to
        (0, TermValue { counted: 2, value: Some(Number::Int(511)) }),
        // a greatest that is no byte
        (2, TermValue { counted: 2, value: Some(Number::Int(256)) }),
        // an integer where the field is a float
        (1, TermValue { counted: 1, value: Some(Number::Int(1)) }),
    ];
    for (index, wrong) in cases {
        let mut values = honest.clone();
        values[index] = wrong;
        assert!(
            Partial::from_answer(2, &terms(), values, kinds).is_err(),
            "{wrong:?} at {index} was taken"
        );
    }
    // another number of values than terms, and a field that does not aggregate
    assert!(Partial::from_answer(2, &terms(), honest[..2].to_vec(), kinds).is_err());
    assert!(Partial::from_answer(2, &terms(), honest, |_| None).is_err());
}

/// The fields of a test table: one that aggregates
#[derive(Debug, Clone, Copy, PartialEq)]
enum TestFields {
    /// A field at position 3
    Count,
}

impl AggregateFields for TestFields {
    /// Its position
    fn position(self) -> u16 {
        3
    }

    /// Its kind
    fn kind(self) -> AggregateKind {
        AggregateKind::Unsigned(32)
    }

    /// Its name
    fn name(self) -> &'static str {
        "count"
    }

    /// The field at a position
    ///
    /// # Arguments
    ///
    /// * `position` - The position
    fn from_position(position: u16) -> Option<Self> {
        (position == 3).then_some(TestFields::Count)
    }

    /// The field of a name
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    fn from_name(name: &str) -> Option<Self> {
        (name == "count").then_some(TestFields::Count)
    }
}

#[test]
fn an_aggregate_asks_each_term_once_and_an_average_by_its_sum() {
    let asked = Aggregates::new()
        .sum(TestFields::Count)
        .avg(TestFields::Count)
        .max(TestFields::Count);
    assert_eq!(asked.terms().len(), 2);
    assert!(asked.check().is_ok());
    // an average is its sum over the rows that had a value
    let mut total = Partial::empty(asked.terms());
    for value in [1i128, 2, 6] {
        total
            .add_row(|_| Ok(Some(Number::Int(value))))
            .unwrap();
    }
    assert_eq!(total.average(TestFields::Count), Some(3.0));
    assert_eq!(total.sum(TestFields::Count), Some(Number::Int(9)));
    assert_eq!(total.max(TestFields::Count), Some(Number::Int(6)));
    assert_eq!(total.min(TestFields::Count), None);
    // a count alone asks no term
    assert!(Aggregates::<NoAggregates>::new().terms().is_empty());
}
