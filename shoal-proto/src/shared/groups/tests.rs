//! Tests of the groups' fold, their keys, their sketches and what a client refuses of a page's

use super::*;
use crate::shared::aggregates::{AggregateKind, AggregateOp};

/// A row of three fields: a group's name if it has one, an optional number, and a string that is distinct
struct Row {
    /// What it is grouped by, at position 0
    name: Option<&'static str>,
    /// A number it may not have, at position 1
    units: Option<u32>,
    /// A value, at position 2
    value: String,
}

impl GroupRow for Row {
    /// The field at a position as a key
    fn key(&self, position: u16) -> Result<GroupKeyRef<'_>, AggregateError> {
        match position {
            0 => Ok(self.name.map_or(GroupKeyRef::Null, GroupKeyRef::Text)),
            1 => Ok(self.units.map_or(GroupKeyRef::Null, |units| GroupKeyRef::Int(units.into()))),
            2 => Ok(GroupKeyRef::Text(&self.value)),
            _ => Err(AggregateError::Mismatch("no such field")),
        }
    }

    /// Whether the field at a position has a value
    fn is_filled(&self, position: u16) -> Result<bool, AggregateError> {
        Ok(!self.key(position)?.is_null())
    }

    /// The units, the one field that aggregates
    fn number(&self, _position: u16) -> Result<Option<Number>, AggregateError> {
        Ok(self.units.map(|units| Number::Int(units.into())))
    }
}

/// The rows' fields as a table's derive describes them
const FIELDS: [GroupFieldInfo; 3] = [
    GroupFieldInfo {
        name: "name",
        kind: Some(GroupKind::Text),
    },
    GroupFieldInfo {
        name: "units",
        kind: Some(GroupKind::Int(0, u32::MAX as i128)),
    },
    GroupFieldInfo {
        name: "value",
        kind: Some(GroupKind::Text),
    },
];

/// Groups by name, a sum of units, and each kind of column
fn ask() -> (GroupAsk, Vec<AggregateTerm>) {
    let ask = GroupAsk {
        by: Some(0),
        columns: vec![
            GroupColumn { op: GroupOp::Counted, field: 1 },
            GroupColumn { op: GroupOp::Distinct, field: 2 },
            GroupColumn { op: GroupOp::Approx, field: 2 },
        ],
    };
    (ask, vec![AggregateTerm { op: AggregateOp::Sum, field: 1 }])
}

/// The kind of number units are
fn kind_of(position: u16) -> Option<AggregateKind> {
    (position == 1).then_some(AggregateKind::Unsigned(32))
}

/// Some rows: of each name in turn, every third with no units, a value shared by two rows of a group
///
/// # Arguments
///
/// * `from` - The first row's number
/// * `to` - One past the last's
fn rows(from: u32, to: u32) -> Vec<Row> {
    (from..to)
        .map(|n| Row {
            name: [Some("a"), Some("b"), None][n as usize % 3],
            units: (n / 3 % 3 != 0).then_some(n),
            value: format!("value-{}", n / 6),
        })
        .collect()
}

/// Groups of some rows
///
/// # Arguments
///
/// * `rows` - The rows
fn folded(rows: &[Row]) -> Groups {
    let (ask, terms) = ask();
    let mut groups = Groups::empty(&ask, &terms);
    for row in rows {
        groups.add_row(row).expect("the row folds");
    }
    groups
}

/// A group met on many pages is one group in the total, its counts summed, its values united
#[test]
fn a_group_met_on_many_pages_is_one() {
    let whole = folded(&rows(0, 900));
    // the same rows over pages cut inside every group and between a value's two rows
    let (ask, terms) = ask();
    let mut total = Groups::empty(&ask, &terms);
    for start in (0..900).step_by(7) {
        total.fold(folded(&rows(start, (start + 7).min(900)))).expect("the page folds");
    }
    assert_eq!(total.len(), 3);
    assert_eq!(total.rows(), 900);
    for (key, group) in whole.iter() {
        assert_eq!(total.get(key), Some(group), "{key}");
    }
    // and each group's figures are its rows'
    let a = total.get(&GroupKey::Text("a".to_owned())).expect("a group of a");
    assert_eq!(a.rows, 300);
    assert_eq!(a.columns[0].count(), 200);
    assert_eq!(a.columns[1].count(), 150);
    assert!(total.get(&GroupKey::Null).is_some(), "rows with no name are a group");
}

/// The largest groups come first, those of one size by key, and the first few are the whole order's first
#[test]
fn the_largest_groups_come_first() {
    let mut all = rows(0, 9);
    all.push(Row { name: Some("b"), units: None, value: String::new() });
    let groups = folded(&all);
    let names: Vec<String> = groups.largest(None).iter().map(|(key, _)| key.to_string()).collect();
    assert_eq!(names, ["b", "NULL", "a"]);
    let first: Vec<String> = groups.largest(Some(2)).iter().map(|(key, _)| key.to_string()).collect();
    assert_eq!(first, names[..2]);
    assert!(groups.largest(Some(0)).is_empty());
}

/// A page's groups cross as entries and come back the same, and any that could not be the page's are refused
#[test]
fn a_page_that_could_not_be_is_refused() {
    let (ask, terms) = ask();
    let groups = folded(&rows(0, 30));
    let entries = || -> Vec<GroupEntry> { groups.clone().into_entries().collect() };
    let read = |rows: u32, entries: Vec<GroupEntry>| Groups::from_answer(rows, &ask, &terms, entries, &FIELDS, kind_of);
    let back = read(30, entries()).expect("the page's own groups");
    assert!(groups.iter().all(|(key, group)| back.get(key) == Some(group)));
    // rows that are not the answer's
    assert!(read(29, entries()).is_err());
    // each way an entry can be wrong
    let wrong: [fn(&mut GroupEntry); 9] = [
        |entry| entry.rows = 0,
        |entry| entry.key = GroupKey::Int(1),
        |entry| entry.values.clear(),
        |entry| entry.columns.truncate(1),
        |entry| entry.columns[0] = ColumnEntry::Counted(1000),
        |entry| entry.columns[1] = ColumnEntry::Distinct(vec![GroupKey::Null]),
        |entry| entry.columns[1] = ColumnEntry::Distinct(vec![GroupKey::Text("x".into()), GroupKey::Text("x".into())]),
        |entry| entry.columns[2] = ColumnEntry::Approx(Sketch::Dense(vec![0; 3])),
        |entry| entry.columns.swap(0, 1),
    ];
    for (at, change) in wrong.iter().enumerate() {
        let mut entries = entries();
        change(&mut entries[0]);
        assert!(read(30, entries).is_err(), "change {at} was taken");
    }
    // one group twice
    let mut twice = entries();
    let again = twice[0].clone();
    twice.push(again);
    assert!(read(40, twice).is_err());
}

/// A float's zeros are one key and so is every NaN, and an answer may carry no other
#[test]
fn a_floats_zeros_and_nans_are_one_key_each() {
    assert_eq!(GroupKeyRef::float(0.0), GroupKeyRef::float(-0.0));
    assert_eq!(GroupKeyRef::float(f64::NAN), GroupKeyRef::float(-f64::NAN));
    assert!(GroupKeyRef::float(1.5).to_key().is_of(GroupKind::Float));
    assert!(!GroupKey::Float((-0.0f64).to_bits()).is_of(GroupKind::Float));
    assert!(GroupKeyRef::float(-3.0) < GroupKeyRef::float(2.0));
    assert!(GroupKeyRef::Null < GroupKeyRef::float(f64::NEG_INFINITY));
}

/// An ask reads back as it was written, its bytes pinned, and one that cannot be right is refused
#[test]
fn an_ask_is_pinned_by_its_bytes() {
    let (ask, _) = ask();
    let raw = ask.encode();
    assert_eq!(raw.len() % 16, 0);
    assert_eq!(&raw[..28], &[1, 1, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 0, 2, 0, 2, 0, 3, 0, 2, 0]);
    assert_eq!(GroupAsk::read(&raw), Ok(ask.clone()));
    let ungrouped = GroupAsk { by: None, columns: Vec::new() };
    assert_eq!(GroupAsk::read(&ungrouped.encode()), Ok(ungrouped));
    // cut short, and every byte that could name something this build does not read
    assert!(GroupAsk::read(&raw[..GROUP_ASK_BYTES - 1]).is_err());
    for (at, value) in [(0, 2), (1, 2), (1, 0x81), (2, 17), (3, 1), (6, 1), (16, 9), (17, 1), (20, 1), (22, 1), (79, 1)] {
        let mut bad = raw;
        bad[at] = value;
        if at == 20 {
            // the second column made the first again
            bad[22] = 1;
        }
        let read = GroupAsk::read(&bad);
        if at == 22 {
            assert!(read.is_ok(), "another field is another column");
        } else {
            assert!(read.is_err(), "byte {at} as {value} was taken");
        }
    }
}

/// An ask a table cannot answer is refused by the name of what it cannot
#[test]
fn an_ask_of_a_field_that_is_no_key_is_refused_by_name() {
    let mut fields = FIELDS;
    fields[2].kind = None;
    let (mut ask, _) = ask();
    assert!(ask.refusal(&FIELDS).is_none());
    assert!(ask.refusal(&fields).is_some_and(|why| why.contains("'value'")));
    // a field that is no key can still be counted
    ask.columns = vec![GroupColumn { op: GroupOp::Counted, field: 2 }];
    assert!(ask.refusal(&fields).is_none());
    ask.by = Some(9);
    assert!(ask.refusal(&fields).is_some_and(|why| why.contains("position 9")));
}

/// What a page counts its groups as holding is never past what its rows can add, which its walks are sized by
#[test]
fn a_row_adds_no_more_than_it_is_allowed() {
    let (ask, terms) = ask();
    let mut groups = Groups::empty(&ask, &terms);
    for n in 0..20_000u32 {
        let row = Row { name: Some("a"), units: Some(n), value: format!("{n}") };
        let before = groups.bytes();
        groups.add_row(&row).expect("the row folds");
        let grew = groups.bytes() - before;
        // its strings at most twice: once as a key and once as a distinct value
        let strings = 2 * (1 + row.value.len() as u64);
        assert!(grew <= ask.most_a_row(terms.len()) + strings, "row {n} added {grew}");
    }
}

/// A sketch's estimate is within four of its standard errors at sizes kept by name, near the change, and dense,
/// whichever way its values were folded
#[test]
fn a_sketch_estimates_within_its_error() {
    for many in [0u64, 1, 10, 1_000, 5_000, 40_000, 200_000] {
        let mut whole = Sketch::default();
        let mut parts = vec![Sketch::default(); 7];
        for value in 0..many {
            let hash = GroupKeyRef::Int(value.into()).sketch_hash();
            whole.add(hash);
            // a value met twice, on two pages, is one
            whole.add(hash);
            parts[value as usize % 7].add(hash);
            parts[value as usize % 5].add(hash);
        }
        let mut total = Sketch::default();
        parts.into_iter().for_each(|part| total.fold(part));
        assert_eq!(total, whole, "{many} values folded another way");
        assert!(whole.judge().is_ok());
        let estimate = whole.estimate() as f64;
        let most = (many as f64 * SKETCH_ERROR * 4.0).max(0.5);
        assert!((estimate - many as f64).abs() <= most, "{many} values estimated as {estimate}");
    }
}

/// The hash a sketch's registers are named by is the wire's: every build folds another's sketches
#[test]
fn a_sketchs_hash_is_pinned() {
    let hashes = [
        GroupKeyRef::Int(7).sketch_hash(),
        GroupKeyRef::Text("shoal").sketch_hash(),
        GroupKeyRef::Bool(true).sketch_hash(),
    ];
    assert_eq!(
        hashes,
        [9_070_924_915_188_346_511, 8_522_276_177_258_611_623, 1_001_972_841_984_295_758]
    );
}
