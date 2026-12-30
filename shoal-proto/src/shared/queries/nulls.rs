//! Whether a scan's rows have a value for a field: what `WHERE f IS NULL` and `WHERE f IS NOT NULL` ask
//! ([F196](../../../../docs/src/features/null-tests.md))
//!
//! A table's filter matches values, and only of its filter fields. A null test is of any optional field, so it is
//! carried beside the filter rather than in it, named by the field's position as a group's fields are.
//!
//! # On the wire
//!
//! A page's spec is its table's [`ScanSpec`](super::ScanSpec), archived. One with null tests is that archive and then
//! a trailer: a `u16` a test, its field's position under a top bit that says null; how many there are, a `u16`; the
//! trailer's version, a byte; five zero bytes; and sixteen bytes of `0xFF`, the last of the spec. Integers are
//! little-endian.
//!
//! # Invariants
//!
//! **A build that knows no trailer refuses the page by name, and never answers it as if it had no tests.** An
//! archive is read from its end, where a spec's last field is its projection, a unit enum's tag. No projection's tag
//! is `0xFF`, so that build's own check of the spec fails. So the trailer is the spec's tail and never its head,
//! which that build would read past, and it ends in more `0xFF` than the padding after the tag could be.
//!
//! **No spec without tests ends as a trailer does**, for the same reason, so [`NullTests::split`] tells them apart by
//! the last sixteen bytes alone.
//!
//! **A scan with no tests is archived as it always was**, so no older build's scan moved.

use crate::client::ShqlParseError;
use crate::shared::groups::GroupFieldInfo;
use crate::shared::queries::parser::{rename_column, WhereClause, WhereConstraint};
use crate::shared::traits::{ShoalTableSupport, TableSchemaSupport};

/// The most null tests one scan carries
pub const MAX_NULL_TESTS: usize = 64;

/// The bit of a test's two bytes that says its field is to have no value
const NULL_BIT: u16 = 1 << 15;

/// The version of the trailer this build writes and reads
const TRAILER_VERSION: u8 = 1;

/// The bytes a trailer ends in, which end no spec without one
const TRAILER_END: [u8; 16] = [0xff; 16];

/// The bytes of a trailer after its tests: their count, its version, five zero bytes and its end
const TRAILER_FIXED: usize = 24;

/// Whether a row's field is to have a value or to have none
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NullTest {
    /// The field's position among its row's fields
    pub field: u16,
    /// Whether the field is to have no value, rather than one
    pub null: bool,
}

/// The null tests of a scan, every one of which a row it keeps passes, each field tested at most once
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NullTests(Vec<NullTest>);

impl NullTests {
    /// Add a test of a field
    ///
    /// # Arguments
    ///
    /// * `field` - The field's position among its row's fields
    /// * `null` - Whether it is to have no value, rather than one
    pub fn add(&mut self, field: u16, null: bool) {
        self.0.push(NullTest { field, null });
    }

    /// Whether there is no test, so every row passes
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The tests, in the order they were asked
    #[must_use]
    pub fn tests(&self) -> &[NullTest] {
        &self.0
    }

    /// Whether a row passes every test
    ///
    /// # Arguments
    ///
    /// * `has_value` - Whether the row has a value for the field at a position, none for a position of no field,
    ///   which passes no test
    #[inline]
    pub fn keep(&self, has_value: impl Fn(u16) -> Option<bool>) -> bool {
        self.0.iter().all(|test| has_value(test.field) == Some(!test.null))
    }

    /// Why a table's scan may not ask these tests, if it may not
    ///
    /// # Arguments
    ///
    /// * `fields` - The table's fields, by position
    #[must_use]
    pub fn refusal(&self, fields: &[GroupFieldInfo]) -> Option<String> {
        if self.0.len() > MAX_NULL_TESTS {
            return Some(format!("a scan tests at most {MAX_NULL_TESTS} fields for a value, and this one tests {}", self.0.len()));
        }
        self.0.iter().enumerate().find_map(|(index, test)| {
            let Some(field) = fields.get(usize::from(test.field)) else {
                return Some(format!("the scan tests the field at position {}, which this table does not have", test.field));
            };
            // every row has one, so the test keeps all of them or none
            if !field.optional {
                return Some(always_filled(field.name));
            }
            // two tests of one field are one twice, or keep nothing
            let twice = self.0[..index].iter().any(|before| before.field == test.field);
            twice.then(|| format!("the scan tests '{}' for a value twice", field.name))
        })
    }

    /// Write a scan's spec: its archive, then these tests if there are any
    ///
    /// # Arguments
    ///
    /// * `archive` - The table's archived `ScanSpec`
    #[must_use]
    pub fn follow(&self, archive: &[u8]) -> Vec<u8> {
        // a scan with none is its archive alone, as it was before there were tests
        if self.0.is_empty() {
            return archive.to_vec();
        }
        let mut spec = Vec::with_capacity(archive.len() + self.0.len() * 2 + TRAILER_FIXED);
        spec.extend_from_slice(archive);
        for test in &self.0 {
            let bits = if test.null { test.field | NULL_BIT } else { test.field };
            spec.extend_from_slice(&bits.to_le_bytes());
        }
        // more than a scan carries is refused before it is written, and a count past sixteen bits by its reader
        spec.extend_from_slice(&u16::try_from(self.0.len()).unwrap_or(u16::MAX).to_le_bytes());
        spec.push(TRAILER_VERSION);
        spec.extend_from_slice(&[0; 5]);
        spec.extend_from_slice(&TRAILER_END);
        spec
    }

    /// Whether a scan's spec carries tests, by how it ends, whatever is before its archive
    ///
    /// # Arguments
    ///
    /// * `spec` - The spec's bytes, as a page carried them
    #[must_use]
    pub fn carried(spec: &[u8]) -> bool {
        spec.ends_with(&TRAILER_END)
    }

    /// Split a scan's spec into its archive and its tests
    ///
    /// # Arguments
    ///
    /// * `spec` - The spec's bytes, as a page carried them
    ///
    /// # Errors
    ///
    /// A trailer that this build does not write, by name.
    pub fn split(spec: &[u8]) -> Result<(&[u8], Self), &'static str> {
        // a spec that ends as no trailer does has none
        let Some(rest) = spec.strip_suffix(&TRAILER_END) else {
            return Ok((spec, NullTests::default()));
        };
        let Some((rest, fixed)) = rest.split_last_chunk::<8>() else {
            return Err("a scan's null tests are cut short");
        };
        if fixed[2] != TRAILER_VERSION || fixed[3..] != [0; 5] {
            return Err("a scan's null tests are of a version this node does not read");
        }
        // how many there are is judged before anything is sized by it
        let count = usize::from(u16::from_le_bytes([fixed[0], fixed[1]]));
        if count == 0 || count > MAX_NULL_TESTS {
            return Err("a scan names no null test, or more than a page carries");
        }
        let Some(at) = rest.len().checked_sub(count * 2) else {
            return Err("a scan's null tests are cut short");
        };
        let (archive, raw) = rest.split_at(at);
        let tests = raw
            .chunks_exact(2)
            .map(|raw| {
                let bits = u16::from_le_bytes([raw[0], raw[1]]);
                NullTest { field: bits & !NULL_BIT, null: bits & NULL_BIT != 0 }
            })
            .collect();
        Ok((archive, NullTests(tests)))
    }

    /// Take the null tests out of a `SCAN`'s conditions, bound to its table's fields, and leave the others
    ///
    /// # Arguments
    ///
    /// * `table` - The table, as the statement spells it
    /// * `conditions` - The statement's conditions
    /// * `query` - The statement's text, for pointing at what cannot be bound
    ///
    /// # Errors
    ///
    /// A test of a field the table does not have, or of one that every row has a value for, and more tests than a scan
    /// carries, each pointing at the field.
    pub fn bind<R: ShoalTableSupport + TableSchemaSupport>(
        table: &str,
        conditions: &[WhereClause],
        query: &str,
    ) -> Result<(Self, Vec<WhereClause>), ShqlParseError> {
        let fields = R::group_fields();
        let mut tests = NullTests::default();
        let mut valued = Vec::with_capacity(conditions.len());
        for condition in conditions {
            let WhereConstraint::Null { negated } = condition.constraint else {
                valued.push(condition.clone());
                continue;
            };
            let span = (condition.field_start, condition.field_end);
            let refused = |message: String| ShqlParseError::new(message, span.0, span.1, query);
            let optional: Vec<&str> = fields.iter().filter(|field| field.optional).map(|field| field.name).collect();
            let Some(at) = fields.iter().position(|field| field.name == condition.field) else {
                let message = format!("{table} has no field '{}'. Its fields that may have no value are: {optional:?}", condition.field);
                return Err(refused(message).with_fix(rename_column::<R>(&condition.field, span, |column| column.optional)));
            };
            if !fields[at].optional {
                return Err(refused(format!(
                    "{}. The fields of {table} that may have none are: {optional:?}",
                    always_filled(&condition.field)
                )));
            }
            // a field is named by one condition alone, so only their number is left to judge
            if tests.0.len() == MAX_NULL_TESTS {
                return Err(refused(format!("a scan tests at most {MAX_NULL_TESTS} fields for a value")));
            }
            // truncation cannot happen: a table's fields are far fewer than fifteen bits count
            #[allow(clippy::cast_possible_truncation)]
            tests.add(at as u16, !negated);
        }
        Ok((tests, valued))
    }

    /// Refuse a statement that is no `SCAN` for a null test it names, if it names one
    ///
    /// # Arguments
    ///
    /// * `conditions` - The statement's conditions
    /// * `query` - The statement's text, for pointing at the test
    ///
    /// # Errors
    ///
    /// The first null test there is, pointing at its field.
    pub fn refuse(conditions: &[WhereClause], query: &str) -> Result<(), ShqlParseError> {
        match conditions.iter().find(|condition| condition.is_null_test()) {
            None => Ok(()),
            Some(condition) => Err(ShqlParseError::new(
                format!("'{}' is tested for a value, which only a SCAN's WHERE does", condition.field),
                condition.field_start,
                condition.field_end,
                query,
            )),
        }
    }
}

/// Say that a field is never without a value, as a refusal of a test of it does
///
/// # Arguments
///
/// * `field` - The field's name
fn always_filled(field: &str) -> String {
    format!("'{field}' always has a value, so IS NULL and IS NOT NULL say nothing of it")
}

#[cfg(test)]
mod tests {
    //! The trailer's own bytes. What a table's older build makes of one is held where a table is, in
    //! `shoal-client-check`
    use super::*;

    /// Two tests of two fields
    fn two() -> NullTests {
        let mut tests = NullTests::default();
        tests.add(3, true);
        tests.add(700, false);
        tests
    }

    /// Three fields, the last always filled
    fn fields() -> [GroupFieldInfo; 3] {
        let field = |name, optional| GroupFieldInfo { name, kind: None, optional };
        [field("a", true), field("b", true), field("c", false)]
    }

    /// Tests come back as they were written, whatever the length of the archive before them, and an archive with none is
    /// left as it was
    #[test]
    fn tests_come_back_after_any_archive() {
        for len in [0usize, 1, 2, 23, 24, 25, 4096] {
            let archive = vec![7u8; len];
            assert_eq!(NullTests::default().follow(&archive), archive);
            assert_eq!(NullTests::split(&archive).unwrap(), (archive.as_slice(), NullTests::default()));
            let spec = two().follow(&archive);
            assert_eq!(NullTests::split(&spec).unwrap(), (archive.as_slice(), two()));
        }
    }

    /// A trailer cut short, of another version, or that counts none or too many is refused and never read as no tests
    #[test]
    fn a_malformed_trailer_is_refused() {
        let spec = two().follow(&[]);
        let end = spec.len();
        // cut inside its tests, and to its end alone
        assert!(NullTests::split(&spec[2..]).is_err());
        assert!(NullTests::split(&spec[end - 16..]).is_err());
        let with = |at: usize, byte: u8| {
            let mut spec = spec.clone();
            spec[at] = byte;
            NullTests::split(&spec).map(|_| ())
        };
        assert!(with(end - 22, TRAILER_VERSION).is_ok());
        assert!(with(end - 22, 2).is_err());
        // a reserved byte, no test, and more than one carries
        assert!(with(end - 17, 1).is_err());
        assert!(with(end - 24, 0).is_err());
        assert!(with(end - 24, 65).is_err());
        assert!(with(end - 23, 1).is_err());
    }

    /// A row passes when each field tested has a value or none as its test says, and never by a field there is none of
    #[test]
    fn a_row_passes_every_test_or_is_dropped() {
        let row = |filled: [bool; 2]| move |at: u16| filled.get(usize::from(at)).copied();
        let mut tests = NullTests::default();
        assert!(tests.keep(row([false, false])));
        tests.add(0, false);
        tests.add(1, true);
        assert!(tests.keep(row([true, false])));
        assert!(!tests.keep(row([true, true])));
        assert!(!tests.keep(row([false, false])));
        let mut none = NullTests::default();
        none.add(2, true);
        assert!(!none.keep(row([false, false])));
    }

    /// A field there is none of, one that always has a value and one tested twice are each refused by name
    #[test]
    fn what_no_table_answers_is_refused() {
        let of = |asked: &[(u16, bool)]| {
            let mut tests = NullTests::default();
            asked.iter().for_each(|(field, null)| tests.add(*field, *null));
            tests.refusal(&fields())
        };
        assert_eq!(of(&[(0, true), (1, false)]), None);
        assert!(of(&[(3, true)]).unwrap().contains("position 3"));
        assert!(of(&[(2, false)]).unwrap().contains("'c' always has a value"));
        assert!(of(&[(0, true), (0, false)]).unwrap().contains("'a' for a value twice"));
    }
}
