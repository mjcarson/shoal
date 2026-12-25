//! Aggregates pushed to the shards: a count, sums, leasts and greatests of a table's rows, each page of a scan
//! answering its part of them as a partial the client folds
//! ([F156](../../../docs/src/features/shard-aggregates.md))
//!
//! A page asked for an aggregate reads exactly what a page asked for rows reads, and keeps the same rows by the
//! same filter, but hands none of them out: it counts them, and folds each of up to [`MAX_AGGREGATE_TERMS`] terms,
//! a sum, a least or a greatest of one field, over them. Its answer carries the count as its `rows_out` and each
//! term's [`TermValue`]: what it came to and how many rows had a value for its field. A client folds the partials
//! of the pages it accepts, at the one place a rows scan hands a page out, so each page is folded once.
//!
//! A field is named by its position in its row, which the table's fingerprint already pins: a field opts in with
//! `#[shoal(aggregate)]`, and its type says what it is through [`AggregateField`], so a type alias of a number is
//! one, and nothing else compiles.
//!
//! # Invariants
//!
//! **An integer's sum is exact or an error, never wrapped**: every addition is checked, in 128 bits, which no
//! page's sum of 64 bit values can pass.
//!
//! **A float's sum is a float's**: its last bits depend on the order its pages are folded in, a least and a
//! greatest skip NaN as `f64::min` and `f64::max` do, and a NaN makes a sum NaN.
//!
//! **A term has a value exactly when it counted a row**, and counts no more rows than its page kept, which a
//! client holds a node's answer to before it folds it ([`Partial::from_answer`]).

use std::marker::PhantomData;

use rkyv::{Archive, Deserialize, Serialize};

use super::protocol::ProtocolError;

/// The most terms one page of an aggregate asks
pub const MAX_AGGREGATE_TERMS: usize = 16;

/// The bytes one term takes in a page: its op, a reserved byte and its field's position
pub const AGGREGATE_TERM_BYTES: usize = 4;

/// The bytes one term's value takes in an answer: the value, its count, its flags and seven reserved
pub const AGGREGATE_VALUE_BYTES: usize = 32;

/// A term's value flag: the term has a value
const VALUE_SET: u8 = 1 << 0;

/// A term's value flag: the value is a float's bits
const VALUE_FLOAT: u8 = 1 << 1;

/// What a term computes over the rows a page kept
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum AggregateOp {
    /// The sum of the field's values
    Sum = 1,
    /// The least of them
    Min = 2,
    /// The greatest of them
    Max = 3,
}

impl AggregateOp {
    /// Parse an op from the byte it was written as
    ///
    /// # Arguments
    ///
    /// * `raw` - The byte
    ///
    /// # Errors
    ///
    /// A byte naming no op this build reads.
    pub const fn from_byte(raw: u8) -> Result<Self, ProtocolError> {
        match raw {
            1 => Ok(AggregateOp::Sum),
            2 => Ok(AggregateOp::Min),
            3 => Ok(AggregateOp::Max),
            _ => Err(ProtocolError::MalformedScan(
                "an aggregate names an op this build does not read",
            )),
        }
    }

    /// The op's name, as SHQL spells it
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            AggregateOp::Sum => "SUM",
            AggregateOp::Min => "MIN",
            AggregateOp::Max => "MAX",
        }
    }
}

/// One term of an aggregate: an op over one field, named by its position in its row
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AggregateTerm {
    /// What the term computes
    pub op: AggregateOp,
    /// The field's position among its row's fields, in the order they were declared
    pub field: u16,
}

impl AggregateTerm {
    /// Write the term as a page carries it
    ///
    /// # Arguments
    ///
    /// * `bytes` - The frame's bytes so far
    pub fn write(&self, bytes: &mut Vec<u8>) {
        bytes.push(self.op as u8);
        // a reserved byte
        bytes.push(0);
        bytes.extend_from_slice(&self.field.to_le_bytes());
    }

    /// Read a term from the bytes a page carries it as
    ///
    /// # Arguments
    ///
    /// * `raw` - Exactly [`AGGREGATE_TERM_BYTES`] bytes
    ///
    /// # Errors
    ///
    /// An op this build does not read, or a reserved byte set.
    pub fn read(raw: &[u8]) -> Result<Self, ProtocolError> {
        let op = AggregateOp::from_byte(raw[0])?;
        if raw[1] != 0 {
            return Err(ProtocolError::MalformedScan(
                "an aggregate's term sets a reserved byte",
            ));
        }
        Ok(AggregateTerm {
            op,
            field: u16::from_le_bytes([raw[2], raw[3]]),
        })
    }
}

/// Write terms as the section a page carries them in, padded to sixteen bytes
///
/// # Arguments
///
/// * `bytes` - The frame's bytes so far
/// * `terms` - The terms
pub fn write_terms(bytes: &mut Vec<u8>, terms: &[AggregateTerm]) {
    for term in terms {
        term.write(bytes);
    }
    bytes.resize(bytes.len() + terms_pad(terms.len()), 0);
}

/// The bytes a section of terms takes, padding included
///
/// # Arguments
///
/// * `terms` - How many terms
#[must_use]
pub const fn terms_len(terms: usize) -> usize {
    terms * AGGREGATE_TERM_BYTES + terms_pad(terms)
}

/// The zero bytes that pad a section of terms to sixteen
///
/// # Arguments
///
/// * `terms` - How many terms
const fn terms_pad(terms: usize) -> usize {
    let len = terms * AGGREGATE_TERM_BYTES;
    (16 - len % 16) % 16
}

/// What kind of number a field is, which decides what a term over it can hold
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggregateKind {
    /// An unsigned integer of this many bits
    Unsigned(u8),
    /// A signed integer of this many bits
    Signed(u8),
    /// A float of this many bits
    Float(u8),
}

impl AggregateKind {
    /// Whether the kind is a float's
    #[must_use]
    pub const fn is_float(self) -> bool {
        matches!(self, AggregateKind::Float(_))
    }

    /// The least an integer of this kind holds, or none for a float
    #[must_use]
    pub const fn least(self) -> Option<i128> {
        match self {
            AggregateKind::Unsigned(_) => Some(0),
            AggregateKind::Signed(bits) => Some(-(1i128 << (bits - 1))),
            AggregateKind::Float(_) => None,
        }
    }

    /// The greatest an integer of this kind holds, or none for a float
    #[must_use]
    pub const fn greatest(self) -> Option<i128> {
        match self {
            AggregateKind::Unsigned(bits) => Some((1i128 << bits) - 1),
            AggregateKind::Signed(bits) => Some((1i128 << (bits - 1)) - 1),
            AggregateKind::Float(_) => None,
        }
    }
}

/// A value a term holds: an integer's, exactly, or a float's
///
/// Two values are equal when they are the same integer or the same float's bits, so a NaN equals itself and a
/// value read back from the wire equals the one written.
#[derive(Debug, Clone, Copy, Archive, Serialize, Deserialize)]
pub enum Number {
    /// An integer, or a sum of integers
    Int(i128),
    /// A float, or a sum of floats
    Float(f64),
}

impl PartialEq for Number {
    /// Whether two values are the same integer, or the same float's bits
    ///
    /// # Arguments
    ///
    /// * `other` - The other value
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Number::Int(left), Number::Int(right)) => left == right,
            (Number::Float(left), Number::Float(right)) => left.to_bits() == right.to_bits(),
            _ => false,
        }
    }
}

impl Eq for Number {}

impl Number {
    /// The value as a float, rounded for an integer past 2^53
    #[must_use]
    pub fn as_f64(self) -> f64 {
        match self {
            // a float is what is asked for, rounding and all
            #[allow(clippy::cast_precision_loss)]
            Number::Int(value) => value as f64,
            Number::Float(value) => value,
        }
    }

    /// The value as an integer, if it is one
    #[must_use]
    pub const fn as_i128(self) -> Option<i128> {
        match self {
            Number::Int(value) => Some(value),
            Number::Float(_) => None,
        }
    }

    /// Fold another value into this one by an op
    ///
    /// # Arguments
    ///
    /// * `op` - The op
    /// * `other` - The other value
    ///
    /// # Errors
    ///
    /// An integer sum past 128 bits, or an integer folded with a float.
    pub fn fold(self, op: AggregateOp, other: Number) -> Result<Number, AggregateError> {
        match (self, other) {
            (Number::Int(left), Number::Int(right)) => Ok(Number::Int(match op {
                AggregateOp::Sum => left.checked_add(right).ok_or(AggregateError::Overflow)?,
                AggregateOp::Min => left.min(right),
                AggregateOp::Max => left.max(right),
            })),
            (Number::Float(left), Number::Float(right)) => Ok(Number::Float(match op {
                AggregateOp::Sum => left + right,
                AggregateOp::Min => left.min(right),
                AggregateOp::Max => left.max(right),
            })),
            _ => Err(AggregateError::Mismatch(
                "an integer was folded with a float",
            )),
        }
    }
}

impl std::fmt::Display for Number {
    /// Write the value as a person reads it
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Number::Int(value) => write!(f, "{value}"),
            Number::Float(value) => write!(f, "{value}"),
        }
    }
}

/// Why two partials could not be folded together, or a row into one
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggregateError {
    /// An integer sum passed 128 bits
    Overflow,
    /// The two did not agree on what they hold
    Mismatch(&'static str),
}

impl std::fmt::Display for AggregateError {
    /// Write why the fold failed
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AggregateError::Overflow => write!(f, "an aggregate's integer sum passed 128 bits"),
            AggregateError::Mismatch(why) => write!(f, "an aggregate's partials disagree: {why}"),
        }
    }
}

impl std::error::Error for AggregateError {}

/// What one term came to over some rows: the value, and how many of the rows had a value for its field
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Archive, Serialize, Deserialize)]
pub struct TermValue {
    /// The rows that had a value for the term's field, which an optional field's empty rows do not
    pub counted: u64,
    /// What the term came to, once it counted a row
    pub value: Option<Number>,
}

impl TermValue {
    /// Fold one row's value into the term
    ///
    /// # Arguments
    ///
    /// * `op` - The term's op
    /// * `number` - The row's value for the term's field
    ///
    /// # Errors
    ///
    /// An integer sum past 128 bits, or a value of another kind than the term's so far.
    pub fn add(&mut self, op: AggregateOp, number: Number) -> Result<(), AggregateError> {
        self.value = Some(match self.value {
            Some(value) => value.fold(op, number)?,
            None => number,
        });
        self.counted = self.counted.checked_add(1).ok_or(AggregateError::Overflow)?;
        Ok(())
    }

    /// Fold another partial's value of the same term into this one
    ///
    /// # Arguments
    ///
    /// * `op` - The term's op
    /// * `other` - The other partial's value
    ///
    /// # Errors
    ///
    /// An integer sum past 128 bits, or values of two kinds.
    pub fn fold(&mut self, op: AggregateOp, other: &TermValue) -> Result<(), AggregateError> {
        self.value = match (self.value, other.value) {
            (Some(left), Some(right)) => Some(left.fold(op, right)?),
            (left, right) => left.or(right),
        };
        self.counted = self
            .counted
            .checked_add(other.counted)
            .ok_or(AggregateError::Overflow)?;
        Ok(())
    }

    /// Write the value as an answer carries it
    ///
    /// # Arguments
    ///
    /// * `bytes` - The frame's bytes so far
    pub fn write(&self, bytes: &mut Vec<u8>) {
        let (raw, flags) = match self.value {
            Some(Number::Int(value)) => (value.to_le_bytes(), VALUE_SET),
            Some(Number::Float(value)) => {
                // a float's bits in the low eight bytes, zero above
                let mut raw = [0u8; 16];
                raw[..8].copy_from_slice(&value.to_bits().to_le_bytes());
                (raw, VALUE_SET | VALUE_FLOAT)
            }
            None => ([0u8; 16], 0),
        };
        bytes.extend_from_slice(&raw);
        bytes.extend_from_slice(&self.counted.to_le_bytes());
        bytes.push(flags);
        // seven reserved bytes
        bytes.extend_from_slice(&[0u8; 7]);
    }

    /// Read a value from the bytes an answer carries it as
    ///
    /// # Arguments
    ///
    /// * `raw` - Exactly [`AGGREGATE_VALUE_BYTES`] bytes
    ///
    /// # Errors
    ///
    /// A value no node of this build writes: a flag it does not read, a reserved byte set, a float with no
    /// value or with bits above its eight, or bytes where no value is.
    pub fn read(raw: &[u8]) -> Result<Self, ProtocolError> {
        let flags = raw[24];
        if flags & !(VALUE_SET | VALUE_FLOAT) != 0 || raw[25..32].iter().any(|byte| *byte != 0) {
            return Err(ProtocolError::MalformedScan(
                "an aggregate's value sets a flag or a reserved byte",
            ));
        }
        let counted = u64::from_le_bytes(raw[16..24].try_into().expect("eight bytes"));
        let value = match (flags & VALUE_SET != 0, flags & VALUE_FLOAT != 0) {
            (true, false) => Some(Number::Int(i128::from_le_bytes(
                raw[..16].try_into().expect("sixteen bytes"),
            ))),
            (true, true) => {
                if raw[8..16].iter().any(|byte| *byte != 0) {
                    return Err(ProtocolError::MalformedScan(
                        "an aggregate's float sets bits above its eight bytes",
                    ));
                }
                Some(Number::Float(f64::from_bits(u64::from_le_bytes(
                    raw[..8].try_into().expect("eight bytes"),
                ))))
            }
            (false, true) => {
                return Err(ProtocolError::MalformedScan(
                    "an aggregate's value is a float with no value",
                ));
            }
            (false, false) => {
                if raw[..16].iter().any(|byte| *byte != 0) {
                    return Err(ProtocolError::MalformedScan(
                        "an aggregate's value holds bytes where no value is",
                    ));
                }
                None
            }
        };
        Ok(TermValue { counted, value })
    }

    /// Whether this value is one a node could have answered for a term over a page that kept so many rows
    ///
    /// # Arguments
    ///
    /// * `op` - The term's op
    /// * `kind` - The kind of number the term's field is
    /// * `rows` - The rows the page kept
    ///
    /// # Errors
    ///
    /// What about the value no page could have come to.
    pub fn judge(&self, op: AggregateOp, kind: AggregateKind, rows: u64) -> Result<(), &'static str> {
        if self.counted > rows {
            return Err("an aggregate's term counted more rows than its page kept");
        }
        // a value exactly once a row was counted
        let Some(value) = self.value else {
            return if self.counted == 0 {
                Ok(())
            } else {
                Err("an aggregate's term counted rows and holds no value")
            };
        };
        if self.counted == 0 {
            return Err("an aggregate's term holds a value and counted no row");
        }
        match (value, kind.least(), kind.greatest()) {
            (Number::Float(_), None, None) => Ok(()),
            (Number::Int(value), Some(least), Some(greatest)) => match op {
                // a least or a greatest is one of its field's values
                AggregateOp::Min | AggregateOp::Max => {
                    if value < least || value > greatest {
                        Err("an aggregate's least or greatest is no value of its field")
                    } else {
                        Ok(())
                    }
                }
                // a sum is no further from zero than its rows' largest each
                AggregateOp::Sum => {
                    let widest = greatest.max(-least);
                    // at most 2^64 rows of at most 2^64 each, inside 128 bits
                    let bound = widest.saturating_mul(i128::from(self.counted));
                    if value.unsigned_abs() > bound.unsigned_abs() {
                        Err("an aggregate's sum is past what its rows could add to")
                    } else {
                        Ok(())
                    }
                }
            },
            _ => Err("an aggregate's value is not of its field's kind"),
        }
    }
}

/// A field's type that a term may name: a number, or an option of one
///
/// Implemented for the integers of up to 64 bits and the floats, and for an `Option` of any of them, whose empty
/// rows a term does not count. A field marked `#[shoal(aggregate)]` is read through this, so a type alias of a
/// number is one, and a field of any other type does not compile.
pub trait AggregateField: Archive {
    /// What kind of number the field is
    const KIND: AggregateKind;

    /// The value of the field where it lies archived, or none for an option's empty row
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived field
    fn number(archived: &Self::Archived) -> Option<Number>;

    /// The value of the field of a resident row, the same one [`number`](Self::number) reads of its archive
    /// ([F179](../../../docs/src/features/partition-totals.md))
    fn native(&self) -> Option<Number>;
}

/// Implement [`AggregateField`] for integers whose archived form converts to the native one
macro_rules! aggregate_integers {
    ($($ty:ty => $kind:expr),* $(,)?) => {
        $(
            impl AggregateField for $ty {
                const KIND: AggregateKind = $kind;

                /// The integer, widened to 128 bits
                ///
                /// # Arguments
                ///
                /// * `archived` - The archived integer
                fn number(archived: &Self::Archived) -> Option<Number> {
                    Some(Number::Int(i128::from(<$ty>::from(*archived))))
                }

                /// The integer, widened to 128 bits
                fn native(&self) -> Option<Number> {
                    Some(Number::Int(i128::from(*self)))
                }
            }
        )*
    };
}

aggregate_integers!(
    u8 => AggregateKind::Unsigned(8),
    u16 => AggregateKind::Unsigned(16),
    u32 => AggregateKind::Unsigned(32),
    u64 => AggregateKind::Unsigned(64),
    i8 => AggregateKind::Signed(8),
    i16 => AggregateKind::Signed(16),
    i32 => AggregateKind::Signed(32),
    i64 => AggregateKind::Signed(64),
);

impl AggregateField for f32 {
    const KIND: AggregateKind = AggregateKind::Float(32);

    /// The float, widened to 64 bits
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived float
    fn number(archived: &Self::Archived) -> Option<Number> {
        Some(Number::Float(f64::from(f32::from(*archived))))
    }

    /// The float, widened to 64 bits
    fn native(&self) -> Option<Number> {
        Some(Number::Float(f64::from(*self)))
    }
}

impl AggregateField for f64 {
    const KIND: AggregateKind = AggregateKind::Float(64);

    /// The float
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived float
    fn number(archived: &Self::Archived) -> Option<Number> {
        Some(Number::Float(f64::from(*archived)))
    }

    /// The float
    fn native(&self) -> Option<Number> {
        Some(Number::Float(*self))
    }
}

impl<T: AggregateField> AggregateField for Option<T> {
    const KIND: AggregateKind = T::KIND;

    /// The value of a row that has one, and none for an empty row
    ///
    /// # Arguments
    ///
    /// * `archived` - The archived option
    fn number(archived: &Self::Archived) -> Option<Number> {
        archived.as_ref().and_then(T::number)
    }

    /// The value of a row that has one, and none for an empty row
    fn native(&self) -> Option<Number> {
        self.as_ref().and_then(T::native)
    }
}

/// The fields of a table a term may name, which the derive generates for a table with a field marked
/// `#[shoal(aggregate)]` as `{Row}Aggregate`
pub trait AggregateFields: Copy + std::fmt::Debug + PartialEq + Send + Sync + 'static {
    /// The field's position among its row's fields, in the order they were declared
    fn position(self) -> u16;

    /// What kind of number the field is
    fn kind(self) -> AggregateKind;

    /// The field's name
    fn name(self) -> &'static str;

    /// The field at a position, if it is one that aggregates
    ///
    /// # Arguments
    ///
    /// * `position` - The position
    fn from_position(position: u16) -> Option<Self>;

    /// The field of a name, if it is one that aggregates
    ///
    /// # Arguments
    ///
    /// * `name` - The name
    fn from_name(name: &str) -> Option<Self>;
}

/// The fields of a table with none marked to aggregate: no term may name one, and a count is all it answers
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoAggregates {}

impl AggregateFields for NoAggregates {
    /// No field has a position
    fn position(self) -> u16 {
        match self {}
    }

    /// No field has a kind
    fn kind(self) -> AggregateKind {
        match self {}
    }

    /// No field has a name
    fn name(self) -> &'static str {
        match self {}
    }

    /// No position is one
    ///
    /// # Arguments
    ///
    /// * `_position` - The position
    fn from_position(_position: u16) -> Option<Self> {
        None
    }

    /// No name is one
    ///
    /// # Arguments
    ///
    /// * `_name` - The name
    fn from_name(_name: &str) -> Option<Self> {
        None
    }
}

/// What an aggregate asks of each page: a count of the rows it keeps, and its terms
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Aggregates<F> {
    /// The terms, each once, in the order asked
    terms: Vec<AggregateTerm>,
    /// Whether more terms were asked than a page carries
    overfull: bool,
    /// The table's fields the terms name
    fields: PhantomData<F>,
}

impl<F: AggregateFields> Aggregates<F> {
    /// A count of the rows a scan keeps, and nothing else yet
    #[must_use]
    pub fn new() -> Self {
        Aggregates {
            terms: Vec::new(),
            overfull: false,
            fields: PhantomData,
        }
    }

    /// Ask a term, once however often it is asked
    ///
    /// # Arguments
    ///
    /// * `op` - The term's op
    /// * `field` - The field it is over
    fn with(mut self, op: AggregateOp, field: F) -> Self {
        let term = AggregateTerm {
            op,
            field: field.position(),
        };
        if !self.terms.contains(&term) {
            if self.terms.len() < MAX_AGGREGATE_TERMS {
                self.terms.push(term);
            } else {
                self.overfull = true;
            }
        }
        self
    }

    /// Ask the sum of a field's values
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn sum(self, field: F) -> Self {
        self.with(AggregateOp::Sum, field)
    }

    /// Ask the least of a field's values
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn min(self, field: F) -> Self {
        self.with(AggregateOp::Min, field)
    }

    /// Ask the greatest of a field's values
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn max(self, field: F) -> Self {
        self.with(AggregateOp::Max, field)
    }

    /// Ask the average of a field's values, which is its sum over the rows that had one: a sum's term, read
    /// with [`Partial::average`]
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn avg(self, field: F) -> Self {
        self.with(AggregateOp::Sum, field)
    }

    /// The terms asked, each once, in the order asked
    #[must_use]
    pub fn terms(&self) -> &[AggregateTerm] {
        &self.terms
    }

    /// Whether a page can carry what was asked
    ///
    /// # Errors
    ///
    /// More terms than [`MAX_AGGREGATE_TERMS`].
    pub fn check(&self) -> Result<(), &'static str> {
        if self.overfull {
            return Err("an aggregate asks more terms than a page carries");
        }
        Ok(())
    }
}

impl<F: AggregateFields> Default for Aggregates<F> {
    /// A count of the rows a scan keeps
    fn default() -> Self {
        Aggregates::new()
    }
}

/// A partial of an aggregate: the rows some pages kept and what each term came to over them
///
/// A node answers one a page, and a client folds the ones it accepts into its total, which is a partial too.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Partial {
    /// The rows kept
    pub rows: u64,
    /// The terms, in the order asked
    pub terms: Vec<AggregateTerm>,
    /// Each term's value, beside it
    pub values: Vec<TermValue>,
}

impl Partial {
    /// A partial of no rows over some terms
    ///
    /// # Arguments
    ///
    /// * `terms` - The terms
    #[must_use]
    pub fn empty(terms: &[AggregateTerm]) -> Self {
        Partial {
            rows: 0,
            terms: terms.to_vec(),
            values: vec![TermValue::default(); terms.len()],
        }
    }

    /// The partial a node answered a page with, once it is judged to be one the page could have come to
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows the page kept, its answer's `rows_out`
    /// * `terms` - The terms the page asked
    /// * `values` - The values its answer carried, one a term
    /// * `kind_of` - The kind of number the field at a position is, if it aggregates
    ///
    /// # Errors
    ///
    /// What about the answer no page could have come to.
    pub fn from_answer(
        rows: u32,
        terms: &[AggregateTerm],
        values: Vec<TermValue>,
        kind_of: impl Fn(u16) -> Option<AggregateKind>,
    ) -> Result<Self, &'static str> {
        Self::judged(u64::from(rows), terms, values, kind_of)
    }

    /// A partial a node answered over so many rows, once it is judged to be one they could have come to
    ///
    /// What [`from_answer`](Self::from_answer) holds a page's to, and a partition's total is held to
    /// ([F179](../../../docs/src/features/partition-totals.md)).
    ///
    /// # Arguments
    ///
    /// * `rows` - The rows it is of
    /// * `terms` - The terms asked
    /// * `values` - The values answered, one a term
    /// * `kind_of` - The kind of number the field at a position is, if it aggregates
    ///
    /// # Errors
    ///
    /// What about the answer no rows could have come to.
    pub fn judged(
        rows: u64,
        terms: &[AggregateTerm],
        values: Vec<TermValue>,
        kind_of: impl Fn(u16) -> Option<AggregateKind>,
    ) -> Result<Self, &'static str> {
        if values.len() != terms.len() {
            return Err("an aggregate's answer holds another number of terms than its page asked");
        }
        for (term, value) in terms.iter().zip(&values) {
            let kind = kind_of(term.field).ok_or("an aggregate's page named a field that does not aggregate")?;
            value.judge(term.op, kind, rows)?;
        }
        Ok(Partial {
            rows,
            terms: terms.to_vec(),
            values,
        })
    }

    /// Fold one kept row into the partial
    ///
    /// # Arguments
    ///
    /// * `value_of` - The row's value for the field at a position: none for an option's empty row, and an error
    ///   for a position that does not aggregate
    ///
    /// # Errors
    ///
    /// An integer sum past 128 bits, a field that does not aggregate, or a value of another kind.
    pub fn add_row(
        &mut self,
        value_of: impl Fn(u16) -> Result<Option<Number>, AggregateError>,
    ) -> Result<(), AggregateError> {
        self.rows = self.rows.checked_add(1).ok_or(AggregateError::Overflow)?;
        for (term, value) in self.terms.iter().zip(self.values.iter_mut()) {
            if let Some(number) = value_of(term.field)? {
                value.add(term.op, number)?;
            }
        }
        Ok(())
    }

    /// Fold another partial of the same terms into this one
    ///
    /// # Arguments
    ///
    /// * `other` - The other partial
    ///
    /// # Errors
    ///
    /// Partials of other terms, an integer sum past 128 bits, or values of two kinds.
    pub fn fold(&mut self, other: &Partial) -> Result<(), AggregateError> {
        if self.terms != other.terms || self.values.len() != other.values.len() {
            return Err(AggregateError::Mismatch("the partials are of other terms"));
        }
        self.rows = self
            .rows
            .checked_add(other.rows)
            .ok_or(AggregateError::Overflow)?;
        for ((term, value), theirs) in self.terms.iter().zip(self.values.iter_mut()).zip(&other.values) {
            value.fold(term.op, theirs)?;
        }
        Ok(())
    }

    /// The value of a term, by its op and its field's position
    ///
    /// # Arguments
    ///
    /// * `op` - The term's op
    /// * `field` - Its field's position
    #[must_use]
    pub fn term(&self, op: AggregateOp, field: u16) -> Option<&TermValue> {
        self.terms
            .iter()
            .position(|term| term.op == op && term.field == field)
            .map(|index| &self.values[index])
    }

    /// The sum of a field's values, if it was asked and counted a row
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn sum<F: AggregateFields>(&self, field: F) -> Option<Number> {
        self.term(AggregateOp::Sum, field.position())?.value
    }

    /// The least of a field's values, if it was asked and counted a row
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn min<F: AggregateFields>(&self, field: F) -> Option<Number> {
        self.term(AggregateOp::Min, field.position())?.value
    }

    /// The greatest of a field's values, if it was asked and counted a row
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn max<F: AggregateFields>(&self, field: F) -> Option<Number> {
        self.term(AggregateOp::Max, field.position())?.value
    }

    /// The average of a field's values over the rows that had one, if its sum was asked and counted a row
    ///
    /// # Arguments
    ///
    /// * `field` - The field
    #[must_use]
    pub fn average<F: AggregateFields>(&self, field: F) -> Option<f64> {
        let term = self.term(AggregateOp::Sum, field.position())?;
        // the count is a float's to divide by, rounding and all
        #[allow(clippy::cast_precision_loss)]
        term.value.map(|sum| sum.as_f64() / term.counted as f64)
    }
}

#[cfg(test)]
mod tests;
