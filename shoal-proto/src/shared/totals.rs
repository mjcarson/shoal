//! A partition's totals, folded on the shard that holds it and answered without its rows
//! ([F195](../../../docs/src/features/partition-totals.md))
//!
//! A total is asked as a query of its own beside a get, which names the same partitions, sort keys and filters, and
//! the terms a scan's aggregate asks ([F156](../../../docs/src/features/shard-aggregates.md)). Each shard that holds
//! some of the partitions folds their rows into a [`Partial`], and the shard that split the query folds the shares.
//!
//! # Invariants
//!
//! **Terms and values are carried as the bytes a scan's page carries them as**, so nothing here archives a 128 bit
//! integer, whose alignment is the target's, and what is malformed is refused by name rather than ending its
//! connection.
//!
//! **An answer holds as many values as it names terms**, which [`TotalAnswer::partial`] holds it to before any of
//! them is folded.

use rkyv::{Archive, Deserialize, Serialize};

use super::aggregates::{
    AggregateError, AggregateTerm, Partial, TermValue, AGGREGATE_TERM_BYTES, AGGREGATE_VALUE_BYTES,
    MAX_AGGREGATE_TERMS,
};
use super::protocol::ProtocolError;

/// Write the terms a total asks, as its query and its answer both carry them
///
/// # Arguments
///
/// * `terms` - The terms
#[must_use]
pub fn terms_as_bytes(terms: &[AggregateTerm]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(terms.len() * AGGREGATE_TERM_BYTES);
    // each term as a page carries it, with nothing between them
    for term in terms {
        term.write(&mut bytes);
    }
    bytes
}

/// Read the terms a total asks
///
/// # Arguments
///
/// * `bytes` - The terms, as [`terms_as_bytes`] writes them
///
/// # Errors
///
/// Bytes that are no whole terms, more of them than a page carries, one this build does not read, or one asked twice.
pub fn terms_from_bytes(bytes: &[u8]) -> Result<Vec<AggregateTerm>, ProtocolError> {
    // how many there are is judged before anything is sized by it
    if bytes.len() % AGGREGATE_TERM_BYTES != 0 {
        return Err(ProtocolError::MalformedScan("a total's terms are cut short"));
    }
    if bytes.len() / AGGREGATE_TERM_BYTES > MAX_AGGREGATE_TERMS {
        return Err(ProtocolError::MalformedScan("a total asks more terms than one carries"));
    }
    let mut terms = Vec::with_capacity(bytes.len() / AGGREGATE_TERM_BYTES);
    for raw in bytes.chunks_exact(AGGREGATE_TERM_BYTES) {
        let term = AggregateTerm::read(raw)?;
        // each is asked once, as a page's are
        if terms.contains(&term) {
            return Err(ProtocolError::MalformedScan("a total asks a term twice"));
        }
        terms.push(term);
    }
    Ok(terms)
}

/// What a total's query is answered with: the rows it kept, and what each of its terms came to over them
#[derive(Debug, Clone, PartialEq, Eq, Archive, Serialize, Deserialize)]
pub struct TotalAnswer {
    /// The rows kept
    pub rows: u64,
    /// The terms asked, as [`terms_as_bytes`] writes them
    pub terms: Vec<u8>,
    /// Each term's value, as [`TermValue::write`] writes it, in the terms' order
    pub values: Vec<u8>,
}

impl TotalAnswer {
    /// The answer that carries a partial
    ///
    /// # Arguments
    ///
    /// * `partial` - The partial
    #[must_use]
    pub fn of(partial: &Partial) -> Self {
        let mut values = Vec::with_capacity(partial.values.len() * AGGREGATE_VALUE_BYTES);
        // each value as a page's answer carries it
        for value in &partial.values {
            value.write(&mut values);
        }
        TotalAnswer {
            rows: partial.rows,
            terms: terms_as_bytes(&partial.terms),
            values,
        }
    }

    /// The partial this answer carries
    ///
    /// # Errors
    ///
    /// Terms or values no node of this build writes, or another number of one than of the other.
    pub fn partial(&self) -> Result<Partial, ProtocolError> {
        read_partial(self.rows, &self.terms, &self.values)
    }

    /// Fold another shard's share of the same total into this one
    ///
    /// # Arguments
    ///
    /// * `other` - The other share
    ///
    /// # Errors
    ///
    /// Why the two cannot be one: a share that is malformed or of other terms, or a sum past 128 bits.
    pub fn fold(&mut self, other: &TotalAnswer) -> Result<(), String> {
        let mut ours = self.partial().map_err(|error| error.to_string())?;
        let theirs = other.partial().map_err(|error| error.to_string())?;
        ours.fold(&theirs).map_err(|error: AggregateError| error.to_string())?;
        *self = TotalAnswer::of(&ours);
        Ok(())
    }
}

impl ArchivedTotalAnswer {
    /// The partial this answer carries, read where it lies
    ///
    /// # Errors
    ///
    /// Terms or values no node of this build writes, or another number of one than of the other.
    pub fn partial(&self) -> Result<Partial, ProtocolError> {
        read_partial(self.rows.to_native(), &self.terms, &self.values)
    }
}

/// Read a partial from the bytes an answer carries it as
///
/// # Arguments
///
/// * `rows` - The rows kept
/// * `terms` - The terms
/// * `values` - Their values
///
/// # Errors
///
/// Terms or values no node of this build writes, or another number of one than of the other.
fn read_partial(rows: u64, terms: &[u8], values: &[u8]) -> Result<Partial, ProtocolError> {
    let terms = terms_from_bytes(terms)?;
    // a value a term, each whole
    if values.len() != terms.len() * AGGREGATE_VALUE_BYTES {
        return Err(ProtocolError::MalformedScan(
            "a total's answer holds another number of values than of terms",
        ));
    }
    let values = values
        .chunks_exact(AGGREGATE_VALUE_BYTES)
        .map(TermValue::read)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Partial { rows, terms, values })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::aggregates::{AggregateOp, Number};
    use crate::shared::responses::{GetRows, ResponseAction, ResponseError};
    use crate::shared::queries::ConditionRefusal;

    /// A partial of a sum and a least over some values
    ///
    /// # Arguments
    ///
    /// * `numbers` - The values
    fn partial(numbers: &[i128]) -> Partial {
        let terms = [
            AggregateTerm { op: AggregateOp::Sum, field: 2 },
            AggregateTerm { op: AggregateOp::Min, field: 2 },
        ];
        let mut partial = Partial::empty(&terms);
        for number in numbers {
            partial.add_row(|_| Ok(Some(Number::Int(*number)))).expect("it folds");
        }
        partial
    }

    #[test]
    /// An answer carries its partial there and back, one of no row too
    fn an_answer_carries_its_partial() {
        for numbers in [&[3, -4, 5][..], &[]] {
            let partial = partial(numbers);
            assert_eq!(TotalAnswer::of(&partial).partial().expect("it reads"), partial);
        }
    }

    #[test]
    /// Terms cut short, too many, unknown or repeated are refused, as is a value missing
    fn what_is_malformed_is_refused() {
        let sum = AggregateTerm { op: AggregateOp::Sum, field: 2 };
        let whole = terms_as_bytes(&[sum]);
        assert_eq!(terms_from_bytes(&whole).expect("it reads"), [sum]);
        // part of a term
        assert!(terms_from_bytes(&whole[..3]).is_err());
        // one term twice
        assert!(terms_from_bytes(&[whole.clone(), whole.clone()].concat()).is_err());
        // an op of no build, and a reserved byte set
        assert!(terms_from_bytes(&[9, 0, 2, 0]).is_err());
        assert!(terms_from_bytes(&[1, 1, 2, 0]).is_err());
        // one more than a page carries, each of its own field
        let many: Vec<AggregateTerm> = (0..=16).map(|field| AggregateTerm { op: AggregateOp::Sum, field }).collect();
        assert!(terms_from_bytes(&terms_as_bytes(&many)).is_err());
        assert!(terms_from_bytes(&terms_as_bytes(&many[..16])).is_ok());
        // a value short of its terms
        let mut answer = TotalAnswer::of(&partial(&[1]));
        answer.values.truncate(AGGREGATE_VALUE_BYTES);
        assert!(answer.partial().is_err());
    }

    #[test]
    /// Two shards' shares are one total, and one that cannot be folded fails the whole answer
    fn shares_fold_to_the_whole_or_fail_it() {
        let share = |numbers: &[i128]| ResponseAction::<u64>::Total(Box::new(TotalAnswer::of(&partial(numbers))));
        // the shares of five values are the total of all of them
        let mut merged = share(&[3, -4]);
        merged.merge(share(&[]));
        merged.merge(share(&[5, 9, 1]));
        let ResponseAction::Total(total) = merged else { panic!("two totals merged to another answer") };
        assert_eq!(total.partial().expect("it reads"), partial(&[3, -4, 5, 9, 1]));
        // a sum past 128 bits is a failure and never a wrapped number
        let mut merged = share(&[i128::MAX]);
        merged.merge(share(&[1]));
        assert!(matches!(merged, ResponseAction::Error(_)), "{merged:?}");
    }

    /// A response's answers as they were before a total was one
    #[derive(Archive, Serialize, Deserialize)]
    #[allow(dead_code)]
    enum Before {
        /// An insert's
        Insert(bool),
        /// A get's
        Get(Option<GetRows<u64>>),
        /// A delete's
        Delete(bool),
        /// An update's
        Update(bool),
        /// An exists's
        Exists(bool),
        /// A failure
        Error(ResponseError),
        /// A refusal
        Refused(ConditionRefusal),
    }

    #[test]
    /// A total grows no other answer, so a build before it reads every answer it did
    fn a_total_grows_no_answer() {
        assert_eq!(
            size_of::<rkyv::Archived<ResponseAction<u64>>>(),
            size_of::<rkyv::Archived<Before>>()
        );
        assert_eq!(
            align_of::<rkyv::Archived<ResponseAction<u64>>>(),
            align_of::<rkyv::Archived<Before>>()
        );
    }
}
