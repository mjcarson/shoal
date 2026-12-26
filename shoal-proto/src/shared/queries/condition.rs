//! What a conditional write expects to find, and why one was refused
//!
//! A conditional write is applied only if the row stored under its key is as its writer
//! expects: absent, or present and matching a set of filters or holding a set of values. The condition is judged where the
//! write is applied - at apply in committed order on every replica of a tablet group, or as the
//! write is handled on a standalone node - so every replica derives the same answer, and a
//! write that is refused changes nothing and answers with a [`ConditionRefusal`] a caller can
//! branch on ([F68](../../../../docs/src/features/conditional-writes.md)).
//!
//! Both table types share these. An unsorted table judges the one row of a partition, and a
//! sorted table the row at a partition key and a sort key.

use rkyv::{Archive, Deserialize, Serialize};

use crate::shared::protocol::{CONDITIONAL_WIRE_VERSION, HELD_WIRE_VERSION, NAN_HELD_WIRE_VERSION};
use crate::shared::traits::ShoalTableSupport;

/// What a conditional write expects to find stored under its row's key
#[derive(Debug, Archive, Serialize, Deserialize, Clone)]
pub enum WriteCondition<T: ShoalTableSupport> {
    /// No row is stored under the key, or the row stored there was deleted
    Absent,
    /// A row is stored under the key and passes these filters
    ///
    /// The filters are the table's own, evaluated the way a get evaluates them: the values
    /// named for one field are alternatives, and every field named has to match. A filter that
    /// names no field matches any row, so this with an empty filter means "a row exists".
    Matches(T::Filters),
    /// A row is stored under the key and holds these values, in any of its fields
    ///
    /// Every field named has to hold the one value given for it, and one that names no field matches any row
    /// ([F174](../../../../docs/src/features/conditions-on-any-field.md)). Appended, since rkyv derives this enum's
    /// encoding from its order, and boxed, so it adds a relative pointer and no more to the enum's inline size: every
    /// write held by the two before it archives to the bytes it always did, which
    /// `a_filterless_tables_conditions_archive_to_frozen_bytes` holds.
    ///
    /// Each value is judged by its type's own `==`, so one that holds a `NaN` is never met. **That stays so**: such a
    /// condition is in logs already, and one refused at apply has to be refused at replay.
    Holds(Box<T::Held>),
    /// A row is stored under the key and holds these values, a `NaN` in one being held by any `NaN` in its place
    ///
    /// What [`ConditionalWrite::if_holds`] makes of values one of which holds a `NaN`
    /// ([F185](../../../../docs/src/features/conditions-on-a-nan.md)). Every other value is judged as
    /// [`WriteCondition::Holds`] judges it. Appended and boxed for the reasons that one is.
    HoldsSame(Box<T::Held>),
}

impl<T: ShoalTableSupport> WriteCondition<T> {
    /// The wire version a cluster has to have activated before it takes a write held by this
    ///
    /// Every replica judges a condition at apply, so none is proposed until every member reads its kind.
    #[must_use]
    pub fn wire(&self) -> u8 {
        match self {
            WriteCondition::Absent | WriteCondition::Matches(_) => CONDITIONAL_WIRE_VERSION,
            WriteCondition::Holds(_) => HELD_WIRE_VERSION,
            WriteCondition::HoldsSame(_) => NAN_HELD_WIRE_VERSION,
        }
    }

    /// Judge this condition against the row stored under its write's key
    ///
    /// This and [`WriteCondition::judge_archived`] are the only places a condition is
    /// evaluated, so a write is judged the same way whether its row is resident, still in the
    /// archive it was read from, or being folded by a compaction.
    ///
    /// # Arguments
    ///
    /// * `row` - The live row stored under the key, or `None` if there is none
    ///
    /// # Errors
    ///
    /// Returns why the write is refused if the row is not as the condition expects.
    pub fn judge(&self, row: Option<&T>) -> Result<(), ConditionRefusal> {
        // compare what the writer expected with what is stored
        match (self, row) {
            // nothing is stored and nothing was expected
            (WriteCondition::Absent, None) => Ok(()),
            // a row is stored where none was expected
            (WriteCondition::Absent, Some(_)) => Err(ConditionRefusal::RowExists),
            // a row was expected and nothing is stored
            (WriteCondition::Matches(_) | WriteCondition::Holds(_) | WriteCondition::HoldsSame(_), None) => {
                Err(ConditionRefusal::RowMissing)
            }
            // a row is stored, so it has to pass the filters the writer named
            (WriteCondition::Matches(filters), Some(row)) => {
                // a row that passes the filters is the row the writer expected
                if T::is_filtered(filters, row) {
                    Ok(())
                } else {
                    Err(ConditionRefusal::RowMismatch)
                }
            }
            // a row is stored, so it has to hold what the writer read of it
            (WriteCondition::Holds(held), Some(row)) => {
                if T::is_held(held, row) {
                    Ok(())
                } else {
                    Err(ConditionRefusal::RowMismatch)
                }
            }
            // the same, where what the writer read had a `NaN` in it
            (WriteCondition::HoldsSame(held), Some(row)) => {
                if T::is_held_same(held, row) {
                    Ok(())
                } else {
                    Err(ConditionRefusal::RowMismatch)
                }
            }
        }
    }

    /// Judge this condition against the archived form of the row stored under its key
    ///
    /// # Arguments
    ///
    /// * `row` - The archived live row stored under the key, or `None` if there is none
    ///
    /// # Errors
    ///
    /// Returns why the write is refused if the row is not as the condition expects.
    pub fn judge_archived(
        &self,
        row: Option<&<T as Archive>::Archived>,
    ) -> Result<(), ConditionRefusal> {
        // compare what the writer expected with what is stored
        match (self, row) {
            // nothing is stored and nothing was expected
            (WriteCondition::Absent, None) => Ok(()),
            // a row is stored where none was expected
            (WriteCondition::Absent, Some(_)) => Err(ConditionRefusal::RowExists),
            // a row was expected and nothing is stored
            (WriteCondition::Matches(_) | WriteCondition::Holds(_) | WriteCondition::HoldsSame(_), None) => {
                Err(ConditionRefusal::RowMissing)
            }
            // a row is stored, so it has to pass the filters the writer named
            (WriteCondition::Matches(filters), Some(row)) => {
                // a row that passes the filters is the row the writer expected
                if T::is_filtered_archived(filters, row) {
                    Ok(())
                } else {
                    Err(ConditionRefusal::RowMismatch)
                }
            }
            // a row is stored, so it has to hold what the writer read of it
            (WriteCondition::Holds(held), Some(row)) => {
                if T::is_held_archived(held, row) {
                    Ok(())
                } else {
                    Err(ConditionRefusal::RowMismatch)
                }
            }
            // the same, where what the writer read had a `NaN` in it
            (WriteCondition::HoldsSame(held), Some(row)) => {
                if T::is_held_same_archived(held, row) {
                    Ok(())
                } else {
                    Err(ConditionRefusal::RowMismatch)
                }
            }
        }
    }
}

/// Why a conditional write was refused
///
/// A refusal is a definite answer derived in committed order, the same on every replica: the
/// write was not applied and nothing about the table changed. It is remembered with the
/// request's identity like any other result, so a retry of a refused write is refused again
/// for the same reason. The variants are appended, never inserted: rkyv and postcard both
/// derive this enum's encoding from its order.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Archive,
    Serialize,
    Deserialize,
    serde::Serialize,
    serde::Deserialize,
)]
#[rkyv(derive(Debug, PartialEq, Eq))]
pub enum ConditionRefusal {
    /// The write expected no row and one is stored
    RowExists,
    /// The write expected a row and none is stored
    RowMissing,
    /// The write expected a row matching its filters, or holding its values, and the stored row does not
    RowMismatch,
    /// A stripe commit was staged under another epoch of its placement group, which has moved
    /// since: its chunks are not where the group's state now says (M16)
    Placement,
    /// A write of a key whose identity another key's live partition has: an insert is refused rather
    /// than replace that partition or join its rows, and a delete or an update rather than change them
    ///
    /// A declared table's identity keeps its tablet over the low bits of its key's hash
    /// ([F164](../../../../docs/src/features/order-index-at-apply.md),
    /// [item 441](../../../../docs/src/appendix/resolved/key-named-beside-its-identity.md)); every other
    /// table's is its key's whole 64-bit hash
    /// ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md)).
    KeyCollision,
    /// A write to a table with a declared order whose order encoding or covered fields pass the
    /// bound an index entry keeps (F164)
    OrderEntry,
    /// An update that would leave its row's archive past the largest row its node holds, and larger
    /// than the row was, so a scan's page could not hold it alone
    /// ([item 378](../../../../docs/src/appendix/resolved/update-row-bound.md))
    RowTooLarge,
}

impl ConditionRefusal {
    /// Name this refusal the way a person reads it
    #[must_use]
    pub fn describe(self) -> &'static str {
        // one phrase for each reason a write can be refused
        match self {
            ConditionRefusal::RowExists => "a row exists where none was expected",
            ConditionRefusal::RowMissing => "no row exists where one was expected",
            ConditionRefusal::RowMismatch => "the row does not match the expected values",
            ConditionRefusal::Placement => {
                "the stripe's placement group moved since the write was staged"
            }
            ConditionRefusal::KeyCollision => "another key's partition has this key's identity",
            ConditionRefusal::OrderEntry => {
                "the row's order encoding or covered fields pass the bound an index entry keeps"
            }
            ConditionRefusal::RowTooLarge => {
                "the update would grow its row past the largest row its node holds, networking.max_frame_bytes on a cluster and the request body bound on a standalone node"
            }
        }
    }
}

impl std::fmt::Display for ConditionRefusal {
    // Display a refusal as the phrase that describes it
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.describe())
    }
}

impl ArchivedConditionRefusal {
    /// Get the native form of this archived refusal
    #[must_use]
    pub fn to_native(&self) -> ConditionRefusal {
        // a unit enum archives to a mirror of itself, so this is a one to one mapping
        match self {
            ArchivedConditionRefusal::RowExists => ConditionRefusal::RowExists,
            ArchivedConditionRefusal::RowMissing => ConditionRefusal::RowMissing,
            ArchivedConditionRefusal::RowMismatch => ConditionRefusal::RowMismatch,
            ArchivedConditionRefusal::Placement => ConditionRefusal::Placement,
            ArchivedConditionRefusal::KeyCollision => ConditionRefusal::KeyCollision,
            ArchivedConditionRefusal::OrderEntry => ConditionRefusal::OrderEntry,
            ArchivedConditionRefusal::RowTooLarge => ConditionRefusal::RowTooLarge,
        }
    }
}

/// A write a caller built with a condition attached, before it is turned into a query
///
/// Built by [`ConditionalWrite::if_matches`], [`ConditionalWrite::if_holds`] or [`ConditionalInsert::if_absent`], and added to
/// a bundle like any other query: `#[shoal::db]` converts one into its table's conditional
/// query.
#[derive(Debug, Clone)]
pub struct Conditional<Q: ConditionalWrite> {
    /// The write to apply if its condition holds
    pub write: Q,
    /// What the write expects to find stored under its key
    pub condition: WriteCondition<Q::Table>,
}

/// A write that can be made conditional on the row stored under its key
///
/// The table derives implement this for a row (an insert), its `Update` and its `Delete`.
pub trait ConditionalWrite: Sized {
    /// The table this write is to
    type Table: ShoalTableSupport;

    /// The table's own form of this write, which a conditional query carries
    type Write;

    /// Turn this write into the table's own form of it, hashing its keys as a query does
    fn into_write(self) -> Self::Write;

    /// Apply this write only if a row is stored under its key and passes these filters
    ///
    /// The filters are the table's `Filter` type, so only fields marked `#[shoal(filter)]` can
    /// be named, and [`ConditionalWrite::if_holds`] names any other. An empty filter matches any row, which makes the write conditional on a row
    /// existing at all.
    ///
    /// # Arguments
    ///
    /// * `filters` - The filters the stored row has to pass
    fn if_matches(self, filters: <Self::Table as ShoalTableSupport>::Filters) -> Conditional<Self> {
        // wrap this write with the condition it is judged by
        Conditional {
            write: self,
            condition: WriteCondition::Matches(filters),
        }
    }

    /// Apply this write only if a row is stored under its key and holds these values
    ///
    /// The values are the table's `Held` type, which any field of the row can be named in, so a change is held to
    /// the value it replaces ([F174](../../../../docs/src/features/conditions-on-any-field.md)). A cluster takes one
    /// from wire 28, where it takes [`ConditionalWrite::if_matches`] from wire 7. One that names no field matches
    /// any row.
    ///
    /// A value that holds a `NaN` is held by a row with any `NaN` in its place, which a cluster takes from wire 35
    /// ([F185](../../../../docs/src/features/conditions-on-a-nan.md)). Inside a type of the schema's own that is so only
    /// where the type is a [`HeldField`](super::HeldField); any other is judged by its `==`, which a `NaN` never meets.
    ///
    /// # Arguments
    ///
    /// * `held` - The values the stored row has to hold
    fn if_holds(self, held: <Self::Table as ShoalTableSupport>::Held) -> Conditional<Self> {
        // only a `NaN` needs the later kind of condition, so any other write is taken from the wire it always was
        let names_nan = <Self::Table as ShoalTableSupport>::names_nan(&held);
        let held = Box::new(held);
        // wrap this write with the condition it is judged by
        Conditional {
            write: self,
            condition: if names_nan { WriteCondition::HoldsSame(held) } else { WriteCondition::Holds(held) },
        }
    }
}

/// An insert that can be made conditional on no row being stored under its key
///
/// Implemented for rows only: an update or a delete of a row that must not exist would never
/// do anything, so neither is offered the condition.
pub trait ConditionalInsert: ConditionalWrite {
    /// Apply this insert only if no row is stored under its key
    fn if_absent(self) -> Conditional<Self> {
        // wrap this insert with the condition it is judged by
        Conditional {
            write: self,
            condition: WriteCondition::Absent,
        }
    }
}
