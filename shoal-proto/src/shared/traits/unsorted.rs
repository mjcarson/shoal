//! The traits for a basic unsorted table where each partition contains a
//! single row

use deepsize2::DeepSizeOf;

use super::{PartitionKeySupport, RkyvSupport, ShoalTableSupport};
use crate::shared::queries::UnsortedUpdate;

pub trait ShoalUnsortedTable:
    std::fmt::Debug + Clone + ShoalTableSupport + RkyvSupport + PartitionKeySupport + Sized + DeepSizeOf
{
    ///// The updates that can be applied to this table
    //type Update: RkyvSupport + std::fmt::Debug + Clone;

    ///// Any filters to apply when listing/crawling rows
    //type Filters: rkyv::Archive + std::fmt::Debug + Clone;

    ///// Determine if a row should be filtered
    /////
    ///// # Arguments
    /////
    ///// * `filters` - The filters to apply
    ///// * `row` - The row to filter
    //fn is_filtered(filter: &Self::Filters, row: &Self) -> bool;

    ///// Determine if a row should be filtered
    /////
    ///// # Arguments
    /////
    ///// * `filters` - The filters to apply
    ///// * `row` - The row to filter
    //fn is_filtered_archived(
    //    filter: &Self::Filters,
    //    row: &<Self as rkyv::Archive>::Archived,
    //) -> bool;

    /// Apply an update to a single row
    ///
    /// # Arguments
    ///
    /// * `update` - The update to apply to a specific row
    fn update(&mut self, update: &UnsortedUpdate<Self>);

    /// Whether a row of this table keeps some of its bytes apart from its fields: a merge then
    /// writes beside the row's whole record a fields record, the row without those bytes, which a
    /// walk of fields alone reads instead
    /// ([F155](../../../../docs/src/features/listing-fields-apart.md))
    ///
    /// A bucket's generated `ObjectMeta` row sets it, keeping its objects' inline bytes apart, so a
    /// listing reads an entry's fields and none of its bytes. No other row does.
    const KEEPS_FIELDS_APART: bool = false;

    /// This row with the bytes it keeps apart left out, or none when it holds none to leave out
    ///
    /// What it leaves out is the row's to say, and what is left has to describe the row to any
    /// reader of fields alone: an inline object's entry still says it is held inline.
    fn fields_apart(&self) -> Option<Self> {
        // a row that keeps nothing apart is its own fields
        None
    }
}

/// A field whose bytes a row keeps apart from the rest of it when archived (F155)
///
/// The derive's `#[shoal_table(fields_apart = "<field>")]` names the field, whose type implements
/// this, and makes the row's [`ShoalUnsortedTable::fields_apart`] from it.
pub trait BytesApart: Sized {
    /// This field with its bytes left out, or none when it holds none
    fn without_bytes(&self) -> Option<Self>;
}
