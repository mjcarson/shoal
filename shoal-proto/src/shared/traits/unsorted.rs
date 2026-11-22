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

    /// Whether this table declares an order, so each tablet keeps an index of its partitions by
    /// their order encodings ([F163](../../../../docs/src/features/declared-order.md))
    const DECLARED_ORDER: bool = false;

    /// Bind a SHQL ordered `SCAN` of this table, refused by name for a table that declares no order
    /// ([F169](../../../../docs/src/features/shql-ordered-scan.md))
    ///
    /// # Arguments
    ///
    /// * `parsed` - The statement
    /// * `query` - Its text
    ///
    /// # Errors
    ///
    /// A table that declares no order, or a statement its declaration cannot bind.
    fn shql_ordered(
        parsed: &crate::shared::queries::parser::ParsedScan,
        query: &str,
    ) -> Result<crate::shared::queries::ShqlOrdered, crate::client::ShqlParseError> {
        let _ = parsed;
        Err(crate::client::ShqlParseError::new(
            format!("{} declares no order, so no ordered SCAN reads it", Self::name()),
            0,
            query.len(),
            query,
        ))
    }

    /// Write this row's order index entry: its encoding, then its covered fields
    ///
    /// Returns false, writing nothing, for a table that declares no order. Both buffers are
    /// emptied first.
    ///
    /// # Arguments
    ///
    /// * `id` - The row's partition identity, whose top bits are its tablet
    /// * `key` - Where its order encoding is written
    /// * `cover` - Where its covered fields' bytes are written
    ///
    /// # Errors
    ///
    /// An encoding or a cover past its bound, by name.
    fn order_entry(
        &self,
        id: u64,
        key: &mut Vec<u8>,
        cover: &mut Vec<u8>,
    ) -> Result<bool, crate::shared::order::OrderEntryError> {
        // a table that declares no order keeps no entry
        let _ = (id, key, cover);
        Ok(false)
    }

    /// Write the order index entry of this table's row where it lies archived, the same bytes its
    /// row writes, so an index is rebuilt from archives without decoding a row
    ///
    /// # Arguments
    ///
    /// * `row` - The archived row
    /// * `id` - The row's partition identity
    /// * `key` - Where its order encoding is written
    /// * `cover` - Where its covered fields' bytes are written
    ///
    /// # Errors
    ///
    /// An encoding or a cover past its bound, by name.
    fn order_entry_archived(
        row: &<Self as rkyv::Archive>::Archived,
        id: u64,
        key: &mut Vec<u8>,
        cover: &mut Vec<u8>,
    ) -> Result<bool, crate::shared::order::OrderEntryError> {
        // a table that declares no order keeps no entry
        let _ = (row, id, key, cover);
        Ok(false)
    }

    /// Write the covered fields' bytes this row's entry would hold once an update is applied, without
    /// applying it, so an update past an entry's bound is refused before it changes anything
    /// ([F164](../../../../docs/src/features/order-index-at-apply.md))
    ///
    /// Returns false, writing nothing, for a table that declares no order. The buffer is emptied first.
    ///
    /// # Arguments
    ///
    /// * `update` - The update's values, each covered field it sets taken over the row's
    /// * `cover` - Where the covered fields' bytes are written
    ///
    /// # Errors
    ///
    /// A cover past its bound, by name.
    fn order_cover_updated(
        &self,
        update: &Self::UpdateData,
        cover: &mut Vec<u8>,
    ) -> Result<bool, crate::shared::order::OrderEntryError> {
        // a table that declares no order keeps no entry
        let _ = (update, cover);
        Ok(false)
    }

    /// The same, of this table's row where it lies archived (F164)
    ///
    /// # Arguments
    ///
    /// * `row` - The archived row
    /// * `update` - The update's values
    /// * `cover` - Where the covered fields' bytes are written
    ///
    /// # Errors
    ///
    /// A cover past its bound, by name.
    fn order_cover_updated_archived(
        row: &<Self as rkyv::Archive>::Archived,
        update: &Self::UpdateData,
        cover: &mut Vec<u8>,
    ) -> Result<bool, crate::shared::order::OrderEntryError> {
        // a table that declares no order keeps no entry
        let _ = (row, update, cover);
        Ok(false)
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
