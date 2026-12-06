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

    /// This row's fields made from where it lies archived, never reading the bytes it keeps apart: the
    /// same row [`ShoalUnsortedTable::fields_apart`] makes of the row deserialized, or none where it makes
    /// none
    /// ([O190](../../../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page))
    ///
    /// A listing's page captures a row a get left resident as its archive's bytes through this, so its
    /// encode step serializes the row's fields alone, as it does a loaded row's.
    ///
    /// # Arguments
    ///
    /// * `row` - The row, archived
    ///
    /// # Errors
    ///
    /// Fails if a field cannot be deserialized.
    fn fields_apart_archived(
        row: &<Self as rkyv::Archive>::Archived,
    ) -> Result<Option<Self>, rkyv::rancor::Error> {
        // a row that keeps nothing apart is its own fields, archived or not
        let _ = row;
        Ok(None)
    }

    /// Whether this table declares an order, so each tablet keeps an index of its partitions by
    /// their order encodings ([F163](../../../../docs/src/features/declared-order.md))
    const DECLARED_ORDER: bool = false;

    /// What this table's queries name their keys by beside their identities: `()`, nothing, for a table
    /// that declares no order, and its keys' order encodings for one that does, whose keys may share an
    /// identity in a tablet ([item 441](../../../../docs/src/appendix/resolved/key-named-beside-its-identity.md))
    type KeyNames: crate::shared::key_names::KeyNamesSupport;

    /// Name a key by its values beside its identity, as each of this table's queries carries it
    ///
    /// A table that declares no order names nothing. One that does pushes the bytes
    /// [`ShoalUnsortedTable::order_key`] writes for the key's row, whatever their length: the node
    /// holds a write's name to an encoding's bound, since a conversion into a query cannot fail.
    ///
    /// # Arguments
    ///
    /// * `values` - The key's values
    /// * `id` - The key's identity
    /// * `names` - The query's names, put in order by their builder once every key is pushed
    fn name_key(values: &Self::PartitionKey, id: u64, names: &mut Self::KeyNames) {
        // a table that declares no order names nothing
        let _ = (values, id, names);
    }

    /// Write this row's key's order encoding, its entry's encoding without its cover or a bound
    ///
    /// Returns false, writing nothing, for a table that declares no order. The buffer is emptied first.
    ///
    /// # Arguments
    ///
    /// * `id` - The row's partition identity, whose top bits are its tablet
    /// * `key` - Where its order encoding is written
    fn order_key(&self, id: u64, key: &mut Vec<u8>) -> bool {
        // a table that declares no order has no encoding
        let _ = (id, key);
        false
    }

    /// The same, of this table's row where it lies archived
    ///
    /// # Arguments
    ///
    /// * `row` - The archived row
    /// * `id` - The row's partition identity
    /// * `key` - Where its order encoding is written
    fn order_key_archived(row: &<Self as rkyv::Archive>::Archived, id: u64, key: &mut Vec<u8>) -> bool {
        // a table that declares no order has no encoding
        let _ = (row, id, key);
        false
    }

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
pub trait BytesApart: Sized + rkyv::Archive {
    /// This field with its bytes left out, or none when it holds none
    fn without_bytes(&self) -> Option<Self>;

    /// This field with its bytes left out, made from where it lies archived without reading them: what
    /// [`BytesApart::without_bytes`] makes of it deserialized, or none where that makes none
    /// ([O190](../../../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page))
    ///
    /// # Arguments
    ///
    /// * `archived` - The field, archived
    ///
    /// # Errors
    ///
    /// Fails if what it keeps cannot be deserialized.
    fn without_bytes_archived(archived: &Self::Archived) -> Result<Option<Self>, rkyv::rancor::Error>;
}
