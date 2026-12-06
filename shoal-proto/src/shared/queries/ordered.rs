//! An ordered scan of a declared order, as a caller builds one
//! ([F163](../../../../docs/src/features/declared-order.md))
//!
//! A table that declares an order is scanned in order one placement value at a time: the value's
//! partitions between two bounds on its order fields, ascending
//! ([W10](../../../../docs/src/future-work/scans/api.md)). A caller builds one from the table's scan,
//! `ReadingScan::under(ReadingPlacement { sensor: 7 })`, bounds it with `from` and `to`, and is
//! answered in the table's entries unless it asks for whole rows.
//!
//! # Invariants
//!
//! **A page's bounds are its tablet's bytes, the placement's encoding and an order's**, the lower
//! inclusive and the upper exclusive; an unbounded end is the placement's own bounds, so no page
//! of one placement value reads another's entries.

use std::marker::PhantomData;

use crate::shared::identity::TableId;
use crate::shared::order::{prefix_end, OrderedTable};
use crate::shared::queries::TableScan;
use crate::shared::traits::ShoalProjection;

/// An ordered scan of one placement value of a declared order, typed by what it hands out: the
/// table's entries, or its rows
pub struct OrderedScan<R: OrderedTable, T> {
    /// The placement value whose partitions the scan reads
    pub placement: R::Placement,
    /// The least order value read, none for the placement's first
    pub from: Option<R::Order>,
    /// The order value the scan stops before, none to read past the placement's last
    pub to: Option<R::Order>,
    /// The most entries or rows the scan hands out, none for every one
    pub limit: Option<u64>,
    /// What it hands out
    out: PhantomData<fn() -> T>,
}

impl<R: OrderedTable, T> Clone for OrderedScan<R, T> {
    /// The same scan again
    fn clone(&self) -> Self {
        OrderedScan {
            placement: self.placement.clone(),
            from: self.from.clone(),
            to: self.to.clone(),
            limit: self.limit,
            out: PhantomData,
        }
    }
}

impl<R: OrderedTable, T> std::fmt::Debug for OrderedScan<R, T> {
    /// The scan's table, placement, bounds and limit
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OrderedScan")
            .field("table", &R::name())
            .field("placement", &self.placement)
            .field("from", &self.from)
            .field("to", &self.to)
            .field("limit", &self.limit)
            .finish()
    }
}

impl<R: OrderedTable + ShoalProjection<Row = R>> TableScan<R, R> {
    /// An ordered scan of one placement value's partitions, every one of them, in order
    ///
    /// # Arguments
    ///
    /// * `placement` - The placement value
    #[must_use]
    pub fn under(placement: R::Placement) -> OrderedScan<R, R::Entry> {
        OrderedScan {
            placement,
            from: None,
            to: None,
            limit: None,
            out: PhantomData,
        }
    }
}

impl<R: OrderedTable, T> OrderedScan<R, T> {
    /// Read from this order value on, it included
    ///
    /// # Arguments
    ///
    /// * `order` - The least order value read
    #[must_use]
    pub fn from(mut self, order: R::Order) -> Self {
        self.from = Some(order);
        self
    }

    /// Stop before this order value, it left out
    ///
    /// # Arguments
    ///
    /// * `order` - The order value the scan stops before
    #[must_use]
    pub fn to(mut self, order: R::Order) -> Self {
        self.to = Some(order);
        self
    }

    /// Stop once this many entries or rows have been handed out
    ///
    /// # Arguments
    ///
    /// * `limit` - The most to hand out
    #[must_use]
    pub fn limit(mut self, limit: u64) -> Self {
        self.limit = Some(limit);
        self
    }

    /// The table the scan reads
    #[must_use]
    pub fn table() -> TableId {
        TableId::of(R::name())
    }

    /// The table's name
    #[must_use]
    pub fn table_name() -> &'static str {
        R::name()
    }

    /// The tablets the scan reads, each once and ascending
    #[must_use]
    pub fn tablets(&self) -> Vec<u16> {
        R::placement_tablets(&self.placement)
    }

    /// The bounds a page of one tablet reads between: the lower inclusive, the upper exclusive
    ///
    /// An unbounded end is the placement's own: its encoding's first, and the least bound past
    /// every encoding it begins.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet the page reads
    #[must_use]
    pub fn bounds(&self, tablet: u16) -> (Vec<u8>, Vec<u8>) {
        // the tablet's bytes and the placement's encoding begin both bounds
        let mut prefix = tablet.to_be_bytes().to_vec();
        R::encode_placement(&self.placement, &mut prefix);
        // the lower bound: an order value's encoding after the prefix, or the prefix alone
        let mut lower = prefix.clone();
        if let Some(from) = &self.from {
            R::encode_order(from, &mut lower);
        }
        // the upper bound: an order value's, or past every encoding the prefix begins
        let upper = match &self.to {
            Some(to) => {
                let mut upper = prefix;
                R::encode_order(to, &mut upper);
                upper
            }
            // a tablet's first byte is at most 0x0f, so a prefix always has an end
            None => prefix_end(&prefix).unwrap_or_default(),
        };
        // each cut to a bound's most, which keeps exactly the entries it held, since no entry is longer than
        // an encoding's bound (Resolved #439)
        let (mut lower, mut upper) = (lower, upper);
        lower.truncate(crate::shared::order::MAX_ORDER_BOUND);
        upper.truncate(crate::shared::order::MAX_ORDER_BOUND);
        (lower, upper)
    }
}

impl<R: OrderedTable> OrderedScan<R, R::Entry> {
    /// Hand out whole rows rather than entries, each partition read where it lies
    ///
    /// An entry is read from the index alone; a row is a read of its partition, which on a disk is
    /// a seek each.
    #[must_use]
    pub fn rows(self) -> OrderedScan<R, R> {
        OrderedScan {
            placement: self.placement,
            from: self.from,
            to: self.to,
            limit: self.limit,
            out: PhantomData,
        }
    }
}

/// A SHQL ordered `SCAN` bound to a declared table: each tablet's range, what reads a page of it into each
/// entry's or row's values, and the headers they come under
/// ([F169](../../../../docs/src/features/shql-ordered-scan.md))
#[derive(Debug, Clone)]
pub struct ShqlOrdered {
    /// The table it reads
    pub table: TableId,
    /// The table's name
    pub table_name: &'static str,
    /// The name of each column an entry's or a row's values come under
    pub headers: Vec<&'static str>,
    /// Each tablet the placement value spreads over and its bounds, from inclusive to exclusive
    pub tablets: Vec<(u16, Vec<u8>, Vec<u8>)>,
    /// Its bounds as tablet 0's, which a checkpoint's digest is taken of
    pub zero: (Vec<u8>, Vec<u8>),
    /// For whole rows, the table's row spec, archived; none for entries
    pub row_spec: Option<Vec<u8>>,
    /// The most it hands out, none for every one
    pub limit: Option<u64>,
    /// What reads one page's body into its entries' or rows' values, each beside its encoding, held to the
    /// range its page read
    #[allow(clippy::type_complexity)]
    pub read: fn(
        rkyv::util::AlignedVec,
        &crate::shared::protocol::scan::PageExpect<'_>,
        &[u8],
        &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<String>)>, crate::client::Errors>,
}

impl ShqlOrdered {
    /// Bind a parsed ordered SCAN to a declared table: its placement fields named by `UNDER`, every one
    /// of them, and its order fields by `FROM` and `TO`, every one of them where either names any
    ///
    /// # Arguments
    ///
    /// * `parsed` - The statement
    /// * `query` - The statement's text, for pointing at errors
    ///
    /// # Errors
    ///
    /// A clause naming another field, a placement or order field left out, or a value its field cannot
    /// hold, each pointing at where it went wrong.
    pub fn bind<R>(parsed: &crate::shared::queries::parser::ParsedScan, query: &str) -> Result<Self, crate::client::ShqlParseError>
    where
        R: OrderedTable + ShoalProjection<Row = R>,
        <R as rkyv::Archive>::Archived: crate::shared::traits::TableRowFormat
            + rkyv::Deserialize<R, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
        crate::shared::responses::ArchivedGetRows<R>:
            rkyv::Portable + for<'a> rkyv::bytecheck::CheckBytes<crate::shared::partitions::PartitionValidator<'a>>,
        crate::shared::queries::ScanSpec<R>: crate::shared::traits::RkyvSupport,
    {
        use crate::client::ShqlParseError;
        let Some(ordered) = parsed.ordered.as_ref() else {
            return Err(ShqlParseError::new("An ordered SCAN names its placement with UNDER", 0, query.len(), query));
        };
        // the placement value and the order bounds, each field by its own type
        let (placement, from, to) = R::shql_bind(ordered, query)?;
        let mut scan = TableScan::<R, R>::under(placement);
        if let Some(from) = from {
            scan = scan.from(from);
        }
        if let Some(to) = to {
            scan = scan.to(to);
        }
        let tablets = scan.tablets().into_iter().map(|tablet| {
            let (lower, upper) = scan.bounds(tablet);
            (tablet, lower, upper)
        });
        let table_name = Self::name_of::<R>();
        // for whole rows the table's own spec of every field, and each row's values under the table's headers
        let (headers, row_spec, read): (Vec<&'static str>, Option<Vec<u8>>, _) = if ordered.rows {
            let spec = crate::shared::traits::RkyvSupport::serialize(&TableScan::<R, R>::new().spec())
                .map_err(|error| ShqlParseError::new(format!("This scan's row spec could not be archived: {error}"), 0, query.len(), query))?
                .to_vec();
            (
                <<R as rkyv::Archive>::Archived as crate::shared::traits::TableRowFormat>::headers(),
                Some(spec),
                shql_ordered_rows::<R> as fn(_, &crate::shared::protocol::scan::PageExpect<'_>, &_, &_) -> _,
            )
        } else {
            (R::entry_headers(), None, shql_ordered_entries::<R> as fn(_, &crate::shared::protocol::scan::PageExpect<'_>, &_, &_) -> _)
        };
        Ok(ShqlOrdered {
            table: OrderedScan::<R, R::Entry>::table(),
            table_name,
            headers,
            tablets: tablets.collect(),
            zero: scan.bounds(0),
            row_spec,
            limit: parsed.limit.map(|limit| limit as u64),
            read,
        })
    }

    /// A table's name, as its schema names it
    fn name_of<R: OrderedTable>() -> &'static str {
        OrderedScan::<R, R::Entry>::table_name()
    }
}

/// Read an ordered page's entries into each one's values, beside its encoding, held to the range its page
/// read (F169)
///
/// # Arguments
///
/// * `body` - The page's body
/// * `expect` - What its answer says of it
/// * `from` - The least encoding the page read
/// * `upper` - The least encoding past what it read
///
/// # Errors
///
/// A body that is not what its answer describes, or an entry its table cannot read back, none handed out.
pub fn shql_ordered_entries<R: OrderedTable>(
    body: rkyv::util::AlignedVec,
    expect: &crate::shared::protocol::scan::PageExpect<'_>,
    from: &[u8],
    upper: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<String>)>, crate::client::Errors> {
    use crate::client::Errors;
    use crate::shared::protocol::ProtocolError;
    let page = crate::shared::protocol::scan::OrderedPage::read(body, expect, from, upper)?;
    let mut entries = Vec::with_capacity(page.len() as usize);
    for entry in page.entries() {
        let encoding = entry.encoding.as_slice();
        let decoded = R::decode_entry(&encoding[crate::shared::order::ORDER_TABLET_BYTES..], entry.cover.as_slice())
            .map_err(|_| Errors::Protocol(ProtocolError::MalformedScan("an ordered entry its table cannot read back")))?;
        entries.push((encoding.to_vec(), R::entry_values(&decoded)));
    }
    Ok(entries)
}

/// Read an ordered page's whole rows into each one's values, beside the encoding its table's derive makes
/// of it, strictly ascending within the range its page read (F169)
///
/// # Arguments
///
/// * `body` - The page's body
/// * `expect` - What its answer says of it
/// * `from` - The least encoding the page read
/// * `upper` - The least encoding past what it read
///
/// # Errors
///
/// A body that is not what its answer describes, or a row out of its order or its range, none handed out.
pub fn shql_ordered_rows<R>(
    body: rkyv::util::AlignedVec,
    expect: &crate::shared::protocol::scan::PageExpect<'_>,
    from: &[u8],
    upper: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<String>)>, crate::client::Errors>
where
    R: OrderedTable,
    <R as rkyv::Archive>::Archived: crate::shared::traits::TableRowFormat
        + rkyv::Deserialize<R, rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
    crate::shared::responses::ArchivedGetRows<R>:
        rkyv::Portable + for<'a> rkyv::bytecheck::CheckBytes<crate::shared::partitions::PartitionValidator<'a>>,
{
    use crate::client::Errors;
    use crate::shared::protocol::ProtocolError;
    let page = crate::shared::protocol::scan::RowsPage::<R>::read_ordered(body, expect)?;
    let mut rows: Vec<(Vec<u8>, Vec<String>)> = Vec::with_capacity(page.len() as usize);
    let mut cover = Vec::new();
    for (key, row) in page.keyed_rows() {
        // the row's group names its own partition, as the typed reader reads every row's identity from the row
        // itself (Resolved #440)
        let own = <R as crate::shared::traits::RkyvSupport>::deserialize(row)
            .map_err(|_| Errors::Protocol(ProtocolError::MalformedScan("an ordered page's row does not read back")))?
            .get_partition_key();
        if own != key {
            return Err(Errors::Protocol(ProtocolError::MalformedScan("an ordered page's row is under another partition's group")));
        }
        // the row's encoding as its derive makes it, held to its page's range and its order
        let mut encoding = Vec::new();
        let declared = R::order_entry_archived(row, key, &mut encoding, &mut cover)
            .map_err(|_| Errors::Protocol(ProtocolError::MalformedScan("an ordered page's row has no entry its table could hold")))?;
        if !declared || encoding.as_slice() < from || encoding.as_slice() >= upper {
            return Err(Errors::Protocol(ProtocolError::MalformedScan("an ordered page's row is outside the range its page read")));
        }
        if rows.last().is_some_and(|(last, _)| encoding <= *last) {
            return Err(Errors::Protocol(ProtocolError::MalformedScan("an ordered page's rows are not strictly ascending")));
        }
        rows.push((encoding, crate::shared::traits::TableRowFormat::row_values(row)));
    }
    Ok(rows)
}
