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
