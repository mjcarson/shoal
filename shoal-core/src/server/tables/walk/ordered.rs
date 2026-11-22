//! An ordered page's entries, as its shard writes them
//! ([F166](../../../../../docs/src/features/ordered-pages.md))
//!
//! An ordered page answered in entries reads its tablet's order index and hands each live entry out as an
//! [`OrderedEntry`], gathered into chunks of about a step's bytes as a page in rows gathers its rows
//! ([`super::rows`]), each a [`GetRows`] of entries with a group an entry naming its partition, behind a
//! chunk head of [`ChunkKind::OrderedEntries`].
//!
//! # Invariants
//!
//! **A chunk is drawn from the scan budget before it is made**, by what its entries came to, and what it
//! drew past what it came to is given back, as a chunk of rows is.
//!
//! **Entries go into the body in the index's order**, never by their partitions' keys.

use std::sync::Arc;

use rkyv::util::AlignedVec;

use super::rows::{Chunk, RowsBody};
use crate::server::budget::{Budget, Shed, DRAW_WAIT};
use crate::server::steps::{Steps, STEP};
use crate::server::ServerError;
use crate::shared::ordered::OrderedEntry;
use crate::shared::protocol::scan::ChunkKind;
use crate::shared::responses::{GetRows, RowGroup};

/// An ordered page's entries being gathered into a chunk
#[derive(Debug, Default)]
pub struct OrderedChunks {
    /// The entries of the chunk being gathered, in the index's order
    entries: Vec<OrderedEntry>,
    /// About the bytes they come to
    bytes: u64,
}

impl OrderedChunks {
    /// Gather an entry, and say whether its chunk has come to a step's bytes and is due to be placed
    ///
    /// # Arguments
    ///
    /// * `entry` - The entry
    pub fn push(&mut self, entry: OrderedEntry) -> bool {
        self.bytes += entry.weight();
        self.entries.push(entry);
        self.bytes >= STEP as u64
    }

    /// The bytes the chunk being gathered comes to, which the page's bounds count before it is placed
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// How many entries the chunk being gathered holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether the chunk being gathered holds no entry
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Place the chunk being gathered into the page's body, drawn before it is made, and begin another
    ///
    /// Returns what the scan budget shed, if the chunk found no room in it; its entries are then let go,
    /// and the page ends at the last entry its body holds.
    ///
    /// # Arguments
    ///
    /// * `body` - The page's answer so far
    /// * `budget` - The node's scan budget
    /// * `steps` - The page's steps, taken after the chunk
    /// * `given_up` - Whether the page's waiter gave it up, so a draw waiting for room stops
    ///
    /// # Errors
    ///
    /// Fails if the chunk cannot be serialized.
    pub async fn place(
        &mut self,
        body: &mut RowsBody,
        budget: &Arc<Budget>,
        steps: &mut Steps,
        given_up: &dyn Fn() -> bool,
    ) -> Result<Result<(), Shed>, ServerError> {
        // a chunk of no entries is no chunk
        if self.entries.is_empty() {
            return Ok(Ok(()));
        }
        let entries = std::mem::take(&mut self.entries);
        let bytes = std::mem::take(&mut self.bytes);
        // drawn before it is made, by what its entries came to and room for its own shape
        let room = bytes + bytes / 4 + 4096;
        let permit = match budget.draw_until(room, DRAW_WAIT, given_up).await {
            Ok(permit) => permit,
            Err(shed) => return Ok(Err(shed)),
        };
        // the entries as a get's answer of rows, a group an entry naming its partition
        let count = entries.len();
        let groups: Vec<RowGroup> = entries
            .iter()
            .map(|entry| RowGroup {
                partition: entry.id,
                len: 1,
            })
            .collect();
        let got = GetRows { rows: entries, groups };
        let root: AlignedVec = rkyv::to_bytes::<rkyv::rancor::Error>(&got).map_err(|error| {
            ServerError::GlommioGeneric(format!("an ordered page's entries could not be serialized: {error}"))
        })?;
        // the entries let go before the chunk is placed, which may wait for room and yield a step
        let GetRows { rows, groups } = got;
        drop(rows);
        let placed = Chunk {
            root,
            count,
            groups: &groups,
            through: None,
            kind: ChunkKind::OrderedEntries,
        };
        body.place(placed, permit, budget, steps, given_up).await
    }
}
