//! A bucket's listing, as its shard writes a page of it
//! ([F158](../../../../../docs/src/features/bucket-listing-on-the-shard.md))
//!
//! A listing is a scan of a bucket's `ObjectMeta` table whose pages read its rows' fields records
//! ([F155](../../../../../docs/src/features/listing-fields-apart.md)) and answer in entries: each live
//! entry of each row read where it lies, its fields projected into a [`ListedObject`] and nothing
//! else copied, gathered into chunks of about a step's bytes as a page in rows gathers its rows
//! ([`super::rows`]), each a [`GetRows`] of entries behind a chunk head of [`ChunkKind::Entries`].
//!
//! # Invariants
//!
//! **An entry never carries an object's bytes.** Only [`ListedObject::from_archived`] makes one,
//! from a live entry's fields, so an object's inline bytes, its user metadata and its tags are never
//! copied into an answer, whether the walk read a fields record or a whole one.
//!
//! **A chunk is drawn from the scan budget before it is made**, by what its entries came to, and what
//! it drew past what it came to is given back, as a chunk of rows is.
//!
//! **Every entry read is a step's work, listed or not**, so a page of deleted objects never holds its
//! shard's loop for the entries it drops.
//!
//! **A row's entries are never split across pages**: a walk hands an unsorted table's partition out
//! whole, and every entry of a row it read goes into the body before the page's bounds are judged
//! again, so colliding paths are each listed, once.

use std::sync::Arc;

use rkyv::util::AlignedVec;

use super::rows::{Chunk, RowsBody};
use super::WalkedPartition;
use crate::server::budget::{Budget, Shed, DRAW_WAIT};
use crate::server::steps::{Steps, STEP};
use crate::server::ServerError;
use crate::shared::listing::ListedObject;
use crate::shared::objects::ObjectQueries;
use crate::shared::partitions::{ArchivedPartition, PartitionedRow};
use crate::shared::protocol::scan::ChunkKind;
use crate::shared::responses::{GetRows, RowGroup};

/// The entries of a chunk being gathered, and the rows they came from
struct Gathering {
    /// The entries, in order
    entries: Vec<ListedObject>,
    /// The rows they came from, in order
    groups: Vec<RowGroup>,
    /// About the bytes its entries come to
    bytes: u64,
}

impl Gathering {
    /// A chunk of no entries yet
    fn new() -> Self {
        Gathering {
            entries: Vec::new(),
            groups: Vec::new(),
            bytes: 0,
        }
    }
}

/// Write some of a listing's partitions into its answer: every live entry of each row, as its fields,
/// gathered into chunks of about a step's bytes
///
/// Returns what the scan budget shed, if a chunk found no room in it.
///
/// # Arguments
///
/// * `partitions` - The partitions of the bucket's `ObjectMeta` table, as the walk handed them out, in
///   key order
/// * `open` - Whether the page stopped inside the last of them, which then ends no chunk
/// * `body` - The page's answer so far
/// * `budget` - The node's scan budget
/// * `steps` - The page's steps, taken for every entry read and after every chunk
/// * `given_up` - Whether the page's waiter gave it up, so a draw waiting for room stops
///
/// # Errors
///
/// Fails if a partition does not validate as a row of the bucket's object table, or a chunk cannot
/// be serialized.
pub async fn encode<M>(
    partitions: &[WalkedPartition],
    open: bool,
    body: &mut RowsBody,
    budget: &Arc<Budget>,
    steps: &mut Steps,
    given_up: &dyn Fn() -> bool,
) -> Result<Result<(), Shed>, ServerError>
where
    M: ObjectQueries,
    M::ObjectMeta: PartitionedRow,
{
    // a partition that does not validate is named by its key
    let named = |key: u64, error: rkyv::rancor::Error| {
        ServerError::GlommioGeneric(format!(
            "walked partition {key:016x} does not validate as a bucket's object row: {error}"
        ))
    };
    let mut chunk = Gathering::new();
    let last_partition = partitions.len().saturating_sub(1);
    // every partition before this tablet's is whole in the body, which a shed is cut back to (item 389)
    body.mark_whole(None);
    for (at, partition) in partitions.iter().enumerate() {
        let key = partition.key;
        // a listing reads its rows' fields, never a row held to a filter on the loop
        // ([O188](../../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
        if partition.kind != super::WalkedKind::Partition {
            return Err(ServerError::GlommioGeneric(format!(
                "a listing's partition {key:016x} was held to a filter on the loop"
            )));
        }
        if body.last_read != Some(key) {
            body.partitions_read += 1;
            body.last_read = Some(key);
        }
        for piece in partition.pieces() {
            // the piece as the table's archived partition where it lies: validated only if no look the
            // walk took at it kept that it was
            // ([O173](../../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
            let archived = piece
                .archived::<<M::ObjectMeta as PartitionedRow>::Partition>()
                .map_err(|error| named(key, error))?;
            // about what reading one of its entries took, which the page's steps count
            let entries: usize = archived
                .live_values()
                .map(|row| M::object_entries(row).len())
                .sum();
            let each = (piece.len() as u64 / entries.max(1) as u64).max(1);
            for row in archived.live_values() {
                for entry in M::object_entries(row).iter() {
                    body.rows_read += 1;
                    // every entry read is a step's work, listed or not
                    body.stepped += each;
                    // truncation cannot happen: an entry's share of its piece is no more than the piece
                    #[allow(clippy::cast_possible_truncation)]
                    steps.take(each as usize).await;
                    // a deleted object's entry is read and never listed
                    let Some(listed) = ListedObject::from_archived(entry) else {
                        continue;
                    };
                    chunk.bytes += listed.weight();
                    chunk.entries.push(listed);
                    match chunk.groups.last_mut() {
                        Some(group) if group.partition == key => group.len += 1,
                        _ => chunk.groups.push(RowGroup { partition: key, len: 1 }),
                    }
                    // a step's bytes of entries are a chunk, which ends inside this row
                    if chunk.bytes >= STEP as u64 {
                        let full = std::mem::replace(&mut chunk, Gathering::new());
                        if let Err(shed) = flush(full, None, body, budget, steps, given_up).await? {
                            return Ok(Err(shed));
                        }
                    }
                }
            }
        }
        // a chunk that reached a step's bytes at a row's end ends that row, unless the page stopped
        // inside it
        let ended = !(open && at == last_partition);
        if ended && chunk.bytes >= STEP as u64 {
            let full = std::mem::replace(&mut chunk, Gathering::new());
            if let Err(shed) = flush(full, Some(key), body, budget, steps, given_up).await? {
                return Ok(Err(shed));
            }
        }
        // a row every entry of which is in a chunk, none waiting, is whole in the body: one whose last
        // chunk ended at its end, or which listed nothing (item 389)
        if chunk.entries.is_empty() && ended {
            body.mark_whole(Some(key));
        }
    }
    // what is left is the last chunk, which ends its last row unless the page stopped inside it
    let through = chunk.groups.last().map(|group| group.partition).filter(|_| !open);
    flush(chunk, through, body, budget, steps, given_up).await
}

/// Write a gathered chunk of entries into the page's answer: drawn, serialized, its head made, a
/// step taken
///
/// # Arguments
///
/// * `chunk` - The chunk's entries
/// * `through` - The key the chunk ends, if it ends one
/// * `body` - The page's answer so far
/// * `budget` - The node's scan budget
/// * `steps` - The page's steps
/// * `given_up` - Whether the page's waiter gave it up
async fn flush(
    chunk: Gathering,
    through: Option<u64>,
    body: &mut RowsBody,
    budget: &Arc<Budget>,
    steps: &mut Steps,
    given_up: &dyn Fn() -> bool,
) -> Result<Result<(), Shed>, ServerError> {
    // a chunk of no entries is no chunk
    if chunk.entries.is_empty() {
        return Ok(Ok(()));
    }
    // drawn before it is made, by what its entries came to and room for its own shape
    let room = chunk.bytes + chunk.bytes / 4 + 4096;
    // a draw a test sheds, as a budget with no room within its wait would (item 389)
    if crate::server::faults::row_chunk_shed() {
        return Ok(Err(Shed {
            needed: room,
            limit: budget.limit(),
        }));
    }
    // at its page's level, which the body was made at (F178)
    let permit = match budget.draw_until(body.level, room, DRAW_WAIT, given_up).await {
        Ok(permit) => permit,
        Err(shed) => return Ok(Err(shed)),
    };
    // the entries as a get's answer of rows, each run of them under the row it came from
    let count = chunk.entries.len();
    let got = GetRows {
        rows: chunk.entries,
        groups: chunk.groups,
    };
    let root: AlignedVec = rkyv::to_bytes::<rkyv::rancor::Error>(&got)
        .map_err(|error| ServerError::GlommioGeneric(format!("a listing's entries could not be serialized: {error}")))?;
    // the entries let go before the chunk is placed, which may wait for room and yield a step
    let GetRows { rows, groups } = got;
    drop(rows);
    // placed into the body as a chunk of entries, its root not kept by its thread: only a page in rows is (O230)
    let placed = Chunk {
        root: super::kept_roots::KeptRoot::from(root),
        count,
        groups: &groups,
        through,
        kind: ChunkKind::Entries,
    };
    body.place(placed, permit, budget, steps, given_up).await
}
