//! A scan page's answer in rows, as its shard writes it
//! ([F143](../../../../../docs/src/features/scan-rows.md))
//!
//! A scan is answered in rows unless it asks for partitions: the page's partitions are read as
//! the walk handed them out, each row held to the scan's filter and built as its projection, and
//! the rows that pass written as a get's answer, [`GetRows`], in chunks of about a step's bytes,
//! each a root of its own behind a [`ChunkHead`]. A whole row whose archive the page already
//! holds is written from where it lies ([`RowRef`]), field by field, never materialized; a
//! projection is built from its row's archive, only the fields it names read.
//!
//! # Invariants
//!
//! **A chunk is drawn from the scan budget before it is made**, by what its rows hold in the
//! partitions they came from, and what it drew past what it came to is given back.
//!
//! **The page's steps are taken for every row read, kept or not, and after every chunk**, so a
//! page's rows never hold its shard's loop for more than a step's bytes of them, and a row held to
//! a filter offers the core up after it, since a filter's cost is not in a row's bytes
//! ([Resolved #382](../../../../../docs/src/appendix/resolved/dropped-rows-stepped.md)).
//!
//! **A row a filter drops is read and never handed out, and counted as read.** A partition whose
//! every row was dropped is in no chunk.

use std::sync::Arc;

use rkyv::rancor::Strategy;
use rkyv::util::AlignedVec;
use rkyv::Archive;

use super::WalkedPartition;
use crate::server::budget::{Budget, Permit, Shed, DRAW_WAIT};
use crate::server::steps::{Steps, STEP};
use crate::server::ServerError;
use crate::shared::partitions::{ArchivedPartition, PartitionedRow};
use crate::shared::protocol::scan::{padding_of, ChunkHead, ChunkKind, CHUNK_HEAD_LEN};
use crate::shared::queries::ScanSpec;
use crate::shared::responses::{GetRows, RowGroup};
use crate::shared::row_ref::RowRef;
use crate::shared::traits::{ShoalProjection, ShoalTableSupport};

/// A page's rows being written into its answer: what the scan budget shed, if a chunk found no
/// room in it, or why a partition could not be written
pub type Encoding<'a> = futures::future::LocalBoxFuture<'a, Result<Result<(), Shed>, ServerError>>;

/// The zero bytes a chunk's root is padded with, as many as any root needs
static PADDING: [u8; 16] = [0u8; 16];

/// A page's answer in rows: each chunk's head and root, and what the chunks drew
#[derive(Debug, Default)]
pub struct RowsBody {
    /// Each chunk's head, encoded
    pub(super) heads: Vec<[u8; CHUNK_HEAD_LEN]>,
    /// Each chunk's root, a get's answer of some rows
    pub(super) roots: Vec<AlignedVec>,
    /// The body's bytes, heads and padding included
    pub(super) len: u64,
    /// The rows it hands out
    pub(super) rows: u64,
    /// The distinct partitions its rows came from
    pub(super) partitions: u32,
    /// The last partition a row of it came from
    pub(super) last: Option<u64>,
    /// The rows read to make it, before the filter
    pub(super) rows_read: u64,
    /// The partitions read to make it, those the filter left nothing of among them
    pub(super) partitions_read: u32,
    /// The last partition read
    pub(super) last_read: Option<u64>,
    /// What its chunks drew from the scan budget, given back when it is dropped
    pub(super) drawn: Vec<Permit>,
    /// The bytes of work its page's steps were told of while it was made
    pub(super) stepped: u64,
    /// Where it stood at the last partition it holds whole, which a page shed part way is cut
    /// back to ([item 389](../../../../../docs/src/appendix/resolved/rows-page-shed-answers-what-it-covered.md))
    whole: Whole,
}

/// Where a body stood once every row of every partition so far was in its chunks
#[derive(Debug, Default, Clone, Copy)]
struct Whole {
    /// Its chunks then
    chunks: usize,
    /// Its draws then
    drawn: usize,
    /// Its bytes then
    len: u64,
    /// The rows it handed out then
    rows: u64,
    /// The distinct partitions its rows came from then
    partitions: u32,
    /// The last partition a row of it came from then
    last: Option<u64>,
    /// The last partition of the tablet being written that it held whole then, none at the
    /// tablet's start
    key: Option<u64>,
}

impl RowsBody {
    /// The body's bytes, heads and padding included: the length an answer declares
    #[must_use]
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether the body holds no chunk
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.heads.is_empty()
    }

    /// How many chunks the body holds
    #[must_use]
    pub fn chunks(&self) -> u32 {
        // a page's chunks are held far below what a count can name
        u32::try_from(self.heads.len()).unwrap_or(u32::MAX)
    }

    /// The rows it hands out
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows
    }

    /// The distinct partitions its rows came from
    #[must_use]
    pub fn partitions(&self) -> u32 {
        self.partitions
    }

    /// The rows read to make it, before the filter
    #[must_use]
    pub fn rows_read(&self) -> u64 {
        self.rows_read
    }

    /// The partitions read to make it, those the filter left nothing of among them
    #[must_use]
    pub fn partitions_read(&self) -> u32 {
        self.partitions_read
    }

    /// The bytes of work its page's steps were told of while it was made: what its rows held where
    /// they were read, kept or not, and what its chunks came to
    #[must_use]
    pub fn stepped(&self) -> u64 {
        self.stepped
    }

    /// What the body's chunks drew from the scan budget
    #[must_use]
    pub fn drawn(&self) -> u64 {
        self.drawn.iter().map(Permit::bytes).sum()
    }

    /// The body's bytes in order, each chunk its head, its root and its padding, nothing copied
    pub fn parts(&self) -> impl Iterator<Item = &[u8]> {
        self.heads.iter().zip(&self.roots).flat_map(|(head, root)| {
            [head.as_slice(), root.as_slice(), &PADDING[..padding_of(root.len())]]
        })
    }

    /// The body as the range a connection's writer streams, holding what its chunks drew and the
    /// page's place among its connection's pages until its last frame is written or it is dropped
    /// ([F144](../../../../../docs/src/features/scan-pages-on-the-wire.md),
    /// [item 380](../../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    ///
    /// # Arguments
    ///
    /// * `owed` - The page's place among its connection's owed pages, for a client's page
    /// * `held_by` - Its principal's count of what its unwritten answers hold, for a client's page
    ///   ([F148](../../../../../docs/src/features/scan-shares.md))
    #[must_use]
    pub fn into_range(
        self,
        owed: Option<Arc<crate::server::scans::OwedPage>>,
        held_by: Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> crate::server::objects::RangeParts {
        let held = super::body::AnswerHolds::of(self.drawn, owed, held_by);
        super::body::range_of(self.heads.into_iter().zip(self.roots), held)
    }

    /// Mark the body as it stands as holding every row of every partition so far
    ///
    /// # Arguments
    ///
    /// * `key` - The last partition of the tablet being written it holds whole, none at its start
    pub(super) fn mark_whole(&mut self, key: Option<u64>) {
        self.whole = Whole {
            chunks: self.heads.len(),
            drawn: self.drawn.len(),
            len: self.len,
            rows: self.rows,
            partitions: self.partitions,
            last: self.last,
            key,
        };
    }

    /// Cut the body back to the last partition it holds whole, its later chunks dropped and what they
    /// drew given back at once, and say which partition of the tablet being written that was
    ///
    /// A page whose chunk the scan budget sheds part way answers with what it covered, as far as
    /// its body holds every row of each partition, rather than being refused whole
    /// ([item 389](../../../../../docs/src/appendix/resolved/rows-page-shed-answers-what-it-covered.md)).
    /// Returns none when the tablet being written had no partition whole.
    pub fn cut_to_whole(&mut self) -> Option<u64> {
        let whole = self.whole;
        // the chunks past it go, and their draws with them
        self.heads.truncate(whole.chunks);
        self.roots.truncate(whole.chunks);
        self.drawn.truncate(whole.drawn);
        self.len = whole.len;
        self.rows = whole.rows;
        self.partitions = whole.partitions;
        self.last = whole.last;
        whole.key
    }

    /// The body copied into one buffer aligned as a client's is, for a reader in this process
    #[must_use]
    pub fn to_aligned(&self) -> AlignedVec {
        let mut body = AlignedVec::with_capacity(usize::try_from(self.len).unwrap_or(0));
        for part in self.parts() {
            body.extend_from_slice(part);
        }
        body
    }
}

/// A row a chunk will hand out: where it lies in its partition's archive, or built from it
enum Found<'a, P: Archive> {
    /// The whole row, written from where it lies
    Archived(&'a <P as Archive>::Archived),
    /// A projection built from its row, at its place in the chunk's scratch
    Built(usize),
}

/// The chunk being gathered: its rows, the partitions they came from, and what they hold
struct Gathering<'a, P: Archive> {
    /// The rows, in order
    found: Vec<Found<'a, P>>,
    /// The projections built for it
    scratch: Vec<P>,
    /// The partitions its rows came from, in order
    groups: Vec<RowGroup>,
    /// About the bytes its rows hold where they lie
    bytes: u64,
}

impl<P: Archive> Gathering<'_, P> {
    /// A chunk of no rows yet
    fn new() -> Self {
        Gathering {
            found: Vec::new(),
            scratch: Vec::new(),
            groups: Vec::new(),
            bytes: 0,
        }
    }
}

/// Write some of a page's partitions into its answer in rows: every live row held to the scan's
/// filter, built as its projection, and gathered into chunks of about a step's bytes
///
/// Returns what the scan budget shed, if a chunk found no room in it.
///
/// # Arguments
///
/// * `spec` - What the scan asks of each row
/// * `partitions` - The partitions, as the walk handed them out, in key order
/// * `open` - Whether the page stopped inside the last of them, which then ends no chunk
/// * `body` - The page's answer so far
/// * `budget` - The node's scan budget
/// * `steps` - The page's steps, taken after every chunk
/// * `given_up` - Whether the page's waiter gave it up, so a draw waiting for room stops
///
/// # Errors
///
/// Fails if a partition does not validate, or a chunk cannot be serialized.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn encode<R, P>(
    spec: &ScanSpec<R>,
    partitions: &[WalkedPartition],
    open: bool,
    body: &mut RowsBody,
    budget: &Arc<Budget>,
    steps: &mut Steps,
    given_up: &dyn Fn() -> bool,
) -> Result<Result<(), Shed>, ServerError>
where
    R: ShoalTableSupport + PartitionedRow,
    P: ShoalProjection<Row = R>,
    for<'r, 'a> GetRows<RowRef<'r, P>>: rkyv::Serialize<
        Strategy<
            rkyv::ser::Serializer<AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, rkyv::ser::sharing::Share>,
            rkyv::rancor::Error,
        >,
    >,
{
    // a partition that does not validate is named by its key
    let named = |key: u64, error: rkyv::rancor::Error| {
        ServerError::GlommioGeneric(format!("walked partition {key:016x} does not validate as rows: {error}"))
    };
    let filter = spec.filters.as_ref();
    let mut chunk = Gathering::<P>::new();
    let last_partition = partitions.len().saturating_sub(1);
    // every partition before this tablet's is whole in the body, which a shed is cut back to (item 389)
    body.mark_whole(None);
    for (at, partition) in partitions.iter().enumerate() {
        let key = partition.key;
        if body.last_read != Some(key) {
            body.partitions_read += 1;
            body.last_read = Some(key);
        }
        let pieces = 1 + partition.more.len();
        for (index, piece) in partition.pieces().enumerate() {
            // the piece as its table's archived partition, validated where it lies
            let archived = rkyv::access::<R::Partition, rkyv::rancor::Error>(piece).map_err(|error| named(key, error))?;
            // about what one of its rows holds, which a chunk is filled by
            let live = archived.live_values().count().max(1) as u64;
            let each = (piece.len() as u64 / live).max(1);
            for row in archived.live_values() {
                body.rows_read += 1;
                // every row read is a step's work, kept or not: a filter that keeps little never
                // holds its shard for the rows it drops (Resolved #382)
                body.stepped += each;
                // truncation cannot happen: a row's share of its piece is no more than the piece
                #[allow(clippy::cast_possible_truncation)]
                steps.take(each as usize).await;
                // a row the filter drops is read and never handed out
                if let Some(filter) = filter {
                    let kept = R::is_filtered_archived(filter, row);
                    // what holding a row to a filter cost is not in the row's bytes, so the core
                    // is offered up after each
                    steps.offer().await;
                    if !kept {
                        continue;
                    }
                }
                // the whole row from where it lies, or its projection built from it
                match P::ARCHIVED_IDENTITY {
                    Some(identity) => chunk.found.push(Found::Archived(identity(row))),
                    None => {
                        chunk.scratch.push(P::from_archived(row));
                        chunk.found.push(Found::Built(chunk.scratch.len() - 1));
                    }
                }
                match chunk.groups.last_mut() {
                    Some(group) if group.partition == key => group.len += 1,
                    _ => chunk.groups.push(RowGroup { partition: key, len: 1 }),
                }
                chunk.bytes += each;
                // a step's bytes of rows are a chunk, which ends inside this partition
                if chunk.bytes >= STEP as u64 {
                    let full = std::mem::replace(&mut chunk, Gathering::new());
                    if let Err(shed) = flush(full, None, body, budget, steps, given_up).await? {
                        return Ok(Err(shed));
                    }
                }
            }
            // a chunk that reached a step's bytes at a partition's end ends that partition, unless
            // the page stopped inside it
            let ended = index + 1 == pieces && !(open && at == last_partition);
            if ended && chunk.bytes >= STEP as u64 {
                let full = std::mem::replace(&mut chunk, Gathering::new());
                if let Err(shed) = flush(full, Some(key), body, budget, steps, given_up).await? {
                    return Ok(Err(shed));
                }
            }
        }
        // a partition every row of which is in a chunk, none waiting, is whole in the body: one
        // whose last chunk ended at its end, or whose every row the filter dropped (item 389)
        if chunk.found.is_empty() && !(open && at == last_partition) {
            body.mark_whole(Some(key));
        }
    }
    // what is left is the last chunk, which ends its last partition unless the page stopped inside it
    let through = chunk.groups.last().map(|group| group.partition).filter(|_| !open);
    Ok(flush(chunk, through, body, budget, steps, given_up).await?)
}

/// Write a gathered chunk into the page's answer: drawn, serialized, its head made, a step taken
///
/// # Arguments
///
/// * `chunk` - The chunk's rows
/// * `through` - The key the chunk ends, if it ends one
/// * `body` - The page's answer so far
/// * `budget` - The node's scan budget
/// * `steps` - The page's steps
/// * `given_up` - Whether the page's waiter gave it up
async fn flush<P>(
    chunk: Gathering<'_, P>,
    through: Option<u64>,
    body: &mut RowsBody,
    budget: &Arc<Budget>,
    steps: &mut Steps,
    given_up: &dyn Fn() -> bool,
) -> Result<Result<(), Shed>, ServerError>
where
    P: ShoalProjection,
    for<'r, 'a> GetRows<RowRef<'r, P>>: rkyv::Serialize<
        Strategy<
            rkyv::ser::Serializer<AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, rkyv::ser::sharing::Share>,
            rkyv::rancor::Error,
        >,
    >,
{
    // a chunk of no rows is no chunk
    if chunk.found.is_empty() {
        return Ok(Ok(()));
    }
    // drawn before it is made, by what its rows hold where they lie and room for its own shape
    let room = chunk.bytes + chunk.bytes / 4 + 4096;
    // a draw a test sheds, as a budget with no room within its wait would (item 389)
    if crate::server::faults::row_chunk_shed() {
        return Ok(Err(Shed {
            needed: room,
            limit: budget.limit(),
        }));
    }
    let permit = match budget.draw_until(room, DRAW_WAIT, given_up).await {
        Ok(permit) => permit,
        Err(shed) => return Ok(Err(shed)),
    };
    // a get's answer of rows that are still where their partitions hold them
    let rows: Vec<RowRef<'_, P>> = chunk
        .found
        .iter()
        .map(|found| match found {
            Found::Archived(archived) => RowRef::archived(*archived),
            Found::Built(at) => RowRef::new(&chunk.scratch[*at]),
        })
        .collect();
    let count = rows.len();
    let got = GetRows {
        rows,
        groups: chunk.groups.clone(),
    };
    let root = rkyv::to_bytes::<rkyv::rancor::Error>(&got)
        .map_err(|error| ServerError::GlommioGeneric(format!("a scan's rows could not be serialized: {error}")))?;
    drop(got);
    // placed into the body as a chunk of rows
    let placed = Chunk {
        root,
        count,
        groups: &chunk.groups,
        through,
        kind: ChunkKind::Rows,
    };
    body.place(placed, permit, budget, steps, given_up).await
}

/// What a chunk of a root's bytes holds of the scan budget once it is in a page's body: its root, its head, and
/// its padding at most, which a chunk drawn by it before it is made draws once
/// ([item 455](../../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
///
/// # Arguments
///
/// * `root` - The bytes its root comes to
pub(super) fn held_bytes(root: u64) -> u64 {
    root + CHUNK_HEAD_LEN as u64 + 16
}

/// A chunk made and about to be placed into a page's body: its root, and what its head says of it
pub(super) struct Chunk<'a> {
    /// Its root, serialized
    pub root: AlignedVec,
    /// The rows in it
    pub count: usize,
    /// The partitions its rows came from, in order
    pub groups: &'a [RowGroup],
    /// The key it ends, if it ends one
    pub through: Option<u64>,
    /// What its root holds
    pub kind: ChunkKind,
}

impl RowsBody {
    /// Place a chunk into the body: what it came to past its draw drawn, or its draw cut to what it
    /// came to, its head made, its partitions counted once each and a step taken for it
    ///
    /// Returns what the scan budget shed, if the chunk came to more than its draw and found no room.
    ///
    /// # Arguments
    ///
    /// * `chunk` - The chunk
    /// * `permit` - What its draw before it was made came to
    /// * `budget` - The node's scan budget
    /// * `steps` - The page's steps
    /// * `given_up` - Whether the page's waiter gave it up
    ///
    /// # Errors
    ///
    /// Fails if the chunk's root is past what a chunk can hold.
    pub(super) async fn place(
        &mut self,
        chunk: Chunk<'_>,
        mut permit: Permit,
        budget: &Arc<Budget>,
        steps: &mut Steps,
        given_up: &dyn Fn() -> bool,
    ) -> Result<Result<(), Shed>, ServerError> {
        let Chunk {
            root,
            count,
            groups,
            through,
            kind,
        } = chunk;
        // what it drew past what it came to goes back, and what it came to past its draw is drawn
        let held = held_bytes(root.len() as u64);
        let mut more = None;
        if held > permit.bytes() {
            match budget.draw_until(held - permit.bytes(), DRAW_WAIT, given_up).await {
                Ok(extra) => more = Some(extra),
                Err(shed) => return Ok(Err(shed)),
            }
        } else {
            permit.shrink_to(held);
        }
        let length = u32::try_from(root.len())
            .map_err(|_| ServerError::GlommioGeneric("a scan's chunk is past what a chunk can hold".into()))?;
        let head = ChunkHead {
            kind,
            ..ChunkHead::rows(length, u32::try_from(count).unwrap_or(u32::MAX), through)
        };
        // the partitions it hands rows of, one that goes on from the chunk before counted once
        for group in groups {
            if self.last != Some(group.partition) {
                self.partitions += 1;
                self.last = Some(group.partition);
            }
        }
        self.len += CHUNK_HEAD_LEN as u64 + head.padded();
        self.rows += count as u64;
        self.heads.push(head.encode());
        self.drawn.push(permit);
        self.drawn.extend(more);
        let made = root.len();
        self.roots.push(root);
        // the chunk's work counted into a step, which a scan's page yields at
        self.stepped += made as u64;
        steps.take(made).await;
        Ok(Ok(()))
    }
}
