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
//!
//! **A shed chunk cuts the body back to the last partition its placed chunks ended, wherever it ended**
//! ([O183](../../../../../docs/src/appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs)).
//! A partition that ended at a chunk's end marks the body whole there. One that ended inside a placed chunk is cut
//! back to by making that chunk again from the rows the encoder still holds, up to the partition's end and under the
//! chunk's own draws, never a draw of its own; one that ended inside the shed chunk is in no chunk placed, and the
//! mark before it is cut back to.
//!
//! **A chunk's rows are copied once, into its root**
//! ([O177](../../../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)).
//! Its root is serialized from what it gathered where it lies ([`RowsRef`]), into a buffer reserved at the root's
//! size in line, and the vectors it gathered into are emptied and gathered into again by the next chunk.
//!
//! **A chunk's root is written into room its shard's thread keeps, and given back to it from whichever thread drops
//! it** ([O230](../../../../../docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps)).
//! A page's answer is written and dropped by its connection's shard, most often another thread, after a wait a scan
//! paced to its link makes past the allocator's purge delay; a root kept in use between pages leaves nothing of it
//! empty for a purge to find ([`KeptRoot`]). Its room is reserved at what its rows hold, out of line too, so a full
//! chunk's root is written into a kept step's buffer and never grown ([`Gathering::root_room`]).

use std::sync::Arc;

use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::{Fallible, Source, Strategy};
use rkyv::ser::{Allocator, Writer};
use rkyv::util::AlignedVec;
use rkyv::vec::{ArchivedVec, VecResolver};
use rkyv::{Archive, Place, Serialize};

use super::kept_roots::KeptRoot;
use super::spec::HeldSpec;
use super::{WalkedKind, WalkedPartition};
use crate::server::budget::{Budget, Permit, Shed, DRAW_WAIT};
use crate::server::faults::{self, PollPart};
use crate::server::step_clock::enter_poll_part;
use crate::server::steps::{Steps, STEP};
use crate::server::ServerError;
use crate::shared::levels::LatencyLevel;
use crate::shared::partitions::{ArchivedPartition, PartitionValidator, PartitionedRow};
use crate::shared::protocol::scan::{padding_of, ChunkHead, ChunkKind, CHUNK_HEAD_LEN};
use crate::shared::rearchive::Rearchive;
use crate::shared::responses::{ArchivedGetRows, ArchivedRowGroup, RowGroup};
use crate::shared::row_ref::RowRef;
use crate::shared::traits::{ShoalProjection, ShoalTableSupport};

/// The serializer a chunk's root is written by: rkyv's own, into a buffer aligned as a client's is
pub type RootSerializer<'a> = Strategy<
    rkyv::ser::Serializer<AlignedVec, rkyv::ser::allocator::ArenaHandle<'a>, rkyv::ser::sharing::Share>,
    rkyv::rancor::Error,
>;

/// A page's rows being written into its answer: what the scan budget shed, if a chunk found no
/// room in it, or why a partition could not be written
pub type Encoding<'a> = futures::future::LocalBoxFuture<'a, Result<Result<(), Shed>, ServerError>>;

/// The zero bytes a chunk's root is padded with, as many as any root needs
static PADDING: [u8; 16] = [0u8; 16];

/// A page's answer in rows: each chunk's head and root, and what the chunks drew
#[derive(Debug)]
pub struct RowsBody {
    /// The latency level of its page, which its chunks' draws wait their turn at
    /// ([F178](../../../../../docs/src/features/latency-levels-places-and-budget.md))
    pub(super) level: LatencyLevel,
    /// Each chunk's head, encoded
    pub(super) heads: Vec<[u8; CHUNK_HEAD_LEN]>,
    /// Each chunk's root, a get's answer of some rows, in room its shard's thread keeps (O230)
    pub(super) roots: Vec<KeptRoot>,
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
    /// A partition that ended inside one of its chunks since its last whole mark, which a page shed part way is cut
    /// back to by making that chunk again up to the partition's end
    /// ([O183](../../../../../docs/src/appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs))
    inside: Option<Inside>,
}

/// A partition that ended inside a chunk a body holds, later than the body's last whole mark
#[derive(Debug, Clone, Copy)]
struct Inside {
    /// The body as it stood before that chunk, which need hold no partition whole, with the partition that ended
    /// inside the chunk as its key
    before: Whole,
    /// How many of the body's draws hold the chunk
    permits: usize,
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
    /// An empty answer of a page read at a latency level, whose chunks' draws wait their turn at it
    /// ([F178](../../../../../docs/src/features/latency-levels-places-and-budget.md))
    ///
    /// # Arguments
    ///
    /// * `level` - The page's latency level
    #[must_use]
    pub fn at(level: LatencyLevel) -> Self {
        // nothing placed, drawn or read yet
        RowsBody {
            level,
            heads: Vec::new(),
            roots: Vec::new(),
            len: 0,
            rows: 0,
            partitions: 0,
            last: None,
            rows_read: 0,
            partitions_read: 0,
            last_read: None,
            drawn: Vec::new(),
            stepped: 0,
            whole: Whole::default(),
            inside: None,
        }
    }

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
        // every head and padding laid out for the roots' lengths, then each root moved in whole
        // ([O175](../../../../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part))
        let gaps = super::body::gaps_of(&self.heads, self.roots.iter().map(KeptRoot::len));
        // each root shared with the range whole, so whichever thread drops the range gives its room back to the
        // thread that kept it (O230)
        let roots = self
            .roots
            .into_iter()
            .map(|root| crate::shared::protocol::peer::chunk::ChunkBytes::Shared(bytes::Bytes::from_owner(root)));
        super::body::range_of(gaps, self.heads.len(), roots, held)
    }

    /// Push a chunk of a page's groups behind its head
    /// ([F191](../../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// # Arguments
    ///
    /// * `head` - Its head
    /// * `root` - Its root
    pub(super) fn push_groups(&mut self, head: &ChunkHead, root: AlignedVec) {
        // no row and no partition is handed out, so only its bytes are counted
        self.len += CHUNK_HEAD_LEN as u64 + head.padded();
        self.heads.push(head.encode());
        // made apart from the room its thread keeps, so it is freed as any buffer is (O230)
        self.roots.push(KeptRoot::from(root));
    }

    /// Hold some draws until the body is written or dropped (F191)
    ///
    /// # Arguments
    ///
    /// * `drawn` - The draws
    pub(crate) fn hold(&mut self, drawn: Vec<Permit>) {
        self.drawn.extend(drawn);
    }

    /// Where the body stands now
    ///
    /// # Arguments
    ///
    /// * `key` - The last partition of the tablet being written it holds whole, none at its start
    fn state(&self, key: Option<u64>) -> Whole {
        Whole {
            chunks: self.heads.len(),
            drawn: self.drawn.len(),
            len: self.len,
            rows: self.rows,
            partitions: self.partitions,
            last: self.last,
            key,
        }
    }

    /// Mark the body as it stands as holding every row of every partition so far
    ///
    /// # Arguments
    ///
    /// * `key` - The last partition of the tablet being written it holds whole, none at its start
    pub(super) fn mark_whole(&mut self, key: Option<u64>) {
        self.whole = self.state(key);
        // a mark at the body's end is later than any inside a chunk
        self.inside = None;
    }

    /// Mark a partition that ended inside the chunk just placed, which a shed is cut back to by making that chunk
    /// again up to the partition's end
    /// ([O183](../../../../../docs/src/appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs))
    ///
    /// # Arguments
    ///
    /// * `before` - The body as it stood before the chunk
    /// * `key` - The partition that ended inside it
    fn mark_inside(&mut self, before: Whole, key: u64) {
        self.inside = Some(Inside {
            before: Whole { key: Some(key), ..before },
            permits: self.drawn.len() - before.drawn,
        });
    }

    /// Put the body back as it stood at a mark, the chunks past it dropped and their draws given back at once
    ///
    /// # Arguments
    ///
    /// * `to` - Where it stood
    fn restore(&mut self, to: Whole) {
        // the chunks past it go, and their draws with them
        self.heads.truncate(to.chunks);
        self.roots.truncate(to.chunks);
        self.drawn.truncate(to.drawn);
        self.len = to.len;
        self.rows = to.rows;
        self.partitions = to.partitions;
        self.last = to.last;
    }

    /// Cut the body back to the last partition it holds whole, its later chunks dropped and what they
    /// drew given back at once, and say which partition of the tablet being written that was
    ///
    /// A page whose chunk the scan budget sheds part way answers with what it covered, as far as
    /// its body holds every row of each partition, rather than being refused whole
    /// ([item 389](../../../../../docs/src/appendix/resolved/rows-page-shed-answers-what-it-covered.md)).
    /// A partition that ended inside a chunk is held whole only once its encoder has made that chunk again up to
    /// its end ([`RowsBody::cut_inside`]).
    /// Returns none when the tablet being written had no partition whole.
    pub fn cut_to_whole(&mut self) -> Option<u64> {
        let whole = self.whole;
        // a partition that ended inside a chunk is not cut back to here, which has no rows to make it again from
        self.inside = None;
        // the chunks past it go, and their draws with them
        self.restore(whole);
        whole.key
    }

    /// Cut the body back to the partition that ended inside one of its chunks since its last whole mark, that chunk
    /// made again up to the partition's end and held by what it drew, every chunk after it dropped and what they drew
    /// given back at once, and mark the body whole there
    ///
    /// A shed page then gives up only the rows past the last partition its placed chunks ended, however few chunks
    /// ended at a partition's end
    /// ([O183](../../../../../docs/src/appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs)).
    /// Returns whether it cut the body: not when no partition ended inside a chunk since its last whole mark, nor
    /// when the chunk made again comes to more than it drew, which [`RowsBody::cut_to_whole`] then cuts back past.
    ///
    /// # Arguments
    ///
    /// * `chunk` - The chunk made again, its rows up to the partition's end
    pub(super) fn cut_inside(&mut self, chunk: Chunk<'_>) -> bool {
        // a partition that ended inside a chunk since the last whole mark
        let Some(inside) = self.inside else {
            return false;
        };
        let before = inside.before;
        let draws = before.drawn..before.drawn + inside.permits;
        // held by what the chunk drew whole, never by a draw of its own: the budget just shed one
        let held = held_bytes(chunk.root.len() as u64);
        let Some(drew) = self.drawn.get(draws.clone()).map(|drawn| drawn.iter().map(Permit::bytes).sum::<u64>()) else {
            return false;
        };
        if held > drew {
            return false;
        }
        let Ok(head) = Self::head_of(&chunk) else {
            return false;
        };
        self.inside = None;
        // the chunk's draws kept, and the body back as it stood before it, every later chunk's draws given back
        let mut permits: Vec<Permit> = self.drawn.drain(draws).collect();
        self.restore(before);
        // what its draws held past what it now comes to given back
        let mut keep = held;
        for permit in &mut permits {
            permit.shrink_to(keep);
            keep -= permit.bytes();
        }
        permits.retain(|permit| permit.bytes() > 0);
        // placed where it was, and the body whole at the partition's end
        self.push(head, chunk, permits);
        self.mark_whole(before.key);
        true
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
    /// Where the last partition that ended inside it ended, which a page shed after it is placed is cut back to (O183)
    whole: Option<Mark>,
}

/// Where a partition ended inside a chunk being gathered
#[derive(Debug, Clone, Copy)]
struct Mark {
    /// The chunk's rows up to there
    rows: usize,
    /// The chunk's groups up to there, which cover exactly those rows: a partition that ended gains no row
    groups: usize,
    /// The partition
    key: u64,
}

impl<'a, P: Archive> Gathering<'a, P> {
    /// A chunk of no rows yet
    fn new() -> Self {
        Gathering {
            found: Vec::new(),
            scratch: Vec::new(),
            groups: Vec::new(),
            bytes: 0,
            whole: None,
        }
    }

    /// A chunk of no rows yet, in the vectors a chunk done with left behind if there are any, so a page's
    /// chunks after its first gather asking the allocator for nothing
    /// ([O177](../../../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page))
    ///
    /// # Arguments
    ///
    /// * `spare` - The vectors a chunk done with left behind, emptied
    fn take(spare: &mut Option<Self>) -> Self {
        spare.take().unwrap_or_else(Self::new)
    }

    /// Empty a chunk done with and leave its vectors for the next chunk to gather into, unless one is
    /// left there already
    ///
    /// # Arguments
    ///
    /// * `spare` - Where the next chunk takes its vectors from
    fn recycle(mut self, spare: &mut Option<Self>) {
        // its rows and the projections built for them let go, its vectors kept
        self.found.clear();
        self.scratch.clear();
        self.groups.clear();
        self.bytes = 0;
        self.whole = None;
        // one chunk's vectors are enough to gather the next into
        if spare.is_none() {
            *spare = Some(self);
        }
    }

    /// Keep only its rows up to a partition's end, and the projections they name
    ///
    /// # Arguments
    ///
    /// * `mark` - Where the partition ended
    fn keep_to(&mut self, mark: Mark) {
        // its rows and groups up to there
        self.found.truncate(mark.rows);
        self.groups.truncate(mark.groups);
        // a row's projection was built in the order of its rows, so those kept name the first of them
        let built = self.found.iter().filter(|found| matches!(found, Found::Built(_))).count();
        self.scratch.truncate(built);
        self.whole = None;
    }
}

impl<'a, P: Rearchive> Gathering<'a, P> {
    /// A row as a get's answer hands it out, still where its partition holds it or built in the chunk's scratch
    ///
    /// # Arguments
    ///
    /// * `found` - The row, one of the chunk's
    fn row(&self, found: &Found<'a, P>) -> RowRef<'_, P> {
        match found {
            Found::Archived(archived) => RowRef::archived(*archived),
            Found::Built(at) => RowRef::new(&self.scratch[*at]),
        }
    }

    /// The bytes its root comes to in line, the most padding between its parts included: its rows' archived
    /// shapes, its groups' and the answer's own
    ///
    /// A root is never less than this less the padding, so a buffer reserved at it is never more than the root
    /// comes to by more than that padding; a root whose rows hold nothing out of line comes to no more than it.
    fn inline_bytes(&self) -> usize {
        // the most padding before its rows' shapes, before its groups' and before the answer's own
        let padding = align_of::<P::Archived>() + align_of::<ArchivedRowGroup>() + align_of::<ArchivedGetRows<P>>() - 3;
        self.found.len() * size_of::<P::Archived>()
            + self.groups.len() * size_of::<ArchivedRowGroup>()
            + size_of::<ArchivedGetRows<P>>()
            + padding
    }

    /// The room its root is reserved at: its size in line, or what its rows hold where they lie up to a step's bytes
    /// where that is more (O230)
    ///
    /// A root of rows that hold nothing out of line comes to no more than its size in line. Rows that hold their
    /// bytes out of line, a string or a vector, come to about what they hold where they lie, which a chunk counts
    /// as it gathers them; a root reserved at its size in line alone was grown, a doubling at a time, to the
    /// power of two past it. A chunk's rows hold a step's bytes when it is full, so its room is capped there, the
    /// largest a thread keeps: a full chunk's root takes a kept step's buffer, and one that comes to more is grown
    /// once and freed where it is dropped.
    fn root_room(&self) -> usize {
        // what its rows hold where they lie, no more than a step's bytes, and never less than its size in line
        let held = usize::try_from(self.bytes).unwrap_or(usize::MAX).min(STEP);
        self.inline_bytes().max(held)
    }

    /// Serialize the chunk as its root, a get's answer of its rows, from where they lie and into room reserved at
    /// least at the root's size in line
    /// ([O177](../../../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)),
    /// room its thread kept from a root before it where there is any
    /// ([O230](../../../../../docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps))
    ///
    /// # Errors
    ///
    /// Fails if a row cannot be serialized.
    fn serialize(&self) -> Result<KeptRoot, rkyv::rancor::Error>
    where
        for<'b> P: Serialize<RootSerializer<'b>>,
    {
        // the room reserved before anything is written, at what its rows hold, so a root is grown only past a
        // step's bytes, and taken from its thread's kept room where it can be
        let reserved = KeptRoot::with_room(self.root_room());
        reserved.write(|buffer| rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(&RowsRef { chunk: self }, buffer))
    }
}

/// A chunk's root as it archives: a get's answer of its rows, each still where its partition holds it or built
/// in the chunk's scratch, and of its groups, both borrowed from the chunk being gathered and never gathered again
/// into vectors of their own
/// ([O177](../../../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page))
///
/// It writes a `GetRows`'s fields in their order, its rows and then its groups, as rkyv's derive of it does, so its
/// bytes are an owned answer's, as `ordered.rs`'s `ChunkRef` does for an ordered page's entries
/// ([item 461](../../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md)).
struct RowsRef<'c, 'a, P: Archive> {
    /// The chunk being gathered
    chunk: &'c Gathering<'a, P>,
}

impl<P: Rearchive> Archive for RowsRef<'_, '_, P> {
    type Archived = ArchivedGetRows<P>;
    /// Where its rows and its groups were written
    type Resolver = (VecResolver, VecResolver);

    /// Write the root: its rows' and its groups' relative pointers and lengths
    ///
    /// # Arguments
    ///
    /// * `resolver` - Where its rows and groups were written
    /// * `out` - Where the root belongs
    fn resolve(&self, resolver: Self::Resolver, out: Place<Self::Archived>) {
        rkyv::munge::munge!(let ArchivedGetRows { rows, groups } = out);
        ArchivedVec::resolve_from_len(self.chunk.found.len(), resolver.0, rows);
        ArchivedVec::resolve_from_len(self.chunk.groups.len(), resolver.1, groups);
    }
}

impl<P, S> Serialize<S> for RowsRef<'_, '_, P>
where
    P: Rearchive + Serialize<S>,
    S: Fallible + Allocator + Writer + ?Sized,
    S::Error: Source,
{
    /// Write every row of the chunk from where it lies, each as the row itself would write it, and then its groups,
    /// as an owned answer's are written
    ///
    /// # Arguments
    ///
    /// * `serializer` - Where they go
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        let chunk = self.chunk;
        // each row borrowed where it lies, never gathered into a vector of rows of its own
        let rows = ArchivedVec::serialize_from_iter::<RowRef<'_, P>, _, _>(
            chunk.found.iter().map(|found| chunk.row(found)),
            serializer,
        )?;
        // and the groups as the chunk holds them, never copied
        let groups = ArchivedVec::serialize_from_slice(&chunk.groups, serializer)?;
        Ok((rows, groups))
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
    spec: &HeldSpec<R>,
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
    for<'b> P: Serialize<RootSerializer<'b>>,
    <P as Archive>::Archived: rkyv::Portable + for<'v> CheckBytes<PartitionValidator<'v>> + 'static,
{
    // a partition that does not validate is named by its key
    let named = |key: u64, error: rkyv::rancor::Error| {
        ServerError::GlommioGeneric(format!("walked partition {key:016x} does not validate as rows: {error}"))
    };
    // whether each row is held to a filter or a null test, asked once (F196)
    let filters = spec.filters_rows();
    let mut chunk = Gathering::<P>::new();
    // the chunk placed last that a partition ended inside, kept up to that end so a shed can make it again (O183)
    let mut marked: Option<Gathering<'_, P>> = None;
    // the vectors a chunk done with left behind, which the next chunk gathers into (O177)
    let mut spare: Option<Gathering<'_, P>> = None;
    let last_partition = partitions.len().saturating_sub(1);
    // every partition before this tablet's is whole in the body, which a shed is cut back to (item 389)
    body.mark_whole(None);
    for (at, partition) in partitions.iter().enumerate() {
        // the partition's rows read, for a test that records a long poll's parts (item 471)
        enter_poll_part(PollPart::Rows);
        let key = partition.key;
        if body.last_read != Some(key) {
            body.partitions_read += 1;
            body.last_read = Some(key);
        }
        // a row its encode step held to the filter on the loop: dropped there, read and handed out nothing,
        // or kept and built as its projection there, gathered as it lies
        // ([O188](../../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
        match partition.kind {
            WalkedKind::Partition => {}
            // its row read and dropped on the loop, counted into the page's steps by its size as a row the
            // task reads and drops is, so the page offers its core up as it goes (Resolved #382)
            WalkedKind::Dropped { estimate } => {
                body.rows_read += u64::from(partition.rows);
                body.stepped += estimate;
                // truncation cannot happen: a row's count is far below a usize
                #[allow(clippy::cast_possible_truncation)]
                steps.take(estimate as usize).await;
            }
            WalkedKind::Projected { estimate } => {
                let archived = partition
                    .bytes
                    .archived::<<P as Archive>::Archived>()
                    .map_err(|error| named(key, error))?;
                body.rows_read += 1;
                // its row's size is its step's work, as a row the task projects is
                body.stepped += estimate;
                // truncation cannot happen: a row's count is far below a usize
                #[allow(clippy::cast_possible_truncation)]
                steps.take(estimate as usize).await;
                chunk.found.push(Found::Archived(archived));
                match chunk.groups.last_mut() {
                    Some(group) if group.partition == key => group.len += 1,
                    _ => chunk.groups.push(RowGroup { partition: key, len: 1 }),
                }
                // a chunk is filled by its rows' bytes, a projection's its own
                let each = (partition.bytes.len() as u64).max(1);
                chunk.bytes += each;
                // a step's bytes of rows are a chunk, as a row gathered from its partition ends one
                if chunk.bytes >= STEP as u64 {
                    let full = std::mem::replace(&mut chunk, Gathering::take(&mut spare));
                    let kept = (&mut marked, &mut spare);
                    if let Err(shed) = write_chunk(full, None, kept, body, budget, steps, given_up).await? {
                        return Ok(Err(shed));
                    }
                }
            }
        }
        let pieces = 1 + partition.more.len();
        // a row held to the filter on the loop has no partition's pieces to read (O188)
        let walked = if partition.kind == WalkedKind::Partition { pieces } else { 0 };
        for (index, piece) in partition.pieces().enumerate().take(walked) {
            // the piece's validation, its count and its rows each a part of a long poll a test records,
            // and a test may lengthen the task's poll at each piece (item 471)
            enter_poll_part(PollPart::Validate);
            faults::stretch_page_poll(faults::PagePoll::Task);
            // the piece as its table's archived partition where it lies: validated only if no look the
            // walk took at it kept that it was, as a copy it hands out or a piece a fold made
            // ([O173](../../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
            let archived = piece.archived::<R::Partition>().map_err(|error| named(key, error))?;
            // about what one of its rows holds, which a chunk is filled by
            enter_poll_part(PollPart::Count);
            let live = archived.live_values().count().max(1) as u64;
            let each = (piece.len() as u64 / live).max(1);
            enter_poll_part(PollPart::Rows);
            for row in archived.live_values() {
                body.rows_read += 1;
                // every row read is a step's work, kept or not: a filter that keeps little never
                // holds its shard for the rows it drops (Resolved #382)
                body.stepped += each;
                // truncation cannot happen: a row's share of its piece is no more than the piece
                #[allow(clippy::cast_possible_truncation)]
                steps.take(each as usize).await;
                // a row the filter drops is read and never handed out
                if filters {
                    let kept = spec.keeps_archived(row);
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
                    let full = std::mem::replace(&mut chunk, Gathering::take(&mut spare));
                    let kept = (&mut marked, &mut spare);
                    if let Err(shed) = write_chunk(full, None, kept, body, budget, steps, given_up).await? {
                        return Ok(Err(shed));
                    }
                }
            }
            // a chunk that reached a step's bytes at a partition's end ends that partition, unless
            // the page stopped inside it
            let ended = index + 1 == pieces && !(open && at == last_partition);
            if ended && chunk.bytes >= STEP as u64 {
                let full = std::mem::replace(&mut chunk, Gathering::take(&mut spare));
                let kept = (&mut marked, &mut spare);
                if let Err(shed) = write_chunk(full, Some(key), kept, body, budget, steps, given_up).await? {
                    return Ok(Err(shed));
                }
            }
        }
        // a partition the page did not stop inside ends here
        if !(open && at == last_partition) {
            if chunk.found.is_empty() {
                // every row of it is in a chunk, none waiting, so it is whole in the body: one whose last chunk
                // ended at its end, or whose every row the filter dropped (item 389)
                body.mark_whole(Some(key));
                // the chunk kept for a shed is done with, its vectors left for the next (O177)
                if let Some(done) = marked.take() {
                    done.recycle(&mut spare);
                }
            } else {
                // it ended inside the chunk being gathered, and is whole once that chunk is placed (O183)
                chunk.whole = Some(Mark {
                    rows: chunk.found.len(),
                    groups: chunk.groups.len(),
                    key,
                });
            }
        }
    }
    // what is left is the last chunk, which ends its last partition unless the page stopped inside it
    let through = chunk.groups.last().map(|group| group.partition).filter(|_| !open);
    write_chunk(chunk, through, (&mut marked, &mut spare), body, budget, steps, given_up).await
}

/// Write a gathered chunk into the page's answer and mark where a partition ended inside it, or, if the scan budget
/// sheds it, make the chunk placed last that a partition ended inside again up to that end, so the body is cut back
/// no further than it must
/// ([O183](../../../../../docs/src/appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs))
///
/// A chunk that ends where a partition did leaves the body whole there. One a partition ended inside is kept up to
/// that end, until a later mark or the page's end, and the body marked inside it.
///
/// # Arguments
///
/// * `chunk` - The chunk's rows
/// * `through` - The key the chunk ends, if it ends one
/// * `kept` - The chunk placed last that a partition ended inside, kept up to that end, and the vectors a chunk done
///   with left behind for the next to gather into (O177)
/// * `body` - The page's answer so far
/// * `budget` - The node's scan budget
/// * `steps` - The page's steps
/// * `given_up` - Whether the page's waiter gave it up
async fn write_chunk<'a, P>(
    mut chunk: Gathering<'a, P>,
    through: Option<u64>,
    kept: (&mut Option<Gathering<'a, P>>, &mut Option<Gathering<'a, P>>),
    body: &mut RowsBody,
    budget: &Arc<Budget>,
    steps: &mut Steps,
    given_up: &dyn Fn() -> bool,
) -> Result<Result<(), Shed>, ServerError>
where
    P: ShoalProjection,
    for<'b> P: Serialize<RootSerializer<'b>>,
{
    let (kept, spare) = kept;
    // the chunk drawn, serialized and placed, for a test that records a long poll's parts (item 471)
    enter_poll_part(PollPart::Chunk);
    // the body as it stood before the chunk, which a partition that ended inside it is cut back past
    let before = body.state(None);
    if let Err(shed) = flush(&chunk, through, body, budget, steps, given_up).await? {
        // the chunk placed last that a partition ended inside made again up to that end; a partition that ended
        // inside this one is in no chunk placed, so is not whole
        if let Some(kept) = kept.as_ref() {
            remake(kept, body, steps).await;
        }
        return Ok(Err(shed));
    }
    match chunk.whole {
        // a chunk that ends where a partition did leaves the body whole there
        Some(mark) if mark.rows == chunk.found.len() => {
            body.mark_whole(Some(mark.key));
            // the chunk kept before and this one are both done with, their vectors left for the next (O177)
            if let Some(done) = kept.take() {
                done.recycle(spare);
            }
            chunk.recycle(spare);
        }
        // one a partition ended inside is kept up to that end, the body marked inside it
        Some(mark) => {
            body.mark_inside(before, mark.key);
            chunk.keep_to(mark);
            // the one it replaces is done with
            if let Some(done) = kept.replace(chunk) {
                done.recycle(spare);
            }
        }
        // and one no partition ended inside leaves the last mark, and the chunk it names, as they were, its own
        // vectors left for the next
        None => chunk.recycle(spare),
    }
    // back to the rows the chunk was gathered from (item 471)
    enter_poll_part(PollPart::Rows);
    Ok(Ok(()))
}

/// Make a placed chunk again up to where a partition ended inside it, and cut the body back to it, held by what the
/// chunk drew
/// ([O183](../../../../../docs/src/appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs))
///
/// A chunk that cannot be made again within what it drew is left, and [`RowsBody::cut_to_whole`] cuts the body back
/// to its last whole mark.
///
/// # Arguments
///
/// * `kept` - The chunk, its rows up to the partition's end
/// * `body` - The page's answer, marked inside the chunk
/// * `steps` - The page's steps, which the chunk's work is counted into
async fn remake<P>(kept: &Gathering<'_, P>, body: &mut RowsBody, steps: &mut Steps)
where
    P: ShoalProjection,
    for<'b> P: Serialize<RootSerializer<'b>>,
{
    // a get's answer of its rows up to the partition's end, as the chunk was first made, serialized where they lie;
    // one that cannot be serialized again is cut back past
    let Ok(root) = kept.serialize() else {
        return;
    };
    let made = root.len();
    // it ends the last partition it holds rows of
    let placed = Chunk {
        root,
        count: kept.found.len(),
        groups: &kept.groups,
        through: kept.groups.last().map(|group| group.partition),
        kind: ChunkKind::Rows,
    };
    if body.cut_inside(placed) {
        // the chunk's work counted into a step, as every chunk's is
        body.stepped += made as u64;
        steps.take(made).await;
    }
}

/// Write a gathered chunk into the page's answer: drawn, serialized, its head made, a step taken
///
/// The chunk's rows are left to its caller, which keeps them if a partition ended inside it (O183).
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
    chunk: &Gathering<'_, P>,
    through: Option<u64>,
    body: &mut RowsBody,
    budget: &Arc<Budget>,
    steps: &mut Steps,
    given_up: &dyn Fn() -> bool,
) -> Result<Result<(), Shed>, ServerError>
where
    P: ShoalProjection,
    for<'b> P: Serialize<RootSerializer<'b>>,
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
    let permit = match budget.draw_until(body.level, room, DRAW_WAIT, given_up).await {
        Ok(permit) => permit,
        Err(shed) => return Ok(Err(shed)),
    };
    // a get's answer of rows that are still where their partitions hold them, serialized from where they lie into a
    // root reserved at its size in line (O177)
    let count = chunk.found.len();
    let root = chunk
        .serialize()
        .map_err(|error| ServerError::GlommioGeneric(format!("a scan's rows could not be serialized: {error}")))?;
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
    /// Its root, serialized, in room its shard's thread keeps where it was written into it (O230)
    pub root: KeptRoot,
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
        // what it drew past what it came to goes back, and what it came to past its draw is drawn
        let held = held_bytes(chunk.root.len() as u64);
        let mut more = None;
        if held > permit.bytes() {
            match budget.draw_until(self.level, held - permit.bytes(), DRAW_WAIT, given_up).await {
                Ok(extra) => more = Some(extra),
                Err(shed) => return Ok(Err(shed)),
            }
        } else {
            permit.shrink_to(held);
        }
        let head = Self::head_of(&chunk)?;
        let made = chunk.root.len();
        // pushed behind its head, held by its draws
        self.push(head, chunk, std::iter::once(permit).chain(more));
        // the chunk's work counted into a step, which a scan's page yields at
        self.stepped += made as u64;
        steps.take(made).await;
        Ok(Ok(()))
    }

    /// The head a chunk is placed behind
    ///
    /// # Arguments
    ///
    /// * `chunk` - The chunk
    ///
    /// # Errors
    ///
    /// Fails if the chunk's root is past what a chunk can hold.
    fn head_of(chunk: &Chunk<'_>) -> Result<ChunkHead, ServerError> {
        // its root's length, which a head names in 32 bits
        let length = u32::try_from(chunk.root.len())
            .map_err(|_| ServerError::GlommioGeneric("a scan's chunk is past what a chunk can hold".into()))?;
        Ok(ChunkHead {
            kind: chunk.kind,
            ..ChunkHead::rows(length, u32::try_from(chunk.count).unwrap_or(u32::MAX), chunk.through)
        })
    }

    /// Push a chunk into the body behind its head, held by its draws, its partitions counted once each
    ///
    /// # Arguments
    ///
    /// * `head` - Its head
    /// * `chunk` - The chunk
    /// * `permits` - What holds it of the scan budget
    fn push(&mut self, head: ChunkHead, chunk: Chunk<'_>, permits: impl IntoIterator<Item = Permit>) {
        // the partitions it hands rows of, one that goes on from the chunk before counted once
        for group in chunk.groups {
            if self.last != Some(group.partition) {
                self.partitions += 1;
                self.last = Some(group.partition);
            }
        }
        self.len += CHUNK_HEAD_LEN as u64 + head.padded();
        self.rows += chunk.count as u64;
        self.heads.push(head.encode());
        self.drawn.extend(permits);
        self.roots.push(chunk.root);
    }
}

#[cfg(test)]
mod tests {
    use super::super::kept_roots::KEPT_ROOT_MOST;
    use super::{held_bytes, Chunk, Found, Gathering, KeptRoot, RowsBody};
    use crate::server::budget::Budget;
    use crate::shared::levels::LatencyLevel;
    use crate::shared::protocol::scan::{padding_of, ChunkKind, CHUNK_HEAD_LEN};
    use crate::shared::responses::{GetRows, RowGroup};
    use rkyv::util::AlignedVec;
    use std::sync::Arc;

    /// Some strings archived as a vector, which a chunk's rows can lie in as a partition's do
    ///
    /// # Arguments
    ///
    /// * `rows` - The strings
    fn archive_of(rows: &[String]) -> AlignedVec {
        rkyv::to_bytes::<rkyv::rancor::Error>(&rows.to_vec()).expect("strings archive")
    }

    /// The strings an archive of them holds, where they lie
    ///
    /// # Arguments
    ///
    /// * `archive` - The archive
    fn archived(archive: &AlignedVec) -> &rkyv::Archived<Vec<String>> {
        rkyv::access::<rkyv::Archived<Vec<String>>, rkyv::rancor::Error>(archive).expect("an archive of strings")
    }

    /// Gather every row an archive of strings holds into a chunk, ten a partition, as the encoder gathers a
    /// partition's rows where they lie
    ///
    /// # Arguments
    ///
    /// * `chunk` - The chunk
    /// * `lies` - The strings, where they lie
    fn gather<'a>(chunk: &mut Gathering<'a, String>, lies: &'a rkyv::Archived<Vec<String>>) {
        for (at, row) in lies.iter().enumerate() {
            chunk.found.push(Found::Archived(row));
            // each row's partition, a group a partition
            let partition = at as u64 / 10;
            match chunk.groups.last_mut() {
                Some(group) if group.partition == partition => group.len += 1,
                _ => chunk.groups.push(RowGroup { partition, len: 1 }),
            }
        }
    }

    /// A chunk's root serialized in place from what it gathered is the bytes an owned answer of the same rows and
    /// groups serializes to, its rows where a partition holds them and built in its scratch alike, short and long
    /// (O177)
    #[test]
    fn a_chunks_root_is_a_gets_answer_of_its_rows() {
        // two rows where they lie, one in line and one out, and two built, likewise
        let lying = vec!["short".to_owned(), "a row long enough to lie out of line".to_owned()];
        let archive = archive_of(&lying);
        let lies = archived(&archive);
        let built = vec!["built".to_owned(), "a built row long enough to lie out of line".to_owned()];
        let mut chunk = Gathering::<String>::new();
        chunk.found = vec![Found::Archived(&lies[0]), Found::Built(0), Found::Archived(&lies[1]), Found::Built(1)];
        chunk.scratch.clone_from(&built);
        chunk.groups = vec![RowGroup { partition: 7, len: 1 }, RowGroup { partition: 9, len: 3 }];
        let root = chunk.serialize().expect("a chunk serializes");
        // the answer an owned get of the same rows would make
        let owned = GetRows {
            rows: vec![lying[0].clone(), built[0].clone(), lying[1].clone(), built[1].clone()],
            groups: chunk.groups.clone(),
        };
        let expected = rkyv::to_bytes::<rkyv::rancor::Error>(&owned).expect("an owned answer serializes");
        assert_eq!(root.as_slice(), expected.as_slice(), "a chunk's root is not an owned answer's bytes");
        // and an empty chunk's root is an empty answer's
        let empty = Gathering::<String>::new().serialize().expect("an empty chunk serializes");
        let none = GetRows::<String> { rows: Vec::new(), groups: Vec::new() };
        assert_eq!(empty.as_slice(), rkyv::to_bytes::<rkyv::rancor::Error>(&none).expect("serializes").as_slice());
    }

    /// A chunk gathered into the vectors a chunk before it left behind asks the allocator for nothing, and its root,
    /// its rows held in line, is written into room its thread kept from a root before it and is never grown (O177,
    /// O230)
    #[test]
    fn a_warmed_chunk_allocates_nothing() {
        // a thousand short rows where they lie, ten a partition
        let rows: Vec<String> = (0..1_000).map(|at| format!("r{at}")).collect();
        let archive = archive_of(&rows);
        let lies = archived(&archive);
        // a page's first chunks, gathered, serialized and done with, each leaving its vectors behind
        let mut spare = None;
        for _ in 0..3 {
            let mut chunk = Gathering::take(&mut spare);
            gather(&mut chunk, lies);
            chunk.serialize().expect("a chunk serializes");
            chunk.recycle(&mut spare);
        }
        // and the next, its gathering and its serialization counted apart
        let mut chunk = Gathering::take(&mut spare);
        assert!(chunk.found.is_empty() && chunk.groups.is_empty() && chunk.bytes == 0, "a spare chunk holds rows");
        let ((), gathered) = crate::server::alloc_count::allocations_of(|| gather(&mut chunk, lies));
        assert_eq!(gathered, 0, "a warmed chunk's rows allocated {gathered} times");
        let (root, made) = crate::server::alloc_count::allocations_of(|| chunk.serialize().expect("a chunk serializes"));
        assert_eq!(made, 0, "a warmed chunk's serialization allocated {made} times, its root in kept room none (O230)");
        // its room at least its size in line, a kept class's quarter step and its padding at most to spare
        assert!(
            root.capacity() >= root.len() && root.capacity() <= (root.len() + 16) * 5 / 4,
            "{} of {}",
            root.len(),
            root.capacity()
        );
        // the bytes a get of the same rows makes
        let owned = GetRows { rows: rows.clone(), groups: chunk.groups.clone() };
        assert_eq!(root.as_slice(), rkyv::to_bytes::<rkyv::rancor::Error>(&owned).expect("serializes").as_slice());
    }

    /// A chunk of rows that hold their bytes out of line is reserved at what they hold where they lie, so its root
    /// is never grown, and once a root before it went back to its thread's room it is written into that room and
    /// asks the allocator for nothing (O230)
    #[test]
    fn a_chunk_of_rows_held_out_of_line_is_written_into_kept_room_and_never_grown() {
        // sixty rows of about a kibibyte each, every one held out of line, ten a partition
        let rows: Vec<String> = (0..60).map(|at| format!("{at:04}{}", "x".repeat(1_000))).collect();
        let archive = archive_of(&rows);
        let lies = archived(&archive);
        // what the rows hold where they lie, which the encoder counts as it gathers them
        let held: u64 = rows.iter().map(|row| row.len() as u64 + 8).sum();
        // the thread's serializer warmed by an answer of the same rows, as a shard's is after its first page, and
        // nothing kept in its room yet
        let owned = GetRows { rows: rows.clone(), groups: vec![RowGroup { partition: 0, len: 60 }] };
        rkyv::to_bytes::<rkyv::rancor::Error>(&owned).expect("an answer serializes");
        // and its room made, as a shard's thread's is by its first root, holding only a room too small to take
        drop(KeptRoot::with_room(1));
        // a first chunk, its root's room made once at what its rows hold and never grown, then given back to it
        let mut spare = None;
        let mut chunk = Gathering::take(&mut spare);
        gather(&mut chunk, lies);
        chunk.bytes = held;
        let (first, made) = crate::server::alloc_count::allocations_of(|| chunk.serialize().expect("a chunk serializes"));
        assert_eq!(made, 1, "a cold chunk of rows held out of line allocated {made} times, its root's room once");
        assert!(first.len() > chunk.inline_bytes(), "the rows were held in line");
        assert!(
            first.capacity() >= first.len() && first.capacity() <= KEPT_ROOT_MOST,
            "a root of {} bytes was given {}",
            first.len(),
            first.capacity()
        );
        let at = first.as_slice().as_ptr();
        drop(first);
        chunk.recycle(&mut spare);
        // the next chunk of the same rows is written into the room the first left, allocating nothing
        let mut chunk = Gathering::take(&mut spare);
        gather(&mut chunk, lies);
        chunk.bytes = held;
        let (root, made) = crate::server::alloc_count::allocations_of(|| chunk.serialize().expect("a chunk serializes"));
        assert_eq!(made, 0, "a warmed chunk of rows held out of line allocated {made} times");
        assert_eq!(root.as_slice().as_ptr(), at, "the root was not written into the room the one before it left");
        // and its bytes are a get's answer of the same rows
        let owned = GetRows { rows: rows.clone(), groups: chunk.groups.clone() };
        assert_eq!(root.as_slice(), rkyv::to_bytes::<rkyv::rancor::Error>(&owned).expect("serializes").as_slice());
    }

    /// A chunk of some bytes of root over some partitions' rows
    ///
    /// # Arguments
    ///
    /// * `bytes` - Its root's bytes
    /// * `groups` - The partitions its rows came from, in order
    /// * `through` - The key it ends, if it ends one
    fn chunk(bytes: usize, groups: &[RowGroup], through: Option<u64>) -> Chunk<'_> {
        // a root of so many bytes, which the body never reads
        let mut root = AlignedVec::new();
        root.extend_from_slice(&vec![1u8; bytes]);
        let count = groups.iter().map(|group| group.len as usize).sum();
        Chunk {
            root: KeptRoot::from(root),
            count,
            groups,
            through,
            kind: ChunkKind::Rows,
        }
    }

    /// Place a chunk into a body as a page's encoder would, drawn from a budget for what it holds
    ///
    /// # Arguments
    ///
    /// * `body` - The body
    /// * `budget` - The budget
    /// * `chunk` - The chunk
    fn place(body: &mut RowsBody, budget: &Arc<Budget>, chunk: Chunk<'_>) {
        // drawn for what it holds, then pushed behind its head
        let permit = budget.try_draw(LatencyLevel::Bulk, held_bytes(chunk.root.len() as u64)).expect("room for the chunk");
        let head = RowsBody::head_of(&chunk).expect("a chunk's head");
        body.push(head, chunk, [permit]);
    }

    /// The bytes a body of chunks of some roots comes to, heads and padding included
    ///
    /// # Arguments
    ///
    /// * `roots` - Each chunk's root's bytes
    fn body_len(roots: &[usize]) -> u64 {
        roots.iter().map(|root| (CHUNK_HEAD_LEN + root + padding_of(*root)) as u64).sum()
    }

    /// A body of three chunks, the first ending inside partition 1, the second holding its end and the first rows of
    /// partition 2, and the third more of partition 2; the second's partition marked as ending inside it
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget the chunks are drawn from
    /// * `first` - The groups of the first chunk
    fn three_chunks(budget: &Arc<Budget>, first: &[RowGroup]) -> RowsBody {
        let mut body = RowsBody::at(LatencyLevel::Bulk);
        // the tablet's start, every partition before it whole
        body.mark_whole(None);
        place(&mut body, budget, chunk(1000, first, None));
        // partition 1 ends inside the second chunk
        let before = body.state(None);
        let second = [RowGroup { partition: 1, len: 2 }, RowGroup { partition: 2, len: 6 }];
        place(&mut body, budget, chunk(1000, &second, None));
        body.mark_inside(before, 1);
        place(&mut body, budget, chunk(1000, &[RowGroup { partition: 2, len: 8 }], None));
        body
    }

    /// A cut inside a chunk keeps the chunk made again up to the partition that ended inside it, under the chunk's own
    /// draws shrunk to what it now holds, and gives back the chunk after it: the body is whole at that partition, and
    /// a cut to its whole mark after keeps it so (O183)
    #[test]
    fn a_cut_inside_a_chunk_keeps_its_rows_to_the_mark_and_gives_the_rest_back() {
        let budget = Budget::new("a test's budget", 1 << 20);
        let mut body = three_chunks(&budget, &[RowGroup { partition: 1, len: 8 }]);
        assert_eq!((body.chunks(), body.rows(), body.partitions()), (3, 24, 2));
        // the second chunk made again with its two rows of partition 1, which it ends
        let groups = [RowGroup { partition: 1, len: 2 }];
        assert!(body.cut_inside(chunk(300, &groups, Some(1))));
        // two chunks, ten rows of one partition, and the budget holding exactly them
        assert_eq!((body.chunks(), body.rows(), body.partitions()), (2, 10, 1));
        assert_eq!(body.len(), body_len(&[1000, 300]));
        assert_eq!(budget.used(), held_bytes(1000) + held_bytes(300));
        assert_eq!(body.drawn(), budget.used());
        // the body's last whole mark is the partition's end, and a cut to it moves nothing
        assert_eq!(body.cut_to_whole(), Some(1));
        assert_eq!((body.chunks(), body.rows(), body.len()), (2, 10, body_len(&[1000, 300])));
        assert_eq!(budget.used(), held_bytes(1000) + held_bytes(300));
        // and a cut with no partition ended inside a chunk since cuts nothing
        assert!(!body.cut_inside(chunk(100, &groups, Some(1))));
        assert_eq!(body.chunks(), 2);
        drop(body);
        assert_eq!(budget.used(), 0);
    }

    /// A chunk made again that comes to more than the chunk drew is never placed: the cut leaves the body as it was,
    /// and a cut to its whole mark cuts back to the last partition a chunk ended, every later draw given back (O183)
    #[test]
    fn a_cut_its_chunks_draw_cannot_hold_falls_back_to_the_last_whole_mark() {
        let budget = Budget::new("a test's budget", 1 << 20);
        let mut body = RowsBody::at(LatencyLevel::Bulk);
        body.mark_whole(None);
        // partition 0 ends at the first chunk's end, which marks the body whole there
        place(&mut body, &budget, chunk(500, &[RowGroup { partition: 0, len: 3 }], Some(0)));
        body.mark_whole(Some(0));
        // partition 1 ends inside the second chunk
        let before = body.state(None);
        let second = [RowGroup { partition: 1, len: 2 }, RowGroup { partition: 2, len: 6 }];
        place(&mut body, &budget, chunk(1000, &second, None));
        body.mark_inside(before, 1);
        place(&mut body, &budget, chunk(1000, &[RowGroup { partition: 2, len: 8 }], None));
        // made again past what the second chunk drew: refused, nothing moved
        let groups = [RowGroup { partition: 1, len: 2 }];
        assert!(!body.cut_inside(chunk(2000, &groups, Some(1))));
        assert_eq!((body.chunks(), body.rows()), (3, 19));
        assert_eq!(budget.used(), held_bytes(500) + 2 * held_bytes(1000));
        // so the cut goes back to partition 0, the first chunk alone held
        assert_eq!(body.cut_to_whole(), Some(0));
        assert_eq!((body.chunks(), body.rows(), body.partitions()), (1, 3, 1));
        assert_eq!(body.len(), body_len(&[500]));
        assert_eq!(budget.used(), held_bytes(500));
    }
}
