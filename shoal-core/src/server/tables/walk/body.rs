//! A page's answer in partitions, as a shard writes it
//!
//! An unfiltered, unprojected scan may ask for its answer in its table's partitions as the walk
//! hands them out ([F132](../../../../../docs/src/features/whole-partitions-in-answers.md)). The
//! walk has already made each one: an archived record handed out as it lies, a resident partition
//! encoded in steps, a fold's pieces. So the body is those buffers, each behind a chunk's head of 32
//! bytes and before its padding to sixteen. A small one is laid into the body's own buffers with its
//! head and padding, and a large one is written from where it lies
//! ([O206](../../../../../docs/src/appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part)).
//!
//! # Invariants
//!
//! **A body holds its page's draw until it is dropped.** The draw is the page's buffers' share of
//! the scan budget, and those buffers are the body's roots, so a client that reads nothing keeps
//! the budget seeing the memory it holds (W4: a page's answer holds its draw until written). Its
//! range holds the draw in turn, and its place among its connection's pages, until its last frame
//! is written or it is dropped ([`range_of`]).
//!
//! ~~**No byte is copied.**~~ **A root of at most [`LAID_ROOT_MOST`] is copied once, into its body's
//! range, and a larger one never** (O206). A root that lies costs its connection's writer a part of
//! its own, and the kernel a copy of its own in every frame, which a small root's bytes cost less
//! than. A laid root is dropped where its range is made, on the thread that walked it, so an encode
//! step's copy goes back to the room its thread keeps
//! ([O202](../../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps)).
//! [`PartitionBody::parts`] hands out the heads, the walk's own buffers and a static padding, none
//! of them copied; [`PartitionBody::to_aligned`] copies them into one buffer only for a reader in
//! process.
//!
//! **A body's range allocates nothing a chunk**
//! ([O175](../../../../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part)):
//! ~~its roots go in as they lie, a read record as its read's buffer and an encoded one as its own,
//! between slices of one buffer of every head and padding ([`gaps_of`])~~ its heads, small roots and
//! padding are laid into buffers of at most [`LAID_BUFFER`], one allocation each, and a large root
//! goes in as it lies, a read record as its read's buffer and an encoded one as its own (O206). A
//! rows body's chunks still go in between slices of one buffer of heads and padding ([`gaps_of`]). A
//! part is never given an owner of its own to hold the page's holds by: the range holds them.
//!
//! **A body is written only as a client's reader would read it**: a partition whole when its fold
//! made one piece, its pieces counted and in order, every count fitting its head. What would not
//! is an error, never a panic and never a body.

use rkyv::util::AlignedVec;

use crate::server::budget::Permit;
use crate::server::objects::RangeParts;
use crate::server::scans::OwedPage;
use crate::server::tables::walk::WalkedPartition;
use crate::server::ServerError;
use crate::shared::partitions::PARTITION_LAYOUT;
use crate::shared::protocol::peer::chunk::ChunkBytes;
use crate::shared::protocol::scan::{padding_of, ChunkHead, CHUNK_ALIGN, CHUNK_HEAD_LEN};

/// The bytes a root is padded with
static PADDING: [u8; CHUNK_ALIGN] = [0u8; CHUNK_ALIGN];

/// The most bytes a root may be and still be laid into its body's own buffers behind its head, rather
/// than written from where it lies
/// ([O206](../../../../../docs/src/appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part))
///
/// A root that lies is a part of its own and its gap another, and each part costs the writer a step
/// of its window and the kernel a copy of its own: about 110 ns a partition in O206's profile. A copy
/// of a root in cache costs that at about 2.5 KiB, so a root at most this is laid.
pub const LAID_ROOT_MOST: usize = 2 << 10;

/// The most room each buffer of a body's laid bytes has, a rows body's chunk at most (O206): a page's
/// body is a part a buffer, and no buffer is as large as the page
pub const LAID_BUFFER: usize = crate::server::steps::STEP;

/// A page's partitions as an answer's body: chunks whose roots are the walk's own buffers
#[derive(Debug)]
pub struct PartitionBody {
    /// The partitions, whose pieces are the body's roots
    partitions: Vec<WalkedPartition>,
    /// Each chunk's head, in the body's order: a piece a chunk
    heads: Vec<[u8; CHUNK_HEAD_LEN]>,
    /// The body's bytes, heads and padding included
    len: u64,
    /// The rows it hands out
    rows: u32,
    /// The page's draw from its node's scan budget, given back when the body is dropped
    drawn: Vec<Permit>,
}

/// What a page's answer holds until its range is written or dropped: its draws on the
/// scan budget ([F144](../../../../../docs/src/features/scan-pages-on-the-wire.md)), and its place
/// among the pages its connection owes, so a connection holds no more answers unwritten than it may
/// have pages in flight ([item 380](../../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
#[derive(Debug, Default)]
// held for what dropping them gives back, never read
#[allow(dead_code)]
pub(crate) struct AnswerHolds {
    /// What the page drew from its node's scan budget
    pub(crate) permits: Vec<Permit>,
    /// Its place among its connection's owed pages, for a client's page
    pub(crate) owed: Option<std::sync::Arc<OwedPage>>,
    /// Its draws counted against its principal's share of the scan budget, for a client's page
    /// ([F148](../../../../../docs/src/features/scan-shares.md))
    pub(crate) held: Option<crate::server::scan_shares::HeldBytes>,
}

impl AnswerHolds {
    /// What a page's answer holds: its draws, its place among its connection's pages, and its draws
    /// counted against its principal
    ///
    /// # Arguments
    ///
    /// * `permits` - What the page drew from its node's scan budget
    /// * `owed` - Its place among its connection's owed pages, for a client's page
    /// * `held_by` - Its principal's count of what its unwritten answers hold, for a client's page
    pub(crate) fn of(
        permits: Vec<Permit>,
        owed: Option<std::sync::Arc<OwedPage>>,
        held_by: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    ) -> Self {
        // the bytes its draws hold, counted against its principal until the answer goes
        let bytes = permits.iter().map(Permit::bytes).sum();
        let held = held_by.map(|by| crate::server::scan_shares::HeldBytes::new(by, bytes));
        AnswerHolds { permits, owed, held }
    }
}

/// Every head of a body's chunks and every root's padding in one buffer, in the body's order: each
/// chunk's head, then its root's padding, so the gap between two roots is one slice of it
/// ([O175](../../../../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part))
///
/// # Arguments
///
/// * `heads` - Each chunk's encoded head, in order
/// * `lens` - Each chunk's root's length, in the same order
pub(crate) fn gaps_of(heads: &[[u8; CHUNK_HEAD_LEN]], lens: impl Iterator<Item = usize>) -> bytes::Bytes {
    // room for every head and the most padding any root takes, so the buffer is allocated once
    let mut gaps = Vec::with_capacity(heads.len() * (CHUNK_HEAD_LEN + CHUNK_ALIGN - 1));
    for (head, len) in heads.iter().zip(lens) {
        // the chunk's head, then the padding after its root
        gaps.extend_from_slice(head);
        gaps.extend_from_slice(&PADDING[..padding_of(len)]);
    }
    bytes::Bytes::from(gaps)
}

/// A body's chunks as the range a connection's writer streams: each root where it lies, between
/// slices of one buffer of every head and padding, nothing of a root copied and nothing allocated a
/// chunk ([O175](../../../../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part))
///
/// The range holds what the page's answer holds, its draws and its place among its connection's
/// pages, until its last frame is written or it is dropped, whatever its parts
/// ([item 430](../../../../../docs/src/appendix/resolved/empty-answers-hold-their-place.md)).
///
/// # Arguments
///
/// * `gaps` - Every head and padding, as [`gaps_of`] laid them out for these roots
/// * `chunks` - How many chunks the body holds
/// * `roots` - Each chunk's root, in the heads' order, of the lengths the gaps were laid out for
/// * `held` - What the page's answer holds
pub(crate) fn range_of(
    gaps: bytes::Bytes,
    chunks: usize,
    roots: impl Iterator<Item = ChunkBytes>,
    held: AnswerHolds,
) -> RangeParts {
    // a gap before each root and one after the last, every part pushed once
    let mut range = RangeParts::with_capacity(2 * chunks + 1);
    let mut at = 0;
    let mut padding = 0;
    // a root for each head, as the gaps were laid out for the two zipped
    for root in roots.take(chunks) {
        // the last root's padding and this one's head, then the root where it lies
        let gap = padding + CHUNK_HEAD_LEN;
        range.push_bytes(ChunkBytes::Shared(gaps.slice(at..at + gap)));
        at += gap;
        padding = padding_of(root.len());
        range.push_bytes(root);
    }
    // and the last root's padding, which an empty slice of leaves out
    range.push_bytes(ChunkBytes::Shared(gaps.slice(at..at + padding)));
    debug_assert_eq!(at + padding, gaps.len(), "the gaps were laid out for other roots");
    // the page's holds go with the range, whose parts carry nothing of their own
    range.hold(std::sync::Arc::new(held));
    range
}

/// A body's range as it is laid: its heads, its small roots and their padding written one after
/// another into buffers of at most [`LAID_BUFFER`], each a part once full, and each larger root a part
/// of its own where it lies
/// ([O206](../../../../../docs/src/appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part))
struct Laying {
    /// The range so far
    range: RangeParts,
    /// The buffer being written, a part once it is full or a root that lies cuts it
    buffer: Vec<u8>,
    /// The bytes still to be laid before the next root that lies, or the body's end, which the next
    /// buffer is sized by
    left: usize,
}

impl Laying {
    /// A range of no bytes yet, with room for its parts
    ///
    /// # Arguments
    ///
    /// * `parts` - The parts it will hold
    /// * `left` - The bytes laid before its first root that lies, or its end
    fn new(parts: usize, left: usize) -> Self {
        Laying {
            range: RangeParts::with_capacity(parts),
            buffer: Vec::new(),
            left,
        }
    }

    /// Write bytes at the range's end, into the buffer being written and as many after it as they fill
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes, copied
    fn lay(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            // a full buffer is a part, and the next has room for what is left of its run, never less
            // than these bytes ask
            if self.buffer.len() == self.buffer.capacity() {
                self.close();
                self.buffer = Vec::with_capacity(self.left.max(bytes.len()).min(LAID_BUFFER));
            }
            // as much of the bytes as the buffer has room for
            let room = self.buffer.capacity() - self.buffer.len();
            let (now, rest) = bytes.split_at(room.min(bytes.len()));
            self.buffer.extend_from_slice(now);
            self.left = self.left.saturating_sub(now.len());
            bytes = rest;
        }
    }

    /// End the buffer being written as a part, if it holds anything
    fn close(&mut self) {
        // an empty buffer is no part
        if !self.buffer.is_empty() {
            let full = std::mem::take(&mut self.buffer);
            self.range.push_bytes(ChunkBytes::Owned(full));
        }
    }

    /// Put a root at the range's end where it lies, after every byte laid before it
    ///
    /// # Arguments
    ///
    /// * `root` - The root, never copied
    /// * `left` - The bytes laid after it, before the next root that lies or the body's end
    fn lie(&mut self, root: ChunkBytes, left: usize) {
        // what was laid before it is a part, then the root
        self.close();
        self.range.push_bytes(root);
        self.left = left;
    }

    /// The range, every byte laid, holding what the page's answer holds until its last frame is
    /// written or it is dropped (item 430)
    ///
    /// # Arguments
    ///
    /// * `held` - What the page's answer holds
    fn finish(mut self, held: AnswerHolds) -> RangeParts {
        // the last buffer is a part, and the holds go with the range
        self.close();
        debug_assert_eq!(self.left, 0, "a body's runs were counted for other roots");
        self.range.hold(std::sync::Arc::new(held));
        self.range
    }
}

impl PartitionBody {
    /// The body as the range a connection's writer streams, holding the page's draw and its place
    /// among its connection's pages until its last frame is written or it is dropped (F144, item 380)
    ///
    /// Each root of at most [`LAID_ROOT_MOST`] is laid into the body's own buffers behind its head, so
    /// a page of small partitions is a part a buffer, as a rows body is, and the root is dropped here,
    /// on the thread that walked it: an encode step's copy goes back to its thread's room as a rows
    /// body's task gives it back
    /// ([O206](../../../../../docs/src/appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part)).
    /// A larger root is a part of its own where it lies, never copied (O175).
    ///
    /// # Arguments
    ///
    /// * `owed` - The page's place among its connection's owed pages, for a client's page
    /// * `held_by` - Its principal's count of what its unwritten answers hold, for a client's page
    #[must_use]
    pub fn into_range(
        self,
        owed: Option<std::sync::Arc<OwedPage>>,
        held_by: Option<std::sync::Arc<std::sync::atomic::AtomicU64>>,
    ) -> crate::server::objects::RangeParts {
        // the bytes laid between each two roots that lie where they are, in order: a head, a small
        // root and its padding laid, and a root that lies ending a run
        let mut runs = Vec::new();
        let mut run = 0;
        for piece in self.partitions.iter().flat_map(WalkedPartition::pieces) {
            let len = piece.len();
            run += CHUNK_HEAD_LEN;
            if len > LAID_ROOT_MOST {
                runs.push(run);
                run = 0;
            } else {
                run += len;
            }
            run += padding_of(len);
        }
        runs.push(run);
        // a part each buffer of each run, and each root that lies
        let parts = runs.iter().map(|run| run.div_ceil(LAID_BUFFER)).sum::<usize>() + runs.len() - 1;
        let mut runs = runs.into_iter();
        let mut laying = Laying::new(parts, runs.next().unwrap_or(0));
        // every piece of every partition in order, behind its head and before its padding
        let roots = self
            .partitions
            .into_iter()
            .flat_map(|partition| std::iter::once(partition.bytes).chain(partition.more));
        for (head, root) in self.heads.iter().zip(roots) {
            laying.lay(head);
            let len = root.len();
            if len > LAID_ROOT_MOST {
                // a large root lies where the walk left it, as O175 left every root
                laying.lie(root.into_chunk(), runs.next().unwrap_or(0));
            } else {
                // a small one is laid, and dropped on this thread: a step's copy goes back to its room
                laying.lay(&root);
                drop(root);
            }
            laying.lay(&PADDING[..padding_of(len)]);
        }
        laying.finish(AnswerHolds::of(self.drawn, owed, held_by))
    }

    /// Write a page's partitions as an answer's body
    ///
    /// # Arguments
    ///
    /// * `partitions` - The page's partitions, in ascending key order
    /// * `drawn` - The page's draw, which the body holds until it is dropped
    ///
    /// # Errors
    ///
    /// Fails, writing nothing, if a partition's keys are out of order, a piece is empty or holds
    /// no row, its pieces' counts do not fit its rows, or a count passes what a head can name.
    pub fn of(partitions: Vec<WalkedPartition>, drawn: Vec<Permit>) -> Result<Self, ServerError> {
        Self::of_cut(partitions, drawn, false)
    }

    /// Write a page's partitions as an answer's body, the last of them handed out part way
    ///
    /// A partition a page cut is written as pieces every one of which has more after it, its last
    /// too: the rest of it is the next page's, and the answer's position says where it goes on
    /// ([F142](../../../../../docs/src/features/split-partitions.md)).
    ///
    /// # Arguments
    ///
    /// * `partitions` - The page's partitions, in ascending key order
    /// * `drawn` - The page's draw, which the body holds until it is dropped
    /// * `cut` - Whether the page stopped inside its last partition
    ///
    /// # Errors
    ///
    /// Fails, writing nothing, if a partition's keys are out of order, a piece is empty or holds
    /// no row, its pieces' counts do not fit its rows, or a count passes what a head can name.
    pub fn of_cut(partitions: Vec<WalkedPartition>, drawn: Vec<Permit>, cut: bool) -> Result<Self, ServerError> {
        // a body that cannot be written is named by its partition
        let refused = |key: u64, why: &str| {
            ServerError::GlommioGeneric(format!(
                "a page's partition {key:016x} cannot be written as an answer's body: {why}"
            ))
        };
        let chunks: usize = partitions
            .iter()
            .map(|partition| 1 + partition.more.len())
            .sum();
        let mut heads = Vec::with_capacity(chunks);
        let mut len: u64 = 0;
        let mut rows: u32 = 0;
        let mut previous: Option<u64> = None;
        let last = partitions.len().saturating_sub(1);
        for (at, partition) in partitions.iter().enumerate() {
            let key = partition.key;
            // a page in partitions is a plain scan's, whose rows are never held to a filter on the loop (O188)
            if partition.kind != super::WalkedKind::Partition {
                return Err(refused(key, "its row was held to a filter on the loop"));
            }
            // the page's last partition, when the page stopped inside it
            let open = cut && at == last;
            // keys rise across a page, as the reader holds them to
            if previous.is_some_and(|previous| key <= previous) {
                return Err(refused(key, "its key is not above the partition before it"));
            }
            previous = Some(key);
            // each piece's rows, the first's what the rest leave of the whole
            let first = partition
                .first_rows()
                .ok_or_else(|| refused(key, "its pieces' rows do not fit its own"))?;
            let counts = std::iter::once(first).chain(partition.more_rows.iter().copied());
            let pieces = 1 + partition.more.len();
            for (index, (piece, count)) in partition.pieces().zip(counts).enumerate() {
                // a root a head can name, holding rows
                if piece.is_empty() {
                    return Err(refused(key, "a piece of it is empty"));
                }
                if count == 0 {
                    return Err(refused(key, "a piece of it holds no row"));
                }
                let length = u32::try_from(piece.len())
                    .map_err(|_| refused(key, "a piece of it is past what a chunk can hold"))?;
                // whole when its fold made one piece, and otherwise a piece, the last ending it
                let head = if pieces == 1 && !open {
                    ChunkHead::partition(length, count, key)
                } else {
                    ChunkHead::piece(length, count, key, index + 1 == pieces && !open)
                };
                len = len
                    .checked_add(CHUNK_HEAD_LEN as u64 + head.padded())
                    .ok_or_else(|| refused(key, "the body is past what a length can hold"))?;
                heads.push(head.encode());
            }
            rows = rows
                .checked_add(partition.rows)
                .ok_or_else(|| refused(key, "the page's rows are past what an answer can name"))?;
        }
        // and the counts its answer will name
        if u32::try_from(heads.len()).is_err() || u32::try_from(partitions.len()).is_err() {
            return Err(ServerError::GlommioGeneric(
                "a page holds more chunks than an answer can name".into(),
            ));
        }
        Ok(PartitionBody {
            partitions,
            heads,
            len,
            rows,
            drawn,
        })
    }

    /// The body's bytes, heads and padding included: the length an answer declares
    pub fn len(&self) -> u64 {
        self.len
    }

    /// Whether it holds no chunk
    pub fn is_empty(&self) -> bool {
        self.heads.is_empty()
    }

    /// The chunks it holds, a piece a chunk
    pub fn chunks(&self) -> u32 {
        // counted when it was written, so it fits
        self.heads.len() as u32
    }

    /// The partitions it hands out, a partition in pieces once
    pub fn partitions(&self) -> u32 {
        // counted when it was written, so it fits
        self.partitions.len() as u32
    }

    /// The rows it hands out
    pub fn rows(&self) -> u32 {
        self.rows
    }

    /// The layout its partitions are archived in, which its answer names
    pub fn layout(&self) -> u64 {
        PARTITION_LAYOUT
    }

    /// The bytes of its page's draw it holds
    pub fn drawn(&self) -> u64 {
        self.drawn.iter().map(Permit::bytes).sum()
    }

    /// Its partitions' keys, in order
    pub fn keys(&self) -> impl Iterator<Item = u64> + '_ {
        self.partitions.iter().map(|partition| partition.key)
    }

    /// The body as the slices it is written from, in order: each chunk's head, its root and its
    /// padding, none of them copied
    pub fn parts(&self) -> impl Iterator<Item = &[u8]> {
        // a root for each head, the pieces in the order the heads were written in
        let roots = self.partitions.iter().flat_map(WalkedPartition::pieces);
        self.heads.iter().zip(roots).flat_map(|(head, root)| {
            [
                head.as_slice(),
                &root[..],
                &PADDING[..padding_of(root.len())],
            ]
        })
    }

    /// The body copied into one buffer aligned to sixteen, as a client lands it
    pub fn to_aligned(&self) -> AlignedVec {
        // its length is known, so the buffer is allocated once
        let mut body = AlignedVec::with_capacity(self.len as usize);
        for part in self.parts() {
            body.extend_from_slice(part);
        }
        body
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::budget::Budget;
    use crate::server::tables::partitions::RecordBytes;
    use crate::shared::partitions::{
        ArchivedSortedPartitionLayout, MaybeRow, PartitionedRow, SortedPartitionLayout,
    };
    use crate::shared::protocol::scan::{
        ChunkKind, PageExpect, PageKeys, PartitionPage, CHUNK_MORE, CHUNK_THROUGH,
    };
    use rkyv::{Archive, Deserialize, Serialize};
    use std::collections::BTreeMap;

    /// A sorted table's row in these tests
    #[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
    struct Row {
        /// Its sort key, kept in the row as a table's is
        sort: u64,
        /// Its payload
        name: String,
    }

    impl PartitionedRow for Row {
        type Partition = ArchivedSortedPartitionLayout<u64, Row>;
    }

    /// A sorted partition holding rows at these sort keys, as it is archived
    ///
    /// # Arguments
    ///
    /// * `key` - Its key
    /// * `sorts` - Its rows' sort keys
    fn layout(key: u64, sorts: std::ops::Range<u64>) -> SortedPartitionLayout<u64, Row> {
        let rows: BTreeMap<u64, MaybeRow<Row>> = sorts
            .map(|sort| {
                let row = Row {
                    sort,
                    name: format!("{key}/{sort}"),
                };
                (sort, MaybeRow::Row(row))
            })
            .collect();
        SortedPartitionLayout {
            key,
            rows,
            size: 0,
            check_disk: false,
            tombstones: 0,
        }
    }

    /// A piece of a sorted partition holding rows at these sort keys
    ///
    /// # Arguments
    ///
    /// * `key` - Its partition's key
    /// * `sorts` - Its rows' sort keys
    fn piece(key: u64, sorts: std::ops::Range<u64>) -> AlignedVec {
        rkyv::to_bytes::<rkyv::rancor::Error>(&layout(key, sorts)).expect("a piece archives")
    }

    /// A walked partition of these pieces, each a range of sort keys
    ///
    /// # Arguments
    ///
    /// * `key` - Its key
    /// * `ranges` - Each piece's sort keys, in order
    fn walked(key: u64, ranges: &[std::ops::Range<u64>]) -> WalkedPartition {
        let mut pieces: Vec<AlignedVec> = ranges
            .iter()
            .map(|range| piece(key, range.clone()))
            .collect();
        let counts: Vec<u32> = ranges
            .iter()
            .map(|range| (range.end - range.start) as u32)
            .collect();
        let bytes = pieces.remove(0);
        WalkedPartition {
            key,
            rows: counts.iter().sum(),
            bytes: bytes.into(),
            more: pieces.into_iter().map(RecordBytes::from).collect(),
            more_rows: counts[1..].to_vec(),
            kind: crate::server::tables::walk::WalkedKind::Partition,
        }
    }

    /// What a client would be told of a body
    ///
    /// # Arguments
    ///
    /// * `body` - The body
    fn expect_of(body: &PartitionBody) -> PageExpect<'static> {
        PageExpect {
            layout: body.layout(),
            body_len: body.len(),
            chunks: body.chunks(),
            partitions: body.partitions(),
            rows: body.rows(),
            reached: body.keys().last(),
            max_body: body.len(),
            cut: false,
            keys: PageKeys::ANY,
        }
    }

    /// A body the shard writes is read by a client's reader into the rows its pieces hold, in order
    #[test]
    fn a_body_round_trips_through_the_clients_reader() {
        // a whole partition, one in three pieces, and another whole
        let partitions = vec![
            walked(3, &[0..5]),
            walked(7, &[0..4, 4..9, 9..10]),
            walked(9, &[2..3]),
        ];
        let body = PartitionBody::of(partitions, Vec::new()).expect("a walk's page is written");
        assert_eq!((body.chunks(), body.partitions(), body.rows()), (5, 3, 16));
        // its parts are its bytes, which a client lands in one buffer
        let landed = body.to_aligned();
        assert_eq!(landed.len() as u64, body.len());
        assert_eq!(landed.as_ptr() as usize % CHUNK_ALIGN, 0);
        let joined: Vec<u8> = body.parts().flat_map(|part| part.iter().copied()).collect();
        assert_eq!(joined.as_slice(), landed.as_slice());
        // and the reader hands out every row once, by key and then sort key
        let page =
            PartitionPage::<Row>::read(landed, &expect_of(&body)).expect("the shard's body reads");
        assert_eq!(page.partition_keys(), &[3, 7, 9]);
        let rows: Vec<(String, u64)> = page
            .rows()
            .map(|row| (row.name.to_string(), row.sort.to_native()))
            .collect();
        let want: Vec<(String, u64)> = (0..5)
            .map(|sort| (format!("3/{sort}"), sort))
            .chain((0..10).map(|sort| (format!("7/{sort}"), sort)))
            .chain(std::iter::once(("9/2".to_owned(), 2)))
            .collect();
        assert_eq!(rows, want);
    }

    /// A partition its fold made in one piece is written whole, never as a lone last piece
    #[test]
    fn a_fold_of_one_piece_is_written_as_a_whole_partition() {
        let body = PartitionBody::of(vec![walked(4, &[0..3])], Vec::new()).unwrap();
        let landed = body.to_aligned();
        assert_eq!(landed[8], ChunkKind::Partition as u8);
        assert_eq!(landed[9], CHUNK_THROUGH);
        assert_eq!(landed[16..24], 4u64.to_le_bytes());
        // and a partition in two pieces is a piece with more, then a piece that ends it
        let body = PartitionBody::of(vec![walked(4, &[0..3, 3..5])], Vec::new()).unwrap();
        let landed = body.to_aligned();
        assert_eq!((landed[8], landed[9]), (ChunkKind::Piece as u8, CHUNK_MORE));
        let second = CHUNK_HEAD_LEN + body.partitions[0].bytes.len();
        let second = second + padding_of(body.partitions[0].bytes.len());
        assert_eq!(
            (landed[second + 8], landed[second + 9]),
            (ChunkKind::Piece as u8, CHUNK_THROUGH)
        );
    }

    /// A page the reader would refuse is never written: an error names its partition
    #[test]
    fn a_body_refuses_what_it_cannot_write() {
        // keys out of order, or twice
        let refused = PartitionBody::of(vec![walked(9, &[0..1]), walked(3, &[0..1])], Vec::new());
        assert!(refused.unwrap_err().to_string().contains("not above"));
        let refused = PartitionBody::of(vec![walked(3, &[0..1]), walked(3, &[1..2])], Vec::new());
        assert!(refused.is_err());
        // pieces whose counts do not fit the whole, a count missing, a piece of no rows
        let mut partition = walked(3, &[0..2, 2..4]);
        partition.more_rows = vec![9];
        assert!(PartitionBody::of(vec![partition], Vec::new())
            .unwrap_err()
            .to_string()
            .contains("do not fit"));
        let mut partition = walked(3, &[0..2, 2..4]);
        partition.more_rows.clear();
        assert!(PartitionBody::of(vec![partition], Vec::new()).is_err());
        let mut partition = walked(3, &[0..2, 2..4]);
        partition.more_rows = vec![0];
        partition.rows = 2;
        assert!(PartitionBody::of(vec![partition], Vec::new())
            .unwrap_err()
            .to_string()
            .contains("holds no row"));
        // and an empty piece
        let mut partition = walked(3, &[0..2]);
        partition.bytes = RecordBytes::default();
        assert!(PartitionBody::of(vec![partition], Vec::new())
            .unwrap_err()
            .to_string()
            .contains("empty"));
    }

    /// A page's worth of one-row partitions, every other one a read record lying in one read's
    /// buffer as an archive's records do and the rest bytes of their own, with each one's root's
    /// address and length
    ///
    /// # Arguments
    ///
    /// * `count` - How many partitions
    fn one_row_partitions(count: u64) -> (Vec<WalkedPartition>, Vec<(usize, usize)>) {
        // every piece, archived
        let pieces: Vec<AlignedVec> = (0..count).map(|key| piece(key, key..key + 1)).collect();
        // the read ones laid in one buffer, each at a sixteen byte boundary as a read leaves them
        let mut buffer: AlignedVec = AlignedVec::new();
        let mut spans = Vec::with_capacity(pieces.len());
        for piece in pieces.iter().step_by(2) {
            let at = buffer.len();
            buffer.extend_from_slice(piece);
            buffer.extend_from_slice(&PADDING[..padding_of(piece.len())]);
            spans.push(at..at + piece.len());
        }
        let read = bytes::Bytes::from_owner(buffer);
        let mut spans = spans.into_iter();
        // each partition of its piece, a read record or bytes of its own in turn
        let mut roots = Vec::with_capacity(pieces.len());
        let partitions = pieces
            .into_iter()
            .enumerate()
            .map(|(at, piece)| {
                let bytes = if at % 2 == 0 {
                    let span = spans.next().expect("a span for each read piece");
                    RecordBytes::read(read.slice(span))
                } else {
                    RecordBytes::from(piece)
                };
                roots.push((bytes.as_ptr() as usize, bytes.len()));
                WalkedPartition {
                    key: at as u64,
                    rows: 1,
                    bytes,
                    more: Vec::new(),
                    more_rows: Vec::new(),
                    kind: crate::server::tables::walk::WalkedKind::Partition,
                }
            })
            .collect();
        (partitions, roots)
    }

    /// A page's worth of one-row partitions as a resident page and an archived one hand them out:
    /// every other one an encode step's copy, taken on this thread in room it keeps, and the rest read
    /// records lying in one read's buffer
    ///
    /// # Arguments
    ///
    /// * `count` - How many partitions
    fn copied_and_read_partitions(count: u64) -> Vec<WalkedPartition> {
        use crate::server::tables::walk::serializer::StepSerializer;
        // the read ones as one read leaves them, and the rest of their own for now
        let (mut partitions, _) = one_row_partitions(count);
        // the rest made again as an encode step makes them, each into room its thread keeps (O202)
        StepSerializer::with(|step| {
            for (at, partition) in partitions.iter_mut().enumerate().filter(|(at, _)| at % 2 == 1) {
                let key = at as u64;
                let copy = step
                    .serialize(&layout(key, key..key + 1), partition.bytes.len())
                    .expect("a piece archives");
                partition.bytes = RecordBytes::from(copy);
            }
        });
        partitions
    }

    /// A body's roots of at most `LAID_ROOT_MOST` are laid into its own buffers behind their heads,
    /// so its range is a part a buffer however many partitions it holds, and an encode step's copy
    /// laid gives its room back to its thread at once; a root past the bound is a part of its own,
    /// where the walk left it
    /// ([O206](../../../../../docs/src/appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part))
    #[test]
    fn a_bodys_small_roots_are_laid_and_their_copies_kept() {
        use crate::server::objects::RangePart;
        use crate::server::tables::walk::serializer::kept_room;
        // a page of 1,000 one-row partitions, half encode steps' copies and half read records
        let partitions = copied_and_read_partitions(1_000);
        let copies = partitions.iter().filter(|partition| !partition.bytes.is_read()).count();
        assert_eq!(copies, 500);
        let body = PartitionBody::of(partitions, Vec::new()).expect("a walk's page is written");
        let flat = body.to_aligned();
        // what this thread keeps before the range is made
        let (kept, _) = kept_room();
        let mut range = body.into_range(None, None);
        // a part a buffer of laid bytes, however many partitions
        let buffers = flat.len().div_ceil(LAID_BUFFER);
        assert!(
            range.parts().len() <= buffers,
            "1,000 small partitions, {} bytes, in {} parts",
            flat.len(),
            range.parts().len()
        );
        // every copy laid went back to the room its thread keeps
        assert_eq!(kept_room().0 - kept, copies, "the copies laid were not given back to their thread");
        // and every frame a writer cuts is the body's bytes
        frames_are_bytes(&mut range, &flat);
        // a root past the bound among small ones lies where the walk left it, between the laid bytes
        let mut partitions = copied_and_read_partitions(10);
        partitions.push(walked(10, &[0..200]));
        partitions.push(walked(11, &[0..1]));
        let large = &partitions[10].bytes;
        assert!(large.len() > LAID_ROOT_MOST, "a root of {} bytes is not past the bound", large.len());
        let lies = (large.as_ptr() as usize, large.len());
        let body = PartitionBody::of(partitions, Vec::new()).expect("a walk's page is written");
        let flat = body.to_aligned();
        let mut range = body.into_range(None, None);
        let parts: Vec<(usize, usize)> = range
            .parts()
            .iter()
            .map(|part| match part {
                RangePart::Bytes(bytes) => (bytes.as_ptr() as usize, bytes.len()),
                RangePart::Zeros(len) => panic!("a body's range holds a run of {len} zeros"),
            })
            .collect();
        assert_eq!(parts.len(), 3, "the laid bytes before the large root, the root, and the laid bytes after");
        assert_eq!(parts[1], lies, "the large root was copied");
        frames_are_bytes(&mut range, &flat);
    }

    /// A body's range allocates nothing a partition: a buffer each [`LAID_BUFFER`] of the bytes it
    /// lays, and the same few more whatever partitions it holds
    /// ([O175](../../../../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part),
    /// [O206](../../../../../docs/src/appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part))
    #[test]
    fn a_bodys_range_allocates_nothing_a_partition() {
        use crate::server::alloc_count::allocations_of;
        let mut beyond = Vec::new();
        for count in [1_000u64, 10_000] {
            let (partitions, _) = one_row_partitions(count);
            let body = PartitionBody::of(partitions, Vec::new()).expect("a walk's page is written");
            let len = body.len();
            // the range as the page's answer hands it to its connection's writer, counted
            let (range, allocations) = allocations_of(|| body.into_range(None, None));
            let buffers = (len as usize).div_ceil(LAID_BUFFER) as u64;
            eprintln!("{count} partitions: {allocations} allocations, {buffers} buffers, {} parts", range.parts().len());
            assert_eq!(range.len(), len, "the range is the body's bytes");
            // every root small, so a part a buffer of laid bytes
            assert!(
                range.parts().len() as u64 <= buffers,
                "{count} partitions in {} parts, {buffers} buffers",
                range.parts().len()
            );
            // and the allocations past its buffers
            assert!(allocations >= buffers, "{allocations} allocations for {buffers} buffers");
            beyond.push(allocations - buffers);
        }
        // the same few whatever the partitions
        assert_eq!(beyond[0], beyond[1], "allocations past the buffers of 1,000 and of 10,000 partitions' ranges");
        assert!(beyond[1] <= 4, "a range of 10,000 partitions made {} allocations past its buffers", beyond[1]);
    }

    /// A body's range, in partitions with pieces and in rows, is the body's bytes in every frame a
    /// writer cuts of it, and holds its page's draw until it is dropped (O175)
    #[test]
    fn a_bodys_range_is_its_bytes_and_holds_its_draw() {
        // a partitions body of whole partitions and one in pieces, holding a draw
        let budget = Budget::new("scan", 1 << 20);
        let permit = budget.try_draw(crate::shared::levels::LatencyLevel::Bulk, 4096).expect("the budget has room");
        let mut partitions: Vec<WalkedPartition> = one_row_partitions(2_000).0;
        partitions.insert(1, walked(1, &[0..40, 40..90, 90..91]));
        for (at, partition) in partitions.iter_mut().enumerate() {
            partition.key = at as u64;
        }
        let body = PartitionBody::of(partitions, vec![permit]).expect("a walk's page is written");
        let flat = body.to_aligned();
        let range = body.into_range(None, None);
        // a rows body of chunks of every padding
        let mut rows = super::super::rows::RowsBody::at(crate::shared::levels::LatencyLevel::Bulk);
        let mut flat_rows = Vec::new();
        for (at, root_len) in [37usize, 16, 1, 100_000, 15, 64].into_iter().enumerate() {
            let head = [at as u8; CHUNK_HEAD_LEN];
            let mut root = AlignedVec::new();
            root.extend_from_slice(&vec![(at as u8) ^ 0x5a; root_len]);
            flat_rows.extend_from_slice(&head);
            flat_rows.extend_from_slice(&root);
            flat_rows.extend_from_slice(&PADDING[..padding_of(root_len)]);
            rows.heads.push(head);
            rows.roots.push(super::super::kept_roots::KeptRoot::from(root));
            rows.len += (CHUNK_HEAD_LEN + root_len + padding_of(root_len)) as u64;
        }
        let mut rows_range = rows.into_range(None, None);
        // every frame a writer cuts of each, in order, is the body's bytes there
        let mut range = range;
        frames_are_bytes(&mut range, &flat);
        frames_are_bytes(&mut rows_range, &flat_rows);
        // the draw is held by the range once its frames are cut, until it goes
        assert_eq!(budget.used(), 4096, "the range holds its page's draw");
        drop(range);
        assert_eq!(budget.used(), 0, "a dropped range gives its page's draw back");
    }

    /// Every data frame a writer cuts of a range at each frame size, in order, is the bytes the
    /// range stands for there
    ///
    /// # Arguments
    ///
    /// * `range` - The range
    /// * `flat` - The bytes it stands for
    fn frames_are_bytes(range: &mut crate::server::objects::RangeParts, flat: &[u8]) {
        assert_eq!(range.len(), flat.len() as u64);
        for frame in [4_096usize, 64 << 10, 256 << 10, 1 << 20] {
            // each frame from where the last ended, the last one short
            let mut offset = 0;
            while offset < flat.len() {
                let len = frame.min(flat.len() - offset);
                let written: Vec<u8> = range
                    .window(offset as u64, len as u64)
                    .flat_map(|slice| slice.iter().copied())
                    .collect();
                assert!(written == flat[offset..offset + len], "the frame at {offset} of {frame}");
                offset += len;
            }
        }
    }

    /// A body keeps its page's draw from the scan budget until it is dropped, written or not
    #[test]
    fn a_body_holds_its_pages_draw_until_dropped() {
        // a page's draw, as a scan's page holds it
        let budget = Budget::new("scan", 1 << 20);
        let permit = budget.try_draw(crate::shared::levels::LatencyLevel::Bulk, 4096).expect("the budget has room");
        let body = PartitionBody::of(vec![walked(3, &[0..4])], vec![permit]).unwrap();
        assert_eq!((budget.used(), body.drawn()), (4096, 4096));
        // copying it out lets nothing go
        let _landed = body.to_aligned();
        assert_eq!(budget.used(), 4096);
        // dropping it does
        drop(body);
        assert_eq!(budget.used(), 0);
    }
}
