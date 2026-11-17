//! A page's answer in partitions, as a shard writes it
//!
//! An unfiltered, unprojected scan may ask for its answer in its table's partitions as the walk
//! hands them out ([F132](../../../../../docs/src/features/whole-partitions-in-answers.md)). The
//! walk has already made each one: an archived record handed out as it lies, a resident partition
//! encoded in steps, a fold's pieces. So the body is those buffers as they are, each behind a
//! chunk's head of 32 bytes and before its padding to sixteen, and the shard pays nothing past its
//! walk but the heads.
//!
//! # Invariants
//!
//! **A body holds its page's draw until it is dropped.** The draw is the page's buffers' share of
//! the scan budget, and those buffers are the body's roots, so a client that reads nothing keeps
//! the budget seeing the memory it holds (W4: a page's answer holds its draw until written).
//!
//! **No byte is copied.** [`PartitionBody::parts`] hands out the heads, the walk's own buffers
//! and a static padding, for a write of them in one call; [`PartitionBody::to_aligned`] copies
//! them into one buffer only for a reader in process.
//!
//! **A body is written only as a client's reader would read it**: a partition whole when its fold
//! made one piece, its pieces counted and in order, every count fitting its head. What would not
//! is an error, never a panic and never a body.

use rkyv::util::AlignedVec;

use crate::server::budget::Permit;
use crate::server::scans::OwedPage;
use crate::server::tables::walk::WalkedPartition;
use crate::server::ServerError;
use crate::shared::partitions::PARTITION_LAYOUT;
use crate::shared::protocol::scan::{padding_of, ChunkHead, CHUNK_ALIGN, CHUNK_HEAD_LEN};

/// The bytes a root is padded with
static PADDING: [u8; CHUNK_ALIGN] = [0u8; CHUNK_ALIGN];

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

/// What a page's answer holds until every root of its body is written or dropped: its draws on the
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

/// One root of an answer's body as its connection's writer holds it: the root where it lies, and
/// what the page's answer holds, which goes only once every root of the body is written or dropped
/// ([F144](../../../../../docs/src/features/scan-pages-on-the-wire.md))
pub(crate) struct HeldRoot<B> {
    /// The root's bytes
    pub(crate) bytes: B,
    /// What the page's answer holds: its draws and its place among its connection's pages
    pub(crate) _held: std::sync::Arc<AnswerHolds>,
}

impl<B: std::ops::Deref<Target = [u8]>> AsRef<[u8]> for HeldRoot<B> {
    /// The root's bytes
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// A body's chunks as the range a connection's writer streams: each head, each root where it
/// lies, and each root's padding as a run of zeros, nothing of a root copied
///
/// # Arguments
///
/// * `chunks` - Each chunk's encoded head and its root, in order
/// * `held` - What the page's answer holds, held by every root until the last is written or dropped, and
///   by the range itself when it holds no chunk
pub(crate) fn range_of<B>(
    chunks: impl Iterator<Item = ([u8; CHUNK_HEAD_LEN], B)>,
    held: AnswerHolds,
) -> crate::server::objects::RangeParts
where
    B: std::ops::Deref<Target = [u8]> + Send + 'static,
{
    use crate::shared::protocol::peer::chunk::ChunkBytes;
    let held = std::sync::Arc::new(held);
    let mut range = crate::server::objects::RangeParts::new();
    for (head, root) in chunks {
        let padding = padding_of(root.len()) as u64;
        range.push_bytes(ChunkBytes::Owned(head.to_vec()));
        range.push_bytes(ChunkBytes::Shared(bytes::Bytes::from_owner(HeldRoot {
            bytes: root,
            _held: held.clone(),
        })));
        range.push_zeros(padding);
    }
    // an answer of no chunk has no root to hold its place and its draws by, so its range holds them,
    // until its frame is written or dropped as a body's last root would
    // ([item 430](../../../../../docs/src/appendix/resolved/empty-answers-hold-their-place.md))
    if range.is_empty() {
        range.hold(held);
    }
    range
}

impl PartitionBody {
    /// The body as the range a connection's writer streams, holding the page's draw and its place
    /// among its connection's pages until its last frame is written or it is dropped (F144, item 380)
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
        // every piece of every partition in order, each behind its head
        let roots = self
            .partitions
            .into_iter()
            .flat_map(|partition| std::iter::once(partition.bytes).chain(partition.more));
        let held = AnswerHolds::of(self.drawn, owed, held_by);
        range_of(self.heads.into_iter().zip(roots), held)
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
        ChunkKind, PageExpect, PartitionPage, CHUNK_MORE, CHUNK_THROUGH,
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

    /// A piece of a sorted partition holding rows at these sort keys
    ///
    /// # Arguments
    ///
    /// * `key` - Its partition's key
    /// * `sorts` - Its rows' sort keys
    fn piece(key: u64, sorts: std::ops::Range<u64>) -> AlignedVec {
        let rows: BTreeMap<u64, MaybeRow<Row>> = sorts
            .map(|sort| {
                let row = Row {
                    sort,
                    name: format!("{key}/{sort}"),
                };
                (sort, MaybeRow::Row(row))
            })
            .collect();
        rkyv::to_bytes::<rkyv::rancor::Error>(&SortedPartitionLayout {
            key,
            rows,
            size: 0,
            check_disk: false,
            tombstones: 0,
        })
        .expect("a piece archives")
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
        }
    }

    /// What a client would be told of a body
    ///
    /// # Arguments
    ///
    /// * `body` - The body
    fn expect_of(body: &PartitionBody) -> PageExpect {
        PageExpect {
            layout: body.layout(),
            body_len: body.len(),
            chunks: body.chunks(),
            partitions: body.partitions(),
            rows: body.rows(),
            reached: body.keys().last(),
            max_body: body.len(),
            cut: false,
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

    /// A body keeps its page's draw from the scan budget until it is dropped, written or not
    #[test]
    fn a_body_holds_its_pages_draw_until_dropped() {
        // a page's draw, as a scan's page holds it
        let budget = Budget::new("scan", 1 << 20);
        let permit = budget.try_draw(4096).expect("the budget has room");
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
