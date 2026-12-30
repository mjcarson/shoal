//! A scan's answer body: its chunks, and the partitions an unfiltered scan may ask for
//!
//! A scan's answer carries its rows in a body of **chunks**, each a 32 byte head and an rkyv root
//! padded to sixteen bytes, read into a buffer aligned to sixteen so every root is validated where
//! it lies ([W4](../../../../docs/src/future-work/scans/cursor-and-pages.md#a-chunk)). This module
//! is the body as both ends agree on it: the head ([`ChunkHead`]), and the client's reader of an
//! answer in partitions ([`PartitionPage`]), which a scan that asked for its table's partitions as
//! the walk hands them out decodes into the same rows a scan in rows would carry
//! ([F132](../../../../docs/src/features/whole-partitions-in-answers.md)). The frames that carry a
//! body, ~~`ScanPage` and `ScanAnswer`, are M24's~~ are [`ScanPage`] and [`ScanAnswer`]
//! ([`frames`]) since [F140](../../../../docs/src/features/scan-frames.md), and what a client
//! keeps of a scan between them is its [`ScanToken`] ([`token`]).
//!
//! # Invariants
//!
//! **No byte of a body is read before its length is checked, and no row is handed out before
//! every chunk of its page has validated.** A [`PartitionPage`] exists only once the whole body
//! passed, so a page asked again after its connection was cut hands out nothing twice.
//!
//! **Nothing is allocated past what the body can hold.** The spans a page keeps are bounded by
//! the body's length over [`CHUNK_MIN_BYTES`], never by a count the peer declared alone.
//!
//! **A root is validated as exactly its own bytes**, its padding apart, so no pointer in it can
//! reach another chunk; and every reserved byte, bit and pad byte is zero.
//!
//! **The layout is checked before anything else.** An answer naming another [`PARTITION_LAYOUT`]
//! is refused by name and none of it is read.
//!
//! **Every key a body hands out is one its page asked** ([`PageKeys`]): in a tablet the page asked
//! and its answer did not refuse, never before its tablet's cursor, so no node can have a scan hand
//! a row out twice ([item 431](../../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md)).

pub mod frames;
pub mod groups;
pub mod listing;
pub mod ordered;
pub mod rows;
pub mod token;

#[cfg(test)]
mod frame_tests;

pub use frames::{
    ScanAnswer, ScanBody, ScanCursor, ScanEnded, ScanFloor, ScanPage, ScanRefusal, ScanTarget,
    TabletSet, CLIENT_CAP_ORDERED_SCANS, CLIENT_CAP_SCANS, CLIENT_CAP_SCAN_AGGREGATES, MAX_SCAN_ANSWER_FRAME, MAX_SCAN_PAGE_FRAME, SCAN_ANSWER_HEAD_LEN, SCAN_BODY_BOUND,
    SCAN_DATA_FRAME_BYTES, SCAN_DEFAULT_ANSWER_BYTES, SCAN_DEFAULT_ROWS, SCAN_DEFAULT_WORK_BYTES,
    SCAN_MAP_REFUSED, SCAN_MAX_ANSWER_BYTES, SCAN_MAX_CURSORS, SCAN_MAX_FLOORS,
    SCAN_MAX_POSITION_BYTES, SCAN_MAX_ROWS, SCAN_MAX_SPEC_BYTES, SCAN_MAX_WORK_BYTES,
    SCAN_PAGES_A_CONNECTION, SCAN_PAGE_HEAD_LEN, SCAN_SHED_WAIT_LEAST,
};
pub use groups::{encode_groups, read_groups};
pub use listing::ListingPage;
pub use ordered::OrderedPage;
pub use rows::RowsPage;
pub use token::{ScanIdentity, ScanToken, TokenError};

use std::marker::PhantomData;
use std::num::NonZeroUsize;

use rkyv::util::AlignedVec;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;

use crate::shared::partitions::{
    ArchivedPartition, PartitionValidator, PartitionedRow, PARTITION_LAYOUT,
};
use crate::shared::placement::tablet_of;

/// The bytes of a chunk's head, ahead of its root
pub const CHUNK_HEAD_LEN: usize = 32;

/// What every root starts at and is padded to: rkyv lays a `u128` at a sixteen byte boundary
pub const CHUNK_ALIGN: usize = 16;

/// The fewest bytes a chunk takes: its head, and a root of at least one byte padded to sixteen
pub const CHUNK_MIN_BYTES: usize = CHUNK_HEAD_LEN + CHUNK_ALIGN;

/// A chunk's flag: the last row of a partition is in this chunk, and `through` names its key
pub const CHUNK_THROUGH: u8 = 1 << 0;

/// A chunk's flag: a piece of a sorted partition with more of it in the chunks after
pub const CHUNK_MORE: u8 = 1 << 1;

/// Every flag this build reads
const CHUNK_FLAGS: u8 = CHUNK_THROUGH | CHUNK_MORE;

/// The deepest a root's pointers may nest before it is refused
///
/// rkyv's validation and a B-tree's walk both recurse a frame a level, and a root off the network
/// could nest as deep as its bytes allow, which would overflow a client's stack, an abort rather
/// than an error. A partition's B-tree is about twelve levels at four billion rows and a row a few
/// more, so this is several times what any table's partition needs.
pub const PARTITION_MAX_DEPTH: usize = 64;

/// What a chunk's root holds
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ChunkKind {
    /// Rows encoded on the shard (`GetRows<P>`), only in an answer in rows (M24)
    Rows = 1,
    /// A whole partition, only in an answer in partitions
    Partition = 2,
    /// A piece of a sorted partition, only in an answer in partitions
    Piece = 3,
    /// A listing's entries (`GetRows<ListedObject>`), only in a listing's answer
    /// ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
    Entries = 4,
    /// An ordered page's entries (`GetRows<OrderedEntry>`, a group an entry), only in an ordered page's
    /// answer of entries ([F166](../../../../docs/src/features/ordered-pages.md))
    OrderedEntries = 5,
    /// The groups an aggregate's page met (`Vec<GroupEntry>`), its head's rows the groups in it, only in a
    /// grouped page's answer ([F191](../../../../docs/src/features/grouped-aggregates.md))
    Groups = 6,
}

impl ChunkKind {
    /// The kind a head's byte names, if this build reads it
    ///
    /// # Arguments
    ///
    /// * `raw` - The head's kind byte
    pub fn from_u8(raw: u8) -> Option<Self> {
        match raw {
            1 => Some(ChunkKind::Rows),
            2 => Some(ChunkKind::Partition),
            3 => Some(ChunkKind::Piece),
            4 => Some(ChunkKind::Entries),
            5 => Some(ChunkKind::OrderedEntries),
            6 => Some(ChunkKind::Groups),
            _ => None,
        }
    }
}

/// A chunk's fixed head of 32 little-endian bytes
///
/// | Bytes | Field |
/// | --- | --- |
/// | 0..4 | `length`: the root's bytes, its padding apart |
/// | 4..8 | `rows`: the rows in it |
/// | 8 | `kind` |
/// | 9 | `flags`: [`CHUNK_THROUGH`], [`CHUNK_MORE`] |
/// | 10..16 | reserved, zero |
/// | 16..24 | `through`: with [`CHUNK_THROUGH`], the key whose last row is in this chunk |
/// | 24..32 | reserved, zero: where a sort position would go |
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkHead {
    /// The root's bytes, its padding apart
    pub length: u32,
    /// The rows in it
    pub rows: u32,
    /// What its root holds
    pub kind: ChunkKind,
    /// Its flags
    pub flags: u8,
    /// With [`CHUNK_THROUGH`], the key whose last row is in this chunk; zero without
    pub through: u64,
}

impl ChunkHead {
    /// The head of a whole partition
    ///
    /// # Arguments
    ///
    /// * `length` - Its root's bytes
    /// * `rows` - Its live rows
    /// * `key` - Its key
    pub fn partition(length: u32, rows: u32, key: u64) -> Self {
        // a whole partition ends in its own chunk
        ChunkHead {
            length,
            rows,
            kind: ChunkKind::Partition,
            flags: CHUNK_THROUGH,
            through: key,
        }
    }

    /// The head of a piece of a sorted partition
    ///
    /// # Arguments
    ///
    /// * `length` - Its root's bytes
    /// * `rows` - Its live rows
    /// * `key` - Its partition's key
    /// * `last` - Whether it is the partition's last piece
    pub fn piece(length: u32, rows: u32, key: u64, last: bool) -> Self {
        // the last piece ends its partition, and every other has more after it
        let (flags, through) = if last {
            (CHUNK_THROUGH, key)
        } else {
            (CHUNK_MORE, 0)
        };
        ChunkHead {
            length,
            rows,
            kind: ChunkKind::Piece,
            flags,
            through,
        }
    }

    /// The head of a chunk of rows of an answer in rows
    /// ([F143](../../../../docs/src/features/scan-rows.md))
    ///
    /// # Arguments
    ///
    /// * `length` - Its root's bytes
    /// * `rows` - The rows in it
    /// * `through` - The last key whose rows end in this chunk, none when it ends inside the
    ///   only partition it holds rows of
    pub fn rows(length: u32, rows: u32, through: Option<u64>) -> Self {
        // a chunk that ends a partition says which, and one that ends inside its only one says none
        ChunkHead {
            length,
            rows,
            kind: ChunkKind::Rows,
            flags: if through.is_some() { CHUNK_THROUGH } else { 0 },
            through: through.unwrap_or(0),
        }
    }

    /// The head of a chunk of a listing's entries ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
    ///
    /// # Arguments
    ///
    /// * `length` - Its root's bytes
    /// * `entries` - The entries in it
    /// * `through` - The last key whose entries end in this chunk, none when it ends inside the
    ///   only row it holds entries of
    pub fn entries(length: u32, entries: u32, through: Option<u64>) -> Self {
        // a chunk of entries is a chunk of rows of another kind
        ChunkHead {
            kind: ChunkKind::Entries,
            ..ChunkHead::rows(length, entries, through)
        }
    }

    /// Whether a partition's last row is in this chunk
    pub fn is_through(&self) -> bool {
        self.flags & CHUNK_THROUGH != 0
    }

    /// Whether more of this piece's partition follows it
    pub fn is_more(&self) -> bool {
        self.flags & CHUNK_MORE != 0
    }

    /// The bytes its root and padding take after the head
    pub fn padded(&self) -> u64 {
        // a u32 rounded up to sixteen always fits a u64
        u64::from(self.length).next_multiple_of(CHUNK_ALIGN as u64)
    }

    /// The head as its 32 bytes
    pub fn encode(&self) -> [u8; CHUNK_HEAD_LEN] {
        // every reserved byte left zero
        let mut raw = [0u8; CHUNK_HEAD_LEN];
        raw[0..4].copy_from_slice(&self.length.to_le_bytes());
        raw[4..8].copy_from_slice(&self.rows.to_le_bytes());
        raw[8] = self.kind as u8;
        raw[9] = self.flags;
        raw[16..24].copy_from_slice(&self.through.to_le_bytes());
        raw
    }

    /// A head from its 32 bytes
    ///
    /// # Arguments
    ///
    /// * `raw` - The head's bytes
    ///
    /// # Errors
    ///
    /// Refuses a reserved byte or a flag this build does not read, and a kind it does not, by why.
    pub fn decode(raw: &[u8; CHUNK_HEAD_LEN]) -> Result<Self, &'static str> {
        // every reserved byte is zero, so a later build's field is never read as nothing
        if raw[10..16]
            .iter()
            .chain(&raw[24..32])
            .any(|byte| *byte != 0)
        {
            return Err("a chunk's reserved byte is set");
        }
        if raw[9] & !CHUNK_FLAGS != 0 {
            return Err("a chunk carries a flag this build does not read");
        }
        let kind =
            ChunkKind::from_u8(raw[8]).ok_or("a chunk is of a kind this build does not read")?;
        // the fields, little-endian
        Ok(ChunkHead {
            length: u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]),
            rows: u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]),
            kind,
            flags: raw[9],
            through: u64::from_le_bytes([
                raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
            ]),
        })
    }
}

/// The padding after a root of this many bytes
///
/// # Arguments
///
/// * `length` - The root's bytes
pub fn padding_of(length: usize) -> usize {
    // the bytes up to the next multiple of sixteen
    length.next_multiple_of(CHUNK_ALIGN) - length
}

/// A root validated as `P` where it lies, its pointers nested at most `depth` deep
///
/// # Arguments
///
/// * `bytes` - Exactly the root's bytes
/// * `depth` - The deepest its pointers may nest
///
/// # Errors
///
/// Fails if the bytes are not a valid `P`, or nest deeper than `depth`.
fn validate<P>(bytes: &[u8], depth: usize) -> Result<&P, rkyv::rancor::Error>
where
    P: rkyv::Portable + for<'a> rkyv::bytecheck::CheckBytes<PartitionValidator<'a>>,
{
    // the validator `rkyv::access` builds, with a bound on how deep it follows a pointer
    let mut validator = Validator::new(
        ArchiveValidator::with_max_depth(bytes, NonZeroUsize::new(depth)),
        SharedValidator::new(),
    );
    rkyv::api::access_with_context::<P, _, rkyv::rancor::Error>(bytes, &mut validator)
}

/// What a page asked, which every key its answer's body hands out is held to
/// ([item 431](../../../../docs/src/appendix/resolved/scanned-keys-held-to-their-page.md))
///
/// A page reads only the tablets it asks, and never one its answer refused, and goes on in each from
/// where its cursor left it, so a key anywhere else is a row the node was not asked for: one another
/// page of the scan hands out too, or one no tablet the scan reads holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageKeys<'a> {
    /// The tablets the page asked
    pub tablets: &'a TabletSet,
    /// The tablets its answer refused, ascending
    pub refusals: &'a [ScanRefusal],
    /// The page's cursors, ascending
    pub cursors: &'a [ScanCursor],
}

impl<'a> PageKeys<'a> {
    /// Every key of every tablet, no tablet refused and none read part way: what a body is held to where
    /// no page asked it, as a test of the body alone or a node's own reading of what it wrote
    pub const ANY: PageKeys<'static> = PageKeys {
        tablets: &TabletSet::ALL,
        refusals: &[],
        cursors: &[],
    };

    /// What a page asked, as its answer left it
    ///
    /// # Arguments
    ///
    /// * `page` - The page the client sent
    /// * `answer` - Its answer, held to the page already
    #[must_use]
    pub fn of(page: &'a ScanPage, answer: &'a ScanAnswer) -> Self {
        PageKeys {
            tablets: &page.tablets,
            refusals: &answer.refusals,
            cursors: &page.cursors,
        }
    }

    /// Why a key could not be one its page hands out, if it could not
    ///
    /// # Arguments
    ///
    /// * `key` - A partition's key, as its hash
    /// * `keyed` - Whether its page goes on in each tablet by key from its cursor: every page but an
    ///   ordered one, whose cursor is a position in its order index (F166)
    ///
    /// # Errors
    ///
    /// A key in a tablet the page did not ask or its answer refused, or, on a keyed page, before its
    /// tablet's cursor or at a cursor that ended its partition, by name.
    pub fn hold(&self, key: u64, keyed: bool) -> Result<(), &'static str> {
        // a tablet is below the count, which fits its sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        let tablet = tablet_of(key) as u16;
        if !self.tablets.contains(tablet) {
            return Err("a row's partition is in a tablet its page did not ask");
        }
        // refusals ascend by tablet
        if self
            .refusals
            .binary_search_by_key(&tablet, |refusal| refusal.tablet)
            .is_ok()
        {
            return Err("a row's partition is in a tablet its answer refused");
        }
        if !keyed {
            return Ok(());
        }
        // a page goes on past its tablet's cursor, and inside the partition at it only when the page
        // before handed that partition out part way (F142); cursors ascend by key, and so by tablet
        let cursor = self
            .cursors
            .binary_search_by_key(&tablet, ScanCursor::tablet)
            .ok()
            .map(|index| &self.cursors[index]);
        if let Some(cursor) = cursor {
            if key < cursor.key {
                return Err("a row's partition is before its tablet's cursor");
            }
            if key == cursor.key && cursor.position.is_empty() {
                return Err("a row's partition is one its tablet's cursor already ended");
            }
        }
        Ok(())
    }
}

/// A page of rows over tablets 3, 5 and 7 and its answer, for a test of what a body's keys are held to:
/// 5 refused, 3 gone on past a partition its cursor ended, at the fifth key, and 7 inside one its cursor
/// cut, at the fifth key, which the page reached past to the ninth
#[cfg(test)]
fn held_page() -> (ScanPage, ScanAnswer) {
    use crate::shared::placement::tablet_range;
    use crate::shared::protocol::error::ErrorCode;
    let (three, seven) = (tablet_range(3).0, tablet_range(7).0);
    let page = ScanPage {
        page: uuid::Uuid::now_v7(),
        scan: uuid::Uuid::now_v7(),
        target: 1,
        fingerprint: 2,
        layout: 0,
        kind: ScanTarget::Table,
        level: None,
        latency: None,
        body: ScanBody::Rows,
        tablet_bits: 12,
        groups: false,
        rows: 0,
        answer_bytes: 0,
        work: 0,
        deadline_ms: 0,
        tablets: [3u16, 5, 7].into_iter().collect(),
        cursors: vec![
            ScanCursor::past(three + 5),
            ScanCursor {
                key: seven + 5,
                position: vec![1],
            },
        ],
        floors: Vec::new(),
        terms: Vec::new(),
        spec: Vec::new().into(),
    };
    let mut answer = ScanAnswer::empty(page.page, ScanBody::Rows, ScanEnded::Rows);
    answer.reached = Some(seven + 9);
    answer.refusals = vec![ScanRefusal {
        tablet: 5,
        code: ErrorCode::HostedElsewhere,
    }];
    (page, answer)
}

/// What an answer's head says of its body, which the body is held to
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageExpect<'a> {
    /// The partition layout the answer names
    pub layout: u64,
    /// The body's length its answer declared, heads and padding included
    pub body_len: u64,
    /// The chunks it holds
    pub chunks: u32,
    /// The partitions it hands out, a partition in pieces once
    pub partitions: u32,
    /// The rows it hands out
    pub rows: u32,
    /// The last key the page covered, which no partition of it is past
    pub reached: Option<u64>,
    /// The most a body may hold, set by the client from the page it asked for
    pub max_body: u64,
    /// Whether the answer carries a position: its page stopped inside the partition at
    /// `reached`, whose last piece in this body, if it has one, has more after it
    /// ([F142](../../../../docs/src/features/split-partitions.md))
    pub cut: bool,
    /// What its page asked, which every key it hands out is held to (item 431)
    pub keys: PageKeys<'a>,
}

/// Why a body in partitions was refused, none of its rows handed out
#[derive(Debug)]
pub enum PartitionBodyError {
    /// The answer names a partition layout this build does not read
    UnknownLayout {
        /// The layout it named
        layout: u64,
    },
    /// The body is longer than the page it answers may be
    TooLarge {
        /// The length it declared
        length: u64,
        /// The most the client allows it
        bound: u64,
    },
    /// The body breaks a rule of its chunks
    Malformed {
        /// The chunk it broke it in, counted from zero
        chunk: u32,
        /// Where that chunk starts in the body
        offset: u64,
        /// What it broke
        why: &'static str,
    },
    /// A chunk's root does not validate as its table's partition
    Invalid {
        /// The chunk, counted from zero
        chunk: u32,
        /// Where that chunk starts in the body
        offset: u64,
        /// What bytecheck found
        error: rkyv::rancor::Error,
    },
}

impl std::fmt::Display for PartitionBodyError {
    /// Say what was refused and where
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PartitionBodyError::UnknownLayout { layout } => write!(
                f,
                "an answer in partitions names layout {layout}, and this build reads only \
                 {PARTITION_LAYOUT}: ask again in rows"
            ),
            PartitionBodyError::TooLarge { length, bound } => write!(
                f,
                "an answer's body of {length} bytes is past its page's most of {bound}"
            ),
            PartitionBodyError::Malformed { chunk, offset, why } => {
                write!(
                    f,
                    "chunk {chunk} at byte {offset} of an answer's body: {why}"
                )
            }
            PartitionBodyError::Invalid {
                chunk,
                offset,
                error,
            } => write!(
                f,
                "chunk {chunk} at byte {offset} of an answer's body does not validate as its \
                 table's partition: {error}"
            ),
        }
    }
}

impl std::error::Error for PartitionBodyError {}

/// Where one validated root lies in its page's body
#[derive(Debug, Clone, Copy)]
struct Root {
    /// Its first byte
    start: usize,
    /// Its bytes, its padding apart
    len: usize,
}

/// A page's answer in partitions, every chunk of it validated
///
/// The only way to one is [`PartitionPage::read`], which refuses the whole body if any of it is
/// wrong, so holding one means every row in it may be handed out. Its rows are read where they
/// lie in the body, never copied.
pub struct PartitionPage<R: PartitionedRow> {
    /// The body, which never changes once read
    body: AlignedVec,
    /// Where each chunk's root lies, in the body's order
    roots: Vec<Root>,
    /// Each partition's key, in order, a partition in pieces once
    keys: Vec<u64>,
    /// The rows it hands out
    rows: u32,
    /// The row its partitions hold
    row: PhantomData<fn() -> R>,
}

impl<R: PartitionedRow> std::fmt::Debug for PartitionPage<R> {
    /// A page by its counts, not its bytes
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PartitionPage")
            .field("bytes", &self.body.len())
            .field("chunks", &self.roots.len())
            .field("partitions", &self.keys.len())
            .field("rows", &self.rows)
            .finish()
    }
}

/// A partition left part way by a piece with more after it
struct Open<'a, S> {
    /// Its key
    key: u64,
    /// The last sort key its pieces so far held
    last: &'a S,
}

impl<R: PartitionedRow> PartitionPage<R> {
    /// Read a body in partitions, refusing all of it unless every chunk is right
    ///
    /// # Arguments
    ///
    /// * `body` - The body, landed at the start of a buffer aligned to sixteen
    /// * `expect` - What its answer's head says of it
    ///
    /// # Errors
    ///
    /// Refuses the layout, the body's length and every chunk that breaks a rule, by name and by
    /// where, and every root that does not validate.
    #[allow(clippy::too_many_lines)]
    pub fn read(body: AlignedVec, expect: &PageExpect<'_>) -> Result<Self, PartitionBodyError> {
        // the layout first: another build's partitions are never read at all
        if expect.layout != PARTITION_LAYOUT {
            return Err(PartitionBodyError::UnknownLayout {
                layout: expect.layout,
            });
        }
        // then the body's length, against what its page may hold and what its answer declared
        if expect.body_len > expect.max_body {
            return Err(PartitionBodyError::TooLarge {
                length: expect.body_len,
                bound: expect.max_body,
            });
        }
        let len = body.len() as u64;
        let malformed = |chunk: u32, offset: u64, why: &'static str| {
            Err(PartitionBodyError::Malformed { chunk, offset, why })
        };
        if len != expect.body_len {
            return malformed(0, 0, "the body is not the length its answer declared");
        }
        if len % CHUNK_ALIGN as u64 != 0 {
            return malformed(
                0,
                0,
                "the body is not a whole number of sixteen byte blocks",
            );
        }
        // what may be allocated is bounded by the body, never by a count alone
        if u64::from(expect.chunks) > len / CHUNK_MIN_BYTES as u64 {
            return malformed(
                0,
                0,
                "the answer declares more chunks than its body can hold",
            );
        }
        let mut roots = Vec::with_capacity(expect.chunks as usize);
        let mut keys = Vec::with_capacity(expect.partitions.min(expect.chunks) as usize);
        // a partition left open by a piece with more after it, and the last partition's key
        let mut open: Option<Open<'_, <R::Partition as ArchivedPartition>::Sort>> = None;
        let mut previous: Option<u64> = None;
        let mut rows: u64 = 0;
        let mut offset: u64 = 0;
        let mut chunk: u32 = 0;
        while offset < len {
            // a chunk past the count its answer declared is a body that trails
            if chunk == expect.chunks {
                return malformed(
                    chunk,
                    offset,
                    "the body holds more chunks than its answer declared",
                );
            }
            // the head, inside the body; every offset is below the body's length, so it fits a usize
            let start = offset as usize;
            let Some(head) = body.get(start..start + CHUNK_HEAD_LEN) else {
                return malformed(chunk, offset, "a chunk's head runs past the body");
            };
            let mut raw = [0u8; CHUNK_HEAD_LEN];
            raw.copy_from_slice(head);
            let head = match ChunkHead::decode(&raw) {
                Ok(head) => head,
                Err(why) => return malformed(chunk, offset, why),
            };
            // the root and its padding, inside the body
            if head.length == 0 {
                return malformed(chunk, offset, "a chunk's root is empty");
            }
            let root_start = offset + CHUNK_HEAD_LEN as u64;
            let root_end = root_start + u64::from(head.length);
            let end = root_start + head.padded();
            if end > len {
                return malformed(chunk, offset, "a chunk's root runs past the body");
            }
            let (root_start, root_end, end) =
                (root_start as usize, root_end as usize, end as usize);
            if body[root_end..end].iter().any(|byte| *byte != 0) {
                return malformed(chunk, offset, "a chunk's padding is not zero");
            }
            // what the head says of itself
            if head.rows == 0 {
                return malformed(chunk, offset, "a chunk holds no rows");
            }
            match head.kind {
                ChunkKind::Rows | ChunkKind::Entries | ChunkKind::OrderedEntries | ChunkKind::Groups => {
                    return malformed(chunk, offset, "a chunk of rows in an answer in partitions");
                }
                ChunkKind::Partition => {
                    if !head.is_through() || head.is_more() {
                        return malformed(
                            chunk,
                            offset,
                            "a whole partition does not end in its chunk",
                        );
                    }
                }
                ChunkKind::Piece => {
                    if !<R::Partition as ArchivedPartition>::PIECES {
                        return malformed(
                            chunk,
                            offset,
                            "a piece of a partition that never comes in pieces",
                        );
                    }
                    if head.is_through() == head.is_more() {
                        return malformed(
                            chunk,
                            offset,
                            "a piece neither ends its partition nor has more after it",
                        );
                    }
                }
            }
            if !head.is_through() && head.through != 0 {
                return malformed(chunk, offset, "a chunk names a key it does not end");
            }
            // the root, validated as exactly its own bytes, its depth bounded, its B-tree's stored
            // count held to its entries by rkyv's own check (Resolved #368)
            let partition =
                match validate::<R::Partition>(&body[root_start..root_end], PARTITION_MAX_DEPTH) {
                    Ok(partition) => partition,
                    Err(error) => {
                        return Err(PartitionBodyError::Invalid {
                            chunk,
                            offset,
                            error,
                        })
                    }
                };
            // what the partition holds, in one pass
            let key = partition.key();
            let judged = partition.judge();
            if judged.tombstones > 0 {
                return malformed(chunk, offset, "a partition handed out holds a tombstone");
            }
            if !judged.ordered {
                return malformed(chunk, offset, "a partition's sort keys are out of order");
            }
            if judged.live as u64 != u64::from(head.rows) {
                return malformed(
                    chunk,
                    offset,
                    "a chunk's rows are not the live rows its root holds",
                );
            }
            if head.is_through() && head.through != key {
                return malformed(
                    chunk,
                    offset,
                    "a chunk ends a key that is not its partition's",
                );
            }
            if expect.reached.is_some_and(|reached| key > reached) {
                return malformed(
                    chunk,
                    offset,
                    "a partition's key is past the last key its page covered",
                );
            }
            // and in a tablet its page asked and its answer did not refuse, from its cursor on (item 431)
            if let Err(why) = expect.keys.hold(key, true) {
                return malformed(chunk, offset, why);
            }
            // a piece goes on the partition left open, and anything else starts a partition
            match open.take() {
                Some(left) => {
                    if head.kind != ChunkKind::Piece || key != left.key {
                        return malformed(chunk, offset, "a partition's pieces are interrupted");
                    }
                    if judged.first.is_none_or(|first| first <= left.last) {
                        return malformed(
                            chunk,
                            offset,
                            "a piece's rows do not sort after the piece before it",
                        );
                    }
                }
                None => {
                    if head.kind == ChunkKind::Piece && !head.is_more() {
                        return malformed(
                            chunk,
                            offset,
                            "a partition's last piece has no piece before it",
                        );
                    }
                    if previous.is_some_and(|previous| key <= previous) {
                        return malformed(
                            chunk,
                            offset,
                            "a page's partitions are out of key order",
                        );
                    }
                    previous = Some(key);
                    keys.push(key);
                }
            }
            // a piece with more after it leaves its partition open at its last sort key
            if head.is_more() {
                let Some(last) = judged.last else {
                    return malformed(
                        chunk,
                        offset,
                        "a piece with more after it holds no sort key",
                    );
                };
                open = Some(Open { key, last });
            }
            rows += u64::from(head.rows);
            roots.push(Root {
                start: root_start,
                len: root_end - root_start,
            });
            offset = end as u64;
            chunk += 1;
        }
        // and the body as a whole, against its answer
        // only a page that stopped inside a partition, at the key it reached, ends inside one
        if let Some(open) = &open {
            if !expect.cut || expect.reached != Some(open.key) {
                return malformed(chunk, offset, "the body ends inside a partition's pieces");
            }
        }
        if chunk != expect.chunks {
            return malformed(
                chunk,
                offset,
                "the body holds fewer chunks than its answer declared",
            );
        }
        if keys.len() as u64 != u64::from(expect.partitions) {
            return malformed(
                chunk,
                offset,
                "the body's partitions are not those its answer declared",
            );
        }
        if rows != u64::from(expect.rows) {
            return malformed(
                chunk,
                offset,
                "the body's rows are not those its answer declared",
            );
        }
        Ok(PartitionPage {
            body,
            roots,
            keys,
            rows: expect.rows,
            row: PhantomData,
        })
    }

    /// Each partition's key, in order, a partition in pieces once
    pub fn partition_keys(&self) -> &[u64] {
        &self.keys
    }

    /// The rows it hands out
    pub fn len(&self) -> u32 {
        self.rows
    }

    /// Whether it hands out no row
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// The chunks it was read from
    pub fn chunks(&self) -> usize {
        self.roots.len()
    }

    /// Every archived partition and piece, in order, read where it lies
    pub fn partitions(&self) -> impl Iterator<Item = &R::Partition> {
        self.roots.iter().map(|root| {
            // SAFETY: `read` validated exactly these bytes as `R::Partition` with `rkyv::access`,
            // and the body is owned here and never written after, so the root is still valid
            unsafe {
                rkyv::access_unchecked::<R::Partition>(
                    &self.body[root.start..root.start + root.len],
                )
            }
        })
    }

    /// Every row it hands out, in its partitions' order and each partition's sort order, read
    /// where it lies
    pub fn rows(&self) -> impl Iterator<Item = &<R as rkyv::Archive>::Archived> {
        self.partitions()
            .flat_map(|partition| partition.live_values())
    }
}

impl<R> PartitionPage<R>
where
    R: PartitionedRow,
    <R as rkyv::Archive>::Archived:
        rkyv::Deserialize<R, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
{
    /// Every row it hands out, deserialized, in order
    ///
    /// # Errors
    ///
    /// Fails if a row cannot be deserialized, which a validated row only fails for an allocation.
    pub fn into_rows(self) -> Result<Vec<R>, rkyv::rancor::Error> {
        // as many rows as the page counted, each deserialized from where it lies
        let mut rows = Vec::with_capacity(self.rows as usize);
        for row in self.rows() {
            rows.push(rkyv::deserialize::<R, rkyv::rancor::Error>(row)?);
        }
        Ok(rows)
    }
}

impl<R: PartitionedRow> PartitionPage<R> {
    /// Every row it hands out as a projection of its table's rows, in order, each built once from where it lies: a
    /// whole row deserialized as it is, any other projection read out of its row's archive, never a row deserialized
    /// and then copied again
    /// ([O177](../../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page))
    ///
    /// # Errors
    ///
    /// Fails if a row cannot be deserialized, which a validated row only fails for an allocation.
    pub fn into_projected<P>(self) -> Result<Vec<P>, rkyv::rancor::Error>
    where
        P: crate::shared::traits::ShoalProjection<Row = R>,
        R: crate::shared::traits::ShoalTableSupport,
        <P as rkyv::Archive>::Archived: rkyv::Deserialize<P, rkyv::api::high::HighDeserializer<rkyv::rancor::Error>>,
    {
        // as many rows as the page counted, each built from where it lies
        let mut rows = Vec::with_capacity(self.rows as usize);
        for row in self.rows() {
            let projected = match P::ARCHIVED_IDENTITY {
                // a whole row is its own archive, deserialized once
                Some(identity) => rkyv::deserialize::<P, rkyv::rancor::Error>(identity(row))?,
                // and any other projection reads the fields it names out of its row's
                None => P::from_archived(row),
            };
            rows.push(projected);
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::partitions::{
        ArchivedSortedPartitionLayout, ArchivedUnsortedPartitionLayout, MaybeRow,
        SortedPartitionLayout, UnsortedPartitionLayout,
    };
    use rkyv::{Archive, Deserialize, Serialize};
    use std::collections::BTreeMap;

    /// A sorted table's row in these tests, with a field rkyv lays at sixteen bytes
    #[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
    struct Sorted {
        /// Laid out at sixteen bytes
        id: u128,
        /// Out of line bytes
        name: String,
    }

    impl PartitionedRow for Sorted {
        type Partition = ArchivedSortedPartitionLayout<u64, Sorted>;
    }

    /// An unsorted table's row in these tests
    #[derive(Debug, Clone, PartialEq, Archive, Serialize, Deserialize)]
    struct Single {
        /// Its value
        value: u64,
    }

    impl PartitionedRow for Single {
        type Partition = ArchivedUnsortedPartitionLayout<Single>;
    }

    /// Sort keys distinct enough to be found in a root's bytes
    const SORTS: [u64; 4] = [
        0x1111_2222_3333_4444,
        0x2222_3333_4444_5555,
        0x3333_4444_5555_6666,
        0x4444_5555_6666_7777,
    ];

    /// A sorted partition of rows at these sort keys, archived
    ///
    /// # Arguments
    ///
    /// * `key` - Its key
    /// * `sorts` - The sort keys of its rows
    fn sorted_root(key: u64, sorts: &[u64]) -> AlignedVec {
        let rows: BTreeMap<u64, MaybeRow<Sorted>> = sorts
            .iter()
            .map(|sort| {
                // an id that never holds its sort key's bytes, so a test finds the key alone
                let row = Sorted {
                    id: u128::from(!*sort) << 64 | u128::from(key),
                    name: format!("row {sort:x}"),
                };
                (*sort, MaybeRow::Row(row))
            })
            .collect();
        rkyv::to_bytes::<rkyv::rancor::Error>(&SortedPartitionLayout {
            key,
            rows,
            size: 0,
            check_disk: false,
            tombstones: 0,
        })
        .expect("a partition archives")
    }

    /// An unsorted partition of one row, archived
    ///
    /// # Arguments
    ///
    /// * `key` - Its key
    fn single_root(key: u64) -> AlignedVec {
        rkyv::to_bytes::<rkyv::rancor::Error>(&UnsortedPartitionLayout {
            key,
            row: MaybeRow::Row(Single { value: key * 3 }),
            size: 33,
        })
        .expect("a partition archives")
    }

    /// A body of these chunks, and what its answer would say of it
    ///
    /// # Arguments
    ///
    /// * `chunks` - Each chunk's head and root
    fn body_of(chunks: &[(ChunkHead, AlignedVec)]) -> (AlignedVec, PageExpect<'static>) {
        let mut body = AlignedVec::new();
        let mut partitions = 0;
        let mut open = false;
        let mut rows = 0;
        for (head, root) in chunks {
            // the head, the root and its padding, as a shard writes them
            body.extend_from_slice(&head.encode());
            body.extend_from_slice(root);
            body.extend_from_slice(&[0u8; CHUNK_ALIGN][..padding_of(root.len())]);
            // a partition counts once, at the first chunk no piece before it left open
            if !open {
                partitions += 1;
            }
            open = head.is_more();
            rows += head.rows;
        }
        let expect = PageExpect {
            layout: PARTITION_LAYOUT,
            body_len: body.len() as u64,
            chunks: chunks.len() as u32,
            partitions,
            rows,
            // a page whose cursor covered every key; a test of `reached` lowers it
            reached: Some(u64::MAX),
            max_body: body.len() as u64,
            cut: false,
            keys: PageKeys::ANY,
        };
        (body, expect)
    }

    /// A page of a whole partition and one in two pieces, as a walk hands them out
    fn sorted_chunks() -> Vec<(ChunkHead, AlignedVec)> {
        let whole = sorted_root(10, &SORTS[..2]);
        let first = sorted_root(20, &SORTS[..2]);
        let last = sorted_root(20, &SORTS[2..]);
        vec![
            (ChunkHead::partition(whole.len() as u32, 2, 10), whole),
            (ChunkHead::piece(first.len() as u32, 2, 20, false), first),
            (ChunkHead::piece(last.len() as u32, 2, 20, true), last),
        ]
    }

    /// Read a body, expecting it refused for this reason
    ///
    /// # Arguments
    ///
    /// * `body` - The body
    /// * `expect` - What its answer says
    /// * `why` - Part of the reason it should be refused for
    fn refused<R: PartitionedRow>(body: AlignedVec, expect: &PageExpect<'_>, why: &str) {
        match PartitionPage::<R>::read(body, expect) {
            Ok(page) => panic!("a body that should be refused for {why:?} read as {page:?}"),
            Err(error) => {
                let said = error.to_string();
                assert!(said.contains(why), "refused for {said:?}, not {why:?}");
            }
        }
    }

    /// A body's bytes with one chunk's head changed, and the body otherwise the same
    ///
    /// # Arguments
    ///
    /// * `chunks` - The chunks
    /// * `index` - The chunk whose head to change
    /// * `change` - What to change in its encoded head
    fn with_head(
        chunks: &[(ChunkHead, AlignedVec)],
        index: usize,
        change: impl Fn(&mut [u8; CHUNK_HEAD_LEN]),
    ) -> (AlignedVec, PageExpect<'static>) {
        let (mut body, expect) = body_of(chunks);
        // the chunk's head lies after every chunk before it
        let at: usize = chunks[..index]
            .iter()
            .map(|(_, root)| CHUNK_HEAD_LEN + root.len() + padding_of(root.len()))
            .sum();
        let mut raw = [0u8; CHUNK_HEAD_LEN];
        raw.copy_from_slice(&body[at..at + CHUNK_HEAD_LEN]);
        change(&mut raw);
        body[at..at + CHUNK_HEAD_LEN].copy_from_slice(&raw);
        (body, expect)
    }

    /// A chunk's head is its fields at Q36's offsets, little-endian, every reserved byte zero
    #[test]
    fn a_chunks_head_is_pinned_by_its_bytes() {
        let head = ChunkHead {
            length: 0x0403_0201,
            rows: 0x0807_0605,
            kind: ChunkKind::Piece,
            flags: CHUNK_THROUGH,
            through: 0x1817_1615_1413_1211,
        };
        let raw = head.encode();
        let mut want = [0u8; CHUNK_HEAD_LEN];
        want[..8].copy_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
        want[8] = 3;
        want[9] = 1;
        want[16..24].copy_from_slice(&[0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18]);
        assert_eq!(raw, want);
        assert_eq!(ChunkHead::decode(&raw), Ok(head));
        // the kinds and flags by number, as the wire carries them
        assert_eq!(
            (
                ChunkKind::Rows as u8,
                ChunkKind::Partition as u8,
                ChunkKind::Piece as u8,
                ChunkKind::Entries as u8,
                ChunkKind::OrderedEntries as u8,
                ChunkKind::Groups as u8
            ),
            (1, 2, 3, 4, 5, 6)
        );
        assert_eq!((CHUNK_THROUGH, CHUNK_MORE), (1, 2));
        assert_eq!((CHUNK_HEAD_LEN, CHUNK_ALIGN, CHUNK_MIN_BYTES), (32, 16, 48));
        // every reserved byte refused, one at a time
        for at in (10..16).chain(24..32) {
            let mut bad = raw;
            bad[at] = 1;
            assert!(ChunkHead::decode(&bad).is_err(), "reserved byte {at} read");
        }
        // and a flag or a kind this build does not read
        let mut bad = raw;
        bad[9] = 1 << 2;
        assert!(ChunkHead::decode(&bad).is_err());
        let mut bad = raw;
        bad[8] = 7;
        assert!(ChunkHead::decode(&bad).is_err());
    }

    /// A page of whole partitions and pieces hands out every row once, in order
    #[test]
    fn a_page_of_partitions_hands_out_its_rows_in_order() {
        let (body, expect) = body_of(&sorted_chunks());
        let page =
            PartitionPage::<Sorted>::read(body, &expect).expect("a page as a walk writes it reads");
        assert_eq!(page.partition_keys(), &[10, 20]);
        assert_eq!((page.len(), page.chunks()), (6, 3));
        // the whole partition's rows, then the pieces' in sort order
        let ids: Vec<u128> = page.rows().map(|row| row.id.to_native()).collect();
        let want: Vec<u128> = SORTS[..2]
            .iter()
            .map(|sort| u128::from(!*sort) << 64 | 10)
            .chain(SORTS.iter().map(|sort| u128::from(!*sort) << 64 | 20))
            .collect();
        assert_eq!(ids, want);
        // and deserialized
        let rows = page.into_rows().expect("validated rows deserialize");
        assert_eq!(rows.len(), 6);
        assert_eq!(rows[5].name, format!("row {:x}", SORTS[3]));
        // an unsorted page of two, and an empty one
        let first = single_root(5);
        let second = single_root(9);
        let (body, expect) = body_of(&[
            (ChunkHead::partition(first.len() as u32, 1, 5), first),
            (ChunkHead::partition(second.len() as u32, 1, 9), second),
        ]);
        let page = PartitionPage::<Single>::read(body, &expect).expect("an unsorted page reads");
        let values: Vec<u64> = page.rows().map(|row| row.value.to_native()).collect();
        assert_eq!(values, vec![15, 27]);
        let (body, mut expect) = body_of(&[]);
        expect.reached = None;
        let page = PartitionPage::<Single>::read(body, &expect).expect("an empty page reads");
        assert!(page.is_empty());
    }

    /// A page of partitions holding a key in a tablet its page did not ask, or one its answer refused,
    /// or before its tablet's cursor, hands out none of its rows, and one at a cursor that cut its
    /// partition reads (item 431)
    #[test]
    fn a_page_of_partitions_holding_a_key_outside_what_it_asked_hands_out_none() {
        use crate::shared::placement::tablet_range;
        let (three, four, five, seven) = (tablet_range(3).0, tablet_range(4).0, tablet_range(5).0, tablet_range(7).0);
        let (page, answer) = held_page();
        // a page of one unsorted partition a key, read under what the fixture page asked
        let read = |keys: &[u64]| {
            let chunks: Vec<(ChunkHead, AlignedVec)> = keys
                .iter()
                .map(|key| {
                    let root = single_root(*key);
                    (ChunkHead::partition(root.len() as u32, 1, *key), root)
                })
                .collect();
            let (body, expect) = body_of(&chunks);
            let expect = PageExpect {
                reached: answer.reached,
                keys: PageKeys::of(&page, &answer),
                ..expect
            };
            PartitionPage::<Single>::read(body, &expect).map(|page| page.len())
        };
        // past each cursor, and at the key of the partition the cut cursor left part way
        assert_eq!(read(&[three + 6, seven + 5, seven + 9]).expect("a page inside what it asked reads"), 3);
        // and each key outside it, by name
        for (keys, why) in [
            (&[three + 6, four + 1][..], "a tablet its page did not ask"),
            (&[five + 1], "a tablet its answer refused"),
            (&[three + 4], "before its tablet's cursor"),
            (&[three + 5], "its tablet's cursor already ended"),
        ] {
            match read(keys) {
                Err(PartitionBodyError::Malformed { why: said, .. }) => assert!(said.contains(why), "{said}, not {why}"),
                other => panic!("a key {why} was not refused: {other:?}"),
            }
        }
    }

    /// An answer naming a layout this build does not write is refused before a byte is read
    #[test]
    fn a_partition_layout_the_client_does_not_know_is_refused_by_name() {
        let (body, mut expect) = body_of(&sorted_chunks());
        expect.layout = PARTITION_LAYOUT ^ 1;
        match PartitionPage::<Sorted>::read(body, &expect) {
            Err(PartitionBodyError::UnknownLayout { layout }) => {
                assert_eq!(layout, PARTITION_LAYOUT ^ 1);
            }
            other => panic!("another layout read as {other:?}"),
        }
        // and the refusal names both layouts, and what to do instead
        let said = PartitionBodyError::UnknownLayout { layout: 7 }.to_string();
        assert!(said.contains("layout 7") && said.contains(&PARTITION_LAYOUT.to_string()));
        assert!(said.contains("ask again in rows"));
    }

    /// Every rule a body's chunks keep, each broken alone, refuses the whole page by name
    #[test]
    #[allow(clippy::too_many_lines)]
    fn a_chunk_that_does_not_validate_hands_out_no_row_of_its_page() {
        let chunks = sorted_chunks();
        // the body's own length, against its answer and its bound
        let (body, mut expect) = body_of(&chunks);
        expect.max_body -= 16;
        assert!(matches!(
            PartitionPage::<Sorted>::read(body, &expect),
            Err(PartitionBodyError::TooLarge { .. })
        ));
        let (body, mut expect) = body_of(&chunks);
        expect.body_len -= 16;
        refused::<Sorted>(body, &expect, "not the length its answer declared");
        let (mut body, mut expect) = body_of(&chunks);
        body.extend_from_slice(&[0u8; 8]);
        expect.body_len += 8;
        expect.max_body += 8;
        refused::<Sorted>(body, &expect, "sixteen byte blocks");
        let (body, mut expect) = body_of(&chunks);
        expect.chunks = (body.len() / CHUNK_MIN_BYTES) as u32 + 1;
        refused::<Sorted>(body, &expect, "more chunks than its body can hold");
        // the counts, against the body
        let (body, mut expect) = body_of(&chunks);
        expect.chunks -= 1;
        refused::<Sorted>(body, &expect, "more chunks than its answer declared");
        let (body, mut expect) = body_of(&chunks[..1]);
        expect.chunks += 1;
        refused::<Sorted>(body, &expect, "fewer chunks than its answer declared");
        let (body, mut expect) = body_of(&chunks);
        expect.partitions += 1;
        refused::<Sorted>(body, &expect, "partitions are not those");
        let (body, mut expect) = body_of(&chunks);
        expect.rows += 1;
        refused::<Sorted>(body, &expect, "rows are not those");
        let (body, mut expect) = body_of(&chunks);
        expect.reached = Some(15);
        refused::<Sorted>(body, &expect, "past the last key its page covered");
        // a head's reserved bytes, flags and kinds
        let (body, expect) = with_head(&chunks, 1, |raw| raw[12] = 1);
        refused::<Sorted>(body, &expect, "reserved byte");
        let (body, expect) = with_head(&chunks, 1, |raw| raw[9] |= 1 << 5);
        refused::<Sorted>(body, &expect, "a flag this build does not read");
        let (body, expect) = with_head(&chunks, 0, |raw| raw[8] = 9);
        refused::<Sorted>(body, &expect, "a kind this build does not read");
        let (body, expect) = with_head(&chunks, 0, |raw| raw[8] = ChunkKind::Rows as u8);
        refused::<Sorted>(body, &expect, "a chunk of rows");
        // a head's lengths and counts
        let (body, expect) = with_head(&chunks, 0, |raw| {
            raw[0..4].copy_from_slice(&0u32.to_le_bytes())
        });
        refused::<Sorted>(body, &expect, "root is empty");
        let (body, expect) = with_head(&chunks, 2, |raw| {
            raw[0..4].copy_from_slice(&u32::MAX.to_le_bytes())
        });
        refused::<Sorted>(body, &expect, "runs past the body");
        let (body, expect) = with_head(&chunks, 0, |raw| {
            raw[4..8].copy_from_slice(&0u32.to_le_bytes())
        });
        refused::<Sorted>(body, &expect, "holds no rows");
        let (body, expect) = with_head(&chunks, 0, |raw| {
            raw[4..8].copy_from_slice(&3u32.to_le_bytes())
        });
        refused::<Sorted>(body, &expect, "not the live rows");
        // a whole partition that does not end, and a piece that both ends and goes on
        let (body, expect) = with_head(&chunks, 0, |raw| raw[9] = CHUNK_MORE);
        refused::<Sorted>(body, &expect, "does not end in its chunk");
        let (body, expect) = with_head(&chunks, 1, |raw| raw[9] = CHUNK_MORE | CHUNK_THROUGH);
        refused::<Sorted>(body, &expect, "neither ends its partition nor has more");
        let (body, expect) = with_head(&chunks, 1, |raw| raw[16] = 1);
        refused::<Sorted>(body, &expect, "names a key it does not end");
        let (body, expect) = with_head(&chunks, 0, |raw| {
            raw[16..24].copy_from_slice(&11u64.to_le_bytes())
        });
        refused::<Sorted>(body, &expect, "not its partition's");
        // pieces out of their order: interrupted, ended early, ending a body, starting alone
        let mut swapped = chunks.clone();
        swapped.swap(0, 1);
        let (body, expect) = body_of(&swapped);
        refused::<Sorted>(body, &expect, "interrupted");
        let (body, expect) = body_of(&chunks[..2]);
        refused::<Sorted>(body, &expect, "ends inside a partition's pieces");
        let (body, expect) = body_of(&[chunks[0].clone(), chunks[2].clone()]);
        refused::<Sorted>(body, &expect, "last piece has no piece before it");
        // a piece whose rows do not sort after the piece before it
        let behind = sorted_root(20, &SORTS[1..2]);
        let (body, expect) = body_of(&[
            chunks[1].clone(),
            (ChunkHead::piece(behind.len() as u32, 1, 20, true), behind),
        ]);
        refused::<Sorted>(body, &expect, "do not sort after the piece before it");
        // partitions out of key order, and one twice
        let (body, expect) = body_of(&[chunks[1].clone(), chunks[2].clone(), chunks[0].clone()]);
        refused::<Sorted>(body, &expect, "out of key order");
        let (body, expect) = body_of(&[chunks[0].clone(), chunks[0].clone()]);
        refused::<Sorted>(body, &expect, "out of key order");
        // a tombstone handed out
        let mut rows = BTreeMap::new();
        rows.insert(
            SORTS[0],
            MaybeRow::Row(Sorted {
                id: 1,
                name: "a".into(),
            }),
        );
        rows.insert(SORTS[1], MaybeRow::Tombstone);
        let tombstoned = rkyv::to_bytes::<rkyv::rancor::Error>(&SortedPartitionLayout {
            key: 10,
            rows,
            size: 0,
            check_disk: false,
            tombstones: 1,
        })
        .unwrap();
        let (body, expect) = body_of(&[(
            ChunkHead::partition(tombstoned.len() as u32, 1, 10),
            tombstoned,
        )]);
        refused::<Sorted>(body, &expect, "holds a tombstone");
        // sort keys out of order, or twice, inside a root that validates: bytecheck checks a
        // B-tree's structure and never its order
        for (index, to) in [(1usize, SORTS[0] - 1), (1, SORTS[0])] {
            let mut root = sorted_root(10, &SORTS[..2]);
            let from = SORTS[index].to_le_bytes();
            let at = root
                .windows(8)
                .position(|window| window == from)
                .expect("a sort key lies in its root");
            root[at..at + 8].copy_from_slice(&to.to_le_bytes());
            let (body, expect) = body_of(&[(ChunkHead::partition(root.len() as u32, 2, 10), root)]);
            refused::<Sorted>(body, &expect, "sort keys are out of order");
        }
        // a root that does not validate
        let (mut body, expect) = body_of(&chunks[..1]);
        let root_len = chunks[0].1.len();
        for byte in &mut body[CHUNK_HEAD_LEN + root_len - 8..CHUNK_HEAD_LEN + root_len] {
            *byte = 0xff;
        }
        assert!(matches!(
            PartitionPage::<Sorted>::read(body, &expect),
            Err(PartitionBodyError::Invalid { chunk: 0, .. })
        ));
        // padding that is not zero
        let short = sorted_root(10, &SORTS[..1]);
        assert_ne!(
            padding_of(short.len()),
            0,
            "the test needs a root that pads"
        );
        let (mut body, expect) = body_of(&[(
            ChunkHead::partition(short.len() as u32, 1, 10),
            short.clone(),
        )]);
        let last = body.len() - 1;
        body[last] = 1;
        refused::<Sorted>(body, &expect, "padding is not zero");
        // a piece of a table whose partitions never come in pieces
        let single = single_root(5);
        let (body, expect) =
            body_of(&[(ChunkHead::piece(single.len() as u32, 1, 5, false), single)]);
        refused::<Single>(body, &expect, "never comes in pieces");
    }

    /// A root whose pointers nest past the bound is refused, before a walk could overflow a stack
    #[test]
    fn a_partition_nested_past_its_bound_is_refused() {
        // a partition of enough rows that its B-tree is several nodes deep
        let sorts: Vec<u64> = (1..=200).collect();
        let root = sorted_root(10, &sorts);
        // it validates under the bound, and not under a bound shallower than its tree
        assert!(
            validate::<ArchivedSortedPartitionLayout<u64, Sorted>>(&root, PARTITION_MAX_DEPTH)
                .is_ok()
        );
        assert!(validate::<ArchivedSortedPartitionLayout<u64, Sorted>>(&root, 2).is_err());
    }

    /// A partition whose stored count is below the entries its nodes hold is refused, not iterated
    ///
    /// rkyv's iterator counts down from the stored count, so a count below the entries overflowed
    /// it, which `every_byte_of_a_body_flipped_never_panics` found as a panic inside rkyv (item 368).
    /// rkyv 0.8.12's check never compared the two, so the reader walked the nodes to compare them
    /// itself; since 0.8.18 rkyv's check refuses the root at validation, before anything iterates it.
    #[test]
    fn a_partition_whose_count_is_not_its_entries_is_refused() {
        // two rows, their stored count found and lowered to one
        let mut root = sorted_root(10, &SORTS[..2]);
        let partition =
            rkyv::access::<ArchivedSortedPartitionLayout<u64, Sorted>, rkyv::rancor::Error>(&root)
                .unwrap();
        assert_eq!(partition.rows.len(), 2);
        let field = std::ptr::addr_of!(partition.rows) as usize - root.as_ptr() as usize;
        // the map is its root's offset (four bytes) then its count (four)
        let at = field + 4;
        assert_eq!(
            root[at..at + 4],
            2u32.to_le_bytes(),
            "the map's count lies after its root pointer"
        );
        root[at..at + 4].copy_from_slice(&1u32.to_le_bytes());
        let (body, expect) = body_of(&[(ChunkHead::partition(root.len() as u32, 2, 10), root)]);
        refused::<Sorted>(body, &expect, "B-tree map claimed to have 1 entries, but actually had 2");
    }

    /// No byte of a body, changed, makes its reader panic or read past it
    #[test]
    fn every_byte_of_a_body_flipped_never_panics() {
        // whole partitions and pieces, and a partition of inner nodes as well as leaves
        let deep: Vec<u64> = (1..=40).collect();
        let deep = sorted_root(30, &deep);
        let mut chunks = sorted_chunks();
        chunks.push((ChunkHead::partition(deep.len() as u32, 40, 30), deep));
        flipped::<Sorted>(&chunks);
        // and a page of unsorted partitions
        let first = single_root(5);
        let second = single_root(9);
        flipped::<Single>(&[
            (ChunkHead::partition(first.len() as u32, 1, 5), first),
            (ChunkHead::partition(second.len() as u32, 1, 9), second),
        ]);
    }

    /// Read a body with each of its bytes changed three ways, one at a time
    ///
    /// # Arguments
    ///
    /// * `chunks` - The chunks of the body to change
    fn flipped<R: PartitionedRow>(chunks: &[(ChunkHead, AlignedVec)]) {
        let (body, expect) = body_of(chunks);
        PartitionPage::<R>::read(body.clone(), &expect).expect("the body unchanged reads");
        for at in 0..body.len() {
            for flip in [0x01u8, 0x80, 0xff] {
                let mut bad = body.clone();
                bad[at] ^= flip;
                // refused or read, never a panic: a byte inside a row's own bytes may still read,
                // and then it hands out exactly the rows its answer declared
                if let Ok(page) = PartitionPage::<R>::read(bad, &expect) {
                    assert_eq!(page.rows().count(), expect.rows as usize);
                }
            }
        }
    }
}
