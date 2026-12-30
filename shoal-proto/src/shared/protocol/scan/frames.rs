//! A scan's page and its answer on the client wire ([F140](../../../../../docs/src/features/scan-frames.md))
//!
//! A scan is read a page at a time, and a page is one request and one answer, to one shard, over
//! some of that shard's tablets ([W4](../../../../../docs/src/future-work/scans/cursor-and-pages.md)).
//! Two message types carry what is not rows, and F73's [`MessageType::Data`] frames carry what is:
//!
//! - **a [`ScanPage`]** is a fixed head of [`SCAN_PAGE_HEAD_LEN`] bytes - the page's id, the
//!   scan's, the table and its fingerprint, the body it asks for and its bounds - then a bitmap of
//!   the tablets it may read, a cursor for each it left part way, its groups' floors, the cursors'
//!   positions, an aggregate's terms, and the table's archived scan spec;
//! - **a [`ScanAnswer`]** is the page's id, a fixed head of [`SCAN_ANSWER_HEAD_LEN`] bytes - why
//!   the page ended, the last key it covered, what its body holds and what it read - then its
//!   groups, the tablets it refused, an aggregate's values, and the position it reached inside a
//!   partition it split. Its body, a run of chunks ([`super::ChunkHead`]), follows in data frames
//!   under the page's id; a page answered as an aggregate has none
//!   ([F156](../../../../../docs/src/features/shard-aggregates.md)).
//!
//! Neither head is an archive: every field is little-endian at a fixed offset, as an object
//! operation's is, so a build reads one with no schema in hand.
//!
//! # Invariants
//!
//! **A frame that cannot be right ends its connection**, on either side: a count past its cap,
//! sections that do not fill the frame, a reserved byte or bit set, a cursor outside the tablets
//! it was sent with or out of order, an id that is not a v7 UUID. A page that is well formed and
//! asks for something the node will not serve - other tablet bits, a listing, a bound past its
//! most, a layout the node does not write - is answered by name ([`ScanPage::refusal`]), and the
//! connection goes on.
//!
//! **Every length is judged before the bytes it counts are read**, and nothing is allocated by a
//! count alone: each count has a cap, and the sections must fill the frame exactly.
//!
//! **A client checks an answer against the page it asked before it allocates for its body**
//! ([`ScanAnswer::check_against`]).
//!
//! **A page's spec is never copied to be sent or read.** It is the frame's last section, so a client
//! writes a page as two parts, its head ([`ScanPage::encode_head`]) and its scan's own spec buffer, and a
//! node takes it as a slice of the frame it read ([`ScanPage::decode_shared`])
//! ([O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet)).

use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use uuid::Uuid;

use super::super::error::ErrorCode;
use super::super::read::ReadLevel;
use super::super::{Flags, Header, MessageType, ProtocolError, HEADER_LEN, QUERY_ID_LEN};
use super::CHUNK_MIN_BYTES;
use crate::shared::aggregates::{
    terms_len, write_terms, AggregateTerm, TermValue, AGGREGATE_TERM_BYTES, AGGREGATE_VALUE_BYTES,
    MAX_AGGREGATE_TERMS,
};
use crate::shared::levels::{LatencyLevel, RequestKind};
use crate::shared::groups::GroupAsk;
use crate::shared::partitions::PARTITION_LAYOUT;
use crate::shared::placement::{tablet_of, tablet_range, TABLET_BITS, TABLET_COUNT};

/// The client sends scan pages and reads their answers
///
/// Spent from the hello's capability byte after F80's object bit. A server grants it only beside
/// [`super::super::stream::CLIENT_CAP_STREAMS`], since an answer's body is a stream, and beside
/// [`super::super::cancel::CLIENT_CAP_CANCEL`], so a page its client dropped stops at its next
/// step rather than being read to its end.
pub const CLIENT_CAP_SCANS: u8 = 1 << 5;

/// The client sends pages answered as an aggregate's partials and reads their answers
/// ([F156](../../../../../docs/src/features/shard-aggregates.md))
///
/// Spent from the hello's capability byte after the scans' bit. A server grants it only beside
/// [`CLIENT_CAP_SCANS`], and a cluster's only once it activated
/// [`AGGREGATE_WIRE_VERSION`](super::super::AGGREGATE_WIRE_VERSION), since a node built before it ends a
/// connection that sends it such a page: a client sends one only on a connection granted this.
pub const CLIENT_CAP_SCAN_AGGREGATES: u8 = 1 << 6;

/// The client sends ordered pages, of target kind 3, and reads their answers
/// ([F166](../../../../../docs/src/features/ordered-pages.md))
///
/// The hello's last free bit. A server grants it only beside [`CLIENT_CAP_SCANS`], and a cluster's only
/// once it activated [`ORDERED_WIRE_VERSION`](super::super::ORDERED_WIRE_VERSION), since a node built
/// before it ends a connection that names target kind 3: a client sends one only on a connection granted
/// this, and a node ends one that sends it such a page ungranted.
pub const CLIENT_CAP_ORDERED_SCANS: u8 = 1 << 7;

/// The bytes of a page's fixed head, after the frame header
pub const SCAN_PAGE_HEAD_LEN: usize = 96;

/// The bytes of an answer's fixed head, after the frame header and the page's id
pub const SCAN_ANSWER_HEAD_LEN: usize = 80;

/// The bytes of a page's tablet bitmap: a bit a tablet
pub const SCAN_TABLETS_BYTES: usize = TABLET_COUNT / 8;

/// The bytes one cursor takes in its section: a key, its position's length, flags and four reserved
pub const SCAN_CURSOR_BYTES: usize = 16;

/// The bytes one floor, and one group of an answer, takes: a group and a boundary
pub const SCAN_FLOOR_BYTES: usize = 16;

/// The most cursors one page carries; a driver holding more splits them over pages
pub const SCAN_MAX_CURSORS: usize = 64;

/// The most floors one page carries, and the most groups one answer names
pub const SCAN_MAX_FLOORS: usize = 255;

/// The most bytes of a scan's archived spec
pub const SCAN_MAX_SPEC_BYTES: usize = 64 * 1024;

/// The most bytes of one cursor's position inside a partition
///
/// A position is the sort key a page stopped after inside a sorted partition it split across
/// pages. A page never stops after a row whose sort key encodes past this: it goes on to the next.
pub const SCAN_MAX_POSITION_BYTES: usize = 1024;

/// The rows a page hands out when its request names none
pub const SCAN_DEFAULT_ROWS: u32 = 1000;

/// The most rows a page may ask for
pub const SCAN_MAX_ROWS: u32 = 10_000;

/// The answer bytes a page is bounded by when its request names none
pub const SCAN_DEFAULT_ANSWER_BYTES: u32 = 1024 * 1024;

/// The most answer bytes a page may ask for
pub const SCAN_MAX_ANSWER_BYTES: u32 = 4 * 1024 * 1024;

/// The bytes a page may read when its request names none
pub const SCAN_DEFAULT_WORK_BYTES: u32 = 4 * 1024 * 1024;

/// The most bytes a page may ask to read
///
/// A page that keeps nothing draws about its work from the scan budget, and a larger bound bought
/// no speed ([X19](../../../../../docs/src/future-work/scans/the-edges.md)).
pub const SCAN_MAX_WORK_BYTES: u32 = 4 * 1024 * 1024;

/// The most bytes of one data frame of an answer's body, under kernel TLS or not
///
/// One rule, so the kernel's encryption of a frame holds a core a quarter of a millisecond and a
/// connection's writer can turn to another answer between a page's frames.
pub const SCAN_DATA_FRAME_BYTES: usize = 256 * 1024;

/// The most pages of scans one connection may have in flight on its node
///
/// A node sheds a page past this `Shedding`, so one connection cannot queue pages without bound
/// ahead of its shards' scan classes, nor hold more than this many pages' answers of its node's
/// scan budget. A client holds its pages on each connection to it and opens another connection
/// for a scan that wants more, so a scan alone is never shed by it
/// ([item 386](../../../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md)). Both
/// peers read it here, so they never disagree.
pub const SCAN_PAGES_A_CONNECTION: usize = 8;

/// The least a client waits before it asks a shed scan page again, which bounds a shard's place queue too
///
/// A shard queues as many pages as its queue drains in this wait, so a page past the queue is shed only
/// where waiting in the queue would cost it more than its client's wait does
/// ([O220](../../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)).
/// Both peers read it here, so they never disagree.
pub const SCAN_SHED_WAIT_LEAST: Duration = Duration::from_millis(2);

/// The most bytes of any page's body, which a client holds an answer to before it allocates for
/// one and before it knows which page the answer is: a page's answer bytes at their most, and the
/// largest row a node admits past them at its default
pub const SCAN_BODY_BOUND: u64 = 2 * SCAN_MAX_ANSWER_BYTES as u64 + 64 * 1024 * 1024;

/// The most bytes of a page's frame after its header, which a server checks before it reads one
pub const MAX_SCAN_PAGE_FRAME: usize = SCAN_PAGE_HEAD_LEN
    + SCAN_TABLETS_BYTES
    + SCAN_MAX_CURSORS * SCAN_CURSOR_BYTES
    + SCAN_MAX_FLOORS * SCAN_FLOOR_BYTES
    + SCAN_MAX_CURSORS * SCAN_MAX_POSITION_BYTES
    + MAX_AGGREGATE_TERMS * AGGREGATE_TERM_BYTES
    + SCAN_MAX_SPEC_BYTES;

/// The most bytes of an answer's frame after its header and id: its head and every section full
pub const MAX_SCAN_ANSWER_FRAME: usize = SCAN_ANSWER_HEAD_LEN
    + SCAN_MAX_FLOORS * SCAN_FLOOR_BYTES
    + TABLET_COUNT * SCAN_REFUSAL_BYTES
    + TABLET_COUNT
    + MAX_AGGREGATE_TERMS * AGGREGATE_VALUE_BYTES
    + SCAN_MAX_POSITION_BYTES;

/// The bytes one refused tablet takes in an answer: the tablet and its code
pub const SCAN_REFUSAL_BYTES: usize = 4;

/// A page's flag: answer with each requested tablet's group
const PAGE_GROUPS: u16 = 1 << 0;

/// An answer's flag: `reached` names a key
const ANSWER_REACHED: u8 = 1 << 0;

/// An answer's flag: the map section is there
const ANSWER_MAP: u8 = 1 << 1;

/// A map entry of a tablet the page refused, which is in no group of the answer's
pub const SCAN_MAP_REFUSED: u8 = 255;

/// What a scan reads
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ScanTarget {
    /// A table's rows
    Table = 1,
    /// A bucket's listing, its target the bucket's id: answered since M26 in entries of its live objects,
    /// and by no build before it ([F158](../../../../../docs/src/features/bucket-listing-on-the-shard.md))
    Listing = 2,
    /// A declared order's range of one tablet, its target the table: answered since M27 from the tablet's
    /// order index, and by no build before it, which ends the connection that names it
    /// ([F166](../../../../../docs/src/features/ordered-pages.md))
    Ordered = 3,
}

impl ScanTarget {
    /// Parse a target's kind from the byte it was written as
    ///
    /// # Arguments
    ///
    /// * `raw` - The byte
    ///
    /// # Errors
    ///
    /// A byte naming no kind this build reads.
    pub const fn from_byte(raw: u8) -> Result<Self, ProtocolError> {
        match raw {
            1 => Ok(ScanTarget::Table),
            2 => Ok(ScanTarget::Listing),
            3 => Ok(ScanTarget::Ordered),
            _ => Err(ProtocolError::MalformedScan(
                "a scan names a target kind this build does not read",
            )),
        }
    }
}

/// What a scan's answer carries its rows as
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ScanBody {
    /// Rows encoded on the shard, its filter and projection applied there
    Rows = 0,
    /// The table's partitions as the walk hands them out, for an unfiltered, unprojected scan
    Partitions = 1,
    /// No rows: a count of the rows the filter kept and each of an aggregate's terms over them, in the
    /// answer's head and sections alone ([F156](../../../../../docs/src/features/shard-aggregates.md))
    Aggregate = 2,
}

impl ScanBody {
    /// Parse a body's kind from the byte it was written as
    ///
    /// # Arguments
    ///
    /// * `raw` - The byte
    ///
    /// # Errors
    ///
    /// A byte naming no body this build reads.
    pub const fn from_byte(raw: u8) -> Result<Self, ProtocolError> {
        match raw {
            0 => Ok(ScanBody::Rows),
            1 => Ok(ScanBody::Partitions),
            2 => Ok(ScanBody::Aggregate),
            _ => Err(ProtocolError::MalformedScan(
                "a scan names a body this build does not read",
            )),
        }
    }
}

/// Why a page ended
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ScanEnded {
    /// It handed out the rows it was bounded by
    Rows = 1,
    /// Its answer reached the bytes it was bounded by
    AnswerBytes = 2,
    /// It read the bytes it was bounded by
    Work = 3,
    /// It read every tablet it was asked that it did not refuse
    Tablets = 4,
    /// Its deadline came, or it waited a second for its device
    Deadline = 5,
    /// The scan budget could hold no more of it, part way
    Budget = 6,
}

impl ScanEnded {
    /// Parse why a page ended from the byte it was written as
    ///
    /// # Arguments
    ///
    /// * `raw` - The byte
    ///
    /// # Errors
    ///
    /// A byte naming no end this build reads.
    pub const fn from_byte(raw: u8) -> Result<Self, ProtocolError> {
        match raw {
            1 => Ok(ScanEnded::Rows),
            2 => Ok(ScanEnded::AnswerBytes),
            3 => Ok(ScanEnded::Work),
            4 => Ok(ScanEnded::Tablets),
            5 => Ok(ScanEnded::Deadline),
            6 => Ok(ScanEnded::Budget),
            _ => Err(ProtocolError::MalformedScan(
                "an answer ended for a reason this build does not read",
            )),
        }
    }

    /// The end's name, for a person and a counter
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            ScanEnded::Rows => "rows",
            ScanEnded::AnswerBytes => "answer bytes",
            ScanEnded::Work => "work",
            ScanEnded::Tablets => "tablets",
            ScanEnded::Deadline => "deadline",
            ScanEnded::Budget => "budget",
        }
    }
}

/// A set of tablets: a bit a tablet, as a page and a resume token carry it
#[derive(Clone, PartialEq, Eq)]
pub struct TabletSet {
    /// A bit a tablet, tablet `t` at bit `t % 64` of word `t / 64`
    words: [u64; TABLET_COUNT / 64],
}

impl TabletSet {
    /// A set of no tablets
    #[must_use]
    pub const fn new() -> Self {
        TabletSet {
            words: [0; TABLET_COUNT / 64],
        }
    }

    /// A set of every tablet
    #[must_use]
    pub const fn all() -> Self {
        TabletSet {
            words: [u64::MAX; TABLET_COUNT / 64],
        }
    }

    /// The set of every tablet, as a constant a `'static` borrow can name
    /// ([`PageKeys::ANY`](super::PageKeys::ANY))
    pub const ALL: TabletSet = TabletSet::all();

    /// Add a tablet, which must be below [`TABLET_COUNT`]
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    pub fn insert(&mut self, tablet: u16) {
        self.words[usize::from(tablet) / 64] |= 1 << (tablet % 64);
    }

    /// Take a tablet out
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    pub fn remove(&mut self, tablet: u16) {
        self.words[usize::from(tablet) / 64] &= !(1 << (tablet % 64));
    }

    /// Whether the set holds a tablet
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn contains(&self, tablet: u16) -> bool {
        // a tablet past the count is in no set
        usize::from(tablet) < TABLET_COUNT
            && self.words[usize::from(tablet) / 64] & (1 << (tablet % 64)) != 0
    }

    /// Whether the set holds no tablet
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.words.iter().all(|word| *word == 0)
    }

    /// How many tablets the set holds
    #[must_use]
    pub fn len(&self) -> usize {
        self.words
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum()
    }

    /// The set's lowest tablet
    #[must_use]
    pub fn first(&self) -> Option<u16> {
        self.iter().next()
    }

    /// The set's tablets, ascending
    pub fn iter(&self) -> impl Iterator<Item = u16> + '_ {
        self.words.iter().enumerate().flat_map(|(index, word)| {
            // each set bit of the word, lowest first
            let mut rest = *word;
            std::iter::from_fn(move || {
                if rest == 0 {
                    return None;
                }
                let bit = rest.trailing_zeros();
                rest &= rest - 1;
                // a tablet is below the count, which fits its sixteen bits
                #[allow(clippy::cast_possible_truncation)]
                let tablet = (index as u32 * 64 + bit) as u16;
                Some(tablet)
            })
        })
    }

    /// How many of the set's tablets are below one, which is a tablet's place in a page's map
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn rank(&self, tablet: u16) -> usize {
        // the whole words below the tablet's, then the bits below it in its own
        let word = usize::from(tablet) / 64;
        let below: usize = self.words[..word]
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum();
        let mask = (1u64 << (tablet % 64)) - 1;
        below + (self.words[word] & mask).count_ones() as usize
    }

    /// Write the set as the bitmap a frame carries: tablet `t` at bit `t % 8` of byte `t / 8`
    ///
    /// # Arguments
    ///
    /// * `bytes` - The frame's bytes so far
    pub fn write(&self, bytes: &mut Vec<u8>) {
        for word in &self.words {
            bytes.extend_from_slice(&word.to_le_bytes());
        }
    }

    /// Read a set from the bitmap a frame carries
    ///
    /// # Arguments
    ///
    /// * `bytes` - Exactly [`SCAN_TABLETS_BYTES`] bytes
    #[must_use]
    pub fn read(bytes: &[u8]) -> Self {
        let mut set = TabletSet::new();
        for (word, raw) in set.words.iter_mut().zip(bytes.chunks_exact(8)) {
            *word = le_u64(raw);
        }
        set
    }
}

impl Default for TabletSet {
    /// A set of no tablets
    fn default() -> Self {
        TabletSet::new()
    }
}

impl std::fmt::Debug for TabletSet {
    /// Write the set as its count and its lowest tablet, never as 4,096 bits
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "TabletSet({} from {:?})", self.len(), self.first())
    }
}

impl FromIterator<u16> for TabletSet {
    /// Gather tablets into a set
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets, each below [`TABLET_COUNT`]
    fn from_iter<I: IntoIterator<Item = u16>>(tablets: I) -> Self {
        let mut set = TabletSet::new();
        for tablet in tablets {
            set.insert(tablet);
        }
        set
    }
}

/// Where a scan left a tablet part way
///
/// The last key the scan covered in the tablet, which its next page starts past. With a
/// position, the partition at that key was handed out part way, up to the sort key the position
/// holds, and the next page goes on inside it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ScanCursor {
    /// The last key covered, whose top bits are its tablet
    pub key: u64,
    /// The last sort key handed out of the partition at `key`, in its table's archived form, or
    /// nothing when that partition was handed out whole
    pub position: Vec<u8>,
}

impl ScanCursor {
    /// A cursor past a whole key
    ///
    /// # Arguments
    ///
    /// * `key` - The last key covered
    #[must_use]
    pub const fn past(key: u64) -> Self {
        ScanCursor {
            key,
            position: Vec::new(),
        }
    }

    /// The cursor's tablet
    #[must_use]
    pub fn tablet(&self) -> u16 {
        // a tablet is below the count, which fits its sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        let tablet = tablet_of(self.key) as u16;
        tablet
    }
}

/// A group and a boundary in it: a floor a page is asked at, or the boundary a page was read at
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScanFloor {
    /// The tablet group
    pub group: u64,
    /// The applied index
    pub boundary: u64,
}

/// A tablet a page did not read, and why
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScanRefusal {
    /// The tablet
    pub tablet: u16,
    /// `StaleTopology`, `Unavailable`, `Quarantined` or `HostedElsewhere`
    pub code: ErrorCode,
}

/// Write cursors as their section, then nothing: their positions go in a section of their own
///
/// # Arguments
///
/// * `bytes` - The frame's bytes so far
/// * `cursors` - The cursors, ascending by key
pub(super) fn write_cursors(bytes: &mut Vec<u8>, cursors: &[ScanCursor]) {
    for cursor in cursors {
        bytes.extend_from_slice(&cursor.key.to_le_bytes());
        // a position's length was judged against its cap, which fits sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        bytes.extend_from_slice(&(cursor.position.len() as u16).to_le_bytes());
        // no flag and four reserved bytes
        bytes.extend_from_slice(&[0u8; 6]);
    }
}

/// Write cursors' positions as their section, one after another, padded to sixteen bytes
///
/// # Arguments
///
/// * `bytes` - The frame's bytes so far
/// * `cursors` - The cursors
pub(super) fn write_positions(bytes: &mut Vec<u8>, cursors: &[ScanCursor]) {
    let mut len = 0;
    for cursor in cursors {
        bytes.extend_from_slice(&cursor.position);
        len += cursor.position.len();
    }
    bytes.resize(bytes.len() + pad16(len), 0);
}

/// Write floors as their section
///
/// # Arguments
///
/// * `bytes` - The frame's bytes so far
/// * `floors` - The floors, ascending by group
pub(super) fn write_floors(bytes: &mut Vec<u8>, floors: &[ScanFloor]) {
    for floor in floors {
        bytes.extend_from_slice(&floor.group.to_le_bytes());
        bytes.extend_from_slice(&floor.boundary.to_le_bytes());
    }
}

/// The cursors' positions' bytes as their section carries them, padding included
///
/// # Arguments
///
/// * `cursors` - The cursors
pub(super) fn positions_len(cursors: &[ScanCursor]) -> usize {
    let len: usize = cursors.iter().map(|cursor| cursor.position.len()).sum();
    len + pad16(len)
}

/// Whether cursors and floors are ones a frame can carry: within their caps and in order
///
/// # Arguments
///
/// * `cursors` - The cursors
/// * `floors` - The floors
/// * `tablets` - The tablets every cursor must lie in
///
/// # Errors
///
/// The first thing that cannot be right.
pub(super) fn judge_sections(
    cursors: &[ScanCursor],
    floors: &[ScanFloor],
    tablets: &TabletSet,
) -> Result<(), ProtocolError> {
    if cursors.len() > SCAN_MAX_CURSORS {
        return Err(ProtocolError::MalformedScan(
            "a scan carries more cursors than a frame may",
        ));
    }
    if floors.len() > SCAN_MAX_FLOORS {
        return Err(ProtocolError::MalformedScan(
            "a scan carries more floors than a frame may",
        ));
    }
    // cursors ascend, at most one a tablet, each in a tablet the scan still has to read
    let mut last: Option<u16> = None;
    for cursor in cursors {
        let tablet = cursor.tablet();
        if last.is_some_and(|last| last >= tablet) {
            return Err(ProtocolError::MalformedScan(
                "a scan's cursors are out of order, or two are in one tablet",
            ));
        }
        if !tablets.contains(tablet) {
            return Err(ProtocolError::MalformedScan(
                "a scan's cursor is in a tablet it does not name",
            ));
        }
        if cursor.position.len() > SCAN_MAX_POSITION_BYTES {
            return Err(ProtocolError::MalformedScan(
                "a scan's cursor holds a position longer than a frame may carry",
            ));
        }
        last = Some(tablet);
    }
    // floors ascend by group, so each group is there once
    if floors.windows(2).any(|pair| pair[0].group >= pair[1].group) {
        return Err(ProtocolError::MalformedScan(
            "a scan's floors are out of order, or name a group twice",
        ));
    }
    Ok(())
}

/// Read cursors, floors and the cursors' positions from the sections a frame carries them in
///
/// # Arguments
///
/// * `bytes` - The bytes from the cursors' section on
/// * `cursors` - How many cursors the head counted, already judged against its cap
/// * `floors` - How many floors the head counted, already judged against its cap
///
/// # Errors
///
/// A section the bytes cannot hold, or a reserved byte that is not zero.
#[allow(clippy::type_complexity)]
pub(super) fn read_sections(
    bytes: &[u8],
    cursors: usize,
    floors: usize,
) -> Result<(Vec<ScanCursor>, Vec<ScanFloor>, usize), ProtocolError> {
    // the two sections of fixed entries first
    let fixed = cursors * SCAN_CURSOR_BYTES + floors * SCAN_FLOOR_BYTES;
    if bytes.len() < fixed {
        return Err(ProtocolError::MalformedScan(
            "a scan's cursors and floors do not fit its frame",
        ));
    }
    let mut read_cursors = Vec::with_capacity(cursors);
    let mut lengths = Vec::with_capacity(cursors);
    for raw in bytes[..cursors * SCAN_CURSOR_BYTES].chunks_exact(SCAN_CURSOR_BYTES) {
        // no flag is read by this build, and the reserved bytes are zero
        if raw[10..16].iter().any(|byte| *byte != 0) {
            return Err(ProtocolError::MalformedScan(
                "a scan's cursor sets a flag or a reserved byte",
            ));
        }
        let length = usize::from(u16::from_le_bytes([raw[8], raw[9]]));
        if length > SCAN_MAX_POSITION_BYTES {
            return Err(ProtocolError::MalformedScan(
                "a scan's cursor holds a position longer than a frame may carry",
            ));
        }
        read_cursors.push(ScanCursor::past(le_u64(&raw[..8])));
        lengths.push(length);
    }
    let read_floors = bytes[cursors * SCAN_CURSOR_BYTES..fixed]
        .chunks_exact(SCAN_FLOOR_BYTES)
        .map(|raw| ScanFloor {
            group: le_u64(&raw[..8]),
            boundary: le_u64(&raw[8..]),
        })
        .collect();
    // then the positions, one after another, padded to sixteen with zeros
    let total: usize = lengths.iter().sum();
    let padded = total + pad16(total);
    if bytes.len() < fixed + padded {
        return Err(ProtocolError::MalformedScan(
            "a scan's positions do not fit its frame",
        ));
    }
    let mut at = fixed;
    for (cursor, length) in read_cursors.iter_mut().zip(lengths) {
        cursor.position = bytes[at..at + length].to_vec();
        at += length;
    }
    if bytes[at..fixed + padded].iter().any(|byte| *byte != 0) {
        return Err(ProtocolError::MalformedScan(
            "a scan's positions are padded with something other than zeros",
        ));
    }
    Ok((read_cursors, read_floors, fixed + padded))
}

/// One page of a scan, as a client asks it
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanPage {
    /// The page's identity, a v7 UUID fresh for every ask, which its answer comes under and a
    /// cancel names
    pub page: Uuid,
    /// The scan's identity, a v7 UUID the same on every page of the scan and in its token
    pub scan: Uuid,
    /// The table's id, or a listing's bucket's
    pub target: u64,
    /// The table's own fingerprint, as the client's build has it
    pub fingerprint: u64,
    /// The partition layout the client reads when it asks for partitions, and zero otherwise
    pub layout: u64,
    /// What the scan reads
    pub kind: ScanTarget,
    /// The level the page is read at, or the table's policy when none
    pub level: Option<ReadLevel>,
    /// The latency level the page names, or its kind's default when none
    ///
    /// Written in the frame header's flags, never in the head, and named only to a node whose hello ack said it reads
    /// one: a build before levels ends the connection on any flag a page carries
    /// ([F173](../../../../../docs/src/features/latency-levels-on-the-wire.md)).
    pub latency: Option<LatencyLevel>,
    /// What the answer carries its rows as
    pub body: ScanBody,
    /// How many of a key's top bits name its tablet, as the client cuts them
    ///
    /// A page naming a count this build does not cut by is read no further than its head: its
    /// sections are left empty, and it is refused by name ([`ScanPage::refusal`]).
    pub tablet_bits: u8,
    /// Whether the answer is to name each requested tablet's group
    pub groups: bool,
    /// The rows the page may hand out, or zero for [`SCAN_DEFAULT_ROWS`]
    pub rows: u32,
    /// The bytes the answer's body may reach, or zero for [`SCAN_DEFAULT_ANSWER_BYTES`]
    pub answer_bytes: u32,
    /// The bytes the page may read, or zero for [`SCAN_DEFAULT_WORK_BYTES`]
    pub work: u32,
    /// The milliseconds the page may take on its shard, or zero for the server's
    pub deadline_ms: u32,
    /// The tablets the page may read, at least one
    pub tablets: TabletSet,
    /// A cursor for each tablet the scan left part way, ascending, at most one a tablet
    pub cursors: Vec<ScanCursor>,
    /// The scan's floors, ascending by group, each group once
    pub floors: Vec<ScanFloor>,
    /// An aggregate's terms, each a sum, a least or a greatest of one field, which only a page answered
    /// as an aggregate carries, at most [`MAX_AGGREGATE_TERMS`]
    pub terms: Vec<AggregateTerm>,
    /// The table's archived scan spec: its filter and its projection, shared with the scan that asks it
    /// and with the frame a node read it from, never copied for a page
    /// ([O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    pub spec: Bytes,
}

impl ScanPage {
    /// The rows the page may hand out
    #[must_use]
    pub const fn rows_bound(&self) -> u32 {
        if self.rows == 0 {
            SCAN_DEFAULT_ROWS
        } else {
            self.rows
        }
    }

    /// The bytes the page's answer may reach before the page ends
    #[must_use]
    pub const fn answer_bound(&self) -> u32 {
        if self.answer_bytes == 0 {
            SCAN_DEFAULT_ANSWER_BYTES
        } else {
            self.answer_bytes
        }
    }

    /// The most the page's answer may carry of a body: twice the answer bytes it asked, since a
    /// page may pass its bound by the partition it was reading, and the largest row a node admits
    /// past that, never more than any page's body may be
    ///
    /// The client holds a declared body to this before it allocates a byte of it, and the node
    /// holds its own answer to it before it sends one, so the two never disagree
    /// ([item 388](../../../../../docs/src/appendix/resolved/scan-body-held-to-its-page.md),
    /// [item 387](../../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md)).
    #[must_use]
    pub const fn body_bound(&self) -> u64 {
        // a page answered as an aggregate has no body: everything it answers is in its frame, but the groups of
        // one that asks for them (F191)
        if matches!(self.body, ScanBody::Aggregate) && !self.is_grouped() {
            return 0;
        }
        // a row's 64 MiB past twice the answer, the most a node's frame admits of one
        let bound = self.answer_bound() as u64 * 2 + 64 * 1024 * 1024;
        if bound < SCAN_BODY_BOUND {
            bound
        } else {
            SCAN_BODY_BOUND
        }
    }

    /// Whether the page asks an aggregate by group: an aggregate's page that bounds its answer's bytes, whose
    /// spec opens with its [`GroupAsk`] ([F191](../../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// Every bit a client and a node grant each other a capability by is spent, so a grouped page is one a node of
    /// a build before it refuses by name, before it reads the page's spec: that build refuses any aggregate's page
    /// that bounds its answer's bytes. **An aggregate's page never bounds them for any other reason.**
    #[must_use]
    pub const fn is_grouped(&self) -> bool {
        matches!(self.body, ScanBody::Aggregate) && self.answer_bytes != 0
    }

    /// What a grouped page groups by and counts, read from the front of its spec; none for any other page
    ///
    /// # Errors
    ///
    /// Why a node refuses the page: an ask it cannot read.
    pub fn group_ask(&self) -> Result<Option<GroupAsk>, &'static str> {
        if self.is_grouped() {
            GroupAsk::read(&self.spec).map(Some)
        } else {
            Ok(None)
        }
    }

    /// The bytes the page may read
    #[must_use]
    pub const fn work_bound(&self) -> u32 {
        if self.work == 0 {
            SCAN_DEFAULT_WORK_BYTES
        } else {
            self.work
        }
    }

    /// The kind of request the page is, which its latency level defaults by: a listing, an ordered
    /// page, an aggregate's partial, or a whole scan's page
    /// ([F173](../../../../../docs/src/features/latency-levels-on-the-wire.md))
    #[must_use]
    pub const fn request_kind(&self) -> RequestKind {
        // its target first, then what its answer is
        match (self.kind, self.body) {
            (ScanTarget::Listing, _) => RequestKind::Listing,
            (ScanTarget::Ordered, _) => RequestKind::Ordered,
            (ScanTarget::Table, ScanBody::Aggregate) => RequestKind::Aggregate,
            (ScanTarget::Table, _) => RequestKind::Scan,
        }
    }

    /// The latency level the page is read and answered at: the one it names, or its kind's default,
    /// Standard for an ordered page and Bulk for any other
    /// ([F173](../../../../../docs/src/features/latency-levels-on-the-wire.md),
    /// [F177](../../../../../docs/src/features/latency-levels-at-a-link.md))
    #[must_use]
    pub const fn latency_level(&self) -> LatencyLevel {
        LatencyLevel::or_default(self.latency, self.request_kind())
    }

    /// The cursor the page carries for a tablet, if it left that tablet part way
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn cursor_of(&self, tablet: u16) -> Option<&ScanCursor> {
        // cursors ascend by key, and so by tablet
        self.cursors
            .binary_search_by_key(&tablet, ScanCursor::tablet)
            .ok()
            .map(|index| &self.cursors[index])
    }

    /// Why a node refuses this page by name whatever its table, if it does
    ///
    /// What a well formed page can ask that no node of this build serves: tablets cut by another
    /// count of bits, a listing that asks for more than its entries, a layout this build does not
    /// write, a bound past its most. The table's own refusals - its grant, its fingerprint, a filter
    /// with partitions - are the server's, which knows the table.
    #[must_use]
    pub fn refusal(&self) -> Option<(ErrorCode, &'static str)> {
        if u32::from(self.tablet_bits) != TABLET_BITS {
            return Some((
                ErrorCode::InvalidRequest,
                "the scan cuts tablets by another count of bits than this node does",
            ));
        }
        // a listing is answered in entries and takes no filter, projection, partitions or aggregate,
        // so no spec is read for one (F158)
        if self.kind == ScanTarget::Listing && (self.body != ScanBody::Rows || !self.spec.is_empty()) {
            return Some((
                ErrorCode::InvalidRequest,
                "a listing is answered in entries, and takes no filter, projection, partitions or aggregate",
            ));
        }
        // an ordered page reads one tablet's range of its order index, answered in entries or in rows, its
        // spec its bounds, and at most one cursor, in its tablet, at a position its bounds hold (F166)
        if self.kind == ScanTarget::Ordered {
            if self.body != ScanBody::Rows || !self.terms.is_empty() {
                return Some((
                    ErrorCode::InvalidRequest,
                    "an ordered page is answered in entries or rows, never in partitions or as an aggregate",
                ));
            }
            if self.tablets.len() != 1 {
                return Some((ErrorCode::InvalidRequest, "an ordered page reads exactly one tablet"));
            }
            let Ok(spec) = crate::shared::ordered::OrderedSpec::decode(&self.spec) else {
                return Some((ErrorCode::InvalidRequest, "an ordered page's bounds cannot be read"));
            };
            if !spec.tablet().is_some_and(|tablet| self.tablets.contains(tablet)) {
                return Some((ErrorCode::InvalidRequest, "an ordered page's bounds are in another tablet than it reads"));
            }
            let placed = self.cursors.iter().all(|cursor| {
                cursor.key == crate::shared::placement::tablet_range(cursor.tablet()).0
                    && !cursor.position.is_empty()
                    && spec.holds(&cursor.position)
            });
            if self.cursors.len() > 1 || !placed {
                return Some((
                    ErrorCode::InvalidRequest,
                    "an ordered page's cursor is not its tablet's first key at a position its bounds hold",
                ));
            }
        }
        // a layout is named exactly when partitions are asked for, which decode held; the
        // layout itself is this build's or nothing is read
        if self.body == ScanBody::Partitions && self.layout != PARTITION_LAYOUT {
            return Some((
                ErrorCode::UnknownLayout,
                "the scan asks for partitions in a layout this node does not write",
            ));
        }
        if self.rows > SCAN_MAX_ROWS {
            return Some((
                ErrorCode::InvalidRequest,
                "the scan asks a page for more rows than a page may hand out",
            ));
        }
        // a page answered as an aggregate hands out no row, so it bounds none, and asks each term once; one that
        // bounds its answer's bytes asks for groups, whose ask opens its spec (F191)
        if self.body == ScanBody::Aggregate {
            if self.rows != 0 {
                return Some((
                    ErrorCode::InvalidRequest,
                    "an aggregate's page bounds rows it never hands out",
                ));
            }
            if let Err(why) = self.group_ask() {
                return Some((ErrorCode::InvalidRequest, why));
            }
            let twice = self
                .terms
                .iter()
                .enumerate()
                .any(|(index, term)| self.terms[..index].contains(term));
            if twice {
                return Some((
                    ErrorCode::InvalidRequest,
                    "an aggregate's page asks one term twice",
                ));
            }
        }
        if self.answer_bytes > SCAN_MAX_ANSWER_BYTES {
            return Some((
                ErrorCode::InvalidRequest,
                "the scan asks a page for more answer bytes than a page may carry",
            ));
        }
        if self.work > SCAN_MAX_WORK_BYTES {
            return Some((
                ErrorCode::InvalidRequest,
                "the scan asks a page to read more bytes than a page may",
            ));
        }
        None
    }

    /// The bytes of this page's frame in one buffer: the header, the head and its sections, the spec last
    ///
    /// A client writes its page as [`ScanPage::encode_head`] and its spec, two parts of one frame; this is
    /// the same bytes, for whatever wants them together.
    ///
    /// # Arguments
    ///
    /// * `max_frame_bytes` - The server's frame bound
    ///
    /// # Errors
    ///
    /// A page that cannot be right, which no client of this build may send, or a frame longer
    /// than the server accepts.
    pub fn encode(&self, max_frame_bytes: u32) -> Result<Vec<u8>, ProtocolError> {
        // the head and every section before the spec, then the spec
        let mut bytes = self.encode_head(max_frame_bytes)?;
        bytes.extend_from_slice(&self.spec);
        Ok(bytes)
    }

    /// The bytes of this page's frame before its spec: the header, whose length counts the spec, the head
    /// and every section before the spec, which follows them at a multiple of sixteen
    /// ([O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    ///
    /// # Arguments
    ///
    /// * `max_frame_bytes` - The server's frame bound
    ///
    /// # Errors
    ///
    /// A page that cannot be right, which no client of this build may send, or a frame longer
    /// than the server accepts.
    pub fn encode_head(&self, max_frame_bytes: u32) -> Result<Vec<u8>, ProtocolError> {
        // nothing is written that a server of this build would end the connection for
        self.judge()?;
        let body_len = SCAN_PAGE_HEAD_LEN
            + SCAN_TABLETS_BYTES
            + self.cursors.len() * SCAN_CURSOR_BYTES
            + self.floors.len() * SCAN_FLOOR_BYTES
            + positions_len(&self.cursors)
            + terms_len(self.terms.len())
            + self.spec.len();
        // a page's header carries its latency level alone, if it names one
        let header = Header::new(
            MessageType::ScanPage,
            LatencyLevel::flags(self.latency),
            body_len,
            max_frame_bytes,
        )?;
        // room for the spec too, for a caller that writes it into the same buffer
        let mut bytes = Vec::with_capacity(HEADER_LEN + body_len);
        bytes.extend_from_slice(&header.encode());
        // the fixed head
        bytes.extend_from_slice(self.page.as_bytes());
        bytes.extend_from_slice(self.scan.as_bytes());
        bytes.extend_from_slice(&self.target.to_le_bytes());
        bytes.extend_from_slice(&self.fingerprint.to_le_bytes());
        bytes.extend_from_slice(&self.layout.to_le_bytes());
        bytes.push(self.kind as u8);
        bytes.push(self.level.map_or(0, ReadLevel::as_byte));
        bytes.push(self.body as u8);
        bytes.push(self.tablet_bits);
        let flags = if self.groups { PAGE_GROUPS } else { 0 };
        bytes.extend_from_slice(&flags.to_le_bytes());
        // the counts were judged against their caps, which fit sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        {
            bytes.extend_from_slice(&(self.cursors.len() as u16).to_le_bytes());
            bytes.extend_from_slice(&(self.floors.len() as u16).to_le_bytes());
            bytes.extend_from_slice(&(self.terms.len() as u16).to_le_bytes());
        }
        bytes.extend_from_slice(&self.rows.to_le_bytes());
        bytes.extend_from_slice(&self.answer_bytes.to_le_bytes());
        bytes.extend_from_slice(&self.work.to_le_bytes());
        bytes.extend_from_slice(&self.deadline_ms.to_le_bytes());
        // the spec's length was judged against its cap, which fits thirty-two bits
        #[allow(clippy::cast_possible_truncation)]
        bytes.extend_from_slice(&(self.spec.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&[0u8; 8]);
        // the sections, the spec after them at a multiple of sixteen
        self.tablets.write(&mut bytes);
        write_cursors(&mut bytes, &self.cursors);
        write_floors(&mut bytes, &self.floors);
        write_positions(&mut bytes, &self.cursors);
        write_terms(&mut bytes, &self.terms);
        Ok(bytes)
    }

    /// Read a page from its frame's header and body
    ///
    /// Judges only what a well formed frame has to be; what the node serves is
    /// [`ScanPage::refusal`]'s and the server's to answer by name.
    ///
    /// # Arguments
    ///
    /// * `header` - The frame's header
    /// * `body` - Every byte after the header
    ///
    /// # Errors
    ///
    /// A frame that cannot be right, which ends its connection.
    pub fn decode(header: &Header, body: &[u8]) -> Result<Self, ProtocolError> {
        // the page read, and its spec copied out of the body it was read from
        let (mut read, spec) = Self::decode_parts(header, body)?;
        if let Some(spec) = spec {
            read.spec = Bytes::copy_from_slice(&body[spec]);
            read.judge()?;
        }
        Ok(read)
    }

    /// Read a page from its frame's header and a body it holds whole, its spec a slice of that body
    /// rather than a copy ([O176](../../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    ///
    /// The page's spec holds the body for as long as it lives, a frame's bytes at most.
    ///
    /// # Arguments
    ///
    /// * `header` - The frame's header
    /// * `body` - Every byte after the header
    ///
    /// # Errors
    ///
    /// A frame that cannot be right, which ends its connection.
    pub fn decode_shared(header: &Header, body: Bytes) -> Result<Self, ProtocolError> {
        // the page read, and its spec the body's own bytes
        let (mut read, spec) = Self::decode_parts(header, &body)?;
        if let Some(spec) = spec {
            read.spec = body.slice(spec);
            read.judge()?;
        }
        Ok(read)
    }

    /// Read a page from its frame's header and body, all but its spec, and where its spec lies in the body
    ///
    /// Returns no range for a page whose tablets are cut by another count of bits, read no further than
    /// its head and refused by name.
    ///
    /// # Arguments
    ///
    /// * `header` - The frame's header
    /// * `body` - Every byte after the header
    ///
    /// # Errors
    ///
    /// A frame that cannot be right, which ends its connection.
    fn decode_parts(header: &Header, body: &[u8]) -> Result<(Self, Option<Range<usize>>), ProtocolError> {
        // a page's header carries its latency level and nothing else: nothing follows it in data frames (F173)
        if header.flags.bits() & !Flags::LATENCY_LEVEL.bits() != 0 {
            return Err(ProtocolError::MalformedScan(
                "a scan's page carries a header flag other than its latency level",
            ));
        }
        let latency = LatencyLevel::of_flags(header.flags);
        if body.len() > MAX_SCAN_PAGE_FRAME {
            return Err(ProtocolError::MalformedScan(
                "a scan's page is longer than a page may be",
            ));
        }
        // the fixed head first
        if body.len() < SCAN_PAGE_HEAD_LEN {
            return Err(ProtocolError::BodyTooShort {
                need: SCAN_PAGE_HEAD_LEN,
                got: body.len() as u32,
            });
        }
        let page = Uuid::from_slice(&body[..16]).expect("sixteen bytes are an id");
        let scan = Uuid::from_slice(&body[16..32]).expect("sixteen bytes are an id");
        let target = le_u64(&body[32..40]);
        let fingerprint = le_u64(&body[40..48]);
        let layout = le_u64(&body[48..56]);
        let kind = ScanTarget::from_byte(body[56])?;
        let level = ReadLevel::from_byte(body[57])?;
        let scan_body = ScanBody::from_byte(body[58])?;
        let tablet_bits = body[59];
        let flags = u16::from_le_bytes([body[60], body[61]]);
        let cursors = usize::from(u16::from_le_bytes([body[62], body[63]]));
        let floors = usize::from(u16::from_le_bytes([body[64], body[65]]));
        let terms = usize::from(u16::from_le_bytes([body[66], body[67]]));
        let rows = le_u32(&body[68..72]);
        let answer_bytes = le_u32(&body[72..76]);
        let work = le_u32(&body[76..80]);
        let deadline_ms = le_u32(&body[80..84]);
        let spec_len = le_u32(&body[84..88]) as usize;
        // every reserved byte and every flag this build does not read is zero
        if flags & !PAGE_GROUPS != 0 {
            return Err(ProtocolError::MalformedScan(
                "a scan's page sets a flag this build does not read",
            ));
        }
        if body[88..96].iter().any(|byte| *byte != 0) {
            return Err(ProtocolError::MalformedScan(
                "a scan's page sets a reserved byte",
            ));
        }
        // each count against its cap, before anything is sized by it
        if cursors > SCAN_MAX_CURSORS || floors > SCAN_MAX_FLOORS {
            return Err(ProtocolError::MalformedScan(
                "a scan's page counts more cursors or floors than a frame may carry",
            ));
        }
        if spec_len > SCAN_MAX_SPEC_BYTES {
            return Err(ProtocolError::MalformedScan(
                "a scan's spec is longer than a page may carry",
            ));
        }
        // an aggregate's terms, which only a page answered as one carries
        if terms > MAX_AGGREGATE_TERMS || (terms != 0 && scan_body != ScanBody::Aggregate) {
            return Err(ProtocolError::MalformedScan(
                "a scan's page counts more terms than a page carries, or terms on a page that is no aggregate",
            ));
        }
        let mut read = ScanPage {
            page,
            scan,
            target,
            fingerprint,
            layout,
            kind,
            level,
            latency,
            body: scan_body,
            tablet_bits,
            groups: flags & PAGE_GROUPS != 0,
            rows,
            answer_bytes,
            work,
            deadline_ms,
            tablets: TabletSet::new(),
            cursors: Vec::new(),
            floors: Vec::new(),
            terms: Vec::new(),
            spec: Bytes::new(),
        };
        // tablets cut by another count of bits size the bitmap otherwise: the head alone is
        // enough to refuse the page by name, and nothing after it is read
        if u32::from(tablet_bits) != TABLET_BITS {
            return Ok((read, None));
        }
        // the bitmap, then the cursors, the floors and the positions
        let rest = &body[SCAN_PAGE_HEAD_LEN..];
        if rest.len() < SCAN_TABLETS_BYTES {
            return Err(ProtocolError::MalformedScan(
                "a scan's page is too short for its tablets",
            ));
        }
        read.tablets = TabletSet::read(&rest[..SCAN_TABLETS_BYTES]);
        let rest = &rest[SCAN_TABLETS_BYTES..];
        let (read_cursors, read_floors, taken) = read_sections(rest, cursors, floors)?;
        read.cursors = read_cursors;
        read.floors = read_floors;
        // then the terms, padded to sixteen with zeros
        let rest = &rest[taken..];
        let padded = terms_len(terms);
        if rest.len() < padded {
            return Err(ProtocolError::MalformedScan(
                "a scan's terms do not fit its frame",
            ));
        }
        read.terms = rest[..terms * AGGREGATE_TERM_BYTES]
            .chunks_exact(AGGREGATE_TERM_BYTES)
            .map(AggregateTerm::read)
            .collect::<Result<_, _>>()?;
        if rest[terms * AGGREGATE_TERM_BYTES..padded].iter().any(|byte| *byte != 0) {
            return Err(ProtocolError::MalformedScan(
                "a scan's terms are padded with something other than zeros",
            ));
        }
        // and the spec fills what is left exactly, the body's last bytes
        let rest = &rest[padded..];
        if rest.len() != spec_len {
            return Err(ProtocolError::MalformedScan(
                "a scan's page's sections do not fill its frame",
            ));
        }
        Ok((read, Some(body.len() - spec_len..body.len())))
    }

    /// Whether this page is one a frame can carry
    ///
    /// # Errors
    ///
    /// The first thing that cannot be right.
    fn judge(&self) -> Result<(), ProtocolError> {
        // both ids are time-ordered, minted by the client
        if self.page.get_version_num() != 7 || self.scan.get_version_num() != 7 {
            return Err(ProtocolError::MalformedScan(
                "a scan's page's or scan's identity is not a v7 UUID",
            ));
        }
        // a layout is named exactly when partitions are asked for
        if (self.body == ScanBody::Partitions) != (self.layout != 0) {
            return Err(ProtocolError::MalformedScan(
                "a scan names a partition layout exactly when it asks for partitions",
            ));
        }
        if self.spec.len() > SCAN_MAX_SPEC_BYTES {
            return Err(ProtocolError::MalformedScan(
                "a scan's spec is longer than a page may carry",
            ));
        }
        // terms are an aggregate's alone, and no more of them than a page carries
        if self.terms.len() > MAX_AGGREGATE_TERMS
            || (!self.terms.is_empty() && self.body != ScanBody::Aggregate)
        {
            return Err(ProtocolError::MalformedScan(
                "a scan's page carries more terms than a page may, or terms on a page that is no aggregate",
            ));
        }
        // a page of other tablet bits carries no section this build reads
        if u32::from(self.tablet_bits) != TABLET_BITS {
            return Ok(());
        }
        if self.tablets.is_empty() {
            return Err(ProtocolError::MalformedScan(
                "a scan's page names no tablet",
            ));
        }
        judge_sections(&self.cursors, &self.floors, &self.tablets)
    }
}

/// The answer to one page of a scan
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanAnswer {
    /// The page this answers
    pub page: Uuid,
    /// Why the page ended
    pub ended: ScanEnded,
    /// What the body carries its rows as: the request's
    pub body: ScanBody,
    /// How many of a key's top bits name its tablet on the node
    pub tablet_bits: u8,
    /// The last key the page covered, which may be one it read past without handing out; none
    /// when the page covered nothing
    pub reached: Option<u64>,
    /// How far into the partition at `reached` the page got, when it handed that partition out
    /// part way: the last sort key it handed out, in the table's archived form
    pub position: Vec<u8>,
    /// Each group the page read, and the boundary it read it at; none on a standalone node
    pub groups: Vec<ScanFloor>,
    /// The tablets the page did not read, ascending
    pub refusals: Vec<ScanRefusal>,
    /// With a page that asked for its groups, each requested tablet's group as its index in
    /// `groups`, ascending by tablet, or [`SCAN_MAP_REFUSED`]
    pub map: Option<Vec<u8>>,
    /// With a page answered as an aggregate, what each of its terms came to over the rows the page kept,
    /// in the order the page asked them; its count is `rows_out`
    pub values: Vec<TermValue>,
    /// How many chunks the body holds
    pub chunks: u32,
    /// The partition layout of a body in partitions, and zero for rows
    pub layout: u64,
    /// The body's bytes, the chunks' heads and padding included
    pub body_len: u64,
    /// Partitions handed out
    pub partitions_out: u32,
    /// Rows handed out
    pub rows_out: u32,
    /// Partitions read, including those the filter left nothing of
    pub partitions_read: u32,
    /// Rows read, before the filter
    pub rows_read: u32,
    /// Bytes read from resident partitions
    pub from_memory: u64,
    /// Bytes read from archive files
    pub from_archives: u64,
    /// Microseconds from the page's admission to its answer
    pub on_shard_us: u32,
}

impl ScanAnswer {
    /// An answer that covered nothing and read nothing, for a page to fill in
    ///
    /// # Arguments
    ///
    /// * `page` - The page it answers
    /// * `body` - The body the page asked for
    /// * `ended` - Why the page ended
    #[must_use]
    pub fn empty(page: Uuid, body: ScanBody, ended: ScanEnded) -> Self {
        // the node cuts tablets by twelve bits, which fits a byte
        #[allow(clippy::cast_possible_truncation)]
        let tablet_bits = TABLET_BITS as u8;
        ScanAnswer {
            page,
            ended,
            body,
            tablet_bits,
            reached: None,
            position: Vec::new(),
            groups: Vec::new(),
            refusals: Vec::new(),
            map: None,
            values: Vec::new(),
            chunks: 0,
            layout: 0,
            body_len: 0,
            partitions_out: 0,
            rows_out: 0,
            partitions_read: 0,
            rows_read: 0,
            from_memory: 0,
            from_archives: 0,
            on_shard_us: 0,
        }
    }

    /// Whether data frames follow this answer
    #[must_use]
    pub const fn streams(&self) -> bool {
        self.body_len > 0
    }

    /// The bytes of this answer's frame: the header, the page's id, the head and its sections
    ///
    /// # Arguments
    ///
    /// * `max_frame_bytes` - The client's frame bound
    ///
    /// # Errors
    ///
    /// An answer that cannot be right, which no server of this build may send, or a frame longer
    /// than the client accepts.
    pub fn encode(&self, max_frame_bytes: u32) -> Result<Vec<u8>, ProtocolError> {
        let rest = self.encode_body()?;
        // an answer with a body opens its stream
        let flags = if self.streams() {
            Flags::STREAMED
        } else {
            Flags::NONE
        };
        let header = Header::new(
            MessageType::ScanAnswer,
            flags,
            QUERY_ID_LEN + rest.len(),
            max_frame_bytes,
        )?;
        let mut bytes = Vec::with_capacity(HEADER_LEN + QUERY_ID_LEN + rest.len());
        bytes.extend_from_slice(&header.encode());
        bytes.extend_from_slice(self.page.as_bytes());
        bytes.extend_from_slice(&rest);
        Ok(bytes)
    }

    /// The bytes of this answer after the page's id: its head and its sections, which a
    /// connection's writer puts behind the frame's header and the id
    ///
    /// # Errors
    ///
    /// An answer that cannot be right, which no server of this build may send.
    pub fn encode_body(&self) -> Result<Vec<u8>, ProtocolError> {
        self.judge()?;
        // the map is padded to eight bytes
        let map_len = self.map.as_ref().map_or(0, Vec::len);
        let body_len = SCAN_ANSWER_HEAD_LEN
            + self.groups.len() * SCAN_FLOOR_BYTES
            + self.refusals.len() * SCAN_REFUSAL_BYTES
            + map_len
            + pad8(map_len)
            + self.values.len() * AGGREGATE_VALUE_BYTES
            + self.position.len();
        let mut bytes = Vec::with_capacity(body_len);
        // the fixed head
        bytes.push(self.ended as u8);
        bytes.push(self.body as u8);
        bytes.push(self.tablet_bits);
        let mut flags = 0;
        if self.reached.is_some() {
            flags |= ANSWER_REACHED;
        }
        if self.map.is_some() {
            flags |= ANSWER_MAP;
        }
        bytes.push(flags);
        // the counts were judged against their caps, which fit sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        {
            bytes.extend_from_slice(&(self.groups.len() as u16).to_le_bytes());
            bytes.extend_from_slice(&(self.refusals.len() as u16).to_le_bytes());
            bytes.extend_from_slice(&(map_len as u16).to_le_bytes());
            bytes.extend_from_slice(&(self.position.len() as u16).to_le_bytes());
        }
        bytes.extend_from_slice(&self.chunks.to_le_bytes());
        bytes.extend_from_slice(&self.reached.unwrap_or(0).to_le_bytes());
        bytes.extend_from_slice(&self.layout.to_le_bytes());
        bytes.extend_from_slice(&self.body_len.to_le_bytes());
        bytes.extend_from_slice(&self.partitions_out.to_le_bytes());
        bytes.extend_from_slice(&self.rows_out.to_le_bytes());
        bytes.extend_from_slice(&self.partitions_read.to_le_bytes());
        bytes.extend_from_slice(&self.rows_read.to_le_bytes());
        bytes.extend_from_slice(&self.from_memory.to_le_bytes());
        bytes.extend_from_slice(&self.from_archives.to_le_bytes());
        bytes.extend_from_slice(&self.on_shard_us.to_le_bytes());
        // the values' count was judged against its cap, which fits sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        bytes.extend_from_slice(&(self.values.len() as u16).to_le_bytes());
        bytes.extend_from_slice(&[0u8; 2]);
        // the sections
        write_floors(&mut bytes, &self.groups);
        for refusal in &self.refusals {
            bytes.extend_from_slice(&refusal.tablet.to_le_bytes());
            bytes.extend_from_slice(&refusal.code.as_u16().to_le_bytes());
        }
        if let Some(map) = &self.map {
            bytes.extend_from_slice(map);
            bytes.resize(bytes.len() + pad8(map.len()), 0);
        }
        for value in &self.values {
            value.write(&mut bytes);
        }
        bytes.extend_from_slice(&self.position);
        Ok(bytes)
    }

    /// Read an answer from its frame's header and what follows the page's id
    ///
    /// # Arguments
    ///
    /// * `header` - The frame's header
    /// * `page` - The page id the frame came under
    /// * `rest` - Every byte after the id
    ///
    /// # Errors
    ///
    /// A frame that cannot be right, which ends its connection.
    pub fn decode(header: &Header, page: Uuid, rest: &[u8]) -> Result<Self, ProtocolError> {
        // the only flag an answer may carry is the one that opens a stream
        if header.flags.bits() & !Flags::STREAMED.bits() != 0 {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer carries a flag other than STREAMED",
            ));
        }
        if rest.len() > MAX_SCAN_ANSWER_FRAME {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer is longer than an answer may be",
            ));
        }
        if rest.len() < SCAN_ANSWER_HEAD_LEN {
            return Err(ProtocolError::BodyTooShort {
                need: SCAN_ANSWER_HEAD_LEN,
                got: rest.len() as u32,
            });
        }
        let ended = ScanEnded::from_byte(rest[0])?;
        let body = ScanBody::from_byte(rest[1])?;
        let tablet_bits = rest[2];
        let flags = rest[3];
        let groups = usize::from(u16::from_le_bytes([rest[4], rest[5]]));
        let refusals = usize::from(u16::from_le_bytes([rest[6], rest[7]]));
        let map_len = usize::from(u16::from_le_bytes([rest[8], rest[9]]));
        let position_len = usize::from(u16::from_le_bytes([rest[10], rest[11]]));
        let chunks = le_u32(&rest[12..16]);
        let reached = le_u64(&rest[16..24]);
        let layout = le_u64(&rest[24..32]);
        let body_len = le_u64(&rest[32..40]);
        // every flag this build does not read and every reserved byte is zero
        if flags & !(ANSWER_REACHED | ANSWER_MAP) != 0 {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer sets a flag this build does not read",
            ));
        }
        let values = usize::from(u16::from_le_bytes([rest[76], rest[77]]));
        if rest[78..80].iter().any(|byte| *byte != 0) {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer sets a reserved byte",
            ));
        }
        // each count against its cap, before anything is sized by it
        if groups > SCAN_MAX_FLOORS
            || refusals > TABLET_COUNT
            || map_len > TABLET_COUNT
            || values > MAX_AGGREGATE_TERMS
            || position_len > SCAN_MAX_POSITION_BYTES
        {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer counts more than an answer may carry",
            ));
        }
        // a map is counted exactly when its flag says it is there
        let mapped = flags & ANSWER_MAP != 0;
        if !mapped && map_len != 0 {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer counts a map it does not flag",
            ));
        }
        // the sections fill the frame exactly
        let groups_len = groups * SCAN_FLOOR_BYTES;
        let refusals_len = refusals * SCAN_REFUSAL_BYTES;
        let map_padded = map_len + pad8(map_len);
        let values_len = values * AGGREGATE_VALUE_BYTES;
        let sections = &rest[SCAN_ANSWER_HEAD_LEN..];
        if sections.len() != groups_len + refusals_len + map_padded + values_len + position_len {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer's sections do not fill its frame",
            ));
        }
        let read_groups = sections[..groups_len]
            .chunks_exact(SCAN_FLOOR_BYTES)
            .map(|raw| ScanFloor {
                group: le_u64(&raw[..8]),
                boundary: le_u64(&raw[8..]),
            })
            .collect();
        let read_refusals = sections[groups_len..groups_len + refusals_len]
            .chunks_exact(SCAN_REFUSAL_BYTES)
            .map(|raw| ScanRefusal {
                tablet: u16::from_le_bytes([raw[0], raw[1]]),
                code: ErrorCode::from_u16(u16::from_le_bytes([raw[2], raw[3]])),
            })
            .collect();
        let map_at = groups_len + refusals_len;
        if sections[map_at + map_len..map_at + map_padded]
            .iter()
            .any(|byte| *byte != 0)
        {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer's map is padded with something other than zeros",
            ));
        }
        let values_at = map_at + map_padded;
        let read_values = sections[values_at..values_at + values_len]
            .chunks_exact(AGGREGATE_VALUE_BYTES)
            .map(TermValue::read)
            .collect::<Result<_, _>>()?;
        let answer = ScanAnswer {
            page,
            ended,
            body,
            tablet_bits,
            reached: (flags & ANSWER_REACHED != 0).then_some(reached),
            position: sections[values_at + values_len..].to_vec(),
            groups: read_groups,
            refusals: read_refusals,
            map: mapped.then(|| sections[map_at..map_at + map_len].to_vec()),
            values: read_values,
            chunks,
            layout,
            body_len,
            partitions_out: le_u32(&rest[40..44]),
            rows_out: le_u32(&rest[44..48]),
            partitions_read: le_u32(&rest[48..52]),
            rows_read: le_u32(&rest[52..56]),
            from_memory: le_u64(&rest[56..64]),
            from_archives: le_u64(&rest[64..72]),
            on_shard_us: le_u32(&rest[72..76]),
        };
        // an answer that names no key carries a zero where its key would be
        if answer.reached.is_none() && reached != 0 {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer names a key it does not flag",
            ));
        }
        // a stream is opened exactly when the answer has a body
        if header.flags.contains(Flags::STREAMED) != answer.streams() {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer opens a stream exactly when it has a body",
            ));
        }
        answer.judge()?;
        Ok(answer)
    }

    /// Whether this answer is one a frame can carry
    ///
    /// # Errors
    ///
    /// The first thing that cannot be right.
    fn judge(&self) -> Result<(), ProtocolError> {
        if self.groups.len() > SCAN_MAX_FLOORS
            || self.refusals.len() > TABLET_COUNT
            || self.position.len() > SCAN_MAX_POSITION_BYTES
            || self.map.as_ref().is_some_and(|map| map.len() > TABLET_COUNT)
            || self.values.len() > MAX_AGGREGATE_TERMS
        {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer holds more than an answer may carry",
            ));
        }
        // an aggregate's answer has a body or values and never both: a grouped one's values are its groups' (F191)
        if self.body == ScanBody::Aggregate {
            if (self.body_len != 0 || self.chunks != 0) && !self.values.is_empty() {
                return Err(ProtocolError::MalformedScan(
                    "an aggregate's answer carries both values and a body",
                ));
            }
        } else if !self.values.is_empty() {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer that is no aggregate's holds an aggregate's values",
            ));
        }
        // a layout is named exactly by a body in partitions
        if (self.body == ScanBody::Partitions) != (self.layout != 0) {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer names a layout exactly when its body is partitions",
            ));
        }
        // a body holds chunks, and chunks are a body's; none is under a head and a root
        if (self.chunks == 0) != (self.body_len == 0)
            || u64::from(self.chunks) > self.body_len / CHUNK_MIN_BYTES as u64
        {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer's chunks are not ones its body can hold",
            ));
        }
        // an answer that covered nothing hands nothing out and stopped inside no partition
        if self.reached.is_none()
            && (self.body_len != 0
                || self.partitions_out != 0
                || self.rows_out != 0
                || !self.position.is_empty()
                || self.values.iter().any(|value| *value != TermValue::default()))
        {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer hands out rows of a page that covered nothing",
            ));
        }
        // groups ascend, each once
        if self
            .groups
            .windows(2)
            .any(|pair| pair[0].group >= pair[1].group)
        {
            return Err(ProtocolError::MalformedScan(
                "a scan's answer's groups are out of order, or name one twice",
            ));
        }
        // refusals ascend by tablet, each for one of the four reasons a tablet is not read
        let mut last: Option<u16> = None;
        for refusal in &self.refusals {
            if last.is_some_and(|last| last >= refusal.tablet)
                || usize::from(refusal.tablet) >= TABLET_COUNT
            {
                return Err(ProtocolError::MalformedScan(
                    "a scan's answer's refusals are out of order, or name no tablet",
                ));
            }
            if !matches!(
                refusal.code,
                ErrorCode::StaleTopology
                    | ErrorCode::Unavailable
                    | ErrorCode::Quarantined
                    | ErrorCode::HostedElsewhere
            ) {
                return Err(ProtocolError::MalformedScan(
                    "a scan's answer refuses a tablet for a reason a tablet is not refused for",
                ));
            }
            last = Some(refusal.tablet);
        }
        // every map entry names a group of the answer's, or a refused tablet
        if let Some(map) = &self.map {
            if map
                .iter()
                .any(|entry| *entry != SCAN_MAP_REFUSED && usize::from(*entry) >= self.groups.len())
            {
                return Err(ProtocolError::MalformedScan(
                    "a scan's answer maps a tablet to a group it does not name",
                ));
            }
        }
        Ok(())
    }

    /// Whether this answer is one the page it came under could have, judged before its body is
    /// allocated or read
    ///
    /// # Arguments
    ///
    /// * `asked` - The page the client sent under this answer's id
    /// * `max_body` - The most bytes the client will hold of one page's body
    ///
    /// # Errors
    ///
    /// What about the answer its page could not have been answered with. The answer hands out no
    /// row, and its scan ends by name, resumable from its token.
    pub fn check_against(&self, asked: &ScanPage, max_body: u64) -> Result<(), &'static str> {
        if self.page != asked.page {
            return Err("the answer is another page's");
        }
        if self.body != asked.body || self.tablet_bits != asked.tablet_bits {
            return Err("the answer's body or tablet bits are not the page's");
        }
        if self.layout != asked.layout {
            return Err("the answer names another partition layout than the page asked for");
        }
        if self.body_len > max_body {
            return Err("the answer's body is longer than the page allows");
        }
        // an aggregate's answer has a body only where its page asked for groups (F191)
        if self.body == ScanBody::Aggregate && self.body_len != 0 && !asked.is_grouped() {
            return Err("the answer carries a body its aggregate's page did not ask for");
        }
        // an aggregate's answer holds a value for each term its page asked, and no more; a grouped one's are in
        // its groups
        let values = if asked.is_grouped() { 0 } else { asked.terms.len() };
        if self.values.len() != values {
            return Err("the answer holds another number of values than its page asked terms");
        }
        // every refused tablet is one the page asked
        if self
            .refusals
            .iter()
            .any(|refusal| !asked.tablets.contains(refusal.tablet))
        {
            return Err("the answer refuses a tablet the page did not ask");
        }
        // a map is there exactly when it was asked for, an entry a requested tablet, and a
        // refused tablet's entry says so
        match (&self.map, asked.groups) {
            (Some(map), true) => {
                if map.len() != asked.tablets.len() {
                    return Err("the answer's map is not an entry a requested tablet");
                }
                for refusal in &self.refusals {
                    if map[asked.tablets.rank(refusal.tablet)] != SCAN_MAP_REFUSED {
                        return Err("the answer maps a tablet it refused to a group");
                    }
                }
            }
            (None, false) => {}
            _ => return Err("the answer carries a map exactly when the page asked for one"),
        }
        // the page got no further back than it was asked from, inside a tablet it was asked
        if let Some(reached) = self.reached {
            // a tablet is below the count, which fits its sixteen bits
            #[allow(clippy::cast_possible_truncation)]
            let tablet = tablet_of(reached) as u16;
            if !asked.tablets.contains(tablet) {
                return Err("the answer reached a key in a tablet the page did not ask");
            }
            if self.refused(tablet) {
                return Err("the answer reached a key in a tablet it refused");
            }
            if let Some(cursor) = asked.cursor_of(tablet) {
                if reached < cursor.key {
                    return Err("the answer reached a key before the page's cursor");
                }
            }
        }
        Ok(())
    }

    /// Whether the page refused a tablet
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[must_use]
    pub fn refused(&self, tablet: u16) -> bool {
        // refusals ascend by tablet
        self.refusals
            .binary_search_by_key(&tablet, |refusal| refusal.tablet)
            .is_ok()
    }

    /// The tablets of a page this answer finished
    ///
    /// Tablets are read in ascending order and a tablet is the top bits of its keys, so how far
    /// a page got is one key: every requested tablet below `reached`'s that was not refused is
    /// finished, and `reached`'s own when `reached` is its last key and the page stopped inside
    /// no partition.
    ///
    /// # Arguments
    ///
    /// * `asked` - The page the client sent under this answer's id
    #[must_use]
    pub fn finished(&self, asked: &ScanPage) -> TabletSet {
        let mut finished = TabletSet::new();
        let Some(reached) = self.reached else {
            return finished;
        };
        // a tablet is below the count, which fits its sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        let at = tablet_of(reached) as u16;
        // whether the tablet the page stopped in was read to its end
        let whole = reached == tablet_range(at).1 && self.position.is_empty();
        for tablet in asked.tablets.iter() {
            if tablet > at || (tablet == at && !whole) {
                break;
            }
            if !self.refused(tablet) {
                finished.insert(tablet);
            }
        }
        finished
    }

    /// The cursor this answer leaves in the tablet its page stopped in, if it stopped part way
    #[must_use]
    pub fn cursor(&self) -> Option<ScanCursor> {
        let reached = self.reached?;
        // a tablet is below the count, which fits its sixteen bits
        #[allow(clippy::cast_possible_truncation)]
        let at = tablet_of(reached) as u16;
        // a tablet read to its last key, inside no partition, is finished and keeps no cursor
        if reached == tablet_range(at).1 && self.position.is_empty() {
            return None;
        }
        Some(ScanCursor {
            key: reached,
            position: self.position.clone(),
        })
    }
}

/// The zero bytes that pad a length to a multiple of sixteen
///
/// # Arguments
///
/// * `len` - The length
pub(super) const fn pad16(len: usize) -> usize {
    (16 - len % 16) % 16
}

/// The zero bytes that pad a length to a multiple of eight
///
/// # Arguments
///
/// * `len` - The length
const fn pad8(len: usize) -> usize {
    (8 - len % 8) % 8
}

/// Read a little-endian `u64` from exactly eight bytes
///
/// # Arguments
///
/// * `bytes` - The eight bytes
pub(super) fn le_u64(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes.try_into().expect("eight bytes"))
}

/// Read a little-endian `u32` from exactly four bytes
///
/// # Arguments
///
/// * `bytes` - The four bytes
fn le_u32(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("four bytes"))
}
