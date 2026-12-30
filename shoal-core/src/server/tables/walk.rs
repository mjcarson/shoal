//! A walk of one tablet's rows, a page at a time
//!
//! A driver on the shard that leads a tablet's group asks for the tablet's rows in pages: a range
//! of the tablet's keys, a cursor, and bounds on how much one page holds
//! ([F87](../../../../docs/src/features/tablet-walk.md)). A page is taken in two halves. The table
//! captures its resident partitions in the range on the shard's loop and takes a view of its
//! archive map in the same step, so both describe one moment, the page's boundary; a task off
//! the loop then merges the two in key order, reading what is archived, and hands the page out.
//! A driver's page reads each archived partition as its merge reaches it; a scan's reads them
//! ahead of its merge, several in flight and in runs in disk order (`reads`, M23).
//!
//! # Invariants
//!
//! **A page is the copy's state at its boundary, or newer.** The resident capture and the
//! archive map's view are taken with nothing awaited between them. A partition that is not
//! resident has its current state in its archive, since every partition written since its last
//! compaction is resident and is evicted only once that generation is flushed. An archived
//! record is never rewritten in place, only repointed by the compactor, so a record the view
//! names that is gone has moved: it is looked up again in the map as it is now, which is a
//! state at or after the boundary, and a partition the map no longer holds was deleted after it
//! and is left out.
//!
//! **A resident copy wins, and an overlay is merged.** A resident partition is the newer copy of
//! its key whatever its archive holds, a tombstone included. A sorted partition written before
//! it was read holds only its new rows (`check_disk`), and is merged over its archived rows
//! here as a read would merge it, never taken as the whole partition.
//!
//! **Keys come out in ascending order, each once, and a page holds at least one partition.** The
//! cursor is the last key a page handed out, so the next page starts past it. A walk of named keys
//! ([`NamedKeys`]) hands its keys out in the order its caller named them instead, each once, its
//! cursor the last of them it covered: an ordered page of whole rows walks a step of its index's
//! partitions so
//! ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)).
//!
//! **A walk of named keys compares keys by their order alone.** Its resident capture and its
//! archive's view are both in its keys' order, and every comparison its merge, its reads ahead and
//! its encode steps make goes through [`walk_before`], so a page its bytes, its budget or its device
//! stops part way has covered a prefix of its keys in that order, never a scattered set of them.
//! Every named key's resident entry is captured, so a tombstone always shadows its archived copy.

use rkyv::bytecheck::CheckBytes;
use rkyv::rancor::Strategy;
use rkyv::util::AlignedVec;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::Archive;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;
use tracing::{event, instrument, Level};

pub mod aggregate;
pub mod body;
pub mod kept_roots;
pub mod listing;
pub mod ordered;
mod reads;
pub mod rows;
pub mod serializer;
pub mod spec;

pub use reads::{KeptRecords, WalkKept, READS_IN_FLIGHT, RUN_GAP, RUN_SPAN};
pub use body::PartitionBody;
use reads::{PageReads, ReadState};
pub use serializer::{StepCopy, StepSerializer};

use crate::server::budget::{Budget, Permit, Shed, DRAW_WAIT};
use crate::server::errors::ShoalError;
use crate::server::faults;
use crate::server::scans::{PagePace, PageWatch, ReadAt, ScanRead, TablePace};
use crate::server::faults::PollPart;
use crate::server::step_clock::{enter_poll_part, CaptureClock};
use crate::server::steps::{Steps, STEP};
use crate::server::tables::partitions::{
    ArchivedMaybeRow, RecordBytes, SharedRecord, SortedPartition, UnsortedPartition, PIECE_CLOCK_ROWS,
    RECORD_BYTES_ALIGN,
};
pub use crate::server::tables::partitions::Look;
use crate::server::tables::storage::fs::index::{RunReads, Scan};
use crate::server::tables::storage::fs::map::{ArchiveEntry, ARCHIVE_RECORD_ALIGN, RECORD_PREFIX_CHECKSUM};
use crate::server::tables::storage::fs::{ArchiveMap, ChainEntry, ChainRead};
use crate::server::tables::PartitionBytes;
use crate::server::tables::saved::{self, Saved, SavedPlace};
use crate::server::ServerError;
use crate::shared::objects::ObjectQueries;
use crate::shared::protocol::stats::{CapturePart, CaptureParts};
use crate::shared::stripes::StripeRow;
use crate::shared::traits::{RkyvSupport, ShoalSortedTable, ShoalUnsortedTable};

/// How long a scan's page waits for its device before it ends short, once it holds a partition:
/// a page its device's share holds back hands out what it has well inside its answer's deadline,
/// its next page going on from there ([F128](../../../../docs/src/features/device-time-pace.md))
pub const PACED_BOUND: Duration = Duration::from_secs(1);

/// What a scan's page ends with once its waiter gave it up: nothing more is read for it, and its
/// shard counts it as given up whatever it came to, never as a refusal
/// ([item 355](../../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md))
#[must_use]
pub fn given_up() -> ServerError {
    ServerError::GlommioGeneric("the scan page was given up by its waiter".into())
}

/// The most partitions a walk of named keys names: an ordered page's step of its index
/// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
pub const NAMED_KEYS_MAX: usize = 256;

/// The partitions a walk of named keys reads, in the order it hands them out: a step of an ordered
/// page's index, whose partitions lie scattered over their tablet's keys
/// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
///
/// Made only by [`NamedKeys::new`], so its keys are each named once, the first naming of a key
/// keeping its place, and the sorted copy its archive's view reads holds exactly them.
#[derive(Debug, PartialEq, Eq)]
pub struct NamedKeys {
    /// The keys, in the order the walk hands them out
    order: Box<[u64]>,
    /// The same keys ascending, which the archive map's view reads
    sorted: Arc<[u64]>,
    /// Each sorted key's place in `order`
    ranks: Box<[u32]>,
}

impl NamedKeys {
    /// The keys a walk names, in the order it hands them out, a key named again kept at its first place
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys, in the order the walk hands them out
    #[must_use]
    pub fn new(keys: impl IntoIterator<Item = u64>) -> Self {
        // each key beside where its caller named it, the first naming of a key kept
        let mut named: Vec<(u64, u32)> = keys
            .into_iter()
            .enumerate()
            .map(|(at, key)| (key, u32::try_from(at).unwrap_or(u32::MAX)))
            .collect();
        named.sort_unstable();
        named.dedup_by_key(|(key, _)| *key);
        // the keys in the order they were named, and each sorted key's place among them
        let mut by_place: Vec<(u32, usize)> = named.iter().enumerate().map(|(sorted, (_, at))| (*at, sorted)).collect();
        by_place.sort_unstable();
        let mut ranks = vec![0u32; named.len()];
        for (rank, (_, sorted)) in by_place.iter().enumerate() {
            ranks[*sorted] = u32::try_from(rank).unwrap_or(u32::MAX);
        }
        let order: Box<[u64]> = by_place.iter().map(|(_, sorted)| named[*sorted].0).collect();
        let sorted: Arc<[u64]> = named.iter().map(|(key, _)| *key).collect();
        NamedKeys {
            order,
            sorted,
            ranks: ranks.into_boxed_slice(),
        }
    }

    /// The keys, in the order the walk hands them out
    #[must_use]
    pub fn order(&self) -> &[u64] {
        &self.order
    }

    /// The keys ascending, which the archive map's view reads
    #[must_use]
    pub fn sorted(&self) -> &Arc<[u64]> {
        &self.sorted
    }

    /// How many keys are named
    #[must_use]
    pub fn len(&self) -> usize {
        self.order.len()
    }

    /// Whether no key is named
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// The least key named, which the walk's range begins at
    #[must_use]
    pub fn least(&self) -> Option<u64> {
        self.sorted.first().copied()
    }

    /// The greatest key named, which the walk's range ends at
    #[must_use]
    pub fn greatest(&self) -> Option<u64> {
        self.sorted.last().copied()
    }

    /// The last key in the walk's order, where a page of all of them ends
    #[must_use]
    pub fn last(&self) -> Option<u64> {
        self.order.last().copied()
    }

    /// A key's place in the order the walk hands its keys out, none for a key it does not name
    ///
    /// # Arguments
    ///
    /// * `key` - The key
    #[must_use]
    pub fn rank(&self, key: u64) -> Option<u32> {
        // the sorted copy is searched, and its place says where the key was named
        self.sorted.binary_search(&key).ok().map(|at| self.ranks[at])
    }
}

/// Whether one key comes before another in a walk's order: ascending for a walk of a span, and the
/// order its keys were named in for a walk of named keys, a key it does not name after every key it does
/// (O197)
///
/// # Arguments
///
/// * `named` - The walk's named keys, none for a walk of a span
/// * `first` - The key that may come first
/// * `second` - The key it may come before
#[must_use]
pub fn walk_before(named: Option<&NamedKeys>, first: u64, second: u64) -> bool {
    match named {
        // a span's keys in ascending order
        None => first < second,
        // named keys in their order, by their places
        Some(named) => {
            let place = |key: u64| named.rank(key).map_or(u64::MAX, u64::from);
            place(first) < place(second)
        }
    }
}

/// What a table holds of one tablet, from the counts it keeps and never from a read
/// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TabletCounts {
    /// The partitions its own map holds resident, tombstones among them
    pub resident: usize,
    /// The partitions its archive map counts, chains of dead records among them
    pub archived: u64,
}

impl TabletCounts {
    /// Every partition either count holds, a partition both hold counted twice
    #[must_use]
    pub fn partitions(&self) -> u64 {
        // a count past what a u64 holds is not one a tablet reaches
        (self.resident as u64).saturating_add(self.archived)
    }
}

/// What one page of a walk asks a table for
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalkBounds {
    /// The tablet whose rows are walked
    pub tablet: u16,
    /// The first key the page may hand out
    pub start: u64,
    /// The last key of the range the walk covers
    pub high: u64,
    /// The most partitions the page holds
    pub limit: usize,
    /// The bytes past which the page holds no more partitions
    pub max_bytes: u64,
    /// Whether the page plans its resident partitions on the loop rather than capturing them,
    /// each encoded later in a step of the loop's second inbox: a scan's page, since M23
    /// ([W5](../../../../docs/src/future-work/scans/tablet-reader.md#2-plan-on-the-loop-serializing-nothing))
    pub plan: bool,
    /// Whether the page may hand a sorted partition out part way: one too large for any page is
    /// cut at a record's or a piece's end, and a partition that does not fit what the page has
    /// left ends the page before it. A scan's page over several tablets, and only a planned one
    /// ([F142](../../../../docs/src/features/split-partitions.md))
    pub cut: bool,
    /// Where the page goes on inside the partition at `start`, which an earlier page handed out
    /// part way: its [`Position`]'s bytes, none for a page that starts at a partition's first row
    pub resume: Option<Vec<u8>>,
    /// Whether the page reads each archived partition's fields record where it has one rather than
    /// its whole record ([F155](../../../../docs/src/features/listing-fields-apart.md))
    pub fields: bool,
    /// The partitions the page walks, named in the order it hands them out, its `start` and `high`
    /// their least and greatest; none for a page of every key of its span
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    pub keys: Option<Arc<NamedKeys>>,
    /// How far the page's view may read its table's archive map ahead of its range
    /// ([O181](../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
    pub read_on: ReadOn,
    /// Whether the page counts its rows alone, a scan's aggregate with no filter and no term: a planned
    /// page's capture counts a resident partition's live rows where it can, within [`COUNT_ROWS`], and
    /// plans the rest
    /// ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
    pub counts: bool,
    /// The scan's spec, for a page answered in rows that filters or projects: its encode steps hold each
    /// loaded row of an unsorted table to its filter and build its projection on the loop; none for every
    /// other page ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
    pub spec: Option<spec::ReadSpec>,
}

/// The most resident keys one capture takes, whatever its page's limit: a walk's whole bound of partitions,
/// [`WALK_MAX_LIMIT`](crate::shared::protocol::admin::WALK_MAX_LIMIT), every page but an aggregate's asks no more
/// than. An aggregate's walk asks more, and its capture still takes this many in its one step of its loop, its page
/// ending at the last of them, so only its archived partitions run on past it
/// ([O186](../../../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions))
pub const CAPTURE_KEYS_MAX: usize = crate::shared::protocol::admin::WALK_MAX_LIMIT as usize;

/// The most rows, tombstones among them, a count's capture steps through on its loop to count its sorted
/// partitions' live rows: a partition whose rows do not fit what is left is planned and encoded as a page
/// of rows's is. Each partition's rows are judged by its length before any is counted, so the capture's
/// hold of its loop is bounded whatever its partitions hold; an unsorted partition is one row, looked at
/// already, and never counts against it
/// ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
pub const COUNT_ROWS: usize = 1_024;

/// How far a walk page's view may read its table's archive map ahead of its own range, into the scans'
/// cache for the walks after it
/// ([item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md),
/// [O181](../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
///
/// A driver's walk goes on through its tablets in key order, so its read ahead runs on past its tablet,
/// sixteen pages a read. A scan's walk is read where its request asks: an admin walk asks one tablet, in
/// whatever order its driver deals them, and a client's page asks some tablets of its executor, dealt from
/// a lane in an order drawn from the scan's id. So a scan's read ahead runs to its own range's last key,
/// and past it only through the pages of the tablets its own page reads after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadOn {
    /// The last key whose every page the view may read ahead to
    pub to: u64,
    /// The tablets its page reads, ascending, whose pages past `to` alone a read may run on through;
    /// none for a walk whose request names no tablet but its own
    pub then: Option<Arc<[u16]>>,
}

impl ReadOn {
    /// A driver's walk's read ahead: every page, past its tablet, as far as one read goes
    #[must_use]
    pub fn driver() -> Self {
        ReadOn { to: u64::MAX, then: None }
    }

    /// A scan's walk's read ahead: its own range to its last key, then only the pages of the tablets its
    /// page reads after it
    ///
    /// # Arguments
    ///
    /// * `high` - The last key of the walk's range
    /// * `then` - The tablets its page reads, ascending, none for a walk of one tablet
    #[must_use]
    pub fn scan(high: u64, then: Option<Arc<[u16]>>) -> Self {
        ReadOn { to: high, then }
    }
}

/// How far into a sorted partition a page got when it handed the partition out part way
/// ([F142](../../../../docs/src/features/split-partitions.md))
///
/// The last sort key handed out, which is the position itself, and beside it where the record
/// after that key was when the page stopped: a hint, trusted only while the partition's archive
/// is the one it was taken from, and otherwise found again from the sort key alone. So a position
/// names a place in the partition's rows, never a place on a disk, and stays one through a merge.
#[derive(Debug, Clone)]
pub struct Position {
    /// The archived sort key of the last row handed out
    pub sort: AlignedVec,
    /// How many of the partition's records, in sort order, lie wholly at or before `sort`
    pub hint: u32,
    /// What the partition's archive was when the hint was taken, zero for a partition in memory
    pub stamp: u64,
}

impl Position {
    /// The bytes before a position's sort key: its version, its hint and its stamp
    const HEAD: usize = 16;

    /// The bit of a hint that says its page was still looking for the position's place: the
    /// records before the hint lie wholly at or before the position, and the one at it may too
    /// ([Resolved #385](../../../../docs/src/appendix/resolved/position-search-bounded.md))
    ///
    /// A partition is a few hundred records at most, so no count of them reaches this bit, and a
    /// build that does not know it reads the hint as one past every record, which it never trusts.
    pub const SEARCHING: u32 = 1 << 31;

    /// The version of a position this build writes and reads
    const VERSION: u8 = 1;

    /// Whether a sort key of some bytes makes a position a cursor can carry
    ///
    /// # Arguments
    ///
    /// * `sort` - The sort key's archived bytes
    #[must_use]
    pub fn fits(sort: usize) -> bool {
        Self::HEAD + sort <= crate::shared::protocol::scan::SCAN_MAX_POSITION_BYTES
    }

    /// The position as the bytes a cursor carries
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(Self::HEAD + self.sort.len());
        bytes.push(Self::VERSION);
        bytes.extend_from_slice(&[0u8; 3]);
        bytes.extend_from_slice(&self.hint.to_le_bytes());
        bytes.extend_from_slice(&self.stamp.to_le_bytes());
        bytes.extend_from_slice(&self.sort);
        bytes
    }

    /// Read a position from the bytes a cursor carried
    ///
    /// The sort key is not validated here: its table validates it before it is compared.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes
    ///
    /// # Errors
    ///
    /// Bytes that are no position this build wrote.
    pub fn decode(bytes: &[u8]) -> Result<Self, &'static str> {
        if bytes.len() <= Self::HEAD || !Self::fits(bytes.len() - Self::HEAD) {
            return Err("a cursor's position is not the length of any position");
        }
        if bytes[0] != Self::VERSION || bytes[1..4].iter().any(|byte| *byte != 0) {
            return Err("a cursor's position is of a version this node does not read");
        }
        // the sort key in a buffer aligned as its table reads it
        let mut sort = AlignedVec::with_capacity(bytes.len() - Self::HEAD);
        sort.extend_from_slice(&bytes[Self::HEAD..]);
        Ok(Position {
            sort,
            hint: u32::from_le_bytes(bytes[4..8].try_into().expect("four bytes")),
            stamp: u64::from_le_bytes(bytes[8..16].try_into().expect("eight bytes")),
        })
    }
}

/// Where a record's rows lie beside a position: what a page going on inside a partition takes of it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Past {
    /// Every row is at or before the position, or the record holds none
    None,
    /// Every row is after it
    All,
    /// Some rows are at or before it and some after
    Some,
}

/// A record's first and last archived sort keys, tombstones' included, none for a record that holds
/// no row: what a page cut inside a partition knows of a record once it has looked at it
/// ([F142](../../../../docs/src/features/split-partitions.md),
/// [O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
pub type Span = Option<(AlignedVec, AlignedVec)>;

/// Compare two of a sorted partition's archived sort keys, each validated here
///
/// A page cut inside a partition under an overlay cuts the overlay's parts at a key by it, and a page
/// keeps a fragment only where its keys meet the page's window
/// ([O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page)):
///
/// * `key` - The partition key, for an error
/// * `left` - One archived sort key
/// * `right` - The other
pub type WalkOrder = fn(u64, &[u8], &[u8]) -> Result<std::cmp::Ordering, ServerError>;

/// Say a record's first and last archived sort keys, tombstones' included, or none for a record that
/// holds no row, which a page learns a fragment's span by (O172), and since O173 where a record it
/// cuts a partition inside ends and where its rows lie beside a position:
///
/// * `key` - The partition key, for an error
/// * `record` - One record of the partition, validated here unless an earlier look kept that it was
pub type WalkSpan = fn(u64, Look<'_>) -> Result<Span, ServerError>;

/// How a table whose partitions a page can hand out part way reads its sort keys
/// ([F142](../../../../docs/src/features/split-partitions.md), O172)
///
/// ~~Where a record ends and where its rows lie beside a position were a third, `edge`, which
/// validated the record each time a page asked~~ A record's span is asked once, by the first look a
/// page takes at it, and kept beside it; where its rows lie beside a position is its span ordered
/// against the position's key
/// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)).
#[derive(Debug, Clone, Copy)]
pub struct SortKeys {
    /// How two sort keys order
    pub order: WalkOrder,
    /// A record's first and last sort keys
    pub span: WalkSpan,
}

/// Where a record's rows lie beside a position, from its span: every row at or before it if its last
/// key is, every row after it if its first key is, and some of each otherwise (O173)
///
/// # Arguments
///
/// * `key` - The partition key, for an error
/// * `order` - How the table orders its sort keys
/// * `span` - The record's first and last sort keys, none for a record of no row
/// * `after` - The position's archived sort key
fn past_of(key: u64, order: WalkOrder, span: Option<&(AlignedVec, AlignedVec)>, after: &[u8]) -> Result<Past, ServerError> {
    // a record of no row lies wholly at or before any position
    let Some((first, last)) = span else {
        return Ok(Past::None);
    };
    // its last row at or before the position, then its first after it
    if order(key, last, after)? != std::cmp::Ordering::Greater {
        return Ok(Past::None);
    }
    if order(key, first, after)? == std::cmp::Ordering::Greater {
        return Ok(Past::All);
    }
    Ok(Past::Some)
}

/// The last sort key of the record a page is cut after: from its span if a look learned it, or
/// learned now by the one look the record gets, and kept (O173)
///
/// # Arguments
///
/// * `key` - The partition key, for an error
/// * `span_of` - How the table reads a record's span
/// * `record` - A look at the record
/// * `known` - Its span, if a look learned it, which this keeps
fn cut_after(key: u64, span_of: WalkSpan, record: Look<'_>, known: &mut Option<Span>) -> Result<Option<AlignedVec>, ServerError> {
    // a test may lengthen the merge's poll at each cut (O223)
    faults::stretch_page_poll(faults::PagePoll::Cut);
    // learned once, by the record's first look
    let span = match known.take() {
        Some(span) => span,
        None => span_of(key, record)?,
    };
    let last = span.as_ref().map(|(_, last)| last.clone());
    *known = Some(span);
    Ok(last)
}

/// Whether a fragment whose keys run from `first` to `last` may hold a row of a window that starts
/// after `after` and ends at `cut`, either bound none for the partition's start or end (O172)
///
/// # Arguments
///
/// * `key` - The partition key, for an error
/// * `order` - How the table orders its sort keys
/// * `first` - The fragment's first sort key
/// * `last` - The fragment's last sort key
/// * `after` - The sort key the window starts after, none for the partition's first row
/// * `cut` - The sort key the window ends at, none for the partition's end
fn span_meets(
    key: u64,
    order: WalkOrder,
    first: &[u8],
    last: &[u8],
    after: Option<&AlignedVec>,
    cut: Option<&AlignedVec>,
) -> Result<bool, ServerError> {
    // wholly at or before where the window starts: an earlier page's rows
    if let Some(after) = after {
        if order(key, last, after)? != std::cmp::Ordering::Greater {
            return Ok(false);
        }
    }
    // wholly past where it ends: a later page's
    if let Some(cut) = cut {
        if order(key, first, cut)? == std::cmp::Ordering::Greater {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Clamp a planned partition's parts at the sort key a page cuts it at: a part that starts at or past
/// the cut is the next page's and is dropped, and every part kept ends at the cut at the latest, so
/// the page's fold hands out no row past it, its own or its archive's
/// ([O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
///
/// A part that runs past the cut and whose own rows all lie past it keeps its bounds, which say where
/// the page's fold lays its archive's rows, but lets its own rows go, as a part of a partition resident
/// no longer holds none: a step taken before the page knew its cut may have taken a lone row past a
/// step's bytes there, which the page would otherwise hold beside the window it hands out
/// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)).
///
/// Returns what the page drew for the parts and rows let go, which it gives back.
///
/// # Arguments
///
/// * `key` - The partition key, for an error
/// * `parts` - Its parts, in their order
/// * `cut` - The sort key the page cuts it at
/// * `keys` - How the table orders its sort keys and reads a part's first and last
fn clamp_parts(key: u64, parts: &mut Vec<WalkPart>, cut: &AlignedVec, keys: SortKeys) -> Result<u64, ServerError> {
    let mut dropped = 0u64;
    let mut kept = Vec::with_capacity(parts.len());
    for mut part in parts.drain(..) {
        // a part that starts at or past the cut holds nothing of this page, and what its step drew
        // goes back (item 377)
        if let Some(after) = &part.after {
            if (keys.order)(key, after, cut)? != std::cmp::Ordering::Less {
                dropped = dropped.saturating_add(part.drawn);
                continue;
            }
        }
        // one that ends past it, or at the partition's end, ends at it
        let past = match &part.last {
            Some(last) => (keys.order)(key, last, cut)? == std::cmp::Ordering::Greater,
            None => true,
        };
        if past {
            // and its own rows let go if they all lie past it, read only for a part that runs past it
            let beyond = match &part.rows {
                Some(rows) => match (keys.span)(key, Look::bytes(rows))? {
                    Some((first, _)) => (keys.order)(key, &first, cut)? == std::cmp::Ordering::Greater,
                    None => false,
                },
                None => false,
            };
            if beyond {
                dropped = dropped.saturating_add(part.drawn);
                part.rows = None;
                part.drawn = 0;
            }
            part.last = Some(cut.clone());
        }
        kept.push(part);
    }
    *parts = kept;
    Ok(dropped)
}

/// What identifies a partition's archive as it lies: its base, how many pieces it continues in,
/// and its last piece
///
/// Two chains with one stamp hold the same records in the same order: a record is never rewritten
/// in place, only written again elsewhere by a merge or an archive pass, which moves its base.
///
/// # Arguments
///
/// * `chain` - The partition's chain
fn chain_stamp(chain: &ChainEntry) -> u64 {
    use crate::shared::rendezvous::mix64;
    // the base's archive and place, then the same of its last piece and how many there are
    let (high, low) = chain.base.archive.as_u64_pair();
    let last = chain.pieces.last().unwrap_or(&chain.base);
    let (last_high, last_low) = last.archive.as_u64_pair();
    let mut stamp = mix64(high ^ low.rotate_left(17) ^ chain.base.offset.rotate_left(41));
    stamp = mix64(stamp ^ last_high ^ last_low.rotate_left(17) ^ last.offset.rotate_left(41));
    // never zero, which is a partition in memory's
    mix64(stamp ^ chain.pieces.len() as u64) | 1
}

/// What an encode step asks a planned partition for: its rows past the last piece's, a step's
/// bytes of them at most, and the rows its shard's step time holds at most
#[derive(Debug, Clone)]
pub struct PieceAsk {
    /// The archived sort key of the last piece's last row, none for the partition's first piece
    pub after: Option<AlignedVec>,
    /// The most bytes of the partition the step encodes
    pub bytes: u64,
    /// The most rows of it the step encodes, by what a row of its table has shown it costs the
    /// shard's loop ([item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md))
    pub rows: usize,
    /// When the step's copy of its rows has held its loop its share of the step, past which a
    /// piece takes no more, if the step is timed
    /// ([item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md))
    pub until: Option<std::time::Instant>,
}

impl PartialEq for PieceAsk {
    /// The same cursor, the same bounds and the same deadline, a cursor compared by its archived bytes
    fn eq(&self, other: &Self) -> bool {
        // an archived key is its bytes
        self.bytes == other.bytes
            && self.rows == other.rows
            && self.until == other.until
            && self.after.as_deref() == other.after.as_deref()
    }
}

impl Eq for PieceAsk {}

/// One resident partition, as the page captured it on the loop
#[derive(Debug)]
pub enum Captured {
    /// A whole partition with live rows, which shadows whatever its archive holds
    Whole {
        /// Its live rows
        rows: u32,
        /// Its archived bytes, in room its thread keeps
        /// ([O202](../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps))
        bytes: StepCopy,
        /// Whether its bytes hold tombstones a fold has to take out
        strip: bool,
    },
    /// The new rows of a sorted partition written before it was read, merged over its archive
    Overlay {
        /// Its archived bytes, tombstones included, since they shadow archived rows, in room its thread
        /// keeps (O202)
        bytes: StepCopy,
        /// Whether any of its own rows is live, which makes it certain to be handed out
        live: bool,
        /// How many rows it holds, tombstones included, as its table counts them
        /// ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
        rows: u32,
    },
    /// A partition with no live row, which hides its archived copy
    Shadow,
    /// A resident partition a planned page names and has not copied: encoded once the page reaches
    /// it, in a step of the loop's second inbox over a fresh lookup of its key (M23)
    Planned {
        /// Whether it was new rows over an archive not read yet when planned
        overlay: bool,
        /// Whether any of its own rows was live when planned
        live: bool,
        /// Its size as the table counts it, which the page's bounds are planned by
        estimate: u64,
    },
    /// A piece of a resident sorted partition an encode step took: its rows past the last piece's,
    /// a step's bytes and rows of them at most, as a partition of them alone (M23)
    Piece {
        /// Its rows, tombstones included, since an overlay's shadow archived rows, in room its thread
        /// keeps (O202)
        bytes: StepCopy,
        /// Whether its rows are new rows over an archive not read yet
        overlay: bool,
        /// The archived sort key of its last row, none once it reached the partition's last row
        last: Option<AlignedVec>,
        /// How many rows it holds, tombstones included, which its shard learns a row's cost from
        /// ([item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md))
        rows: u32,
        /// Its size as its table counts a partition's, which its bytes are set beside to project
        /// what its whole partition encodes to
        /// ([O163](../../../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused))
        counted: u64,
        /// Its whole partition's size by the same count, as the step found it (O163)
        of: u64,
    },
    /// A resident partition held as its archive's validated bytes, shared by an encode step rather
    /// than copied on the loop, and folded off it as an archived record is (M23); a partition in
    /// pieces is every record's, each folded alone
    /// ([F133](../../../../docs/src/features/bounded-records.md))
    Shared {
        /// Each record's bytes in sort order, the table's own, which nothing changes, each keeping
        /// that its load validated it, so no look a page takes at it validates it again
        /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
        pieces: Vec<SharedRecord>,
    },
    /// A resident partition a count's capture counted where it lies: its live rows, which the count is,
    /// and nothing copied; handed out by its rows alone, its archive never read. New rows over an archive
    /// are counted too, and handed out so only where the page's view of the archive, taken in the same
    /// step, holds no record of it: there they are the whole partition. One whose archive holds a record
    /// is planned at the merge and encoded over it, as a page of rows's is
    /// ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
    Counted {
        /// Its live rows: one at least for a whole partition, which would be a shadow with none, and
        /// any number for new rows over an archive
        rows: u32,
        /// Whether its rows are new rows over an archive not read yet, which shadow none of it but the
        /// rows they hold
        overlay: bool,
        /// Its size as the table counts it, which the page's bounds count it by, as a planned one's
        estimate: u64,
    },
    /// A loaded row an encode step held to its page's filter on the loop, which the filter drops: it
    /// hides its archived copy as a whole partition does, hands out no bytes, and is counted as a row
    /// read ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
    Dropped {
        /// Its size as the table counts it, which the page's bounds count it by, as if it were handed out
        estimate: u64,
    },
    /// A loaded row an encode step held to its page's filter and built as its projection on the loop: the
    /// projection's archived bytes, which hide the row's archived copy as a whole partition does
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
    Projected {
        /// The projection's archived bytes, in room its thread keeps (O202)
        bytes: StepCopy,
        /// The row's size as the table counts it, which the page's bounds count it by, as if it were handed
        /// out whole
        estimate: u64,
    },
}

impl Captured {
    /// Whether this capture is certain to be handed out, and so counts against the page's bounds
    #[must_use]
    pub fn is_certain(&self) -> bool {
        // a whole partition always has a live row; an overlay is certain once one of its own is
        match self {
            Captured::Whole { .. } => true,
            Captured::Overlay { live, .. } => *live,
            Captured::Shadow => false,
            // a planned overlay is certain as its overlay would be, a whole one always
            Captured::Planned { overlay, live, .. } => !*overlay || *live,
            // a piece's and a shared partition's are an encode step's, which no page's bounds count
            Captured::Piece { overlay, .. } => !*overlay,
            Captured::Shared { .. } => true,
            // a counted partition is certain once one of its rows lives, as a planned one is: a whole one
            // always, or it would be a shadow (O184)
            Captured::Counted { rows, .. } => *rows > 0,
            // a row the loop held to its filter is handed out as what it came to, dropped or projected (O188)
            Captured::Dropped { .. } | Captured::Projected { .. } => true,
        }
    }

    /// The bytes this capture counts against its page's bounds: what it holds, or what a planned
    /// partition is estimated to hold
    #[must_use]
    pub fn bound_bytes(&self) -> u64 {
        // a planned partition by the table's own count of it, and a counted one as it would be (O184), and a
        // row the loop held to its filter as its whole row would be (O188)
        match self {
            Captured::Planned { estimate, .. }
            | Captured::Counted { estimate, .. }
            | Captured::Dropped { estimate }
            | Captured::Projected { estimate, .. } => *estimate,
            other => other.bytes(),
        }
    }

    /// The bytes this capture holds
    #[must_use]
    pub fn bytes(&self) -> u64 {
        // what was copied off the loop
        match self {
            Captured::Whole { bytes, .. }
            | Captured::Overlay { bytes, .. }
            | Captured::Piece { bytes, .. }
            | Captured::Projected { bytes, .. } => bytes.len() as u64,
            // nothing of a shadow, a planned partition, a shared one, a counted one or a dropped row was
            // copied off the loop
            Captured::Shadow
            | Captured::Planned { .. }
            | Captured::Shared { .. }
            | Captured::Counted { .. }
            | Captured::Dropped { .. } => 0,
        }
    }

    /// How many rows an encode step encoded to take this capture, where it says: a piece's, or a
    /// whole partition's live rows; none for what it copied no rows of or does not count
    /// ([item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md))
    #[must_use]
    pub fn encoded_rows(&self) -> Option<u32> {
        // a piece counts every row it took, a whole partition its live ones
        match self {
            Captured::Piece { rows, .. } | Captured::Whole { rows, .. } => Some(*rows),
            // a row the loop held to its filter is one row of its work, kept or dropped (O188)
            Captured::Dropped { .. } | Captured::Projected { .. } => Some(1),
            Captured::Overlay { .. }
            | Captured::Shadow
            | Captured::Planned { .. }
            | Captured::Shared { .. }
            | Captured::Counted { .. } => None,
        }
    }

    /// How many rows this capture copied off the loop, as a node's figures count a step's: a
    /// piece's and an overlay's every row, a whole partition's live ones, and none of a shadow, a
    /// planned partition or one shared as its archive's bytes
    /// ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
    #[must_use]
    pub fn copied_rows(&self) -> u64 {
        // what was copied, as each kind counts its rows
        match self {
            Captured::Piece { rows, .. } | Captured::Whole { rows, .. } | Captured::Overlay { rows, .. } => {
                u64::from(*rows)
            }
            // a projection is its row's one copy, and a dropped row copies nothing (O188)
            Captured::Projected { .. } => 1,
            Captured::Shadow
            | Captured::Planned { .. }
            | Captured::Shared { .. }
            | Captured::Counted { .. }
            | Captured::Dropped { .. } => 0,
        }
    }
}

/// Make the partition a walk hands out from an archived record, a resident copy, or both
///
/// Returns what the partition comes to, or nothing if no row of it is live. An archived record
/// handed in alone is never copied: it is handed out as it lies when every row of it is live, or
/// said to hold a tombstone ([F134](../../../../docs/src/features/walked-records-uncopied.md)).
/// A table names one of these for its partitions:
///
/// * `key` - The partition key, for an error
/// * `archived` - A look at the record its archive holds, if it has one, which validates it unless an
///   earlier look kept that it was
///   ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
/// * `resident` - The resident overlay, or a whole copy whose tombstones are to be taken out
pub type WalkFold = fn(u64, Option<Look<'_>>, Option<&[u8]>) -> Result<Option<Folded>, ServerError>;

/// How many live rows an archived partition holds, judged from its archive map's entry alone with
/// nothing read, or none where only a read of its records can say
/// ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)).
/// A table names one of these for a page that counts its rows alone, and only where an entry it
/// answers for holds exactly the live rows a read of its records would hand out:
///
/// * `chain` - Where the page's view says the partition's records are
pub type EntryRows = fn(&ChainEntry) -> Option<u32>;

/// What a table's fold found or made of the bytes it was handed
/// ([F134](../../../../docs/src/features/walked-records-uncopied.md))
#[derive(Debug)]
pub enum Folded {
    /// An archived record handed in alone, every row of it live, handed out as it lies: its live rows
    AsItLies(u32),
    /// An archived record handed in alone that holds a tombstone, which no merge writes: handed out
    /// only as a copy of its live rows, which the fold makes when the record is handed to it as a
    /// whole copy whose tombstones are to be taken out, once its page has drawn the copy
    Strip,
    /// What the fold made of a resident copy, or of an overlay over its archive: its live rows and
    /// their archived bytes
    Made(u32, AlignedVec),
}

/// One part of a planned partition its encode steps took in pieces, in its order: the rows a step
/// found within the part's bounds (M23)
#[derive(Debug)]
pub struct WalkPart {
    /// The rows the step took, a partition of them alone or the whole partition, of which only
    /// those within the part's bounds are its; none once the partition was resident no longer,
    /// its archive holding the rest. A step's copy is in room its thread keeps (O202)
    pub rows: Option<StepCopy>,
    /// Whether its rows are new rows over the partition's archive, which lies under them
    pub overlay: bool,
    /// The archived sort key the part starts after, none for the partition's first part
    pub after: Option<AlignedVec>,
    /// The archived sort key the part ends at, none for the partition's last part
    pub last: Option<AlignedVec>,
    /// What its page drew for its rows, which the fold gives back once it has passed the part, or
    /// keeps as the piece the part is handed out as
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
    pub drawn: u64,
}

/// Fold the parts a planned partition's encode steps took over its archive, a step at a time, its
/// live rows handed out in sort order as pieces of at most a step's bytes each (M23,
/// [F127](../../../../docs/src/features/folds-in-steps.md))
///
/// Returns the live rows and every piece, or nothing if no row of it is live, or what the budget
/// shed for a piece. The fold reads its archive's base a record at a time and lets each record go
/// once it has read past it, giving its room back
/// ([O168](../../../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)).
/// A table names one of these beside its fold:
///
/// * `key` - The partition key, for an error
/// * `parts` - Its parts, in their order
/// * `archived` - Its archive's records as the map held them after the last part's step, each
///   verified and none folded, where an overlay's rows lie over them or the rest of the partition
///   lies in them ([F133](../../../../docs/src/features/bounded-records.md))
/// * `steps` - The page's steps, which the fold yields at between its pieces
/// * `room` - What the fold holds of its page's draws, each piece drawn and each record given back
pub type WalkPieces = for<'a> fn(
    u64,
    Vec<WalkPart>,
    Option<ChainRead<RecordBytes>>,
    &'a mut Steps,
    FoldRoom<'a>,
) -> WalkFolding<'a>;

/// A fold of a planned partition's parts under way: its live rows, every piece and each piece's
/// live rows once it is done, or none if no row lived (M23; each piece's rows since
/// [F132](../../../../docs/src/features/whole-partitions-in-answers.md)), or what the budget shed for
/// a piece it made (O168)
pub type WalkFolding<'a> = futures::future::LocalBoxFuture<
    'a,
    Result<Result<Option<(u32, Vec<RecordBytes>, Vec<u32>)>, Shed>, ServerError>,
>;

/// What a walked partition's bytes are: its table's archived partition, as every walk hands out, or what
/// an encode step made of a loaded row it held to its page's filter on the loop
/// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WalkedKind {
    /// Its table's archived partition
    #[default]
    Partition,
    /// A row the filter dropped on the loop: no bytes, and one row read
    Dropped {
        /// The row's size as its table counts it, which its page's task steps by as it would by the row
        /// ([Resolved #382](../../../../docs/src/appendix/resolved/dropped-rows-stepped.md))
        estimate: u64,
    },
    /// A row the filter kept, built as its projection on the loop: the projection's archived bytes
    Projected {
        /// The row's size as its table counts it, which its page's task steps by as it would by the row
        estimate: u64,
    },
}

/// One partition a page handed out
#[derive(Debug)]
pub struct WalkedPartition {
    /// Its key
    pub key: u64,
    /// How many live rows it holds, every piece's
    pub rows: u32,
    /// Its archived bytes, as a snapshot's record holds them, with no tombstone: the whole
    /// partition, or the first piece of one handed out in pieces. An archived record is where its
    /// read put it, never copied, and holds that read's buffer
    /// ([F134](../../../../docs/src/features/walked-records-uncopied.md))
    pub bytes: RecordBytes,
    /// The rest of a partition a scan's page folded a step at a time, each piece a partition of a
    /// stretch of its live rows in sort order, at most a step's bytes of them, or each record after
    /// the first of a partition in pieces as it lies; empty for every other partition (M23,
    /// [F127](../../../../docs/src/features/folds-in-steps.md),
    /// [F133](../../../../docs/src/features/bounded-records.md))
    pub more: Vec<RecordBytes>,
    /// The live rows of each piece in `more`, in its order; empty when `more` is
    ///
    /// A scan's answer in partitions names each piece's rows in its chunk's head, which a client
    /// holds the piece to ([F132](../../../../docs/src/features/whole-partitions-in-answers.md)).
    pub more_rows: Vec<u32>,
    /// What its bytes are: its table's archived partition, but for a row an encode step held to its page's
    /// filter on the loop ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    pub kind: WalkedKind,
}

impl WalkedPartition {
    /// Every piece of the partition's bytes, in sort order: its bytes, then any more
    pub fn pieces(&self) -> impl Iterator<Item = &RecordBytes> {
        // the first piece, which a partition not in pieces is whole in
        std::iter::once(&self.bytes).chain(self.more.iter())
    }

    /// The live rows of its first piece, `bytes`: every row less the rest's
    ///
    /// None if the rest's counts do not fit what it holds, which a body is never written from.
    pub fn first_rows(&self) -> Option<u32> {
        // a count for each piece after the first, and no more rows than the whole holds
        if self.more_rows.len() != self.more.len() {
            return None;
        }
        let rest = self
            .more_rows
            .iter()
            .try_fold(0u32, |sum, rows| sum.checked_add(*rows))?;
        self.rows.checked_sub(rest)
    }
}

/// The partitions a count's walk counted and handed out by their live rows alone, with no bytes, at their capture
/// ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
/// or from their entry
/// ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)):
/// how many, and their live rows, which a page that counts its rows alone folds as it folds any partition's rows,
/// with no [`WalkedPartition`] made for each
/// ([O231](../../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CountedPartitions {
    /// How many partitions were counted
    pub partitions: u32,
    /// Their live rows, every one's
    pub rows: u64,
}

impl CountedPartitions {
    /// Count one more partition of some live rows
    ///
    /// # Arguments
    ///
    /// * `rows` - Its live rows
    pub fn add(&mut self, rows: u32) {
        // one more partition counted
        self.partitions = self.partitions.saturating_add(1);
        // and its live rows with every one before it
        self.rows = self.rows.saturating_add(u64::from(rows));
    }
}

/// What a page's reads came to
#[derive(Debug, Default)]
pub struct WalkRows {
    /// The partitions, in ascending key order, but for those a count's walk counted by their rows alone
    pub partitions: Vec<WalkedPartition>,
    /// The partitions a count's walk counted and handed out by their live rows alone, none of them among
    /// `partitions` (O231)
    pub counted: CountedPartitions,
    /// Their bytes
    pub bytes: u64,
    /// Where the next page starts, or none once the range is walked
    pub next: Option<u64>,
    /// The last key the page's merge covered, handed out or read and found to hold no live row:
    /// where a page that ends short of its bounds goes on from
    /// ([item 371](../../../../docs/src/appendix/resolved/scan-page-over-dead-partitions.md))
    pub covered: Option<u64>,
    /// The bytes of the archived partitions its merge read and found to hold no live row, which
    /// count toward its byte bound as the bytes it hands out do (item 371)
    pub passed: u64,
    /// How many partitions came from memory
    pub resident: u32,
    /// How many came from an archive, merged with an overlay or not, or counted from its entry and
    /// never read
    /// ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
    pub archived: u32,
    /// How many archived records had moved and were looked up again
    pub reprobed: u32,
    /// How many archive reads the page issued, a chain's records a read each, which a node's
    /// figures count ([M23](../../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load))
    pub reads: u64,
    /// How many reads its view made of its archive map's runs from the device, their bytes, and the
    /// map's pages it took from the scans' cache with no read
    /// ([item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    pub map_reads: u64,
    /// The bytes of those reads (item 392)
    pub map_bytes: u64,
    /// The map's pages taken from the scans' cache (item 392)
    pub map_cached: u64,
    /// How many of its resident partitions it planned and had encoded in steps of the loop (M23)
    pub planned: u32,
    /// How many encode steps it asked of its loop, a planned partition's pieces a step each (M23)
    pub encode_steps: u32,
    /// The most bytes one of its encode steps copied off the loop (M23)
    pub largest_step: u64,
    /// What a scan page drew from its node's scan budget past what it was admitted with, given
    /// back once its bytes are dropped (F118)
    pub drawn: Vec<Permit>,
    /// How long a scan page's reads waited for their device's idle time or its trickle (F119)
    pub paced: std::time::Duration,
    /// The bytes a scan page's draws count it as holding at its end, its buffers and its copies,
    /// which a page of several tablets shrinks each tablet's draws to
    /// ([F141](../../../../docs/src/features/scan-pages-over-tablets.md)); zero for a driver's
    pub held: u64,
    /// The bytes it handed out of partitions that were resident (F141)
    pub from_memory: u64,
    /// The bytes of the archived records it read (F141)
    pub from_archives: u64,
    /// How far into the partition at `next` the page got, when it handed that partition out part
    /// way: the next page goes on inside it
    /// ([F142](../../../../docs/src/features/split-partitions.md))
    pub position: Option<Vec<u8>>,
    /// Whether the page ended because the next partition did not fit what it had left, or was cut
    /// at it (F142)
    pub full: bool,
    /// Its wave readers' polls by the page's end: their own cpu, which its merge's own is counted
    /// beside ([F157](../../../../docs/src/features/scan-cpu-by-part.md)), and those that held the
    /// shard past each bound by the wall with the longest
    /// ([Resolved #375](../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
    pub reader_holds: crate::shared::protocol::stats::PollHolds,
    /// The records its page kept that it left, and those its waves read on, for its page's later walks,
    /// whose bytes its draws hold among `held`
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    pub store: KeptRecords,
    /// The records its waves read on past its tablet (O191)
    pub read_on: u64,
    /// The archived partitions it took from its page's kept records, with no read (O191)
    pub kept: u64,
    /// The kept records let go unused, its page's since its last walk among them (O191)
    pub kept_dropped: u64,
}

impl WalkRows {
    /// The partitions handed out so far, those a count's walk counted by their rows alone among them, which
    /// its bound of partitions counts as it counts any (O231)
    #[must_use]
    pub fn handed(&self) -> usize {
        // those handed out as partitions and those counted by their rows alone
        self.partitions.len().saturating_add(self.counted.partitions as usize)
    }
}

/// What a scan page has drawn from its node's scan budget, drawn again as its reads pass it
/// ([F118](../../../../docs/src/features/scan-budget.md))
///
/// A page is admitted with a draw of its byte bound and its capture's excess; every archived
/// record it reads past what it drew is drawn before the record is read, so no buffer of a scan's
/// page is ever allocated past its budget.
#[derive(Debug)]
pub struct PageDraws {
    /// The node's scan budget
    budget: Arc<Budget>,
    /// The latency level of the page, which its draws wait their turn at
    /// ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
    level: crate::shared::levels::LatencyLevel,
    /// The bytes drawn for the page so far, admission's included
    drawn: u64,
    /// The bytes the page holds so far, captured and read
    held: u64,
    /// The permits drawn past admission's, handed back with the page
    permits: Vec<Permit>,
    /// Where the page's waiter says it gave the page up, so a draw waiting its turn for room stops
    /// waiting then (F135); none for a page no waiter watches
    watch: Option<Arc<PageWatch>>,
}

impl PageDraws {
    /// A page's draws, as its admission and its capture left them
    ///
    /// # Arguments
    ///
    /// * `budget` - The node's scan budget
    /// * `level` - The page's latency level, which its draws wait their turn at (F178)
    /// * `drawn` - The bytes drawn for the page already
    /// * `held` - The bytes its capture holds
    #[must_use]
    pub fn new(budget: Arc<Budget>, level: crate::shared::levels::LatencyLevel, drawn: u64, held: u64) -> Self {
        PageDraws {
            budget,
            level,
            drawn,
            held,
            permits: Vec::new(),
            watch: None,
        }
    }

    /// The same draws, each of which waiting its turn for room stops waiting once the page's waiter
    /// gives the page up ([F135](../../../../docs/src/features/scan-budget-floor.md))
    ///
    /// # Arguments
    ///
    /// * `watch` - Where the page's waiter says it gave the page up, if anything waits on it
    #[must_use]
    pub fn watched(self, watch: Option<Arc<PageWatch>>) -> Self {
        PageDraws { watch, ..self }
    }

    /// Draw `bytes` from the budget, waiting its turn for room at the page's level until the page is given up (F135,
    /// F178)
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes past what the page drew already
    ///
    /// # Errors
    ///
    /// What the budget shed, once its wait ran out or the page was given up.
    async fn draw(&mut self, bytes: u64) -> Result<(), crate::server::budget::Shed> {
        // a page its waiter gave up waits for no room
        let watch = self.watch.clone();
        let permit = self
            .budget
            .draw_until(self.level, bytes, DRAW_WAIT, || watch.as_ref().is_some_and(|watch| watch.is_abandoned()))
            .await?;
        self.drawn += permit.bytes();
        self.permits.push(permit);
        Ok(())
    }

    /// Draw what the page needs to hold `more` bytes besides what it holds, waiting a while for it
    ///
    /// # Arguments
    ///
    /// * `more` - The bytes about to be read
    ///
    /// # Errors
    ///
    /// What the budget shed, once its wait ran out or at once for a page past the whole budget.
    async fn cover(&mut self, more: u64) -> Result<(), crate::server::budget::Shed> {
        let wanted = self.held.saturating_add(more);
        // a page that would hold more than the whole budget is never given it however long it
        // waits, so it is told at once, and its partition refused by name if it holds nothing else
        // (item 370): judged by one draw alone, past half the budget the second of a partition's
        // two draws found no room, and the page was shed on every ask
        let limit = self.budget.limit();
        if wanted > limit {
            return Err(crate::server::budget::Shed { needed: wanted, limit });
        }
        if wanted > self.drawn {
            self.draw(wanted - self.drawn).await?;
        }
        self.held = wanted;
        Ok(())
    }

    /// Draw what the page needs to hold `more` bytes besides what it holds and room for `ahead` more
    /// it will hold soon, in one draw, so it never holds the one while it waits for the other
    /// ([item 374](../../../../docs/src/appendix/resolved/scan-draws-held-and-waited.md)): a wave's
    /// reads drew alone and its merge's copies after, so pages each read a large partition and each
    /// waited for room the others' reads held, and were shed with their reads thrown away
    ///
    /// # Arguments
    ///
    /// * `more` - The bytes about to be read
    /// * `ahead` - The bytes the page will hold beside them once its merge copies them
    ///
    /// # Errors
    ///
    /// What the budget shed, once its wait ran out or at once for a page past the whole budget.
    async fn cover_ahead(&mut self, more: u64, ahead: u64) -> Result<(), crate::server::budget::Shed> {
        let wanted = self.held.saturating_add(more);
        let room = wanted.saturating_add(ahead);
        // a page that would hold more than the whole budget is told at once (item 370)
        let limit = self.budget.limit();
        if room > limit {
            return Err(crate::server::budget::Shed { needed: room, limit });
        }
        // the reads and their copies drawn together, the copies left for the merge's covers to find
        if room > self.drawn {
            self.draw(room - self.drawn).await?;
        }
        self.held = wanted;
        Ok(())
    }

    /// Draw what the page needs to hold `more` bytes besides what it holds if the budget has room for it
    /// now, never waiting: what a wave's reading on draws, which a page never sheds or waits for
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// Returns whether the page holds them now; on a budget in turn, never while a draw waits for room.
    ///
    /// # Arguments
    ///
    /// * `more` - The bytes about to be read
    fn try_cover(&mut self, more: u64) -> bool {
        let wanted = self.held.saturating_add(more);
        // nothing past the whole budget, and nothing a draw waiting its turn at the page's level or above wants (F135,
        // F178)
        if wanted > self.budget.limit() {
            return false;
        }
        if wanted > self.drawn {
            let Some(permit) = self.budget.try_draw(self.level, wanted - self.drawn) else {
                return false;
            };
            self.drawn += permit.bytes();
            self.permits.push(permit);
        }
        self.held = wanted;
        true
    }

    /// The most the node's scan budget may hold, which the records a page keeps are a share of at most
    /// (O191)
    fn limit(&self) -> u64 {
        self.budget.limit()
    }

    /// Note that the page holds `bytes` it drew for no longer, so what it holds next fits in their
    /// room first; the permits stay with the page, which gives them back with its bytes (M23)
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bytes let go
    fn release(&mut self, bytes: u64) {
        // what it drew it keeps, and only its count of what it holds moves
        self.held = self.held.saturating_sub(bytes);
    }

    /// Whether the page could hold `more` bytes besides what it holds within the whole budget,
    /// which a wave asks of each partition past its first before it plans it (item 370)
    ///
    /// # Arguments
    ///
    /// * `more` - The bytes it would hold
    #[must_use]
    pub(super) fn could_hold(&self, more: u64) -> bool {
        // what it holds, and the more, against everything the budget may hold
        self.held.saturating_add(more) <= self.budget.limit()
    }

    /// Refuse at once a partition the page will need to hold `more` bytes for beside what it holds,
    /// when that would take the page past the whole budget, drawing nothing either way
    /// ([O163](../../../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused))
    ///
    /// # Arguments
    ///
    /// * `more` - The bytes the page will hold for the partition past what it holds now
    ///
    /// # Errors
    ///
    /// A shed that never fits, its need the page's whole holding, if the budget could never give it.
    pub(super) fn refuse_past(&self, more: u64) -> Result<(), crate::server::budget::Shed> {
        // the same judgement as a draw past the whole budget, made before anything is encoded or read
        if self.could_hold(more) {
            return Ok(());
        }
        Err(crate::server::budget::Shed {
            needed: self.held.saturating_add(more),
            limit: self.budget.limit(),
        })
    }
}

/// The room a fold over an archived partition's records holds of its page's draws: each piece it
/// makes drawn as it is made, and each record of the base given back once the fold has read past it
/// ([O168](../../../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made))
///
/// A fold reads its base and pieces in sort order, so a record it has read past holds no row it
/// needs again: the record is let go and the room its read held is the pieces' after it. Only the
/// fragments, which lie over every record, are held to the fold's end. A page draws its reads and
/// [`fold_room`] ahead together, so a piece is drawn past that room only where it encodes to more
/// than the records it came from.
///
/// The parts a planned partition's encode steps took are let go the same way, each once the fold
/// has passed it, and what its step drew given back; and a part or a record that is one live row past
/// a step's bytes is handed out where it lies, what was drawn for it kept as its piece's, never given
/// back nor drawn again
/// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)). So is a
/// fragment of one such row whose key no newer fragment and no part holds, once the fold is done with
/// every fragment ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md)).
pub struct FoldRoom<'a> {
    /// A scan page's draws on its node's scan budget, none for a page that draws nothing or a fold
    /// whose caller draws for it
    draws: Option<&'a mut PageDraws>,
    /// What each record of the base holds of the page, its read's buffer and copy, in sort order
    records: Vec<u64>,
    /// What each fragment holds of the page, its read's buffer and copy, oldest first (item 481)
    fragments: Vec<u64>,
    /// What the page counts held for the fold's reads, base and fragments, not given back yet
    reads: u64,
    /// What the page drew for each part's rows, in the parts' order (item 377)
    parts: Vec<u64>,
    /// What the page counts held for the parts, not given back nor kept yet (item 377)
    parts_held: u64,
}

impl<'a> FoldRoom<'a> {
    /// A fold whose page draws nothing for it here: a driver's page, or one whose caller drew for its
    /// pieces and gives its reads back itself
    #[must_use]
    pub fn unbudgeted() -> Self {
        FoldRoom {
            draws: None,
            records: Vec::new(),
            fragments: Vec::new(),
            reads: 0,
            parts: Vec::new(),
            parts_held: 0,
        }
    }

    /// A fold's room on its page's draws
    ///
    /// # Arguments
    ///
    /// * `draws` - A scan page's draws on its node's scan budget, none for a page that draws nothing
    /// * `records` - What each record of the base holds of the page, in sort order
    /// * `fragments` - What each fragment holds of the page, oldest first
    /// * `reads` - What the page counts held for the fold's reads, which is all it gives back
    fn new(draws: Option<&'a mut PageDraws>, records: Vec<u64>, fragments: Vec<u64>, reads: u64) -> Self {
        FoldRoom {
            draws,
            records,
            fragments,
            reads,
            parts: Vec::new(),
            parts_held: 0,
        }
    }

    /// Take what the page drew for each part's rows, which the fold gives back as it passes each
    /// part, or keeps for one it hands out where it lies (item 377)
    ///
    /// # Arguments
    ///
    /// * `parts` - What the page drew for each part, in the parts' order
    pub fn parts(&mut self, parts: Vec<u64>) {
        // a room that draws nothing gives nothing back, so it counts none of them
        if self.draws.is_none() {
            return;
        }
        self.parts_held = parts.iter().fold(0u64, |held, drawn| held.saturating_add(*drawn));
        self.parts = parts;
    }

    /// Draw a piece the fold made, past the room drawn ahead only where it does not fit there
    ///
    /// # Arguments
    ///
    /// * `bytes` - The piece's bytes
    ///
    /// # Errors
    ///
    /// What the budget shed, once its wait ran out or at once for a page past the whole budget.
    pub async fn made(&mut self, bytes: u64) -> Result<(), Shed> {
        // a page that draws nothing holds nothing to cover
        match self.draws.as_deref_mut() {
            Some(draws) => draws.cover(bytes).await,
            None => Ok(()),
        }
    }

    /// Give back a record of the base the fold has read past and let go, so the pieces after it take
    /// its room
    ///
    /// # Arguments
    ///
    /// * `record` - Its place in the base, from 0
    pub fn passed(&mut self, record: usize) {
        // never more than the page counts held for the reads, whichever chain they were read from
        let given = self.records.get(record).copied().unwrap_or(0).min(self.reads);
        self.reads -= given;
        if let Some(draws) = self.draws.as_deref_mut() {
            draws.release(given);
        }
    }

    /// Keep a record of the base the fold hands out where it lies as one of its pieces: its read's
    /// room is the piece's now, never given back by the fold nor drawn again (item 377)
    ///
    /// # Arguments
    ///
    /// * `record` - Its place in the base, from 0
    pub fn kept_record(&mut self, record: usize) {
        // no longer the reads', and never more than the page counts held for them
        let kept = self.records.get(record).copied().unwrap_or(0).min(self.reads);
        self.reads -= kept;
    }

    /// Keep a fragment the fold hands out where it lies as one of its pieces, a lone row no newer
    /// fragment and no part holds the key of: its read's room is the piece's now, never given back by
    /// the fold nor drawn again
    /// ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md))
    ///
    /// # Arguments
    ///
    /// * `fragment` - Its place among the fragments, oldest first, from 0
    pub fn kept_fragment(&mut self, fragment: usize) {
        // no longer the reads', and never more than the page counts held for them
        let kept = self.fragments.get(fragment).copied().unwrap_or(0).min(self.reads);
        self.reads -= kept;
    }

    /// Give back what the page drew for a part the fold has passed and let go, so the pieces after
    /// it take its room (item 377)
    ///
    /// # Arguments
    ///
    /// * `part` - Its place among the parts, from 0
    pub fn part_passed(&mut self, part: usize) {
        // never more than the page counts held for the parts
        let given = self.parts.get(part).copied().unwrap_or(0).min(self.parts_held);
        self.parts_held -= given;
        if let Some(draws) = self.draws.as_deref_mut() {
            draws.release(given);
        }
    }

    /// Keep a part the fold hands out where it lies as one of its pieces: what its step drew is the
    /// piece's now, never given back by the fold nor drawn again (item 377)
    ///
    /// # Arguments
    ///
    /// * `part` - Its place among the parts, from 0
    pub fn kept_part(&mut self, part: usize) {
        // no longer the parts', and never more than the page counts held for them
        let kept = self.parts.get(part).copied().unwrap_or(0).min(self.parts_held);
        self.parts_held -= kept;
    }

    /// Give back what the reads and the parts still hold once the fold is done or shed: its
    /// fragments, any record of the base or part it never reached, and what each record's need
    /// rounded
    pub fn ended(mut self) {
        // everything the reads and the parts were counted for, and nothing more
        if let Some(draws) = self.draws.as_deref_mut() {
            draws.release(self.reads.saturating_add(self.parts_held));
        }
        self.reads = 0;
        self.parts_held = 0;
    }
}

/// What a page will hold for a planned partition its encode steps take in pieces, projected from its
/// first piece ([O163](../../../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused))
///
/// ~~A page holds the parts its steps took and, once they are done, the pieces its fold makes of them
/// beside them; an overlay holds the archive its rows lie over too, as its read's buffers, and the
/// fold's copy of it.~~ A page holds the parts its steps took once: its fold lets each part go as it
/// passes it and hands a lone row past a step out where it lies, so beside the parts it holds only
/// the room its fold makes pieces in, and an overlay the archive its rows lie over, as its read's
/// buffers
/// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)). The parts
/// are projected from the piece: the whole partition's size as its table counts it, at the bytes its
/// first piece encoded to for each it counted, so a count that runs over or under what its rows
/// encode to is scaled by its own rows' ratio.
///
/// Returns the projection, or none for a piece its table counted as nothing, which no ratio is read
/// from.
///
/// # Arguments
///
/// * `piece_bytes` - The bytes the first piece encoded to
/// * `counted` - The first piece's size as its table counts a partition's
/// * `of` - The whole partition's size by the same count
/// * `archive_read` - What a read of the archive an overlay lies over holds, none for no overlay
/// * `room` - The room the fold makes its pieces in beside the parts and the read
#[must_use]
pub fn projected_hold(piece_bytes: u64, counted: u64, of: u64, archive_read: u64, room: u64) -> Option<u64> {
    // a piece counted as nothing gives no ratio to scale its partition's count by
    if counted == 0 {
        return None;
    }
    // the parts, the whole partition at its first piece's bytes a counted byte, in wide arithmetic
    let parts = u128::from(of) * u128::from(piece_bytes) / u128::from(counted);
    let parts = u64::try_from(parts).unwrap_or(u64::MAX);
    // held once, beside an overlay's read and the room the fold makes its pieces in (item 377)
    Some(parts.saturating_add(archive_read).saturating_add(room))
}

/// What a walk page's reads of its archive map's runs wait for and hold
/// ([item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
///
/// A scan page's view reads the map's runs from the device wherever its range lies, resident rows
/// or not, and those reads keep to what its reads of records keep to: their buffer drawn from the
/// scan budget before it is allocated (F118), their bytes taken from the device's pace (F119,
/// F128) and their place among the device's scan reads in flight (F128), held only while the read
/// is in flight. A driver's page has neither and waits for nothing (F129). The device is the one
/// the map lies on, beside the table's other maps on the latency root, which is another than its
/// archives' where the roots are apart ([item 445](../../../../docs/src/appendix/resolved/scan-map-reads-paced-by-their-device.md)).
pub(super) struct PageMapReads<'a> {
    /// A scan page's pace through its device, none for a driver's page or a node that paces nothing
    pace: Option<&'a mut PagePace>,
    /// A scan page's draws on its node's scan budget, none for a driver's page
    draws: Option<&'a mut PageDraws>,
    /// The place among its device's scan reads the read in flight holds
    slot: Option<ScanRead>,
}

impl<'a> PageMapReads<'a> {
    /// A page's reads of its map, through its pace and its draws if it is a scan's
    ///
    /// # Arguments
    ///
    /// * `pace` - A scan page's pace through its device
    /// * `draws` - A scan page's draws on its node's scan budget
    pub(super) fn new(pace: Option<&'a mut PagePace>, draws: Option<&'a mut PageDraws>) -> Self {
        PageMapReads { pace, draws, slot: None }
    }
}

impl RunReads for PageMapReads<'_> {
    /// Draw the read's buffer, take its bytes from the device's pace, then its place among the
    /// device's scan reads, in the order a read of records does
    ///
    /// # Arguments
    ///
    /// * `bytes` - What the read reads
    ///
    /// # Errors
    ///
    /// The scan budget's refusal once it has no room, or the page's giving up, and nothing is read.
    async fn admit(&mut self, bytes: u64) -> Result<(), ServerError> {
        // its buffer drawn before it is allocated, as every buffer a scan's page holds is (F118)
        if let Some(draws) = self.draws.as_deref_mut() {
            draws.cover(bytes).await.map_err(|shed| {
                ServerError::Shoal(ShoalError::ScanBudget {
                    needed: shed.needed,
                    limit: shed.limit,
                    key: 0,
                })
            })?;
        }
        let Some(pace) = self.pace.as_deref_mut() else {
            return Ok(());
        };
        // its bytes from its device's pace, and nothing more taken once its waiter gave it up
        if !pace.take(bytes).await {
            self.done(bytes);
            return Err(given_up());
        }
        // and its place among the device's scan reads in flight, held until it is done (F128), a
        // Standard or Critical page's counted as the device's I/O instead (F175)
        let watch = pace.watch();
        let device = pace.device().clone();
        match device.read_at(bytes, watch.as_deref(), pace.read_at()).await {
            Some(slot) => {
                self.slot = Some(slot);
                Ok(())
            }
            None => {
                self.done(bytes);
                Err(given_up())
            }
        }
    }

    /// Let go of the read's place among the device's scan reads, and of its buffer's room
    ///
    /// # Arguments
    ///
    /// * `bytes` - What it read
    fn done(&mut self, bytes: u64) {
        // the place first, which counts the read done on its device and what its bytes cost
        self.slot = None;
        if let Some(draws) = self.draws.as_deref_mut() {
            draws.release(bytes);
        }
    }
}

/// The archived half of a page: the map's view of the range, and the map to read through
pub struct ArchivedWalk {
    /// The map, and its index as it stood when the page began; none for an engine that stores nothing
    inner: Option<(Arc<ArchiveMap>, Scan)>,
    /// Whether the view hands out each partition's fields record where it has one, as a partition
    /// of that one record, so the rest of the walk reads it as any record (F155)
    fields: bool,
    /// A walk of named keys' order, which the view hands its chains out in; none for a walk of a span,
    /// whose view hands them out ascending as its index scans them
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    order: Option<InOrder>,
    /// The record bound its table's merges cut by, past which a record is one row its fold never
    /// copies; none named counts every record as one the fold may copy
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
    record_bound: usize,
}

/// A walk of named keys' view of its archive in its keys' order: its index's scan of their keys, which
/// is ascending, read whole at its first read off the loop and handed out by each key's place (O197)
struct InOrder {
    /// The walk's keys, and their places
    named: Arc<NamedKeys>,
    /// The chains read from the scan so far, each with its key's place, kept across a read the
    /// page's budget or its waiter refused so none is lost
    found: Vec<(u32, u64, ChainEntry)>,
    /// Every chain in its key's place, once the scan is read to its end
    ordered: Option<VecDeque<(u64, ChainEntry)>>,
}

impl InOrder {
    /// The next chain in the walk's order, the index's scan read to its end first
    ///
    /// # Arguments
    ///
    /// * `scan` - The index's scan of the walk's keys, ascending
    /// * `reads` - What each read of the map waits for and holds
    async fn next_from<R: RunReads>(
        &mut self,
        scan: &mut Scan,
        reads: &mut R,
    ) -> Result<Option<(u64, ChainEntry)>, ServerError> {
        if self.ordered.is_none() {
            // every chain of the walk's keys, each beside its place, a key the walk does not name last
            while let Some((key, chain)) = scan.next_with(reads).await? {
                let place = self.named.rank(key).unwrap_or(u32::MAX);
                self.found.push((place, key, chain));
            }
            // then by their places, which is the order the walk hands its partitions out in
            self.found.sort_unstable_by_key(|(place, key, _)| (*place, *key));
            self.ordered = Some(self.found.drain(..).map(|(_, key, chain)| (key, chain)).collect());
        }
        Ok(self.ordered.as_mut().and_then(VecDeque::pop_front))
    }
}

impl std::fmt::Debug for ArchivedWalk {
    /// Whether the walk reads an archive, since a scan holds nothing worth printing
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArchivedWalk")
            .field("archived", &self.inner.is_some())
            .finish()
    }
}

/// The bytes an archived partition's records hold, read before they are
///
/// # Arguments
///
/// * `chain` - Where the view says its records are
fn chain_bytes(chain: &ChainEntry) -> u64 {
    // the base, every piece and every fragment (F133)
    chain.bytes()
}

/// The room a fold makes its pieces in beside its reads, which its page draws ahead with them: the most
/// its fragments' rows could need, and the least, where every fragment of a step's bytes or more is one
/// live row its fold hands out where it lies
/// ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md))
///
/// Nothing in an archive's map says how many rows a fragment holds, so a page draws before its read
/// what a fragment of many rows would need. Where that could never fit its budget beside the
/// partition's own reads, it draws the least instead, and its fold draws any piece it makes past it as
/// it makes it: a lone row's fragment needs none, and one of many rows is refused once its pieces pass
/// the budget, after its read rather than before it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct FoldAhead {
    /// The room every fragment's rows need, written again into pieces beside the fragment's read
    pub most: u64,
    /// The room only the fragments under a step's bytes need, those past it taken for lone rows
    pub least: u64,
}

impl FoldAhead {
    /// The room a page draws ahead beside a partition's own hold: the most, unless the two could never
    /// fit the whole budget, and then the least (item 481)
    ///
    /// Judged by the partition alone, never by what else its page holds: a partition the most fits
    /// alone is shed from a full page as before, and fits the next, whose fold needs no more than it
    /// drew.
    ///
    /// # Arguments
    ///
    /// * `own` - What the page holds or will hold for the partition beside the room: its reads, and its
    ///   steps' parts under an overlay
    /// * `limit` - The most the node's scan budget may hold
    #[must_use]
    pub(super) fn beside(self, own: u64, limit: u64) -> u64 {
        // the room a fragment of many rows needs wherever the budget could ever hold it
        if own.saturating_add(self.most) <= limit {
            return self.most;
        }
        self.least
    }
}

/// The room a fold over an archived partition's fragments makes its pieces in beside its reads, which
/// its page draws ahead with them, or none for a partition with no fragment, whose records are handed
/// out where their reads put them
/// ([O168](../../../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made),
/// [item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md))
///
/// # Arguments
///
/// * `chain` - Where its records are
/// * `bound` - The record bound its table's merges cut by, past which a record is one row
fn fold_room(chain: &ChainEntry, bound: usize) -> FoldAhead {
    // records handed out as they lie make no pieces
    if chain.fragments.is_empty() {
        return FoldAhead::default();
    }
    fold_room_over(chain.base_records(), &chain.fragments, bound)
}

/// The room a fold makes its pieces in beside the reads of the records it folds: the largest record of
/// its base, whose rows' pieces it holds until it lets the record go and gives its read's room back;
/// every fragment, whose rows land in the pieces while the fragment is held to the fold's end; and a
/// step's slack for what the pieces encode to past the rows' records (O168)
///
/// A record past its table's record bound is one row, since a merge halves a record past the bound
/// while it holds two: the fold hands it out where it lies or hides it under a newer row, and never
/// folds it, so it needs no room
/// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)). A partition
/// spread past the records its map allows has records past the bound of many rows, whose pieces are
/// drawn as the fold makes them. A fragment is never past the bound, so nothing but its read says
/// whether it is one row: the least room leaves out every fragment of a step's bytes or more, as a
/// lone row's fragment the fold hands out where it lies
/// ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md)).
///
/// # Arguments
///
/// * `base` - The records of its base it folds, in sort order
/// * `fragments` - The fragments over them
/// * `bound` - The record bound its table's merges cut by
fn fold_room_over<'e>(base: impl Iterator<Item = &'e ArchiveEntry>, fragments: &[ArchiveEntry], bound: usize) -> FoldAhead {
    // one record's rows at a time, beside every fragment's; a record past the bound is a lone row
    // the fold never copies (item 377)
    let bound = bound as u64;
    let largest = base
        .map(|entry| entry.size as u64)
        .filter(|size| *size <= bound)
        .max()
        .unwrap_or(0);
    // every fragment's rows written again, and only those of fragments under a step where a fragment
    // past one is a lone row handed out as it lies (item 481)
    let every: u64 = fragments.iter().map(|entry| entry.size as u64).sum();
    let small: u64 = fragments
        .iter()
        .map(|entry| entry.size as u64)
        .filter(|size| *size < STEP as u64)
        .sum();
    // a step's slack beside either
    let slack = largest.saturating_add(STEP as u64);
    FoldAhead {
        most: slack.saturating_add(every),
        least: slack.saturating_add(small),
    }
}

/// The least block a scan's read is charged to its device and teaches it by: a flash device's page, which a read of
/// one 512-byte sector costs about as much as, so a lone small record teaches its device what such a read costs
/// ([item 449](../../../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md))
pub const DEVICE_BLOCK: u64 = 4096;

/// The bytes a scan's read of a stretch of an archive's file is charged to its device's pace and teaches it by:
/// every whole block the stretch touches, a block the larger of its map's read alignment and [`DEVICE_BLOCK`]
///
/// Never the stretch alone: a record of 150 bytes is a block's read, and taught as its 150 its whole latency set
/// what each of them cost, 27 times a page's. The lab's NVMe drives align direct reads to 512 bytes, which would
/// still teach a lone record's latency over a sector, eight times a page's cost a byte
/// ([item 449](../../../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md)).
///
/// # Arguments
///
/// * `start` - Where the stretch starts in its file
/// * `end` - Where it ends
/// * `alignment` - Its map's read alignment
fn device_bytes(start: u64, end: u64, alignment: u64) -> u64 {
    // from the block the stretch starts in to the end of the block it ends in, a block at least a page
    let alignment = alignment.max(DEVICE_BLOCK);
    let from = start - start % alignment;
    let to = end.div_ceil(alignment).saturating_mul(alignment);
    to.saturating_sub(from)
}

/// The bytes a read of one record takes of its device: its checksum ahead of it and its payload, in whole blocks
///
/// # Arguments
///
/// * `entry` - Where the record is
/// * `alignment` - Its map's read alignment
fn record_device_bytes(entry: &ArchiveEntry, alignment: u64) -> u64 {
    // what a verified read of it reads, rounded out to its device's blocks
    device_bytes(entry.offset.saturating_sub(reads::RECORD_LEAD), entry.offset + entry.size as u64, alignment)
}

/// The bytes a read of a partition's records takes of its device: each record a read of its own, in whole blocks
///
/// # Arguments
///
/// * `chain` - Where its records are
/// * `alignment` - Its map's read alignment
fn chain_device_bytes(chain: &ChainEntry, alignment: u64) -> u64 {
    // the base, every piece and every fragment, each read alone
    chain.records().map(|record| record_device_bytes(record, alignment)).sum()
}

/// A chain as a page of whole records reads it: as it is
///
/// # Arguments
///
/// * `chain` - The chain
fn whole_view_of(chain: ChainEntry) -> ChainEntry {
    // every record a fold takes
    chain
}

/// A chain as a page of fields alone reads it: its fields record where it has one (F155)
///
/// # Arguments
///
/// * `chain` - The chain
fn fields_view_of(chain: ChainEntry) -> ChainEntry {
    // a partition of its fields record, or its whole record where it has none
    chain.fields_view().unwrap_or(chain)
}

/// Count and say once that a page of fields alone read a partition's whole record, its fields
/// record lost or failing its checksum (F155)
///
/// # Arguments
///
/// * `map` - The table's map
/// * `key` - The partition
fn fields_fell_back(map: &ArchiveMap, key: u64) {
    // counted on the table's map, beside every other read of its archives that went wrong
    let fell = map.integrity.fields_fallbacks.get() + 1;
    map.integrity.fields_fallbacks.set(fell);
    if fell == 1 {
        event!(
            Level::WARN,
            msg = "a fields record could not be read; its whole record was read instead",
            partition = format!("{key:016x}"),
        );
    }
}

impl ArchivedWalk {
    /// The archived half of a page of an engine that stores nothing
    #[must_use]
    pub fn empty() -> Self {
        ArchivedWalk {
            inner: None,
            fields: false,
            order: None,
            record_bound: usize::MAX,
        }
    }

    /// The archived half of a page, from a map and its view of the page's range
    ///
    /// # Arguments
    ///
    /// * `map` - The archive map
    /// * `scan` - Its index over the page's range, as it stood when the page began
    #[must_use]
    pub fn new(map: Arc<ArchiveMap>, scan: Scan) -> Self {
        ArchivedWalk {
            inner: Some((map, scan)),
            fields: false,
            order: None,
            record_bound: usize::MAX,
        }
    }

    /// The same view, its table's merges cutting records by a bound, past which a record is one row
    /// its fold never copies, and draws no room for
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
    ///
    /// # Arguments
    ///
    /// * `bound` - The record bound its table's merges cut by
    #[must_use]
    pub fn record_bound(mut self, bound: usize) -> Self {
        self.record_bound = bound;
        self
    }

    /// The record bound its table's merges cut by, or none named (item 377)
    #[must_use]
    pub fn bound(&self) -> usize {
        self.record_bound
    }

    /// The same view of a walk of named keys, its scan of their keys handed out in the order the walk
    /// names them rather than ascending
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// # Arguments
    ///
    /// * `named` - The walk's keys, which its scan reads
    #[must_use]
    pub fn in_order(mut self, named: Arc<NamedKeys>) -> Self {
        // room for a chain a key, made here and filled off the loop at the view's first read
        self.order = Some(InOrder {
            named,
            found: Vec::new(),
            ordered: None,
        });
        self
    }

    /// The same view, handing out each partition's fields record where it has one when the page
    /// asks for fields alone (F155)
    ///
    /// # Arguments
    ///
    /// * `fields` - Whether the page reads fields records
    #[must_use]
    pub fn fields_only(mut self, fields: bool) -> Self {
        self.fields = fields;
        self
    }

    /// Whether this view hands out fields records (F155)
    #[must_use]
    pub fn reads_fields(&self) -> bool {
        self.fields
    }

    /// The archive map's delta entries the view copied and the runs it took a cursor over, none for
    /// an engine that stores nothing, which a capture counts its view by
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    #[must_use]
    pub fn taken(&self) -> (usize, usize) {
        // a view of no map took nothing
        match &self.inner {
            Some((_, scan)) => (scan.delta_entries(), scan.runs()),
            None => (0, 0),
        }
    }

    /// How long the view's scan took, by the wall, to copy the delta's entries and to make its
    /// cursors over the runs, in nanoseconds, none for an engine that stores nothing (item 353)
    #[must_use]
    pub fn took_ns(&self) -> (u64, u64) {
        // a view of no map took no time of its own
        match &self.inner {
            Some((_, scan)) => scan.took_ns(),
            None => (0, 0),
        }
    }

    /// The next archived partition of the range and where its records are, each read of the map's
    /// runs admitted by its page first: a scan page's take from its device's pace and its draw on
    /// the scan budget, a driver's page's nothing
    /// ([item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    ///
    /// # Arguments
    ///
    /// * `reads` - What each read of the map waits for and holds
    async fn next_with<R: RunReads>(&mut self, reads: &mut R) -> Result<Option<(u64, ChainEntry)>, ServerError> {
        // an engine that stores nothing has nothing archived, a span's view hands its chains out as its
        // scan reads them, and a walk of named keys' in their order (O197)
        let next = match (&mut self.inner, self.order.as_mut()) {
            (Some((_, scan)), None) => scan.next_with(reads).await?,
            (Some((_, scan)), Some(order)) => order.next_from(scan, reads).await?,
            (None, _) => None,
        };
        Ok(self.as_read(next))
    }

    /// The next archived partition of the range and where its records are, as
    /// [`ArchivedWalk::next_with`] hands it out, if the view's cursors have it at hand with no read of
    /// the map's runs; none where one would read, or for a walk of named keys, for the awaited step to
    /// take
    /// ([O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    fn try_next(&mut self) -> Option<Option<(u64, ChainEntry)>> {
        // an engine that stores nothing has nothing archived, and a walk of named keys' order is the
        // awaited step's (O197)
        let next = match (&mut self.inner, self.order.as_ref()) {
            (Some((_, scan)), None) => scan.try_next()?,
            (Some(_), Some(_)) => return None,
            (None, _) => None,
        };
        Some(self.as_read(next))
    }

    /// A partition the view handed out, as the page reads it: a page of fields alone reads a
    /// partition's fields record where it has one, as a partition of that record, and its whole record
    /// where it has none (F155)
    ///
    /// # Arguments
    ///
    /// * `next` - The partition and its chain, if the view had one
    fn as_read(&self, next: Option<(u64, ChainEntry)>) -> Option<(u64, ChainEntry)> {
        // a page of whole rows reads the chain as it is
        if !self.fields {
            return next;
        }
        next.map(|(key, chain)| match chain.fields_view() {
            Some(fields) => (key, fields),
            None => (key, chain),
        })
    }

    /// What the view read of its map's runs: reads of the device, their bytes, and the map's pages
    /// taken from the scans' cache, none for an engine that stores nothing (item 392)
    #[must_use]
    pub fn map_reads(&self) -> (u64, u64, u64) {
        // a view of no map, or one not yet read, read nothing
        match self.inner.as_ref().and_then(|(_, scan)| scan.reads()) {
            Some(reads) => (reads.reads.get(), reads.bytes.get(), reads.cached.get()),
            None => (0, 0, 0),
        }
    }

    /// Read an archived partition's records, each verified apart and none folded, looking it up
    /// again if its archive moved
    ///
    /// Returns the records, or nothing if the map no longer holds the partition, and whether it
    /// was looked up again.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Where the view says its records are
    async fn read(
        &self,
        key: u64,
        chain: &ChainEntry,
    ) -> Result<(Option<ChainRead<RecordBytes>>, bool), ServerError> {
        // nothing is archived without a map
        let Some((map, _)) = &self.inner else {
            return Ok((None, false));
        };
        // first where the view says, then where the map says now: the one rule every read of a
        // partition by its key keeps, a partition deleted since the page began left out
        // ([Resolved #343](../../../../docs/src/appendix/resolved/moved-partition-read-again.md)),
        // each record in a buffer of the heap's that may cross with the page (F134); a page of
        // fields alone follows a moved partition to its fields record (F155)
        let project = if self.fields { fields_view_of } else { whole_view_of };
        let read = map.read_records_from_as::<RecordBytes>(key, chain.clone(), project).await;
        match read {
            // a fields record lost or failing its checksum is read as its whole record, which is the
            // whole partition: slower, never a partition failed or missing from the page
            Err(ServerError::Shoal(ShoalError::CorruptArchive { .. } | ShoalError::ArchiveMissing { .. }))
                if self.fields =>
            {
                let now = map.chain_of(key).await?;
                match now {
                    Some(now) if now.fields == Some(chain.base) => {
                        fields_fell_back(map, key);
                        map.read_records_from::<RecordBytes>(key, now).await
                    }
                    _ => read,
                }
            }
            read => read,
        }
    }

    /// One whole partition of a chain's records: its one record as it lies, or every record folded
    ///
    /// # Arguments
    ///
    /// * `read` - The chain's records
    fn join(&self, read: ChainRead<RecordBytes>) -> Result<RecordBytes, ServerError> {
        // records are only ever read through a map
        let Some((map, _)) = &self.inner else {
            return Err(ServerError::GlommioGeneric(
                "a walk of an engine that stores nothing read an archive".into(),
            ));
        };
        // a partition of one record is that record, where its read put it
        let ChainRead { chain, mut base, fragments } = read;
        if base.len() == 1 && fragments.is_empty() {
            return Ok(base.remove(0));
        }
        // otherwise its pieces and then its fragments folded over its first record
        let first = base.remove(0);
        let rest: Vec<RecordBytes> = base.into_iter().chain(fragments).collect();
        match map.fold_records(chain.base.key, &first, &rest)? {
            PartitionBytes::Folded(folded) => Ok(RecordBytes::from(folded)),
            // a fold always makes bytes of its own; one that did not is copied all the same
            PartitionBytes::Record(record) => Ok(RecordBytes::from(aligned(&record))),
        }
    }
}

/// The most resident keys a thread's capture scratch keeps room for between captures
///
/// A walk page's capture gathers its tablet's resident keys on its shard's loop, and a scratch
/// kept from an earlier capture takes them without asking the allocator
/// ([O154](../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop)).
/// A tablet of more keys than this allocates its scratch each capture, as every capture did.
const CAPTURE_KEYS_KEPT: usize = 64 * 1024;

/// How many emptied deques of captured partitions a thread keeps for the captures after them (O154)
const RESIDENT_POOL_BUFFERS: usize = 4;

/// The most captured partitions a kept deque holds room for; a larger one is let go
const RESIDENT_POOL_ENTRIES: usize = 1024;

/// How many emptied small deques a thread keeps besides, one for each tablet a capture step takes ahead
/// of its walk, so a step of a page's next small tablets asks the allocator for none of their deques
/// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
const RESIDENT_SMALL_BUFFERS: usize = crate::server::shard::walk::AHEAD_TABLETS;

/// The most captured partitions a kept small deque holds room for: the most a tablet taken ahead of its
/// walk holds resident (O174)
const RESIDENT_SMALL_ENTRIES: usize = crate::server::shard::walk::AHEAD_RESIDENT;

std::thread_local! {
    /// The resident keys of this thread's last capture, emptied and kept for the next (O154)
    static CAPTURE_KEYS: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) };
    /// The deques of this thread's ended pages' captures, emptied and kept for the next (O154)
    static RESIDENT_POOL: std::cell::RefCell<Vec<VecDeque<(u64, Captured)>>> =
        const { std::cell::RefCell::new(Vec::new()) };
    /// The small deques of this thread's ended pages' captures, emptied and kept for the next small
    /// tablets' (O174)
    static RESIDENT_SMALL_POOL: std::cell::RefCell<Vec<VecDeque<(u64, Captured)>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// A capture's scratch of its tablet's resident keys, its thread's kept one, given back on drop
struct KeyScratch {
    /// The keys, in no order until the capture sorts them
    keys: Vec<u64>,
}

impl KeyScratch {
    /// The thread's kept scratch, emptied, with room for some keys
    ///
    /// # Arguments
    ///
    /// * `room` - The keys it is to hold
    fn with_room(room: usize) -> Self {
        // a tablet of more keys than a kept scratch holds has one made fresh, and the kept one is
        // left for the captures it holds
        if room > CAPTURE_KEYS_KEPT {
            return KeyScratch {
                keys: Vec::with_capacity(room),
            };
        }
        // the last capture's, or none on a thread that has kept none yet
        let mut keys = CAPTURE_KEYS
            .try_with(|kept| std::mem::take(&mut *kept.borrow_mut()))
            .unwrap_or_default();
        keys.clear();
        // a kept scratch with room already takes them without asking the allocator
        keys.reserve(room);
        KeyScratch { keys }
    }
}

impl Drop for KeyScratch {
    /// Empty the scratch and keep it for the thread's next capture, unless it grew past what a
    /// kept scratch holds or the thread kept a larger one meanwhile
    fn drop(&mut self) {
        self.keys.clear();
        if self.keys.capacity() > CAPTURE_KEYS_KEPT {
            return;
        }
        let keys = std::mem::take(&mut self.keys);
        // a thread being torn down keeps nothing
        let _ = CAPTURE_KEYS.try_with(|kept| {
            let mut kept = kept.borrow_mut();
            if kept.capacity() < keys.capacity() {
                *kept = keys;
            }
        });
    }
}

/// A page's captured resident partitions in key order, in a deque its thread keeps between pages
///
/// A walk page's capture fills it on its shard's loop, and a deque kept from an ended page takes
/// its partitions without asking the allocator; it is emptied and kept again when its page ends,
/// off the loop ([O154](../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop)).
/// It never leaves its thread, which its marker holds it to, so a deque is kept by the thread it
/// was taken from.
pub struct Resident {
    /// The partitions, the merge's next at the front
    entries: VecDeque<(u64, Captured)>,
    /// What keeps a page's captures on the thread whose pool they came from
    _thread: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl Resident {
    /// A deque with room for some partitions: one the thread kept if it has one, else a fresh one
    ///
    /// # Arguments
    ///
    /// * `room` - The partitions it is to hold
    #[must_use]
    pub fn with_room(room: usize) -> Self {
        // a page of no resident partition needs no deque at all, and takes none a thread kept (O174)
        if room == 0 {
            return Resident::from(VecDeque::new());
        }
        // a page of more partitions than a kept deque holds has one made fresh, and the kept ones
        // are left for the pages they hold
        if room > RESIDENT_POOL_ENTRIES {
            return Resident::from(VecDeque::with_capacity(room));
        }
        // a small page's from the small deques first, so a capture step's run of small tablets finds
        // one for each (O174); else the last deque an ended page kept, which a thread's pages grow to
        // what they capture
        let small = || {
            RESIDENT_SMALL_POOL
                .try_with(|pool| pool.borrow_mut().pop())
                .ok()
                .flatten()
        };
        let kept = (room <= RESIDENT_SMALL_ENTRIES)
            .then(small)
            .flatten()
            .or_else(|| {
                RESIDENT_POOL
                    .try_with(|pool| pool.borrow_mut().pop())
                    .ok()
                    .flatten()
            });
        let mut entries = kept.unwrap_or_default();
        // a kept deque with room already takes them without asking the allocator
        entries.reserve(room);
        Resident {
            entries,
            _thread: std::marker::PhantomData,
        }
    }
}

impl From<VecDeque<(u64, Captured)>> for Resident {
    /// A page's partitions captured some other way, kept like any once its page ends
    ///
    /// # Arguments
    ///
    /// * `entries` - The partitions, in key order
    fn from(entries: VecDeque<(u64, Captured)>) -> Self {
        Resident {
            entries,
            _thread: std::marker::PhantomData,
        }
    }
}

impl std::ops::Deref for Resident {
    type Target = VecDeque<(u64, Captured)>;

    /// The partitions
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl std::ops::DerefMut for Resident {
    /// The partitions, to take from
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.entries
    }
}

impl std::fmt::Debug for Resident {
    /// How many partitions it holds
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Resident").field("len", &self.entries.len()).finish()
    }
}

impl Drop for Resident {
    /// Empty the deque and keep it for the thread's next page, unless the thread keeps enough or
    /// it grew past what a kept deque holds
    fn drop(&mut self) {
        // what its page never took goes first
        self.entries.clear();
        let room = self.entries.capacity();
        if room == 0 || room > RESIDENT_POOL_ENTRIES {
            return;
        }
        let mut entries = std::mem::take(&mut self.entries);
        // a small deque among the small ones while they have room, for a capture step's next run of
        // small tablets (O174); a thread being torn down keeps nothing
        if room <= RESIDENT_SMALL_ENTRIES {
            let kept = RESIDENT_SMALL_POOL.try_with(|pool| {
                let mut pool = pool.borrow_mut();
                if pool.len() < RESIDENT_SMALL_BUFFERS {
                    pool.push(std::mem::take(&mut entries));
                    return true;
                }
                false
            });
            if kept.unwrap_or(true) {
                return;
            }
        }
        // else among the thread's kept deques of any size, while it keeps few enough
        let _ = RESIDENT_POOL.try_with(|pool| {
            let mut pool = pool.borrow_mut();
            if pool.len() < RESIDENT_POOL_BUFFERS {
                pool.push(entries);
            }
        });
    }
}

/// How many emptied deques of encoded answers a thread keeps: one for a capture step's own tablet and one
/// for each tablet it takes ahead of its walk, so a step that encodes them asks the allocator for none
/// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
const ENCODED_POOL_BUFFERS: usize = crate::server::shard::walk::AHEAD_TABLETS + 1;

/// The most answers a kept deque of encoded answers holds room for: the most keys one encode step takes,
/// which a capture step's encodes never pass; a larger one is let go (O205)
const ENCODED_POOL_ENTRIES: usize = crate::server::shard::walk::ENCODE_KEYS;

std::thread_local! {
    /// The deques of this thread's ended pages' encoded answers, emptied and kept for the next (O205)
    static ENCODED_POOL: std::cell::RefCell<Vec<VecDeque<(u64, Option<Captured>)>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// A page's answers to its planned partitions that a step encoded before its merge reached them, by key in
/// walk order, in a deque its thread keeps between pages
///
/// A capture step fills it on its shard's loop, and an encode step's answers past its first off it
/// ([F137](../../../../docs/src/features/encode-steps-together.md)); a deque kept from an ended page takes
/// them without asking the allocator, and is emptied and kept again when its page ends
/// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions)).
/// It never leaves its thread, which its marker holds it to.
pub struct HeldAnswers {
    /// The answers, the merge's next at the front
    entries: VecDeque<(u64, Option<Captured>)>,
    /// What keeps a page's answers on the thread whose pool they came from
    _thread: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl HeldAnswers {
    /// An empty deque that holds nothing until it is given room
    #[must_use]
    pub fn new() -> Self {
        HeldAnswers {
            entries: VecDeque::new(),
            _thread: std::marker::PhantomData,
        }
    }

    /// Make room for some answers besides those held: a deque the thread kept if this one has none yet
    ///
    /// # Arguments
    ///
    /// * `room` - The answers it is to hold besides
    pub fn reserve(&mut self, room: usize) {
        // a deque with no room yet takes one the thread kept, while what it is to hold fits one
        if self.entries.capacity() == 0 && room > 0 && room <= ENCODED_POOL_ENTRIES {
            if let Some(kept) = ENCODED_POOL.try_with(|pool| pool.borrow_mut().pop()).ok().flatten() {
                self.entries = kept;
            }
        }
        // a kept deque with room already takes them without asking the allocator
        self.entries.reserve(room);
    }
}

impl Default for HeldAnswers {
    /// An empty deque that holds nothing until it is given room
    fn default() -> Self {
        HeldAnswers::new()
    }
}

impl std::ops::Deref for HeldAnswers {
    type Target = VecDeque<(u64, Option<Captured>)>;

    /// The answers
    fn deref(&self) -> &Self::Target {
        &self.entries
    }
}

impl std::ops::DerefMut for HeldAnswers {
    /// The answers, to take from
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.entries
    }
}

impl std::fmt::Debug for HeldAnswers {
    /// How many answers it holds
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("HeldAnswers").field("len", &self.entries.len()).finish()
    }
}

impl Drop for HeldAnswers {
    /// Empty the deque and keep it for the thread's next page, unless the thread keeps enough or it grew
    /// past what a kept deque holds
    fn drop(&mut self) {
        // what its page never took goes first
        self.entries.clear();
        let room = self.entries.capacity();
        if room == 0 || room > ENCODED_POOL_ENTRIES {
            return;
        }
        let entries = std::mem::take(&mut self.entries);
        // a thread being torn down keeps nothing
        let _ = ENCODED_POOL.try_with(|pool| {
            let mut pool = pool.borrow_mut();
            if pool.len() < ENCODED_POOL_BUFFERS {
                pool.push(entries);
            }
        });
    }
}

/// One page of a walk, captured on the loop and read off it
#[derive(Debug)]
pub struct PendingWalk {
    /// What the page was asked for
    bounds: WalkBounds,
    /// The last key the page reads, which is the range's end unless the resident capture filled it
    end: u64,
    /// The resident partitions of `[start, end]`, in key order, in a deque its thread keeps (O154)
    resident: Resident,
    /// What an encode step took of planned partitions after the one it was asked for, and what its capture
    /// step encoded of a small tablet's, by key in key order, waiting for the merge to reach them, in a deque
    /// its thread keeps ([F137](../../../../docs/src/features/encode-steps-together.md),
    /// [O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    encoded: HeldAnswers,
    /// The archived half of `[start, end]`
    archived: ArchivedWalk,
    /// The archived partitions looked ahead to, and a scan page's reads of them (M23)
    reads: PageReads,
    /// How the table makes a partition from what was captured and read
    fold: WalkFold,
    /// How the table makes a partition from the pieces its encode steps took (M23)
    pieces: WalkPieces,
    /// A planned page's way to its shard's loop, which encodes its planned partitions (M23)
    encoder: Option<Encoder>,
    /// A scan page's device, whose scan reads in flight each read the page makes alone holds a
    /// place among ([F128](../../../../docs/src/features/device-time-pace.md))
    device: Option<Arc<TablePace>>,
    /// A scan page's level and the shard it is read on, which each of its reads is counted by: only a
    /// Bulk page's take places among its device's scan reads
    /// ([F175](../../../../docs/src/features/latency-levels-at-a-device.md))
    read_at: ReadAt,
    /// Whether anything still waits for a scan's page, which its reads alone look at while they wait
    /// for a place among its device's reads, none for a page nothing waits on (item 355)
    watch: Option<Arc<PageWatch>>,
    /// A scan page's pace for its reads of its archive map where the map lies on another device than its
    /// archives, none where both are on one device and the page's own pace stands for both
    /// ([item 445](../../../../docs/src/appendix/resolved/scan-map-reads-paced-by-their-device.md))
    map_pace: Option<PagePace>,
    /// The resident keys of its tablet its capture looked at, which a node's figures count the
    /// capture's step by ([F130](../../../../docs/src/features/loop-steps-by-kind.md))
    looked_up: u64,
    /// Its capture taken apart, each part by the wall, its rest its step's to say
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    parts: CaptureParts,
    /// How the table reads a sorted partition's sort keys: where a record ends, how two keys order and
    /// a record's first and last; none for a table whose partitions are never handed out part way
    /// ([F142](../../../../docs/src/features/split-partitions.md),
    /// [O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
    sort_keys: Option<SortKeys>,
    /// How the table counts an archived partition's live rows from its entry, for a page that counts
    /// its rows alone; none to read every archived partition
    /// ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
    entry_rows: Option<EntryRows>,
}

/// Planned partitions a page asks its shard's loop to encode, in one step: the partition the merge
/// has reached and the small ones the page plans after it
/// ([W5](../../../../docs/src/future-work/scans/tablet-reader.md#4-encode-resident-partitions-in-steps-on-the-loop),
/// [F137](../../../../docs/src/features/encode-steps-together.md))
#[derive(Debug)]
pub struct EncodeAsk {
    /// Their table
    pub table: crate::shared::identity::TableId,
    /// Their tablet
    pub tablet: u16,
    /// Their keys, in key order: the first is the partition the merge reached
    pub keys: Vec<u64>,
    /// The archived sort key of the first partition's last piece's last row, none for its first
    /// step; a step that continues a partition asks for it alone
    pub after: Option<AlignedVec>,
    /// Where the step's answers go, with room for one a key, made by the page so the step
    /// allocates none on its loop
    pub answers: Vec<Option<Captured>>,
    /// Where the step's captures go: each key's partition as a fresh lookup found it, or none if
    /// it is resident no longer, in the keys' order and for the first of them at least; a key past
    /// the answers was left for a step of its own
    pub reply: futures::channel::oneshot::Sender<Vec<Option<Captured>>>,
    /// Its page's class, which the encoder names: a scan's step waits for its loop's second
    /// inbox, and a driver's is taken in order with the messages beside it (M23)
    pub class: crate::shared::protocol::admin::WalkClass,
    /// Whether its page reads fields alone, so a resident row that keeps bytes apart is captured as
    /// its fields, never with them ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
    pub fields: bool,
    /// Its page's spec, if its rows are held to its filter and built as its projection on the loop
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    pub spec: Option<spec::ReadSpec>,
}

/// What an encode step asks its table for: the first of some planned partitions as today's step
/// asks for it, and each after it whole or not at all (F137)
#[derive(Debug)]
pub struct EncodeBatch<'a> {
    /// Their tablet
    pub tablet: u16,
    /// Their keys, in key order
    pub keys: &'a [u64],
    /// Whether their page reads fields alone, so a resident row that keeps bytes apart is captured as
    /// its fields (F158)
    pub fields: bool,
    /// Their page's spec, if each loaded row of an unsorted table is held to its filter and built as its
    /// projection on the loop ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    pub spec: Option<&'a spec::ReadSpec>,
    /// What the step asks of the first: its rows past the last piece's, a step's bytes and the rows
    /// its table's steps have shown the step's time holds, and the copy's deadline; what is left of
    /// the bytes, of the rows a step takes whole and of the time bounds every key after it
    pub piece: PieceAsk,
    /// Whether every key, its first among them, is taken whole into the room `piece` names or left, never
    /// cut into a piece: a capture step's encodes of its small tablets' planned partitions, whose room is
    /// what the step has left of an encode step's
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    pub whole: bool,
}

/// The room a step has left for a partition after its first, which it takes whole or not at all
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncodeRoom {
    /// The bytes it may still hold, copied or shared
    pub bytes: u64,
    /// The rows it may still take whole, which no deadline can cut
    pub rows: usize,
}

/// What a table made of a partition after a step's first
#[derive(Debug)]
pub enum EncodeFit {
    /// Taken whole: its capture, and the rows it counts against the step's
    Taken(Captured, usize),
    /// Not taken, its page to ask for it in a step of its own: whether its rows were why, which
    /// says its table's cost a row held the step to the rows it took
    Untaken {
        /// Whether the rows left were too few for it
        by_rows: bool,
    },
}

/// What an encode step took, which its shard learns a row's cost from
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct EncodeTook {
    /// The rows it encoded, as each capture counts them for a row's cost
    pub encoded_rows: u32,
    /// Whether the rows its table's cost allowed are what ended it, so few rows still teach
    /// ([item 372](../../../../docs/src/appendix/resolved/encode-cost-relearned.md))
    pub held_by_rows: bool,
    /// The bytes its answers hold, copied or shared, which a capture step's room for its next tablet is
    /// less by ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    pub held: u64,
    /// The rows it counted against the rows a step takes whole, which a capture step's room for its next
    /// tablet is less by (O205)
    pub rows: usize,
}

/// Take an encode step of some planned partitions, the table's way of capturing each handed in
///
/// The first key is today's step of one partition: whole if it fits an uncut step, held as its
/// archive's bytes, or its rows past the last piece's. A step that continues a partition, or whose
/// first answer is a piece with rows still to come, takes nothing more. Every key after the first
/// is looked up fresh and taken whole, never cut: only while what the step holds is under its
/// bytes, the rows it took whole are under the most an uncut step may take, and its copy's deadline
/// has not passed, and only if the partition fits what is left. The first that does not fit ends
/// the step, left for one of its own
/// ([F137](../../../../docs/src/features/encode-steps-together.md),
/// [item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md)). Since
/// [O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
/// the deadline's clock is read before a later key only once four rows were taken since it was last
/// read, as a piece's copy reads it, so no partition starts more than three rows past it; and every
/// partition the step copies is written through one [`StepSerializer`] for the whole step, which the
/// table's takes are handed.
///
/// Returns what the step encoded. Every key it took is answered in `out`, in order, the first
/// always.
///
/// # Arguments
///
/// * `batch` - What the step asks for
/// * `out` - Where each key's answer goes
/// * `lookup` - The table's partition of a key, if resident
/// * `first` - How the table takes the first partition's step, through the step's serializer
/// * `whole` - How the table takes a later partition whole into the room left, or leaves it, through
///   the step's serializer
///
/// # Errors
///
/// Fails if a capture cannot be made.
pub fn encode_batch<'m, E: 'm>(
    batch: &EncodeBatch,
    out: &mut Vec<Option<Captured>>,
    lookup: impl Fn(u64) -> Option<&'m E>,
    first: impl FnOnce(&E, &PieceAsk, &mut StepSerializer<'_>) -> Result<Captured, ServerError>,
    whole: impl FnMut(&E, EncodeRoom, &mut StepSerializer<'_>) -> Result<EncodeFit, ServerError>,
) -> Result<EncodeTook, ServerError> {
    // one serializer for every partition the step copies, its thread's arena held until it ends (O188)
    StepSerializer::with(|serializer| encode_batch_with(batch, out, lookup, first, whole, serializer))
}

/// Take an encode step of some planned partitions through a serializer of the step's, as
/// [`encode_batch`] says
///
/// # Arguments
///
/// * `batch` - What the step asks for
/// * `out` - Where each key's answer goes
/// * `lookup` - The table's partition of a key, if resident
/// * `first` - How the table takes the first partition's step
/// * `whole` - How the table takes a later partition whole into the room left, or leaves it
/// * `serializer` - The step's serializer, which every take is handed (O188)
///
/// # Errors
///
/// Fails if a capture cannot be made.
fn encode_batch_with<'m, E: 'm>(
    batch: &EncodeBatch,
    out: &mut Vec<Option<Captured>>,
    lookup: impl Fn(u64) -> Option<&'m E>,
    first: impl FnOnce(&E, &PieceAsk, &mut StepSerializer<'_>) -> Result<Captured, ServerError>,
    mut whole: impl FnMut(&E, EncodeRoom, &mut StepSerializer<'_>) -> Result<EncodeFit, ServerError>,
    serializer: &mut StepSerializer<'_>,
) -> Result<EncodeTook, ServerError> {
    let mut took = EncodeTook::default();
    // what the step holds and the rows it took whole, which bound every key after the first
    let mut held = 0u64;
    let mut rows = 0usize;
    let count = |captured: &Captured, counted: usize, held: &mut u64, rows: &mut usize, took: &mut EncodeTook| {
        *held = held.saturating_add(captured_held(captured));
        *rows = rows.saturating_add(counted);
        took.encoded_rows = took.encoded_rows.saturating_add(captured.encoded_rows().unwrap_or(0));
    };
    // the keys taken whole into what is left, and the rows taken since the deadline's clock was last read:
    // a capture step's encodes take every key so, the clock read before the first (O205); a step of its
    // page takes its first as today's step does, and every key after it so
    let (rest, mut since) = if batch.whole {
        (batch.keys, PIECE_CLOCK_ROWS)
    } else {
        let Some((&key, rest)) = batch.keys.split_first() else {
            return Ok(took);
        };
        // the first as today's step takes it
        let answer = match lookup(key) {
            Some(entry) => Some(first(entry, &batch.piece, serializer)?),
            None => None,
        };
        let more = match &answer {
            Some(captured) => {
                let counted = usize::try_from(captured.copied_rows()).unwrap_or(usize::MAX);
                count(captured, counted, &mut held, &mut rows, &mut took);
                // a piece that took every row its table's cost allowed was held by them
                if let Captured::Piece { rows: taken, last, .. } = captured {
                    took.held_by_rows = last.is_some() && *taken as usize >= batch.piece.rows;
                }
                matches!(captured, Captured::Piece { last: Some(_), .. })
            }
            None => false,
        };
        out.push(answer);
        // a step that continues a partition, or leaves rows of it to come, takes nothing more
        if batch.piece.after.is_some() || more {
            took.held = held;
            took.rows = rows;
            return Ok(took);
        }
        // the first key's rows, each key at least one so a run of shared or shadowed keys reads it too (O188)
        let since = usize::try_from(out.iter().flatten().map(Captured::copied_rows).sum::<u64>()).unwrap_or(usize::MAX).max(1);
        (rest, since)
    };
    let whole_rows = batch
        .piece
        .rows
        .min(crate::server::shard::walk::ENCODE_ROWS_WHOLE);
    for &key in rest {
        // no key starts once the step's copy has held its loop its share of the step, the clock read
        // once four rows were taken since its last read, as a piece's copy reads it (O188)
        if since >= PIECE_CLOCK_ROWS {
            since = 0;
            if batch.piece.until.is_some_and(|until| std::time::Instant::now() >= until) {
                break;
            }
        }
        // nor once the step holds its bytes or the rows an uncut step may take
        if held >= batch.piece.bytes || rows >= whole_rows {
            took.held_by_rows |= rows >= whole_rows;
            break;
        }
        let room = EncodeRoom {
            bytes: batch.piece.bytes - held,
            rows: whole_rows - rows,
        };
        match lookup(key) {
            // resident no longer: its archive is read when the merge reaches it, costing nothing now
            None => {
                since += 1;
                out.push(None);
            }
            Some(entry) => match whole(entry, room, serializer)? {
                EncodeFit::Taken(captured, counted) => {
                    count(&captured, counted, &mut held, &mut rows, &mut took);
                    since = since.saturating_add(counted.max(1));
                    out.push(Some(captured));
                }
                EncodeFit::Untaken { by_rows } => {
                    took.held_by_rows |= by_rows;
                    break;
                }
            },
        }
    }
    // what the step's answers hold and the rows they counted, which a capture step's next tablet has less
    // room by (O205)
    took.held = held;
    took.rows = rows;
    Ok(took)
}

/// The bytes a capture holds for its page: what it copied, or a shared partition's records
///
/// # Arguments
///
/// * `captured` - The capture
#[must_use]
pub fn captured_held(captured: &Captured) -> u64 {
    // a shared partition copies nothing on the loop and is drawn for its records all the same
    match captured {
        Captured::Shared { pieces } => pieces.iter().map(|piece| piece.len() as u64).sum(),
        other => other.bytes(),
    }
}

/// How many times a page follows a partition it hands out part way to where a pass moved it
const SPLIT_MOVES: usize = 4;

/// What a page that cuts a partition asks its encode steps for: its rows past where the page
/// before left it, and no more than the page has left
/// ([F142](../../../../docs/src/features/split-partitions.md))
#[derive(Debug)]
struct SplitAsk {
    /// The archived sort key the page goes on after, none from the partition's first row
    from: Option<AlignedVec>,
    /// The bytes the page has left
    bytes: u64,
}

/// What a page that may cut a partition made of one [`page_fit`] cut, before it read it (F142); one that
/// does not fit what the page has left ends the page at [`page_fit`], never here (O189)
enum Split {
    /// The scan budget had no room for any of it
    Shed(Shed),
    /// It is handed out whole, read and folded as every partition is
    Whole(Option<Captured>, Option<ChainEntry>, ReadState),
    /// Handed out part way: what the page hands out of it, where it was cut if rows of it are
    /// left, and the bytes of the archived records read for it
    Cut(Option<Walked>, Option<Position>, u64),
}

/// A window of a sorted partition's archived records that a page cut inside it read, from where the
/// page before left it ([F142](../../../../docs/src/features/split-partitions.md),
/// [O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
struct Window {
    /// The chain its records were read from, none for a partition with no archive
    chain: Option<ChainEntry>,
    /// That chain's stamp, zero for none
    stamp: u64,
    /// Its records, in sort order, each where its read put it
    records: Vec<RecordBytes>,
    /// Where each lies
    entries: Vec<ArchiveEntry>,
    /// What each read holds of its page, which a fold gives back as it passes each (O168)
    needs: Vec<u64>,
    /// Their bytes
    bytes: u64,
    /// What its page drew for them
    drew: u64,
    /// The place among the chain's records of its first
    first: usize,
    /// The place of the record after its last
    at: usize,
    /// Whether its first record holds rows at or before the position too
    straddles: bool,
    /// Its last record's last sort key, where its page may be cut; none once it reaches the
    /// partition's last record
    last: Option<AlignedVec>,
    /// Whether it reaches the partition's last record
    ends: bool,
}

impl Window {
    /// The window of a partition with no archive: no record, and the partition's end
    fn empty() -> Self {
        // nothing read, nothing drawn, and nothing past it
        Window {
            chain: None,
            stamp: 0,
            records: Vec::new(),
            entries: Vec::new(),
            needs: Vec::new(),
            bytes: 0,
            drew: 0,
            first: 0,
            at: 0,
            straddles: false,
            last: None,
            ends: true,
        }
    }
}

/// What reading a window of a partition's archived records came to (F142, O172)
enum WindowRead {
    /// The window
    Window(Window),
    /// The partition's archive moved under the read, to here
    Moved(ChainEntry),
    /// What the page comes to with no window: where its search for the position got to, or what
    /// the budget shed
    Done(Split),
}

/// The fragments over a partition that meet a page's window, read for its fold (O172)
#[derive(Default)]
struct KeptFragments {
    /// Each one's bytes, oldest first
    reads: Vec<RecordBytes>,
    /// Where each lies
    entries: Vec<ArchiveEntry>,
    /// What their reads hold of the page
    drew: u64,
    /// The bytes of every fragment read, those that met nothing of the window among them
    bytes: u64,
}

/// What reading a window's fragments came to (O172)
enum Fragments {
    /// The fragments that meet it
    Kept(KeptFragments),
    /// A fragment's archive moved under the read, to where the map says the partition is now, or
    /// to nowhere once it has no archive
    Moved(Option<ChainEntry>),
    /// The budget had no room for one
    Shed(Shed),
}

/// Give back bytes a scan page drew and holds no longer, for a page that draws
///
/// # Arguments
///
/// * `draws` - A scan page's draws on its node's scan budget, none for a page that draws nothing
/// * `bytes` - The bytes let go
fn release(draws: Option<&mut PageDraws>, bytes: u64) {
    // only a page that draws counts what it holds
    if let Some(draws) = draws {
        draws.release(bytes);
    }
}

/// Take one encode step's answer for a planned partition handed out part way into its parts, as
/// [`PendingWalk::encode_in_steps`] takes each: a piece, its rows past `after` and up to its last,
/// or the rest of the partition, whole, shared, overlaid, or in its archive once it is resident no
/// longer (M23, [O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
///
/// Returns where the partition's next step starts, none once the answer took the rest of it.
///
/// # Arguments
///
/// * `parts` - The parts taken so far, in their order
/// * `answer` - The step's answer, none for a partition resident no longer
/// * `after` - The archived sort key the step started after, none for the partition's first row
/// * `taken` - The bytes the parts hold, which this adds the answer's to
///
/// # Errors
///
/// A step that planned the partition again, which a step never does.
fn take_answer(
    parts: &mut Vec<WalkPart>,
    answer: Option<Captured>,
    after: Option<AlignedVec>,
    taken: &mut u64,
) -> Result<Option<AlignedVec>, ServerError> {
    match answer {
        // a piece, and the next step from its last row; what its step drew is its bytes
        Some(Captured::Piece { bytes, overlay, last, .. }) => {
            *taken = taken.saturating_add(bytes.len() as u64);
            let next = last.clone();
            let drawn = bytes.len() as u64;
            parts.push(WalkPart {
                rows: Some(bytes),
                overlay,
                after,
                last,
                drawn,
            });
            Ok(next)
        }
        // whole or overlaid: its rows past the last piece are the rest
        Some(Captured::Whole { bytes, .. }) => {
            *taken = taken.saturating_add(bytes.len() as u64);
            let drawn = bytes.len() as u64;
            parts.push(WalkPart {
                rows: Some(bytes),
                overlay: false,
                after,
                last: None,
                drawn,
            });
            Ok(None)
        }
        Some(Captured::Overlay { bytes, .. }) => {
            *taken = taken.saturating_add(bytes.len() as u64);
            let drawn = bytes.len() as u64;
            parts.push(WalkPart {
                rows: Some(bytes),
                overlay: true,
                after,
                last: None,
                drawn,
            });
            Ok(None)
        }
        // held as its archive's records now: each copied off the loop and bounded by the same cursor,
        // since a record after the first may hold rows the steps before took too (F133); each drawn
        // as its record's bytes by the step that shared it
        Some(Captured::Shared { pieces }) => {
            for piece in &pieces {
                *taken = taken.saturating_add(piece.len() as u64);
                parts.push(WalkPart {
                    rows: Some(StepCopy::from(aligned(piece))),
                    overlay: false,
                    after: after.clone(),
                    last: None,
                        drawn: piece.len() as u64,
                });
            }
            Ok(None)
        }
        // no live row now, so nothing past the last piece
        Some(Captured::Shadow) => Ok(None),
        // resident no longer: the rest is in its archive as the map holds it now
        None => {
            parts.push(WalkPart {
                rows: None,
                overlay: true,
                after,
                last: None,
                drawn: 0,
            });
            Ok(None)
        }
        Some(Captured::Planned { .. }) => {
            Err(ServerError::GlommioGeneric("a planned partition's step planned it again".into()))
        }
        // a step copies, and counts nothing: only a count's capture counts (O184)
        Some(Captured::Counted { .. }) => Err(ServerError::GlommioGeneric("a planned partition's step counted it".into())),
        // a row is held to its filter only by a step that takes it whole, an unsorted row's, never in pieces (O188)
        Some(Captured::Dropped { .. } | Captured::Projected { .. }) => Err(ServerError::GlommioGeneric(
            "a partition in pieces was held to its page's filter on the loop".into(),
        )),
    }
}

/// What a planned partition's encode steps came to (M23)
#[derive(Debug)]
enum Encoded {
    /// The partition as one capture took it, needing no fold, and the chain its archive is read
    /// from where the merge reads it
    Captured(Option<Captured>, Option<ChainEntry>),
    /// The partition folded a step at a time: its live rows, its pieces and each piece's live
    /// rows, or none if no row lived
    Made(Option<Walked>),
}

/// A planned page's way to its shard's loop: a send of one ask, false once the loop is gone
pub struct Encoder(pub Box<dyn Fn(EncodeAsk) -> futures::future::LocalBoxFuture<'static, bool>>);

impl std::fmt::Debug for Encoder {
    /// An encoder is a closure, said by name alone
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Encoder")
    }
}

impl PendingWalk {
    /// Give a planned page its way to its shard's loop, which encodes its planned partitions in
    /// steps of its second inbox
    ///
    /// # Arguments
    ///
    /// * `encoder` - How it asks the loop
    pub fn set_encoder(&mut self, encoder: Encoder) {
        self.encoder = Some(encoder);
    }

    /// How many resident partitions the page's capture holds, planned, shadowed, counted or copied
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    #[must_use]
    pub fn resident_len(&self) -> usize {
        self.resident.len()
    }

    /// How many resident partitions the page's capture planned, each to be encoded in a step of its loop
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    #[must_use]
    pub fn planned_count(&self) -> usize {
        self.resident
            .iter()
            .filter(|(_, captured)| matches!(captured, Captured::Planned { .. }))
            .count()
    }

    /// The keys of the resident partitions the page's capture planned, in walk order, for its capture step
    /// to encode: shadows and partitions a count's capture counted are none of them
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    ///
    /// # Arguments
    ///
    /// * `into` - Where the keys go, emptied first, so the step's scratch takes them with no allocation
    /// * `most` - The most keys to give
    pub fn planned_keys(&self, into: &mut Vec<u64>, most: usize) {
        into.clear();
        // the planned partitions in the order the merge reaches them, up to the most asked
        let planned = self
            .resident
            .iter()
            .filter(|(_, captured)| matches!(captured, Captured::Planned { .. }))
            .map(|(key, _)| *key)
            .take(most);
        into.extend(planned);
    }

    /// Hold what the page's capture step encoded of its planned partitions for the merge to reach, as an
    /// encode step's answers past its first are held: each key's answer, in the keys' order, a key past the
    /// answers left for a step of its own
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    ///
    /// The keys are the first of its planned keys in walk order and the step ended at the first it did not
    /// take, so every key it answered lies before every planned key it left, and no step the merge asks
    /// for a later key asks again for one held here.
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys the step was asked for, in walk order
    /// * `answers` - The step's answers, emptied into the page so the step's own vector is kept
    pub fn hold_encoded(&mut self, keys: &[u64], answers: &mut Vec<Option<Captured>>) {
        // room for every answer, in a deque the thread kept
        self.encoded.reserve(answers.len());
        for (key, answer) in keys.iter().copied().zip(answers.drain(..)) {
            self.encoded.push_back((key, answer));
        }
        // a step never answers more keys than it was asked, but one that did keeps none past them
        answers.clear();
    }

    /// The bytes the answers held for the merge hold, copied or shared, which the page's draw covers
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    #[must_use]
    pub fn encoded_held(&self) -> u64 {
        self.encoded.iter().filter_map(|(_, answer)| answer.as_ref()).map(captured_held).sum()
    }

    /// How many answers the page holds for the merge to reach (O205)
    #[must_use]
    pub fn encoded_len(&self) -> usize {
        self.encoded.len()
    }

    /// A step of some planned partitions' encoding by their shard's loop, each as a fresh lookup
    /// finds it, or none if it is resident no longer
    ///
    /// Returns the answers in the keys' order, the first at least.
    ///
    /// # Arguments
    ///
    /// * `keys` - The planned partitions' keys, the one the merge reached first
    /// * `after` - The archived sort key the first's last piece ended at, none for its first step
    ///
    /// # Errors
    ///
    /// Fails if the page has no way to its loop, or the loop is gone before it answers.
    async fn encode_planned(&self, keys: Vec<u64>, after: Option<AlignedVec>) -> Result<Vec<Option<Captured>>, ServerError> {
        // asked of the loop, which takes it as a step of its second inbox; the encoder names the
        // table, which the page does not know
        let encoder = self
            .encoder
            .as_ref()
            .ok_or_else(|| ServerError::GlommioGeneric("a planned page has no way to its loop".into()))?;
        let (reply, answered) = futures::channel::oneshot::channel();
        // room for every answer, made here so the step makes none on its loop (F137)
        let answers = Vec::with_capacity(keys.len());
        let ask = EncodeAsk {
            table: crate::shared::identity::TableId(0),
            tablet: self.bounds.tablet,
            keys,
            after,
            answers,
            reply,
            class: crate::shared::protocol::admin::WalkClass::Scan,
            // a page of fields alone has its resident rows captured as their fields (F158)
            fields: self.bounds.fields,
            // and a page that filters or projects has its rows held to its spec on the loop (O188)
            spec: self.bounds.spec.clone(),
        };
        if !(encoder.0)(ask).await {
            return Err(ServerError::GlommioGeneric("the loop is gone before a planned partition's step".into()));
        }
        let answers = answered
            .await
            .map_err(|_| ServerError::GlommioGeneric("a planned partition's step was dropped".into()))?;
        // the first key is always answered, or a page would ask it again for ever
        if answers.is_empty() {
            return Err(ServerError::GlommioGeneric("a planned partition's step answered nothing".into()));
        }
        Ok(answers)
    }

    /// The keys a planned partition's first step asks for: it, and the planned partitions after it
    /// in the page's capture while they are small, a step's bytes of them together by the table's
    /// estimates, at most [`ENCODE_KEYS`](crate::server::shard::walk::ENCODE_KEYS) and no more than
    /// the page may still hand out ([F137](../../../../docs/src/features/encode-steps-together.md))
    ///
    /// # Arguments
    ///
    /// * `key` - The planned partition the merge reached
    /// * `estimate` - Its size as its table counts it
    /// * `handed` - The partitions the page has handed out
    fn batch_keys(&self, key: u64, estimate: u64, handed: usize) -> Vec<u64> {
        let step = STEP as u64;
        let most = crate::server::shard::walk::ENCODE_KEYS
            .min(self.bounds.limit.max(1).saturating_sub(handed))
            .max(1);
        let mut keys = Vec::with_capacity(most);
        keys.push(key);
        // a partition a step's bytes cannot hold is asked alone, in pieces
        if estimate > step {
            return keys;
        }
        let mut planned = estimate;
        for (next, captured) in self.resident.iter() {
            if keys.len() >= most {
                break;
            }
            match captured {
                // a small planned partition after it, while the step's bytes hold them, and new rows a
                // count's capture counted, which its merge plans where their archive holds a record of
                // them, as a written partition's most often does: taken as a planned overlay is, so a
                // count's overlays take the steps a page of rows's did and no more, and one with no
                // archived record has its answer let go (F137,
                // [O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
                Captured::Planned { estimate, .. } | Captured::Counted { overlay: true, estimate, .. } => {
                    let total = planned.saturating_add(*estimate);
                    if *estimate > step || total > step {
                        break;
                    }
                    planned = total;
                    keys.push(*next);
                }
                // a shadow needs no step, nor a whole partition a count's capture counted (O184)
                Captured::Shadow | Captured::Counted { overlay: false, .. } => continue,
                // a planned page captures nothing else
                _ => break,
            }
        }
        keys
    }

    /// An earlier step's answer for a planned partition the merge has reached, if a step took it
    /// beside the one it was asked for
    ///
    /// # Arguments
    ///
    /// * `key` - The planned partition's key
    fn take_encoded(&mut self, key: u64) -> Option<Option<Captured>> {
        // answers are kept in the walk's order, ascending or its named keys' (O197), and one the merge
        // passed is dropped; the named keys are borrowed apart from the answers, never cloned (O189)
        let named = self.bounds.keys.as_deref();
        let encoded = &mut self.encoded;
        while let Some((front, _)) = encoded.front() {
            if walk_before(named, key, *front) {
                return None;
            }
            let (front, answer) = encoded.pop_front()?;
            if front == key {
                return Some(answer);
            }
        }
        None
    }

    /// A partition's chain as the archive map holds it now, for a planned partition whose archive
    /// is read after its step
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    ///
    /// # Errors
    ///
    /// Fails if the map's pages cannot be read.
    async fn chain_now(&self, key: u64) -> Result<Option<ChainEntry>, ServerError> {
        // nothing is archived without a map
        match &self.archived.inner {
            Some((map, _)) => map.chain_of(key).await,
            None => Ok(None),
        }
    }

    /// Ask one encode step of its shard's loop for some planned partitions, the first of them from
    /// `after`, its bytes drawn before the loop copies them and the draw set to what its answers hold
    /// (M23, [F137](../../../../docs/src/features/encode-steps-together.md))
    ///
    /// Returns the first key's answer, the rest kept for the merge to reach in key order, or what the
    /// budget shed.
    ///
    /// # Arguments
    ///
    /// * `keys` - The planned partitions' keys, the one the merge reached first
    /// * `after` - The archived sort key the first's last piece ended at, none for its first step
    /// * `page` - The page, whose counts this keeps
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device, which a step taken moves
    /// * `splitting` - Whether the page hands the first out part way, which draws for a partition shared
    ///   as its archive's records by the records it takes of it, never for all of it
    ///   ([F142](../../../../docs/src/features/split-partitions.md))
    ///
    /// # Errors
    ///
    /// Fails if the page has no way to its loop, or the loop is gone before it answers.
    async fn ask_step(
        &mut self,
        keys: Vec<u64>,
        after: Option<AlignedVec>,
        page: &mut WalkRows,
        mut draws: Option<&mut PageDraws>,
        pace: Option<&PagePace>,
        splitting: bool,
    ) -> Result<Result<Option<Captured>, Shed>, ServerError> {
        let step = STEP as u64;
        // a step's bytes drawn before the loop copies them (F118)
        if let Some(draws) = draws.as_deref_mut() {
            if let Err(shed) = draws.cover(step).await {
                return Ok(Err(shed));
            }
        }
        page.encode_steps += 1;
        let asked = keys.clone();
        let answers = self.encode_planned(keys, after).await?;
        // a step taken is the page moving, however long its partition takes (F128)
        if let Some(pace) = pace {
            pace.progressed();
        }
        // what the answers hold, a shared partition's copy off the loop included, drawn past the
        // step's bytes or given back short of them
        let copied: u64 = answers.iter().flatten().map(Captured::bytes).sum();
        // a partition shared as its archive's records and handed out part way is drawn for by the
        // records its page takes of it, never for all of it (F142)
        let holds: u64 = answers
            .iter()
            .flatten()
            .map(|answer| match answer {
                Captured::Shared { .. } if splitting => 0,
                answer => captured_held(answer),
            })
            .sum();
        page.largest_step = page.largest_step.max(copied);
        if let Some(draws) = draws.as_deref_mut() {
            if holds > step {
                if let Err(shed) = draws.cover(holds - step).await {
                    return Ok(Err(shed));
                }
            } else {
                draws.release(step - holds);
            }
        }
        // the answers past the first wait for the merge, in key order, in room made for them at once (O189)
        self.encoded.reserve(answers.len().saturating_sub(1));
        let mut answers = answers.into_iter();
        let answer = answers.next().flatten();
        for (next, later) in asked.into_iter().skip(1).zip(answers) {
            self.encoded.push_back((next, later));
        }
        Ok(Ok(answer))
    }

    /// Encode a planned partition in steps of its shard's loop, and fold what they took in steps
    /// of its scan queue
    ///
    /// The first step's answer is the partition as a capture would have taken it, unless it is too
    /// large for one step: then each step takes its rows past the last piece's, at most a step's
    /// bytes of them, over a fresh lookup of its key, until a step reaches its last row or finds it
    /// whole, shared, shadowed or resident no longer. An overlay, a partition in pieces and a whole
    /// copy holding tombstones are folded a step at a time over its archive as the map holds it
    /// after the last step, at least as new as every piece's step (W5's first and third facts), and
    /// handed out as pieces of at most a step's bytes. Every step's bytes are drawn from the page's
    /// budget before the step is asked, and what the parts and the archive held is let go once the
    /// fold is done
    /// ([W5](../../../../docs/src/future-work/scans/tablet-reader.md#4-encode-resident-partitions-in-steps-on-the-loop), M23).
    ///
    /// A partition's first step asks for the small planned partitions after it too, each taken
    /// whole or left for a step of its own, and their answers wait for the merge to reach them; a
    /// partition an earlier step took that way starts from that answer, drawn and counted with the
    /// step that took it ([F137](../../../../docs/src/features/encode-steps-together.md)).
    ///
    /// Returns what the steps came to, or what the budget shed.
    ///
    /// # Arguments
    ///
    /// * `key` - The planned partition's key
    /// * `estimate` - Its size as its table counts it
    /// * `held` - An earlier step's answer for it, if one took it
    /// * `page` - The page, whose counts this keeps
    /// * `steps` - The page's steps, which the fold yields at
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    ///
    /// # Errors
    ///
    /// Fails if a step or the archive's read fails, or the parts do not fold.
    #[allow(clippy::too_many_arguments)]
    async fn encode_in_steps(
        &mut self,
        key: u64,
        estimate: u64,
        mut held: Option<Option<Captured>>,
        page: &mut WalkRows,
        steps: &mut Steps,
        mut draws: Option<&mut PageDraws>,
        pace: Option<&mut PagePace>,
        split: Option<SplitAsk>,
    ) -> Result<Result<(Encoded, Option<AlignedVec>), Shed>, ServerError> {
        let mut parts: Vec<WalkPart> = Vec::new();
        // a partition handed out part way is encoded from where the page before left it, and only
        // until its pieces hold what this page has left (F142)
        let splitting = split.is_some();
        let (mut after, budget) = match split {
            Some(split) => (split.from, Some(split.bytes)),
            None => (None, None),
        };
        let (mut taken, mut cut) = (0u64, None);
        loop {
            let first = after.is_none();
            let encoded = match held.take() {
                // an earlier step took it beside the partition it was asked for, and drew for it
                Some(answer) => {
                    // a partition reached is the page moving, as a step taken is (F128)
                    if let Some(pace) = pace.as_deref() {
                        pace.progressed();
                    }
                    answer
                }
                None => {
                    // a partition's first step asks for the small planned ones after it too (F137)
                    let keys = if first {
                        self.batch_keys(key, estimate, page.handed())
                    } else {
                        vec![key]
                    };
                    match self
                        .ask_step(keys, after.clone(), page, draws.as_deref_mut(), pace.as_deref(), splitting)
                        .await?
                    {
                        Ok(answer) => answer,
                        Err(shed) => return Ok(Err(shed)),
                    }
                }
            };
            // a partition handed out part way that is held as its archive's records, or resident
            // no longer, is its page's to take a window of, before any step of it was folded (F142)
            if splitting && parts.is_empty() {
                match &encoded {
                    Some(Captured::Shared { .. }) => return Ok(Ok((Encoded::Captured(encoded, None), None))),
                    None => return Ok(Ok((Encoded::Captured(None, self.chain_now(key).await?), None))),
                    _ => {}
                }
            }
            // a first step whose answer needs no fold is the partition's capture: whole, shared, a
            // shadow, or resident no longer and read from its archive as the map holds it now
            if first {
                match encoded {
                    // and a row its step held to its page's filter, dropped or projected (O188)
                    Some(Captured::Whole { strip: false, .. })
                    | Some(Captured::Shared { .. })
                    | Some(Captured::Shadow)
                    | Some(Captured::Dropped { .. })
                    | Some(Captured::Projected { .. }) => {
                        return Ok(Ok((Encoded::Captured(encoded, None), None)));
                    }
                    None => return Ok(Ok((Encoded::Captured(None, self.chain_now(key).await?), None))),
                    _ => {}
                }
            }
            match encoded {
                // a piece, and the next step from its last row; what its step drew is its bytes
                Some(Captured::Piece {
                    bytes,
                    overlay,
                    last,
                    counted,
                    of,
                    ..
                }) => {
                    let next = last.clone();
                    let piece_bytes = bytes.len() as u64;
                    taken = taken.saturating_add(piece_bytes);
                    parts.push(WalkPart {
                        rows: Some(bytes),
                        overlay,
                        after: after.take(),
                        last,
                        drawn: piece_bytes,
                    });
                    // a partition with rows still to come is judged before its next step, so one its
                    // page could never hold is refused before it is encoded whole (O163)
                    if next.is_some() {
                        if let Some(draws) = draws.as_deref() {
                            // its page holds every part taken so far once, until its fold passes each,
                            // and beside them the pieces the fold makes of a part, a step's room, so a
                            // page past the budget with them never folds it; ~~a copy of every part~~
                            // the parts are never copied whole since item 377
                            if let Err(shed) = draws.refuse_past(STEP as u64) {
                                return Ok(Err(shed));
                            }
                        }
                        // and a page that takes it whole projects all of it from its first piece
                        if first && !splitting {
                            let judged = self
                                .judge_projected(key, piece_bytes, counted, of, overlay, draws.as_deref())
                                .await?;
                            if let Err(shed) = judged {
                                return Ok(Err(shed));
                            }
                        }
                    }
                    match next {
                        // the page has what it has left of a partition handed out part way: it is
                        // cut after this piece's last row, where a cursor can say so (F142)
                        Some(next) if budget.is_some_and(|budget| taken >= budget) && Position::fits(next.len()) => {
                            cut = Some(next);
                            break;
                        }
                        Some(next) => after = Some(next),
                        None => break,
                    }
                }
                // whole or overlaid: its rows past the last piece are the rest, a whole copy's
                // tombstones folded out with them
                Some(Captured::Whole { bytes, .. }) => {
                    let drawn = bytes.len() as u64;
                    parts.push(WalkPart {
                        rows: Some(bytes),
                        overlay: false,
                        after: after.take(),
                        last: None,
                                drawn,
                    });
                    break;
                }
                Some(Captured::Overlay { bytes, .. }) => {
                    let drawn = bytes.len() as u64;
                    parts.push(WalkPart {
                        rows: Some(bytes),
                        overlay: true,
                        after: after.take(),
                        last: None,
                                drawn,
                    });
                    break;
                }
                // held as its archive's records now: each copied off the loop, its rows past the
                // last piece the rest, every record bounded by the same cursor, since a record
                // after the first may hold rows the steps before took too (F133); each drawn as its
                // record's bytes by its step, unless the page hands the partition out part way,
                // whose step drew nothing for them (F142)
                Some(Captured::Shared { pieces }) => {
                    for piece in &pieces {
                        parts.push(WalkPart {
                            rows: Some(StepCopy::from(aligned(piece))),
                            overlay: false,
                            after: after.clone(),
                            last: None,
                                        drawn: if splitting { 0 } else { piece.len() as u64 },
                        });
                    }
                    break;
                }
                // no live row now, so nothing past the last piece
                Some(Captured::Shadow) => break,
                // resident no longer: the rest is in its archive as the map holds it now
                None => {
                    parts.push(WalkPart {
                        rows: None,
                        overlay: true,
                        after: after.take(),
                        last: None,
                                drawn: 0,
                    });
                    break;
                }
                Some(Captured::Planned { .. }) => {
                    return Err(ServerError::GlommioGeneric("a planned partition's step planned it again".into()));
                }
                // a step copies, and counts nothing: only a count's capture counts (O184)
                Some(Captured::Counted { .. }) => {
                    return Err(ServerError::GlommioGeneric("a planned partition's step counted it".into()));
                }
                // a row held to its filter on the loop is a first step's whole answer, never a later one's (O188)
                Some(Captured::Dropped { .. } | Captured::Projected { .. }) => {
                    return Err(ServerError::GlommioGeneric(
                        "a partition in pieces was held to its page's filter on the loop".into(),
                    ));
                }
            }
        }
        // the archive an overlay's rows lie over, or an evicted partition's rest lies in, read as
        // the map holds it after the last step, drawn and paced as a read alone is
        let mut archived = None;
        let (mut records, mut fragments, mut reads) = (Vec::new(), Vec::new(), 0u64);
        if parts.iter().any(|part| part.overlay) {
            if let Some(chain) = self.chain_now(key).await? {
                // what its reads take of its device, in the whole blocks they read (item 449)
                let bytes = chain_device_bytes(&chain, self.read_alignment());
                // drawn as the heap buffers its reads fill, a record a read (F134), together with the
                // room the fold makes its pieces in beside them, a record of its base and its
                // fragments, since the fold gives each record back as it passes it (O168), never a
                // copy of the parts or the archive, so a fold the budget could never hold is refused
                // before its archive is read (O163, item 377); and where the fragments' room could
                // never fit beside its parts and reads, the room a lone row's fragment needs (item 481)
                if let Some(draws) = draws.as_deref_mut() {
                    reads = self.read_need(&chain);
                    records = self.record_needs(chain.base_records());
                    fragments = self.record_needs(chain.fragments.iter());
                    let own = parts.iter().fold(reads, |own, part| own.saturating_add(part.drawn));
                    let ahead = self.fold_room_under(&chain).beside(own, draws.limit());
                    if let Err(shed) = draws.cover_ahead(reads, ahead).await {
                        return Ok(Err(shed));
                    }
                }
                // a page given up while it waited for its device reads nothing (item 355)
                if let Some(pace) = pace {
                    if !pace.take(bytes).await {
                        return Err(given_up());
                    }
                }
                archived = self.read(key, &chain, page).await?;
            }
        }
        // folded a step of the scan queue at a time: each piece drawn as it is made, each record of
        // the archive given back as the fold passes it, each part let go and what its step drew given
        // back once the fold has passed it, and a lone row past a step handed out where it lies, its
        // draw kept as its piece's, so the page holds the partition about once (O168, item 377)
        let room = FoldRoom::new(draws, records, fragments, reads);
        let made = match (self.pieces)(key, parts, archived, steps, room).await? {
            Ok(made) => made,
            Err(shed) => return Ok(Err(shed)),
        };
        Ok(Ok((Encoded::Made(made), cut)))
    }

    /// Judge a planned partition its page takes whole by what its first piece projects the page
    /// will hold of it, before its next step is asked
    /// ([O163](../../../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused))
    ///
    /// ~~The page holds its steps' parts and the pieces its fold makes beside them, and an overlay its
    /// archive's read and the fold's copy of it too: about twice the partition, at the end of its
    /// steps.~~ Since [Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)
    /// the page holds its steps' parts once, its fold letting each go as it passes it and handing a
    /// lone row past a step out where it lies, beside the room its fold makes pieces in, and an
    /// overlay its archive's read beside them. Judged only at the fold, a partition past the budget
    /// was encoded whole, and an overlay's archive read whole, at every ask before it was refused. Its
    /// first piece's own bytes for what its table counted of it scale the partition's count, so a count
    /// that runs over what its rows encode to refuses nothing its steps would have fitted.
    ///
    /// Returns what the budget would shed, if the page could never hold the projection.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `piece_bytes` - The bytes its first piece encoded to, which the page holds already
    /// * `counted` - The first piece's size as its table counts a partition's
    /// * `of` - The whole partition's size by the same count, as its first step found it
    /// * `overlay` - Whether its rows lie over an archive the fold reads
    /// * `draws` - A scan page's draws on its node's scan budget, none for a page that draws nothing
    ///
    /// # Errors
    ///
    /// Fails if an overlay's archive map cannot be read.
    async fn judge_projected(
        &self,
        key: u64,
        piece_bytes: u64,
        counted: u64,
        of: u64,
        overlay: bool,
        draws: Option<&PageDraws>,
    ) -> Result<Result<(), Shed>, ServerError> {
        // a page that draws nothing has no budget to judge it by
        let Some(draws) = draws else {
            return Ok(Ok(()));
        };
        // an overlay's archive as the map holds it now: its read's buffers and the room its fold makes
        // pieces in beside them; with none, a step's pieces made before the part they come from is let go
        let chain = if overlay { self.chain_now(key).await? } else { None };
        // the least room, so only what the page could never hold whatever its fragments hold is refused
        // here (item 481)
        let (archive_read, room) = match &chain {
            Some(chain) => (self.read_need(chain), self.fold_room_under(chain).least),
            None => (0, STEP as u64),
        };
        // a piece its table counted as nothing projects nothing, and is judged as its steps go
        let Some(hold) = projected_hold(piece_bytes, counted, of, archive_read, room) else {
            return Ok(Ok(()));
        };
        // the first piece is held already, so only the rest is judged beside what the page holds
        Ok(draws.refuse_past(hold.saturating_sub(piece_bytes)))
    }

    /// Capture a page from a tablet's resident partitions and its archive's view
    ///
    /// The resident partitions of the page's range are captured in key order, until the page's
    /// bounds are met by partitions certain to be handed out; the archive is then read only up to
    /// the last of them, since nothing past it could be on the page. The archived half has to be
    /// taken by the caller in the same step, with nothing awaited, over `[bounds.start, end]` of
    /// what this returns.
    ///
    /// Returns the captures, the last key the page reads, and how many of the tablet's resident
    /// keys it looked at, which a node's figures count its step by
    /// ([F130](../../../../docs/src/features/loop-steps-by-kind.md)). Its keys and its plan are
    /// each ended on `clock` as they end, so the caller times its view after them
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md)).
    ///
    /// # Arguments
    ///
    /// * `bounds` - What the page was asked for
    /// * `keys` - The keys of the tablet's resident partitions, in no order
    /// * `clock` - The capture's clock of its parts
    /// * `capture` - How the table captures one of its resident partitions
    #[allow(clippy::type_complexity)]
    pub fn capture<C>(
        bounds: &WalkBounds,
        keys: impl Iterator<Item = u64>,
        clock: &mut CaptureClock,
        capture: C,
    ) -> Result<(Resident, u64, u64), ServerError>
    where
        C: FnMut(u64) -> Result<Option<Captured>, ServerError>,
    {
        // nothing kept for a page after it
        Self::capture_keeping(bounds, keys, clock, capture, 0).map(|(resident, end, looked_up, _)| (resident, end, looked_up))
    }

    /// Capture a page of named keys from a tablet's resident partitions: each key it names looked up
    /// alone, in the order it names them, never a look at the tablet's other keys nor a saved position
    /// of them ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// Every named key's resident entry is captured, its bounds met or not, so a tombstone shadows
    /// its archived copy wherever the merge stops, and the page reads to its last key. Returns the
    /// captures in the keys' order, the last key in that order, and how many keys it looked up.
    ///
    /// # Arguments
    ///
    /// * `named` - The keys the page walks, in the order it hands them out
    /// * `clock` - The capture's clock of its parts
    /// * `capture` - How the table captures one of its resident partitions
    #[allow(clippy::type_complexity)]
    pub fn capture_named<C>(
        named: &NamedKeys,
        clock: &mut CaptureClock,
        mut capture: C,
    ) -> Result<(Resident, u64, u64), ServerError>
    where
        C: FnMut(u64) -> Result<Option<Captured>, ServerError>,
    {
        // its keys are named: none was looked for among the tablet's, the first of its parts (item 353)
        clock.ended(CapturePart::Keys);
        // its captures in a deque the thread kept, with room for every key it names (O154)
        let mut captured = Resident::with_room(named.len());
        for key in named.order().iter().copied() {
            // a key the table does not hold is not captured: never written, removed, or evicted to its
            // archive, whose view the page reads
            if let Some(entry) = capture(key)? {
                captured.push_back((key, entry));
            }
        }
        // its keys captured: the second of its parts
        clock.ended(CapturePart::Plan);
        Ok((captured, named.last().unwrap_or(0), named.len() as u64))
    }

    /// Capture a page, going on from where the page before it left its tablet's keys when that is
    /// still good, and keeping what this one found for the page after it
    /// ([F150](../../../../docs/src/features/saved-positions.md))
    ///
    /// A planned page whose tablet has a saved position at its stamp, from at or before the page's
    /// start, takes its keys from it and never looks at the tablet's map; any other planned page
    /// captures as [`Self::capture`] does and, when its tablet has keys past it, saves every key of
    /// its range for the page after it. A captured page saves and takes nothing.
    ///
    /// # Arguments
    ///
    /// * `bounds` - What the page was asked for
    /// * `place` - The table and the tablet's stamp, which its shard's thread keeps positions under
    /// * `keys` - The keys of the tablet's resident partitions, in no order
    /// * `clock` - The capture's clock of its parts
    /// * `capture` - How the table captures one of its resident partitions
    #[allow(clippy::type_complexity)]
    pub fn capture_saving<C>(
        bounds: &WalkBounds,
        place: SavedPlace,
        keys: impl Iterator<Item = u64>,
        clock: &mut CaptureClock,
        capture: C,
    ) -> Result<(Resident, u64, u64), ServerError>
    where
        C: FnMut(u64) -> Result<Option<Captured>, ServerError>,
    {
        // only a planned page's keys are saved and gone on from
        let stamp = place.stamp.filter(|_| bounds.plan);
        if let Some(stamp) = stamp {
            if let Some(mut saved) = saved::take(place.table, bounds.tablet, stamp, bounds.start, bounds.high) {
                let captured = Self::capture_saved(bounds, &mut saved, clock, capture);
                // kept for the page after, which goes on from at or past this one's start
                saved::keep(saved);
                return captured;
            }
        }
        // as many keys as a position may hold, none for a tablet whose stamp keeps moving (item 398)
        let keep_up_to = stamp.map_or(0, |_| saved::may_save(place.table, bounds.tablet));
        let (resident, end, looked_up, kept) = Self::capture_keeping(bounds, keys, clock, capture, keep_up_to)?;
        // every key of the range from this page's start, for the page after it
        if let (Some(stamp), Some((keys, sorted))) = (stamp, kept) {
            saved::keep(Saved::new(place.table, bounds.tablet, stamp, bounds.start, bounds.high, keys, sorted));
        }
        Ok((resident, end, looked_up))
    }

    /// Capture a planned page from a saved position of its tablet's keys, which hands it its keys
    /// in order from its start, as [`Self::capture`] selects them, with no look at the tablet's map
    /// ([F150](../../../../docs/src/features/saved-positions.md))
    ///
    /// # Arguments
    ///
    /// * `bounds` - What the page was asked for
    /// * `saved` - The position
    /// * `clock` - The capture's clock of its parts
    /// * `capture` - How the table captures one of its resident partitions
    #[allow(clippy::type_complexity)]
    fn capture_saved<C>(
        bounds: &WalkBounds,
        saved: &mut Saved,
        clock: &mut CaptureClock,
        mut capture: C,
    ) -> Result<(Resident, u64, u64), ServerError>
    where
        C: FnMut(u64) -> Result<Option<Captured>, ServerError>,
    {
        // the page's keys, at most the count it is bounded by and a capture's most, and whether any is left
        // past them (O186)
        let take = bounds.limit.min(CAPTURE_KEYS_MAX).max(1);
        let (keys, more) = saved.next_keys(bounds.start, take);
        let looked_up = keys.len() as u64;
        let last = keys.last().copied();
        // its keys found: the first of its parts (item 353)
        clock.ended(CapturePart::Keys);
        let mut captured = Resident::with_room(keys.len());
        let mut certain = 0usize;
        let mut bytes = 0u64;
        for key in keys.iter().copied() {
            // a key the table no longer holds is not captured: removed, or evicted to its archive,
            // whose view the page reads
            let Some(entry) = capture(key)? else {
                continue;
            };
            // a partition certain to be handed out counts against the bounds, as a capture counts it
            let counts = entry.is_certain();
            if counts {
                certain += 1;
                bytes = bytes.saturating_add(entry.bound_bytes());
            }
            captured.push_back((key, entry));
            // once the bounds are met nothing past this key can be on the page
            if counts && (certain >= take || bytes >= bounds.max_bytes) {
                clock.ended(CapturePart::Plan);
                return Ok((captured, key, looked_up));
            }
        }
        // its keys planned: the second of its parts
        clock.ended(CapturePart::Plan);
        // a page with keys left past its own ends at the last of them, as a selecting page does
        let end = match last {
            Some(last) if more => last,
            _ => bounds.high,
        };
        Ok((captured, end, looked_up))
    }

    /// Capture a page, as [`Self::capture`] says, and when asked keep every key of its range from its
    /// start, its own sorted at the front, for a saved position
    ///
    /// # Arguments
    ///
    /// * `bounds` - What the page was asked for
    /// * `keys` - The keys of the tablet's resident partitions, in no order
    /// * `clock` - The capture's clock of its parts
    /// * `capture` - How the table captures one of its resident partitions
    /// * `keep_up_to` - The most keys of the range kept when the tablet has more than the page, none
    ///   to keep none: a range past it is never copied (item 398)
    #[allow(clippy::type_complexity)]
    fn capture_keeping<C>(
        bounds: &WalkBounds,
        keys: impl Iterator<Item = u64>,
        clock: &mut CaptureClock,
        mut capture: C,
        keep_up_to: usize,
    ) -> Result<(Resident, u64, u64, Option<(Vec<u64>, usize)>), ServerError>
    where
        C: FnMut(u64) -> Result<Option<Captured>, ServerError>,
    {
        // the resident keys of the range, in order, every key of the tablet looked at counted, kept
        // in a vector with room for every key the tablet holds, never grown as it fills: a step on
        // the loop draws on the allocator as few times as it can
        // ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md)), and since O154
        // the thread's kept scratch has the room, so it draws none
        let mut looked_up = 0u64;
        let (_, most) = keys.size_hint();
        let mut scratch = KeyScratch::with_room(most.unwrap_or(0));
        scratch.keys.extend(
            keys.inspect(|_| looked_up += 1)
                .filter(|key| (bounds.start..=bounds.high).contains(key)),
        );
        let keys = &mut scratch.keys;
        // a planned page selects the smallest keys a page bounded by count could hold rather than
        // sorting every resident key of its tablet, and reads no further than the last of them; never more
        // than a capture's most, which ends an aggregate's page there (O186)
        let take = bounds.limit.min(CAPTURE_KEYS_MAX).max(1);
        let selected = bounds.plan && keys.len() > take;
        // the range's keys kept for a saved position, the page's own sorted at the front (F150)
        let mut kept = None;
        if selected {
            keys.select_nth_unstable(take - 1);
            if keys.len() <= keep_up_to {
                let mut all = keys.clone();
                all[..take].sort_unstable();
                kept = Some((all, take));
            }
            keys.truncate(take);
        }
        keys.sort_unstable();
        let last = keys.last().copied();
        // its keys looked at, kept, selected and sorted: the first of its parts (item 353)
        clock.ended(CapturePart::Keys);
        // its captures with room for as many keys as a page holds, which a planned page's never
        // pass; only a captured page of more shadows than that grows it (item 353), and since O154
        // in a deque the thread kept from an ended page
        let mut captured = Resident::with_room(keys.len().min(take));
        let mut certain = 0usize;
        let mut bytes = 0u64;
        for key in keys.drain(..) {
            // a key the table no longer holds is not captured
            let Some(entry) = capture(key)? else {
                continue;
            };
            // a partition certain to be handed out counts against the bounds, a planned one by
            // the table's own count of it
            let counts = entry.is_certain();
            if counts {
                certain += 1;
                bytes = bytes.saturating_add(entry.bound_bytes());
            }
            captured.push_back((key, entry));
            // once the bounds are met nothing past this key can be on the page
            if counts && (certain >= take || bytes >= bounds.max_bytes) {
                // its plan ended at the key that met them (item 353)
                clock.ended(CapturePart::Plan);
                return Ok((captured, key, looked_up, kept));
            }
        }
        // its keys planned or captured: the second of its parts (item 353)
        clock.ended(CapturePart::Plan);
        // a page that selected its keys ends at the last of them, the next page going on from it
        let end = match last {
            Some(last) if selected => last,
            _ => bounds.high,
        };
        Ok((captured, end, looked_up, kept))
    }

    /// Lower the bounds a captured page is read to, for a walk that asks less of it than its capture did:
    /// a tablet a capture step took ahead of its walk, read once its page has handed out some of what it
    /// may; never raise either, which what the capture took would not hold
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    ///
    /// Returns whether its bounds are now these: false, and nothing changed, if either would rise.
    ///
    /// # Arguments
    ///
    /// * `limit` - The most partitions the page now holds
    /// * `max_bytes` - The bytes past which it now holds no more
    pub fn lower_to(&mut self, limit: usize, max_bytes: u64) -> bool {
        // a bound above the capture's would hand out what the capture never took
        if limit > self.bounds.limit || max_bytes > self.bounds.max_bytes {
            return false;
        }
        self.bounds.limit = limit;
        self.bounds.max_bytes = max_bytes;
        true
    }

    /// Whether the page plans its resident partitions, each encoded later in a step of its loop (M23)
    #[must_use]
    pub fn plans(&self) -> bool {
        self.bounds.plan
    }

    /// The page, with how many of its tablet's resident keys its capture looked at
    ///
    /// # Arguments
    ///
    /// * `looked_up` - The resident keys its capture looked at
    #[must_use]
    pub fn with_looked_up(mut self, looked_up: u64) -> Self {
        self.looked_up = looked_up;
        self
    }

    /// How many of its tablet's resident keys the page's capture looked at (F130)
    #[must_use]
    pub fn looked_up(&self) -> u64 {
        self.looked_up
    }

    /// The page, with its capture taken apart
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    ///
    /// # Arguments
    ///
    /// * `parts` - Its capture's parts, as its clock of them read them
    #[must_use]
    pub fn with_parts(mut self, parts: CaptureParts) -> Self {
        self.parts = parts;
        self
    }

    /// The page's capture taken apart, each part by the wall: none for a page of a table that does
    /// not time its capture, or an encode step's (item 353)
    #[must_use]
    pub fn parts(&self) -> CaptureParts {
        self.parts
    }

    /// The bytes the page's capture holds, its resident partitions copied off the loop
    #[must_use]
    pub fn held_bytes(&self) -> u64 {
        self.resident.iter().map(|(_, captured)| captured.bytes()).sum()
    }

    /// The rows the page's capture copied off the loop: none for a planned page's (F130)
    #[must_use]
    pub fn held_rows(&self) -> u64 {
        self.resident.iter().map(|(_, captured)| captured.copied_rows()).sum()
    }

    /// The pace of the device the page's archives are on, if its node paces its scans
    /// ([F119](../../../../docs/src/features/scan-pacing.md))
    #[must_use]
    pub fn pace(&self) -> Option<Arc<TablePace>> {
        self.archived.inner.as_ref().and_then(|(map, _)| map.pace().cloned())
    }

    /// A page from what the table captured and the archive's view of the same range
    ///
    /// # Arguments
    ///
    /// * `bounds` - What the page was asked for
    /// * `end` - The last key the page reads
    /// * `resident` - The resident partitions of `[start, end]`, in key order
    /// * `archived` - The archived half of `[start, end]`
    /// * `fold` - How the table makes a partition
    /// * `pieces` - How the table makes a partition from its encode steps' pieces
    #[must_use]
    pub fn new(
        bounds: WalkBounds,
        end: u64,
        resident: impl Into<Resident>,
        archived: ArchivedWalk,
        fold: WalkFold,
        pieces: WalkPieces,
    ) -> Self {
        PendingWalk {
            bounds,
            end,
            resident: resident.into(),
            encoded: HeldAnswers::new(),
            archived,
            reads: PageReads::default(),
            fold,
            pieces,
            encoder: None,
            device: None,
            read_at: ReadAt::bulk(0),
            watch: None,
            map_pace: None,
            looked_up: 0,
            parts: CaptureParts::default(),
            sort_keys: None,
            entry_rows: None,
        }
    }

    /// Whether the walk's range goes on past the last key its capture reached, which a page of a span
    /// selected short of its range's end leaves for the next; a walk of named keys captures every key it
    /// names, so nothing lies past its end
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    fn more_past_end(&self) -> bool {
        self.bounds.keys.is_none() && self.end < self.bounds.high
    }

    /// The page, able to hand its table's sorted partitions out part way
    /// ([F142](../../../../docs/src/features/split-partitions.md)), a window of their records at a
    /// time whatever lies over them (O172)
    ///
    /// # Arguments
    ///
    /// * `sort_keys` - How the table reads its sort keys: where a record ends and where its rows lie
    ///   beside a position, how two keys order, and a record's first and last
    #[must_use]
    pub fn with_sort_keys(mut self, sort_keys: SortKeys) -> Self {
        self.sort_keys = Some(sort_keys);
        self
    }

    /// The page, handed its tablet's records its scan page kept, and the keys it keeps of its later
    /// tablets, so its waves may read on into those tablets' records for its page's later walks
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// The records' permits are taken out first: their bytes are the walk's draws' from here.
    ///
    /// # Arguments
    ///
    /// * `kept` - What its page hands it
    pub fn hand_kept(&mut self, kept: WalkKept) {
        self.reads.hand(kept);
    }

    /// The page, able to count its table's archived partitions from their entries where it counts
    /// its rows alone, never reading their records
    /// ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
    ///
    /// # Arguments
    ///
    /// * `entry_rows` - How the table counts an archived partition's live rows from its entry
    #[must_use]
    pub fn with_entry_rows(mut self, entry_rows: EntryRows) -> Self {
        self.entry_rows = Some(entry_rows);
        self
    }

    /// The live rows an archived partition's entry says it holds, where the page counts its rows alone
    /// and its table counts them from their entries; none where its records are to be read (O185)
    ///
    /// # Arguments
    ///
    /// * `chain` - Where the page's view says the partition's records are
    pub(super) fn entry_counted(&self, chain: &ChainEntry) -> Option<u32> {
        // a page that hands its rows out, or holds them to a filter or a term, reads every record
        if !self.bounds.counts {
            return None;
        }
        self.entry_rows.and_then(|rows| rows(chain))
    }

    /// Read the page: merge the resident partitions with the archived ones in key order
    ///
    /// Every partition handled is counted into `steps` by the bytes it took, captured and read,
    /// so a scan's page yields every 64 KiB of work and a driver's, whose steps never yield, runs
    /// as it did ([F117](../../../../docs/src/features/scan-class.md)).
    ///
    /// A driver's page reads each archived partition as its merge reaches it. A scan's plans its
    /// archived reads ahead of its merge, a wave at a time, in runs in disk order and several in
    /// flight, and its merge takes each partition's read in key order once it is answered
    /// ([F125](../../../../docs/src/features/page-reads-in-runs.md)).
    ///
    /// A scan page's archived reads are drawn from its node's scan budget before they are read
    /// (F118), a wave's all at once before any is issued, and the bytes each partition read in a
    /// wave hands out drawn again as it is folded, since the wave's buffers are held beside them:
    /// past what the page drew, a draw waits a while for room, and a page that found none ends
    /// short at the last partition it handed out, or is shed if it handed out none. Each read then
    /// waits for its device's idle time under its ceiling, or its trickle (F119).
    ///
    /// # Arguments
    ///
    /// * `steps` - How the page's work is stepped
    /// * `draws` - A scan page's draws on its node's scan budget, none for a driver's page
    /// * `pace` - A scan page's pace through its device, none for a driver's page or a node that
    ///   paces nothing
    ///
    /// # Errors
    ///
    /// Fails if a record cannot be read or does not validate, naming it, or if a scan page found
    /// no room in its budget before its first partition.
    #[instrument(name = "PendingWalk::finish", skip_all, err(Debug))]
    pub async fn finish(
        mut self,
        mut steps: Steps,
        mut draws: Option<PageDraws>,
        mut pace: Option<PagePace>,
    ) -> Result<WalkRows, ServerError> {
        let mut page = WalkRows::default();
        let limit = self.bounds.limit.max(1);
        // room for the resident partitions it captured, which it hands out unless its bounds end it
        // first, so its partitions are never grown and copied a doubling at a time (O189); those a count's
        // capture counted are counted by their rows alone, and take none (O231)
        let handing = if self.bounds.counts {
            self.resident.iter().filter(|(_, captured)| !matches!(captured, Captured::Counted { .. })).count()
        } else {
            self.resident.len()
        };
        page.partitions.reserve(handing.min(limit));
        // a scan page's reads alone hold their places among its device's scan reads (F128)
        self.device = pace.as_ref().map(|pace| pace.device().clone());
        self.read_at = pace.as_ref().map_or(ReadAt::bulk(0), PagePace::read_at);
        self.watch = pace.as_ref().and_then(PagePace::watch);
        // and its reads of its map those of the device the map lies on, which may be another (item 445)
        self.map_pace = pace.as_ref().and_then(|pace| self.map_pace_beside(pace));
        loop {
            // a page its waiter gave up ends at its next step, reading nothing more (item 355)
            if pace.as_ref().is_some_and(PagePace::abandoned) {
                return Err(given_up());
            }
            // the partition's heads taken, and the wave planned for it, for a test that records a long
            // poll's parts (item 471)
            enter_poll_part(PollPart::Heads);
            // a test may lengthen the merge's poll at each partition it takes (item 375)
            faults::stretch_page_poll(faults::PagePoll::Merge);
            // the smaller of the two heads; a key both hold is the resident one's
            let resident_key = self.resident.front().map(|(key, _)| *key);
            // the view's next archived key, with no await where its map's cursors have it at hand (O189)
            let head = match self.reads.head_now(&mut self.archived) {
                Some(key) => Ok(key),
                None => {
                    self.reads
                        .head(&mut self.archived, &mut PageMapReads::new(self.map_pace.as_mut().or(pace.as_mut()), draws.as_mut()))
                        .await
                }
            };
            let archived_key = match head {
                Ok(key) => key,
                // a read of the map its budget has no room for ends the page short where it stands,
                // as a record's read does, or sheds it if it covered nothing (item 392)
                Err(ServerError::Shoal(ShoalError::ScanBudget { needed, limit, .. })) => {
                    let start = self.bounds.start;
                    return self.short(page, start, &Shed { needed, limit }, draws, pace.as_ref());
                }
                Err(error) => return Err(error),
            };
            // the walk's next key: the lower, or a walk of named keys' next in its order (O197)
            let key = match (resident_key, archived_key) {
                (Some(resident), Some(archived)) => {
                    if walk_before(self.bounds.keys.as_deref(), archived, resident) {
                        archived
                    } else {
                        resident
                    }
                }
                (Some(resident), None) => resident,
                (None, Some(archived)) => archived,
                // both are spent: the range up to the page's end is walked
                (None, None) => {
                    let next = self.more_past_end().then_some(self.end);
                    return Ok(self.ended(page, next, draws, pace.as_ref()));
                }
            };
            // the resident capture of this key, and its archived partition, whichever exist
            let captured = if resident_key == Some(key) {
                self.resident.pop_front().map(|(_, captured)| captured)
            } else {
                None
            };
            let ahead = if archived_key == Some(key) {
                // a scan page plans its archived reads ahead of its merge, a wave from the first
                // partition no resident copy shadows and none planned, and waits for this one's
                if captured.is_none() && self.bounds.plan {
                    if self.reads.front_unplanned() {
                        // a page its device held back past its bound plans no wave it would wait
                        // for, and ends short at what it holds (F128)
                        if let Some(next) = self.paced_out(&page, pace.as_ref()) {
                            return Ok(self.ended(page, Some(next), draws, pace.as_ref()));
                        }
                        if let Err(shed) = self.plan_reads(&page, draws.as_mut(), pace.as_mut()).await? {
                            return self.short(page, key, &shed, draws, pace.as_ref());
                        }
                    }
                    // the readers' answers taken onto their partitions until this one's is in (item 471)
                    enter_poll_part(PollPart::Answers);
                    self.reads.wait_front().await?;
                }
                self.reads.pop()
            } else {
                None
            };
            let (chain, state) = match ahead {
                Some(ahead) => (Some(ahead.chain), ahead.state),
                None => (None, ReadState::Unplanned),
            };
            // where a page goes on inside a partition an earlier page handed out part way: the
            // position is its first key's alone, and is gone once the page has reached any key (F142)
            let resume = match self.bounds.resume.take() {
                Some(position) if key == self.bounds.start => Some(
                    Position::decode(&position).map_err(|why| ServerError::GlommioGeneric(why.into()))?,
                ),
                _ => None,
            };
            // a partition a count's capture counted is planned after all where its count is not the page's
            // to take: new rows over an archive the page's view holds a record of, which they are folded
            // over, and one the page goes on inside, of which only the rows past its position count;
            // either is encoded in steps as a page of rows's is
            // ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
            let captured = match captured {
                Some(Captured::Counted { rows, overlay, estimate }) if (overlay && chain.is_some()) || resume.is_some() => {
                    Some(Captured::Planned {
                        overlay,
                        live: !overlay || rows > 0,
                        estimate,
                    })
                }
                other => other,
            };
            // a page that may cut a partition judges this one before anything of it is read or
            // encoded: it ends the page, is handed out whole as every partition was, or is handed
            // out part way here, with where it was cut (F142)
            enter_poll_part(PollPart::Fit);
            let mut made = None;
            let mut cut: Option<Position> = None;
            let mut cut_read = 0u64;
            let (captured, chain, state) = if self.bounds.cut {
                // judged by reference, so only a partition to cut is moved into its split (O189)
                let fit = page_fit(
                    captured.as_ref(),
                    chain.as_ref(),
                    resume.is_some(),
                    self.sort_keys.is_some(),
                    self.bounds.max_bytes,
                    page.bytes.saturating_add(page.passed),
                    page.covered.is_some(),
                    state.is_counted(),
                );
                match fit {
                    Fit::Ends => {
                        page.full = true;
                        let next = page.covered;
                        return Ok(self.ended(page, next, draws, pace.as_ref()));
                    }
                    Fit::Whole => {
                        let state = self.resolve_kept(chain.as_ref(), state);
                        (captured, chain, state)
                    }
                    Fit::Cut => match {
                        let state = self.resolve_kept(chain.as_ref(), state);
                        self.split(key, captured, chain, state, resume, &mut page, &mut steps, draws.as_mut(), pace.as_mut())
                            .await?
                    } {
                        Split::Shed(shed) => return self.short(page, key, &shed, draws, pace.as_ref()),
                        Split::Whole(captured, chain, state) => (captured, chain, state),
                        Split::Cut(walked, position, read) => {
                            made = Some(walked);
                            cut = position;
                            cut_read = read;
                            (None, None, ReadState::Unplanned)
                        }
                    },
                }
            } else {
                let state = self.resolve_kept(chain.as_ref(), state);
                (captured, chain, state)
            };
            // a planned partition is encoded now, in a step of the loop's second inbox over a fresh
            // lookup of its key; an archive it needs is read as the map holds it after that step,
            // never as the plan's view had it, so an overlay is folded only over a state from its
            // own time or later (W5's third fact, M23)
            // a page its device held back past its bound encodes no planned partition, whose steps
            // may have to read an archive, and ends short at what it holds (F128)
            if matches!(captured, Some(Captured::Planned { .. })) {
                if let Some(next) = self.paced_out(&page, pace.as_ref()) {
                    return Ok(self.ended(page, Some(next), draws, pace.as_ref()));
                }
            }
            let (captured, chain, state) = match captured {
                Some(Captured::Planned { estimate, .. }) => {
                    // a planned resident partition encoded in its steps (item 471)
                    enter_poll_part(PollPart::Resident);
                    page.planned += 1;
                    // an earlier step's answer, if it took this partition beside its own (F137); one that
                    // needs no fold is the partition's capture as it stands, taken here as the step would
                    // take it, a partition reached being the page moving (F128), with no step's future
                    // made for it (O189)
                    let encoded = match held_capture(self.take_encoded(key)) {
                        Ok(answer) => {
                            if let Some(pace) = pace.as_ref() {
                                pace.progressed();
                            }
                            Ok((Encoded::Captured(Some(answer), None), None))
                        }
                        Err(held) => {
                            self.encode_in_steps(key, estimate, held, &mut page, &mut steps, draws.as_mut(), pace.as_mut(), None)
                                .await?
                        }
                    };
                    match encoded {
                        Ok((Encoded::Captured(encoded, fresh), _)) => (encoded, fresh, ReadState::Unplanned),
                        // folded a step at a time already, its archive read and its work stepped
                        Ok((Encoded::Made(pieces), _)) => {
                            page.resident += 1;
                            made = Some(pieces);
                            (None, None, ReadState::Unplanned)
                        }
                        Err(shed) => return self.short(page, key, &shed, draws, pace.as_ref()),
                    }
                }
                other => (other, chain, state),
            };
            // a partition a count's capture counted that a step took beside a planned one was taken for
            // nothing: its answer goes, and what the step drew for it with it (O184)
            if matches!(captured, Some(Captured::Counted { .. })) {
                if let Some(Some(answer)) = self.take_encoded(key) {
                    if let Some(draws) = draws.as_mut() {
                        draws.release(captured_held(&answer));
                    }
                }
            }
            // what the merge reads itself drawn, paced and read, as its read's part (item 471)
            enter_poll_part(PollPart::Read);
            // a scan page draws a record's bytes before it is read, a whole, shared or counted copy's
            // archive unread; a partition its reader read was drawn with its wave, and one it hands out
            // where its read put it draws nothing more
            // ([F134](../../../../docs/src/features/walked-records-uncopied.md), O184)
            let reads = !matches!(
                captured,
                Some(Captured::Whole { .. })
                    | Some(Captured::Shadow)
                    | Some(Captured::Shared { .. })
                    | Some(Captured::Counted { .. })
                    | Some(Captured::Dropped { .. })
                    | Some(Captured::Projected { .. })
            );
            // the merge reads a partition itself where no reader of the page did: a driver's page, a
            // record whose run could not be read whole, a captured overlay's archive; never one its
            // entry counted, which is read by nothing (O185)
            let alone = reads && chain.is_some() && !state.is_read() && !state.is_counted();
            // nor one it would read alone (F128)
            if alone {
                if let Some(next) = self.paced_out(&page, pace.as_ref()) {
                    return Ok(self.ended(page, Some(next), draws, pace.as_ref()));
                }
            }
            // what the page's reader let go the page holds no longer, before anything more is drawn
            if let Some(draws) = draws.as_mut() {
                draws.release(self.reads.take_freed());
            }
            // a read the merge makes alone is drawn as the heap buffers it fills, before it is read
            let read_drew = match (draws.as_ref(), chain.as_ref(), alone) {
                (Some(_), Some(chain), true) => self.read_need(chain),
                _ => 0,
            };
            let shed = match draws.as_mut() {
                Some(draws) if read_drew > 0 => draws.cover(read_drew).await.err(),
                _ => None,
            };
            if let Some(shed) = shed {
                return self.short(page, key, &shed, draws, pace.as_ref());
            }
            // and waits for its device's idle time under its ceiling, or its trickle, as the
            // reader's reads did before they were issued (F119)
            if let (Some(pace), Some(chain), true) = (pace.as_mut(), chain.as_ref(), alone) {
                // and a page given up while it waited reads nothing (item 355)
                if !pace.take(chain_device_bytes(chain, self.read_alignment())).await {
                    return Err(given_up());
                }
            }
            // the read buffers the page holds for this partition alone, let go once it hands none of
            // them out: a chain its reader read alone, or a read the merge made, never a run's
            // record, whose buffer the run's other records share
            let mut own_read = match (&state, chain.as_ref()) {
                (ReadState::Chain(_), Some(chain)) => self.read_need(chain),
                _ => read_drew,
            };
            // the partition this key comes to, if any of it is live, and the bytes it took: a
            // partition folded in steps is its pieces, one held or read in records is handed out a
            // record a step, each as it lies (F133, F134), and the rest a partition of one
            let mut handled = 0usize;
            // the bytes of the archived records it read, which count toward the page's bound when it
            // hands none of them out (item 371, [item 376](../../../../docs/src/appendix/resolved/dead-archived-bytes-counted.md))
            let mut read_bytes = 0usize;
            // the bytes a partition counted at its capture stands for, which count toward the page's
            // bound and its memory as its encoded copy's did, though it hands none out (O184)
            let mut counted = 0u64;
            // the live rows of an archived partition its entry counted, never read, and the bytes it
            // stands for in the page's bound, its records' as a read of them would count, and in
            // neither its memory nor its archives' bytes, since nothing of it was copied or read
            // ([O185](../../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows))
            let entry_counted = match (&made, &captured, &state) {
                (None, None, ReadState::Counted { rows }) => Some(*rows),
                _ => None,
            };
            let mut stands = 0u64;
            // what it hands out is its table's partition, but for a row its step held to its page's filter (O188)
            let mut kind = WalkedKind::Partition;
            // a record a run read of a partition of one record with nothing over it is folded where it
            // lies, with no read of its chain made of it (O189)
            let (lone, state) = match state {
                ReadState::Record(Ok(record)) if made.is_none() && captured.is_none() && chain.as_ref().is_some_and(ChainEntry::is_single) => {
                    (Some(record), ReadState::Unplanned)
                }
                state => (None, state),
            };
            let walked = match (made, captured) {
                (Some(made), _) => made.map(Handed::Pieces),
                // a row its step's filter dropped on the loop: one row read, no bytes, its archive hidden and
                // not read, and its size counted toward the page's bound as its whole row would be (O188)
                (None, Some(Captured::Dropped { estimate })) => {
                    page.resident += 1;
                    counted = estimate;
                    kind = WalkedKind::Dropped { estimate };
                    Some(Handed::Rows(1))
                }
                // a row its step's filter kept, built as its projection on the loop: its projection's bytes,
                // its archive hidden and not read, and the rest of its row's size counted toward the page's
                // bound, so the page is bounded as if it handed the row out whole (O188)
                (None, Some(Captured::Projected { bytes, estimate })) => {
                    page.resident += 1;
                    handled = bytes.len();
                    counted = estimate.saturating_sub(bytes.len() as u64);
                    kind = WalkedKind::Projected { estimate };
                    Some(Handed::Whole(1, RecordBytes::from(bytes)))
                }
                // a whole resident copy is the state, and its archive is not read
                (None, Some(Captured::Whole { rows, bytes, strip })) => {
                    page.resident += 1;
                    handled = bytes.len();
                    if strip {
                        // the resident copy's tombstones folded out (item 471)
                        enter_poll_part(PollPart::Fold);
                        made_by((self.fold)(key, None, Some(&bytes))?, key)?.map(Handed::whole)
                    } else {
                        Some(Handed::Whole(rows, RecordBytes::from(bytes)))
                    }
                }
                // a deleted partition hides its archived copy
                (None, Some(Captured::Shadow)) => None,
                // a partition a count's capture counted, whole or new rows over no archived record: its live
                // rows alone, no bytes, and its archive, which it shadows, not read; new rows of which none
                // lives hand nothing out
                // ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
                (None, Some(Captured::Counted { rows, estimate, .. })) => {
                    page.resident += 1;
                    counted = estimate;
                    (rows > 0).then_some(Handed::Rows(rows))
                }
                // a resident partition its step shared as its archive's records, each folded off the
                // loop as an archived record is, copied since its bytes never leave their shard's
                // thread, and its archive not read (M23, F133)
                (None, Some(Captured::Shared { pieces })) => {
                    page.resident += 1;
                    match self.fold_apart(key, pieces, &mut steps, None).await? {
                        Ok(walked) => walked.map(Handed::Pieces),
                        Err(shed) => return self.short(page, key, &shed, draws, pace.as_ref()),
                    }
                }
                // an overlay's new rows over whatever its archive holds, read whole: only a captured
                // page, a backup's, holds an overlay as one
                (None, Some(Captured::Overlay { bytes, .. })) => {
                    let mut read = match &chain {
                        Some(chain) => self.read_whole(key, chain, &mut page).await?,
                        None => None,
                    };
                    page.resident += 1;
                    handled = bytes.len() + read.as_ref().map_or(0, |read| read.len());
                    // its new rows folded over what its archive holds (item 471)
                    enter_poll_part(PollPart::Fold);
                    made_by((self.fold)(key, read.as_mut().map(Look::record), Some(&bytes))?, key)?.map(Handed::whole)
                }
                // a partition only its archive holds, as the page's reader read it or read now: its
                // records handed out as they lie, a record a step, and one with fragments over them
                // folded in steps of the scan queue (F133, F134)
                // an archived partition its entry counted: its live rows alone, no bytes, and its records
                // never read (O185)
                (None, None) => match (&chain, entry_counted, lone) {
                    (Some(chain), Some(rows), _) => {
                        page.archived += 1;
                        stands = chain_bytes(chain);
                        (rows > 0).then_some(Handed::Rows(rows))
                    }
                    // a lone record its run read, folded as it lies as a chain's base of one would be,
                    // validated unless a look kept that it was, and its work counted into a step (O189)
                    (Some(_), None, Some(record)) => {
                        page.archived += 1;
                        read_bytes = record.len();
                        let piece = match self.fold_piece(key, record, draws.as_mut()).await? {
                            Ok(piece) => piece,
                            Err(shed) => return self.short(page, key, &shed, draws, pace.as_ref()),
                        };
                        steps.take(read_bytes).await;
                        piece.map(Handed::whole)
                    }
                    (Some(chain), None, _) => match self.archived_partition(key, chain, state, &mut page).await? {
                        Some(read) => {
                            page.archived += 1;
                            read_bytes = read.len();
                            // fragments over its records are folded into pieces of the page's own,
                            // made in the room its wave drew ahead with its reads where the view named
                            // them, and drawn here where its read followed it onto them: a record's
                            // room, never a copy of the whole, since the fold gives each record's read
                            // back once it has read past it (O168), and a lone row's fragment's where
                            // the fragments' could never fit beside the read (item 481)
                            let folding = !read.fragments.is_empty();
                            if folding {
                                let shed = match draws.as_mut() {
                                    Some(draws) => {
                                        let ahead = fold_room(&read.chain, self.archived.bound()).beside(self.read_need(&read.chain), draws.limit());
                                        draws.cover_ahead(0, ahead).await.err()
                                    }
                                    None => None,
                                };
                                if let Some(shed) = shed {
                                    return self.short(page, key, &shed, draws, pace.as_ref());
                                }
                            }
                            match self.fold_records(key, read, &mut steps, draws.as_mut(), own_read).await? {
                                Ok(walked) => {
                                    // a fold gave its records' reads back as it passed them, and holds
                                    // the pieces it made in their place
                                    if folding {
                                        own_read = 0;
                                    }
                                    walked.map(Handed::Pieces)
                                }
                                Err(shed) => return self.short(page, key, &shed, draws, pace.as_ref()),
                            }
                        }
                        None => None,
                    },
                    (None, _, _) => None,
                },
                // a step always captures, so a planned partition is never planned again, and its
                // pieces are folded before the merge reaches it
                (None, Some(Captured::Planned { .. })) | (None, Some(Captured::Piece { .. })) => {
                    return Err(ServerError::GlommioGeneric("a planned partition's step planned it again".into()));
                }
            };
            // the partition handed out and counted, from its step on (item 471)
            enter_poll_part(PollPart::HandOut);
            // the work counted into a step, which a scan's page yields at (F117)
            steps.take(handled).await;
            // where its bytes came from, as a scan's answer says (F141)
            page.from_archives = page.from_archives.saturating_add(read_bytes as u64).saturating_add(cut_read);
            // and what a counted partition stands for in the page's bound, at its capture (O184) or from
            // its entry (O185)
            page.passed = page.passed.saturating_add(counted).saturating_add(stands);
            // a partition a count's walk counted, at its capture or from its entry, is counted by its live rows
            // alone: a page that counts its rows alone folds nothing of it but them, so no partition is made for
            // it, and a walk of 65,536 of them allocates nothing for them (O231)
            if let (Some(Handed::Rows(rows)), WalkedKind::Partition) = (&walked, kind) {
                page.counted.add(*rows);
                // its memory is what its encoded copy's would have been, as a counted partition handed out
                // counted it (O184)
                if read_bytes == 0 && cut_read == 0 {
                    page.from_memory = page.from_memory.saturating_add(counted);
                }
            } else if let Some(handed) = walked {
                // hand it out, every piece of it: its first piece, every piece after it and the rows of each
                // of those, none past the first for a partition whole, which needs no vector of its pieces (O189)
                let (rows, bytes, pieces, more_rows) = handed.parts();
                let size: u64 = bytes.len() as u64 + pieces.iter().map(|piece| piece.len() as u64).sum::<u64>();
                page.bytes = page.bytes.saturating_add(size);
                // a counted partition's memory is what its encoded copy's would have been (O184)
                if read_bytes == 0 && cut_read == 0 {
                    page.from_memory = page.from_memory.saturating_add(size).saturating_add(counted);
                }
                page.partitions.push(WalkedPartition {
                    key,
                    rows,
                    bytes,
                    more: pieces,
                    more_rows,
                    kind,
                });
            } else {
                // a partition with no live row hands out nothing: what the merge drew to hand it out
                // goes back with the buffers of a read it held alone, and what it read counts toward
                // the page's bound as bytes handed out do, so a page over dead partitions ends at its
                // bound as any page does, rather than planning and drawing past every one of them
                // until it is shed (item 371) or reading past every one of them to its range's end
                // (item 376)
                if let Some(draws) = draws.as_mut() {
                    draws.release(own_read);
                }
                page.passed = page.passed.saturating_add(handled.max(read_bytes) as u64);
            }
            // the key is covered either way, which is the page moving and where it goes on from
            page.covered = Some(key);
            if let Some(pace) = pace.as_ref() {
                pace.progressed();
            }
            // a partition handed out part way ends its page inside it, and the next goes on from
            // where it was cut (F142)
            if let Some(position) = cut {
                page.position = Some(position.encode());
                page.full = true;
                return Ok(self.ended(page, Some(key), draws, pace.as_ref()));
            }
            // and the page stops once its bounds are met
            if page.handed() >= limit || page.bytes.saturating_add(page.passed) >= self.bounds.max_bytes {
                // nothing left to read means the range is done, not the page
                // a read of the map its budget has no room for leaves more to read, as far as the
                // page can tell (item 392)
                let more = !self.resident.is_empty()
                    || match match self.reads.head_now(&mut self.archived) {
                        // with no await where the map's cursors have it at hand (O189)
                        Some(key) => Ok(key),
                        None => {
                            self.reads
                                .head(
                                    &mut self.archived,
                                    &mut PageMapReads::new(self.map_pace.as_mut().or(pace.as_mut()), draws.as_mut()),
                                )
                                .await
                        }
                    } {
                        Ok(key) => key.is_some(),
                        Err(ServerError::Shoal(ShoalError::ScanBudget { .. })) => true,
                        Err(error) => return Err(error),
                    }
                    || self.more_past_end();
                return Ok(self.ended(page, more.then_some(key), draws, pace.as_ref()));
            }
        }
    }

    /// Cut a partition its page judged too large to hand out whole, or one the page goes on inside
    /// ([F142](../../../../docs/src/features/split-partitions.md)): a sorted one in memory or archived in
    /// more than a record is handed out part way, and one deleted since the page before hands out
    /// nothing. [`page_fit`] judges every partition before this, by reference, so only a partition it
    /// cuts is moved here
    /// ([O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `captured` - Its resident capture, if it has one
    /// * `chain` - Where the page's view says its archived records are, if it has any
    /// * `state` - Where a wave's read of them stands
    /// * `resume` - Where the page goes on inside it, if an earlier page handed it out part way
    /// * `page` - The page so far
    /// * `steps` - The page's steps
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    ///
    /// # Errors
    ///
    /// Fails if the table's partitions are never cut, or a step or read of the partition fails.
    #[allow(clippy::too_many_arguments)]
    async fn split(
        &mut self,
        key: u64,
        captured: Option<Captured>,
        chain: Option<ChainEntry>,
        state: ReadState,
        resume: Option<Position>,
        page: &mut WalkRows,
        steps: &mut Steps,
        draws: Option<&mut PageDraws>,
        pace: Option<&mut PagePace>,
    ) -> Result<Split, ServerError> {
        // what the page has left of its bytes, the dead partitions it read past among them
        let held = page.bytes.saturating_add(page.passed);
        let left = self.bounds.max_bytes.saturating_sub(held).max(1);
        let Some(keys) = self.sort_keys else {
            return Err(ServerError::GlommioGeneric(format!(
                "a page goes on inside partition {key:016x} of a table whose partitions are never cut"
            )));
        };
        match (captured, chain) {
            // deleted since the page before: nothing of it is left to hand out
            (Some(Captured::Shadow), _) => Ok(Split::Cut(None, None, 0)),
            (Some(Captured::Planned { estimate, .. }), _) => {
                self.split_planned(key, estimate, resume, left, keys, page, steps, draws, pace)
                    .await
            }
            (None, Some(chain)) => {
                self.split_archived(key, chain, resume, left, keys, page, steps, draws, pace)
                    .await
            }
            // only a planned page cuts, and a planned page captures nothing else
            (captured, chain) => Ok(Split::Whole(captured, chain, state)),
        }
    }

    /// Hand out part of a sorted partition that is resident: its rows past where the page before
    /// left it, encoded in steps until they hold what this page has left (F142), or, where they are
    /// new rows over its archive, a window of its archive's records with those of its rows that lie
    /// in it laid over them
    /// ([O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
    ///
    /// Its first step is asked alone, since a page cut inside it takes nothing after it, and its answer
    /// says which way the partition is handed out.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `estimate` - Its size as its table counted it when the page was planned
    /// * `resume` - Where the page goes on inside it
    /// * `left` - The bytes the page has left
    /// * `keys` - How its table reads its sort keys
    /// * `page` - The page so far
    /// * `steps` - The page's steps
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    #[allow(clippy::too_many_arguments)]
    async fn split_planned(
        &mut self,
        key: u64,
        estimate: u64,
        resume: Option<Position>,
        left: u64,
        keys: SortKeys,
        page: &mut WalkRows,
        steps: &mut Steps,
        mut draws: Option<&mut PageDraws>,
        pace: Option<&mut PagePace>,
    ) -> Result<Split, ServerError> {
        page.planned += 1;
        // an earlier step seldom took a partition this large beside its own, and never a page's first; a
        // capture step's encodes may take a small one the page then cuts, whose answer goes, and what was
        // drawn for it with it
        // ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
        if let Some(Some(answer)) = self.take_encoded(key) {
            if let Some(draws) = draws.as_deref_mut() {
                draws.release(captured_held(&answer));
            }
        }
        let from = resume.as_ref().map(|position| position.sort.clone());
        // its first step, alone, from where the page before left it
        let first = match self
            .ask_step(vec![key], from.clone(), page, draws.as_deref_mut(), pace.as_deref(), true)
            .await?
        {
            Ok(answer) => answer,
            Err(shed) => return Ok(Split::Shed(shed)),
        };
        match first {
            // new rows over its archive: a window of its archive's records with its rows that lie in
            // it, never its whole archive (O172)
            Some(answer @ (Captured::Overlay { .. } | Captured::Piece { overlay: true, .. })) => {
                self.split_overlaid(key, answer, resume, left, keys, page, steps, draws, pace)
                    .await
            }
            // its rows alone: steps from the first's last row, cut where they hold what the page has left
            Some(answer @ Captured::Piece { .. }) => {
                let ask = SplitAsk { from, bytes: left };
                let encoded = self
                    .encode_in_steps(key, estimate, Some(Some(answer)), page, steps, draws, pace, Some(ask))
                    .await?;
                match encoded {
                    Err(shed) => Ok(Split::Shed(shed)),
                    // its steps' pieces folded, cut where they held what the page had left
                    Ok((Encoded::Made(made), cut)) => {
                        page.resident += 1;
                        let cut = cut.map(|sort| Position { sort, hint: 0, stamp: 0 });
                        Ok(Split::Cut(made, cut, 0))
                    }
                    // a first piece is always folded with the steps after it
                    Ok((Encoded::Captured(..), _)) => Err(ServerError::GlommioGeneric(format!(
                        "partition {key:016x}'s steps answered a page that cuts it with a capture after its first piece"
                    ))),
                }
            }
            // held as its archive's records: a window of them, each as it lies
            Some(Captured::Shared { pieces }) => {
                self.split_shared(key, pieces, resume, left, keys, page, steps, draws)
                    .await
            }
            // whole after all: it shrank since the page was planned
            Some(Captured::Whole { rows, bytes, strip }) => {
                page.resident += 1;
                let walked = if strip {
                    made_by((self.fold)(key, None, Some(&bytes))?, key)?.map(whole)
                } else {
                    Some(whole((rows, RecordBytes::from(bytes))))
                };
                Ok(Split::Cut(walked, None, 0))
            }
            // deleted since
            Some(Captured::Shadow) => Ok(Split::Cut(None, None, 0)),
            // resident no longer: its archive, as the map holds it now
            None => match self.chain_now(key).await? {
                Some(chain) => {
                    self.split_archived(key, chain, resume, left, keys, page, steps, draws, pace)
                        .await
                }
                None => Ok(Split::Cut(None, None, 0)),
            },
            Some(Captured::Planned { .. }) => {
                Err(ServerError::GlommioGeneric("a planned partition's step planned it again".into()))
            }
            // a page that cuts a partition is a sorted one's, whose steps never hold a row to its filter (O188)
            Some(Captured::Dropped { .. } | Captured::Projected { .. }) => Err(ServerError::GlommioGeneric(format!(
                "partition {key:016x} was held to its page's filter on the loop in a page that cuts it"
            ))),
            // a step copies, and counts nothing: only a count's capture counts (O184)
            Some(Captured::Counted { .. }) => {
                Err(ServerError::GlommioGeneric("a planned partition's step counted it".into()))
            }
        }
    }

    /// Hand out part of a sorted partition whose resident rows are new rows over its archive: a window
    /// of its archive's records past where the page before left it, as a page of the archive alone
    /// reads one, with the overlay's rows that lie in the window laid over them, and the fragments
    /// that meet it
    /// ([O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
    ///
    /// The window is read once the overlay's first step is taken, and the overlay's steps go on until
    /// they reach the window's end, the overlay's own, or hold what the page has left; the page is cut
    /// at the nearer of the window's end and where they stopped, so it holds at most twice its bytes.
    /// The archive's chain is taken again after the last step and the window read again if it moved,
    /// so what is folded under the overlay is the archive as the map holds it after every step (W5's
    /// third fact), and no row a part's tombstone hid comes back.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `first` - The overlay's first step's answer, its draw held already
    /// * `resume` - Where the page goes on inside it
    /// * `left` - The bytes the page has left
    /// * `keys` - How its table reads its sort keys
    /// * `page` - The page so far
    /// * `steps` - The page's steps
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn split_overlaid(
        &mut self,
        key: u64,
        first: Captured,
        resume: Option<Position>,
        left: u64,
        keys: SortKeys,
        page: &mut WalkRows,
        steps: &mut Steps,
        mut draws: Option<&mut PageDraws>,
        mut pace: Option<&mut PagePace>,
    ) -> Result<Split, ServerError> {
        let after = resume.as_ref().map(|position| position.sort.clone());
        // the overlay's parts, what their steps hold of the page, and where its next step starts
        let mut parts: Vec<WalkPart> = Vec::new();
        let mut taken = 0u64;
        // a first step that took a lone row past a step's bytes, no resident row lying before it, lets
        // it go before the window is read and keeps its key: the page takes it again once its window is
        // known to reach it, so it never holds that row beside a window that ends before it, a second
        // row past half the budget it would not hand out (item 377)
        let mut set_aside = match &first {
            Captured::Piece { bytes, rows: 1, .. } if bytes.len() >= STEP => {
                (keys.span)(key, Look::bytes(bytes))?.map(|(first, _)| first)
            }
            _ => None,
        };
        let (mut parts_held, mut next) = if set_aside.is_some() {
            release(draws.as_deref_mut(), captured_held(&first));
            drop(first);
            (0, None)
        } else {
            let held = captured_held(&first);
            (held, take_answer(&mut parts, Some(first), after.clone(), &mut taken)?)
        };
        // the window of its archive's records the page reads, as the map holds it after that step
        let chain = self.chain_now(key).await?;
        let mut read_bytes = 0u64;
        let mut window = match self
            .window_following(key, chain, resume.as_ref(), left, keys, page, steps, draws.as_deref_mut(), pace.as_deref_mut())
            .await?
        {
            Ok(window) => window,
            Err(split) => {
                release(draws.as_deref_mut(), parts_held);
                return Ok(split);
            }
        };
        read_bytes = read_bytes.saturating_add(window.bytes);
        // the overlay's steps until they reach the window's end, the overlay's own, or hold what the
        // page has left where a cursor can say so
        while let Some(from) = next.take() {
            let reached = match (&window.last, window.ends) {
                (Some(last), false) => (keys.order)(key, &from, last)? != std::cmp::Ordering::Less,
                _ => false,
            };
            if reached || (taken >= left && Position::fits(from.len())) {
                next = Some(from);
                break;
            }
            let answer = match self
                .ask_step(vec![key], Some(from.clone()), page, draws.as_deref_mut(), pace.as_deref(), false)
                .await?
            {
                Ok(answer) => answer,
                Err(shed) => {
                    release(draws.as_deref_mut(), parts_held.saturating_add(window.drew));
                    return Ok(Split::Shed(shed));
                }
            };
            parts_held = parts_held.saturating_add(answer.as_ref().map_or(0, captured_held));
            next = take_answer(&mut parts, answer, Some(from), &mut taken)?;
        }
        // the archive as the map holds it after the last step, a window read before a merge or a pass
        // moved it read again, and the fragments over it that meet where the page is cut
        let mut moves = 0;
        let mut chain_after = self.chain_now(key).await?;
        let (cut, at_window_end, kept) = loop {
            if chain_after != window.chain {
                release(draws.as_deref_mut(), window.drew);
                window = match self
                    .window_following(key, chain_after.take(), resume.as_ref(), left, keys, page, steps, draws.as_deref_mut(), pace.as_deref_mut())
                    .await?
                {
                    Ok(window) => window,
                    Err(split) => {
                        release(draws.as_deref_mut(), parts_held);
                        return Ok(split);
                    }
                };
                read_bytes = read_bytes.saturating_add(window.bytes);
            }
            // a lone row set aside that the window reaches is taken again by a step of its own, from
            // where the page goes on, and the page cut at it at the latest; one past the window is the
            // next page's (item 377)
            if let Some(lone) = set_aside.take() {
                let reaches = match (&window.last, window.ends) {
                    (Some(last), false) => (keys.order)(key, &lone, last)? != std::cmp::Ordering::Greater,
                    _ => true,
                };
                if reaches {
                    let answer = match self
                        .ask_step(vec![key], after.clone(), page, draws.as_deref_mut(), pace.as_deref(), false)
                        .await?
                    {
                        Ok(answer) => answer,
                        Err(shed) => {
                            release(draws.as_deref_mut(), parts_held.saturating_add(window.drew));
                            return Ok(Split::Shed(shed));
                        }
                    };
                    parts_held = parts_held.saturating_add(answer.as_ref().map_or(0, captured_held));
                    next = take_answer(&mut parts, answer, after.clone(), &mut taken)?;
                } else {
                    set_aside = Some(lone);
                }
            }
            // cut at the window's end, or where the overlay's steps stopped short of it, whichever is
            // nearer; nowhere once both reach the partition's end
            let window_end = if window.ends { None } else { window.last.clone() };
            let (cut, at_window_end) = match (window_end, next.clone()) {
                (None, None) => (None, false),
                (Some(end), None) => (Some(end), true),
                (None, Some(stop)) => (Some(stop), false),
                (Some(end), Some(stop)) => {
                    if (keys.order)(key, &stop, &end)? == std::cmp::Ordering::Less {
                        (Some(stop), false)
                    } else {
                        (Some(end), true)
                    }
                }
            };
            let Some(chain) = window.chain.clone() else {
                break (cut, at_window_end, KeptFragments::default());
            };
            match self
                .window_fragments(key, &chain, after.as_ref(), cut.as_ref(), keys, page, draws.as_deref_mut(), pace.as_deref_mut())
                .await?
            {
                Fragments::Kept(kept) => break (cut, at_window_end, kept),
                Fragments::Shed(shed) => {
                    release(draws.as_deref_mut(), parts_held.saturating_add(window.drew));
                    return Ok(Split::Shed(shed));
                }
                // moved, or gone, under the page: read again as the map holds it now, still after every step
                Fragments::Moved(now) => {
                    moves += 1;
                    if moves >= SPLIT_MOVES {
                        return Err(ServerError::GlommioGeneric(format!(
                            "partition {key:016x} moved under its page more often than a page follows it"
                        )));
                    }
                    page.reprobed += 1;
                    chain_after = now;
                }
            }
        };
        read_bytes = read_bytes.saturating_add(kept.bytes);
        // a lone row set aside past the window leaves the page none of the overlay's own rows before the
        // cut, only its archive's, laid out under a part of no rows of its own (item 377)
        if set_aside.is_some() {
            parts.push(WalkPart {
                rows: None,
                overlay: true,
                after: after.clone(),
                last: None,
                drawn: 0,
            });
        }
        // nothing of the overlay past the cut is this page's, and what those parts held is given back
        if let Some(cut) = &cut {
            let dropped = clamp_parts(key, &mut parts, cut, keys)?;
            release(draws.as_deref_mut(), dropped);
            parts_held = parts_held.saturating_sub(dropped);
        }
        // how far into its records the next page starts: past the window cut at its end, or at the
        // first of its records the cut lies in, which the next page looks on from, since that record
        // holds rows on both sides of the position (Resolved #385)
        // truncation cannot happen: a partition is at most a few hundred records
        #[allow(clippy::cast_possible_truncation)]
        let hint = match &cut {
            Some(cut) if !at_window_end => {
                let mut hint = window.at as u32;
                for (place, record) in window.records.iter_mut().enumerate() {
                    // its span, by a look that keeps that it validated the record, so the fold
                    // over it validates nothing again (O173)
                    let span = (keys.span)(key, Look::record(record))?;
                    if past_of(key, keys.order, span.as_ref(), cut)? != Past::None {
                        hint = (window.first + place) as u32 | Position::SEARCHING;
                        break;
                    }
                }
                hint
            }
            _ => window.at as u32,
        };
        page.resident += 1;
        // the room the fold makes its pieces in, drawn beside what it folds before any is made: a
        // record's room and the fragments', since the fold gives each record's read back as it passes
        // it (O168), or a lone row's fragment's where the fragments' could never fit beside the reads
        // and the parts (item 481)
        let reads = window.drew.saturating_add(kept.drew);
        let fragment_needs = self.record_needs(kept.entries.iter());
        if let Some(draws) = draws.as_deref_mut() {
            let room = fold_room_over(window.entries.iter(), &kept.entries, self.archived.bound());
            let ahead = room.beside(reads.saturating_add(parts_held), draws.limit());
            if let Err(shed) = draws.cover_ahead(0, ahead).await {
                draws.release(reads.saturating_add(parts_held));
                return Ok(Split::Shed(shed));
            }
        }
        // the overlay's parts over the window and the fragments that meet it, folded a step at a time
        let archived = window.chain.clone().map(|chain| ChainRead {
            chain,
            base: std::mem::take(&mut window.records),
            fragments: kept.reads,
        });
        // the parts went with the fold, each given back as it passed it or kept as the piece a lone
        // row past a step is handed out as, and the pieces it made were drawn as it made them, so
        // what the fold holds of them is its room's to give back, shed or not (item 377)
        let room = FoldRoom::new(draws.as_deref_mut(), std::mem::take(&mut window.needs), fragment_needs, reads);
        let made = match (self.pieces)(key, parts, archived, steps, room).await? {
            Ok(made) => made,
            Err(shed) => return Ok(Split::Shed(shed)),
        };
        let position = cut.map(|sort| Position {
            sort,
            hint,
            stamp: window.stamp,
        });
        Ok(Split::Cut(made, position, read_bytes))
    }

    /// Hand out part of a sorted partition held in memory as its archive's records: the records
    /// past where the page before left it, each as it lies, until they hold what this page has
    /// left (F142)
    ///
    /// The position's hint is trusted only where the record before it ends at the position; else
    /// the record the position lies in is found from its sort key, and the rows before it folded out.
    ///
    /// Each record keeps that its load validated it, so no look the page takes at it validates it
    /// again, and the span a look learns of a record is kept for its cut
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `pieces` - Its records in sort order
    /// * `resume` - Where the page goes on inside it
    /// * `left` - The bytes the page has left
    /// * `keys` - How its table reads its sort keys
    /// * `page` - The page so far
    /// * `steps` - The page's steps
    /// * `draws` - A scan page's draws on its node's scan budget
    #[allow(clippy::too_many_arguments)]
    async fn split_shared(
        &mut self,
        key: u64,
        mut pieces: Vec<SharedRecord>,
        resume: Option<Position>,
        left: u64,
        keys: SortKeys,
        page: &mut WalkRows,
        steps: &mut Steps,
        draws: Option<&mut PageDraws>,
    ) -> Result<Split, ServerError> {
        let after = resume.as_ref().map(|position| &position.sort);
        let total = pieces.len();
        // the records before the hint lie at or before the position only if the last of them ends at it
        let trusted = match &resume {
            Some(position) if position.hint >= 1 && position.hint as usize <= total => {
                (keys.span)(key, Look::shared(&pieces[position.hint as usize - 1]))?
                    .is_some_and(|(_, last)| last.as_slice() == position.sort.as_slice())
            }
            _ => false,
        };
        let mut at = match (&resume, trusted) {
            (Some(position), true) => position.hint as usize,
            _ => 0,
        };
        let mut window: Vec<SharedRecord> = Vec::new();
        // the span of the window's last record, once a look learned it, which a cut after it takes
        let mut last_span: Option<Span> = None;
        let mut window_bytes = 0u64;
        let mut straddles = false;
        let mut last = None;
        for piece in pieces.split_off(at) {
            // the page has what it has left: cut after the last record taken, where a cursor can say so
            if window_bytes >= left {
                if let Some(taken) = window.last() {
                    let sort = cut_after(key, keys.span, Look::shared(taken), &mut last_span)?
                        .filter(|sort| Position::fits(sort.len()));
                    if sort.is_some() {
                        last = sort;
                        break;
                    }
                }
            }
            // found from the sort key alone: a record wholly at or before the position is passed over
            let mut looked = None;
            if !trusted && window.is_empty() {
                if let Some(after) = after {
                    let span = (keys.span)(key, Look::shared(&piece))?;
                    match past_of(key, keys.order, span.as_ref(), after)? {
                        Past::None => {
                            at += 1;
                            steps.take(piece.len()).await;
                            continue;
                        }
                        Past::Some => straddles = true,
                        Past::All => {}
                    }
                    looked = Some(span);
                }
            }
            window_bytes = window_bytes.saturating_add(piece.len() as u64);
            window.push(piece);
            last_span = looked;
            at += 1;
        }
        if window.is_empty() {
            return Ok(Split::Cut(None, None, 0));
        }
        page.resident += 1;
        // the copies the page hands out, drawn before they are made
        if let Some(draws) = draws {
            if let Err(shed) = draws.cover(window_bytes).await {
                return Ok(Split::Shed(shed));
            }
        }
        let walked = if straddles {
            // the rows at or before the position folded out of the record it lies in
            let parts = window
                .iter()
                .map(|piece| WalkPart {
                    rows: Some(StepCopy::from(aligned(piece))),
                    overlay: false,
                    after: after.cloned(),
                    last: None,
                    // the copies drawn above, which the fold's room never gives back
                    drawn: 0,
                })
                .collect();
            // the copies drawn above, so the fold's room draws nothing
            match (self.pieces)(key, parts, None, steps, FoldRoom::unbudgeted()).await? {
                Ok(made) => made,
                Err(shed) => return Ok(Split::Shed(shed)),
            }
        } else {
            match self.fold_apart(key, window, steps, None).await? {
                Ok(walked) => walked,
                Err(shed) => return Ok(Split::Shed(shed)),
            }
        };
        // truncation cannot happen: a partition is at most a few hundred records
        #[allow(clippy::cast_possible_truncation)]
        let cut = last.filter(|_| at < total).map(|sort| Position {
            sort,
            hint: at as u32,
            stamp: 0,
        });
        Ok(Split::Cut(walked, cut, 0))
    }

    /// Read a window of a sorted partition's archived records for a page that hands it out part way:
    /// the records past where the page before left it, one at a time, until they hold what this page
    /// has left, each drawn before it is read and paced as a read alone is (F142)
    ///
    /// A position taken from this archive names the record to read next, and nothing before it is
    /// read. One taken from another, which a merge has since rewritten, is found from its sort key:
    /// the records are read from the first, each wholly at or before the position passed over, and a
    /// search that reads what the page has left ends the page where it got to (Resolved #385).
    ///
    /// Returns the window, an empty one that reaches the partition's end where it has no archive now,
    /// where the map says its archive moved, or what the page comes to without one: where its search
    /// got to, or what the budget shed.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Where its records are, none for a partition with no archive
    /// * `resume` - Where the page goes on inside it
    /// * `left` - The bytes the page has left
    /// * `keys` - How its table reads its sort keys
    /// * `page` - The page so far
    /// * `steps` - The page's steps
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn read_window(
        &self,
        key: u64,
        chain: Option<ChainEntry>,
        resume: Option<&Position>,
        left: u64,
        keys: SortKeys,
        page: &mut WalkRows,
        steps: &mut Steps,
        mut draws: Option<&mut PageDraws>,
        mut pace: Option<&mut PagePace>,
    ) -> Result<WindowRead, ServerError> {
        // nothing is archived without a map, and a partition with no chain has nothing in one
        let (Some(map), Some(chain)) = (self.archived.inner.as_ref().map(|(map, _)| map.clone()), chain) else {
            return Ok(WindowRead::Window(Window::empty()));
        };
        let after = resume.map(|position| &position.sort);
        let records: Vec<ArchiveEntry> = chain.base_records().copied().collect();
        let stamp = chain_stamp(&chain);
        // the hint names a record of this archive, or of none
        let hinted = resume.map_or(0, |position| (position.hint & !Position::SEARCHING) as usize);
        let trusted = resume.is_some_and(|position| position.stamp == stamp && hinted <= records.len());
        // a hint a page left while it still looked for the position is where to look on from,
        // never the record after the position
        let found = trusted && resume.is_some_and(|position| position.hint & Position::SEARCHING == 0);
        let mut at = if trusted { hinted } else { 0 };
        // the bytes of the records passed over looking for the position
        let mut passed_over = 0u64;
        let mut window: Vec<RecordBytes> = Vec::new();
        // the span of the window's last record, once a look learned it, which a cut after it takes; the
        // look kept that it validated the record, so nothing after validates it again (O173)
        let mut last_span: Option<Span> = None;
        // where each record of the window lies and what its read holds of the page, which a fold
        // over them gives back as it passes each (O168)
        let (mut window_entries, mut window_needs): (Vec<ArchiveEntry>, Vec<u64>) = (Vec::new(), Vec::new());
        let (mut window_bytes, mut drew) = (0u64, 0u64);
        let mut straddles = false;
        let mut last = None;
        let mut shed = None;
        while at < records.len() {
            // the page has what it has left: cut after the last record taken, where a cursor can say so
            if window_bytes >= left {
                if let Some(taken) = window.last_mut() {
                    let sort = cut_after(key, keys.span, Look::record(taken), &mut last_span)?
                        .filter(|sort| Position::fits(sort.len()));
                    if sort.is_some() {
                        last = sort;
                        break;
                    }
                }
            }
            // the record's buffer drawn before it is read (F118)
            let entry = records[at];
            let need = record_need(&map, &entry);
            if let Some(draws) = draws.as_deref_mut() {
                if let Err(refused) = draws.cover(need).await {
                    shed = Some(refused);
                    break;
                }
            }
            let mut read = match self.read_one(&map, &entry, page, pace.as_deref_mut()).await {
                Ok(read) => read,
                // its archive is gone: moved by a pass, pruned, or lost
                Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, path })) => {
                    release(draws.as_deref_mut(), drew.saturating_add(need));
                    return match map.chain_of(key).await? {
                        None => Ok(WindowRead::Window(Window::empty())),
                        Some(now) if now == chain => Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, path })),
                        Some(now) => {
                            page.reprobed += 1;
                            Ok(WindowRead::Moved(now))
                        }
                    };
                }
                Err(error) => return Err(error),
            };
            // found from the sort key alone: a record wholly at or before the position is passed over,
            // its span learned by the one look it gets
            let mut looked = None;
            if !found && window.is_empty() {
                if let Some(after) = after {
                    let span = (keys.span)(key, Look::record(&mut read))?;
                    match past_of(key, keys.order, span.as_ref(), after)? {
                        Past::None => {
                            release(draws.as_deref_mut(), need);
                            steps.take(read.len()).await;
                            at += 1;
                            passed_over = passed_over.saturating_add(read.len() as u64);
                            // the search is the page's work as any read is: once it has read what the
                            // page has left, the page ends where the search got to, and the next page
                            // looks on from there (Resolved #385)
                            if passed_over >= left && at < records.len() {
                                page.passed = page.passed.saturating_add(passed_over);
                                // truncation cannot happen: a partition is at most a few hundred records
                                #[allow(clippy::cast_possible_truncation)]
                                let searching = Position {
                                    sort: after.clone(),
                                    hint: at as u32 | Position::SEARCHING,
                                    stamp,
                                };
                                return Ok(WindowRead::Done(Split::Cut(None, Some(searching), passed_over)));
                            }
                            continue;
                        }
                        Past::Some => straddles = true,
                        Past::All => {}
                    }
                    looked = Some(span);
                }
            }
            window_bytes = window_bytes.saturating_add(read.len() as u64);
            drew = drew.saturating_add(need);
            window.push(read);
            last_span = looked;
            window_entries.push(entry);
            window_needs.push(need);
            at += 1;
        }
        // a draw that found no room cuts the partition at what was read, or sheds a page that read none
        if let Some(refused) = shed {
            let sort = match window.last_mut() {
                Some(taken) => cut_after(key, keys.span, Look::record(taken), &mut last_span)?
                    .filter(|sort| Position::fits(sort.len())),
                None => None,
            };
            if sort.is_none() {
                release(draws.as_deref_mut(), drew);
                return Ok(WindowRead::Done(Split::Shed(refused)));
            }
            last = sort;
        }
        let first = at - window.len();
        let ends = at >= records.len();
        Ok(WindowRead::Window(Window {
            chain: Some(chain),
            stamp,
            records: window,
            entries: window_entries,
            needs: window_needs,
            bytes: window_bytes,
            drew,
            first,
            at,
            straddles,
            last: last.filter(|_| !ends),
            ends,
        }))
    }

    /// Read a window of a sorted partition's archived records, following its archive to where a
    /// pass moved it a few moves at most (F142)
    ///
    /// Returns the window, or what the page comes to without one.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Where its records are, none for a partition with no archive
    /// * `resume` - Where the page goes on inside it
    /// * `left` - The bytes the page has left
    /// * `keys` - How its table reads its sort keys
    /// * `page` - The page so far
    /// * `steps` - The page's steps
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    #[allow(clippy::too_many_arguments)]
    async fn window_following(
        &self,
        key: u64,
        mut chain: Option<ChainEntry>,
        resume: Option<&Position>,
        left: u64,
        keys: SortKeys,
        page: &mut WalkRows,
        steps: &mut Steps,
        mut draws: Option<&mut PageDraws>,
        mut pace: Option<&mut PagePace>,
    ) -> Result<Result<Window, Split>, ServerError> {
        // where the chain says first, then where the map says it moved
        for _ in 0..SPLIT_MOVES {
            match self
                .read_window(key, chain.take(), resume, left, keys, page, steps, draws.as_deref_mut(), pace.as_deref_mut())
                .await?
            {
                WindowRead::Window(window) => return Ok(Ok(window)),
                WindowRead::Done(split) => return Ok(Err(split)),
                WindowRead::Moved(now) => chain = Some(now),
            }
        }
        Err(ServerError::GlommioGeneric(format!(
            "partition {key:016x} moved under its page more often than a page follows it"
        )))
    }

    /// Read the fragments over a sorted partition that may hold a row of a page's window, which
    /// starts after `after` and ends at `cut`: every fragment, unless its span is known and lies
    /// wholly outside the window, each drawn and paced as a read alone is, its span learned as it is
    /// read and kept on the archive map by where it lies, and kept for the fold only if it meets the
    /// window
    /// ([O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
    ///
    /// A fragment lies over every record of its partition, so a page that knew nothing of where its
    /// rows lie read each one again for every page of the partition.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Where its records are
    /// * `after` - The sort key the window starts after, none for the partition's first row
    /// * `cut` - The sort key the window ends at, none for the partition's end
    /// * `keys` - How its table reads its sort keys
    /// * `page` - The page so far
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    #[allow(clippy::too_many_arguments)]
    async fn window_fragments(
        &self,
        key: u64,
        chain: &ChainEntry,
        after: Option<&AlignedVec>,
        cut: Option<&AlignedVec>,
        keys: SortKeys,
        page: &mut WalkRows,
        mut draws: Option<&mut PageDraws>,
        mut pace: Option<&mut PagePace>,
    ) -> Result<Fragments, ServerError> {
        let mut kept = KeptFragments::default();
        // nothing is archived without a map
        let Some(map) = self.archived.inner.as_ref().map(|(map, _)| map.clone()) else {
            return Ok(Fragments::Kept(kept));
        };
        for fragment in &chain.fragments {
            // a fragment whose span an earlier page learned, wholly outside this window, is not read
            if let Some(span) = map.fragment_span(fragment) {
                if !span_meets(key, keys.order, &span.first, &span.last, after, cut)? {
                    continue;
                }
            }
            // its buffer drawn before it is read (F118)
            let need = record_need(&map, fragment);
            if let Some(draws) = draws.as_deref_mut() {
                if let Err(refused) = draws.cover(need).await {
                    draws.release(kept.drew);
                    return Ok(Fragments::Shed(refused));
                }
            }
            let mut read = match self.read_one(&map, fragment, page, pace.as_deref_mut()).await {
                Ok(read) => read,
                // moved under the page: read again where the map says it is now
                Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, path })) => {
                    release(draws.as_deref_mut(), kept.drew.saturating_add(need));
                    return match map.chain_of(key).await? {
                        None => Ok(Fragments::Moved(None)),
                        Some(now) if now == *chain => {
                            Err(ServerError::Shoal(ShoalError::ArchiveMissing { archive, path }))
                        }
                        Some(now) => Ok(Fragments::Moved(Some(now))),
                    };
                }
                Err(error) => return Err(error),
            };
            kept.bytes = kept.bytes.saturating_add(read.len() as u64);
            // its span, kept by where it lies, so a later page reads it only where it meets that page's
            // window; a fragment of no row lays nothing over any
            // the one look it gets before the fold, which keeps that it validated it (O173)
            let meets = match (keys.span)(key, Look::record(&mut read))? {
                Some((first, last)) => {
                    let meets = span_meets(key, keys.order, &first, &last, after, cut)?;
                    map.remember_fragment_span(fragment, first, last);
                    meets
                }
                None => false,
            };
            if meets {
                kept.drew = kept.drew.saturating_add(need);
                kept.reads.push(read);
                kept.entries.push(*fragment);
            } else {
                release(draws.as_deref_mut(), need);
            }
        }
        Ok(Fragments::Kept(kept))
    }

    /// Hand out part of a sorted partition from its archive: a window of its records past where the
    /// page before left it, read one at a time until they hold what this page has left, each handed
    /// out where its read put it, or folded under the fragments that meet the window (F142, O172)
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Where its records are
    /// * `resume` - Where the page goes on inside it
    /// * `left` - The bytes the page has left
    /// * `keys` - How its table reads its sort keys
    /// * `page` - The page so far
    /// * `steps` - The page's steps
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `pace` - A scan page's pace through its device
    #[allow(clippy::too_many_arguments)]
    async fn split_archived(
        &mut self,
        key: u64,
        chain: ChainEntry,
        resume: Option<Position>,
        left: u64,
        keys: SortKeys,
        page: &mut WalkRows,
        steps: &mut Steps,
        mut draws: Option<&mut PageDraws>,
        mut pace: Option<&mut PagePace>,
    ) -> Result<Split, ServerError> {
        let after = resume.as_ref().map(|position| position.sort.clone());
        // where the page's view says first, then where the map says a fragment moved
        let mut chain = Some(chain);
        for _ in 0..SPLIT_MOVES {
            let window = match self
                .window_following(key, chain.take(), resume.as_ref(), left, keys, page, steps, draws.as_deref_mut(), pace.as_deref_mut())
                .await?
            {
                Ok(window) => window,
                Err(split) => return Ok(split),
            };
            // gone since the page's view: nothing of it is left to hand out
            let Some(read_chain) = window.chain.clone() else {
                return Ok(Split::Cut(None, None, 0));
            };
            // the window ends at its last record's last key, unless it reaches the partition's end
            let cut = if window.ends { None } else { window.last.clone() };
            // and only the fragments that meet it are read and folded over it
            let kept = match self
                .window_fragments(key, &read_chain, after.as_ref(), cut.as_ref(), keys, page, draws.as_deref_mut(), pace.as_deref_mut())
                .await?
            {
                Fragments::Kept(kept) => kept,
                Fragments::Shed(refused) => {
                    release(draws.as_deref_mut(), window.drew);
                    return Ok(Split::Shed(refused));
                }
                Fragments::Moved(None) => {
                    release(draws.as_deref_mut(), window.drew);
                    return Ok(Split::Cut(None, None, 0));
                }
                Fragments::Moved(Some(now)) => {
                    release(draws.as_deref_mut(), window.drew);
                    page.reprobed += 1;
                    chain = Some(now);
                    continue;
                }
            };
            let read_bytes = window.bytes.saturating_add(kept.bytes);
            // nothing past the position, from its records or its fragments
            if window.records.is_empty() && kept.reads.is_empty() {
                return Ok(Split::Cut(None, None, read_bytes));
            }
            page.archived += 1;
            // the cut validated the window's last record in this poll, and the look at its records that
            // follows is about as long, so a scan's page takes a step between them that reads its clock:
            // past its budget the poll ends after the cut, and a get waiting on the rings is let in
            // before the look
            // ([O223](../../../../docs/src/appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll))
            steps.between().await;
            // fragments that meet the window, and a record the position lies in, which holds rows before
            // it, are folded a step at a time into pieces of the page's own; anything else is handed out
            // as it lies
            let walked = if !kept.reads.is_empty() || window.straddles {
                // the room the fold makes its pieces in, drawn beside what it folds before any is made: a
                // record's room and the fragments', never a copy of the window, since the fold gives each
                // record's read back once it has read past it (O168), or a lone row's fragment's where the
                // fragments' could never fit beside the reads (item 481)
                let reads = window.drew.saturating_add(kept.drew);
                let fragment_needs = self.record_needs(kept.entries.iter());
                if let Some(draws) = draws.as_deref_mut() {
                    let room = fold_room_over(window.entries.iter(), &kept.entries, self.archived.bound());
                    if let Err(refused) = draws.cover_ahead(0, room.beside(reads, draws.limit())).await {
                        draws.release(reads);
                        return Ok(Split::Shed(refused));
                    }
                }
                let part = WalkPart {
                    rows: None,
                    overlay: true,
                    after: after.clone(),
                    // nothing past the window's last record is this page's, a fragment's rows included
                    last: cut.clone(),
                    drawn: 0,
                };
                let read = ChainRead {
                    chain: read_chain,
                    base: window.records,
                    fragments: kept.reads,
                };
                // the records' reads given back as the fold passes them, and its pieces drawn as it
                // makes them, so nothing is held for a partition no row of which lived
                let room = FoldRoom::new(draws.as_deref_mut(), window.needs, fragment_needs, reads);
                match (self.pieces)(key, vec![part], Some(read), steps, room).await? {
                    Ok(made) => made,
                    Err(refused) => return Ok(Split::Shed(refused)),
                }
            } else {
                match self.fold_apart(key, window.records, steps, draws.as_deref_mut()).await? {
                    Ok(walked) => walked,
                    Err(refused) => return Ok(Split::Shed(refused)),
                }
            };
            // truncation cannot happen: a partition is at most a few hundred records
            #[allow(clippy::cast_possible_truncation)]
            let position = cut.map(|sort| Position {
                sort,
                hint: window.at as u32,
                stamp: window.stamp,
            });
            return Ok(Split::Cut(walked, position, read_bytes));
        }
        Err(ServerError::GlommioGeneric(format!(
            "partition {key:016x} moved under its page more often than a page follows it"
        )))
    }

    /// Read one record of a partition a page hands out part way, paced and in its place among its
    /// device's scan reads as a read the merge makes alone is (F128)
    ///
    /// # Arguments
    ///
    /// * `map` - The record's archive map
    /// * `entry` - Where the record is
    /// * `page` - The page, whose count of reads this keeps
    /// * `pace` - A scan page's pace through its device
    async fn read_one(
        &self,
        map: &ArchiveMap,
        entry: &ArchiveEntry,
        page: &mut WalkRows,
        pace: Option<&mut PagePace>,
    ) -> Result<RecordBytes, ServerError> {
        // what it takes of its device, the whole blocks it reads (item 449)
        let bytes = record_device_bytes(entry, map.read_alignment());
        // a page given up while it waited for its device reads nothing (item 355)
        if let Some(pace) = pace {
            if !pace.take(bytes).await {
                return Err(given_up());
            }
        }
        let _place = match &self.device {
            Some(device) => match device.read_at(bytes, self.watch.as_deref(), self.read_at).await {
                Some(place) => Some(place),
                None => return Err(given_up()),
            },
            None => None,
        };
        page.reads += 1;
        map.read_record_shared(entry).await
    }

    /// A scan page's pace for its reads of its archive map, where the map lies on another device than its
    /// archives: the maps' device's, counting the page's progress where its own pace does; none where both lie on
    /// one device, or the node paces nothing there
    /// ([item 445](../../../../docs/src/appendix/resolved/scan-map-reads-paced-by-their-device.md))
    ///
    /// # Arguments
    ///
    /// * `pace` - The page's pace through its archives' device
    fn map_pace_beside(&self, pace: &PagePace) -> Option<PagePace> {
        // the device the map lies on, by its number, against the one the page's records are read from
        let maps = self.archived.inner.as_ref()?.0.maps_pace()?.clone();
        // at the page's level, so a Standard or Critical page's map reads are never paced as Bulk's
        // ([Resolved #519](../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
        (maps.device() != pace.device().device()).then(|| PagePace::reporting(maps, pace.watch()).at(pace.read_at()))
    }

    /// The read alignment of the page's archive map, whose whole blocks a read of it takes of its device (item 449)
    fn read_alignment(&self) -> u64 {
        // the map's, or a byte's for a page that has none and reads nothing
        self.archived.inner.as_ref().map_or(1, |(map, _)| map.read_alignment())
    }

    /// How long the page's reads of its map waited for a device of their own, which its records' device's
    /// waits are summed with: none where its map shares its archives' device (item 445)
    fn map_waited(&self) -> Duration {
        // the map's own pace's waits, if it has one
        self.map_pace.as_ref().map_or(Duration::ZERO, PagePace::waited)
    }

    /// A partition's read as the merge hands it out: a record its page kept at the place its view names,
    /// taken from its walk's store only now, past the merge's judgement of whether it fits, so a walk
    /// that ends first leaves it kept; one the store no longer holds is read as any unread partition is
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// # Arguments
    ///
    /// * `chain` - Where the walk's view says its records are
    /// * `state` - Where its read stands
    fn resolve_kept(&mut self, chain: Option<&ChainEntry>, state: ReadState) -> ReadState {
        // any other read stands as it is, and one taken is counted by the walk's store
        if !matches!(state, ReadState::Kept) {
            return state;
        }
        match chain.and_then(|chain| self.reads.take_kept(&chain.base)) {
            Some(record) => ReadState::Record(Ok(record)),
            None => ReadState::Unplanned,
        }
    }

    /// Where a scan's page that its device has held back past its bound ends, once it has covered
    /// a key and no read a wave paid for is still ahead of its merge: at the last key it covered,
    /// handed out or found to hold no live row (F128, item 371)
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    /// * `pace` - A scan page's pace through its device, none for a page nothing paces
    fn paced_out(&self, page: &WalkRows, pace: Option<&PagePace>) -> Option<u64> {
        // the merge's waits and its readers' together, and a wave's reads handed out first
        let pace = pace?;
        let last = page.covered?;
        let waited = pace.waited() + self.map_waited() + self.reads.paced() >= PACED_BOUND;
        (waited && !self.reads.holds_reads()).then_some(last)
    }

    /// The page as it ends: where its next page starts, what it drew, and what its reads came to
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    /// * `next` - Where its next page starts, or none once the range is walked
    /// * `draws` - A scan page's draws on its node's scan budget, which move into the page
    /// * `pace` - A scan page's pace through its device
    fn ended(
        &mut self,
        mut page: WalkRows,
        next: Option<u64>,
        mut draws: Option<PageDraws>,
        pace: Option<&PagePace>,
    ) -> WalkRows {
        // the records its page kept that it left, and those its waves read on, the answers already in
        // among them, go back to its page, and what its readers let go it holds no longer (O191)
        (page.store, page.read_on, page.kept, page.kept_dropped) = self.reads.ended();
        if let Some(draws) = draws.as_mut() {
            draws.release(self.reads.take_freed());
        }
        // the permits drop with the page's bytes (F118), and its readers' reads and waits are its own
        page.next = next;
        page.held = draws.as_ref().map_or(0, |draws| draws.held);
        page.drawn = draws.map(|draws| draws.permits).unwrap_or_default();
        page.paced = pace.map_or_else(Default::default, PagePace::waited) + self.map_waited() + self.reads.paced();
        page.reads += self.reads.issued();
        // and what its readers spent on their own cpu (F157), and how long their polls held it (item 375)
        page.reader_holds = self.reads.holds();
        // and what its view read of its map (item 392)
        (page.map_reads, page.map_bytes, page.map_cached) = self.archived.map_reads();
        page
    }

    /// The page as a draw on its budget left it: short at the last key it covered, or refused if
    /// it covered none (F118)
    ///
    /// A page that covered a key ends short there whatever shed it, even a draw past the whole
    /// budget: its next page starts at the partition that did not fit, alone, and is refused by
    /// that partition's key if it never fits on its own (item 370).
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    /// * `key` - The partition whose draw was shed
    /// * `shed` - What the budget shed
    /// * `draws` - The page's draws on its node's scan budget
    /// * `pace` - The page's pace through its device
    ///
    /// # Errors
    ///
    /// The budget's refusal, naming the partition, for a page that covered no key.
    fn short(
        &mut self,
        page: WalkRows,
        key: u64,
        shed: &Shed,
        draws: Option<PageDraws>,
        pace: Option<&PagePace>,
    ) -> Result<WalkRows, ServerError> {
        // a page that covered no key has nothing to end at, and is refused
        let Some(covered) = page.covered else {
            return Err(ServerError::Shoal(ShoalError::ScanBudget {
                needed: shed.needed,
                limit: shed.limit,
                key,
            }));
        };
        // one that covered some ends short where it stands, its next page going on from them
        Ok(self.ended(page, Some(covered), draws, pace))
    }

    /// An archived partition's records for this page: as the page's reader read them, or read now
    ///
    /// A record a run read and refused is refused here with the error a read of it alone
    /// answers, as the merge reaches it; a partition the reader did not read is read now, a record
    /// at a time, each verified apart and none folded
    /// ([F133](../../../../docs/src/features/bounded-records.md)).
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Where the page's view says its records are
    /// * `state` - Where its read stands
    /// * `page` - The page, whose counts this keeps
    async fn archived_partition(
        &self,
        key: u64,
        chain: &ChainEntry,
        state: ReadState,
        page: &mut WalkRows,
    ) -> Result<Option<ChainRead<RecordBytes>>, ServerError> {
        match state {
            // a record a run read, verified as a read of it alone is
            ReadState::Record(Ok(read)) => Ok(Some(ChainRead {
                chain: chain.clone(),
                base: vec![read],
                fragments: Vec::new(),
            })),
            // a fields record a run could not read, lost or failing its checksum, is read alone,
            // which reads its whole record instead: never a partition missing from the page (F155)
            ReadState::Record(Err(ServerError::Shoal(ShoalError::CorruptArchive { .. } | ShoalError::ArchiveMissing { .. })))
                if self.archived.reads_fields() =>
            {
                self.read(key, chain, page).await
            }
            ReadState::Record(Err(error)) => Err(error),
            // a chain the reader read alone, followed if it had moved
            ReadState::Chain(read) => {
                let (read, reprobed) = read?;
                if reprobed {
                    page.reprobed += 1;
                }
                Ok(read)
            }
            // a driver's page's partition, or one a run could not read whole, read now; and one its
            // entry counted, which the merge hands out by its rows and never brings here, is read as
            // any other would be rather than counted short (O185), as is one kept and never taken, which
            // the merge takes before it comes here (O191)
            ReadState::Unplanned | ReadState::Planned | ReadState::Alone | ReadState::Counted { .. } | ReadState::Kept => {
                self.read(key, chain, page).await
            }
        }
    }

    /// Read an archived partition's records for this page, counting a record that had moved
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Where the page's view says its records are
    /// * `page` - The page, whose counts of reads and moved records this keeps
    async fn read(
        &self,
        key: u64,
        chain: &ChainEntry,
        page: &mut WalkRows,
    ) -> Result<Option<ChainRead<RecordBytes>>, ServerError> {
        // a scan page's read holds its place among its device's scan reads in flight (F128), and a
        // page given up while it waited for one reads nothing (item 355)
        let _place = match &self.device {
            Some(device) => match device
                .read_at(chain_device_bytes(chain, self.read_alignment()), self.watch.as_deref(), self.read_at)
                .await
            {
                Some(place) => Some(place),
                None => return Err(given_up()),
            },
            None => None,
        };
        // read where the view says, or where the map says now, a chain's records a read each
        let (read, reprobed) = self.archived.read(key, chain).await?;
        page.reads += chain.records().count() as u64;
        if reprobed {
            page.reprobed += 1;
        }
        Ok(read)
    }

    /// Read an archived partition for this page as one whole partition, its records folded
    ///
    /// What an overlay a captured page holds is merged over: a captured page, a backup's, copies
    /// the partition whole on the loop already.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `chain` - Where the page's view says its records are
    /// * `page` - The page, whose counts this keeps
    async fn read_whole(
        &self,
        key: u64,
        chain: &ChainEntry,
        page: &mut WalkRows,
    ) -> Result<Option<RecordBytes>, ServerError> {
        // every record, then one partition of them
        match self.read(key, chain, page).await? {
            Some(read) => Ok(Some(self.archived.join(read)?)),
            None => Ok(None),
        }
    }

    /// Fold a partition's records apart, one record a step, into the pieces a page hands out
    ///
    /// Each record is validated and its live rows counted by the table's fold alone, and the page's
    /// steps take its bytes before the next, so no fold holds the loop for more than one record
    /// ([F133](../../../../docs/src/features/bounded-records.md),
    /// [item 373](../../../../docs/src/appendix/resolved/whole-record-holds.md)). A record an earlier
    /// look validated, or a resident one its load did, is read where it lies with no validation, and
    /// one the fold validates keeps that it was, so the record handed out as it lies is validated by
    /// nothing after
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)). A record whose every
    /// row is live is handed out as it lies, never copied
    /// ([F134](../../../../docs/src/features/walked-records-uncopied.md)); one holding a tombstone is
    /// handed out as a copy of its live rows, drawn first where its kind says so; and a record with
    /// no live row hands out nothing.
    ///
    /// Returns the live rows, every piece and each piece's live rows, or nothing if no row lived, or
    /// what the budget shed.
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `records` - Its records in sort order, each a whole partition of the rows after the last
    /// * `steps` - The page's steps, which take each record's bytes as it is folded
    /// * `draws` - A scan page's draws on its node's scan budget, none for a driver's page or for
    ///   records whose copies were drawn already
    async fn fold_apart<B: HandOut>(
        &self,
        key: u64,
        records: Vec<B>,
        steps: &mut Steps,
        mut draws: Option<&mut PageDraws>,
    ) -> Result<Result<Option<Walked>, Shed>, ServerError> {
        let mut rows = 0u32;
        let mut pieces = Vec::with_capacity(records.len());
        let mut piece_rows = Vec::with_capacity(records.len());
        for record in records {
            // one record validated, unless a look kept that it was, and its live rows counted, then
            // handed out or let go before the step is taken
            let len = record.len();
            match self.fold_piece(key, record, draws.as_deref_mut()).await? {
                Ok(Some((live, bytes))) => {
                    rows = rows.saturating_add(live);
                    pieces.push(bytes);
                    piece_rows.push(live);
                }
                Ok(None) => {}
                Err(shed) => return Ok(Err(shed)),
            }
            // the record's work counted into a step, which a scan's page yields at (F117)
            steps.take(len).await;
        }
        // a partition of one piece is handed out whole, as one was before pieces
        if pieces.is_empty() {
            return Ok(Ok(None));
        }
        if pieces.len() == 1 {
            piece_rows.clear();
        }
        Ok(Ok(Some((rows, pieces, piece_rows))))
    }

    /// Fold one record of a partition into the piece a page hands out of it: the record as it lies when
    /// every row of it lives, its live rows copied out once the page has drawn the copy when a tombstone
    /// lies among them, or nothing when none lives
    /// ([F134](../../../../docs/src/features/walked-records-uncopied.md),
    /// [O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `record` - The record
    /// * `draws` - A scan page's draws on its node's scan budget, none for a driver's page or for a
    ///   record whose copy was drawn already
    ///
    /// # Errors
    ///
    /// Fails if the record does not validate or its fold fails.
    async fn fold_piece<B: HandOut>(
        &self,
        key: u64,
        mut record: B,
        draws: Option<&mut PageDraws>,
    ) -> Result<Result<Option<(u32, RecordBytes)>, Shed>, ServerError> {
        // the record validated, unless a look kept that it was, and its live rows counted, as the look's
        // part of a long poll a test records (item 471)
        enter_poll_part(PollPart::Look);
        match (self.fold)(key, Some(record.look()), None)? {
            // every row live: the record as it lies
            Some(Folded::AsItLies(live)) => Ok(Ok(Some((live, record.handed_out())))),
            // a tombstone among its rows, which no merge writes: its live rows copied out once the page
            // has drawn the copy, which is never larger than the record
            Some(Folded::Strip) => {
                // the strip's part of a long poll a test records (item 471)
                enter_poll_part(PollPart::Strip);
                if B::COPY_DRAWN_AT_FOLD {
                    if let Some(draws) = draws {
                        if let Err(shed) = draws.cover(record.len() as u64).await {
                            return Ok(Err(shed));
                        }
                    }
                }
                made_by((self.fold)(key, None, Some(&record))?, key).map(Ok)
            }
            // what a fold made, which it never makes of an archived record alone
            Some(Folded::Made(live, bytes)) => Ok(Ok(Some((live, RecordBytes::from(bytes))))),
            // no live row
            None => Ok(Ok(None)),
        }
    }

    /// Fold an archived partition's records into the pieces a page hands out: its records apart,
    /// each as it lies, when nothing lies over them, and its fragments folded over its base and
    /// pieces a step of the scan queue at a time when something does
    /// ([F133](../../../../docs/src/features/bounded-records.md),
    /// [F134](../../../../docs/src/features/walked-records-uncopied.md))
    ///
    /// # Arguments
    ///
    /// * `key` - The partition's key
    /// * `read` - Its records, each verified
    /// * `steps` - The page's steps
    /// * `draws` - A scan page's draws on its node's scan budget
    /// * `reads` - What the page counts held for the records' reads, which a fold over fragments
    ///   gives back a record at a time as it passes each (O168)
    async fn fold_records(
        &self,
        key: u64,
        read: ChainRead<RecordBytes>,
        steps: &mut Steps,
        draws: Option<&mut PageDraws>,
        reads: u64,
    ) -> Result<Result<Option<Walked>, Shed>, ServerError> {
        // a base and its pieces with no fragment are handed out a record at a time
        if read.fragments.is_empty() {
            return self.fold_apart(key, read.base, steps, draws).await;
        }
        // fragments lie over every record, so the whole of it is laid out a step at a time, as
        // the rest of a planned partition whose resident copy is gone is (F127)
        let part = WalkPart {
            rows: None,
            overlay: true,
            after: None,
            last: None,
            drawn: 0,
        };
        // each record of its base given back once the fold has read past it, and each piece drawn as
        // it is made (O168)
        let room = FoldRoom::new(
            draws,
            self.record_needs(read.chain.base_records()),
            self.record_needs(read.chain.fragments.iter()),
            reads,
        );
        // its fragments folded over its base, for a test that records a long poll's parts (item 471)
        enter_poll_part(PollPart::Fold);
        let folded = (self.pieces)(key, vec![part], Some(read), steps, room).await?;
        Ok(folded)
    }

    /// The room a fold of new rows over an archived partition makes its pieces in beside its reads: a
    /// record of its base no larger than its table's record bound and every fragment, and a step's
    /// slack, since the fold gives each record back as it passes it (O168) and hands a record past the
    /// bound, a lone row, out where it lies
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md)); its most
    /// and its least, the least leaving out every fragment of a step's bytes or more as a lone row's
    /// ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md))
    ///
    /// # Arguments
    ///
    /// * `chain` - Where its records are
    fn fold_room_under(&self, chain: &ChainEntry) -> FoldAhead {
        // an overlay is folded over every record, whether fragments lie over them or not
        fold_room_over(chain.base_records(), &chain.fragments, self.archived.bound())
    }

    /// What each record a read of them alone holds of its page, in their order: a record's heap
    /// buffer and the copy of one that lies off a sixteen byte boundary, which a fold gives back as it
    /// passes each (F134, O168)
    ///
    /// # Arguments
    ///
    /// * `records` - Where the records are
    fn record_needs<'e>(&self, records: impl Iterator<Item = &'e ArchiveEntry>) -> Vec<u64> {
        // an engine that stores nothing read nothing
        match &self.archived.inner {
            Some((map, _)) => records.map(|entry| record_need(map, entry)).collect(),
            None => Vec::new(),
        }
    }

    /// The bytes of the heap buffers a read of a chain alone fills, a record a read, and the copy of
    /// any record that lies off a sixteen byte boundary, which a page draws before it reads them
    /// ([F134](../../../../docs/src/features/walked-records-uncopied.md))
    ///
    /// # Arguments
    ///
    /// * `chain` - The chain's records
    pub(super) fn read_need(&self, chain: &ChainEntry) -> u64 {
        // an engine that stores nothing reads nothing
        match &self.archived.inner {
            Some((map, _)) => chain_need(map, chain),
            None => 0,
        }
    }
}

/// The bytes a read of a chain alone holds, a record a read: each record's heap buffer and the copy
/// of any that lies off a sixteen byte boundary (F134)
///
/// # Arguments
///
/// * `map` - The chain's archive map
/// * `chain` - The chain's records
pub(super) fn chain_need(map: &ArchiveMap, chain: &ChainEntry) -> u64 {
    // the base, every piece and every fragment
    chain.records().map(|entry| record_need(map, entry)).sum()
}

/// The bytes a read of one record alone holds: the heap buffer it fills, aligned out to its map's
/// read alignment, and its copy if it lies off a sixteen byte boundary (F134)
///
/// # Arguments
///
/// * `map` - The record's archive map
/// * `entry` - Where the record is
pub(super) fn record_need(map: &ArchiveMap, entry: &ArchiveEntry) -> u64 {
    // its checksum and its payload, in whole blocks
    let lead = RECORD_PREFIX_CHECKSUM as u64;
    let buffer = map.read_buffer_len(entry.offset.saturating_sub(lead), entry.size as u64 + lead);
    buffer.saturating_add(misaligned_copy(entry))
}

/// The bytes of the copy a read makes of a record that lies off a sixteen byte boundary, as an
/// archive written before item 228 may hold, and none for every other record (F134)
///
/// # Arguments
///
/// * `entry` - Where the record is
pub(super) fn misaligned_copy(entry: &ArchiveEntry) -> u64 {
    // a buffer starts at a block, so a record lies at its offset's place past a boundary
    if entry.offset % ARCHIVE_RECORD_ALIGN == 0 {
        0
    } else {
        entry.size as u64
    }
}

/// What a walk hands out of a partition: its live rows, every piece and each piece's live rows
type Walked = (u32, Vec<RecordBytes>, Vec<u32>);

/// A record a page's fold hands out as it lies, as a walked partition holds it
/// ([F134](../../../../docs/src/features/walked-records-uncopied.md))
trait HandOut: std::ops::Deref<Target = [u8]> {
    /// Whether a copy of it a fold makes is drawn there: an archived record's is, and a resident
    /// partition's was drawn by its encode step already
    const COPY_DRAWN_AT_FOLD: bool;

    /// A look at it for its table's fold, through what an earlier look kept of it
    /// ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
    fn look(&mut self) -> Look<'_>;

    /// The record as a walked partition holds it
    fn handed_out(self) -> RecordBytes;
}

impl HandOut for RecordBytes {
    /// A record read for a walk is drawn by its page as it is read, and its copy at the fold
    const COPY_DRAWN_AT_FOLD: bool = true;

    /// A look that keeps that it validated the record, which every look after it reads (O173)
    fn look(&mut self) -> Look<'_> {
        Look::record(self)
    }

    /// Where its read put it, never copied, keeping what its looks found
    fn handed_out(self) -> RecordBytes {
        self
    }
}

impl HandOut for SharedRecord {
    /// A resident partition's bytes were drawn by the encode step that shared them
    const COPY_DRAWN_AT_FOLD: bool = false;

    /// A look through what its load's validation found, which validates nothing (O173)
    fn look(&mut self) -> Look<'_> {
        Look::shared(self)
    }

    /// A copy, since a resident partition's bytes are its table's and never leave its shard's
    /// thread; the copy is other bytes, which no look has validated
    fn handed_out(self) -> RecordBytes {
        RecordBytes::from(aligned(&self))
    }
}

/// What a table's fold made of a resident copy, or of an overlay over its archive, as a partition
/// of one piece's live rows and bytes, or none if no row lived
///
/// # Arguments
///
/// * `folded` - What the fold returned
/// * `key` - The partition's key, for the error
///
/// # Errors
///
/// Fails if the fold handed a resident copy out as it lies, which only an archived record handed in
/// alone may be.
fn made_by(folded: Option<Folded>, key: u64) -> Result<Option<(u32, RecordBytes)>, ServerError> {
    match folded {
        None => Ok(None),
        Some(Folded::Made(rows, bytes)) => Ok(Some((rows, RecordBytes::from(bytes)))),
        Some(Folded::AsItLies(_) | Folded::Strip) => Err(ServerError::GlommioGeneric(format!(
            "walked partition {key:016x}'s fold made nothing of a copy it was handed to make"
        ))),
    }
}

/// A walked partition of one piece, as a page hands out a partition it folded whole
///
/// # Arguments
///
/// * `walked` - Its live rows and its archived bytes
fn whole(walked: (u32, RecordBytes)) -> Walked {
    // its rows are its one piece's
    let (rows, bytes) = walked;
    (rows, vec![bytes], Vec::new())
}

/// What a page's merge hands out of a partition, one record of it kept out of a vector of its pieces
/// ([O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
#[derive(Debug)]
enum Handed {
    /// A partition of one record, as a whole one is: its live rows and its bytes
    Whole(u32, RecordBytes),
    /// A partition counted and not copied: its live rows alone, and no bytes (O184, O185, O188)
    Rows(u32),
    /// A partition of its pieces, as a fold or a cut made them
    Pieces(Walked),
}

impl Handed {
    /// A partition of one record folded whole
    ///
    /// # Arguments
    ///
    /// * `walked` - Its live rows and its bytes
    fn whole(walked: (u32, RecordBytes)) -> Self {
        // its rows are its one record's
        let (rows, bytes) = walked;
        Handed::Whole(rows, bytes)
    }

    /// Its live rows, its first piece, every piece after it, and the live rows of each piece after the
    /// first: none past the first for a partition whole, and no bytes for one counted
    fn parts(self) -> (u32, RecordBytes, Vec<RecordBytes>, Vec<u32>) {
        // one record allocates nothing; pieces give their first apart from the rest
        match self {
            Handed::Whole(rows, bytes) => (rows, bytes, Vec::new(), Vec::new()),
            Handed::Rows(rows) => (rows, RecordBytes::default(), Vec::new(), Vec::new()),
            Handed::Pieces((rows, mut pieces, piece_rows)) => {
                let bytes = if pieces.is_empty() { RecordBytes::default() } else { pieces.remove(0) };
                let more_rows = piece_rows.get(1..).map_or_else(Vec::new, <[u32]>::to_vec);
                (rows, bytes, pieces, more_rows)
            }
        }
    }
}

/// How a partition meets what its page has left, judged before anything of it is read or encoded
/// ([F142](../../../../docs/src/features/split-partitions.md))
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fit {
    /// It does not fit what the page has left, and the page ends before it
    Ends,
    /// It is handed out whole, as every partition was
    Whole,
    /// It is handed out part way, or the page goes on inside it
    Cut,
}

/// Judge a partition before a page that may cut one reads it, by reference, so only a partition it
/// cuts is moved into [`PendingWalk::split`]
/// ([O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
///
/// A partition known to hold more than the page has left ends the page before it, once the page has
/// covered a key. One that fits a page is handed out whole, as every partition was. A sorted one too
/// large for any page, or one the page goes on inside, is handed out part way. A planned overlay is
/// known by its own rows and the archive they lie over together, since a page reads and hands out both
/// ([item 476](../../../../docs/src/appendix/resolved/overlay-judged-with-its-archive.md)).
///
/// # Arguments
///
/// * `captured` - Its resident capture, if it has one
/// * `chain` - Where the page's view says its archived records are, if it has any
/// * `resumed` - Whether the page goes on inside it, as an earlier page handed it out part way
/// * `sorted` - Whether its table reads sort keys, so its partitions can be cut
/// * `max_bytes` - The page's bound of bytes
/// * `held` - The bytes the page holds so far, the dead partitions it read past among them
/// * `covered` - Whether the page has covered a key yet
/// * `entry_counted` - Whether its archived records are counted from their entry, read by nothing
///   ([O203](../../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot))
#[allow(clippy::too_many_arguments)]
fn page_fit(
    captured: Option<&Captured>,
    chain: Option<&ChainEntry>,
    resumed: bool,
    sorted: bool,
    max_bytes: u64,
    held: u64,
    covered: bool,
    entry_counted: bool,
) -> Fit {
    // a page goes on inside a partition it cut before
    if resumed {
        return Fit::Cut;
    }
    // what the page has left of its bytes
    let left = max_bytes.saturating_sub(held).max(1);
    // what the partition is known to hold before anything of it is read or encoded: an overlay its own
    // rows and the archive under them, which its page reads with them (item 476)
    let known = match (captured, chain) {
        (Some(Captured::Planned { estimate, overlay: true, .. }), Some(chain)) => {
            estimate.saturating_add(chain_bytes(chain))
        }
        (Some(Captured::Planned { estimate, .. }), _) => *estimate,
        // a counted partition as its encoded copy would be, so a count's pages end where a page of
        // rows's do (O184)
        (Some(Captured::Counted { estimate, .. }), _) => *estimate,
        (None, Some(chain)) => chain_bytes(chain),
        _ => return Fit::Whole,
    };
    // one that does not fit what the page has left ends the page before it
    if covered && known > left {
        return Fit::Ends;
    }
    // a sorted one in memory, or archived in more than a record, can be handed out part way; a counted
    // one holds nothing to cut, and is counted whole however large (O184), as is an archived one its
    // entry counts (O203)
    let cuts = sorted
        && match (captured, chain) {
            (Some(Captured::Planned { .. }), _) => true,
            (None, Some(chain)) => !chain.is_single() && !entry_counted,
            _ => false,
        };
    if known <= max_bytes || !cuts {
        return Fit::Whole;
    }
    Fit::Cut
}

/// An earlier step's answer for a planned partition that needs no fold, which is the partition's
/// capture as it stands, as [`PendingWalk::encode_in_steps`] takes it: whole, shared, a shadow, or a row
/// its step held to its page's filter; any other answer, or none, is given back for the step to take
/// ([F137](../../../../docs/src/features/encode-steps-together.md),
/// [O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
///
/// # Arguments
///
/// * `held` - What the earlier step answered for the partition, if it took it
///
/// # Errors
///
/// Gives `held` back when it is not an answer the merge takes as it stands.
fn held_capture(held: Option<Option<Captured>>) -> Result<Captured, Option<Option<Captured>>> {
    // a partition resident no longer, a piece or one to fold is the step's to take
    match held {
        Some(Some(
            answer @ (Captured::Whole { strip: false, .. }
            | Captured::Shared { .. }
            | Captured::Shadow
            | Captured::Dropped { .. }
            | Captured::Projected { .. }),
        )) => Ok(answer),
        other => Err(other),
    }
}

#[cfg(test)]
mod device_bytes_tests {
    use super::{chain_device_bytes, device_bytes, record_device_bytes, ArchiveEntry, ChainEntry, DEVICE_BLOCK};
    use uuid::Uuid;

    /// A record where it lies in its archive
    ///
    /// # Arguments
    ///
    /// * `offset` - Where its payload starts
    /// * `size` - Its payload's length
    fn record(offset: u64, size: usize) -> ArchiveEntry {
        ArchiveEntry {
            key: 7,
            archive: Uuid::nil(),
            offset,
            size,
        }
    }

    /// A read is charged and taught the whole blocks it touches, a block at least a page whatever its map's
    /// alignment: a lone record of 150 bytes a page, one across a page's end two, a run its span rounded out, and a
    /// chain each record's apart ([item 449](../../../../docs/src/appendix/resolved/scan-cost-taught-by-device-bytes.md))
    #[test]
    fn a_read_teaches_the_whole_pages_its_device_read() {
        // a lone small record, its checksum ahead of it, on a device of 512-byte sectors and one of pages
        assert_eq!(record_device_bytes(&record(10_008, 150), 512), DEVICE_BLOCK);
        assert_eq!(record_device_bytes(&record(10_008, 150), 4096), DEVICE_BLOCK);
        // one whose checksum and payload cross a page's end reads two
        assert_eq!(record_device_bytes(&record(4_090, 150), 512), 2 * DEVICE_BLOCK);
        // an alignment past a page is kept
        assert_eq!(device_bytes(100, 200, 16_384), 16_384);
        // a run's span rounded out at both ends, and nothing for nothing
        assert_eq!(device_bytes(4_000, 70_000, 512), 73_728);
        assert_eq!(device_bytes(8_192, 8_192, 512), 0);
        // a chain of a base and two fragments, each read alone
        let chain = ChainEntry {
            base: record(10_008, 150),
            pieces: Vec::new(),
            fragments: vec![record(20_008, 100), record(40_008, 5_000)],
            fields: None,
            rows: None,
        };
        assert_eq!(chain_device_bytes(&chain, 512), DEVICE_BLOCK + DEVICE_BLOCK + 2 * DEVICE_BLOCK);
    }
}

#[cfg(test)]
mod position_tests {
    use super::Position;
    use crate::shared::protocol::scan::SCAN_MAX_POSITION_BYTES;
    use rkyv::util::AlignedVec;

    /// A sort key's bytes of a length
    ///
    /// # Arguments
    ///
    /// * `len` - The length
    fn sort(len: usize) -> AlignedVec {
        let mut bytes = AlignedVec::with_capacity(len);
        bytes.extend_from_slice(&(0..len).map(|at| at as u8).collect::<Vec<u8>>());
        bytes
    }

    /// A position reads back as it was written, its sort key aligned again, and bytes that are no
    /// position this build wrote are refused before anything is compared by them
    /// ([F142](../../../../docs/src/features/split-partitions.md))
    #[test]
    fn a_position_reads_back_and_refuses_what_it_did_not_write() {
        let position = Position {
            sort: sort(24),
            hint: 7,
            stamp: 0x1234_5678_9abc_def1,
        };
        let bytes = position.encode();
        assert_eq!(bytes.len(), 16 + 24);
        assert_eq!(bytes[0], 1, "the version");
        assert_eq!(&bytes[4..8], &7u32.to_le_bytes());
        assert_eq!(&bytes[8..16], &0x1234_5678_9abc_def1u64.to_le_bytes());
        let read = Position::decode(&bytes).expect("a position");
        assert_eq!((read.hint, read.stamp), (7, 0x1234_5678_9abc_def1));
        assert_eq!(read.sort.as_slice(), position.sort.as_slice());
        // a sort key a cursor can carry, and one byte more
        assert!(Position::fits(SCAN_MAX_POSITION_BYTES - 16));
        assert!(!Position::fits(SCAN_MAX_POSITION_BYTES - 15));
        // nothing but a head, no sort key, another version, a reserved byte, too long
        assert!(Position::decode(&bytes[..16]).is_err());
        assert!(Position::decode(&[]).is_err());
        let mut other = bytes.clone();
        other[0] = 2;
        assert!(Position::decode(&other).is_err());
        let mut reserved = bytes.clone();
        reserved[2] = 1;
        assert!(Position::decode(&reserved).is_err());
        let mut long = bytes;
        long.resize(SCAN_MAX_POSITION_BYTES + 1, 0);
        assert!(Position::decode(&long).is_err());
    }
}

#[cfg(test)]
mod capture_tests {
    use super::{walk_before, Captured, NamedKeys, PendingWalk, ReadOn, WalkBounds};
    use crate::server::alloc_count::allocations_of;
    use crate::server::step_clock::CaptureClock;
    use crate::server::ServerError;

    /// A page's capture of its tablet's resident keys asks the allocator for nothing once its thread
    /// has captured before, whatever the keys its tablet holds and it plans, and past what its thread
    /// keeps makes a fixed number of allocations
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md),
    /// [O154](../../../../docs/src/appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop))
    #[test]
    fn a_capture_allocates_alike_whatever_its_keys() {
        // a page of a whole tablet, planned, at a limit of partitions
        let bounds = |limit| WalkBounds {
            tablet: 0,
            start: 0,
            high: u64::MAX,
            limit,
            max_bytes: u64::MAX,
            plan: true,
            cut: false,
            resume: None,
            fields: false,
            keys: None,
            read_on: ReadOn::driver(),
            counts: false,
            spec: None,
        };
        // every key planned, as a planned page names a live partition
        let planned = |_key: u64| -> Result<Option<Captured>, ServerError> {
            Ok(Some(Captured::Planned {
                overlay: false,
                live: true,
                estimate: 1_000,
            }))
        };
        // the keys it planned and the allocations it made, its keys made before the count and its
        // page's partitions let go after it, as a page's end lets them go off the loop
        let count = |keys: Vec<u64>, limit: usize| {
            let mut clock = CaptureClock::start();
            let (captured, made) =
                allocations_of(|| PendingWalk::capture(&bounds(limit), keys.into_iter(), &mut clock, planned));
            let (resident, _, _) = captured.expect("a capture");
            (resident.len(), made)
        };
        // a first capture on the thread, which makes what the thread then keeps
        let first = count((0..40).map(|at| at * 7).collect(), 1_000);
        assert!(first.1 <= 2, "a first capture made {} allocations", first.1);
        // three keys and forty, every one planned, and forty selected down to a page's ten
        let few = count((0..3).map(|at| at * 7).collect(), 1_000);
        let many = count((0..40).map(|at| at * 7).collect(), 1_000);
        let selected = count((0..40).collect(), 10);
        assert_eq!((few.0, many.0, selected.0), (3, 40, 10));
        assert_eq!(
            (few.1, many.1, selected.1),
            (0, 0, 0),
            "a capture of 3 keys made {} allocations, of 40 {}, of 40 selected to 10 {}",
            few.1,
            many.1,
            selected.1
        );
        // a tablet of more keys than its thread keeps room for makes its scratch each time, once,
        // and leaves the kept one for the captures it holds
        let past = super::CAPTURE_KEYS_KEPT as u64 + 1;
        let large = count((0..past).collect(), 10);
        let again = count((0..past).collect(), 10);
        assert_eq!((large.0, large.1, again.1), (10, 1, 1), "past what a thread keeps");
        let after = count((0..40).map(|at| at * 7).collect(), 1_000);
        assert_eq!(after.1, 0, "a capture after a large one made {} allocations", after.1);
    }

    /// A run of small captures, each kept while the next is taken, as a capture step keeps the tablets of a
    /// scan's page it takes ahead of their walks, asks the allocator for nothing once its thread has taken
    /// such a run before; and a capture of no resident partition takes no kept deque at all
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    #[test]
    fn a_warmed_run_of_small_captures_allocates_nothing() {
        // a page of a whole tablet, planned, at a page's limit
        let bounds = WalkBounds {
            tablet: 0,
            start: 0,
            high: u64::MAX,
            limit: 1_000,
            max_bytes: u64::MAX,
            plan: true,
            cut: false,
            resume: None,
            fields: false,
            keys: None,
            read_on: ReadOn::driver(),
            counts: false,
            spec: None,
        };
        // every key planned, as a planned page names a live partition
        let planned = |_key: u64| -> Result<Option<Captured>, ServerError> {
            Ok(Some(Captured::Planned {
                overlay: false,
                live: true,
                estimate: 100,
            }))
        };
        // a step's own tablet and a full run after it, eight keys each, every one kept, and the
        // allocations they made
        let tablets = crate::server::shard::walk::AHEAD_TABLETS + 1;
        let mut held = Vec::with_capacity(tablets * 2);
        let run = |held: &mut Vec<super::Resident>| {
            let ((), made) = allocations_of(|| {
                for _ in 0..tablets {
                    let mut clock = CaptureClock::start();
                    let keys = (0..8u64).map(|at| at * 7);
                    let (resident, _, _) = PendingWalk::capture(&bounds, keys, &mut clock, planned).expect("a capture");
                    held.push(resident);
                }
            });
            made
        };
        // a first run makes what the thread then keeps, and its pages' ends keep it
        let first = run(&mut held);
        assert!(first > 0, "a thread's first run made nothing");
        held.clear();
        // the next takes every deque it needs from what the thread kept
        let again = run(&mut held);
        assert_eq!(again, 0, "a warmed run of {tablets} small captures made {again} allocations");
        held.clear();
        // a capture of no resident key holds no deque, so a run beside it still finds one for each
        let mut clock = CaptureClock::start();
        let (empty, made) = allocations_of(|| {
            PendingWalk::capture(&bounds, std::iter::empty(), &mut clock, planned).expect("a capture")
        });
        let (empty, _, _) = empty;
        assert_eq!((empty.len(), empty.capacity(), made), (0, 0, 0), "an empty capture took a kept deque");
        let beside = run(&mut held);
        assert_eq!(beside, 0, "a run beside an empty capture made {beside} allocations");
    }

    /// The test table's partition from what was read: nothing, since these pages read nothing
    ///
    /// # Arguments
    ///
    /// * `_key` - The partition's key
    /// * `_archived` - A look at its archived record
    /// * `_resident` - Its resident bytes
    fn fold_nothing(
        _key: u64,
        _archived: Option<super::Look<'_>>,
        _resident: Option<&[u8]>,
    ) -> Result<Option<super::Folded>, ServerError> {
        Ok(None)
    }

    /// A capture step's encodes of its own tablet and a full run of small tablets after it hold each tablet's
    /// answers in a deque its thread kept once it has encoded such a run before, asking the allocator for
    /// none; its planned keys are its planned partitions alone, shadows and counted partitions none of them,
    /// and its answers are held by key for the merge, the bytes they hold said
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    #[test]
    fn a_warmed_run_of_encoded_tablets_takes_kept_deques() {
        let bounds = WalkBounds {
            tablet: 0,
            start: 0,
            high: u64::MAX,
            limit: 1_000,
            max_bytes: u64::MAX,
            plan: true,
            cut: false,
            resume: None,
            fields: false,
            keys: None,
            read_on: ReadOn::driver(),
            counts: false,
            spec: None,
        };
        // a tablet's capture: eight planned partitions, a shadow and a counted one among them
        let page = || {
            let mut resident = std::collections::VecDeque::new();
            for key in 0..8u64 {
                resident.push_back((key * 7, Captured::Planned { overlay: false, live: true, estimate: 100 }));
            }
            resident.push_back((60, Captured::Shadow));
            resident.push_back((61, Captured::Counted { rows: 1, overlay: false, estimate: 100 }));
            PendingWalk::new(bounds.clone(), u64::MAX, resident, super::ArchivedWalk::empty(), fold_nothing, |_, _, _, _, _| {
                Box::pin(async { Ok(Ok(None)) })
            })
        };
        // its planned keys alone, in walk order, as many as asked
        let mut keys = Vec::with_capacity(crate::server::shard::walk::ENCODE_KEYS);
        let one = page();
        assert_eq!(one.planned_count(), 8);
        assert_eq!(one.resident_len(), 10);
        one.planned_keys(&mut keys, 3);
        assert_eq!(keys, vec![0, 7, 14]);
        one.planned_keys(&mut keys, 64);
        assert_eq!(keys, (0..8u64).map(|key| key * 7).collect::<Vec<u64>>());
        // a step's own tablet and a full run after it, each holding its answers: one resident no longer and
        // the rest shadows, which copy nothing, so the deques are all the run asks of the allocator
        let tablets = crate::server::shard::walk::AHEAD_TABLETS + 1;
        let mut answers: Vec<Option<Captured>> = Vec::with_capacity(crate::server::shard::walk::ENCODE_KEYS);
        let run = |pages: &mut Vec<PendingWalk>, answers: &mut Vec<Option<Captured>>| {
            let ((), made) = allocations_of(|| {
                for page in pages.iter_mut() {
                    answers.push(None);
                    answers.extend((1..keys.len()).map(|_| Some(Captured::Shadow)));
                    page.hold_encoded(&keys, answers);
                }
            });
            made
        };
        let mut pages: Vec<PendingWalk> = (0..tablets).map(|_| page()).collect();
        let first = run(&mut pages, &mut answers);
        assert!(first > 0, "a thread's first run made nothing");
        // every answer held by its key, the step's scratch emptied, and nothing held of a shadow's bytes
        assert!(pages.iter().all(|page| page.encoded_len() == keys.len() && page.encoded_held() == 0));
        assert!(answers.is_empty());
        // the pages' ends keep their deques, and the next run takes every one from them
        pages.clear();
        let mut pages: Vec<PendingWalk> = (0..tablets).map(|_| page()).collect();
        let again = run(&mut pages, &mut answers);
        assert_eq!(again, 0, "a warmed run of {tablets} tablets' encodes made {again} allocations");
    }

    /// A capture takes at most a capture's most of its tablet's resident keys whatever its page's limit, the
    /// smallest of them, and ends its page at the last it took: an aggregate's walk asks past `WALK_MAX_LIMIT`,
    /// and only its archived partitions run on past what its capture took
    /// ([O186](../../../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions))
    #[test]
    fn a_capture_takes_no_more_keys_than_its_most_whatever_its_limit() {
        // a page of a whole tablet, planned, at a limit of partitions
        let bounds = |limit| WalkBounds {
            tablet: 0,
            start: 0,
            high: u64::MAX,
            limit,
            max_bytes: u64::MAX,
            plan: true,
            cut: false,
            resume: None,
            fields: false,
            keys: None,
            read_on: ReadOn::driver(),
            counts: false,
            spec: None,
        };
        // every key planned, as a planned page names a live partition
        let planned = |_key: u64| -> Result<Option<Captured>, ServerError> {
            Ok(Some(Captured::Planned {
                overlay: false,
                live: true,
                estimate: 1,
            }))
        };
        // how many of some keys, given largest first, a capture at a limit took, and the key its page ends at
        let capture = |keys: u64, limit: usize| {
            let mut clock = CaptureClock::start();
            let (resident, end, _) =
                PendingWalk::capture(&bounds(limit), (0..keys).rev(), &mut clock, planned).expect("a capture");
            (resident.len(), end)
        };
        let most = super::CAPTURE_KEYS_MAX;
        // a limit past the capture's most takes its most, the smallest keys, its page ending at the last of them
        assert_eq!(capture(most as u64 * 2, 64 * 1024), (most, most as u64 - 1));
        // a limit under it takes the limit, as every page did
        assert_eq!(capture(most as u64 * 2, 1_000), (1_000, 999));
        // and a tablet of fewer keys than either is taken whole, its page ending at its range's end
        assert_eq!(capture(500, 64 * 1024), (500, u64::MAX));
    }

    /// A capture of named keys asks the allocator for nothing once its thread has captured before, however
    /// many keys it names, each looked up alone and captured in the order it names them, and its end the
    /// last of them in that order
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    #[test]
    fn a_capture_of_named_keys_allocates_nothing_warmed() {
        // every key planned, as a planned page names a live partition
        let planned = |_key: u64| -> Result<Option<Captured>, ServerError> {
            Ok(Some(Captured::Planned {
                overlay: false,
                live: true,
                estimate: 1_000,
            }))
        };
        // the keys it captured in their order, its end, the keys it looked up and the allocations it made,
        // its keys named before the count as a page's task names them off the loop
        let count = |named: &NamedKeys| {
            let mut clock = CaptureClock::start();
            let (captured, made) = allocations_of(|| PendingWalk::capture_named(named, &mut clock, planned));
            let (resident, end, looked_up) = captured.expect("a capture");
            let keys: Vec<u64> = resident.iter().map(|(key, _)| *key).collect();
            (keys, end, looked_up, made)
        };
        let few = NamedKeys::new([21, 7, 14]);
        let many = NamedKeys::new((0..32).rev().map(|at| at * 7));
        // a first capture on the thread, which makes what the thread then keeps
        let first = count(&many);
        assert!(first.3 <= 2, "a first capture made {} allocations", first.3);
        // three keys and thirty-two, in the order named
        let (few_keys, few_end, few_looked, few_made) = count(&few);
        let (many_keys, many_end, many_looked, many_made) = count(&many);
        assert_eq!((few_keys, few_end, few_looked), (vec![21, 7, 14], 14, 3));
        assert_eq!((many_keys.len(), many_keys[0], many_end, many_looked), (32, 217, 0, 32));
        assert_eq!((few_made, many_made), (0, 0), "a capture of 3 named keys made {few_made} allocations, of 32 {many_made}");
    }

    /// Named keys keep each key once, at the place it was first named, and a walk of them compares keys by
    /// those places, a key it does not name after every key it does, where a span's keys ascend (O197)
    #[test]
    fn named_keys_keep_their_first_place_and_compare_by_it() {
        let named = NamedKeys::new([30, 10, 20, 10, 40, 30]);
        assert_eq!(named.order(), &[30, 10, 20, 40]);
        assert_eq!(&named.sorted()[..], &[10, 20, 30, 40]);
        assert_eq!((named.least(), named.greatest(), named.last(), named.len()), (Some(10), Some(40), Some(40), 4));
        assert_eq!([30, 10, 20, 40, 5].map(|key| named.rank(key)), [Some(0), Some(1), Some(2), Some(3), None]);
        assert!(walk_before(Some(&named), 30, 10));
        assert!(!walk_before(Some(&named), 40, 20));
        assert!(walk_before(Some(&named), 40, 5));
        assert!(!walk_before(None, 30, 10));
        // and no key named is an empty walk
        let none = NamedKeys::new(Vec::<u64>::new());
        assert!(none.is_empty() && none.least().is_none() && none.last().is_none());
    }

    /// An ended page's deque of captured partitions is kept by its thread, emptied, up to a few and
    /// only while it holds room for no more than a page's partitions (O154); a small one among a run's
    /// small ones first, as many as a capture step takes ahead of their walks
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    #[test]
    fn an_ended_pages_resident_deque_is_kept_within_its_bounds() {
        use super::{
            Resident, RESIDENT_POOL, RESIDENT_POOL_BUFFERS, RESIDENT_POOL_ENTRIES, RESIDENT_SMALL_BUFFERS,
            RESIDENT_SMALL_ENTRIES, RESIDENT_SMALL_POOL,
        };
        // what each of the thread's pools keeps, the small deques' apart since O174
        let kept = || RESIDENT_POOL.with(|pool| pool.borrow().iter().map(std::collections::VecDeque::capacity).collect::<Vec<_>>());
        let small = || {
            RESIDENT_SMALL_POOL.with(|pool| {
                pool.borrow().iter().map(std::collections::VecDeque::capacity).collect::<Vec<_>>()
            })
        };
        assert!(kept().is_empty() && small().is_empty(), "a fresh thread keeps nothing");
        // one small deque, holding a partition when its page ends, is kept empty among the small ones
        let mut one = Resident::with_room(16);
        one.push_back((
            7,
            Captured::Planned {
                overlay: false,
                live: true,
                estimate: 1,
            },
        ));
        drop(one);
        assert_eq!((small().len(), kept().len()), (1, 0));
        assert!(RESIDENT_SMALL_POOL.with(|pool| pool.borrow().iter().all(std::collections::VecDeque::is_empty)));
        // a deque past a small one's bound is kept among the others, and one past a page's partitions is let go
        drop(Resident::with_room(RESIDENT_SMALL_ENTRIES + 1));
        assert_eq!((small().len(), kept().len()), (1, 1));
        drop(Resident::with_room(RESIDENT_POOL_ENTRIES + 1));
        assert_eq!((small().len(), kept().len()), (1, 1), "a deque past its bound was kept");
        // a small page takes the small kept one back, and a larger page the other
        let taken = Resident::with_room(4);
        assert!(small().is_empty() && taken.capacity() >= 16);
        let larger = Resident::with_room(RESIDENT_SMALL_ENTRIES + 1);
        assert!(kept().is_empty() && larger.capacity() > RESIDENT_SMALL_ENTRIES);
        drop((taken, larger));
        // and no more than a few are kept: a run's small ones, and the thread's few besides
        let many: Vec<Resident> = (0..RESIDENT_SMALL_BUFFERS + RESIDENT_POOL_BUFFERS + 2)
            .map(|_| Resident::with_room(8))
            .collect();
        drop(many);
        assert_eq!((small().len(), kept().len()), (RESIDENT_SMALL_BUFFERS, RESIDENT_POOL_BUFFERS));
    }
}

#[cfg(test)]
mod batch_tests {
    use super::{encode_batch, Captured, EncodeBatch, EncodeFit, EncodeRoom, PieceAsk, StepSerializer};
    use crate::server::tables::PartitionBytes;
    use crate::server::ServerError;
    use rkyv::util::AlignedVec;
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    /// A stand-in for a table's resident partition: its rows and bytes, and whether it is held as
    /// its archive's bytes
    #[derive(Debug, Clone, Copy)]
    struct Fake {
        /// Its rows
        rows: usize,
        /// Its bytes
        bytes: usize,
        /// Whether it is held as its archive's bytes, shared rather than copied
        shared: bool,
    }

    /// Bytes of a length
    ///
    /// # Arguments
    ///
    /// * `len` - The length
    fn bytes(len: usize) -> AlignedVec {
        let mut bytes = AlignedVec::with_capacity(len);
        bytes.resize(len, 7);
        bytes
    }

    /// A capture of a fake partition whole
    ///
    /// # Arguments
    ///
    /// * `fake` - The partition
    fn whole_of(fake: &Fake) -> Captured {
        if fake.shared {
            Captured::Shared {
                // fake bytes, which no validation found anything of, so none is kept (O173)
                pieces: vec![crate::server::tables::SharedRecord::unkept(PartitionBytes::Folded(bytes(fake.bytes)))],
            }
        } else {
            Captured::Whole {
                rows: fake.rows as u32,
                bytes: bytes(fake.bytes).into(),
                strip: false,
            }
        }
    }

    /// A later partition taken whole into the room left, as a table takes it, or left
    ///
    /// # Arguments
    ///
    /// * `fake` - The partition
    /// * `room` - What the step has left
    /// * `_serializer` - The step's serializer, which a fake partition needs none of
    fn whole(fake: &Fake, room: EncodeRoom, _serializer: &mut StepSerializer<'_>) -> Result<EncodeFit, ServerError> {
        if !fake.shared && fake.rows > room.rows {
            return Ok(EncodeFit::Untaken { by_rows: true });
        }
        if fake.bytes as u64 > room.bytes {
            return Ok(EncodeFit::Untaken { by_rows: false });
        }
        Ok(EncodeFit::Taken(whole_of(fake), if fake.shared { 0 } else { fake.rows }))
    }

    /// A step's ask of some keys at a rows allowance and a deadline, as a shard makes it
    ///
    /// # Arguments
    ///
    /// * `keys` - The keys
    /// * `rows` - The rows its table's cost allows
    /// * `until` - Its copy's deadline
    fn batch(keys: &[u64], rows: usize, until: Option<Instant>) -> EncodeBatch<'_> {
        EncodeBatch {
            tablet: 0,
            keys,
            fields: false,
            spec: None,
            piece: PieceAsk {
                after: None,
                bytes: 64 << 10,
                rows,
                until,
            },
            whole: false,
        }
    }

    /// Run a step over fake partitions, every key but those left out resident
    ///
    /// # Arguments
    ///
    /// * `batch` - What the step asks for
    /// * `table` - The partitions by key
    fn run(batch: &EncodeBatch, table: &HashMap<u64, Fake>) -> (Vec<Option<Captured>>, super::EncodeTook) {
        let mut out = Vec::new();
        let took = encode_batch(batch, &mut out, |key| table.get(&key), |fake, _, _| Ok(whole_of(fake)), whole)
            .expect("a step");
        (out, took)
    }

    /// What a step's answers hold, copied or shared
    ///
    /// # Arguments
    ///
    /// * `out` - Its answers
    fn held(out: &[Option<Captured>]) -> u64 {
        out.iter().flatten().map(super::captured_held).sum()
    }

    /// A step takes the partitions after its first whole while they fit its bytes and its rows, never
    /// cutting one, and ends at the first that does not fit; a shared partition's records count
    /// against its bytes, and one resident no longer is answered as none and costs nothing
    /// ([F137](../../../../docs/src/features/encode-steps-together.md))
    #[test]
    fn a_later_partition_is_taken_whole_or_left() {
        let small = Fake { rows: 1, bytes: 10_000, shared: false };
        // ten of 10 KB: six fit 64 KiB, the seventh would pass it and is left
        let table: HashMap<u64, Fake> = (0..10).map(|key| (key, small)).collect();
        let keys: Vec<u64> = (0..10).collect();
        let (out, took) = run(&batch(&keys, 64, None), &table);
        assert_eq!(out.len(), 6, "a step took {} partitions of 10 KB", out.len());
        assert!(out.iter().all(|answer| matches!(answer, Some(Captured::Whole { .. }))));
        assert!(held(&out) <= 64 << 10);
        assert!(!took.held_by_rows);
        assert_eq!(took.encoded_rows, 6);
        // a large one after a small one is left for a step of its own, and the step ends there
        let table: HashMap<u64, Fake> = [(0, small), (1, Fake { rows: 1, bytes: 70_000, shared: false }), (2, small)]
            .into_iter()
            .collect();
        let (out, _) = run(&batch(&[0, 1, 2], 64, None), &table);
        assert_eq!(out.len(), 1);
        // a shared one whose records pass what is left is left too, its records counted though no
        // row of it is copied
        let table: HashMap<u64, Fake> = [(0, small), (1, Fake { rows: 1, bytes: 60_000, shared: true }), (2, small)]
            .into_iter()
            .collect();
        let (out, _) = run(&batch(&[0, 1, 2], 64, None), &table);
        assert_eq!(out.len(), 1);
        // one resident no longer is answered as none, and the step goes on past it
        let table: HashMap<u64, Fake> = [(0, small), (2, small)].into_iter().collect();
        let (out, _) = run(&batch(&[0, 1, 2], 64, None), &table);
        assert_eq!(out.len(), 3);
        assert!(out[1].is_none() && out[2].is_some());
    }

    /// A step ends once it took the rows its table's cost allows, and says its rows held it, so its
    /// few rows still teach the cost (item 372, F137)
    #[test]
    fn a_step_its_rows_ended_says_so() {
        let one = Fake { rows: 1, bytes: 100, shared: false };
        let table: HashMap<u64, Fake> = (0..10).map(|key| (key, one)).collect();
        let keys: Vec<u64> = (0..10).collect();
        // four rows allowed: four partitions of one row, then the rows end it
        let (out, took) = run(&batch(&keys, 4, None), &table);
        assert_eq!(out.len(), 4);
        assert!(took.held_by_rows);
        assert_eq!(took.encoded_rows, 4);
        // a partition of more rows than are left ends it by its rows too
        let table: HashMap<u64, Fake> = [(0, one), (1, Fake { rows: 9, bytes: 100, shared: false })].into_iter().collect();
        let (out, took) = run(&batch(&[0, 1], 8, None), &table);
        assert_eq!(out.len(), 1);
        assert!(took.held_by_rows);
        // and one its bytes ended does not say its rows did
        let table: HashMap<u64, Fake> = [(0, one), (1, Fake { rows: 1, bytes: 70_000, shared: false })].into_iter().collect();
        let (_, took) = run(&batch(&[0, 1], 8, None), &table);
        assert!(!took.held_by_rows);
    }

    /// A step that continues a partition, or whose first answer leaves rows of it to come, takes no
    /// partition after it (F137)
    #[test]
    fn a_partition_in_pieces_is_taken_alone() {
        let small = Fake { rows: 1, bytes: 100, shared: false };
        let table: HashMap<u64, Fake> = (0..4).map(|key| (key, small)).collect();
        let keys: Vec<u64> = (0..4).collect();
        // a step past the first piece asks for its partition alone
        let mut continued = batch(&keys, 64, None);
        continued.piece.after = Some(bytes(8));
        let (out, _) = run(&continued, &table);
        assert_eq!(out.len(), 1);
        // a first answer that is a piece with rows to come ends the step
        let mut out = Vec::new();
        let piece = |_: &Fake, _: &PieceAsk, _: &mut StepSerializer<'_>| -> Result<Captured, ServerError> {
            Ok(Captured::Piece {
                bytes: bytes(100).into(),
                overlay: false,
                last: Some(bytes(8)),
                rows: 64,
                counted: 100,
                of: 400,
            })
        };
        let took = encode_batch(&batch(&keys, 64, None), &mut out, |key| table.get(&key), piece, whole)
            .expect("a step");
        assert_eq!(out.len(), 1);
        assert!(took.held_by_rows, "a piece that took every row allowed was held by them");
    }

    /// A capture step's encodes take every key, the first among them, whole into the room it names or
    /// leave it, never asking a first step's piece of it; the first that does not fit ends them, and each
    /// call says what it held and the rows it counted, so a step carries its room from one tablet to the
    /// next and stops once its rows or its deadline are spent
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    #[test]
    fn a_capture_steps_encodes_take_each_partition_whole_or_leave_it() {
        let small = Fake { rows: 1, bytes: 100, shared: false };
        // a capture step's ask of some keys into what its room has left
        let whole_ask = |keys, bytes, rows, until| {
            let mut ask = batch(keys, rows, until);
            ask.piece.bytes = bytes;
            ask.whole = true;
            ask
        };
        // a first step's piece is never asked of any key
        let never = |_: &Fake, _: &PieceAsk, _: &mut StepSerializer<'_>| -> Result<Captured, ServerError> {
            panic!("a capture step's encode asked a first step's piece")
        };
        let step = |ask: &EncodeBatch, table: &HashMap<u64, Fake>| {
            let mut out = Vec::new();
            let took = encode_batch(ask, &mut out, |key| table.get(&key), never, whole).expect("a step");
            (out, took)
        };
        // a tablet of ten one-row partitions under a room of four rows: four taken whole, held by rows
        let table: HashMap<u64, Fake> = (0..10).map(|key| (key, small)).collect();
        let keys: Vec<u64> = (0..10).collect();
        let (out, took) = step(&whole_ask(&keys, 64 << 10, 4, None), &table);
        assert_eq!(out.len(), 4);
        assert!(out.iter().all(|answer| matches!(answer, Some(Captured::Whole { .. }))));
        assert_eq!((took.held, took.rows, took.encoded_rows), (400, 4, 4));
        assert!(took.held_by_rows);
        // the next tablet under what the first left: no rows, so nothing, its first key left too
        let (out, took) = step(&whole_ask(&keys, (64 << 10) - took.held, 4 - took.rows, None), &table);
        assert!(out.is_empty(), "a spent room took {} partitions", out.len());
        assert!(took.held_by_rows);
        // a first partition larger than the room is left, never cut, and ends the call
        let large: HashMap<u64, Fake> = [(0, Fake { rows: 1, bytes: 70_000, shared: false }), (1, small)].into_iter().collect();
        let (out, took) = step(&whole_ask(&[0, 1], 64 << 10, 32, None), &large);
        assert!(out.is_empty());
        assert_eq!((took.held, took.rows), (0, 0));
        // the bytes a tablet may hold bound it whatever its rows: two of 100 bytes in 250
        let (out, took) = step(&whole_ask(&keys, 250, 32, None), &table);
        assert_eq!((out.len(), took.held), (2, 200));
        // a shared partition's records count against the bytes, and one resident no longer costs nothing
        let mixed: HashMap<u64, Fake> = [(0, Fake { rows: 1, bytes: 300, shared: true }), (2, small)].into_iter().collect();
        let (out, took) = step(&whole_ask(&[0, 1, 2], 64 << 10, 32, None), &mixed);
        assert_eq!(out.len(), 3);
        assert!(out[1].is_none());
        assert_eq!((took.held, took.rows), (400, 1));
        // a deadline already passed starts no partition: the clock is read before the first
        let (out, _) = step(&whole_ask(&keys, 64 << 10, 32, Some(Instant::now())), &table);
        assert!(out.is_empty(), "a passed deadline took {} partitions", out.len());
        // a first step of its page still says what it held, its piece among it
        let (out, took) = run(&batch(&keys, 4, None), &table);
        assert_eq!((out.len(), took.held, took.rows), (4, 400, 4));
    }

    /// No partition after the first starts once the step's copy has held its loop its share of the
    /// step and three more rows were taken, however much room is left: the clock is read once four rows
    /// were taken since its last read, as a piece's copy reads it (item 350, F137,
    /// [O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    #[test]
    fn no_later_partition_starts_three_rows_past_the_copys_deadline() {
        let small = Fake { rows: 1, bytes: 100, shared: false };
        let table: HashMap<u64, Fake> = (0..10).map(|key| (key, small)).collect();
        let keys: Vec<u64> = (0..10).collect();
        // a deadline already passed: the first, three rows more, and the clock read at the fourth
        let (out, _) = run(&batch(&keys, 64, Some(Instant::now())), &table);
        assert_eq!(out.len(), 4, "a step took {} one-row partitions past a passed deadline", out.len());
        // a partition of four rows first reads the clock before the next, which then never starts
        let table4: HashMap<u64, Fake> = (0..10).map(|key| (key, Fake { rows: 4, bytes: 100, shared: false })).collect();
        let (out, _) = run(&batch(&keys, 64, Some(Instant::now())), &table4);
        assert_eq!(out.len(), 1);
        // a run of shared partitions, which count no rows, reads it every fourth key all the same
        let shared: HashMap<u64, Fake> = (0..10).map(|key| (key, Fake { rows: 1, bytes: 100, shared: true })).collect();
        let (out, _) = run(&batch(&keys, 64, Some(Instant::now())), &shared);
        assert_eq!(out.len(), 4);
        // and a take that holds the loop 30 µs, past a deadline of 25: the clock is read before the
        // fifth key, by when the deadline had passed during the second, so three rows past it and none
        // after
        let until = Instant::now() + Duration::from_micros(25);
        let slow = |fake: &Fake, room: EncodeRoom, serializer: &mut StepSerializer<'_>| -> Result<EncodeFit, ServerError> {
            let began = Instant::now();
            while began.elapsed() < Duration::from_micros(30) {
                std::hint::spin_loop();
            }
            whole(fake, room, serializer)
        };
        let mut out = Vec::new();
        encode_batch(&batch(&keys, 64, Some(until)), &mut out, |key| table.get(&key), |fake, _, _| Ok(whole_of(fake)), slow)
            .expect("a step");
        assert_eq!(out.len(), 4, "a step started {} partitions past its deadline", out.len() - 2);
    }

    /// A row of a title and a body, which a step serializes as a table serializes a loaded row
    #[derive(Debug, rkyv::Archive, rkyv::Serialize)]
    struct Row {
        /// Its title, out of line past eight bytes
        title: String,
        /// Its body
        body: String,
    }

    /// A step of loaded rows written through its serializer, each reserved at its size, allocates
    /// once a row and nothing of its own, its answers' room made by its page
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    #[test]
    fn a_step_allocates_once_a_row() {
        let rows: HashMap<u64, Row> = (0..40u64)
            .map(|key| (key, Row { title: format!("item {key:08}"), body: "b".repeat(1_000) }))
            .collect();
        // each row's archived size, as a table's count would cover it
        let size = rkyv::to_bytes::<rkyv::rancor::Error>(&rows[&0]).expect("archived").len();
        let take = |row: &Row, serializer: &mut StepSerializer<'_>| -> Result<Captured, ServerError> {
            Ok(Captured::Whole {
                rows: 1,
                bytes: serializer.serialize(row, size)?,
                strip: false,
            })
        };
        let keys: Vec<u64> = (0..40).collect();
        let ask = batch(&keys, 64, None);
        // the thread's arena warmed, as a shard's is after its first step
        let mut out = Vec::with_capacity(keys.len());
        encode_batch(&ask, &mut out, |key| rows.get(&key), |row, _, serializer| take(row, serializer), |row, _, serializer| {
            Ok(EncodeFit::Taken(take(row, serializer)?, 1))
        })
        .expect("a step");
        // the warm-up's copies still held, so the thread's room has none of them for this step (O202)
        let mut out = Vec::with_capacity(keys.len());
        let (took, made) = crate::server::alloc_count::allocations_of(|| {
            encode_batch(&ask, &mut out, |key| rows.get(&key), |row, _, serializer| take(row, serializer), |row, _, serializer| {
                Ok(EncodeFit::Taken(take(row, serializer)?, 1))
            })
            .expect("a step")
        });
        // forty kibibyte rows fit a step's 64 KiB and its 64 rows, so it takes every key
        let taken = out.len() as u64;
        assert_eq!(taken, 40, "a step took {taken} rows");
        assert_eq!(u64::from(took.encoded_rows), taken);
        assert_eq!(made, taken, "a step of {taken} rows allocated {made} times");
    }

    /// A step of loaded rows written through its serializer, each reserved at its size, allocates
    /// nothing once its thread kept the room an earlier step's copies were given back with, its
    /// answers' room made by its page
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond),
    /// [O202](../../../../docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps))
    #[test]
    fn a_warmed_step_copies_into_kept_room() {
        let rows: HashMap<u64, Row> = (0..40u64)
            .map(|key| (key, Row { title: format!("item {key:08}"), body: "b".repeat(1_000) }))
            .collect();
        // each row's archived size, as a table's count would cover it
        let size = rkyv::to_bytes::<rkyv::rancor::Error>(&rows[&0]).expect("archived").len();
        let take = |row: &Row, serializer: &mut StepSerializer<'_>| -> Result<Captured, ServerError> {
            Ok(Captured::Whole {
                rows: 1,
                bytes: serializer.serialize(row, size)?,
                strip: false,
            })
        };
        let keys: Vec<u64> = (0..40).collect();
        let ask = batch(&keys, 64, None);
        // the thread's arena warmed, as a shard's is after its first step, and its copies given back as
        // their page's answers are (O202)
        let mut out = Vec::with_capacity(keys.len());
        encode_batch(&ask, &mut out, |key| rows.get(&key), |row, _, serializer| take(row, serializer), |row, _, serializer| {
            Ok(EncodeFit::Taken(take(row, serializer)?, 1))
        })
        .expect("a step");
        drop(out);
        let mut out = Vec::with_capacity(keys.len());
        let (took, made) = crate::server::alloc_count::allocations_of(|| {
            encode_batch(&ask, &mut out, |key| rows.get(&key), |row, _, serializer| take(row, serializer), |row, _, serializer| {
                Ok(EncodeFit::Taken(take(row, serializer)?, 1))
            })
            .expect("a step")
        });
        // forty kibibyte rows fit a step's 64 KiB and its 64 rows, so it takes every key
        let taken = out.len() as u64;
        assert_eq!(taken, 40, "a step took {taken} rows");
        assert_eq!(u64::from(took.encoded_rows), taken);
        // every copy written into room the thread kept from the step before (O202)
        assert_eq!(made, 0, "a warmed step of {taken} rows allocated {made} times");
    }
}

#[cfg(test)]
mod draws_tests {
    use super::{fold_room_over, FoldAhead, FoldRoom, PageDraws};
    use crate::server::budget::Budget;
    use crate::server::steps::STEP;
    use crate::server::tables::storage::fs::map::ArchiveEntry;
    use glommio::LocalExecutorBuilder;

    /// A fold's room draws each piece it makes past the room its page drew ahead only where the piece
    /// does not fit there, gives each record of the base back once the fold has passed it, never more
    /// than the page counts held for its reads, and gives the rest back at its end, so its page holds
    /// its pieces alone once it is done
    /// ([O168](../../../../docs/src/appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made))
    #[test]
    fn a_fold_room_gives_each_record_back_as_it_passes_it() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                const MIB: u64 = 1 << 20;
                let budget = Budget::new("a test's scan budget", 8 * MIB);
                // a page that read three records of a mebibyte and a fragment of a quarter, and drew
                // a record's room ahead with them, as a wave draws a chain with fragments
                let mut draws = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0);
                let reads = 3 * MIB + MIB / 4;
                draws.cover_ahead(reads, MIB + MIB / 4).await.expect("the budget has room");
                assert_eq!(budget.used(), 4 * MIB + MIB / 2);
                {
                    let mut room = FoldRoom::new(Some(&mut draws), vec![MIB, MIB, MIB], vec![MIB / 4], reads);
                    // the first record's pieces fit in the room drawn ahead, which draws nothing more
                    for _ in 0..16 {
                        room.made(64 << 10).await.expect("inside the room drawn");
                    }
                    // passed, the record gives its read back, and the next record's pieces take it
                    room.passed(0);
                    for _ in 0..16 {
                        room.made(64 << 10).await.expect("inside the room given back");
                    }
                    room.passed(1);
                    // the fragment's rows land in the pieces too, inside the room drawn for them
                    for _ in 0..20 {
                        room.made(64 << 10).await.expect("inside the room");
                    }
                    room.passed(2);
                    // a record past those the base names gives nothing back
                    room.passed(3);
                    room.ended();
                }
                // the reads drew no more than their room ahead, and once given back the page holds its
                // pieces alone
                assert_eq!(budget.used(), 4 * MIB + MIB / 2);
                assert_eq!(draws.held, 52 * (64 << 10));
                // a fold whose records need more than the page counts for its reads, as a read that
                // followed a moved partition, gives back what was counted and never more
                let mut moved = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0);
                moved.cover(MIB).await.expect("the budget has room");
                let mut room = FoldRoom::new(Some(&mut moved), vec![3 * MIB / 4, 3 * MIB / 4], Vec::new(), MIB);
                room.passed(0);
                room.passed(1);
                room.ended();
                assert_eq!(moved.held, 0);
                // and a fold that draws nothing gives nothing back
                let mut unbudgeted = FoldRoom::unbudgeted();
                unbudgeted.made(8 * MIB).await.expect("nothing drawn");
                unbudgeted.passed(0);
                unbudgeted.ended();
                drop(moved);
                drop(draws);
                assert_eq!(budget.used(), 0);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A fold's room gives back what its page drew for each part once the fold has passed it, keeps
    /// what was drawn for a part or a record it hands out where it lies as that piece's, never giving
    /// it back nor drawing it again, and gives the rest back at its end, never more than the page counts
    /// held; a room that draws nothing counts no part
    /// ([Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
    #[test]
    fn a_fold_room_gives_each_part_back_and_keeps_what_it_hands_out() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                const MIB: u64 = 1 << 20;
                let budget = Budget::new("a test's scan budget", 16 * MIB);
                // a page whose steps took four parts, the third a lone row of 4 MiB, and that read two
                // records, the second a lone row of 2 MiB, with a record's room and a step's ahead
                let mut draws = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0);
                let parts = vec![MIB / 4, MIB / 4, 4 * MIB, MIB / 4];
                let drawn_parts: u64 = parts.iter().sum();
                draws.cover(drawn_parts).await.expect("the budget has room");
                let reads = MIB / 2 + 2 * MIB;
                let ahead = MIB / 2 + (64 << 10);
                draws.cover_ahead(reads, ahead).await.expect("the budget has room");
                {
                    let mut room = FoldRoom::new(Some(&mut draws), vec![MIB / 2, 2 * MIB], Vec::new(), reads);
                    room.parts(parts);
                    // the first part's pieces in the room drawn ahead, then the part let go
                    room.made(MIB / 4).await.expect("inside the room drawn ahead");
                    room.part_passed(0);
                    // the second's in the room the first gave back
                    room.made(MIB / 4).await.expect("inside the room given back");
                    room.part_passed(1);
                    // the lone part handed out where it lies: nothing given back, nothing drawn
                    room.kept_part(2);
                    // the first record passed, and the second, a lone row, handed out where it lies
                    room.passed(0);
                    room.kept_record(1);
                    // the last part's pieces, and the part let go
                    room.made(MIB / 4).await.expect("inside the room");
                    room.part_passed(3);
                    // a part past those it counts gives nothing back
                    room.part_passed(4);
                    room.ended();
                }
                // the page holds the three pieces it made and the two it handed out where they lay, and
                // never drew past its parts, its reads and the room ahead
                assert_eq!(draws.held, 3 * (MIB / 4) + 4 * MIB + 2 * MIB);
                assert_eq!(budget.used(), drawn_parts + reads + ahead);
                // a fold shed part way gives back every part and read it still holds at its end
                let mut shed = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0);
                shed.cover(2 * MIB).await.expect("the budget has room");
                let mut room = FoldRoom::new(Some(&mut shed), vec![MIB], Vec::new(), MIB);
                room.parts(vec![MIB / 2, MIB / 2]);
                room.part_passed(0);
                room.ended();
                assert_eq!(shed.held, 0);
                // and a room that draws nothing counts no parts, giving back nothing
                let mut unbudgeted = FoldRoom::unbudgeted();
                unbudgeted.parts(vec![MIB]);
                unbudgeted.part_passed(0);
                unbudgeted.kept_part(0);
                unbudgeted.kept_record(0);
                unbudgeted.ended();
                drop(shed);
                drop(draws);
                assert_eq!(budget.used(), 0);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A record of an archive of `size` bytes, for a fold's room
    ///
    /// # Arguments
    ///
    /// * `size` - Its bytes
    fn entry(size: usize) -> ArchiveEntry {
        // where it lies says nothing of the room its rows need
        ArchiveEntry {
            key: 0,
            archive: uuid::Uuid::nil(),
            offset: 0,
            size,
        }
    }

    /// A fold's room ahead names the most its fragments' rows could need and the least, which leaves
    /// out every fragment of a step's bytes or more as a lone row its fold hands out where it lies, and
    /// a page draws the least only where the most and the partition's own hold could never fit the
    /// whole budget, judged by the partition alone
    /// ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md))
    #[test]
    fn a_fold_room_falls_back_to_its_least_only_past_the_budget() {
        const MIB: u64 = 1 << 20;
        let step = STEP as u64;
        // a base of a record of a quarter mebibyte and one past the bound, a small fragment and one of
        // 1.8 MB
        let base = [entry(256 << 10), entry(8 << 20)];
        let fragments = [entry(4 << 10), entry(1_800_000)];
        let room = fold_room_over(base.iter(), &fragments, 1 << 20);
        // the most counts every fragment beside the largest record within the bound and a step, and the
        // least the small fragment alone
        assert_eq!(room.most, (256 << 10) + (4 << 10) + 1_800_000 + step);
        assert_eq!(room.least, (256 << 10) + (4 << 10) + step);
        // a fragment just under a step is counted in both, and one at a step in the most alone
        let edge = fold_room_over(std::iter::empty(), &[entry(STEP - 1), entry(STEP)], 1 << 20);
        assert_eq!(edge.most, (STEP as u64 - 1) + step + step);
        assert_eq!(edge.least, (STEP as u64 - 1) + step);
        // the most wherever it fits the budget beside the partition's own hold, the least only past it
        let limit = 3 * MIB;
        assert_eq!(room.beside(MIB / 2, limit), room.most);
        assert_eq!(room.beside(limit - room.most, limit), room.most);
        assert_eq!(room.beside(limit - room.most + 1, limit), room.least);
        assert_eq!(room.beside(2 * MIB, limit), room.least);
        // nothing overflows, and a partition with no fragment needs no room either way
        assert_eq!(room.beside(u64::MAX, limit), room.least);
        assert_eq!(FoldAhead::default().beside(MIB, limit), 0);
        assert_eq!(room.beside(MIB, u64::MAX), room.most);
    }

    /// A fold's room keeps what a fragment's read drew as the piece it hands the fragment out as, a
    /// lone row, never giving it back nor drawing it again, and gives the other fragments' back at its
    /// end, never more than the page counts held for its reads
    /// ([item 481](../../../../docs/src/appendix/resolved/fragment-row-held-once.md))
    #[test]
    fn a_fold_room_keeps_a_fragment_it_hands_out() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                const MIB: u64 = 1 << 20;
                let budget = Budget::new("a test's scan budget", 8 * MIB);
                // a page that read a record of a quarter mebibyte, a small fragment and a lone row's of
                // 2 MiB, with the least room ahead: a record's and the small fragment's and a step's
                let mut draws = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0);
                let reads = MIB / 4 + (4 << 10) + 2 * MIB;
                let ahead = MIB / 4 + (4 << 10) + (64 << 10);
                draws.cover_ahead(reads, ahead).await.expect("the budget has room");
                {
                    let mut room = FoldRoom::new(Some(&mut draws), vec![MIB / 4], vec![4 << 10, 2 * MIB], reads);
                    // the record's rows and the small fragment's made into a piece inside the room
                    room.made(MIB / 4 + (4 << 10)).await.expect("inside the room drawn ahead");
                    room.passed(0);
                    // the lone row's fragment handed out where it lies: nothing given back, nothing drawn
                    room.kept_fragment(1);
                    // a fragment past those it counts keeps nothing
                    room.kept_fragment(2);
                    room.ended();
                }
                // the page holds the piece it made and the fragment it handed out, and drew no more
                // than its reads and the room ahead
                assert_eq!(draws.held, MIB / 4 + (4 << 10) + 2 * MIB);
                assert_eq!(budget.used(), reads + ahead);
                // a fold whose fragments need more than the page counts for its reads keeps what was
                // counted and never more
                let mut moved = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 0);
                moved.cover(MIB).await.expect("the budget has room");
                let mut room = FoldRoom::new(Some(&mut moved), Vec::new(), vec![2 * MIB], MIB);
                room.kept_fragment(0);
                room.ended();
                assert_eq!(moved.held, MIB);
                // and a room that draws nothing keeps nothing
                let mut unbudgeted = FoldRoom::unbudgeted();
                unbudgeted.kept_fragment(0);
                unbudgeted.ended();
                drop(moved);
                drop(draws);
                assert_eq!(budget.used(), 0);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A scan page's reads draw only what passes what it holds and drew, keep the permits, and
    /// are shed past the budget (F118)
    #[test]
    fn a_pages_reads_draw_past_what_it_was_admitted_with() {
        LocalExecutorBuilder::default()
            .spawn(|| async move {
                let budget = Budget::new("a test's scan budget", 4 << 20);
                // admitted with a megabyte drawn, its capture holding half of it
                let admitted = budget.try_draw(crate::shared::levels::LatencyLevel::Bulk, 1 << 20).expect("fits");
                let mut draws = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 1 << 20, 512 << 10);
                // a read inside what it drew draws nothing more
                draws.cover(256 << 10).await.expect("inside what was drawn");
                assert!(draws.permits.is_empty());
                assert_eq!(budget.used(), 1 << 20);
                // one past it draws the excess alone
                draws.cover(1 << 20).await.expect("the budget has room");
                assert_eq!(draws.permits.len(), 1);
                assert_eq!(budget.used(), (1 << 20) + (768 << 10));
                // and one past the whole budget is shed, never drawing past it
                let shed = draws.cover(8 << 20).await.expect_err("drew past the budget");
                assert!(shed.never_fits());
                assert!(budget.used() <= budget.limit());
                drop(draws);
                drop(admitted);
                assert_eq!(budget.used(), 0);
            })
            .expect("an executor")
            .join()
            .expect("the test ran");
    }

    /// A partition's first piece projects what its page will hold of it: its parts, the whole
    /// partition's count at the piece's own bytes a counted byte, ~~twice~~ once since its fold lets each
    /// part go as it passes it (item 377), and an overlay's archive read and the room its fold makes
    /// pieces in beside them; and a page refuses at once, drawing nothing, what it could never hold
    /// beside what it holds
    /// ([O163](../../../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused),
    /// [Resolved #377](../../../../docs/src/appendix/resolved/resident-row-held-once.md))
    #[test]
    fn a_first_piece_projects_its_partitions_hold() {
        const STEP: u64 = 64 << 10;
        // a piece encoded to what its table counted: the partition's count once, and a step's room
        assert_eq!(super::projected_hold(64 << 10, 64 << 10, 1 << 20, 0, STEP), Some((1 << 20) + STEP));
        // a count that runs over its rows' bytes by a quarter is scaled down by the piece's own ratio,
        // so a partition counted at 1.25 MiB and encoding to 1 MiB projects 1 MiB, not 1.25
        assert_eq!(super::projected_hold(64 << 10, 80 << 10, 1_310_720, 0, 0), Some(1 << 20));
        // and one that runs under is scaled up
        assert_eq!(super::projected_hold(80 << 10, 64 << 10, 1 << 20, 0, 0), Some(1_310_720));
        // an overlay's archive read and the room its fold makes pieces in are held beside the parts
        assert_eq!(super::projected_hold(64 << 10, 64 << 10, 1 << 20, 520 << 10, 576 << 10), Some((1 << 20) + (1096 << 10)));
        // a piece its table counted as nothing gives no ratio
        assert_eq!(super::projected_hold(64 << 10, 0, 1 << 20, 0, 0), None);
        // nothing overflows, however large the count
        assert_eq!(super::projected_hold(u64::MAX, 1, u64::MAX, u64::MAX, u64::MAX), Some(u64::MAX));
        // a page holding a piece refuses the rest of a projection past the budget, its need the whole
        let budget = Budget::new("a test's scan budget", 2 << 20);
        let draws = PageDraws::new(budget.clone(), crate::shared::levels::LatencyLevel::Bulk, 0, 64 << 10);
        let hold = super::projected_hold(64 << 10, 64 << 10, 2560 << 10, 0, STEP).expect("a ratio");
        let shed = draws.refuse_past(hold - (64 << 10)).expect_err("a page past the budget held it");
        assert!(shed.never_fits());
        assert_eq!((shed.needed, shed.limit), ((2560 << 10) + STEP, 2 << 20));
        // and holds one within it, ~~768 KiB~~ 1.5 MiB since its parts are held once, drawing nothing
        // either way
        let hold = super::projected_hold(64 << 10, 64 << 10, 1536 << 10, 0, STEP).expect("a ratio");
        draws.refuse_past(hold - (64 << 10)).expect("a projection within the budget was refused");
        assert_eq!(budget.used(), 0);
    }
}

/// A walked partition of an unsorted table as its one row
///
/// # Arguments
///
/// * `bytes` - The walked partition's archived bytes
///
/// # Errors
///
/// Fails if the bytes do not validate as a partition of the table, or hold no live row.
pub fn walked_unsorted<R: ShoalUnsortedTable>(bytes: &[u8]) -> Result<R, ServerError>
where
    for<'a> <UnsortedPartition<R> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    // where it lies when it is at a boundary, as every walked record is, then validated before
    // anything is read (F134)
    let bytes = placed(bytes);
    let partition = <UnsortedPartition<R> as RkyvSupport>::access(&bytes)?;
    match &partition.row {
        ArchivedMaybeRow::Row(row) => Ok(<R as RkyvSupport>::deserialize(row)?),
        // a walk never hands out a deleted row
        ArchivedMaybeRow::Tombstone => Err(ServerError::GlommioGeneric(
            "a walked partition holds no live row".to_string(),
        )),
    }
}

/// A walked partition of a sorted table as its live rows, in sort order
///
/// # Arguments
///
/// * `bytes` - The walked partition's archived bytes
///
/// # Errors
///
/// Fails if the bytes do not validate as a partition of the table.
pub fn walked_sorted<R: ShoalSortedTable>(bytes: &[u8]) -> Result<Vec<R>, ServerError>
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
    for<'a> <SortedPartition<R> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    // where it lies when it is at a boundary, as every walked record is, then validated before
    // anything is read (F134)
    let bytes = placed(bytes);
    let partition = <SortedPartition<R> as RkyvSupport>::access(&bytes)?;
    // every live row, in the order the partition keeps them
    partition
        .live_row_values()
        .map(|row| <R as RkyvSupport>::deserialize(row).map_err(ServerError::from))
        .collect()
}

/// A walked partition of a sorted table as its live rows, in sort order, every piece of it read
///
/// A scan's page hands a partition it folded a step at a time out in pieces, each a partition of a
/// stretch of its rows ([F127](../../../../docs/src/features/folds-in-steps.md)), so a reader of a
/// sorted table's walked partitions reads every piece.
///
/// # Arguments
///
/// * `partition` - The walked partition
///
/// # Errors
///
/// Fails if a piece does not validate as a partition of the table.
pub fn walked_rows<R: ShoalSortedTable>(partition: &WalkedPartition) -> Result<Vec<R>, ServerError>
where
    <<R as ShoalSortedTable>::Sort as Archive>::Archived: Ord,
    for<'a> <SortedPartition<R> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    <R as Archive>::Archived: rkyv::Deserialize<R, Strategy<rkyv::de::Pool, rkyv::rancor::Error>>,
{
    // each piece's live rows, the pieces in sort order
    let mut rows = Vec::new();
    for piece in partition.pieces() {
        rows.extend(walked_sorted::<R>(piece)?);
    }
    Ok(rows)
}

/// A walked partition of a bucket's `StripeMeta` table, as the object layer reasons about it
///
/// A walked partition is a snapshot's record, an unsorted partition holding one live row, so its
/// row is read by the same conversion a `StripeMeta` answer is
/// ([F87](../../../../docs/src/features/tablet-walk.md)).
///
/// # Arguments
///
/// * `bytes` - The walked partition's archived bytes
///
/// # Errors
///
/// Fails if the bytes do not validate as a partition of the table, or hold no live row.
pub fn walked_stripe<M: ObjectQueries>(bytes: &[u8]) -> Result<StripeRow, ServerError>
where
    for<'a> <UnsortedPartition<M::StripeMeta> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    // where it lies when it is at a boundary, as every walked record is, then validated before
    // anything is read (F134)
    let bytes = placed(bytes);
    let partition = <UnsortedPartition<M::StripeMeta> as RkyvSupport>::access(&bytes)?;
    match &partition.row {
        ArchivedMaybeRow::Row(row) => Ok(M::stripe_row(row)),
        // a walk never hands out a deleted row
        ArchivedMaybeRow::Tombstone => Err(ServerError::GlommioGeneric(
            "a walked stripe partition holds no live row".to_string(),
        )),
    }
}

/// A walked partition of a bucket's `ObjectMeta` table, as the object layer reasons about it: what
/// reclamation reads every entry of a tablet by (M20)
///
/// # Arguments
///
/// * `bytes` - The walked partition's archived bytes
///
/// # Errors
///
/// Fails if the bytes do not validate as a partition of the table, or hold no live row.
pub fn walked_object<M: ObjectQueries>(bytes: &[u8]) -> Result<crate::shared::objects::ObjectRow, ServerError>
where
    for<'a> <UnsortedPartition<M::ObjectMeta> as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
{
    // where it lies when it is at a boundary, as every walked record is, then validated before
    // anything is read (F134)
    let bytes = placed(bytes);
    let partition = <UnsortedPartition<M::ObjectMeta> as RkyvSupport>::access(&bytes)?;
    match &partition.row {
        ArchivedMaybeRow::Row(row) => Ok(M::object_row(row)),
        // a walk never hands out a deleted row
        ArchivedMaybeRow::Tombstone => Err(ServerError::GlommioGeneric(
            "a walked object partition holds no live row".to_string(),
        )),
    }
}

/// A walked partition's bytes where an archive can be accessed from them
/// ([F134](../../../../docs/src/features/walked-records-uncopied.md))
pub(super) enum Placed<'a> {
    /// Where they lie, at a sixteen byte boundary
    InPlace(&'a [u8]),
    /// A copy, of bytes that lie off one
    Copied(AlignedVec),
}

impl std::ops::Deref for Placed<'_> {
    type Target = [u8];

    /// The bytes, wherever they are
    fn deref(&self) -> &[u8] {
        match self {
            Placed::InPlace(bytes) => bytes,
            Placed::Copied(copied) => copied,
        }
    }
}

/// A walked partition's bytes where they lie if an archive can be accessed from them there, which
/// every walked record can, or a copy of them that can
///
/// # Arguments
///
/// * `bytes` - The bytes
pub(super) fn placed(bytes: &[u8]) -> Placed<'_> {
    // rkyv lays a u128 at a sixteen byte boundary, so bytes that start off one are copied
    if (bytes.as_ptr() as usize) % RECORD_BYTES_ALIGN == 0 {
        Placed::InPlace(bytes)
    } else {
        Placed::Copied(aligned(bytes))
    }
}

/// Copy a read's bytes into a buffer a partition can be accessed from
///
/// # Arguments
///
/// * `bytes` - The bytes
#[must_use]
pub fn aligned(bytes: &[u8]) -> AlignedVec {
    // rkyv lays a u128 at a sixteen byte boundary, which a plain vector does not promise
    let mut aligned = AlignedVec::with_capacity(bytes.len());
    aligned.extend_from_slice(bytes);
    aligned
}

#[cfg(test)]
mod split_tests {
    use super::{clamp_parts, span_meets, SortKeys, Span, WalkPart};
    use crate::server::tables::partitions::Look;
    use crate::server::ServerError;
    use rkyv::util::AlignedVec;
    use std::cmp::Ordering;

    /// A sort key of these tests: a u64 in big-endian bytes, which order as the integer does
    ///
    /// # Arguments
    ///
    /// * `at` - The key
    fn sort(at: u64) -> AlignedVec {
        let mut bytes = AlignedVec::with_capacity(8);
        bytes.extend_from_slice(&at.to_be_bytes());
        bytes
    }

    /// The order of two of these tests' sort keys, as a table's `WalkOrder` says it
    ///
    /// # Arguments
    ///
    /// * `_key` - The partition key, for an error
    /// * `left` - One key
    /// * `right` - The other
    fn order(_key: u64, left: &[u8], right: &[u8]) -> Result<Ordering, ServerError> {
        // big-endian bytes order as their integers
        Ok(left.cmp(right))
    }

    /// The span of one of these tests' parts: its own first row's key in its first eight bytes, none for a
    /// part whose bytes say no key
    ///
    /// # Arguments
    ///
    /// * `_key` - The partition key, for an error
    /// * `look` - A look at the part's rows
    fn span(_key: u64, look: Look<'_>) -> Result<Span, ServerError> {
        // a part of zeroes says no first row
        let bytes = look.as_bytes();
        match bytes.get(..8) {
            Some(first) if first.iter().any(|byte| *byte != 0) => {
                let first = u64::from_be_bytes(first.try_into().expect("eight bytes"));
                Ok(Some((sort(first), sort(first))))
            }
            _ => Ok(None),
        }
    }

    /// These tests' way to order and read sort keys
    fn keys() -> SortKeys {
        SortKeys { order, span }
    }

    /// A part of a planned partition: rows of some bytes between two keys
    ///
    /// # Arguments
    ///
    /// * `after` - The key it starts after, none for the partition's first row
    /// * `last` - The key it ends at, none for the partition's end
    /// * `bytes` - The bytes its rows take
    fn part(after: Option<u64>, last: Option<u64>, bytes: usize) -> WalkPart {
        let mut rows = AlignedVec::with_capacity(bytes);
        rows.extend_from_slice(&vec![0u8; bytes]);
        WalkPart {
            rows: Some(rows.into()),
            overlay: true,
            after: after.map(sort),
            last: last.map(sort),
            drawn: bytes as u64,
        }
    }

    /// The bounds of some parts, as keys, for an assertion
    ///
    /// # Arguments
    ///
    /// * `parts` - The parts
    fn bounds(parts: &[WalkPart]) -> Vec<(Option<u64>, Option<u64>)> {
        let key = |bytes: &AlignedVec| u64::from_be_bytes(bytes.as_slice().try_into().expect("eight bytes"));
        parts
            .iter()
            .map(|part| (part.after.as_ref().map(key), part.last.as_ref().map(key)))
            .collect()
    }

    /// Parts clamped at a cut keep only rows at or before it: a part that starts at or past it is
    /// dropped and its bytes said, the one it lies in ends at it, the parts before it are left alone,
    /// and parts sharing one cursor, a partition's records shared, each end at it
    /// ([O172](../../../../docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page))
    #[test]
    fn parts_clamped_at_a_cut_keep_only_rows_at_or_before_it() -> Result<(), ServerError> {
        // contiguous pieces, the cut inside the second
        let mut parts = vec![part(Some(10), Some(20), 100), part(Some(20), Some(30), 200), part(Some(30), None, 400)];
        let dropped = clamp_parts(7, &mut parts, &sort(25), keys())?;
        assert_eq!(dropped, 400);
        assert_eq!(bounds(&parts), vec![(Some(10), Some(20)), (Some(20), Some(25))]);
        // a cut at a part's own end leaves it, and drops the part that starts there
        let mut parts = vec![part(None, Some(20), 100), part(Some(20), None, 200)];
        let dropped = clamp_parts(7, &mut parts, &sort(20), keys())?;
        assert_eq!(dropped, 200);
        assert_eq!(bounds(&parts), vec![(None, Some(20))]);
        // records shared under one cursor each end at the cut, none dropped
        let mut parts = vec![part(Some(5), None, 10), part(Some(5), None, 20), part(Some(5), None, 30)];
        let dropped = clamp_parts(7, &mut parts, &sort(9), keys())?;
        assert_eq!(dropped, 0);
        assert_eq!(bounds(&parts), vec![(Some(5), Some(9)); 3]);
        // a part whose step began before the cut but whose own rows all lie past it, a lone row a
        // step took before the page knew its cut, keeps its bounds, under which the archive's rows lie,
        // and lets its own rows go (item 377)
        let mut lone = part(Some(20), None, 64);
        let mut rows = lone.rows.take().expect("rows").into_vec();
        rows.as_mut_slice()[..8].copy_from_slice(&40u64.to_be_bytes());
        lone.rows = Some(rows.into());
        let mut parts = vec![part(Some(10), Some(20), 100), lone];
        let dropped = clamp_parts(7, &mut parts, &sort(25), keys())?;
        assert_eq!(dropped, 64);
        assert_eq!(bounds(&parts), vec![(Some(10), Some(20)), (Some(20), Some(25))]);
        assert!(parts[1].rows.is_none() && parts[1].drawn == 0, "the rows past the cut were kept");
        assert!(parts[0].rows.is_some(), "a part within the cut lost its rows");
        Ok(())
    }

    /// A fragment meets a window only where its keys reach past the window's start and begin at or
    /// before its end, either bound open (O172)
    #[test]
    fn a_fragment_meets_a_window_only_where_its_keys_do() -> Result<(), ServerError> {
        // the window (10, 20]
        let (after, cut) = (Some(sort(10)), Some(sort(20)));
        let meets = |first: u64, last: u64| span_meets(7, order, &sort(first), &sort(last), after.as_ref(), cut.as_ref());
        assert!(!meets(1, 10)?, "wholly at or before the window's start");
        assert!(meets(1, 11)?, "reaching into it");
        assert!(meets(12, 18)?, "inside it");
        assert!(meets(20, 40)?, "starting at its end");
        assert!(!meets(21, 40)?, "wholly past it");
        // a window from the partition's first row, or to its end
        assert!(span_meets(7, order, &sort(1), &sort(2), None, cut.as_ref())?);
        assert!(span_meets(7, order, &sort(30), &sort(40), after.as_ref(), None)?);
        Ok(())
    }
}

#[cfg(test)]
mod fit_tests {
    use super::{held_capture, page_fit, ArchiveEntry, Captured, ChainEntry, Fit};
    use uuid::Uuid;

    /// A chain of one record of some bytes
    ///
    /// # Arguments
    ///
    /// * `size` - The record's bytes
    fn single(size: usize) -> ChainEntry {
        ChainEntry::single(ArchiveEntry {
            key: 7,
            archive: Uuid::nil(),
            offset: 0,
            size,
        })
    }

    /// A chain of a base and one piece after it, each of some bytes
    ///
    /// # Arguments
    ///
    /// * `size` - Each record's bytes
    fn pieced(size: usize) -> ChainEntry {
        let mut chain = single(size);
        chain.pieces.push(ArchiveEntry {
            key: 7,
            archive: Uuid::nil(),
            offset: 4_096,
            size,
        });
        chain
    }

    /// A planned resident partition of some bytes, over an archive or not
    ///
    /// # Arguments
    ///
    /// * `estimate` - Its bytes as its table counts them
    /// * `overlay` - Whether it is new rows over an archive
    fn planned(estimate: u64, overlay: bool) -> Captured {
        Captured::Planned {
            overlay,
            live: true,
            estimate,
        }
    }

    /// A partition's fit to its page is judged by reference as the page judged it before O189: it ends a
    /// page that covered a key and has too little left, is handed out whole when it fits or cannot be
    /// cut, an overlay judged with the archive under it, and is cut only when sorted and too large for
    /// any page, or when the page goes on inside it
    /// ([O189](../../../../docs/src/appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows))
    #[test]
    fn a_partitions_fit_is_judged_by_reference() {
        // a page of 10,000 bytes holding 9,000, a key covered: 1,000 left
        let (max, held) = (10_000, 9_000);
        // a planned partition that fits, and one that does not, which ends the page
        assert_eq!(page_fit(Some(&planned(900, false)), None, false, false, max, held, true, false), Fit::Whole);
        assert_eq!(page_fit(Some(&planned(1_100, false)), None, false, false, max, held, true, false), Fit::Ends);
        // the page's first partition is handed out whatever it holds
        assert_eq!(page_fit(Some(&planned(1_100, false)), None, false, false, max, held, false, false), Fit::Whole);
        // an overlay is known by its own rows and the archive under them (item 476)
        let under = single(500);
        assert_eq!(page_fit(Some(&planned(600, true)), Some(&under), false, false, max, held, true, false), Fit::Ends);
        assert_eq!(page_fit(Some(&planned(600, false)), Some(&under), false, false, max, held, true, false), Fit::Whole);
        // a counted partition as its encoded copy would be, never cut however large (O184)
        let counted = Captured::Counted { rows: 3, overlay: false, estimate: 50_000 };
        assert_eq!(page_fit(Some(&counted), None, false, true, max, 0, false, false), Fit::Whole);
        assert_eq!(page_fit(Some(&counted), None, false, true, max, held, true, false), Fit::Ends);
        // an archived partition by its chain's bytes
        assert_eq!(page_fit(None, Some(&single(800)), false, false, max, held, true, false), Fit::Whole);
        assert_eq!(page_fit(None, Some(&single(1_200)), false, false, max, held, true, false), Fit::Ends);
        // too large for any page: cut when sorted and in memory, or archived in more than a record
        assert_eq!(page_fit(Some(&planned(20_000, false)), None, false, true, max, 0, false, false), Fit::Cut);
        assert_eq!(page_fit(Some(&planned(20_000, false)), None, false, false, max, 0, false, false), Fit::Whole);
        assert_eq!(page_fit(None, Some(&pieced(15_000)), false, true, max, 0, false, false), Fit::Cut);
        assert_eq!(page_fit(None, Some(&single(30_000)), false, true, max, 0, false, false), Fit::Whole);
        // an archived partition its entry counts is never cut however large, and ends a page it does not
        // fit as a read of it would (O203)
        assert_eq!(page_fit(None, Some(&pieced(15_000)), false, true, max, 0, false, true), Fit::Whole);
        assert_eq!(page_fit(None, Some(&pieced(15_000)), false, true, max, held, true, true), Fit::Ends);
        // a shadow is handed out as it is, and a page going on inside a partition is cut
        assert_eq!(page_fit(Some(&Captured::Shadow), None, false, true, max, held, true, false), Fit::Whole);
        assert_eq!(page_fit(Some(&planned(10, false)), None, true, true, max, 0, true, false), Fit::Cut);
    }

    /// A held answer that needs no fold is the partition's capture as it stands, and any other is given
    /// back for its step to take, as `encode_in_steps` takes each (O189)
    #[test]
    fn a_held_answer_is_taken_as_its_step_would_take_it() {
        // a shadow and a dropped row are taken as they stand
        assert!(matches!(held_capture(Some(Some(Captured::Shadow))), Ok(Captured::Shadow)));
        assert!(matches!(
            held_capture(Some(Some(Captured::Dropped { estimate: 9 }))),
            Ok(Captured::Dropped { estimate: 9 })
        ));
        // no answer, a partition resident no longer, and one still planned are the step's
        assert!(matches!(held_capture(None), Err(None)));
        assert!(matches!(held_capture(Some(None)), Err(Some(None))));
        assert!(matches!(
            held_capture(Some(Some(planned(5, false)))),
            Err(Some(Some(Captured::Planned { estimate: 5, .. })))
        ));
    }
}
