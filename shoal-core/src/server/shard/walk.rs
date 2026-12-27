//! A walk of one tablet's rows on the shard hosting it, a page at a time
//!
//! A driver on the shard that leads a tablet's group - M16's backfill, M17's light scrub, M20's
//! reclamation - asks for a tablet's rows by tablet and by key range, a page at a time, with the
//! last key of the page before as its cursor ([F87](../../../../docs/src/features/tablet-walk.md)).
//! An admin read asks the same of the copy a node holds. Either way the page is a message to the
//! shard's loop: the loop routes it to the executor hosting the tablet, checks the copy against
//! its group, has the table capture the page and reads it on a task of its own, and checks the
//! copy again before it answers.
//!
//! # Invariants
//!
//! **A page is never read from a copy that is not whole.** A copy that is starting, down,
//! installing a snapshot or quarantined is refused by name before the page is captured, and a
//! page whose copy began an install or was quarantined while it read is refused when it lands,
//! since its reads may have met the install's files.
//!
//! **A page is never older than the walk's floor.** Each page reports the applied index its copy
//! had reached when it began, and a page asked `at_least` an index its copy has not reached is
//! refused with where the copy is, so a walk resumed on another copy or after a restart never
//! steps back past what an earlier page saw.
//!
//! **The loop never waits on a page.** The capture is synchronous and bounded by the page; the
//! reads run off the loop and post their outcome back: a driver's in the shard's medium queue, a
//! scan's in its scan queue in 64 KiB steps ([F117](../../../../docs/src/features/scan-class.md)).
//!
//! **No buffer of a scan's page is allocated past its node's scan budget**: its bytes are drawn
//! before it reaches the loop, or where it is admitted, its capture's excess before its reads, and
//! each archived record before it is read; the permits travel with the page and drop with its
//! bytes ([F118](../../../../docs/src/features/scan-budget.md)).
//!
//! **A scan's page is captured only when the loop is idle**, from the loop's second inbox, and
//! everything its page reports - the copy's group, installs, boundary and leadership - is taken at
//! that capture, its copy checked again there; admission only refuses early.
//!
//! **A scan never takes a driver's admission.** A page is admitted by its class's count: a
//! driver's or an operator's by [`PAGES_IN_FLIGHT`], a scan's by `scans.pages_in_flight`, so a
//! client's scan of a table never sheds the backfill that brings a stale copy current
//! ([F116](../../../../docs/src/features/scan-admission.md)).

use glommio::TaskQueueHandle;
use kanal::AsyncSender;
use openraft_rt::WatchReceiver as _;
use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{event, instrument, Level};
use uuid::Uuid;

use super::idle::IdleStep;
use super::{control_reply, Shard, ADMIN_TIMEOUT};
use crate::server::authorize::not_an_admin;
use crate::server::database::ShoalDatabase;
use crate::server::errors::ShoalError;
use crate::server::messages::{Reply, ReplyKind, ServerMsg};
use crate::server::shard::ShardContact;
use crate::server::tables::walk::{
    CountedPartitions, KeptRecords, NamedKeys, PageDraws, PartitionBody, ReadOn, WalkBounds, WalkKept, WalkRows,
    WalkedPartition, CAPTURE_KEYS_MAX, NAMED_KEYS_MAX, PACED_BOUND,
};
use crate::server::ServerError;
use crate::shared::identity::{GroupId, NodeId, TableId};
use crate::shared::objects::{Attributes, Floor, Geometry, ObjectEntry, ObjectState};
use crate::shared::placement::{tablet_range, TABLET_COUNT};
use crate::server::budget::{Permit, Shed, DRAW_WAIT};
use crate::server::conf::Scans;
use crate::server::faults;
use crate::server::scan_shares::{FairShare, PrincipalHolds, ScanPrincipal};
use crate::server::scans::{OwedPage, PagePace, PageWatch, ReadAt};
use crate::shared::levels::LatencyLevel;
use crate::shared::protocol::scan::{ScanEnded, SCAN_PAGES_A_CONNECTION, SCAN_SHED_WAIT_LEAST};
use crate::server::step_clock::{PolledCpu, StepClock};
use crate::server::steps::{Steps, STEP};
use crate::shared::protocol::admin::{
    AdminError, AdminKind, AdminOutcome, AdminRequest, AdminResponse, WalkAnswer, WalkClass, WalkedStripe,
    SCAN_MAX_BYTES, WALK_DEFAULT_BYTES, WALK_DEFAULT_LIMIT, WALK_MAX_BYTES, WALK_MAX_LIMIT,
};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::stats::{
    CaptureParts, PollHolds, ScanFigures, StepKind, StepSample, WalkClassFigures, STEP_BOUNDS_US,
};
use crate::shared::stripes::StripeRow;
use shoal_channel::KeptReceiver;

/// How many of its drivers' and operators' pages one shard reads at once before it sheds another
///
/// A scan's pages are counted apart, by `scans.pages_in_flight`
/// ([F116](../../../../docs/src/features/scan-admission.md)).
pub const PAGES_IN_FLIGHT: usize = 2;

/// How long a driver waits on a page before it calls the shard silent
const PAGE_TIMEOUT: Duration = Duration::from_secs(30);

/// What an encode step aims to hold its loop for: half of W12's 100 µs a step, so a row that
/// costs more than its table's steps have shown still leaves the step under it
/// ([item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md))
pub const ENCODE_TIME: Duration = Duration::from_micros(50);

/// The rows a step of a table's partition takes before the table's steps on its shard have shown
/// what a row costs: 32 of the slowest rows the lab has seen hold a Zen1 host's loop about 20 µs
pub const ENCODE_ROWS_FIRST: usize = 32;

/// How long an encode step's copy of a piece's rows may hold its loop: half of [`ENCODE_TIME`],
/// since the encode and the drop of the copied rows after it cost about as much again and cannot
/// be cut ([item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md))
pub const ENCODE_COPY_TIME: Duration = Duration::from_micros(25);

/// The most rows a first step takes a partition whole and uncopied, which no deadline can cut:
/// twice what 32 of the slowest rows the lab has seen hold a Zen1 host's loop for, copy included,
/// and encoding alone is about half of that (item 350)
pub const ENCODE_ROWS_WHOLE: usize = 2 * ENCODE_ROWS_FIRST;

/// The fewest rows a step must have encoded for its time to say what a row costs, so the step's
/// lookup of its key is no large part of what it shows
const ENCODE_ROWS_LEARNED: u32 = 8;

/// The most planned partitions one encode step takes: the one its page's merge reached and the small
/// ones after it, each looked up fresh and taken whole
/// ([F137](../../../../docs/src/features/encode-steps-together.md),
/// [O145](../../../../docs/src/appendix/optimizations.md#o145-a-planned-partitions-encode-step-is-a-message-through-its-loop-each))
pub const ENCODE_KEYS: usize = 64;

/// The most partitions an aggregate's walk of one tablet holds: a scan page's walk, which only an aggregate's
/// page asks past [`WALK_MAX_LIMIT`], since a page in rows asks no more than the rows it has left
///
/// An aggregate hands out no row, so its walk is bounded by its bytes as every walk is: a sum's 1 MiB, its
/// answer bound, ends it first for any partition of 16 bytes or more, and a count's work, up to 4 MiB, for any of
/// 64 bytes or more ([O204](../../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)).
/// Its capture still takes at most [`CAPTURE_KEYS_MAX`](crate::server::tables::walk::CAPTURE_KEYS_MAX) resident
/// keys, so only its archived partitions run on past `WALK_MAX_LIMIT`
/// ([O186](../../../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions))
pub const AGGREGATE_WALK_LIMIT: u32 = 64 * 1024;

/// The most times what a row cost in one step counts past what it was learned to cost, so one step
/// slowed by something else, its core taken or its pages faulted in, moves it at most 1.75 times
const ENCODE_RISE: u64 = 4;

/// The most tablets of a scan's page one capture step takes ahead of their walks, each kept on its shard
/// until the walk that asks for it starts its reads with no step of the loop's second inbox
/// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
pub const AHEAD_TABLETS: usize = 16;

/// The most resident partitions a tablet taken ahead of its walk holds by its table's counts, so a step's
/// captures ahead are each as small as a step's batch of partitions (O174)
pub const AHEAD_RESIDENT: usize = ENCODE_KEYS;

/// How long a capture step may hold its loop before it takes no more tablets ahead of their walks: an
/// encode step's bound, so a step overruns it by one small tablet's capture at most (O174)
pub const AHEAD_TIME: Duration = ENCODE_TIME;

/// What one page of a walk asks for
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalkAsk {
    /// The table, by its stable identity
    pub table: TableId,
    /// The tablet
    pub tablet: u16,
    /// The first key of the range walked
    pub low: u64,
    /// The last key of the range walked
    pub high: u64,
    /// The last key the page before handed out, or none for the first page
    pub after: Option<u64>,
    /// The most partitions the page holds
    pub limit: u32,
    /// The bytes past which the page holds no more partitions
    pub max_bytes: u64,
    /// The lowest applied index the page may be read at
    pub at_least: Option<u64>,
    /// Whose count the page is admitted by: a driver's, unless it is a scan's
    /// ([F116](../../../../docs/src/features/scan-admission.md))
    pub class: WalkClass,
    /// Whether the page is planned on the loop and read on the rebuilt walk, its resident
    /// partitions encoded in steps and its archives read in runs: every page but a backup
    /// archive's, which keeps the capture's whole copies, and a scan's whatever it says (M23)
    pub plan: bool,
    /// Whether the page reads each archived partition's fields record where it has one, rather than
    /// its whole record: the row without the bytes it keeps apart, which a listing and the
    /// reclaimer read, and whose rows reach the object layer only as [`ListedRow`]s
    /// ([F155](../../../../docs/src/features/listing-fields-apart.md))
    pub fields: bool,
    /// Whether the page counts its rows alone, a scan's aggregate with no filter and no term: its resident
    /// partitions are counted at its capture where they can be, never encoded only to be counted
    /// ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
    pub counts: bool,
    /// The latency level a scan's page is read at: a Bulk page's reads give way at their device, a
    /// Standard or Critical one's are never held; a driver's page paces nothing, so its level is never
    /// read ([F175](../../../../docs/src/features/latency-levels-at-a-device.md))
    pub latency: LatencyLevel,
}

impl WalkAsk {
    /// The first page of a walk of a whole tablet, at the default bounds
    ///
    /// # Arguments
    ///
    /// * `table` - The table, by its stable identity
    /// * `tablet` - The tablet
    #[must_use]
    pub fn tablet(table: TableId, tablet: u16) -> Self {
        // the tablet's whole range
        let (low, high) = tablet_range(tablet);
        WalkAsk {
            table,
            tablet,
            low,
            high,
            after: None,
            limit: WALK_DEFAULT_LIMIT,
            max_bytes: WALK_DEFAULT_BYTES,
            at_least: None,
            class: WalkClass::Driver,
            plan: true,
            fields: false,
            counts: false,
            latency: LatencyLevel::Bulk,
        }
    }

    /// The same page, reading each archived partition's fields record where it has one: what a
    /// listing reads, every entry's fields and none of its inline bytes (F155)
    #[must_use]
    pub fn fields_only(self) -> Self {
        WalkAsk { fields: true, ..self }
    }

    /// The same page, asked as a scan's: admitted by a scan's count, never a driver's
    #[must_use]
    pub fn as_scan(self) -> Self {
        WalkAsk {
            class: WalkClass::Scan,
            ..self
        }
    }

    /// The same page, its resident partitions captured whole on the loop as every page was before
    /// M23: a driver's alone, since a scan's is always planned. A backup's archive walks so, which
    /// M23 did not move ([W5](../../../../docs/src/future-work/scans/tablet-reader.md))
    #[must_use]
    pub fn captured(self) -> Self {
        WalkAsk { plan: false, ..self }
    }

    /// The first page of a walk of one key range of a tablet, such as a placement group's
    ///
    /// # Arguments
    ///
    /// * `table` - The table, by its stable identity
    /// * `tablet` - The tablet
    /// * `range` - The range's first and last keys, inside the tablet
    #[must_use]
    pub fn range(table: TableId, tablet: u16, range: (u64, u64)) -> Self {
        // the tablet's defaults, narrowed to the range
        WalkAsk {
            low: range.0,
            high: range.1,
            ..Self::tablet(table, tablet)
        }
    }

    /// The ask an admin request names, filled in with the defaults it leaves out
    ///
    /// # Arguments
    ///
    /// * `kind` - The admin request, a `Walk`
    #[must_use]
    pub fn of_admin(kind: &AdminKind) -> Option<Self> {
        // only a walk names one
        let AdminKind::Walk {
            table,
            tablet,
            low,
            high,
            after,
            limit,
            bytes,
            at_least,
            class,
            fields,
        } = kind
        else {
            return None;
        };
        // the tablet's range unless the request narrows it
        let (tablet_low, tablet_high) = tablet_range(*tablet);
        Some(WalkAsk {
            table: TableId::of(table),
            tablet: *tablet,
            low: low.unwrap_or(tablet_low),
            high: high.unwrap_or(tablet_high),
            after: *after,
            limit: limit.unwrap_or(WALK_DEFAULT_LIMIT),
            max_bytes: bytes.unwrap_or(WALK_DEFAULT_BYTES),
            at_least: *at_least,
            // a request that names none is a driver's or an operator's, as every one was before
            class: class.unwrap_or_default(),
            // and read on the rebuilt walk, as a driver's is since M23
            plan: true,
            // reading whole records unless it asks for fields alone (F155)
            fields: fields.unwrap_or(false),
            // an admin walk hands its rows out, and counts none of them alone (O184)
            counts: false,
            // and a scan's class among them reads at Bulk, as every scan did before levels (F175)
            latency: LatencyLevel::Bulk,
        })
    }
}

/// One page of a walk, as the shard hosting the tablet read it
#[derive(Debug)]
pub struct WalkPage {
    /// The table walked
    pub table: TableId,
    /// The tablet walked
    pub tablet: u16,
    /// What the page was asked for
    pub ask: WalkAsk,
    /// The partitions, in ascending key order, but for those a count's walk counted by their rows alone
    pub partitions: Vec<WalkedPartition>,
    /// The partitions a count's walk counted and handed out by their live rows alone, none of them among
    /// `partitions`, which a page that counts its rows alone folds as it folds any partition's rows
    /// ([O231](../../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow))
    pub counted: CountedPartitions,
    /// Their archived bytes
    pub bytes: u64,
    /// The applied index the copy had reached when the page began, or none on a standalone node
    pub boundary: Option<u64>,
    /// Whether the copy led its group when the page began, or none on a standalone node
    pub led: Option<bool>,
    /// The key the next page starts after, or none once the range is walked
    pub next: Option<u64>,
    /// The group the copy belongs to, or none on a standalone node
    pub group: Option<GroupId>,
    /// How many partitions came from memory
    pub resident: u32,
    /// How many came from an archive
    pub archived: u32,
    /// How many archived records had moved under the page
    pub reprobed: u32,
    /// How many archive reads the page issued: a run of a scan's page one, a chain's records a
    /// read each ([F125](../../../../docs/src/features/page-reads-in-runs.md))
    pub reads: u64,
    /// How many reads its view made of its archive map's runs from the device, their bytes, and the
    /// map's pages it took from the scans' cache with no read
    /// ([item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md))
    pub map_reads: u64,
    /// The bytes of those reads (item 392)
    pub map_bytes: u64,
    /// The map's pages taken from the scans' cache (item 392)
    pub map_cached: u64,
    /// How many of its resident partitions it planned and had encoded in steps of its loop (M23)
    pub planned: u32,
    /// How many encode steps it asked of its loop, a planned partition too large for one a piece
    /// a step (M23)
    pub encode_steps: u32,
    /// The most bytes one of its encode steps copied off the loop (M23)
    pub largest_step: u64,
    /// The bytes its capture copied off the loop, none for a planned page (M23)
    pub captured_bytes: u64,
    /// How long the capture held the shard's loop
    pub held: Duration,
    /// How long the reads took off it
    pub read: Duration,
    /// How long a scan's page waited from its admission to its capture, for the loop to be idle
    /// ([F117](../../../../docs/src/features/scan-class.md)); zero for a driver's
    pub queued: Duration,
    /// What a scan's page drew from its node's scan budget, given back when the page and its
    /// bytes are dropped ([F118](../../../../docs/src/features/scan-budget.md)); none for a driver's
    pub drawn: Vec<Permit>,
    /// How long a scan's page's reads waited for their device's idle time or its trickle
    /// ([F119](../../../../docs/src/features/scan-pacing.md)); zero for a driver's
    pub paced: Duration,
    /// The bytes of the archived partitions its merge read and found to hold no live row, which
    /// counted toward its byte bound as the bytes it handed out did (item 371)
    pub passed: u64,
    /// The bytes a scan's page's draws count it as holding, its buffers and its copies
    /// ([F141](../../../../docs/src/features/scan-pages-over-tablets.md)); zero for a driver's
    pub held_bytes: u64,
    /// The bytes it handed out of partitions that were resident (F141)
    pub from_memory: u64,
    /// The bytes of the archived records it read (F141)
    pub from_archives: u64,
    /// How far into the partition at `next` the page got, when it handed that partition out part
    /// way; empty for every other page ([F142](../../../../docs/src/features/split-partitions.md))
    pub position: Vec<u8>,
    /// Whether the page ended because the next partition did not fit what it had left, or was
    /// cut at it (F142)
    pub full: bool,
    /// The records a scan page's walk leaves its page to keep: those its page handed it and it did not
    /// take, and those its waves read on, with the permits that cover them, split off `drawn`, so its
    /// answer's draws hold what its partitions do
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    pub store: KeptRecords,
    /// The records its waves read on past its tablet (O191)
    pub read_on: u64,
    /// The archived partitions it took from its page's kept records, with no read (O191)
    pub kept: u64,
    /// The kept records let go unused, its page's since its last walk among them (O191)
    pub kept_dropped: u64,
}

/// One `ObjectMeta` row of a page as a listing and the reclaimer read it: every entry's fields
/// ([F155](../../../../docs/src/features/listing-fields-apart.md))
///
/// Read from a fields record, a row holds none of its objects' inline bytes, so it is never a row a
/// commit may write back: nothing here converts to an [`ObjectRow`](crate::shared::objects::ObjectRow)
/// or an [`ObjectEntry`], which every commit of an object's entry takes, and a commit reads its row
/// strongly first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedRow {
    /// The partition's key, as the walk handed it out
    pub key: u64,
    /// The row's own key, the hash of its paths, which its commits name it by
    pub row_key: u64,
    /// The row's version as the walk read it
    pub version: u64,
    /// Its entries' fields
    pub entries: Vec<ListedEntry>,
}

/// One entry of a [`ListedRow`]: an object's fields, and never its inline bytes (F155)
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedEntry(ObjectEntry);

impl ListedEntry {
    /// The object's path
    #[must_use]
    pub fn path(&self) -> &str {
        &self.0.path
    }

    /// The object's id
    #[must_use]
    pub fn object(&self) -> u128 {
        self.0.object
    }

    /// The object's content version, which its ETag is derived from
    #[must_use]
    pub fn content_version(&self) -> u64 {
        self.0.content_version
    }

    /// The object's length in bytes
    #[must_use]
    pub fn size(&self) -> u64 {
        self.0.size
    }

    /// How much of the object the put that created it wrote, cut by every truncate since
    #[must_use]
    pub fn put_length(&self) -> u64 {
        self.0.put_length
    }

    /// The most bytes the object's stripes have reached
    #[must_use]
    pub fn extent(&self) -> u64 {
        self.0.extent
    }

    /// How the object's bytes are laid out
    #[must_use]
    pub fn geometry(&self) -> Geometry {
        self.0.geometry
    }

    /// The truncate epoch
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.0.epoch
    }

    /// The floors of truncates whose stripes are not yet reclaimed
    #[must_use]
    pub fn floors(&self) -> &[Floor] {
        &self.0.floors
    }

    /// Whether the object is live, being replaced, or retired
    #[must_use]
    pub fn state(&self) -> &ObjectState {
        &self.0.state
    }

    /// Whether the object is held inline, its bytes in its row's whole record
    #[must_use]
    pub fn is_inline(&self) -> bool {
        self.0.inline.is_some()
    }

    /// When the object was created, in milliseconds since the Unix epoch
    #[must_use]
    pub fn created_ms(&self) -> u64 {
        self.0.created_ms
    }

    /// When the object was last changed, in milliseconds since the Unix epoch
    #[must_use]
    pub fn modified_ms(&self) -> u64 {
        self.0.modified_ms
    }

    /// What the object says about itself
    #[must_use]
    pub fn attributes(&self) -> &Attributes {
        &self.0.attributes
    }
}

impl WalkPage {
    /// The partitions the page handed out, those a count's walk counted by their rows alone among them, which
    /// its bound of partitions counts as it counts any (O231)
    #[must_use]
    pub fn handed(&self) -> usize {
        // those handed out as partitions and those counted by their rows alone
        self.partitions.len().saturating_add(self.counted.partitions as usize)
    }

    /// Whether a scan could read on from where this page stopped at once: it stopped at a bound of its own,
    /// its partitions, its bytes or what it drew, with more of its range to read and inside no partition
    ///
    /// Not a page left before a partition that did not fit or inside one it cut (`full`), nor one its
    /// device held back past [`PACED_BOUND`]: those end a scan's page where they stand
    /// ([item 429](../../../../docs/src/appendix/resolved/sub-walks-to-the-pages-bound.md)). A page short
    /// of its draw reads on by drawing again, and ends by its budget if the budget has no room.
    #[must_use]
    pub fn can_read_on(&self) -> bool {
        self.next.is_some() && !self.full && self.position.is_empty() && self.paced < PACED_BOUND
    }

    /// Whether a scan's page whose rows are held to its spec on the loop can read its tablet on from where this
    /// walk stopped, full or not: such a walk's bytes count a row dropped or projected on the loop as its whole
    /// row, so it can come back full while its page's answer holds almost nothing, and the page reads on but
    /// for a cut partition or a device that held it back
    /// ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
    #[must_use]
    pub fn can_read_on_held(&self) -> bool {
        // as can_read_on, but for its bytes
        self.next.is_some() && self.position.is_empty() && self.paced < PACED_BOUND
    }

    /// Whether a scan's page answered as an aggregate can read its tablet on from where this walk stopped, full,
    /// cut inside a partition or neither: such a page answers no body, so a walk full of the bytes its answer
    /// bound sized it by ends nothing of its answer, and the page reads on, from inside a partition it cut at the
    /// position it was cut at (F142), but for a device that held it back
    /// ([item 479](../../../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md))
    #[must_use]
    pub fn can_read_on_inside(&self) -> bool {
        // as can_read_on, but for its bytes and its position
        self.next.is_some() && self.paced < PACED_BOUND
    }

    /// The page's partitions as an answer's body in partitions, the page's draw going with them
    ///
    /// Takes the partitions and the draw out of the page, leaving its figures - its cursor, its
    /// boundary and its counts - for the answer's head
    /// ([F132](../../../../docs/src/features/whole-partitions-in-answers.md)).
    ///
    /// # Errors
    ///
    /// Fails if the partitions cannot be written as a body a client's reader would read.
    pub fn partition_body(&mut self) -> Result<PartitionBody, ServerError> {
        // the buffers and the draw that holds them, together
        let partitions = std::mem::take(&mut self.partitions);
        let drawn = std::mem::take(&mut self.drawn);
        PartitionBody::of(partitions, drawn)
    }

    /// Every partition of a page of a bucket's `StripeMeta` table, as its key and stripe row
    ///
    /// # Errors
    ///
    /// Fails if the table is not a bucket's stripe table, or a partition does not read back.
    pub fn stripes<D: ShoalDatabase>(&self) -> Result<Vec<(u64, StripeRow)>, ServerError> {
        // the table, as this schema names it
        let Some(table) = D::table_of_id(self.table) else {
            return Err(ServerError::GlommioGeneric(format!(
                "no table of this schema has the identity {}",
                self.table
            )));
        };
        // each partition's row, by the conversion an answer reads it with
        self.partitions
            .iter()
            .map(|partition| match D::walked_stripe(table, &partition.bytes) {
                Some(row) => row.map(|row| (partition.key, row)),
                None => Err(ServerError::GlommioGeneric(format!(
                    "{table} is not a bucket's stripe table"
                ))),
            })
            .collect()
    }

    /// Every partition of a page of a bucket's `ObjectMeta` table, as its key and row (M20)
    ///
    /// A page of fields alone is refused: its rows hold no inline bytes, and a row read through
    /// here is one a caller may commit back ([F155](../../../../docs/src/features/listing-fields-apart.md)).
    ///
    /// # Errors
    ///
    /// Fails if the table is not a bucket's object table, a partition does not read back, or the
    /// page read fields alone.
    pub fn objects<D: ShoalDatabase>(&self) -> Result<Vec<(u64, crate::shared::objects::ObjectRow)>, ServerError> {
        // a row without its inline bytes is never handed out as one a commit could write back
        if self.ask.fields {
            return Err(ServerError::GlommioGeneric(
                "a page of fields alone hands out listed rows, never rows a commit may take".into(),
            ));
        }
        self.object_rows::<D>()
    }

    /// Every partition of a page of a bucket's `ObjectMeta` table as listed rows: each entry's fields,
    /// which no commit takes, whether the page read fields records or whole ones (F155)
    ///
    /// # Errors
    ///
    /// Fails if the table is not a bucket's object table, or a partition does not read back.
    pub fn object_fields<D: ShoalDatabase>(&self) -> Result<Vec<ListedRow>, ServerError> {
        // a whole row is listed by its fields as a fields record's is
        Ok(self
            .object_rows::<D>()?
            .into_iter()
            .map(|(key, row)| ListedRow {
                key,
                row_key: row.key,
                version: row.version,
                entries: row.entries.into_iter().map(ListedEntry).collect(),
            })
            .collect())
    }

    /// Every partition of a page of a bucket's `ObjectMeta` table, decoded as it was read
    ///
    /// # Errors
    ///
    /// Fails if the table is not a bucket's object table, or a partition does not read back.
    fn object_rows<D: ShoalDatabase>(&self) -> Result<Vec<(u64, crate::shared::objects::ObjectRow)>, ServerError> {
        // the table, as this schema names it
        let Some(table) = D::table_of_id(self.table) else {
            return Err(ServerError::GlommioGeneric(format!(
                "no table of this schema has the identity {}",
                self.table
            )));
        };
        // each partition's row, by the conversion a walk of the table reads it with
        self.partitions
            .iter()
            .map(|partition| match D::walked_object(table, &partition.bytes) {
                Some(row) => row.map(|row| (partition.key, row)),
                None => Err(ServerError::GlommioGeneric(format!(
                    "{table} is not a bucket's object table"
                ))),
            })
            .collect()
    }

    /// The page as an admin read answers it: the keys and what each holds, and no rows
    #[must_use]
    pub fn answer<D: ShoalDatabase>(&self) -> WalkAnswer {
        // the table by the name the schema spells it, and the stripes if it is a stripe table
        let table = D::table_of_id(self.table);
        let stripes = table.and_then(|table| {
            let rows: Option<Vec<WalkedStripe>> = self
                .partitions
                .iter()
                .map(|partition| {
                    D::walked_stripe(table, &partition.bytes)
                        .and_then(Result::ok)
                        .map(|row| WalkedStripe {
                            consumer: row.consumer,
                            object: format!("{:032x}", row.object),
                            stripe: row.stripe,
                            sequence: row.sequence,
                        })
                })
                .collect();
            rows
        });
        WalkAnswer {
            table: table.map_or_else(|| self.table.to_string(), |table| table.to_string()),
            tablet: self.tablet,
            low: self.ask.low,
            high: self.ask.high,
            after: self.ask.after,
            keys: self.partitions.iter().map(|partition| partition.key).collect(),
            rows: self.partitions.iter().map(|partition| partition.rows).collect(),
            bytes: self.bytes,
            boundary: self.boundary,
            led: self.led,
            next: self.next,
            group: self.group.map(|group| group.to_string()),
            resident: self.resident,
            archived: self.archived,
            reprobed: self.reprobed,
            held_us: u64::try_from(self.held.as_micros()).unwrap_or(u64::MAX),
            read_us: u64::try_from(self.read.as_micros()).unwrap_or(u64::MAX),
            queued_us: u64::try_from(self.queued.as_micros()).unwrap_or(u64::MAX),
            paced_us: u64::try_from(self.paced.as_micros()).unwrap_or(u64::MAX),
            stripes: (!self.partitions.is_empty()).then_some(stripes).flatten(),
            // whether `bytes` is what a listing reads: fields records where partitions had them
            fields: self.ask.fields,
        }
    }
}

/// Why a page of a walk was not read
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalkRefusal {
    /// What class of refusal this is
    pub code: ErrorCode,
    /// What the shard said about it, for a person
    pub msg: String,
    /// The applied index the copy had reached, when the refusal is about where it is
    pub applied: Option<u64>,
    /// What shed the page, if a shed refused it, which a node's figures count by
    /// ([M23](../../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load))
    pub shed: Option<ShedCause>,
}

/// What shed a page of a walk
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShedCause {
    /// Its shard was reading as many pages of its class as it admits
    Full,
    /// The node's scan budget had no room for its bytes, which the budget counts itself
    Budget,
    /// Its principal held its share of its shard's scan class while another waited
    /// ([F148](../../../../docs/src/features/scan-shares.md))
    Share,
    /// It waited in its shard's queue for a place in the scan class, and a page the queue's door ranked
    /// ahead of it took its place in the queue
    /// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard));
    /// ~~its scan gave a free place way to another of its principal's scans that waited longer (`Turn`,
    /// item 446)~~, which the queue's own order does since O198
    Displaced,
}

impl WalkRefusal {
    /// A refusal
    ///
    /// # Arguments
    ///
    /// * `code` - What class of refusal this is
    /// * `msg` - What to say about it
    pub fn new<M: Into<String>>(code: ErrorCode, msg: M) -> Self {
        WalkRefusal {
            code,
            msg: msg.into(),
            applied: None,
            shed: None,
        }
    }

    /// A refusal that a shed made, by what shed it
    ///
    /// # Arguments
    ///
    /// * `code` - What class of refusal this is
    /// * `msg` - What to say about it
    /// * `cause` - What shed the page
    pub fn shed<M: Into<String>>(code: ErrorCode, msg: M, cause: ShedCause) -> Self {
        WalkRefusal {
            shed: Some(cause),
            ..WalkRefusal::new(code, msg)
        }
    }

    /// Whether asking the same page again later can be answered
    #[must_use]
    pub fn is_transient(&self) -> bool {
        // a copy that is busy, behind or changing settles; anything else is the ask's
        matches!(
            self.code,
            ErrorCode::Unavailable | ErrorCode::Shedding | ErrorCode::Timeout
        )
    }
}

impl From<WalkRefusal> for AdminError {
    /// The refusal as an admin read reports it
    fn from(refusal: WalkRefusal) -> Self {
        // where the copy is, when the refusal is about that
        let msg = match refusal.applied {
            Some(applied) => format!("{} (applied {applied})", refusal.msg),
            None => refusal.msg,
        };
        AdminError::new(refusal.code, msg)
    }
}

/// A page asked of a shard, and where its answer goes
pub struct WalkCall {
    /// What the page asks for
    pub ask: WalkAsk,
    /// Whether another executor of this node already routed it here
    pub routed: bool,
    /// Where the page or the refusal goes
    pub reply: kanal::Sender<Result<WalkPage, WalkRefusal>>,
    /// A scan's page's bytes, drawn from its node's scan budget before the page reached a loop;
    /// none for a driver's, or a scan's asked in process, which draws where it is admitted (F118)
    pub permit: Option<Permit>,
    /// What a scan's page has done so far, counted by its pace where whoever waits for its answer
    /// watches it, so a page its device holds back is never given up on while it moves; none where
    /// nothing waits with a deadline ([F128](../../../../docs/src/features/device-time-pace.md)).
    /// The waiter says there when it gives the page up, and the page stops where it waits
    /// ([item 355](../../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md))
    pub progress: Option<Arc<PageWatch>>,
    /// Whether this page is one tablet of a scan's page over several, admitted with it: it is
    /// counted in its page's place among its class, never beside it
    /// ([F141](../../../../docs/src/features/scan-pages-over-tablets.md)). Such a page may hand a
    /// sorted partition out part way ([F142](../../../../docs/src/features/split-partitions.md))
    pub paged: bool,
    /// Where the page goes on inside the partition at its cursor, which an earlier page handed
    /// out part way: the position that page answered with, none for every other page (F142)
    pub resume: Option<Vec<u8>>,
    /// The partitions the page walks, named in the order it hands them out, for an ordered page of
    /// whole rows; none for a page of a span of keys
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)).
    /// Only a shard's own scan page names keys: nothing on the wire or in an admin walk can
    pub keys: Option<Arc<NamedKeys>>,
    /// The tablets of the scan's page this is one tablet of, ascending, whose pages of its map alone its
    /// read ahead may run on through past its own; none for every other page, whose read ahead is its
    /// class's
    /// ([O181](../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
    pub then: Option<Arc<[u16]>>,
    /// The shard's number for the scan page this is one tablet of, by which a tablet a capture step took
    /// ahead of its walk is found again; none for every other page
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    pub page: Option<u64>,
    /// The tablets of the scan's page after this one, ascending, each with the floor it is read at or past
    /// (zero for none), which this page's capture step may take ahead of their walks; none for every
    /// other page (O174)
    pub ahead: Option<Box<[(u16, u64)]>>,
    /// The scan's spec, for a scan's page in rows that filters or projects, which its encode steps hold each
    /// loaded row of an unsorted table to on the loop ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C); none for every other page
    pub spec: Option<crate::server::tables::walk::spec::ReadSpec>,
    /// What the scan page this is one tablet of keeps for this walk: its tablet's records read on by an
    /// earlier walk, with the permits that cover them, and the keys it keeps of its other tablets; none
    /// for every other page, whose waves read nothing on
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).
    /// Moved with the walk to where its reads start, never into a tablet captured ahead of its walk, and
    /// dropped by every other way out of it
    pub kept: Option<WalkKept>,
}

impl std::fmt::Debug for WalkCall {
    /// The ask and whether it was routed, since a channel has nothing worth printing
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalkCall")
            .field("ask", &self.ask)
            .field("routed", &self.routed)
            .finish()
    }
}

/// A page captured on this shard and still being read
struct InFlight {
    /// What the page asked for, its class among it
    ask: WalkAsk,
    /// Where its answer goes
    reply: kanal::Sender<Result<WalkPage, WalkRefusal>>,
    /// The copy's group, and how many installs it had begun, when the page began
    group: Option<(GroupId, u64)>,
    /// The applied index the copy had reached when the page began
    boundary: Option<u64>,
    /// Whether the copy led its group when the page began
    led: Option<bool>,
    /// How long the capture held the loop
    held: Duration,
    /// The bytes the capture copied off the loop (M23)
    captured_bytes: u64,
    /// How long the page waited for its capture after it was admitted
    queued: Duration,
    /// What a scan's page drew from the scan budget at its admission and its capture (F118)
    drawn: Vec<Permit>,
    /// What a scan's page has done and whether its waiter gave it up, which says how it is counted
    /// once its reads land (item 355)
    watch: Option<Arc<PageWatch>>,
    /// Whether it is one tablet of a scan's page over several, counted in that page's place (F141)
    paged: bool,
}

/// A scan's page admitted and waiting in the loop's second inbox for its capture
/// ([F117](../../../../docs/src/features/scan-class.md))
#[derive(Debug)]
pub struct QueuedCapture {
    /// What the page asks for
    ask: WalkAsk,
    /// Where its answer goes
    reply: kanal::Sender<Result<WalkPage, WalkRefusal>>,
    /// When it was admitted
    admitted: Instant,
    /// Its bytes, drawn from the node's scan budget at or before its admission (F118)
    permit: Permit,
    /// Where it counts what it has done, if anything waits on it with a deadline (F128), and where
    /// its waiter says it gave it up (item 355)
    progress: Option<Arc<PageWatch>>,
    /// Whether it is one tablet of a scan's page over several, counted in that page's place (F141)
    paged: bool,
    /// Where it goes on inside the partition at its cursor (F142)
    resume: Option<Vec<u8>>,
    /// The partitions it walks, named in the order it hands them out (O197)
    keys: Option<Arc<NamedKeys>>,
    /// The tablets of the scan's page it is one tablet of, whose map its read ahead may run on through (O181)
    then: Option<Arc<[u16]>>,
    /// The shard's number for the scan page it is one tablet of (O174)
    page: Option<u64>,
    /// The tablets of that page after it its capture step may take ahead of their walks, each with its
    /// floor (O174)
    ahead: Option<Box<[(u16, u64)]>>,
    /// The scan's spec its encode steps hold its rows to on the loop, if any (O188)
    spec: Option<crate::server::tables::walk::spec::ReadSpec>,
    /// What its scan page keeps for it, if it is one tablet of one (O191)
    kept: Option<WalkKept>,
}

/// A tablet of a scan's page a capture step took ahead of its walk, kept on its shard until the walk that
/// asks for it starts its reads, or its page ends
/// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
#[derive(Debug)]
struct Ahead {
    /// The shard's number for the scan page it is one tablet of
    page: u64,
    /// What its capture asked of it: its page's first walk's bounds, with its own tablet and floor
    ask: WalkAsk,
    /// The capture
    pending: crate::server::tables::walk::PendingWalk,
    /// Its copy's group and installs, boundary and leadership, as its capture found them
    copy: WalkCopy,
    /// How long its own capture held the loop
    held: Duration,
    /// What its capture step drew from the scan budget for the planned partitions it encoded of it, which
    /// go to its walk's draws, or back to the budget once it is let go; none if it encoded none
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    drawn: Option<Permit>,
}

/// A copy's group and how many installs it had begun, the applied index it reached, and whether it
/// led, as a page's checks found them: all none on a standalone node
type WalkCopy = (Option<(GroupId, u64)>, Option<u64>, Option<bool>);

/// The scan page a walk is one tablet of, and the tablets after it its capture step may take ahead of
/// their walks; neither for every other walk
/// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
#[derive(Debug, Default)]
struct ScanOf {
    /// The shard's number for the page
    page: Option<u64>,
    /// The tablets after it, ascending, each with its floor (zero for none)
    ahead: Option<Box<[(u16, u64)]>>,
    /// The scan's spec, for a page in rows that filters or projects, which its encode steps hold its rows to
    /// on the loop ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond))
    spec: Option<crate::server::tables::walk::spec::ReadSpec>,
    /// What the page keeps for the walk, which moves with it to where its reads start
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    kept: Option<WalkKept>,
}

/// What a capture step took ahead of its tablets' walks: the captures, and their keys, rows, bytes and
/// parts, which are the step's own with its tablet's (O174)
#[derive(Debug, Default)]
struct AheadRun {
    /// How many tablets it took, each kept in its shard's deque in the order its page asks them
    taken: u64,
    /// The resident keys their captures looked at
    looked_up: u64,
    /// The rows their captures held
    held_rows: u64,
    /// The bytes their captures held
    held_bytes: u64,
    /// Their captures taken apart
    parts: CaptureParts,
}

/// The room a capture step has left of an encode step's for its small tablets' planned partitions, summed
/// over the step
/// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
#[derive(Debug, Clone, Copy)]
struct CaptureRoom {
    /// The bytes its answers may still hold, copied or shared
    bytes: u64,
    /// The rows it may still take whole
    rows: usize,
    /// The keys it may still look up
    keys: usize,
    /// When it starts no more partitions, three rows past at most
    until: Instant,
}

impl CaptureRoom {
    /// Whether it has room for no partition more
    fn is_spent(&self) -> bool {
        self.bytes == 0 || self.rows == 0 || self.keys == 0
    }
}

/// What a capture step encoded of its small tablets' planned partitions, all of it the step's own work
/// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
#[derive(Debug, Default)]
struct CaptureEncodes {
    /// The keys it answered, as an encode step counts the keys it looked up again
    keys: u64,
    /// The rows it copied off the loop
    rows: u64,
    /// The bytes it copied off the loop
    bytes: u64,
    /// The rows it encoded, as its table learns a row's cost from them
    encoded_rows: u32,
    /// Whether the rows its table's cost allowed are what ended it
    held_by_rows: bool,
}

/// Encode the planned partitions of one tablet a capture step took, its own or one taken ahead of its walk,
/// each whole into what is left of the step's room or not at all, and hold the answers in its page for its
/// merge, as an encode step's answers past its first are held
/// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
///
/// Returns whether every planned partition of the tablet was answered: a tablet left short ends the step's
/// encodes, as the first partition that does not fit ends an encode step.
///
/// # Arguments
///
/// * `tables` - The shard's tables
/// * `table` - The page's table
/// * `ask` - What the tablet's capture asked of it
/// * `spec` - The page's spec, which its rows are held to on the loop (O188)
/// * `pending` - The tablet's capture
/// * `bytes` - The bytes the tablet's answers may hold: the room's, or less
/// * `room` - What the step has left, less what this tablet takes
/// * `keys` - The step's scratch of keys, kept between steps
/// * `answers` - The step's scratch of answers, kept between steps
/// * `done` - What the step encoded, with this tablet's
#[allow(clippy::too_many_arguments)]
fn encode_planned_of<D: ShoalDatabase>(
    tables: &D,
    table: D::TableNames,
    ask: &WalkAsk,
    spec: Option<&crate::server::tables::walk::spec::ReadSpec>,
    pending: &mut crate::server::tables::walk::PendingWalk,
    bytes: u64,
    room: &mut CaptureRoom,
    keys: &mut Vec<u64>,
    answers: &mut Vec<Option<crate::server::tables::walk::Captured>>,
    done: &mut CaptureEncodes,
) -> bool {
    // its planned partitions in walk order, as many as the step may still look up
    let planned = pending.planned_count();
    if planned == 0 {
        return true;
    }
    pending.planned_keys(keys, room.keys);
    // each taken whole into the room left, the first among them, or left for its walk's own steps
    let batch = crate::server::tables::walk::EncodeBatch {
        tablet: ask.tablet,
        keys,
        fields: ask.fields,
        spec,
        piece: crate::server::tables::walk::PieceAsk {
            after: None,
            bytes,
            rows: room.rows,
            until: Some(room.until),
        },
        whole: true,
    };
    answers.clear();
    let Ok(took) = tables.encode_tablet(table, &batch, answers) else {
        // a tablet that could not be encoded is left planned, its walk's steps to try it, and ends the
        // step's encodes
        answers.clear();
        return false;
    };
    // what it copied off the loop and looked up, as an encode step counts it (F130)
    let answered = answers.len();
    for answer in answers.iter().flatten() {
        done.rows += answer.copied_rows();
        done.bytes += answer.bytes();
    }
    done.keys += answered as u64;
    done.encoded_rows = done.encoded_rows.saturating_add(took.encoded_rows);
    done.held_by_rows |= took.held_by_rows;
    // the step's room less what the tablet took
    room.bytes = room.bytes.saturating_sub(took.held);
    room.rows = room.rows.saturating_sub(took.rows);
    room.keys = room.keys.saturating_sub(answered);
    // the answers held for the merge, the keys past them left planned
    pending.hold_encoded(&keys[..answered.min(keys.len())], answers);
    answered >= planned
}

/// Whether a tablet captured ahead of its walk may answer the walk that asks for it now: asked as it was
/// captured, no more of it asked than its capture took, read at the same floor, and its copy the one it
/// was captured from, no install begun since and no index lost
/// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
///
/// # Arguments
///
/// * `captured` - What its capture asked of it
/// * `asked` - What the walk asks
/// * `then` - Its copy as its capture found it
/// * `now` - Its copy as the walk's admission found it
fn ahead_holds(captured: &WalkAsk, asked: &WalkAsk, then: &WalkCopy, now: &WalkCopy) -> bool {
    // the same tablet's first walk, of the same kind and read at the same floor
    let same = captured.table == asked.table
        && captured.tablet == asked.tablet
        && captured.low == asked.low
        && captured.high == asked.high
        && captured.after.is_none()
        && asked.after.is_none()
        && captured.class == asked.class
        && captured.plan == asked.plan
        && captured.fields == asked.fields
        && captured.counts == asked.counts
        && captured.at_least == asked.at_least;
    // no more of it than its capture took
    let within = asked.limit <= captured.limit && asked.max_bytes <= captured.max_bytes;
    // the same copy: its group and its installs, and an applied index no lower than its capture's
    let copy = then.0 == now.0
        && match (then.1, now.1) {
            (Some(boundary), Some(applied)) => applied >= boundary,
            (None, None) => true,
            _ => false,
        };
    same && within && copy
}

/// A refusal of a scan's page that found no room in its node's scan budget
///
/// Shed, to be asked again after a while, unless it needed more than the whole budget holds,
/// which no wait answers ([F118](../../../../docs/src/features/scan-budget.md)), and which names the
/// partition that did not fit when a partition was what it needed the room for
/// ([item 370](../../../../docs/src/appendix/resolved/scan-partition-past-its-budget.md)).
///
/// # Arguments
///
/// * `shed` - What the budget shed
/// * `key` - The partition that needed the room, if the page's reads did
pub(super) fn scan_refusal(shed: Shed, key: Option<u64>) -> WalkRefusal {
    if shed.never_fits() {
        // the page's partition, by its key, or the page itself when its admission was too large
        let what = match key {
            Some(key) => format!("partition {key:016x} needs a scan's page to hold {} bytes", shed.needed),
            None => format!("a scan's page needs {} bytes", shed.needed),
        };
        WalkRefusal::shed(
            ErrorCode::ResponseTooLarge,
            format!("{what}, past the whole scan budget of {}; raise resources.scan_memory", shed.limit),
            ShedCause::Budget,
        )
    } else {
        WalkRefusal::shed(
            ErrorCode::Shedding,
            format!("the scan budget is spent: {} bytes found no room in their wait", shed.needed),
            ShedCause::Budget,
        )
    }
}

/// What each table's encode steps on one shard have shown a row costs its loop, so a step takes
/// the rows [`ENCODE_TIME`] holds rather than 64 KiB of them whatever they cost
/// ([item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md))
#[derive(Debug, Default)]
pub(super) struct EncodeCosts {
    /// Nanoseconds a row, by table, for every table whose steps have shown it
    tables: HashMap<TableId, u64>,
}

impl EncodeCosts {
    /// The most rows a step of a table's partition takes: as many as [`ENCODE_TIME`] holds at
    /// what a row of the table has shown it costs, at least one, or [`ENCODE_ROWS_FIRST`] before
    /// its steps have shown it
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    fn rows_of(&self, table: TableId) -> usize {
        // a test's cost first, then what the table's steps have shown
        let cost = faults::encode_row_cost().or_else(|| self.tables.get(&table).copied());
        match cost {
            Some(cost) => {
                let time = u64::try_from(ENCODE_TIME.as_nanos()).unwrap_or(u64::MAX);
                usize::try_from(time / cost.max(1)).unwrap_or(usize::MAX).max(1)
            }
            None => ENCODE_ROWS_FIRST,
        }
    }

    /// Learn what a row of a table costs from a step that encoded enough of them: the first step
    /// says it, and each after moves it a quarter of the way, a slow one counted at most
    /// [`ENCODE_RISE`] times what it was
    ///
    /// A step's own cpu teaches it, never its wall: a step its thread was preempted in did no more
    /// work a row, and a piece's deadline already guards the wall
    /// ([item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md)).
    ///
    /// # Arguments
    ///
    /// A step of several partitions teaches over them all, each key's lookup inside its cost a row,
    /// which errs toward smaller steps ([F137](../../../../docs/src/features/encode-steps-together.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `held` - How long the step held its loop on its thread's own cpu
    /// * `rows` - How many rows it encoded
    /// * `held_by_rows` - Whether the rows its table's cost allowed are what ended the step
    fn learn(&mut self, table: TableId, held: Duration, rows: u32, held_by_rows: bool) {
        // too few rows say more about the step's lookup than about a row, unless they were every row
        // the table's cost let the step take: then the cost is what held them few, and only such a
        // step can show it was wrong, or one slow first step would hold the table's steps at a row
        // or two for the shard's life ([item 372](../../../../docs/src/appendix/resolved/encode-cost-relearned.md));
        // a step of several partitions its rows allowance ended is such a step, however few it took
        let allowed = u32::try_from(self.rows_of(table)).unwrap_or(u32::MAX);
        if rows == 0 || (rows < ENCODE_ROWS_LEARNED && rows < allowed && !held_by_rows) {
            return;
        }
        let shown = (u64::try_from(held.as_nanos()).unwrap_or(u64::MAX) / u64::from(rows)).max(1);
        self.tables
            .entry(table)
            .and_modify(|cost| {
                let shown = shown.min(cost.saturating_mul(ENCODE_RISE));
                *cost = (cost.saturating_mul(3).saturating_add(shown) / 4).max(1);
            })
            .or_insert(shown);
    }
}

/// The pages of scans one connection owes on the shard coordinating it, answers written or not
#[derive(Default)]
pub(super) struct ConnOwed {
    /// How many it owes
    count: Arc<AtomicU64>,
    /// Each page it owes by id, which a cancel or the connection's end gives the place of back while
    /// its answer waits unwritten; held weakly, so a page whose answer was written or dropped is gone
    pages: Vec<(Uuid, std::sync::Weak<OwedPage>)>,
    /// What its principal's answered and unwritten pages hold of the scan budget, taken once the
    /// connection's first page asks (F148)
    held: Option<Arc<AtomicU64>>,
}

/// Whether a shard begins answering a connection's page
pub(super) enum Serve {
    /// The connection has a page of its id in flight already: a frame that cannot be right
    Duplicate,
    /// The connection owes as many pages as it may, and the page is shed
    Full,
    /// Begun, with its place among the pages the connection owes
    Admitted(Arc<OwedPage>),
}

/// The pages this shard is reading
#[derive(Default)]
pub(super) struct Walks {
    /// The number the next page is known by
    next: u64,
    /// The pages being read, by number
    flight: HashMap<u64, InFlight>,
    /// What this node does for a scan's pages: whether it answers them, and how many a shard reads
    scans: Scans,
    /// Each latency level's share of the scan class, Critical's first: its places, its queue for them, and how they
    /// are shared out, so a page never waits for a place behind a lower level's pages
    /// ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
    pub(super) levels: [LevelPlaces; LatencyLevel::ALL.len()],
    /// The pages of a scan this shard is answering for its connections, by connection and page,
    /// each with where its client's cancel or its leaving is said, and its place among the pages its
    /// connection owes ([F144](../../../../docs/src/features/scan-pages-on-the-wire.md))
    served: HashMap<(Uuid, Uuid), Arc<PageWatch>>,
    /// The pages of scans each of this shard's connections owes, a page from its admission until
    /// its answer is written ([item 380](../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    owed: HashMap<Uuid, ConnOwed>,
    /// What this shard's connections' pages came to, which its report carries beside its classes
    pub(super) client: crate::shared::protocol::stats::ScanPageFigures,
    /// What this shard's connections' pages came to at each latency level, its answered, queued, waited and shed
    /// pages, which its report carries beside its classes
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    pub(super) by_level: crate::shared::protocol::stats::LevelsFigures,
    /// What this shard's pages did since it started, a class each, which its report carries to
    /// the node's figures ([M23](../../../../docs/src/future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load))
    figures: ScanFigures,
    /// What a row of each table has shown it costs this shard's encode steps (item 347)
    encodes: EncodeCosts,
    /// The shard these pages are read on, which a long step's event names
    shard: usize,
    /// The cpu this shard's executor is pinned to, if one, which a long step's event names and its
    /// report carries, so a long step can be read beside that cpu's interrupts
    /// ([item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    cpu: Option<u32>,
    /// How many of a cluster's scan pages this shard holds waiting on their floors and barriers, in
    /// all and by principal, which hold no place in the scan class while they wait and so are bounded
    /// on their own ([F152](../../../../docs/src/features/cluster-scan-pages.md),
    /// [Resolved #405](../../../../docs/src/appendix/resolved/scan-waits-shared.md))
    pub(super) waiting: std::rc::Rc<std::cell::RefCell<WaitingPages>>,
    /// The number the next scan page over several tablets admitted here is known by, which its walks
    /// name it by
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    next_page: u64,
    /// The tablets of this shard's scan pages captured ahead of their walks, each page's in the order it
    /// asks them, in one deque the shard keeps so a step that takes some asks the allocator for none (O174)
    ahead: std::collections::VecDeque<Ahead>,
    /// The planned keys of the tablet a capture step encodes, kept between steps so the step asks the
    /// allocator for none
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    encode_keys: Vec<u64>,
    /// The answers of the tablet a capture step encodes, emptied into its page and kept between steps (O205)
    encode_answers: Vec<Option<crate::server::tables::walk::Captured>>,
}

/// One latency level's share of a shard's scan class: `scans.pages_in_flight` places of its own, the pages waiting for
/// one, and how they are shared out among principals and scans, so a Standard page never waits for a place behind Bulk
/// pages, read or queued ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
#[derive(Default)]
pub(super) struct LevelPlaces {
    /// How many of the level's walks of the scan class outside a page (an admin's walk asked as a scan's page) are
    /// admitted and waiting for their capture, which count against the level's places from their admission (F117)
    pub(super) queued: usize,
    /// How many of the level's scan pages over several tablets are admitted and not yet answered, each one page of
    /// its places however many of its tablets' pages it is reading
    /// ([F141](../../../../docs/src/features/scan-pages-over-tablets.md))
    pub(super) pages: usize,
    /// The level's places shared out among the principals asking it pages
    /// ([F148](../../../../docs/src/features/scan-shares.md)), and among each principal's scans (item 446)
    pub(super) shares: FairShare,
    /// The level's scan pages that found its places full, waiting on this shard for one in the order they were
    /// queued, each its first draw given back
    /// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
    pub(super) place_queue: std::collections::VecDeque<QueuedPage>,
    /// How many of the level's places are held for pages taken from its queue, from their place until their task is
    /// spawned or they give it back, which count against its places (O198)
    pub(super) placing: usize,
    /// How fast the level's place queue drains, which bounds it
    /// ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
    pub(super) drain: QueueDrain,
}

impl LevelPlaces {
    /// A level's places with none taken, its queue with room for every page it may hold at its largest bound, so
    /// queuing one asks the allocator for none (O198, O220)
    ///
    /// # Arguments
    ///
    /// * `places` - The level's places, `scans.pages_in_flight`
    fn with_room(places: usize) -> Self {
        LevelPlaces {
            place_queue: std::collections::VecDeque::with_capacity(QUEUED_MOST_PER_PLACE * places.max(1)),
            ..LevelPlaces::default()
        }
    }
}

/// How many scan pages a shard holds waiting for a place in its scan class for each of its places
/// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)),
/// as many as it holds waiting on floors and barriers: ~~at most~~ at least, and all it holds until it has
/// measured how fast its queue drains
/// ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
const QUEUED_PER_PLACE: usize = 4;

/// The most scan pages a shard holds waiting for a place for each of its places, however fast its queue drains,
/// so a queue of short pages never grows without bound: a queue of 64 at two places drains in a client's least
/// shed wait on pages down to about 60 µs (O220)
const QUEUED_MOST_PER_PLACE: usize = 32;

/// How much of the way each new interval moves a place queue's mean time between placements: an eighth (O220)
const DRAIN_EVERY_STEP: u32 = 8;

/// How fast a shard's place queue drains: the mean time between pages placed from it while it held more,
/// which bounds it to as many pages as it drains in a client's least shed wait, so a page is shed only where
/// waiting in the queue would cost it more than its client's wait does
/// ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
#[derive(Debug, Default, Clone, Copy)]
pub(super) struct QueueDrain {
    /// The mean time between placements while the queue held more, none until one interval is measured
    every: Option<Duration>,
    /// When the last page was placed, if it left the queue holding more, which the next interval is
    /// measured from
    last: Option<Instant>,
}

impl QueueDrain {
    /// Count a page placed from the queue: the time since the last placement moves the mean an eighth of the
    /// way, if that placement left the queue holding more, so a queue that emptied between them counts none
    /// of its idle time
    ///
    /// # Arguments
    ///
    /// * `now` - When it was placed
    /// * `more` - Whether the queue still holds pages after it
    pub(super) fn placed(&mut self, now: Instant, more: bool) {
        // an interval only from a placement that left pages waiting, the first one the mean itself
        if let Some(last) = self.last {
            let interval = now.saturating_duration_since(last);
            self.every = Some(match self.every {
                None => interval,
                // an eighth of the way toward it, up or down
                Some(every) if interval >= every => every + (interval - every) / DRAIN_EVERY_STEP,
                Some(every) => every - (every - interval) / DRAIN_EVERY_STEP,
            });
        }
        // the next interval is measured from here only while pages wait
        self.last = more.then_some(now);
    }

    /// The mean time between placements while the queue held more, none until one is measured
    #[must_use]
    pub(super) fn every(&self) -> Option<Duration> {
        self.every
    }

    /// How many pages a queue holds at most: as many as it drains in a client's least shed wait at this mean
    /// time between placements, never under four a place, all it holds before anything is measured, nor over 32
    ///
    /// # Arguments
    ///
    /// * `places` - The places of the scan class, none counted as one
    /// * `every` - The mean time between placements, none if not measured
    #[must_use]
    pub(super) fn bound_for(places: usize, every: Option<Duration>) -> usize {
        let places = places.max(1);
        let (least, most) = (QUEUED_PER_PLACE * places, QUEUED_MOST_PER_PLACE * places);
        // nothing measured: the least
        let Some(every) = every else {
            return least;
        };
        // as many as drain in the least shed wait, any number at an interval of none
        let drained = SCAN_SHED_WAIT_LEAST
            .as_nanos()
            .checked_div(every.as_nanos())
            .map_or(most, |drained| usize::try_from(drained).unwrap_or(most));
        drained.clamp(least, most)
    }
}

/// A scan page waiting on its shard for a place in the scan class
/// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
pub(super) struct QueuedPage {
    /// The page, its first draw given back
    pub(super) call: super::scan::ScanCall,
    /// The bytes of its first draw, drawn again off the loop once it has its place
    pub(super) first: Option<u64>,
    /// When it was queued, which how long it waited is counted from
    pub(super) queued: Instant,
    /// When it began waiting: as it was queued, or as its scan was first shed for a full queue, which
    /// the share ranks it by
    pub(super) since: Instant,
}

impl QueuedPage {
    /// Whether the page is gone: its waiter gave it up, or its client cancelled it or left
    pub(super) fn is_gone(&self) -> bool {
        self.call
            .progress
            .as_deref()
            .is_some_and(|watch| watch.is_abandoned() || watch.is_unasked())
    }
}

/// How many pages waiting on floors and barriers a shard holds for each place in its scan class
const WAITING_PER_PLACE: usize = 4;

/// A shard's scan pages waiting on their floors and barriers, in all and by principal (F152), each count a level's
/// ([Resolved #518](../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
#[derive(Debug, Default)]
pub(super) struct WaitingPages {
    /// How many wait at each level, Critical's first
    pub(super) total: [usize; LatencyLevel::ALL.len()],
    /// How many each principal has waiting at each level, a principal and level with none not named
    pub(super) by: HashMap<(ScanPrincipal, LatencyLevel), usize>,
}

/// Why a shard holds no more of a principal's pages waiting on their floors and barriers
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WaitingFull {
    /// The shard holds as many as it may
    Shard,
    /// The principal holds half of them already ([Resolved #405](../../../../docs/src/appendix/resolved/scan-waits-shared.md))
    Principal,
}

impl Walks {
    /// No page being read yet, under this node's settings for scans
    ///
    /// # Arguments
    ///
    /// * `scans` - What this node does for a scan's pages
    /// * `shard` - The shard these pages are read on
    /// * `cpu` - The cpu its executor is pinned to, if one
    pub(super) fn new(scans: &Scans, shard: usize, cpu: Option<u32>) -> Self {
        Walks {
            next: 0,
            flight: HashMap::new(),
            scans: scans.clone(),
            // each level its own places, none taken, its queue's room made now (F178)
            levels: std::array::from_fn(|_| LevelPlaces::with_room(scans.pages_in_flight)),
            served: HashMap::new(),
            owed: HashMap::new(),
            client: crate::shared::protocol::stats::ScanPageFigures::default(),
            by_level: crate::shared::protocol::stats::LevelsFigures::default(),
            figures: ScanFigures::default(),
            encodes: EncodeCosts::default(),
            shard,
            cpu,
            waiting: std::rc::Rc::new(std::cell::RefCell::new(WaitingPages::default())),
            next_page: 0,
            // room for a full run of each page the scan class reads at once (O174)
            ahead: std::collections::VecDeque::with_capacity(AHEAD_TABLETS * scans.pages_in_flight.max(1)),
            // room for the most keys a capture step encodes of one tablet (O205)
            encode_keys: Vec::with_capacity(ENCODE_KEYS),
            encode_answers: Vec::with_capacity(ENCODE_KEYS),
        }
    }

    /// A latency level's share of the scan class ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    pub(super) fn level(&self, level: LatencyLevel) -> &LevelPlaces {
        &self.levels[level.index()]
    }

    /// A latency level's share of the scan class, to change (F178)
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    pub(super) fn level_mut(&mut self, level: LatencyLevel) -> &mut LevelPlaces {
        &mut self.levels[level.index()]
    }

    /// Whether a page of any level waits for a place, which the loop asks before it waits again (O198, F178)
    pub(super) fn any_queued(&self) -> bool {
        // three lengths, most often all none
        self.levels.iter().any(|places| !places.place_queue.is_empty())
    }

    /// How many scan pages of a level this shard holds waiting for a place at most: ~~four a place~~
    /// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
    /// as many as the level's queue drains in a client's least shed wait, never under four a place nor over 32, a
    /// test's drain taken in place of the one measured
    /// ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)),
    /// each level's queue bounded by its own drain (F178)
    ///
    /// # Arguments
    ///
    /// * `level` - The level
    pub(super) fn queue_bound(&self, level: LatencyLevel) -> usize {
        // a test's drain first, then the level's queue's own
        let every = faults::queue_drain().or(self.level(level).drain.every());
        QueueDrain::bound_for(self.scans.pages_in_flight, every)
    }

    /// Let go of every page of any level waiting for a place that is gone, its waiter having given it up or its
    /// client cancelled it or left, each counted given up and answered by nobody, so a gone page holds no place in
    /// a queue past the next page that asks for one or the next place that frees (O198)
    pub(super) fn sweep_queue(&mut self) {
        for places in &mut self.levels {
            // most often nothing waits, or nothing waiting is gone
            if !places.place_queue.iter().any(QueuedPage::is_gone) {
                continue;
            }
            let before = places.place_queue.len();
            places.place_queue.retain(|queued| !queued.is_gone());
            self.figures.scan.abandoned += (before - places.place_queue.len()) as u64;
        }
    }

    /// A number for a scan page over several tablets admitted on this shard, which its walks name it by
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    pub(super) fn page_number(&mut self) -> u64 {
        // each page its own, never reused while the shard runs
        let page = self.next_page;
        self.next_page += 1;
        page
    }

    /// Whether a scan page holds a tablet captured ahead of its walk already (O174)
    ///
    /// # Arguments
    ///
    /// * `page` - The page's number
    /// * `tablet` - The tablet
    fn holds_ahead(&self, page: u64, tablet: u16) -> bool {
        self.ahead.iter().any(|held| held.page == page && held.ask.tablet == tablet)
    }

    /// Take a scan page's tablet captured ahead of its walk, if it holds one, letting go of every tablet
    /// of the page captured ahead below it, which the page has passed (O174)
    ///
    /// # Arguments
    ///
    /// * `page` - The page's number
    /// * `tablet` - The tablet its walk asks for
    fn take_ahead(&mut self, page: u64, tablet: u16) -> Option<Ahead> {
        // a page's tablets lie in the order it asks them, so one below the asked one is never asked
        let mut found = None;
        let mut passed = 0u64;
        let mut at = 0;
        while at < self.ahead.len() {
            let held = &self.ahead[at];
            if held.page == page && held.ask.tablet < tablet {
                self.ahead.remove(at);
                passed += 1;
                continue;
            }
            if held.page == page && held.ask.tablet == tablet {
                found = self.ahead.remove(at);
                break;
            }
            at += 1;
        }
        self.figures.scan.ahead_dropped += passed;
        found
    }

    /// Let go of every tablet a scan page holds captured ahead of their walks: its page answered, refused
    /// or given up (O174)
    ///
    /// # Arguments
    ///
    /// * `page` - The page's number
    pub(super) fn drop_ahead(&mut self, page: u64) {
        // its own alone, every other page's kept in its order
        let before = self.ahead.len();
        self.ahead.retain(|held| held.page != page);
        self.figures.scan.ahead_dropped += (before - self.ahead.len()) as u64;
    }

    /// Let go of every tablet captured ahead of its walk, for a shard that is stopping (O174)
    pub(super) fn drop_every_ahead(&mut self) {
        self.figures.scan.ahead_dropped += self.ahead.len() as u64;
        self.ahead.clear();
    }

    /// Whether this shard holds as many of a principal's scan pages waiting on floors and barriers as
    /// it may: four for each place in its scan class in all, so a floor raised by hand costs its pages,
    /// never the class ([F152](../../../../docs/src/features/cluster-scan-pages.md)), and half of them a
    /// principal, so one never takes every waiting place another's pages need
    /// ([Resolved #405](../../../../docs/src/appendix/resolved/scan-waits-shared.md)); ~~in all~~ each level's
    /// apart, as each level has its own places, so Bulk pages waiting never shed a Standard one
    /// ([Resolved #518](../../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
    ///
    /// # Arguments
    ///
    /// * `principal` - Who the page is for
    /// * `level` - The page's level
    pub(super) fn waiting_full(&self, principal: &ScanPrincipal, level: LatencyLevel) -> Option<WaitingFull> {
        let most = WAITING_PER_PLACE * self.scans.pages_in_flight.max(1);
        let waiting = self.waiting.borrow();
        if waiting.total[level.index()] >= most {
            return Some(WaitingFull::Shard);
        }
        // at least one a principal, however small the class
        let share = (most / 2).max(1);
        let held = waiting.by.get(&(principal.clone(), level)).copied().unwrap_or(0);
        (held >= share).then_some(WaitingFull::Principal)
    }

    /// The cpu this shard's executor is pinned to, if one
    pub(super) fn cpu(&self) -> Option<u32> {
        self.cpu
    }

    /// A class's figures on this shard
    ///
    /// # Arguments
    ///
    /// * `class` - The class
    fn class_figures(&mut self, class: WalkClass) -> &mut WalkClassFigures {
        // a driver's and a scan's kept apart
        match class {
            WalkClass::Driver => &mut self.figures.driver,
            WalkClass::Scan => &mut self.figures.scan,
        }
    }

    /// Count a scan page's task's own cpu on this shard
    /// ([F157](../../../../docs/src/features/scan-cpu-by-part.md)), and its polls that held it past
    /// each bound by the wall ([Resolved #375](../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
    ///
    /// # Arguments
    ///
    /// * `holds` - What the task's polls spent and held
    pub(super) fn count_task(&mut self, holds: &PollHolds) {
        // only a scan's pages have a task of their own
        let figures = &mut self.figures.scan;
        figures.task_cpu_ns = figures.task_cpu_ns.saturating_add(holds.cpu_ns);
        // and its polls that held the shard past a bound by the wall (item 375)
        figures.polls.tasks.held(holds);
    }

    /// Count the records a scan page kept and let go unused that none of its walks counted, those it held as
    /// it ended among them
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// # Arguments
    ///
    /// * `dropped` - How many
    pub(super) fn count_kept_dropped(&mut self, dropped: u64) {
        // only a scan's pages keep what they read on
        self.figures.scan.kept_dropped = self.figures.scan.kept_dropped.saturating_add(dropped);
    }

    /// Count an ordered page's index steps among this shard's scan steps, each hold of its core a step of
    /// the index's kind ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    ///
    /// # Arguments
    ///
    /// * `steps` - The page's index steps, as its task counted them
    pub(super) fn count_index_steps(&mut self, steps: &WalkClassFigures) {
        // summed into the scan class as a shard's figures are summed into a node's
        self.figures.scan.absorb(steps);
    }

    /// Count an ordered page of entries answered, which no walk counts: a page of the scan class by why it
    /// ended, or a refusal where its one tablet was refused, as a walk refused is
    /// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    ///
    /// # Arguments
    ///
    /// * `ended` - Why the page ended
    /// * `entries` - The entries it handed out
    /// * `bytes` - The bytes its body held
    /// * `refused` - Whether its tablet was refused where it stood
    pub(super) fn count_ordered_page(&mut self, ended: ScanEnded, entries: u64, bytes: u64, refused: bool) {
        // its tablet refused, it read nothing a page counts
        if refused {
            self.figures.scan.refused += 1;
            return;
        }
        self.figures.scan.count_ordered(ended, entries, bytes);
    }

    /// Count a page of a class refused: its class's shed, or any refusal but the budget's, which
    /// the budget counts itself
    ///
    /// # Arguments
    ///
    /// * `class` - The page's class
    /// * `refusal` - Why it was refused
    pub(super) fn count_refusal(&mut self, class: WalkClass, refusal: &WalkRefusal) {
        // by what refused it
        // a page shed for its principal's share is a client's, counted beside its pages (F148)
        if refusal.shed == Some(ShedCause::Share) {
            self.client.shed_share += 1;
            return;
        }
        // and one displaced from its shard's queue by a page its door ranked ahead (O198)
        if refusal.shed == Some(ShedCause::Displaced) {
            self.client.queue_displaced += 1;
            return;
        }
        let figures = self.class_figures(class);
        match refusal.shed {
            Some(ShedCause::Full) => figures.shed_full += 1,
            Some(ShedCause::Budget | ShedCause::Share | ShedCause::Displaced) => (),
            None => figures.refused += 1,
        }
    }

    /// Count a step a page of a class held this loop for, by its kind and with its own cpu, a
    /// capture by its parts too, and say so at DEBUG if it held the loop past W12's 100 µs, which is
    /// rare and names what held it
    /// ([F130](../../../../docs/src/features/loop-steps-by-kind.md),
    /// [item 353](../../../../docs/src/appendix/resolved/capture-allocations.md))
    ///
    /// # Arguments
    ///
    /// * `class` - The page's class
    /// * `kind` - What kind of step it was
    /// * `sample` - The step, as its clock read it
    /// * `parts` - A capture's parts, its rest among them; none for an encode step or a capture
    ///   that failed
    /// * `table` - The page's table
    /// * `tablet` - The page's tablet
    fn count_step(
        &mut self,
        class: WalkClass,
        kind: StepKind,
        sample: &StepSample,
        parts: Option<&CaptureParts>,
        table: TableId,
        tablet: u16,
    ) {
        // among its class's steps, every kind's and its own
        self.class_figures(class).step(kind, sample);
        // a capture's parts, and the part that held it if it was long on its own cpu (item 353)
        if let Some(parts) = parts {
            self.class_figures(class).capture_parts.count(parts, sample);
        }
        // a long step said by what held it, where, and what the kernel did inside it, never by a key
        if sample.wall_us() > STEP_BOUNDS_US[0] {
            event!(
                Level::DEBUG,
                msg = "a walk's step held its loop past 100 us",
                kind = ?kind,
                class = ?class,
                table = table.0,
                tablet,
                shard = self.shard,
                cpu = ?self.cpu,
                wall_us = sample.wall_us(),
                cpu_us = sample.cpu_us(),
                keys = sample.keys,
                rows = sample.rows,
                bytes = sample.bytes,
                minor_faults = sample.kernel.minor_faults,
                major_faults = sample.kernel.major_faults,
                voluntary_switches = sample.kernel.voluntary_switches,
                involuntary_switches = sample.kernel.involuntary_switches,
                held_by = ?parts.map(CaptureParts::held_by),
                keys_us = ?parts.map(|parts| parts.keys_ns / 1_000),
                plan_us = ?parts.map(|parts| parts.plan_ns / 1_000),
                view_us = ?parts.map(|parts| parts.view_ns / 1_000),
                rest_us = ?parts.map(|parts| parts.rest_ns / 1_000),
                planned = ?parts.map(|parts| parts.planned),
                delta_entries = ?parts.map(|parts| parts.delta_entries),
                runs = ?parts.map(|parts| parts.runs)
            );
        }
    }

    /// Count a page of a class answered: what it read and handed out, and why it ended
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    fn count_answer(&mut self, page: &WalkPage) {
        // why it ended: its range done, a bound met, or short
        let limit = page.ask.limit.max(1) as usize;
        let max_bytes = page_bytes(&page.ask);
        let figures = self.class_figures(page.ask.class);
        figures.pages += 1;
        if page.next.is_none() {
            figures.ended_range += 1;
        } else if page.handed() >= limit {
            figures.ended_limit += 1;
        } else if page.bytes.saturating_add(page.passed) >= max_bytes {
            // the merge's own bound: the bytes it handed out and those it read past or counted at its
            // capture (item 371, O184)
            figures.ended_bytes += 1;
        } else if page.resident as usize >= CAPTURE_KEYS_MAX {
            // its capture's bound of resident keys, which an aggregate's walk meets before its own limit
            // (O186)
            figures.ended_limit += 1;
        } else {
            figures.ended_short += 1;
        }
        // and what it read and handed out
        figures.resident += u64::from(page.resident);
        figures.archived += u64::from(page.archived);
        // a count's partitions counted by their rows alone among them (O231)
        figures.partitions += page.handed() as u64;
        figures.rows += page.partitions.iter().map(|partition| u64::from(partition.rows)).sum::<u64>() + page.counted.rows;
        figures.bytes += page.bytes;
        figures.reads += page.reads;
        // and what its view read of its map (item 392)
        figures.map_reads += page.map_reads;
        figures.map_bytes += page.map_bytes;
        figures.map_cached += page.map_cached;
        // and what it read on, took from its page's kept records and let go unused (O191)
        figures.read_on += page.read_on;
        figures.kept += page.kept;
        figures.kept_dropped += page.kept_dropped;
    }

    /// This shard's figures, with the node's scan budget and pace as this shard reads them
    ///
    /// # Arguments
    ///
    /// * `resources` - The node's scan budget and paces
    pub(super) fn figures(&self, resources: &crate::server::scans::ScanResources) -> ScanFigures {
        // the shard's own counts, and the node's budget and paces, every device's summed
        let mut figures = self.figures;
        figures.client = self.client;
        figures.budget_peak = resources.budget.peak();
        figures.budget_shed = resources.budget.shed();
        figures.budget_used = resources.budget.used();
        if let Some(paces) = resources.paces.as_ref() {
            for pace in paces.all() {
                figures.idle_bytes += pace.idle_bytes();
                figures.trickled_bytes += pace.trickled_bytes();
                figures.busy_us += u64::try_from(pace.busy_time().as_micros()).unwrap_or(u64::MAX);
                // what a byte costs the dearest device, and every device's waits (O155)
                figures.cost_ps = figures.cost_ps.max(pace.cost());
                let ((read_waits, read_waited), (take_waits, take_waited)) = (pace.read_waits(), pace.take_waits());
                figures.read_waits += read_waits;
                figures.read_wait_us += u64::try_from(read_waited.as_micros()).unwrap_or(u64::MAX);
                figures.take_waits += take_waits;
                figures.take_wait_us += u64::try_from(take_waited.as_micros()).unwrap_or(u64::MAX);
                // and the reads it took for ones that may be waking the device, and those of them
                // whose wake answered awake (items 467 and 488)
                figures.wake_reads += pace.wake_reads();
                figures.wake_reads_taught += pace.wake_reads_taught();
            }
        }
        // and its links' paces: the largest rate of a link that paced a connection, the rest
        // every link's summed (F147)
        if let Some(links) = resources.links.as_ref() {
            for link in links.all() {
                if link.paced() > 0 {
                    figures.link_rate = figures.link_rate.max(link.rate());
                }
                figures.link_streaming += u64::from(link.streaming());
                figures.link_paced += link.paced();
                figures.link_rates_set += link.rates_set();
            }
        }
        // and the records its walks, their tables and its pages' encoders validated, which this
        // shard's thread counted
        // ([O173](../../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it))
        let (validated, validated_bytes) = crate::server::tables::walk_validated();
        figures.validated = validated;
        figures.validated_bytes = validated_bytes;
        // and the scan specs its admissions and its pages' tasks read, which this shard's thread
        // counted
        // ([O176](../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
        let (specs_read, spec_bytes_read) = crate::server::tables::walk::spec::specs_read();
        figures.specs_read = specs_read;
        figures.spec_bytes_read = spec_bytes_read;
        figures
    }

    /// This shard's pages by latency level, with the node's devices' I/O by level, their gates' Bulk takes and the
    /// scan budget's forced draws as this shard reads them, which every shard reports alike
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    ///
    /// # Arguments
    ///
    /// * `resources` - The node's scan budget and paces
    pub(super) fn level_figures(&self, resources: &crate::server::scans::ScanResources) -> crate::shared::protocol::stats::LevelsFigures {
        // the shard's own pages a level
        let mut levels = self.by_level;
        for level in LatencyLevel::ALL {
            // the draws of the level the budget served forced
            let figures = levels.of_mut(level);
            figures.budget_forced = resources.budget.forced_at(level);
            // and the I/Os counted at it on every device, the object store's among them (F179)
            if let Some(paces) = resources.paces.as_ref() {
                figures.device_ios = paces.all().iter().map(|pace| pace.counted(level)).sum();
            }
        }
        // and Bulk's takes every device's gate let on and held to their floor, the only level a gate holds (F175)
        if let Some(paces) = resources.paces.as_ref() {
            for pace in paces.all() {
                let (open, shut) = pace.gate_takes();
                levels.bulk.gate_open += open;
                levels.bulk.gate_shut += shut;
            }
        }
        levels
    }

    /// How many pages of a class may be read at once on this shard
    ///
    /// # Arguments
    ///
    /// * `class` - The class
    pub(super) fn admits(&self, class: WalkClass) -> usize {
        match class {
            WalkClass::Driver => PAGES_IN_FLIGHT,
            WalkClass::Scan => self.scans.pages_in_flight,
        }
    }

    /// How many pages of a class this shard is reading, the scan class's at one latency level
    ///
    /// # Arguments
    ///
    /// * `class` - The class
    /// * `level` - The latency level, whose places alone a scan's page counts against
    ///   ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md)); a driver's class has one
    fn reading(&self, class: WalkClass, level: LatencyLevel) -> usize {
        // a few pages at most, so counting them is cheaper than keeping a count right; a scan's
        // waiting for its capture count from their admission (F117)
        let waiting = match class {
            WalkClass::Driver => 0,
            // a scan's page over several tablets is one page, whichever of its tablets it reads (F141), and
            // a place held for a page taken from the queue is one too until its task is spawned (O198), each
            // counted at its own level (F178)
            WalkClass::Scan => {
                let places = self.level(level);
                places.queued + places.pages + places.placing
            }
        };
        waiting
            + self
                .flight
                .values()
                .filter(|flight| {
                    flight.ask.class == class
                        && !flight.paged
                        && (class == WalkClass::Driver || flight.ask.latency == level)
                })
                .count()
    }

    /// Begin answering a page for a connection: refused if the connection has one of its id in
    /// flight already, shed if it owes as many pages as it may, and otherwise its place among the
    /// pages the connection owes, which its answer holds until it is written
    /// ([item 380](../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `page` - The page's id
    /// * `watch` - Where the page is told it was given up
    pub(super) fn serve(&mut self, client: Uuid, page: Uuid, watch: Arc<PageWatch>) -> Serve {
        if self.served.contains_key(&(client, page)) {
            return Serve::Duplicate;
        }
        // what the connection owes, answers written or not, those written or dropped forgotten
        let conn = self.owed.entry(client).or_default();
        conn.pages
            .retain(|(_, owed)| owed.upgrade().is_some_and(|owed| !owed.is_released()));
        let Some(owed) = OwedPage::take(&conn.count, SCAN_PAGES_A_CONNECTION as u64) else {
            return Serve::Full;
        };
        conn.pages.push((page, Arc::downgrade(&owed)));
        self.served.insert((client, page), watch);
        Serve::Admitted(owed)
    }

    /// Forget a page that was answered or given up
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `page` - The page's id
    pub(super) fn unserve(&mut self, client: Uuid, page: Uuid) {
        self.served.remove(&(client, page));
    }

    /// What a connection's principal's answered and unwritten pages hold of the scan budget, its
    /// count taken from the node's once a connection, so a page takes no lock
    /// ([F148](../../../../docs/src/features/scan-shares.md))
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `principal` - Who it authenticated as
    /// * `holds` - Every principal's count, the node's
    pub(super) fn held_by(&mut self, client: Uuid, principal: &ScanPrincipal, holds: &PrincipalHolds) -> Arc<AtomicU64> {
        let conn = self.owed.entry(client).or_default();
        conn.held.get_or_insert_with(|| holds.of(principal)).clone()
    }

    /// Give up a page its client cancelled, so it stops at its next step; whether it was in flight
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `page` - The id the cancel named
    pub(super) fn cancel_served(&mut self, client: Uuid, page: Uuid) -> bool {
        // a page still read stops at its next step
        let reading = self.served.get(&(client, page)).inspect(|watch| watch.unask()).is_some();
        // and its place goes back as its cancel is read, its answer read and waiting unwritten or not,
        // before the next frame its connection sent behind the cancel is judged (item 380)
        let owed = self
            .owed
            .get(&client)
            .and_then(|conn| conn.pages.iter().find(|(owed, _)| *owed == page))
            .and_then(|(_, owed)| owed.upgrade())
            .inspect(|owed| owed.release())
            .is_some();
        if reading || owed {
            self.client.cancelled += 1;
        }
        reading || owed
    }

    /// Give up every page of a connection that has gone
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    pub(super) fn forget_served(&mut self, client: Uuid) {
        self.served.retain(|(owner, _), watch| {
            if *owner == client {
                watch.unask();
            }
            *owner != client
        });
        // and every place it held, its count with them, which nothing asks of again
        if let Some(conn) = self.owed.remove(&client) {
            for owed in conn.pages.iter().filter_map(|(_, owed)| owed.upgrade()) {
                owed.release();
            }
        }
    }

    /// Whether this node answers a scan's pages at all (F116)
    pub(super) fn scans_enabled(&self) -> bool {
        self.scans.enabled
    }

    /// Count a page of a class its waiter gave up, whatever it came to (item 355)
    ///
    /// # Arguments
    ///
    /// * `class` - The class
    pub(super) fn count_abandoned(&mut self, class: WalkClass) {
        self.class_figures(class).abandoned += 1;
    }

    /// Whether another page of a class would be shed or queued: its class is reading all it admits, the scan class
    /// at the page's latency level alone ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
    ///
    /// # Arguments
    ///
    /// * `class` - The class
    /// * `level` - The page's latency level, which a driver's page has none of its own for
    pub(super) fn full(&self, class: WalkClass, level: LatencyLevel) -> Option<usize> {
        let admits = self.admits(class);
        (self.reading(class, level) >= admits).then_some(admits)
    }
}

/// Why a walk of named keys is one no shard reads, if it is: none named or more than a step of an ordered
/// page's index, a cursor or a position beside them, or a range other than their least and greatest, so
/// every key it names is in its tablet, which its range is held to
/// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
///
/// # Arguments
///
/// * `ask` - What the walk asks for
/// * `resume` - Where it would go on inside a partition, which a walk of named keys never does
/// * `named` - The keys it names
fn named_refusal(ask: &WalkAsk, resume: Option<&[u8]>, named: &NamedKeys) -> Option<WalkRefusal> {
    // one to a step's keys
    if named.is_empty() || named.len() > NAMED_KEYS_MAX {
        return Some(WalkRefusal::new(
            ErrorCode::InvalidRequest,
            format!("a walk names 1 to {NAMED_KEYS_MAX} partitions, not {}", named.len()),
        ));
    }
    // read from the first it names
    if ask.after.is_some() || resume.is_some() {
        return Some(WalkRefusal::new(
            ErrorCode::InvalidRequest,
            "a walk of named partitions starts at the first it names",
        ));
    }
    // and its range exactly theirs
    if named.least() != Some(ask.low) || named.greatest() != Some(ask.high) {
        return Some(WalkRefusal::new(
            ErrorCode::InvalidRequest,
            "a walk's named partitions are not its range's least and greatest",
        ));
    }
    None
}

/// The most partitions a page of a walk may ask for: a scan page's walk of one of its tablets, which only an
/// aggregate's page asks past [`WALK_MAX_LIMIT`], up to [`AGGREGATE_WALK_LIMIT`], and every other page
/// `WALK_MAX_LIMIT`
/// ([O186](../../../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions))
///
/// # Arguments
///
/// * `ask` - What the page asks for
/// * `paged` - Whether it is one tablet of a scan's page over several
fn most_partitions(ask: &WalkAsk, paged: bool) -> u32 {
    // only a scan's page sends a walk of one of its tablets
    if paged && ask.class == WalkClass::Scan {
        AGGREGATE_WALK_LIMIT
    } else {
        WALK_MAX_LIMIT
    }
}

/// The bytes past which a page holds no more partitions: what it asked, a scan's held to
/// [`SCAN_MAX_BYTES`], a few seconds of a busy device's trickle
/// ([F116](../../../../docs/src/features/scan-admission.md))
///
/// # Arguments
///
/// * `ask` - What the page asks for
fn page_bytes(ask: &WalkAsk) -> u64 {
    match ask.class {
        WalkClass::Driver => ask.max_bytes,
        WalkClass::Scan => ask.max_bytes.min(SCAN_MAX_BYTES),
    }
}

/// Ask a shard's loop for one page of a walk and wait for it
///
/// What a driver on the shard that leads a tablet's group calls: the loop routes the page to the
/// executor hosting the tablet and answers once it is read, never waiting on it itself.
///
/// # Arguments
///
/// * `loop_tx` - The shard's own loop
/// * `ask` - What the page asks for
///
/// # Errors
///
/// Refused by name when the copy cannot answer, and `Timeout` when the loop does not. A refusal is
/// not logged here: a shed is the admission working and is asked again, so the walk that asked says
/// what came of it once, at the level it deserves (`note_refusal`,
/// [Resolved #349](../../../../docs/src/appendix/resolved/shed-pages-logged-quietly.md)).
#[instrument(name = "walk::walk_page", skip_all, fields(tablet = ask.tablet))]
pub async fn walk_page<D: ShoalDatabase>(
    loop_tx: &AsyncSender<ServerMsg<D>>,
    ask: WalkAsk,
) -> Result<WalkPage, WalkRefusal> {
    // the answer comes back on a channel of its own
    let (reply, rx) = kanal::bounded(1);
    let call = WalkCall {
        ask,
        routed: false,
        reply,
        permit: None,
        progress: None,
        paged: false,
        resume: None,
        keys: None,
        then: None,
        // no scan page's tablet, so none taken ahead of its walk (O174), nor any spec held on the loop (O188)
        page: None,
        ahead: None,
        spec: None,
        // nor anything its page kept (O191)
        kept: None,
    };
    if loop_tx.send(ServerMsg::Walk(Box::new(call))).await.is_err() {
        return Err(WalkRefusal::new(ErrorCode::Unavailable, LOOP_GONE));
    }
    // the receive is kept, never raced bare: a timer that wins after the page was handed over
    // would drop it (Resolved #152)
    let mut answer = KeptReceiver::new(rx.to_async());
    match glommio::timer::timeout(PAGE_TIMEOUT, async { Ok(answer.next().await) }).await {
        Ok(Ok(page)) => page,
        _ => Err(WalkRefusal::new(
            ErrorCode::Timeout,
            "the shard did not answer the page within its deadline",
        )),
    }
}

/// What a page is refused when its shard's loop has stopped, which only a shard stopping meets
const LOOP_GONE: &str = "the shard's loop is gone";

/// The level a walk's refusal is logged at once its walk gives it back
///
/// Nothing a walk is refused is an error of its own: a shed past the walk's tries, a page its loop
/// did not answer in time and a copy that cannot answer by name are each a WARN, which the driver
/// that asked handles and logs as its own outcome; a loop that stopped is a shard stopping, DEBUG
/// ([Resolved #349](../../../../docs/src/appendix/resolved/shed-pages-logged-quietly.md)).
///
/// # Arguments
///
/// * `refusal` - What the walk was refused
fn refusal_level(refusal: &WalkRefusal) -> Level {
    // a shard stopping says so itself
    if refusal.code == ErrorCode::Unavailable && refusal.msg == LOOP_GONE {
        Level::DEBUG
    } else {
        Level::WARN
    }
}

/// Say once what a walk gave back refused, at its refusal's level
///
/// # Arguments
///
/// * `refusal` - What the walk was refused
/// * `ask` - What its page asked for
/// * `shed` - How many shed pages the walk asked again
fn note_refusal(refusal: &WalkRefusal, ask: &WalkAsk, shed: u32) {
    // a shed past the walk's tries is given up; anything else is the copy's or the loop's answer
    let msg = if refusal.code == ErrorCode::Shedding {
        "a walk's page was shed past its tries, and the walk gives it up"
    } else {
        "a walk's page was refused"
    };
    match refusal_level(refusal) {
        Level::DEBUG => event!(Level::DEBUG, msg, table = ask.table.0, tablet = ask.tablet, code = ?refusal.code, refused = %refusal.msg, shed),
        _ => event!(Level::WARN, msg, table = ask.table.0, tablet = ask.tablet, code = ?refusal.code, refused = %refusal.msg, shed),
    }
}

/// How long a driver's walk waits before it asks a shed page again: a shard reading as many of its
/// drivers' pages as it reads at once is done with one soon
/// ([Resolved #345](../../../../docs/src/appendix/resolved/backfill-shed-page.md))
pub const SHED_WAIT: Duration = Duration::from_millis(20);

/// How many shed pages a driver's walk asks again in all before it gives the refusal up, two
/// seconds of them at [`SHED_WAIT`] (Resolved #345)
pub const SHED_TRIES: u32 = 100;

/// Ask for something until it is not shed, or `tries` sheds have been asked again in all, each
/// after [`SHED_WAIT`] (Resolved #345)
///
/// # Arguments
///
/// * `ask` - What asks for it
/// * `shed` - How many sheds were asked again so far, counted on
/// * `tries` - The most sheds asked again in all
///
/// # Errors
///
/// Whatever was refused other than a shed, or the shed past the last try.
async fn asked_past_sheds<T, F, Fut>(mut ask: F, shed: &mut u32, tries: u32) -> Result<T, WalkRefusal>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, WalkRefusal>>,
{
    loop {
        match ask().await {
            // a shed page is asked again shortly, while tries are left: the admission working,
            // which is no failure (Resolved #349)
            Err(refusal) if refusal.code == ErrorCode::Shedding && *shed < tries => {
                *shed += 1;
                event!(Level::DEBUG, msg = "a walk's page was shed and is asked again shortly", shed = *shed, tries, refused = %refusal.msg);
                glommio::timer::sleep(SHED_WAIT).await;
            }
            answered => return answered,
        }
    }
}

/// A walk of a tablet or a key range of one, a page at a time, keeping its cursor and its floor
///
/// The cursor is the last key a page handed out and the floor the highest applied index any page
/// was read at; a driver commits both as its progress, and a walk resumed from them on another
/// copy is never read from a state older than what it already saw. A page shed by its class's
/// count is asked again shortly, so every driver waits its turn the same way (Resolved #345).
pub struct TabletWalk<D: ShoalDatabase> {
    /// The shard's own loop
    loop_tx: AsyncSender<ServerMsg<D>>,
    /// What every page asks for, apart from its cursor and floor
    ask: WalkAsk,
    /// Whether the range is walked
    done: bool,
    /// How many shed pages the walk has asked again
    shed: u32,
    /// The most it asks again before it gives a shed up
    shed_tries: u32,
}

impl<D: ShoalDatabase> TabletWalk<D> {
    /// A walk from an ask, which a resumed walk fills with its committed cursor and floor
    ///
    /// # Arguments
    ///
    /// * `loop_tx` - The shard's own loop
    /// * `ask` - What every page asks for, its `after` and `at_least` where the walk resumes
    #[must_use]
    pub fn new(loop_tx: AsyncSender<ServerMsg<D>>, ask: WalkAsk) -> Self {
        TabletWalk {
            loop_tx,
            ask,
            done: false,
            shed: 0,
            shed_tries: SHED_TRIES,
        }
    }

    /// The same walk, asking a shed page again up to `tries` times in all, past [`SHED_TRIES`]
    ///
    /// # Arguments
    ///
    /// * `tries` - The most sheds it asks again
    #[must_use]
    pub fn shed_tries(self, tries: u32) -> Self {
        TabletWalk { shed_tries: tries, ..self }
    }

    /// The last key a page handed out, which the next page starts after
    #[must_use]
    pub fn cursor(&self) -> Option<u64> {
        self.ask.after
    }

    /// The highest applied index any page was read at, which no later page goes below
    #[must_use]
    pub fn floor(&self) -> Option<u64> {
        self.ask.at_least
    }

    /// The next page, or none once the range is walked
    ///
    /// A refusal leaves the cursor where it was, so the same page can be asked for again, and a
    /// shed page is asked again shortly, up to the walk's tries in all (Resolved #345).
    ///
    /// # Errors
    ///
    /// Refused by name when the copy cannot answer, or shed past the walk's tries.
    pub async fn next(&mut self) -> Result<Option<WalkPage>, WalkRefusal> {
        // a walked range has nothing more
        if self.done {
            return Ok(None);
        }
        let (loop_tx, ask) = (&self.loop_tx, self.ask);
        let page = match asked_past_sheds(|| walk_page(loop_tx, ask), &mut self.shed, self.shed_tries).await {
            Ok(page) => page,
            // said once, at the level it deserves, and handed back to the driver
            Err(refusal) => {
                note_refusal(&refusal, &ask, self.shed);
                return Err(refusal);
            }
        };
        // the cursor moves to the page's last key, and the floor up to its boundary
        match page.next {
            Some(next) => self.ask.after = Some(next),
            None => self.done = true,
        }
        self.ask.at_least = self.ask.at_least.max(page.boundary);
        Ok(Some(page))
    }
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as crate::shared::traits::QuerySupport>::QueryKinds as rkyv::Archive>::Archived]:
        rkyv::DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as crate::shared::traits::QuerySupport>::QueryKinds],
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// Take a page of a walk: route it, check the copy, capture it, and read it off the loop
    ///
    /// # Arguments
    ///
    /// * `call` - The page and where its answer goes
    #[instrument(name = "Shard::handle_walk", skip_all, fields(tablet = call.ask.tablet))]
    pub(super) fn handle_walk(&mut self, call: WalkCall) {
        // refused before anything is captured, or captured and read
        let WalkCall {
            ask,
            routed,
            reply,
            permit,
            progress,
            paged,
            resume,
            keys,
            then,
            page,
            ahead,
            spec,
            kept,
        } = call;
        let class = ask.class;
        let scan = ScanOf { page, ahead, spec, kept };
        if let Err(refusal) = self.start_walk(ask, routed, &reply, permit, progress, paged, resume, keys, then, scan) {
            self.walks.count_refusal(class, &refusal);
            let _ = reply.try_send(Err(refusal));
        }
    }

    /// Route, check and capture a page, handing its reads to a task
    ///
    /// Returns a refusal to answer the page with; a page routed elsewhere or being read answers
    /// on its own.
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    /// * `routed` - Whether another executor already routed it here
    /// * `reply` - Where its answer goes
    /// * `permit` - A scan's page's bytes, if drawn before it reached a loop (F118)
    /// * `progress` - Where a scan's page counts what it has done, if anything waits on it (F128)
    /// * `paged` - Whether it is one tablet of a scan's page over several, admitted with it (F141)
    /// * `resume` - Where it goes on inside the partition at its cursor (F142)
    /// * `keys` - The partitions it walks, named in the order it hands them out (O197)
    /// * `then` - The tablets of the scan's page it is one tablet of, whose map its read ahead may run on
    ///   through (O181)
    /// * `scan` - The scan page it is one tablet of, and the tablets after it its capture may take ahead
    ///   (O174)
    #[allow(clippy::too_many_arguments)]
    fn start_walk(
        &mut self,
        ask: WalkAsk,
        routed: bool,
        reply: &kanal::Sender<Result<WalkPage, WalkRefusal>>,
        permit: Option<Permit>,
        progress: Option<Arc<PageWatch>>,
        paged: bool,
        resume: Option<Vec<u8>>,
        keys: Option<Arc<NamedKeys>>,
        then: Option<Arc<[u16]>>,
        mut scan: ScanOf,
    ) -> Result<(), WalkRefusal> {
        // a node that answers no scan says so, never as a refusal a scan asks again (F116)
        self.answers_scans(&ask)?;
        // the table, as this schema names it
        let table = D::table_of_id(ask.table).ok_or_else(|| {
            WalkRefusal::new(
                ErrorCode::UnknownOperation,
                format!("this schema has no table with the identity {}", ask.table),
            )
        })?;
        // the range has to be the tablet's, the bounds the ones a page may ask, and its named keys its range's
        let bounds = Self::walk_bounds(&ask, paged, resume.as_deref(), keys.as_ref(), then.as_ref(), scan.spec.as_ref())?;
        // the executor hosting the tablet on this node
        let host = self.walk_host(ask.tablet)?;
        if host != self.shard_id {
            // a page routed once and still not hosted here means the hosting moved under it
            if routed {
                return Err(WalkRefusal::new(
                    ErrorCode::StaleTopology,
                    format!(
                        "tablet {} was routed to executor {} and is not hosted there",
                        ask.tablet, self.shard_id
                    ),
                ));
            }
            let call = WalkCall {
                ask,
                routed: true,
                reply: reply.clone(),
                // its bytes travel with it to the executor that reads it (F118), and its progress
                // to where its waiter watches it (F128)
                permit,
                progress,
                paged,
                resume,
                keys,
                then,
                // a page's number is its own shard's, and only a tablet its own shard hosts is taken
                // ahead of its walk (O174)
                page: None,
                ahead: None,
                // its spec goes with it, for the encode steps of the executor that reads it (O188)
                spec: scan.spec,
                // and what its page kept is dropped here: it reads nothing on where it is routed (O191)
                kept: None,
            };
            let mut comms = self.comms.clone();
            let reply = reply.clone();
            glommio::spawn_local(async move {
                // a mesh that cannot reach the executor answers the page itself
                if comms
                    .send(&ShardContact::Local(host), ServerMsg::Walk(Box::new(call)))
                    .await
                    .is_err()
                {
                    let _ = reply.try_send(Err(WalkRefusal::new(
                        ErrorCode::Unavailable,
                        format!("executor {host} hosting the tablet is not taking messages"),
                    )));
                }
            })
            .detach();
            return Ok(());
        }
        // the copy, checked against its group before anything is captured, a voter's alone for a
        // client's page (F152)
        let (group, boundary, led) = self.walk_copy(&ask, paged)?;
        // a cursor at the range's last key leaves nothing to walk
        let Some(bounds) = bounds else {
            let _ = reply.try_send(Ok(WalkPage {
                table: ask.table,
                tablet: ask.tablet,
                ask,
                partitions: Vec::new(),
                counted: CountedPartitions::default(),
                bytes: 0,
                boundary,
                led,
                next: None,
                group: group.map(|(group, _)| group),
                resident: 0,
                archived: 0,
                reprobed: 0,
                reads: 0,
                map_reads: 0,
                map_bytes: 0,
                map_cached: 0,
                planned: 0,
                encode_steps: 0,
                largest_step: 0,
                captured_bytes: 0,
                held: Duration::ZERO,
                read: Duration::ZERO,
                queued: Duration::ZERO,
                drawn: Vec::new(),
                paced: Duration::ZERO,
                passed: 0,
                held_bytes: 0,
                from_memory: 0,
                from_archives: 0,
                position: Vec::new(),
                full: false,
                // an empty range keeps nothing, and what its page kept for it is dropped (O191)
                store: KeptRecords::default(),
                read_on: 0,
                kept: 0,
                kept_dropped: 0,
            }));
            return Ok(());
        };
        // a shard reads a few pages of each class at once and sheds the rest of that class, so a
        // scan's pages never take a driver's admission (F116)
        // a tablet of a scan's page over several was admitted with its page (F141)
        // a scan's at its own level, against its level's places alone (F178)
        if let Some(admits) = self.walks.full(ask.class, ask.latency).filter(|_| !paged) {
            return Err(WalkRefusal::shed(
                ErrorCode::Shedding,
                format!("this shard is reading {admits} {} pages already, at {}", ask.class.as_str(), ask.latency),
                ShedCause::Full,
            ));
        }
        // a scan's page waits in the loop's second inbox for its capture, counted from now (F117)
        if ask.class == WalkClass::Scan {
            // its bytes drawn before it waits, here unless they were before it reached a loop (F118)
            let permit = match permit {
                Some(permit) => permit,
                None => {
                    let budget = &self.scans.budget;
                    let bytes = page_bytes(&ask);
                    // at its level, behind draws at its level or above alone (F178)
                    budget
                        .try_draw(ask.latency, bytes)
                        .ok_or_else(|| scan_refusal(budget.note_shed(bytes), None))?
                }
            };
            // a tablet its page's capture step took ahead of its walk starts its reads now, with no
            // step of the second inbox, while it is still what this walk would capture (O174)
            let first = paged && ask.after.is_none() && resume.is_none() && keys.is_none();
            let held = scan.page.filter(|_| first).and_then(|page| self.walks.take_ahead(page, ask.tablet));
            let permit = match held {
                Some(held) => {
                    let now = (group, boundary, led);
                    // what its page kept goes with it either way (O191)
                    match self.read_ahead(held, ask, now, reply, permit, progress.clone(), paged, scan.kept.take()) {
                        Ok(started) => return started,
                        Err((permit, kept)) => {
                            scan.kept = kept;
                            permit
                        }
                    }
                }
                None => permit,
            };
            // a tablet of a scan's page over several waits in its page's place, never beside it, and a walk outside a
            // page in its level's (F178)
            if !paged {
                self.walks.level_mut(ask.latency).queued += 1;
            }
            faults::count_capture(true);
            self.idle.push(IdleStep::Capture(Box::new(QueuedCapture {
                ask,
                reply: reply.clone(),
                admitted: Instant::now(),
                permit,
                progress,
                paged,
                resume,
                keys,
                then,
                page: scan.page,
                ahead: scan.ahead,
                spec: scan.spec,
                kept: scan.kept,
            })));
            return Ok(());
        }
        // a driver's page is captured now, as every page was, and takes no tablet ahead of its walk
        self.read_page(
            ask,
            table,
            bounds,
            (group, boundary, led),
            reply,
            Duration::ZERO,
            Vec::new(),
            progress,
            false,
            ScanOf::default(),
        )
    }

    /// Start the reads of a tablet its page's capture step took ahead of its walk, if it still answers the
    /// walk that asks for it now: asked as it was captured, no more of it asked than its capture took, and
    /// its copy the one it was captured from; its bounds lowered to the walk's, and its reads checked when
    /// they land against its copy as its capture found it, so an install begun since refuses it
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    ///
    /// Returns what starting its reads came to, or the walk's permit back for a capture of its own when the
    /// one taken ahead no longer answers it, which is let go.
    ///
    /// # Arguments
    ///
    /// * `held` - The tablet as its capture step took it
    /// * `ask` - What the walk asks
    /// * `now` - Its copy as the walk's admission found it
    /// * `reply` - Where its answer goes
    /// * `permit` - Its bytes, drawn from the scan budget (F118)
    /// * `progress` - Where it counts what it has done, if anything waits on it (F128)
    /// * `paged` - Whether it is one tablet of a scan's page over several (F141)
    /// * `kept` - What its page keeps for it, which goes with its reads or back to its own capture
    ///   ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    #[allow(clippy::too_many_arguments)]
    fn read_ahead(
        &mut self,
        mut held: Ahead,
        ask: WalkAsk,
        now: WalkCopy,
        reply: &kanal::Sender<Result<WalkPage, WalkRefusal>>,
        permit: Permit,
        progress: Option<Arc<PageWatch>>,
        paged: bool,
        kept: Option<WalkKept>,
    ) -> Result<Result<(), WalkRefusal>, (Permit, Option<WalkKept>)> {
        // asked as captured, on the same copy, and read to what this walk asks of it
        let lowered = |held: &mut Ahead| held.pending.lower_to(ask.limit as usize, page_bytes(&ask));
        if !ahead_holds(&held.ask, &ask, &held.copy, &now) || !lowered(&mut held) {
            self.walks.class_figures(ask.class).ahead_dropped += 1;
            return Err((permit, kept));
        }
        self.walks.class_figures(ask.class).ahead_read += 1;
        // read as a capture of its own would be, its copy its capture's and no wait for a capture, what its
        // capture step encoded of it held with what its step drew for them (O205)
        let captured_bytes = held.pending.held_bytes() + held.pending.encoded_held();
        let mut drawn = vec![permit];
        drawn.extend(held.drawn.take());
        Ok(self.start_reads(
            ask,
            held.pending,
            held.copy,
            reply,
            Duration::ZERO,
            held.held,
            captured_bytes,
            drawn,
            progress,
            paged,
            kept,
        ))
    }

    /// Refuse a scan's page on a node that answers no scans, by name and by a code no scan asks
    /// again, before anything is drawn for it (F116, F118)
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    fn answers_scans(&self, ask: &WalkAsk) -> Result<(), WalkRefusal> {
        if ask.class == WalkClass::Scan && !self.walks.scans.enabled {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                "this node answers no scan's pages: its scans.enabled is false",
            ));
        }
        Ok(())
    }

    /// Capture a scan's page the loop's second inbox held, its copy checked again as it is now
    ///
    /// Everything the page reports is taken here: its boundary is this capture's, so a walk that
    /// raises its floor to it never steps back past what the copy held when it was read.
    ///
    /// # Arguments
    ///
    /// * `queued` - The page, as it was admitted
    pub(super) fn capture_queued(&mut self, queued: QueuedCapture) {
        // no longer waiting: from here it is in flight or answered
        if !queued.paged {
            let places = self.walks.level_mut(queued.ask.latency);
            places.queued = places.queued.saturating_sub(1);
        }
        faults::count_capture(false);
        let QueuedCapture {
            ask,
            reply,
            admitted,
            permit,
            progress,
            paged,
            resume,
            keys,
            then,
            page,
            ahead,
            spec,
            kept,
        } = queued;
        let class = ask.class;
        // a page its waiter gave up while it waited for its capture is let go uncaptured, its bytes
        // given back with its permit (item 355)
        if progress.as_deref().is_some_and(PageWatch::is_abandoned) {
            self.walks.class_figures(class).abandoned += 1;
            return;
        }
        let scan = ScanOf { page, ahead, spec, kept };
        if let Err(refusal) =
            self.capture_now(ask, &reply, admitted.elapsed(), permit, progress, paged, resume, keys, then, scan)
        {
            self.walks.count_refusal(class, &refusal);
            let _ = reply.try_send(Err(refusal));
        }
    }

    /// Encode a planned partition a scan's page asked for, in a step of the loop's second inbox:
    /// the key as it is now, its own range alone, whole if it fits an uncut step or held as its
    /// archive's bytes, else its rows past the last piece's, at most a step's bytes of them, the
    /// rows its table's steps have shown [`ENCODE_TIME`] holds and what its copy takes in
    /// [`ENCODE_COPY_TIME`]; the step counted as one its page's class held this loop for, an
    /// encode step with its own cpu, rows and bytes (F130), and what its rows cost its own cpu
    /// learned for the table's next steps
    /// ([W5](../../../../docs/src/future-work/scans/tablet-reader.md#4-encode-resident-partitions-in-steps-on-the-loop),
    /// [item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md),
    /// [item 350](../../../../docs/src/appendix/resolved/encode-copy-deadline.md))
    ///
    /// # Arguments
    ///
    /// * `ask` - The partition, and where its capture goes
    pub(super) fn encode_step(&mut self, mut ask: crate::server::tables::walk::EncodeAsk) {
        // a fresh lookup of each key: the first's rows past its last piece's, at most a step's
        // bytes of them, the rows its time holds and what its copy takes before its deadline (M23,
        // item 350), and every key after it whole into what is left or not at all (F137), timed by
        // the wall and on this thread's own cpu (F130)
        let clock = StepClock::start();
        let batch = crate::server::tables::walk::EncodeBatch {
            tablet: ask.tablet,
            keys: &ask.keys,
            fields: ask.fields,
            // its page's spec, which its rows are held to on the loop (O188)
            spec: ask.spec.as_ref(),
            piece: crate::server::tables::walk::PieceAsk {
                after: ask.after.take(),
                bytes: STEP as u64,
                rows: self.walks.encodes.rows_of(ask.table),
                until: Some(clock.began() + faults::encode_copy_time().unwrap_or(ENCODE_COPY_TIME)),
            },
            // its first as today's step takes it, and every key after it whole or left (F137)
            whole: false,
        };
        // the answers into the room the page made for them, so the step allocates none
        let mut answers = std::mem::take(&mut ask.answers);
        answers.clear();
        let took = match D::table_of_id(ask.table) {
            Some(table) => self.tables.encode_tablet(table, &batch, &mut answers).ok(),
            None => None,
        };
        // a step that could not encode answers its first key as resident no longer, its archive read
        // as the map holds it, as a step of one key that failed did; never with nothing, which its
        // page would ask again for ever
        if took.is_none() {
            answers.clear();
            answers.push(None);
        }
        // a test may lengthen the step inside its clock, on its cpu or off it
        faults::stretch_step(StepKind::Encode);
        let time = clock.stop();
        // an encode step of its page's class: every key it looked up again, and what it copied off
        // the loop
        let (rows, bytes) = answers
            .iter()
            .flatten()
            .fold((0, 0), |(rows, bytes), captured| (rows + captured.copied_rows(), bytes + captured.bytes()));
        let keys = answers.len() as u64;
        self.walks.count_step(ask.class, StepKind::Encode, &time.sample(keys, rows, bytes), None, ask.table, ask.tablet);
        self.walks.class_figures(ask.class).resident_bytes += bytes;
        // what its rows cost the loop on its own cpu, which sizes the table's next steps (items
        // 347, 350 and 372)
        if let Some(took) = took {
            self.walks
                .encodes
                .learn(ask.table, Duration::from_nanos(time.cpu_ns), took.encoded_rows, took.held_by_rows);
        }
        // the page waits for it on its own task, which a dropped reply fails
        let _ = ask.reply.send(answers);
    }

    /// Refuse a scan's page the loop's second inbox held, for a shard that is stopping
    ///
    /// # Arguments
    ///
    /// * `queued` - The page, as it was admitted
    pub(super) fn refuse_queued(&mut self, queued: QueuedCapture) {
        if !queued.paged {
            let places = self.walks.level_mut(queued.ask.latency);
            places.queued = places.queued.saturating_sub(1);
        }
        faults::count_capture(false);
        let _ = queued.reply.try_send(Err(WalkRefusal::new(
            ErrorCode::Unavailable,
            "the shard stopped before the page was captured",
        )));
    }

    /// Check a page's copy as it is now and capture it, the checks admission made made again
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    /// * `reply` - Where its answer goes
    /// * `queued` - How long it waited for its capture
    /// * `permit` - Its bytes, drawn from the scan budget (F118)
    /// * `progress` - Where it counts what it has done, if anything waits on it (F128)
    /// * `paged` - Whether it is one tablet of a scan's page over several (F141)
    /// * `resume` - Where it goes on inside the partition at its cursor (F142)
    /// * `keys` - The partitions it walks, named in the order it hands them out (O197)
    /// * `then` - The tablets of the scan's page it is one tablet of, whose map its read ahead may run on
    ///   through (O181)
    /// * `scan` - The scan page it is one tablet of, and the tablets after it its step may take ahead (O174)
    #[allow(clippy::too_many_arguments)]
    fn capture_now(
        &mut self,
        ask: WalkAsk,
        reply: &kanal::Sender<Result<WalkPage, WalkRefusal>>,
        queued: Duration,
        permit: Permit,
        progress: Option<Arc<PageWatch>>,
        paged: bool,
        resume: Option<Vec<u8>>,
        keys: Option<Arc<NamedKeys>>,
        then: Option<Arc<[u16]>>,
        scan: ScanOf,
    ) -> Result<(), WalkRefusal> {
        // the table and the bounds, as admission found them
        let table = D::table_of_id(ask.table).ok_or_else(|| {
            WalkRefusal::new(
                ErrorCode::UnknownOperation,
                format!("this schema has no table with the identity {}", ask.table),
            )
        })?;
        let bounds = Self::walk_bounds(&ask, paged, resume.as_deref(), keys.as_ref(), then.as_ref(), scan.spec.as_ref())?;
        // still hosted here: a rehome or a move cannot have taken it while the page waited
        if self.walk_host(ask.tablet)? != self.shard_id {
            return Err(WalkRefusal::new(
                ErrorCode::StaleTopology,
                format!(
                    "tablet {} left executor {} while its page waited to be captured",
                    ask.tablet, self.shard_id
                ),
            ));
        }
        // the copy as it is now: an install or a quarantine begun since admission refuses it, and so
        // does a client's page's copy no longer a voter (F152)
        let copy = self.walk_copy(&ask, paged)?;
        let Some(bounds) = bounds else {
            // admission answers a page with nothing to walk, so none waits, but say so if one did
            return Err(WalkRefusal::new(
                ErrorCode::Internal,
                "a page with nothing to walk waited to be captured",
            ));
        };
        self.read_page(ask, table, bounds, copy, reply, queued, vec![permit], progress, paged, scan)
    }

    /// Capture a page and hand its reads to a task in its class's queue
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    /// * `table` - Its table
    /// * `bounds` - What it is captured by
    /// * `copy` - Its copy's group and installs, boundary and leadership, read with nothing
    ///   awaited since
    /// * `reply` - Where its answer goes
    /// * `queued` - How long it waited for its capture
    /// * `drawn` - What a scan's page drew from the scan budget, none for a driver's (F118)
    /// * `progress` - Where a scan's page counts what it has done, if anything waits on it (F128)
    /// * `paged` - Whether it is one tablet of a scan's page over several (F141)
    /// * `scan` - The scan page it is one tablet of, and the tablets after it this step may take ahead
    ///   of their walks (O174)
    #[allow(clippy::too_many_arguments)]
    fn read_page(
        &mut self,
        ask: WalkAsk,
        table: D::TableNames,
        bounds: WalkBounds,
        copy: WalkCopy,
        reply: &kanal::Sender<Result<WalkPage, WalkRefusal>>,
        queued: Duration,
        drawn: Vec<Permit>,
        progress: Option<Arc<PageWatch>>,
        paged: bool,
        scan: ScanOf,
    ) -> Result<(), WalkRefusal> {
        // the capture, which is the only part the loop waits on, timed by the wall and on this
        // thread's own cpu (F130)
        let clock = StepClock::start();
        let captured = self.tables.walk_tablet(table, &bounds);
        // and the tablets its page reads next, captured ahead of their walks in the same step while it
        // has room; a capture that failed takes none (O174)
        let mut run = AheadRun::default();
        if let (Ok(_), Some(page), Some(next)) = (&captured, scan.page, scan.ahead.as_deref()) {
            self.capture_ahead(table, &ask, &bounds, page, next, &clock, &mut run);
        }
        // and the planned partitions of a scan page's small tablets encoded in the same step, its own and those
        // it took ahead, within an encode step's room summed over the step, its own within its walk's draw
        // ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
        let mut captured = captured;
        let mut encodes = CaptureEncodes::default();
        if let (Ok(pending), Some(_)) = (captured.as_mut(), scan.page) {
            let own_room = drawn.iter().map(Permit::bytes).sum::<u64>().saturating_sub(pending.held_bytes());
            let taken = usize::try_from(run.taken).unwrap_or(usize::MAX);
            encodes = self.encode_at_capture(table, &ask, &bounds, pending, own_room, taken, &clock);
        }
        // a test may lengthen the step inside its clock, on its cpu or off it
        faults::stretch_step(StepKind::Capture);
        let time = clock.stop();
        let held = time.wall;
        // a capture that failed held the loop all the same, so it is a step its class held it for
        let pending = match captured {
            Ok(pending) => pending,
            Err(error) => {
                self.walks.count_step(ask.class, StepKind::Capture, &time.sample(0, 0, 0), None, ask.table, ask.tablet);
                return Err(WalkRefusal::new(
                    ErrorCode::Internal,
                    format!("the page could not be captured: {error:?}"),
                ));
            }
        };
        // the capture is a step its class held this loop for, by its kind with the keys it looked
        // at and what it copied off the loop (M23, F130), and by its parts, its rest what of its wall
        // they did not take, a table that does not time them giving none (item 353); the tablets it
        // took ahead are of the same step, their keys, rows, bytes and parts with its own (O174), and so are
        // the partitions it encoded, as the keys it looked up again and what it copied off the loop (O205)
        let sample = time.sample(
            pending.looked_up() + run.looked_up + encodes.keys,
            pending.held_rows() + run.held_rows + encodes.rows,
            pending.held_bytes() + run.held_bytes + encodes.bytes,
        );
        let mut parts = pending.parts();
        parts.absorb(&run.parts);
        let parts = (parts.captures > 0).then(|| parts.with_rest(sample.wall_ns));
        self.walks.count_step(ask.class, StepKind::Capture, &sample, parts.as_ref(), ask.table, ask.tablet);
        self.walks.class_figures(ask.class).resident_bytes += pending.held_bytes() + run.held_bytes + encodes.bytes;
        // the tablets taken ahead, kept for the walks that ask for them, and the partitions it encoded
        self.walks.class_figures(ask.class).ahead += run.taken;
        self.walks.class_figures(ask.class).capture_encoded += encodes.keys;
        // and its own reads started, what it holds of its encodes among what its capture holds (O205)
        let captured_bytes = pending.held_bytes() + pending.encoded_held();
        self.start_reads(ask, pending, copy, reply, queued, held, captured_bytes, drawn, progress, paged, scan.kept)
    }

    /// Take the tablets of a scan's page after the one a capture step captured ahead of their walks, in
    /// the same step: each small, unrefused and hosted here, in order, until one is not, or the step has
    /// held its loop past [`AHEAD_TIME`], or the run's partitions by their counts pass what its page may
    /// still hand out
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    ///
    /// The first tablet that is not taken ends the run, so its walk is asked as every walk was and meets
    /// whatever refuses it there. A capture that holds bytes of its own, captured whole, is let go: no draw
    /// covers it until its walk asks.
    ///
    /// # Arguments
    ///
    /// * `table` - The page's table
    /// * `ask` - What the step's own tablet was asked for
    /// * `bounds` - What the step's own tablet was captured by
    /// * `page` - The scan page's number on this shard
    /// * `next` - The tablets of the page after it, each with its floor
    /// * `clock` - The step's clock
    /// * `run` - What the run took
    #[allow(clippy::too_many_arguments)]
    fn capture_ahead(
        &mut self,
        table: D::TableNames,
        ask: &WalkAsk,
        bounds: &WalkBounds,
        page: u64,
        next: &[(u16, u64)],
        clock: &StepClock,
        run: &mut AheadRun,
    ) {
        // only a scan page's tablets over several are taken ahead
        if ask.class != WalkClass::Scan || !bounds.plan || bounds.keys.is_some() {
            return;
        }
        // how long the step may take tablets ahead, and the partitions its run may come to: what its page
        // may still hand out, its own tablet's among them
        let until = clock.began() + faults::ahead_time().unwrap_or(AHEAD_TIME);
        let mut partitions = self.tables.tablet_counts(table, ask.tablet).partitions();
        for (tablet, floor) in next.iter().copied().take(AHEAD_TABLETS) {
            // no tablet starts once the step has held its loop its bound
            if Instant::now() >= until {
                break;
            }
            // nor one taken already, nor one a test refuses, whose checks it counts
            if self.walks.holds_ahead(page, tablet) || faults::walk_tablet_faulted(ask.table.0, tablet) {
                break;
            }
            // a small tablet, whose run stays within what the page may hand out
            let counts = self.tables.tablet_counts(table, tablet);
            partitions = partitions.saturating_add(counts.partitions());
            if counts.resident > AHEAD_RESIDENT || partitions > u64::from(ask.limit) {
                break;
            }
            // its page's first walk of it, at its own floor, checked as its own capture would check it
            let (low, high) = tablet_range(tablet);
            let ahead_ask = WalkAsk {
                tablet,
                low,
                high,
                after: None,
                at_least: (floor > 0).then_some(floor),
                ..*ask
            };
            let then = bounds.read_on.then.as_ref();
            // its page's spec, as its first walk's (O188)
            let Ok(Some(ahead_bounds)) = Self::walk_bounds(&ahead_ask, true, None, None, then, bounds.spec.as_ref()) else {
                break;
            };
            if self.walk_host(tablet).ok() != Some(self.shard_id) {
                break;
            }
            let Ok(copy) = self.walk_copy(&ahead_ask, true) else {
                break;
            };
            // its capture, timed by the wall as its own step's would be
            let started = Instant::now();
            let Ok(pending) = self.tables.walk_tablet(table, &ahead_bounds) else {
                break;
            };
            let held = started.elapsed();
            // a capture of whole partitions holds bytes no draw covers until its walk asks
            if pending.held_bytes() > 0 {
                break;
            }
            run.looked_up += pending.looked_up();
            run.held_rows += pending.held_rows();
            run.held_bytes += pending.held_bytes();
            run.parts.absorb(&pending.parts());
            run.taken += 1;
            // kept in the shard's own deque, in the order its page asks them, for the walk that asks
            self.walks.ahead.push_back(Ahead {
                page,
                ask: ahead_ask,
                pending,
                copy,
                held,
                // its encodes, if its step takes any, are drawn for once every tablet is taken (O205)
                drawn: None,
            });
        }
    }

    /// Encode the planned partitions of a scan page's small tablets in the capture step that took them: its
    /// own tablet's, if its capture holds at most [`AHEAD_RESIDENT`] and goes on inside none, then each tablet the
    /// step took ahead of its walk, in order, every partition whole into the step's room or left
    /// ([O205](../../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions))
    ///
    /// The room is one encode step's summed over the step: [`STEP`] bytes, the rows its table's cost allows
    /// and [`ENCODE_ROWS_WHOLE`] at most, [`ENCODE_KEYS`] keys, and the copy's [`ENCODE_COPY_TIME`] from
    /// here, never past the step's [`AHEAD_TIME`], so the step holds its loop no longer than a step of
    /// either kind and a small capture and three rows. The first tablet left short ends it. The own
    /// tablet's answers are held within its walk's draw; those of the tablets taken ahead, which hold them
    /// before their walks draw anything, within one draw the step makes without waiting, split among them
    /// and the rest given back, so with no room in the budget now they stay planned. What it encoded
    /// teaches its table's row cost by its own cpu, as an encode step's rows do (item 372).
    ///
    /// Returns what it encoded, which is the step's.
    ///
    /// # Arguments
    ///
    /// * `table` - The page's table
    /// * `ask` - What the step's own tablet was asked for
    /// * `bounds` - What the step's own tablet was captured by
    /// * `pending` - The step's own tablet's capture
    /// * `own_room` - The bytes its walk drew that its capture does not hold
    /// * `taken` - How many tablets the step took ahead, the last of the shard's deque
    /// * `clock` - The step's clock
    #[allow(clippy::too_many_arguments)]
    fn encode_at_capture(
        &mut self,
        table: D::TableNames,
        ask: &WalkAsk,
        bounds: &WalkBounds,
        pending: &mut crate::server::tables::walk::PendingWalk,
        own_room: u64,
        taken: usize,
        clock: &StepClock,
    ) -> CaptureEncodes {
        let mut done = CaptureEncodes::default();
        // only a scan page's tablets, planned and of no named keys, as the tablets it takes ahead
        if ask.class != WalkClass::Scan || !bounds.plan || bounds.keys.is_some() {
            return done;
        }
        // its own tablet if small, by what its capture holds, and read from its first partition; and those
        // it took ahead, the last of the shard's deque; a step that planned none of them reads no clock
        let own = bounds.resume.is_none() && pending.resident_len() <= AHEAD_RESIDENT && pending.planned_count() > 0;
        let first = self.walks.ahead.len().saturating_sub(taken);
        let planned = self.walks.ahead.iter().skip(first).any(|held| held.pending.planned_count() > 0);
        if !own && !planned {
            return done;
        }
        // the step's room, its deadline the copy's from now and never past its bound for taking tablets
        let started = Instant::now();
        let step_until = clock.began() + faults::ahead_time().unwrap_or(AHEAD_TIME);
        let mut room = CaptureRoom {
            bytes: STEP as u64,
            rows: self.walks.encodes.rows_of(ask.table).min(ENCODE_ROWS_WHOLE),
            keys: ENCODE_KEYS,
            until: (started + faults::encode_copy_time().unwrap_or(ENCODE_COPY_TIME)).min(step_until),
        };
        // timed on this thread's own cpu, which its table's row cost is learned from (item 372)
        let cpu_before = crate::server::step_clock::thread_cpu_ns();
        let spec = bounds.spec.as_ref();
        let tables = &self.tables;
        let walks = &mut self.walks;
        // its own tablet first, within its walk's draw
        let mut going = true;
        if own {
            let bytes = room.bytes.min(own_room);
            going = encode_planned_of::<D>(
                tables,
                table,
                ask,
                spec,
                pending,
                bytes,
                &mut room,
                &mut walks.encode_keys,
                &mut walks.encode_answers,
                &mut done,
            );
        }
        // then the tablets it took ahead, in order, under one draw the step makes without waiting for room
        if going && planned && !room.is_spent() && Instant::now() < room.until {
            if let Some(mut permit) = self.scans.budget.try_draw(ask.latency, room.bytes) {
                for held in walks.ahead.iter_mut().skip(first) {
                    if room.is_spent() {
                        break;
                    }
                    let bytes = room.bytes;
                    let whole = encode_planned_of::<D>(
                        tables,
                        table,
                        &held.ask,
                        spec,
                        &mut held.pending,
                        bytes,
                        &mut room,
                        &mut walks.encode_keys,
                        &mut walks.encode_answers,
                        &mut done,
                    );
                    // its share of the draw goes with it to its walk, or back to the budget if it is let go
                    let holds = held.pending.encoded_held();
                    if holds > 0 {
                        held.drawn = Some(permit.split_off(holds));
                    }
                    if !whole {
                        break;
                    }
                }
                // the rest of the draw given back
                drop(permit);
            }
        }
        // a step whose rows ran out was held by them, so however few it took they teach (item 372)
        done.held_by_rows |= room.rows == 0;
        // what it encoded teaches its table's row cost by its own cpu, as an encode step does
        let spent = cpu_before.and_then(|before| {
            crate::server::step_clock::thread_cpu_ns().map(|after| after.saturating_sub(before))
        });
        if let Some(spent) = spent {
            self.walks
                .encodes
                .learn(ask.table, Duration::from_nanos(spent), done.encoded_rows, done.held_by_rows);
        }
        done
    }

    /// Start a captured page's reads in a task of its class's queue: its encoder set, a scan page's
    /// capture drawn for, its flight noted, and its task spawned
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    /// * `pending` - Its capture
    /// * `copy` - Its copy's group and installs, boundary and leadership, as its capture found them
    /// * `reply` - Where its answer goes
    /// * `queued` - How long it waited for its capture
    /// * `held` - How long its capture held the loop
    /// * `captured_bytes` - The bytes its capture copied off the loop
    /// * `drawn` - What a scan's page drew from the scan budget, none for a driver's (F118)
    /// * `progress` - Where a scan's page counts what it has done, if anything waits on it (F128)
    /// * `paged` - Whether it is one tablet of a scan's page over several (F141)
    /// * `kept` - What its scan page keeps for it, if it is one tablet of one
    ///   ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    #[allow(clippy::too_many_arguments)]
    fn start_reads(
        &mut self,
        ask: WalkAsk,
        mut pending: crate::server::tables::walk::PendingWalk,
        copy: WalkCopy,
        reply: &kanal::Sender<Result<WalkPage, WalkRefusal>>,
        queued: Duration,
        held: Duration,
        captured_bytes: u64,
        mut drawn: Vec<Permit>,
        progress: Option<Arc<PageWatch>>,
        paged: bool,
        kept: Option<WalkKept>,
    ) -> Result<(), WalkRefusal> {
        let (group, boundary, led) = copy;
        // a planned page asks this loop for each resident partition, as a step of its second inbox
        // that names the page's table (M23)
        let plans = pending.plans();
        if plans {
            let encode_tx = self.shard_local_tx.clone();
            let (table_id, class) = (ask.table, ask.class);
            pending.set_encoder(crate::server::tables::walk::Encoder(Box::new(
                move |mut encode: crate::server::tables::walk::EncodeAsk| {
                    encode.table = table_id;
                    encode.class = class;
                    let encode_tx = encode_tx.clone();
                    Box::pin(async move { encode_tx.send(ServerMsg::EncodeStep(Box::new(encode))).await.is_ok() })
                },
            )));
        }
        // a scan page's capture past what it drew draws its excess now, or is refused, and its
        // reads draw what they read past both (F118)
        let draws = match ask.class {
            WalkClass::Driver => None,
            WalkClass::Scan => {
                let budget = self.scans.budget.clone();
                // what its capture copied, and what its capture step encoded of its planned partitions (O205)
                let captured = pending.held_bytes() + pending.encoded_held();
                let mut total: u64 = drawn.iter().map(Permit::bytes).sum();
                if captured > total {
                    let more = captured - total;
                    drawn.push(budget.try_draw(ask.latency, more).ok_or_else(|| scan_refusal(budget.note_shed(more), None))?);
                    total += more;
                }
                // what its page kept for it is held, never free room: its permits drawn as the page's own
                // and its bytes held, so a record it takes is held as a read one is (O191)
                let (carried, mut kept) = match kept {
                    Some(mut kept) => (kept.own.take_permits(), Some(kept)),
                    None => (Vec::new(), None),
                };
                let carried_bytes: u64 = carried.iter().map(Permit::bytes).sum();
                drawn.extend(carried);
                if let Some(kept) = kept.take() {
                    pending.hand_kept(kept);
                }
                // its draws waiting their turn for room stop once its waiter gives it up (F135)
                Some(
                    PageDraws::new(budget, ask.latency, total + carried_bytes, captured + carried_bytes)
                        .watched(progress.clone()),
                )
            }
        };
        // the page is known by a number until its reads land
        let id = self.walks.next;
        self.walks.next += 1;
        self.walks.flight.insert(
            id,
            InFlight {
                ask,
                reply: reply.clone(),
                group,
                boundary,
                led,
                held,
                captured_bytes,
                queued,
                drawn,
                watch: progress.clone(),
                paged,
            },
        );
        // the reads, posting back to this loop: a driver's in the medium queue as they always
        // were, a scan's in the scan queue in steps that yield (F117)
        let loop_tx = self.shard_local_tx.clone();
        let (queue, steps): (TaskQueueHandle, Steps) = match ask.class {
            // a planned driver's page yields in steps as a scan's does, in the queue drivers read in
            // (M23); one captured whole runs as every page did before
            WalkClass::Driver if plans => (self.medium_priority, Steps::yielding()),
            WalkClass::Driver => (self.medium_priority, Steps::unyielding()),
            // a scan's steps end its poll by their own clock past the budget, so a get never waits
            // out the scan queue's timer (O224)
            WalkClass::Scan => (self.scan_priority, Steps::scan(self.scans.poll_budget)),
        };
        // the page's watch, which a test's hold of its reads lets it go by too (item 355)
        let held_watch = progress.clone();
        // and a scan's archived reads paced by their device's idle time, under its ceiling or
        // within its trickle; a driver's go as fast as they always did (F119)
        let pace = match ask.class {
            WalkClass::Driver => None,
            WalkClass::Scan => pending.pace().map(|pace| {
                // at its page's level, counted in this shard's slot on its device (F175)
                PagePace::reporting(pace, progress).at(ReadAt {
                    level: ask.latency,
                    slot: self.shard_id,
                })
            }),
        };
        let (held_table, class) = (ask.table.0, ask.class);
        // a scan's reads at its page's level's I/O priority, which the scan queue's is not unless the page is
        // Bulk, and a driver's at its queue's, its level never read (F176)
        let scan_level = matches!(class, WalkClass::Scan).then_some(ask.latency);
        let reads = async move {
                // a test may hold a class's reads, so the page stays in flight (F116), until its
                // waiter gives it up (item 355)
                faults::wait_walk_reads(held_table, class, || {
                    held_watch.as_deref().is_some_and(PageWatch::is_abandoned)
                })
                .await;
                let started = Instant::now();
                // the merge's own cpu read across its polls alone, so its waits for reads, credit
                // and encode steps are never counted as its work (F157), and its polls by the wall
                // (item 375), its own cpu too unless a test asked for its thread's clock (O212)
                let (outcome, holds) = PolledCpu::of(faults::PolledKind::Merge, Box::pin(pending.finish(steps, draws, pace))).await;
                let _ = loop_tx
                    .send(ServerMsg::Walked {
                        call: id,
                        outcome,
                        read: started.elapsed(),
                        holds,
                    })
                    .await;
            };
        let reads = match scan_level {
            Some(level) => futures::future::Either::Left(crate::server::level_queues::at_level(level, reads)),
            None => futures::future::Either::Right(reads),
        };
        let spawned = glommio::spawn_local_into(reads, queue);
        match spawned {
            Ok(task) => {
                task.detach();
                Ok(())
            }
            Err(error) => {
                self.walks.flight.remove(&id);
                Err(WalkRefusal::new(
                    ErrorCode::Internal,
                    format!("the page's reads could not be started: {error}"),
                ))
            }
        }
    }

    /// The bounds a page is captured by, once its range is checked against its tablet
    ///
    /// Returns none when the cursor is at the range's last key, which leaves nothing to walk.
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    /// * `paged` - Whether it is one tablet of a scan's page over several, which may cut a
    ///   partition (F142)
    /// * `resume` - Where it goes on inside the partition at its cursor, if an earlier page cut it
    /// * `keys` - The partitions it walks, named in the order it hands them out, if it names them (O197)
    /// * `then` - The tablets of the scan's page it is one tablet of, if it is one (O181)
    /// * `spec` - The scan's spec its encode steps hold its rows to on the loop, if any (O188)
    fn walk_bounds(
        ask: &WalkAsk,
        paged: bool,
        resume: Option<&[u8]>,
        keys: Option<&Arc<NamedKeys>>,
        then: Option<&Arc<[u16]>>,
        spec: Option<&crate::server::tables::walk::spec::ReadSpec>,
    ) -> Result<Option<WalkBounds>, WalkRefusal> {
        // a tablet id is twelve bits
        if usize::from(ask.tablet) >= TABLET_COUNT {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                format!("there is no tablet {}", ask.tablet),
            ));
        }
        // the range is inside the tablet and not empty
        let (tablet_low, tablet_high) = tablet_range(ask.tablet);
        if ask.low < tablet_low || ask.high > tablet_high || ask.low > ask.high {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                format!(
                    "{:016x}..={:016x} is not a range of tablet {}, which is {tablet_low:016x}..={tablet_high:016x}",
                    ask.low, ask.high, ask.tablet
                ),
            ));
        }
        // a page holds at least one partition and at most the most any page of its kind may (O186)
        let most = most_partitions(ask, paged);
        if ask.limit == 0 || ask.limit > most {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                format!("a page holds 1 to {most} partitions, not {}", ask.limit),
            ));
        }
        if ask.max_bytes == 0 || ask.max_bytes > WALK_MAX_BYTES {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                format!("a page holds 1 to {WALK_MAX_BYTES} bytes, not {}", ask.max_bytes),
            ));
        }
        // a position is one this node wrote, inside a partition a cursor names, on a page that cuts
        if let Some(position) = resume {
            if let Err(why) = crate::server::tables::walk::Position::decode(position) {
                return Err(WalkRefusal::new(ErrorCode::InvalidRequest, why));
            }
            if !paged || ask.after.is_none_or(|after| after < ask.low || after > ask.high) {
                return Err(WalkRefusal::new(
                    ErrorCode::InvalidRequest,
                    "a page goes on inside a partition its cursor does not name",
                ));
            }
        }
        // a walk of named keys walks a step of an ordered page's partitions, its range their least and
        // greatest, from the first it names: never past a cursor, nor inside a partition (O197)
        if let Some(refusal) = keys.and_then(|named| named_refusal(ask, resume, named)) {
            return Err(refusal);
        }
        // the page starts past its cursor, or at it when it goes on inside the partition there; a
        // cursor at the last key leaves nothing to walk
        let start = match ask.after {
            Some(after) if resume.is_some() => after,
            Some(after) if after >= ask.high => return Ok(None),
            Some(after) => (after + 1).max(ask.low),
            None => ask.low,
        };
        Ok(Some(WalkBounds {
            tablet: ask.tablet,
            start,
            high: ask.high,
            limit: ask.limit as usize,
            max_bytes: page_bytes(ask),
            // a scan's page is planned on the loop, its partitions encoded in steps, and since
            // M23's seventh step a driver's too, unless it asked to be captured whole
            plan: ask.class == WalkClass::Scan || ask.plan,
            // only a scan's page over several tablets cuts a partition, and it is planned (F142)
            cut: paged && ask.class == WalkClass::Scan,
            resume: resume.map(<[u8]>::to_vec),
            fields: ask.fields,
            // only a scan's page over several tablets counts its rows alone, as an aggregate's page asks (O184)
            counts: ask.counts && paged && ask.class == WalkClass::Scan,
            // and only a scan's page has its rows held to its spec on the loop (O188)
            spec: spec.filter(|_| ask.class == WalkClass::Scan).cloned(),
            keys: keys.cloned(),
            // a driver's walk goes on through its tablets in key order, so it reads its map ahead past
            // its tablet; a scan's reads it only as far as its own request does: to its range's last
            // key, and on through the tablets its page reads after it, an `Arc`'s count moved (O181)
            read_on: match ask.class {
                WalkClass::Driver => ReadOn::driver(),
                WalkClass::Scan => ReadOn::scan(ask.high, then.cloned()),
            },
        }))
    }

    /// The executor of this node hosting a tablet's copy
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    pub(super) fn walk_host(&self, tablet: u16) -> Result<usize, WalkRefusal> {
        // a standalone node deals its tablets to its executors itself
        let Some(local) = &self.local else {
            return Ok(self.hosting.owner_of_tablet(usize::from(tablet)));
        };
        let node: NodeId = local.borrow().node;
        // a cluster node hosts the copy the map names it for, a learner's included
        let map = self.map.get();
        let mine = map
            .replicas_of(usize::from(tablet))
            .into_iter()
            .chain(map.learner_of(usize::from(tablet)))
            .find(|addr| addr.node == node);
        match mine {
            Some(addr) => Ok(self.hosting.host_of_slot(addr.shard)),
            None => Err(WalkRefusal::new(
                ErrorCode::StaleTopology,
                format!("this node holds no copy of tablet {tablet}"),
            )),
        }
    }

    /// Check the copy a page reads against its group, and say where it is
    ///
    /// Returns the group and how many installs it had begun, the applied index, and whether the
    /// copy leads; all none on a standalone node, whose tables are their own.
    ///
    /// # Arguments
    ///
    /// * `ask` - What the page asks for
    /// * `voters_only` - Whether only a voter's copy is read: a client's scan page's, never a
    ///   driver's walk, which reads a learner's copy for a move's copier
    ///   ([F152](../../../../docs/src/features/cluster-scan-pages.md))
    #[allow(clippy::type_complexity)]
    fn walk_copy(
        &self,
        ask: &WalkAsk,
        voters_only: bool,
    ) -> Result<(Option<(GroupId, u64)>, Option<u64>, Option<bool>), WalkRefusal> {
        // a copy a test refuses where it stands, as a cluster's may be (item 387)
        if let Some(code) = crate::server::faults::walk_tablet_refused(ask.table.0, ask.tablet) {
            return Err(WalkRefusal::new(code, format!("a test refuses tablet {}", ask.tablet)));
        }
        // a standalone node has no groups, and its tables are the whole of its state
        let Some(replication) = &self.replication else {
            return Ok((None, None, None));
        };
        let node = self
            .local
            .as_ref()
            .map_or(NodeId(Uuid::nil()), |local| local.borrow().node);
        // the group serving the tablet of the table on this shard
        let Some(group_id) = replication.tablets.get(&(ask.table, ask.tablet)).copied() else {
            return Err(WalkRefusal::new(
                ErrorCode::Unavailable,
                format!("this shard serves no group for tablet {} of the table yet", ask.tablet),
            ));
        };
        let Some(slot) = replication.groups.get(&group_id) else {
            return Err(WalkRefusal::new(
                ErrorCode::Unavailable,
                format!("group {group_id} is not up on this shard yet"),
            ));
        };
        // a copy starting or down has no state to read
        let Some(raft) = &slot.raft else {
            return Err(WalkRefusal::new(
                ErrorCode::Unavailable,
                format!("the copy of group {group_id} is starting"),
            ));
        };
        if slot.start_failed || slot.core_dead.is_some() {
            return Err(WalkRefusal::new(
                ErrorCode::Unavailable,
                format!("the copy of group {group_id} is down"),
            ));
        }
        let state = slot.state.borrow();
        // a copy being replaced by a snapshot is not whole
        if state.installing || state.pending_install.is_some() {
            return Err(WalkRefusal::new(
                ErrorCode::Unavailable,
                format!("the copy of group {group_id} is installing a snapshot"),
            ));
        }
        // a quarantined copy serves no read, and a walk is one
        if let Some(quarantine) = &state.quarantined {
            return Err(WalkRefusal::new(
                ErrorCode::Quarantined,
                format!("the copy of group {group_id} is quarantined: {quarantine:?}"),
            ));
        }
        // a client's page reads a voter's copy alone: one its map marks a learner, or whose applied
        // membership names it no voter, as either is between a move's change and its publication,
        // is refused by name, and its client asks another (F152)
        if voters_only {
            if let Some(why) = not_a_voter(slot.spec.learner, &state.membership, slot.spec.me(node)) {
                return Err(WalkRefusal::new(
                    ErrorCode::Unavailable,
                    format!("the copy of group {group_id} here {why}, and a client's scan reads voters alone"),
                ));
            }
        }
        // a copy behind the walk's floor would step back past what a page already saw
        let applied = state.applied_index();
        if let Some(at_least) = ask.at_least {
            if applied < at_least {
                return Err(WalkRefusal {
                    code: ErrorCode::Unavailable,
                    msg: format!(
                        "the copy of group {group_id} has applied {applied}, behind the walk's floor of {at_least}"
                    ),
                    applied: Some(applied),
                    shed: None,
                });
            }
        }
        // whether it leads, a handle that was shut down not counting (Resolved #197)
        let led = {
            let watch = raft.metrics();
            let metrics = watch.borrow_watched();
            metrics.running_state.is_ok() && metrics.current_leader == Some(slot.spec.me(node))
        };
        Ok((Some((group_id, slot.installs.get())), Some(applied), Some(led)))
    }

    /// Answer a page whose reads have landed, once its copy is checked again
    ///
    /// # Arguments
    ///
    /// * `id` - The page's number
    /// * `outcome` - What its reads came to
    /// * `read` - How long they took
    /// * `holds` - Its merge's polls: their own cpu (F157), and those past each bound by the wall
    ///   with the longest (item 375)
    #[instrument(name = "Shard::handle_walked", skip(self, outcome), err(Debug))]
    pub(super) async fn handle_walked(
        &mut self,
        id: u64,
        outcome: Result<WalkRows, ServerError>,
        read: Duration,
        holds: PollHolds,
    ) -> Result<(), ServerError> {
        // a page nobody is waiting on any more has nothing to answer
        let Some(flight) = self.walks.flight.remove(&id) else {
            return Ok(());
        };
        // what its merge and its readers spent on this shard's cpu, whatever the page came to (F157),
        // and every poll of either that held it past a bound by the wall (item 375)
        let readers = outcome.as_ref().map_or_else(|_| PollHolds::default(), |rows| rows.reader_holds);
        let figures = self.walks.class_figures(flight.ask.class);
        figures.merge_cpu_ns = figures.merge_cpu_ns.saturating_add(holds.cpu_ns).saturating_add(readers.cpu_ns);
        figures.polls.merges.held(&holds);
        figures.polls.readers.held(&readers);
        // the copy checked before what the reads came to: a page whose copy began an install or
        // was quarantined while it read is refused whatever they found, since they may have met
        // the install's files, and nothing it read is taken as a fault of the copy as it is now
        // (W5's sixth step, M23)
        let changed = self.copy_changed(&flight);
        let answer = match (changed, outcome) {
            (Some(refusal), _) => Err(refusal),
            // a scan page whose reads found no room in the scan budget is shed by it (F118)
            (None, Err(ServerError::Shoal(ShoalError::ScanBudget { needed, limit, key }))) => {
                Err(scan_refusal(Shed { needed, limit }, Some(key)))
            }
            // a record that failed its checksum quarantines its copy, as a read that met it would
            (None, Err(ServerError::Shoal(ShoalError::CorruptArchive {
                archive,
                partition_id,
                ..
            }))) => {
                if let Some(table) = D::table_of_id(flight.ask.table) {
                    self.quarantine_partition(
                        table,
                        partition_id,
                        crate::server::control::repair::QuarantineReason::Checksum,
                    )
                    .await;
                }
                Err(WalkRefusal::new(
                    ErrorCode::CorruptArchive,
                    format!("partition {partition_id:016x} failed its checksum in archive {archive}"),
                ))
            }
            (None, Err(error)) => Err(WalkRefusal::new(
                ErrorCode::StorageRead,
                format!("the page's reads failed: {error:?}"),
            )),
            (None, Ok(rows)) => Ok(rows),
        };
        event!(
            Level::DEBUG,
            msg = "a page of a walk was read",
            tablet = flight.ask.tablet,
            held_us = flight.held.as_micros(),
            read_us = read.as_micros(),
            ok = answer.is_ok()
        );
        // the page, its draws handed to it so they drop with its bytes (F118)
        let reply = flight.reply.clone();
        let class = flight.ask.class;
        // a page its waiter gave up answers nobody, and is counted as given up whatever it came to,
        // its draws dropping with it here (item 355)
        if flight.watch.as_deref().is_some_and(PageWatch::is_abandoned) {
            self.walks.class_figures(class).abandoned += 1;
            return Ok(());
        }
        let answer = answer.map(|rows| Self::walked_page(flight, rows, read));
        // counted by its class: what it read and why it ended, or why it was refused (M23)
        let answer = match answer {
            Ok(page) => {
                self.walks.count_answer(&page);
                Ok(page)
            }
            Err(refusal) => {
                self.walks.count_refusal(class, &refusal);
                Err(refusal)
            }
        };
        let _ = reply.try_send(answer);
        Ok(())
    }

    /// Why a page's copy is no longer the one it began on, if it is not: an install begun, under
    /// way or a quarantine set while the page read, or the group gone from this node
    ///
    /// # Arguments
    ///
    /// * `flight` - The page, as it began
    fn copy_changed(&self, flight: &InFlight) -> Option<WalkRefusal> {
        // a standalone node's copy is always its own
        let (group_id, installs) = flight.group?;
        // the copy has to be whole still, and to have begun no install while the page read
        let changed = match self
            .replication
            .as_ref()
            .and_then(|replication| replication.groups.get(&group_id))
        {
            Some(slot) => {
                let state = slot.state.borrow();
                slot.installs.get() != installs || state.installing || state.quarantined.is_some()
            }
            None => true,
        };
        changed.then(|| {
            WalkRefusal::new(
                ErrorCode::Unavailable,
                format!("the copy of group {group_id} was replaced or quarantined while the page read; ask again"),
            )
        })
    }

    /// The page a walk hands out, its copy checked already
    ///
    /// # Arguments
    ///
    /// * `flight` - The page, as it began
    /// * `rows` - What its reads came to
    /// * `read` - How long they took
    fn walked_page(flight: InFlight, mut rows: WalkRows, read: Duration) -> WalkPage {
        // the bytes of what it leaves its page to keep split off its draws once, so its answer's draws
        // hold what its partitions do and what it holds besides (O191)
        let mut drawn: Vec<Permit> = flight.drawn.into_iter().chain(std::mem::take(&mut rows.drawn)).collect();
        let mut store = std::mem::take(&mut rows.store);
        let held_bytes = store.cover_from(&mut drawn, rows.held);
        WalkPage {
            table: flight.ask.table,
            tablet: flight.ask.tablet,
            ask: flight.ask,
            partitions: rows.partitions,
            counted: rows.counted,
            bytes: rows.bytes,
            boundary: flight.boundary,
            led: flight.led,
            next: rows.next,
            group: flight.group.map(|(group, _)| group),
            resident: rows.resident,
            archived: rows.archived,
            reprobed: rows.reprobed,
            reads: rows.reads,
            map_reads: rows.map_reads,
            map_bytes: rows.map_bytes,
            map_cached: rows.map_cached,
            planned: rows.planned,
            encode_steps: rows.encode_steps,
            largest_step: rows.largest_step,
            captured_bytes: flight.captured_bytes,
            held: flight.held,
            read,
            queued: flight.queued,
            drawn,
            paced: rows.paced,
            passed: rows.passed,
            held_bytes,
            from_memory: rows.from_memory,
            from_archives: rows.from_archives,
            position: rows.position.unwrap_or_default(),
            full: rows.full,
            store,
            read_on: rows.read_on,
            kept: rows.kept,
            kept_dropped: rows.kept_dropped,
        }
    }

    /// Answer a `Walk` admin read from the copy this node holds
    ///
    /// On a cluster only an admin may ask, as for a mutation, since a walk reads a table whole and
    /// a bucket's generated tables are walked like any other; a standalone node, which names no
    /// admins, answers only a connection that is not authenticated.
    ///
    /// # Arguments
    ///
    /// * `tx` - The client's relay
    /// * `id` - The id the request was sent under
    /// * `principal` - Who the connection authenticated as, if it did
    /// * `request` - The request, a `Walk`
    pub(super) fn admin_walk(
        &mut self,
        tx: AsyncSender<Reply>,
        id: Uuid,
        principal: Option<String>,
        request: &AdminRequest,
    ) {
        let map = self.map.get();
        let node = self
            .local
            .as_ref()
            .map_or(NodeId(Uuid::nil()), |local| local.borrow().node);
        let topology_version = map.version;
        // a refusal decided here, before any page is asked
        let refuse = |error: AdminError| AdminResponse {
            node,
            topology_version,
            outcome: Err(error),
        };
        // who may walk: a cluster's admins, or a standalone node's operator
        let allowed = if self.control.is_some() {
            principal
                .as_ref()
                .is_some_and(|principal| map.admins.contains(principal))
        } else {
            principal.is_none()
        };
        if !allowed {
            let error = if self.control.is_some() {
                // a cluster's refusal names who asked, never its admins (item 422)
                not_an_admin(principal.as_deref(), "walk a table")
            } else {
                // a standalone node names no admins, so there is no list to keep back
                AdminError::new(
                    ErrorCode::Unauthorized,
                    format!(
                        "{} may not walk a table: a standalone node names no admins, and answers a walk only where it requires no authentication",
                        principal.as_deref().unwrap_or("this connection")
                    ),
                )
            };
            let answer = refuse(error);
            self.answer_admin(&tx, id, &answer);
            return;
        }
        // the page the request names
        let Some(ask) = WalkAsk::of_admin(&request.kind) else {
            return;
        };
        let (reply, rx) = kanal::bounded(1);
        // what a scan's page does, which its waiter watches so a paced page is never given up on
        // while it moves (F128), and where it says it gave one up (item 355)
        let progress = Arc::new(PageWatch::default());
        match ask.class {
            // a driver's or an operator's page, handed to the loop now, as every page was
            WalkClass::Driver => self.handle_walk(WalkCall {
                ask,
                routed: false,
                reply,
                permit: None,
                progress: None,
                paged: false,
                resume: None,
                keys: None,
                then: None,
                // no scan page's tablet, so none taken ahead of its walk (O174), nor any spec held on the loop (O188)
                page: None,
                ahead: None,
                spec: None,
                // nor anything its page kept (O191)
                kept: None,
            }),
            // a scan's page on a node answering none is refused by name before it draws (F116);
            // otherwise it draws its bytes first off the loop, waiting its turn for room until its
            // waiter gives it up (F135), and reaches the loop only once it holds them (F118)
            WalkClass::Scan => match self.answers_scans(&ask) {
                Err(refusal) => {
                    let _ = reply.try_send(Err(refusal));
                }
                Ok(()) => {
                    let budget = self.scans.budget.clone();
                    let loop_tx = self.shard_local_tx.clone();
                    let progress = progress.clone();
                    glommio::spawn_local(async move {
                        match budget.draw_until(ask.latency, page_bytes(&ask), DRAW_WAIT, || progress.is_abandoned()).await {
                            Ok(permit) => {
                                let call = WalkCall {
                                    ask,
                                    routed: false,
                                    reply: reply.clone(),
                                    permit: Some(permit),
                                    progress: Some(progress),
                                    paged: false,
                                    resume: None,
                                    keys: None,
                                    then: None,
                                    // no scan page's tablet, so none taken ahead of its walk (O174), nor any
                                    // spec held on the loop (O188)
                                    page: None,
                                    ahead: None,
                                    spec: None,
                                    // nor anything its page kept (O191)
                                    kept: None,
                                };
                                if loop_tx.send(ServerMsg::Walk(Box::new(call))).await.is_err() {
                                    let _ = reply.try_send(Err(WalkRefusal::new(
                                        ErrorCode::Unavailable,
                                        "the shard's loop is gone",
                                    )));
                                }
                            }
                            Err(shed) => {
                                let _ = reply.try_send(Err(scan_refusal(shed, None)));
                            }
                        }
                    })
                    .detach();
                }
            },
        }
        // a task waits for the page so this shard keeps serving meanwhile, for as long as the page
        // keeps moving (F128)
        glommio::spawn_local(async move {
            // the receive is kept, never raced bare (Resolved #152)
            let mut page = KeptReceiver::new(rx.to_async());
            let answered = answered_while_moving(&mut page, &progress, ADMIN_TIMEOUT).await;
            let outcome = match answered {
                Some(Ok(Ok(page))) => Ok(AdminOutcome::Read(
                    serde_json::to_value(page.answer::<D>()).unwrap_or_default(),
                )),
                Some(Ok(Err(refusal))) => Err(AdminError::from(refusal)),
                _ => Err(AdminError::new(
                    ErrorCode::Timeout,
                    "the shard hosting the tablet did not answer within the deadline",
                )),
            };
            let answer = AdminResponse {
                node,
                topology_version,
                outcome,
            };
            match serde_json::to_vec(&answer) {
                Ok(json) => {
                    let _ = tx.send(control_reply(id, ReplyKind::Admin, &json)).await;
                }
                Err(error) => event!(Level::ERROR, msg = "a walk's answer did not encode", ?error),
            }
        })
        .detach();
    }
}


/// Wait for a page's answer until the page has made no progress for a whole deadline: a page its
/// device holds back, or whose steps its loop takes slowly, keeps moving, and only one that stopped
/// is given up on ([F128](../../../../docs/src/features/device-time-pace.md))
///
/// Returns none once the page made no progress for a deadline, having said so on the page's watch,
/// so the page stops where it waits rather than reading on with nobody to answer
/// ([item 355](../../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md)); a page that
/// counts none is given up on at its first.
///
/// # Arguments
///
/// * `answer` - Where the page's answer comes
/// * `watch` - What the page has done so far, and where it is told it was given up
/// * `deadline` - How long a page may go without progress
pub(super) async fn answered_while_moving<T: Send + 'static>(
    answer: &mut KeptReceiver<T>,
    watch: &PageWatch,
    deadline: Duration,
) -> Option<Result<T, shoal_channel::ReceiveError>> {
    let mut seen = watch.progress();
    loop {
        // the receive is kept, so a deadline that passes loses no answer (Resolved #152)
        if let Ok(received) = glommio::timer::timeout(deadline, async { Ok(answer.next().await) }).await {
            return Some(received);
        }
        // a page that moved since the last deadline gets another
        let now = watch.progress();
        if now == seen {
            // and one that did not is given up, and told so
            watch.abandon();
            return None;
        }
        seen = now;
    }
}


/// Why a copy is not a voter of its group, if it is not: its map's spec marks it a learner, or
/// the membership it last applied names it no voter
///
/// Between a move's change of membership and its publication a destination is a voter in its group
/// and a learner in the map, and its source the other way round, so the two together refuse both
/// ([Q38](../../../../docs/src/future-work/scans/contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14)).
///
/// # Arguments
///
/// * `learner` - Whether the map's spec marks the copy a learner
/// * `membership` - The membership the copy last applied
/// * `me` - The copy's address in its group
pub(super) fn not_a_voter(
    learner: bool,
    membership: &openraft::type_config::alias::StoredMembershipOf<crate::server::replication::DataConfig>,
    me: crate::shared::identity::ShardAddr,
) -> Option<&'static str> {
    // the map's word first, which a move publishes
    if learner {
        return Some("is a learner by its map");
    }
    // then the group's own, as this copy last applied it
    if !membership.membership().voter_ids().any(|voter| voter == me) {
        return Some("is no voter by the membership it applied");
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{
        ahead_holds, answered_while_moving, asked_past_sheds, most_partitions, named_refusal, page_bytes, refusal_level,
        EncodeCosts, NamedKeys, QueueDrain, WalkAsk, WalkCopy, WalkRefusal, Walks, AGGREGATE_WALK_LIMIT,
        ENCODE_ROWS_FIRST, LOOP_GONE, NAMED_KEYS_MAX, SHED_WAIT,
    };
    use crate::server::conf::Scans;
    use crate::shared::identity::GroupId;
    use crate::shared::levels::LatencyLevel;
    use tracing::Level;
    use crate::shared::protocol::error::ErrorCode;
    use crate::shared::identity::TableId;
    use crate::shared::protocol::admin::{
        AdminKind, WalkClass, SCAN_MAX_BYTES, WALK_DEFAULT_BYTES, WALK_MAX_BYTES, WALK_MAX_LIMIT,
    };
    use glommio::LocalExecutor;
    use shoal_channel::KeptReceiver;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// A shard's place queue holds four pages a place until it has measured how fast it drains, then as many
    /// as it drains in a client's least shed wait of 2 ms, never under four a place nor over 32
    /// ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
    #[test]
    fn a_place_queue_holds_what_it_drains_in_a_shed_wait() {
        // nothing measured: four a place, all O198's queue held
        assert_eq!(QueueDrain::default().every(), None);
        assert_eq!(QueueDrain::bound_for(2, None), 8);
        // a page placed every 100 µs: twenty drain in the least shed wait
        assert_eq!(QueueDrain::bound_for(2, Some(Duration::from_micros(100))), 20);
        // a queue slower than a shed wait's worth of its places keeps four a place
        assert_eq!(QueueDrain::bound_for(2, Some(Duration::from_millis(1))), 8);
        assert_eq!(QueueDrain::bound_for(2, Some(Duration::from_secs(1))), 8);
        // a fast one holds at most 32 a place, one of no interval too
        assert_eq!(QueueDrain::bound_for(2, Some(Duration::from_micros(10))), 64);
        assert_eq!(QueueDrain::bound_for(2, Some(Duration::ZERO)), 64);
        // a class of no places counts as one
        assert_eq!(QueueDrain::bound_for(0, None), 4);
        assert_eq!(QueueDrain::bound_for(0, Some(Duration::from_micros(250))), 8);
    }

    /// A place queue's drain is measured only between placements that left pages waiting, each interval
    /// moving its mean an eighth of the way, so a queue that emptied counts none of its idle time (O220)
    #[test]
    fn a_place_queues_drain_moves_an_eighth_and_counts_no_idle_time() {
        let start = Instant::now();
        let at = |micros: u64| start + Duration::from_micros(micros);
        let mut drain = QueueDrain::default();
        // a placement that emptied the queue measures nothing to the next
        drain.placed(at(0), false);
        drain.placed(at(1_000_000), true);
        assert_eq!(drain.every(), None);
        // the first interval from a placement that left pages waiting is the mean
        drain.placed(at(1_000_100), true);
        assert_eq!(drain.every(), Some(Duration::from_micros(100)));
        // one of 900 µs moves it an eighth of the way up, to 200 µs
        drain.placed(at(1_001_000), true);
        assert_eq!(drain.every(), Some(Duration::from_micros(200)));
        // and one of 40 µs an eighth of the way down, to 180 µs, emptying the queue
        drain.placed(at(1_001_040), false);
        assert_eq!(drain.every(), Some(Duration::from_micros(180)));
        // an hour idle after the queue emptied is never counted
        drain.placed(at(3_600_000_000), true);
        assert_eq!(drain.every(), Some(Duration::from_micros(180)));
    }

    /// Each latency level keeps scan places of its own: one level's places full leave every other level's free, a
    /// driver's class counts none of them, and a walk of the scan class asked outside a page is Bulk's
    /// ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
    #[test]
    fn each_levels_scan_places_are_its_own() {
        let mut walks = Walks::new(&Scans::default().pages_in_flight(1), 0, None);
        // nothing read: no level full
        assert!(LatencyLevel::ALL.into_iter().all(|level| walks.full(WalkClass::Scan, level).is_none()));
        // Bulk's one place taken by a page: Bulk full, Standard and Critical free
        walks.level_mut(LatencyLevel::Bulk).pages += 1;
        assert_eq!(walks.full(WalkClass::Scan, LatencyLevel::Bulk), Some(1));
        assert!(walks.full(WalkClass::Scan, LatencyLevel::Standard).is_none());
        assert!(walks.full(WalkClass::Scan, LatencyLevel::Critical).is_none());
        // Standard's place held for a page placed from its queue: Standard full too, Critical still free
        walks.level_mut(LatencyLevel::Standard).placing += 1;
        assert_eq!(walks.full(WalkClass::Scan, LatencyLevel::Standard), Some(1));
        assert!(walks.full(WalkClass::Scan, LatencyLevel::Critical).is_none());
        // a driver's class counts none of the scans' places
        assert!(walks.full(WalkClass::Driver, LatencyLevel::Bulk).is_none());
        // nothing queued at any level, and each level's queue bounded at four a place until measured
        assert!(!walks.any_queued());
        assert!(LatencyLevel::ALL.into_iter().all(|level| walks.queue_bound(level) == 4));
        // a walk of the scan class asked outside a page counts against Bulk's places
        assert_eq!(WalkAsk::tablet(TableId::of("Item"), 7).as_scan().latency, LatencyLevel::Bulk);
    }

    /// A table's encode steps take the rows its own steps have shown a step's time holds: 32 before
    /// any step says, then as many as 50 µs holds at what a row cost, a step of too few rows
    /// teaching nothing and a slow one moving the cost at most 1.75 times
    /// ([item 347](../../../../docs/src/appendix/resolved/encode-steps-by-rows.md))
    #[test]
    fn an_encode_steps_rows_are_learned_from_its_tables_steps() {
        let (table, other) = (TableId::of("Learned"), TableId::of("Other"));
        let mut costs = EncodeCosts::default();
        assert_eq!(costs.rows_of(table), ENCODE_ROWS_FIRST);
        // a step of four rows says nothing of a row
        costs.learn(table, Duration::from_micros(400), 4, false);
        assert_eq!(costs.rows_of(table), ENCODE_ROWS_FIRST);
        // the first step of enough rows says it, for its table alone: 1 µs a row, fifty a step
        costs.learn(table, Duration::from_micros(32), 32, false);
        assert_eq!(costs.rows_of(table), 50);
        assert_eq!(costs.rows_of(other), ENCODE_ROWS_FIRST);
        // a step held a hundred times as long counts four times: 1.75 µs a row, twenty eight a step
        costs.learn(table, Duration::from_micros(3_200), 32, false);
        assert_eq!(costs.rows_of(table), 28);
        // and quicker steps bring it down to what they show: half a microsecond, a hundred a step
        for _ in 0..32 {
            costs.learn(table, Duration::from_micros(16), 32, false);
        }
        assert_eq!(costs.rows_of(table), 100);
    }

    /// A table whose cost holds its steps below the rows a step needs to teach it is taught again
    /// by every step that took all the rows its cost let it, so one slow first step never holds a
    /// table's steps at a row or two for its shard's life
    /// ([item 372](../../../../docs/src/appendix/resolved/encode-cost-relearned.md))
    #[test]
    fn a_tables_steps_are_taught_again_when_their_cost_holds_them_few() {
        let table = TableId::of("Locked");
        let mut costs = EncodeCosts::default();
        // a cold first step, 20 rows in 200 µs: 10 µs a row, five rows a step
        costs.learn(table, Duration::from_micros(200), 20, false);
        assert_eq!(costs.rows_of(table), 5);
        // steps of every row it lets them take, at half a microsecond a row, bring it back
        for _ in 0..64 {
            let rows = u32::try_from(costs.rows_of(table)).expect("a few rows");
            costs.learn(table, Duration::from_nanos(500 * u64::from(rows)), rows, false);
        }
        assert!(costs.rows_of(table) >= 50, "held at {} rows a step", costs.rows_of(table));
        // while a step cut short of its rows with too few teaches nothing, as before
        let before = costs.rows_of(table);
        costs.learn(table, Duration::from_micros(400), 4, false);
        assert_eq!(costs.rows_of(table), before);
    }

    /// A step of several partitions its rows allowance ended teaches what its rows cost however few
    /// it took, as a step of every row it was let take does; one its bytes or its deadline ended
    /// with too few teaches nothing, and one that encoded no row never does
    /// ([F137](../../../../docs/src/features/encode-steps-together.md), item 372)
    #[test]
    fn a_batch_its_rows_ended_teaches_however_few_it_took() {
        let table = TableId::of("Batched");
        let mut costs = EncodeCosts::default();
        // a cold first step of five rows in 200 µs that its rows ended: 40 µs a row, one a step
        costs.learn(table, Duration::from_micros(200), 5, true);
        assert_eq!(costs.rows_of(table), 1);
        // batches of the one row allowed, each its rows ended at a microsecond a row, bring it back
        for _ in 0..64 {
            let rows = u32::try_from(costs.rows_of(table)).expect("a few rows");
            costs.learn(table, Duration::from_micros(u64::from(rows)), rows, true);
        }
        assert!(costs.rows_of(table) >= 40, "held at {} rows a step", costs.rows_of(table));
        // one its bytes or its deadline ended with too few teaches nothing
        let before = costs.rows_of(table);
        costs.learn(table, Duration::from_micros(400), 4, false);
        assert_eq!(costs.rows_of(table), before);
        // and a step that encoded no row, a batch of shadows and shared partitions, never teaches
        costs.learn(table, Duration::from_micros(400), 0, true);
        assert_eq!(costs.rows_of(table), before);
    }

    /// A driver's walk asks a shed page again after a while, up to its tries in all, and hands any
    /// other refusal back at once
    /// ([Resolved #345](../../../../docs/src/appendix/resolved/backfill-shed-page.md))
    #[test]
    fn a_shed_page_is_asked_again_within_its_tries() {
        LocalExecutor::default().run(async {
            // shed twice, then answered: asked three times, and two sheds counted
            let asked = std::cell::Cell::new(0u32);
            let mut shed = 0u32;
            let started = Instant::now();
            let answered = asked_past_sheds(
                || {
                    asked.set(asked.get() + 1);
                    let time = asked.get();
                    async move {
                        if time <= 2 {
                            Err(WalkRefusal::new(ErrorCode::Shedding, "two pages in flight"))
                        } else {
                            Ok(time)
                        }
                    }
                },
                &mut shed,
                100,
            )
            .await;
            assert_eq!(answered.ok(), Some(3));
            assert_eq!(shed, 2);
            assert!(started.elapsed() >= 2 * SHED_WAIT, "{:?}", started.elapsed());
            // a walk out of tries hands its shed back
            let mut shed = 99u32;
            let answered = asked_past_sheds(
                || async { Err::<u32, _>(WalkRefusal::new(ErrorCode::Shedding, "two pages in flight")) },
                &mut shed,
                100,
            )
            .await;
            assert_eq!(answered.err().map(|refusal| refusal.code), Some(ErrorCode::Shedding));
            assert_eq!(shed, 100);
            // and any other refusal at once, counting no shed
            let mut shed = 0u32;
            let answered = asked_past_sheds(
                || async { Err::<u32, _>(WalkRefusal::new(ErrorCode::Unavailable, "installing")) },
                &mut shed,
                100,
            )
            .await;
            assert_eq!(answered.err().map(|refusal| refusal.code), Some(ErrorCode::Unavailable));
            assert_eq!(shed, 0);
        });
    }

    /// Nothing a walk is refused is logged as an error: a stopped loop is DEBUG, everything else a
    /// WARN its driver handles ([Resolved #349](../../../../docs/src/appendix/resolved/shed-pages-logged-quietly.md))
    #[test]
    fn a_walks_refusal_is_never_an_error() {
        // a shed given up, a page not answered in time and a copy that cannot answer
        for code in [ErrorCode::Shedding, ErrorCode::Timeout, ErrorCode::Unavailable] {
            assert_eq!(refusal_level(&WalkRefusal::new(code, "refused")), Level::WARN, "{code:?}");
        }
        // a shard stopping
        assert_eq!(refusal_level(&WalkRefusal::new(ErrorCode::Unavailable, LOOP_GONE)), Level::DEBUG);
    }

    /// A page's waiter gives it another deadline for as long as it moves, and gives up on one that
    /// stopped a deadline after it last moved ([F128](../../../../docs/src/features/device-time-pace.md))
    #[test]
    fn a_waiter_gives_up_only_on_a_page_that_stopped() {
        LocalExecutor::default().run(async {
            let deadline = Duration::from_millis(50);
            // a page that moves every twenty milliseconds for a fifth of a second, then answers
            let progress = Arc::new(crate::server::scans::PageWatch::default());
            let (tx, rx) = kanal::bounded::<u64>(1);
            let moving = progress.clone();
            glommio::spawn_local(async move {
                for _ in 0..10 {
                    glommio::timer::sleep(Duration::from_millis(20)).await;
                    moving.progressed();
                }
                let _ = tx.to_async().send(7).await;
            })
            .detach();
            let mut answer = KeptReceiver::new(rx.to_async());
            let started = Instant::now();
            let answered = answered_while_moving(&mut answer, &progress, deadline).await;
            assert!(matches!(answered, Some(Ok(7))), "{answered:?}");
            assert!(started.elapsed() >= Duration::from_millis(180), "{:?}", started.elapsed());
            // a page answered was never given up (item 355)
            assert!(!progress.is_abandoned());
            // one that never moves is given up on at its first deadline, its channel still open
            let (_tx, rx) = kanal::bounded::<u64>(1);
            let mut answer = KeptReceiver::new(rx.to_async());
            let started = Instant::now();
            assert!(answered_while_moving(&mut answer, &progress, deadline).await.is_none());
            let took = started.elapsed();
            assert!(took >= deadline && took < 4 * deadline, "{took:?}");
            // and it is told so, so it stops where it waits (item 355)
            assert!(progress.is_abandoned());
        });
    }

    /// A scan's page holds at most a scan's bytes whatever it asks, and a driver's what it asks
    /// (F116)
    #[test]
    fn a_scan_page_holds_at_most_its_bytes() {
        let mut ask = WalkAsk::tablet(TableId::of("Item"), 7);
        ask.max_bytes = WALK_MAX_BYTES;
        assert_eq!(page_bytes(&ask), WALK_MAX_BYTES);
        assert_eq!(page_bytes(&ask.as_scan()), SCAN_MAX_BYTES);
        // a scan's page asking less than the cap holds what it asked
        ask.max_bytes = WALK_DEFAULT_BYTES;
        assert_eq!(page_bytes(&ask.as_scan()), WALK_DEFAULT_BYTES);
    }

    /// A scan page's walk of one of its tablets may ask up to an aggregate's most partitions, and every other
    /// page, a driver's or an admin read's of a scan's class, no more than `WALK_MAX_LIMIT`
    /// ([O186](../../../../docs/src/appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions))
    #[test]
    fn only_a_scan_pages_walk_asks_past_walk_max_limit() {
        let ask = WalkAsk::tablet(TableId::of("Item"), 7);
        // a driver's page, alone or as if paged, and a scan's asked alone
        assert_eq!(most_partitions(&ask, false), WALK_MAX_LIMIT);
        assert_eq!(most_partitions(&ask, true), WALK_MAX_LIMIT);
        assert_eq!(most_partitions(&ask.as_scan(), false), WALK_MAX_LIMIT);
        // and a scan page's walk of one of its tablets, which an aggregate's asks past it
        assert_eq!(most_partitions(&ask.as_scan(), true), AGGREGATE_WALK_LIMIT);
        assert!(AGGREGATE_WALK_LIMIT > WALK_MAX_LIMIT);
    }

    /// An admin walk that names no class is a driver's, and one naming a scan's is a scan's (F116)
    #[test]
    fn an_admin_walk_without_a_class_is_a_drivers() {
        let walk = |class| AdminKind::Walk {
            table: "Item".to_string(),
            tablet: 3,
            low: None,
            high: None,
            after: None,
            limit: None,
            bytes: None,
            at_least: None,
            class,
            fields: None,
        };
        let bare = WalkAsk::of_admin(&walk(None)).expect("a walk names a page");
        assert_eq!(bare.class, WalkClass::Driver);
        // and one that names no fields reads whole records (F155)
        assert!(!bare.fields);
        assert_eq!(bare, WalkAsk::tablet(TableId::of("Item"), 3));
        let scan = WalkAsk::of_admin(&walk(Some(WalkClass::Scan))).expect("a walk names a page");
        assert_eq!(scan, WalkAsk::tablet(TableId::of("Item"), 3).as_scan());
    }

    /// A copy is a voter only where its map's spec and the membership it applied both say so: a learner
    /// by its map, or a voter the membership names not, is refused for a client's page
    /// ([F152](../../../../docs/src/features/cluster-scan-pages.md))
    #[test]
    fn a_copy_is_a_voter_only_by_its_map_and_its_applied_membership() {
        use crate::shared::identity::ShardAddr;
        use std::collections::BTreeSet;
        // a group of voters one and two, with three a learner
        let membership = openraft::StoredMembership::new(
            None,
            openraft::Membership::<ShardAddr, ShardAddr>::new_with_defaults(
                vec![BTreeSet::from([ShardAddr::from(1), ShardAddr::from(2)])],
                [ShardAddr::from(3)],
            ),
        );
        // a voter by both is read
        assert_eq!(super::not_a_voter(false, &membership, ShardAddr::from(1)), None);
        // one the map calls a learner is refused, whatever the membership says, as a move's source
        // is between its change and its publication
        assert!(super::not_a_voter(true, &membership, ShardAddr::from(2)).is_some());
        // and one the membership names no voter, as a move's destination is then, or a learner of it
        assert!(super::not_a_voter(false, &membership, ShardAddr::from(3)).is_some());
        assert!(super::not_a_voter(false, &membership, ShardAddr::from(4)).is_some());
    }
    /// A walk of named keys is refused by name unless it names one to a step's keys, starts at the first of
    /// them with no cursor or position beside them, and its range is exactly their least and greatest, which
    /// holds every key it names in its tablet
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    #[test]
    fn a_walk_of_named_keys_is_held_to_its_range() {
        let table = TableId::of("Named");
        let named = NamedKeys::new([30, 10, 20]);
        let ask = WalkAsk::range(table, 0, (10, 30));
        // as an ordered page asks one
        assert!(named_refusal(&ask, None, &named).is_none());
        // none named, or past a step's
        let refused = |ask: &WalkAsk, resume: Option<&[u8]>, named: &NamedKeys| {
            named_refusal(ask, resume, named).map(|refusal| refusal.code)
        };
        let none = NamedKeys::new(Vec::<u64>::new());
        assert_eq!(refused(&ask, None, &none), Some(ErrorCode::InvalidRequest));
        let wide = NamedKeys::new(0..=NAMED_KEYS_MAX as u64);
        let wide_ask = WalkAsk::range(table, 0, (0, NAMED_KEYS_MAX as u64));
        assert_eq!(refused(&wide_ask, None, &wide), Some(ErrorCode::InvalidRequest));
        // a cursor or a position beside them
        let after = WalkAsk { after: Some(10), ..ask };
        assert_eq!(refused(&after, None, &named), Some(ErrorCode::InvalidRequest));
        assert_eq!(refused(&ask, Some(&[0u8; 16]), &named), Some(ErrorCode::InvalidRequest));
        // a range wider or narrower than theirs, which could reach past their tablet or leave one out
        let wider = WalkAsk::range(table, 0, (0, 30));
        let narrower = WalkAsk::range(table, 0, (10, 20));
        assert_eq!(refused(&wider, None, &named), Some(ErrorCode::InvalidRequest));
        assert_eq!(refused(&narrower, None, &named), Some(ErrorCode::InvalidRequest));
    }

    /// A tablet captured ahead of its walk answers the walk that asks for it only while it is what that walk
    /// would capture: the same tablet's first walk, of the same kind and floor, asking no more of it than its
    /// capture took, on the same copy, no install begun since and no index lost; anything else lets it go
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    #[test]
    fn a_capture_ahead_answers_only_the_walk_it_was_taken_for() {
        // a scan page's first walk of tablet 7, and a standalone node's copy, which names nothing
        let captured = WalkAsk::tablet(TableId::of("Item"), 7).as_scan();
        let alone: WalkCopy = (None, None, None);
        assert!(ahead_holds(&captured, &captured, &alone, &alone));
        // a walk asking less of it is answered, one asking more is not
        let less = WalkAsk {
            limit: captured.limit - 1,
            max_bytes: captured.max_bytes / 2,
            ..captured
        };
        assert!(ahead_holds(&captured, &less, &alone, &alone));
        assert!(!ahead_holds(&less, &captured, &alone, &alone), "a walk asking more than its capture took");
        // another tablet, a later walk of it, another kind, fields or count, or another floor, are not
        let other = WalkAsk::tablet(TableId::of("Item"), 8).as_scan();
        let later = WalkAsk {
            after: Some(captured.low + 1),
            ..captured
        };
        let driver = WalkAsk::tablet(TableId::of("Item"), 7);
        let fields = WalkAsk { fields: true, ..captured };
        let counts = WalkAsk { counts: true, ..captured };
        let floor = WalkAsk {
            at_least: Some(9),
            ..captured
        };
        for asked in [other, later, driver, fields, counts, floor] {
            assert!(!ahead_holds(&captured, &asked, &alone, &alone), "{asked:?} answered by {captured:?}");
        }
        // a cluster's copy: the same group, installs and an index no lower is answered
        let group = GroupId(3);
        let then: WalkCopy = (Some((group, 2)), Some(40), Some(true));
        let since: WalkCopy = (Some((group, 2)), Some(45), Some(false));
        assert!(ahead_holds(&captured, &captured, &then, &since));
        // an install begun since, another group, an index lost, or a copy gone standalone, are not
        let installed: WalkCopy = (Some((group, 3)), Some(45), Some(true));
        let moved: WalkCopy = (Some((GroupId(4), 2)), Some(45), Some(true));
        let behind: WalkCopy = (Some((group, 2)), Some(39), Some(true));
        for now in [installed, moved, behind, alone] {
            assert!(!ahead_holds(&captured, &captured, &then, &now), "{now:?} answered a capture of {then:?}");
        }
    }
}
