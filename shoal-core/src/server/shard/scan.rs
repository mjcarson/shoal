//! One page of a scan: some of this shard's tablets read in order until a bound
//! ([F141](../../../../docs/src/features/scan-pages-over-tablets.md))
//!
//! A scan's page names the tablets of one table still to be read and a cursor for each it left
//! part way ([W4](../../../../docs/src/future-work/scans/cursor-and-pages.md#what-one-page-is)).
//! The executor hosting the lowest of them reads its own in ascending order, each from its cursor
//! or its start, until a bound is met: the rows the page may hand out, the bytes its answer may
//! reach, the bytes it may read, its deadline, or the end of its tablets. Every tablet another
//! executor hosts is refused `HostedElsewhere`, and the scan asks the node for it in a page of
//! its own.
//!
//! A page is admitted once, on its shard's loop, and read by one task in the scan queue. That
//! task asks the loop for each tablet in turn as a page of [`walk`](super::walk) of that tablet
//! alone, a scan's, so every tablet of a scan's page is captured from the loop's second inbox,
//! encoded in steps, read in waves, paced by its device and drawn from the scan budget exactly as
//! a walk's page of it is (M23). What this module adds is what lies between them.
//!
//! # Invariants
//!
//! **A page is one page of its class, whichever of its tablets it is reading.** It takes one of
//! `scans.pages_in_flight` at its admission and gives it back when it is answered; its tablets'
//! pages are counted in its place, never beside it.
//!
//! **A tablet that holds nothing is skipped on the loop**, by the counts its table keeps, and
//! costs its page nothing more: a scan of an empty table is one page a hosting executor.
//!
//! **A page's progress is one key.** Tablets are read in ascending order, so `reached` is the
//! last key the page covered, and every tablet below its tablet that was not refused is finished.
//! A tablet read to its end is covered to its last key, a tablet that holds nothing with it.
//!
//! **A page that covered a key always answers with it.** A tablet's page shed or failed after
//! that ends the page short where it stands, and the next page meets the failure first; only a
//! page that covered nothing is refused.
//!
//! **A page draws no more than it holds once a tablet is read.** Each tablet's page is admitted
//! with a draw of the bytes the page has left, and what it drew past what it came to hold goes
//! back before the next tablet draws.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use kanal::AsyncSender;
use openraft_rt::WatchReceiver as _;
use rkyv::util::AlignedVec;
use shoal_channel::KeptReceiver;
use tracing::{event, instrument, Level, Span};
use uuid::Uuid;

use super::walk::{Serve, WalkAsk, WalkCall, WalkPage, WalkRefusal, AGGREGATE_WALK_LIMIT};
use super::{objects, Shard, ShardContact};
use crate::server::messages::{Reply, ReplyKind};
use crate::shared::grants::Privileges;
use crate::shared::levels::RequestKind;
use crate::shared::placement::TABLET_BITS;
use crate::shared::protocol::scan::ScanTarget;
use crate::shared::traits::{QuerySupport, TableNameSupport};
use crate::server::stage_profile::{StageStamps, Stamp};
use crate::server::budget::{Budget, Permit, DRAW_WAIT};
use crate::server::database::ShoalDatabase;
use crate::server::messages::{ReadWaits, ServerMsg};
use crate::server::replication::{DataConfig, GroupMachine};
use crate::server::scan_shares::{HeldBytes, ScanPrincipal, Waiter, PRINCIPAL_HELD_SHARE};
use crate::server::running::PageBegun;
use crate::server::scans::{OwedPage, PageWatch};
use crate::shared::protocol::running::RunningKind;
use crate::server::faults;
use crate::server::step_clock::{enter_poll_part, PolledCpu, StepPolls, StepTime};
use crate::server::steps::Steps;
use crate::shared::protocol::stats::{PollHolds, StepKind, WalkClassFigures, STEP_BOUNDS_US};
use crate::server::tables::walk::aggregate::{encode_body, AggregateBody};
use crate::server::tables::walk::rows::RowsBody;
use crate::server::tables::walk::spec::ReadSpec;
use crate::server::tables::walk::{KeptRecords, NamedKeys, PartitionBody, WalkKept, WalkedPartition, PACED_BOUND};
use crate::shared::aggregates::{AggregateTerm, MAX_AGGREGATE_TERMS};
use crate::shared::groups::{GroupAsk, GROUP_ASK_BYTES};
use crate::server::ServerError;
use crate::shared::identity::{BucketId, GroupId, NodeId, ShardAddr, TableId};
use crate::shared::listing::listing_fingerprint;
use crate::shared::ordered::{ordered_fingerprint, OrderedEntry, OrderedSpec};
use crate::server::scans::{PagePace, ReadAt};
use crate::shared::levels::LatencyLevel;
use crate::server::tables::storage::fs::order_index::{OrderIndex, RangeRead, INDEX_PAGE_BYTES};
use crate::server::tables::walk::ordered::{OrderedChunks, OrderedScratch};
use crate::shared::placement::tablet_range;
use crate::shared::protocol::read::ReadLevel;
use crate::shared::queries::NullTests;
use crate::shared::protocol::admin::{WalkClass, SCAN_MAX_BYTES, WALK_MAX_LIMIT};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::scan::{
    ScanAnswer, ScanBody, ScanCursor, ScanEnded, ScanFloor, ScanPage, ScanRefusal, TabletSet,
    SCAN_DEFAULT_ANSWER_BYTES, SCAN_DEFAULT_ROWS, SCAN_DEFAULT_WORK_BYTES, SCAN_MAP_REFUSED,
    SCAN_MAX_ANSWER_BYTES, SCAN_MAX_FLOORS, SCAN_MAX_ROWS, SCAN_MAX_WORK_BYTES,
};

/// How long a page may take on its shard when its scan names no deadline
pub const SCAN_PAGE_TIME: Duration = Duration::from_secs(5);

/// The longest deadline a scan may name for a page
pub const SCAN_PAGE_TIME_MAX: Duration = Duration::from_secs(30);

/// How long a copy behind the floor a scan's page names waits for its apply to reach it before it
/// refuses the floor's tablets `Unavailable`: a lag of a few entries after a scan moved copies is
/// waited out, and a copy far behind sends its scan to another at once rather than a deadline later
/// ([Q38](../../../../docs/src/future-work/scans/contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14))
pub const FLOOR_WAIT: Duration = Duration::from_millis(250);

/// How far past what a copy has heard of a page's floor may be and still be waited for: a floor is
/// a boundary some voter's copy reached, so one this far past a copy's log and the commit its leader
/// last reported is refused at once and costs its page nothing more
/// ([F152](../../../../docs/src/features/cluster-scan-pages.md))
pub const FLOOR_LOG_SLACK: u64 = 4096;

/// How long a page's floor past everything its copy has heard of, its last log entry and the commit
/// its leader last reported, is waited for: a replication round, in which a floor some voter reached
/// is heard of, so a floor nothing committed holds a shard's waiting place no longer
/// ([Resolved #417](../../../../docs/src/appendix/resolved/floor-wait-held-to-what-is-heard.md))
pub const FLOOR_UNHEARD_WAIT: Duration = Duration::from_millis(50);

/// The most groups' barriers one page takes: as many as a client's driver asks tablets of a page, so
/// one small frame asks a leader no more rounds than a scan's own page does; a group past them is
/// refused for now and asked again ([Resolved #418](../../../../docs/src/appendix/resolved/page-barriers-capped.md))
pub const MAX_PAGE_BARRIERS: usize = 64;

/// What one page of a scan asks a node for
#[derive(Debug, Clone)]
pub struct ScanAsk {
    /// The table
    pub table: TableId,
    /// The tablets the page may read
    pub tablets: TabletSet,
    /// A cursor for each tablet the scan left part way, ascending
    pub cursors: Vec<ScanCursor>,
    /// The rows past which the page hands out no more partitions
    pub rows: u32,
    /// The bytes of answer past which the page hands out no more partitions
    pub answer_bytes: u64,
    /// The bytes read past which the page reads no more
    pub work: u64,
    /// How long the page may take on its shard
    pub deadline: Duration,
    /// What the answer carries its rows as
    pub body: ScanBody,
    /// The scan's spec, its table's archived filter and projection, as a page carried it, shared with
    /// the frame it came in and never copied; none for a page asked in process for its partitions
    pub spec: Bytes,
    /// The same spec read once as its table's own types, by the page's first admission, and carried
    /// with the page through its route, its wait and its task, so nothing reads its bytes again; none
    /// until it is read, and for a page that names no spec
    /// ([O176](../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    pub read: Option<ReadSpec>,
    /// The level a cluster's page is read at, its table's committed policy when it names none;
    /// a standalone node reads every page at its one copy
    /// ([F152](../../../../docs/src/features/cluster-scan-pages.md))
    pub level: Option<ReadLevel>,
    /// The floor of each group the scan has read, ascending by group: no tablet of a group is read
    /// below its floor ([P21](../../../../docs/src/future-work/scans/contract.md#the-contract))
    pub floors: Vec<ScanFloor>,
    /// An aggregate's terms, for a page answered as its partial: each a sum, a least or a greatest of one
    /// field ([F156](../../../../docs/src/features/shard-aggregates.md))
    pub terms: Vec<AggregateTerm>,
    /// What a page answered in groups groups by and counts, its rows folded by group in place of one partial
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md))
    pub group: Option<GroupAsk>,
    /// Whether the page is a bucket's listing: its table the bucket's `ObjectMeta`, read for its fields
    /// alone and answered in entries ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
    pub listing: bool,
    /// An ordered page's bounds, its one tablet's range of its table's order index, answered in entries or,
    /// with its row spec in `spec`, in whole rows ([F166](../../../../docs/src/features/ordered-pages.md))
    pub ordered: Option<OrderedSpec>,
    /// The latency level the page is read at, its kind's default where its frame names none: a Bulk
    /// page's reads give way at its device, and a Standard or Critical one's are never held
    /// ([F175](../../../../docs/src/features/latency-levels-at-a-device.md))
    pub latency: LatencyLevel,
}

/// The rows bound of a page answered as an aggregate's partial: none it can meet, since it hands out no
/// row, and the count its answer carries never passes its field (F156)
pub const AGGREGATE_ROWS: u32 = u32::MAX;

/// The least a grouped page reads in one walk of a tablet (F191)
pub const GROUPED_WALK_LEAST: u64 = 16 << 10;

/// The bucket a listing names: its name, its place among the schema's buckets, and the `ObjectMeta`
/// table its objects are listed from, or none for a bucket the schema does not declare
/// ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
///
/// # Arguments
///
/// * `bucket` - The bucket's identity, as a listing's page names it
fn listed_bucket<D: ShoalDatabase>(bucket: BucketId) -> Option<(&'static str, usize, TableId)> {
    // the bucket's queries name its object table, as an object operation finds it
    let ops = <D::ClientType as QuerySupport>::object_queries(bucket)?;
    let position = <D::ClientType as QuerySupport>::bucket_names()
        .iter()
        .position(|name| *name == ops.name())?;
    Some((ops.name(), position, TableId::of(ops.object_table())))
}

/// Whether a page's principal holds any of some privileges on what the page reads: the table it names, or a listing's
/// bucket, and nothing a page names that this schema does not have; an admin holds them all
///
/// What a scan's page naming a level above its kind's default is judged by where its shard drains it: one naming
/// Critical its principal may not name Critical on waits as Standard
/// ([item 538](../../../../docs/src/appendix/resolved/critical-judged-by-table.md)), and one naming Standard above a
/// default of Bulk without `standard` or `critical` waits as Bulk
/// ([Resolved #537](../../../../docs/src/appendix/resolved/standard-scans-granted.md)), each to be refused by name when
/// it is judged.
///
/// # Arguments
///
/// * `access` - What the page's principal holds now
/// * `page` - The page
/// * `needed` - The privileges any one of which is enough, as `Privileges::needed_for` names them
pub(super) fn page_holds<D: ShoalDatabase>(
    access: &crate::server::authorize::Access,
    page: &ScanPage,
    needed: Privileges,
) -> bool {
    // an admin's holds everything, `standard` and `critical` with it, though `all` names neither
    if access.is_everything() {
        return true;
    }
    match page.kind {
        // a listing names its bucket, never the table it reads
        ScanTarget::Listing => listed_bucket::<D>(BucketId(page.target))
            .is_some_and(|(_, position, _)| access.on_bucket(position).intersects(needed)),
        // a table's page, ordered or not, names its table
        _ => D::table_of_id(TableId(page.target)).is_some_and(|table| access.on(table.position()).intersects(needed)),
    }
}

/// Whether a table is a bucket's `ObjectMeta`, the one kind of table a listing reads (F158)
///
/// # Arguments
///
/// * `table` - The table
fn lists<D: ShoalDatabase>(table: D::TableNames) -> bool {
    // the table's bucket names its object table, which has to be this one
    table
        .bucket()
        .and_then(|bucket| listed_bucket::<D>(BucketId::of(bucket)))
        .is_some_and(|(_, _, objects)| objects == table.table_id())
}

/// Why an aggregate's terms are ones a table cannot fold, if they are: a term naming a field the table does
/// not aggregate, or one asked twice ([F156](../../../../docs/src/features/shard-aggregates.md))
///
/// # Arguments
///
/// * `table` - The table
/// * `terms` - The aggregate's terms
fn unaggregated<D: ShoalDatabase>(table: D::TableNames, terms: &[AggregateTerm]) -> Option<String> {
    for (index, term) in terms.iter().enumerate() {
        if D::aggregate_kind(table, term.field).is_none() {
            return Some(format!(
                "the aggregate's {} names the field at position {}, which this table does not aggregate",
                term.op.name(),
                term.field
            ));
        }
        if terms[..index].contains(term) {
            return Some("the aggregate asks one term twice".to_owned());
        }
    }
    None
}

impl ScanAsk {
    /// A page over some tablets of a table at a scan's default bounds
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    /// * `tablets` - The tablets the page may read
    #[must_use]
    pub fn of(table: TableId, tablets: TabletSet) -> Self {
        ScanAsk {
            table,
            tablets,
            cursors: Vec::new(),
            rows: SCAN_DEFAULT_ROWS,
            answer_bytes: u64::from(SCAN_DEFAULT_ANSWER_BYTES),
            work: u64::from(SCAN_DEFAULT_WORK_BYTES),
            deadline: SCAN_PAGE_TIME,
            body: ScanBody::Partitions,
            spec: Bytes::new(),
            read: None,
            level: None,
            floors: Vec::new(),
            terms: Vec::new(),
            group: None,
            listing: false,
            ordered: None,
            // a page asked in process is a scan's, read at Bulk as every scan was before levels (F175)
            latency: LatencyLevel::Bulk,
        }
    }

    /// The same page read at a level, and at or past some groups' floors
    ///
    /// # Arguments
    ///
    /// * `level` - The level, the table's policy when none
    /// * `floors` - The floors, in any order, each group once
    #[must_use]
    pub fn at(mut self, level: Option<ReadLevel>, mut floors: Vec<ScanFloor>) -> Self {
        // a page looks its groups' floors up in order
        floors.sort_by_key(|floor| floor.group);
        self.level = level;
        self.floors = floors;
        self
    }

    /// The same page answered in rows, each held to a spec's filter and built as its projection
    /// ([F143](../../../../docs/src/features/scan-rows.md))
    ///
    /// # Arguments
    ///
    /// * `spec` - The table's archived filter and projection
    #[must_use]
    pub fn in_rows(mut self, spec: impl Into<Bytes>) -> Self {
        self.body = ScanBody::Rows;
        self.spec = spec.into();
        self
    }

    /// The same page answered as an aggregate's partial: its rows held to a spec's filter, counted and
    /// folded into each term ([F156](../../../../docs/src/features/shard-aggregates.md))
    ///
    /// # Arguments
    ///
    /// * `spec` - The table's archived filter, and no projection
    /// * `terms` - The aggregate's terms
    #[must_use]
    pub fn in_aggregate(mut self, spec: impl Into<Bytes>, terms: Vec<AggregateTerm>) -> Self {
        self.body = ScanBody::Aggregate;
        self.rows = AGGREGATE_ROWS;
        self.spec = spec.into();
        self.terms = terms;
        self
    }

    /// The page a scan's frame asks for, its bounds the frame's or their defaults
    ///
    /// A listing's frame names its bucket's id, which only its schema maps to the table it reads: the page
    /// is marked a listing here, and [`ScanAsk::listing`] gives it its table once its bucket is judged, as
    /// `judge_listing` finds it (F158). Until then its table is no table's, and it is refused by name.
    ///
    /// # Arguments
    ///
    /// * `page` - The frame, as a client sent it
    #[must_use]
    pub fn of_page(page: &ScanPage) -> Self {
        // a deadline the frame names none of is the node's, and one it names is held to its most
        let deadline = if page.deadline_ms == 0 {
            SCAN_PAGE_TIME
        } else {
            Duration::from_millis(u64::from(page.deadline_ms)).min(SCAN_PAGE_TIME_MAX)
        };
        // a page answered as an aggregate hands out no row, so no rows bound ends it
        let rows = if page.body == ScanBody::Aggregate {
            AGGREGATE_ROWS
        } else {
            page.rows_bound()
        };
        // an ordered page's spec section is its bounds, read once, which its frame's judgment read whole
        // (F166)
        let ordered = match page.kind {
            ScanTarget::Ordered => OrderedSpec::decode(&page.spec).ok(),
            _ => None,
        };
        // a grouped page's ask opens its spec, which its table's own follows (F191); one that cannot be read is
        // refused by the page's own judgment
        let group = page.group_ask().ok().flatten();
        ScanAsk {
            table: TableId(page.target),
            tablets: page.tablets.clone(),
            cursors: page.cursors.clone(),
            rows,
            answer_bytes: u64::from(page.answer_bound()),
            work: u64::from(page.work_bound()),
            deadline,
            body: page.body,
            // an ordered page's row spec, for whole rows, is the spec its rows are written through (F166);
            // any other page's is the frame's own bytes, shared and never copied (O176)
            spec: match &ordered {
                Some(bounds) => bounds.rows.clone().map(Bytes::from).unwrap_or_default(),
                None if page.kind == ScanTarget::Ordered => Bytes::new(),
                None if group.is_some() => page.spec.slice(GROUP_ASK_BYTES..),
                None => page.spec.clone(),
            },
            // read by the page's first admission
            read: None,
            // the level and floors a cluster's page is read at, which a frame holds in order (F152)
            level: page.level,
            floors: page.floors.clone(),
            terms: page.terms.clone(),
            group,
            // a listing's, whose table its bucket's judgment names (F158)
            listing: page.kind == ScanTarget::Listing,
            // an ordered page's bounds (F166)
            ordered,
            // the level it asked at, or its kind's: Standard for an ordered page, Bulk for any other (F173, F175)
            latency: page.latency_level(),
        }
    }

    /// The same page as a bucket's listing of the `ObjectMeta` table the bucket's id named, answered
    /// in entries ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
    ///
    /// # Arguments
    ///
    /// * `objects` - The bucket's `ObjectMeta` table
    #[must_use]
    pub fn listing(mut self, objects: TableId) -> Self {
        self.table = objects;
        self.body = ScanBody::Rows;
        self.listing = true;
        self
    }

    /// The floor the page names for a group, if it names one
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    fn floor_of(&self, group: GroupId) -> Option<u64> {
        // floors ascend by group
        self.floors
            .binary_search_by_key(&group.0, |floor| floor.group)
            .ok()
            .map(|index| self.floors[index].boundary)
    }

    /// The same page going on from where the scan left some tablets
    ///
    /// # Arguments
    ///
    /// * `cursors` - A cursor for each tablet left part way, in any order
    #[must_use]
    pub fn from_cursors(mut self, mut cursors: Vec<ScanCursor>) -> Self {
        // a page looks its tablets' cursors up in order
        cursors.sort_by_key(|cursor| cursor.key);
        self.cursors = cursors;
        self
    }

    /// The cursor the page carries for a tablet, if the scan left it part way
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn cursor_of(&self, tablet: u16) -> Option<&ScanCursor> {
        // cursors ascend by key, and so by tablet
        self.cursors
            .binary_search_by_key(&tablet, ScanCursor::tablet)
            .ok()
            .map(|index| &self.cursors[index])
    }

    /// The bytes a page draws before one walk of a tablet, and reads in it unless it counts its rows alone:
    /// the fewer of what it has left of its answer and of its work, never past a walk's most
    ///
    /// One rule for the page's first draw, which its principal's share counts, and for each of its walks'
    /// draws, so the two never disagree; a page that counts its rows alone sizes its walks' bytes by its work
    /// alone ([`ScanAsk::walk_bytes`]).
    ///
    /// # Arguments
    ///
    /// * `answered` - The bytes the page's answer holds so far
    /// * `worked` - The bytes the page has read so far
    #[must_use]
    pub fn read_chunk(&self, answered: u64, worked: u64) -> u64 {
        self.answer_bytes
            .saturating_sub(answered)
            .min(self.work.saturating_sub(worked))
            .clamp(1, SCAN_MAX_BYTES)
    }

    /// The bytes a page reads in one walk of a tablet: what it has left of its work, never past a walk's most,
    /// for a page that counts its rows alone, and [`ScanAsk::read_chunk`] for any other
    ///
    /// A page that counts its rows alone answers no body and holds almost nothing of what it walks: its resident
    /// partitions are counted where they lie and its archived ones from their entries, so a walk of its answer
    /// bound, which it never fills, would read a tablet in several walks where its work allows one. Its draw is
    /// still [`ScanAsk::read_chunk`], and what its walk does hold past it is drawn as it is held. A page that
    /// holds what it walks, in rows, in partitions or as a sum, keeps walks of its answer bound
    /// ([O204](../../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)).
    ///
    /// # Arguments
    ///
    /// * `answered` - The bytes the page's answer holds so far
    /// * `worked` - The bytes the page has read so far
    /// * `counts` - Whether the page counts its rows alone, an aggregate with no filter and no term
    #[must_use]
    pub fn walk_bytes(&self, answered: u64, worked: u64, counts: bool) -> u64 {
        if counts {
            // what is left of its work alone, which its walks' counted partitions stand in
            self.work.saturating_sub(worked).clamp(1, SCAN_MAX_BYTES)
        } else {
            // the fewer of its answer and its work left, as it draws
            self.read_chunk(answered, worked)
        }
    }

    /// The bytes a page answered in groups reads in one walk of a tablet: what the walk's rows could at most add
    /// to its groups is held to what the walk draws, [`ScanAsk::read_chunk`]
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// Never under [`GROUPED_WALK_LEAST`], or its answer's bound or its work left if either is less, so a page near
    /// a bound ends in a walk or two rather than in ever smaller ones.
    ///
    /// # Arguments
    ///
    /// * `held` - The bytes the page's groups hold so far
    /// * `worked` - The bytes the page has read so far
    /// * `growth` - The most a byte of its rows could add to its groups
    #[must_use]
    pub fn grouped_walk_bytes(&self, held: u64, worked: u64, growth: u64) -> u64 {
        // the least a walk reads, which a bound below it still cuts
        let least = GROUPED_WALK_LEAST
            .min(self.answer_bytes)
            .min(self.work.saturating_sub(worked))
            .max(1);
        (self.read_chunk(held, worked) / growth.max(1)).max(least)
    }

    /// Why this page is one no node reads, if it is: a bound of nothing or past its most, no
    /// tablet, or two cursors in one tablet
    fn refusal(&self) -> Option<&'static str> {
        if self.tablets.is_empty() {
            return Some("the page names no tablet");
        }
        let most_rows = if self.body == ScanBody::Aggregate {
            AGGREGATE_ROWS
        } else {
            SCAN_MAX_ROWS
        };
        if self.rows == 0 || self.rows > most_rows {
            return Some("the page's rows are none or past what a page may hand out");
        }
        // a listing is answered in entries, and reads no filter, projection or aggregate (F158)
        if self.listing && (self.body != ScanBody::Rows || !self.spec.is_empty() || !self.terms.is_empty()) {
            return Some("a listing is answered in entries, and takes no filter, projection, partitions or aggregate");
        }
        // an ordered page reads one tablet's range of its index, in entries or rows, and is no listing (F166)
        if self.ordered.is_some() && (self.tablets.len() != 1 || self.body != ScanBody::Rows || self.listing) {
            return Some("an ordered page reads exactly one tablet, in entries or rows");
        }
        if self.terms.len() > MAX_AGGREGATE_TERMS || (!self.terms.is_empty() && self.body != ScanBody::Aggregate) {
            return Some("the page's aggregate asks more terms than a page carries, or terms of a page that is no aggregate");
        }
        // groups are an aggregate's alone (F191)
        if self.group.is_some() && self.body != ScanBody::Aggregate {
            return Some("the page asks for groups, and is no aggregate");
        }
        if self.answer_bytes == 0 || self.answer_bytes > u64::from(SCAN_MAX_ANSWER_BYTES) {
            return Some("the page's answer bytes are none or past what a page may carry");
        }
        if self.work == 0 || self.work > u64::from(SCAN_MAX_WORK_BYTES) {
            return Some("the page's work is none or past what a page may read");
        }
        if self.deadline.is_zero() || self.deadline > SCAN_PAGE_TIME_MAX {
            return Some("the page's deadline is none or past what a page may take");
        }
        if self
            .cursors
            .windows(2)
            .any(|pair| pair[0].tablet() >= pair[1].tablet())
        {
            return Some("the page's cursors are out of order, or two are in one tablet");
        }
        None
    }
}

/// What one page of a scan read
#[derive(Debug)]
pub struct ScanRead {
    /// The table
    pub table: TableId,
    /// The partitions it hands out, in ascending key order across its tablets; none for a page
    /// answered in rows
    pub partitions: Vec<WalkedPartition>,
    /// Its answer in rows, for a page that asked for one
    /// ([F143](../../../../docs/src/features/scan-rows.md))
    pub rows_body: Option<RowsBody>,
    /// Its aggregate, for a page answered as one's partial
    /// ([F156](../../../../docs/src/features/shard-aggregates.md))
    pub aggregate: Option<AggregateBody>,
    /// The body its groups were written into, for a page answered in them
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md))
    pub groups_body: Option<RowsBody>,
    /// The bytes of what it hands out: its partitions', or its rows' chunks', or its groups'
    pub bytes: u64,
    /// The rows it hands out
    pub rows: u64,
    /// Why the page ended
    pub ended: ScanEnded,
    /// The last key the page covered, which may be one it read past without handing out; none
    /// when it covered nothing
    pub reached: Option<u64>,
    /// How far into the partition at `reached` the page got, when it handed that partition out
    /// part way
    pub position: Vec<u8>,
    /// The tablets it did not read, ascending, and why
    pub refusals: Vec<ScanRefusal>,
    /// The bytes it read, handed out or not, which its work bound counts
    pub work: u64,
    /// The bytes it handed out of partitions that were resident
    pub from_memory: u64,
    /// The bytes of the archived records it read
    pub from_archives: u64,
    /// How many of its tablets it read a page of
    pub tablets_read: u32,
    /// How many of its tablets it skipped on the loop, since they held nothing
    pub tablets_empty: u32,
    /// What it drew from its node's scan budget, given back when its bytes are dropped
    pub drawn: Vec<Permit>,
    /// How long it took on its shard, from its admission to its answer
    pub on_shard: Duration,
    /// How long its tablets' walks waited for their devices together, which an ordered page of whole
    /// rows ends short past, as a walk does (F128,
    /// [Resolved #444](../../../../docs/src/appendix/resolved/ordered-page-ends-short-when-paced.md))
    pub paced: Duration,
    /// Each group its tablets are in and its boundary, the copy's applied index at the page's
    /// admission once its waits were done, ascending by group; none on a standalone node
    /// ([F152](../../../../docs/src/features/cluster-scan-pages.md))
    pub groups: Vec<ScanFloor>,
    /// Each tablet of this executor's the page judged, ascending, and its group
    pub tablet_groups: Vec<(u16, GroupId)>,
}

impl ScanRead {
    /// The page's answer in partitions: its partitions as the walk handed them out, each behind
    /// its chunk's head, holding the page's draw until it is dropped
    /// ([F132](../../../../docs/src/features/whole-partitions-in-answers.md))
    ///
    /// Takes the page's partitions and its draw, leaving what the page says of itself.
    ///
    /// # Errors
    ///
    /// Fails if a partition's pieces are not ones a body can hold.
    pub fn partition_body(&mut self) -> Result<PartitionBody, ServerError> {
        // a page that stopped inside its last partition hands it out with more of it to come (F142)
        let cut = !self.position.is_empty()
            && self.partitions.last().map(|partition| partition.key) == self.reached;
        PartitionBody::of_cut(
            std::mem::take(&mut self.partitions),
            std::mem::take(&mut self.drawn),
            cut,
        )
    }

    /// The head of the answer this page is, for the frame that asked it
    ///
    /// A cluster's answer names each of its groups and its boundary, and a page that asked for its
    /// tablets' groups is told each tablet's it did not refuse (F152). A standalone node has no
    /// groups: its answer names none, and a page that asked is told each tablet is in none.
    ///
    /// # Arguments
    ///
    /// * `asked` - The frame the page was asked by
    /// * `chunks` - How many chunks its body holds
    /// * `body_len` - The body's bytes, its chunks' heads and padding included
    #[must_use]
    pub fn answer(&self, asked: &ScanPage, chunks: u32, body_len: u64) -> ScanAnswer {
        let mut answer = ScanAnswer::empty(asked.page, asked.body, self.ended);
        answer.reached = self.reached;
        answer.position = self.position.clone();
        answer.refusals = self.refusals.clone();
        answer.groups = self.groups.clone();
        answer.map = asked.groups.then(|| self.map(asked));
        answer.chunks = chunks;
        answer.layout = asked.layout;
        answer.body_len = body_len;
        // the counts fit their fields, which a page's bounds hold them far below; an aggregate's count is
        // held to its field by its rows bound, so it is never cut
        answer.rows_out = u32::try_from(self.rows).unwrap_or(u32::MAX);
        match (&self.rows_body, &self.aggregate) {
            // in rows: what was handed out, and what was read before the filter
            (Some(rows), _) => {
                answer.partitions_out = rows.partitions();
                answer.partitions_read = rows.partitions_read();
                answer.rows_read = u32::try_from(rows.rows_read()).unwrap_or(u32::MAX);
            }
            // as an aggregate: nothing handed out, the count and each term's value in the frame (F156)
            (None, Some(aggregate)) => {
                answer.partitions_read = aggregate.partitions_read();
                answer.rows_read = u32::try_from(aggregate.rows_read()).unwrap_or(u32::MAX);
                // a grouped page's terms are its groups', in its body (F191)
                answer.values = aggregate.partial().values.clone();
            }
            // in partitions nothing is filtered: what was read is what is handed out
            (None, None) => {
                answer.partitions_out = u32::try_from(self.partitions.len()).unwrap_or(u32::MAX);
                answer.partitions_read = answer.partitions_out;
                answer.rows_read = answer.rows_out;
            }
        }
        answer.from_memory = self.from_memory;
        answer.from_archives = self.from_archives;
        answer.on_shard_us = u32::try_from(self.on_shard.as_micros()).unwrap_or(u32::MAX);
        answer
    }

    /// Each requested tablet's group as its index among the answer's groups, or refused: a tablet
    /// refused, another executor's or one with no group here is in none
    ///
    /// # Arguments
    ///
    /// * `asked` - The frame the page was asked by
    fn map(&self, asked: &ScanPage) -> Vec<u8> {
        asked
            .tablets
            .iter()
            .map(|tablet| {
                // a refused tablet's entry says so, whatever group it was judged in
                if self.refusals.binary_search_by_key(&tablet, |refusal| refusal.tablet).is_ok() {
                    return SCAN_MAP_REFUSED;
                }
                // the tablet's group, among the groups the answer names
                self.tablet_groups
                    .binary_search_by_key(&tablet, |(judged, _)| *judged)
                    .ok()
                    .and_then(|at| {
                        let group = self.tablet_groups[at].1;
                        self.groups.binary_search_by_key(&group.0, |floor| floor.group).ok()
                    })
                    // at most 255 groups an answer, below the refused entry
                    .and_then(|index| u8::try_from(index).ok())
                    .filter(|index| *index != SCAN_MAP_REFUSED)
                    .unwrap_or(SCAN_MAP_REFUSED)
            })
            .collect()
    }
}

/// A scan's page asked of a shard, and where its answer goes
pub struct ScanCall {
    /// What the page asks for
    pub ask: ScanAsk,
    /// Whether another executor of this node already routed it here
    pub routed: bool,
    /// Where the page or the refusal goes
    pub reply: kanal::Sender<Result<ScanRead, WalkRefusal>>,
    /// The page's first draw on its node's scan budget, if it was drawn before the page reached a
    /// loop, in its turn (F118, F135)
    pub permit: Option<Permit>,
    /// What the page has done so far, where whoever waits for its answer watches it and says when
    /// it gave the page up (F128, item 355); none where nothing waits with a deadline
    pub progress: Option<Arc<PageWatch>>,
    /// Who the page is for, whose share of its host's scan class it takes
    /// ([F148](../../../../docs/src/features/scan-shares.md))
    pub principal: ScanPrincipal,
    /// The scan the page is of, the same on every page of it, whose turn among its principal's scans
    /// it takes a place in ([item 446](../../../../docs/src/appendix/resolved/scans-served-in-turn.md))
    pub scan: Uuid,
    /// Who the page's waiting place is counted against: its principal, or on a node that
    /// authenticates nobody its connection ([Resolved #401](../../../../docs/src/appendix/resolved/anonymous-scan-share.md))
    pub holder: ScanPrincipal,
    /// What a cluster's page waited for before its tablets were read, once it has: posted back to
    /// its host by the task that waited, so a page waits once at most
    /// ([F152](../../../../docs/src/features/cluster-scan-pages.md))
    pub waited: Option<Waited>,
    /// What a page that waited in its host's queue for a place came to once it was given one: posted
    /// back to its host by the task that drew its first draw again, so it takes the place held for it
    /// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
    pub placed: Option<Placed>,
}

/// What a page taken from its host's queue came to as its first draw was drawn again off the loop
/// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
#[derive(Debug, Default)]
pub struct Placed {
    /// Why the page is refused: its draw shed, which its host answers and counts as any refusal
    pub refusal: Option<WalkRefusal>,
    /// Whether its waiter gave it up or its client cancelled it or left, which its host counts as given
    /// up and answers nobody
    pub abandoned: bool,
}

/// What a cluster's page waited for at its host before its tablets were read
/// ([F152](../../../../docs/src/features/cluster-scan-pages.md))
#[derive(Debug, Default)]
pub struct Waited {
    /// The index each group's copy applied through, which its tablets are read at or past
    pub needs: BTreeMap<GroupId, u64>,
    /// The groups whose waits failed, whose tablets are refused `Unavailable`
    pub failed: BTreeSet<GroupId>,
    /// What the waits cost, which the host counts once the page is admitted
    pub waits: ReadWaits,
    /// How many of them were floors waited for, rather than barriers
    pub floor_waits: u64,
    /// Of them, how many ran out
    pub floors_given_up: u64,
    /// How many barriers could not be taken
    pub barriers_failed: u64,
    /// How many groups were refused at once at the page's first judgment, frozen or far short of
    /// their floor, which `failed` holds too ([Resolved #407](../../../../docs/src/appendix/resolved/scan-wait-path.md))
    pub floors_refused: u64,
    /// When the page was first admitted, which its deadline still counts from once it has waited
    /// (Resolved #407)
    pub began: Option<Instant>,
    /// Why the page is refused, decided off the loop once it had waited: its draw shed, which its host
    /// answers and counts as any refusal (Resolved #407)
    pub refusal: Option<WalkRefusal>,
    /// Whether its waiter gave it up or its client cancelled it while it waited, which its host counts
    /// as given up and answers nobody ([Resolved #405](../../../../docs/src/appendix/resolved/scan-waits-shared.md))
    pub abandoned: bool,
}

/// One group a cluster's page waits on before it is read: its barrier, or its floor
struct GroupWait<D: ShoalDatabase> {
    /// The group
    group: GroupId,
    /// This shard's handle on it
    raft: openraft::Raft<DataConfig, GroupMachine<D>>,
    /// This shard's address in it
    me: ShardAddr,
    /// Whether its copy takes no entries, its node being under the append reserve
    frozen: bool,
    /// The floor the page names for it, or zero
    floor: u64,
    /// Whether it takes a barrier: at `Quorum`, for a group the page names no floor for
    barrier: bool,
}

/// What a cluster's page's copies came to at its host (F152)
enum PageCopies<D: ShoalDatabase> {
    /// Every group may be read now: each tablet's group and the index it is read at or past, each
    /// group's boundary, and what was refused on the way
    Ready {
        /// Each tablet kept, ascending, its group and the index its walk reads at or past
        copies: Vec<(u16, GroupId, u64)>,
        /// Each group and its boundary, ascending by group
        groups: Vec<ScanFloor>,
        /// The tablets whose copy here is not a voter
        not_voter: u64,
        /// The groups refused at once, frozen or far short of their floor
        floors_refused: u64,
    },
    /// Some groups have to be waited on first, off the loop
    Wait {
        /// The groups to wait on
        waits: Vec<GroupWait<D>>,
        /// The groups refused at once, frozen or far short of their floor, which stay refused
        failed: BTreeSet<GroupId>,
        /// How many those are, counted once the page is admitted (Resolved #407)
        floors_refused: u64,
    },
}

impl std::fmt::Debug for ScanCall {
    /// The ask and whether it was routed, since a channel has nothing worth printing
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanCall")
            .field("ask", &self.ask)
            .field("routed", &self.routed)
            .finish()
    }
}

/// A scan's page whose task has ended, posted by it to its own shard
pub struct Scanned {
    /// Where the page or the refusal goes
    pub reply: kanal::Sender<Result<ScanRead, WalkRefusal>>,
    /// What the page came to
    pub outcome: Result<ScanRead, WalkRefusal>,
    /// Where its waiter says it gave the page up
    pub watch: Option<Arc<PageWatch>>,
    /// Who the page was for, whose place in its shard's scan class goes back with the page's (F148)
    pub principal: ScanPrincipal,
    /// The scan it was of, whose place goes back with it too (item 446)
    pub scan: Uuid,
    /// The page's latency level, whose places alone its place goes back to
    /// ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
    pub latency: LatencyLevel,
    /// The page's task's polls: their own cpu ([F157](../../../../docs/src/features/scan-cpu-by-part.md)),
    /// and those past each bound by the wall with the longest
    /// ([Resolved #375](../../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
    pub holds: PollHolds,
    /// What an ordered page's task counted of itself: its index's steps, and whether it was a page of
    /// entries, which no walk counts; none for any other page
    /// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    pub ordered: Option<Box<OrderedCounts>>,
    /// The page's number on its shard, whose tablets captured ahead of their walks are let go with it
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    pub page: u64,
    /// The records it kept that no walk of it counted as let go unused, those it held as it ended among them
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    pub kept_dropped: u64,
}

/// What an ordered page's task counted of itself, which its shard's loop adds to its scan class's figures
/// as the task ends ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
#[derive(Debug, Default)]
pub struct OrderedCounts {
    /// Every hold of its core its index's steps took, each counted as a step of the index's kind
    pub steps: WalkClassFigures,
    /// Whether it was a page of entries: a page of whole rows is counted by its walks, and one of entries
    /// by nothing else
    pub entries: bool,
}

/// What a step of an ordered page's index looked at and handed out since the last hold of its core was
/// counted, which the next hold's count takes
/// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
#[derive(Debug, Default)]
struct StepTally {
    /// The index's entries it looked at, live and removed
    keys: Cell<u64>,
    /// The entries it handed out into the page's chunks
    rows: Cell<u64>,
    /// Their bytes
    bytes: Cell<u64>,
    /// The bytes of the chunks' roots it serialized, which a long hold's event names and no figure counts
    /// ([item 455](../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
    placed: Cell<u64>,
    /// The keys of the range the step read, once it has read it: what teaches the index what a key costs
    /// ([item 468](../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
    read: Cell<u64>,
    /// The step's holds of its core so far on their own cpu, its waits for its devices never among them, so a range
    /// whose pages were read off a device teaches what its whole read cost and not its last hold's share (item 468)
    step_cpu_ns: Cell<u64>,
}

impl StepTally {
    /// Count the entries a range of the index looked at
    ///
    /// # Arguments
    ///
    /// * `keys` - The live entries and the removals it passed over
    fn looked(&self, keys: u64) {
        self.keys.set(self.keys.get().saturating_add(keys));
    }

    /// Count an entry handed out into the page's chunks
    ///
    /// # Arguments
    ///
    /// * `bytes` - Its bytes
    fn handed(&self, bytes: u64) {
        self.rows.set(self.rows.get().saturating_add(1));
        self.bytes.set(self.bytes.get().saturating_add(bytes));
    }

    /// Count a chunk of entries serialized to be placed in the page's body, in the hold that serialized it
    ///
    /// # Arguments
    ///
    /// * `bytes` - Its root's bytes
    fn placed(&self, bytes: u64) {
        self.placed.set(self.placed.get().saturating_add(bytes));
    }

    /// Take what was counted since the last take, as the keys, the rows and the bytes of a step's sample
    fn take(&self) -> (u64, u64, u64) {
        (self.keys.take(), self.rows.take(), self.bytes.take())
    }

    /// Take the bytes of the chunks serialized since the last take
    fn take_placed(&self) -> u64 {
        self.placed.take()
    }

    /// Begin a step: nothing it read nor held yet (item 468)
    fn begin_step(&self) {
        self.read.set(0);
        self.step_cpu_ns.set(0);
    }

    /// Count the range the step read, once it has read it (item 468)
    ///
    /// # Arguments
    ///
    /// * `keys` - The live entries and the removals it passed over
    fn read_range(&self, keys: u64) {
        self.read.set(self.read.get().saturating_add(keys));
    }

    /// Add a hold of the step's core, and once the step has read its range take what its holds came to on their own
    /// cpu with the range's keys, which teach its index what a key costs (item 468)
    ///
    /// # Arguments
    ///
    /// * `cpu_ns` - The hold on its thread's own cpu
    fn held(&self, cpu_ns: u64) -> Option<(u64, u64)> {
        // the hold added to the step's, and the step's taken once its range is read
        let step = self.step_cpu_ns.get().saturating_add(cpu_ns);
        self.step_cpu_ns.set(step);
        let keys = self.read.take();
        (keys > 0).then(|| {
            self.step_cpu_ns.set(0);
            (step, keys)
        })
    }
}

/// Where an ordered page's index steps run, which a long one's event names
/// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
#[derive(Debug, Clone, Copy)]
struct StepAt {
    /// The page's table
    table: TableId,
    /// The page's tablet
    tablet: u16,
    /// The shard the page is read on
    shard: usize,
    /// The cpu that shard's executor is pinned to, if one
    cpu: Option<u32>,
}

/// Count one hold of an ordered page's core by a step of its index among the page's index steps, with what
/// the step looked at and handed out since the hold before it, and say so at DEBUG if it held its core past
/// W12's 100 µs, naming its table and tablet and the bytes of any chunk's root it serialized, never an encoding
/// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md)); a step that has read its range
/// teaches the index what a key cost over all of its holds
/// ([item 468](../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
///
/// # Arguments
///
/// * `held` - The page's index steps so far
/// * `tally` - What the step looked at and handed out since the last hold was counted
/// * `time` - The hold, as its clock read it
/// * `at` - Where the step ran
/// * `index` - The index the step read, which a step that read its range teaches
fn count_index_step(held: &mut WalkClassFigures, tally: &StepTally, time: StepTime, at: &StepAt, index: &OrderIndex) {
    // the hold as a step of the index's kind, with what was counted since the last
    let (keys, rows, bytes) = tally.take();
    let placed = tally.take_placed();
    // a step that has read its range teaches what a key cost over its holds on their own cpu, its waits for its
    // devices never among them (item 468)
    if let Some((step_cpu_ns, keys)) = tally.held(time.cpu_ns) {
        index.learn_key_cost(step_cpu_ns, keys);
    }
    let sample = time.sample(keys, rows, bytes);
    held.step(StepKind::Index, &sample);
    // a long one said by what held it and where, as a walk's long step is
    if sample.wall_us() > STEP_BOUNDS_US[0] {
        event!(
            Level::DEBUG,
            msg = "an ordered page's index step held its core past 100 us",
            kind = ?StepKind::Index,
            table = at.table.0,
            tablet = at.tablet,
            shard = at.shard,
            cpu = ?at.cpu,
            wall_us = sample.wall_us(),
            cpu_us = sample.cpu_us(),
            keys = sample.keys,
            rows = sample.rows,
            bytes = sample.bytes,
            placed_bytes = placed,
            minor_faults = sample.kernel.minor_faults,
            major_faults = sample.kernel.major_faults,
            voluntary_switches = sample.kernel.voluntary_switches,
            involuntary_switches = sample.kernel.involuntary_switches
        );
    }
}

/// One admitted page, read by a task in the scan queue
struct PageTask<D: ShoalDatabase> {
    /// What the page asks for
    ask: ScanAsk,
    /// Every tablet of the page this executor hosts, ascending, those that hold nothing included
    mine: Vec<u16>,
    /// The tablets of `mine` that hold something, ascending: the ones a page is read of
    read: Vec<u16>,
    /// The same tablets, shared with each of their walks so a walk's read ahead of its map runs on past
    /// its tablet only through them; made at the page's first walk, in its task and off the loop
    /// ([O181](../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss))
    then: Option<Arc<[u16]>>,
    /// The tablets the page refused at its admission, ascending
    refusals: Vec<ScanRefusal>,
    /// This shard's loop, which reads each tablet's page
    loop_tx: AsyncSender<ServerMsg<D>>,
    /// The node's scan budget
    budget: Arc<Budget>,
    /// The page's first draw, if it came with one
    permit: Option<Permit>,
    /// What the page has done, and whether its waiter gave it up
    progress: Option<Arc<PageWatch>>,
    /// When the page was admitted
    admitted: Instant,
    /// Whether the last tablet read ended for want of room for its next partition (F142)
    full: bool,
    /// The table, as its schema names it, which a page answered in rows is written through
    table: D::TableNames,
    /// The steps a page answered in rows takes as its chunks are written
    steps: Steps,
    /// The tablets of `mine` the page refused where they stood, ascending and a few at most, kept
    /// apart from admission's refusals, which name every tablet another executor hosts (item 387)
    refused: Vec<u16>,
    /// Each of `mine`'s tablets on a cluster, ascending, its group and the index its walk reads at
    /// or past; empty on a standalone node ([F152](../../../../docs/src/features/cluster-scan-pages.md))
    copies: Vec<(u16, GroupId, u64)>,
    /// Each group the page's tablets are in and its boundary, ascending by group (F152)
    groups: Vec<ScanFloor>,
    /// Whether a page answered as an aggregate counts its rows alone: its scan keeps every row and asks
    /// no term, so no row is read ([F156](../../../../docs/src/features/shard-aggregates.md))
    count_only: bool,
    /// The most a byte of a grouped page's rows could add to its groups, which its walks are sized by
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md)); one for any other page
    growth: u64,
    /// Whether a grouped page's groups grew past what it drew with no room for the rest, which ends it (F191)
    short: bool,
    /// The table's order index on this executor, for an ordered page
    /// ([F166](../../../../docs/src/features/ordered-pages.md))
    order: Option<std::rc::Rc<OrderIndex>>,
    /// The last partition a page in rows holds whole, once a chunk its walk wrote was shed and its
    /// body cut back to it: which entry an ordered page of whole rows covered last
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    cut_through: Option<u64>,
    /// The shard the page is read on, which a long index step's event names
    shard: usize,
    /// The cpu that shard's executor is pinned to, if one
    cpu: Option<u32>,
    /// What an ordered page counted of itself, set once it read its tablet's index, posted to its shard's
    /// loop as its task ends ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    ordered: Option<Box<OrderedCounts>>,
    /// The page's number on its shard, which its walks name it by, so a tablet its capture step took ahead
    /// of its walk is found again
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    id: u64,
    /// The records its walks' waves read on past their tablets, kept for the walks of their own, with the
    /// permits that cover them, never beside its answer's draws; let go as the page passes their tablets,
    /// before it waits for room, and with the page
    /// ([O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    store: RefCell<KeptRecords>,
    /// The kept records it let go unused since its last walk, which that walk's figures count (O191)
    kept_dropped: Cell<u64>,
}

/// What reading one of a page's tablets came to
enum TabletRead {
    /// Read to its end
    Done,
    /// Left part way, at this key
    Left(u64),
    /// Refused where it stood, which the page's answer names and its progress never lands in
    /// ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
    Refused,
}

/// The entries an ordered page reads its index by a step: a few index pages' worth
/// ([F166](../../../../docs/src/features/ordered-pages.md))
const ORDERED_STEP: u64 = 256;

/// The entries an ordered page of whole rows reads its index by a step, their partitions one walk
/// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
const ORDERED_ROWS_STEP: u64 = 32;

/// How long an ordered page's index step may hold its shard at what a key has cost its index: half of W12's 100 µs,
/// as an encode step's [`ENCODE_TIME`](super::walk::ENCODE_TIME) is, so a step at its cost a key has room for a
/// key dearer than it was taught
/// ([item 468](../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
pub const INDEX_STEP_TIME: std::time::Duration = std::time::Duration::from_micros(50);

/// The fewest entries an ordered page's index step takes however dear its keys: a step seeks each run and each map
/// of the delta once (item 486), so fewer would spend more of a page on those (item 468)
const INDEX_STEP_LEAST: u64 = 16;

/// The work an ordered page counts for each removal its index's range passed over: a short entry's bytes,
/// so a range of nothing but removals is held to the page's work as entries are
/// ([Resolved #438](../../../../docs/src/appendix/resolved/ordered-page-steps-held-to-their-work.md))
const ORDERED_REMOVAL_WORK: u64 = 64;

/// How an ordered page's read of its tablet ended (F166)
enum OrderedRead {
    /// Read to its upper bound
    Done,
    /// Stopped by a bound, its waiter or its device
    Stopped(ScanEnded),
    /// The scan budget had no room for a chunk of its entries, which were let go
    Shed,
    /// Its tablet's entries are being made again from its archives
    Pending,
    /// A walk of one of its partitions found its copy refused
    Refused,
    /// A walk of one of its partitions was refused, and the page with it if it covered nothing
    Walk(WalkRefusal),
    /// Its index or its body could not be read or written
    Failed,
}

/// Where a step's hand-out of its range's entries stopped (F166)
enum HandedOut {
    /// Every entry from where it began, to the range's end
    All,
    /// A chunk an entry filled ended the step, the range's entries from this one still to hand out
    Full(usize),
    /// A bound the page met after an entry ended it there
    Stopped(OrderedRead),
}

/// Hand a step's range of its index out into an ordered page's chunks from an entry on, in the index's order,
/// until the range ends, a chunk fills or a bound the page meets after an entry ends it
/// ([F166](../../../../docs/src/features/ordered-pages.md))
///
/// Each entry's bytes are copied from the range's buffers into the chunk's, and the page's place is taken once, at
/// the last entry handed out, so a step whose chunks have held as many entries before asks the allocator for nothing
/// ([item 461](../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md)).
///
/// # Arguments
///
/// * `range` - The step's read of the index
/// * `start` - The first entry of the range still to hand out
/// * `chunks` - The page's entries gathered and not yet placed
/// * `covered` - The last encoding the page covered, moved to the last entry handed out
/// * `handed` - Told each entry's weight once it is gathered, the page's chunks as they then stand, and says
///   whether a bound the page met ends it there
fn hand_out(
    range: &RangeRead,
    start: usize,
    chunks: &mut OrderedChunks,
    covered: &mut Option<Vec<u8>>,
    mut handed: impl FnMut(&OrderedChunks, u64) -> Option<OrderedRead>,
) -> HandedOut {
    // where the hand-out stopped, and the last entry it handed out
    let (mut out, mut last) = (HandedOut::All, None);
    for at in start..range.len() {
        // the entry gathered into a chunk of `CHUNK_BYTES` as the index holds it, its bytes copied where it lies
        let (encoding, cover) = (range.key(at), range.cover(at));
        let full = chunks.push(encoding, range.id(at), cover);
        last = Some(at);
        // a bound met after an entry ends the page past it
        if let Some(read) = handed(chunks, OrderedEntry::weight_of(encoding.len(), cover.len())) {
            out = HandedOut::Stopped(read);
            break;
        }
        // a chunk the entry filled ends the step, so the next places it alone (item 455), unless it was the range's
        // last entry
        if full && at + 1 < range.len() {
            out = HandedOut::Full(at + 1);
            break;
        }
    }
    // the page's place taken once, at the last entry the step handed out, before any range read overwrites it
    if let Some(last) = last {
        cover_to(covered, range.key(last));
    }
    out
}

/// Move the last encoding an ordered page covered to an encoding, into the buffer it holds already if it holds one
/// ([item 461](../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
///
/// # Arguments
///
/// * `covered` - The last encoding the page covered
/// * `encoding` - Where it covered to now
fn cover_to(covered: &mut Option<Vec<u8>>, encoding: &[u8]) {
    // the buffer kept, its bytes replaced
    let buffer = covered.get_or_insert_with(Vec::new);
    buffer.clear();
    buffer.extend_from_slice(encoding);
}

/// What one walk of a page's tablet came to
enum WalkedTablet {
    /// Read to its end
    Done,
    /// Left part way at this key, and whether it could be read on from there at once: it stopped at a
    /// bound of its own, inside no partition and short of nothing its device held back (item 429); an
    /// aggregate's page also at a walk full of its bytes, and inside a partition it cut, from the page's
    /// position ([item 479](../../../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md))
    Left {
        /// Where it was left
        key: u64,
        /// Whether another walk could go on from it at once
        again: bool,
    },
    /// Refused where it stood, by its page's first walk of it alone
    Refused,
    /// Refused where an earlier walk of the page left it, read no further and nothing of it taken
    Stopped {
        /// Where the earlier walk left it
        key: u64,
    },
}

/// What one walk of a page's tablet reads
enum Within {
    /// A span of its keys, from past a key it covered or inside the partition at that key
    Span {
        /// The lowest key read
        low: u64,
        /// The highest key read
        high: u64,
        /// The last key of the tablet the scan covered, if it covered one
        after: Option<u64>,
        /// Where the scan stands inside the partition at `after`, if it handed it out part way
        resume: Option<Vec<u8>>,
    },
    /// Some partitions, named in the order the walk hands them out: a step of an ordered page's index
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    Named(Arc<NamedKeys>),
}

/// Why a page stopped reading its tablets
enum Stop {
    /// A bound was met, or the page was cut short, before or inside a tablet
    Ended(ScanEnded),
    /// The page covered nothing and is refused
    Refused(WalkRefusal),
}

/// The last key of the highest of some tablets that is not among those refused, which is as far as
/// a page's progress may go: an answer whose progress lands in a tablet it refused is one its client
/// must refuse ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
///
/// # Arguments
///
/// * `tablets` - The tablets, ascending
/// * `refused` - The tablets refused, ascending
fn last_not_refused(tablets: &[u16], refused: &[u16]) -> Option<u64> {
    // from the top down, the first not refused: one look a refused tablet at most
    tablets
        .iter()
        .rev()
        .find(|tablet| refused.binary_search(tablet).is_err())
        .map(|tablet| tablet_range(*tablet).1)
}

/// What a cluster's page found of one group's copy here, judged on its host's loop
struct GroupCopy<D: ShoalDatabase> {
    /// The index the copy has applied
    applied: u64,
    /// The index of its last log entry
    last_log: u64,
    /// The furthest index it has heard of: its last log entry, or the commit its leader last reported
    heard: u64,
    /// Whether it takes no entries, its node being under the append reserve
    frozen: bool,
    /// This shard's handle on the group
    raft: openraft::Raft<DataConfig, GroupMachine<D>>,
    /// This shard's address in it
    me: ShardAddr,
}

impl<D: ShoalDatabase> GroupCopy<D> {
    /// The wait this copy makes for a page
    ///
    /// # Arguments
    ///
    /// * `group` - Its group
    /// * `floor` - The floor the page names for it, or zero
    /// * `barrier` - Whether it takes the group's barrier
    fn wait(&self, group: GroupId, floor: u64, barrier: bool) -> GroupWait<D> {
        GroupWait {
            group,
            raft: self.raft.clone(),
            me: self.me,
            frozen: self.frozen,
            floor,
            barrier,
        }
    }
}

/// Judge one group's copy for a client's page: one that may be read, or why not, and whether that is
/// because it is not a voter
///
/// # Arguments
///
/// * `replication` - The shard's groups
/// * `group` - The group
/// * `node` - This node
fn judge_group<D: ShoalDatabase>(
    replication: &super::groups::Replication<D>,
    group: GroupId,
    node: NodeId,
) -> Result<GroupCopy<D>, (ErrorCode, bool)> {
    // a group not up here, starting or down has no state to read
    let Some(slot) = replication.groups.get(&group) else {
        return Err((ErrorCode::Unavailable, false));
    };
    let Some(raft) = slot.raft.clone() else {
        return Err((ErrorCode::Unavailable, false));
    };
    if slot.start_failed || slot.core_dead.is_some() {
        return Err((ErrorCode::Unavailable, false));
    }
    let state = slot.state.borrow();
    // a copy being replaced by a snapshot is not whole, and a quarantined one serves no read
    if state.installing || state.pending_install.is_some() {
        return Err((ErrorCode::Unavailable, false));
    }
    if state.quarantined.is_some() {
        return Err((ErrorCode::Quarantined, false));
    }
    // a client's page reads a voter's copy alone, by its map and by its applied membership (Q38)
    let me = slot.spec.me(node);
    if super::walk::not_a_voter(slot.spec.learner, &state.membership, me).is_some() {
        return Err((ErrorCode::Unavailable, true));
    }
    // where it stands, and whether it can move: a durable copy under the append reserve cannot
    // (Resolved #156)
    let (last_log, heard) = {
        let metrics = raft.metrics();
        let metrics = metrics.borrow_watched();
        let last_log = metrics.last_log_index.unwrap_or(0);
        // what its leader last said the group committed, which a floor some voter reached is under
        let committed = metrics.cluster_committed.as_ref().map_or(0, |log_id| log_id.index);
        (last_log, last_log.max(committed))
    };
    Ok(GroupCopy {
        applied: state.applied_index(),
        last_log,
        heard,
        frozen: replication.disk_low.is_some() && !slot.store.is_volatile(),
        raft,
        me,
    })
}

/// A page counted waiting on its floors and barriers, in all and by its principal, at its level, until it is dropped
/// ([Resolved #518](../../../docs/src/appendix/resolved/standard-reads-at-their-level.md))
struct Waiting {
    /// Its shard's count of pages waiting
    count: std::rc::Rc<std::cell::RefCell<super::walk::WaitingPages>>,
    /// Who the page is for, and its level
    held: (ScanPrincipal, LatencyLevel),
}

impl Waiting {
    /// Count a page waiting
    ///
    /// # Arguments
    ///
    /// * `count` - Its shard's count of pages waiting
    /// * `principal` - Who the page is for
    /// * `level` - The page's level
    fn hold(
        count: std::rc::Rc<std::cell::RefCell<super::walk::WaitingPages>>,
        principal: ScanPrincipal,
        level: LatencyLevel,
    ) -> Self {
        {
            let mut waiting = count.borrow_mut();
            waiting.total[level.index()] += 1;
            *waiting.by.entry((principal.clone(), level)).or_default() += 1;
        }
        Waiting {
            count,
            held: (principal, level),
        }
    }
}

impl Drop for Waiting {
    /// The page waits no longer, a principal with none left at its level forgotten
    fn drop(&mut self) {
        let mut waiting = self.count.borrow_mut();
        let level = self.held.1.index();
        waiting.total[level] = waiting.total[level].saturating_sub(1);
        if let Some(held) = waiting.by.get_mut(&self.held) {
            *held = held.saturating_sub(1);
            if *held == 0 {
                waiting.by.remove(&self.held);
            }
        }
    }
}

/// How often a page waiting on its floors and barriers looks whether it is still wanted
const GONE_EVERY: Duration = Duration::from_millis(10);

/// A duration's nanoseconds, held to what a stamp can add
///
/// # Arguments
///
/// * `duration` - The duration
fn nanos_of(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

impl<D: ShoalDatabase> PageTask<D> {
    /// Read the page, and say what an ordered page counted of itself as it did
    /// ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
    #[instrument(name = "PageTask::run", skip_all)]
    async fn run(mut self) -> (Result<ScanRead, WalkRefusal>, Option<Box<OrderedCounts>>, u64) {
        // the page, then what it counted, whatever it came to, and what it kept let go with it (O191)
        let outcome = self.read_page().await;
        let dropped = self.kept_dropped.get() + self.store.borrow_mut().forget_all();
        (outcome, self.ordered.take(), dropped)
    }

    /// Let go of every record the page keeps, before it waits for room: a page never holds what it read
    /// on while it waits
    /// ([item 374](../../../../docs/src/appendix/resolved/scan-draws-held-and-waited.md),
    /// [O191](../../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job))
    ///
    /// # Arguments
    ///
    /// * `store` - What the page keeps
    /// * `dropped` - The page's count of kept records let go unused
    fn forget_kept(store: &RefCell<KeptRecords>, dropped: &Cell<u64>) {
        // its records and the room they held, counted as let go
        let forgotten = store.borrow_mut().forget_all();
        dropped.set(dropped.get() + forgotten);
    }

    /// Read the page: each of its tablets that holds something, in order, until a bound
    async fn read_page(&mut self) -> Result<ScanRead, WalkRefusal> {
        let mut page = ScanRead {
            table: self.ask.table,
            partitions: Vec::new(),
            // its chunks drawn at the page's level (F178)
            rows_body: (self.ask.body == ScanBody::Rows).then(|| RowsBody::at(self.ask.latency)),
            aggregate: (self.ask.body == ScanBody::Aggregate)
                .then(|| match &self.ask.group {
                    // its rows folded by group (F191)
                    Some(group) => AggregateBody::grouped(group, &self.ask.terms),
                    None => AggregateBody::new(&self.ask.terms, self.count_only),
                }),
            groups_body: None,
            bytes: 0,
            rows: 0,
            ended: ScanEnded::Tablets,
            reached: None,
            position: Vec::new(),
            refusals: std::mem::take(&mut self.refusals),
            work: 0,
            from_memory: 0,
            from_archives: 0,
            tablets_read: 0,
            // truncation cannot happen: a page names at most 4,096 tablets
            #[allow(clippy::cast_possible_truncation)]
            tablets_empty: (self.mine.len() - self.read.len()) as u32,
            drawn: Vec::new(),
            on_shard: Duration::ZERO,
            paced: Duration::ZERO,
            // what a cluster's answer says of its groups, and of each tablet's (F152)
            groups: std::mem::take(&mut self.groups),
            tablet_groups: self.copies.iter().map(|(tablet, group, _)| (*tablet, *group)).collect(),
        };
        let deadline = self.admitted + self.ask.deadline;
        // every tablet below the one about to be read is finished, the empty ones with it
        let mut stopped = None;
        for tablet in self.read.clone() {
            // every tablet of the page below this one is finished: read to its end, or holding
            // nothing, which is the page moving whatever stops it next; never into one it refused
            page.reached = page.reached.max(self.done_before(tablet));
            // a bound met between tablets ends the page before the next
            if let Some(ended) = self.bound_met(&page, deadline) {
                stopped = Some(Stop::Ended(ended));
                break;
            }
            // an ordered page reads its tablet's range of its order index, any other its keys (F166)
            let read = match self.ask.ordered.is_some() {
                true => self.read_ordered(tablet, &mut page, deadline).await,
                false => self.read_tablet(tablet, &mut page, deadline).await,
            };
            match read {
                // read to its end: covered to its last key, and on to the next
                Ok(TabletRead::Done) => page.reached = Some(tablet_range(tablet).1),
                // refused where it stood: named among the refusals, and the page's progress never
                // lands in it, since its client could not hold the answer to its page (item 387)
                Ok(TabletRead::Refused) => {}
                // left part way: the page ends where its tablet's page did
                Ok(TabletRead::Left(key)) => {
                    page.reached = Some(key);
                    // by the bound it met, by its bytes when its next partition did not fit them,
                    // or short, its device having held it back
                    let ended = match self.bound_met(&page, deadline) {
                        Some(ended) => ended,
                        None if self.full => page.ended,
                        None => ScanEnded::Deadline,
                    };
                    stopped = Some(Stop::Ended(ended));
                    break;
                }
                Err(stop) => {
                    stopped = Some(stop);
                    break;
                }
            }
        }
        match stopped {
            // every tablet read to its end: the page covered its last tablet's last key, or the last
            // key of the last it did not refuse
            None => {
                page.ended = ScanEnded::Tablets;
                page.reached = page.reached.max(self.covered_to());
            }
            Some(Stop::Ended(ended)) => page.ended = ended,
            Some(Stop::Refused(refusal)) => return Err(refusal),
        }
        // the refusals a tablet's page added lie among admission's, in order
        page.refusals.sort_by_key(|refusal| refusal.tablet);
        self.write_groups(&mut page).await?;
        page.on_shard = self.admitted.elapsed();
        Ok(page)
    }

    /// Write a grouped page's groups into its answer's body, holding what the page drew for them; nothing for a
    /// page of no groups ([F191](../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// # Arguments
    ///
    /// * `page` - The page, read
    ///
    /// # Errors
    ///
    /// A page whose groups could not be written is refused: none of it was handed out, so its scan asks it again.
    async fn write_groups(&mut self, page: &mut ScanRead) -> Result<(), WalkRefusal> {
        let Some(aggregate) = page.aggregate.as_mut().filter(|aggregate| aggregate.is_grouped()) else {
            return Ok(());
        };
        let mut body = encode_body(aggregate, self.ask.latency, &mut self.steps).await.map_err(|error| {
            WalkRefusal::new(
                ErrorCode::Internal,
                format!("the page's groups could not be written: {error:?}"),
            )
        })?;
        // what the page drew for its groups goes with their body, until it is written
        body.hold(std::mem::take(&mut page.drawn));
        page.bytes = body.len();
        page.groups_body = Some(body);
        Ok(())
    }

    /// Keep of a walk's draws what its rows added to a grouped page's groups, the rest let go with the walk
    /// ([F191](../../../../docs/src/features/grouped-aggregates.md))
    ///
    /// Walks are sized so that their draws cover it, but for one whose row alone is past its share, or whose
    /// page is near its bound: what is short is then drawn if there is room at once, and the page ends where it
    /// stands if there is none, never waiting while it holds its groups.
    ///
    /// # Arguments
    ///
    /// * `page` - The page, its walk folded
    /// * `drawn` - What the walk drew
    /// * `grew` - The bytes its rows added
    fn keep_draws(&mut self, page: &mut ScanRead, drawn: &mut [Permit], grew: u64) {
        let mut short = grew;
        for permit in drawn {
            let part = permit.split_off(short);
            short -= part.bytes();
            if part.bytes() > 0 {
                page.drawn.push(part);
            }
        }
        if short > 0 {
            match self.budget.try_draw(self.ask.latency, short) {
                Some(more) => page.drawn.push(more),
                None => self.short = true,
            }
        }
    }

    /// The bound a page has met, if it has met one
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    /// * `deadline` - When the page's time on its shard ends
    fn bound_met(&self, page: &ScanRead, deadline: Instant) -> Option<ScanEnded> {
        if page.rows >= u64::from(self.ask.rows) {
            return Some(ScanEnded::Rows);
        }
        // a grouped page that found no room for what its groups grew by (F191)
        if self.short {
            return Some(ScanEnded::Budget);
        }
        if page.bytes >= self.ask.answer_bytes {
            return Some(ScanEnded::AnswerBytes);
        }
        if page.work >= self.ask.work {
            return Some(ScanEnded::Work);
        }
        (Instant::now() >= deadline).then_some(ScanEnded::Deadline)
    }

    /// The last key of the tablet of this page just below one, which the page covered once it
    /// reached that one: every tablet between two it reads holds nothing; the last below it that
    /// the page did not refuse, since an answer's progress never lands in a refused tablet
    /// ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet the page stopped before
    fn done_before(&self, tablet: u16) -> Option<u64> {
        // the tablets are ascending, so the ones before it are those below it
        let below = self.mine.partition_point(|mine| *mine < tablet);
        self.last_not_refused(&self.mine[..below])
    }

    /// The last key of the last of this page's tablets it did not refuse, which a page that read
    /// every tablet it had covered
    fn covered_to(&self) -> Option<u64> {
        self.last_not_refused(&self.mine)
    }

    /// The last key of the highest of some of this page's tablets that it did not refuse
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets, ascending
    fn last_not_refused(&self, tablets: &[u16]) -> Option<u64> {
        last_not_refused(tablets, &self.refused)
    }

    /// The group a cluster's page judged a tablet in at its admission, if it did
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn group_of(&self, tablet: u16) -> Option<GroupId> {
        // the copies ascend by tablet
        self.copies
            .binary_search_by_key(&tablet, |(judged, _, _)| *judged)
            .ok()
            .map(|at| self.copies[at].1)
    }

    /// The tablets of this page after one, ascending, each with the floor it is read at or past (zero for
    /// none), that the capture step of that one's first walk may take ahead of their walks: at most
    /// [`AHEAD_TABLETS`](super::walk::AHEAD_TABLETS), and none from the first a page before left part way,
    /// whose walk goes on from its cursor; none for an ordered page, which reads one tablet
    /// ([O174](../../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything))
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet whose first walk is asked
    fn ahead_of(&self, tablet: u16) -> Option<Box<[(u16, u64)]>> {
        if self.ask.ordered.is_some() {
            return None;
        }
        // the page's tablets that hold something, past this one, until one with a cursor
        let past = self.read.partition_point(|read| *read <= tablet);
        let next: Box<[(u16, u64)]> = self.read[past..]
            .iter()
            .copied()
            .take_while(|next| self.ask.cursor_of(*next).is_none())
            .take(super::walk::AHEAD_TABLETS)
            .map(|next| (next, self.need_of(next).unwrap_or(0)))
            .collect();
        (!next.is_empty()).then_some(next)
    }

    /// The index a cluster's tablet is read at or past, its group's boundary at the page's admission,
    /// which is at or past its floor or barrier, if any
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn need_of(&self, tablet: u16) -> Option<u64> {
        // the copies ascend by tablet, and a group with nothing to wait for reads at any index
        self.copies
            .binary_search_by_key(&tablet, |(judged, _, _)| *judged)
            .ok()
            .map(|at| self.copies[at].2)
            .filter(|need| *need > 0)
    }

    /// Read one tablet into the page, within what the page has left: a walk of it, and another from where
    /// that one stopped for as long as each stops at its own bound and the page meets none of its own
    ///
    /// A walk is bounded by the rows the page has left, counted as partitions, and by the fewer of its
    /// answer bytes and its work left, so a page whose filter keeps few rows would end at its first walk,
    /// short of its work, if it did not read on
    /// ([item 429](../../../../docs/src/appendix/resolved/sub-walks-to-the-pages-bound.md)).
    ///
    /// An aggregate's page answers no body, so it reads on from a walk full of its bytes too, and from inside
    /// a partition its walk cut, the next walk going on from the position it was cut at as the scan's next
    /// page would (F142): it ends only at its own bounds, its work among them, and at its tablets' end
    /// ([item 479](../../../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md)).
    ///
    /// Returns whether the tablet was read to its end, left at a key, or refused where it stood.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `page` - The page so far
    /// * `deadline` - When the page's time on its shard ends
    ///
    /// # Errors
    ///
    /// Why the page stops here: ended short where it stands if it covered a key, or refused.
    async fn read_tablet(&mut self, tablet: u16, page: &mut ScanRead, deadline: Instant) -> Result<TabletRead, Stop> {
        // the tablet's cursor, and where the scan stands inside the partition at it, if a page
        // before this one handed that partition out part way (F142)
        let cursor = self.ask.cursor_of(tablet);
        let mut after = cursor.map(|cursor| cursor.key);
        let mut resume = cursor
            .filter(|cursor| !cursor.position.is_empty())
            .map(|cursor| cursor.position.clone());
        // the key this tablet's last walk left it at, once one has, and where inside the partition at that
        // key, if the walk cut it (item 479)
        let mut left = None;
        let mut left_inside: Vec<u8> = Vec::new();
        loop {
            match self.walk_tablet(tablet, page, after, resume.take(), left).await? {
                WalkedTablet::Done => return Ok(TabletRead::Done),
                WalkedTablet::Refused => return Ok(TabletRead::Refused),
                WalkedTablet::Stopped { key } => return Ok(TabletRead::Left(key)),
                WalkedTablet::Left { key, again } => {
                    // read on from where the walk stopped while it stopped at its own bound, moved, and no
                    // bound of the page is met; the page's progress moves first, so whatever stops the
                    // next walk ends the page at this key, its rows handed out once
                    // it moved to a later key, or on inside the partition at the same key, which only an
                    // aggregate's page reads on inside: the walk's position is the page's since it was taken
                    // (item 479)
                    let moved = left.is_none_or(|last| key > last || (key == last && page.position != left_inside));
                    if again && moved && self.bound_met(page, deadline).is_none() {
                        page.reached = Some(key);
                        after = Some(key);
                        left = Some(key);
                        left_inside.clone_from(&page.position);
                        // a partition the walk cut is gone on inside from where it was cut, as the scan's
                        // next page would go on (F142); one it left whole is read on past
                        resume = (!left_inside.is_empty()).then(|| left_inside.clone());
                        continue;
                    }
                    return Ok(TabletRead::Left(key));
                }
            }
        }
    }

    /// Read an ordered page's one tablet from its order index: its live entries from where the page stands
    /// to its upper bound, in order, handed out as entries or, for whole rows, a step's partitions walked at
    /// once where they lie and handed out in the index's order, within what the page has left
    /// ([F166](../../../../docs/src/features/ordered-pages.md),
    /// [O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// The index is read a step of entries at a time, each step's index pages read off its device paced by
    /// the device after it, and their bytes counted as the page's work. The page's position is the last
    /// encoding it covered, handed out or passed over, which the next page reads on past; its progress is
    /// its tablet's first key, or its last once the range is read to its end.
    ///
    /// Each step of the index, its range read and, for a page of entries, its entries handed out, is one
    /// future each of whose polls is a step of the index's kind, timed by a step clock and counted where the
    /// page's task ends ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md)). A
    /// chunk of entries is placed in a step of its own, the core offered up before it: one a step's entries
    /// filled is placed by the next step alone, which the rest of its range's entries are handed out after,
    /// and the page's last after the step that ended the page
    /// ([item 455](../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md)).
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `page` - The page so far
    /// * `deadline` - When the page's time on its shard ends
    ///
    /// # Errors
    ///
    /// Why the page stops here: ended short if it covered nothing, or refused.
    async fn read_ordered(&mut self, tablet: u16, page: &mut ScanRead, deadline: Instant) -> Result<TabletRead, Stop> {
        let (Some(index), Some(spec)) = (self.order.clone(), self.ask.ordered.clone()) else {
            return Err(Stop::Refused(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                "an ordered page reads a table that declares an order",
            )));
        };
        // where the page reads from: past the position a page before it covered, or its lower bound
        let position = self.ask.cursor_of(tablet).map(|cursor| cursor.position.clone()).unwrap_or_default();
        let mut from = spec.from(&position);
        let whole_rows = spec.rows.is_some();
        let watch = self.progress.clone();
        let given_up = {
            let watch = watch.clone();
            move || watch.as_deref().is_some_and(PageWatch::is_abandoned)
        };
        // the device the index lies on paces the pages it reads, and each read of a page takes its place among that
        // device's scan reads, which teaches it what a byte costs as every scan read does (item 449)
        // at the page's level, so only a Bulk page's reads give way there (F175)
        let at = ReadAt {
            level: self.ask.latency,
            slot: self.shard,
        };
        let mut pace = index.pace().map(|pace| PagePace::reporting(pace, watch.clone()).at(at));
        // the range read and the chunks the shard's last page gave back, emptied, so only a shard's first page grows
        // their buffers; given back as the page ends, whichever way it ends
        // ([item 462](../../../../docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md))
        let mut scratch = OrderedScratch::take();
        let OrderedScratch { range, chunks, .. } = &mut scratch;
        // every range the page reads stops once it has held the core its step's time past its fewest keys, so a range
        // whose keys cost more than its step was sized for ends its step there
        // ([item 487](../../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md))
        range.hold_to(
            faults::index_range_time().unwrap_or(INDEX_STEP_TIME),
            usize::try_from(INDEX_STEP_LEAST).unwrap_or(usize::MAX),
        );
        if let Some(pace) = pace.as_ref() {
            range.read_through(pace.device().clone(), watch.clone(), pace.read_at());
        }
        // the last encoding the page covered, handed out or passed over; the last its body holds is its chunks'
        // (item 461)
        let mut covered: Option<Vec<u8>> = None;
        // the next entry of the last range read still to hand out, once a chunk an entry of it filled ended its step:
        // the next step places the chunk alone, and the one after hands the rest out without reading the range again
        // ([item 455](../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
        let mut handing: Option<usize> = None;
        // what each step of the index looked at and handed out, each hold of the page's core by it counted among
        // the page's index steps, and where they run, which a long one's event names
        // ([item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md))
        let tally = StepTally::default();
        let mut held = WalkClassFigures::default();
        let step_at = StepAt {
            table: self.ask.table,
            tablet,
            shard: self.shard,
            cpu: self.cpu,
        };
        let outcome = 'steps: loop {
            // the step's read of its index and, for a page of entries, their handing out, or the placement of a chunk
            // the step before filled, in one future, each of whose polls is a step of the index's kind: so every hold
            // of the core it takes is timed, none across a wait and none split in two (item 450), and no hold both
            // reads a range and places a chunk (item 455)
            let ended = {
                let step = std::pin::pin!(async {
                    // nothing read nor held yet in this step, so its holds alone teach its range's cost (item 468)
                    tally.begin_step();
                    'step: {
                        // a tablet whose entries are being made again from its archives is read no further (F165)
                        if index.is_pending(tablet) {
                            break 'step Some(OrderedRead::Pending);
                        }
                        // a page its waiter gave up reads nothing more, and a bound met ends it
                        if given_up() {
                            break 'step Some(OrderedRead::Stopped(ScanEnded::Deadline));
                        }
                        if let Some(ended) = self.ordered_bound(page, chunks, deadline) {
                            break 'step Some(OrderedRead::Stopped(ended));
                        }
                        // a chunk the step before filled is placed alone, the core offered up between them, and the
                        // step ends with it (item 455)
                        if chunks.is_full() {
                            let body = page.rows_body.as_mut().expect("an ordered page answers in rows");
                            let serialized = |bytes| tally.placed(bytes);
                            match chunks.place(body, &self.budget, &mut self.steps, &given_up, &serialized).await {
                                Ok(Ok(())) => (),
                                Ok(Err(_)) => break 'step Some(OrderedRead::Shed),
                                Err(error) => {
                                    event!(Level::WARN, msg = "an ordered page's entries could not be written", error = ?error);
                                    break 'step Some(OrderedRead::Failed);
                                }
                            }
                            Self::sync_body(page);
                            break 'step None;
                        }
                        // the rest of a range a chunk's placement came between is handed out from where the chunk
                        // filled, its range neither read nor counted again; any other step reads its range
                        let start = match handing.take() {
                            Some(start) => start,
                            None => {
                                // a step of entries, no more than the page has rows left for
                                let rows_left = u64::from(self.ask.rows)
                                    .saturating_sub(page.rows + chunks.len() as u64)
                                    .max(1);
                                let per_step = if whole_rows { ORDERED_ROWS_STEP } else { ORDERED_STEP };
                                // as many as the step's time holds at what a key has cost this index, so a slower
                                // host or an index of more runs takes fewer a step (item 468)
                                let per_step = index.key_cost().entries(INDEX_STEP_TIME, INDEX_STEP_LEAST, per_step);
                                // truncation cannot happen: the step is a few hundred entries at most
                                #[allow(clippy::cast_possible_truncation)]
                                let limit = rows_left.min(per_step) as usize;
                                if let Err(error) = index.range(&from, &spec.upper, limit, range).await {
                                    // a page given up while a read of its index waited for its place ends there, as
                                    // any scan read's does
                                    if given_up() {
                                        break 'step Some(OrderedRead::Stopped(ScanEnded::Deadline));
                                    }
                                    event!(Level::WARN, msg = "an ordered page could not read its index", tablet, error = ?error);
                                    break 'step Some(OrderedRead::Failed);
                                }
                                // a test's stretch of the step, inside the hold that read its range
                                faults::stretch_step(StepKind::Index);
                                // what the step looked at, its live entries and the removals it passed over, which with
                                // its holds' cpu teach its index a key's cost
                                tally.looked(range.len() as u64 + range.removed);
                                tally.read_range(range.len() as u64 + range.removed);
                                // a tablet marked while the step read is read no further and the step's entries let
                                // go, since they may be entries its archives no longer hold (Resolved #438)
                                if index.is_pending(tablet) {
                                    break 'step Some(OrderedRead::Pending);
                                }
                                // the removals the step passed over are the page's work as its entries are, so a
                                // range of nothing but removals ends at the page's work (Resolved #438)
                                page.work = page.work.saturating_add(range.removed.saturating_mul(ORDERED_REMOVAL_WORK));
                                // the index's pages the step read off its device, counted as the page's work and
                                // paced after it
                                let read_bytes = range.page_reads * INDEX_PAGE_BYTES;
                                page.work = page.work.saturating_add(read_bytes);
                                page.from_archives = page.from_archives.saturating_add(read_bytes);
                                if read_bytes > 0 {
                                    if let Some(pace) = pace.as_mut() {
                                        if !pace.take(read_bytes).await {
                                            break 'step Some(OrderedRead::Stopped(ScanEnded::Deadline));
                                        }
                                    }
                                }
                                // a page its devices have held back its bound ends short at what it covered, before
                                // the step's entries, as a scan's walk does (F128, Resolved #444)
                                if covered.is_some() && Self::ordered_paced_out(page, pace.as_ref()) {
                                    break 'step Some(OrderedRead::Stopped(ScanEnded::Deadline));
                                }
                                // a page of whole rows walks the step's partitions after it, each walk's steps on
                                // its loop counted as captures and encode steps
                                if whole_rows {
                                    break 'step None;
                                }
                                0
                            }
                        };
                        // a second's wait for its devices, its index's reads included, ends the page past an entry
                        // (F128, Resolved #444): read once, since nothing the hand-out does moves it
                        let paced_out = Self::ordered_paced_out(page, pace.as_ref());
                        // the step's entries handed out, each counted as the page's work, and each bound the page
                        // has met after one ending it past that entry; its deadline is read at each step's start,
                        // never an entry (item 461)
                        let handed = |chunks: &OrderedChunks, weight: u64| {
                            page.work = page.work.saturating_add(weight);
                            tally.handed(weight);
                            // a bound met after an entry ends the page past it
                            if let Some(ended) = self.ordered_limit(page, chunks) {
                                return Some(OrderedRead::Stopped(ended));
                            }
                            paced_out.then_some(OrderedRead::Stopped(ScanEnded::Deadline))
                        };
                        match hand_out(range, start, chunks, &mut covered, handed) {
                            HandedOut::All => (),
                            // the range's entries past a filled chunk are handed out after it is placed
                            HandedOut::Full(next) => {
                                handing = Some(next);
                                break 'step None;
                            }
                            HandedOut::Stopped(read) => break 'step Some(read),
                        }
                        // read on from just above where the step went, or the range is done
                        match Self::read_on(range, &mut covered, &mut from) {
                            true => None,
                            false => Some(OrderedRead::Done),
                        }
                    }
                });
                StepPolls::new(step, |time| count_index_step(&mut held, &tally, time, &step_at, &index)).await
            };
            if let Some(read) = ended {
                break 'steps read;
            }
            if whole_rows {
                // the step's partitions walked at once, named in the index's order from its first entry not
                // yet covered, their rows through the page's row spec in that order, and as many walks as
                // their own bounds take
                // ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
                let mut next = 0usize;
                while next < range.len() {
                    let named = Arc::new(NamedKeys::new((next..range.len()).map(|at| range.id(at))));
                    let left = covered.as_ref().map(|_| tablet_range(tablet).0);
                    self.cut_through = None;
                    match self.walk_span(tablet, Within::Named(named.clone()), page, left).await {
                        // every partition it names read: the step is covered to its last entry
                        Ok(WalkedTablet::Done) => {
                            next = range.len();
                            covered = Some(range.key(next - 1).to_vec());
                        }
                        // left at the last it covered, in the index's order: the step is covered to there, and
                        // read on from it while the walk stopped at a bound of its own and none of the page's is
                        // met; anything else ends the page there
                        Ok(WalkedTablet::Left { key, again }) => {
                            let moved = Self::cover_named(range, &named, &mut next, key, &mut covered);
                            let room = self.ordered_bound(page, chunks, deadline).is_none()
                                && !Self::ordered_paced_out(page, pace.as_ref());
                            if !(again && moved && room) {
                                break 'steps OrderedRead::Stopped(self.ordered_end(page, chunks, deadline));
                            }
                            continue;
                        }
                        // refused where an earlier walk of the page left it, or by its first walk alone
                        Ok(WalkedTablet::Stopped { .. } | WalkedTablet::Refused) => break 'steps OrderedRead::Refused,
                        // a chunk shed inside the walk's rows ends the page at the last partition its body holds
                        // whole, which is that partition's entry, never the entry before the walk
                        Err(Stop::Ended(ended)) => {
                            if let Some(through) = self.cut_through.take() {
                                Self::cover_named(range, &named, &mut next, through, &mut covered);
                            }
                            break 'steps OrderedRead::Stopped(ended);
                        }
                        Err(Stop::Refused(refusal)) => break 'steps OrderedRead::Walk(refusal),
                    }
                    // a bound met after a walk ends the page past what it covered
                    if let Some(ended) = self.ordered_bound(page, chunks, deadline) {
                        break 'steps OrderedRead::Stopped(ended);
                    }
                    // and so does a second's wait for its devices, its index's reads and its walks together
                    // (F128, Resolved #444)
                    if Self::ordered_paced_out(page, pace.as_ref()) {
                        break 'steps OrderedRead::Stopped(ScanEnded::Deadline);
                    }
                }
                // read on from just above where the step went, or the range is done
                if !Self::read_on(range, &mut covered, &mut from) {
                    break 'steps OrderedRead::Done;
                }
            }
            // every step offers its core up if anything waits for it, whatever it handed out: a step of
            // removals alone hands out nothing, and its range's reads may all have been cached (Resolved #438)
            self.steps.offer().await;
        };
        // a page of entries' last chunk placed in a step of its own, the core offered up after the step that ended the
        // page, before the page's steps are counted and its position is taken from what its body holds (item 455)
        let outcome = match outcome {
            outcome if whole_rows || chunks.is_empty() || matches!(outcome, OrderedRead::Shed | OrderedRead::Failed) => outcome,
            outcome => {
                self.steps.offer().await;
                let step = std::pin::pin!(self.place_last(outcome, chunks, page, &given_up, &tally));
                StepPolls::new(step, |time| count_index_step(&mut held, &tally, time, &step_at, &index)).await
            }
        };
        // the page's index steps, counted on its shard's loop as its task ends whatever it came to, and whether it was
        // a page of entries, which no walk counts as a page (item 450)
        let counted = self.ordered.get_or_insert_with(Box::default);
        counted.steps.absorb(&held);
        counted.entries = !whole_rows;
        Self::sync_body(page);
        // a page whose entries were let go ends at the last its body holds
        if matches!(outcome, OrderedRead::Shed | OrderedRead::Failed) && !whole_rows {
            covered = chunks.placed_last().map(<[u8]>::to_vec);
        }
        // a page left part way ends by the reason its read says, which the page keeps once no bound of its own
        // is met, as a tablet left for want of room does
        self.full = true;
        match (outcome, covered) {
            // read to its upper bound: the tablet is finished
            (OrderedRead::Done, _) => {
                page.position.clear();
                Ok(TabletRead::Done)
            }
            // stopped part way past an encoding: the page ends there, its position the encoding
            (OrderedRead::Stopped(ended), Some(covered)) => {
                page.position = covered;
                page.ended = ended;
                Ok(TabletRead::Left(tablet_range(tablet).0))
            }
            (OrderedRead::Shed, Some(covered)) => {
                page.position = covered;
                page.ended = ScanEnded::Budget;
                Ok(TabletRead::Left(tablet_range(tablet).0))
            }
            (OrderedRead::Pending | OrderedRead::Refused | OrderedRead::Failed, Some(covered)) => {
                page.position = covered;
                page.ended = ScanEnded::Deadline;
                Ok(TabletRead::Left(tablet_range(tablet).0))
            }
            // a walk refused after the page covered an entry ends it there, by its budget where the budget
            // shed a chunk of its rows and nothing of it was whole (O197)
            (OrderedRead::Walk(refusal), Some(covered)) => {
                page.position = covered;
                page.ended = match refusal.code {
                    ErrorCode::Shedding => ScanEnded::Budget,
                    _ => ScanEnded::Deadline,
                };
                Ok(TabletRead::Left(tablet_range(tablet).0))
            }
            // stopped before it covered anything: ended short, refused for now, or refused as its walk was
            (OrderedRead::Stopped(ended), None) => Err(Stop::Ended(ended)),
            (OrderedRead::Shed, None) => Err(Stop::Refused(WalkRefusal::new(
                ErrorCode::Shedding,
                "the scan budget had no room for an ordered page's first entries",
            ))),
            (OrderedRead::Pending | OrderedRead::Refused, None) => {
                // the walk that refused it named it among the refusals already
                if !page.refusals.iter().any(|refusal| refusal.tablet == tablet) {
                    page.refusals.push(ScanRefusal {
                        tablet,
                        code: ErrorCode::Unavailable,
                    });
                }
                self.refused.push(tablet);
                Ok(TabletRead::Refused)
            }
            (OrderedRead::Failed, None) => Err(Stop::Refused(WalkRefusal::new(
                ErrorCode::Internal,
                "an ordered page could not read its index",
            ))),
            (OrderedRead::Walk(refusal), None) => Err(Stop::Refused(refusal)),
        }
    }

    /// Move an ordered page past where a step of its index went, or say its range is read to its upper bound
    /// ([F166](../../../../docs/src/features/ordered-pages.md))
    ///
    /// Returns whether there is more to read.
    ///
    /// # Arguments
    ///
    /// * `range` - The step's read of the index
    /// * `covered` - The last encoding the page covered, moved to just below where the step stopped
    /// * `from` - Where the next step reads from, moved to where the step stopped
    fn read_on(range: &RangeRead, covered: &mut Option<Vec<u8>>, from: &mut Vec<u8>) -> bool {
        match range.resume() {
            // passed over as far as the step went, and read on from just above it, into the buffers each holds
            Some(resume) => {
                cover_to(covered, &resume[..resume.len() - 1]);
                from.clear();
                from.extend_from_slice(resume);
                true
            }
            None => false,
        }
    }

    /// Place the last chunk of entries an ordered page gathered, in a step of its own after the step that ended
    /// the page, and say what the page came to: shed or failed where the chunk could not be placed
    /// ([F166](../../../../docs/src/features/ordered-pages.md),
    /// [item 450](../../../../docs/src/appendix/resolved/ordered-index-steps-counted.md),
    /// [item 455](../../../../docs/src/appendix/resolved/ordered-chunks-placed-apart.md))
    ///
    /// # Arguments
    ///
    /// * `outcome` - How the page's read of its tablet ended
    /// * `chunks` - The entries gathered and not yet placed
    /// * `page` - The page so far, whose body takes the chunk
    /// * `given_up` - Whether the page's waiter gave it up, so a draw waiting for room stops
    /// * `tally` - What the page's index steps did, which counts the chunk's bytes
    async fn place_last(
        &mut self,
        outcome: OrderedRead,
        chunks: &mut OrderedChunks,
        page: &mut ScanRead,
        given_up: &dyn Fn() -> bool,
        tally: &StepTally,
    ) -> OrderedRead {
        // a page whose entries were let go places none
        if matches!(outcome, OrderedRead::Shed | OrderedRead::Failed) {
            return outcome;
        }
        // the entries gathered last placed, its body's last entry moved to them by the chunks
        let body = page.rows_body.as_mut().expect("an ordered page answers in rows");
        let serialized = |bytes| tally.placed(bytes);
        let outcome = match chunks.place(body, &self.budget, &mut self.steps, given_up, &serialized).await {
            Ok(Ok(())) => outcome,
            Ok(Err(_)) => OrderedRead::Shed,
            Err(error) => {
                event!(Level::WARN, msg = "an ordered page's entries could not be written", error = ?error);
                OrderedRead::Failed
            }
        };
        Self::sync_body(page);
        outcome
    }

    /// Mark the entries of an ordered page's step from the first not yet covered as covered while each
    /// one's partition comes at or before a key in its walk's order, and say whether any was: a walk of
    /// named keys hands its partitions out in their order, so what it covered is a prefix of the step
    /// ([O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// An entry whose partition an earlier entry of the walk named is covered with it. A key the walk
    /// does not name covers nothing.
    ///
    /// # Arguments
    ///
    /// * `range` - The step's entries, in the index's order
    /// * `named` - The walk's keys, the step's partitions from `next` in that order
    /// * `next` - The first entry of the step not yet covered, moved past those covered
    /// * `key` - The last key the walk covered
    /// * `covered` - The last encoding the page covered, set to the last entry covered
    fn cover_named(
        range: &RangeRead,
        named: &NamedKeys,
        next: &mut usize,
        key: u64,
        covered: &mut Option<Vec<u8>>,
    ) -> bool {
        // where the walk left off in its order
        let Some(through) = named.rank(key) else {
            return false;
        };
        // every entry whose partition comes at or before it, in the index's order
        let from = *next;
        while *next < range.len() && named.rank(range.id(*next)).is_some_and(|rank| rank <= through) {
            *next += 1;
        }
        // the last of them is where the page stands
        if *next > from {
            *covered = Some(range.key(*next - 1).to_vec());
        }
        *next > from
    }

    /// Why an ordered page of whole rows ends where a walk left it part way: the bound it met, its bytes or
    /// its work when its next partition did not fit them, or short, its devices having held it back (O197)
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    /// * `chunks` - The entries gathered and not yet placed, none for whole rows
    /// * `deadline` - When the page's time on its shard ends
    fn ordered_end(&self, page: &ScanRead, chunks: &OrderedChunks, deadline: Instant) -> ScanEnded {
        match self.ordered_bound(page, chunks, deadline) {
            Some(ended) => ended,
            None if self.full => page.ended,
            None => ScanEnded::Deadline,
        }
    }

    /// Whether an ordered page has waited a walk's bound for its devices, its index's reads and its walks
    /// of whole rows together, so it ends short at what it covered: each walk of one partition waits less
    /// than its own bound, and only the page sees them all (F128,
    /// [Resolved #444](../../../../docs/src/appendix/resolved/ordered-page-ends-short-when-paced.md))
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far, its walks' waits in it
    /// * `pace` - Its pace through the device its index lies on
    fn ordered_paced_out(page: &ScanRead, pace: Option<&PagePace>) -> bool {
        // its index's reads' waits and its walks' together, against the bound a walk ends short at
        let index = pace.map_or(Duration::ZERO, PagePace::waited);
        page.paced.saturating_add(index) >= PACED_BOUND
    }

    /// The bound an ordered page has met, if it has met one, its entries gathered and not yet placed
    /// counted as handed out
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    /// * `chunks` - The entries gathered and not yet placed
    /// * `deadline` - When the page's time on its shard ends
    fn ordered_bound(&self, page: &ScanRead, chunks: &OrderedChunks, deadline: Instant) -> Option<ScanEnded> {
        // what it counted, then its time
        self.ordered_limit(page, chunks)
            .or_else(|| (Instant::now() >= deadline).then_some(ScanEnded::Deadline))
    }

    /// The bound of what an ordered page counts that it has met, if it has met one: its rows, its answer's bytes or
    /// its work, its entries gathered and not yet placed counted as handed out. Read after every entry a step hands
    /// out, so it reads no clock: the page's deadline is read at every step's start
    /// ([item 461](../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    /// * `chunks` - The entries gathered and not yet placed
    fn ordered_limit(&self, page: &ScanRead, chunks: &OrderedChunks) -> Option<ScanEnded> {
        if page.rows + chunks.len() as u64 >= u64::from(self.ask.rows) {
            return Some(ScanEnded::Rows);
        }
        if page.bytes + chunks.bytes() >= self.ask.answer_bytes {
            return Some(ScanEnded::AnswerBytes);
        }
        (page.work >= self.ask.work).then_some(ScanEnded::Work)
    }

    /// The page's rows and bytes, as its body holds them
    ///
    /// # Arguments
    ///
    /// * `page` - The page
    fn sync_body(page: &mut ScanRead) {
        if let Some(body) = page.rows_body.as_ref() {
            page.bytes = body.len();
            page.rows = body.rows();
        }
    }

    /// Read one walk of a tablet into the page, within what the page has left
    ///
    /// Returns whether the tablet was read to its end, left at a key and whether it could be read on from
    /// there at once, or refused where it stood. A tablet a walk of this page already read part of is never
    /// refused: a later walk that cannot read it leaves it where the last one did.
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `page` - The page so far
    /// * `after` - The last key of the tablet the scan covered, if it covered one
    /// * `resume` - Where the scan stands inside the partition at `after`, if it handed it out part way
    /// * `left` - The key this page's last walk of the tablet left it at, if one did
    ///
    /// # Errors
    ///
    /// Why the page stops here: ended short where it stands if it covered a key, or refused.
    async fn walk_tablet(
        &mut self,
        tablet: u16,
        page: &mut ScanRead,
        after: Option<u64>,
        resume: Option<Vec<u8>>,
        left: Option<u64>,
    ) -> Result<WalkedTablet, Stop> {
        // the tablet's whole range of keys
        let (low, high) = tablet_range(tablet);
        self.walk_span(tablet, Within::Span { low, high, after, resume }, page, left)
            .await
    }

    /// The spec this page's encode steps hold its rows to on the loop: a page answered in rows whose spec
    /// filters or projects, never an aggregate's, an ordered page's or a listing's, whose rows are read as
    /// they always were ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    fn loop_spec(&self, page: &ScanRead) -> Option<ReadSpec> {
        // a page in rows of a table's own rows, read once at its admission
        let rows = self.ask.body == ScanBody::Rows && !self.ask.listing && self.ask.ordered.is_none() && page.aggregate.is_none();
        // and a spec that keeps something less than every row's every field
        self.ask.read.as_ref().filter(|spec| rows && !spec.is_plain()).cloned()
    }

    /// Read one walk of a tablet into the page, within what the page has left: a span of its keys for a
    /// page of its keys, or a step of its index's partitions, named in the index's order, for an ordered
    /// page of whole rows (F166,
    /// [O197](../../../../docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone))
    ///
    /// As [`PageTask::walk_tablet`], whose rules it keeps. A walk of named keys is left at the last of them
    /// it covered, in their order.
    ///
    /// A walk that comes back full ends its page by the bound that sized it, its answer's bytes or its work,
    /// unless the page reads on from it: a page whose rows are held to its spec on the loop from a walk full of
    /// its bytes alone (O188), and a page answered as an aggregate from a walk full of its bytes or cut inside a
    /// partition, since it holds nothing of its answer bound; either is full of its work alone
    /// ([item 479](../../../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md)). A page in
    /// rows cut inside a partition always ends there (F142, item 493). A page that counts its rows alone walks
    /// by its work, so a walk of it that comes back full ends it there
    /// ([O204](../../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)).
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `within` - What the walk reads: a span of the tablet's keys, or keys named in their order
    /// * `page` - The page so far
    /// * `left` - The key this page's last walk of the tablet left it at, if one did
    ///
    /// # Errors
    ///
    /// Why the page stops here: ended short where it stands if it covered a key, or refused.
    async fn walk_span(
        &mut self,
        tablet: u16,
        within: Within,
        page: &mut ScanRead,
        left: Option<u64>,
    ) -> Result<WalkedTablet, Stop> {
        // the walk set up, asked for and its answer taken onto the page, for a test that records a long
        // poll's parts (item 471)
        enter_poll_part(faults::PollPart::Walk);
        // what the page has left of its rows, and of its answer and its work together
        let rows_left = u64::from(self.ask.rows).saturating_sub(page.rows).max(1);
        // the most partitions a walk holds: an aggregate's hands out none, so its walk is bounded by its bytes
        // and runs past a page of rows's bound, its capture still at most a capture's most (O186)
        let most = if page.aggregate.is_some() {
            AGGREGATE_WALK_LIMIT
        } else {
            WALK_MAX_LIMIT
        };
        // the bytes the walk reads: a page that counts its rows alone holds almost nothing of what it walks, so
        // its walk is sized by its work alone; any other's by the fewer of its answer and its work left (O204)
        // and a grouped page's by what its rows could add to its groups too, which its draw then covers (F191)
        let bytes_left = match self.ask.group.is_some() {
            true => self.ask.grouped_walk_bytes(page.bytes, page.work, self.growth),
            false => self.ask.walk_bytes(page.bytes, page.work, self.count_only),
        };
        // and what it draws before it, always the fewer of its answer and its work left, so a count's walk draws
        // no more than it did, and what it holds past that is drawn as it is held (F118, O204)
        let draw = self.ask.read_chunk(page.bytes, page.work);
        // a span from past where the scan stands, or named keys between their least and greatest
        let (low, high, after, resume, keys) = match within {
            Within::Span { low, high, after, resume } => (low, high, after, resume, None),
            Within::Named(named) => {
                let (Some(low), Some(high)) = (named.least(), named.greatest()) else {
                    // a walk of no key reads nothing, and its tablet is read to its end as far as it goes
                    return Ok(WalkedTablet::Done);
                };
                (low, high, None, None, Some(named))
            }
        };
        let ask = WalkAsk {
            table: self.ask.table,
            tablet,
            low,
            high,
            after,
            // truncation cannot happen: the rows left are held to a walk's most
            #[allow(clippy::cast_possible_truncation)]
            limit: rows_left.min(u64::from(most)) as u32,
            max_bytes: bytes_left,
            // a cluster's tablet is read at or past its group's floor or barrier, which the copy
            // reached at the page's admission and the walk judges again at its capture (F152)
            at_least: self.need_of(tablet),
            class: WalkClass::Scan,
            plan: true,
            // a client's scan reads whole records, and a bucket's listing its rows' fields records,
            // never an inline object's bytes (F155, F158)
            fields: self.ask.listing,
            // a count of every row counts its resident partitions at their capture, copying none
            // ([O184](../../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
            counts: self.count_only,
            // and its reads at the page's level, which only Bulk's give way at their device (F175)
            latency: self.ask.latency,
        };
        // a page that covered a key ends short on whatever stops it, and one that covered none
        // is refused by it; an ordered page's progress is its position, the last walk it left (F166)
        let covered = page.reached.is_some() || !page.partitions.is_empty() || left.is_some();
        let stop = |refusal: WalkRefusal, short: ScanEnded| {
            if covered {
                Stop::Ended(short)
            } else {
                Stop::Refused(refusal)
            }
        };
        // the records the page kept of the keys this walk has passed are let go, its tablet's before where
        // it starts among them (O191)
        let start = match (after, resume.is_some()) {
            (Some(after), false) => after.saturating_add(1).max(low),
            (Some(after), true) => after,
            (None, _) => low,
        };
        let passed = self.store.borrow_mut().forget_before(start);
        self.kept_dropped.set(self.kept_dropped.get() + passed);
        // the tablet's draw: the page's own first, then what room the budget has at once, then, with
        // what the page kept let go (O191), what it has after a while off the loop, a page its waiter
        // gave up waiting for none
        let permit = match self.permit.take() {
            Some(mut permit) if permit.bytes() >= draw => {
                permit.shrink_to(draw);
                permit
            }
            // at the page's level, behind draws at its level or above alone (F178)
            _ => match self.budget.try_draw(self.ask.latency, draw) {
                Some(permit) => permit,
                None => {
                    Self::forget_kept(&self.store, &self.kept_dropped);
                    let watch = self.progress.clone();
                    let given_up = || watch.as_deref().is_some_and(PageWatch::is_abandoned);
                    match self.budget.draw_until(self.ask.latency, draw, DRAW_WAIT, given_up).await {
                        Ok(permit) => permit,
                        Err(shed) => {
                            return Err(stop(super::walk::scan_refusal(shed, None), ScanEnded::Budget));
                        }
                    }
                }
            },
        };
        // a walk of a span is handed its tablet's kept records and the keys the page keeps of the rest, so
        // its waves may read on into those tablets; a walk of named keys reads nothing on (O191)
        let kept = keys.is_none().then(|| {
            let mut store = self.store.borrow_mut();
            let own = store.split_tablet(tablet);
            WalkKept {
                own,
                elsewhere: store.keys(),
                elsewhere_bytes: store.bytes(),
                dropped: self.kept_dropped.replace(0),
            }
        });
        // the page's tablets, which the walk's read ahead of its map runs on through and past which it
        // reads nothing, shared rather than copied (O181)
        let read = &self.read;
        let then = self.then.get_or_insert_with(|| Arc::from(read.as_slice())).clone();
        // a tablet's first walk offers its capture step the page's tablets after it, to take ahead of
        // their walks (O174)
        let first = ask.after.is_none() && resume.is_none() && keys.is_none() && left.is_none();
        let ahead = first.then(|| self.ahead_of(tablet)).flatten();
        // asked of this loop as a walk's page of the tablet alone, a scan's, admitted with this one
        let (reply, answer) = kanal::bounded(1);
        let call = WalkCall {
            ask,
            routed: true,
            reply,
            permit: Some(permit),
            progress: self.progress.clone(),
            paged: true,
            resume,
            keys,
            then: Some(then),
            page: Some(self.id),
            ahead,
            // a page in rows that filters or projects has its rows held to its spec on the loop (O188)
            spec: self.loop_spec(page),
            // and what the page keeps for it (O191)
            kept,
        };
        if self.loop_tx.send(ServerMsg::Walk(Box::new(call))).await.is_err() {
            return Err(stop(
                WalkRefusal::new(ErrorCode::Unavailable, "the shard's loop is gone"),
                ScanEnded::Deadline,
            ));
        }
        // nothing races this receive: the page's waiter gives it up through its watch, which
        // ends the tablet's page where it waits
        let mut read = match answer.as_async().recv().await {
            Ok(read) => read,
            Err(_) => {
                return Err(stop(
                    WalkRefusal::new(ErrorCode::Unavailable, "the tablet's page was not answered"),
                    ScanEnded::Deadline,
                ));
            }
        };
        // what the walk leaves the page to keep, taken out first, before anything ends the walk: a refused
        // walk leaves nothing, and one whose tablet moved has it dropped below (O191)
        let returned = read.as_mut().ok().map(|read| std::mem::take(&mut read.store));
        // a tablet moved into another group while the page read is refused where it stands: its floor,
        // barrier and boundary were its old group's (Resolved #407)
        let moved = match (&read, self.group_of(tablet)) {
            (Ok(read), Some(judged)) => read.group != Some(judged),
            _ => false,
        };
        if moved {
            // a tablet this page read part of ends the page where its last walk left it
            if let Some(key) = left {
                return Ok(WalkedTablet::Stopped { key });
            }
            page.refusals.push(ScanRefusal {
                tablet,
                code: ErrorCode::Unavailable,
            });
            self.refused.push(tablet);
            return Ok(WalkedTablet::Refused);
        }
        // kept by the page for the walks of their tablets (O191)
        if let Some(returned) = returned {
            let twice = self.store.borrow_mut().merge(returned);
            self.kept_dropped.set(self.kept_dropped.get() + twice);
        }
        match read {
            Ok(read) => {
                // a tablet left because the page had no room for its next partition, or inside
                // one it cut, ended the page at its bytes whichever of them were the fewer (F142)
                let aggregate = page.aggregate.is_some();
                if read.full {
                    let answer_left = self.ask.answer_bytes.saturating_sub(page.bytes);
                    let work_left = self.ask.work.saturating_sub(page.work);
                    // whether the page's work sized the walk: an aggregate's answer holds nothing, so its walk was
                    // sized by its work wherever that was no more than the bytes the walk was asked, its answer
                    // bound (item 479), or always for a page that counts its rows alone, whose walk is sized by
                    // its work alone ([O204](../../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer))
                    let by_work = if aggregate {
                        work_left <= bytes_left
                    } else {
                        work_left < answer_left
                    };
                    // a page whose rows are held to its spec on the loop counts a row dropped or projected
                    // there against its walk's bytes as its whole row, so a walk can come back full of rows
                    // that put almost nothing in its answer: such a page is full of its work alone, and reads
                    // on otherwise, its own bounds judging its answer after every walk
                    // ([O188](../../../../docs/src/appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C)
                    let held = self.loop_spec(page).is_some();
                    // a page answered as an aggregate holds nothing of its answer bound, so it is full of its work
                    // alone, and reads on otherwise, inside a partition it cut too
                    // ([item 479](../../../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md))
                    let reads_on = held || aggregate;
                    // a page in rows cut inside a partition ends there, held to its spec or not, by the bound
                    // that sized its walk (F142,
                    // [item 493](../../../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md))
                    let cut = !read.position.is_empty() && !aggregate;
                    if by_work || !reads_on || cut {
                        page.ended = if by_work {
                            ScanEnded::Work
                        } else {
                            ScanEnded::AnswerBytes
                        };
                        self.full = true;
                    }
                }
                // whether it could be read on from where it stopped, judged before its partitions are taken: a
                // page held to its spec on the loop reads on past a walk full of its bytes alone (O188), and an
                // aggregate's past one full of them or cut inside a partition (item 479)
                let again = match (read.full && !self.full, aggregate) {
                    (true, true) => read.can_read_on_inside(),
                    (true, false) => read.can_read_on_held(),
                    (false, _) => read.can_read_on(),
                };
                // read to its end, or left at a key
                Ok(match self.take(page, read).await? {
                    None => WalkedTablet::Done,
                    Some(key) => WalkedTablet::Left { key, again },
                })
            }
            // a tablet whose copy cannot be read now is refused alone, and the page goes on
            Err(refusal)
                if matches!(
                    refusal.code,
                    ErrorCode::StaleTopology | ErrorCode::Quarantined | ErrorCode::Unavailable
                ) =>
            {
                // a tablet this page read part of ends the page where its last walk left it
                if let Some(key) = left {
                    return Ok(WalkedTablet::Stopped { key });
                }
                page.refusals.push(ScanRefusal {
                    tablet,
                    code: refusal.code,
                });
                // tablets are read in ascending order, so this keeps them so
                self.refused.push(tablet);
                Ok(WalkedTablet::Refused)
            }
            // the scan budget or the scan class had no room for it
            Err(refusal) if refusal.code == ErrorCode::Shedding => Err(stop(refusal, ScanEnded::Budget)),
            // anything else is the tablet's own: the page ends before it, and the next meets it first
            Err(refusal) => Err(stop(refusal, ScanEnded::Deadline)),
        }
    }

    /// The spec the page's admission read, which a page answered in rows or as an aggregate always holds
    /// ([O176](../../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    ///
    /// # Arguments
    ///
    /// * `ask` - The page's ask, which carries it
    ///
    /// # Errors
    ///
    /// A page that reached its task holding none, refused by name, though admission never lets one by.
    fn read_spec(ask: &ScanAsk) -> Result<&ReadSpec, Stop> {
        // admission read it before the page took its place
        ask.read.as_ref().ok_or_else(|| {
            Stop::Refused(WalkRefusal::new(
                ErrorCode::Internal,
                "a page answered in rows or as an aggregate reached its task with no spec read",
            ))
        })
    }

    /// Take a tablet's page into the page: its partitions, or their rows written into the page's
    /// answer, what it read and what it drew
    ///
    /// Returns the key the tablet was left at, or none once it was read to its end.
    ///
    /// # Arguments
    ///
    /// * `page` - The page so far
    /// * `read` - The tablet's page
    ///
    /// # Errors
    ///
    /// A page answered in rows whose rows could not be written is refused: none of it was handed
    /// out, so its scan asks it again from where it stood.
    async fn take(&mut self, page: &mut ScanRead, mut read: WalkPage) -> Result<Option<u64>, Stop> {
        // only a page that counts its rows alone asks a walk that counts partitions by their rows, and nothing
        // but its aggregate folds them (O231)
        if read.counted.partitions > 0 && page.aggregate.is_none() {
            return Err(Stop::Refused(WalkRefusal::new(
                ErrorCode::Internal,
                "a page answered in rows or partitions was handed partitions counted by their rows alone",
            )));
        }
        page.tablets_read += 1;
        page.work = page.work.saturating_add(read.bytes).saturating_add(read.passed);
        // its waits for its device, which an ordered page sums across its walks (Resolved #444)
        page.paced = page.paced.saturating_add(read.paced);
        page.from_memory = page.from_memory.saturating_add(read.from_memory);
        page.from_archives = page.from_archives.saturating_add(read.from_archives);
        // where the tablet's page stopped inside a partition is where the page did
        page.position = std::mem::take(&mut read.position);
        if let Some(aggregate) = page.aggregate.as_mut() {
            // as an aggregate: each row held to the scan's filter, counted and folded into each term, in
            // the scan queue a step at a time; nothing is handed out, and the partitions and what they
            // drew are let go with the tablet's page, here (F156), the spec the one its admission read
            // (O176)
            let spec = Self::read_spec(&self.ask)?;
            let held = aggregate.group_bytes();
            let folded = D::scan_aggregate(self.table, spec, &read.partitions, aggregate, &mut self.steps).await;
            // and the partitions its walk counted by their rows alone, as their partitions would have been (O231)
            let folded = folded.and_then(|()| aggregate.fold_counted(read.counted));
            if let Err(error) = folded {
                // nothing of a page whose fold failed is answered: its scan asks it again from where it stood
                return Err(Stop::Refused(WalkRefusal::new(
                    ErrorCode::Internal,
                    format!("the page's aggregate could not be folded: {error:?}"),
                )));
            }
            page.rows = aggregate.rows();
            if aggregate.is_grouped() {
                // what its groups hold is what its answer's bound counts, and what it keeps drawn (F191)
                page.bytes = aggregate.group_bytes();
                let grew = page.bytes - held;
                self.keep_draws(page, &mut read.drawn, grew);
            }
            return Ok(read.next);
        }
        if let Some(body) = page.rows_body.as_mut() {
            // answered in rows: each row held to the scan's filter and built as its projection,
            // in the scan queue a chunk a step, and the partitions they came from let go (F143)
            // a chunk's draw that has to wait for room lets go of what the page kept first, so a page never
            // holds what it read on while it waits (O191)
            let watch = self.progress.clone();
            let (store, dropped) = (&self.store, &self.kept_dropped);
            let given_up = move || {
                Self::forget_kept(store, dropped);
                watch.as_deref().is_some_and(PageWatch::is_abandoned)
            };
            let open = !page.position.is_empty();
            // a listing's entries, or a table's rows, written into the same body (F158)
            let wrote = if self.ask.listing {
                D::scan_listing(self.table, &read.partitions, open, body, &self.budget, &mut self.steps, &given_up)
                    .await
            } else {
                // the spec the page's admission read, never read again for a walk (O176)
                let spec = Self::read_spec(&self.ask)?;
                D::scan_rows(
                    self.table,
                    spec,
                    &read.partitions,
                    open,
                    body,
                    &self.budget,
                    &mut self.steps,
                    &given_up,
                )
                .await
            };
            match wrote {
                Ok(Ok(())) => {}
                // a chunk the budget shed: the body back to the last partition it holds whole, and
                // the page ends short there by its budget, its walk's own position not handed out;
                // refused only if it covered nothing, so its scan asks it again from where it stood
                // ([item 389](../../../../docs/src/appendix/resolved/rows-page-shed-answers-what-it-covered.md))
                Ok(Err(shed)) => {
                    let through = body.cut_to_whole();
                    // which entry an ordered page of whole rows covered last, its body in its index's order (O197)
                    self.cut_through = through;
                    page.position.clear();
                    page.bytes = body.len();
                    page.rows = body.rows();
                    page.reached = page.reached.max(through);
                    if page.reached.is_none() {
                        return Err(Stop::Refused(super::walk::scan_refusal(shed, None)));
                    }
                    return Err(Stop::Ended(ScanEnded::Budget));
                }
                Err(error) => {
                    return Err(Stop::Refused(WalkRefusal::new(
                        ErrorCode::Internal,
                        format!("the page's rows could not be written: {error:?}"),
                    )))
                }
            }
            page.bytes = body.len();
            page.rows = body.rows();
            // the partitions and what they drew go with the tablet's page, here, as the release's part of
            // a long poll a test records (item 471)
            enter_poll_part(faults::PollPart::Release);
            let next = read.next;
            drop(read);
            // and back to the walk's part (item 471)
            enter_poll_part(faults::PollPart::Walk);
            return Ok(next);
        }
        page.bytes = page.bytes.saturating_add(read.bytes);
        page.rows = page
            .rows
            .saturating_add(read.partitions.iter().map(|partition| u64::from(partition.rows)).sum());
        // what the tablet's page drew past what it came to hold goes back before the next draws
        let mut keep = read.held_bytes.max(read.bytes);
        for permit in &mut read.drawn {
            permit.shrink_to(keep);
            keep -= permit.bytes();
        }
        read.drawn.retain(|permit| permit.bytes() > 0);
        page.drawn.append(&mut read.drawn);
        page.partitions.append(&mut read.partitions);
        Ok(read.next)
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
    /// Take a page of a scan: route it, admit it, and hand its tablets to a task
    ///
    /// # Arguments
    ///
    /// * `call` - The page and where its answer goes
    #[instrument(name = "Shard::handle_scan", skip_all)]
    pub(super) fn handle_scan(&mut self, call: ScanCall) {
        let reply = call.reply.clone();
        if let Err(refusal) = self.start_scan(call) {
            self.walks.count_refusal(WalkClass::Scan, &refusal);
            let _ = reply.try_send(Err(refusal));
        }
        // a place the page gave back or never took goes to the page waiting for one that the share ranks
        // first ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
        self.place_next();
    }

    /// Route and admit a scan's page, handing its tablets to a task in the scan queue
    ///
    /// Returns a refusal to answer the page with; a page routed elsewhere or being read answers
    /// on its own.
    ///
    /// # Arguments
    ///
    /// * `call` - The page and where its answer goes
    fn start_scan(&mut self, mut call: ScanCall) -> Result<(), WalkRefusal> {
        // a cluster's page back from its wait given up answers nobody, counted as given up, and one its
        // draw was shed for is refused here, counted as any refusal (Resolved #405, #407)
        if let Some(waited) = call.waited.as_mut() {
            if waited.abandoned {
                self.walks.count_abandoned(WalkClass::Scan);
                return Ok(());
            }
            if let Some(refusal) = waited.refusal.take() {
                return Err(refusal);
            }
        }
        // a page taken from the queue gives the place held for it back here, and takes it again where a
        // page takes its place, nothing on this loop running between; one given up or shed while its
        // draw was drawn again, or one that has to wait on its floors first, leaves it for the next page
        // waiting, which `handle_scan` places, and comes back as any page does
        // ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
        // its level's places alone, which a page takes and gives back at its own level (F178)
        let latency = call.ask.latency;
        let placed = match call.placed.take() {
            None => false,
            Some(mut placed) => {
                let places = self.walks.level_mut(latency);
                places.placing = places.placing.saturating_sub(1);
                places.shares.release(&call.principal, call.scan);
                if placed.abandoned {
                    self.walks.count_abandoned(WalkClass::Scan);
                    return Ok(());
                }
                if let Some(refusal) = placed.refusal.take() {
                    return Err(refusal);
                }
                true
            }
        };
        // a node that answers no scan says so by name, before anything is drawn or read (F116)
        if !self.walks.scans_enabled() {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                "this node answers no scan's pages: its scans.enabled is false",
            ));
        }
        // the table, as this schema names it, and a page a node reads
        let table = D::table_of_id(call.ask.table).ok_or_else(|| {
            WalkRefusal::new(
                ErrorCode::UnknownOperation,
                format!("this schema has no table with the identity {}", call.ask.table),
            )
        })?;
        if let Some(why) = call.ask.refusal() {
            return Err(WalkRefusal::new(ErrorCode::InvalidRequest, why));
        }
        // an ordered page reads its table's order index on this executor (F166)
        let order = match call.ask.ordered.is_some() {
            false => None,
            true => Some(self.tables.order_index(table).ok_or_else(|| {
                WalkRefusal::new(
                    ErrorCode::InvalidRequest,
                    "an ordered page reads a table that declares an order",
                )
            })?),
        };
        // a listing reads a bucket's object table alone, and its rows by their fields: no spec of it is
        // read, and no other table is listed (F158)
        if call.ask.listing && !lists::<D>(table) {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                "a listing reads a bucket's object table alone",
            ));
        }
        // an ordered page's rows are every row of its range, and no client asks a null test of them (F196)
        if call.ask.ordered.is_some() && NullTests::carried(&call.ask.spec) {
            return Err(WalkRefusal::new(
                ErrorCode::InvalidRequest,
                "an ordered page asks no field whether it has a value",
            ));
        }
        // the spec is its table's filter and projection, read once by the page's first admission and
        // carried with it from there, through its route, its wait and its task (O176)
        if call.ask.read.is_none() && !call.ask.spec.is_empty() && !call.ask.listing {
            let read = D::read_scan_spec(table, &call.ask.spec)
                .map_err(|why| WalkRefusal::new(ErrorCode::InvalidRequest, why))?;
            call.ask.read = Some(read);
        }
        // only a scan that keeps every row and every field is answered in partitions (F143)
        let plain = match call.ask.listing {
            true => None,
            false => call.ask.read.as_ref().map(ReadSpec::is_plain),
        };
        match (call.ask.body, plain) {
            // a listing names no spec, and is answered in its entries (F158), as is an ordered page that
            // asks for no whole rows (F166)
            (ScanBody::Rows, None) if call.ask.listing || call.ask.ordered.is_some() => {}
            (ScanBody::Rows, None) => {
                return Err(WalkRefusal::new(
                    ErrorCode::InvalidRequest,
                    "a scan answered in rows names no filter and projection",
                ));
            }
            (ScanBody::Partitions, Some(false)) => {
                return Err(WalkRefusal::new(
                    ErrorCode::InvalidRequest,
                    "a scan with a filter or a projection cannot be answered in partitions",
                ));
            }
            // an aggregate's page holds its rows to a filter and folds them, so it names a spec and no
            // projection, and each term a field its table aggregates (F156)
            (ScanBody::Aggregate, None) => {
                return Err(WalkRefusal::new(
                    ErrorCode::InvalidRequest,
                    "an aggregate's page names no filter and projection",
                ));
            }
            (ScanBody::Aggregate, Some(_)) => {
                let projects = call.ask.read.as_ref().is_some_and(ReadSpec::is_projected);
                if projects {
                    return Err(WalkRefusal::new(
                        ErrorCode::InvalidRequest,
                        "an aggregate's page names a projection, which it never answers with",
                    ));
                }
                if let Some(why) = unaggregated::<D>(table, &call.ask.terms) {
                    return Err(WalkRefusal::new(ErrorCode::InvalidRequest, why));
                }
                // and each group's field one whose values are keys (F191)
                let refused = call.ask.group.as_ref().and_then(|group| group.refusal(D::group_table(table).fields));
                if let Some(why) = refused {
                    return Err(WalkRefusal::new(ErrorCode::InvalidRequest, why));
                }
            }
            _ => {}
        }
        // an aggregate of a scan that keeps every row and asks no term counts its rows alone (F156)
        let count_only = call.ask.body == ScanBody::Aggregate
            && plain == Some(true)
            && call.ask.terms.is_empty()
            && call.ask.group.is_none();
        // the most a byte of a grouped page's rows could add to its groups: a row's strings at most twice, and what
        // a row of the least size could add besides (F191)
        let growth = call.ask.group.as_ref().map_or(1, |group| {
            let row = (D::group_table(table).row_bytes as u64).max(1);
            2 + group.most_a_row(call.ask.terms.len()).div_ceil(row)
        });
        // each tablet's host on this node: this executor's are read, the rest refused by name
        // the page belongs to the executor hosting the lowest of its tablets this node holds
        let lowest = call
            .ask
            .tablets
            .iter()
            .find_map(|tablet| self.walk_host(tablet).ok());
        if let Some(host) = lowest.filter(|host| *host != self.shard_id && !call.routed) {
            return self.route_scan(host, call);
        }
        let mut mine = Vec::new();
        let mut refusals = Vec::new();
        for tablet in call.ask.tablets.iter() {
            match self.walk_host(tablet) {
                Ok(host) if host == self.shard_id => mine.push(tablet),
                Ok(_) => refusals.push(ScanRefusal {
                    tablet,
                    code: ErrorCode::HostedElsewhere,
                }),
                // a tablet this node holds no copy of
                Err(refusal) => refusals.push(ScanRefusal {
                    tablet,
                    code: refusal.code,
                }),
            }
        }
        // a tablet whose order index entries are being made again from its archives is refused for now: its
        // entries may not name what its archives hold until they are (F165, F166)
        if let Some(index) = &order {
            mine.retain(|tablet| {
                let pending = index.is_pending(*tablet);
                if pending {
                    refusals.push(ScanRefusal {
                        tablet: *tablet,
                        code: ErrorCode::Unavailable,
                    });
                }
                !pending
            });
            refusals.sort_by_key(|refusal| refusal.tablet);
        }
        // a cluster's page reads voters' copies alone, every group of it at or past its floor and,
        // at `Quorum`, past a barrier a group, each tablet's copy judged before an empty one is
        // called finished; what has to be waited for is, off the loop, before the page takes a place
        // ([F152](../../../../docs/src/features/cluster-scan-pages.md))
        let (copies, groups, judged) = match self.replication.is_some() {
            false => (Vec::new(), Vec::new(), None),
            true => match self.page_copies(&call, table, &mut mine, &mut refusals) {
                PageCopies::Ready {
                    copies,
                    groups,
                    not_voter,
                    floors_refused,
                } => {
                    // refusals among admission's, in tablet order, as the answer's map reads them
                    refusals.sort_by_key(|refusal| refusal.tablet);
                    (copies, groups, Some((not_voter, floors_refused)))
                }
                PageCopies::Wait {
                    waits,
                    failed,
                    floors_refused,
                } => return self.wait_for_copies(call, waits, failed, floors_refused),
            },
        };
        // a shard reads a few scan pages at once (F116), and holds those past them waiting on it for a
        // place, each taking a freed place in the order the share ranks them, so no place idles while a
        // page waits for one (O198); ~~it shed the rest, and a freed place was held for the principal
        // (F148) or the scan (item 446) shed longest ago until it asked again~~. A page placed from the
        // queue takes the place held for it, and one finding a place free with nothing queued takes it; each level's
        // places and queue its own, so a page never waits behind a lower level's (F178)
        if !placed
            && (self.walks.full(WalkClass::Scan, latency).is_some() || !self.walks.level(latency).place_queue.is_empty())
        {
            return self.queue_scan(call);
        }
        self.walks.level_mut(latency).shares.take(&call.principal, call.scan);
        // what its copies' judgment refused, counted once it is admitted, and what the page waited for,
        // the groups its first judgment refused at once among them (Resolved #407); never for a judgment
        // of a page that was queued after it (O198)
        if let Some((not_voter, floors_refused)) = judged {
            self.walks.client.not_voter += not_voter;
            self.walks.client.floors_refused += floors_refused;
        }
        if let Some(waited) = &call.waited {
            let figures = &mut self.walks.client;
            figures.floors_refused += waited.floors_refused;
            figures.barriers += waited.waits.barriers;
            figures.barrier_hops += waited.waits.barrier_hops;
            figures.barriers_failed += waited.barriers_failed;
            figures.barrier_us += waited.waits.barrier_ns / 1_000;
            figures.floor_waits += waited.floor_waits;
            figures.floor_waits_given_up += waited.floors_given_up;
            figures.floor_wait_us += waited.waits.apply_ns / 1_000;
        }
        // a tablet that holds nothing is finished here, by its table's counts, and read by no page
        let read: Vec<u16> = mine
            .iter()
            .copied()
            .filter(|tablet| self.tables.tablet_holds(table, *tablet))
            .collect();
        // a page that waited still ends its deadline from its first admission (Resolved #407), and one
        // placed from the queue from its place, however long it waited there (O198)
        let admitted = match placed {
            true => Instant::now(),
            false => call.waited.as_ref().and_then(|waited| waited.began).unwrap_or_else(Instant::now),
        };
        let task = PageTask::<D> {
            ask: call.ask,
            mine,
            read,
            // shared with its walks once the first is asked, off the loop (O181)
            then: None,
            refusals,
            loop_tx: self.shard_local_tx.clone(),
            budget: self.scans.budget.clone(),
            permit: call.permit,
            progress: call.progress.clone(),
            admitted,
            full: false,
            table,
            // its poll ended by its steps' own clock past the budget, as its walks' are (O224)
            steps: Steps::scan(self.scans.poll_budget),
            refused: Vec::new(),
            copies,
            groups,
            count_only,
            growth,
            short: false,
            order,
            cut_through: None,
            // where its index's steps run, which a long one names (item 450)
            shard: self.shard_id,
            cpu: self.walks.cpu(),
            ordered: None,
            // its own number, which its walks name it by (O174)
            id: self.walks.page_number(),
            // nothing kept before its first walk (O191)
            store: RefCell::new(KeptRecords::default()),
            kept_dropped: Cell::new(0),
        };
        // the page is one of its class from here until its task posts what it came to
        let loop_tx = self.shard_local_tx.clone();
        let page = task.id;
        let (reply, watch) = (call.reply, call.progress);
        let (principal, scan) = (call.principal.clone(), call.scan);
        // its reads at its page's level's I/O priority, though it runs in the scan queue whatever its level (F176)
        let level = task.ask.latency;
        let spawned = glommio::spawn_local_into(
            crate::server::level_queues::at_level(level, async move {
                // the task's own cpu read across its polls alone, its waits for its walks never
                // counted as its work (F157), its polls by the wall (item 375), its own cpu too unless
                // a test asked for its thread's clock (O212), and what an ordered page counted of
                // itself (item 450)
                let ((outcome, ordered, kept_dropped), holds) = PolledCpu::of(faults::PolledKind::Task, Box::pin(task.run())).await;
                let _ = loop_tx
                    .send(ServerMsg::Scanned(Box::new(Scanned {
                        reply,
                        outcome,
                        watch,
                        principal,
                        scan,
                        latency: level,
                        holds,
                        ordered,
                        page,
                        kept_dropped,
                    })))
                    .await;
            }),
            self.scan_priority,
        );
        match spawned {
            Ok(task) => {
                self.walks.level_mut(latency).pages += 1;
                task.detach();
                Ok(())
            }
            // never begun: its principal's place, and its scan's, go back as they were taken, at its level
            Err(error) => {
                self.walks.level_mut(latency).shares.release(&call.principal, call.scan);
                Err(WalkRefusal::new(
                    ErrorCode::Internal,
                    format!("the page's reads could not be started: {error}"),
                ))
            }
        }
    }

    /// Judge a cluster's page's copies on its host's loop, group by group
    ///
    /// Every tablet of `mine` is judged, an empty one too, so none is called finished on a copy that
    /// could not be read: no group here, a copy starting, down, installing or quarantined, or one that
    /// is not a voter, by its map or its applied membership, refuses its tablets by name, which leave
    /// `mine` for `refusals`. Then each group's floor, and at `Quorum` its barrier: a group whose copy
    /// has applied its floor is read now; one behind it, or at `Quorum` naming no floor, is waited on
    /// first, off the loop, unless its copy takes no entries or its log is far short of the floor, which
    /// refuse it at once. A page that waited is judged again by what its waits came to, and never waits
    /// twice ([F152](../../../../docs/src/features/cluster-scan-pages.md)).
    ///
    /// # Arguments
    ///
    /// * `call` - The page, and what it waited for if it has
    /// * `table` - The table, as this schema names it
    /// * `mine` - The tablets of the page this executor hosts, ascending, left holding those kept
    /// * `refusals` - The tablets the page refuses, which those refused here join
    fn page_copies(
        &self,
        call: &ScanCall,
        table: D::TableNames,
        mine: &mut Vec<u16>,
        refusals: &mut Vec<ScanRefusal>,
    ) -> PageCopies<D> {
        let ask = &call.ask;
        let Some(replication) = self.replication.as_ref() else {
            // a standalone node has no groups, and reads its one copy whatever a page asks
            return PageCopies::Ready {
                copies: Vec::new(),
                groups: Vec::new(),
                not_voter: 0,
                floors_refused: 0,
            };
        };
        let node = self
            .local
            .as_ref()
            .map_or(NodeId(Uuid::nil()), |local| local.borrow().node);
        // the page's level, its table's committed policy where it names none, resolved here as a
        // get's is (Q38)
        let level = ask.level.unwrap_or_else(|| self.policy_level(table));
        // each group's copy judged once, whichever of its tablets asks first
        let mut judged: BTreeMap<GroupId, Result<GroupCopy<D>, (ErrorCode, bool)>> = BTreeMap::new();
        let mut kept: Vec<(u16, GroupId)> = Vec::with_capacity(mine.len());
        let mut not_voter = 0;
        for tablet in mine.drain(..) {
            // the group serving the tablet on this shard, or none yet
            let Some(group) = replication.tablets.get(&(ask.table, tablet)).copied() else {
                refusals.push(ScanRefusal {
                    tablet,
                    code: ErrorCode::Unavailable,
                });
                continue;
            };
            // a page names at most as many groups as an answer carries; the rest are asked again
            if !judged.contains_key(&group) && judged.len() >= SCAN_MAX_FLOORS {
                refusals.push(ScanRefusal {
                    tablet,
                    code: ErrorCode::Unavailable,
                });
                continue;
            }
            let copy = judged
                .entry(group)
                .or_insert_with(|| judge_group(replication, group, node));
            match copy {
                Ok(_) => kept.push((tablet, group)),
                Err((code, voter)) => {
                    not_voter += u64::from(*voter);
                    refusals.push(ScanRefusal { tablet, code: *code });
                }
            }
        }
        // each group a copy here may serve: what it waits for, or the index it is read at or past
        let mut waits = Vec::new();
        let mut needs: BTreeMap<GroupId, u64> = BTreeMap::new();
        let mut failed: BTreeSet<GroupId> = BTreeSet::new();
        let mut floors_refused = 0;
        for (group, copy) in &judged {
            let Ok(copy) = copy else { continue };
            let floor = ask.floor_of(*group);
            match &call.waited {
                // waited already: by what the waits came to, and never again
                Some(waited) => {
                    if waited.failed.contains(group) {
                        failed.insert(*group);
                        continue;
                    }
                    let need = waited.needs.get(group).copied();
                    // a group at `Quorum` with no floor that took no barrier, as one a tablet moved
                    // into during the wait, is asked again rather than read without one
                    if level == ReadLevel::Quorum && floor.is_none() && need.is_none() {
                        failed.insert(*group);
                        continue;
                    }
                    let need = need.unwrap_or(0).max(floor.unwrap_or(0));
                    // a copy that went back under its need while the page waited, as a restart does
                    if copy.applied < need {
                        failed.insert(*group);
                        continue;
                    }
                    needs.insert(*group, need);
                }
                None => match (level, floor) {
                    // at `Quorum` a group the page names no floor for takes the group's barrier, up
                    // to as many as a scan's own page asks; one past them is refused and asked again
                    (ReadLevel::Quorum, None) => {
                        if waits.iter().filter(|wait: &&GroupWait<D>| wait.barrier).count() < MAX_PAGE_BARRIERS {
                            waits.push(copy.wait(*group, 0, true));
                        } else {
                            failed.insert(*group);
                        }
                    }
                    // a copy behind a floor is waited on briefly, unless it cannot reach it soon
                    (_, Some(floor)) if copy.applied < floor => {
                        if copy.frozen || floor > copy.heard.saturating_add(FLOOR_LOG_SLACK) {
                            event!(
                                Level::DEBUG,
                                msg = "a scan's page refused a group whose copy cannot reach its floor soon",
                                %group,
                                applied = copy.applied,
                                last_log = copy.last_log,
                                heard = copy.heard,
                                floor,
                                frozen = copy.frozen,
                            );
                            floors_refused += 1;
                            failed.insert(*group);
                        } else {
                            waits.push(copy.wait(*group, floor, false));
                        }
                    }
                    // at or past its floor, or naming none at `One`: read now
                    (_, floor) => {
                        needs.insert(*group, floor.unwrap_or(0));
                    }
                },
            }
        }
        // a group to wait on is waited on before anything of the page is read, what was refused at
        // once carried with it so it is refused and counted when the page comes back (Resolved #407)
        if !waits.is_empty() {
            return PageCopies::Wait {
                waits,
                failed,
                floors_refused,
            };
        }
        // the tablets of a group that failed are refused, and the page answers the rest
        let mut copies = Vec::with_capacity(kept.len());
        for (tablet, group) in kept {
            match needs.get(&group) {
                Some(need) => {
                    // read at or past the boundary the answer names for its group, which is at or
                    // past its need: no capture of the page is below what its answer says (Resolved #407)
                    let boundary = match judged.get(&group) {
                        Some(Ok(copy)) => copy.applied.max(*need),
                        _ => *need,
                    };
                    copies.push((tablet, group, boundary));
                    mine.push(tablet);
                }
                None => refusals.push(ScanRefusal {
                    tablet,
                    code: ErrorCode::Unavailable,
                }),
            }
        }
        // each group read and its boundary, its copy's applied index now, at or past its need
        let groups = needs
            .keys()
            .filter_map(|group| match judged.get(group) {
                Some(Ok(copy)) => Some(ScanFloor {
                    group: group.0,
                    boundary: copy.applied,
                }),
                _ => None,
            })
            .collect();
        PageCopies::Ready {
            copies,
            groups,
            not_voter,
            floors_refused,
        }
    }

    /// Wait on a cluster's page's groups off the loop, then post it back to be read
    ///
    /// The page takes no place in the scan class while it waits, and gives its first draw back, so a
    /// page waiting on a partitioned leader holds nothing other pages need; it is shed now if the
    /// class is full, so a barrier is not taken for a page the class could not take, and if its shard
    /// holds as many waiting as it may, or its principal half of them. Every group's wait runs at once,
    /// so a page waits one round, not one a group, each bounded by `FLOOR_WAIT` once its need is known,
    /// and all of them ended by the page's watch the moment its waiter gives it up or its client cancels
    /// it ([F152](../../../../docs/src/features/cluster-scan-pages.md),
    /// [Resolved #405](../../../../docs/src/appendix/resolved/scan-waits-shared.md),
    /// [#406](../../../../docs/src/appendix/resolved/scan-barrier-apply-bounded.md)). Whatever it comes
    /// to goes back to its host, which answers and counts it.
    ///
    /// # Arguments
    ///
    /// * `call` - The page
    /// * `waits` - Its groups to wait on
    /// * `failed` - Its groups its first judgment refused at once
    /// * `floors_refused` - How many those are
    fn wait_for_copies(
        &mut self,
        mut call: ScanCall,
        waits: Vec<GroupWait<D>>,
        failed: BTreeSet<GroupId>,
        floors_refused: u64,
    ) -> Result<(), WalkRefusal> {
        // a page its class could neither take now nor queue is shed before it waits, its scan counted
        // waiting; one its class can queue waits, and is queued or placed when it comes back ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
        // at the page's level, against its level's places and queue alone (F178)
        let latency = call.ask.latency;
        if let Some(admits) = self.walks.full(WalkClass::Scan, latency) {
            let queued = self.walks.level(latency).place_queue.len();
            if queued >= self.walks.queue_bound(latency) {
                let now = Instant::now();
                let shares = &mut self.walks.level_mut(latency).shares;
                let since = shares.waited_since(&call.principal, call.scan, now).unwrap_or(now);
                shares.shed(&call.principal, call.scan, since, now);
                return Err(WalkRefusal::shed(
                    ErrorCode::Shedding,
                    format!(
                        "this shard is reading {admits} scan pages and holds {queued} more waiting for a place, at {latency}"
                    ),
                    super::walk::ShedCause::Full,
                ));
            }
        }
        // and so is one past what the shard holds waiting, which a floor raised by hand would fill, or
        // past its principal's half of them, so one tenant never takes every waiting place (#405), a
        // connection the tenant on a node that authenticates nobody (#401)
        if let Some(full) = self.walks.waiting_full(&call.holder, latency) {
            self.walks.client.shed_waiting += 1;
            let (why, cause) = match full {
                super::walk::WaitingFull::Shard => (
                    format!(
                        "this shard holds as many scan pages waiting on their floors and barriers as it may, at {latency}"
                    ),
                    super::walk::ShedCause::Full,
                ),
                super::walk::WaitingFull::Principal => (
                    format!(
                        "{} holds its share of this shard's scan pages waiting on their floors and barriers, at {latency}",
                        call.holder
                    ),
                    super::walk::ShedCause::Share,
                ),
            };
            return Err(WalkRefusal::shed(ErrorCode::Shedding, why, cause));
        }
        let Some(network) = self.replication.as_ref().map(|replication| replication.network.clone()) else {
            return Err(WalkRefusal::new(ErrorCode::Internal, "a standalone node's page waited on a group"));
        };
        // counted waiting until its task ends, however it ends, in all and by its holder
        let waiting = Waiting::hold(self.walks.waiting.clone(), call.holder.clone(), latency);
        let budget = self.scans.budget.clone();
        let loop_tx = self.shard_local_tx.clone();
        // its first draw goes back while it waits, and is drawn again in its turn once it is done
        let first = call.permit.take().map(|permit| permit.bytes());
        // its deadline counts from now, its first admission, however long it waits
        let began = Instant::now();
        // a barrier within the page's deadline, then its copy's apply within that and `FLOOR_WAIT`
        let deadline = Stamp::now().plus_nanos(nanos_of(call.ask.deadline));
        glommio::spawn_local(async move {
            let _waiting = waiting;
            // the page given up by its waiter, or unasked by its client's cancel or end
            let watch = call.progress.clone();
            let gone = move || {
                watch
                    .as_deref()
                    .is_some_and(|watch| watch.is_abandoned() || watch.is_unasked())
            };
            // every group at once
            let joined = futures::future::join_all(waits.iter().map(|wait| {
                let network = &network;
                async move {
                    let mut waits = ReadWaits::default();
                    let outcome = super::reads::scan_wait_on_group(
                        &wait.raft,
                        network,
                        wait.group,
                        wait.me,
                        wait.barrier,
                        wait.floor,
                        deadline,
                        FLOOR_WAIT,
                        wait.frozen,
                        &mut waits,
                    )
                    .await;
                    (outcome, waits)
                }
            }));
            // ended the moment the page is gone, so a cancelled page holds no waiting place (#405)
            let watched = async {
                while !gone() {
                    glommio::timer::sleep(GONE_EVERY).await;
                }
            };
            let outcomes = match futures::future::select(Box::pin(joined), Box::pin(watched)).await {
                futures::future::Either::Left((outcomes, _)) => Some(outcomes),
                futures::future::Either::Right(((), _)) => None,
            };
            // what each group came to, and what the waits cost
            let mut waited = Waited {
                failed,
                floors_refused,
                began: Some(began),
                ..Waited::default()
            };
            match outcomes {
                None => waited.abandoned = true,
                Some(outcomes) => {
                    for (wait, (outcome, waits)) in waits.iter().zip(outcomes) {
                        waited.waits.barriers += waits.barriers;
                        waited.waits.barrier_hops += waits.barrier_hops;
                        waited.waits.barrier_ns += waits.barrier_ns;
                        waited.waits.apply_ns += waits.apply_ns;
                        waited.floor_waits += u64::from(!wait.barrier);
                        match outcome {
                            Ok(need) => {
                                waited.needs.insert(wait.group, need.max(wait.floor));
                            }
                            Err(error) => {
                                // the copy's applied index is said here, since its refusal has no
                                // field for it (the user's decision with M25's plan)
                                event!(
                                    Level::DEBUG,
                                    msg = "a scan's page refused a group it waited on",
                                    group = %wait.group,
                                    floor = wait.floor,
                                    barrier = wait.barrier,
                                    code = ?error.code,
                                    why = %error.msg,
                                );
                                waited.barriers_failed += u64::from(wait.barrier);
                                waited.floors_given_up += u64::from(!wait.barrier);
                                waited.failed.insert(wait.group);
                            }
                        }
                    }
                    // gone while its last wait ended
                    waited.abandoned = gone();
                }
            }
            if !waited.abandoned {
                // it moved: its waiter's patience starts again
                if let Some(watch) = &call.progress {
                    watch.progressed();
                }
                // its first draw again, in its turn at its level, before it takes a place; a shed draw is its
                // host's to answer and count (#407, F178)
                if let Some(bytes) = first {
                    match budget.draw_until(call.ask.latency, bytes, DRAW_WAIT, &gone).await {
                        Ok(permit) => call.permit = Some(permit),
                        Err(shed) => waited.refusal = Some(super::walk::scan_refusal(shed, None)),
                    }
                }
            }
            // back to this loop, which reads it now: the executor it was routed to reads it
            call.waited = Some(waited);
            call.routed = true;
            let reply = call.reply.clone();
            if loop_tx.send(ServerMsg::Scan(Box::new(call))).await.is_err() {
                let _ = reply.try_send(Err(WalkRefusal::new(ErrorCode::Unavailable, "the shard's loop is gone")));
            }
        })
        .detach();
        Ok(())
    }

    /// Hold a scan page that found its class full waiting on this shard for a place, its first draw given
    /// back, or judge it at the queue's door if the queue is full: it displaces the page the door ranks
    /// last where it ranks ahead of it, which is shed by name, and is shed itself otherwise
    /// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)).
    /// The queue is full at its bound, as many pages as it drains in a client's least shed wait, never under
    /// four a place nor over 32
    /// ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
    ///
    /// # Arguments
    ///
    /// * `call` - The page
    fn queue_scan(&mut self, mut call: ScanCall) -> Result<(), WalkRefusal> {
        // a page that is gone holds no place in the queue
        self.walks.sweep_queue();
        let now = Instant::now();
        // its level's queue, door and share alone, so it never waits behind a lower level's pages (F178)
        let latency = call.ask.latency;
        let admits = self.walks.admits(WalkClass::Scan);
        let bound = self.walks.queue_bound(latency);
        let places = self.walks.level_mut(latency);
        // a scan shed for a full queue lately waits from its first shed
        let since = places.shares.waited_since(&call.principal, call.scan, now).unwrap_or(now);
        if places.place_queue.len() >= bound {
            let arriving = Waiter {
                principal: &call.principal,
                scan: call.scan,
                since,
            };
            let displaced = places.shares.door(queue_waiters(&places.place_queue), arriving);
            let Some(at) = displaced else {
                // ranked behind every page queued: shed, its scan counted waiting from its first shed
                places.shares.shed(&call.principal, call.scan, since, now);
                return Err(WalkRefusal::shed(
                    ErrorCode::Shedding,
                    format!(
                        "this shard is reading {admits} scan pages and holds {} more waiting for a place, at {latency}",
                        places.place_queue.len()
                    ),
                    super::walk::ShedCause::Full,
                ));
            };
            // the page the door ranked last gives its place in the queue up, and is shed by name, its scan
            // counted waiting from when its page was queued
            if let Some(out) = places.place_queue.remove(at) {
                places.shares.shed(&out.call.principal, out.call.scan, out.since, now);
                let refusal = WalkRefusal::shed(
                    ErrorCode::Shedding,
                    "this shard's scan queue gave the page's place in it to a page that waited longer, or whose principal or scan holds fewer places",
                    super::walk::ShedCause::Displaced,
                );
                self.walks.count_refusal(WalkClass::Scan, &refusal);
                let _ = out.call.reply.try_send(Err(refusal));
            }
        }
        // its first draw goes back while it waits, and is drawn again once it has its place
        let first = call.permit.take().map(|permit| permit.bytes());
        // it moved: its waiter's patience starts again
        if let Some(watch) = &call.progress {
            watch.progressed();
        }
        self.walks.client.queued += 1;
        // and at its level (F180)
        self.walks.by_level.of_mut(latency).queued += 1;
        let queue = &mut self.walks.level_mut(latency).place_queue;
        queue.push_back(super::walk::QueuedPage {
            call,
            first,
            queued: now,
            since,
        });
        // the most a level's queue held at once, which passes four a place only while it drains fast (O220)
        let held = u64::try_from(queue.len()).unwrap_or(u64::MAX);
        self.walks.client.queue_peak = self.walks.client.queue_peak.max(held);
        Ok(())
    }

    /// Give every free place of the scan class to the page waiting for one that the share ranks first,
    /// held for it while a task draws its first draw again off the loop and posts it back, which takes
    /// the place then; pages that are gone are let go of first
    /// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)).
    /// Each latency level's free places go to its own queue's pages, Critical's first
    /// ([F178](../../../../docs/src/features/latency-levels-places-and-budget.md))
    pub(super) fn place_next(&mut self) {
        for latency in LatencyLevel::ALL {
            self.place_next_at(latency);
        }
    }

    /// Give every free place of a latency level to the page of its queue that the level's share ranks first (O198,
    /// F178)
    ///
    /// # Arguments
    ///
    /// * `latency` - The level
    fn place_next_at(&mut self, latency: LatencyLevel) {
        // most often nothing waits
        while !self.walks.level(latency).place_queue.is_empty() && self.walks.full(WalkClass::Scan, latency).is_none() {
            self.walks.sweep_queue();
            let places = self.walks.level_mut(latency);
            let Some((at, passed)) = places.shares.next(queue_waiters(&places.place_queue)) else {
                return;
            };
            let Some(page) = places.place_queue.remove(at) else {
                return;
            };
            // one clock read a page placed, which its wait and the queue's drain both take: the time since
            // the last placement counted only if that one left pages waiting ([O220](../../../../docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait))
            let now = Instant::now();
            let more = !places.place_queue.is_empty();
            places.drain.placed(now, more);
            // its place held for it, by its principal and its scan, until it is posted back
            places.shares.take(&page.call.principal, page.call.scan);
            places.placing += 1;
            let figures = &mut self.walks.client;
            figures.placed_ahead += u64::from(passed);
            let waited = u64::try_from(now.saturating_duration_since(page.queued).as_micros()).unwrap_or(u64::MAX);
            figures.queued_us = figures.queued_us.saturating_add(waited);
            // and at its level (F180)
            let at_level = self.walks.by_level.of_mut(latency);
            at_level.queued_us = at_level.queued_us.saturating_add(waited);
            let budget = self.scans.budget.clone();
            let loop_tx = self.shard_local_tx.clone();
            let super::walk::QueuedPage { mut call, first, .. } = page;
            glommio::spawn_local(async move {
                // the page given up by its waiter, or unasked by its client's cancel or end
                let watch = call.progress.clone();
                let gone = move || {
                    watch
                        .as_deref()
                        .is_some_and(|watch| watch.is_abandoned() || watch.is_unasked())
                };
                let mut placed = Placed::default();
                if !gone() {
                    // it moved: its waiter's patience starts again
                    if let Some(watch) = &call.progress {
                        watch.progressed();
                    }
                    // its first draw again, in its turn at its level; a shed draw is its host's to answer and count
                    // (F178)
                    if let Some(bytes) = first {
                        match budget.draw_until(call.ask.latency, bytes, DRAW_WAIT, &gone).await {
                            Ok(permit) => call.permit = Some(permit),
                            Err(shed) => placed.refusal = Some(super::walk::scan_refusal(shed, None)),
                        }
                    }
                }
                placed.abandoned = gone();
                // back to this loop, which takes the place held for it
                call.placed = Some(placed);
                let reply = call.reply.clone();
                if loop_tx.send(ServerMsg::Scan(Box::new(call))).await.is_err() {
                    let _ = reply.try_send(Err(WalkRefusal::new(ErrorCode::Unavailable, "the shard's loop is gone")));
                }
            })
            .detach();
        }
    }

    /// Hand a scan's page to the executor hosting its lowest tablet
    ///
    /// # Arguments
    ///
    /// * `host` - The executor
    /// * `call` - The page and where its answer goes
    fn route_scan(&mut self, host: usize, mut call: ScanCall) -> Result<(), WalkRefusal> {
        // routed once: the executor it lands on reads what it hosts and refuses the rest
        call.routed = true;
        let mut comms = self.comms.clone();
        let reply = call.reply.clone();
        glommio::spawn_local(async move {
            // a mesh that cannot reach the executor answers the page itself
            if comms
                .send(&ShardContact::Local(host), ServerMsg::Scan(Box::new(call)))
                .await
                .is_err()
            {
                let _ = reply.try_send(Err(WalkRefusal::new(
                    ErrorCode::Unavailable,
                    format!("executor {host} hosting the page's lowest tablet is not taking messages"),
                )));
            }
        })
        .detach();
        Ok(())
    }

    /// Answer a scan's page whose task has ended, and give its place in its class back
    ///
    /// # Arguments
    ///
    /// * `scanned` - The page, as its task left it
    #[instrument(name = "Shard::handle_scanned", skip_all)]
    pub(super) fn handle_scanned(&mut self, scanned: Scanned) {
        // the tablets it captured ahead of their walks and never asked go first, whatever it came to (O174)
        self.walks.drop_ahead(scanned.page);
        let places = self.walks.level_mut(scanned.latency);
        places.pages = places.pages.saturating_sub(1);
        // what its task spent on this shard's cpu, whatever the page came to (F157), and how long its
        // polls held it (item 375)
        self.walks.count_task(&scanned.holds);
        // an ordered page's index steps, whatever it came to, since each held this shard's core (item 450)
        if let Some(ordered) = scanned.ordered.as_deref() {
            self.walks.count_index_steps(&ordered.steps);
        }
        // and what it kept and let go unused, whatever it came to (O191)
        self.walks.count_kept_dropped(scanned.kept_dropped);
        // and its principal's place with it (F148), and its scan's (item 446), at its level, which goes to the page
        // waiting for one that the level's share ranks first ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard), F178)
        self.walks.level_mut(scanned.latency).shares.release(&scanned.principal, scanned.scan);
        self.place_next();
        // a page its waiter gave up answers nobody, its draws dropping with it here (item 355)
        if scanned.watch.as_deref().is_some_and(PageWatch::is_abandoned) {
            self.walks.count_abandoned(WalkClass::Scan);
            return;
        }
        match &scanned.outcome {
            Err(refusal) => self.walks.count_refusal(WalkClass::Scan, refusal),
            // an ordered page of entries answered, which no walk counted: a page of its class, or a refusal where
            // its one tablet was refused, as a walk's is (item 450)
            Ok(read) if scanned.ordered.as_deref().is_some_and(|ordered| ordered.entries) => {
                self.walks.count_ordered_page(read.ended, read.rows, read.bytes, !read.refusals.is_empty());
            }
            Ok(_) => (),
        }
        let _ = scanned.reply.try_send(scanned.outcome);
    }
}

/// The pages of a shard's queue for a place in its scan class as the share reads them
/// ([O198](../../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
///
/// # Arguments
///
/// * `queue` - The pages waiting, in the order they were queued
fn queue_waiters(queue: &std::collections::VecDeque<super::walk::QueuedPage>) -> impl Iterator<Item = Waiter<'_>> + Clone + '_ {
    queue.iter().map(|queued| Waiter {
        principal: &queued.call.principal,
        scan: queued.call.scan,
        since: queued.since,
    })
}

/// How many pages one connection may have in flight on the shard coordinating it, which both
/// peers read from the protocol so a client never asks a connection for more
/// ([item 386](../../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md))
pub use crate::shared::protocol::scan::SCAN_PAGES_A_CONNECTION;

/// A page of a scan a shard coordinated, answered or given up, as its task tells the shard
#[derive(Debug)]
pub struct Served {
    /// The connection
    pub client: Uuid,
    /// The page's id
    pub page: Uuid,
    /// Why it ended, if it was read
    pub ended: Option<ScanEnded>,
    /// What it was answered as: rows, partitions or an aggregate's partial
    pub body: ScanBody,
    /// Whether it was a bucket's listing, answered in entries (F158)
    pub listing: bool,
    /// Whether it was an ordered page, answered from its table's order index (F166)
    pub ordered: bool,
    /// The rows it handed out
    pub rows: u64,
    /// The bytes of its body
    pub bytes: u64,
    /// The tablets it refused
    pub tablets_refused: u64,
    /// The code it was refused with, if it was
    pub refused: Option<ErrorCode>,
    /// The latency level it ran at, which its figures are counted at
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    pub latency: LatencyLevel,
}

/// The reply a page that was read is answered with: its head and sections, and its body as the
/// parts its connection's writer streams, holding the page's draw until the last is written
///
/// # Arguments
///
/// * `asked` - The frame the page was asked by
/// * `read` - What the node read
/// * `attempt` - The shard's attempt at the page, which a cancel of it is bounded by
/// * `span` - The page's span
/// * `owed` - The page's place among its connection's owed pages, which its body holds until its
///   last frame is written ([item 380](../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
/// * `held` - Its principal's count of what its unwritten answers hold, which the body's draws are
///   counted against until it is written ([F148](../../../../docs/src/features/scan-shares.md))
///
/// Returns the tablets the answer finished beside it, none for a page answered with a failure
/// ([F192](../../../../docs/src/features/running-operations.md)).
fn scan_reply(
    asked: &ScanPage,
    mut read: ScanRead,
    attempt: u64,
    span: &Span,
    owed: Arc<OwedPage>,
    held: Arc<AtomicU64>,
) -> (Reply, TabletSet) {
    // the body first, since the answer's head says what it holds; an aggregate has none, its count and
    // values in the answer's frame alone (F156), but one by group, whose groups are its body (F191)
    let (answer, range) = match (read.rows_body.take(), read.groups_body.take()) {
        (None, Some(body)) => (read.answer(asked, body.chunks(), body.len()), body.into_range(Some(owed), Some(held))),
        (None, None) if read.aggregate.is_some() => {
            // its place among its connection's pages and its principal's count held until its frame is
            // written, as a body's last root holds them (item 430)
            let mut range = crate::server::objects::RangeParts::default();
            let holds = crate::server::tables::walk::body::AnswerHolds::of(
                std::mem::take(&mut read.drawn),
                Some(owed),
                Some(held),
            );
            range.hold(Arc::new(holds));
            (read.answer(asked, 0, 0), range)
        }
        (Some(rows), _) => {
            read.rows_body = Some(rows);
            let (chunks, len) = read
                .rows_body
                .as_ref()
                .map_or((0, 0), |rows| (rows.chunks(), rows.len()));
            let answer = read.answer(asked, chunks, len);
            (
                answer,
                read.rows_body
                    .take()
                    .map(|rows| rows.into_range(Some(owed), Some(held)))
                    .unwrap_or_default(),
            )
        }
        (None, None) => {
            // the partitions handed out, counted before the body takes them
            let out = u32::try_from(read.partitions.len()).unwrap_or(u32::MAX);
            let body = match read.partition_body() {
                Ok(body) => body,
                Err(error) => {
                    let why = format!("the page's partitions could not be written: {error:?}");
                    let reply = objects::failure_reply(asked.page, ErrorCode::Internal, &why, attempt, span);
                    return (reply, TabletSet::new());
                }
            };
            let mut answer = read.answer(asked, body.chunks(), body.len());
            answer.partitions_out = out;
            answer.partitions_read = out;
            (answer, body.into_range(Some(owed), Some(held)))
        }
    };
    // held to the page as its client will hold it, so no answer its own client must refuse is sent:
    // one that cannot be right is this node's defect, refused by name and never put on the wire
    // ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
    if let Err(why) = answer.check_against(asked, asked.body_bound()) {
        event!(
            Level::ERROR,
            msg = "a scan's page was answered with what its client must refuse",
            page = %asked.page,
            why,
        );
        let why = format!("the page's answer could not be right: {why}");
        let reply = objects::failure_reply(asked.page, ErrorCode::Internal, &why, attempt, span);
        return (reply, TabletSet::new());
    }
    let body = match answer.encode_body() {
        Ok(body) => body,
        Err(error) => {
            let why = format!("the page's answer did not encode: {error}");
            let reply = objects::failure_reply(asked.page, ErrorCode::Internal, &why, attempt, span);
            return (reply, TabletSet::new());
        }
    };
    let mut archived = AlignedVec::with_capacity(body.len());
    archived.extend_from_slice(&body);
    let finished = answer.finished(asked);
    let reply = Reply {
        id: asked.page,
        index: 0,
        end: true,
        // its page's level, which paces its frames to Bulk's share of their link or leaves them unpaced (F177)
        kind: ReplyKind::Scan {
            latency: asked.latency_level(),
        },
        span: span.clone(),
        stamps: StageStamps::new(Stamp::now()),
        archived,
        range,
        attempt,
        slot: 0,
        token: None,
        leader: None,
        op: None,
    };
    (reply, finished)
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as crate::shared::traits::QuerySupport>::QueryKinds as rkyv::Archive>::Archived]:
        rkyv::DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as crate::shared::traits::QuerySupport>::QueryKinds],
            rkyv::rancor::Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// Whether a connection may read a table whole, and by what name not: the table and its name
    ///
    /// A table this schema lacks, a bucket's generated table, whoever asks, a table not committed, and a principal
    /// without `scan` on it, in that order.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `table_id` - The table
    pub(super) fn judge_table(&self, client: Uuid, table_id: TableId) -> Result<(D::TableNames, &'static str), (ErrorCode, String)> {
        let Some(table) = D::table_of_id(table_id) else {
            return Err((
                ErrorCode::UnknownOperation,
                format!("this schema has no table with the identity {table_id}"),
            ));
        };
        let position = table.position();
        let name = <D::ClientType as QuerySupport>::table_names()
            .get(position)
            .copied()
            .unwrap_or("?");
        // a bucket's generated table is reached only through its listing, whoever asks (F79)
        if let Some(bucket) = table.bucket() {
            return Err((
                ErrorCode::GeneratedTable,
                format!("{name} is generated for bucket {bucket}, and no client scans it"),
            ));
        }
        if self.uncommitted.get(position).copied().unwrap_or(false) {
            return Err((
                ErrorCode::UncommittedTable,
                format!("{name} is not in the cluster's committed schema yet"),
            ));
        }
        // a scan reads a table whole, which reading its rows by key never grants
        if let Some(access) = self.restricted_access(client) {
            let held = access.on(position);
            if !held.contains(Privileges::SCAN) {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                return Err((
                    ErrorCode::Unauthorized,
                    format!("{principal} may not scan {name}: it holds {held} on it"),
                ));
            }
        }
        Ok((table, name))
    }

    /// Whether this node answers a page a connection sent, and by what name if not
    ///
    /// In the order a page is refused in: tablets cut otherwise, and a listing that asks for more
    /// than its entries, which name no table; a bucket's listing, judged by its bucket
    /// ([`Shard::judge_listing`]); a table this schema does not have; a bucket's generated table,
    /// before anything says who asks; a table not committed; a principal without `scan` on it; a
    /// fingerprint that is not the table's; and then what the page asks of any node.
    ///
    /// Returns the table the page reads: its own, or a listing's bucket's `ObjectMeta`.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `page` - The page
    fn judge_scan(&self, client: Uuid, page: &ScanPage) -> Result<TableId, (ErrorCode, String)> {
        // a cluster answers no scan before its scans' wire version, and grants no connection one
        // until it is activated; a connection that has the grant is past it for its life (F151)
        if self.local.is_some() {
            let activated = self.map.get().activated_wire;
            if activated < crate::shared::protocol::SCAN_WIRE_VERSION {
                return Err((
                    ErrorCode::WireVersion,
                    format!(
                        "this cluster answers no scan until its scans' wire version, {}, is \
                         activated: it has activated {activated}",
                        crate::shared::protocol::SCAN_WIRE_VERSION
                    ),
                ));
            }
        }
        // what names no table of this node's is refused as the page says it
        if page.kind != ScanTarget::Table || u32::from(page.tablet_bits) != TABLET_BITS {
            if let Some((code, why)) = page.refusal() {
                return Err((code, why.to_owned()));
            }
        }
        // a listing names its bucket, never the table it reads (F158)
        if page.kind == ScanTarget::Listing {
            return self.judge_listing(client, page);
        }
        // an ordered page names a table that declares an order (F166)
        if page.kind == ScanTarget::Ordered {
            return self.judge_ordered(client, page);
        }
        let table_id = TableId(page.target);
        let (table, name) = self.judge_table(client, table_id)?;
        // and the level it asked at, refused rather than lowered: Critical needs a grant of its own
        // ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)), and Standard on a whole scan
        // or an aggregate, above its kind's default of Bulk, `standard` or `critical`
        // ([Resolved #537](../../../../docs/src/appendix/resolved/standard-scans-granted.md))
        if let Some(access) = self.restricted_access(client) {
            let held = access.on(table.position());
            if !held.admits(page.request_kind(), page.latency) {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                let level = page.latency_level().name();
                return Err((
                    ErrorCode::Unauthorized,
                    format!("{principal} may not scan {name} at {level}: it holds {held} on it"),
                ));
            }
        }
        // the client's build of the table is the node's
        if <D::ClientType as QuerySupport>::table_fingerprint_of(table_id) != Some(page.fingerprint) {
            return Err((
                ErrorCode::WrongFingerprint,
                format!("the scan's fingerprint of {name} is not this node's"),
            ));
        }
        if let Some((code, why)) = page.refusal() {
            return Err((code, why.to_owned()));
        }
        // whether a field has a value is asked in rows and in aggregates alike, and a cluster answers neither before
        // every member can (F196)
        if self.local.is_some() && NullTests::carried(&page.spec) {
            let activated = self.map.get().activated_wire;
            if activated < crate::shared::protocol::NULL_TESTS_WIRE_VERSION {
                return Err((
                    ErrorCode::WireVersion,
                    format!(
                        "this cluster answers no scan with IS NULL or IS NOT NULL until its null tests' wire version, {}, \
                         is activated: it has activated {activated}",
                        crate::shared::protocol::NULL_TESTS_WIRE_VERSION
                    ),
                ));
            }
        }
        // an aggregate's page: a cluster answers none before its aggregates' wire version, whose grant a
        // connection could not hold before it, and each term names a field the table aggregates, judged
        // once here before anything is drawn (F156)
        if page.body == ScanBody::Aggregate {
            if self.local.is_some() {
                let activated = self.map.get().activated_wire;
                if activated < crate::shared::protocol::AGGREGATE_WIRE_VERSION {
                    return Err((
                        ErrorCode::WireVersion,
                        format!(
                            "this cluster answers no aggregate until its aggregates' wire version, {}, is \
                             activated: it has activated {activated}",
                            crate::shared::protocol::AGGREGATE_WIRE_VERSION
                        ),
                    ));
                }
            }
            if let Some(why) = unaggregated::<D>(table, &page.terms) {
                return Err((ErrorCode::InvalidRequest, format!("{name}: {why}")));
            }
            // one by group: its cluster past the wire version that answers them, and each field one whose values
            // are keys (F191)
            if let Ok(Some(group)) = page.group_ask() {
                if self.local.is_some() {
                    let activated = self.map.get().activated_wire;
                    if activated < crate::shared::protocol::GROUP_WIRE_VERSION {
                        return Err((
                            ErrorCode::WireVersion,
                            format!(
                                "this cluster answers no aggregate by group until its groups' wire version, {}, is \
                                 activated: it has activated {activated}",
                                crate::shared::protocol::GROUP_WIRE_VERSION
                            ),
                        ));
                    }
                    // and by several fields together only past a version of its own (F194)
                    if group.by.len() > 1 && activated < crate::shared::protocol::GROUP_FIELDS_WIRE_VERSION {
                        return Err((
                            ErrorCode::WireVersion,
                            format!(
                                "this cluster answers no aggregate grouped by several fields until their wire \
                                 version, {}, is activated: it has activated {activated}",
                                crate::shared::protocol::GROUP_FIELDS_WIRE_VERSION
                            ),
                        ));
                    }
                }
                if let Some(why) = group.refusal(D::group_table(table).fields) {
                    return Err((ErrorCode::InvalidRequest, format!("{name}: {why}")));
                }
            }
        }
        Ok(table_id)
    }

    /// Whether this node answers a bucket's listing a connection sent, and by what name if not
    /// ([F158](../../../../docs/src/features/bucket-listing-on-the-shard.md))
    ///
    /// In the order a listing is refused in: a cluster that has not activated its listings' wire
    /// version; a bucket this schema does not declare; one whose tables are not committed; a
    /// principal without `scan` on the bucket, which `read` never grants; a fingerprint that is not
    /// the listing's; and then what the page asks of any node.
    ///
    /// Returns the bucket's `ObjectMeta` table, which the listing reads.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `page` - The page, a listing
    fn judge_listing(&self, client: Uuid, page: &ScanPage) -> Result<TableId, (ErrorCode, String)> {
        // a cluster lists only once every member answers a listing (F158)
        if self.local.is_some() {
            let activated = self.map.get().activated_wire;
            if activated < crate::shared::protocol::LISTING_WIRE_VERSION {
                return Err((
                    ErrorCode::WireVersion,
                    format!(
                        "this cluster lists no bucket until its listings' wire version, {}, is activated: it \
                         has activated {activated}",
                        crate::shared::protocol::LISTING_WIRE_VERSION
                    ),
                ));
            }
        }
        // the bucket the page names, and the table its objects are listed from
        let bucket = BucketId(page.target);
        let Some((name, position, objects)) = listed_bucket::<D>(bucket) else {
            return Err((
                ErrorCode::UnknownOperation,
                format!("this schema declares no bucket with the identity {bucket}"),
            ));
        };
        let Some(table) = D::table_of_id(objects) else {
            return Err((
                ErrorCode::UnknownOperation,
                format!("this schema has no object table for bucket {name}"),
            ));
        };
        if self.uncommitted.get(table.position()).copied().unwrap_or(false) {
            return Err((
                ErrorCode::UncommittedTable,
                format!("bucket {name} is not in the cluster's committed schema yet"),
            ));
        }
        // a listing reads a bucket whole, which reading its objects by path never grants
        if let Some(access) = self.restricted_access(client) {
            let held = access.on_bucket(position);
            if !held.contains(Privileges::SCAN) {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                return Err((
                    ErrorCode::Unauthorized,
                    format!("{principal} may not list bucket {name}: it holds {held} on it"),
                ));
            }
            // and the level it asked at, refused rather than lowered: Critical needs a grant of its own (F173), and
            // Standard on a listing, above its kind's default of Bulk, `standard` or `critical` (Resolved #537)
            if !held.admits(RequestKind::Listing, page.latency) {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                let level = page.latency_level().name();
                return Err((
                    ErrorCode::Unauthorized,
                    format!("{principal} may not list bucket {name} at {level}: it holds {held} on it"),
                ));
            }
        }
        // the client's build of the bucket's rows and of a listing's entries is the node's
        let expected = <D::ClientType as QuerySupport>::table_fingerprint_of(objects).map(listing_fingerprint);
        if expected != Some(page.fingerprint) {
            return Err((
                ErrorCode::WrongFingerprint,
                format!("the listing's fingerprint of bucket {name} is not this node's"),
            ));
        }
        if let Some((code, why)) = page.refusal() {
            return Err((code, why.to_owned()));
        }
        Ok(objects)
    }

    /// Judge an ordered page: a cluster past its ordered pages' wire version, a table this schema has that
    /// declares an order, is committed and is no bucket's, the `scan` grant on it, the page's fingerprint
    /// and its frame ([F166](../../../../docs/src/features/ordered-pages.md))
    ///
    /// Returns the table's identity.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `page` - The page
    ///
    /// # Errors
    ///
    /// The first rule it breaks, by name.
    fn judge_ordered(&self, client: Uuid, page: &ScanPage) -> Result<TableId, (ErrorCode, String)> {
        // a cluster reads an ordered page only once every member reads one, whose grant a connection could
        // not hold before it
        if self.local.is_some() {
            let activated = self.map.get().activated_wire;
            if activated < crate::shared::protocol::ORDERED_WIRE_VERSION {
                return Err((
                    ErrorCode::WireVersion,
                    format!(
                        "this cluster answers no ordered page until its ordered pages' wire version, {}, is \
                         activated: it has activated {activated}",
                        crate::shared::protocol::ORDERED_WIRE_VERSION
                    ),
                ));
            }
        }
        let table_id = TableId(page.target);
        let Some(table) = D::table_of_id(table_id) else {
            return Err((
                ErrorCode::UnknownOperation,
                format!("this schema has no table with the identity {table_id}"),
            ));
        };
        let position = table.position();
        let name = <D::ClientType as QuerySupport>::table_names()
            .get(position)
            .copied()
            .unwrap_or("?");
        if let Some(bucket) = table.bucket() {
            return Err((
                ErrorCode::GeneratedTable,
                format!("{name} is generated for bucket {bucket}, and no client scans it"),
            ));
        }
        if self.uncommitted.get(position).copied().unwrap_or(false) {
            return Err((
                ErrorCode::UncommittedTable,
                format!("{name} is not in the cluster's committed schema yet"),
            ));
        }
        if !table.declares_order() {
            return Err((
                ErrorCode::InvalidRequest,
                format!("{name} declares no order, so no ordered page reads it"),
            ));
        }
        // an ordered page reads a range of a table, which reading its rows by key never grants
        if let Some(access) = self.restricted_access(client) {
            let held = access.on(position);
            if !held.contains(Privileges::SCAN) {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                return Err((
                    ErrorCode::Unauthorized,
                    format!("{principal} may not scan {name}: it holds {held} on it"),
                ));
            }
            // and the level it asked at, which Critical needs a grant of its own for, refused rather than lowered
            // ([F173](../../../../docs/src/features/latency-levels-on-the-wire.md)); Standard is an ordered page's
            // default, which takes none (Q67)
            if !held.admits(RequestKind::Ordered, page.latency) {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                let level = page.latency_level().name();
                return Err((
                    ErrorCode::Unauthorized,
                    format!("{principal} may not scan {name} at {level}: it holds {held} on it"),
                ));
            }
        }
        // the client's build of the table and of an ordered page's entries is the node's
        let expected = <D::ClientType as QuerySupport>::table_fingerprint_of(table_id).map(ordered_fingerprint);
        if expected != Some(page.fingerprint) {
            return Err((
                ErrorCode::WrongFingerprint,
                format!("the ordered page's fingerprint of {name} is not this node's"),
            ));
        }
        if let Some((code, why)) = page.refusal() {
            return Err((code, why.to_owned()));
        }
        Ok(table_id)
    }

    /// The name a scan is listed by: its bucket's for a listing, and its table's for any other (F192)
    ///
    /// # Arguments
    ///
    /// * `table` - The table the page reads
    /// * `page` - The page
    fn scanned_name(&self, table: TableId, page: &ScanPage) -> &'static str {
        // a listing reads a generated table, which no client is told of
        if page.kind == ScanTarget::Listing {
            return listed_bucket::<D>(BucketId(page.target)).map_or("", |(name, _, _)| name);
        }
        D::table_of_id(table)
            .and_then(|table| <D::ClientType as QuerySupport>::table_names().get(table.position()))
            .copied()
            .unwrap_or("")
    }

    /// Answer a page of a scan a connection sent: judge it, draw for it in its turn, have the
    /// executor hosting its lowest tablet read it, and hand its answer to the connection's writer
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `span` - The page's span
    /// * `page` - The page
    /// * `attempt` - This attempt at the page, minted as the shard drained it, which a cancel of it is bounded by
    ///   (F75, [Resolved #511](../../../../docs/src/appendix/resolved/cancel-bounded-at-arrival.md))
    #[instrument(name = "Shard::handle_scan_frame", skip_all, fields(%client, page = %page.page))]
    pub(super) async fn handle_scan_frame(&mut self, client: Uuid, span: Span, page: ScanPage, attempt: u64) {
        // a connection that has gone has nobody to answer
        let Some(reply_tx) = self.client_map.get(&client).cloned() else {
            return;
        };
        let id = page.page;
        // a page its client cancelled while it waited at its level is never served, as a page read when its cancel
        // came stops at its next step: the cancel's answer, already written, is its one answer (Resolved #511)
        if self.comms.cancels().covers(client, id, attempt) {
            self.walks.client.cancelled += 1;
            return;
        }
        // what is refused here is answered here, once, by name
        let table = match self.judge_scan(client, &page) {
            Ok(table) => table,
            Err((code, why)) => {
                self.walks.client.refused += 1;
                if code == ErrorCode::Unauthorized {
                    self.walks.client.unauthorized += 1;
                }
                let _ = reply_tx.send(objects::failure_reply(id, code, &why, attempt, &span)).await;
                return;
            }
        };
        // who the page is for: its principal's answered and unwritten pages may hold its share of the
        // scan budget at most, so one tenant's connections that read nothing leave the rest to every
        // other's ([F148](../../../../docs/src/features/scan-shares.md))
        let principal = ScanPrincipal::of(self.principals.get(&client).map(String::as_str));
        // and who holds what it holds: the principal, or on a node that authenticates nobody this
        // connection, so one slow reader never holds every other client's share (Resolved #401)
        let holder = principal.holder(client);
        let held = self.walks.held_by(client, &holder, &self.scans.principals);
        let most = self.scans.budget.limit() / PRINCIPAL_HELD_SHARE;
        // what the page will draw first, counted against its principal before it draws, so the
        // principal's pages being read count as its answers waiting to be written do (item 396)
        let ask = match page.kind {
            // a listing reads the bucket's object table its judgment found (F158)
            ScanTarget::Listing => ScanAsk::of_page(&page).listing(table),
            // an ordered page reads its table's order index, its bounds read from its spec (F166)
            ScanTarget::Table | ScanTarget::Ordered => ScanAsk::of_page(&page),
        };
        let first = ask.read_chunk(0, 0);
        let Some(reserved) = HeldBytes::reserve(held.clone(), first, most) else {
            self.walks.client.refused += 1;
            self.walks.client.shed += 1;
            self.walks.client.shed_held += 1;
            self.walks.by_level.of_mut(page.latency_level()).shed += 1;
            let why = format!(
                "{holder}'s scan answers waiting to be written hold its share of this node's scan budget already"
            );
            let _ = reply_tx
                .send(objects::failure_reply(id, ErrorCode::Shedding, &why, attempt, &span))
                .await;
            return;
        };
        // where the page is told its client cancelled it or left, and where its waiter watches it
        let watch = Arc::new(PageWatch::default());
        let owed = match self.walks.serve(client, id, watch.clone()) {
            // a page under an id its connection has in flight is a frame that cannot be right
            Serve::Duplicate => {
                let mut archived = AlignedVec::new();
                archived.extend_from_slice(b"a scan's page was sent under an id already in flight");
                let reply = Reply {
                    id: Uuid::nil(),
                    index: 0,
                    end: true,
                    kind: ReplyKind::Fail {
                        code: ErrorCode::InvalidRequest,
                    },
                    span: span.clone(),
                    stamps: StageStamps::new(Stamp::now()),
                    archived,
                    range: crate::server::objects::RangeParts::default(),
                    attempt,
                    slot: 0,
                    token: None,
                    leader: None,
                    op: None,
                };
                let _ = reply_tx.send(reply).await;
                return;
            }
            // one connection's pages are bounded, answers unwritten among them, and the next is shed
            Serve::Full => {
                self.walks.client.refused += 1;
                self.walks.client.shed += 1;
                self.walks.by_level.of_mut(page.latency_level()).shed += 1;
                let why = format!(
                    "this connection owes {SCAN_PAGES_A_CONNECTION} pages of scans already, their answers written or not"
                );
                let _ = reply_tx
                    .send(objects::failure_reply(id, ErrorCode::Shedding, &why, attempt, &span))
                    .await;
                return;
            }
            Serve::Admitted(owed) => owed,
        };
        // the scan is listed from here, or refused if someone stopped it: this page's place goes back
        // with it, its client told by name (F192)
        let running = self.comms.running().clone();
        let scan_for = match &principal {
            ScanPrincipal::Named(name) => Some(name.clone()),
            _ => None,
        };
        let begun = PageBegun {
            scan: page.scan,
            page: id,
            kind: match (page.kind, page.body) {
                (ScanTarget::Listing, _) => RunningKind::Listing,
                (ScanTarget::Ordered, _) => RunningKind::Ordered,
                (ScanTarget::Table, ScanBody::Aggregate) => RunningKind::Aggregate,
                (ScanTarget::Table, _) => RunningKind::Scan,
            },
            on: self.scanned_name(table, &page),
            principal: scan_for.clone(),
            client,
            tablets: &page.tablets,
            watch: watch.clone(),
        };
        if let Err(why) = running.begin(begun, Instant::now()) {
            self.walks.unserve(client, id);
            self.walks.client.refused += 1;
            let _ = reply_tx
                .send(objects::failure_reply(id, ErrorCode::Stopped, &why, attempt, &span))
                .await;
            return;
        }
        let body = ask.body;
        let listing = ask.listing;
        let ordered = ask.ordered.is_some();
        // the level its draws wait their turn at (F178)
        let level = ask.latency;
        let budget = self.scans.budget.clone();
        let loop_tx = self.shard_local_tx.clone();
        // a page that makes no progress for a whole query deadline is given up
        let patience = self.conf.networking.query_deadline.duration();
        glommio::spawn_local(async move {
            // its first tablet's draw, in its turn at its level, before it takes a place in the scan class (F118, F178)
            let drawn = {
                let watch = watch.clone();
                budget.draw_until(level, first, DRAW_WAIT, move || watch.is_abandoned()).await
            };
            // none: its client cancelled it or left, and nobody is answered
            let outcome = match drawn {
                Err(shed) => Some(Err(super::walk::scan_refusal(shed, None))),
                Ok(permit) => {
                    let (reply, answer) = kanal::bounded(1);
                    let call = ScanCall {
                        ask,
                        routed: false,
                        reply,
                        permit: Some(permit),
                        progress: Some(watch.clone()),
                        principal,
                        // the scan its pages share a turn among its principal's by (item 446)
                        scan: page.scan,
                        holder,
                        waited: None,
                        // and waiting in no queue yet (O198)
                        placed: None,
                    };
                    if loop_tx.send(ServerMsg::Scan(Box::new(call))).await.is_err() {
                        Some(Err(WalkRefusal::new(ErrorCode::Unavailable, "the shard's loop is gone")))
                    } else {
                        // the receive is kept, never raced bare (Resolved #152)
                        let mut answer = KeptReceiver::new(answer.to_async());
                        match super::walk::answered_while_moving(&mut answer, &watch, patience).await {
                            Some(Ok(outcome)) => Some(outcome),
                            // dropped unanswered: the page was given up
                            Some(Err(_)) => None,
                            None => Some(Err(WalkRefusal::new(
                                ErrorCode::Timeout,
                                "the page made no progress within the deadline",
                            ))),
                        }
                    }
                }
            };
            // a page someone stopped is told so, whatever it came to by then: its client still waits (F192)
            let outcome = match running.stopped(page.scan, scan_for.as_ref(), Instant::now()) {
                Some(why) => Some(Err(WalkRefusal::new(ErrorCode::Stopped, why))),
                None => outcome,
            };
            // what the page adds to what its scan is listed with, if it was read
            let mut came_to = None;
            let mut served = Served {
                client,
                page: id,
                ended: None,
                body,
                listing,
                ordered,
                rows: 0,
                bytes: 0,
                tablets_refused: 0,
                refused: None,
                latency: page.latency_level(),
            };
            let reply = match outcome {
                Some(Ok(read)) => {
                    served.ended = Some(read.ended);
                    // an aggregate's page hands out no row: what it counted is in its answer alone (F156)
                    served.rows = if read.aggregate.is_some() { 0 } else { read.rows };
                    served.bytes = read.bytes;
                    served.tablets_refused = read.refusals.len() as u64;
                    // its answer's holds counted before the reservation goes, so the principal's
                    // count never dips under what the page holds (item 396)
                    let (reply, finished) = scan_reply(&page, read, attempt, &span, owed, held);
                    came_to = Some((served.rows, served.bytes, finished));
                    drop(reserved);
                    Some(reply)
                }
                Some(Err(refusal)) => {
                    served.refused = Some(refusal.code);
                    Some(objects::failure_reply(id, refusal.code, &refusal.msg, attempt, &span))
                }
                None => None,
            };
            // off what is listed as being read before its answer goes, so a client that has its last page
            // finds its scan listed no more (F192)
            let came_to = came_to.as_ref().map(|(rows, bytes, finished)| (*rows, *bytes, finished));
            running.end(page.scan, scan_for, id, came_to, Instant::now());
            // a page its client cancelled is answered by the cancel alone, and one whose connection
            // ended by nobody; its answer, and the draw it holds, are dropped here. A page its own
            // waiter gave up is told so: its client still waits (Resolved #383)
            if let Some(reply) = reply.filter(|_| !watch.is_unasked()) {
                let _ = reply_tx.send(reply).await;
            }
            let _ = loop_tx.send(ServerMsg::ScanServed(Box::new(served))).await;
        })
        .detach();
    }

    /// This shard's walk and scan figures, the connections it ended for a stalled scan's answer
    /// among its clients' ([item 380](../../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    pub(super) fn scan_figures(&self) -> crate::shared::protocol::stats::ScanFigures {
        let mut figures = self.walks.figures(&self.scans);
        figures.client.stalled = self.scan_stalls.get();
        figures
    }

    /// This shard's figures by latency level: its scan pages and the messages its loop held a level, with the node's
    /// devices' I/O, their gates' Bulk takes and the scan budget's forced draws as this shard reads them
    /// ([F180](../../../../docs/src/features/bench-latency-levels.md))
    pub(super) fn level_figures(&self) -> crate::shared::protocol::stats::LevelsFigures {
        // its pages, and the node's devices and budget
        let mut levels = self.walks.level_figures(&self.scans);
        // and what its loop's inbox held and forced at each level
        let (held, forced) = self.inbox.held();
        for level in LatencyLevel::ALL {
            let figures = levels.of_mut(level);
            figures.held = held[level.index()];
            figures.forced = forced[level.index()];
        }
        levels
    }

    /// Forget a page this shard coordinated, and count what it came to
    ///
    /// # Arguments
    ///
    /// * `served` - The page, as its task left it
    pub(super) fn handle_scan_served(&mut self, served: &Served) {
        self.walks.unserve(served.client, served.page);
        let figures = &mut self.walks.client;
        if let Some(ended) = served.ended {
            figures.answered += 1;
            figures.ended[ended as usize - 1] += 1;
            match served.body {
                ScanBody::Rows => figures.in_rows += 1,
                ScanBody::Partitions => figures.in_partitions += 1,
                ScanBody::Aggregate => figures.in_aggregates += 1,
            }
            figures.rows += served.rows;
            figures.bytes += served.bytes;
            figures.tablets_refused += served.tablets_refused;
            // a listing's pages and the entries they handed out, beside a table's (F158)
            if served.listing {
                figures.listings += 1;
                figures.entries_listed += served.rows;
            }
            // an ordered page's, and the entries or rows it handed out (F166)
            if served.ordered {
                figures.ordered_pages += 1;
                figures.entries_ordered += served.rows;
            }
        }
        if let Some(code) = served.refused {
            figures.refused += 1;
            if code == ErrorCode::Shedding {
                figures.shed += 1;
            }
        }
        // and at the level it ran at: answered, or shed (F180)
        let level = self.walks.by_level.of_mut(served.latency);
        level.pages += u64::from(served.ended.is_some());
        level.shed += u64::from(served.refused == Some(ErrorCode::Shedding));
    }
}

#[cfg(test)]
mod tests {
    use super::{GROUPED_WALK_LEAST, hand_out, last_not_refused, HandedOut, ScanAsk, StepTally};
    use bytes::Bytes;
    use crate::server::alloc_count::allocations_of;
    use crate::server::tables::storage::fs::order_index::RangeRead;
    use crate::server::tables::walk::ordered::OrderedChunks;
    use crate::shared::identity::TableId;
    use crate::shared::placement::tablet_range;
    use crate::shared::protocol::admin::SCAN_MAX_BYTES;
    use crate::shared::protocol::scan::TabletSet;

    /// A page that counts its rows alone sizes each walk of a tablet by its work left, never past a walk's most,
    /// and draws before it what it always drew, the fewer of its answer and its work left; a sum's walk, and a
    /// page in rows's, are sized as they draw, by the fewer of the two
    /// ([O204](../../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer))
    #[test]
    fn a_counts_walk_is_sized_by_its_work_and_draws_its_answer() {
        let mib = 1u64 << 20;
        // an aggregate's page at a scan's default bounds: a 1 MiB answer it never fills, and 4 MiB of work
        let aggregate = ScanAsk::of(TableId::of("Sale"), TabletSet::all()).in_aggregate(Bytes::new(), Vec::new());
        assert_eq!((aggregate.answer_bytes, aggregate.work), (mib, 4 * mib));
        // a count walks its whole work, and draws its answer bound
        assert_eq!(aggregate.walk_bytes(0, 0, true), 4 * mib);
        assert_eq!(aggregate.read_chunk(0, 0), mib);
        // and what is left of its work once it read some, its draw the same until its work is less
        assert_eq!(aggregate.walk_bytes(0, 3 * mib, true), mib);
        assert_eq!(aggregate.walk_bytes(0, 3 * mib + mib / 2, true), mib / 2);
        assert_eq!(aggregate.read_chunk(0, 3 * mib + mib / 2), mib / 2);
        // never nothing, once its work is spent
        assert_eq!(aggregate.walk_bytes(0, 4 * mib, true), 1);
        // a sum's walk is sized as it draws
        assert_eq!(aggregate.walk_bytes(0, 0, false), aggregate.read_chunk(0, 0));
        assert_eq!(aggregate.walk_bytes(0, 0, false), mib);
        // a count in pages of 256 KiB of work walks 256 KiB
        let mut small = aggregate.clone();
        small.work = 256 << 10;
        assert_eq!(small.walk_bytes(0, 0, true), 256 << 10);
        // a page in rows asking the most answer a page carries walks and draws it, the fewer of what it has left
        let mut rows = ScanAsk::of(TableId::of("Sale"), TabletSet::all()).in_rows(Bytes::new());
        rows.answer_bytes = SCAN_MAX_BYTES;
        assert_eq!(rows.walk_bytes(0, 0, false), SCAN_MAX_BYTES);
        assert_eq!(rows.walk_bytes(mib, 0, false), rows.read_chunk(mib, 0));
        assert_eq!(rows.read_chunk(mib, 0), 3 * mib);
    }

    /// A grouped page's walk is held to what its rows could add to its groups, and never under its least but by a
    /// bound that is less
    #[test]
    fn a_grouped_walk_is_sized_by_what_its_rows_could_add() {
        let mib = 1u64 << 20;
        let ask = ScanAsk::of(TableId(1), TabletSet::all()).in_aggregate(Vec::new(), Vec::new());
        // a quarter of what it draws, for rows that could add four times what they take
        assert_eq!(ask.grouped_walk_bytes(0, 0, 4), mib / 4);
        assert_eq!(ask.grouped_walk_bytes(mib / 2, 0, 4), mib / 8);
        // near its answer's bound, and near its work's, its least and then what its work has left
        assert_eq!(ask.grouped_walk_bytes(mib - 1, 0, 4), GROUPED_WALK_LEAST);
        assert_eq!(ask.grouped_walk_bytes(0, 4 * mib - 100, 4), 100);
        // a bound under its least is its walk's most
        let mut small = ask.clone();
        small.answer_bytes = 1;
        assert_eq!(small.grouped_walk_bytes(0, 0, 4), 1);
    }

    /// A step that read its range teaches its index what a key cost over every hold of the step, those before a wait
    /// for its devices among them, and once only; a step that read no range teaches nothing, and the next step begins
    /// from nothing
    /// ([item 468](../../../../docs/src/appendix/resolved/ordered-index-steps-by-their-cost.md))
    #[test]
    fn a_step_teaches_a_keys_cost_over_all_its_holds() {
        let tally = StepTally::default();
        // a step whose range read waited twice for its device: three holds, the keys counted in the last
        tally.begin_step();
        assert_eq!(tally.held(10_000), None, "no range read yet");
        assert_eq!(tally.held(20_000), None, "no range read yet");
        tally.read_range(256);
        assert_eq!(tally.held(30_000), Some((60_000, 256)), "every hold of the step teaches");
        // its hand-out after a wait for its pace teaches nothing more
        assert_eq!(tally.held(5_000), None);
        // a placement's step reads no range, and teaches nothing
        tally.begin_step();
        assert_eq!(tally.held(40_000), None);
        // the next step begins from nothing, the placement's hold not among its own
        tally.begin_step();
        tally.read_range(100);
        assert_eq!(tally.held(12_000), Some((12_000, 100)));
    }

    /// A step of an ordered page of entries hands its range of 256 entries out asking the allocator for nothing once
    /// its chunks have been gathered and placed before, whatever chunk it hands them into: its entries are copied back
    /// to back into the chunk's buffers and the page's place is taken once, at the step's end
    /// ([item 461](../../../../docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md))
    #[test]
    fn a_warmed_steps_hand_out_asks_the_allocator_for_nothing() {
        // a step's 256 entries of a sensor's shape: its tablet's two bytes and twelve of its value and day, a partition
        // in that tablet, and eight bytes of cover
        let keys: Vec<Vec<u8>> = (0..256u64)
            .map(|day| {
                let mut key = vec![0, 7];
                key.extend_from_slice(&9u64.to_be_bytes());
                key.extend_from_slice(&u32::try_from(day).expect("a day").to_be_bytes());
                key
            })
            .collect();
        let cover = 7i64.to_le_bytes();
        let range = RangeRead::of_entries(
            keys.iter()
                .enumerate()
                .map(|(day, key)| (key.as_slice(), (7u64 << 52) | day as u64, cover.as_slice())),
        );
        let (mut chunks, mut covered) = (OrderedChunks::default(), None);
        // a step's hand-out, every bound left unmet, and its chunk placed once it fills, as a page's steps go: the
        // allocations its hand-out made, never its placement's
        let step = |chunks: &mut OrderedChunks, covered: &mut Option<Vec<u8>>| {
            let (mut start, mut made) = (0, 0);
            loop {
                let (handed, by) = allocations_of(|| hand_out(&range, start, chunks, covered, |_, _| None));
                made += by;
                match handed {
                    HandedOut::Full(next) => {
                        chunks.serialize().expect("a chunk serializes");
                        start = next;
                    }
                    HandedOut::All => break,
                    HandedOut::Stopped(_) => unreachable!("no bound is met"),
                }
            }
            // a chunk the range's last entry filled is placed by the next step
            if chunks.is_full() {
                chunks.serialize().expect("a chunk serializes");
            }
            made
        };
        // the page's first steps, which fill and place chunks enough for every buffer to have held one
        for _ in 0..8 {
            step(&mut chunks, &mut covered);
        }
        // then each step's hand-out, into a chunk just placed and into one part gathered alike
        for _ in 0..4 {
            let gathering = chunks.len();
            let made = step(&mut chunks, &mut covered);
            assert_eq!(made, 0, "a step's hand-out of 256 entries into a chunk of {gathering} allocated {made} times");
        }
    }

    /// A page's progress goes as far as the last of its tablets it did not refuse, past a refused
    /// one and never into it ([item 387](../../../../docs/src/appendix/resolved/reached-never-in-a-refused-tablet.md))
    #[test]
    fn a_pages_progress_never_lands_in_a_tablet_it_refused() {
        let tablets = [1u16, 2, 3, 5];
        // nothing refused: the last tablet's last key
        assert_eq!(last_not_refused(&tablets, &[]), Some(tablet_range(5).1));
        // the last refused: the one below it, and past one refused below that
        assert_eq!(last_not_refused(&tablets, &[5]), Some(tablet_range(3).1));
        assert_eq!(last_not_refused(&tablets, &[3, 5]), Some(tablet_range(2).1));
        // one refused in the middle moves nothing
        assert_eq!(last_not_refused(&tablets, &[2]), Some(tablet_range(5).1));
        // every one refused: the page covered nothing
        assert_eq!(last_not_refused(&tablets, &[1, 2, 3, 5]), None);
        assert_eq!(last_not_refused(&[], &[]), None);
    }
}
