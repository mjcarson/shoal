//! A table scanned whole, through the walk every node already answers
//! ([F115](../../docs/src/features/bench-scans.md))
//!
//! Client scans are M24's ([W4](../../docs/src/future-work/scans/cursor-and-pages.md)), so until
//! then a scan is driven through the one remote path a tablet's rows have: the admin walk
//! ([F87](../../docs/src/features/tablet-walk.md)), a page at a time from the copy the member asked
//! holds. A scan is every tablet of a table walked once, each from a holder the route table names,
//! followers first and spread over the members, as a client's scan prefers them
//! ([W6](../../docs/src/future-work/scans/distribution.md)), with as many pages in flight as it has
//! streams. A node alone, whose topology places nothing, holds every tablet.
//!
//! Which copies it reads is a choice of the spec's (`--scan-copies`, [`ScanCopies`]), measured by
//! [X38](../../docs/src/future-work/scans/copies-two-ways.md): every stream taking the next tablet of
//! one queue and reading it from a follower rotated by the tablet, as every scan before X38 did; or
//! every tablet dealt once to a member, a follower's copy or any copy, each member's streams reading
//! its own share and then taking what another member has still to begin.
//!
//! This is not the scan of a dataset's file ([`crate::feed::TableScan`]), which reads a table's
//! rows off the disk the driver runs on; this one reads a table's partitions off the cluster.
//!
//! What it measures is what the walk reads and holds on a server, never a row's bytes on the
//! wire: an admin walk answers each partition's key and live rows, not the rows.
//!
//! # Invariants
//!
//! - **A tablet's walk never asks below its floor**: every page asks `at_least` the highest
//!   boundary any earlier page of its tablet was read at, whichever copy answers it, which is the
//!   walk's own rule and P21's ([W13](../../docs/src/future-work/scans/contract.md#the-contract)).
//! - **A refusal for now is asked again and counted, by what it was**: a shed page soon, a copy
//!   that cannot answer yet after a while and of another holder; any other refusal fails the
//!   scan by its code, never silently.
//! - **A shed tablet is put back where its walk stood** ([O139](../../docs/src/appendix/optimizations.md#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered)):
//!   its cursor and its floor go with it, so whichever stream takes it up asks the page it was
//!   refused, never one it was answered, and never below its floor.
//! - **A scan ends only once no tablet waits and no stream holds one**, since a stream holding a
//!   tablet may yet put it back.
//! - **A dealt tablet is taken only by a member holding a copy of it**, once dealt, and under
//!   [`ScanCopies::Followers`] a member takes one it leads only once none it follows waits anywhere;
//!   wherever a tablet moves, its cursor and its floor move with it.
//! - **Nothing here names a table's rows**: a scan names its table by the name the schema spells.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use shoal::client::scans::PageFacts;
use shoal::client::Shoal;
use shoal::shared::identity::{NodeId, TableId};
use shoal::shared::levels::LatencyLevel;
use shoal::shared::placement::TABLET_COUNT;
use shoal::shared::protocol::admin::{AdminKind, AdminOutcome, AdminRequest, WalkAnswer, WalkClass};
use shoal::shared::protocol::error::ErrorCode;
use shoal::shared::routes::RouteTable;
use shoal::shared::traits::QuerySupport;

use crate::driver::{ArmClock, ArmOutcome};
use crate::progress::{BenchEvent, Progress};
use crate::results::{SecondPhase, SecondSample};
use crate::seed::Seeded;
use crate::window::{OpKind, Outcome, PageFigures, PageTimes, ScanWindow, Window};

/// The name a scan's pages are recorded under among a window's kinds
pub const SCAN_KIND: &str = "scan";

/// How many pages a scan keeps in flight when its spec names none and the cluster says nothing
/// of its shards
pub const DEFAULT_STREAMS: usize = 8;

/// How many pages a shard reads at once for a scan, which a scan's default streams keep busy
pub const PAGES_A_SHARD: usize = 2;

/// How long a stream waits once it was shed twice in a row, before it takes its next tablet
///
/// A shard sheds a page past the few it reads at once, and one of those is done in about a
/// millisecond, so a stream shed once moves on to another tablet at once, which another shard
/// may answer ([O139](../../docs/src/appendix/optimizations.md#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered)).
/// Shed again, with no page answered between, its members are likely full or out of their scan
/// budget, so it waits as long as the lab's loader waits on a shed page before it asks again.
const SHED_AFTER: Duration = Duration::from_millis(2);

/// The longest a stream waits between two sheds in a row: each shed past the second doubles its
/// wait from [`SHED_AFTER`] up to this, since a page its device's pace holds back takes tens of
/// milliseconds, and a stream asking every 2 ms meanwhile spent its members' cpu on sheds
/// ([O148](../../docs/src/appendix/optimizations.md#o148-a-scan-driver-asked-a-shed-page-again-every-2-ms-beside-pages-paced-for-tens))
const SHED_MOST: Duration = Duration::from_millis(64);

/// The most a shed page's wait is lengthened by, drawn a page, so streams do not ask in step; a
/// wait doubled past it is lengthened by up to half itself
const SHED_JITTER_US: u64 = 2_000;

/// How long a stream shed some times in a row with no page answered between waits before it takes
/// its next tablet: nothing after one, [`SHED_AFTER`] after two, doubled by each shed after that up
/// to [`SHED_MOST`] (O139, O148)
///
/// # Arguments
///
/// * `sheds_in_a_row` - How many times in a row the stream was shed
#[must_use]
pub fn shed_wait(sheds_in_a_row: u32) -> Option<Duration> {
    // a stream shed once moves on at once, and every shed past the second doubles its wait
    let doublings = sheds_in_a_row.checked_sub(2)?;
    Some(SHED_AFTER.saturating_mul(1u32 << doublings.min(16)).min(SHED_MOST))
}

/// How long to wait before asking again a copy that is starting, installing, behind or not reached
const RETRY_AFTER: Duration = Duration::from_millis(200);

/// How long one page may go unanswered, asked again and again, before the scan gives it up
///
/// A time rather than a count: a shard sheds a page in microseconds, so a count that a copy's
/// restart outlasts would be spent by sheds in a second.
const GIVE_UP: Duration = Duration::from_secs(60);

/// How long a scan waits for a member's first topology before it takes it for a node alone
const TOPOLOGY_WAIT: Duration = Duration::from_secs(5);

/// How long a stream with nothing to take waits for a tablet another stream may put back, before
/// it looks at the clock again
const QUEUE_WAIT: Duration = Duration::from_millis(50);

/// The entries or rows an ordered arm takes from its scan at a time, the wait for each one of its `scan` operations
/// (F168); a take, never a page, since its scan merges its tablets' pages, each of which is recorded as the page it
/// was ([item 451](../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md))
const ORDERED_TAKE: usize = 256;

/// A scan arm: one table scanned whole, or one bucket listed whole, again and again, with this many
/// pages in flight
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanArm {
    /// The table, by the name the schema spells it, or a bucket by its marker's, which is listed
    /// ([F161](../../docs/src/features/bench-listings.md))
    pub table: String,
    /// How many pages are in flight, or none for two a shard of every member
    pub streams: Option<usize>,
    /// Whether it lists the bucket `table` names, rather than scanning a table (F161); left out when
    /// false, so no earlier arm's record moves
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub list: bool,
    /// Whether it reads the declared table `table` names in its order, a placement value at a time
    /// ([F168](../../docs/src/features/bench-ordered-scans.md)); left out when false
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ordered: bool,
    /// Whether an ordered arm reads whole rows rather than entries (F168); left out when false
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub rows: bool,
}

/// Which copies a whole scan reads its tablets from, and how it shares them out over the members
/// ([X38](../../docs/src/future-work/scans/copies-two-ways.md))
///
/// Both dealt choices give each member a lane of its own and streams of its own, its shards' share
/// of them, so a member whose device reads faster reads more by taking from the others what they
/// have not begun: they differ only in the copies they prefer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScanCopies {
    /// Every stream takes the next tablet of one queue they share, and reads it from a follower
    /// rotated by the tablet, its leader last: every scan before X38
    #[default]
    Rotated,
    /// Every tablet dealt to a follower so each member reads an even share, its leader only when
    /// no follower can be asked; a member that has read its own takes a tablet it follows from
    /// another's lane, and one it leads only once none it follows waits anywhere
    Followers,
    /// Every tablet dealt to any copy so each member reads an even share, its leader as much as a
    /// follower; a member that has read its own takes any tablet it holds a copy of
    Voters,
    /// Every tablet dealt to its leader, a follower only where its leader cannot be asked: what
    /// preferring followers is worth is measured beside this
    /// ([F154](../../docs/src/features/bench-client-scans.md))
    Leaders,
}

impl ScanCopies {
    /// Whether this is what every scan before X38 read, which a written spec leaves out so its
    /// digest is what it was
    #[must_use]
    pub fn is_rotated(&self) -> bool {
        *self == ScanCopies::Rotated
    }
}

impl std::str::FromStr for ScanCopies {
    type Err = String;

    /// A choice by the name `--scan-copies` spells it
    ///
    /// # Arguments
    ///
    /// * `raw` - The name
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "rotated" => Ok(ScanCopies::Rotated),
            "followers" => Ok(ScanCopies::Followers),
            "voters" => Ok(ScanCopies::Voters),
            "leaders" => Ok(ScanCopies::Leaders),
            other => Err(format!("{other:?} is not rotated, followers, leaders or voters")),
        }
    }
}

/// One member a scan asks its pages of
pub struct ScanMember<S: QuerySupport> {
    /// Its name, as the inventory names it, which its figures are kept under
    pub name: String,
    /// Its node, as the topology names it, or none for a node started alone
    pub node: Option<NodeId>,
    /// A client of it, as the cluster's admin: a walk reads a table whole, so only an admin may ask
    pub client: Arc<Shoal<S>>,
}

impl<S: QuerySupport> Clone for ScanMember<S> {
    /// The same member, its client shared
    fn clone(&self) -> Self {
        ScanMember {
            name: self.name.clone(),
            node: self.node,
            client: self.client.clone(),
        }
    }
}

/// How a whole scan ended
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanEnd {
    /// Whether every tablet was walked to its end
    pub finished: bool,
    /// The pages answered
    pub pages: u64,
    /// The partitions they handed out
    pub partitions: u64,
    /// How long it took
    pub took: Duration,
    /// Why it failed, if a tablet's walk was refused by a code no wait answers
    pub failure: Option<String>,
}

/// How a client's scan ended, with what it handed out or counted before it did
///
/// # Arguments
///
/// * `started` - When it began
/// * `finished` - Whether it read every tablet
/// * `pages` - Its pages
/// * `rows` - The rows they handed out or counted, which its partitions are counted as
/// * `failure` - Why it stopped short, if it did
fn client_end(started: Instant, finished: bool, pages: u64, rows: u64, failure: Option<String>) -> ScanEnd {
    ScanEnd {
        finished,
        pages,
        partitions: rows,
        took: started.elapsed(),
        failure,
    }
}

/// Where a scan reads each tablet: the route table, or one member holding every tablet
enum Routes {
    /// A cluster's routes, by the topology a member pushed
    Table(Box<RouteTable>),
    /// A node alone, whose topology places nothing
    Alone,
}

/// Drives whole scans of a table through every member's admin walk, or through a client's scan pages
pub struct ScanDriver<S: QuerySupport> {
    /// The members, each with an admin client
    members: Vec<ScanMember<S>>,
    /// Which copies its scans read, and how they share the tablets out (X38)
    copies: ScanCopies,
    /// Which way its scans read a table (F154)
    path: ScanPath,
    /// The client a scan's pages go through: a cluster's routed by topology, or none for the first
    /// member's own (F154)
    pages: Option<Arc<Shoal<S>>>,
    /// Each declared table's placement values, as an ordered SCAN's `UNDER` names them, drawn from the
    /// rows the preload wrote ([F168](../../docs/src/features/bench-ordered-scans.md))
    placements: BTreeMap<String, Arc<Vec<String>>>,
    /// The latency level a client's scans, counts, listings and ordered scans name, or none for their default, Bulk;
    /// an admin walk names none ([F180](../../docs/src/features/bench-latency-levels.md))
    level: Option<LatencyLevel>,
}

/// What one tablet's walk came to
enum TabletEnd {
    /// Every page of it was handed out
    Walked,
    /// A shard shed its page, so the walk goes back to the queue where it stood
    Shed {
        /// The walk, its cursor and its floor as far as it went
        walk: TabletWalk,
        /// Whether a page of it was answered before the shed, which ends a stream's run of sheds
        answered: bool,
        /// The member that shed it, by its index here, whose lane a dealt scan puts it back in
        asked: usize,
    },
    /// The scan was stopped before it was
    Stopped,
    /// A page was refused for good, and why
    Failed(String),
}

/// A tablet's walk as far as it went: what a stream needs to go on with it, so a stream that is
/// shed puts it back and whichever stream is free next takes it up where it was left
/// ([O139](../../docs/src/appendix/optimizations.md#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered))
#[derive(Debug, Clone, PartialEq, Eq)]
struct TabletWalk {
    /// The tablet
    tablet: u16,
    /// Which of its candidates its next page is asked of, by its place among them
    at: usize,
    /// The key its next page starts after, or none before its first page is answered
    after: Option<u64>,
    /// The highest boundary any page of it was read at, which no later page asks below
    floor: Option<u64>,
    /// How long its page has gone unanswered while streams asked it, its time in the queue apart
    unanswered: Duration,
}

impl TabletWalk {
    /// A tablet not yet asked
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn new(tablet: u16) -> Self {
        TabletWalk {
            tablet,
            at: 0,
            after: None,
            floor: None,
            unanswered: Duration::ZERO,
        }
    }
}

/// What a scan's queue holds
struct QueueState {
    /// The walks waiting for a stream: taken from the front, put back at the end
    waiting: VecDeque<TabletWalk>,
    /// How many walks streams hold now, any of which may yet be put back
    held: usize,
}

/// The tablets a scan has still to walk, shared by its streams
struct TabletQueue {
    /// What waits and how much is held
    state: Mutex<QueueState>,
    /// Woken when a walk is put back or one a stream held is over
    changed: tokio::sync::Notify,
}

impl TabletQueue {
    /// A queue of these tablets in this order, none of them asked yet
    ///
    /// # Arguments
    ///
    /// * `order` - The tablets, in the order they are taken
    fn new(order: &[u16]) -> Self {
        TabletQueue {
            state: Mutex::new(QueueState {
                waiting: order.iter().copied().map(TabletWalk::new).collect(),
                held: 0,
            }),
            changed: tokio::sync::Notify::new(),
        }
    }

    /// The next walk, waiting while nothing waits but a stream holds one it may put back; none
    /// once nothing waits and nothing is held, or once `live` says the scan is over
    ///
    /// # Arguments
    ///
    /// * `live` - Whether the scan still runs, asked between waits
    async fn take(&self, live: impl Fn() -> bool) -> Option<TabletWalk> {
        loop {
            // made before the state is read, so a put back between the two still wakes it
            let changed = self.changed.notified();
            {
                let mut state = self.state.lock().expect("the scan's queue");
                if let Some(walk) = state.waiting.pop_front() {
                    state.held += 1;
                    return Some(walk);
                }
                // nothing waits and nothing can be put back: every tablet's walk is over
                if state.held == 0 {
                    return None;
                }
            }
            if !live() {
                return None;
            }
            // bounded, so a stopped scan is seen even if nothing is put back
            let _ = tokio::time::timeout(QUEUE_WAIT, changed).await;
        }
    }

    /// Put a held walk back at the end, for whichever stream is free next
    ///
    /// # Arguments
    ///
    /// * `walk` - The walk, as far as it went
    fn put_back(&self, walk: TabletWalk) {
        {
            let mut state = self.state.lock().expect("the scan's queue");
            state.waiting.push_back(walk);
            state.held = state.held.saturating_sub(1);
        }
        self.changed.notify_waiters();
    }

    /// A held walk is over: walked to its end, failed or stopped
    fn done(&self) {
        {
            let mut state = self.state.lock().expect("the scan's queue");
            state.held = state.held.saturating_sub(1);
        }
        self.changed.notify_waiters();
    }
}

/// One copy of a tablet a dealt scan may read: the member holding it, by its index among the
/// driver's, and whether it follows, so is not the leader its routes prefer for the table; the
/// client's own driver deals by the same rule (M25)
use shoal::shared::scan_lanes::Holder;

/// A tablet dealt to a member's lane: its walk as far as it went, and the copies by which any
/// member may take it up (X38)
#[derive(Debug, Clone, PartialEq, Eq)]
struct Dealt {
    /// The tablet's walk
    walk: TabletWalk,
    /// Its copies this driver can ask, as its routes were at the deal; none when it can ask none,
    /// so any member may take it and its refusal says why
    holders: Vec<Holder>,
}

impl shoal::shared::scan_lanes::Dealt for Dealt {
    /// Its copies this driver can ask
    fn holders(&self) -> &[Holder] {
        &self.holders
    }
}

impl ScanCopies {
    /// The copies a dealt scan prefers, by the rule the client's driver deals by
    /// ([`shoal::shared::scan_lanes`]); the rotated driver deals nothing, and reads as voters do
    fn prefer(self) -> shoal::shared::scan_lanes::Prefer {
        match self {
            ScanCopies::Followers => shoal::shared::scan_lanes::Prefer::Followers,
            ScanCopies::Leaders => shoal::shared::scan_lanes::Prefer::Leaders,
            ScanCopies::Rotated | ScanCopies::Voters => shoal::shared::scan_lanes::Prefer::Voters,
        }
    }

    /// The copies a client's scan reads first: the walk's rotated choice is a walk's alone, so a
    /// scan naming none reads followers first, the client's own default (F154)
    #[must_use]
    pub fn client_prefer(self) -> shoal::shared::scan_lanes::Prefer {
        match self {
            ScanCopies::Rotated | ScanCopies::Followers => shoal::shared::scan_lanes::Prefer::Followers,
            ScanCopies::Leaders => shoal::shared::scan_lanes::Prefer::Leaders,
            ScanCopies::Voters => shoal::shared::scan_lanes::Prefer::Voters,
        }
    }
}

/// Which way a scan reads a table: every member's admin walk, as every scan before
/// [F154](../../docs/src/features/bench-client-scans.md) read it, or a client's scan pages, as a caller
/// that is not an administrator reads it
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScanPath {
    /// Every tablet walked through its members' admin walks, a driver's pages of the scan class
    #[default]
    Walk,
    /// A client's scan, its pages asked of each member's executors on connections of their own
    Pages,
    /// A client's count of the table's rows, `SCAN COUNT(*)`, its pages asked as a scan's are and each
    /// answering its part as a partial, no row handed out
    /// ([F156](../../docs/src/features/shard-aggregates.md))
    Count,
}

impl ScanPath {
    /// What a spec that names no path measured: written before F154, it walked
    #[must_use]
    pub fn recorded_default() -> Self {
        ScanPath::Walk
    }

    /// Whether this is the path a spec from before F154 measured, which is left out of a written
    /// spec so its digest is what it was
    #[must_use]
    pub fn is_walk(&self) -> bool {
        *self == ScanPath::Walk
    }
}

impl std::str::FromStr for ScanPath {
    type Err = String;

    /// A path by the name `--scan-path` spells it
    ///
    /// # Arguments
    ///
    /// * `raw` - The name
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "walk" => Ok(ScanPath::Walk),
            "pages" => Ok(ScanPath::Pages),
            "count" => Ok(ScanPath::Count),
            other => Err(format!("{other:?} is not walk, pages or count")),
        }
    }
}

/// Deal every tablet once to the lane of a member holding a copy of it, in the order given, so
/// each member's lane holds an even share (X38)
///
/// A tablet goes to the eligible member dealt the fewest so far, ties broken by a draw of the seed,
/// the tablet and the member. Under [`ScanCopies::Followers`] its followers are eligible, and its
/// leader only when it has none this driver can ask; under [`ScanCopies::Voters`] every copy is. A
/// tablet with no copy this driver can ask goes to whichever member was dealt the fewest. The rule
/// is [`shoal::shared::scan_lanes::deal`]'s, a tablet at a time: each of this driver's walks reads one
/// tablet, so nothing reads on into the next. The client's driver deals in runs of a slot's tablets
/// since O213 ([`shoal::shared::scan_lanes::deal_runs`]), so its pages' walks read on into their own.
///
/// # Arguments
///
/// * `order` - The tablets, in the order they are dealt
/// * `holders` - Each tablet's copies this driver can ask
/// * `members` - How many members there are
/// * `copies` - Which copies are eligible
/// * `seed` - What ties are broken by
fn deal(
    order: &[u16],
    holders: impl Fn(u16) -> Vec<Holder>,
    members: usize,
    copies: ScanCopies,
    seed: u64,
) -> Vec<VecDeque<Dealt>> {
    // a tie drawn from the seed, the tablet and the member, as before the rule was shared
    let tie = |tablet: u16, member: usize| Seeded::at(seed, (u64::from(tablet) << 16) | member as u64).next_u64();
    shoal::shared::scan_lanes::deal(order, holders, members, copies.prefer(), tie, |tablet, holders| Dealt {
        walk: TabletWalk::new(tablet),
        holders,
    })
}

/// The next tablet a member's stream reads: the front of its own lane, else one it may take from
/// the back of the longest other lane holding one, and whether it was another's (X38)
///
/// Under [`ScanCopies::Followers`] a member takes a tablet it follows before any it leads, looking
/// through every lane for one it follows first; under [`ScanCopies::Voters`] it takes any it holds a
/// copy of. The back of a lane is what its own streams would reach last.
///
/// # Arguments
///
/// * `lanes` - Every member's lane
/// * `member` - The member, by its index here
/// * `copies` - Which copies it prefers
fn take_from_lanes(lanes: &mut [VecDeque<Dealt>], member: usize, copies: ScanCopies) -> Option<(Dealt, bool)> {
    // any tablet fits a stream of the bench's, which asks a member's admin walk for it
    shoal::shared::scan_lanes::take(lanes, member, copies.prefer(), |_| true)
}

/// Every tablet once, in an order drawn from the seed and the table, so a scan starts every shard
/// working and the same seed walks the same order
///
/// # Arguments
///
/// * `table` - The table, by name
/// * `seed` - What the order is drawn from
fn tablet_order(table: &str, seed: u64) -> Vec<u16> {
    // a Fisher-Yates shuffle, its swaps drawn from the scan's own stream of the seed
    let mut tablets: Vec<u16> = (0..TABLET_COUNT as u16).collect();
    let mut draw = Seeded::stream(seed, &format!("scan/{table}"));
    for at in (1..tablets.len()).rev() {
        let swap = draw.below(at as u64 + 1) as usize;
        tablets.swap(at, swap);
    }
    tablets
}

/// How many of a dealt scan's streams each member gets: `streams` shared out by its shards, rounded
/// to the nearest, at least one a member (X38)
///
/// # Arguments
///
/// * `streams` - How many pages the scan keeps in flight
/// * `shards` - Each member's shards
fn share_streams(streams: usize, shards: &[usize]) -> Vec<usize> {
    // the client's driver shares its streams out the same way
    shoal::shared::scan_lanes::share_streams(streams, shards)
}

/// What a dealt scan's lanes hold
struct LanesState {
    /// Each member's lane, by its index here: taken from the front, put back at the end
    lanes: Vec<VecDeque<Dealt>>,
    /// How many walks streams hold now, any of which may yet be put back
    held: usize,
}

/// The tablets a dealt scan has still to walk, a lane a member (X38)
struct Lanes {
    /// What waits and how much is held
    state: Mutex<LanesState>,
    /// Woken when a walk is put back or one a stream held is over
    changed: tokio::sync::Notify,
    /// Which copies its members prefer when they take from another's lane
    copies: ScanCopies,
}

/// Where a scan's streams take their tablets from
enum Queue {
    /// One queue every stream shares, its tablets read from a follower rotated by the tablet
    Shared(TabletQueue),
    /// A lane a member, each tablet dealt to one (X38)
    Lanes(Lanes),
}

/// A tablet a stream took up
struct Taken {
    /// Its walk, as far as it went
    walk: TabletWalk,
    /// Its copies, which go back with it to a dealt scan's lane; none from a shared queue
    holders: Vec<Holder>,
    /// Whether it was taken from another member's lane
    from_another: bool,
}

impl Queue {
    /// The next tablet for a stream, waiting while nothing it may take waits but a stream holds a
    /// walk it may put back; none once nothing waits and nothing is held, or once `live` says the
    /// scan is over
    ///
    /// # Arguments
    ///
    /// * `home` - The member the stream reads for, by its index here, or none for a shared queue
    /// * `live` - Whether the scan still runs, asked between waits
    async fn take(&self, home: Option<usize>, live: impl Fn() -> bool) -> Option<Taken> {
        let lanes = match self {
            Queue::Shared(queue) => {
                return queue.take(live).await.map(|walk| Taken {
                    walk,
                    holders: Vec::new(),
                    from_another: false,
                });
            }
            Queue::Lanes(lanes) => lanes,
        };
        let member = home.unwrap_or(0);
        loop {
            // made before the state is read, so a put back between the two still wakes it
            let changed = lanes.changed.notified();
            {
                let mut state = lanes.state.lock().expect("the scan's lanes");
                if let Some((dealt, from_another)) = take_from_lanes(&mut state.lanes, member, lanes.copies) {
                    state.held += 1;
                    // asked of the member taking it first, wherever its walk stood before
                    let mut walk = dealt.walk;
                    walk.at = 0;
                    return Some(Taken {
                        walk,
                        holders: dealt.holders,
                        from_another,
                    });
                }
                // nothing waits anywhere and nothing can be put back: every tablet's walk is over
                if state.held == 0 && state.lanes.iter().all(VecDeque::is_empty) {
                    return None;
                }
            }
            if !live() {
                return None;
            }
            // bounded, so a stopped scan is seen even if nothing is put back
            let _ = tokio::time::timeout(QUEUE_WAIT, changed).await;
        }
    }

    /// Put a held walk back for whichever stream is free next: at the end of a shared queue, or of
    /// the lane of the member that shed it
    ///
    /// # Arguments
    ///
    /// * `asked` - The member that shed it, by its index here
    /// * `walk` - The walk, as far as it went
    /// * `holders` - Its copies, from when it was taken
    fn put_back(&self, asked: usize, walk: TabletWalk, holders: Vec<Holder>) {
        match self {
            Queue::Shared(queue) => queue.put_back(walk),
            Queue::Lanes(lanes) => {
                {
                    let mut state = lanes.state.lock().expect("the scan's lanes");
                    let at = asked.min(state.lanes.len().saturating_sub(1));
                    if let Some(lane) = state.lanes.get_mut(at) {
                        lane.push_back(Dealt { walk, holders });
                    }
                    state.held = state.held.saturating_sub(1);
                }
                lanes.changed.notify_waiters();
            }
        }
    }

    /// A held walk is over: walked to its end, failed or stopped
    fn done(&self) {
        match self {
            Queue::Shared(queue) => queue.done(),
            Queue::Lanes(lanes) => {
                {
                    let mut state = lanes.state.lock().expect("the scan's lanes");
                    state.held = state.held.saturating_sub(1);
                }
                lanes.changed.notify_waiters();
            }
        }
    }
}

/// How a page's ask ended
enum Asked {
    /// It was answered
    Page(Box<WalkAnswer>),
    /// A shard shed it, reading as many pages as it reads at once
    Shed,
    /// The copy could not answer yet, or the member could not be reached: the code, and what it said
    Wait(String, String),
    /// The member holds no copy of the tablet any more, as its topology is now, and what it said
    Stale(String),
    /// It was refused by a code no wait answers
    Refused(String),
}

impl<S> ScanDriver<S>
where
    S: QuerySupport + Send + Sync + 'static,
{
    /// A driver over these members
    ///
    /// # Arguments
    ///
    /// * `members` - The members, each with an admin client
    #[must_use]
    pub fn new(members: Vec<ScanMember<S>>) -> Self {
        ScanDriver {
            members,
            copies: ScanCopies::Rotated,
            path: ScanPath::Walk,
            pages: None,
            placements: BTreeMap::new(),
            level: None,
        }
    }

    /// The same driver, its clients' scans at a latency level, or at their default for none
    /// ([F180](../../docs/src/features/bench-latency-levels.md))
    ///
    /// An arm's scans and its scan event's go through one cluster's members at levels of their own, so each takes a
    /// driver of its own, its members' clients shared.
    ///
    /// # Arguments
    ///
    /// * `level` - The level, or none
    #[must_use]
    pub fn at_level(&self, level: Option<LatencyLevel>) -> Self {
        ScanDriver {
            members: self.members.clone(),
            copies: self.copies,
            path: self.path,
            pages: self.pages.clone(),
            placements: self.placements.clone(),
            level,
        }
    }

    /// The latency level a client's scans name, if one (F180)
    #[must_use]
    pub fn level(&self) -> Option<LatencyLevel> {
        self.level
    }

    /// This driver, its ordered scans drawing each declared table's placement values from these (F168)
    ///
    /// # Arguments
    ///
    /// * `placements` - Each declared table's placement values, as an ordered SCAN's `UNDER` names them
    #[must_use]
    pub fn with_placements(mut self, placements: BTreeMap<String, Arc<Vec<String>>>) -> Self {
        self.placements = placements;
        self
    }

    /// Whether this driver reads a table in its declared order, having placement values of it (F168)
    ///
    /// # Arguments
    ///
    /// * `table` - The table
    #[must_use]
    pub fn orders(&self, table: &str) -> bool {
        self.placements.get(table).is_some_and(|values| !values.is_empty())
    }

    /// Read one placement value of a declared table in its order, drawn by a seed from the values the
    /// preload wrote, through a client's ordered scan, a page of its entries or rows at a time (F168)
    ///
    /// # Arguments
    ///
    /// * `table` - The declared table
    /// * `rows` - Whether it reads whole rows rather than entries
    /// * `seed` - What draws the placement value
    /// * `clock` - The arm's clock
    /// * `seconds` - The arm's windows
    pub async fn order_once_client(
        &self,
        table: &str,
        rows: bool,
        seed: u64,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
    ) -> ScanEnd {
        let started = Instant::now();
        let Some(values) = self.placements.get(table).filter(|values| !values.is_empty()) else {
            return client_end(started, false, 0, 0, Some(format!("{table} has no placement value the preload wrote")));
        };
        // a placement value drawn by the seed, read whole
        #[allow(clippy::cast_possible_truncation)]
        let at = (seed % values.len() as u64) as usize;
        let (mut pages, mut read) = (0u64, 0u64);
        let outcome = self.order_value_client(table, &values[at], rows, started, clock, seconds, &mut pages, &mut read).await;
        match outcome {
            Ok(finished) => client_end(started, finished, pages, read, None),
            Err(failure) => client_end(started, false, pages, read, Some(failure)),
        }
    }

    /// Read every placement value of a declared table the preload wrote in its order, one after another from one a
    /// seed draws, through a client's ordered scans: the scan event's read of a declared table, which a table's
    /// scan beside a load is the size of (M27's exit)
    ///
    /// # Arguments
    ///
    /// * `table` - The declared table
    /// * `rows` - Whether it reads whole rows rather than entries
    /// * `seed` - What draws the value it begins at
    /// * `clock` - The arm's clock
    /// * `seconds` - The arm's windows
    pub async fn order_every_client(
        &self,
        table: &str,
        rows: bool,
        seed: u64,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
    ) -> ScanEnd {
        let started = Instant::now();
        let Some(values) = self.placements.get(table).filter(|values| !values.is_empty()) else {
            return client_end(started, false, 0, 0, Some(format!("{table} has no placement value the preload wrote")));
        };
        // every value once, from one the seed draws, each read whole before the next
        #[allow(clippy::cast_possible_truncation)]
        let first = (seed % values.len() as u64) as usize;
        let (mut pages, mut read) = (0u64, 0u64);
        for turn in 0..values.len() {
            let value = &values[(first + turn) % values.len()];
            match self.order_value_client(table, value, rows, started, clock, seconds, &mut pages, &mut read).await {
                Ok(true) => {}
                Ok(false) => return client_end(started, false, pages, read, None),
                Err(failure) => return client_end(started, false, pages, read, Some(failure)),
            }
        }
        client_end(started, true, pages, read, None)
    }

    /// Read one placement value of a declared table whole through a client's ordered scan, a take of its entries or
    /// rows at a time, and say whether it was read to its end before the arm's clock ran out
    ///
    /// Each take's wait is one of the arm's `scan` operations, and each page its tablets read is recorded as a scan's
    /// page under the member that answered it, with no time, which a client's answer does not carry
    /// ([item 451](../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The declared table
    /// * `value` - The placement value, as an ordered SCAN's `UNDER` names it
    /// * `rows` - Whether it reads whole rows rather than entries
    /// * `started` - When the read this is part of began
    /// * `clock` - The arm's clock
    /// * `seconds` - The arm's windows
    /// * `pages` - The pages its tablets read so far, added to
    /// * `read` - The entries or rows handed out so far, added to
    ///
    /// # Errors
    ///
    /// Why a value could not be read: its statement not bound, its scan not started, or a page refused.
    #[allow(clippy::too_many_arguments)]
    async fn order_value_client(
        &self,
        table: &str,
        value: &str,
        rows: bool,
        started: Instant,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
        pages: &mut u64,
        read: &mut u64,
    ) -> Result<bool, String> {
        // the statement that reads it, through the client of the scans' pages
        let query = format!("SCAN {table} UNDER {value}{}", if rows { " ROWS" } else { "" });
        let Some(client) = self.page_client() else {
            return Err("no member to read an ordered scan through".to_string());
        };
        let builder = match client.ordered_text(&query) {
            Ok((builder, _)) => builder.copies(self.copies.client_prefer()),
            Err(error) => return Err(format!("{query} could not be bound: {error:?}")),
        };
        // at the driver's level, if it names one (F180)
        let builder = match self.level {
            Some(level) => builder.latency(level),
            None => builder,
        };
        let mut running = match builder.start().await {
            Ok(running) => running,
            Err(error) => return Err(format!("{query} could not start: {error:?}")),
        };
        // what each page its tablets read was, kept so each is recorded under the member that answered it
        running.keep_page_facts();
        let kind = OpKind::Supplied(Arc::from(SCAN_KIND));
        // who answered each page, judged once its start has heard the client's first map
        let names = self.page_names(&client, table);
        let (mut asked_again, mut refused) = (0u64, 0u64);
        loop {
            // a scan stopped part way is dropped, which cancels the pages it has in flight
            if !clock.live() {
                return Ok(false);
            }
            let asked = Instant::now();
            let taken = running.next_page(ORDERED_TAKE).await;
            let waited = asked.elapsed();
            // the pages its tablets read for it, a take that failed or found the end included, and what the scan asked
            // again and what its copies refused since the take before
            let read_pages = running.take_page_facts();
            let stats = running.stats();
            let again = stats.asked_again.saturating_sub(asked_again);
            let refusals = stats.refused.saturating_sub(refused);
            (asked_again, refused) = (stats.asked_again, stats.refused);
            // a take hands out at least one entry or row, so the read's first is the one before which none was
            let first = *read == 0 && matches!(taken, Some(Ok(_)));
            record(seconds, clock, |window| {
                if matches!(taken, Some(Ok(_))) {
                    window.record(&kind, Outcome::Ok(waited));
                }
                let scan = window.scan_mut();
                for page in &read_pages {
                    scan.page(&names.member(&page.facts), &names.figures(&page.facts, page.rows, page.bytes));
                }
                count_asked_again(scan, again, refusals);
                if first {
                    scan.first_page_us.push(micros(started.elapsed()));
                }
            });
            *pages += read_pages.len() as u64;
            match taken {
                None => return Ok(true),
                Some(Err(error)) => return Err(format!("a page of {query} was refused: {error:?}")),
                Some(Ok(page)) => *read += page.len() as u64,
            }
        }
    }

    /// This driver, its scans reading a table by a path: through a client's pages, the client
    /// given or else the first member's (F154)
    ///
    /// # Arguments
    ///
    /// * `path` - Which way its scans read
    /// * `pages` - The client a scan's pages go through, routed by topology on a cluster
    #[must_use]
    pub fn with_path(mut self, path: ScanPath, pages: Option<Arc<Shoal<S>>>) -> Self {
        self.path = path;
        self.pages = pages;
        self
    }

    /// Which way this driver's scans read a table
    #[must_use]
    pub fn path(&self) -> ScanPath {
        self.path
    }

    /// Scan a table whole once by this driver's path: its members' admin walks, or a client's pages;
    /// or list a bucket whole, through a client's pages whatever the path, since no walk lists one
    /// ([F161](../../docs/src/features/bench-listings.md))
    ///
    /// # Arguments
    ///
    /// * `table` - The table, by the name the schema spells it, or a bucket by its marker's
    /// * `streams` - How many pages are in flight
    /// * `seed` - What a walk's tablets' order is drawn from; a client's scan draws its own
    /// * `clock` - The arm's clock
    /// * `seconds` - The windows a page is recorded in, one a second of the clock
    pub async fn scan_whole(
        &self,
        table: &str,
        streams: usize,
        seed: u64,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
    ) -> ScanEnd
    where
        S: Sync,
    {
        // a name no table has and a bucket does: a listing of it, a scan of its live objects (F161)
        if !S::table_names().contains(&table) && S::bucket_names().contains(&table) {
            return self.list_once_client(table, streams, clock, seconds).await;
        }
        match self.path {
            ScanPath::Walk => self.scan_once(table, streams, seed, clock, seconds).await,
            ScanPath::Pages => self.scan_once_client(table, streams, clock, seconds).await,
            ScanPath::Count => self.count_once_client(table, streams, clock, seconds).await,
        }
    }

    /// This driver, its scans reading the copies a choice prefers (X38)
    ///
    /// # Arguments
    ///
    /// * `copies` - Which copies its scans read, and how they share the tablets out
    #[must_use]
    pub fn with_copies(mut self, copies: ScanCopies) -> Self {
        self.copies = copies;
        self
    }

    /// The members this driver asks
    #[must_use]
    pub fn members(&self) -> &[ScanMember<S>] {
        &self.members
    }

    /// Which copies this driver's scans read
    #[must_use]
    pub fn copies(&self) -> ScanCopies {
        self.copies
    }

    /// Why a scan cannot be driven through these members, if it cannot: a cluster member whose build
    /// does not list `walk_class` among its admin reads would take a scan's pages as a driver's, and
    /// could shed a backfill's ([F116](../../docs/src/features/scan-admission.md))
    ///
    /// Only a member known as a cluster's is asked: a node alone answers no `Members` read, and runs
    /// no driver a scan could shed.
    pub async fn refuses(&self) -> Option<String> {
        for member in self.members.iter().filter(|member| member.node.is_some()) {
            let request = AdminRequest {
                op: shoal::uuid::Uuid::new_v4(),
                expected_version: 0,
                kind: AdminKind::Members,
            };
            // what its build answers, as its Members frame lists it
            let reads = match member.client.admin(&request).await {
                Ok(response) => match response.outcome {
                    Ok(AdminOutcome::Read(json)) => json.get("admin_reads").cloned(),
                    Ok(other) => return Some(format!("{} answered Members with {other:?}", member.name)),
                    Err(error) => return Some(format!("{} refused Members: {}", member.name, error.msg)),
                },
                Err(error) => return Some(format!("{} was not reached: {error:?}", member.name)),
            };
            let answers = reads
                .and_then(|reads| reads.as_array().cloned())
                .is_some_and(|reads| reads.iter().any(|read| read.as_str() == Some("walk_class")));
            if !answers {
                return Some(format!(
                    "{} is on a build that answers no walk class, so a scan's pages would be its drivers'",
                    member.name
                ));
            }
        }
        None
    }

    /// How many pages a scan keeps in flight when it is not told: two a shard of every member
    /// the topology lists, or [`DEFAULT_STREAMS`] when it lists none
    ///
    /// Through a client's pages this is a cap: the client's driver asks one page at a time of each
    /// executor unless a scan names more, so it keeps a page a shard in flight
    /// ([O182](../../docs/src/future-work/scans/one-stream-a-shard.md)).
    #[must_use]
    pub fn default_streams(&self) -> usize {
        // every member's shards, as any member's topology lists them
        let shards: usize = self
            .members
            .iter()
            .find_map(|member| member.client.topology())
            .map(|frame| frame.members.iter().map(|member| usize::from(member.shards)).sum())
            .unwrap_or(0);
        if shards == 0 {
            DEFAULT_STREAMS
        } else {
            shards * PAGES_A_SHARD
        }
    }

    /// The routes a scan reads its tablets by, from the first member that pushed a topology
    async fn routes(&self) -> Routes {
        // a member's first frame may still be on its way just after it connected
        for member in &self.members {
            if member.client.topology().is_none() {
                let _ = tokio::time::timeout(TOPOLOGY_WAIT, member.client.topology_changed(0)).await;
            }
            if let Some(frame) = member.client.topology() {
                return match RouteTable::from_frame(&frame) {
                    Some(table) => Routes::Table(Box::new(table)),
                    None => Routes::Alone,
                };
            }
        }
        Routes::Alone
    }

    /// The members a tablet's page may be asked of, in the order they are tried: its followers
    /// first, the one a tablet starts at spread by the tablet, then its leader
    ///
    /// # Arguments
    ///
    /// * `routes` - The routes
    /// * `table` - The table's identity
    /// * `tablet` - The tablet
    fn candidates(&self, routes: &Routes, table: TableId, tablet: u16) -> Vec<usize> {
        let routes = match routes {
            Routes::Table(routes) => routes,
            // a node alone holds every tablet
            Routes::Alone => return (0..self.members.len()).collect(),
        };
        // the holders this driver has a client of, by their index here
        let holders = self.holders_of(routes, table, tablet);
        let mut followers: Vec<usize> = holders
            .iter()
            .filter(|holder| holder.follows)
            .map(|holder| holder.member)
            .collect();
        let leaders: Vec<usize> = holders
            .iter()
            .filter(|holder| !holder.follows)
            .map(|holder| holder.member)
            .collect();
        // each tablet starts at another follower, so the tablets spread over them
        if !followers.is_empty() {
            let start = usize::from(tablet) % followers.len();
            followers.rotate_left(start);
        }
        followers.extend(leaders);
        // a tablet no holder of which this driver can reach is asked of every member, so its
        // refusal says why
        if followers.is_empty() {
            return (0..self.members.len()).collect();
        }
        followers
    }

    /// The members a tablet's page may be asked of, `first` first when it is among them and the
    /// rest in the order [`Self::candidates`] tries them: a dealt scan asks the member whose stream
    /// took the tablet up before any other (X38)
    ///
    /// # Arguments
    ///
    /// * `routes` - The routes
    /// * `table` - The table's identity
    /// * `tablet` - The tablet
    /// * `first` - The member to ask first, by its index here, if any
    fn candidates_from(&self, routes: &Routes, table: TableId, tablet: u16, first: Option<usize>) -> Vec<usize> {
        let mut candidates = self.candidates(routes, table, tablet);
        // moved to the front, never added: a member that holds no copy any more is asked nothing
        if let Some(at) = first.and_then(|first| candidates.iter().position(|member| *member == first)) {
            let member = candidates.remove(at);
            candidates.insert(0, member);
        }
        candidates
    }

    /// A tablet's copies this driver has a client of, in the routes' order, each with whether it
    /// follows, so is not the leader the routes prefer for the table
    ///
    /// # Arguments
    ///
    /// * `routes` - The route table
    /// * `table` - The table's identity
    /// * `tablet` - The tablet
    fn holders_of(&self, routes: &RouteTable, table: TableId, tablet: u16) -> Vec<Holder> {
        let leader = routes.leader(table, usize::from(tablet)).map(|addr| addr.node);
        routes
            .holders(usize::from(tablet))
            .filter_map(|member| {
                // a holder this driver has a client of, by its index here
                let node: NodeId = routes.members.get(usize::from(member))?.node;
                let at = self.members.iter().position(|ours| ours.node == Some(node))?;
                Some(Holder {
                    member: at,
                    follows: Some(node) != leader,
                })
            })
            .collect()
    }

    /// Which member each of a dealt scan's streams reads for: `streams` shared out over the members
    /// by their shards, as the topology lists them, at least one a member (X38)
    ///
    /// A scan's default streams, two a shard of every member, give each member two a shard of its
    /// own.
    ///
    /// # Arguments
    ///
    /// * `streams` - How many pages the scan keeps in flight
    fn lane_streams(&self, streams: usize) -> Vec<Option<usize>> {
        // each member's shards, one for a member the topology does not list
        let frame = self.members.iter().find_map(|member| member.client.topology());
        let shards: Vec<usize> = self
            .members
            .iter()
            .map(|ours| {
                frame
                    .as_ref()
                    .and_then(|frame| frame.members.iter().find(|member| Some(member.node) == ours.node))
                    .map_or(1, |member| usize::from(member.shards).max(1))
            })
            .collect();
        // each member's share, a stream a home
        share_streams(streams, &shards)
            .into_iter()
            .enumerate()
            .flat_map(|(member, share)| std::iter::repeat_n(Some(member), share))
            .collect()
    }

    /// Scan a table whole once: every tablet walked, `streams` pages in flight, every page
    /// recorded in the second it was answered
    ///
    /// Stops early, unfinished, once the clock does.
    ///
    /// # Arguments
    ///
    /// * `table` - The table, by the name the schema spells it
    /// * `streams` - How many pages are in flight
    /// * `seed` - What the tablets' order is drawn from
    /// * `clock` - The arm's clock
    /// * `seconds` - The windows a page is recorded in, one a second of the clock
    pub async fn scan_once(
        &self,
        table: &str,
        streams: usize,
        seed: u64,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
    ) -> ScanEnd {
        let started = Instant::now();
        let routes = self.routes().await;
        // every tablet once, in an order drawn from the seed, so every shard starts working
        let tablets = tablet_order(table, seed);
        let table_id = TableId::of(table);
        // one queue every stream shares, or every tablet dealt to a member's lane and each member's
        // streams its own (X38); a node alone holds every tablet, so nothing is dealt to it
        let (queue, homes) = match (&routes, self.copies) {
            (Routes::Table(table_routes), ScanCopies::Followers | ScanCopies::Leaders | ScanCopies::Voters) => {
                let lanes = deal(
                    &tablets,
                    |tablet| self.holders_of(table_routes, table_id, tablet),
                    self.members.len(),
                    self.copies,
                    seed,
                );
                let lanes = Lanes {
                    state: Mutex::new(LanesState { lanes, held: 0 }),
                    changed: tokio::sync::Notify::new(),
                    copies: self.copies,
                };
                (Queue::Lanes(lanes), self.lane_streams(streams))
            }
            _ => (Queue::Shared(TabletQueue::new(&tablets)), vec![None; streams.max(1)]),
        };
        let queue = Arc::new(queue);
        let routes = Arc::new(Mutex::new(Arc::new(routes)));
        let walked = Arc::new(AtomicUsize::new(0));
        let first = Arc::new(AtomicBool::new(false));
        let pages = Arc::new(AtomicUsize::new(0));
        let partitions = Arc::new(AtomicUsize::new(0));
        let failure: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let stopped = Arc::new(AtomicBool::new(false));
        let mut handles = Vec::with_capacity(homes.len());
        for (stream, home) in homes.into_iter().enumerate() {
            // each stream a driver of its own over the same members, their clients shared
            let driver = self.at_level(self.level);
            let table = table.to_string();
            let routes = routes.clone();
            let queue = queue.clone();
            let walked = walked.clone();
            let first = first.clone();
            let pages = pages.clone();
            let partitions = partitions.clone();
            let failure = failure.clone();
            let stopped = stopped.clone();
            let clock = clock.clone();
            let seconds = seconds.clone();
            handles.push(tokio::spawn(async move {
                let mut jitter = Seeded::stream(seed, &format!("scan/{table}/jitter/{stream}"));
                // sheds with no page answered between them, which a stream waits out past the first
                let mut sheds_in_a_row = 0u32;
                loop {
                    // the next walk nobody holds, until none is left or the scan stops
                    if !clock.live() || stopped.load(Ordering::Acquire) {
                        return;
                    }
                    let live = || clock.live() && !stopped.load(Ordering::Acquire);
                    let Some(Taken {
                        walk,
                        holders,
                        from_another,
                    }) = queue.take(home, live).await
                    else {
                        return;
                    };
                    // a tablet another member's lane held, counted as its member's (X38)
                    if let (true, Some(member)) = (from_another, home.and_then(|home| driver.members.get(home))) {
                        record(&seconds, &clock, |window| window.scan_mut().taken(&member.name, 1));
                    }
                    let walked_tablet = driver
                        .walk_tablet(
                            &table, table_id, walk, home, &routes, &clock, &seconds, &first, started, &pages,
                            &partitions,
                        )
                        .await;
                    match walked_tablet {
                        TabletEnd::Walked => {
                            walked.fetch_add(1, Ordering::AcqRel);
                            queue.done();
                            sheds_in_a_row = 0;
                        }
                        TabletEnd::Shed { walk, answered, asked } => {
                            // back for another stream, taken up where it stood, while this one
                            // moves on to a tablet another shard may answer
                            queue.put_back(asked, walk, holders);
                            sheds_in_a_row = if answered { 1 } else { sheds_in_a_row.saturating_add(1) };
                            // shed again with nothing answered between: its members are likely
                            // full, so it waits before it asks them anything more, longer the
                            // longer they stay full (O148)
                            if let Some(wait) = shed_wait(sheds_in_a_row) {
                                let spread = SHED_JITTER_US.max(u64::try_from(wait.as_micros() / 2).unwrap_or(u64::MAX));
                                tokio::time::sleep(wait + Duration::from_micros(jitter.below(spread))).await;
                            }
                        }
                        TabletEnd::Stopped => {
                            queue.done();
                            return;
                        }
                        TabletEnd::Failed(why) => {
                            // one tablet refused for good fails the scan, which stops it
                            failure.lock().expect("the scan's failure").get_or_insert(why);
                            stopped.store(true, Ordering::Release);
                            queue.done();
                            return;
                        }
                    }
                }
            }));
        }
        for handle in handles {
            let _ = handle.await;
        }
        // finished only once every tablet's walk reached its end, never because each was taken
        let failure = failure.lock().expect("the scan's failure").take();
        ScanEnd {
            finished: failure.is_none() && walked.load(Ordering::Acquire) == tablets.len(),
            pages: pages.load(Ordering::Acquire) as u64,
            partitions: partitions.load(Ordering::Acquire) as u64,
            took: started.elapsed(),
            failure,
        }
    }

    /// Scan a table whole once through the client's own scan, as a caller that is not an
    /// administrator reads it ([F146](../../docs/src/features/shql-scan.md),
    /// [F154](../../docs/src/features/bench-client-scans.md))
    ///
    /// The driver's client asks `SCAN <table>` and is handed its rows a page at a time: a cluster's
    /// client, routed by topology, asks each member's executors for the copies it dealt them, and a
    /// standalone node's its one node. Every page is recorded in the second it was handed out, with
    /// the time the driver waited for it, its rows and its body's bytes, under the member that answered
    /// it and whether that member led most of its tablets; the pages its scan asked again and the
    /// tablets a copy refused are counted beside. The end's `partitions` counts rows, since rows are
    /// what a client's scan hands out.
    ///
    /// Stops early, unfinished, once the clock does.
    ///
    /// # Arguments
    ///
    /// * `table` - The table, by the name the schema spells it
    /// * `streams` - The most pages in flight, under the client's one a shard by default
    /// * `clock` - The arm's clock
    /// * `seconds` - The windows a page is recorded in, one a second of the clock
    pub async fn scan_once_client(
        &self,
        table: &str,
        streams: usize,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
    ) -> ScanEnd
    where
        S: Sync,
    {
        let started = Instant::now();
        // the client its pages go through: a cluster's routed by topology, or the first member's
        let Some(client) = self.page_client() else {
            return client_end(started, false, 0, 0, Some("a scan has no member to ask".to_string()));
        };
        let scan = match S::parse_scan(&format!("SCAN {table}")) {
            Ok(scan) => scan,
            Err(error) => {
                return client_end(started, false, 0, 0, Some(format!("{table} cannot be scanned: {error}")));
            }
        };
        // at the driver's level, if it names one (F180)
        let builder = client.scan_shql(scan).copies(self.copies.client_prefer()).pages_in_flight(streams.max(1));
        let builder = match self.level {
            Some(level) => builder.latency(level),
            None => builder,
        };
        let running = match builder
            .start()
            .await
        {
            Ok(running) => running,
            Err(error) => return client_end(started, false, 0, 0, Some(format!("{}: {error:?}", self.alone()))),
        };
        // a client's scan hands out rows, which its partitions are counted as, as its end counts them
        self.client_pages(&client, running, table, |page| page.len() as u64, clock, seconds, started)
            .await
    }

    /// Count a table once through a client's pages, `SCAN COUNT(*)`, each page answering its part as a
    /// partial and none handing a row out ([F156](../../docs/src/features/shard-aggregates.md))
    ///
    /// The scan's pages are recorded as a scan's of rows are, each page's rows the rows it counted, so a
    /// count and a scan of the same table read side by side.
    ///
    /// # Arguments
    ///
    /// * `table` - The table, by name
    /// * `streams` - How many pages the count has in flight at once
    /// * `clock` - The arm's clock, which a stopped count is dropped by
    /// * `seconds` - The windows a page is recorded in, one a second of the clock
    pub async fn count_once_client(
        &self,
        table: &str,
        streams: usize,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
    ) -> ScanEnd
    where
        S: Sync,
    {
        let started = Instant::now();
        let Some(client) = self.page_client() else {
            return client_end(started, false, 0, 0, Some("a count has no member to ask".to_string()));
        };
        let scan = match S::parse_scan(&format!("SCAN COUNT(*) FROM {table}")) {
            Ok(scan) => scan,
            Err(error) => {
                return client_end(started, false, 0, 0, Some(format!("{table} cannot be counted: {error}")));
            }
        };
        // at the driver's level, if it names one (F180)
        let builder = client.aggregate_shql(scan).copies(self.copies.client_prefer()).pages_in_flight(streams.max(1));
        let builder = match self.level {
            Some(level) => builder.latency(level),
            None => builder,
        };
        let running = match builder
            .start()
            .await
        {
            Ok(running) => running,
            Err(error) => return client_end(started, false, 0, 0, Some(format!("{}: {error:?}", self.alone()))),
        };
        // each page's partial counts the rows it read, none of them handed out
        self.client_pages(
            &client,
            running,
            table,
            |page: &[shoal::aggregates::Partial]| page.iter().map(|partial| partial.rows).sum(),
            clock,
            seconds,
            started,
        )
        .await
    }

    /// List a bucket once through a client's pages, every page recorded under the member that answered it
    /// and whether it led most of the tablets it read, its entries counted as its rows
    /// ([F161](../../docs/src/features/bench-listings.md))
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket, by its marker's name
    /// * `streams` - How many pages the listing has in flight at once
    /// * `clock` - The arm's clock, which a stopped listing is dropped by
    /// * `seconds` - The windows a page is recorded in, one a second of the clock
    pub async fn list_once_client(
        &self,
        bucket: &str,
        streams: usize,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
    ) -> ScanEnd
    where
        S: Sync,
    {
        let started = Instant::now();
        let Some(client) = self.page_client() else {
            return client_end(started, false, 0, 0, Some("a listing has no member to ask".to_string()));
        };
        // the bucket by its name, and the table its pages read, which their leaders are judged by
        let Some((_, id)) = S::bucket_ids().into_iter().find(|(name, _)| *name == bucket) else {
            return client_end(started, false, 0, 0, Some(format!("{bucket} is not a bucket of this schema")));
        };
        let objects = S::object_queries(id).map_or(bucket, |ops| ops.object_table());
        // at the driver's level, if it names one (F180)
        let builder = client.listing(id).copies(self.copies.client_prefer()).pages_in_flight(streams.max(1));
        let builder = match self.level {
            Some(level) => builder.latency(level),
            None => builder,
        };
        let running = match builder
            .start()
            .await
        {
            Ok(running) => running,
            Err(error) => return client_end(started, false, 0, 0, Some(format!("{}: {error:?}", self.alone()))),
        };
        // a listing hands out entries, which its rows and partitions are counted as
        self.client_pages(&client, running, objects, |page| page.len() as u64, clock, seconds, started)
            .await
    }

    /// The client a scan's pages go through: a cluster's routed by topology, or the first member's
    fn page_client(&self) -> Option<Arc<Shoal<S>>> {
        self.pages
            .clone()
            .or_else(|| self.members.first().map(|member| member.client.clone()))
    }

    /// The name a scan's page is recorded under when its member is not known: the first member's
    fn alone(&self) -> String {
        self.members.first().map_or_else(|| "alone".to_string(), |member| member.name.clone())
    }

    /// Who answered a client's pages of a table: every member's name by its node, and the routes the client has
    /// heard, which a scan reads once its start has heard the client's first map
    ///
    /// # Arguments
    ///
    /// * `client` - The client the scan's pages go through
    /// * `table` - The table, by name
    fn page_names(&self, client: &Shoal<S>, table: &str) -> PageNames {
        PageNames {
            names: self
                .members
                .iter()
                .filter_map(|member| member.node.map(|node| (node, member.name.clone())))
                .collect(),
            alone: self.alone(),
            routes: client.topology().as_ref().and_then(RouteTable::from_frame),
            table: TableId::of(table),
        }
    }

    /// Read a client's scan to its end page by page, recording each page under the member that answered it
    /// and whether it led most of the tablets it read
    ///
    /// # Arguments
    ///
    /// * `client` - The client the scan's pages go through
    /// * `running` - The scan, started
    /// * `table` - The table, by name
    /// * `rows_of` - How many rows a page read, handed out or counted
    /// * `clock` - The arm's clock, which a stopped scan is dropped by
    /// * `seconds` - The windows a page is recorded in, one a second of the clock
    /// * `started` - When the scan began
    #[allow(clippy::too_many_arguments)]
    async fn client_pages<T>(
        &self,
        client: &Shoal<S>,
        mut running: shoal::client::scans::Scan<'_, S, T>,
        table: &str,
        rows_of: impl Fn(&[T]) -> u64,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
        started: Instant,
    ) -> ScanEnd
    where
        S: Sync,
    {
        let kind = OpKind::Supplied(Arc::from(SCAN_KIND));
        // who answered each page, judged once its start has heard the client's first map
        let names = self.page_names(client, table);
        let (mut pages, mut rows, mut bytes) = (0u64, 0u64, 0u64);
        let (mut refused, mut asked_again) = (0u64, 0u64);
        loop {
            // a scan stopped part way is dropped, which cancels the pages it has in flight
            if !clock.live() {
                return client_end(started, false, pages, rows, None);
            }
            let asked = Instant::now();
            match running.next_page_with_facts().await {
                None => return client_end(started, true, pages, rows, None),
                Some(Err(error)) => {
                    return client_end(
                        started,
                        false,
                        pages,
                        rows,
                        Some(format!("a page of the scan was refused: {error:?}")),
                    );
                }
                Some(Ok((page, facts))) => {
                    let waited = asked.elapsed();
                    let stats = running.stats();
                    let read = rows_of(&page);
                    // the member that answered it and its rows, which its partitions are counted as, as its end counts
                    // them, and whether it led most of the tablets it read
                    let member = names.member(&facts);
                    let figures = names.figures(&facts, read, stats.bytes.saturating_sub(bytes));
                    // what the scan asked again and what its copies refused since the page before
                    let again = stats.asked_again.saturating_sub(asked_again);
                    let refusals = stats.refused.saturating_sub(refused);
                    (bytes, asked_again, refused) = (stats.bytes, stats.asked_again, stats.refused);
                    record(seconds, clock, |window| {
                        window.record(&kind, Outcome::Ok(waited));
                        let scan = window.scan_mut();
                        scan.page(&member, &figures);
                        // the tablets its stream took from another member's lane, which its walk counts too (O187)
                        if facts.taken > 0 {
                            scan.taken(&member, facts.taken as u64);
                        }
                        count_asked_again(scan, again, refusals);
                        if pages == 0 {
                            scan.first_page_us.push(micros(started.elapsed()));
                        }
                    });
                    pages += 1;
                    rows += read;
                }
            }
        }
    }

    /// Walk one tablet on from where its walk stood, page by page, its floor raised by every page,
    /// until it reaches its end or a shard sheds a page
    ///
    /// # Arguments
    ///
    /// * `table` - The table, by name
    /// * `table_id` - Its identity, for its leader's route
    /// * `walk` - The tablet's walk, as far as it went
    /// * `home` - The member the stream reads for, asked first, or none for a shared queue's
    /// * `routes` - The routes, read again when a member holds no copy any more
    /// * `clock` - The arm's clock
    /// * `seconds` - Where each page is recorded
    /// * `first` - Whether the scan's first page was answered yet
    /// * `started` - When the scan began
    /// * `pages` - The scan's pages so far
    /// * `partitions` - The scan's partitions so far
    #[allow(clippy::too_many_arguments)]
    async fn walk_tablet(
        &self,
        table: &str,
        table_id: TableId,
        mut walk: TabletWalk,
        home: Option<usize>,
        routes: &Arc<Mutex<Arc<Routes>>>,
        clock: &Arc<ArmClock>,
        seconds: &Arc<Mutex<Vec<Window>>>,
        first: &AtomicBool,
        started: Instant,
        pages: &AtomicUsize,
        partitions: &AtomicUsize,
    ) -> TabletEnd {
        let kind = OpKind::Supplied(Arc::from(SCAN_KIND));
        let tablet = walk.tablet;
        // its holders as the routes are now, whichever stream asked it before
        let current = routes.lock().expect("the routes").clone();
        let mut candidates = self.candidates_from(&current, table_id, tablet, home);
        // its time unanswered counts only while a stream asks it, never while it waits in the queue
        let mut asking_since = Instant::now();
        let mut answered = false;
        loop {
            if !clock.live() {
                return TabletEnd::Stopped;
            }
            let member = &self.members[candidates[walk.at % candidates.len()]];
            // asked as a scan's page, so it never takes a driver's admission (F116)
            let ask = AdminKind::Walk {
                table: table.to_string(),
                tablet,
                low: None,
                high: None,
                after: walk.after,
                limit: None,
                bytes: None,
                at_least: walk.floor,
                class: Some(WalkClass::Scan),
                fields: None,
            };
            let sent = Instant::now();
            let asked = ask_page(member, ask).await;
            match asked {
                Asked::Page(answer) => {
                    // the page, in the second it was answered, and the scan's first if it is, with
                    // how long its tablet went unanswered before it (item 355)
                    let latency = sent.elapsed();
                    let figures = figures_of(&answer);
                    let unanswered = walk.unanswered + asking_since.elapsed();
                    record(seconds, clock, |window| {
                        window.record(&kind, Outcome::Ok(latency));
                        window.scan_mut().unanswered(unanswered);
                        window.scan_mut().page(&member.name, &figures);
                        if !first.swap(true, Ordering::AcqRel) {
                            window.scan_mut().first_page_us.push(micros(started.elapsed()));
                        }
                    });
                    pages.fetch_add(1, Ordering::AcqRel);
                    partitions.fetch_add(answer.keys.len(), Ordering::AcqRel);
                    // the walk moves past the page, its floor never lowered
                    walk.floor = walk.floor.max(answer.boundary);
                    walk.after = answer.next;
                    walk.unanswered = Duration::ZERO;
                    asking_since = Instant::now();
                    answered = true;
                    if walk.after.is_none() {
                        return TabletEnd::Walked;
                    }
                }
                Asked::Shed => {
                    // back to the queue where it stands, so another tablet is asked meanwhile
                    record(seconds, clock, |window| {
                        window.record(&kind, Outcome::Retried);
                        window.scan_mut().shed += 1;
                    });
                    // unless it has gone unanswered so long that the check below gives it up
                    let unanswered = walk.unanswered + asking_since.elapsed();
                    if unanswered <= GIVE_UP {
                        walk.unanswered = unanswered;
                        let asked = candidates[walk.at % candidates.len()];
                        return TabletEnd::Shed { walk, answered, asked };
                    }
                }
                Asked::Wait(code, message) => {
                    // a copy that cannot answer yet, or a member not reached: another holder, after a while
                    record(seconds, clock, |window| {
                        window.record(&kind, Outcome::Retried);
                        window.scan_mut().wait(&code, message);
                    });
                    walk.at += 1;
                    tokio::time::sleep(RETRY_AFTER).await;
                }
                Asked::Stale(message) => {
                    // the topology moved: its holders as they are now, from the first again
                    record(seconds, clock, |window| {
                        window.record(&kind, Outcome::Retried);
                        window.scan_mut().wait("StaleTopology", message);
                    });
                    let fresh = Arc::new(self.routes().await);
                    *routes.lock().expect("the routes") = fresh.clone();
                    candidates = self.candidates_from(&fresh, table_id, tablet, home);
                    walk.at = 0;
                    tokio::time::sleep(RETRY_AFTER).await;
                }
                Asked::Refused(why) => {
                    record(seconds, clock, |window| {
                        window.record(
                            &kind,
                            Outcome::Failed {
                                code: "Refused".to_string(),
                                message: why.clone(),
                            },
                        );
                    });
                    return TabletEnd::Failed(format!("tablet {tablet} of {table}: {why}"));
                }
            }
            // unanswered the whole time streams asked it, its time queued apart
            if walk.unanswered + asking_since.elapsed() > GIVE_UP {
                let why = format!("tablet {tablet} of {table}: a page went unanswered for {GIVE_UP:?}");
                let unanswered = walk.unanswered + asking_since.elapsed();
                record(seconds, clock, |window| {
                    window.scan_mut().unanswered(unanswered);
                    window.record(
                        &kind,
                        Outcome::Failed {
                            code: "GaveUp".to_string(),
                            message: why.clone(),
                        },
                    );
                });
                return TabletEnd::Failed(why);
            }
        }
    }

    /// Run one scan arm until its time is up or it is stopped: whole scans back to back
    ///
    /// # Arguments
    ///
    /// * `arm` - The arm
    /// * `warmup` - How long it runs before it is measured
    /// * `duration` - How long it is measured
    /// * `seed` - The run's seed, which each scan's order is drawn from
    /// * `stream_name` - The name the scan's draws are taken under, the arm's id and run
    /// * `clock` - The arm's clock, started by the caller
    /// * `progress` - Where each second is sent
    #[allow(clippy::too_many_arguments)]
    pub async fn run_arm(
        &self,
        arm: &ScanArm,
        warmup: Duration,
        duration: Duration,
        seed: u64,
        stream_name: &str,
        clock: Arc<ArmClock>,
        progress: &Progress,
    ) -> ArmOutcome {
        let seconds: Arc<Mutex<Vec<Window>>> = Arc::new(Mutex::new(Vec::new()));
        let streams = arm.streams.unwrap_or_else(|| self.default_streams()).max(1);
        // each second reported as it closes, with how busy the driver was
        let done = Arc::new(AtomicBool::new(false));
        let reporter = report_seconds(seconds.clone(), clock.clone(), progress.clone(), done.clone(), warmup, duration);
        // whole scans back to back, each drawn its own order, until the clock stops
        let mut round = 0u64;
        while clock.live() {
            let draw = Seeded::stream(seed, &format!("{stream_name}/{round}")).next_u64();
            // a list arm lists its bucket, whatever a table may be called (F161), and an ordered arm reads a
            // placement value of its table in order (F168)
            let end = if arm.list {
                self.list_once_client(&arm.table, streams, &clock, &seconds).await
            } else if arm.ordered {
                self.order_once_client(&arm.table, arm.rows, draw, &clock, &seconds).await
            } else {
                self.scan_whole(&arm.table, streams, draw, &clock, &seconds).await
            };
            round += 1;
            if end.finished {
                record_whole(&seconds, &clock, end.took);
            }
            if let Some(failure) = end.failure {
                progress.log(format!("a scan of {} failed: {failure}", arm.table));
                // a refusal for good would only be met again, so the arm ends with it
                clock.stop(&format!("a scan failed: {failure}"));
            }
        }
        done.store(true, Ordering::Relaxed);
        let cpu = reporter.await.unwrap_or_default();
        let seconds = std::mem::take(&mut *seconds.lock().expect("the scan's seconds"));
        ArmOutcome {
            seconds,
            cpu,
            ended_early: clock.ended_early(),
            deadline: clock.deadline(),
            feeds: Vec::new(),
        }
    }
}

/// Ask one page of a member, once
///
/// # Arguments
///
/// * `member` - The member
/// * `kind` - The walk's page
async fn ask_page<S>(member: &ScanMember<S>, kind: AdminKind) -> Asked
where
    S: QuerySupport + Send + Sync + 'static,
{
    let request = AdminRequest {
        op: shoal::uuid::Uuid::new_v4(),
        expected_version: 0,
        kind,
    };
    // a member restarting drops its connections, and is asked again once it is back
    let response = match member.client.admin(&request).await {
        Ok(response) => response,
        Err(error) => return Asked::Wait("Unreached".to_string(), format!("{}: {error:?}", member.name)),
    };
    match response.outcome {
        Ok(AdminOutcome::Read(json)) => match serde_json::from_value::<WalkAnswer>(json) {
            Ok(answer) => Asked::Page(Box::new(answer)),
            Err(error) => Asked::Refused(format!("{} answered a page that does not read: {error}", member.name)),
        },
        Ok(other) => Asked::Refused(format!("{} answered a walk with {other:?}", member.name)),
        Err(error) => match error.code() {
            ErrorCode::Shedding => Asked::Shed,
            // a copy starting, installing, behind its floor or set aside is asked of another
            code @ (ErrorCode::Unavailable | ErrorCode::Timeout | ErrorCode::Quarantined) => {
                Asked::Wait(format!("{code:?}"), format!("{}: {}", member.name, error.msg))
            }
            ErrorCode::StaleTopology => Asked::Stale(format!("{}: {}", member.name, error.msg)),
            code => Asked::Refused(format!("{} refused a page: {} ({code:?})", member.name, error.msg)),
        },
    }
}

/// What a page's answer held, as a scan's window counts it
///
/// # Arguments
///
/// * `answer` - The page
fn figures_of(answer: &WalkAnswer) -> PageFigures {
    PageFigures {
        partitions: answer.keys.len() as u64,
        rows: answer.rows.iter().map(|rows| u64::from(*rows)).sum(),
        bytes: answer.bytes,
        resident: u64::from(answer.resident),
        archived: u64::from(answer.archived),
        reprobed: u64::from(answer.reprobed),
        // a walk's answer says how long it held and read, as a client's page's never does
        times: Some(PageTimes {
            held_us: answer.held_us,
            read_us: answer.read_us,
            queued_us: answer.queued_us,
            paced_us: answer.paced_us,
        }),
        led: answer.led == Some(true),
    }
}

/// Who answered a client's pages, read off the facts each page carries: a member by its node, and whether it led most
/// of the tablets a page read by the route table the scan's start heard ([F154](../../docs/src/features/bench-client-scans.md),
/// [item 451](../../docs/src/appendix/resolved/ordered-pages-recorded-by-tablet.md))
struct PageNames {
    /// Each member's name by its node
    names: BTreeMap<NodeId, String>,
    /// The name a page asked of the client's endpoints is recorded under: the first member's
    alone: String,
    /// The leaders a page is judged by, none on a node alone
    routes: Option<RouteTable>,
    /// The table the pages read
    table: TableId,
}

impl PageNames {
    /// The member that answered a page: its node's name, or the node itself for one no member names, or the first
    /// member's for a page asked of the client's endpoints
    ///
    /// # Arguments
    ///
    /// * `facts` - What the page was
    fn member(&self, facts: &PageFacts) -> String {
        facts.node.map_or_else(
            || self.alone.clone(),
            |node| self.names.get(&node).cloned().unwrap_or_else(|| node.to_string()),
        )
    }

    /// Whether the member that answered a page was the preferred leader of most of the tablets it read
    ///
    /// # Arguments
    ///
    /// * `facts` - What the page was
    fn led(&self, facts: &PageFacts) -> bool {
        let (Some(routes), Some(node)) = (&self.routes, facts.node) else {
            return false;
        };
        // the tablets it read whose preferred leader is the node it was asked of
        let leading = facts
            .tablets
            .iter()
            .filter(|read| {
                routes
                    .leader(self.table, usize::from(read.tablet))
                    .is_some_and(|leader| leader.node == node)
            })
            .count();
        leading * 2 > facts.tablets.len()
    }

    /// What a client's page held, as a scan's window counts it: its rows, which its partitions are counted as, its
    /// bytes and whether its member led, and no time, which a client's answer does not carry
    ///
    /// # Arguments
    ///
    /// * `facts` - What the page was
    /// * `rows` - The rows it handed out or counted
    /// * `bytes` - Its answer's bytes, as its scan counts them
    fn figures(&self, facts: &PageFacts, rows: u64, bytes: u64) -> PageFigures {
        PageFigures {
            partitions: rows,
            rows,
            bytes,
            led: self.led(facts),
            ..PageFigures::default()
        }
    }
}

/// Count what a client's scan asked again and what its copies refused since its last page was recorded, as a walk's
/// sheds and waits are counted (F154)
///
/// # Arguments
///
/// * `scan` - The scan's window
/// * `again` - The pages it asked again
/// * `refusals` - The tablets its copies refused, each asked of another
fn count_asked_again(scan: &mut ScanWindow, again: u64, refusals: u64) {
    scan.shed += again;
    if refusals > 0 {
        scan.waited += refusals;
        *scan.waits.entry("Refused".to_string()).or_default() += refusals;
        scan.wait_samples
            .entry("Refused".to_string())
            .or_insert_with(|| "a copy refused a tablet, which was asked of another".to_string());
    }
}

/// A duration in whole microseconds, saturating
///
/// # Arguments
///
/// * `took` - The duration
fn micros(took: Duration) -> u64 {
    u64::try_from(took.as_micros()).unwrap_or(u64::MAX)
}

/// Count a whole scan that ended now, in the window of the clock's current second
///
/// # Arguments
///
/// * `seconds` - The windows, one a second
/// * `clock` - The arm's clock
/// * `took` - How long the scan took
pub fn record_whole(seconds: &Mutex<Vec<Window>>, clock: &ArmClock, took: Duration) {
    record(seconds, clock, |window| {
        let scan = window.scan_mut();
        scan.scans += 1;
        scan.whole_us.push(micros(took));
    });
}

/// Record something in the window of the clock's current second
///
/// # Arguments
///
/// * `seconds` - The windows, one a second
/// * `clock` - The arm's clock
/// * `what` - What to record
fn record(seconds: &Mutex<Vec<Window>>, clock: &ArmClock, what: impl FnOnce(&mut Window)) {
    // the second's window, made if it is the first thing recorded in it
    let second = clock.second();
    let mut windows = seconds.lock().expect("the scan's seconds");
    while windows.len() <= second {
        windows.push(Window::default());
    }
    what(&mut windows[second]);
}

/// Send each second of a scan arm as it closes, and keep how busy the driver was in it
///
/// # Arguments
///
/// * `seconds` - The arm's windows
/// * `clock` - The arm's clock
/// * `progress` - Where each second is sent
/// * `done` - Set once the arm is over
/// * `warmup` - How long the arm warms up
/// * `duration` - How long it is measured
fn report_seconds(
    seconds: Arc<Mutex<Vec<Window>>>,
    clock: Arc<ArmClock>,
    progress: Progress,
    done: Arc<AtomicBool>,
    warmup: Duration,
    duration: Duration,
) -> tokio::task::JoinHandle<Vec<f64>> {
    let warmup_secs = warmup.as_secs() as usize;
    let measured_end = warmup_secs + duration.as_secs() as usize;
    tokio::spawn(async move {
        let mut cpu = Vec::new();
        let mut ticks = crate::driver::cpu_ticks();
        let mut reported = 0usize;
        while !done.load(Ordering::Relaxed) {
            // a little past each second's end, so its last page is in
            let next = clock.started() + Duration::from_secs(reported as u64 + 1);
            tokio::time::sleep_until(tokio::time::Instant::from_std(next) + Duration::from_millis(5)).await;
            let now = crate::driver::cpu_ticks();
            let busy = match (ticks, now) {
                (Some(before), Some(after)) => {
                    after.saturating_sub(before) as f64 / crate::driver::TICKS_PER_SEC * 100.0
                }
                _ => 0.0,
            };
            ticks = now;
            cpu.push(busy);
            let phase = if reported < warmup_secs {
                SecondPhase::Warmup
            } else if reported < measured_end {
                SecondPhase::Measure
            } else {
                SecondPhase::Drain
            };
            let summary = seconds
                .lock()
                .expect("the scan's seconds")
                .get(reported)
                .map(|window| window.summary(Duration::from_secs(1)))
                .unwrap_or_default();
            progress.send(BenchEvent::Second(SecondSample {
                at: reported as u64,
                phase,
                summary,
                driver_cpu_pct: busy,
            }));
            reported += 1;
        }
        cpu
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stream shed once moves on at once, shed twice waits 2 ms, and every shed after that
    /// doubles its wait up to 64 ms however long its members stay full
    /// ([O148](../../docs/src/appendix/optimizations.md#o148-a-scan-driver-asked-a-shed-page-again-every-2-ms-beside-pages-paced-for-tens))
    #[test]
    fn a_shed_streams_wait_doubles_to_its_most() {
        // none after a shed alone, the first wait after the second
        assert_eq!(shed_wait(0), None);
        assert_eq!(shed_wait(1), None);
        assert_eq!(shed_wait(2), Some(SHED_AFTER));
        // doubled by every shed past it, up to its most and never past it
        assert_eq!(shed_wait(3), Some(Duration::from_millis(4)));
        assert_eq!(shed_wait(6), Some(Duration::from_millis(32)));
        assert_eq!(shed_wait(7), Some(SHED_MOST));
        assert_eq!(shed_wait(u32::MAX), Some(SHED_MOST));
    }

    /// A walk put back is taken again after every walk that waited before it, its cursor, its
    /// floor and its candidate as it left them (O139)
    #[tokio::test]
    async fn a_tablet_put_back_resumes_at_its_cursor() {
        let queue = TabletQueue::new(&[3, 1, 2]);
        // the first walk is taken, moved on, and put back as a shed would put it
        let mut walk = queue.take(|| true).await.expect("a walk waits");
        assert_eq!(walk.tablet, 3);
        walk.after = Some(40);
        walk.floor = Some(7);
        walk.at = 1;
        walk.unanswered = Duration::from_millis(3);
        queue.put_back(walk);
        // the walks that waited come first, untouched, then it, where it stood
        let mut order = Vec::new();
        for _ in 0..3 {
            order.push(queue.take(|| true).await.expect("a walk waits"));
        }
        assert_eq!(order.iter().map(|walk| walk.tablet).collect::<Vec<_>>(), vec![1, 2, 3]);
        assert_eq!(order[0], TabletWalk::new(1));
        assert_eq!(order[1], TabletWalk::new(2));
        assert_eq!(order[2].after, Some(40));
        assert_eq!(order[2].floor, Some(7));
        assert_eq!(order[2].at, 1);
        assert_eq!(order[2].unanswered, Duration::from_millis(3));
    }

    /// Every walk is taken once, and the queue ends only once no stream holds one, or once the
    /// scan is over
    #[tokio::test]
    async fn the_queue_ends_once_no_walk_is_held() {
        let queue = TabletQueue::new(&[5, 6]);
        let first = queue.take(|| true).await.expect("a walk");
        let second = queue.take(|| true).await.expect("a walk");
        assert_eq!((first.tablet, second.tablet), (5, 6));
        // two are held, so a stream would wait for them; a scan that is over lets it go
        assert!(queue.take(|| false).await.is_none());
        // one ends and one is held still: still not over
        queue.done();
        assert!(queue.take(|| false).await.is_none());
        queue.done();
        // nothing waits and nothing is held: every walk is over
        assert!(queue.take(|| true).await.is_none());
    }

    /// A stream with nothing to take waits for a walk another stream puts back, and takes it up
    /// where it stood
    #[tokio::test]
    async fn a_stream_waits_for_a_walk_another_puts_back() {
        let queue = Arc::new(TabletQueue::new(&[9]));
        let mut held = queue.take(|| true).await.expect("the one walk");
        // another stream asks while the only walk is held
        let waiting = {
            let queue = queue.clone();
            tokio::spawn(async move { queue.take(|| true).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished(), "a stream ended while a walk could still be put back");
        // the walk is put back moved on a page, and the waiting stream takes it so
        held.after = Some(3);
        queue.put_back(held);
        let taken = waiting.await.expect("the waiting stream").expect("the walk put back");
        assert_eq!((taken.tablet, taken.after), (9, Some(3)));
        queue.done();
        assert!(queue.take(|| true).await.is_none());
    }

    /// The leader of a tablet in a cluster of three members, each holding every tablet, as the
    /// lab's europa at a lead weight of two leads most groups: member 0 leads half the tablets,
    /// members 1 and 2 a quarter each
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn leader_of(tablet: u16) -> usize {
        match tablet % 4 {
            0 | 2 => 0,
            1 => 1,
            _ => 2,
        }
    }

    /// A tablet's three copies, each following unless it is the tablet's leader
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn three_copies(tablet: u16) -> Vec<Holder> {
        (0..3)
            .map(|member| Holder {
                member,
                follows: member != leader_of(tablet),
            })
            .collect()
    }

    /// A tablet dealt to a lane, its copies as the test names them
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `holders` - Its copies, as `(member, follows)`
    fn dealt(tablet: u16, holders: &[(usize, bool)]) -> Dealt {
        Dealt {
            walk: TabletWalk::new(tablet),
            holders: holders
                .iter()
                .map(|(member, follows)| Holder {
                    member: *member,
                    follows: *follows,
                })
                .collect(),
        }
    }

    /// Under followers every tablet is dealt to one of its followers, the members' lanes even to a
    /// tablet however unevenly the leads fall; a tablet only its leader can be asked for goes to its
    /// leader, and one with no copy the driver can ask to the member dealt the fewest (X38)
    #[test]
    fn a_scan_deals_its_tablets_evenly_over_followers() {
        let order = tablet_order("Big", 7);
        // the last tablet's followers are out of reach, and the one before has no copy in reach
        let holders = |tablet: u16| match tablet {
            4095 => vec![Holder { member: 2, follows: false }],
            4094 => Vec::new(),
            tablet => three_copies(tablet),
        };
        let lanes = deal(&order, holders, 3, ScanCopies::Followers, 7);
        let lens: Vec<usize> = lanes.iter().map(VecDeque::len).collect();
        assert_eq!(lens.iter().sum::<usize>(), TABLET_COUNT);
        assert!(lens.iter().max().unwrap() - lens.iter().min().unwrap() <= 1, "{lens:?}");
        // no tablet is dealt to a copy that leads while a follower can be asked
        for (member, lane) in lanes.iter().enumerate() {
            for dealt in lane {
                let mine = dealt.holders.iter().find(|holder| holder.member == member);
                match dealt.walk.tablet {
                    4095 => assert_eq!(member, 2, "the tablet only its leader can be asked for"),
                    4094 => assert!(dealt.holders.is_empty()),
                    tablet => assert!(mine.is_some_and(|holder| holder.follows), "tablet {tablet} dealt to its leader {member}"),
                }
            }
        }
        // and the same seed deals the same lanes
        assert_eq!(lanes, deal(&order, holders, 3, ScanCopies::Followers, 7));
    }

    /// Under voters every tablet is dealt to any of its copies, the lanes even, and a share of them
    /// to the copy that leads, near the third the copies' count makes it (X38)
    #[test]
    fn voters_deal_over_every_copy() {
        let order = tablet_order("Big", 7);
        let lanes = deal(&order, three_copies, 3, ScanCopies::Voters, 7);
        let lens: Vec<usize> = lanes.iter().map(VecDeque::len).collect();
        assert!(lens.iter().max().unwrap() - lens.iter().min().unwrap() <= 1, "{lens:?}");
        let led: usize = lanes
            .iter()
            .enumerate()
            .map(|(member, lane)| lane.iter().filter(|dealt| leader_of(dealt.walk.tablet) == member).count())
            .sum();
        assert!((TABLET_COUNT / 5..TABLET_COUNT / 2).contains(&led), "{led} of {TABLET_COUNT} dealt to their leader");
    }

    /// A member takes its own lane's front first; once its lane is empty it takes, from the back of
    /// the longest other lane, a tablet it holds a copy of, and never one it holds none of (X38)
    #[test]
    fn a_member_out_of_tablets_takes_one_it_holds_a_copy_of() {
        let mut lanes = vec![
            VecDeque::from([dealt(1, &[(0, true)])]),
            VecDeque::from([dealt(10, &[(1, true), (2, false)]), dealt(11, &[(0, true), (1, false)]), dealt(13, &[(1, true)])]),
            VecDeque::from([dealt(12, &[(0, true), (2, false)])]),
        ];
        // its own share first, never another's
        let (own, from_another) = take_from_lanes(&mut lanes, 0, ScanCopies::Voters).expect("its own");
        assert_eq!((own.walk.tablet, from_another), (1, false));
        // then the longest lane's last tablet it holds a copy of, past one it holds none of
        let (taken, from_another) = take_from_lanes(&mut lanes, 0, ScanCopies::Voters).expect("another's");
        assert_eq!((taken.walk.tablet, from_another), (11, true));
        // the longest lane holds nothing it has a copy of, so the next longest's
        let (taken, _) = take_from_lanes(&mut lanes, 0, ScanCopies::Voters).expect("another's");
        assert_eq!(taken.walk.tablet, 12);
        // and what is left it holds no copy of
        assert!(take_from_lanes(&mut lanes, 0, ScanCopies::Voters).is_none());
        assert_eq!(lanes[1].len(), 2);
    }

    /// Under followers a member that has read its own share takes a tablet it follows from anywhere
    /// before one it leads, where voters take whatever is last in the longest lane (X38)
    #[test]
    fn followers_take_a_led_tablet_only_once_none_followed_is_left() {
        let lanes = || {
            vec![
                VecDeque::new(),
                VecDeque::from([dealt(21, &[(0, true), (1, false)]), dealt(20, &[(0, false), (1, true)])]),
                VecDeque::from([dealt(22, &[(0, false), (2, true)])]),
            ]
        };
        // followers: the one it follows, then the ones it leads
        let mut followed = lanes();
        let order: Vec<u16> = std::iter::from_fn(|| take_from_lanes(&mut followed, 0, ScanCopies::Followers))
            .map(|(dealt, _)| dealt.walk.tablet)
            .collect();
        assert_eq!(order, vec![21, 20, 22]);
        // voters: the back of the longest lane, led or not
        let mut voted = lanes();
        let (first, _) = take_from_lanes(&mut voted, 0, ScanCopies::Voters).expect("a tablet");
        assert_eq!(first.walk.tablet, 20);
    }

    /// A tablet a member's stream took from another lane and was shed goes back to the lane of the
    /// member that shed it, cursor and floor with it, its own stream then taking it as its own; and
    /// the lanes end once nothing waits and nothing is held (X38)
    #[tokio::test]
    async fn a_shed_dealt_tablet_goes_back_to_the_lane_that_shed_it() {
        let queue = Queue::Lanes(Lanes {
            state: Mutex::new(LanesState {
                lanes: vec![VecDeque::from([dealt(5, &[(0, true), (1, true)])]), VecDeque::new()],
                held: 0,
            }),
            changed: tokio::sync::Notify::new(),
            copies: ScanCopies::Followers,
        });
        let taken = queue.take(Some(1), || true).await.expect("member 1 takes member 0's tablet");
        assert!(taken.from_another);
        let mut walk = taken.walk;
        walk.after = Some(77);
        walk.floor = Some(9);
        queue.put_back(1, walk, taken.holders);
        // back in member 1's lane, where its own streams take it, asked of it first again
        let again = queue.take(Some(1), || true).await.expect("its lane holds it");
        assert!(!again.from_another);
        assert_eq!((again.walk.tablet, again.walk.after, again.walk.floor, again.walk.at), (5, Some(77), Some(9), 0));
        queue.done();
        assert!(queue.take(Some(0), || true).await.is_none());
    }

    /// A dealt scan's streams are shared out by the members' shards, two a shard by default, and a
    /// member gets at least one however few streams there are (X38)
    #[test]
    fn streams_are_shared_out_by_shards() {
        assert_eq!(share_streams(32, &[6, 5, 5]), vec![12, 10, 10]);
        assert_eq!(share_streams(3, &[6, 5, 5]), vec![1, 1, 1]);
        assert_eq!(share_streams(1, &[1, 1]), vec![1, 1]);
    }
}
