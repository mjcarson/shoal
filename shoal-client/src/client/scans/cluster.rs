//! A scan of a cluster: its tablets dealt once to a lane a member, read by streams of each member's
//! executors, a floor kept a group, and every refusal routed around
//! ([F153](../../../../../docs/src/features/cluster-scan-driver.md))
//!
//! The scan deals every tablet it reads once, at its start, to the lane of one of its voter copies,
//! followers first unless it names another choice ([`Prefer`]), in an order and with ties drawn from
//! its id ([X38](../../../../../docs/src/future-work/scans/copies-two-ways.md)). It deals in runs of up to
//! [`RUN`] of a member's slot's tablets in key order, passing over those the member may not be dealt, so
//! a page's walks read on into its own next tablets rather than across other members'
//! ([O213](../../../../../docs/src/appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records)).
//! Each member has streams
//! of its own a slot it holds copies on, each asking one page at a time of that member's node over
//! tablets taken from its lane and, once that is empty, from the back of the longest other lane holding a
//! tablet it may read, so a member whose device is faster reads more. Whatever a page did not finish goes
//! back to the front of its member's lane as the page is answered, so no tablet is held by a stream
//! between its pages. A stream asks twice the tablets its last page read into, from [`BATCH_MIN`] to
//! [`BATCH`], so a page in flight holds few more tablets than it reads and the scan's tail stays in the
//! lanes, where a faster member's streams take it rather than wait for the slower members' pages
//! ([O187](../../../../../docs/src/appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages)).
//! Past its first tablet a stream takes its own lane's tablets nearest the batch in key order, so a page's
//! few tablets lie together and a node's read of its map ahead through them reaches the next
//! ([O209](../../../../../docs/src/appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets)).
//!
//! What a page's answer says is taken here: each tablet's group, from its map; each group's boundary,
//! which raises the group's floor; and each refusal, which sends its tablet to another copy, to rest, or
//! to a page of its own. Nothing here sends a page or reads a body: the scan does both and asks this
//! what to send and what an answer comes to, so the whole of it is a state a test drives.
//!
//! # Invariants
//!
//! **Every tablet the scan has not finished is in exactly one place**: a lane, the page in flight of
//! one stream, or resting before it is dealt again.
//!
//! **A page is judged against the floors the scan held when it asked it**, and a page with a group's
//! boundary below one is dropped whole, none of its rows handed on
//! ([P21](../../../../../docs/src/future-work/scans/contract.md#the-contract)).
//!
//! **A group's floor never lowers**, and comes from an answer's boundary or a caller's token alone. A
//! floor is sent under the group an answer named its tablet in or, until one has, the group the route
//! table names, which is only a guess: a floor under a group its tablet is not in binds nothing.
//!
//! **At `Quorum`, at most one page in flight takes the barrier of a group the scan holds no floor of**,
//! so a group's tablets dealt to several members take one barrier between them
//! ([M25's amendments](../../../../../docs/src/future-work/scans/contract.md#amended-at-m25s-plan-2026-11-15)).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Bound;
use std::sync::Arc;
use std::time::{Duration, Instant};

use shoal_proto::client::Errors;
use shoal_proto::shared::identity::{NodeId, TableId};
use shoal_proto::shared::placement::tablet_of;
use shoal_proto::shared::protocol::error::ErrorCode;
use shoal_proto::shared::protocol::read::{ReadLevel, SessionToken};
use shoal_proto::shared::protocol::scan::{
    ScanAnswer, ScanFloor, ScanPage, TabletSet, SCAN_MAP_REFUSED, SCAN_PAGES_A_CONNECTION,
};
use shoal_proto::shared::routes::RouteTable;
use shoal_proto::shared::scan_lanes::{self, Dealt, Holder, Prefer};

/// The most tablets one page of a cluster's scan asks: as many as a page carries cursors, so one
/// whose every tablet was read part way still carries each
pub(super) const BATCH: usize = 64;

/// The fewest tablets a stream asks once its pages read into fewer: a page that stopped part way into
/// its second tablet asks two more past it, so it ends at its answer's bytes, not at its batch's end
/// ([O187](../../../../../docs/src/appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages))
pub(super) const BATCH_MIN: usize = 4;

/// The most tablets one run of a member's slot is dealt to its lane in: as many as a page asks at most,
/// so a stream's first page can take a whole run
/// ([O213](../../../../../docs/src/appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records))
pub(super) const RUN: usize = BATCH;

/// The shortest a tablet rests before it is dealt again, once every copy refused it or it had none
const RESTING_MIN: Duration = Duration::from_millis(20);

/// The longest it rests, each round of it in a row doubling it
const RESTING_MAX: Duration = Duration::from_secs(1);

/// The shortest a stream waits before it asks again, once shed twice in a row or answered with a
/// page that moved nothing
const STREAM_WAIT_MIN: Duration = Duration::from_millis(2);

/// The longest it waits, each time after that doubling it
const STREAM_WAIT_MAX: Duration = Duration::from_millis(250);

/// The most streams a scan gives one member's executor: as many pages as a connection to it holds, past
/// which a stream only waits for a place ([Resolved #411](../../../../../docs/src/appendix/resolved/cluster-scan-facts-and-streams.md))
const MAX_STREAMS_PER_SHARD: usize = SCAN_PAGES_A_CONNECTION;

/// How long a member none of whose connections could be had, or that did not answer a page, is
/// asked nothing: long enough for its map to say it is down, short enough that one lost connection
/// costs its copies little
const SUSPEND_FOR: Duration = Duration::from_secs(2);

/// A tablet in a member's lane: its copies the scan can ask, and the slot each is on
#[derive(Debug, Clone, PartialEq, Eq)]
struct LaneTablet {
    /// The tablet
    tablet: u16,
    /// Its copies, by the scan's index of their member, and whether each follows
    holders: Vec<Holder>,
    /// The slot each copy is on, by the scan's index of its member
    slots: Vec<(usize, u16)>,
}

impl Dealt for LaneTablet {
    /// Its copies the scan can ask
    fn holders(&self) -> &[Holder] {
        &self.holders
    }
}

impl LaneTablet {
    /// The slot a member's copy of this tablet is on, if the member holds one
    ///
    /// # Arguments
    ///
    /// * `member` - The member, by the scan's index
    fn slot_of(&self, member: usize) -> Option<u16> {
        self.slots
            .iter()
            .find(|(held, _)| *held == member)
            .map(|(_, slot)| *slot)
    }
}

/// Where one tablet the scan has not finished stands
#[derive(Debug, Clone, Default)]
struct TabletState {
    /// The group an answer named it in, once one has
    group: Option<u64>,
    /// The members whose copies refused it since it was last answered
    refused_by: BTreeSet<usize>,
    /// When it was first refused, or found with no copy, since it was last answered: its patience
    /// counts from here
    refused_since: Option<Instant>,
    /// How many times in a row it has rested
    rounds: u32,
    /// The last refusal it met, which ends the scan once its patience runs out
    last: Option<(ErrorCode, String)>,
    /// Whether a node said another of its executors hosts it, so it is asked in a page of its own
    alone: bool,
}

/// One stream of a cluster's scan: a member's executor its pages are asked of, one at a time
#[derive(Debug, Clone)]
struct Stream {
    /// The member, by the scan's index
    member: usize,
    /// The slot whose copies its pages read
    slot: u16,
    /// The tablets of its page in flight, ascending, and none while it has none
    batch: Vec<u16>,
    /// How many of its batch's tablets it took from another member's lane
    taken: usize,
    /// How many tablets its next page asks at most: twice what its last page read into, from
    /// [`BATCH_MIN`] to [`BATCH`], and [`BATCH`] before its first answer
    want: usize,
    /// Whether a page of it is in flight
    busy: bool,
    /// When it may ask again, after sheds or pages that moved nothing
    wait_until: Option<Instant>,
    /// How many times in a row it was shed or answered with nothing moved
    idle_rounds: u32,
}

/// A page one of a cluster's streams asks: what goes on its frame, and what it is judged against
#[derive(Debug, Clone)]
pub(super) struct ClusterAsk {
    /// The stream, by its index
    stream: usize,
    /// When it was asked: when the floors it is judged against were held, which its facts carry, so an
    /// oracle reads the floor it was held to (Resolved #411)
    pub(super) asked: Instant,
    /// The node the page is asked of
    pub(super) node: NodeId,
    /// The slot whose copies it reads
    pub(super) slot: u16,
    /// Its tablets
    pub(super) tablets: TabletSet,
    /// How many of its tablets its stream took from another member's lane
    pub(super) taken: usize,
    /// The floors it carries, ascending by group
    pub(super) floors: Vec<ScanFloor>,
    /// Whether it asks each tablet's group, some of them not learned yet
    pub(super) groups: bool,
    /// Every floor the scan held when it was asked, which its answer is judged against
    held: Arc<BTreeMap<u64, u64>>,
    /// The groups whose barrier it is the one page to take, at `Quorum`
    barriers: Vec<u64>,
}

/// What a page's answer comes to, before its body is read
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Judged {
    /// Read its rows and take it
    Take,
    /// Dropped whole, below a floor the scan held when it asked it: its tablets are asked again
    /// with that floor
    Dropped,
}

/// A cluster's scan: its members, lanes, streams, tablets and floors
pub(super) struct ClusterState {
    /// The routes it reads by: the ones it was dealt by, or a newer table it took since
    routes: Arc<RouteTable>,
    /// The table it reads
    table: TableId,
    /// The level it reads at, resolved once at its start
    level: ReadLevel,
    /// Which copies it reads from first
    prefer: Prefer,
    /// What its order and its ties are drawn from: its id
    seed: u64,
    /// How many streams each member's executor gets
    per_shard: usize,
    /// How long a tablet may go unanswered by every copy before the scan ends by its refusal
    patience: Duration,
    /// Its members by its own index, which never moves when a newer table orders them otherwise
    members: Vec<NodeId>,
    /// Each member's lane
    lanes: Vec<VecDeque<LaneTablet>>,
    /// Until when each member is asked nothing, after a page to it found no connection or no answer
    suspended: Vec<Option<Instant>>,
    /// Its streams
    streams: Vec<Stream>,
    /// Whether a lane may hold a copy no stream reads yet
    streams_wanted: bool,
    /// Which stream the next ask looks at first, so no stream of a member is always last
    turn: usize,
    /// Every tablet not finished
    tablets: BTreeMap<u16, TabletState>,
    /// Each group's floor, by its id: an answer's boundary or a caller's token
    floors: Arc<BTreeMap<u64, u64>>,
    /// The caller's session tokens
    tokens: Vec<SessionToken>,
    /// The tablets resting before they are dealt again, by when they are
    resting: BTreeMap<Instant, Vec<u16>>,
    /// At `Quorum`, the groups with a page in flight taking their barrier, and how many
    barriers: BTreeMap<u64, usize>,
}

/// A scan's id folded into the seed its order and ties are drawn from
///
/// # Arguments
///
/// * `id` - The scan's id
fn seed_of(id: uuid::Uuid) -> u64 {
    let id = id.as_u128();
    // truncation is the point: the two halves folded together
    #[allow(clippy::cast_possible_truncation)]
    let folded = (id >> 64) as u64 ^ id as u64;
    folded
}

/// One draw of SplitMix64 over a value
///
/// # Arguments
///
/// * `value` - The value
fn mix(value: u64) -> u64 {
    let mut z = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The tablets in an order drawn from a seed, so concurrent scans begin in different places
///
/// # Arguments
///
/// * `tablets` - The tablets
/// * `seed` - What the order is drawn from
fn order_of(tablets: &TabletSet, seed: u64) -> Vec<u16> {
    // a Fisher-Yates shuffle, its swaps drawn from the seed
    let mut order: Vec<u16> = tablets.iter().collect();
    let mut draw = seed;
    for at in (1..order.len()).rev() {
        draw = mix(draw);
        // truncation cannot happen: the draw is held below a count that fits a usize
        #[allow(clippy::cast_possible_truncation)]
        let swap = (draw % (at as u64 + 1)) as usize;
        order.swap(at, swap);
    }
    order
}

/// Take from a member's own lane the tablet nearest a stream's batch in key order: the least above the
/// batch's lowest that fits, or once none is left above, the greatest below it
/// ([O209](../../../../../docs/src/appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets))
///
/// A page reads its tablets in ascending order, and a node reads its map ahead only through them
/// ([O181](../../../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss)),
/// so a batch taken nearest in key order lies within the reads its walks run on through, where one taken
/// in the lane's dealt order lies a few hundred of a shard's tablets apart. Gaps inside the batch's span
/// fill first, the batch's own tablets being out of the lane.
///
/// # Arguments
///
/// * `lane` - The member's own lane
/// * `low` - The lowest tablet of the stream's batch
/// * `fits` - Whether the stream may read a tablet
fn take_near(lane: &mut VecDeque<LaneTablet>, low: u16, fits: impl Fn(&LaneTablet) -> bool) -> Option<LaneTablet> {
    // the nearest above the batch's lowest and the nearest below it, each with its place in the lane
    let mut above: Option<(u16, usize)> = None;
    let mut below: Option<(u16, usize)> = None;
    for (at, dealt) in lane.iter().enumerate() {
        // a tablet that would not be nearer than the nearest found is passed over before it is judged
        let nearer = if dealt.tablet > low {
            above.is_none_or(|(tablet, _)| dealt.tablet < tablet)
        } else {
            below.is_none_or(|(tablet, _)| dealt.tablet > tablet)
        };
        if !nearer || !fits(dealt) {
            continue;
        }
        // a nearer tablet the stream may read, on its side of the batch's lowest
        if dealt.tablet > low {
            above = Some((dealt.tablet, at));
        } else {
            below = Some((dealt.tablet, at));
        }
    }
    // above before below, so a stream sweeps its lane upward from where its pages began
    let (_, at) = above.or(below)?;
    lane.remove(at)
}

/// How long a tablet or a stream waits after some rounds in a row, doubling from a least to a most
///
/// # Arguments
///
/// * `least` - The first wait
/// * `most` - The longest
/// * `rounds` - How many rounds in a row came before this one
fn backoff(least: Duration, most: Duration, rounds: u32) -> Duration {
    least.saturating_mul(1u32 << rounds.min(16)).min(most)
}

impl ClusterState {
    /// Deal a scan of a cluster's tablets, and give each member's executors their streams
    ///
    /// # Arguments
    ///
    /// * `routes` - The routes it reads by
    /// * `table` - The table
    /// * `level` - The level it reads at, resolved once
    /// * `prefer` - Which copies it reads from first
    /// * `scan` - Its id
    /// * `tablets` - The tablets it reads
    /// * `floors` - The floors it begins with, a resumed scan's
    /// * `tokens` - The caller's session tokens
    /// * `per_shard` - How many streams each executor gets
    /// * `patience` - How long a tablet may go unanswered by every copy
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        routes: Arc<RouteTable>,
        table: TableId,
        level: ReadLevel,
        prefer: Prefer,
        scan: uuid::Uuid,
        tablets: &TabletSet,
        floors: &[ScanFloor],
        tokens: Vec<SessionToken>,
        per_shard: usize,
        patience: Duration,
    ) -> Self {
        let seed = seed_of(scan);
        // the floors it begins with, and at `One` its tokens' too; at `Quorum` a token's waits for its
        // group's first answer, since a floor would spare the group its barrier (M25's amendments)
        let mut held: BTreeMap<u64, u64> = BTreeMap::new();
        for floor in floors {
            let at = held.entry(floor.group).or_default();
            *at = (*at).max(floor.boundary);
        }
        if level != ReadLevel::Quorum {
            for token in &tokens {
                let at = held.entry(token.group.0).or_default();
                *at = (*at).max(token.index);
            }
        }
        let mut state = ClusterState {
            routes,
            table,
            level,
            prefer,
            seed,
            per_shard: per_shard.clamp(1, MAX_STREAMS_PER_SHARD),
            patience,
            members: Vec::new(),
            lanes: Vec::new(),
            suspended: Vec::new(),
            streams: Vec::new(),
            streams_wanted: true,
            // truncation is the point: where the rotation of streams begins, drawn from the scan's id
            #[allow(clippy::cast_possible_truncation)]
            turn: mix(seed) as usize,
            tablets: tablets.iter().map(|tablet| (tablet, TabletState::default())).collect(),
            floors: Arc::new(held),
            tokens,
            resting: BTreeMap::new(),
            barriers: BTreeMap::new(),
        };
        // every member the routes name, by the scan's own index
        let routes = state.routes.clone();
        for member in &routes.members {
            state.member_index(member.node);
        }
        // each tablet's copies, the tablets with none resting until a map gives them one
        let now = Instant::now();
        let order = order_of(tablets, seed);
        let mut copies: BTreeMap<u16, LaneTablet> = BTreeMap::new();
        let mut copyless = Vec::new();
        for tablet in &order {
            let lane = state.lane_tablet(*tablet);
            if lane.holders.is_empty() {
                copyless.push(*tablet);
            } else {
                copies.insert(*tablet, lane);
            }
        }
        let dealable: Vec<u16> = order.iter().copied().filter(|tablet| copies.contains_key(tablet)).collect();
        // each member's tablets on each of its slots, in key order, which its walks read them in
        let mut on_slot: BTreeMap<(usize, u16), BTreeSet<u16>> = BTreeMap::new();
        for (tablet, lane) in &copies {
            for (member, slot) in &lane.slots {
                on_slot.entry((*member, *slot)).or_default().insert(*tablet);
            }
        }
        // a member's next tablet after one on that one's slot
        let next = |tablet: u16, member: usize| {
            let slot = copies.get(&tablet)?.slot_of(member)?;
            on_slot
                .get(&(member, slot))?
                .range((Bound::Excluded(tablet), Bound::Unbounded))
                .next()
                .copied()
        };
        // dealt once in runs of a slot's tablets, each run to the member dealt the fewest so far among the
        // copies it prefers, so a page's walks read on into its own next tablets (O213)
        let members = state.members.len();
        let tie = |tablet: u16, member: usize| mix(seed ^ ((u64::from(tablet) << 16) | member as u64));
        let holders: BTreeMap<u16, Vec<Holder>> = copies
            .iter()
            .map(|(tablet, lane)| (*tablet, lane.holders.clone()))
            .collect();
        let lanes = scan_lanes::deal_runs(
            &dealable,
            |tablet| holders.get(&tablet).cloned().unwrap_or_default(),
            next,
            members,
            prefer,
            RUN,
            tie,
            |tablet, holders| (tablet, holders),
        );
        // each lane holds the tablet's copies and slots as they were found
        state.lanes = lanes
            .into_iter()
            .map(|lane| {
                lane.into_iter()
                    .map(|(tablet, _)| copies.remove(&tablet).expect("each tablet is dealt once"))
                    .collect()
            })
            .collect();
        for tablet in copyless {
            state.rest(tablet, None, now);
        }
        state
    }

    /// The scan's index of a member, given one the first time the member is met
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    fn member_index(&mut self, node: NodeId) -> usize {
        if let Some(at) = self.members.iter().position(|member| *member == node) {
            return at;
        }
        self.members.push(node);
        self.lanes.push(VecDeque::new());
        self.suspended.push(None);
        self.members.len() - 1
    }

    /// Whether a member is asked nothing for now
    ///
    /// # Arguments
    ///
    /// * `member` - The member, by the scan's index
    /// * `now` - The time
    fn is_suspended(&self, member: usize, now: Instant) -> bool {
        self.suspended
            .get(member)
            .copied()
            .flatten()
            .is_some_and(|until| until > now)
    }

    /// Ask a member nothing for a while, and deal what its lane holds to other copies at once
    ///
    /// # Arguments
    ///
    /// * `member` - The member, by the scan's index
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// A tablet past its patience with no other copy that can be asked.
    fn suspend(&mut self, member: usize, now: Instant) -> Result<(), Errors> {
        self.suspended[member] = Some(now + SUSPEND_FOR);
        let lane = std::mem::take(&mut self.lanes[member]);
        for dealt in lane {
            self.redeal(dealt.tablet, now)?;
        }
        Ok(())
    }

    /// A tablet's copies as the routes have them now, each by the scan's index of its member
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn lane_tablet(&mut self, tablet: u16) -> LaneTablet {
        let routes = self.routes.clone();
        // the group's preferred leader for the table, which no follower is
        let leader = routes.leader(self.table, usize::from(tablet)).map(|leader| leader.node);
        let mut holders = Vec::new();
        let mut slots = Vec::new();
        for (member, addr) in routes.copies(usize::from(tablet)) {
            let node = routes.members[usize::from(member)].node;
            let at = self.member_index(node);
            // a member a frame names twice holds one copy of the tablet (Resolved #414)
            if slots.iter().any(|(held, _): &(usize, u16)| *held == at) {
                continue;
            }
            holders.push(Holder {
                member: at,
                follows: Some(node) != leader,
            });
            slots.push((at, addr.shard));
        }
        LaneTablet { tablet, holders, slots }
    }

    /// A tablet's copies as this scan would deal it now, for a test
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    #[cfg(test)]
    pub(super) fn holders_for_tests(&mut self, tablet: u16) -> Vec<Holder> {
        self.lane_tablet(tablet).holders
    }

    /// How many tablets wait in each member's lane, by its node
    #[cfg(test)]
    pub(super) fn lane_lengths_for_tests(&self) -> BTreeMap<NodeId, usize> {
        self.members
            .iter()
            .zip(&self.lanes)
            .map(|(node, lane)| (*node, lane.len()))
            .collect()
    }

    /// Each tablet waiting in a member's lane, in its lane's order, with the slot each member's copy of it is on
    ///
    /// # Arguments
    ///
    /// * `node` - The member whose lane is read
    #[cfg(test)]
    pub(super) fn lane_for_tests(&self, node: NodeId) -> Vec<(u16, BTreeMap<NodeId, u16>)> {
        // a member the scan does not know has no lane
        let Some(member) = self.members.iter().position(|held| *held == node) else {
            return Vec::new();
        };
        // each tablet, and every copy's slot by its member's node
        self.lanes[member]
            .iter()
            .map(|dealt| {
                let slots = dealt
                    .slots
                    .iter()
                    .map(|(held, slot)| (self.members[*held], *slot))
                    .collect();
                (dealt.tablet, slots)
            })
            .collect()
    }

    /// Give every member's executor that a lane holds a copy on the streams it has none of yet
    fn add_streams(&mut self) {
        if !self.streams_wanted {
            return;
        }
        self.streams_wanted = false;
        // every member and slot some tablet in a lane has a copy on
        let mut wanted: BTreeSet<(usize, u16)> = BTreeSet::new();
        for lane in &self.lanes {
            for dealt in lane {
                wanted.extend(dealt.slots.iter().copied());
            }
        }
        let have: BTreeSet<(usize, u16)> = self.streams.iter().map(|stream| (stream.member, stream.slot)).collect();
        for (member, slot) in wanted.difference(&have) {
            for _ in 0..self.per_shard {
                self.streams.push(Stream {
                    member: *member,
                    slot: *slot,
                    batch: Vec::new(),
                    taken: 0,
                    want: BATCH,
                    busy: false,
                    wait_until: None,
                    idle_rounds: 0,
                });
            }
        }
    }

    /// How many streams it has made: a member's executor's each
    pub(super) fn streams(&self) -> u64 {
        self.streams.len() as u64
    }

    /// The route table's version it reads by
    pub(super) fn version(&self) -> u64 {
        self.routes.version
    }

    /// Whether every tablet is finished
    pub(super) fn done(&self) -> bool {
        self.tablets.is_empty()
    }

    /// Whether some tablet rests, which a newer map deals again at once
    pub(super) fn resting(&self) -> bool {
        !self.resting.is_empty()
    }

    /// When something it holds may be asked next, if nothing in flight wakes it sooner
    pub(super) fn next_wake(&self) -> Option<Instant> {
        let resting = self.resting.keys().next().copied();
        let streams = self
            .streams
            .iter()
            .filter(|stream| !stream.busy)
            .filter_map(|stream| stream.wait_until)
            .min();
        let suspended = self.suspended.iter().flatten().copied().min();
        resting.into_iter().chain(streams).chain(suspended).min()
    }

    /// The group a tablet's floor is sent under: the one an answer named it in, else the route
    /// table's guess
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    fn group_key(&self, tablet: u16) -> Option<u64> {
        self.tablets
            .get(&tablet)
            .and_then(|state| state.group)
            .or_else(|| self.routes.group(self.table, usize::from(tablet)).map(|group| group.0))
    }

    /// The group an answer named a tablet in, if one has
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    pub(super) fn group_of(&self, tablet: u16) -> Option<u64> {
        self.tablets.get(&tablet).and_then(|state| state.group)
    }

    /// Every floor it holds, ascending by group, as its checkpoint keeps them
    pub(super) fn floors(&self) -> Vec<ScanFloor> {
        self.floors
            .iter()
            .map(|(group, boundary)| ScanFloor {
                group: *group,
                boundary: *boundary,
            })
            .collect()
    }

    /// Take a newer route table: every resting tablet is dealt again by it at once
    ///
    /// # Arguments
    ///
    /// * `routes` - The newer table
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// A tablet past its patience with no copy that can be asked.
    pub(super) fn refresh(&mut self, routes: Arc<RouteTable>, now: Instant) -> Result<(), Errors> {
        if routes.version <= self.routes.version {
            return Ok(());
        }
        // a map of another cluster, as a cluster made again on the same addresses pushes, reads
        // another cluster's copies under this one's floors: the scan ends by name (Resolved #414)
        if routes.cluster != self.routes.cluster {
            return Err(Errors::Server {
                query_id: None,
                index: None,
                code: ErrorCode::WrongCluster,
                msg: format!(
                    "a scan of cluster {} was pushed the map of cluster {}",
                    self.routes.cluster.0, routes.cluster.0
                ),
            });
        }
        let old = std::mem::replace(&mut self.routes, routes);
        // a tablet the new map puts in another group, as a member placed or one taken out does, is
        // asked its group again, so its floor is sent under the one it is in (Resolved #410)
        let (table, routes) = (self.table, self.routes.clone());
        for (tablet, state) in &mut self.tablets {
            if state.group.is_some() && old.group(table, usize::from(*tablet)) != routes.group(table, usize::from(*tablet)) {
                state.group = None;
            }
        }
        // what rested for a refusal or for want of a copy is dealt by the new map now
        let resting = std::mem::take(&mut self.resting);
        for tablet in resting.into_values().flatten() {
            if let Some(state) = self.tablets.get_mut(&tablet) {
                state.refused_by.clear();
            }
            self.redeal(tablet, now)?;
        }
        // and what waits in a lane whose member no longer holds a copy the map lets it be asked for,
        // a member down or a copy moved off it, is dealt to the copies it has now
        let mut moved = Vec::new();
        for member in 0..self.lanes.len() {
            let mut kept = VecDeque::with_capacity(self.lanes[member].len());
            for dealt in std::mem::take(&mut self.lanes[member]) {
                let now_held = self.lane_tablet(dealt.tablet);
                if now_held.slot_of(member).is_some() {
                    kept.push_back(now_held);
                } else {
                    moved.push(dealt.tablet);
                }
            }
            self.lanes[member] = kept;
        }
        for tablet in moved {
            self.redeal(tablet, now)?;
        }
        self.streams_wanted = true;
        Ok(())
    }

    /// Rest a tablet before it is dealt again, each rest in a row longer
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `why` - The refusal it met, or none when it had no copy to ask
    /// * `now` - The time
    fn rest(&mut self, tablet: u16, why: Option<(ErrorCode, String)>, now: Instant) {
        let state = self.tablets.entry(tablet).or_default();
        state.refused_since.get_or_insert(now);
        if why.is_some() {
            state.last = why;
        }
        state.refused_by.clear();
        let rest = backoff(RESTING_MIN, RESTING_MAX, state.rounds);
        state.rounds = state.rounds.saturating_add(1);
        self.resting.entry(now + rest).or_default().push(tablet);
    }

    /// Deal a tablet again: to the lane of a copy that has not refused it since it was last answered,
    /// the copies the scan prefers first and the shortest lane among them, at the lane's front; or to
    /// rest when it has no copy or every copy refused it
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// A tablet past its patience, by the refusal it last met.
    fn redeal(&mut self, tablet: u16, now: Instant) -> Result<(), Errors> {
        if !self.tablets.contains_key(&tablet) {
            return Ok(());
        }
        let lane = self.lane_tablet(tablet);
        // a copy on a member asked nothing for now is no copy to deal to
        let suspended: BTreeSet<usize> = lane
            .holders
            .iter()
            .map(|holder| holder.member)
            .filter(|member| self.is_suspended(*member, now))
            .collect();
        let state = self.tablets.entry(tablet).or_default();
        // the copies it may go to, the scan's preferred first
        let free: Vec<Holder> = lane
            .holders
            .iter()
            .filter(|holder| !state.refused_by.contains(&holder.member) && !suspended.contains(&holder.member))
            .copied()
            .collect();
        let preferred: Vec<Holder> = free
            .iter()
            .filter(|holder| match self.prefer {
                Prefer::Followers => holder.follows,
                Prefer::Leaders => !holder.follows,
                Prefer::Voters => true,
            })
            .copied()
            .collect();
        let choose = if preferred.is_empty() { &free } else { &preferred };
        let target = choose
            .iter()
            .min_by_key(|holder| (self.lanes[holder.member].len(), holder.member))
            .map(|holder| holder.member);
        if let Some(member) = target {
            // asked soon of the copy it goes to, ahead of what that lane was dealt
            self.lanes[member].push_front(lane);
            self.streams_wanted = true;
            return Ok(());
        }
        // every copy on a build before the scans' wire version: nothing will answer it, so the scan
        // ends by that at once rather than at its patience (Resolved #415)
        let every_copy_refused = lane.holders.iter().all(|holder| state.refused_by.contains(&holder.member));
        if every_copy_refused && state.last.as_ref().is_some_and(|(code, _)| *code == ErrorCode::WireVersion) {
            let (code, msg) = state.last.clone().unwrap_or((ErrorCode::WireVersion, String::new()));
            return Err(Errors::Server {
                query_id: None,
                index: None,
                code,
                msg: format!("{msg}, by every copy of tablet {tablet}"),
            });
        }
        // no copy can be asked now: past its patience the scan ends by what it last met
        if let Some(since) = state.refused_since {
            if now.saturating_duration_since(since) >= self.patience {
                let (code, msg) = state.last.clone().unwrap_or((
                    ErrorCode::Unavailable,
                    format!("tablet {tablet} of this scan has no copy that can be asked"),
                ));
                return Err(Errors::Server {
                    query_id: None,
                    index: None,
                    code,
                    msg: format!("{msg}, and no copy answered it for {:?}", self.patience),
                });
            }
        }
        self.rest(tablet, None, now);
        Ok(())
    }

    /// The pages its idle streams ask next, at most `room` of them, the members with the fewest
    /// pages in flight first
    ///
    /// # Arguments
    ///
    /// * `room` - How many more pages the scan may have in flight
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// A tablet past its patience with no copy that can be asked.
    pub(super) fn next_asks(&mut self, room: usize, now: Instant) -> Result<Vec<ClusterAsk>, Errors> {
        // what waited only until now waits no more, a member's suspension or a stream's wait, so
        // nothing past wakes the scan, which would spin its loop ([Resolved #408](../../../../../docs/src/appendix/resolved/cluster-scan-spin.md))
        for until in &mut self.suspended {
            if until.is_some_and(|until| until <= now) {
                *until = None;
            }
        }
        for stream in &mut self.streams {
            if stream.wait_until.is_some_and(|until| until <= now) {
                stream.wait_until = None;
            }
        }
        // what rested long enough is dealt again
        let rested: Vec<Instant> = self.resting.range(..=now).map(|(at, _)| *at).collect();
        for at in rested {
            for tablet in self.resting.remove(&at).unwrap_or_default() {
                self.redeal(tablet, now)?;
            }
        }
        self.add_streams();
        // each member's pages in flight, which the idle streams are looked at by
        let mut busy = vec![0usize; self.members.len()];
        for stream in &self.streams {
            busy[stream.member] += usize::from(stream.busy);
        }
        let count = self.streams.len();
        let mut idle: Vec<usize> = (0..count)
            .map(|step| self.turn.wrapping_add(step) % count.max(1))
            .filter(|at| {
                let stream = &self.streams[*at];
                !stream.busy
                    && stream.wait_until.is_none_or(|until| until <= now)
                    && !self.is_suspended(stream.member, now)
            })
            .collect();
        idle.sort_by_key(|at| busy[self.streams[*at].member]);
        self.turn = self.turn.wrapping_add(1);
        // every stream reads its own lane first, and only then may a stream left with nothing take
        // from another's, so a tablet is read where it was dealt while its own streams can ask it
        let mut asks = Vec::new();
        for steal in [false, true] {
            for at in &idle {
                if asks.len() >= room {
                    break;
                }
                // a stream given a page in the first pass has it in flight
                if self.streams[*at].busy {
                    continue;
                }
                self.streams[*at].wait_until = None;
                self.fill(*at, steal);
                if let Some(ask) = self.ask_of(*at, now) {
                    busy[self.streams[*at].member] += 1;
                    asks.push(ask);
                }
            }
        }
        Ok(asks)
    }

    /// Fill a stream's page from its member's lane, then, when it may steal, from the others', with
    /// the tablets its member's copies on its slot hold
    ///
    /// Its first tablet is its own lane's first that fits, which after a page answered part way is that
    /// page's lowest tablet unread, and each after it its own lane's nearest in key order, above the
    /// batch's lowest before below it ([`take_near`]), so the stream sweeps its lane upward in key order and
    /// a page's few tablets lie within the map reads its walks run on through
    /// ([O209](../../../../../docs/src/appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets)).
    /// A stream left with nothing of its own takes from the back of the others' lanes, a tablet at a time.
    ///
    /// # Arguments
    ///
    /// * `at` - The stream, by its index
    /// * `steal` - Whether it may take from other members' lanes
    fn fill(&mut self, at: usize, steal: bool) {
        let (member, slot) = (self.streams[at].member, self.streams[at].slot);
        let quorum = self.level == ReadLevel::Quorum;
        // the groups whose barrier this page takes
        let mut mine: BTreeSet<u64> = BTreeSet::new();
        // no more than its pages read into, so the tablets it does not reach wait in a lane for any stream
        while self.streams[at].batch.len() < self.streams[at].want {
            let empty = self.streams[at].batch.is_empty();
            // the batch's lowest tablet, which it is kept ascending by, and none before its first
            let low = self.streams[at].batch.first().copied();
            let ClusterState {
                lanes,
                tablets,
                barriers,
                floors,
                routes,
                table,
                prefer,
                ..
            } = self;
            let group_key = |tablet: u16| {
                tablets
                    .get(&tablet)
                    .and_then(|state| state.group)
                    .or_else(|| routes.group(*table, usize::from(tablet)).map(|group| group.0))
            };
            let fits = |dealt: &LaneTablet| {
                let Some(state) = tablets.get(&dealt.tablet) else {
                    return false;
                };
                // never a copy that refused it since it was last answered
                if state.refused_by.contains(&member) {
                    return false;
                }
                // at `Quorum` a group with no floor takes one barrier: its tablets wait for the page
                // taking it, unless this page is that one, a tablet asked alone too (Resolved #410)
                if quorum {
                    if let Some(group) = group_key(dealt.tablet) {
                        if !floors.contains_key(&group) && barriers.contains_key(&group) && !mine.contains(&group) {
                            return false;
                        }
                    }
                }
                // a tablet another executor hosts is asked alone, wherever its node lands it
                if state.alone {
                    return empty;
                }
                dealt.slot_of(member) == Some(slot)
            };
            // its own lane alone, as the only lane of a slice of one, unless it may steal: its first tablet
            // the lane's first that fits, and each after it the lane's nearest to the batch in key order,
            // so a page's few tablets lie together and its map's read ahead through them reaches the next
            // (O209); a stealer takes from the back of the others' lanes, a tablet at a time, as ever
            let taken = if steal {
                scan_lanes::take(lanes, member, *prefer, fits)
            } else if let Some(low) = low {
                take_near(&mut lanes[member], low, fits).map(|dealt| (dealt, false))
            } else {
                scan_lanes::take(std::slice::from_mut(&mut lanes[member]), 0, *prefer, fits)
            };
            let Some((dealt, from_another)) = taken else {
                break;
            };
            // a tablet taken from another member's lane is counted on the page it is asked in
            self.streams[at].taken += usize::from(from_another);
            let tablet = dealt.tablet;
            let alone = tablets.get(&tablet).is_some_and(|state| state.alone);
            if quorum {
                if let Some(group) = group_key(tablet) {
                    if !floors.contains_key(&group) {
                        mine.insert(group);
                    }
                }
            }
            let batch = &mut self.streams[at].batch;
            let position = batch.partition_point(|held| *held < tablet);
            batch.insert(position, tablet);
            // a tablet asked alone is its page's only one
            if alone {
                break;
            }
        }
    }

    /// The page a stream asks: its tablets, its floors and whether it asks their groups
    ///
    /// # Arguments
    ///
    /// * `at` - The stream, by its index
    /// * `now` - The time, when its floors are held
    fn ask_of(&mut self, at: usize, now: Instant) -> Option<ClusterAsk> {
        if self.streams[at].batch.is_empty() {
            return None;
        }
        let batch = self.streams[at].batch.clone();
        let tablets: TabletSet = batch.iter().copied().collect();
        // the floor of each group its tablets are in, or guessed to be in
        let mut groups: BTreeSet<u64> = BTreeSet::new();
        let mut unlearned = false;
        for tablet in &batch {
            unlearned |= self.group_of(*tablet).is_none();
            if let Some(group) = self.group_key(*tablet) {
                groups.insert(group);
            }
        }
        let floors: Vec<ScanFloor> = groups
            .iter()
            .filter_map(|group| {
                self.floors.get(group).map(|boundary| ScanFloor {
                    group: *group,
                    boundary: *boundary,
                })
            })
            .collect();
        // at `Quorum` this page takes the barrier of each of its groups with no floor
        let barriers: Vec<u64> = if self.level == ReadLevel::Quorum {
            groups
                .iter()
                .filter(|group| !self.floors.contains_key(group))
                .copied()
                .collect()
        } else {
            Vec::new()
        };
        for group in &barriers {
            *self.barriers.entry(*group).or_default() += 1;
        }
        let stream = &mut self.streams[at];
        stream.busy = true;
        Some(ClusterAsk {
            stream: at,
            asked: now,
            node: self.members[stream.member],
            slot: stream.slot,
            tablets,
            taken: stream.taken,
            floors,
            groups: unlearned,
            held: self.floors.clone(),
            barriers,
        })
    }

    /// Release what a page held, once its answer or its failure is in
    ///
    /// # Arguments
    ///
    /// * `ask` - The page
    fn release(&mut self, ask: &ClusterAsk) {
        for group in &ask.barriers {
            if let Some(held) = self.barriers.get_mut(group) {
                *held = held.saturating_sub(1);
                if *held == 0 {
                    self.barriers.remove(group);
                }
            }
        }
        self.streams[ask.stream].busy = false;
    }

    /// Put a page's tablets back at the front of its member's lane, as they stood, for its member's
    /// streams to ask first and any other to take last
    ///
    /// # Arguments
    ///
    /// * `at` - The stream, by its index
    ///
    /// # Errors
    ///
    /// A tablet past its patience with no copy that can be asked.
    fn put_back(&mut self, at: usize, now: Instant) -> Result<(), Errors> {
        let member = self.streams[at].member;
        let batch = std::mem::take(&mut self.streams[at].batch);
        // what it took from another's lane is its member's own now, and counted once already
        self.streams[at].taken = 0;
        // its lowest tablet at the very front, as it was asked
        for tablet in batch.into_iter().rev() {
            if !self.tablets.contains_key(&tablet) {
                continue;
            }
            // a tablet the map no longer lets this member be asked for is dealt by the map, or rests,
            // never left in a lane no stream may take it from (Resolved #409)
            let lane = self.lane_tablet(tablet);
            if lane.slot_of(member).is_some() {
                self.lanes[member].push_front(lane);
            } else {
                self.redeal(tablet, now)?;
            }
        }
        self.streams_wanted = true;
        Ok(())
    }

    /// Make a stream wait before it asks again, each time in a row longer and jittered by the scan's
    /// draw, so streams that met the same thing do not ask again together
    ///
    /// # Arguments
    ///
    /// * `at` - The stream, by its index
    /// * `now` - The time
    fn hold_off(&mut self, at: usize, now: Instant) {
        let stream = &mut self.streams[at];
        let wait = backoff(STREAM_WAIT_MIN, STREAM_WAIT_MAX, stream.idle_rounds);
        stream.idle_rounds = stream.idle_rounds.saturating_add(1);
        let jitter = Duration::from_micros(mix(self.seed ^ (u64::from(stream.idle_rounds) << 32) ^ at as u64) % 1_000);
        stream.wait_until = Some(now + wait + jitter);
    }

    /// Judge a page's answer before its body is read: learn its tablets' groups, and hold each group
    /// to the floor the scan held when it asked and to a caller's token
    ///
    /// # Arguments
    ///
    /// * `ask` - The page as it was asked
    /// * `page` - Its frame
    /// * `answer` - Its answer, already held to its frame
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// An answer placing a caller's token's tablet in another group than the token names, which ends
    /// the scan `UnknownLineage` by name, as a get refuses a token of another lineage.
    pub(super) fn judge(
        &mut self,
        ask: &ClusterAsk,
        page: &ScanPage,
        answer: &ScanAnswer,
        now: Instant,
    ) -> Result<Judged, Errors> {
        self.release(ask);
        // each requested tablet's group, as its map names it
        if let Some(map) = &answer.map {
            for (tablet, entry) in page.tablets.iter().zip(map.iter()) {
                if *entry == SCAN_MAP_REFUSED {
                    continue;
                }
                let Some(group) = answer.groups.get(usize::from(*entry)).map(|floor| floor.group) else {
                    continue;
                };
                // a token of the tablet in another group: the scan ends by name
                if let Some(token) = self
                    .tokens
                    .iter()
                    .find(|token| token.tablet == tablet && token.group.0 != group)
                {
                    let named = token.group.0;
                    let _ = self.put_back(ask.stream, now);
                    return Err(Errors::Server {
                        query_id: Some(page.page),
                        index: None,
                        code: ErrorCode::UnknownLineage,
                        msg: format!(
                            "a session token of tablet {tablet} names group {named:x}, and this scan's answer reads the tablet in group {group:x}"
                        ),
                    });
                }
                if let Some(state) = self.tablets.get_mut(&tablet) {
                    state.group = Some(group);
                }
            }
        }
        // the groups this page's tablets are in, or guessed to be in: no other group's floor is the
        // answer's to raise (Resolved #410)
        let ours = self.groups_of(&ask.tablets);
        // a group's boundary below the floor held when the page was asked, or below a caller's token,
        // drops the page whole: the floor rides its next ask
        let mut dropped = false;
        for floor in &answer.groups {
            if floor.boundary < ask.held.get(&floor.group).copied().unwrap_or(0) {
                dropped = true;
            }
            if !ours.contains(&floor.group) {
                continue;
            }
            // at `Quorum` a token's floor joins the floors once an answer names its group
            let token = self
                .tokens
                .iter()
                .filter(|token| token.group.0 == floor.group)
                .map(|token| token.index)
                .max();
            if let Some(index) = token {
                if self.floors.get(&floor.group).is_none_or(|at| *at < index) {
                    Arc::make_mut(&mut self.floors).insert(floor.group, index);
                }
                if floor.boundary < index {
                    dropped = true;
                }
            }
        }
        // a page that asked no groups names every group of the tablets it read, or it read one this
        // scan cannot hold to its floor: dropped, its groups asked again (Resolved #415)
        if !page.groups {
            let named: BTreeSet<u64> = answer.groups.iter().map(|floor| floor.group).collect();
            if let Some(reached) = answer.reached {
                // truncation cannot happen: a tablet is below the count
                #[allow(clippy::cast_possible_truncation)]
                let stopped = tablet_of(reached) as u16;
                dropped |= page
                    .tablets
                    .iter()
                    .take_while(|tablet| *tablet <= stopped)
                    .filter(|tablet| !answer.refused(*tablet))
                    .filter_map(|tablet| self.group_of(tablet))
                    .any(|group| !named.contains(&group));
            }
        }
        if dropped {
            // its tablets asked their groups again, since a page dropped read a group its floor was not
            // sent under, and its stream held off before it asks the copy behind again (Resolved #410)
            for tablet in ask.tablets.iter() {
                if let Some(state) = self.tablets.get_mut(&tablet) {
                    state.group = None;
                }
            }
            self.put_back(ask.stream, now)?;
            self.hold_off(ask.stream, now);
            return Ok(Judged::Dropped);
        }
        Ok(Judged::Take)
    }

    /// The groups some tablets are in as the scan knows them, or as the route table guesses
    ///
    /// # Arguments
    ///
    /// * `tablets` - The tablets
    fn groups_of(&self, tablets: &TabletSet) -> BTreeSet<u64> {
        tablets.iter().filter_map(|tablet| self.group_key(tablet)).collect()
    }

    /// Take a page whose body was read: raise each of its groups' floors, send each refused tablet where
    /// its refusal sends it, and put what it did not finish back
    ///
    /// # Arguments
    ///
    /// * `ask` - The page as it was asked
    /// * `answer` - Its answer
    /// * `finished` - The tablets it finished
    /// * `moved` - Whether it moved the scan on: finished a tablet or moved a cursor, a refusal being
    ///   no progress (Resolved #409)
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// A tablet past its patience, by the refusal it last met.
    pub(super) fn take(
        &mut self,
        ask: &ClusterAsk,
        answer: &ScanAnswer,
        finished: &TabletSet,
        moved: bool,
        now: Instant,
    ) -> Result<(), Errors> {
        // each of its groups' floors raised to the boundary the page read it at, never lowered, and no
        // group's its page's tablets are not in (Resolved #410)
        let ours = self.groups_of(&ask.tablets);
        let raised: Vec<ScanFloor> = answer
            .groups
            .iter()
            .filter(|floor| ours.contains(&floor.group))
            .filter(|floor| self.floors.get(&floor.group).is_none_or(|at| *at < floor.boundary))
            .copied()
            .collect();
        if !raised.is_empty() {
            let floors = Arc::make_mut(&mut self.floors);
            for floor in raised {
                floors.insert(floor.group, floor.boundary);
            }
        }
        let at = ask.stream;
        let member = self.streams[at].member;
        // a page that moved asks next twice the tablets it read into, those it finished and the one it
        // stopped in, so the tablets past them wait in a lane where a faster member's streams may take them
        // (O187); a tablet asked alone says nothing of what its stream's pages read
        let alone = ask.tablets.len() == 1
            && ask
                .tablets
                .iter()
                .all(|tablet| self.tablets.get(&tablet).is_some_and(|state| state.alone));
        if moved && !alone && answer.reached.is_some() {
            let reach = finished.len() + usize::from(answer.cursor().is_some());
            self.streams[at].want = (2 * reach).clamp(BATCH_MIN, BATCH);
        }
        // what it finished leaves the scan
        for tablet in finished.iter() {
            self.tablets.remove(&tablet);
        }
        // what it refused goes where the refusal sends it
        for refusal in &answer.refusals {
            self.streams[at].batch.retain(|tablet| *tablet != refusal.tablet);
            let why = format!("tablet {} of this scan was refused {:?}", refusal.tablet, refusal.code);
            self.refused(refusal.tablet, member, refusal.code, why, now)?;
        }
        // what it answered and did not finish is answered: its refusals forgotten, back in its lane
        for tablet in &self.streams[at].batch {
            if let Some(state) = self.tablets.get_mut(tablet) {
                state.refused_by.clear();
                state.refused_since = None;
                state.rounds = 0;
                state.last = None;
            }
        }
        self.put_back(at, now)?;
        // a page that moved nothing, its work or deadline spent first or its tablets refused, waits
        // before its stream asks again
        if moved {
            self.streams[at].idle_rounds = 0;
        } else {
            self.hold_off(at, now);
        }
        Ok(())
    }

    /// Send a tablet a member refused where its refusal sends it: a page of its own on the same node
    /// the first time, else another copy, every refusal counted against its patience
    ///
    /// # Arguments
    ///
    /// * `tablet` - The tablet
    /// * `member` - The member that refused it
    /// * `code` - Why
    /// * `why` - What was said
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// A tablet refused for the scan's patience since it was last answered, by the refusal it met
    /// (Resolved #409).
    fn refused(&mut self, tablet: u16, member: usize, code: ErrorCode, why: String, now: Instant) -> Result<(), Errors> {
        let patience = self.patience;
        let Some(state) = self.tablets.get_mut(&tablet) else {
            return Ok(());
        };
        let since = *state.refused_since.get_or_insert(now);
        // refused, by whichever copy, for as long as the scan waits for a tablet: it ends by name
        if now.saturating_duration_since(since) >= patience {
            return Err(Errors::Server {
                query_id: None,
                index: None,
                code,
                msg: format!("{why}, and no copy answered it for {patience:?}"),
            });
        }
        state.last = Some((code, why));
        match code {
            // another executor of the same node hosts it: asked of that node alone, where the page
            // lands on the executor hosting its one tablet, once; refused so alone, another copy
            ErrorCode::HostedElsewhere if !state.alone => {
                state.alone = true;
                let lane = self.lane_tablet(tablet);
                if lane.slot_of(member).is_some() {
                    self.lanes[member].push_front(lane);
                    self.streams_wanted = true;
                    Ok(())
                } else {
                    self.redeal(tablet, now)
                }
            }
            // the node holds no copy of it now, or that copy cannot be read now: another is asked, or
            // it rests once every one refused it; a node that holds none may hold another group of it
            // now, so it is asked its group again
            _ => {
                if code == ErrorCode::StaleTopology {
                    state.group = None;
                }
                state.refused_by.insert(member);
                state.alone = false;
                self.redeal(tablet, now)
            }
        }
    }

    /// Take a page that failed whole: shed, its connection lost, unanswered, or refused
    ///
    /// # Arguments
    ///
    /// * `ask` - The page as it was asked
    /// * `error` - Why it failed
    /// * `now` - The time
    ///
    /// # Errors
    ///
    /// A refusal no later ask would be answered differently, which ends the scan; or a tablet past its
    /// patience.
    pub(super) fn failed(&mut self, ask: &ClusterAsk, error: Errors, now: Instant) -> Result<(), Errors> {
        self.release(ask);
        let at = ask.stream;
        let member = self.streams[at].member;
        let code = match &error {
            Errors::Server { code, .. } => Some(*code),
            Errors::IO(_) | Errors::ConnectionPool(_) => Some(ErrorCode::ConnectionLost),
            _ => None,
        };
        match code {
            // shed: its tablets back on its member's lane for whichever stream is free, and its stream
            // held off once it is shed again with nothing answered between (O139, O148)
            Some(ErrorCode::Shedding) => {
                let shed_before = self.streams[at].idle_rounds > 0;
                self.put_back(at, now)?;
                if shed_before {
                    self.hold_off(at, now);
                } else {
                    self.streams[at].idle_rounds = 1;
                }
                Ok(())
            }
            // a node that holds none of them now, a copy that cannot be read now, a node that did not
            // answer, or a connection lost: its tablets asked of another copy from where they stood,
            // nothing of the page handed on
            Some(
                code @ (ErrorCode::StaleTopology
                | ErrorCode::Unavailable
                | ErrorCode::Quarantined
                | ErrorCode::Timeout
                | ErrorCode::ConnectionLost
                | ErrorCode::QuorumUnavailable
                | ErrorCode::NotLeader
                | ErrorCode::OutcomeUnknown
                | ErrorCode::WireVersion),
            ) => {
                let why = format!("a page of this scan failed: {error}");
                // its batch goes where its failure sends it, none of it taken by this stream any longer
                self.streams[at].taken = 0;
                for tablet in std::mem::take(&mut self.streams[at].batch) {
                    self.refused(tablet, member, code, why.clone(), now)?;
                }
                // a node no connection could be had to, or that answered nothing, is asked nothing for
                // a while, so its other streams do not each wait out a page before their tablets move
                // a member on a build before the scans' wire version, as part way through a rolling
                // upgrade, is asked nothing for a while too (Resolved #415)
                if matches!(
                    code,
                    ErrorCode::ConnectionLost | ErrorCode::Timeout | ErrorCode::Unavailable | ErrorCode::WireVersion
                ) {
                    self.suspend(member, now)?;
                }
                Ok(())
            }
            // anything else is answered the same however often it is asked
            _ => {
                let _ = self.put_back(at, now);
                Err(error)
            }
        }
    }
}

#[cfg(test)]
mod tests;
