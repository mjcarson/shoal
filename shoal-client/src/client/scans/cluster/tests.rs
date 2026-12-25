//! The cluster scan state machine against synthetic routes and answers
//! ([F153](../../../../../../docs/src/features/cluster-scan-driver.md))

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use shoal_proto::client::Errors;
use shoal_proto::shared::identity::{ClusterId, GroupId, NodeId, TableId};
use shoal_proto::shared::placement::tablet_range;
use shoal_proto::shared::protocol::admin::{TopologyFrame, TopologyMember};
use shoal_proto::shared::protocol::error::ErrorCode;
use shoal_proto::shared::protocol::read::{ReadLevel, SessionToken};
use shoal_proto::shared::protocol::scan::{
    ScanAnswer, ScanBody, ScanEnded, ScanFloor, ScanPage, ScanRefusal, ScanTarget, TabletSet, SCAN_MAP_REFUSED,
};
use shoal_proto::shared::routes::RouteTable;
use shoal_proto::shared::scan_lanes::Prefer;

use super::{ClusterAsk, ClusterState, Judged};

/// Every tablet there is, as a tablet's type
// truncation cannot happen: the tablet count fits sixteen bits
#[allow(clippy::cast_possible_truncation)]
const TABLET_COUNT_U16: u16 = shoal_proto::shared::placement::TABLET_COUNT as u16;

/// The table every test scans
fn table() -> TableId {
    TableId::of("Notes")
}

/// A frame of three members of two shards each at a factor of three, every one up
fn frame() -> TopologyFrame {
    let members: Vec<TopologyMember> = (1..=3u64)
        .map(|n| TopologyMember {
            node: NodeId::from(n),
            client: format!("10.0.0.{n}:12000"),
            data: format!("10.0.0.{n}:12001"),
            control: format!("10.0.0.{n}:12002"),
            shards: 2,
            role: "voter".to_string(),
            health: "up".to_string(),
            phase: "member".to_string(),
            state: "up".to_string(),
            incarnation: 1,
            shards_failed: Vec::new(),
            quarantined: Vec::new(),
            lead_weight: 1,
        })
        .collect();
    TopologyFrame {
        cluster: ClusterId::mint(),
        version: 9,
        leader: None,
        placement: members.iter().map(|member| member.node).collect(),
        members,
        desired_rf: 3,
        active_rf: 3,
        write_consistency: "quorum".to_string(),
        read_consistency: "one".to_string(),
        tables: vec![("Notes".to_string(), table())],
        table_read_policy: Vec::new(),
        configurations: Vec::new(),
        moves: Vec::new(),
        tombstones: Vec::new(),
    }
}

/// The routes a frame describes
///
/// # Arguments
///
/// * `frame` - The frame
fn routes(frame: &TopologyFrame) -> Arc<RouteTable> {
    Arc::new(RouteTable::from_frame(frame).expect("a placed frame routes"))
}

/// A scan of some tablets
///
/// # Arguments
///
/// * `routes` - Its routes
/// * `level` - Its level
/// * `tablets` - Its tablets
/// * `tokens` - The writes it is held after
/// * `per_shard` - The streams each executor gets
/// * `patience` - How long a tablet may go unanswered by every copy
fn scan_with(
    routes: &Arc<RouteTable>,
    level: ReadLevel,
    tablets: &TabletSet,
    tokens: Vec<SessionToken>,
    per_shard: usize,
    patience: Duration,
) -> ClusterState {
    ClusterState::new(
        routes.clone(),
        table(),
        level,
        Prefer::Followers,
        uuid::Uuid::now_v7(),
        tablets,
        &[],
        tokens,
        per_shard,
        patience,
    )
}

/// A scan of some tablets at a level, followers first, two streams an executor
///
/// # Arguments
///
/// * `routes` - Its routes
/// * `level` - Its level
/// * `tablets` - Its tablets
/// * `tokens` - The writes it is held after
fn scan(routes: &Arc<RouteTable>, level: ReadLevel, tablets: &TabletSet, tokens: Vec<SessionToken>) -> ClusterState {
    scan_with(routes, level, tablets, tokens, 2, Duration::from_secs(60))
}

/// The frame an ask goes out as
///
/// # Arguments
///
/// * `ask` - The ask
fn page_of(ask: &ClusterAsk) -> ScanPage {
    ScanPage {
        page: uuid::Uuid::now_v7(),
        scan: uuid::Uuid::now_v7(),
        target: table().0,
        fingerprint: 1,
        layout: 0,
        kind: ScanTarget::Table,
        level: Some(ReadLevel::One),
        latency: None,
        body: ScanBody::Rows,
        tablet_bits: 12,
        groups: ask.groups,
        rows: 0,
        answer_bytes: 0,
        work: 0,
        deadline_ms: 0,
        tablets: ask.tablets.clone(),
        cursors: Vec::new(),
        floors: ask.floors.clone(),
        terms: Vec::new(),
        spec: bytes::Bytes::new(),
    }
}

/// An answer that read every tablet of a page whole, each in its routes' group at a boundary
///
/// # Arguments
///
/// * `routes` - The routes whose groups it reads the tablets in
/// * `page` - The page
/// * `boundary` - The boundary every group is read at
fn whole(routes: &RouteTable, page: &ScanPage, boundary: u64) -> ScanAnswer {
    let mut answer = ScanAnswer::empty(page.page, ScanBody::Rows, ScanEnded::Tablets);
    let last = page.tablets.iter().last().expect("a page asks a tablet");
    answer.reached = Some(tablet_range(last).1);
    // each tablet's group, its boundary, and the map the page asked for
    let group_of = |tablet: u16| routes.group(table(), usize::from(tablet)).expect("the table is framed").0;
    let groups: BTreeSet<u64> = page.tablets.iter().map(group_of).collect();
    answer.groups = groups.iter().map(|group| ScanFloor { group: *group, boundary }).collect();
    if page.groups {
        answer.map = Some(
            page.tablets
                .iter()
                .map(|tablet| {
                    let at = groups.iter().position(|held| *held == group_of(tablet)).expect("its group is named");
                    u8::try_from(at).expect("a page's groups are fewer than 255")
                })
                .collect(),
        );
    }
    answer
}

/// An answer that read some tablets of a page whole and stopped part way into the next, as a page of
/// rows does once its answer is full, or read every tablet whole when it asked no more
///
/// # Arguments
///
/// * `routes` - The routes whose groups it reads the tablets in
/// * `page` - The page
/// * `boundary` - The boundary every group is read at
/// * `finish` - How many of its tablets it read whole before the one it stopped in
fn partway(routes: &RouteTable, page: &ScanPage, boundary: u64, finish: usize) -> ScanAnswer {
    let mut answer = whole(routes, page, boundary);
    // the tablet it stopped in, past the ones it finished, if the page asked one
    if let Some(stopped) = page.tablets.iter().nth(finish) {
        answer.reached = Some(tablet_range(stopped).0 + 1);
    }
    answer
}

/// An answer refusing every tablet of a page by one code
///
/// # Arguments
///
/// * `page` - The page
/// * `code` - Why
fn refusing(page: &ScanPage, code: ErrorCode) -> ScanAnswer {
    let mut answer = ScanAnswer::empty(page.page, ScanBody::Rows, ScanEnded::Tablets);
    answer.refusals = page.tablets.iter().map(|tablet| ScanRefusal { tablet, code }).collect();
    if page.groups {
        answer.map = Some(vec![SCAN_MAP_REFUSED; page.tablets.len()]);
    }
    answer
}

/// A whole page's failure by a code
///
/// # Arguments
///
/// * `code` - Why
fn failure(code: ErrorCode) -> Errors {
    Errors::Server {
        query_id: None,
        index: None,
        code,
        msg: format!("{code:?}"),
    }
}

/// Every tablet is dealt once and read once, from a follower unless a member out of tablets it
/// follows took one it leads (X38's rule), and the scan ends with each finished
#[test]
fn every_tablet_is_read_once_from_a_follower() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..TABLET_COUNT_U16).collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let mut finished: BTreeMap<u16, usize> = BTreeMap::new();
    let mut by_node: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut from_leaders = 0usize;
    let mut rounds = 0;
    while !state.done() {
        rounds += 1;
        assert!(rounds < 1_000, "the scan never ended");
        // a few pages at a time, as answers coming back one by one leave room for
        let asks = state.next_asks(4, Instant::now()).expect("no tablet runs out of patience");
        assert!(!asks.is_empty(), "a scan with tablets left asks a page");
        for ask in asks {
            assert!(ask.tablets.len() <= super::BATCH);
            // a page asks only tablets its node holds a copy of on its slot
            for tablet in ask.tablets.iter() {
                assert!(
                    routes
                        .copies(usize::from(tablet))
                        .any(|(member, addr)| routes.members[usize::from(member)].node == ask.node && addr.shard == ask.slot),
                    "tablet {tablet} was asked of a node or slot holding no copy of it"
                );
                let leader = routes.leader(table(), usize::from(tablet)).expect("a framed table has leaders");
                from_leaders += usize::from(leader.node == ask.node);
            }
            let page = page_of(&ask);
            let answer = whole(&routes, &page, 10);
            assert_eq!(state.judge(&ask, &page, &answer, Instant::now()).expect("no token"), Judged::Take);
            let done = answer.finished(&page);
            for tablet in done.iter() {
                *finished.entry(tablet).or_default() += 1;
            }
            *by_node.entry(ask.node).or_default() += done.len();
            state.take(&ask, &answer, &done, true, Instant::now()).expect("no tablet runs out of patience");
        }
    }
    // each tablet finished exactly once
    assert_eq!(finished.len(), TABLET_COUNT_U16 as usize);
    assert!(finished.values().all(|count| *count == 1));
    // spread over every member: with followers first each reads about a third
    assert_eq!(by_node.len(), 3, "{by_node:?}");
    assert!(by_node.values().all(|read| *read > 1_000), "{by_node:?}");
    // and from followers but for the scan's tail, where a member out of tablets it follows reads one
    // it leads rather than wait: about one in twenty, by the scan's draw
    assert!(from_leaders * 8 < TABLET_COUNT_U16 as usize, "{from_leaders} tablets were read from their leaders");
}

/// A tablet is read where it was dealt: scans of one tablet, each by its own draw, ask it of each of
/// its followers in turn, never only of the member whose streams happen to be looked at first
#[test]
fn a_tablet_is_read_where_it_was_dealt() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [11u16].into_iter().collect();
    let leader = routes.leader(table(), 11).expect("framed").node;
    let mut asked: BTreeMap<NodeId, usize> = BTreeMap::new();
    for _ in 0..40 {
        let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
        let asks = state.next_asks(64, Instant::now()).expect("patient");
        assert_eq!(asks.len(), 1);
        *asked.entry(asks[0].node).or_default() += 1;
    }
    // both followers, and never the leader while a follower can be asked
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert!(!asked.contains_key(&leader), "{asked:?}");
}

/// A page whose group was read below the floor the scan held when it asked it is dropped, its
/// tablets asked again carrying the floor
#[test]
fn a_page_below_a_known_floor_is_dropped_and_asked_again() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..4u16).collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_secs(60));
    // a first page read at 50, stopping inside its first tablet
    let asks = state.next_asks(1, Instant::now()).expect("patient");
    let ask = &asks[0];
    let page = page_of(ask);
    let first = page.tablets.iter().next().expect("a tablet");
    let group = routes.group(table(), usize::from(first)).expect("framed").0;
    let mut answer = whole(&routes, &page, 50);
    answer.reached = Some(tablet_range(first).0 + 1);
    assert_eq!(state.judge(ask, &page, &answer, Instant::now()).expect("no token"), Judged::Take);
    let done = answer.finished(&page);
    assert!(done.is_empty());
    state.take(ask, &answer, &done, true, Instant::now()).expect("patient");
    // the next page of that group carries the floor, and an answer below it is dropped
    let asks = state.next_asks(64, Instant::now()).expect("patient");
    let again = asks
        .iter()
        .find(|ask| ask.tablets.contains(first))
        .expect("the tablet is asked again")
        .clone();
    assert!(again.floors.contains(&ScanFloor { group, boundary: 50 }), "{:?}", again.floors);
    let page = page_of(&again);
    let below = whole(&routes, &page, 40);
    assert_eq!(state.judge(&again, &page, &below, Instant::now()).expect("no token"), Judged::Dropped);
    // the other pages in flight come back whole, and the dropped one's tablets are asked again
    for ask in asks.iter().filter(|ask| ask.stream != again.stream) {
        let page = page_of(ask);
        let answer = whole(&routes, &page, 60);
        state.judge(ask, &page, &answer, Instant::now()).expect("no token");
        let done = answer.finished(&page);
        state.take(ask, &answer, &done, true, Instant::now()).expect("patient");
    }
    let asks = state.next_asks(64, Instant::now() + Duration::from_secs(1)).expect("patient");
    let third = asks.iter().find(|ask| ask.tablets.contains(first)).expect("asked a third time");
    assert!(third.floors.iter().any(|floor| floor.group == group && floor.boundary >= 50));
    assert!(!state.done());
}

/// At `Quorum` a group the scan holds no floor of takes one barrier: no two pages in flight take it,
/// and each group takes exactly one over the whole scan
#[test]
fn a_quorum_scan_takes_one_barrier_a_group() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..1024u16).collect();
    let mut state = scan(&routes, ReadLevel::Quorum, &tablets, Vec::new());
    let mut barriers_taken: BTreeMap<u64, usize> = BTreeMap::new();
    let mut rounds = 0;
    while !state.done() {
        rounds += 1;
        assert!(rounds < 1_000, "the scan never ended");
        let asks = state.next_asks(64, Instant::now()).expect("patient");
        assert!(!asks.is_empty(), "a scan with tablets left asks a page");
        // no group's barrier is taken by two pages in flight at once
        let mut in_flight: BTreeSet<u64> = BTreeSet::new();
        for ask in &asks {
            for group in &ask.barriers {
                assert!(in_flight.insert(*group), "group {group:x} took two barriers at once");
                *barriers_taken.entry(*group).or_default() += 1;
            }
        }
        for ask in asks {
            let page = page_of(&ask);
            let answer = whole(&routes, &page, 10);
            state.judge(&ask, &page, &answer, Instant::now()).expect("no token");
            let done = answer.finished(&page);
            state.take(&ask, &answer, &done, true, Instant::now()).expect("patient");
        }
    }
    assert!(!barriers_taken.is_empty());
    assert!(barriers_taken.values().all(|taken| *taken == 1), "{barriers_taken:?}");
}

/// A tablet a copy refuses is asked of another, and one every copy refused rests before it is asked
/// again
#[test]
fn a_refused_tablet_is_asked_of_another_copy() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [7u16].into_iter().collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let mut asked: BTreeSet<NodeId> = BTreeSet::new();
    // each copy refuses it in turn
    for _ in 0..3 {
        let asks = state.next_asks(64, Instant::now()).expect("patient");
        assert_eq!(asks.len(), 1);
        let ask = &asks[0];
        assert!(asked.insert(ask.node), "a copy that refused it was asked again");
        let page = page_of(ask);
        let answer = refusing(&page, ErrorCode::Unavailable);
        state.judge(ask, &page, &answer, Instant::now()).expect("no token");
        state.take(ask, &answer, &TabletSet::new(), true, Instant::now()).expect("patient");
    }
    assert_eq!(asked.len(), 3);
    // every copy refused it: it rests, and is asked again once its rest is over
    assert!(state.resting());
    assert!(state.next_asks(64, Instant::now()).expect("patient").is_empty());
    let later = Instant::now() + Duration::from_secs(2);
    assert_eq!(state.next_asks(64, later).expect("patient").len(), 1);
}

/// A tablet no copy answers for longer than the scan's patience ends it by the refusal it last met
#[test]
fn a_tablet_refused_past_its_patience_ends_the_scan_by_its_refusal() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [7u16].into_iter().collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_millis(100));
    let start = Instant::now();
    let mut ended = None;
    // every copy refuses every page whole, quarantined, over a few seconds
    for step in 0..50u32 {
        let at = start + Duration::from_millis(u64::from(step) * 100);
        match state.next_asks(64, at) {
            Ok(asks) => {
                for ask in asks {
                    if let Err(error) = state.failed(&ask, failure(ErrorCode::Quarantined), at) {
                        ended = Some(error);
                    }
                }
            }
            Err(error) => ended = Some(error),
        }
        if ended.is_some() {
            break;
        }
    }
    let Some(Errors::Server { code, .. }) = ended else {
        panic!("the scan did not end by its refusal: {ended:?}");
    };
    assert_eq!(code, ErrorCode::Quarantined);
}

/// A node that holds no copy of a tablet the scan's map placed there has it asked of another copy, and
/// once every copy refused it so it rests, a newer map dealing it again at once
/// ([Resolved #409](../../../../../../docs/src/appendix/resolved/cluster-scan-refusals-end.md))
#[test]
fn a_stale_topology_asks_another_copy_and_a_newer_map_deals_it_again() {
    let frame = frame();
    let first = routes(&frame);
    let tablets: TabletSet = [3u16].into_iter().collect();
    let mut state = scan(&first, ReadLevel::One, &tablets, Vec::new());
    let now = Instant::now();
    let mut asked = BTreeSet::new();
    // every copy says it holds none now, each asked once
    for _ in 0..3 {
        let asks = state.next_asks(64, now).expect("patient");
        assert_eq!(asks.len(), 1, "a tablet one copy refused stale was not asked of another");
        assert!(asked.insert(asks[0].node), "a copy that refused it stale was asked again");
        let page = page_of(&asks[0]);
        let answer = refusing(&page, ErrorCode::StaleTopology);
        state.judge(&asks[0], &page, &answer, now).expect("no token");
        state.take(&asks[0], &answer, &TabletSet::new(), false, now).expect("patient");
    }
    assert!(state.resting());
    assert!(state.next_asks(64, now).expect("patient").is_empty());
    // a newer map deals it again at once
    let mut newer = frame.clone();
    newer.version += 1;
    state.refresh(routes(&newer), now).expect("patient");
    assert!(!state.resting());
    assert_eq!(state.next_asks(64, now).expect("patient").len(), 1);
}

/// A session token whose tablet an answer reads in another group ends the scan `UnknownLineage`
#[test]
fn a_token_of_another_lineage_ends_a_scan_by_name() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [5u16].into_iter().collect();
    let token = SessionToken {
        cluster: routes.cluster,
        table: table(),
        tablet: 5,
        group: GroupId(0xdead),
        index: 3,
    };
    let mut state = scan(&routes, ReadLevel::One, &tablets, vec![token]);
    let asks = state.next_asks(64, Instant::now()).expect("patient");
    let page = page_of(&asks[0]);
    let answer = whole(&routes, &page, 10);
    let Err(Errors::Server { code, .. }) = state.judge(&asks[0], &page, &answer, Instant::now()) else {
        panic!("a token of another lineage was taken");
    };
    assert_eq!(code, ErrorCode::UnknownLineage);
}

/// At `One` a token's floor rides its group's pages from the first; at `Quorum` it is held back until
/// its group's first answer, which is dropped when read below it
#[test]
fn a_session_token_is_its_groups_floor() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [5u16].into_iter().collect();
    let group = routes.group(table(), 5).expect("framed");
    let token = SessionToken {
        cluster: routes.cluster,
        table: table(),
        tablet: 5,
        group,
        index: 30,
    };
    let floor = ScanFloor {
        group: group.0,
        boundary: 30,
    };
    // at `One` the first page carries it
    let mut one = scan(&routes, ReadLevel::One, &tablets, vec![token]);
    let asks = one.next_asks(64, Instant::now()).expect("patient");
    assert!(asks[0].floors.contains(&floor));
    // at `Quorum` the first page names no floor, so its group takes a barrier
    let mut quorum = scan(&routes, ReadLevel::Quorum, &tablets, vec![token]);
    let asks = quorum.next_asks(64, Instant::now()).expect("patient");
    assert!(asks[0].floors.is_empty());
    assert_eq!(asks[0].barriers, vec![group.0]);
    // a boundary below the token drops the page, and the next carries the token's floor
    let page = page_of(&asks[0]);
    let answer = whole(&routes, &page, 20);
    assert_eq!(quorum.judge(&asks[0], &page, &answer, Instant::now()).expect("its lineage"), Judged::Dropped);
    let asks = quorum.next_asks(64, Instant::now()).expect("patient");
    assert!(asks[0].floors.contains(&floor));
}

/// A shed page is asked again at once, and a stream shed twice in a row holds off, so a scan whose
/// every copy sheds waits between asks rather than spinning
#[test]
fn a_shed_stream_holds_off_only_once_shed_again() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [9u16].into_iter().collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_secs(60));
    let now = Instant::now();
    // the first shed is asked again at once
    let asks = state.next_asks(64, now).expect("patient");
    state.failed(&asks[0], failure(ErrorCode::Shedding), now).expect("a shed page is asked again");
    let asks = state.next_asks(64, now).expect("patient");
    assert_eq!(asks.len(), 1);
    state.failed(&asks[0], failure(ErrorCode::Shedding), now).expect("a shed page is asked again");
    // shed again and again at one instant: each stream shed twice holds off, until none may ask
    let mut asked = 2;
    loop {
        let asks = state.next_asks(64, now).expect("patient");
        if asks.is_empty() {
            break;
        }
        asked += asks.len();
        assert!(asked < 20, "a shed scan spun without holding off");
        for ask in asks {
            state.failed(&ask, failure(ErrorCode::Shedding), now).expect("a shed page is asked again");
        }
    }
    // and its streams ask again once their waits are over
    let wake = state.next_wake().expect("a held stream wakes");
    assert!(wake > now);
    assert_eq!(state.next_asks(64, wake).expect("patient").len(), 1);
}

/// Answer every page asked now whole, or fail those asked of one node by a code, until the scan ends
///
/// # Arguments
///
/// * `state` - The scan
/// * `routes` - The routes whose groups the answers name
/// * `failing` - The node whose pages fail, and how
/// * `now` - The time the scan is driven at
///
/// Returns each node's pages answered.
fn drive(
    state: &mut ClusterState,
    routes: &RouteTable,
    failing: Option<(NodeId, ErrorCode)>,
    now: Instant,
) -> BTreeMap<NodeId, usize> {
    let mut answered: BTreeMap<NodeId, usize> = BTreeMap::new();
    let mut rounds = 0;
    while !state.done() {
        rounds += 1;
        assert!(rounds < 1_000, "the scan never ended");
        let asks = state.next_asks(8, now).expect("patient");
        assert!(!asks.is_empty(), "a scan with tablets left and copies to ask asked nothing");
        for ask in asks {
            match failing {
                Some((node, code)) if node == ask.node => {
                    state.failed(&ask, failure(code), now).expect("patient");
                }
                _ => {
                    let page = page_of(&ask);
                    let answer = whole(routes, &page, 10);
                    state.judge(&ask, &page, &answer, Instant::now()).expect("no token");
                    let done = answer.finished(&page);
                    state.take(&ask, &answer, &done, true, now).expect("patient");
                    *answered.entry(ask.node).or_default() += 1;
                }
            }
        }
    }
    answered
}

/// A node that answers nothing, its connections lost, is asked nothing for a while and its lane is
/// read from other copies, so its other streams do not each wait out a page first
#[test]
fn a_member_that_answers_nothing_has_its_lane_read_from_other_copies() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..1024u16).collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let lost = routes.members[1].node;
    let now = Instant::now();
    let answered = drive(&mut state, &routes, Some((lost, ErrorCode::ConnectionLost)), now);
    // the lost node answered nothing, and the others read every tablet
    assert!(!answered.contains_key(&lost), "{answered:?}");
    assert_eq!(answered.len(), 2, "{answered:?}");
}

/// A newer map that marks a member down deals the tablets waiting in its lane to the copies left
#[test]
fn a_map_that_marks_a_member_down_deals_its_lane_to_the_copies_left() {
    let frame = frame();
    let first = routes(&frame);
    let tablets: TabletSet = (0..1024u16).collect();
    let mut state = scan(&first, ReadLevel::One, &tablets, Vec::new());
    let down = first.members[2].node;
    // the member is down in the next map, before any page was asked of it
    let mut newer = frame.clone();
    newer.version += 1;
    newer.members[2].health = "down".to_string();
    let newer = routes(&newer);
    state.refresh(newer.clone(), Instant::now()).expect("patient");
    let answered = drive(&mut state, &newer, None, Instant::now());
    assert!(!answered.contains_key(&down), "a member the map has down was asked: {answered:?}");
    assert_eq!(answered.len(), 2, "{answered:?}");
}

/// A member suspended for a lost connection, or a stream's wait, never wakes a scan at a time already
/// past, which would spin its loop ([Resolved #408](../../../../../../docs/src/appendix/resolved/cluster-scan-spin.md))
#[test]
fn a_scan_is_never_woken_at_a_time_already_past() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..256u16).collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let start = Instant::now();
    // a page lost with its connection suspends its member, and a stream shed twice holds off
    let asks = state.next_asks(64, start).expect("patient");
    state.failed(&asks[0], failure(ErrorCode::ConnectionLost), start).expect("patient");
    for ask in &asks[1..] {
        state.failed(ask, failure(ErrorCode::Shedding), start).expect("patient");
    }
    let asks = state.next_asks(64, start).expect("patient");
    for ask in &asks {
        state.failed(ask, failure(ErrorCode::Shedding), start).expect("patient");
    }
    // long past both, with no room for a page, nothing it waits for is in the past
    let later = start + Duration::from_secs(5);
    let _ = state.next_asks(0, later).expect("patient");
    assert!(
        state.next_wake().is_none_or(|wake| wake > later),
        "the scan would be woken at {:?}, already past",
        state.next_wake().map(|wake| later.saturating_duration_since(wake))
    );
}

/// A tablet its node refuses `StaleTopology` again and again, the map never moving, ends the scan by
/// that refusal once its patience is spent, never asked for ever
/// ([Resolved #409](../../../../../../docs/src/appendix/resolved/cluster-scan-refusals-end.md))
#[test]
fn a_tablet_its_nodes_keep_refusing_ends_the_scan_by_its_patience() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [21u16].into_iter().collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_millis(500));
    let start = Instant::now();
    let mut ended = None;
    for step in 0..400u32 {
        let at = start + Duration::from_millis(u64::from(step) * 50);
        match state.next_asks(64, at) {
            Ok(asks) => {
                for ask in asks {
                    let page = page_of(&ask);
                    let answer = refusing(&page, ErrorCode::StaleTopology);
                    state.judge(&ask, &page, &answer, Instant::now()).expect("no token");
                    if let Err(error) = state.take(&ask, &answer, &TabletSet::new(), false, at) {
                        ended = Some(error);
                    }
                }
            }
            Err(error) => ended = Some(error),
        }
        if ended.is_some() {
            break;
        }
    }
    let Some(Errors::Server { code, .. }) = ended else {
        panic!("a tablet refused for twenty seconds never ended its scan: {ended:?}");
    };
    assert_eq!(code, ErrorCode::StaleTopology);
}

/// A tablet asked alone that its node refuses `HostedElsewhere` again is asked of another copy, not of
/// the same node at once again ([Resolved #409](../../../../../../docs/src/appendix/resolved/cluster-scan-refusals-end.md))
#[test]
fn a_tablet_hosted_elsewhere_twice_is_asked_of_another_copy() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [22u16].into_iter().collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let now = Instant::now();
    // refused as another executor's, then refused so again when asked alone
    let asks = state.next_asks(64, now).expect("patient");
    let first = asks[0].node;
    let page = page_of(&asks[0]);
    let answer = refusing(&page, ErrorCode::HostedElsewhere);
    state.judge(&asks[0], &page, &answer, Instant::now()).expect("no token");
    state.take(&asks[0], &answer, &TabletSet::new(), false, now).expect("patient");
    let asks = state.next_asks(64, now).expect("patient");
    assert_eq!(asks[0].node, first, "a tablet another executor hosts is asked of its node alone");
    let page = page_of(&asks[0]);
    let answer = refusing(&page, ErrorCode::HostedElsewhere);
    state.judge(&asks[0], &page, &answer, Instant::now()).expect("no token");
    state.take(&asks[0], &answer, &TabletSet::new(), false, now).expect("patient");
    // its node refused it alone too: another copy is asked
    let asks = state.next_asks(64, now + Duration::from_secs(1)).expect("patient");
    assert_eq!(asks.len(), 1);
    assert_ne!(asks[0].node, first, "a node refusing a tablet alone was asked for it again");
}

/// A page's tablets put back once the map has no copy of one left rest until a map gives them one,
/// never left in a lane no stream can take from ([Resolved #409](../../../../../../docs/src/appendix/resolved/cluster-scan-refusals-end.md))
#[test]
fn a_tablet_put_back_with_no_copy_left_rests() {
    let frame = frame();
    let first = routes(&frame);
    let tablets: TabletSet = [23u16].into_iter().collect();
    let mut state = scan(&first, ReadLevel::One, &tablets, Vec::new());
    let now = Instant::now();
    let asks = state.next_asks(64, now).expect("patient");
    // every member down in the map that comes while the page is out
    let mut newer = frame.clone();
    newer.version += 1;
    for member in &mut newer.members {
        member.health = "down".to_string();
    }
    state.refresh(routes(&newer), now).expect("patient");
    // the page shed, its tablet put back
    state.failed(&asks[0], failure(ErrorCode::Shedding), now).expect("patient");
    assert!(state.resting(), "a tablet with no copy left was put in a lane");
}

/// A tablet whose group was learned is asked for its group again once a map puts it in another, as a
/// fourth member placed does, and once a page of it is dropped, so its floor is sent under the group it
/// is in ([Resolved #410](../../../../../../docs/src/appendix/resolved/cluster-scan-groups.md))
#[test]
fn a_tablets_group_is_learned_again_once_it_moves() {
    let frame = frame();
    let first = routes(&frame);
    // a fourth member placed, which gives some tablets another rule and so another group
    let mut grown = frame.clone();
    grown.version += 1;
    let mut fourth = grown.members[0].clone();
    fourth.node = NodeId::from(4);
    fourth.client = "10.0.0.4:12000".to_string();
    grown.members.push(fourth);
    grown.placement.push(NodeId::from(4));
    let grown = routes(&grown);
    let tablet = (0..TABLET_COUNT_U16)
        .find(|tablet| {
            let tablet = usize::from(*tablet);
            first.group(table(), tablet) != grown.group(table(), tablet)
        })
        .expect("a fourth member gives some tablet another group");
    let tablets: TabletSet = [tablet].into_iter().collect();
    let now = Instant::now();
    // a page that learns the tablet's group and stops inside it
    let learn = |state: &mut ClusterState| {
        let asks = state.next_asks(64, now).expect("patient");
        assert!(asks[0].groups);
        let page = page_of(&asks[0]);
        let mut answer = whole(&first, &page, 10);
        answer.reached = Some(tablet_range(tablet).0 + 1);
        state.judge(&asks[0], &page, &answer, Instant::now()).expect("no token");
        state.take(&asks[0], &answer, &TabletSet::new(), true, now).expect("patient");
    };
    let mut state = scan(&first, ReadLevel::One, &tablets, Vec::new());
    learn(&mut state);
    let asks = state.next_asks(64, now).expect("patient");
    assert!(!asks[0].groups, "a learned group was asked again");
    // the map that gives it another group has it asked for its group again
    let mut moved = scan(&first, ReadLevel::One, &tablets, Vec::new());
    learn(&mut moved);
    moved.refresh(grown, now).expect("patient");
    assert!(moved.next_asks(64, now).expect("patient")[0].groups, "a tablet in another group was not asked its group");
    // and a page of it dropped asks for its group again on its next ask
    let page = page_of(&asks[0]);
    let below = whole(&first, &page, 5);
    assert_eq!(state.judge(&asks[0], &page, &below, Instant::now()).expect("no token"), Judged::Dropped);
    let later = now + Duration::from_secs(1);
    assert!(state.next_asks(64, later).expect("patient")[0].groups, "a dropped page's group was not asked again");
}

/// An answer naming groups none of its page's tablets is in raises no floor of theirs
/// ([Resolved #410](../../../../../../docs/src/appendix/resolved/cluster-scan-groups.md))
#[test]
fn an_answer_raises_only_its_pages_groups_floors() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [25u16].into_iter().collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let now = Instant::now();
    let asks = state.next_asks(64, now).expect("patient");
    let page = page_of(&asks[0]);
    let mut answer = whole(&routes, &page, 10);
    answer.reached = Some(tablet_range(25).0 + 1);
    // a group the page never read, beside its own
    answer.groups.push(ScanFloor {
        group: 0xbad,
        boundary: u64::MAX,
    });
    state.judge(&asks[0], &page, &answer, Instant::now()).expect("no token");
    state.take(&asks[0], &answer, &TabletSet::new(), true, now).expect("patient");
    assert!(
        state.floors().iter().all(|floor| floor.group != 0xbad),
        "an answer raised the floor of a group its page did not read: {:?}",
        state.floors()
    );
}

/// At `Quorum` a tablet asked alone waits for its group's barrier as any other does
/// ([Resolved #410](../../../../../../docs/src/appendix/resolved/cluster-scan-groups.md))
#[test]
fn a_tablet_asked_alone_takes_no_second_barrier_of_its_group() {
    let frame = frame();
    let routes = routes(&frame);
    // two tablets of one group, on one member's one slot
    let group = routes.group(table(), 30).expect("framed");
    let other = (31..TABLET_COUNT_U16)
        .find(|tablet| routes.group(table(), usize::from(*tablet)) == Some(group))
        .expect("a group serves more than one tablet");
    let tablets: TabletSet = [30, other].into_iter().collect();
    for _ in 0..20 {
        let mut state = scan(&routes, ReadLevel::Quorum, &tablets, Vec::new());
        let now = Instant::now();
        // the first page refuses one of them as another executor's and reads nothing of the other
        let asks = state.next_asks(64, now).expect("patient");
        let page = page_of(&asks[0]);
        let mut answer = ScanAnswer::empty(page.page, ScanBody::Rows, ScanEnded::Deadline);
        let alone = page.tablets.iter().next().expect("a tablet");
        answer.refusals = vec![ScanRefusal {
            tablet: alone,
            code: ErrorCode::HostedElsewhere,
        }];
        answer.map = Some(
            page.tablets
                .iter()
                .map(|_| SCAN_MAP_REFUSED)
                .collect(),
        );
        state.judge(&asks[0], &page, &answer, Instant::now()).expect("no token");
        state.take(&asks[0], &answer, &TabletSet::new(), true, now).expect("patient");
        // every page asked next: no two take the group's barrier
        let asks = state.next_asks(64, now).expect("patient");
        let taking = asks.iter().filter(|ask| ask.barriers.contains(&group.0)).count();
        assert!(taking <= 1, "{taking} pages in flight took one group's barrier");
    }
}

/// A cluster's page is asked at the instant its floors were held, which its facts carry, and a scan
/// makes no more streams an executor than a connection holds pages
/// ([Resolved #411](../../../../../../docs/src/appendix/resolved/cluster-scan-facts-and-streams.md))
#[test]
fn a_pages_ask_is_timed_where_its_floors_are_held_and_its_streams_are_bounded() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..64u16).collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1_000, Duration::from_secs(60));
    let now = Instant::now();
    let asks = state.next_asks(64, now).expect("patient");
    assert!(asks.iter().all(|ask| ask.asked == now));
    // three members of two slots, at most eight streams each
    assert!(state.streams() <= 3 * 2 * 8, "{} streams", state.streams());
}

/// A map of another cluster, as a redeployed cluster's node on the same address pushes, ends the scan
/// `WrongCluster` by name rather than reading another cluster's copies under this one's floors
/// ([Resolved #414](../../../../../../docs/src/appendix/resolved/cluster-scan-held-to-its-cluster.md))
#[test]
fn a_map_of_another_cluster_ends_the_scan_by_name() {
    let frame = frame();
    let first = routes(&frame);
    let tablets: TabletSet = (0..16u16).collect();
    let mut state = scan(&first, ReadLevel::One, &tablets, Vec::new());
    let mut other = frame.clone();
    other.cluster = ClusterId::mint();
    other.version += 1;
    let Err(Errors::Server { code, .. }) = state.refresh(routes(&other), Instant::now()) else {
        panic!("a scan took another cluster's map");
    };
    assert_eq!(code, ErrorCode::WrongCluster);
}

/// A frame naming one member's copy of a set twice deals the tablet to it once, its copies counted a
/// member each ([Resolved #414](../../../../../../docs/src/appendix/resolved/cluster-scan-held-to-its-cluster.md))
#[test]
fn a_frame_naming_a_copy_twice_counts_it_once() {
    use shoal_proto::shared::protocol::admin::ConfiguredSet;
    let mut frame = frame();
    let first = routes(&frame);
    let tablet = 40u16;
    // the set's first member named three times beside the others
    let mut members: Vec<_> = first.replicas(usize::from(tablet)).to_vec();
    members.insert(0, members[0]);
    members.insert(0, members[0]);
    frame.configurations = vec![ConfiguredSet {
        tablets: vec![tablet],
        members,
        published_at: frame.version,
    }];
    let routes = routes(&frame);
    let tablets: TabletSet = [tablet].into_iter().collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let holders = state.holders_for_tests(tablet);
    let members: BTreeSet<usize> = holders.iter().map(|holder| holder.member).collect();
    assert_eq!(members.len(), holders.len(), "a member's copy was counted twice: {holders:?}");
}

/// A page that asked no groups, every one learned, whose answer leaves out a group it read is dropped
/// and its groups asked again, never taken unjudged against that group's floor
/// ([Resolved #415](../../../../../../docs/src/appendix/resolved/cluster-scan-answers-judged-whole.md))
#[test]
fn an_answer_leaving_out_a_group_it_read_is_dropped() {
    let frame = frame();
    let routes = routes(&frame);
    let tablet = 26u16;
    let tablets: TabletSet = [tablet].into_iter().collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let now = Instant::now();
    // a first page learns the group and stops inside the tablet
    let asks = state.next_asks(64, now).expect("patient");
    let page = page_of(&asks[0]);
    let mut answer = whole(&routes, &page, 10);
    answer.reached = Some(tablet_range(tablet).0 + 1);
    state.judge(&asks[0], &page, &answer, now).expect("no token");
    state.take(&asks[0], &answer, &TabletSet::new(), true, now).expect("patient");
    // the next asks no groups, and its answer reads the tablet naming no group
    let asks = state.next_asks(64, now).expect("patient");
    assert!(!asks[0].groups);
    let page = page_of(&asks[0]);
    let mut silent = whole(&routes, &page, 20);
    silent.groups.clear();
    assert_eq!(
        state.judge(&asks[0], &page, &silent, now).expect("no token"),
        Judged::Dropped,
        "an answer that named no group of a tablet it read was taken"
    );
    // and the next page asks for its groups again
    let later = now + Duration::from_secs(1);
    assert!(state.next_asks(64, later).expect("patient")[0].groups);
}

/// A member whose build predates the scans' wire version, as one is part way through a rolling upgrade,
/// is routed around: its page's tablets are asked of another copy, never ending the scan
/// ([Resolved #415](../../../../../../docs/src/appendix/resolved/cluster-scan-answers-judged-whole.md))
#[test]
fn a_member_on_an_older_wire_is_routed_around() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = [27u16].into_iter().collect();
    let mut state = scan(&routes, ReadLevel::One, &tablets, Vec::new());
    let now = Instant::now();
    let asks = state.next_asks(64, now).expect("patient");
    let old = asks[0].node;
    state
        .failed(&asks[0], failure(ErrorCode::WireVersion), now)
        .expect("a member on an older wire ends no scan");
    let asks = state.next_asks(64, now).expect("patient");
    assert_eq!(asks.len(), 1);
    assert_ne!(asks[0].node, old, "the member on an older wire was asked again");
    // and once every copy is on one, the scan ends by it at once, not at its patience
    state
        .failed(&asks[0], failure(ErrorCode::WireVersion), now)
        .expect("another copy is left");
    let asks = state.next_asks(64, now).expect("patient");
    let ended = state.failed(&asks[0], failure(ErrorCode::WireVersion), now);
    assert!(
        matches!(ended, Err(Errors::Server { code: ErrorCode::WireVersion, .. })),
        "a scan no copy can answer went on: {ended:?}"
    );
}

/// A page's ask counts the tablets its stream took from another member's lane, each once: a member
/// whose lane is read asks the rest from the others', and a tablet it took and put back part read is
/// its own after ([O187](../../../../../../docs/src/appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages))
#[test]
fn a_pages_ask_counts_the_tablets_it_took_from_another_lane() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..TABLET_COUNT_U16).collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_secs(60));
    let now = Instant::now();
    // the member whose pages are answered, and what it was dealt
    let reader = routes.members[0].node;
    let dealt = state.lane_lengths_for_tests()[&reader];
    let (mut taken, mut finished, mut rounds) = (0usize, 0usize, 0);
    loop {
        rounds += 1;
        assert!(rounds < 10_000, "the reader never ran out of tablets it could ask");
        let asks = state.next_asks(64, now).expect("patient");
        // the others' pages are never answered, so their streams hold their batches and take nothing
        let mine: Vec<ClusterAsk> = asks.into_iter().filter(|ask| ask.node == reader).collect();
        if mine.is_empty() {
            break;
        }
        for ask in mine {
            taken += ask.taken;
            // each page reads one tablet whole and stops in its next, so a taken tablet goes back part read
            let page = page_of(&ask);
            let answer = partway(&routes, &page, 10, 1);
            state.judge(&ask, &page, &answer, now).expect("no token");
            let done = answer.finished(&page);
            finished += done.len();
            state.take(&ask, &answer, &done, true, now).expect("patient");
        }
    }
    // it read its own lane and took the rest from the others', every one counted once
    assert!(taken > 0, "a reader whose lane ran out took nothing from another");
    assert_eq!(finished, dealt + taken, "it finished {finished} tablets of {dealt} dealt, {taken} counted taken");
}

/// A faster member reads a scan's tail: once every lane is empty, the slower members' pages in flight
/// hold no more tablets than their pages read into, never whole batches a stealer cannot reach
/// ([O187](../../../../../../docs/src/appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages))
#[test]
fn a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..TABLET_COUNT_U16).collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_secs(60));
    let now = Instant::now();
    // the fast member answers a page the round after it is asked, the others four rounds after
    let fast = routes.members[0].node;
    let slow_streams = 2 * usize::from(frame.members[1].shards);
    let mut flight: Vec<(ClusterAsk, ScanPage, usize)> = Vec::new();
    let (mut held_most, mut idle_rounds, mut round) = (0usize, 0usize, 0usize);
    while !state.done() {
        round += 1;
        assert!(round < 100_000, "the scan never ended");
        // every page due is answered: one tablet read whole and the page stopped in its next
        let (due, waiting): (Vec<_>, Vec<_>) = flight.into_iter().partition(|(_, _, at)| *at <= round);
        flight = waiting;
        for (ask, page, _) in due {
            let answer = partway(&routes, &page, 10, 1);
            state.judge(&ask, &page, &answer, now).expect("no token");
            let done = answer.finished(&page);
            state.take(&ask, &answer, &done, true, now).expect("patient");
        }
        for ask in state.next_asks(64, now).expect("patient") {
            let at = round + if ask.node == fast { 1 } else { 4 };
            let page = page_of(&ask);
            flight.push((ask, page, at));
        }
        // with every lane empty and the fast member asking nothing, what the slower pages hold is the tail
        let lanes_empty = state.lane_lengths_for_tests().values().all(|len| *len == 0);
        if lanes_empty && !flight.iter().any(|(ask, _, _)| ask.node == fast) && !flight.is_empty() {
            idle_rounds += 1;
            held_most = held_most.max(flight.iter().map(|(ask, _, _)| ask.tablets.len()).sum());
        }
    }
    // a page reads into two tablets, so a stream asks four, and the slower streams hold no more
    assert!(
        held_most <= 4 * slow_streams,
        "the slower members' {slow_streams} streams held {held_most} tablets in flight while the faster stood idle \
         for {idle_rounds} rounds"
    );
}

/// A stream asks twice the tablets its last page read into, from `BATCH_MIN` to `BATCH`: a page stopped
/// in its first tablet asks the fewest next, and a page that read its whole batch asks twice as many,
/// so a count or a page of small partitions grows back to a whole batch
/// ([O187](../../../../../../docs/src/appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages))
#[test]
fn a_stream_asks_twice_the_tablets_its_last_page_read_into() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..TABLET_COUNT_U16).collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_secs(60));
    let now = Instant::now();
    // every stream's first page asks a whole batch; the one followed here is the first, the rest held
    let mut asks = state.next_asks(64, now).expect("patient");
    assert!(asks.iter().all(|ask| ask.tablets.len() == super::BATCH), "a first page asked less than a batch");
    let mut ask = asks.remove(0);
    // how far each page reads, by the tablets it finishes before the one it stops in, or all of them
    let reads: [(Option<usize>, usize); 7] = [
        (Some(0), super::BATCH_MIN),
        (Some(1), super::BATCH_MIN),
        (Some(2), 6),
        (None, 12),
        (None, 24),
        (None, 48),
        (None, super::BATCH),
    ];
    for (finish, next) in reads {
        let page = page_of(&ask);
        let answer = match finish {
            Some(finish) => partway(&routes, &page, 10, finish),
            None => whole(&routes, &page, 10),
        };
        state.judge(&ask, &page, &answer, now).expect("no token");
        let done = answer.finished(&page);
        state.take(&ask, &answer, &done, true, now).expect("patient");
        // only the followed stream is idle, the others' pages still in flight
        let mut again = state.next_asks(64, now).expect("patient");
        assert_eq!(again.len(), 1, "only the stream answered asks again");
        ask = again.remove(0);
        assert_eq!(ask.tablets.len(), next, "a page read {finish:?} tablets whole of {}", page.tablets.len());
    }
}

/// Each member's slot for its copy of a tablet, as a test reads a lane
type Copies = BTreeMap<NodeId, u16>;

/// The tablets a stream's batch takes from its own lane nearest in key order: the first on its slot, then
/// those above it in ascending order, then those below it in descending order once none is left above
///
/// # Arguments
///
/// * `lane` - The member's lane, in its order, each tablet with its copies' slots
/// * `node` - The member
/// * `slot` - The stream's slot
/// * `count` - How many its batch takes
fn nearest_in_key(lane: &[(u16, Copies)], node: NodeId, slot: u16, count: usize) -> Vec<u16> {
    // the lane's tablets on the stream's slot, in the lane's order
    let mine: Vec<u16> = lane
        .iter()
        .filter(|(_, slots)| slots.get(&node) == Some(&slot))
        .map(|(tablet, _)| *tablet)
        .collect();
    let Some(first) = mine.first().copied() else {
        return Vec::new();
    };
    // those above the first nearest first, then those below it nearest first
    let mut above: Vec<u16> = mine.iter().copied().filter(|tablet| *tablet > first).collect();
    above.sort_unstable();
    let mut below: Vec<u16> = mine.iter().copied().filter(|tablet| *tablet < first).collect();
    below.sort_unstable_by(|a, b| b.cmp(a));
    std::iter::once(first).chain(above).chain(below).take(count).collect()
}

/// A stream's page takes its own lane's tablets on its slot nearest its first in key order, above it
/// before below it, so a page's few tablets lie together and its map's read ahead through them reaches
/// the next; a page answered part way asks the rest of that run next, as the stream sweeps its lane in key
/// order ([O209](../../../../../../docs/src/appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets))
#[test]
fn a_streams_page_takes_its_lanes_tablets_nearest_in_key() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..TABLET_COUNT_U16).collect();
    let mut state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_secs(60));
    let now = Instant::now();
    // every lane as it was dealt
    let lanes: BTreeMap<NodeId, Vec<(u16, Copies)>> = routes
        .members
        .iter()
        .map(|member| (member.node, state.lane_for_tests(member.node)))
        .collect();
    // each stream's first page: its lane's first tablet on its slot and the nearest to it in key order
    let mut asks = state.next_asks(64, now).expect("patient");
    assert!(!asks.is_empty(), "no stream asked a page");
    for ask in &asks {
        let expected: TabletSet = nearest_in_key(&lanes[&ask.node], ask.node, ask.slot, super::BATCH)
            .into_iter()
            .collect();
        assert!(
            ask.tablets == expected,
            "the stream on slot {} of {:?} asked {:?}, not its lane's {} tablets nearest its first in key order {:?}",
            ask.slot,
            ask.node,
            ask.tablets.iter().collect::<Vec<_>>(),
            super::BATCH,
            expected.iter().collect::<Vec<_>>()
        );
    }
    // the first stream followed, each page reading one tablet whole and stopping in its next: it asks the
    // next four of its first page's run in key order, the rest held in flight by the others
    let mut ask = asks.remove(0);
    let run: Vec<u16> = ask.tablets.iter().collect();
    for at in 1..=run.len() - super::BATCH_MIN {
        let page = page_of(&ask);
        let answer = partway(&routes, &page, 10, 1);
        state.judge(&ask, &page, &answer, now).expect("no token");
        let done = answer.finished(&page);
        state.take(&ask, &answer, &done, true, now).expect("patient");
        let mut again = state.next_asks(64, now).expect("patient");
        assert_eq!(again.len(), 1, "only the stream answered asks again");
        ask = again.remove(0);
        let expected: TabletSet = run[at..at + super::BATCH_MIN].iter().copied().collect();
        assert!(
            ask.tablets == expected,
            "page {at} asked {:?}, not the next {} of its run {:?}",
            ask.tablets.iter().collect::<Vec<_>>(),
            super::BATCH_MIN,
            expected.iter().collect::<Vec<_>>()
        );
    }
}

/// A stream left with nothing of its own takes from the back of the longest other lane, a tablet at a
/// time, as before its own lane was read nearest in key order: stealers reach first what a lane's own
/// streams reach last ([O209](../../../../../../docs/src/appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets))
#[test]
fn a_stream_left_with_nothing_of_its_own_takes_from_the_back_of_another_lane() {
    let frame = frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..TABLET_COUNT_U16).collect();
    // any copy alike, so a stealer takes in one pass
    let mut state = ClusterState::new(
        routes.clone(),
        table(),
        ReadLevel::One,
        Prefer::Voters,
        uuid::Uuid::now_v7(),
        &tablets,
        &[],
        Vec::new(),
        1,
        Duration::from_secs(60),
    );
    let now = Instant::now();
    // the member whose pages are answered, whole; every other member's pages are held in flight
    let reader = routes.members[0].node;
    let mut stolen = 0usize;
    for round in 0.. {
        assert!(round < 10_000, "the reader never took from another lane");
        // every lane as it stands before this round's asks, in the scan's order of members
        let mut lanes: Vec<(NodeId, VecDeque<(u16, Copies)>)> = routes
            .members
            .iter()
            .map(|member| (member.node, state.lane_for_tests(member.node).into_iter().collect()))
            .collect();
        let asks = state.next_asks(64, now).expect("patient");
        let mine: Vec<ClusterAsk> = asks.into_iter().filter(|ask| ask.node == reader).collect();
        assert!(!mine.is_empty(), "the reader asked nothing with tablets left to take");
        for ask in &mine {
            // a page that took from another lane took all of it so, its own lane read
            if ask.taken > 0 {
                assert_eq!(ask.taken, ask.tablets.len(), "a page took part of its tablets from another lane");
                // each from the back of the longest other lane holding one on the stream's slot
                let mut expected = TabletSet::new();
                for _ in 0..ask.tablets.len() {
                    let mut others: Vec<usize> = (0..lanes.len())
                        .filter(|at| lanes[*at].0 != reader && !lanes[*at].1.is_empty())
                        .collect();
                    others.sort_by_key(|at| (std::cmp::Reverse(lanes[*at].1.len()), *at));
                    let taken = others.iter().find_map(|at| {
                        let lane = &mut lanes[*at].1;
                        let back = lane
                            .iter()
                            .rposition(|(_, slots)| slots.get(&reader) == Some(&ask.slot))?;
                        lane.remove(back).map(|(tablet, _)| tablet)
                    });
                    expected.insert(taken.expect("a tablet the stealer could take"));
                }
                assert!(
                    ask.tablets == expected,
                    "a stealing page asked {:?}, not the backs of the longest lanes {:?}",
                    ask.tablets.iter().collect::<Vec<_>>(),
                    expected.iter().collect::<Vec<_>>()
                );
                stolen += 1;
            }
        }
        if stolen > 0 {
            break;
        }
        // the reader's pages read whole, so its lane runs out
        for ask in mine {
            let page = page_of(&ask);
            let answer = whole(&routes, &page, 10);
            state.judge(&ask, &page, &answer, now).expect("no token");
            let done = answer.finished(&page);
            state.take(&ask, &answer, &done, true, now).expect("patient");
        }
    }
}

/// A frame shaped as the lab's cluster: a member of six shards at lead weight two, as europa is, and
/// two of five shards at one, as the Zen1 hosts are, at a factor of three
fn lab_frame() -> TopologyFrame {
    let mut frame = frame();
    for (member, (shards, weight)) in frame.members.iter_mut().zip([(6u16, 2u32), (5, 1), (5, 1)]) {
        member.shards = shards;
        member.lead_weight = weight;
    }
    frame
}

/// How a member's lane lies along its slots' key order: the share of its tablets whose next tablet on
/// their slot is in its lane too, and that share passing over the tablets the member leads
///
/// # Arguments
///
/// * `routes` - The routes the scan was dealt by
/// * `lane` - The member's lane, each tablet with its copies' slots
/// * `node` - The member
fn lane_adjacency(routes: &RouteTable, lane: &[(u16, Copies)], node: NodeId) -> (f64, f64) {
    // every tablet on each of the member's slots, in key order, and whether the member leads it
    let mut slots: BTreeMap<u16, Vec<(u16, bool)>> = BTreeMap::new();
    for tablet in 0..TABLET_COUNT_U16 {
        let held = routes
            .copies(usize::from(tablet))
            .find(|(member, _)| routes.members[usize::from(*member)].node == node);
        if let Some((_, addr)) = held {
            let leads = routes.leader(table(), usize::from(tablet)).is_some_and(|leader| leader.node == node);
            slots.entry(addr.shard).or_default().push((tablet, leads));
        }
    }
    let mine: BTreeSet<u16> = lane.iter().map(|(tablet, _)| *tablet).collect();
    // each lane tablet's next on its slot, and its next the member does not lead
    let (mut next, mut next_followed, mut counted, mut counted_followed) = (0usize, 0usize, 0usize, 0usize);
    for order in slots.values() {
        for (at, (tablet, _)) in order.iter().enumerate() {
            if !mine.contains(tablet) {
                continue;
            }
            if let Some((after, _)) = order.get(at + 1) {
                counted += 1;
                next += usize::from(mine.contains(after));
            }
            if let Some((after, _)) = order[at + 1..].iter().find(|(_, leads)| !leads) {
                counted_followed += 1;
                next_followed += usize::from(mine.contains(after));
            }
        }
    }
    // shares of what was counted
    #[allow(clippy::cast_precision_loss)]
    let shares = (
        next as f64 / counted.max(1) as f64,
        next_followed as f64 / counted_followed.max(1) as f64,
    );
    shares
}

/// A member's lane holds runs of its slots' consecutive tablets, passing over only those it leads, so a
/// page's walks read on into their own page's records rather than across other members' tablets: on a
/// cluster shaped as the lab's, most of a five-shard member's tablets have their slot's next in its lane
/// too, where a deal of tablets one at a time in a drawn order leaves about a third
/// ([O213](../../../../../../docs/src/appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records))
#[test]
fn a_members_lane_holds_runs_of_its_slots_tablets_in_key_order() {
    let frame = lab_frame();
    let routes = routes(&frame);
    let tablets: TabletSet = (0..TABLET_COUNT_U16).collect();
    // several scans, each dealt by its own id
    let mut shares: BTreeMap<NodeId, Vec<(f64, f64)>> = BTreeMap::new();
    let mut lengths: BTreeMap<NodeId, Vec<usize>> = BTreeMap::new();
    for _ in 0..8 {
        let state = scan_with(&routes, ReadLevel::One, &tablets, Vec::new(), 1, Duration::from_secs(60));
        for member in &routes.members {
            let lane = state.lane_for_tests(member.node);
            shares
                .entry(member.node)
                .or_default()
                .push(lane_adjacency(&routes, &lane, member.node));
            lengths.entry(member.node).or_default().push(lane.len());
        }
    }
    for (member, at) in frame.members.iter().zip(0..) {
        let seen = &shares[&member.node];
        #[allow(clippy::cast_precision_loss)]
        let (next, followed) = (
            seen.iter().map(|(next, _)| next).sum::<f64>() / seen.len() as f64,
            seen.iter().map(|(_, followed)| followed).sum::<f64>() / seen.len() as f64,
        );
        println!(
            "member {at} of {} shards at lead weight {}: next on its slot in its lane {next:.3}, passing over \
             what it leads {followed:.3}, lanes {:?}",
            member.shards, member.lead_weight, lengths[&member.node]
        );
        // every lane within a run of every other, as X38 deals an even share
        let least = lengths.values().flat_map(|seen| seen.iter()).min().copied().unwrap_or(0);
        let most = lengths[&member.node].iter().max().copied().unwrap_or(0);
        assert!(most <= least + super::RUN, "member {at}'s lane held {most} tablets where one held {least}");
        // the five-shard members, which lead about a quarter of their tablets
        if member.shards == 5 {
            assert!(
                next >= 0.55,
                "member {at}'s lane holds its slot's next tablet for {next:.3} of its tablets, not runs"
            );
        }
    }
}
