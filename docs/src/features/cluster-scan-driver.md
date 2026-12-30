# F153. A client's scan of a cluster: lanes, streams and floors

## Context

M24's driver ([F145](scan-driver.md)) reads a standalone node: it knows no executor, learns them from its pages'
`HostedElsewhere` refusals, names its cluster nil and keeps no floor. A cluster's tablets are copies on several
members, each copy one of a group's, and [F152](cluster-scan-pages.md) made a node hold a client's page to a voter's
copy, each group to its floor and, at `Quorum`, to a barrier, the answer naming each group and its boundary.
[Q38](../future-work/scans/contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14) settled what the client
does with that before M25 began, [X38](../future-work/scans/copies-two-ways.md) chose how its tablets are dealt to their
copies, and [M25's plan](../future-work/scans/contract.md#amended-at-m25s-plan-2026-11-15) restated the rules that could
not be built as written. The dealing itself was made one rule shared with the bench before this step
(`shoal::shared::scan_lanes`). This is M25's sixth and seventh steps, the client knowing its cluster and its driver over
it ([Finishing M25](../future-work/scans/whats-left-todo.md#finishing-m25)).

## What it does

`client.scan(MovieScan::new())` reads a cluster's table whole, through a client routing by topology; the surface is
F145's, and a scan of a standalone node takes F145's path unchanged.

- **At its start it knows what it reads.** It waits for the first map the client's node pushes (`ROUTES_WAIT`, five
  seconds, at once when the client is connected): a map that places nothing is a standalone node's, and a route table is
  a cluster's. A client of a cluster pinned to its endpoints is refused by name, since its endpoints hold some of the
  copies. A resumed token is held to the cluster it was taken in (`WrongCluster`), as every map the scan is pushed is
  ([Resolved #414](../appendix/resolved/cluster-scan-held-to-its-cluster.md)), and the session tokens it is held
  after to at most sixteen, its table and its cluster. Its level is resolved once: the one it names, else the table's
  policy as the map has it, `Quorum` where the table's reads go to its leaders and `One` else; its token keeps it, so
  a policy changed under the scan, or before its resume, moves none of its pages.
- **Every tablet is dealt once** to the lane of a member holding a voter copy of it (`RouteTable::copies`: up and not
  quarantined; no route names a learner), followers first unless the scan names leaders or any copy
  (`.copies(Prefer)`), the member dealt the fewest so far, its order and its ties drawn from the scan's id. A tablet
  with no copy to ask rests until a map gives it one. ~~Tablets are dealt one at a time.~~ Since
  [O213](../future-work/scans/deal-in-runs.md) they are dealt in runs: each tablet not dealt yet of the drawn order
  starts one, and the run follows its member's next tablets on that tablet's slot, up to `RUN` (64). It passes over
  those the member may not be dealt and ends at one another run holds, or once its member is a run ahead of the
  member dealt the fewest (`scan_lanes::deal_runs`).
- **Each member's executors are read by streams of their own**, `streams_per_shard` (~~two~~ one since [O182](../future-work/scans/one-stream-a-shard.md), at most eight since
  [Resolved #411](../appendix/resolved/cluster-scan-facts-and-streams.md)) a slot it holds copies on,
  each asking one page at a time of that member's node over at most 64 tablets (`BATCH`, as many as a page carries
  cursors), and since [O187](../future-work/scans/batch-by-reach.md) over twice the tablets its last page read into,
  4 to 64 (`BATCH_MIN`, `BATCH`): **every stream takes from its own lane before any stream takes from another's**, and
  a stream left with nothing then takes from the back of the longest other lane, a tablet it follows before one it
  leads. A page's first tablet is its own lane's front, and since
  [O209](../future-work/scans/batch-near-in-key.md) each after it is its own lane's nearest to the batch in key order,
  above its lowest before below, so a stream sweeps its lane upward and a node's reads of the page's map and records
  run on into its next tablets. Whatever a page did not finish goes back to the front of its member's lane as the page is answered, so no
  tablet is held by a stream between pages ~~and the scan's tail is shared like the rest of it~~. A page in flight
  holds its batch out of every other stream's reach, so until O187 a slower member's pages held its last 64 tablets a
  stream while a faster member stood idle; a page now holds few more than it reads, and the scan's tail stays in the
  lanes where a faster member takes it. A page goes on its node's own connections set apart
  for scans, held to the node's eight a connection (item 386), its deadline named (five seconds) and waited for ten
  seconds past it; at most 64 pages are in flight across every node (`.pages_in_flight(n)`), the member with the fewest
  first.
- **A floor a group.** A tablet's group is the one an answer's map named it in, asked for (`GROUPS`) while any of a
  page's tablets has none; until then the route table's group is its guess. A page carries the floor of each group its
  tablets are in or guessed to be in; each answer raises its groups' floors to the boundaries it read them at, and **a
  page with a group read below the floor the scan held when it asked it is dropped whole**, none of its rows handed
  on, and its tablets asked again with the floor (`ScanStats::dropped`), their groups asked again and their stream held
  off first. **An answer raises only its page's groups' floors**, and a tablet is asked its group again once a newer map
  gives it another, as a member placed does (a move keeps its group's id), or its node refuses it `StaleTopology`
  ([Resolved #410](../appendix/resolved/cluster-scan-groups.md)).
- **At `Quorum`, one barrier a group.** A page takes the barrier of each of its groups the scan holds no floor of, and
  at most one page in flight takes a group's: its group's other tablets wait for its answer, whose boundary is their
  floor from then.
- **A write it is held after** (`.after(token)`): at `One` its token's index is its group's floor from the first page;
  at `Quorum` it is held back until an answer names its group, since a floor would spare the group its barrier, and an
  answer below it is dropped. An answer that reads a token's tablet in another group ends the scan `UnknownLineage` by
  name.
- **Refusals routed around.** A tablet another executor of its node hosts (`HostedElsewhere`) is asked there in a page
  of its own, once, and of another copy if its node refuses it so alone; ~~one its node holds no copy of
  (`StaleTopology`) is dealt by a newer map the scan already holds, else rests until one comes or its rest is over,
  since the node may be the one behind;~~ one a copy refuses (`StaleTopology`, `Unavailable`, `Quarantined`) is asked of
  a copy that has not refused it since it was last answered, and rests, 20 ms doubling to a second, once every copy has
  ([Resolved #409](../appendix/resolved/cluster-scan-refusals-end.md)). **Every refusal is held to the tablet's
  patience**, the scan's, from its first refusal since it was last answered, and past it ends the scan by that refusal;
  **a refusal is no progress**, so a page that only refused holds its stream off and counts against the scan's own
  patience too.
- **Whole pages that fail.** A shed page's tablets go back to its member's lane, and its stream holds off once it is
  shed twice in a row, 2 ms doubling to 250 ms, jittered by the scan's draw; a page whose connection was lost, that was
  not answered, or that found no connection to its node sends its tablets to other copies and **suspends its member for
  two seconds**, its lane dealt at once to the copies left, so its other streams do not each wait a page out; a
  suspension and a stream's wait are cleared once they pass, so nothing past wakes the scan
  ([Resolved #408](../appendix/resolved/cluster-scan-spin.md)). A newer map deals every resting tablet again at once, and
  every tablet waiting in a lane whose member no longer holds a copy; a tablet put back to a member that no longer holds
  one is dealt again too.
- **A checkpoint carries every floor**, a resumed scan begins from them, and `split(n)`'s parts are held to the same
  floors and writes.
- **`next_page_with_facts()`** hands each page out with what it was (`PageFacts`): the node and slot it was asked of,
  when it was asked, which is when its floors were held (Resolved #411), when answered, and when the scan took it in, which is when it raised them ([Resolved #563](../appendix/resolved/a-page-below-a-floor-not-yet-held.md)), the bytes its body held (since 2026-12-24), the floors it carried, each group's boundary, and each tablet it read with its group,
  the key it began after and the key its next page begins after, which is what [M22's oracle](../future-work/scans/contract.md#the-contract)
  is fed. `ScanStats` counts the pages dropped and the tablets refused.

The state is synchronous and does no I/O (`shoal-client/src/client/scans/cluster.rs`): the scan sends the pages it asks
for and tells it what each answer came to.

## Design choices

**A state machine apart from the scan.** Dealing, taking, floors and refusals are all decided by one structure a test
drives with synthetic routes and answers, so every rule above has a test that needs no cluster.

**A standalone node keeps F145's path.** A standalone node's map places nothing, so there is no member or slot to deal
to; its executors are learned as they were, and its 57 tests run unchanged.

**What a page did not finish goes back to its lane.** A stream holding its tablets between pages would hold up to 64 of
them away from every other member; twelve streams of a three-node cluster would hold a quarter of a table's tablets
where no member out of work could take them.

**A stream asks what its pages read, not a whole batch** ([O187](../future-work/scans/batch-by-reach.md)). A page of
rows ends at its answer's megabyte, about 1.4 of Big's tablets into a batch of 64, and the page holds the rest from
every stealer while it is in flight. So a stream's next page asks twice the tablets its last read into, those it
finished and the one it stopped in, at least `BATCH_MIN` (4) and at most `BATCH`. A page that read its whole batch asks
twice as many next, so a count or a page of small partitions grows back to 64 in four pages. A stream's first page asks
a whole batch, as before. A tablet asked alone, a page that moved nothing and a failure leave it where it was.

**A stream's batch lies together in key order** ([O209](../future-work/scans/batch-near-in-key.md)). A node reads a
page's map ahead, and its runs on into records, only through the page's own tablets
([O181](../future-work/scans/map-ahead-own-tablets.md), O191). Four to six tablets from the front of a lane dealt in
the scan's order lay about 150 of a Zen1 slot's tablets apart, past every read. So past its first tablet a stream takes
its own lane's nearest (`take_near`), and a page answered part way puts its unread tablets back at the front, where
its stream's next page begins. Steals stay one at a time from a lane's back. On the lab's cluster the Zen1 members read
Big alone 1.070 times as fast and Keyword alone 1.25 times.

**A lane holds runs of its slots' tablets** ([O213](../future-work/scans/deal-in-runs.md)). With tablets dealt one at
a time, a member's lane held about a third of each of its slots' tablets, scattered through the slot's key order. So a
page's reading on crossed other members' tablets' records to reach its own, and on the lab a listing read as many
device bytes an entry with it as without. Dealt in runs along the member's own slot, a five-shard member's tablets have
their slot's next tablet in the lane for about two thirds of them. Placement lays a slot's tablets in threes, each led
by another member, so under followers a run passes over the tablets its member leads. On the lab's cluster the Zen1
hosts listed `Inline` at 0.81 of the device bytes an entry and 1.24 times as fast, and read Big alone 1.096 times as
fast, the scan's tail across members unmoved.

**Its own lane before anyone's.** A stream looked at first that may steal takes a small scan's every tablet from the
lanes they were dealt to before their own streams are asked, which the session token row found: forty scans of one
tablet were all read by the same member.

**The route table's group as a guess.** The group a floor is sent under has to be known before the first answer for
`Quorum`'s one barrier a group and for a resumed scan's floors to bind; a floor sent under a group its tablet is not in
binds nothing, so a wrong guess costs a barrier and never a wrong read.

**A member suspended, not each page waited out.** A killed node's connections fail as each is tried; without a
suspension each of its streams waits its page out before its tablets move.

**The level resolved at the start.** A table's policy changed under a scan would otherwise read some pages at one level
and some at the other, and a token resumed elsewhere at whatever the policy is there.

## Alternatives rejected

- **One path for both, a standalone node as one member learning its executors.** The plan said so; a standalone node
  pushes no placement, so its one member would be made up, and the learning would have stayed beside the dealing anyway.
- **A stream's batch kept between pages.** Above.
- **A page at `Quorum` gated by its replica set.** The route table numbers its sets afresh with each map, and a group's
  floor is keyed by the group; the group is what the node takes a barrier for.
- **`StaleTopology` waiting for a newer map alone.** A node behind the client's map refuses until it catches up, which
  brings the client no newer map; the tablet would wait for ever.
- **A pinned client scanning its endpoints' copies.** It would miss every tablet whose copies are elsewhere; refused by
  name instead.

## Limitations

- **A floor guessed under the route table's group binds nothing after a move** of its tablet: at `Quorum` the page takes
  its group's barrier, at `One` it reads its copy as it stands, and its answer names the real group, whose floor holds
  from then.
- **A token's floors are capped at 4,096 groups**, the lowest dropped, which only a scan whose tablets moved again and
  again could pass.
- **At `Quorum` a token's floor whose group no answer named is left out of the checkpoint**, and its lineage check is
  lost across a resume.
- **Leaders read the tail**: a member out of tablets it follows takes one it leads rather than wait, about one tablet in
  twenty in the synthetic scan.
- **A page to a node that answers nothing waits out its deadline and margin**, fifteen seconds, before its tablets move;
  its member's other streams are suspended after the first.
- **A tablet another executor hosts is asked alone for the rest of the scan.**
- **A client whose node never pushes a map waits five seconds at each scan's start**, then scans it as a standalone
  node.
- **No benchmark yet**: what the dealing and the streams cost beside the reference cell is the [exit's](../future-work/scans/whats-left-todo.md#finishing-m25)
  to measure, followers against leaders.

## Invariants to uphold

- **Every tablet the scan has not finished is in exactly one place**: a lane, one stream's page in flight, or resting.
- **A page is judged against the floors the scan held when it asked it**, and a dropped page hands out none of its rows.
- **A group's floor never lowers**, and comes from an answer's boundary or a caller's token alone.
- **At `Quorum` at most one page in flight takes a group's barrier**, a page of a tablet asked alone included.
- **A floor is raised only for a group its page's tablets are in**, as the scan knows or guesses it.
- **Nothing a scan waits for is in the past once it has asked**, and **no tablet is refused past the scan's patience
  without the scan ending by name.**
- **Every stream takes from its own lane before any takes from another's.**
- **A stream's batch past its first tablet is its own lane's nearest in key order, and a steal takes from the back of
  another lane** (O209).
- **A run is dealt along its member's own slot, never takes a tablet its member may not be dealt, and leaves the
  lanes within a run of each other** (O213).
- **A stream's page asks no more than twice the tablets its last page read into**, from `BATCH_MIN` to `BATCH`, so the
  tablets it will not reach wait in a lane where another member may take them (O187).
- **A client pinned to its endpoints never scans a cluster**, and **a scan reads one cluster's copies**, ending by name
  when its client is pushed another's (Resolved #414).
- **Every group a page read is judged against its floor**, named in its answer or the page dropped, and **a member on a
  build that cannot answer a scan is routed around** ([Resolved #415](../appendix/resolved/cluster-scan-answers-judged-whole.md)).
- **A scan's level, once resolved, is every page's and its token's.**

## Performance

A scan's start waits for the client's first map, at once on a connected client, and deals its tablets once, a
tablet's copies looked at each, in runs along each member's slots since O213 (a set of each member's slot's tablets
built once, a successor looked up a tablet). A page's ask fills at most 64 tablets (~~always 64~~ twice what its stream's last page
read into since O187) from its lane, whose front holds what it reads
next; a lane is looked through for a tablet its slot holds, once a tablet past a batch's first for the nearest in key
order since O209, and a stream that steals looks through the others' from their backs. A page's facts are built from its own tablets. None of it is on a node: a node's page is F152's. What a
cluster's scan costs beside the reference cell is measured by M25's exit.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `every_tablet_is_read_once_from_a_follower` (`shoal-client`'s `scans::cluster`) | A tablet is dealt twice or never, a page asks a node holding no copy of it, or followers are not read first |
| `a_tablet_is_read_where_it_was_dealt` (`scans::cluster`) | A small scan's tablets are all read by whichever member's streams are looked at first |
| `a_page_below_a_known_floor_is_dropped_and_asked_again` (`scans::cluster`) | A page read below the floor held at its ask is taken, or its tablets are asked again without the floor |
| `a_quorum_scan_takes_one_barrier_a_group` (`scans::cluster`) | Two pages in flight take one group's barrier, or a group takes one twice |
| `a_refused_tablet_is_asked_of_another_copy` (`scans::cluster`) | A copy that refused a tablet is asked again before the others, or a tablet every copy refused is asked at once |
| `a_tablet_refused_past_its_patience_ends_the_scan_by_its_refusal` (`scans::cluster`) | A tablet no copy answers is asked for ever, or the scan ends by another code |
| ~~`a_stale_topology_waits_for_a_newer_map`~~ `a_stale_topology_asks_another_copy_and_a_newer_map_deals_it_again` (`scans::cluster`, since Resolved #409) | A tablet its node no longer holds waits for a map while another copy could be asked, is asked of the refusing copy again, or a newer map leaves it resting |
| `a_token_of_another_lineage_ends_a_scan_by_name` (`scans::cluster`) | A token whose tablet an answer reads in another group is taken |
| `a_session_token_is_its_groups_floor` (`scans::cluster`) | At `One` a token rides no page, or at `Quorum` it spares its group's barrier or is not held to its first answer |
| `a_shed_stream_holds_off_only_once_shed_again` (`scans::cluster`) | A shed scan spins, or its first shed waits |
| `a_member_that_answers_nothing_has_its_lane_read_from_other_copies` (`scans::cluster`) | A member whose connections are lost keeps being asked |
| `a_map_that_marks_a_member_down_deals_its_lane_to_the_copies_left` (`scans::cluster`) | A member the map has down is asked for what its lane held |
| `a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches` (`scans::cluster`, O187) | A slower member's pages hold whole batches of the scan's tail, out of a faster member's reach, while it stands idle |
| `a_stream_asks_twice_the_tablets_its_last_page_read_into` (`scans::cluster`, O187) | A stream's next page asks a whole batch whatever its pages read, or a page that read its whole batch asks no more |
| `a_pages_ask_counts_the_tablets_it_took_from_another_lane` (`scans::cluster`, O187) | A page's facts count no tablet taken from another member's lane, or count a tablet put back part read twice |
| `a_streams_page_takes_its_lanes_tablets_nearest_in_key` (`scans::cluster`, O209) | A stream's page takes its lane's front in the dealt order, its few tablets far apart in key order, or a page answered part way does not ask the rest of its run next |
| `a_stream_left_with_nothing_of_its_own_takes_from_the_back_of_another_lane` (`scans::cluster`, O209) | A stealer takes nearest in key order, or from anywhere but the back of the longest other lane |
| `a_members_lane_holds_runs_of_its_slots_tablets_in_key_order` (`scans::cluster`, O213) | A member's lane holds its slot's next tablet for about a third of its tablets, dealt one at a time, or the lanes spread past a run |
| `every_tablet_is_dealt_once_in_runs_along_its_members_next` (`shoal-proto`'s `scan_lanes`, O213) | A run takes a tablet its member may not be dealt, a tablet is dealt twice or never, the lanes spread past a run, or a run of one deals otherwise than a tablet at a time |
| `a_scan_reads_every_tablet_once_from_followers_spread_over_nodes` (`cluster_fixture.rs`) | A cluster's scan misses or repeats a note or a tablet, reads from one node, reads its leaders first, or a pinned client scans a cluster |
| `a_quorum_scan_takes_one_barrier_a_group` (`cluster_fixture.rs`) | A `Quorum` scan takes more barriers than it read groups, its floors sent under groups the node does not know |
| `a_session_token_is_its_groups_floor` (`cluster_fixture.rs`) | A scan held after a write reads a copy that has not applied it, or ends instead of asking another copy |
| `a_scan_at_one_never_shows_an_uncommitted_write` (`cluster_fixture.rs`) | A scan from any copy hands out a write its group never committed. Its scans go round until node one's copy, held behind over the first write, has served one, every copy waited for first ([Resolved #477](../appendix/resolved/scan-row-waits-every-copy.md)) |
| `a_scans_level_is_resolved_once_at_its_start` (`cluster_fixture.rs`) | A policy changed under a scan, or before its resume, moves its pages' level, or its token forgets it |
| `a_cluster_answers_no_scan_before_its_activation` (`cluster_fixture.rs`, through a routed client since F153) | A cluster's scan is answered below its scans' wire version |
| `a_scan_survives_a_copy_killed_under_a_page` (`cluster_fixture.rs`) | A page held on a copy killed under it loses or repeats its tablets, or the scan stops, P20 to P22 held by the oracle |
| `a_scan_survives_a_move_of_its_tablets` (`cluster_fixture.rs`) | A scan across a move of its tablets' set misses or repeats a note, or reads the copy the move left after it |
| `a_scan_never_reads_below_its_groups_floor` (`cluster_fixture.rs`) | A copy left behind its group's floor is read below it, as the oracle judges it |
| `a_scan_never_reads_a_learner` (`cluster_fixture.rs`) | A move's learner answers a scan's page |
| `a_scan_resumes_from_its_token_after_the_client_restarts` (`cluster_fixture.rs`) | A resumed scan on a fresh client repeats or misses a note, or its token keeps no cluster or floor |
| `a_scan_survives_a_rebalance` (`cluster_fixture.rs`) | A scan read while a rebalance moves sets onto a spare misses or repeats a note, or its history fails the oracle: the exit's scan through a rebalance with P20 checked |

The eight tests of F153's review are on [Resolved #408](../appendix/resolved/cluster-scan-spin.md) to
[#411](../appendix/resolved/cluster-scan-facts-and-streams.md), and the security review's four on
[#414](../appendix/resolved/cluster-scan-held-to-its-cluster.md) and [#415](../appendix/resolved/cluster-scan-answers-judged-whole.md).

## Related

- [F145](scan-driver.md), the driver of a standalone node, and [F152](cluster-scan-pages.md), a cluster node's page.
- [Q38](../future-work/scans/contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14), [M25's
  amendments](../future-work/scans/contract.md#amended-at-m25s-plan-2026-11-15) and [X38](../future-work/scans/copies-two-ways.md).
- [W4](../future-work/scans/cursor-and-pages.md#which-group-a-tablet-is-in) and
  [W6](../future-work/scans/distribution.md#floors-and-barriers), the design it builds.
- [F41](read-consistency.md), the session tokens a scan is held after, and [F74](client-routing.md), the route table.
