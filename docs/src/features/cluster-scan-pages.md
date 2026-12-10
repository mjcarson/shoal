# F152. A cluster node's scan page: voters, floors and barriers

## Context

A standalone node reads a client's scan page from its one copy of every tablet ([F141](scan-pages-over-tablets.md),
[F144](scan-pages-on-the-wire.md)). A cluster node holds copies of some tablets, each one copy of a group a table and
replica set, and a copy may be a learner, starting, installing, quarantined, behind, or on a node whose disk froze it.
[Q38](../future-work/scans/contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14) settled what a cluster's
page is held to before M25's work began, and [M25's plan](../future-work/scans/contract.md#amended-at-m25s-plan-2026-11-15)
restated the rules that could not be built as written. [F151](scan-wire-version.md) made a cluster grant a connection
scans once its scans' wire version is activated; until this step every page past it was still refused.

What a page brings for it already existed on the wire, set aside since M24: its level (byte 57 of `ScanPage`), the
floors of its tablets' groups, and the `GROUPS` flag asking for each tablet's group; an answer had a groups section and
a map, always empty on a standalone node. This is the second step of
[M25](../future-work/scans/whats-left-todo.md#finishing-m25).

## What it does

On the executor hosting a page's tablets, before the page takes a place in its shard's scan class
(`Shard::page_copies`, `shoal-core/src/server/shard/scan.rs`):

- **Every tablet's copy is judged, an empty one too, by its group, once a group.** No group here, a copy starting,
  down or installing refuse the group's tablets `Unavailable`, a quarantined one `Quarantined`, and **a copy that is
  not a voter `Unavailable`**: one its map's spec marks a learner, or one the membership it last applied names no
  voter (`not_a_voter`, `shard/walk.rs`). A tablet refused here leaves the page's tablets, so it is never called
  finished, and its group is not named. A driver's walk still reads a learner's copy, as a move's copier must.
- **The page's level is resolved**: the page's own, else the table's committed policy (`policy_level`), as a get's is.
- **Each group's floor is applied to its own tablets.** A group whose copy has applied its floor is read now, at or
  past it. At `One` a copy behind it is waited on, unless its copy takes no entries, its node under the append reserve,
  or its last log entry is more than `FLOOR_LOG_SLACK` (4,096) entries short of the floor, which refuse the group at
  once. At `Quorum` a group the page names no floor for takes the group's barrier; one it names a floor for is read as
  at `One`.
- **What has to be waited for is waited for off the loop, before the page holds anything.** The page is shed now if its
  class is full and its queue too ([O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard); ~~if its class is full~~ before it), so a barrier is not taken for a page the
  class could not take, or if its shard holds four times its
  class's pages waiting already, or its principal half of those
  ([Resolved #405](../appendix/resolved/scan-waits-shared.md)); otherwise it gives its first draw back and a task waits
  on every group at once (`wait_for_copies`, `reads::scan_wait_on_group`): a barrier within the page's deadline,
  through a get's barrier (its own handle when it leads, `ReplicateKind::ReadBarrier` to its leader when it follows, a
  lease only where `lease_reads` holds one), then its copy's apply through its need, a barrier's or a floor's, at most
  `FLOOR_WAIT` (250 ms), a frozen copy or one far short refused at once
  ([Resolved #406](../appendix/resolved/scan-barrier-apply-bounded.md)); a floor past everything the copy has heard of, its
  last log entry and the commit its leader last reported, at most `FLOOR_UNHEARD_WAIT` (50 ms), and one far past that
  refused at once ([Resolved #417](../appendix/resolved/floor-wait-held-to-what-is-heard.md)). A page takes at most
  `MAX_PAGE_BARRIERS` (64) barriers, a group past them refused for now
  ([Resolved #418](../appendix/resolved/page-barriers-capped.md)). The waits end the moment the page's waiter
  gives it up or its client cancels it. The task tells the waiter it moved, draws again in its turn, and posts the page
  back to its host with what each group came to (`Waited`), which reads it without waiting again, its deadline still
  counted from its first admission: a group whose wait failed, or a copy that went back under its need meanwhile,
  refuses its tablets `Unavailable`, and a page given up or shed is counted and answered there.
- **Each tablet is read at or past its group's boundary** (`WalkAsk::at_least`), which is at or past its need and which
  the walk judges again at the tablet's capture, the voter rule with it, so a copy that changed under the page refuses
  there as it always did; a tablet whose page came from another group than its page judged is refused
  ([Resolved #407](../appendix/resolved/scan-wait-path.md)).
- **The answer names each group and its boundary**, its copy's applied index at the page's admission once its waits
  were done, which every capture of it is at or past, and, where the page asked, the map of each requested tablet's
  group. A refused tablet maps to none.
- **Counted, apart from a get's**, in the node's scan page figures: barriers, hops, failed barriers and their time;
  floor waits, those given up and their time; groups refused at once; tablets refused as not a voter's; and pages shed
  for the waiting bound. A floor wait given up logs the copy's applied index at DEBUG, which the refusal does not carry
  (the user's decision with M25's plan).

`judge_scan` answers a cluster's page from the scans' wire version, and `Shoal::ask_scan_page`, hidden, asks one page
exactly as written, for the tests that hold a node to it.

A fresh reader's review of this step found six defects in its wait path, filed and fixed together as
[Resolved #405](../appendix/resolved/scan-waits-shared.md) to [#407](../appendix/resolved/scan-wait-path.md); what is
above is the page as they left it.

## Design choices

**Judged by group, not by tablet.** Every tablet of a group shares one log and one copy here, so a group is judged
once and its floor, barrier and boundary are its own; a page's tablets on one shard of one table span a few groups.

**The waits before the page's place, not inside its task.** A page holds a place in a class of two by default; one
waiting on a partitioned leader for its whole deadline would block its shard's scans that long. Waiting before
admission holds nothing but a count, bounded on its own, and the place is taken only once the page can be read.

**Every group's wait at once.** A get waits on its groups one after another, which a page over a shard's tablets would
multiply by its groups; joined, a page waits one round.

**A floor far past the log refused at once.** A legitimate floor is a boundary some voter's copy reached, so a copy
whose log is thousands of entries short of it will not reach it in 250 ms, and another copy is a page away. A floor a
client raised by hand costs only its own scan's pages.

**The boundary at admission.** A group whose tablets were all empty has no capture, and the boundary has to be one every
capture of the group in the page is at or past.

## Alternatives rejected

- **A refusal carrying the copy's applied index.** No frame has a field for it, and the client does the same without it:
  asks another copy. The user's choice with M25's plan.
- **Waiting inside the page's task, holding its place and its draw.** Above.
- **A floor checked at capture alone**, as a walk's is. It refuses a copy a few entries behind at once, sending a scan to
  another copy for a lag a quarter second would have cured.
- **The voter rule in every walk.** A move's copier reads a learner's copy by design.

## Limitations

- ~~**A page whose class filled while it waited is shed when it comes back**, its barriers taken for nothing, and takes
  them again when it is asked again.~~ Since [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) it waits in its shard's queue for a place and never waits on its
  floors again; it is shed only if the queue is full and its door ranks it behind every page there.
- ~~**A cluster's page asked by a client that knows no cluster**, the M24 driver's, is answered, but its driver neither
  sends floors nor reads the groups it is told; the driver over a cluster is M25's next steps.~~ Since
  [F153](cluster-scan-driver.md) a client's driver over a cluster sends each group's floor and reads the groups and
  boundaries it is told; one pinned to its endpoints is refused a cluster's scan at its start.
- **One shard's waiting pages are bounded at four a place, half of them a principal**, whatever their floors; a scan that
  sheds on it asks again.
- **A wait is bounded by `FLOOR_WAIT` once its need is known, and by the page's deadline**, not by the client's patience.

## Invariants to uphold

- **A client's page reads a voter's copy alone, by its map and by its applied membership**, judged at admission and
  again at capture; a driver's walk is never held to it.
- **Every tablet of a page has its copy judged before an empty one is called finished.**
- **No page reads a group below its floor or, at `Quorum`, before its barrier**, and none waits twice.
- **Nothing awaits on a shard's loop**: every wait is a task's, the page holding no place in its class meanwhile.
- **A group's boundary is at or past its need**, and every capture of it in the page at or past its boundary.
- **No principal holds more than half of a shard's waiting places, and a page that is gone holds none.**
- **A page's copy is waited for at most `FLOOR_WAIT` once its need is known**, a barrier's or a floor's, and **a floor
  past what its copy has heard of no longer than a replication round** (Resolved #417).
- **No page asks more barriers than a client's own page would** (Resolved #418).

## Performance

A page on a standalone node does what it did. A cluster's page with nothing to wait for adds one lookup a tablet and a
judgment a group on its host's loop. A page that waits adds the wait, a barrier a round to its leader at most, and one
more draw in its turn; it holds no place and no draw while it waits.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_cluster_answers_no_scan_before_its_activation` (`cluster_fixture.rs`) | A cluster's page is refused past its scans' wire version, or answered below it |
| `a_learners_copy_refuses_a_scan_page` (`cluster_fixture.rs`) | A client's page reads a learner's copy, calls an empty tablet of it finished, or a driver's walk of it is refused |
| `a_page_waits_briefly_for_its_floor_then_refuses` (`cluster_fixture.rs`) | A copy an entry behind refuses at once, one far behind waits a deadline, or a frozen one waits at all |
| `a_failed_barrier_refuses_its_groups_tablets_for_now` (`cluster_fixture.rs`) | At `Quorum` a page reads a group with no barrier, or refuses the page's other groups with it |
| `a_copy_is_a_voter_only_by_its_map_and_its_applied_membership` (`shoal-core`'s `shard::walk`) | A copy the membership it applied names no voter is read, as a move's destination before its publication |
| `one_principals_waits_never_take_every_waiting_place` (`cluster_fixture.rs`) | One principal's waiting pages shed another's for the waiting bound ([Resolved #405](../appendix/resolved/scan-waits-shared.md)); its second principal asks again under one scan's identity since [Resolved #463](../appendix/resolved/scan-turn-after-asking-again.md) |
| `a_quorum_pages_apply_wait_is_bounded_after_its_barrier` (`cluster_fixture.rs`) | A copy that cannot apply through its barrier holds its page to the deadline ([Resolved #406](../appendix/resolved/scan-barrier-apply-bounded.md)) |

## Related

- [Q38](../future-work/scans/contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14) and
  [M25's amendments](../future-work/scans/contract.md#amended-at-m25s-plan-2026-11-15), the rules.
- [W6](../future-work/scans/distribution.md#floors-and-barriers), floors and barriers, and
  [W4](../future-work/scans/cursor-and-pages.md#which-group-a-tablet-is-in), a tablet's group from the answers.
- [F41](read-consistency.md), the barrier a get takes, and [F100](lease-reads.md), a lease read.
- [F151](scan-wire-version.md), the version that opens a cluster to scans.
