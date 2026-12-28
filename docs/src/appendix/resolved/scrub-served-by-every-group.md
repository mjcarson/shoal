# 491. A scrub was called served from the groups one member counts

## Symptom

`PoolStatus`, which `shoaladm`'s and `shoalctl`'s scrub follow and the fixture's `wait_scrubbed` read a scrub's end
from, called an operator's scrub served while stripe groups of the pool had not finished it, or begun it. It did so in
two ways:

- **Read through a member that does not lead the control group.** Reproduced on 2026-12-13 at `11bd6887`: with the
  control leader's scrub drivers paused, node one's answer called a light scrub served once the one group it led and
  node two's one had finished, while the groups the leader led had not begun the pass.
- **A group whose lead moved between two members' reports.** It failed
  [Resolved #475](restarted-member-judged-by-its-last-run.md)'s row once in 40 alone after that item's other cause was
  fixed: node zero's figures counted two of the pool's three groups, and the orphan's copy went 752 ms after the scrub
  read served, so its pass had not ended.

An operator was told a scrub was done while some groups had not finished it, and every row that asserted what a scrub
removed or marked could read its end early. Since then item 475's two rows had also waited for every group's own
cursor (`wait_every_group_scrubbed`); the other seven callers of `wait_scrubbed` had not.

## Cause

**Nothing said which groups the figures counted.** `ScrubFigures::served` (`shoal-proto/src/shared/scrub.rs`) judged
a request served once the oldest request any counted group was judged against reached it and no counted group was
pending. The figures were built from the stripe groups each shard led at its report (`note_group`, from
`finish_replication_report` in `shard/groups.rs`), summed over a node's shards, and summed again over every member's
last report by `pool_readiness` (`control/plane.rs`). A group no report counted was never pending, so:

- **A node that does not lead the control group** holds no figures but its own (`last_stats`): only the control leader
  holds the members' reports (`stats`, F52). Its answer counted the groups it led, and nothing else.
- **A lead that moves between two reports** leaves the group counted by neither until the new leader reports: the old
  leader's next report leaves it out, and the new leader's counts it only once it reports after taking the lead. Leads
  go back to their primary about ten seconds after a member rejoins, so a scrub asked as a member came back met it. The
  other order counts the group twice, which nothing caught either.

## Evidence

**Reproduced by a test**, `a_scrubs_end_is_not_read_from_one_members_groups` (`shoal/tests/cluster_fixture.rs`), the
reproduction row Resolved #475's page carried, kept in the suite. Against the unfixed tree (2026-12-23, `5faee52d` with
the row added) it failed at its first read through a member that does not lead the control group:

```text
node 1 called the light scrub served while the groups control leader 0 leads had not begun it, the groups
[(1, "291d395101a992de"), (2, "032d7fecff6dc560")] finished: {"behind":0,"bytes":0,"chunks":0,"corrupt":0,
"deep_against":0,"deep_last_ms":0,"deep_passes":0,"deep_pending":1,"disagreed":0,"light_against":1,
"light_last_ms":1798017070906,"light_passes":1,"light_pending":0,"lost":0,"parity_checked":0,"parity_mismatch":0,
"reclaimable":0,"scrubbed":1365,"stale":0,"unexplained":0}
```

`scrubbed` 1,365 is one group's third of the pool's 4,096 placement groups: node one's answer held the one group it
led, `light_pending` 0. The lead-move way was established by item 475's failure, quoted on its page; no row arranges a
lead to move between two reports on purpose. The unit tests below are of the fix's own types, so they could not run
before it.

## The fix

**Every report says which groups its gauges were read from, and a scrub is served only once those are exactly the
groups the map places, none pending.**

- **`GroupTally`** (`shared/scrub.rs`) is a count of tablet groups and a wrapping sum of their ids. `ScrubFigures`
  carries one, `counted`, which `note_group` adds each group to and `absorb` adds up, as it does the gauges.
  `ScrubFigures` stays `Copy`, and figures that noted no group serialize as they did.
- **`PoolReadiness` names the groups placed**: `scrub_groups`, the tally of every group the map gives each bucket bound
  to the pool, its stripe table read from the bucket's committed record (`BucketRecord::stripe_table`) and its groups
  from `TabletMap::groups_of`, the same sets every node builds its own groups from (`placed_stripe_groups`).
- **`ScrubFigures::served(kind, requested, placed)`** holds only when `counted` equals `placed` as well. A group
  counted twice where another is missed has the right count and the wrong sum. Since
  [Resolved #548](empty-pool-scrub-served.md) it holds at once for a pool with nothing placed, counted or judged
  (`nothing_to_scrub`), which this rule alone never served: no member reports a request for a pool no bucket is bound
  to. Every reader asks
  `PoolReadiness::scrub_served`: `shoaladm`'s `Follow::Scrub`, and so `shoalctl`'s, and the fixture's `scrub_served`.
- **Where the scrubs stand is read from the members heard from lately.** The control leader keeps every member's last
  figures until its own lead changes, a removed member's too. A member gone quiet still counted the groups it led,
  which another leads now, so each would be counted twice and no scrub served while a member was down or after one was
  removed. `pool_readiness` still sums every member's counters, and takes the gauges and the tally only from figures
  younger than `stats_stale_after` (`ScrubFigures::take_cursors`).
- **An answer says whose figures it holds**, as `ClusterStats` and `BucketStats` do: `source` is `leader` or
  `local`, and a `local` answer names the leader's client address (`leader_client`). A member that does not lead the
  control group counts only its own groups, so it calls a scrub served only if it leads every one; `shoaladm`'s follow
  then says so and names the leader to read through, and says how many groups the figures count when they are not each
  placed group once.

After the fix the row passes (76 s), and every fixture row that reads a scrub's end, fourteen, passes beside it.
Item 475's two rows no longer wait for every group's cursor: once `PoolStatus` calls the scrub served they check that
every group's leader already holds a cursor past the request (`assert_every_group_scrubbed`), so they now catch the
lead-move way rather than wait it out. Alone after the fix, the new row
passed 10 runs of 10 (65 to 66 s), and item 475's two rows 20 of 20 each (`unexplained_chunk_is_found_and_reclaimed`
47 to 51 s, `a_scrub_refused_for_now_judges_its_group_again` 47 to 51 s), every check of every group's cursor holding.

## Alternatives rejected

- **Forwarding a non-leader's `PoolStatus` to the control leader** over the control lane, the other way item 491's
  entry named. Every member's answer would be whole, but it needs a control kind of its own behind a peer capability,
  and a fallback to the member's own figures against an older leader, which still needs this fix to say so. The
  tally is needed anyway, since the lead-move way happens on the leader.
- **A non-leader's answer that is never served, saying nothing.** It is right, but a scrub followed through one would
  run on until the reader gave up. Naming the leader follows F52's pattern, and a follow that asks the leader by itself
  is [filed](../todos.md#a-scrub-follow-reads-through-the-leader-a-local-answer-names).
- **Counting only the groups, without their ids.** A count catches a group missed, and not a group missed while another
  is counted twice, which a lead moving the other way between two reports leaves.
- **Each report listing its groups' ids.** It is exact, but the figures stop being `Copy` and a node's report grows
  with its groups; a wrapping sum of hashed ids is wrong only if the ids it got wrong cancel.
- **Dropping a quiet member's figures whole.** Its counters, which a row compares before and after, would fall out of
  the sums; only where the groups stand is judged by who was heard from lately.

## Invariants to uphold

- **`note_group` counts the group it notes, under the group's id**, and nothing else adds to `counted`. A gauge
  read from a group's cursor without its id in `counted` would be pending in a group no answer expects.
- **`scrub_groups` is built from the same sets every node builds its groups from** (`groups_of` over the committed
  map). A group a node leads that the map does not place, or the other way, holds every scrub of the pool unserved,
  which is the safe side: a transition between rule sets holds it until it settles.
- **A pool's gauges and tally come from the same figures.** `take_cursors` copies both together; reading the gauges
  from one set of reports and the tally from another would judge one group's cursor against another's count.
- **A member's gauges count while its figures are younger than `stats_stale_after`.** Its counters always count.
- **An answer from a node before this fix counts no group and places none**, and is judged by its pending groups
  alone, as it was. It names no `source`, so since [Resolved #548](empty-pool-scrub-served.md) it is never read as a
  pool with nothing placed. A member before it counts none in a cluster whose leader places them, so no scrub is called
  served until every member runs it: the safe side, through an upgrade.

## Still open

- **A follow through a non-leader does not ask the leader by itself.** It names it, and the operator reads through it;
  the stats tab's dial (`shoaladm/src/cluster/stats.rs`) is the shape a follow would take
  ([todos](../todos.md#a-scrub-follow-reads-through-the-leader-a-local-answer-names)).
- ~~**A pass's served state does not say what it passed over.** Unchanged by this; its figure can now sit beside
  `counted` ([todos](../todos.md#a-scrubs-figures-say-what-its-passes-passed-over)).~~ ✅
  [F172](../../features/scrub-shortfall.md): a pool's figures count the placement groups its last passes judged without
  a holder (`light_short`, `deep_short`) beside `counted`, and a follow says a scrub was served short of one.

- ~~**A pool with nothing placed is never served.**~~ ✅ Found by M40's exit and fixed as
  [Resolved #548](empty-pool-scrub-served.md): its figures count no group and judge none against a request, so this
  page's rule could not serve it. A pool with nothing placed, counted or judged is served at once.

## Tests

| Test | Where | What breaks if the fix is reverted |
| --- | --- | --- |
| `a_scrubs_end_is_not_read_from_one_members_groups` | `shoal/tests/cluster_fixture.rs` | Node one, which does not lead the control group, calls the light scrub served while the control leader's groups have not begun it, every run; or a non-leader's answer names no leader |
| `a_scrub_refused_for_now_judges_its_group_again`, `unexplained_chunk_is_found_and_reclaimed` | `shoal/tests/cluster_fixture.rs` | Once `PoolStatus` calls the scrub served, a group's leader still holds a cursor short of the request, about 1 run in 40 (`assert_every_group_scrubbed`) |
| `a_scrub_is_served_only_once_every_placed_group_is_counted_once` | `shoal-proto/src/shared/scrub/tests.rs` | Figures that count one group twice and miss another, or miss one, are served |
| `group_tallies_add_up_wrapping` | `shoal-proto/src/shared/scrub/tests.rs` | Tallies summed by member differ from the tally of every group, a sum overflows, or figures with no group noted serialize differently |
| `taking_cursors_keeps_the_counters` | `shoal-proto/src/shared/scrub/tests.rs` | A quiet member's counters drop out of the sums, or its gauges stay in |
| `figures_count_pending_groups_and_the_oldest_finish` | `shoal-proto/src/shared/scrub/tests.rs` | A group noted is not counted |
| `a_buckets_stripe_table_is_the_one_it_generated` | `shoal-core/src/server/control/types.rs` | A pool's placed groups are read from another table than its buckets' stripe tables |
| `a_scrub_parses_and_is_followed_until_no_group_is_pending` | `shoaladm/src/cluster/actions.rs` | A follow calls a scrub done when its figures count a group twice and miss another, or a non-leader's answer does not name the leader |

## Related

- [Resolved #475](restarted-member-judged-by-its-last-run.md): where this was found, and the reproduction row's first
  text.
- [F89](../../features/scrub-and-repair.md): the scrubs, their figures and their operations.
- [F52](../../features/cluster-stats.md): what a node holds of the members' figures, and a follower's view naming the
  leader.
- [F88](../../features/recovery-and-moves.md): the recovery figures the scrub's sit beside.
