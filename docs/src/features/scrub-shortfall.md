# F172. A scrub's figures say what its passes passed over

## Context

A scrub pass judges a placement group without a holder that its driving shard's map has down, or one that did not list
the group, and steps the group as done ([F89](scrub-and-repair.md#limitations)). That is right, since a pass cannot
wait for a node that may stay down for days. But a pool's *served* state read the same as a pass that reached every
holder. Only the pass's *a scrub pass finished* INFO line counted what it missed (`passed_over`, `unlisted`).
[Resolved #475](../appendix/resolved/restarted-member-judged-by-its-last-run.md) left this out on purpose
([its todo](../appendix/todos.md#a-scrubs-figures-say-what-its-passes-passed-over)). Its shape waited on
[item 491](../appendix/resolved/scrub-served-by-every-group.md), which since makes every report count the groups its
gauges were read from (`counted`), so a figure of groups passed over adds up beside it.

## What it does

- **Each step says what its placement group was judged without.** Once a cluster has activated wire 29
  (`SCRUB_SHORTFALL_WIRE_VERSION`), a pass's `ScrubStep` carries `unreached`: the holders its placement group was
  passed over or unlisted by, in one byte, since a stripe is at most `MAX_STRIPE_WIDTH` (32) chunks wide. Below 29 a
  step is the tag 6 it always was.
- **Every copy counts it.** Each kind of a tablet group's scrub cursor holds a `ScrubShortfall` with three parts:
  - `short`: the placement groups the pass under way has judged short so far;
  - `counted`: whether every step of that pass said what it missed;
  - `last`: the last finished pass's count, or none if it is not known.

  A `ScrubBegin` counts from nothing, a step adds one for a group that missed any holder, and a `ScrubEnd` makes the
  count the last finished pass's. It is committed with each step, so every copy holds the same count and a new leader
  reads it, as it reads the cursor.
- **The figures.** A group's leader notes in its report four gauges, which add up and are taken from the members heard
  from lately as the other gauges are (`take_cursors`):
  - `light_short` and `deep_short`: the placement groups its last finished pass of each kind judged short;
  - `light_uncounted` and `deep_uncounted`: the tablet groups whose last finished pass could not say.

  Figures with none of them serialize as they did before.
- **A scrub short of a holder is still served.** `ScrubFigures::served` is unchanged, since a pass cannot wait. The
  figures say it was short until a later pass reaches every holder.
- **`shoaladm` and `shoalctl`.**
  - A scrub's follow (`Follow::render`) opens `done, short of a holder`, and says
    `(N placement groups were judged without a holder that was down or did not list them; a later pass reaches them)`.
  - Groups that could not say get a line of their own, and `is_done` is unchanged.
  - `pools`' scrub line ends `short of a holder light L deep D` when either is more than none.
- **The fixture.** `PLACEMENT` writes each group's `shortfall` beside its `scrub`.

## Design choices

- **Replicated in the cursor, not held by the leader that drove the pass.** Decided with the user on 2026-12-23. A
  count the driving leader held would be lost in exactly the common case: once the down node rejoins and takes its leads
  back, the groups whose passes were short would read as unknown. In the cursor, the count rides every copy through lead
  changes, restarts and snapshot installs.
- **A count of placement groups, not of holders.** A step commits one placement group, and one short of any holder is
  short. The pass's INFO line still counts holders, by why.
- **A tag of its own, behind its wire version.** A step that does not say keeps tag 6's bytes. A build before 29
  decodes tag 9 as no command and refuses it (*a placement command whose payload is not one*) while every other copy
  applies it, which would split the copies' cursors. So no driver proposes one before 29 is activated, and a driver
  reads the activated version at each step.
- **No format moved.** The cursor's serde never writes its shortfall. The retry sidecar and a snapshot's placement
  section are postcard, which names no field, so a field of the cursor's own would be read as the next one's bytes by a
  build before it. Instead:
  - **The sidecar carries each group's shortfalls past its payload** (`Retries::encode`, `RetriesEncoder::finish`).
    `Retries::decode_payload` reads the groups with `postcard::take_from_bytes` and the shortfalls from what is left.
    A build before it never reads them, since postcard's reader leaves what follows a value, and the checksum covers
    them.
  - **A snapshot carries them in trailer section 2**, which a build before it passes over as a section it does not
    know.

  Both are written only when a shortfall holds anything, so a cluster that never counted writes the bytes it always
  did. No file version or layout version moved.
- **Unknown is the default, and never reads as none short.** A pass ends unknown, counted as `uncounted`, in three
  cases: it took a step before the activation, its state was written by a build before it, or it was already under way
  when its state was read from such a build.

## Alternatives rejected

- **A count held by the leader that drove the pass**: no wire version and no format, but lost on every lead change and
  restart, which are the cases a holder down brings.
- **A new sidecar format behind a second magic**, written past the activation, so a build that rolled back never met
  it. That is unneeded once a build before it reads past the trailing bytes. A field in the cursor's serde with a new
  snapshot version is rejected for the same reason.
- **Calling a scrub short of a holder unserved.** An operator's wait would never end while a node stays down. The
  figure says it instead, beside the served state.

## Limitations

- **A count since the cursor was first counted.** A pass that finished before wire 29 was activated reads as uncounted,
  not as short. So does one whose state a build before it wrote, which after an upgrade is every group until its next
  pass ends.
- **The last finished pass's count, narrowed or not.** A pass narrowed to a bucket, a device or a slice
  ([F93](operations-and-the-real-cluster.md#the-operators-surface)) counts the placement groups it stepped, and its
  count replaces the whole pass's before it.
- **How many, not which.** The figures do not name the placement groups judged short. The pass's DEBUG lines (*a scrub
  passed over a holder that is not serving*, *a holder did not list a placement group for a scrub*) name each group and
  holder.
- **A follow through a member that does not lead the control group** counts that member's own groups' shortfalls alone,
  as it counts their pending passes
  ([todos](../appendix/todos.md#a-scrub-follow-reads-through-the-leader-a-local-answer-names)).
- **The stats tab draws no metric for it**
  ([todos](../appendix/todos.md#a-scrubs-shortfall-in-the-stats-tab)).

## Invariants to uphold

- **No driver proposes a step of tag 9 before wire 29 is activated** (`SCRUB_SHORTFALL_WIRE_VERSION`, read at each
  step), since a build before it refuses one while every other copy applies it.
- **The cursor's serde never writes its shortfall.** The sidecar's trailer and section 2 carry it. A field added to the
  cursor's or the placement state's serde changes the bytes every build before it reads.
- **The sidecar's trailer and section 2 are written only when a shortfall holds anything**, and the sidecar's checksum
  covers its trailer.
- **Both sidecar encoders write the same bytes, trailer included.**
- **`last` is none unless every step of its pass said what it missed**, so a pass that could not count is never read as
  one that reached every holder.
- **A refused step counts nothing**: the shortfall moves only past the step's checks.

## Performance

No query path moved. Past wire 29 a scrub step is one byte longer, once a placement group a pass, and a sidecar or a
snapshot holding a shortfall is a few bytes a group longer. Nothing a benchmark measures changed, so there is no capture
and no lab A/B.

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| `a_scrubs_steps_count_what_they_passed_over` | `shoal-proto/src/shared/placement_state/tests.rs` | A pass counts a group that missed no holder, a refused step counts, a step that does not say leaves its pass counted, or the last count moves before the pass ends |
| `a_step_that_counts_is_a_tag_of_its_own` | `shoal-proto/src/shared/placement_state/tests.rs` | A step that does not say moves off tag 6's bytes, or tag 9 does not read back or reads as tag 6 |
| `a_scrub_cursor_moves_only_forward_and_from_where_it_was_read` | `shoal-proto/src/shared/placement_state/tests.rs` | The cursor's serde writes its shortfall |
| `figures_count_groups_judged_short_and_passes_that_did_not_count` | `shoal-proto/src/shared/scrub/tests.rs` | The figures miss a group's shortfall, count a pass that never finished as uncounted, drop it from the sums or the cursors taken, call a scrub short of a holder unserved, or write the new fields when they are zero |
| `the_sidecar_carries_each_groups_scrub_shortfall` | `shoal-core/src/server/wal/tests.rs` | A sidecar loses its shortfalls, its two encoders differ, a build before F172 cannot read it, a sidecar such a build wrote does not read, or a sidecar with none moves off the bytes it was |
| `a_snapshot_carries_the_scrub_shortfall_in_a_section_of_its_own` | `shoal-core/src/server/replication/snapshot.rs` | A snapshot loses its shortfalls, or its placement section moves |
| `a_scrub_served_short_of_a_holder_is_followed_as_served_and_says_so` | `shoaladm/src/cluster/actions.rs` | A follow calls a scrub short of a holder unserved or does not say it was short, or `pools` does not say the count |
| `a_scrub_served_short_of_a_holder_says_so_until_a_pass_reaches_it` | `shoal/tests/cluster_fixture.rs` | With node two down, a served light scrub's figures, its leaders' cursors or node two's copies once it rejoins do not say every placement group was judged short, or a pass with every node up counts one |
| `a_scrub_pass_before_wire_29_does_not_count_what_it_passed_over` | `shoal/tests/cluster_fixture.rs` | A step at wire 28 says what it was judged without, or a pass past 29 does not |

## Related

- [F89](scrub-and-repair.md): the scrubs, their cursors and their figures.
- [Resolved #475](../appendix/resolved/restarted-member-judged-by-its-last-run.md): the pass's INFO line, and where this
  was left out.
- [Resolved #491](../appendix/resolved/scrub-served-by-every-group.md): the groups each report counts, which these figures
  add up beside.
- [F48](rolling-compatibility.md): the wire versions, and what 28 to 29 moved.
