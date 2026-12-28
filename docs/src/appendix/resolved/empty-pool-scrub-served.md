# 548. A scrub asked of a pool with nothing placed was never called served

## Symptom

Found by [M40's exit](../../future-work/scans/m40-exit.md) (2026-12-27). On the tmdb schema's side cluster, the bench's
`deep_scrub` event asks every pool for a deep scrub: `fast` and `bulk`. `tmdb_cluster.yaml` binds no bucket to
`bulk`. The arm ran out its 1,200 s event timeout `unfinished` beside gets at concurrency 16, though every one of
`fast`'s 90 groups had finished its deep pass within about 100 s (the members' journals) and `PoolStatus` called
`fast` served. At concurrency 2 the same happened: `fast` was served after about a minute, and `bulk` stayed
`deep - pending 0` until the timeout. `shoaladm admin scrub bulk deep` would follow the same way until its hour ran
out, and told the operator `(no member has reported the request yet)`, which no member ever would.
[M23's exit](../../future-work/scans/m23-exit.md)'s deep scrub, which it read as four thousand placement groups
outlasting 600 s, ran on a cluster with the same `bulk`.

## Cause

**A pool with nothing placed had nothing that could make it served.** `ScrubFigures::served`
(`shoal-proto/src/shared/scrub.rs`) holds once the figures count every stripe group the map places, each once
([item 491](scrub-served-by-every-group.md)), and the request they were judged against has caught up:
`deep_against >= requested` (`light_against` for a light scrub), with none pending. `deep_against` is the oldest
request any counted group was judged against, so it stays `None` until a member counts one of the pool's groups.

The control leader places a pool's groups from the buckets bound to it (`placed_stripe_groups` in
`control/plane.rs`), and members count only the groups of a pool a bucket's stripe table maps to
(`note_group`, from `shard/groups.rs`). A pool no bucket is bound to has neither. Its `scrub_groups` is empty, its
`counted` is empty, so the item 491 check agrees, and its `deep_against` is `None` forever. `served` was false for
every request, so `PoolReadiness::scrub_served` was too, and `Follow::Scrub`'s `is_done`, which needs every pool
asked to be served, never held. The bench's `deep_scrub` (`shoaladm/src/bench/events.rs`) asks every pool and
follows through `Follow::Scrub`, so it ran to its event timeout on any cluster with such a pool. The defect is as old
as the object store's follow (F68 to F114): `deep_against` always needed a counted group.

## Evidence

**Established by M40's exit run and by reading the source, then reproduced by three tests** against the unfixed tree
(2026-12-28, `4d88d872` with the rows added).

- `shoal-proto`'s new row asked `served` of empty figures against an empty tally:

  ```text
  thread 'shared::scrub::tests::a_scrub_of_a_pool_with_nothing_placed_is_served_at_once' panicked at
  shoal-proto/src/shared/scrub/tests.rs:307:13:
  a Light scrub of a pool with nothing placed was not served at request 1
  ```

- `shoaladm`'s new follow row, `fast` served and `spare` placing nothing, was never done:

  ```text
  thread 'cluster::actions::tests::a_scrub_of_a_pool_with_nothing_placed_is_followed_as_served' panicked at
  shoaladm/src/cluster/actions.rs:2065:9:
  assertion failed: follow.is_done(&pools(0))
  ```

- The fixture's new row, three nodes with `fast` holding the object bucket and `spare` holding none, asked both for a
  deep scrub. Read through the control leader, `spare` was never served in 30 s. It had a request, no figures and no
  groups placed:

  ```text
  thread 'a_scrub_of_a_pool_with_nothing_placed_is_served_at_once' panicked at shoal/tests/cluster_fixture.rs:29070:9:
  the spare pool's deep scrub served never came: [{... "pool":"fast", ... "scrub":{... "counted":{"count":3,
  "sum":17361646737918782625},"deep_against":1, ... "deep_pending":3, ...}, ... "scrub_groups":{"count":3, ...},
  "scrub_requests":{"deep":1,"deep_since":1,"light":0}, ... "source":"leader", ...},{... "pool":"spare",
  "recovery":{"backfilled":0,"behind":0,"moves_aborted":0,"moves_switched":0,"overflowed":0,"rebuilt":0,"stale":0},
  ... "scrub_requests":{"deep":1,"deep_since":1,"light":0}, ... "source":"leader", ...}]
  ```

After the fix all three pass. The fixture row passes alone in 39 s, `spare` served at its first read through the
control leader. Beside it, every fixture row that asks a scrub or reads one's end passed (eleven rows at six threads,
175 s): item 491's `a_scrubs_end_is_not_read_from_one_members_groups`, `unexplained_chunk_is_found_and_reclaimed`,
`a_scrub_refused_for_now_judges_its_group_again`, F172's two rows, `flipped_bit_is_found_by_a_read_and_by_a_deep_scrub`,
`stale_is_not_reported_as_corrupt`, `a_lost_journal_serves_its_device_and_asks_a_scrub`, `scrub_resumes_from_its_cursor`
and `parity_check_finds_wrong_parity_that_verifies`. The rest of `shoal-proto`'s scrub tests and `shoaladm`'s
`cluster::actions` tests pass too.

## The fix

**A pool with nothing placed has nothing to scrub, so any request of it is served at once.** This changes only how
the figures are judged: no node changes what it reports, and nothing crosses the wire that did not before.

- **`ScrubFigures::nothing_to_scrub(kind, placed)`** holds when the map places no group (`placed` empty), no member's
  figures count one (`counted` empty), none judged one against a request (that kind's `against` is `None`) and none
  is pending. `served` returns true first when it holds, and otherwise judges as before.
- **`PoolReadiness::scrub_served` never reads an answer with an empty `source` as nothing placed.** Such an answer
  comes from a node before item 491, which places and counts no group whatever its pool holds. It is judged as it was,
  by its pending groups alone: an older leader that has heard from no member calls no pool served.
  `PoolReadiness::nothing_to_scrub(kind)` says the same for a reader.
- **`shoaladm`'s follow** (`Follow::render`) writes `(nothing placed: no bucket is bound to it)` for such a pool,
  where it wrote `(no member has reported the request yet)`. `is_done` needs no change, since it asks
  `scrub_served` of every pool asked, and neither does the bench's `deep_scrub`, which follows through
  `Follow::Scrub`.

## Alternatives rejected

- **The bench asking only the pools buckets are bound to.** It would end the bench's arm, but an operator's
  `admin scrub bulk deep` would still follow for an hour, and `shoalctl`'s follow with it.
- **`placed` empty alone.** An answer from before item 491 places and counts no group, and its members still judge
  groups (`against` set), so it would be served at once whatever was pending. Requiring `against` to be `None`
  keeps it judged by its pending groups, and requiring a `source` covers the older leader that has heard from no
  member, whose figures judge nothing.
- **Refusing a scrub of a pool with nothing placed.** The pool may take a bucket later through a schema extension, and
  the bench and an operator asking every pool would have to tell the pools apart first. A request that is served at
  once costs nothing.

## Invariants to uphold

- **`placed_stripe_groups` is empty only for a pool that holds nothing a scrub could read.** It places every group of
  every bucket bound to the pool, so a pool whose bucket's stripe table the map does not yet know is read as nothing
  placed, and is served at once. Its objects are written to those groups, so it holds none until the map does.
- **A member counts a group only for a pool a bucket is bound to**, through `note_group`. Figures that count a group
  of a pool with nothing placed are not nothing to scrub, and are not served, the item 491 check holding.
- **Since item 491 every answer names its `source`.** An answer without one is from an older node, and is never read
  as nothing placed.

## Still open

- **Whether M23's exit's unfinished deep scrub was this alone.** Its cluster had the same `bulk`, and its deep scrub
  outlasted the event's 600 s on both sides. Whether `fast`'s four thousand placement groups would have finished in
  time is not known, since the exit did not record when they did.
- **The bench's `deep_scrub` on the lab was not run again** after the fix, as decided with the user: the follow's
  judgement is what changed, and the fixture row asks a deep scrub of every pool as the bench does and reads it
  through the same `PoolReadiness::scrub_served`. `m23-lab.sh`'s `DRIVERS_NO_BULK` is kept to reproduce M40's exit.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal-proto` `scrub::tests::a_scrub_of_a_pool_with_nothing_placed_is_served_at_once` | A scrub of a pool with nothing placed, counted or judged is not served, for either kind at any request; or figures that judge a group or count one, or a pool with groups placed, are served by empty figures |
| `shoaladm` `cluster::actions::tests::a_scrub_of_a_pool_with_nothing_placed_is_followed_as_served` | A follow of every pool asked is never done while a pool places nothing, its render says no member has reported the request, or an answer from before item 491 is read as nothing placed |
| `cluster_fixture` `a_scrub_of_a_pool_with_nothing_placed_is_served_at_once` | A deep scrub of a pool no bucket is bound to is never served through the control leader, so a scrub asked of every pool never ends |

## Related

- [Resolved #491](scrub-served-by-every-group.md): the groups a scrub's figures must count, which this leaves as it was
  for every pool with groups placed.
- [F89](../../features/scrub-and-repair.md): the scrubs, their figures, `admin scrub` and the bench's `deep_scrub`.
- [M40's exit](../../future-work/scans/m40-exit.md): where this was found, and its row 4 run with `bulk` left out.
