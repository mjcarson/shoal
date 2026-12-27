# 516, 517. A leveled draw is never shed for time another level held it off

## Symptom

Both found by M40's review (2026-12-27), in the turns [F178](../../features/latency-levels-places-and-budget.md) gave the
scan budget by level.

- **516.** A Bulk draw that has waited past its wait (`DRAW_WAIT`, 250 ms) as the draw served next is shed the moment
  a Standard draw displaces it from its turn, though it was only waiting for room it alone could take.
- **517.** One Standard take past a waiting Bulk draw forced the Bulk draw's turn `FORCED_EVERY` later, however long
  no Standard take came after. A forced Bulk draw with no room then held every Standard and Critical draw off until its
  room was given back, up to `TURN_WAIT` (10 s), and a Critical draw that waited its own wait meanwhile was shed.

## Cause

**516.** A draw's wait ran from when it entered its turn (`Budget::draw`). Only the draw served next may wait past
its wait, up to `TURN_WAIT`; every other is shed at its wait. A draw served next past its wait and then displaced
stood queued again, past its wait, and was shed at its next look.

**517.** `LeveledTurns` started a lower head's clock at the first take that passed it over and ran it until the head
left its level's front. One overtake therefore forced the head once the bound passed, with no further overtaking. A
forced head is served next and holds every other level off, with no bound of its own; a Critical draw it held off
waited its own wait queued, and was shed.

## Evidence

**Reproduced on the engine before the fix** (`ae94661a`, with the unit tests below copied in):

```text
test server::turns::tests::one_overtake_forces_nothing ... FAILED
  assertion failed: turns.admits(LatencyLevel::Critical) && turns.admits(LatencyLevel::Standard)
test server::budget::tests::a_draw_displaced_from_its_turn_waits_its_wait_again ... FAILED
  assertion `left == right` failed: the displaced Bulk draw was shed
  left: (1, 1)
 right: (2, 0)
test server::budget::tests::a_draw_held_off_by_a_forced_draw_is_not_shed ... FAILED
```

## The fix

- **A draw's wait runs only while it stands queued** (`Standing`). While it is served next, or held off by a forced
  draw of another level, its wait does not run; once it is queued again its wait runs from then. It is still shed at
  `TURN_WAIT` from when it entered, as before.
- **A head is forced only by sustained overtaking.** `Passed` keeps when a head was first and last passed over: a
  gap as long as the bound between two overtakes ends the run, and the head is forced only once a run has lasted the
  bound. One overtake forces nothing.
- **A forced head holds the other levels off for `LEVEL_FORCED_HOLD` at most**, a draw's wait. Past it, still
  unserved, it is served as its level is, and its clock starts again.

## Alternatives rejected

- **A draw once served next keeps `TURN_WAIT` as its limit.** The plan's first sketch. It would let a displaced draw
  hold its place for ten seconds while it only waits behind another, against F135's rule that only the draw served
  next waits past its own bound. Its wait restarting when it is displaced keeps that rule.
- **No forcing.** F178 forces a lower head so a level held busy never starves the one below it; only the forcing's
  start and its length were wrong.

## Invariants to uphold

- **Only the draw served next waits past its wait**, and no draw past `TURN_WAIT`.
- **No draw is shed for time it stood served next or held off by a forced draw.**
- **A head is forced only by a run of overtakes as long as the bound**, and holds the rest off for a draw's wait at
  most.

## Still open

- Nothing known. F178's figures (`budget_forced`) count fewer forced turns where single overtakes forced them before.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `turns::tests::one_overtake_forces_nothing` | one Standard take forces the Bulk head, and a Critical take is no longer admitted |
| `turns::tests::a_forced_turn_holds_the_rest_off_for_its_hold_at_most` | a forced head with no room holds Critical off past its hold |
| `budget::tests::a_draw_displaced_from_its_turn_waits_its_wait_again` | the Bulk draw displaced by a Standard draw is shed at once |
| `budget::tests::a_draw_held_off_by_a_forced_draw_is_not_shed` | a Critical draw held off by a forced Bulk draw with no room is shed |

## Related

- [F135](../../features/scan-budget-floor.md), the draw served next and its bound.
- [F178](../../features/latency-levels-places-and-budget.md), the turns by level and their forcing.
