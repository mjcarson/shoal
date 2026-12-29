# F178. A shard's scan places and its scan budget by level

## Context

Until this step a shard kept one scan class of `scans.pages_in_flight` places
([F116](scan-admission.md)). It had one queue for them
([O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)), one share among
principals and scans ([F148](scan-shares.md), [item 446](../appendix/resolved/scans-served-in-turn.md)) and one drain
([O220](../appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)). The
node's scan budget served its waiting draws strictly in the order they came ([F135](scan-budget-floor.md)). So an
ordered scan's page, Standard by default since [F173](latency-levels-on-the-wire.md), waited for a place behind Bulk
pages. A Bulk page held by its device's gate ([F175](latency-levels-at-a-device.md)) can run for about a second, so the
Standard page waited that long. It then waited again behind Bulk draws on the budget.

[W43's section on places and memory](../future-work/scans/latency-levels.md#places-and-memory) drew both by level. This
is M40's admission step (`m40-admission`). Two choices were made with the user on 2026-12-26 while planning it
([the record](../future-work/scans/contract.md#m40-admission-places-and-the-budget-by-level-2026-12-26)):

- **Each level keeps places of its own.** Critical, Standard and Bulk each get `scans.pages_in_flight` places on a
  shard, each with its own queue, share and drain. A shard reads up to three times as many pages at once while every
  level is busy.
- **The budget serves draws by level, then by arrival, and a passed-over draw is served after 10 ms.** A lower level's
  oldest draw that higher draws have passed over for [F174](latency-levels-in-the-shard.md)'s `FORCED_EVERY` (10 ms)
  draws next, so Bulk never starves.

## What it does

**A shard keeps each level's scan places apart** ([`LevelPlaces`](code:shoal-core/src/server/shard/walk.rs::LevelPlaces), `shoal-core/src/server/shard/walk.rs`).

| A level's | Was the shard's | Now |
| --- | --- | --- |
| Places | `scans.pages_in_flight` for every level | `scans.pages_in_flight` for each level |
| Pages reading (`pages`), places held for pages placed from the queue (`placing`), walks outside a page waiting for their capture (`queued`) | One count of each | One of each per level |
| Queue for a place (`place_queue`) | One, bounded by its drain | One per level, each bounded by its own drain (`Walks::queue_bound(level)`) |
| Share among principals and scans (`FairShare`) | One | One per level, each ranking only its level's pages |

- A page's level is `ScanAsk::latency`: the level its page names, or its kind's default (F173). Admission
  (`start_scan`), the queue (`queue_scan`), the shed check of a page that waits on its floors (`wait_for_copies`),
  a spawn's failure and the page's end (`handle_scanned`, through [`Scanned::latency`](code:shoal-core/src/server/shard/scan.rs::Scanned::latency)) all use that level's places.
- `Walks::full(class, level)` counts the scan class at one level. A walk of the scan class asked outside a page (an
  admin's walk with `class: scan`) counts against its ask's level, which is Bulk.
- `place_next` fills each level's free places from that level's own queue, Critical first.
- A shed names the level at the end of its message: *"this shard is reading 1 scan pages and holds 4 more waiting
  for a place, at bulk"*.
- ~~A node's figures still sum the levels.~~ A node's `ScanPageFigures` still sum the levels, and since
  [F180](bench-latency-levels.md) its `NodeStats::levels` counts each level's pages, queued pages, waits and sheds apart.
  `queue_peak` is the largest that any one level's queue held.

**The scan budget serves its draws by level, then by arrival** ([`LeveledTurns`](code:shoal-core/src/server/turns.rs::LeveledTurns), `shoal-core/src/server/turns.rs`).

- `Budget::try_draw`, `draw` and `draw_until` take the draw's `LatencyLevel`. Every scan-budget draw passes its
  page's or walk's level. A page of rows carries it on [`RowsBody::level`](code:shoal-core/src/server/tables/walk/rows.rs::RowsBody::level), so a listing's and an ordered page's draws
  take it too, and shoal-derive's generated encoders are unchanged.
- **One waiter is served next, and only it draws.** When none is chosen, the next asker chooses: the forced head that
  has been passed over longest, else the oldest waiter of the highest level.
- **A higher level's waiter displaces the one served next, unless that one was forced.**
- **A level's head is passed over** while a waiter of a higher level waits, or while a higher level's `try_draw` takes
  past it. Its clock starts then, and resets when the head changes. Once the clock reaches [`LEVEL_FORCED_AFTER`](code:shoal-core/src/server/turns.rs::LEVEL_FORCED_AFTER)
  (F174's `FORCED_EVERY`, 10 ms), the head is forced.
- **`try_draw` at a level is refused while a draw at its level or higher waits, or while a forced draw waits.** That
  is still one atomic load: a mask of the levels holding waiters, plus a bit for a forced waiter.
- **F135's rule is kept.** The draw served next waits up to `TURN_WAIT` (10 s). Every other draw waits only its own
  `wait`, then is shed and gives back what it held, so the draw served next never waits on room held by a draw
  queued behind it.
- [`Budget::forced`](code:shoal-core/src/server/budget.rs::Budget::forced) counts the draws that were served because they were passed over.
- The object store's budget (`Budget::new`) has no turns, and the level orders nothing there. Its callers pass
  Standard.

## Design choices

- **Places of each level's own, not one class with a Standard reserve.** Each level's places and queue are as a
  shard's class was before, so O198's queue, O220's bound and F148's share hold within a level unchanged. A level
  never waits on another's places, so a Standard page needs no rule to jump a Bulk queue. The cost is that a shard
  reads up to three times `pages_in_flight` pages while every level is busy. The node's scan budget still bounds
  what they hold together.
- **The level picks the places, not the table.** The acceptance test queues a Bulk page of the same table as the
  Standard one, and it still waits.
- **A passed-over draw is served after F174's bound,** passed over for the bound with no gap as long as it between two
  overtakes ([Resolved #517](../appendix/resolved/leveled-draws-keep-their-bound.md)): one overtake forces nothing. It is the bound a
  shard's inbox uses for a lower level's message, so a Bulk draw passed over waits as a Bulk message does. ~~A forced
  draw is never displaced, so it is served at most one draw's time after it is forced.~~ A forced draw holds every other
  level off for a draw's wait at most (`LEVEL_FORCED_HOLD`, 250 ms); past it, still with no room, it is served as its
  level is, and no draw is shed for the time it held it off.
- **The choice of who draws next is made by whoever asks next, never by the waiter that leaves.** A waiter dropped
  at one instant would otherwise choose by a clock that the next asker's no longer matches. The unit tests pass their
  own `now`, so each test decides exactly when a head is forced.
- **`Turns` stays for a device's takes and places.** Only the scan budget is ordered by level.

## Alternatives rejected

- **One pool of places with Standard ranked ahead in the queue.** A Standard page would still wait for a Bulk page to
  end, up to the second a gated Bulk page can take. The user chose places of each level's own.
- **A Standard reserve inside one class.** It splits `pages_in_flight` into parts that no configuration says how to
  size, and Critical would need a third.
- **Strict priority on the budget with no bound.** Steady Standard draws would starve a Bulk draw until its own
  `wait` shed it. The user chose the 10 ms bound.
- **A Bulk draw served after a count of higher draws rather than a time.** F174 bounds a shard's inbox by both a time
  and a count of holds; a draw's hold is far longer than a message's, so a count would mean nothing here.
- **The object store's budget by level.** Its budget must never serve in turn (an invariant since F135), and its
  foreground and background are ordered by its executors' queues.

## Limitations

- **A shard may read three times `pages_in_flight` pages at once.** While every level is busy its scan queue holds
  that many tasks. The scan budget, never per level, bounds their memory.
- **The places are not configured per level.** Each level takes `pages_in_flight`. Filed in
  [todos](../appendix/todos.md#scan-places-by-level-a-setting-of-their-own).
- ~~**The figures sum the levels.** A node's `ScanPageFigures` count every level together, and `Budget::forced` is
  not in a node's figures. Filed in [todos](../appendix/todos.md#scan-place-figures-by-level).~~ Since
  [F180](bench-latency-levels.md) a node's figures count each level's pages, queued pages and sheds apart, and the scan
  budget's forced draws a level (`LevelFigures::budget_forced`); `ScanPageFigures` still sum them.
- **A forced Bulk draw holds back every `try_draw`, Critical's too,** for the time it takes to draw, a few
  microseconds once room is there, and up to `LEVEL_FORCED_HOLD` (250 ms) while there is none
  ([Resolved #517](../appendix/resolved/leveled-draws-keep-their-bound.md)), where before it held them until its room
  was given back.
- **Within the scan queue, a Standard page's task still runs beside Bulk pages' tasks.** Every page runs in the scan
  queue whatever its level (F174), and only its I/O carries its level (F175, F176).
- ~~**Pages waiting on their floors and barriers share one cap a shard.**~~ Since
  [Resolved #518](../appendix/resolved/standard-reads-at-their-level.md) each level has its own, as its places do, so Bulk
  pages waiting never shed a Standard one.
- **A principal's unwritten answers share one allowance across levels** (F148's half of the budget), so a Bulk export
  whose answers its link's share holds can shed its own Standard page ([item 542](../appendix/known-issues.md)).
- ~~**Standard on a whole scan, a listing or an aggregate takes no grant,** and so takes Standard's places, apart from
  Bulk's, by naming it (item 537, its question Q67).~~ Since [Resolved #537](../appendix/resolved/standard-scans-granted.md)
  it takes `standard` or `critical` on its table or bucket
  ([Q67](../future-work/scans/contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29)), and a page
  without either waits in its shard's inbox as Bulk until it is refused. An ordered scan is Standard by its kind and
  takes Standard's places with no grant, as Q67 chose.

## Invariants to uphold

- **A page takes and gives back its place at its own level**, on every way out, in the same level's `FairShare`.
  [`Scanned::latency`](code:shoal-core/src/server/shard/scan.rs::Scanned::latency) carries the level back to `handle_scanned`.
- **A place of a level is never held free while that level's queue holds a page** (O198, for each level).
- **Only the draw served next waits past its own `wait`** (F135). A draw that is not served next is shed at its
  `wait` and gives back what it holds.
- **A forced waiter is never displaced**, and once the served waiter leaves, the next one is chosen by whoever asks
  next.
- **[`LeveledTurns::admits`](code:shoal-core/src/server/turns.rs::LeveledTurns::admits) stays one atomic load**, so a draw with nothing waiting takes no lock.
- **The object store's budget never serves in turn**, by level or otherwise.

## Performance

- **A get's path is unchanged.** The shard loop's check for queued pages is three length compares in place of one,
  and only on the loop's idle turn.
- **A page** adds one array index to each of its counts, and its level to its `Scanned`.
- **A scan-budget draw** that finds nothing waiting costs what it did: one atomic load, then the take. A draw that
  waits takes the turns' lock as F135's did, plus a scan of three heads.
- **No lab A/B was run.** The work added to a page is an index; to a draw, nothing on its fast path. ~~M40's exit
  (`m40-exit`) measures the levels whole on the lab, a Standard scan beside a Bulk one among them.~~ [M40's
  exit](../future-work/scans/m40-exit.md) measured the levels whole on the lab, but ran no Standard scan beside a Bulk one, so this step's order
  of places is shown by its tests alone.

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| [`a_standard_scans_page_takes_a_place_ahead_of_every_bulk_page_waiting_for_one`](code:shoal/tests/scans.rs::a_standard_scans_page_takes_a_place_ahead_of_every_bulk_page_waiting_for_one) | `shoal/tests/scans.rs` | A Standard page beside a Bulk page held in its one place and four queued waits for a place, or is shed. With every level's places taken as Bulk's it failed: *"the Standard page beside four queued Bulk pages was answered Server { .. code: Shedding, msg: "this shard is reading 1 scan pages and holds 4 more waiting for a place, at standard" }"* |
| `each_levels_scan_places_are_its_own` | `shoal-core/src/server/shard/walk.rs` | One level's places full fill another level's, a driver's class counts a scan's places, or a walk outside a page is not Bulk's |
| `leveled_turns_serve_the_highest_level_then_arrival` | `shoal-core/src/server/turns.rs` | Waiters are not served by level, then in the order they came |
| `a_take_is_admitted_above_every_waiter_only` | `shoal-core/src/server/turns.rs` | A take is admitted at a level that has a waiter at or above it, or refused above every waiter |
| `a_lower_turn_is_displaced_by_a_higher_one` | `shoal-core/src/server/turns.rs` | A higher level's waiter does not displace a lower one served next |
| `a_lower_head_passed_over_past_its_bound_is_served_next` | `shoal-core/src/server/turns.rs` | A head passed over for 10 ms is not served next, or is not counted forced |
| `a_forced_turn_is_never_displaced` | `shoal-core/src/server/turns.rs` | A higher waiter displaces a forced one, or a forced waiter does not hold back every take |
| `a_higher_levels_draw_overtakes_a_waiting_lower_one` | `shoal-core/src/server/budget.rs` | A Standard draw waits behind a waiting Bulk one, or a Bulk `try_draw` takes past a waiting Standard draw |
| `a_bulk_draw_passed_over_by_standard_draws_is_served_after_its_bound` | `shoal-core/src/server/budget.rs` | Steady Standard draws on a full budget starve a Bulk draw until it is shed |
| `a_budgets_waiters_are_served_in_turn` | `shoal-core/src/server/budget.rs` | Draws at one level are not served in the order they came (F135, at Bulk now) |

## Related

- [W43. Latency levels a request names](../future-work/scans/latency-levels.md), its places and memory section
- [F174. A shard's loop and its tasks by level](latency-levels-in-the-shard.md), whose bound a passed-over draw takes
- [F135. A scan budget of at least the largest row](scan-budget-floor.md), whose turns this orders by level
- [F148. A scan's share a principal](scan-shares.md), shared within a level now
- [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) and
  [O220](../appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait), a
  level's queue and its bound
- [F116. Scan admission](scan-admission.md), the class this splits by level
