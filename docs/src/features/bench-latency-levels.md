# F180. The bench's levels and a node's figures by level

## Context

M40's steps [F173](latency-levels-on-the-wire.md) to [F179](latency-levels-in-the-object-store.md) let a request name
Critical, Standard or Bulk, and each resource orders by it: a shard's loop, a device, an SQE's I/O priority, a link, a
shard's scan places and budget, and the object store's executors. Until this step nothing could drive the levels or
read them back:

- **No bench arm could name a level.** F173's limitations said so: *"`shoal-bench` and `shoaladm bench` name no level
  (m40-bench)"*.
- **A node's figures summed the levels.** F178 left a node's `ScanPageFigures` counting every level together and
  `Budget::forced` out of its figures ([todos](../appendix/todos.md#scan-place-figures-by-level)). F65's query
  latency was one set of percentiles for every request.

So M40's exit ([`m40-exit`](../future-work/scans/milestones.md#m40-latency-levels-a-request-names)) had nothing to drive
and nothing to read. This is M40's bench step (`m40-bench`,
[W43's client section](../future-work/scans/latency-levels.md#the-client)). Four choices were made with the user on
2026-12-26 while planning it:

1. **Arms, the scan event and the paced stream each take a level.** `--levels` multiplies the arms, as `--bundles` does;
   `--event-level` and `--paced-level` are their own.
2. **The full set of figures**: requests, waits and gate holds, each level apart.
3. **No lab A/B.** M40's exit measures the levels whole on the lab, as for F175, F176, F178 and F179 ([measured
   2026-12-27](../future-work/scans/m40-exit.md)).
4. **The capture only.** The stats view shows no level yet ([todos](../appendix/todos.md#levels-in-the-stats-view)).

## What it does

**A node reports its figures by level** ([`LevelsFigures`](code:shoal-proto/src/shared/protocol/stats.rs::LevelsFigures),
`NodeStats::levels`, `shoal-proto/src/shared/protocol/stats.rs`). Each level has one
[`LevelFigures`](code:shoal-proto/src/shared/protocol/stats.rs::LevelFigures). Every count is since the node started;
the percentiles are over roughly the last ten seconds, as F65's are.

| Figure | What it counts | Where it is counted | Across shards |
| --- | --- | --- | --- |
| `answers` | Client answers written for bundles at the level | `QueryMeter::answered`, through the bundle's clock | Summed |
| `p50_us`, `p99_us` | Their waits, arrival to written, in whole microseconds | `QueryWindows`, a level's buckets aged as a kind's | The slower |
| `held` | Messages a shard's loop took from its inbox at the level, having waited there | `LeveledInbox::pop` | Summed |
| `forced` | Of those, the ones taken ahead of a higher level's by F174's bound | `LeveledInbox::pop` | Summed |
| `pages` | A client's scan pages answered at the level | `handle_scan_served` | Summed |
| `queued`, `queued_us` | Its pages that waited for a place, and how long they waited | `queue_scan`, `place_next_at` | Summed |
| `shed` | Its pages shed, at the door or once queued | the door, `handle_scan_served` | Summed |
| `budget_forced` | The scan budget's draws at the level served forced (F178) | `LeveledTurns`, `Budget::forced_at` | The node's, once |
| `device_ios` | I/Os counted at the level on every device the node paces, the object store's among them | `TablePace::counted` | The node's, once |
| `gate_open`, `gate_shut` | Bulk's takes a device's gate let on open, and held to its floor (F175) | `TablePace::gate_takes` | The node's, once |

- **A request's level is the one it resolved to**: the level it named, or its kind's default
  (`LatencyLevel::or_default`). A bundle that names none is counted at Standard, a client's scan page at Bulk.
- **An answer is counted at a level through its bundle's clock.** `QueryMeter::arrived` keeps the bundle's level in its
  `BundleClock`, and `answered` bumps that level's count and its latency bucket beside its kind's
  (`QueryCounters::level_answers`, `level_latency`). Every frame is clocked (`LATENCY_SAMPLE_EVERY` is 1), so ~~every
  answer written is counted~~ every answer written is counted at its level while its frame has a clock. A shard keeps
  at most `MAX_CLOCKS` (65,536) clocks at once (`shoal-core/src/server/shard/meter.rs`): a frame that arrives past
  that, or an empty one, gets none, and its answers are counted at their kind but neither counted nor timed at any
  level. One a cancel
  left unwritten is counted at none, as at its kind.
- **The node's own figures are read by every shard alike**, and `LevelsFigures::absorb` takes them once, by the
  largest, as `ScanFigures::absorb` takes the budget's. A shard's own counts are summed.
- **`LeveledTurns::forced` is one count a level** (`forced_at`). `forced()` stays their sum, which `Budget::forced`
  and its tests read.
- A node that counted nothing at any level writes no `levels` key, and a frame without one reads as zero, so a
  shoalctl or bench from before F180 reads a newer node and the other way round.

**The bench runs an arm, its scan event and its paced stream at a level** (`shoaladm bench run`).

| Flag | Spec field | What it does |
| --- | --- | --- |
| `--levels critical,standard,bulk` | `levels` | Every arm once a level, its id naming it before its event |
| `--event-level <level>` | `event_level` | The `scan` event's scan or listing at the level; if not given, ~~Bulk~~ the default of what it reads, Bulk for a scan or a listing and Standard for an ordered scan ([Resolved #536](../appendix/resolved/m40-review-edges.md)) |
| `--paced-level <level>` | `paced.level` | The paced stream's gets and inserts at the level, Standard if not given |

- **An arm at a level is named by it** before its event: `read100/b1/at-critical/none`, `get100/s4k/c4/at-bulk/none`,
  `scan/Item/at-standard/none`, `list/Images/at-bulk/none`, `order/Reading/at-critical/none`. Every kind of arm is
  multiplied by `levels`. An arm at none keeps the id it had before levels.
- **Each arm carries its level** (`ArmPlan::level`, and `ArmResult::level` in a capture), so a reader needs no id
  parsed to know it.
- **A table arm's bundles go at its level** (`ArmSettings::latency`): its workers' `SendOptions` take
  `.latency(level)`. The paced stream's take its own.
- **A scan arm's scans, counts, listings and ordered scans go at its level** (`ScanDriver::at_level`), each builder's
  `.latency(..)`. **The scan event takes a driver of its own** at `event_level`, its members' clients shared, so a
  table arm at Critical beside a scan event at Bulk sends each at its own.
- **An object arm's puts, gets, stats and writes in place go at its level**, through the endpoint's `put_leveled`,
  `get_leveled`, `stat_leveled` and `write_at_leveled`. A Shoal member's client asks its bucket's handle at the level
  (`Objects::latency`). An endpoint with no levels refuses a level by name, never sending it as another.
- **A preload, a read back and a get pass name no level.** What they measure is not the arm's.
- **Refused before anything runs:** a level for a scan arm, or the event's level, through the admin walk
  (`--scan-path walk`), which no client request is, the event's only where the walk reads its table: a listing's and an
  ordered scan's pages go through a client whatever the path, and the bench, which knows the schema, refuses it, not
  the spec ([Resolved #536](../appendix/resolved/m40-review-edges.md)); `--event-level` beside no `scan` event; a level named twice;
  `--paced-level` without `--paced`; and `--levels` for `shoaladm bench s3`, since no S3 operation names one.

**A capture keeps each member's figures by level** (`ServerSample::levels`, by the name the stats view gives the
member), sampled every two seconds with the rest of the server series. Every figure but a percentile is counted since
the member started, so an arm's is its last sample less its first.

## Design choices

- **Levels multiply the arms within one capture.** `compare` joins captures on arm ids and refuses across spec
  digests, so three levels in one capture are three arms beside each other, run in turn on one cluster.
- **The level goes before the event in an id**, after the bundle, size or streams and any override, so every arm of a
  level sorts together and an event's arms keep their event last.
- **An arm at no level keeps its id, and a spec at no level its digest.** Every new field is left out when empty or none
  (`skip_serializing_if`), and `table_arm_ids_are_unchanged`'s digest is pinned again in
  `a_spec_naming_no_level_digests_as_before`.
- **The answers come from the meter, not the inbox.** A message that arrives alone bypasses a shard's inbox
  (`next_message` takes it with no queue), so the inbox counts only what waited, its `held`. The meter clocks every
  frame already, and its clock carries the level for free.
- **A level's percentiles are whole microseconds.** `ShardReplication` derives `Eq`, which an `f64` would break, and a
  microsecond is finer than the meter's buckets.
- **The event's and the paced stream's levels are their own.** A Critical arm's question is what a Critical request
  waits for beside Bulk work; one level for both would ask nothing.

## Alternatives rejected

- **Each level its own run.** Three captures with three digests that `compare` refuses to join, and three clusters'
  warm-ups where one would do.
- **A level in the event's id** (`scan@bulk`). The event's level is the spec's, one for every arm, as its table is.
- **Counting a level's requests in the inbox.** It misses every message that came alone, most of them on a quiet node.
- **A clock read of its own for a level's wait.** The meter's clock is read once a frame already.
- **A latency parameter on every endpoint operation.** Every endpoint and the driver's tests would take a level no S3
  store has; provided methods leave them as they were, and only the Shoal endpoint overrides them.

## Limitations

- **`shoal-bench` names no level.** It is being retired ([todos](../appendix/todos.md#retiring-shoal-bench)).
- **The bench's wizard names no level** ([todos](../appendix/todos.md#latency-levels-in-the-bench-wizard)), and **the
  stats view shows none** ([todos](../appendix/todos.md#levels-in-the-stats-view)).
- **An admin walk names no level.** A scan arm at a level needs `--scan-path pages` or `count`, and so does the
  event's level where the walk would read its table, not a listing's nor an ordered scan's (Resolved #536).
- **No S3 endpoint names a level**, and `shoaladm bench s3` refuses `--levels`.
- **A device's figures need scans on.** With `scans.enabled: false` a node keeps no table pace, and the object store's
  own paces are not read, so `device_ios`, `gate_open` and `gate_shut` read zero.
- **`held` counts only messages that waited**, ~~and every message at its level~~ and only those a request's level
  placed ([Resolved #528](../appendix/resolved/level-figures-attributed.md)); a Critical bundle refused for its grant is
  counted at Standard (#529). **System's takes are not reported.**
- **shoal-bench's store pages draw an object arm and its twins at each level as one point**
  ([item 544](../appendix/known-issues.md)).
- **Pages are a client's.** A driver's or an operator's walk is not counted at a level.
- **A capture's figures lag.** The bench samples every two seconds, and a node reports its figures every two, so an
  arm's first and last samples can carry up to about four seconds of the arms beside it.
- **Critical on a node that authenticates needs the `critical` grant** for the bench's user, which the bench never
  grants.
- **No lab A/B was run** (decided with the user). M40's exit measures the levels whole, reading this step's figures
  from its captures ([the record](../future-work/scans/m40-exit.md)).

## Invariants to uphold

- **An arm at no level keeps its id, and a spec naming no level, event level or paced level keeps its digest.**
- **A figure's level is its request's resolved level**: a bundle's `or_default(latency, RequestKind::Queries)`, a
  page's `ScanPage::latency_level`.
- **A level's figures take no clock read of their own** on the query path.
- **`LevelsFigures::absorb` sums a shard's own counts and takes the node's once**, by the largest. A new figure is one
  or the other, and says which.
- **`ShardReplication::levels` and `NodeStats::levels` read as zero when absent**, so builds on either side of F180 read
  each other.
- **A preload, a read back and a get pass send at no level.**

## Performance

- **On a node's query path**, an answer written adds an array index and two counts to the meter's existing bump, a held
  message one add in the inbox, a forced draw one more index, and a page a few adds. No clock is read and nothing is
  allocated.
- **In the bench**, an arm at a level clones its options once, and the scan event's driver is cloned once an arm.
- **No lab A/B was run**, decided with the user on 2026-12-26: M40's exit measures the levels whole on the lab
  ([the record](../future-work/scans/m40-exit.md)), its gate and device figures read from this step's `levels` in its captures.

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| [`a_captures_arm_at_each_level_records_its_requests_and_waits_under_its_level`](code:examples/bench_dataset/tests/stats.rs::a_captures_arm_at_each_level_records_its_requests_and_waits_under_its_level) | `examples/bench_dataset/tests/stats.rs` | Three arms of gets, one a level, are not named and marked by it, their answers do not grow or are not timed at their level, or Critical or Bulk is counted before its arm or after the arm beside it |
| [`a_scan_arm_at_a_level_records_its_pages_under_it`](code:examples/bench_dataset/tests/stats.rs::a_scan_arm_at_a_level_records_its_pages_under_it) | `examples/bench_dataset/tests/stats.rs` | A scan at Standard and two at Bulk are not counted at their levels, one is counted at Critical, or the levels' pages do not add up to every page answered |
| `an_arm_at_a_level_is_named_by_it_and_one_at_none_keeps_its_id` | `shoal-loadgen/src/spec.rs` | A table, object, scan, list or ordered arm is not run once a level, named and marked by it, or an arm at none changes its id |
| `a_spec_naming_no_level_digests_as_before` | `shoal-loadgen/src/spec.rs` | A spec naming no level writes one or moves its digest, or one naming a level, an event level or a paced level does not |
| `a_level_with_the_admin_walk_is_refused` | `shoal-loadgen/src/spec.rs` | A scan arm's or the event's level through the walk, the event's level with no scan event, or a level named twice is not refused |
| `a_server_sample_from_before_levels_reads_with_none` | `shoal-loadgen/src/results.rs` | A sample from before F180 does not read, or one with levels does not round trip, or one with none writes them |
| `levels_event_level_and_paced_level_reach_the_spec` | `shoaladm/src/bench/args.rs` | A flag does not reach its field, an unknown level is not refused, or a paced level without a paced stream is not |
| `an_answer_is_counted_and_timed_at_its_bundles_level` | `shoal-core/src/server/shard/meter.rs` | An answer is not counted or timed at its bundle's level, or an abandoned one is |
| `each_levels_takes_and_forced_takes_are_counted` | `shoal-core/src/server/shard/inbox.rs` | The inbox's takes or forced takes are not counted at their level, or System's are |
| `each_levels_answers_have_their_own_percentiles` | `shoal-core/src/server/control/stats.rs` | A level's answers or percentiles are mixed with another's, or the shards' figures are not the node's |
| `a_lower_head_passed_over_past_its_bound_is_served_next` (an assertion added) | `shoal-core/src/server/turns.rs` | A forced draw is not counted at its level |
| `levels_figures_sum_a_shards_own_and_take_the_nodes_once` | `shoal-proto/src/shared/protocol/stats.rs` | `absorb` sums a node-wide figure, takes a shard's own once, or a frame without levels does not read as zero |

The criterion's test was written beside the code and never run against the tree before it, which has no `--levels`
flag, no `ArmResult::level` and no `NodeStats::levels` for it to compile against. Its workspace run (2026-12-26) counted
4,038 tests, 4,036 passing: item 506's row failed on the Optane's XFS as it always does, and
`an_encode_step_ends_once_its_rows_have_held_the_loop` failed under the load and passed alone
([Tests That Fail Under Load](../appendix/flaky-tests.md#single-failures)).

## Related

- [W43. Latency levels a request names](../future-work/scans/latency-levels.md#the-client), its client section
- [F173. A request's latency level on the wire](latency-levels-on-the-wire.md), the level the bench names
- [F174. A shard's loop and its tasks by level](latency-levels-in-the-shard.md), whose inbox's takes are counted
- [F175. A device's gate by level](latency-levels-at-a-device.md), whose counts and gate takes are read
- [F178. A shard's scan places and its scan budget by level](latency-levels-places-and-budget.md), whose pages and
  forced draws are counted a level
- [F65. Every node counts what its clients were answered](query-figures-home-tab.md), the meter whose clock carries the
  level
- [F72. A paced stream](bench-paced-stream.md) and [F115. Scans in the bench](bench-scans.md), the stream and the arms
  that take a level
