# 378. A row an update grew, or one a peer of a larger frame wrote, could be refused by a scan

## Symptom

A scan of a table ends at a row past its node's scan budget, refused `ResponseTooLarge` by its partition's key, though
every write that made the row was admitted. [F135](../../features/scan-budget-floor.md) floors every node's scan budget
at the largest row it admits and a row's slack, so that no row is refused for size, as
[X19](../../future-work/scans/the-edges.md#what-it-says-for-the-design) decided. It took the largest row a node admits to
be its request body bound: no client's bundle is longer, so no row a client inserts is larger. Two rows were larger:

- **A row an update grew.** An update sets a row's fields one bundle at a time, so a row of two large fields can pass
  any one bundle. Two updates of 700 KiB each, under a frame of 1 MiB, left a row its node's scan refused.
- **A row written through a peer whose frame is larger.** Each node floored its budget by its own settings, and nothing
  held a cluster's members to one frame, so a row admitted under the larger was replicated to a copy whose floor was the
  smaller.

## Cause

- **Nothing bounded a row at a write.** The generated `update` assigns each field the update sets to the row where it
  lies (`shoal-derive/src/tables/unsorted.rs`, `sorted.rs`). No path measured the row it left: its archive is first made
  when a merge writes its partition or a read answers it. An insert's row is bounded by its bundle, an update's by
  nothing.
- **Nothing compared frames.** Every peer hello carries its sender's `max_frame_bytes`, and neither end of the
  handshake judged it (`check_peer`, `judge`, `shoal-core/src/server/peer/handshake.rs`). A cluster node's floor is its
  own body bound, so a member of a smaller frame held rows a member of a larger one admitted. Replication appends,
  control requests and forwards are also framed at the sender's own bound, so such a cluster was broken in other ways
  too: an append the smaller member cannot read ends its link.

## Evidence

**Established by reproducing it**, the update half. `an_update_past_the_row_bound_is_refused_by_name`
(`shoal/tests/row_bound.rs`) run against the unfixed tree, its two updates expected to be applied, as they were: a node
of two shards at a frame of 1 MiB, its scan budget named under the floor so it keeps the floor alone, a row's two fields
grown to 700 KiB each, the node started again and the row evicted, then a scan of its tablet:

```text
Error: Io(Custom { kind: Other, error: "a scan of Note was refused: ResponseTooLarge partition 18b310c4fbd85218 needs
a scan's page to hold 1434112 bytes, past the whole scan budget of 1114112; raise resources.scan_memory" })

Error: Io(Custom { kind: Other, error: "a scan of Line was refused: ResponseTooLarge partition 12e667a5cf5e5961 needs
a scan's page to hold 1434112 bytes, past the whole scan budget of 1114112; raise resources.scan_memory" })
```

The peer half was **established by reading the source**: no line of either handshake reads the peer's frame, and
`ReplicationLink`, `ControlLink` and a shard's forwards frame what they send at `local.max_frame_bytes`.

## The fix

Decided with the user (2026-12-04): every update bounded at its apply, the same on every copy, behind a new wire in a
cluster, which F135 had considered and kept off the write path (2026-11-08); and one frame for every member, held at
every peer link's hello rather than committed.

### The row bound

- **`Conf::row_bound`** (`shoal-core/src/server/conf.rs`) is the largest row an update may leave: a standalone node's
  request body bound, and a cluster node's `max_frame_bytes`. A cluster node's body bound is never past its frame, so no
  member inserts a row past it, and every member names the same frame (below).
- **`Conf::largest_row`**, which floors the scan budget, is the row bound or a pool's inline threshold, whichever is
  larger. A cluster node whose body bound is under its frame now floors at its frame, since a peer's row can be that
  large.

### What an update leaves

- **`archived_len`** (`shoal-proto/src/shared/traits/measure.rs`) measures a value's archive without writing it, through
  rkyv's serializer into a writer that keeps nothing (`ArchiveCount`). A string's or a primitive slice's bytes are counted
  in one write, so it costs a pass over the row's fields, not its bytes.
- **The count is the same on every copy.** rkyv's exact length can differ between two copies of one row: a hash map
  archives its entries in the buckets its own hash places them in, two whose probes meet take theirs in the order the
  map iterated them, which differs between processes, and the padding before each entry's bytes depends on where the
  bytes before ended. The writer rounds every write's length up to 16 and keeps its position at a multiple of it, so rkyv
  never pads, and the count is the sum of the writes' rounded lengths, which no order of them moves. It is never under
  the archive's length while every alignment is at most 16, a `u128`'s: before each write the archive's position is at
  or under the count's, which is a multiple of the write's alignment.
- **The derive writes two methods** on `ShoalTableSupport`: `swap_update`, which swaps every field an update sets with the
  row's own, and `archived_len`.
- **One rule** (`row_grows_past`, `shoal-core/src/server/tables/partitions.rs`) judges an update. It swaps the update's
  values in, measures the row, and swaps them back, so the row and the update come back as they were with nothing
  cloned. It refuses the update when that measure is past the bound **and** past the row's measure before it. So an
  update never takes a row past the bound, and a row already past it, written before the fix or below its wire, still
  takes an update that leaves it no larger.
- **`ConditionRefusal::RowTooLarge`**, appended, is the refusal, which a client sees as `Errors::Refused`.

### Where it is judged

- **A standalone node** judges an update before it logs it (`update` in `persistent/unsorted.rs` and `sorted.rs`), on the
  live row or on the rows an accessible partition is read into already, as F68 judges a condition and F164 an order
  entry. A refused update is answered `RowTooLarge` and nothing is logged, so its intent log holds only plain updates.
- **A cluster** carries the bound in the update's intent: `build_intent(query, bound)` builds `Bounded { update, bound }`,
  or `BoundedConditional { conditional, bound }` for a conditional write whose write is an update, with the proposer's
  row bound (`UnsortedIntents` and `SortedIntents`, appended). Each holds its payload boxed (`AsBox`, a
  `BoundedUnsortedUpdate` or `BoundedUnsortedConditional`, and the sorted twins), so its variant adds a relative pointer
  to the enum's inline size and nothing more: held inline, the bound beside an update grew every intent's archive, an
  insert's from 80 bytes to 88, and a log written before the fix would have been read at the wrong root. The shard passes the bound only once the cluster has
  activated `ROW_BOUND_WIRE_VERSION`, 25, so no build that cannot read the new intents ever sees one, and below it an
  update is proposed plain, as before.
- **Every copy judges at apply** against the bound the intent carries, after the update's key, its order entry and its
  condition, and refuses it `refused_by(RowTooLarge)` before its order entry is put. Every copy applies in committed
  order and measures the same count against the same carried bound, so every copy refuses alike.
- **Every fold and replay judges again** against the bound it carries (`apply_intents`, `replay_intent`), as a fold
  judges a condition again, and leaves a refused one out. The bound rides the entry, so a frame changed between apply
  and fold cannot move the verdict, and no frame of the log has to be excluded.

### One frame a cluster

- **Each peer link refuses a peer naming another `max_frame_bytes`** (`judge_frame` in the acceptor's `judge`, and the
  dialler's `check_peer`): `PeerRefusal::FrameMismatch`, appended as byte 17, and `ShoalError::PeerFrame`, naming both
  frames. The control, replication and object lanes share the handshake, so all three refuse.
- **It is judged after the cluster, the membership and the schema**, so a foreign node is still told it is foreign, and
  a joiner's frame is judged on the control lane before it is admitted.
- **A frame is now changed with every member stopped.** A member started again alone at another frame keeps no link,
  and its copies fall behind until it names the cluster's frame again. `shoaladm` renders no frame, so a deployed
  cluster runs the default everywhere.

## Alternatives rejected

- **A frame committed for the whole cluster** at bootstrap, each start and join refused if it named another. It would
  let a later command change the frame, but it needs a policy field, a check at `judge_start` and at admission, a
  default for clusters bootstrapped before, and a member of another frame already breaks replication at its links. The
  user chose the handshake.
- **The floor following the rows a node holds**, its budget raised when a larger row is written. A budget is carved out
  of `node_memory` at the start and never moves, and F135 rejected a row drawing past the budget.
- **rkyv's exact length**, serialized into a buffer. Exact for one copy, but not certain to be the same on every copy of a
  row with a hash map, and a write of every byte of the row on every update.
- **A guard on the row's resident size** (`deep_size_of`, already computed after an update), measuring exactly only near
  the bound. It counts capacities, which nothing holds equal on every copy, so the copies could judge a row near the
  bound apart.
- **Refusing every update of a row past the bound**, whatever it leaves. A row written before the fix, or below its wire,
  could then never be updated except by a delete.
- **Excluding a refused frame from compaction** (`ShardWal::exclude`), as F164's refusals are. A fold can judge this
  one again from what the frame carries, as it judges a condition, so nothing need be remembered.
- **Gating the judgment on the activated wire at apply.** A tablet group's apply and the control group's activation are
  different logs, so two copies could apply one entry under different wires. The intent says whether it is bounded.

## Invariants to uphold

- **A row's measure is `archived_len`, never rkyv's exact length**, and every write it counts is rounded up to
  `COUNT_ALIGN`. An archived type aligned past 16 would need it raised.
- **An update is judged by `row_grows_past` alone**, on every path that applies one: a standalone update before its
  log, a cluster's apply, a fold, a replay. A path that applies an update without it can hold a row past the floor.
- **A bounded intent is proposed only once `ROW_BOUND_WIRE_VERSION` is activated**, and judged against the bound it
  carries, never a node's own setting.
- **The judgment precedes everything the update changes**: the row, its order entry, its memory, its generation.
- **A bounded intent's payload stays boxed**, and any variant appended to an intent enum is held to the enum's inline
  size, so every intent of an earlier kind archives to the bytes it always did
  (`undeclared_queries_and_intents_archive_to_frozen_bytes` (since item 453 `queries_and_intents_archive_to_frozen_bytes`)).
- **`swap_update` swaps exactly the fields `update` sets.** A field the derive's update sets and its swap does not
  would be measured as it was.
- **Every peer link judges its peer's frame**, after its cluster and membership, on every lane.
- **`Conf::largest_row` is never under `Conf::row_bound`**, so the floor holds every row an update may leave.

## Still open

- ~~**On a standalone node, two updates of one row judged during the same log await** can together pass the bound: each
  is judged against the row before either applies, as F164 accepts for its order entries. A log awaits only under its
  backpressure. The row is kept, since both were logged.~~ Filed as item 482, which is not a defect
  ([Resolved #482](updates-judged-in-turn.md)): a shard handles one query at a time and a standalone update holds its
  partition through its log's await, so no second update of the row is judged until the first has applied.
- **A row already past the bound stays**, refused by a scan as before, until an update shrinks it or it is deleted.
- **A restore or a snapshot of rows past the bound** installs them as they are.
- **A cluster below wire 25** proposes updates unbounded, as before.
- **A row of many small out-of-line values is counted up to a third over its archive** (100,000 strings of 16 bytes:
  3,200,016 counted, 2,400,008 archived), so near the bound such a row can be refused an update its archive would
  fit. The count's rounding is what makes it the same on every copy.
- **An inline object's row** holds its entries' fields beside its bytes, within the floor's slack, and is written whole,
  never by an update, so it is held to no bound here. Two paths whose 64-bit keys collide would share one.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_update_past_the_row_bound_is_refused_by_name` (`shoal/tests/row_bound.rs`) | The second update of 700 KiB is applied and the row's scan is refused `ResponseTooLarge` needing 1,434,112 bytes of 1,114,112, sorted and unsorted |
| `a_conditional_update_past_the_bound_is_refused` (same) | A conditional update whose condition holds grows its row past the bound |
| `a_clusters_update_is_bounded_only_past_its_wire` (same) | A cluster at wire 25 applies an update growing a row past the bound, unsorted, sorted or conditional; or refuses one that leaves an oversized row no larger; or applies a refused update when its log is folded and the node started again. At wire 24 it holds that the old behaviour stands |
| `a_rows_measure_bounds_its_archive_whatever_its_order` (`shoal-proto/src/shared/traits/measure.rs`) | A row's measure is under its archive's length, or moves with the order its hash map was filled in |
| `an_update_is_held_to_its_bound_by_the_row_it_leaves` (`shoal-core/src/server/tables/partitions.rs`) | The swap leaves the row or the update changed, or the rule refuses an update within the bound or one leaving an oversized row no larger |
| `a_scan_budget_is_at_least_the_largest_row_a_node_admits` (`shoal-core/src/server/conf.rs`) | A cluster node under a smaller body bound floors at that bound, not its frame |
| `a_peer_naming_another_frame_is_refused` (`shoal-core/src/server/peer/tests.rs`) | A member's, a joiner's or an ack's other frame is let in, or a foreign node is told of its frame rather than its cluster |
| `undeclared_queries_and_intents_archive_to_frozen_bytes` (since item 453 `queries_and_intents_archive_to_frozen_bytes`) (`shoal-core/src/server/tables/partitions.rs`) | Nothing, as it should: with the bounded payloads held inline, an insert intent archived to 88 bytes where it is frozen at 80, which this change's workspace run caught |
| `a_lane_whose_answers_cannot_be_written_ends` (`shoal-core/src/server/objects/lane/tests.rs`) | Nothing: its two nodes name one frame of 128 KiB since, where they named two, which every peer link now refuses |
| `every_peer_refusal_round_trips_and_unknown_fails_closed` (`shoal-proto/src/shared/protocol/peer/tests.rs`) | `FrameMismatch` is not byte 17 |
| `an_update_past_the_row_bound_is_refused_on_every_copy` (`shoal/tests/cluster_fixture.rs`) | A cluster of three at a frame of 9 MiB applies a second field of 6 MiB, or a copy holds a row the refusal did not leave |
| `a_member_naming_another_frame_is_refused_its_links` (same) | A member started again at twice the frame keeps its links and its copy takes a write; its peers' logs say `PeerFrame { ours: 18874368, theirs: 9437184 }` |
| `what_an_update_costs` (`shoal/tests/row_bound.rs`, ignored) | The measurement below |

## Performance

**In process** (europa, 2026-12-04): `what_an_update_costs` in release, one codegen unit, on cpu 8, three runs. Each
figure is the median of 201 rounds of a thousand steps, the row and the update hidden from the optimizer every step.

| Row | The judgment (swap, measure, swap) | An apply's clone of a kibibyte value, for scale |
| --- | ---: | ---: |
| A note of 100 B | 7.8 to 7.9 ns | 12.7 to 13.2 ns |
| 1 KiB | 8.2 to 8.3 ns | 12.1 to 12.3 ns |
| 64 KiB | 8.0 to 8.1 ns | 12.9 to 13.2 ns |
| 16 MiB | 7.9 ns | 13.0 to 13.3 ns |

- **The judgment costs what the row's fields cost, not its bytes**: the same 8 ns at 100 B as at 16 MiB, under the clone
  of a kibibyte an update's apply makes anyway. A row past the bound is measured a second time, before.
- **A row of many small values costs more and is counted over its archive.** A hundred thousand strings of 16 bytes
  measure in 119.6 to 120.0 µs, 1.2 ns a string, and are counted 3,200,016 bytes for an archive of 2,400,008: each
  string's eight-byte head is a write of its own, rounded up to 16. Such a row near the bound can be refused an update
  that would fit it.

**On the lab** (titan, Zen1, governor `performance`, 2026-12-04): the whole update path before (`95863904`) and after
(`021fbd8c`), a lab branch's driver on each side (`shoal-spike-scan/results/i378/`). A standalone node of two shards on
cpus 2 and 4, its client on 6 and 7, `/opt/shoal` wiped before each run; 10,000 rows at a width, then 20 s of 16
writers updating them in turn; four rounds a side, alternating which side runs first. Medians over the rounds
`[least, greatest]`:

| Width | Updates a second before | After | p50 before (µs) | After | p99 before (µs) | After |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 B | 2,133 [1,437, 2,148] | 2,130 [804, 2,139] | 7,138 [7,094, 9,373] | 7,080 [6,965, 19,682] | 14,999 [13,728, 24,454] | 14,732 [14,405, 30,005] |
| 1 KiB | 1,974 [1,764, 2,147] | 2,008 [1,751, 2,118] | 7,259 [7,121, 7,544] | 7,247 [7,002, 7,586] | 19,174 [15,466, 23,777] | 18,638 [15,291, 22,953] |
| 16 KiB | 757 [705, 886] | 757 [687, 829] | 21,044 [18,538, 21,784] | 20,300 [18,926, 22,165] | 45,590 [44,591, 45,847] | 46,476 [43,567, 49,582] |

- **No difference is a result**: every pair of ranges overlaps, and no median moved by 4%. The path waits on its syncs,
  about 7 ms an update at 16 writers, so 8 ns is beyond any lab figure.
- **Side b is `021fbd8c`, whose intents archived 8 bytes larger** until the follow-up boxed the bounded payloads (The
  fix). The tree as shipped writes every intent's bytes as side a did, so its path carries the judgment alone.
- **The fourth round at 64 B was slow on both sides**, 1,437 and 804 updates a second against 2,125 to 2,148 in every
  other run at that width: the host's, not either build's.

## Related

- [F135](../../features/scan-budget-floor.md), the floor this makes hold for every row, and its alternative of a bound at
  every write, taken in part here.
- [Resolved #377](resident-row-held-once.md), the floor's other edge.
- [F68](../../features/conditional-writes.md) and [F164](../../features/order-index-at-apply.md), whose judgments at
  apply and before a standalone log this follows.
- [Item 208](../known-issues.md#208-a-write-that-fits-a-client-frame-can-make-a-log-entry-no-peer-frame-carries), an
  insert a few bytes under the frame whose append no frame carries, which one frame a cluster leaves as it was.
- [F48](../../features/rolling-compatibility.md), the activation wire 25 is gated by.
