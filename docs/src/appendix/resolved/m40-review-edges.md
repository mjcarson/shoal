# 526, 527, 532 to 536. Edges M40's review found

## Symptom

Each found by M40's review (2026-12-27), each Low.

- **526.** A rebuild's or a move's write of a whole chunk on its own node was counted twice at Bulk on its device, so
  [F180](../../features/bench-latency-levels.md)'s `device_ios` read it double. Across the lane it was counted once.
- **527.** A `Reclaim` or a `DiscardThrough` named Bulk across the object lane waited at its holder's floor, where on
  its own node it ran as an apply; with the foreground busy it timed out.
- **532.** `Objects::list()` listed at the listing's default level whatever level its handle named
  (`client.bucket::<B>().latency(Critical).list()`), so a listing through a Critical handle was answered without the
  `critical` grant it needs.
- **533.** SHQL completion offered `AT` again after `AT <level>`, which the parser refuses.
- **534.** `levels.bulk.hold` was never checked: `0us` and `1000h` were taken. A hold of none opens a device to
  Bulk the instant a Standard I/O ends; one past a second shuts it to Bulk's floor for good under any load.
- **535.** A look at a solid state device's gate could open it in the instant a long Standard I/O ended, or beside
  another shard's look that saw it end, though no look had seen it in flight for longer than the hold.
- **536.** The bench's scan event: `--event-level`'s documented default, Bulk, is wrong for an ordered event, whose
  default is Standard; and `--event-level` with `--scan-path walk` was refused even for a listing or an ordered event,
  whose pages go through a client whatever the path.

## Cause

- **526.** `gate` counted a gated piece's I/O at Bulk (`count_bulk`), and `take_piece` counted its write again.
- **527.** The lane's apply arm matched `Apply` and `Discard` only; the executor's `is_apply` also takes `Reclaim`
  and `DiscardThrough`.
- **532.** `list` built the listing's scan without the handle's `latency`.
- **533.** The completion walk went from a named level back to expecting a query's start, where `AT` is offered.
- **534.** `BulkLevel::check` bounded `device_time`, `depth`, the disk's pace and the link's share, and not `hold`.
- **535.** `end_io` took an I/O out of flight before it counted it ended, and `open` read the ended count before what
  is in flight, so a look between the two steps, or across the whole end, saw neither. A look that saw a new end
  published the sum it saw before it stamped its time, so another shard's look could find the sum unmoved and the old
  stamp. The comment said a look between the two steps saw the I/O in flight.
- **536.** The spec (`shoal-loadgen`) refused `--event-level` with the walk, but only the schema knows whether the
  event's table is a bucket or declares an order.

## Evidence

**Reproduced on the engine before the fix** (`ae94661a`, with the rows below copied in), but for 536's default, by
reading the source:

```text
526: a rebuild's write was counted more than once at Bulk    left: 2  right: 1
527: a Bulk discard through a sequence waited at its holder's floor: Timeout
532: a listing through a handle at critical was not refused: Some(Ok("paged/1"))
533: at_end("AT CRITICAL AT ").expecting    left: Level  right: Nothing
534: a hold no device serves by was taken: ()
535: a look in the middle of a read's end opened the gate
536: ["--event-level standard names a level for the scan event, which the admin walk (--scan-path walk) cannot; ..."]
```

535's row runs a hook at each step (`tests::step`). On the tree before, with the hooks at its own steps, each of the
three looks opened the gate: *in the middle of its end: opened Some(true); across its end: opened true; beside the
look that saw it end: opened Some(true)*.

## The fix

- **526.** `take_piece` counts its I/O only when it was not gated.
- **527.** `executor::applies` names a chunk request that runs as an apply, and the lane's apply arm and `is_apply`
  both use it.
- **532.** `list` takes the handle's level (`latency_of(self.latency)`).
- **533.** `CompletionContext::level` keeps a level once named; a second `AT` expects nothing, and `AT` is no longer
  offered after one.
- **534.** `check` refuses a hold of none or past a second, by name.
- **535.** `end_io` counts an I/O ended before it leaves flight (released), `open` reads what is in flight (acquired)
  before what has ended, and a look that sees an end stamps its time before it publishes the sum it saw.
- **536.** The spec no longer refuses `--event-level` with the walk; the bench refuses it before the cluster starts
  where the walk would read the event's table (`walked_event_level`), and the flag's doc names each kind's default.

## Alternatives rejected

- **535: a lock over the gate's counts.** Every Standard I/O ends through `end_io`; ordering two atomics costs it
  nothing.
- **536: refuse `--event-level` with the walk for every table.** It refuses runs that are served as asked.

## Invariants to uphold

- **A piece's I/O is counted once at its level.**
- **The lane runs what its own node runs as an apply as an apply.**
- **An object handle's level reaches every operation through it, its listing included.**
- **An I/O counts itself ended before it leaves flight, and a look reads in flight first.**
- **Every `levels.bulk` setting is bounded by `check`.**

## Still open

- Nothing known.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `device_store::a_local_rebuilds_write_is_counted_once_at_bulk` | a local rebuild's write is counted twice at Bulk |
| `objects::lane::tests::a_bulk_discard_through_across_the_lane_runs_as_an_apply` | a Bulk discard through across the lane waits at the floor and times out |
| `listings::a_critical_object_or_listing_needs_its_grant` | a listing through a Critical handle lists without the grant |
| `complete::tests::an_at_is_offered_once` | a second `AT` expects a level |
| `conf::tests::a_bulk_hold_of_none_or_past_a_second_is_refused` | a hold of none or past a second is taken |
| `scans::tests::a_look_never_opens_the_gate_as_an_io_ends` | a look in the middle of, across, or beside an I/O's end opens the gate |
| `spec::tests::a_level_with_the_admin_walk_is_refused` | the event's level with the walk is refused by the spec for every table |
| `bench::orchestrate::tests::a_scan_events_level_is_refused_only_where_the_walk_reads_its_table` | the event's level is taken where the walk reads its table, or refused for a listing or an ordered scan |

## Related

- [F175](../../features/latency-levels-at-a-device.md), the gate; [F179](../../features/latency-levels-in-the-object-store.md),
  the object store's floor; [F173](../../features/latency-levels-on-the-wire.md), a handle's level and `AT`;
  [F180](../../features/bench-latency-levels.md), the bench's levels.
