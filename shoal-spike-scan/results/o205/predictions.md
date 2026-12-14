# O205's A/B: a capture step encodes its small tablets' planned partitions

Written 2026-12-14, before any run of the measurement in release and before the candidate was built.

## What is being tested

[O205](../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions)
was filed from O174's plan, as the half O174 left: O174 took a page's small tablets several to a capture step, and
left each resident tablet's encode steps as they were.

**The tree today (side A).**

- A capture step of a scan page's tablet also captures up to 16 of the page's next small tablets ahead of their
  walks (O174), so a page of 256 tablets of one row takes 16 capture steps.
- Each resident partition a capture plans is encoded later, in an encode step of the loop's second inbox, when its
  walk's merge reaches it. F137 takes a walk's small partitions together, but a step serves one walk alone, so each
  resident tablet takes an encode step of its own.
- On a loop whose inbox is never empty the second inbox takes one step every 10 ms. O174's record: a resident
  sparse scan beside a busy loop took 2.7214 s, 16 capture steps and 256 encode steps, where an archived one took
  0.1601 s, 16 capture steps.

**The candidate (side B).**

- A capture step of a scan page's tablet also encodes the planned partitions of its own tablet, when that holds at
  most 64 of them, and of each tablet it took ahead, in order. Every partition is taken whole into the step's room or
  left, never cut.
- The room is one encode step's, summed over the step: 64 KiB, the rows the table's cost allows (at most 64 taken
  whole), 64 keys, and the copy's 25 µs, never past the step's 50 µs bound for taking tablets ahead. The first
  partition that does not fit ends it.
- The answers wait in each walk's page for its merge, as F137's do, so a tablet whose partitions were all encoded
  takes no encode step.
- A tablet taken ahead holds its answers before its walk draws anything, so the step draws an encode step's 64 KiB
  from the scan budget without waiting, splits it among those tablets and gives the rest back. With no room then,
  they are taken ahead planned, as on side A. The step's own tablet encodes within its walk's own draw.
- The pass teaches its table's row cost by its own cpu, as an encode step does.

Side A is this commit; side B is O205's.

## The decision rule

Decided with the user before either side ran. The candidate is applied only if all three hold:

1. A resident scan of the sparse table beside a busy loop is faster than side A, the ranges disjoint.
2. No scan on an idle loop is slower than side A beyond its ranges.
3. No more capture steps or polls past 100 µs than side A, and the foreground's get p99 over the fixed 6 s window
   holding the busy scan no worse than side A's beyond its ranges. O174 found a p99 taken over a scan's own run rises
   when the scan merely runs faster, so the window judges, and the p99 over the scan's run is reported beside it.

Otherwise the result goes to the user before anything is applied.

## In process

**The harness.** [`what_a_sparse_scan_costs`](code:shoal/tests/scan_pages.rs::what_a_sparse_scan_costs) (`shoal/tests/scan_pages.rs`, ignored), as O174 ran it:

- One shard, and an unsorted table of 256 items, each alone in a tablet of its own.
- Scanned whole in partitions at a page's default bounds, three runs a way: resident, then archived after two
  restarts and a third at `memory = 1` once every row was evicted.
- Each state on an idle loop and on a busy one: every second-inbox step paced as a never-idle loop's
  ([`faults::force_idle_steps`](code:shoal-core/src/server/faults.rs::force_idle_steps)), beside four tasks each keeping a get in flight.
- Side B's harness also prints the partitions its capture steps encoded (`capture_encoded`), which side A's has no
  figure for.

**Where it runs.** europa in release: the shard on cpu 8 (`SHOAL_O174_EXCLUDE_CORES=0,...,7`), the client on 12 to
14, storage on the Optane, the `powersave` governor as for O174 and O204, the tmdb node stopped and `reef.service`
left alone. Four rounds a side, A B B A B A A B, the data directory wiped before each; a round's figure is the median
of its three runs.

## Predictions

1. **Side A repeats O174's side B:** resident busy about 2.72 s, 16 capture steps and 256 encode steps; archived busy
   about 0.160 s, 16 capture steps.
2. **Side B, resident busy:** about 16 capture steps and no encode step a run, so about 0.16 s, as the archived scan.
   About 17 times faster, the ranges disjoint. **So rule 1 is expected to hold.** Every one of its 256 partitions is
   encoded by a capture step: 17 one-row partitions a step fit its 64 KiB, its 32 rows before the table's cost is
   learned, and its copy's 25 µs in release.
3. **Side B, archived:** unchanged within side A's ranges. Nothing is resident, so no capture step encodes anything.
4. **The idle runs move little.** The resident idle scan, 0.0024 s on O174's side B, saves its 256 encode steps'
   messages and dispatches, so it is expected within side A's range or a little below it. The archived idle scan does
   the same work on both sides. **Rule 2 is expected to hold.**
5. **Side B's capture steps hold their loop longer** by their encodes: 17 one-row partitions of about a microsecond or
   less each in release, so a few µs to some 20 µs more a step, and none past 100 µs on its own cpu. No poll of a
   merge, reader or task past 100 µs on either side.
6. **The busy foreground.** Over the scan's own run, the resident scan's p99 is expected to rise as O174's archived
   one did, from about 63 µs towards 80 to 90: the same scan work in a sixteenth of the time is denser beside the
   gets. Over the fixed 6 s window holding the scan it is expected within side A's range or below it, since the
   scan's shard cpu falls with 256 fewer steps. **Rule 3 is expected to hold, judged over the window.**
7. **Every run hands out every row once**, as the harness asserts, and tablets taken ahead equal those read plus
   those let go.

**What would falsify it:** side B's resident busy scan taking encode steps, which would say a capture step's
encodes are cut by their room or by the budget's draw; or its capture steps passing 100 µs, which would say the
pass's bound is not the step's.
