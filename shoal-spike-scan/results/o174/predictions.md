# O174's A/B: several small tablets of a page captured in one step

Written 2026-12-02, before any run of the measurement in release and before the candidate was built.

## What is being tested

[O174](../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)
was filed by M24's exit review, by reading the code.

**The tree today (side A).** A scan's page reads its tablets one at a time:

- Each tablet's first walk is a message to its shard's loop, and its capture is a step of the loop's second inbox.
- Each resident partition it planned is then an encode step there too. F137 batches a tablet's small partitions,
  so a tablet of a row or two takes one.
- On a loop whose inbox is never empty, the second inbox takes a step only once one is due: 10 ms after the last
  forced step, or fifty times its hold.
- So a page gets through about 100 archived tablets a second, or about 50 resident ones, whatever they hold.

**The candidate (side B).**

- A capture step also takes up to 16 of the page's next small tablets ahead of their walks. A tablet is small if
  it holds at most 64 resident partitions by its table's counts.
- It takes none once the step has held its loop 50 µs.
- Each tablet taken ahead is kept on the shard. Its walk starts its reads on the message that asks for it, with no
  second-inbox step.
- Encode steps are unchanged: a resident tablet still takes its own. That part is filed as O205.

Side A is the commit before, with the same harness.

## The decision rule

Decided with the user before either side ran. The candidate is applied only if all three hold:

1. An archived scan of the sparse table beside a busy loop is faster than side A, the ranges disjoint.
2. Every scan on an idle loop is no slower than side A beyond its ranges.
3. The busy runs' foreground get p99, and the capture steps past 100 µs on their own cpu, are no worse than side
   A's beyond their ranges.

Otherwise the result goes to the user before anything is applied.

## In process

**The harness.** `what_a_sparse_scan_costs` (`shoal/tests/scan_pages.rs`, ignored):

- One shard, and an unsorted table of 256 items, each alone in a tablet of its own (the first id met in each).
- The table is scanned whole in partitions at a page's default bounds, three runs a way.
- First resident, then archived after two restarts and a third at `memory = 1` once eviction has let every row go.
- Each state is scanned on an idle loop, then on a busy one: every second-inbox step paced as a never-idle loop's
  (`faults::force_idle_steps`), beside four tasks each keeping a get of an empty table in flight.
- Each run prints its wall time, pages, tablets read, capture and encode steps, captures past 100 µs (by the wall
  and on their own cpu), archive and map reads, and a busy run's foreground: its gets, its rate, and their p50 and
  p99.

**Where it runs.** europa in release: the shard on cpu 8 (`SHOAL_O174_EXCLUDE_CORES=0,...,7`), the client on 12 to
14, storage on the Optane, the tmdb node stopped. Four rounds a side, A B B A B A A B, a round's figure the median
of its three runs.

**What the debug harness showed on side A** (64 tablets, its one debug run):

- A busy run takes exactly one step every 10 ms: 64 captures and 64 encodes resident in 1.28 s, 64 captures
  archived in 0.64 s.
- The foreground answered about 14,000 gets a second, p99 375 µs resident and about 500 µs archived.

## Predictions

1. **Side A, busy:**
   - archived takes 256 capture steps and about 2.56 s;
   - resident takes 256 captures and 256 encodes, about 5.1 s. Its first page ends at its 5 s deadline, so it is
     2 pages, where every other run is 1.
2. **Side B, busy:**
   - archived takes about 16 capture steps (256 tablets at 17 a step) and about 0.2 s: the steps' 0.16 s plus its
     reads, about 12 times faster, the ranges disjoint. **So rule 1 is expected to hold.**
   - resident takes about 16 captures and the same 256 encodes, about 2.7 s, about 1.9 times faster, and 1 page.
3. **The idle runs move little.** Resident and archived scans take about 20 and 50 ms on side A. Side B is expected
   within side A's ranges or a few percent faster. It spends the same messages a tablet and fewer second-inbox
   steps, which an idle loop took at once anyway. **Rule 2 is expected to hold.**
4. **Every run hands out every row once**, as the harness asserts. Archive reads (256 archived, 0 resident) and
   encode steps (256 resident, 0 archived) are the same on both sides.
5. **Side B's capture step holds its loop longer:**
   - about 17 small captures, a few µs each, so some 30 to 55 µs against side A's few µs;
   - none past 100 µs on its own cpu, since no tablet starts after 50 µs and a one-row tablet's capture is a few
     µs. A rare one past 100 µs by the wall is possible on a preemption.
6. **The busy foreground's p99 is the uncertain clause:**
   - **resident:** within side A's range. Encode steps, as small as before, are still most of the scan's steps.
   - **archived:** side B runs the same scan in a twelfth of the time, so its run steps and its tablets' reads are
     denser beside the gets. Each of its 16 steps holds up to the four gets in flight for up to 50 µs, about 64
     gets in a run of about 2,800, past its 99th percentile's 28.
   - **So the archived foreground's p99 may rise by some tens of µs**, about 5 to 10%. If it does, rule 3 fails
     and the result goes to the user.
7. **Side B's figures add up:** tablets taken ahead equal those read plus those dropped. On a whole-table scan
   that reads to its end, few or none are dropped.
