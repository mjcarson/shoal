# 488. A device's scan cost set too high held the reads that would unlearn it, all taken for wakes

## Symptom

On [M27's exit](../../future-work/scans/m27-exit-again.md) side cluster, the ordered read of every stream's whole rows
beside the cell read **250 rows a second** [168, 410] at `43f82639` ([Resolved #468](ordered-index-steps-by-their-cost.md#evidence)'s
run, 2026-12-11), and 260 [116, 336] at `8919b4d0` ([Resolved #487](ordered-index-steps-held-to-their-time.md)'s, 2026-12-21),
where M27's exit again (2026-11-28) read **891** [733, 1,060]. Alone, and alone after a restart, its rows a second did
not move.

Each round reads entries beside the cell, then whole rows beside it, with no restart between, so each node's device
begins the rows read with the cost a byte the entries read taught it, 150 to 260 ns. Traced through every round's rows
capture (`shoal-spike-scan/results/i488/costs.py`, the cost at twelve points from the read's request):

| Run | titan's cost, ns | hyperion's cost, ns | busy, ms a second of 75 |
| --- | --- | --- | --- |
| M27's exit again, r1 | 156, 22, 26, 39, 44, 24, 31, … 30 | 219, 25, 27, 27, 26, 32, … 29 | 47.9, 28.2 |
| #468 at `43f82639`, r1 | 250, 199, 166, 121, 114, 137, … 166 | 202, 202, 202, 202, 202, 204, 173, … 185 | 17.1, 7.5 |
| #487 at `8919b4d0`, r3 | 162, 166, 151, 123, 87, 87, 87, 87, 87, 87, 87, 91 | 320, 288, 257, 257, 201, … 209 | 4.4, 21.0 |

Before `e7a35dc1` every round relearned both devices down to 22 to 40 ns within the read's first minute. Since, a
cost held flat for minutes at a time, so no window was learned at all, and one device still at 160 ns held the whole
read: in #487's round 1 hyperion relearned 24 ns, titan kept 163, and the read made 248 rows a second.

## Cause

**[Resolved #467](scan-cost-taught-by-device-wakes.md)'s wake rule took the share's own spacing for sleep.** Since
`e7a35dc1` a scan read placed on a solid state device after its scans left it idle `WAKE_GAP` (50 ms) or longer,
with no foreground read in flight on it, is taken for one that may be waking it, and so is every read placed before it
ends. Such a read teaches the device nothing.

**A share that binds spaces its reads past the gap.** A take holds at most the share's burst, a tenth of its 75 ms a
second, so a chunk is 7.5 ms at the learned cost, and the share refills it in 100 ms. A read of whole rows larger than a
chunk waits for each of its chunks before it is issued. At 160 ns a byte a 32 KiB read is charged 5.2 ms, about 70 ms
of the share's refill, while the drive answers it in under one: the pace leaves the device idle between its reads far
longer than the gap.

**So the reads that would have unlearned the cost were the reads set aside.** #467 described the trap the other way
round: a cost learned too high from wakes held the reads that would unlearn it. Its rule closed that door and opened
this one: a cost learned too high from anything, here the read of entries before, held reads apart, every one of them
a wake, so no window ever filled. Beside the cell the 970 EVOs were never asleep: the cell's writes reach the same drive
every few milliseconds, and the rule sees no write ([#467](scan-cost-taught-by-device-wakes.md#invariants-to-uphold):
"nothing else a node does to the device is seen").

## Evidence

**Established by reproducing it**, in a unit test and on M27's side cluster.

- **A test** (`scans.rs`, written first and run against the unfixed tree): a device taught 200 ns a byte, then 256
  reads of 32 KiB placed 100 ms apart as the share places them, each answered in 0.8 ms (25 ns a byte):

  ```text
  test server::scans::tests::a_cost_learned_too_high_is_unlearned_by_reads_the_pace_spaces_apart ... FAILED
  thread 'server::scans::tests::a_cost_learned_too_high_is_unlearned_by_reads_the_pace_spaces_apart' (201360) panicked at shoal-core/src/server/scans.rs:1631:9:
  the device still costs 200000 ps a byte: every read the pace spaced apart was taken for a wake
  test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 945 filtered out; finished in 0.00s
  ```

- **The figure** (`ScanFigures::wake_reads`, committed alone at `8018a9cb`), on M27's side cluster, one quick round
  (`QUICK=1`, 2026-12-21):

  The rows read beside the cell read 422 rows a second. Cut into twelve windows of about 98 s
  ([`quick-windows.md`](../../../../shoal-spike-scan/results/i488/quick-windows.md)), every window in which a device's
  cost stood high had nearly every one of its reads taken for a wake, and every window at its low cost almost none:

  | Device, window | Cost at its end | Reads taken for wakes a second | Archive reads a second |
  | --- | ---: | ---: | ---: |
  | hyperion, from 0 s | 146 ns | 92.9 | 96.2 |
  | hyperion, from 98 s | 65 ns | 134.1 | 147.2 |
  | hyperion, from 294 s | 42 ns | 3.3 | 393.5 |
  | hyperion, from 785 s | 118 ns | 132.8 | 139.1 |
  | hyperion, from 1,079 s | 158 ns | 92.5 | 93.6 |
  | titan, from 196 s | 81 ns | 70.2 | 81.7 |
  | titan, from 490 s | 25 ns | 2.2 | 281.2 |

  Hyperion relearned 21 ns once enough of its reads came close together, then one slow window near 590 s raised it to
  119 ns, and from there the share spaced every read past the gap again and its cost held to the read's end. Titan's
  reads fell from 281 to 33 a second with it, its own cost unmoved at 26 ns: the ordered read hands out in order, so the
  slowest member paces every member.

## The fix

**A wake is judged by its time** (`scans.rs`: `AWAKE_RISE`, `Placement`, `TablePace::place`, `end_place`, `learn`).

1. **A read placed past the gap opens a wake** (`Placement::Opens`), as #467 placed it, and every read placed before
   one of the wake's reads ends waits for the same wake (`Placement::Beside`).
2. **The read that opened it judges it as it ends.** The device answered awake if that read took no more than
   `AWAKE_RISE` (twice) what its bytes were learned to cost. With no cost learned, it is judged asleep, as #467 had it,
   so the first window after a restart is never a wake's.
3. **A wake judged awake teaches as awake reads do.** The busy time while only its reads were in flight, the bytes of
   its reads that ended before the opening read, and its reads still in flight join the window. A wake judged asleep
   teaches nothing, as before: neither its time nor its bytes.
4. **A node's figures count both** (`ScanFigures::wake_reads` and `wake_reads_taught`), every device's.

Twice its cost, and not its cost: a wake judged by its cost alone would teach only the reads faster than the cost,
and over windows of sparse reads would walk it down to the fastest. Twice still sets aside every wake the 970 EVO was
seen to make: from its deepest state a 4 KiB read takes 140 times its awake time, and from a shallower one about three
times.

**Measured** on M27's exit side cluster, four rounds (2026-12-21, `m27-exit-lab.sh` at `28aff692`, every host's tmdb
node, timers and governor held, each host verified identical to its snapshot after;
[`side-report.md`](../../../../shoal-spike-scan/results/i488/side-report.md),
[`costs.md`](../../../../shoal-spike-scan/results/i488/costs.md)). A figure is the median of the rounds with their range:

| Figure | M27's exit again | Before (I487's side cluster, `8919b4d0`) | The fix (`28aff692`) |
| --- | ---: | ---: | ---: |
| whole rows a second beside the cell | 891 [733, 1,060] | 260 [116, 336] | **807 [672, 841]** |
| entries a second beside the cell | 18,300 [16,400, 18,700] | 16,600 [12,200, 18,200] | 14,300 [13,700, 15,900] |
| the cell's read p99 beside whole rows, during over before | 1.19 [1.11, 1.26] | 1.16 [1.08, 1.22] | 1.18 [1.04, 1.24] |
| the cell's insert p99 beside whole rows, during over before | 1.03 [1.01, 1.07] | 1.04 [1.01, 1.58] | 1.06 [1.02, 1.09] |
| whole rows a second alone | 4,760 [3,970, 6,110] | 5,030 [4,260, 5,670] | 5,950 [4,590, 6,130] |
| whole rows a second alone after a restart | 3,510 [2,990, 4,560] | 4,830 [4,280, 6,190] | 4,320 [3,950, 4,680] |

- **Every round's rows read relearned its devices' cost within its first window** of about 100 s, titan's and
  hyperion's from 151 to 300 ns a byte to 23 to 35, as M27's exit again did, and their scans were busy 30 to 46 ms a
  second where 4 to 23 had been. A round's reads taken for wakes were 5 to 34 a second, 36 to 51% of them taught.
- **The criterion is met by the median**, 807 within 733 to 1,060; round 1, at 672, is under it. From 900 s of that
  round nearly every one of hyperion's reads was taken for a wake (134.7 a second of 137), 75.4 of them taught, and its
  cost rose from 34 to 107 ns for about five minutes before falling to 36. Why it rose is not known; that about half the
  wakes' reads are still set aside is item 500 (*Still open*).
- **The read of entries beside the cell** read 14,300 where I487's run read 16,600, their ranges overlapping, so not a
  result. Its reads are its index's map reads, of which 1 to 3 a second were taken for wakes; its cost stayed its own,
  150 to 300 ns, as in both runs before.
- **The cell beside whole rows** is as it was beside M27's exit again's faster read: its read clause of W7 unmet in
  each of the three runs, its insert clause met.
- **M27's check 13** (alone within 0.80 to 1.25 of after a restart) reads no, as it would have at M27's exit again
  (4,760 against 3,510): whole rows alone, which follows the rows read beside the cell and keeps its cost, now reads
  5,950.

## Alternatives rejected

- **A read a take held for the share teaches** (item 488's own sketch): the device was idle only because the pace
  held it. #467 built and rejected it: an SSD paced far enough apart really sleeps, and every one of its reads would
  teach a wake again.
- **The node's writes keep a device awake**: the WAL's and the merges' writes would stamp their device's pace, and a
  scan read within the gap of one would teach. It ends this item only beside a writer; a scan alone keeps the trap,
  and it puts a clock read on every write a device takes.
- **A wake judged by its cost, a factor of one**: it never raises the cost, but over sparse reads it teaches only the
  faster of them, a ratchet down.
- **The gap measured from the pace's own spacing**, so a read the share spaced is no wake: the same flaw as the first.

## Invariants to uphold

- **A wake that answered slower than `AWAKE_RISE` times its cost teaches nothing**: not the opening read's time, not
  the bytes of any read placed beside it. It is still charged, placed and counted busy.
- **No wake is judged awake while no cost is learned.**
- **A wake is judged by the read that opened it**, never by the first of its reads to end, which may have been placed
  just before the drive woke.
- **One wake at a time**: a wake opens only with no scan read in flight on its device, so every waking read in flight
  is the open wake's, and its verdict is theirs.
- [Resolved #467](scan-cost-taught-by-device-wakes.md)'s other invariants hold: a rotational disk's every read
  teaches, and idle is still the scans' and the foreground's in flight.

## Still open

- **A wake is still told by a gap first.** Only a wake judged asleep is lost now, but a drive whose wake costs less
  than its read awake, on a read of a mebibyte or more, is judged awake and teaches up to twice its cost.
- **A wake's opening read is judged by its own bytes alone**, though every read placed beside it is in flight on the
  same device, and a drive serves them in any order: an opener answered after its siblings is judged asleep though the
  device was awake. About half the reads M27's side cluster took for wakes were taught at the fix
  ([item 500](../known-issues.md#500-a-wakes-opening-scan-read-is-judged-by-its-own-bytes-alone-though-the-reads-placed-beside-it-share-its-device)).
- **One round of four read under M27's exit again's range** (672 rows a second), hyperion's cost rising to 107 ns for
  five minutes of it; not explained.
- **A learned cost still outlives the scans that taught it** ([#449](scan-cost-taught-by-device-bytes.md#still-open)),
  and an entries read's cost still begins the rows read's; it now falls within the read's first minute again.
- **Device figures a device at a time**, as [#467](scan-cost-taught-by-device-wakes.md#still-open) left it: a node's
  wake counts are every device's summed.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_cost_learned_too_high_is_unlearned_by_reads_the_pace_spaces_apart` (`scans.rs`) | A device taught 200 ns a byte still costs 200 ns after eight mebibytes of reads answered at 25, every one taken for a wake |
| `a_wake_answered_awake_teaches_the_reads_beside_it` (`scans.rs`) | Does not build; its rule: a wake whose opening read answered within twice its cost teaches its time, a read beside it that ended first and one still in flight |
| `a_wake_answered_slower_than_its_cost_teaches_nothing` (`scans.rs`) | Does not build; it holds #467's rule where it must hold: a 14 ms wake of a 4 KiB read and the read beside it teach nothing with a cost learned |
| `a_wake_holds_the_reads_placed_during_it_and_no_more` (`scans.rs`, #467's, moved to `Placement`) | Does not build |
| `a_nodes_scan_figures_are_its_shards_summed` (`stats.rs`) | Does not build: a node's wake reads and those taught are the later shard's |

## Related

- [Resolved #467](scan-cost-taught-by-device-wakes.md), the wake rule this bounds, and [F128](../../features/device-time-pace.md),
  a device's share and its learned cost.
- [Resolved #449](scan-cost-taught-by-device-bytes.md), what a read teaches its device.
- [M27's exit again](../../future-work/scans/m27-exit-again.md), whose figures this restores, and
  [Resolved #468](ordered-index-steps-by-their-cost.md) and [#487](ordered-index-steps-held-to-their-time.md), whose side
  clusters found it.
- [Item 500](../known-issues.md#500-a-wakes-opening-scan-read-is-judged-by-its-own-bytes-alone-though-the-reads-placed-beside-it-share-its-device),
  what it leaves: a wake's opening read judged by its own bytes alone.
- The record: [shoal-spike-scan/results/i488](../../../../shoal-spike-scan/results/i488/README.md).
