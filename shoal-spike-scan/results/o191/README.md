# O191 and O211: a scan page reads on into its next tablets' records and keeps them

## What was measured

[O191](../../../docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)
and [O211](../../../docs/src/appendix/optimizations.md#o211-a-walk-of-archived-one-row-partitions-reads-a-run-a-merge-job-a-tablet-at-a-time)
are one shape. A merge job writes a shard's partitions in key order, whole records and then fields records, so in each
job a tablet's few records are followed at once by the shard's next tablets'; and a scan page walks its tablets one at
a time, each walk's waves planned from a view of its own tablet, so a walk read one short run a job. Decided with the
user on 2026-12-06: **read on and keep**. A run a wave makes already reads on through the page's next tablets' records
lying right after it, adding no read, and the page keeps those verified records for its later walks, which take one
only where their own view names that very place. The design, its invariants and its tests are on F125's and F141's
pages ([reading on](../../../docs/src/features/page-reads-in-runs.md#reading-on-into-the-pages-next-tablets-o191),
[what a page keeps](../../../docs/src/features/scan-pages-over-tablets.md#what-a-page-keeps-for-its-later-walks-o191)).

The steps, in order:

1. **The harness, side A**, committed alone (`32b236ac`): `what_a_scattered_listing_reads` in `shoal/tests/listings.rs`
   lays a bucket out as M26's exit found the lab's. Its quick pass on side A reproduced the lab's layout (below).
2. **[The predictions](predictions.md)**, written before any run of side B.
3. **O191's and O211's acceptance** put on their reef nodes before the code.
4. **The change** (`e594b16f`), with its tests and the docs swept.
5. **In process on europa**: both harnesses, one release binary each, reading on held and on alternating inside it
   (`faults::hold_read_on`), so both sides are one build.
6. **On the lab**: M26's exit's harness, `Inline` listed alone, an A/B of two builds (`../o191-lab.sh`).

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o191/`: `inproc/` (`listing.txt`, `merge.txt`, the
builds' logs and `summary.txt`), `lab/` (the slimmed captures and the hosts' changes), and `workspace/` (the change's
workspace run and its reruns).

## In process on europa

`inproc.sh`, run 2026-12-06 at `e594b16f` (the harness's A/B switch in `scan_cpu.rs` not yet committed): europa's tmdb
node stopped and started again after, `reef.service` untouched, cpu 8's governor `powersave` as left, one shard kept off
physical cores 0 to 7 and the client on cpus 12 to 14, the data on the Optane's XFS wiped before each harness. The
tables are `inproc-report.py`'s over the raw runs.

### The listing (O191)

`what_a_scattered_listing_reads`: one shard, 256 tablets of 64 inline objects each (16,384), put a round of every tablet
at a time into an intent log sized so each merge job holds about three rows of every tablet, every row archived by two
restarts and none resident. The map read into the scans' cache by a first listing, then four listings a side, held and
on alternating and the first of each pair alternating too.

The layout, read off the map on disk: 22 merge jobs, 2.9 rows of a tablet a job, a tablet's rows in 21.9 jobs, at both
sizes. Medians of four listings a side, their ranges in brackets:

| Inline | Figure | Held | On | On / held | Disjoint |
| ---: | --- | ---: | ---: | ---: | --- |
| 16 KiB | archived entries a device read | 2.832 [2.832, 2.832] | 43.92 [43.92, 43.92] | 15.5 | yes |
| 16 KiB | device bytes an entry | 511.2 [511.2, 511.2] | 347.2 [347.2, 347.2] | 0.679 | yes |
| 16 KiB | entries a second | 37,491 [36,426, 38,018] | 188,387 [174,701, 206,433] | 5.03 | yes |
| 16 KiB | kept share of the archived | 0 | 0.950 | | yes |
| 1 KiB | archived entries a device read | 2.832 [2.832, 2.832] | 43.92 [43.92, 43.92] | 15.5 | yes |
| 1 KiB | device bytes an entry | 511.2 [511.2, 511.2] | 347.2 [347.2, 347.2] | 0.679 | yes |
| 1 KiB | entries a second | 37,729 [36,561, 38,151] | 191,176 [174,880, 205,267] | 5.07 | yes |
| 1 KiB | kept share of the archived | 0 | 0.950 | | yes |

- **Every object was listed once** in every listing, both ways, at both sizes; every walk and page the same each way
  (270 walks in 17 pages).
- **A page's first walk read its 22 runs and read on through the page's later tablets**: 15,557 of the 16,384 entries
  came from records an earlier walk of their page kept, and the walks of those tablets read nothing.
- **The fields record is the same few hundred bytes at either size**, so the two sizes read alike.
- **Device bytes an entry are the records' own now**: 347 against the fields record's 320-odd, a block's share of a
  read spread over 44 entries, where held each read of about three records paid a 512-byte block's start and end.
- **Entries a second rose five times**, where at least 10% was predicted: held, a listing paid a device read for every
  2.8 entries, so it was its reads' latency more than its merge.

### A scan's merge (O211)

`what_a_merge_costs` (`shoal/tests/scan_cpu.rs`) with `SHOAL_O191_AB`: O189's tables, unsorted items one a partition,
64 B and a kibibyte at 200,000 rows (about 49 a tablet's walk) and a kibibyte at 50,000 (about 12), each on a node of
one shard on mimalloc, resident and then archived by O175's sequence; every way eight times, held and on alternating.
In rows, medians of four runs a side ([every way and figure](inproc-report.md)):

| Items | Rows | Figure | Held | On | On / held | Disjoint |
| ---: | ---: | --- | ---: | ---: | ---: | --- |
| 1 KiB | 200,000 | archive reads a walk | 18.99 | 1.802 | 0.095 | yes |
| 1 KiB | 200,000 | shard cpu ns a row | 4,939 [4,890, 6,918] | 2,415 [2,371, 2,503] | 0.489 | yes |
| 1 KiB | 200,000 | shard kernel ns a row | 2,575 [2,350, 3,100] | 675 [600, 800] | 0.262 | yes |
| 1 KiB | 200,000 | wall s | 7.76 [7.67, 9.63] | 2.40 [2.36, 2.43] | 0.309 | yes |
| 1 KiB | 50,000 | archive reads a walk | 5.075 | 0.184 | 0.036 | yes |
| 1 KiB | 50,000 | shard cpu ns a row | 6,778 [6,752, 6,810] | 2,769 [2,729, 2,796] | 0.409 | yes |
| 1 KiB | 50,000 | wall s | 2.27 [2.21, 2.32] | 0.531 [0.515, 0.547] | 0.234 | yes |
| 64 B | 200,000 | archive reads a walk | 3.978 | 0.264 | 0.066 | yes |
| 64 B | 200,000 | shard cpu ns a row | 1,932 [1,928, 1,933] | 1,218 [1,217, 1,230] | 0.631 | yes |
| 64 B | 200,000 | wall s | 2.12 [2.12, 2.16] | 0.506 [0.486, 0.526] | 0.238 | yes |

- **Every scan kept every row it should**, each way, both sides.
- **The kibibyte table read a tenth as many times and its shard spent half its cpu a row**, nearly all of it the
  kernel's: 2,575 ns a row held, 675 on. Each walk's first read reads on through the page's next tablets as far as its
  rows, its bytes, its device's second and a quarter of the scan budget allow, and 184,717 of the 200,000 partitions
  were kept records. The figures were O189's on the same harness: 19 reads a walk and 5,012 ns a row.
- **Every way moved alike**, in rows, filtered, projected and summed; the 50,000-row table most (a fortieth of the
  reads), since its tablets are smaller, so a walk reads on through more of them.
- **The resident legs did not move**: every way within 0.985 and 1.006 of held, their ranges overlapping.
- **Copies cost less than the reads they replaced.** A run grown past twice its own records' bytes copies them out,
  a copy of each kibibyte record a scan did not make before, but the shard's user time a row fell too, from 2,350 to
  3,800 ns a row held (median about 2,450) to 1,600 to 1,800 on, at 1 KiB and 200,000 rows: fewer reads to submit,
  complete and wake for.

## On the lab

`../o191-lab.sh` (2026-12-07, 00:00 to 00:36 UTC), M26's exit's harness as an A/B of two builds:

- **The builds**: side A at the harness's commit `32b236ac` (node `1f8958a9…`), side B at the change's `e594b16f`
  (`433c9b31…`), each a worktree under `target/lab/o191` built for znver1 into its own target dir, one after the other.
  Every capture was driven by side B's admin program, so the client was one build both ways.
- **The cluster**: M26's side cluster `m26` on the lab's three hosts, M23's cores, a factor of three, 6 GiB a node,
  every scan setting its default; `Inline` bound to a pool of three copies holding objects up to 16 KiB inline.
- **The rounds**: four, each on a cluster bootstrapped fresh: the bucket's 262,144 objects of 16 KiB put, every node
  restarted and settled, then each side's arm ABBA by round (A B, B A, A B, B A). Before each arm the cluster was put
  onto that side's node program by `upgrade --force`, which restarts every node whether or not its program changed, and
  settled; then `Inline` was listed whole back to back for 120 s, nothing beside it. So both sides listed one load in
  turn, each after a restart of every node.
- **The hosts**: the tmdb node stopped on each, the maintenance timers held and the governors at `performance`, all put
  back after; every host identical to its snapshot after the rounds (`verify`).
- **A quick pass** first, one round at a tenth of the bucket and 20 s arms, ran every step and the report
  ([lab-quick-report.md](lab-quick-report.md)): side B kept 24% of the Zen1 hosts' archived entries and listed 27%
  faster, the sparser bucket leaving fewer records between a page's tablets than the whole one does.

Medians over the four rounds, the range beside each ([lab-report.md](lab-report.md), from `o191-report.py` over the
slimmed captures):

| Figure | Side A | Side B | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| entries a second | 41,092 [40,837, 41,387] | 45,600 [45,469, 46,017] | 1.110 | yes |
| whole listings in 120 s | 18 [18, 18] | 20 [20, 21] | 1.111 | yes |
| Zen1 hosts' archived entries a read | 3.10 [3.10, 3.11] | 3.75 [3.74, 3.79] | 1.210 | yes |
| Zen1 hosts' device bytes an entry | 1,040 [1,009, 1,103] | 1,049 [1,029, 1,102] | 1.009 | no |
| Zen1 hosts' map bytes an entry | 206 [199, 211] | 204 [201, 212] | 0.988 | no |
| Zen1 hosts' record bytes an archived entry | 862 [817, 910] | 870 [834, 905] | 1.010 | no |
| Zen1 hosts' kept share of the archived | 0 | 0.178 [0.173, 0.183] | | yes |
| europa's archived entries a read | 3.65 [3.64, 3.65] | 4.11 [4.09, 4.13] | 1.125 | yes |
| europa's device bytes an entry | 665 [661, 673] | 692 [688, 696] | 1.040 | yes |
| europa's record bytes an archived entry | 542 [532, 549] | 563 [555, 570] | 1.039 | yes |
| europa's kept share of the archived | 0 | 0.113 [0.111, 0.119] | | yes |

- **Every whole listing listed every object once**, both sides, every round: 18 to 21 whole listings an arm, about 760
  entries a page.
- **Side B listed 11% more entries a second**, its range apart from side A's.
- **Its walks read 21% more archived entries a read on the Zen1 hosts and 13% more on europa**, the records read on all
  but kept: about 700,000 records read on an arm, 99% of them taken by a later walk of their page and about 1% let go
  unused, 13% of every archived entry on the cluster.
- **Device bytes an entry did not fall on the Zen1 hosts** (1,049 against 1,040, the ranges overlapping), and rose 4% on
  europa. A cluster's client deals a page's tablets in an order drawn from its scan's id, so a page's next tablet lies
  past several of its shard's tablets that other pages read; a run grown through a gap of up to 4 KiB reads those
  records too, and they are read again by their own pages. What reading on saves here is reads, not bytes.
- **Side A's figures are not M26's exit's**: 41,092 entries a second against 26,463 and 1,040 Zen1 device bytes an
  entry against 1,268, on a cluster holding `Inline` alone (no cell, no `Striped`), loaded in about two minutes.

## The predictions, judged

Against [predictions.md](predictions.md), written before any run of side B:

| | Prediction | Measured | Met |
| --- | --- | --- | --- |
| 1 | Every object listed once in process, both ways | Every listing | Yes |
| 2 | In process, archived entries a read from about 2.8 to at least 20, median about 30 | 2.832 to 43.92 | Yes, past it |
| 3 | Kept records about nine in ten of the archived | 0.950 | Yes |
| 4 | Device bytes an entry from about 511 to 340 to 420 | 511 to 347 | Yes |
| 5 | Entries a second up by at least 10% | 5.0 times | Yes, past it |
| 6 | Walks and pages the same each way | 270 and 17 both ways | Yes |
| 7 | The kibibyte leg's reads a walk under half, from about 19 to 5 or fewer | 18.99 to 1.80 | Yes |
| 8 | Its shard 15% to 35% less cpu a row | 51% less (4,939 to 2,415) | No, past it |
| 9 | The 64 B leg moves less than the kibibyte one | 37% against 51% less cpu a row | Yes |
| 10 | The resident legs do not move | Every way within 0.985 and 1.006, ranges overlapping | Yes |
| 11 | On the lab almost nothing moves: device bytes and entries a second within 5%, entries a read at most 3.3 | Device bytes within 1% on the Zen1 hosts; entries a second +11%; entries a read 3.10 to 3.75 | Half: the bytes did not move, the rate and the reads did |
| 12 | On the lab every whole listing lists every object once | Every one | Yes |

Prediction 11 read a page's next tablet as lying past a run's gap almost always. A shard's next tablets each hold a
few hundred bytes of fields records a job, so a run of 4 KiB reaches across several of them to the page's own next
tablet more often than one run in seventeen: 18% of the Zen1 hosts' archived entries were kept.

O191's fifth acceptance criterion, fewer device bytes an entry on the Zen1 hosts and more entries a second, each with
the sides' ranges apart, is **half met**: the entries a second are, the device bytes are not.
