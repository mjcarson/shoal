# O213's A/B: a cluster scan's tablets dealt to lanes in runs

Written 2026-12-17, before any round, at the commit after side B's build.

[O213](../../../docs/src/appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records)
was filed by [O191](../o191/README.md)'s lab A/B. O191's reading on lifted the Zen1 hosts' archived entries a read
from 3.10 to 3.75, but not their device bytes an entry: 1,049 against 1,040, the ranges overlapping. Since
[O209](../../../docs/src/future-work/scans/batch-near-in-key.md) (2026-12-15) a stream sweeps its own lane in key
order. The deal itself still hands out tablets one at a time in a drawn order.

## What the latest captures say

**Inline listed alone,** from O191's side B (`../shoal-benchmarks/shoal-spike-scan/results/o191/lab`,
[`lab-report.md`](../o191/lab-report.md)). That tree predates O209's sweep, so this A/B's side A is measured again,
not taken from it.

| Figure, Inline listed alone | O191's side B |
| --- | --- |
| Zen1 hosts' device bytes an entry | 1,049 [1,029, 1,102] |
| Zen1 hosts' map bytes an entry | 204 [201, 212] |
| Zen1 hosts' record bytes an archived entry | 870 [834, 905] |
| Zen1 hosts' archived entries a read | 3.75 [3.74, 3.79] |
| Zen1 hosts' kept share of the archived | 0.178 [0.173, 0.183] |
| europa's device bytes an entry | 692 [688, 696] |
| europa's archived entries a read | 4.11 [4.09, 4.13] |
| Entries a second | 45,600 [45,469, 46,017] |

In process, where a page reads all its shard's tablets in order, the same listing read 347 device bytes an entry.
The Zen1 hosts read three times that.

**Big beside the cell,** from O209's side B (`../shoal-benchmarks/shoal-spike-scan/results/o209/cluster`,
[`cluster-report.md`](../o209/cluster-report.md)), which is this A/B's side A:
- the whole scan took 31.7 s [30.7, 32.4];
- the cell's read p99 was 2.90 ms and its insert p99 32.2;
- europa answered 0.93 of the pages and the Zen1 members 0.034 each;
- every member's dry seconds a minute were 0 to 1.9.

With Big alone:
- europa answered 0.74 of the pages and took 4,392 tablets from other lanes;
- the Zen1 members read 37,940 partitions a second and had no dry seconds;
- their records read on and kept were 131.6 a 1,000 partitions, and their data reads 37.1.

## Why the bytes did not fall

Placement puts tablet `t` on shard `(t/3) % slots` of each member. So a slot's key order is made of threes,
`3q, 3q+1, 3q+2`, and each tablet of a three is in a group with another leader. Under followers a member is never
dealt a tablet it leads. Dealt one at a time, a Zen1 member's lane holds about a third of each of its slots' tablets,
scattered.

In each merge job, a slot's tablets' fields records lie in key order, a few hundred bytes a tablet. A page's walk
grows its runs through gaps of up to 4 KiB and reads on into its page's later tablets. So it reads across the two or
so tablets of other members that lie between its own, on each step. Their pages read those again on their own
devices. A Zen1 host reads about three tablets' records for each of its own, which is the three times above.

## The change

**Commit `2ca8b347` (side B):**
- The scan deals its tablets in runs of up to 64 of a slot's tablets ([`scan_lanes::deal_runs`](code:shoal-proto/src/shared/scan_lanes.rs::deal_runs), [`RUN`](code:shoal-client/src/client/scans/cluster.rs::RUN)).
- Each run starts at the next tablet of the drawn order not dealt yet, and goes to the eligible member dealt the
  fewest so far.
- It then follows that member's next tablets on the same slot. It passes over a tablet the member leads, and ends at
  one already dealt.
- A run ends early once its member is a run ahead of the member dealt the fewest, so the lanes stay even.
- Steals, the batch's size and O209's sweep are unchanged.

**Side A** is `05ae8ed3`, the commit before.

On a frame shaped as the lab's, the share of a five-shard member's lane tablets whose slot's next tablet is in its lane
too rises:

| Deal | Share |
| --- | --- |
| A tablet at a time | 0.352 |
| In runs | 0.62 to 0.67 |

The lanes stay within 26 tablets of each other ([`a_members_lane_holds_runs_of_its_slots_tablets_in_key_order`](code:shoal-client/src/client/scans/cluster/tests.rs::a_members_lane_holds_runs_of_its_slots_tablets_in_key_order), eight
scans). The six-shard member at lead weight two, europa's shape, goes from 0.336 to 0.393: it leads about half its
groups, so a run passes over every other tablet.

A simulation of the lab's placement (20 seeds, leaders drawn by lead weight) counted the other members' tablets a run
reads across for each tablet of its own, where a run bridges gaps of up to four tablets. For a Zen1 host it fell from
1.06 to 0.43. Bridging up to eight, it fell from 1.68 to 0.74.

## How it runs

Both sides are built once, with znver1 and one codegen unit, as the whole of `shoal-spike-scan`, in worktrees at
`target/lab/o213/wt-a` and `wt-b`. Both legs run those same programs, one after the other. The change is the
client's, so each capture is driven by its own side's admin program. The nodes of both sides are the same code.

1. **Inline alone:** `o213-lab.sh` (M26's cluster, O191's harness with each arm driven by its own side). There are
   four rounds, ABBA, and each lists Inline whole for 120 s after a restart. The report is `o213-report.py`.
2. **Big beside the cell:** `m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`, `AB_ORDER="A B B A A B B A"` and `AB_A`/`AB_B` at
   the same worktrees. The reports are `ab-report.py big` and `pace`, and `../o209/readon.py` gives the records read
   on.

A `QUICK=1` pass of each runs first, under its own LAB. The hosts run under `performance`, and every scan setting is
the product's default.

## The rule

Side B is taken only if, against side A:

1. on Inline alone, the Zen1 hosts' device bytes an entry are lower, the ranges disjoint;

and none of these holds, each by disjoint ranges:

2. Inline alone's entries a second are lower;
3. Big alone's partitions a second over its arm are lower;
4. the whole scan of Big beside the cell is longer;
5. the cell's read or insert p99 beside the scan is higher;
6. any member's dry seconds a minute, Big alone or beside the cell, are higher (O187's tail).

If any clause fails, the change is reverted, and O213 is recorded as measured and not taken, naming the clause that
failed.

## Predictions

**Inline alone:**
1. **The Zen1 hosts' device bytes an entry fall to 0.55 to 0.85 of side A's**, the ranges disjoint. The records fall
   most: their record bytes an archived entry fall to 0.45 to 0.8 of side A's.
2. **Their map bytes an entry stay within 0.85 to 1.1 of side A's.** A map's read ahead runs through a page's
   tablets, and its pages hold every tablet of a slot, whoever reads them.
3. **Their archived entries a read rise 1.2 to 2 times, and their kept share of the archived rises.** More of a run's
   reading on falls on the page's own tablets.
4. **europa's device bytes an entry move by under 10%**, whichever way: its runs pass over half its slot's tablets.
5. **Entries a second rise by 0 to 12%**, the ranges overlapping or apart. Fewer bytes a read let the Zen1 drives
   list faster, but europa's share bounds what the whole listing gains.
6. **Side A's Zen1 device bytes an entry come in under O191's side B's 1,049**, at 800 to 1,050, since O209's sweep
   took a stream's tablets together within its lane.

**Big beside the cell:**

7. **The Zen1 members' records read on and kept a 1,000 partitions rise to 1.2 to 2 times side A's**, the ranges
   disjoint. Their data reads a 1,000 partitions fall to 0.85 to 0.98 of side A's.
8. **The Zen1 members' partitions a second over Big alone rise by 0 to 5%.** Big's partitions are kibibytes, far
   past a gap a run grows through, so the bytes change less than a listing's.
9. **Big alone's pages a million partitions, europa's share and the tablets europa takes from another lane stay
   within 5% of side A's.** The lanes stay even, and steals are unchanged.
10. **Every clause of the rule's 2 to 6 holds**: the whole scan beside the cell, the cell's p99s, every member's dry
    seconds and Keyword alone all overlap side A's or improve.
