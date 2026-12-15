# O208's A/B: a device's scan byte ceiling by what the kernel says of its disk

Written 2026-12-14, before any round, on the build both sides run.

[O208](../../../docs/src/appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device)
was filed by [O187](../../../docs/src/future-work/scans/batch-by-reach.md): once europa read each scan's tail, it read
every scan of Big at its byte ceiling (`scans.ceiling`, 100 MiB a second, one figure for every device). The Zen1
members' 970 EVOs are held well under it by their share of busy time ([F128](../../../docs/src/features/device-time-pace.md),
75 ms a second), and a disk far under it, so the ceiling binds one device on the lab: europa's Optane.

## What O187's captures already say

Read from every member's own figures every 2 s (`../shoal-benchmarks/shoal-spike-scan/results/o187/cluster`,
[`cluster-report.md`](../o187/cluster-report.md) and [`pace.md`](../o187/pace.md)), O187's side B, the tree this
A/B's side A runs but for O187's figures:

| Figure, europa | Big alone | Beside the cell |
| --- | --- | --- |
| Paced MiB a second while it reads | 99.0 [98.6, 99.5] | 95.7 [93.6, 97.9] |
| Its device's busy ms a MiB | 0.637 to 0.642 | 0.650 to 0.656 |
| Cost ps a byte it learned | 585 to 677 | 584 to 606 |
| Reads a second, KiB a read | about 2,750 of 36.8 | about 510 of 37.1 |
| Its pages' takes that waited, a second | about 430, for about 12.9 ms | about 80, for about 12.9 ms |
| Its share of the pages | 0.716 | 0.869 |

So while it reads Big alone the Optane is busy about 63 ms of every second for its scans, against a share of 75: its
takes wait on the ceiling, not the share. At 0.64 ms a MiB the share alone is worth about 117 MiB a second, more if
its reads overlap further once more are in flight together. The Zen1 members read 20.7 to 20.9 MiB a second each at
3.6 ms a MiB, their share, a fifth of the ceiling. Big alone read 121,700 partitions a second over its arm, europa
about 87,000 of them; the whole scan of Big beside the cell took 31.2 s.

## The change

A device's scan byte ceiling follows what the kernel says of its disk, as a pool device's recovery ceiling already
does ([`DeviceSpec::recovery_rate`](code:shoal-proto/src/shared/devices.rs::DeviceSpec::recovery_rate), 256 MiB a solid state device, 64 MiB a rotational one): unless `scans.ceiling`
names one figure for every device, a solid state device's scans are held to its solid state default and a rotational
disk's to 100 MiB, today's. Decided with the user on 2026-12-14, against two other ways:
- **One default raised for every device.** A disk's ceiling would then bound nothing a disk can do when its learned
  cost is wrong.
- **A ceiling learned from the cost a byte.** The ceiling is the bound F128 keeps "whatever the cost says": a cost
  learned wrongly low would lift the share and the ceiling together.

The probe tells a rotational disk from a solid state device and nothing finer, so the Optane and a 970 EVO take one
default. The 970 EVO's share holds it at about 21 to 32 MiB a second whatever the ceiling.

This A/B chooses the solid state default before it is built: every device on the lab is solid state, so a cluster
whose `scans.ceiling` is 256 MiB is what the change makes of it by default.

## The rule

Side B (`ceiling: 256MiB`) is taken, and 256 MiB becomes a solid state device's default, unless, against side A
(`ceiling: 100MiB`, today's default):

1. Big alone's partitions a second over its arm are lower, the ranges disjoint;
2. the whole scan of Big beside the cell is longer, the ranges disjoint;
3. the cell's read or insert p99 beside the scan is higher, the ranges disjoint.

If any clause fails, nothing is built: O208 is recorded as measured and not taken, with the clause that failed.

## How it runs

`m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`, `AB_A_SCANS="ceiling: 100MiB"`, `AB_B_SCANS="ceiling: 256MiB"` and
`AB_ORDER="A B B A A B B A"`, four rounds a side. Both sides are one worktree at this commit, node and driver built for
`znver1` with one codegen unit. Each round is a fresh `m23` cluster on the lab's three hosts, preloaded and restarted,
then Big's capture:
- the cell alone;
- Big and Keyword scanned alone;
- the cell beside a full scan of Big.

Every scan goes through client pages at the client's default of one stream a shard. Every scan setting but the
ceiling is the product's default, and the hosts run under `performance`. A side's ceiling is every member's: the
inventory's `scans:` is the cluster's, and a round's `scans.txt` and `inventory.yml` say which ran. The figures come
from `ab-report.py big` and `pace`.

## Predictions

1. **Europa reads Big alone at 108 to 140 MiB a second while it reads**, against about 99, the ranges disjoint, held
   by its share: its device busy 68 to 76 ms a second for its scans, against about 63.
2. **Europa's busy ms a MiB stays within 0.50 to 0.68** (about 0.64): more reads in flight together may overlap
   further and cost less, never more.
3. **Big alone reads 130,000 to 155,000 partitions a second over its arm**, against about 121,700, the ranges
   disjoint: europa about 1.1 to 1.4 times its 87,000, the Zen1 members unchanged.
4. **Europa's share of Big alone's pages rises to 0.74 to 0.80**, against about 0.72, and its streams take more
   tablets from the Zen1 members' lanes.
5. **The Zen1 members' paced MiB a second while they read stays within 5% of side A's** (about 20.8), and their
   busy ms a MiB with it: their share holds them on both sides, far under either ceiling.
6. **The whole scan of Big beside the cell takes 24 to 29 s**, against about 31, the ranges disjoint: europa reads
   about 0.87 of it, at its share beside the cell rather than its ceiling.
7. **The cell's read and insert p99 beside the scan overlap side A's.** The risk: the cell's reads mostly go to
   europa, which leads most groups, and its scans then keep the Optane busy at their whole share for a shorter scan.
   [X18](../../../docs/src/future-work/scans/table-reads-paced.md) saw the cell's read tail grow with the ceiling on the
   970 EVOs, before the share existed; on the Optane a share of 75 ms leaves it idle most of each second.
8. **The cell alone, Keyword alone and the node cpu a thousand partitions over Big alone's arm are unmoved**, within
   their ranges: nothing the ceiling touches runs in the first two, and the work a partition is the same.
