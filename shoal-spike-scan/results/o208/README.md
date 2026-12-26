# O208: a device's scan byte ceiling by what the kernel says of its disk

[O208](../../../docs/src/appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device)
was filed by [O187](../../../docs/src/future-work/scans/batch-by-reach.md): once europa read each scan's tail, its
Optane read every scan of Big at the one byte ceiling every device had, 100 MiB a second, while the Zen1 members' 970
EVOs were held by their share of busy time far under it.

The decision rule and the predictions were written before any round: [predictions.md](predictions.md). The form was
decided with the user (2026-12-14): a ceiling by what the kernel says of the device's disk, as a pool device's
recovery ceiling is, a named `scans.ceiling` still every device's. The data is in
`../shoal-benchmarks/shoal-spike-scan/results/o208/cluster/`.

## The A/B

`m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`, A B B A A B B A, four rounds a side, 2026-12-14, 21:51 to 23:49 UTC:
- **one build for both sides**, 69e70d88, node and driver built for `znver1` as one codegen unit;
- **side A** every member's `scans.ceiling` at 100 MiB, today's default; **side B** at 256 MiB, what the change makes
  of every solid state device by default (`AB_A_SCANS`, `AB_B_SCANS`, new in `m23-lab.sh` for it);
- every round a fresh `m23` cluster on the lab's three hosts, preloaded, restarted, then Big's capture: the cell
  alone, Big and Keyword scanned alone, the cell beside a full scan of Big;
- every scan through client pages at one stream a shard, every other scan setting the product's default, the hosts
  under `performance`.

Every host was identical to its snapshot after, its tmdb node running again, and reef's unit on europa never
stopped. The figures come from `ab-report.py big` ([cluster-report.md](cluster-report.md)) and `pace`
([pace.md](pace.md)), which since this run names each round's side and each member's busy ms a second.

| Figure | 100 MiB (A) | 256 MiB (B) | B/A | Ranges |
| --- | --- | --- | --- | --- |
| Big alone, partitions a second over its arm | 118,600 [118,500, 119,000] | 134,100 [133,500, 134,500] | 1.130 | disjoint |
| Big alone, MiB a second over its measured minute | 116.4 [116.3, 117.0] | 131.9 [131.4, 132.7] | 1.133 | disjoint |
| The whole scan of Big beside the cell, s | 28.05 [27.8, 28.3] | 25.8 [25.6, 25.9] | 0.920 | disjoint |
| The cell's read p99 beside the scan, ms | 1.60 [1.57, 1.80] | 1.66 [1.59, 1.72] | 1.033 | overlapping |
| The cell's insert p99 beside the scan, ms | 17.5 [17.3, 17.8] | 17.6 [17.5, 17.8] | 1.006 | overlapping |
| Europa's scans' busy ms a second over Big alone's arm | 62.8 to 63.3 | 73.8 to 74.3 | 1.17 | disjoint |
| Europa's paced MiB a second while it reads, Big alone | 99.2 [98.9, 133.6] | 117.1 [116.3, 117.5] | 1.180 | overlapping (r8) |
| Europa's paced MiB a second while it reads, beside the cell | 92.0 [86.9, 98.3] | 110.2 [109.1, 111.3] | 1.197 | disjoint |
| Europa's busy ms a MiB, Big alone | 0.637 to 0.639 | 0.631 to 0.637 | 0.99 | overlapping |
| Europa's share of Big alone's pages | 0.708 [0.708, 0.710] | 0.746 [0.744, 0.747] | 1.053 | disjoint |
| Tablets europa took from another lane, Big alone's minute | 3,142 [3,115, 3,247] | 4,822 [4,720, 4,874] | 1.535 | disjoint |
| The Zen1 members' partitions a second, Big alone | 34,970 [34,850, 35,050] | 34,850 [34,800, 34,940] | 0.997 | overlapping |
| Hyperion's and titan's paced MiB a second while they read, Big alone | 20.9 and 21.2 | 20.9 and 21.1 | 1.00 | overlapping |
| Node cpu ms a 1,000 partitions over Big alone's arm | 16.20 [16.15, 16.34] | 14.68 [14.54, 14.78] | 0.906 | disjoint |
| The cell alone, inserts a second | 3,446 [3,424, 3,455] | 3,417 [3,382, 3,451] | 0.992 | overlapping |
| Keyword alone, partitions a second over its arm | 393,700 [362,800, 422,200] | 420,900 [358,200, 423,800] | 1.069 | overlapping |

Against the rule, every clause holds: Big alone is faster and the whole scan beside the cell shorter, both by
disjoint ranges, and the cell's read and insert p99 beside the scan overlap. So side B is taken, and 256 MiB is a solid
state device's default.

**Where the gain comes from.**
- **Europa is held by its share, not its ceiling.** Its scans kept the Optane busy 63 ms a second at 100 MiB and 74 ms
  at 256, against a share of 75: what its reads cost a byte stayed 0.63 to 0.64 ms a MiB, so the share bought it 117
  MiB a second, which its cost had said it would. Its reads went from about 2,910 a second to 3,440, its takes waited
  526 to 530 times a second for about 10.4 ms against 445 to 448 for 12.5.
- **It reads more of each scan.** Europa answered 0.746 of Big alone's pages against 0.708, and took about 4,800
  tablets a minute from the Zen1 members' lanes against 3,100. The Zen1 members read at their share on both sides.
- **The cell is no worse beside it.** The Optane's share leaves it idle most of each second whichever bound holds,
  and the cell's p99s overlap on both arms.

## The predictions

1. **Held in its figures**: europa read Big alone at 117.1 MiB a second while it read, its device busy 73.8 to 74.3
   ms a second. The ranges overlap only by side A's round 8, whose rate while reading reads 133.6: that round's
   europa was dry for one 2 s sample (0.76 s a minute), and the seconds the report counts as reading then undercount
   its bytes' time. Its busy time over the arm, 62.8 ms, is side A's.
2. **Held**: busy ms a MiB 0.631 to 0.637, against 0.637 to 0.639. More reads in flight together did not overlap
   further on the Optane; the cost is the reads' own.
3. **Held**: 134,100 partitions a second over the arm, 1.130 times, disjoint.
4. **Held**: europa's share of the pages 0.746, and its streams took half as many tablets again from the other lanes.
5. **Held**: the Zen1 members' paced MiB a second within 1% of side A's.
6. **Held**: the whole scan of Big beside the cell 25.8 s, disjoint. Side A took 28 s here, not the 31 O187 measured,
   and the cell alone inserted about 3,400 rows a second where O187's did 1,660: why side A runs beside B rather than
   O187's figures standing in for it (reef's note `rerun-reference-arms-on-both-sides`).
7. **Held**: the cell's read and insert p99 beside the scan overlap.
8. **Partly**: the cell alone and Keyword alone overlap. **The node cpu a 1,000 partitions over Big alone's arm fell
   0.906, disjoint, where it was predicted unmoved**: a node's cpu over the arm is mostly a fixed cost a second. Each
   Zen1 node spent 117 to 125 s of cpu over the arm on both sides for about 2.8 million partitions, and europa 68.5 to
   70.2 s for 13.4 million on side A and 72.1 to 73.0 s for 15.9 million on side B, 5.16 to 4.58 ms a thousand. More
   partitions in the same seconds cost less each.

**On the way.** The cell's inserts answered `NotLeader` one to three times in some arms after a restart, on both
sides alike and in every O187 capture too: the lead of a group moving during the settle, as
[M26's exit](../../../docs/src/future-work/scans/m26-exit.md#what-was-found-on-the-way) records. Nothing new.

## The change

- **`scans.ceiling` is optional** (`Scans::ceiling`, `shoal-core/src/server/conf.rs`). Named, it is every device's,
  as before. Unnamed, ~~`scan_ceiling`~~ gives a device the ceiling of the kind of disk the kernel says it is on:
  ~~`SSD_SCAN_CEILING`~~, 256 MiB, or [`HDD_SCAN_CEILING`](code:shoal-core/src/server/conf.rs::HDD_SCAN_CEILING), F119's
  100 MiB. **Since [F175](../../../docs/src/features/latency-levels-at-a-device.md)** (2026-12-26) `scan_ceiling` and
  `SSD_SCAN_CEILING` are gone: a solid state device has no ceiling but its gate by level, and a rotational one takes
  `levels.bulk.disk.ceiling` ([`DiskPace`](code:shoal-core/src/server/conf.rs::DiskPace)), `scans.ceiling` refused by
  name at a node's start.
- **A device's pace is made by its disk** ([`Paces::made`](code:shoal-core/src/server/scans.rs::Paces::made)), from
  the probe [`Paces::of`](code:shoal-core/src/server/scans.rs::Paces::of) already read once a device for item 467's wakes, so a test that stands every device in as a
  disk (`SHOAL_TEST_ROTATIONAL=1`) gives every pace the disk's ceiling.
- **[`Scans::check`](code:shoal-core/src/server/conf.rs::Scans::check)** refuses a trickle past the smallest ceiling a device could be held to: the named one, or a
  rotational disk's when none is named.
- An inventory's `scans:` is passed through to every node as written, so shoaladm needed no change.

**Confirmed on its own build** (75b93331, 2026-12-15, one Big round, no `scans:` section in the inventory): europa's
scans kept its Optane busy 74.6 ms a second, the Zen1 members' 75.2 and 75.1, every device at its share, and Big alone
read 134,200 partitions a second over its measured minute, side B's. Every host was identical to its snapshot after.

## Tests

| Test | What breaks if the change is reverted |
| --- | --- |
| `shoal-core`'s ~~`scans::tests::a_devices_ceiling_follows_what_the_kernel_says_of_it`~~, since F175 [`a_devices_pace_follows_what_is_known_of_its_disk`](code:shoal-core/src/server/scans.rs::tests::a_devices_pace_follows_what_is_known_of_its_disk) | Before the change, written first: "a solid state device's scans were held to 104857600 bytes a second", left 104857600, right 268435456 |
| ~~`conf::tests::a_scans_pace_is_read_as_sizes_and_refused_where_it_reads_nothing`~~, since F175 [`a_disks_pace_is_read_as_sizes_and_refused_where_it_reads_nothing`](code:shoal-core/src/server/conf.rs::tests::a_disks_pace_is_read_as_sizes_and_refused_where_it_reads_nothing), a rotational device's alone | The defaults it reads: no ceiling named, 256 MiB a solid state device, 100 a disk; a named one every device's; an unnamed one never written; a trickle past a disk's ceiling refused |
| `shoal-bench`'s `deploy_render` | An inventory's `scans: {ceiling: 32MiB}` reaching a node as a ceiling named for every device |
