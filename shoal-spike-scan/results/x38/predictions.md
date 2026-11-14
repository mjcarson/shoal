# X38: predictions, written before the run (2026-11-14)

X38 settles Q38's copy choice by the user's decision of 2026-11-14: option 1, followers then leaders, against
option 3, every voter alike ([the spike](../../../docs/src/future-work/scans/spikes.md#x38-which-copies-a-scan-reads-two-ways)).
Both sides are the bench's scan driver at one commit in one worktree, dealing every tablet once to a lane a
member and taking from the others' lanes, side A `--scan-copies followers` and side B `--scan-copies voters`.
The run: `BIG_ONLY=1 AB_SIDES=1` and `KEYWORD_ONLY=1 AB_SIDES=1`, eight side-rounds each, ABBA twice, on M23's
side cluster `m23` (europa on the Optane at `lead_weight: 2`, titan and hyperion on their 970 EVOs). Read by
`ab-report.py big` and `keyword`.

What the rotated driver, one shared queue reading a follower rotated by the tablet, gave on the same cluster
at the same settings ([M23's rounds again](../m23-again/), eight Big rounds, 2026-11-03), as a guide and never a
side:

| Figure | Rounds 1-8, median [range] |
| --- | --- |
| Whole scan of Big beside the cell | 223 s [189, 264] |
| europa's share of the pages beside the cell | 0.25 [0.21, 0.30] |
| Big alone, partitions a second | 30,230 [26,880, 42,700] |
| europa's share of the pages, Big alone | 0.07 [0.0004, 0.32]: its share read in the warmup, its device idle after |
| The cell's read p99 beside the scan | 5.81 ms [5.66, 6.01] |
| The cell's insert p99 beside the scan | 42.3 ms [41.6, 43.7] |
| The paced stream's insert p99, median second during | 36.7 ms [35.8, 37.3] |

## Predictions

1. **Taking ends the slowest device's tail, on both sides.** With each member taking from the others' lanes,
   europa's Optane reads until the scan is done, not just its third: the whole scan of Big beside the cell
   takes under 150 s on both sides, Big alone reads over 45,000 partitions a second on both, and europa
   answers at least 45% of the pages on both. At the same share of device time its Optane reads three and a
   half to five times a 970 EVO's bytes ([F128](../../../docs/src/features/device-time-pace.md): 0.65 ms of
   its time a MiB against 2.3, and up to the byte ceiling of 100 MiB a second against the 19.8 a 970 EVO read
   at M23's exit), so 60 to 70% is where it would stop.

   *Noted after the QUICK pass, before any full round:* europa answered 84% of the pages on both sides at a
   tenth of `Big`, past where 1 said it would stop; its whole scan beside the cell took 5.8 and 6.0 s. The
   prediction stands as written, to be read on the full rounds.
2. **Option 1 reads leaders' copies only at the end.** Under `followers` a copy that leads answers under a
   quarter of the pages beside the cell, all of them tablets europa took once it had read every tablet it
   follows; under `voters` 30 to 50%, from the deal on.

   *Amended after the QUICK pass (2026-11-14, one round a side, `Big` at a tenth), before any full round:*
   europa answered 84 and 85% of the pages, so once nothing it follows waited it took the tablets it leads
   from the others' lanes, and a leading copy answered 48% of the pages beside the cell under `followers`
   (55% alone) against 60% under `voters` (70% alone). So option 1 reads leaders' copies where a faster
   member runs out of followers' work, not only at the end: under `followers` 35 to 60% of the pages
   beside the cell, under `voters` 10 to 15 points more, the ranges disjoint. Nothing else is changed.
3. **The two sides read as fast.** Both are bound by the same devices' shares, and europa may take a tablet it
   leads under `followers` as soon as nothing it follows waits: the scan's time beside the cell and Big alone's
   rate overlap between the sides.
4. **The cell sees the scan the same way on both sides.** A leader's device carries its group's commit, but
   europa's Optane at the scans' share carries it on both sides once the taking reaches it; the cell's read and
   insert p99 beside the scan overlap between the sides. Both may sit above the rotated driver's, since
   europa's device, which leads most of the cell's groups, now reads at its share for the scan's whole length.
5. **Keyword's writes do not tell the sides apart.** The scan of a resident `Keyword` costs its shards'
   loops, paced by its steps' bounds, and the paced stream's 200 inserts a second commit through the same
   leaders on both sides: its insert p99 during the scan overlaps between them, and so do the cell's figures
   beside it.

If 3, 4 and 5 hold, the rule reads a tie and takes option 1, W6's direction, since it spares leaders at no
measured cost. If option 3 is faster by disjoint ranges with every cell and paced figure overlapping, option 3
is taken. If option 3 is faster and some figure is worse by disjoint ranges, the result goes to the user. If 1
fails, the lanes and their taking are what to look at first, before either side's copies.

## The control at the commit, written after the rounds and before it ran (2026-11-14)

X38's sixteen side-rounds read Big beside the cell in 28.2 and 28.4 s and Keyword in 4.95 and 4.8, at the
median, the sides overlapping. The rule reads a tie, so option 1 is taken; nothing below changes that. But
the guides are from other builds:

- M23's rounds again (2026-11-03) took 223 s beside the cell;
- O147's side A (2026-11-10, the product's defaults then) took 82.7 s [73.8, 88.5], with Big alone at 65,910 a
  second and europa answering 0.24 of the pages;
- O152 (2026-11-09) scanned Keyword beside the cell in 141 s.

M24's work and item 392 landed after all three. So the run cannot say how much of the change is the driver's
dealing and taking and how much the build. W42's factor B ("member shares, 1.18 at least") needs a number at
one commit.

The control: the same worktree, cluster and harness, `BIG_ONLY=1` then `KEYWORD_ONLY=1`, `AB_SIDES=1`,
`AB_ORDER="A B B A"`, side A `--scan-copies rotated` (today's default, one shared queue and a follower rotated by
the tablet) and side B `--scan-copies followers`, four side-rounds a leg.

6. **The rotated driver finishes at the slowest device's pace.** Europa answers 0.2 to 0.3 of Big's pages beside
   the cell on side A, as at O147. Each 970 EVO then reads about three eighths of `Big`, some 1.1 GiB, at 20 to 26
   MiB a second, about what X38 measured a Zen1 device reading. Side A's whole scan beside the cell takes 65 to 100
   s and Big alone reads 50,000 to 75,000 partitions a second, disjoint from side B's, which repeats X38's side A
   within its ranges.
7. **The cell sees both alike.** Its read and insert p99 beside `Big` overlap between the sides, as O147's own did
   with X38's: the pace binds each device's scan reads the same way under either driver.
8. **Keyword says whether O152's 141 s was the driver.** Side A beside the cell takes at least three times side
   B's 4.8 to 5.1 s, with europa answering 0.2 to 0.3. Near 141 s means the rotated driver was the cost. Near 15 s
   means a Zen1 host's loops reading its three eighths of the tablets are the cost, and the build did the rest.
   Below 15 s refutes this prediction.
