# X38. Which copies a scan reads, two ways

**Not yet run** (filed 2026-11-14). This is the record of spike [X38](spikes.md#x38-which-copies-a-scan-reads-two-ways):
which of a tablet's voter copies a scan across a cluster prefers, the half of
[Q38](contract.md#questions-to-answer) the user asked to have measured. The other half, which copies may be read
at all and how a level is served, is settled by design on [W13](contract.md#questions-to-answer).

## The question

Two options, side against side:

- **Option 1, followers then leaders** (`--scan-copies followers`): every tablet dealt to one of its followers,
  so each member reads an even share, its leader only when no follower can be asked; a member that has read
  its own share takes a tablet it follows from another member's lane, and one it leads only once none it
  follows waits anywhere.
- **Option 3, every voter alike** (`--scan-copies voters`): every tablet dealt to any of its copies, its leader
  as much as a follower; a member that has read its own share takes any tablet it holds a copy of.

Both deal every tablet once to a lane a member, evenly, give each member its shards' share of the streams and
let a member take from the others' lanes what it holds a copy of
([F115](../../features/bench-scans.md#the-scan)'s driver). So they differ in the copies they prefer and in
nothing else: a deal with no taking would finish at the pace of the slowest device whichever copies it chose,
which is what the rotated driver every scan before X38 used does today. On M23's rounds again its europa read
its share of `Big` inside the arm's warmup and its device was idle after.

**What would change the design**, fixed with the user before the run:

- Option 3 is taken only if its scan is faster by a disjoint range, beside the cell or alone, its cell
  figures hold [W7](isolation.md#the-budget)'s budget wherever option 1's do, and no cell or paced figure is
  worse by a disjoint range.
- Otherwise option 1, a tie included, since it spares leaders at no measured cost.
- A result the rule cannot read goes to the user.

[The predictions](../../../shoal-spike-scan/results/x38/predictions.md) were written and committed before any
round ran.

## How it is run

On M23's side cluster `m23` through its harness ([M23's exit](m23-exit.md)): europa on the Optane at
`lead_weight: 2`, so it leads most groups, and titan and hyperion on their 970 EVOs, every scan setting the
product's default, under the `performance` governor with the tmdb node and the maintenance timers held and put
back. One worktree at one commit builds the node and the driver for both sides; a side is its driver's flag
(`AB_A_BENCH="--scan-copies followers"`, `AB_B_BENCH="--scan-copies voters"`), written beside each round's
captures.

- **The Big leg** (`BIG_ONLY=1 AB_SIDES=1`, eight side-rounds, ABBA twice): a fresh cluster a round, its preload
  and a restart, then the cell alone, `Big` and `Keyword` each scanned alone back to back, and the cell beside
  one whole scan of `Big`: a scan read from its archives, bound by its devices' shares.
- **The Keyword leg** (`KEYWORD_ONLY=1 AB_SIDES=1`, eight side-rounds): the cell beside a whole scan of a
  resident `Keyword`, while Keyword's own paced stream of 200 inserts a second writes into the groups the scan
  reads, so a leader's copy read under option 3 is the copy its group's writes commit through.

`ab-report.py big` and `keyword` read every round by its side: the whole scan's time beside the cell, the scan of
`Big` alone's rate, each member's share of the pages and the share a copy that led its group answered, the
tablets each took from another's lane, the cell's figures beside the scan and alone, and the paced stream's
insert p99 before the scan and while it ran.

## Related

[W6](distribution.md#choosing-copies) for how a scan chooses copies; [W13](contract.md) for Q38;
[F115](../../features/bench-scans.md) for the driver; [M23's exit](m23-exit.md) for the harness and the cluster.
