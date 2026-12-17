# O213. A cluster scan's tablets dealt to lanes in runs

**Measured and taken, 2026-12-17**, by a rule written before the rounds. On the lab's cluster the Zen1 hosts listed
`Inline` alone at 0.81 of the device bytes an entry, and the listing ran 1.24 times as fast. Big alone went 1.044 times
as fast, and a whole scan of Big beside the cell took 0.938 of the time. All four of those were disjoint, while the
cell's p99s and every member's dry seconds overlapped ([on the lab](#on-the-lab)). This record covers
[O213](../../appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records):
why a cluster's listing read as many device bytes an entry with O191's reading on as without it, the change to the
deal, and what it was measured to do.

## Context

Since [O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job),
a walk's last wave reads its runs on into its page's later tablets' records. A run grows through a gap of up to
4 KiB to reach them. In process, where a page reads all its shard's tablets in order, a listing of `Inline` read
43.9 archived entries a read against 2.8, and 347 device bytes an entry against 511. On the lab's cluster the Zen1
hosts read 3.75 entries a read against 3.10, and 1,049 device bytes an entry against 1,040, the ranges overlapping.

The cause is the deal. Since [F153](../../features/cluster-scan-driver.md), a cluster scan's client deals its tablets
to lanes one at a time, in an order drawn from the scan's id, each to the eligible member dealt the fewest so far. So
a member's lane holds about a third of each of its slots' tablets, scattered through the slot's key order. Since
[O209](batch-near-in-key.md) a stream sweeps its own lane in key order, so a page's tablets are the lane's nearest. A
lane's nearest are still about three of the slot's tablets apart. Between them lie other members' tablets, whose
fields records a run reads across to reach its own, a few hundred bytes each in every merge job. Their own members
read them again from their own devices.

**Placement bounds what a deal can do.** Tablet `t` lies on shard `(t / 3) % slots` of each of its copies' members
(`placement::rule_replicas`). So a slot's key order is made of threes, `3q, 3q+1, 3q+2`, and each tablet of a three is
in another group, with its own leader. Under followers ([X38](copies-two-ways.md)) a member is never dealt a tablet
it leads. So no member can hold more than two of a slot's tablets in a row where every member leads equally. On the
lab, where europa leads about half the groups (lead weight two), a Zen1 member leads about a quarter of its slots'
tablets.

## What it does

- **A scan deals its tablets in runs** (`scan_lanes::deal_runs`, called from `ClusterState::new`).
  - Each tablet of the drawn order not dealt yet starts a run, and goes to the eligible member dealt the fewest so
    far, as one tablet did before.
  - The run then follows that member's next tablet on the same slot, in key order. It passes over a tablet the member
    may not be dealt (under followers, one it leads), and leaves it for another run.
  - It ends at a tablet another run holds, after `RUN` tablets (64, a batch), or once its member has been dealt a run
    more than the member dealt the fewest.
- **A run's tablets go onto its member's lane in key order**, at the place its start drew. So concurrent scans still
  begin in different places, and a stream's first tablet is a run's first.
- **Nothing else moved.** O209's sweep, the batch's size, steals from the back of the longest other lane, redeals and
  a refreshed map are as they were. Nothing changed on a node, on the wire or in `shoal-proto`'s frames.
- **`scan_lanes::deal` is a run of one**, so the bench's own driver (`shoal-loadgen`), whose walks read one tablet
  each, deals as it did.

## Design choices

- **Runs follow the member's own slot.** A page is one slot's, and reading on stays within one shard's merge jobs.
  Consecutive tablet ids lie on one slot only three at a time, and members of different shard counts (europa's six,
  a Zen1 host's five) lay a slot's tablets out differently. So a run is built from the slot of the member it goes to.
- **A run passes over what its member may not take, rather than ending there.** Ending at a tablet the member leads
  would cut a Zen1 member's runs to one or two tablets. Passing over it leaves one tablet's records between two of the
  run's, within a gap a run grows through, where scattered tablets left two or more.
- **A run ends at a tablet another run holds.** Passing over it too would make a later run a scatter of the tablets
  earlier runs left, as dealing one at a time does.
- **Even lanes, within a run.** A member eligible for fewer tablets, as europa is, has the others' runs take what it
  could have had. Uncapped, on a frame shaped as the lab's, the five-shard members' lanes held 1,378 to 1,456 tablets
  against 1,184 to 1,340 for europa's shape. Capped, they held 1,348 to 1,374, at 0.62 to 0.67 of tablets in runs
  against 0.69 to 0.74 uncapped. X38 deals an even share, and [O187](batch-by-reach.md)'s tail rests on the lanes
  and the steals, so the cap was kept.
- **Followers as before.** Reading a slot's leader tablets too would give whole runs, but it would read about a
  quarter of a Zen1 member's tablets from groups' leaders. X38 left those copies to their groups' writes and strong
  reads. That is a choice of copies, not of the deal.

## Alternatives rejected

- **Runs of consecutive tablet ids.** A slot holds three consecutive tablets and then another slot's, so a run of ids
  would give each of a member's slots three tablets at a time.
- **Passing over tablets other runs hold.** It makes the tablets left by earlier runs one sparse run, no nearer
  together than dealt one at a time.
- **A run of a member's slot chosen by the member with the longest run from a start.** It is more work at every start
  for a share that the cap and the leaders bound anyway.

## Invariants to uphold

- **Every tablet is dealt to exactly one lane**, and a run never takes a tablet its member may not be dealt.
- **The lanes stay within a run of each other**, however unevenly members are eligible.
- **`deal` is `deal_runs` with runs of one**, so the bench's driver and anything else dealing a tablet at a time deal
  as before. The same inputs deal the same lanes.

## Limitations

- **A run passes over the tablets its member leads**, about a quarter of a Zen1 member's and half of europa's, and
  those tablets go to the other members as runs of one or two.
- **europa's runs gain little.** Its share of tablets whose slot's next is in its lane rose from 0.336 to 0.393 on
  a frame shaped as the lab's.
- **Steals still take a tablet at a time** from a lane's back, so the tablets europa takes from a Zen1 lane lie
  scattered on europa's own slots.
- **A page of small partitions drops more of what it reads on.** On Keyword the Zen1 members' records read on and
  dropped rose to 152 a 1,000 partitions from 51, since a page ends at its answer's bytes before the tablets its runs
  read into. Filed as [O237](../../appendix/optimizations.md#o237-a-page-of-small-partitions-drops-a-third-of-the-records-its-runs-read-on-into).

## Performance

### Before the lab

On a frame shaped as the lab's (`a_members_lane_holds_runs_of_its_slots_tablets_in_key_order`, eight scans), the share
of a five-shard member's lane tablets whose slot's next tablet is in its lane too rose from 0.352 to 0.62 to 0.67. A
simulation of the lab's placement counted the other members' tablets a run reads across for each tablet of its own.
For a Zen1 host it fell from 1.06 to 0.43 where a run bridges up to four tablets, and from 1.68 to 0.74 where it bridges
up to eight.

### On the lab

Two legs ran on 2026-12-17, with side A at `05ae8ed3` (the commit before) and side B at `2ca8b347`:
- both sides were built for `znver1` with one codegen unit, in worktrees at `target/lab/o213/wt-a` and `wt-b`;
- both legs ran the same programs, and every capture was driven by its own side's admin program, whose client deals;
- the hosts ran under `performance`, and every scan setting was the product's default;
- every host was identical to its snapshot after both legs.

The record is [`shoal-spike-scan/results/o213`](../../../../shoal-spike-scan/results/o213/README.md), with its
captures under `../shoal-benchmarks` at the same path.

**Inline listed alone**, on M26's cluster (`o213-lab.sh`, O191's harness with each arm driven by its own side). There
were four rounds ABBA, each loading 262,144 objects of 16 KiB, restarting, then listing for 120 s on each side
([the report](../../../../shoal-spike-scan/results/o213/lab-report.md)):

| Figure | Dealt one at a time (A) | In runs (B) | B/A | Ranges |
| --- | --- | --- | --- | --- |
| The Zen1 hosts' device bytes an entry | 927 [859, 970] | 750 [668, 751] | 0.810 | disjoint |
| Their record bytes an archived entry | 814 [732, 837] | 670 [597, 684] | 0.823 | disjoint |
| Their map bytes an entry | 146 [141, 148] | 97.6 [93.6, 106] | 0.670 | disjoint |
| Their archived entries a read | 6.89 [6.79, 6.96] | 9.61 [9.30, 9.98] | 1.395 | disjoint |
| Their kept share of the archived | 0.567 [0.560, 0.571] | 0.695 [0.683, 0.707] | 1.225 | disjoint |
| Europa's device bytes an entry | 686 [680, 715] | 654 [625, 686] | 0.953 | overlapping |
| Europa's archived entries a read | 5.50 [5.43, 5.56] | 6.51 [6.36, 6.61] | 1.185 | disjoint |
| Entries a second | 62,965 [62,763, 63,252] | 77,982 [76,459, 80,271] | 1.238 | disjoint |

**Big beside the cell**, on M23's cluster (`m23-lab.sh`, `BIG_ONLY=1 AB_SIDES=1`). There were eight rounds,
A B B A A B B A, each a fresh cluster preloaded and restarted, then Big's capture
([the report](../../../../shoal-spike-scan/results/o213/cluster-report.md),
[the paces](../../../../shoal-spike-scan/results/o213/pace.md)). The records read on come from each Zen1 node's own
`scan.read_on` and `scan.kept` over Big alone's arm:

| Figure | Dealt one at a time (A) | In runs (B) | B/A | Ranges |
| --- | --- | --- | --- | --- |
| The Zen1 members' partitions a second, Big alone | 38,290 [38,150, 38,680] | 41,980 [41,840, 42,360] | 1.096 | disjoint |
| Big alone, partitions a second over its arm | 144,900 [144,400, 145,800] | 151,300 [150,300, 152,100] | 1.044 | disjoint |
| The whole scan of Big beside the cell, s | 33.85 [33.2, 35.4] | 31.75 [30.4, 32.6] | 0.938 | disjoint |
| The cell's read p99 beside the scan, ms | 3.16 [3.04, 3.37] | 3.14 [2.99, 3.26] | 0.994 | overlapping |
| The cell's insert p99 beside the scan, ms | 33.5 [32.6, 34.6] | 32.6 [32.4, 33.9] | 0.973 | overlapping |
| Each member's dry s a minute, beside the cell | europa 2.25, the Zen1 members 0.38 | europa 2.25, the Zen1 members 0.38 | 1.00 | overlapping |
| Each member's dry s a minute, Big alone | 0 | 0 | - | the same |
| The Zen1 members' records read on and kept a 1,000 partitions | 141.0 [137.1, 150.4] | 264.7 [247.7, 287.4] | 1.88 | disjoint |
| Their data reads a 1,000 partitions | 36.70 [36.40, 36.94] | 32.09 [30.86, 32.64] | 0.874 | disjoint |
| Their map reads a 1,000 partitions | 1.518 [1.506, 1.530] | 1.085 [1.082, 1.153] | 0.715 | disjoint |
| Their partitions a device read, Big alone | 24.78 [24.55, 24.98] | 28.63 [28.03, 29.80] | 1.156 | disjoint |
| Their map bytes a partition, Big alone | 56.8 [56.6, 58.1] | 49.5 [48.7, 49.9] | 0.871 | disjoint |
| Europa's share of Big alone's pages | 0.739 [0.738, 0.741] | 0.727 [0.725, 0.728] | 0.983 | disjoint |
| Tablets europa took from another lane, Big alone | 4,606 [4,541, 4,637] | 4,771 [4,755, 4,796] | 1.036 | disjoint |
| Big alone's pages a million partitions | 1,026 [1,023, 1,027] | 1,026 [1,024, 1,027] | 0.999 | overlapping |
| Node cpu ms a 1,000 partitions over its arm, Big alone | 13.54 [13.39, 13.65] | 13.01 [12.99, 13.13] | 0.961 | disjoint |
| Keyword alone, partitions a second over its arm | 501,300 [489,600, 578,400] | 519,300 [499,000, 534,900] | 1.036 | overlapping |
| The Zen1 members' records read on and dropped, Keyword alone, a 1,000 partitions | 51.1 [46.0, 51.6] | 152.4 [144.0, 160.1] | 2.98 | disjoint |

Against the rule, every clause holds. The Zen1 hosts' device bytes an entry on Inline alone fell by disjoint ranges.
Inline's entries a second, Big alone's rate and the whole scan beside the cell all improved by disjoint ranges, and
the cell's p99s and every member's dry seconds overlapped. So O213 is taken.

**Where the gain comes from.**
- **Records, read on into a page's own tablets.** A Zen1 member's runs hold its slot's next tablet for about two
  thirds of its tablets, so the records a run reads on into are more often its own page's. Its records read on and
  kept nearly doubled on Big. Its data reads fell by 4.6 a 1,000 partitions, and on Inline its record bytes an archived
  entry fell to 0.82.
- **The map too, which was not predicted.** A page's map is read ahead through its own tablets only (O181). With them
  together, a sixteen-page read covers more of them and fewer of other members', so the Zen1 hosts' map bytes an entry
  on Inline fell to 0.67. On Big their map reads fell to 0.72 a partition and their map bytes to 0.87.
- **The Zen1 drives list and scan faster.** They read fewer, larger reads at about the same busy time, so they read
  more of a scan's share. Europa's share of Big alone fell by 1.7%, and it took 3.6% more tablets from the Zen1
  members' lanes, which held their even share.
- **Keyword drops more of what it reads on.** Records read on and dropped rose three times, since a page of its small
  partitions ends before the tablets its runs read into. Its data reads and its rate overlapped side A's.

**Side A was faster than O191's before.** The Inline listing's side A read 62,965 entries a second, against 45,600
for O191's side B. O209's sweep and the hosts' state since both lie between them, so the comparison that counts is
this A/B's own.

**Against the predictions**, written before the rounds
([the predictions](../../../../shoal-spike-scan/results/o213/predictions.md)):
1. **Held in part.** The Zen1 hosts' device bytes an entry fell to 0.810, inside 0.55 to 0.85. Their record bytes an
   archived entry fell to 0.823, just short of the 0.45 to 0.8 predicted.
2. **Missed, a larger fall.** Their map bytes an entry fell to 0.670, past the 0.85 to 1.1 predicted. The map is read
   ahead through a page's tablets only, and with those together it reaches fewer of other members' pages.
3. **Held.** Their archived entries a read rose 1.395 times, inside 1.2 to 2. Their kept share rose from 0.567 to 0.695.
4. **Held.** Europa's device bytes an entry moved by 4.7%, overlapping.
5. **Missed, a larger gain.** Entries a second rose 23.8%, past the 0 to 12% predicted. The Zen1 hosts read less a
   read and listed their share faster.
6. **Held.** Side A's Zen1 device bytes an entry were 927, inside 800 to 1,050.
7. **Held.** The Zen1 members' records read on and kept rose 1.88 times, inside 1.2 to 2. Their data reads fell to
   0.874, inside 0.85 to 0.98.
8. **Missed, a larger gain.** The Zen1 members read Big alone 9.6% faster, past the 0 to 5% predicted. Their map reads
   fell too.
9. **Held.** Pages a million partitions, europa's share and europa's steals moved by under 5%.
10. **Held.** Every clause from 2 to 6 holds, and Keyword alone overlaps side A's.

## Tests

| Test | What breaks if O213 is reverted |
| --- | --- |
| `shoal-client`'s `scans::cluster::tests::a_members_lane_holds_runs_of_its_slots_tablets_in_key_order` | A five-shard member's lane on a frame shaped as the lab's holds its slot's next tablet for 0.352 of its tablets, under the 0.55 it asks; it failed so before the change |
| `shoal-proto`'s `scan_lanes::tests::every_tablet_is_dealt_once_in_runs_along_its_members_next` | The deal takes no runs: it does not compile without `deal_runs`, and a tablet at a time leaves 248 of 960 tablets with their member's next in its lane, under twice that |
| `scans::cluster::tests::every_tablet_is_read_once_from_a_follower` (F153's) | Nothing: it holds every tablet read once, from a follower but for the tail, with runs dealt |
| `scans::cluster::tests::a_streams_page_takes_its_lanes_tablets_nearest_in_key` (O209's) | Nothing: it holds O209's sweep over lanes dealt in runs |
| `scans::cluster::tests::a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches` (O187's) | Nothing: it holds O187's tail over lanes dealt in runs |
| `shoal/tests/cluster_fixture.rs`'s 19 scan rows | Nothing: all 19 passed with runs dealt (2026-12-17) |

## Related

- [O213](../../appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records),
  found by [O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)'s
  lab A/B.
- [O209](batch-near-in-key.md), a stream's batch taken nearest in key order within its lane, which met O213 in part.
- [F153](../../features/cluster-scan-driver.md), the client's cluster driver, and [X38](copies-two-ways.md), the deal
  to followers.
- The predictions, written before the rounds: `shoal-spike-scan/results/o213/predictions.md`.
