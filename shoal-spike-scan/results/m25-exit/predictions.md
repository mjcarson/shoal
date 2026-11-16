# M25's exit: predictions, written before the rounds

Written 2026-11-15, before any round of M25's exit ran. A `QUICK` pass proves the arms run and is not a measurement. The
cluster is M23's side cluster `m23` on the lab's three hosts, 6 GiB a node, at the exit's commit with every scan setting
at its default. The driver is the bench's on europa (cpus 12-15 and 28-31). Since [F154](../../../docs/src/features/bench-client-scans.md)
every scan is a client's scan of the cluster through its pages ([F153](../../../docs/src/features/cluster-scan-driver.md)),
at the table's level, followers first, two pages a shard of every member. Before F154 it was every member's admin walk.

There are two legs:

- **The rounds**: M23's rounds again as they were run on 2026-11-03 (`CONTROL_EVERY=2`), eight rounds of the cell beside
  a whole scan of `Big` after a restart and of `Keyword`, with a control round after every two.
- **The copies**: `Big` and `Keyword` side-rounds, ABBA twice, `--scan-copies followers` (A) against
  `--scan-copies leaders` (B), as X38 ran followers against voters.

Each prediction says what each figure is expected to be, and why, so the record can say what the predictions got wrong.

## The rounds: W7's budget beside a client's scan

1. **The insert clause holds**: during over before 0.97 to 1.08 beside both tables, its range overlapping the
   control's, no feed wrapped and no fall inside a measured window. Why: the rounds again held it at 1.04 and 1.00, and a
   client's page reads its archives through the same paced walk (F128). What M25 adds runs on the client and at a page's
   admission.
2. **The read clause beside `Big` reads as the rounds again did, 1.08 to 1.18**, held against item 359's twin and not
   against 1.10. Why: the rise was the cell's own climb, and a scan through pages reads the same device at the same
   share. Beside `Keyword` it holds, 0.90 to 1.03.
3. **A whole scan of `Big` after a restart takes about as long as the walk's**: 190 to 280 s beside the cell, against the
   walk's 223 [190, 264]. Its pace is its devices', and it carries about 3 GiB in 220 s, about 14 MB a second, far under
   any member's link share (25%, about 30 MB a second).
4. **A whole scan of `Keyword` takes 90 to 150 s beside the cell**, against the walk's 116. It is device-paced as `Big`
   is, but its partitions are larger and fewer.
5. **europa answers most of the pages: 0.6 to 0.9 of them.** Its node is on the driver's own host, its answers ride
   loopback and are never paced, so its streams finish their lane first and take from the others' lanes. That is
   X38's 0.84 beside the cell.
6. **A leading copy answers 0.2 to 0.45 of the pages under the default `followers`.** That is X38's 0.36 beside the cell:
   leaders read the tail, and europa's taking reaches tablets it leads once none it follows waits.
7. **No eviction pass begun by the process's memory** in any capture. The members peak at 0.55 to 0.70 of a node's
   memory, as the rounds again did, since nothing a scan reads becomes resident.
8. **Scan steps past 100 µs on their own cpu are as the rounds again counted them**, within a factor of two: 40 to 160 in a
   `Big` capture and 4 to 25 in a `Keyword` capture. The node's steps are M23's. A client's page adds a lookup a tablet
   and a judgment a group at its admission, outside any step.
9. **Every scan hands out every row once.** Its rows equal the table's in every arm. One that does not is a defect, filed
   before anything else is read.
10. **No barriers and no floor waits given up beyond a handful.** At `One` a page takes no barrier, and a floor is waited
    on only where an answer's boundary ran ahead of the copy asked next. Beside the cell's writes I expect floor waits in
    the hundreds a scan, under 2% of pages given up, and nothing refused `Unavailable` that did not then read elsewhere.

## The copies: followers against leaders

11. **The whole scan's time overlaps between the sides**, `Big` and `Keyword`, beside the cell and alone. Why: X38's
    followers and voters read as fast, and the time is the devices' and europa's taking, which neither choice moves.
12. **A leading copy's share of the pages is disjoint**: under `leaders` 0.80 to 1.00 of the pages beside the cell,
    under `followers` X38's 0.25 to 0.45. Leaders not yet returned to the map's preferred copy after a restart (X38's
    finding) hold `leaders` short of 1.00.
13. **The cell's read and insert p99 beside the scan overlap between the sides.** X38 found none between followers and
    voters, and a scan's share of a device is its device's whatever copy it reads. The one place `leaders` could show is
    the insert p99, since a leader's shard also takes the cell's writes and a scan's steps run only while no message
    waits. If either side's range is disjoint it is the insert p99 under `leaders`, by under 10%.
14. **europa's share of the pages is as large on both sides**, 0.6 to 0.9: a copy on europa is a follower or a leader
    whatever the choice, and its streams take from the others' lanes.

## What would surprise me

- Any capture whose scan handed out a row twice or missed one, or a page dropped below its floor more than a few times a
  scan beside the cell.
- A scan through pages much slower than the walk (past 1.3 times), which would mean a page's admission or the client's
  decoding, not the devices, binds it.
- Retransmissions on titan or hyperion during a scan arm in the hundreds, which would mean the link pace is not holding
  the scan's answers to their share.
- A `leaders` side whose cell's read p99 is disjoint and higher by more than 10%.

## The rounds again on item 423's fix

Written 2026-11-16, after the rounds and the copies and before the rounds were run again on the fix. The rounds are the
same: eight rounds and a control after every two, `CONTROL_SECS=200`, one build at the fix's commit. All that moves is
that europa's node paces its own host's client on nothing, where it paced it at a quarter of its gigabit.

15. **Europa takes more of every scan**: 0.55 to 0.80 of `Big`'s pages beside the cell (0.500 paced) and 0.60 to 0.85 of
    `Keyword`'s (0.579). Its streams finish their own lane sooner and take from the others'. X38's unpaced walk took
    0.84, but a page that carries its rows costs europa's shards more than the walk's keys did.
16. **The whole scan beside the cell is shorter**: `Big` 60 to 100 s (105 paced), `Keyword` 35 to 55 s (56.2). A Zen1
    drive's share still bounds the tablets europa does not take.
17. **`Big` alone reads faster**: 60 to 110 MiB a second (52.6 paced), europa's share alone 0.40 to 0.65 (0.381).
18. **No connection of europa's node is paced** in any scan arm (`link_paced` 0 there); titan's and hyperion's pace as
    before.
19. **W7 holds as it did**: the insert clause beside both tables 0.95 to 1.08 and the read clause beside `Big` and
    `Keyword` 0.93 to 1.08, every range overlapping the paced rounds' and the control's. Europa's shards lead most of
    the cell's groups and take more of the scan's steps, but a step runs only while no message waits.
20. **Every scan hands out every row once**, and no floor wait or barrier beyond a handful.
21. **The step clause counted in 10,000 steps stays under 30** on every arm; counted as M23 did, europa's `Keyword` steps
    rise with its share.
