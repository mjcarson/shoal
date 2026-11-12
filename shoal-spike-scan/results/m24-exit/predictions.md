# M24's exit: predictions, written before the rounds

Written 2026-11-12, before any round of `m24-exit-lab.sh` ran (a `QUICK` pass proves the arms run and
is no measurement). The node is `m24-node` on titan (Ryzen Embedded V1756B, Zen1, 970 EVO, five
shards, 6 GiB), the driver `m24-exit` on europa over the lab's 1 GbE, two million tagged rows of a
kibibyte, the cell at sixteen in flight. What each figure is expected to be, and why, so the record
can say what the predictions got wrong.

## The budget beside a scan of archived rows

1. **The cell's read and insert p99 stay within W7's budget** beside a scan in rows and in partitions
   of the archived table: during over before between 0.95 and 1.12, and its range overlapping the
   control's (the cell alone over the same seconds). Why: an archived scan is paced by its device's
   share (F128), which M23's exit already judged on a cluster, and M24 adds only the frames and the
   client's driver above the same walk.
2. **The scan does not fill the link.** An archived scan alone reads 18 to 33 MiB a second of titan's
   970 EVO (M23's exit and W12's rate at 40 MiB segments), so two million rows take 60 to 110 s alone
   and 100 to 250 s beside the cell, far under the port's 112 MiB a second. Retransmitted segments
   and loss probes on either host during these arms: within a few tens, no different from the control.
3. **The control's ratio is not 1.00**: the cell's own p99 drifts over an arm (M23's twin read 1.11),
   so some of whatever the scan arms show is the cell's own.

## The link: a scan of resident rows

4. **This is the arm that misses, if any does.** A resident row is not paced (the pace is the
   device's), so a resident scan is bounded by the shard's steps and the client. Alone it should reach
   60 to 112 MiB a second; beside the cell less, since a scan's steps run only while no message waits.
   If it reaches the port's rate, the cell's answers queue behind the scan's bytes on the link: I
   expect the read p99 during to be **2 to 10 times** before, in milliseconds and not X20's 200 ms,
   since a foreground connection holds a 5 ms minimum RTO until it carries an object. If the scan
   stays under about 80 MiB a second beside the cell, the budget holds here too.
5. Retransmissions and loss probes rise in this arm on titan (the sender), by hundreds or more, where
   the archived arms show none.

## What each body costs

6. **Partitions cost the node less and the client more.** Node cpu a row read in partitions at most
   0.7 times rows (the shard hands out its walk's bytes and encodes nothing); client cpu a row in
   partitions 1.2 to 2 times rows (it validates and decodes). Bytes a row within 10% of each other,
   since the kibibyte body is most of either.
7. **A filter and a projection save the wire and the client, not the device.** Filtered (one tag of a
   hundred) and projected (an id and a tag) scans of archived rows take within 15% of the unfiltered
   scan's time, since each reads every record; they put about 1% and 2 to 4% of its bytes on the wire.
   `rows_read` is two million for each.

## The node's own figures

8. **No eviction pass caused by memory** (`Resident`) during any archived arm. The resident arms
   follow a load of 2.1 GiB of rows into a 6 GiB node, so none there either; a pass during the load
   itself would make those arms' rows partly archived, and the record says so if one ran.
9. **Scan steps past 100 µs are rare**: under 30 in 10,000 of a shard's scan steps (M23's rounds
   again read 11.4 in 10,000 on the Zen1 hosts for captures).
10. **Pages are asked again only beside the cell**: `asked_again` zero for every scan alone, and
    small (under 1% of pages) beside the cell.
11. **Every scan hands out every row once**: two million rows (twenty thousand filtered), the id sums
    as computed, in every arm. A capture that does not is a defect, filed before anything else.

## What would surprise me

- An archived arm outside the budget with disjoint ranges against the control.
- A scan in partitions slower than a scan in rows by the wall.
- Any failed cell operation, in any window.

## After the quick pass, before the rounds (2026-11-12)

The `QUICK` pass (one round, 200,000 tagged rows, ten second windows; no measurement) changed the
run and bears on three predictions, said here so the record does not flatter them:

- **The table is one million rows, not two.** An archived scan read 12 MiB a second alone and 4 beside
  the cell, under prediction 2's 18 to 33: titan's fresh archives cost its scans 5.9 ns a byte, and the
  device's share of 75 ms a second buys 12 MiB of that. Two million rows would be 500 s an arm beside
  the cell. Prediction 2's times do not stand; its claim, the link not filled, does.
- **Prediction 4 was already borne out in the quick pass**: a resident scan ran at 108 MiB a second
  beside the cell and the cell's read p99 rose 2.5 and 4 times. The rounds measure it; they no longer
  test a guess.
- **Prediction 10 is wrong as written**: a scan alone was shed a page for every page answered. A
  client's default of two streams a shard asks ten pages of one connection on a node of five shards,
  and a node serves eight ([item 386](../../../docs/src/appendix/known-issues.md), filed at M24's
  review). The rounds gain an arm, rows alone at one stream a shard, to price it.
- The filtered and projected scans run beside the cell in the first four rounds only, and alone in all
  eight: beside the cell each reads its device as the unfiltered scan does.
