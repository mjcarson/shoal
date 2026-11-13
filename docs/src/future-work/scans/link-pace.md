# A scan paced by its link, on the lab

**Under way since 2026-11-13.** This is the record of [item 390](../../appendix/known-issues.md#390-a-scan-of-resident-rows-fills-its-clients-link-and-the-clients-own-foreground-waits-behind-it)'s
cure on the lab, [F147](../../features/scan-link-pace.md): a node paces a scan's answers to a share
of the link they leave by. It has two runs:

- **the share's sweep**, which chooses the default;
- **the confirmation**, which judges [M24](milestones.md#m24-scans-on-one-node)'s exit again at that
  default.

## The question

[M24's exit](m24-exit.md) found a scan of resident rows filling the client's 1 GbE link. The
client's own reference cell went over [W7's budget](isolation.md#the-budget) beside it: its read
p99 rose 3.5 times and its insert p99 1.63 times.

The user decided on 2026-11-13 that the node paces a scan's answer bytes. The default is a share
of the node's link speed, and M24 is delivered once the cure holds the budget. So the run answers
three questions:

- **What share of titan's gigabit can a scan of resident rows take** with the cell's p99s still
  inside the budget?
- **Is the link the cause of the exit's miss at all**, and not a cpu? The exit could not separate
  the two: no arm ran a resident scan held under the link's rate.
- **At the default, does the exit's resident half hold**, for the scan's own client and for another
  client of the node?

## How it is judged

By W7 as the exit judged it: the cell's read and insert p99 over a scan's own seconds within
`max(1.10 × before, before + 0.1 ms)` of the window before, at the median over the rounds. A
ratio is read against a control of its own, **the cell alone on a node freshly loaded**, its rows
resident as the scanned rows are. (The exit's control was restarted, with its rows archived, and a
read p99 near 6 ms where a resident one is 0.46.) A rise is the scan's only where its range is
disjoint from that control's.

The default is **the largest share that holds both p99s**, since W7's goal is a scan's ceiling,
taken cheaply ([the scan speed decisions](scan-speed.md)).

The predictions were written before any round:
[predictions.md](../../../../shoal-spike-scan/results/link-pace/predictions.md).

## What is run

The exit's node and driver, harness and hosts, at the commit that adds F147:

- **the node:** `m24-node` on titan, five shards, 6 GiB, a principal required;
- **the driver:** `m24-exit` on europa;
- **the data:** a million tagged rows of a kibibyte, the cell at sixteen in flight, every arm
  warmed 100 s.

[m24-exit-lab.sh](../../../../shoal-spike-scan/results/m24-exit-lab.sh) gains two kinds of round:

- **The sweep (`PACE_ONLY=1`).** For each share (none, 12.5%, 25%, 50% and 75%), a node made fresh
  with `scans.link_share` at it, loaded, and the cell beside a scan of its resident rows. Then the
  cell alone on a node made fresh and loaded, the round's control. The shares' order reverses by
  round.
- **The confirmation (`CONFIRM=1`).** A node made fresh at the default and loaded. Then, their order
  alternating by round:
  - the cell beside a resident scan in rows, and in partitions;
  - the control;
  - a resident scan alone;
  - **another client's cell**, driven from hyperion beside a resident scan from europa, both
    started by the wall's clock, since the node's pace is what protects a client that is not the
    scanner.

  In the first four rounds the archived control and the cell beside an archived scan run too.

The tables come from [m24-exit-report.py](../../../../shoal-spike-scan/results/m24-exit-report.py),
whose output lands beside the predictions in
[shoal-spike-scan/results/link-pace/](../../../../shoal-spike-scan/results/link-pace).

## The sweep

To be written from the rounds.

## The confirmation

To be written from the rounds.

## Related

- [F147](../../features/scan-link-pace.md), what is measured.
- [M24's exit](m24-exit.md), the miss this cures.
- [W7](isolation.md#network), the rules on the wire.
