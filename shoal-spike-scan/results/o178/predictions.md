# O178's arms: the client's minimum retransmission timeout, and its acknowledgements

Written 2026-11-30, before any round.

[O178](../../../docs/src/appendix/optimizations.md#o178-a-clients-connection-probes-three-in-a-hundred-of-its-small-answers-for-a-loss-that-did-not-happen)
was filed from M24's exit ([the link](../../../docs/src/future-work/scans/m24-exit.md#the-link)). Beside the
reference cell alone, titan's node sent about 40 loss probes a second, and europa answered every one of them as a
duplicate: `TCPLossProbes` 4,008 and `TCPDSACKRecv` 4,008 on titan over 100 s, and `TCPDSACKOldSent` 4,005 on
europa.

The link-pace sweep's controls read the same with the report's new columns: 42.7 [35.2, 47.4] probes a second, as
many DSACKs on both hosts, europa's connections at `ato:40` and titan's at `rto:23`.

## The mechanism

A client's connection holds `networking.rto_min`, 5 ms, until it carries an object
([Resolved #304](../../../docs/src/appendix/resolved/lone-frame-loss-probe.md)). Linux's tail loss probe
(`tcp_schedule_loss_probe`) fires two smoothed round trips after the last send. With one packet in flight it adds
the connection's minimum RTO, to cover the receiver's delayed acknowledgement. Linux delays an acknowledgement 40 ms
at least (`TCP_DELACK_MIN`), and europa's connections read `ato:40`.

So when a connection's next request does not come within about 5 ms of an answer, the client acknowledges the
answer only at 40 ms. The node has probed it by then.

## The run

M24's exit harness in its pace sweep (`PACE_ONLY=1`), four rounds, on the product's build at the commit. Each arm is
the cell alone on a node made fresh and loaded, and the arms' order reverses by round:

- `rto20`: `networking.rto_min: 20ms`;
- `rto50`: `networking.rto_min: 50ms`, above the client's 40 ms delayed acknowledgement;
- `kernel`: `networking.rto_min: 0ms`, the kernel's 200 ms;
- `quick`: the 5 ms default, with europa's route to titan set `quickack 1`, so the client acknowledges every answer
  at once;
- the round's control: the cell alone at the default, 5 ms.

`quick` diagnoses a receiver-side cure: a cap on the client's delayed acknowledgement (`TCP_DELACK_MAX_US`) set on
its own sockets, which would leave a lost answer's 5 ms wait as it is.

## Predictions

1. **The control is the sweep's**: about 40 probes a second on titan, 30 to 50, each DSACKed (`TCPDSACKRecv` on
   titan and `TCPDSACKOldSent` on europa within 2% of the probes).
2. **At 20 ms the probes fall but do not go**: 2 to 20 a second. Answers whose next request comes 20 to 40 ms later
   are still probed before their acknowledgement.
3. **At 50 ms, at the kernel's minimum, and with the client acknowledging at once: under 1 a second.**
4. **The client's immediate acknowledgements cost titan at most one segment in an answer**: its segments in a
   second rise by no more than the cell's operations a second.
5. **Every arm's read and insert p99 lie within the control's range**, overlapping it. Nothing is lost on the cell
   alone, so a longer minimum makes no answer wait, and a probe that was not needed holds no answer back.
6. **Each floor takes**: titan's connections never read an `rto` under their arm's floor (`kernel` at least 200 ms).
   europa's read `ato:40` in every arm but `quick`.
7. **titan's TCP timeouts**, four to five a second host-wide in M24's exit, are the same in every arm: they are not
   the cell's.

## What would change the plan

- **5 wrong, an arm's read or insert p99 disjoint from the control's**: then a needless probe, or the delayed
  acknowledgement it races, costs the cell something. The arms say which cure takes it away.
- **3 wrong for `quick`, probes left with the client acknowledging at once**: the probes are not the client's
  delayed acknowledgements, and the mechanism above is wrong.
- **3 right for `quick` and 4 right**: the receiver-side cure ends the probes cheaply, and keeps a lost answer's
  5 ms wait. Building it is the user's call.
- **3 right for `rto50` alone**: raising the floor ends the probes, at the cost of a lost answer waiting about 50 ms
  rather than 5. Resolved #304 measured that cost only at 5 and 200 ms (p99.9 14 against 111 ms), so a change of the
  default would owe its paced-reads A/B at the new value first.

## The result (2026-11-30)

Four rounds, 04:02 to 06:01 UTC, 20 arms on the build at `d3ec15ba`. No cell operation failed, and both hosts matched
their snapshots after. The whole output is [report.md](report.md), and the record is
[the client's minimum](../../../docs/src/future-work/scans/link-pace.md#the-clients-minimum-o178).

1. **Wrong in number, right in kind.** The control probed 14.5 [12.2, 15.0] answers a second, not 30 to 50, and every
   probe came back DSACKed (titan's `TCPDSACKRecv` equal to its probes, europa's `TCPDSACKOldSent` within 3%).
   - The cell ran 3,183 operations a second where M24's exit ran 1,438, so a connection's next request comes sooner,
     and fewer answers wait past 5 ms for their acknowledgement.
2. **Wrong**: at 20 ms the probes were all but gone, 0.06 [0, 0.16] a second, under the 2 a second predicted.
   Almost every connection sends its next request within 20 ms.
3. **Held**: none at 50 ms or at the kernel's minimum, and 0.00 [0, 0.01] with the client acknowledging at once.
4. **Held**: titan's segments in rose 2,406 a second under quickack, 0.76 of the cell's operations. europa sent 2.12
   segments an operation against 1.37.
5. **Held**: every arm's read and insert p99 overlapped the control's, and so did its rate.
6. **Half held.**
   - The floors took: titan's connections read `rto` 24, 54 and 204 ms at 20, 50 and the kernel's, never under the
     floor.
   - europa read `ato:40` under quickack too. A route's `quickack` acknowledges at once without changing the
     connection's `ato`; the probes going is the evidence it acted.
7. **Held**: titan's timeouts were 2.3 to 2.4 a second in every arm.

Not predicted: **the 5 ms floor costs titan more than its probes.**
- It sent 1.44 segments an operation at 5 ms, under quickack too, against 1.28 at every floor of 20 ms or more:
  about 470 a second more, the ranges disjoint.
- That is the node acknowledging requests it cannot answer within about the floor, which fits Linux holding a
  connection's delayed acknowledgement under its minimum RTO (`tcp_delack_max`, declared in 7.0's `net/tcp.h`; the
  kernel's code was not read here).
- The needless probes are 14.5 of those segments.
