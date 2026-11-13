# Item 390's cure on the lab: predictions, written before the rounds

Written 2026-11-13, before any round of the share's sweep (`PACE_ONLY=1 m24-exit-lab.sh`) ran; a
`QUICK` pass proves the arms run and is no measurement. The node is `m24-node` on titan (Ryzen
Embedded V1756B, Zen1, 970 EVO, a 1 GbE NIC under fq_codel with no segmentation offload, five
shards, 6 GiB), the driver `m24-exit` on europa over the lab's 1 GbE, a million tagged rows of a
kibibyte, the cell at sixteen in flight, built at the commit that adds F147. A scan's answers now
leave titan paced to `scans.link_share` of the 1,000 Mbit/s its NIC reports, shared out among the
connections writing one, by the kernel's own pacing (`SO_MAX_PACING_RATE`), with at most a data
frame of each connection's unsent in the kernel (`TCP_NOTSENT_LOWAT`). The shares swept: none
(`null`), 12.5%, 25%, 50% and 75%, and the cell alone on a freshly loaded node as the control.

## The sweep

1. **No pace reproduces the exit's resident miss**: the scan at 105 to 112 MiB a second of bodies,
   the cell's read p99 2.5 to 5 times its own before, its insert p99 1.3 to 1.8 times, both ranges
   disjoint from the control's. Why: it is the build the exit measured with the pace taken away.
2. **The pace binds where it is set.** A share's scan moves its bodies at 92 to 100% of the share of
   125 MB a second less the wire's framing (about 4% of a row, the exit's 1,085 wire bytes against
   1,041 of body): 12.5% about 14 MiB a second, 25% about 28, 50% about 57 and 75% about 85, the
   scan taking about 70, 35, 17 and 12 s. A paced connection's first window leaves before its pace
   binds, so a scan reads a few percent over its share in its first second, never more over its
   whole.
3. **The budget holds at 25% and under, on both p99s**, the cell's read p99 within 0.56 ms of its
   0.46 before (`before + 0.1 ms` is the larger arm of the rule there) and its insert p99 within
   1.10 times, their ranges overlapping the control's. Why: the exit's wait of about a millisecond
   is the NIC's queue while the link is full, and a link a quarter used leaves the queue near
   empty; packets the kernel spaces at a rate under the link's never stand in a queue together.
4. **50% holds the insert p99 and is near the edge on the read p99**, within the budget at the
   median and its range touching the control's: at half the link a cell's answer sometimes lands
   behind a scan's packet in the NIC's ring, about 12 µs each, and the p99 sees it.
5. **75% is over on the read p99**: three quarters of the link and the cell's own megabyte a
   second leave the link's queue standing at times, as no pace did at full.
6. **Retransmissions follow the link's use**: titan's resent segments a second at 25% and under
   within the control's range (about 40, all loss probes of the cell's small answers, O178), rising
   past 50% toward the unpaced arm's 98.
7. **The step clause does not change with the pace**: the resident arms' encode steps past 100 µs
   stay at 20 to 80 in 10,000 whatever the share, since the steps' cost is the shard's and a paced
   scan is the same steps spread over more seconds. If they fall with the share, the link being full
   was costing the shards cpu (titan's NIC interrupt is on a shard's cpu, item 353's finding), and
   the record says so.
8. **The default this chooses is 25%**: the largest share of these that holds both p99s by W7's
   rule against the control. It is about 30 MiB a second of a gigabit, near the device's own scan
   share of a 970 EVO (`device_time`, about 32 MiB a second).

## What would surprise

- **12.5% missing as the unpaced arm does.** Then the link's queue is not the cause: the cell would
  be waiting on titan's or europa's cpus, or on the client's own reading of the scan's frames, and
  the cure is not this one. The run stops there and the record goes to the user.
- **A share's scan reading under 90% of its share**, which would mean the kernel's pacing and the
  unsent bound together cost a scan throughput the share does not account for.
- **The insert p99 moving with the share when the read p99 does not**, which would put the insert's
  rise in the exit on something other than the link.
