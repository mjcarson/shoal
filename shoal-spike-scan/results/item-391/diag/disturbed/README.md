# Rounds 3 and 4, disturbed

These rounds' captures are kept and read by nothing. From 08:15:30 UTC, eleven minutes into round 3,
until round 4 ended, a sampler of titan's NIC queue (`/sys/class/net/enp3s0/queues/tx-0/byte_queue_limits`)
ran on titan as an unpinned shell loop, forking a `date` and two `cat`s ten times a second on any of
titan's cpus, the shards' among them. Every arm of those rounds, the control's too, had the cell's read
p99 near 2 ms before its scan where rounds 1 and 2 had 0.46. The sampler's own figures (`../ping/titan-bql.log.xz`)
are kept for what they show of the NIC's queue, not for the cell beside them.
