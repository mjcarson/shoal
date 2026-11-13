# Round 1's control, disturbed

This arm's captures are kept and read by nothing. From 20:00:17 to 20:00:25 UTC, inside its middle window
(19:59:51 to 20:01:31), a check of mine meant to compile `item-391-fsync.bt` without running it
(`bpftrace --emit-elf`) attached its probes and ran them: `sched_wakeup` and `sched_switch` on every one of
titan's cpus, its fsync probes matching nothing. The arm's middle window also held ten seconds whose node insert
p99 passed 80 ms (81 to 276 ms), from about 181 s into the arm, before the check as well as after it; no other
arm of this run held more than two, and the stages run's controls none. Its insert p99 during is 49.0 ms against
39.3 before, where the run's other controls are flat.

One `sudo cat` of the node's `/proc/<pid>/environ`, pinned to the sampler's cpu, read the node of round 1's
`ctldl` to show the switch reached it; that arm is kept.
