# X41: predictions

Written 2026-11-15, before any run, on the build at 60e2696c with `shoal-spike hop` added.

The method's first half (`shoal-spike hop`): two glommio executors pinned to two cores, a host that fills a 4 MiB body
as an encode would and either writes it to a loopback connection of its own (`here`) or hands it over a kanal channel
to a writer that writes it to its own (`hop`), in 256 KiB data frames behind a 32-byte head, to a sink on a third cpu.
Eight rounds of a GiB a side, the sides' order alternating. On europa (Zen 4, cores of one CCD) and on titan (Zen1,
built for znver1), its tmdb node stopped and its governor at `performance` for the run. The rule
([X41](../../../docs/src/future-work/scans/spikes.md#x41-a-scan-answers-hop-between-shards-priced)): the lab's spike
build is made only if the hopped write costs at least 1.25 times the other's and the difference is at least 2% of a
Zen1 core at the default link share's rate, 31.25 MB a second.

1. **The hop costs 1.0 to 1.1 times a write where the body was filled**, on both hosts. A 4 MiB body is past either
   core's L2, so the writer reads most of it from the L3 the two cores share, as the host would.
2. **The hop's own handing over and taking is under a millisecond of cpu a GiB**: 256 bodies, a few microseconds each.
3. **The difference is under 0.5% of a Zen1 core** at 31.25 MB a second.

If 1 and 3 hold, measured, not taken: the lab's spike build is not made.
