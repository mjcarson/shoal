# O169's report

What a paced walk's archive reads fault, by where their buffers are freed, and why F134's paced walk that handed its
records out was 2% slower
([O169](../../../docs/src/appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight)).
Every run was on europa (Ryzen 9 7945HX, the governor at `performance`, the tmdb node and the maintenance timers
held and put back, reef.service untouched), its rows on the Optane, between 2026-11-29 and 2026-11-30. The data is
`../shoal-benchmarks/shoal-spike-scan/results/o169/`; the predictions, written before the run, are `predictions.md`
beside this file.

## What each part is

| Part | What ran | Data |
| --- | --- | --- |
| [Today's build](#o169s-figures) | `shoal/tests/read_faults.rs` at a2f4320c: E4's table read four ways by nodes of four shards on cores 8 to 11 (one shard on core 8), at the product's pace and at the device's share; side A at mimalloc's default purge delay, side B at 100 ms; four timed rounds ABBA, then a traced round of each side | `runs/` |
| [Rows written together](#rows-written-every-tablet-at-once) | The same, one round of side A, every tablet's rows written at once (`SHOAL_READ_FAULTS_LOAD=together`), so a page's reads are short runs | `together/` |
| [F134's own binaries](#x19s-e4-from-f134s-own-binaries) | X19's E4 filter leg from the binaries F134's run built, before (bb09726f) and after (6ea6f770), each with X19's spike commits, its shards on cores 1 to 4: four rounds ABBA, then a traced round of each, every fault counted a second | `x19-control/` |
| [Today's build on X19's cores](#todays-build-on-x19s-cores) | Today's build again, its shards on cores 1 to 4 as X19's were, `walk` and `kept-none` at the product's pace, one run a side | `placed/` |

## What was found

- **F134's gap reproduces on today's europa and is fresh pages pinned as its reads were issued.** F134's product
  arm kept the device busy 1,084 µs a MiB read [1,079, 1,089], its drop arm 1,046 [1,045, 1,046] and the build
  before's product arm 1,050 [1,049, 1,051], its pages waiting 28.7 ms for their pace against 27.6 and 27.4: every
  range disjoint. Traced, F134's product arm took 36.9 pins a MiB on its shards (a fault taken by `get_user_pages`,
  pinning a read's buffer for the device), 45 µs a MiB of them, its drop arm 2.4 and 3.3 µs, the build before none.
  The extra 42 µs a MiB of pinning covers the extra 38 µs a MiB of busy time, which is the rule's "at least half".
- **Today's build no longer pays it.** At the product's pace a walk handing its records out keeps its device busy
  524 µs a MiB [515, 533] against 550 [535, 557] for a client's scan whose shard drops every record, and 531
  [525, 535] against 548 [541, 561] at 100 ms: the walk 3 to 5% *less* busy, disjoint on both sides. Every arm's
  shards took under 1.5 minor faults a MiB, under one pin a MiB traced, all their faults under 3 µs a MiB against about
  550 µs of busy time, and no read went to an io_uring worker. At the product's pace the 100 MiB a second ceiling
  holds every arm (11.8 to 11.9 s); at the share the walk and the scan keeping nothing overlap (8.66 against 8.75 s).
- **A scan over the wire does not pay.** A scan in partitions, its buffers freed by whichever executor wrote its
  body, overlaps the scan keeping nothing on side B (665 [530, 738] against 548), and its shards' faults stay under
  1.5 a MiB. By the rule written before the run, the pool is not taken and no O200 is filed.
- **Busy time a MiB has halved since F134**, 1,050 to about 530 on the same layout and reads, and **it is not the
  shards' cores**: today's build on X19's cores 1 to 4 is as busy a MiB as on cores 8 to 11. What halved it, the code
  since F134 or the harness (X19's driver and spike build against `read_faults.rs`), is not attributed.
- **A node of one shard keeps its device busy 1.37 to 1.39 times as long a MiB** as four shards' scan keeping
  nothing (`partitions-1`, disjoint at the product's pace on both sides, 1.29 to 1.31 at the share), with no more
  faults: not attributed.
- The interleaved layout's one round had the walk 5% busier a MiB than the scan keeping nothing, under 3 faults a
  MiB: one round, not a result.

## The predictions

| Prediction | Held? |
| --- | --- |
| 1. `walk` busier a MiB than `kept-none`, disjoint, on side A, by 2 to 5% | **At F134 only.** F134's product arm is 3.7% busier than its drop arm, disjoint; today's walk is 4.8% *less* busy, disjoint |
| 2. `walk`'s shards take about one fault a 4 KiB page more than `kept-none`'s, 200 to 256 a MiB | **No.** F134's product arm took 37 pins and 27 touches a MiB on its shards against its drop arm's 2.4 and 7.3, about 54 more, a fifth of what was predicted; today's arms take under 1.5 a MiB each |
| 3. Traced, those faults are pins where the reads are issued, at least half of `walk`'s extra busy time | **At F134 only**, and wholly: 42 µs a MiB of extra pinning against 38 µs a MiB of extra busy time, on the shards, none on io_uring's workers |
| 4. Side B narrows `walk`'s extra faults and busy time but does not close them | **No**: today's build has none to narrow, and the sides overlap in every arm's busy time |
| 5. `partitions` pays as `walk` does; `partitions-1` paces as `kept-none` | **No**: `partitions` overlaps `kept-none`, and `partitions-1` is 37 to 39% busier a MiB, disjoint, with no more faults |
| 6. A scan over the wire pays at a deployed node's purge delay, and the pool is warranted: O200 | **No**: nothing pays, so the pool is not taken |

## O169's figures

Timed rounds: 4 (1, 2, 3, 4). A figure is the median of the rounds with its range in brackets.

### At the product's pace, its ceiling of 100 MiB a second holding the Optane

#### Side A: mimalloc's default purge delay

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Seconds | 11.85 [11.84, 11.89] | 11.85 [11.84, 11.89] | 11.85 [11.85, 11.89] | 11.86 [11.84, 11.88] |
| Busy, µs a MiB | 523.6 [515.1, 533.2] | 550.2 [534.6, 557.1] | 531.3 [509.7, 660.5] | 751.2 [748.4, 772.2] |
| Pace waits, µs a MiB | 1.902e+04 [1.87e+04, 1.905e+04] | 1.902e+04 [1.876e+04, 1.904e+04] | 1.858e+04 [1.85e+04, 1.861e+04] | 1.847e+04 [1.846e+04, 1.848e+04] |
| Pace waits, µs a page | 2.066e+04 [2.039e+04, 2.07e+04] | 2.035e+04 [2.015e+04, 2.038e+04] | 1.991e+04 [1.981e+04, 1.992e+04] | 1.98e+04 [1.975e+04, 1.983e+04] |
| Learned cost, ps a byte | 552.5 [528, 596] | 517.5 [481, 560] | 546.5 [500, 611] | 677 [612, 703] |
| Shards' minor faults a MiB | 0.3646 [0.005153, 1.118] | 0.3088 [0.04536, 0.8591] | 0.7076 [0.1726, 1.368] | 0.8815 [0.1772, 1.441] |
| io workers' minor faults a MiB | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Shards' cpu, ms a MiB | 1.048 [1.019, 1.069] | 1.063 [1.046, 1.094] | 1.54 [1.434, 1.579] | 1.295 [1.289, 1.307] |
| io workers' cpu, ms a MiB | 7.024e-05 [5.996e-05, 9.327e-05] | 6.111e-05 [5.845e-05, 6.426e-05] | 6.189e-05 [6.006e-05, 6.511e-05] | 1.482e-05 [1.4e-05, 1.719e-05] |
| Scan pages | 1072 [1072, 1072] | 1088 [1088, 1088] | 1088 [1088, 1088] | 1088 [1088, 1088] |
| Scan reads | 8743 [8725, 8747] | 8836 [8821, 8841] | 8858 [8844, 8861] | 8704 [8700, 8707] |
| MiB read | 1165 [1164, 1169] | 1164 [1164, 1168] | 1164 [1164, 1168] | 1166 [1164, 1168] |

Each arm against `kept-none`, its buffers freed by the shard's merge (ratio of medians, ranges):

| Figure | walk | partitions | partitions-1 |
| --- | --- | --- | --- |
| Seconds | 1.000, overlap | 1.000, overlap | 1.001, overlap |
| Busy, µs a MiB | 0.952, below, disjoint | 0.966, overlap | 1.365, above, disjoint |
| Pace waits, µs a MiB | 1.000, overlap | 0.977, below, disjoint | 0.971, below, disjoint |
| Pace waits, µs a page | 1.015, above, disjoint | 0.978, below, disjoint | 0.973, below, disjoint |
| Learned cost, ps a byte | 1.068, overlap | 1.056, overlap | 1.308, above, disjoint |
| Shards' minor faults a MiB | 1.180, overlap | 2.291, overlap | 2.854, overlap |
| io workers' minor faults a MiB | -, overlap | -, overlap | -, overlap |
| Shards' cpu, ms a MiB | 0.987, overlap | 1.450, above, disjoint | 1.219, above, disjoint |
| io workers' cpu, ms a MiB | 1.149, overlap | 1.013, overlap | 0.243, below, disjoint |

#### Side B: a purge delay of 100 ms

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Seconds | 11.89 [11.85, 11.89] | 11.89 [11.85, 11.89] | 11.89 [11.85, 11.89] | 11.86 [11.8, 11.88] |
| Busy, µs a MiB | 530.9 [525.4, 534.9] | 548.4 [540.8, 560.6] | 665.3 [530.4, 737.6] | 761.6 [749.9, 771.6] |
| Pace waits, µs a MiB | 1.869e+04 [1.868e+04, 1.898e+04] | 1.873e+04 [1.868e+04, 1.902e+04] | 1.853e+04 [1.847e+04, 1.858e+04] | 1.847e+04 [1.846e+04, 1.847e+04] |
| Pace waits, µs a page | 2.038e+04 [2.037e+04, 2.062e+04] | 2.011e+04 [2.007e+04, 2.036e+04] | 1.987e+04 [1.984e+04, 1.995e+04] | 1.979e+04 [1.969e+04, 1.984e+04] |
| Learned cost, ps a byte | 488 [477, 524] | 488 [480, 543] | 601 [475, 649] | 622.5 [543, 729] |
| Shards' minor faults a MiB | 0.1326 [0.1215, 1.036] | 0.6548 [0.3886, 0.9891] | 0.4793 [0.0462, 0.9805] | 0.7579 [0.293, 1.097] |
| io workers' minor faults a MiB | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Shards' cpu, ms a MiB | 1.062 [1.04, 1.087] | 1.085 [1.068, 1.109] | 1.397 [1.291, 1.565] | 1.296 [1.276, 1.314] |
| io workers' cpu, ms a MiB | 6.545e-05 [6.323e-05, 7.275e-05] | 5.631e-05 [5.149e-05, 6.142e-05] | 6.819e-05 [6.471e-05, 8.329e-05] | 1.502e-05 [1.391e-05, 1.696e-05] |
| Scan pages | 1072 [1072, 1072] | 1088 [1088, 1088] | 1088 [1088, 1088] | 1088 [1088, 1088] |
| Scan reads | 8741 [8731, 8751] | 8834 [8824, 8844] | 8856 [8846, 8864] | 8704 [8696, 8715] |
| MiB read | 1169 [1165, 1169] | 1169 [1165, 1169] | 1169 [1165, 1169] | 1166 [1160, 1168] |

Each arm against `kept-none`, its buffers freed by the shard's merge (ratio of medians, ranges):

| Figure | walk | partitions | partitions-1 |
| --- | --- | --- | --- |
| Seconds | 1.000, overlap | 1.000, overlap | 0.997, overlap |
| Busy, µs a MiB | 0.968, below, disjoint | 1.213, overlap | 1.389, above, disjoint |
| Pace waits, µs a MiB | 0.998, overlap | 0.989, below, disjoint | 0.986, below, disjoint |
| Pace waits, µs a page | 1.013, above, disjoint | 0.988, below, disjoint | 0.984, below, disjoint |
| Learned cost, ps a byte | 1.000, overlap | 1.232, overlap | 1.276, overlap |
| Shards' minor faults a MiB | 0.202, overlap | 0.732, overlap | 1.157, overlap |
| io workers' minor faults a MiB | -, overlap | -, overlap | -, overlap |
| Shards' cpu, ms a MiB | 0.979, overlap | 1.287, above, disjoint | 1.194, above, disjoint |
| io workers' cpu, ms a MiB | 1.162, above, disjoint | 1.211, above, disjoint | 0.267, below, disjoint |

#### Side B against side A, each arm (ratio of medians, ranges)

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | --- | --- | --- | --- |
| Seconds | 1.004, overlap | 1.004, overlap | 1.004, overlap | 1.000, overlap |
| Busy, µs a MiB | 1.014, overlap | 0.997, overlap | 1.252, overlap | 1.014, overlap |
| Pace waits, µs a MiB | 0.983, overlap | 0.984, overlap | 0.997, overlap | 1.000, overlap |
| Pace waits, µs a page | 0.986, overlap | 0.988, overlap | 0.998, overlap | 1.000, overlap |
| Learned cost, ps a byte | 0.883, below, disjoint | 0.943, overlap | 1.100, overlap | 0.919, overlap |
| Shards' minor faults a MiB | 0.364, overlap | 2.120, overlap | 0.677, overlap | 0.860, overlap |
| io workers' minor faults a MiB | -, overlap | -, overlap | -, overlap | -, overlap |
| Shards' cpu, ms a MiB | 1.013, overlap | 1.021, overlap | 0.907, overlap | 1.000, overlap |
| io workers' cpu, ms a MiB | 0.932, overlap | 0.922, overlap | 1.102, overlap | 1.013, overlap |

### At the ceiling lifted, the device's share of busy time holding it, as it held E4

#### Side A: mimalloc's default purge delay

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Seconds | 8.659 [8.568, 8.787] | 8.753 [8.693, 8.808] | 9.144 [8.592, 9.913] | 11.33 [11.29, 11.48] |
| Busy, µs a MiB | 567.1 [558.7, 574.7] | 572.2 [567.3, 577.3] | 598.1 [560.1, 647.7] | 738.3 [734.7, 749.1] |
| Pace waits, µs a MiB | 1.354e+04 [1.315e+04, 1.375e+04] | 1.358e+04 [1.339e+04, 1.372e+04] | 1.386e+04 [1.288e+04, 1.518e+04] | 1.759e+04 [1.75e+04, 1.786e+04] |
| Pace waits, µs a page | 1.471e+04 [1.435e+04, 1.494e+04] | 1.453e+04 [1.438e+04, 1.468e+04] | 1.482e+04 [1.383e+04, 1.625e+04] | 1.886e+04 [1.879e+04, 1.91e+04] |
| Learned cost, ps a byte | 556.5 [483, 581] | 482.5 [478, 512] | 537 [477, 587] | 621.5 [600, 813] |
| Shards' minor faults a MiB | 0.3684 [0.0678, 0.7961] | 0.6025 [0.4493, 0.9579] | 0.6799 [0.05068, 1.065] | 0.437 [0.1641, 0.7244] |
| io workers' minor faults a MiB | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Shards' cpu, ms a MiB | 0.9893 [0.9771, 1.003] | 1.037 [1.014, 1.048] | 1.438 [1.36, 1.52] | 1.27 [1.26, 1.279] |
| io workers' cpu, ms a MiB | 4.487e-05 [3.193e-05, 4.657e-05] | 4.154e-05 [3.796e-05, 4.558e-05] | 4.196e-05 [3.184e-05, 5.712e-05] | 2.519e-05 [1.453e-05, 3.841e-05] |
| Scan pages | 1072 [1072, 1072] | 1088 [1088, 1088] | 1088 [1088, 1088] | 1088 [1088, 1088] |
| Scan reads | 8743 [8725, 8747] | 8836 [8821, 8841] | 8858 [8844, 8861] | 8704 [8700, 8707] |
| MiB read | 1165 [1164, 1169] | 1164 [1164, 1168] | 1164 [1164, 1168] | 1166 [1164, 1168] |

Each arm against `kept-none`, its buffers freed by the shard's merge (ratio of medians, ranges):

| Figure | walk | partitions | partitions-1 |
| --- | --- | --- | --- |
| Seconds | 0.989, overlap | 1.045, overlap | 1.295, above, disjoint |
| Busy, µs a MiB | 0.991, overlap | 1.045, overlap | 1.290, above, disjoint |
| Pace waits, µs a MiB | 0.997, overlap | 1.021, overlap | 1.296, above, disjoint |
| Pace waits, µs a page | 1.012, overlap | 1.020, overlap | 1.298, above, disjoint |
| Learned cost, ps a byte | 1.153, overlap | 1.113, overlap | 1.288, above, disjoint |
| Shards' minor faults a MiB | 0.611, overlap | 1.128, overlap | 0.725, overlap |
| io workers' minor faults a MiB | -, overlap | -, overlap | -, overlap |
| Shards' cpu, ms a MiB | 0.954, below, disjoint | 1.387, above, disjoint | 1.225, above, disjoint |
| io workers' cpu, ms a MiB | 1.080, overlap | 1.010, overlap | 0.606, overlap |

#### Side B: a purge delay of 100 ms

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Seconds | 8.702 [8.55, 8.817] | 8.694 [8.627, 8.713] | 8.602 [8.568, 11.37] | 11.39 [11.37, 11.44] |
| Busy, µs a MiB | 567.2 [560.2, 574.7] | 567.5 [564.9, 569] | 562.2 [558.6, 739] | 742.7 [741.2, 745] |
| Pace waits, µs a MiB | 1.345e+04 [1.314e+04, 1.355e+04] | 1.34e+04 [1.33e+04, 1.341e+04] | 1.291e+04 [1.282e+04, 1.76e+04] | 1.771e+04 [1.766e+04, 1.776e+04] |
| Pace waits, µs a page | 1.464e+04 [1.433e+04, 1.478e+04] | 1.437e+04 [1.429e+04, 1.44e+04] | 1.385e+04 [1.377e+04, 1.89e+04] | 1.895e+04 [1.891e+04, 1.904e+04] |
| Learned cost, ps a byte | 483 [479, 556] | 501 [471, 556] | 540.5 [454, 564] | 631.5 [568, 657] |
| Shards' minor faults a MiB | 0.4422 [0.0661, 0.5772] | 0.2888 [0.07384, 0.4372] | 0.1598 [0.06588, 0.5932] | 0.2913 [0.1624, 0.9784] |
| io workers' minor faults a MiB | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Shards' cpu, ms a MiB | 1.01 [0.9793, 1.027] | 1.017 [0.9997, 1.045] | 1.45 [1.276, 1.472] | 1.273 [1.266, 1.293] |
| io workers' cpu, ms a MiB | 4.051e-05 [4.014e-05, 4.956e-05] | 3.489e-05 [3.36e-05, 4.1e-05] | 4.323e-05 [3.896e-05, 6.587e-05] | 2.589e-05 [1.411e-05, 3.556e-05] |
| Scan pages | 1072 [1072, 1072] | 1088 [1088, 1088] | 1088 [1088, 1088] | 1088 [1088, 1088] |
| Scan reads | 8741 [8731, 8751] | 8834 [8824, 8844] | 8856 [8846, 8864] | 8704 [8696, 8715] |
| MiB read | 1169 [1165, 1169] | 1169 [1165, 1169] | 1169 [1165, 1169] | 1166 [1160, 1168] |

Each arm against `kept-none`, its buffers freed by the shard's merge (ratio of medians, ranges):

| Figure | walk | partitions | partitions-1 |
| --- | --- | --- | --- |
| Seconds | 1.001, overlap | 0.989, overlap | 1.310, above, disjoint |
| Busy, µs a MiB | 0.999, overlap | 0.991, overlap | 1.309, above, disjoint |
| Pace waits, µs a MiB | 1.004, overlap | 0.964, overlap | 1.321, above, disjoint |
| Pace waits, µs a page | 1.019, overlap | 0.964, overlap | 1.319, above, disjoint |
| Learned cost, ps a byte | 0.964, overlap | 1.079, overlap | 1.260, above, disjoint |
| Shards' minor faults a MiB | 1.531, overlap | 0.553, overlap | 1.009, overlap |
| io workers' minor faults a MiB | -, overlap | -, overlap | -, overlap |
| Shards' cpu, ms a MiB | 0.992, overlap | 1.425, above, disjoint | 1.251, above, disjoint |
| io workers' cpu, ms a MiB | 1.161, overlap | 1.239, overlap | 0.742, overlap |

#### Side B against side A, each arm (ratio of medians, ranges)

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | --- | --- | --- | --- |
| Seconds | 1.005, overlap | 0.993, overlap | 0.941, overlap | 1.005, overlap |
| Busy, µs a MiB | 1.000, overlap | 0.992, overlap | 0.940, overlap | 1.006, overlap |
| Pace waits, µs a MiB | 0.994, overlap | 0.987, overlap | 0.932, overlap | 1.007, overlap |
| Pace waits, µs a page | 0.996, overlap | 0.989, overlap | 0.934, overlap | 1.005, overlap |
| Learned cost, ps a byte | 0.868, overlap | 1.038, overlap | 1.007, overlap | 1.016, overlap |
| Shards' minor faults a MiB | 1.200, overlap | 0.479, below, disjoint | 0.235, overlap | 0.667, overlap |
| io workers' minor faults a MiB | -, overlap | -, overlap | -, overlap | -, overlap |
| Shards' cpu, ms a MiB | 1.021, overlap | 0.981, overlap | 1.008, overlap | 1.003, overlap |
| io workers' cpu, ms a MiB | 0.903, overlap | 0.840, overlap | 1.030, overlap | 1.028, overlap |

### The traced rounds: every fault in `handle_mm_fault`, a pin (no registers) apart from a touch

One round a side; its timings are the tracer's as much as the arm's, and are not compared.

#### Side A, at the product's pace, its ceiling of 100 MiB a second holding the Optane

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Shards' pins a MiB | 0.0876 | 0.1649 | 0.02835 | 0.4063 |
| Shards' pins, µs a MiB | 0.1328 | 0.2432 | 0.04192 | 0.5911 |
| Shards' touches a MiB | 0.2688 | 0.4699 | 0.2088 | 0.7679 |
| Shards' touches, µs a MiB | 0.6209 | 0.9941 | 0.7244 | 1.288 |
| io workers' pins a MiB | 0 | 0 | 0 | 0 |
| io workers' pins, µs a MiB | 0 | 0 | 0 | 0 |
| io workers' touches a MiB | 0 | 0 | 0 | 0 |
| Client's touches a MiB | 0 | 0.05412 | 5.089 | 15.97 |
| Busy, µs a MiB (traced) | 540.1 | 541.9 | 667.8 | 771.8 |

#### Side B, at the product's pace, its ceiling of 100 MiB a second holding the Optane

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Shards' pins a MiB | 0.6056 | 0.2011 | 0.3671 | 0.3664 |
| Shards' pins, µs a MiB | 0.912 | 0.3495 | 0.6399 | 0.544 |
| Shards' touches a MiB | 1.031 | 0.4877 | 1.177 | 0.625 |
| Shards' touches, µs a MiB | 1.724 | 0.9925 | 1.962 | 1.121 |
| io workers' pins a MiB | 0 | 0 | 0 | 0 |
| io workers' pins, µs a MiB | 0 | 0 | 0 | 0 |
| io workers' touches a MiB | 0 | 0 | 0 | 0 |
| Client's touches a MiB | 0 | 0.01968 | 2.843 | 10.28 |
| Busy, µs a MiB (traced) | 543.6 | 553.2 | 540.9 | 745.4 |

#### Side A, at the ceiling lifted, the device's share of busy time holding it, as it held E4

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Shards' pins a MiB | 0.4629 | 0.03436 | 0.09364 | 0.03178 |
| Shards' pins, µs a MiB | 0.744 | 0.05146 | 0.1958 | 0.04475 |
| Shards' touches a MiB | 0.7643 | 0.0524 | 0.5498 | 0.1477 |
| Shards' touches, µs a MiB | 1.156 | 0.4589 | 1.047 | 0.4645 |
| io workers' pins a MiB | 0 | 0 | 0 | 0 |
| io workers' pins, µs a MiB | 0 | 0 | 0 | 0 |
| io workers' touches a MiB | 0 | 0 | 0 | 0 |
| Client's touches a MiB | 0 | 0.0567 | 7.216 | 12.12 |
| Busy, µs a MiB (traced) | 577.5 | 575.9 | 646.5 | 739.3 |

#### Side B, at the ceiling lifted, the device's share of busy time holding it, as it held E4

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Shards' pins a MiB | 0.1882 | 0.08642 | 0.09926 | 0.5822 |
| Shards' pins, µs a MiB | 0.2699 | 0.1381 | 0.1593 | 0.8613 |
| Shards' touches a MiB | 0.4439 | 0.2336 | 0.3397 | 0.5436 |
| Shards' touches, µs a MiB | 0.8846 | 0.692 | 0.8772 | 1.05 |
| io workers' pins a MiB | 0 | 0 | 0 | 0 |
| io workers' pins, µs a MiB | 0 | 0 | 0 | 0 |
| io workers' touches a MiB | 0 | 0 | 0 | 0 |
| Client's touches a MiB | 0 | 0.05562 | 4.248 | 3.614 |
| Busy, µs a MiB (traced) | 556.6 | 564.7 | 630.3 | 746.4 |


## Rows written every tablet at once

One round of side A with `SHOAL_READ_FAULTS_LOAD=together`, every tablet's rows written at once, so a page's reads are short runs over every archive (115,000 scan reads a walk where the layout above makes 8,700). With one round a range is a point, so "disjoint" below says nothing; it is kept as it was printed.

### At the product's pace, its ceiling of 100 MiB a second holding the Optane

#### Side A: mimalloc's default purge delay

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Seconds | 16.43 [16.43, 16.43] | 16.26 [16.26, 16.26] | 16.28 [16.28, 16.28] | 16.58 [16.58, 16.58] |
| Busy, µs a MiB | 991 [991, 991] | 941.1 [941.1, 941.1] | 963.1 [963.1, 963.1] | 998.6 [998.6, 998.6] |
| Pace waits, µs a MiB | 2.485e+04 [2.485e+04, 2.485e+04] | 2.506e+04 [2.506e+04, 2.506e+04] | 2.448e+04 [2.448e+04, 2.448e+04] | 2.494e+04 [2.494e+04, 2.494e+04] |
| Pace waits, µs a page | 2.905e+04 [2.905e+04, 2.905e+04] | 2.863e+04 [2.863e+04, 2.863e+04] | 2.797e+04 [2.797e+04, 2.797e+04] | 2.862e+04 [2.862e+04, 2.862e+04] |
| Learned cost, ps a byte | 833 [833, 833] | 687 [687, 687] | 759 [759, 759] | 797 [797, 797] |
| Shards' minor faults a MiB | 2.936 [2.936, 2.936] | 0.4039 [0.4039, 0.4039] | 18.24 [18.24, 18.24] | 3.219 [3.219, 3.219] |
| io workers' minor faults a MiB | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Shards' cpu, ms a MiB | 1.872 [1.872, 1.872] | 1.842 [1.842, 1.842] | 2.244 [2.244, 2.244] | 2.096 [2.096, 2.096] |
| io workers' cpu, ms a MiB | 9.462e-05 [9.462e-05, 9.462e-05] | 8.15e-05 [8.15e-05, 8.15e-05] | 8.291e-05 [8.291e-05, 8.291e-05] | 1.883e-05 [1.883e-05, 1.883e-05] |
| Scan pages | 1072 [1072, 1072] | 1088 [1088, 1088] | 1088 [1088, 1088] | 1088 [1088, 1088] |
| Scan reads | 1.148e+05 [1.148e+05, 1.148e+05] | 1.15e+05 [1.15e+05, 1.15e+05] | 1.154e+05 [1.154e+05, 1.154e+05] | 1.227e+05 [1.227e+05, 1.227e+05] |
| MiB read | 1253 [1253, 1253] | 1243 [1243, 1243] | 1243 [1243, 1243] | 1249 [1249, 1249] |

Each arm against `kept-none`, its buffers freed by the shard's merge (ratio of medians, ranges):

| Figure | walk | partitions | partitions-1 |
| --- | --- | --- | --- |
| Seconds | 1.011, above, disjoint | 1.001, above, disjoint | 1.020, above, disjoint |
| Busy, µs a MiB | 1.053, above, disjoint | 1.023, above, disjoint | 1.061, above, disjoint |
| Pace waits, µs a MiB | 0.992, below, disjoint | 0.977, below, disjoint | 0.995, below, disjoint |
| Pace waits, µs a page | 1.015, above, disjoint | 0.977, below, disjoint | 1.000, below, disjoint |
| Learned cost, ps a byte | 1.213, above, disjoint | 1.105, above, disjoint | 1.160, above, disjoint |
| Shards' minor faults a MiB | 7.268, above, disjoint | 45.159, above, disjoint | 7.971, above, disjoint |
| io workers' minor faults a MiB | -, overlap | -, overlap | -, overlap |
| Shards' cpu, ms a MiB | 1.016, above, disjoint | 1.218, above, disjoint | 1.138, above, disjoint |
| io workers' cpu, ms a MiB | 1.161, above, disjoint | 1.017, above, disjoint | 0.231, below, disjoint |

### At the ceiling lifted, the device's share of busy time holding it, as it held E4

#### Side A: mimalloc's default purge delay

| Figure | walk | kept-none | partitions | partitions-1 |
| --- | ---: | ---: | ---: | ---: |
| Seconds | 16.06 [16.06, 16.06] | 15.62 [15.62, 15.62] | 15.65 [15.65, 15.65] | 16.29 [16.29, 16.29] |
| Busy, µs a MiB | 970.2 [970.2, 970.2] | 952 [952, 952] | 954.3 [954.3, 954.3] | 988 [988, 988] |
| Pace waits, µs a MiB | 2.43e+04 [2.43e+04, 2.43e+04] | 2.405e+04 [2.405e+04, 2.405e+04] | 2.344e+04 [2.344e+04, 2.344e+04] | 2.451e+04 [2.451e+04, 2.451e+04] |
| Pace waits, µs a page | 2.841e+04 [2.841e+04, 2.841e+04] | 2.747e+04 [2.747e+04, 2.747e+04] | 2.678e+04 [2.678e+04, 2.678e+04] | 2.812e+04 [2.812e+04, 2.812e+04] |
| Learned cost, ps a byte | 816 [816, 816] | 682 [682, 682] | 765 [765, 765] | 791 [791, 791] |
| Shards' minor faults a MiB | 0.0007979 [0.0007979, 0.0007979] | 1.322 [1.322, 1.322] | 1.484 [1.484, 1.484] | 0.8289 [0.8289, 0.8289] |
| io workers' minor faults a MiB | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Shards' cpu, ms a MiB | 1.824 [1.824, 1.824] | 1.822 [1.822, 1.822] | 2.338 [2.338, 2.338] | 2.072 [2.072, 2.072] |
| io workers' cpu, ms a MiB | 9.112e-05 [9.112e-05, 9.112e-05] | 8.098e-05 [8.098e-05, 8.098e-05] | 8.078e-05 [8.078e-05, 8.078e-05] | 1.725e-05 [1.725e-05, 1.725e-05] |
| Scan pages | 1072 [1072, 1072] | 1088 [1088, 1088] | 1088 [1088, 1088] | 1088 [1088, 1088] |
| Scan reads | 1.148e+05 [1.148e+05, 1.148e+05] | 1.15e+05 [1.15e+05, 1.15e+05] | 1.154e+05 [1.154e+05, 1.154e+05] | 1.227e+05 [1.227e+05, 1.227e+05] |
| MiB read | 1253 [1253, 1253] | 1243 [1243, 1243] | 1243 [1243, 1243] | 1249 [1249, 1249] |

Each arm against `kept-none`, its buffers freed by the shard's merge (ratio of medians, ranges):

| Figure | walk | partitions | partitions-1 |
| --- | --- | --- | --- |
| Seconds | 1.028, above, disjoint | 1.002, above, disjoint | 1.043, above, disjoint |
| Busy, µs a MiB | 1.019, above, disjoint | 1.002, above, disjoint | 1.038, above, disjoint |
| Pace waits, µs a MiB | 1.011, above, disjoint | 0.975, below, disjoint | 1.019, above, disjoint |
| Pace waits, µs a page | 1.034, above, disjoint | 0.975, below, disjoint | 1.024, above, disjoint |
| Learned cost, ps a byte | 1.196, above, disjoint | 1.122, above, disjoint | 1.160, above, disjoint |
| Shards' minor faults a MiB | 0.001, below, disjoint | 1.123, above, disjoint | 0.627, below, disjoint |
| io workers' minor faults a MiB | -, overlap | -, overlap | -, overlap |
| Shards' cpu, ms a MiB | 1.001, above, disjoint | 1.283, above, disjoint | 1.137, above, disjoint |
| io workers' cpu, ms a MiB | 1.125, above, disjoint | 0.998, below, disjoint | 0.213, below, disjoint |


## X19's E4 from F134's own binaries

`before` is bb09726f and `after` 6ea6f770 (F134), each with X19's spike commits, as F134's run built them.
A figure is the median of the untraced rounds with its range.

### before

| Figure | product | drop_work_1m | drop_work_4m | drop_work_16m |
| --- | ---: | ---: | ---: | ---: |
| Seconds | 16.23 [16.18, 16.28] | 16.04 [16.04, 16.05] | 14.97 [14.96, 14.99] | 15.11 [15.02, 15.2] |
| Busy, µs a MiB | 1050 [1049, 1051] | 1035 [1034, 1035] | 1030 [1030, 1030] | 1040 [1040, 1040] |
| Pace wait a page, p50, ms | 27.38 [27.21, 27.54] | 27.27 [27.25, 27.3] | 101.8 [101.7, 102] | 335.2 [334.6, 335.7] |
| Reads | 8245 [8240, 8250] | 8245 [8240, 8250] | 2106 [2105, 2106] | 2100 [2100, 2100] |

### after

| Figure | product | drop_work_1m | drop_work_4m | drop_work_16m |
| --- | ---: | ---: | ---: | ---: |
| Seconds | 16.72 [16.68, 16.76] | 16.19 [16.17, 16.21] | 15.01 [15, 15.02] | 15.15 [15.02, 15.27] |
| Busy, µs a MiB | 1084 [1079, 1089] | 1046 [1045, 1046] | 1031 [1028, 1034] | 1044 [1042, 1047] |
| Pace wait a page, p50, ms | 28.68 [28.58, 28.79] | 27.6 [27.59, 27.61] | 102.7 [102.6, 102.8] | 412.9 [412.7, 413.1] |
| Reads | 8243 [8242, 8244] | 8243 [8242, 8244] | 2105 [2105, 2105] | 2105 [2105, 2105] |

### after against before, and the product's walk against its drop arm (ratio of medians, ranges)

| Figure | product, after / before | drop_work_1m, after / before | after: product / drop_work_1m |
| --- | --- | --- | --- |
| Seconds | 1.030, above, disjoint | 1.009, above, disjoint | 1.033, above, disjoint |
| Busy, µs a MiB | 1.032, above, disjoint | 1.010, above, disjoint | 1.037, above, disjoint |
| Pace wait a page, p50, ms | 1.048, above, disjoint | 1.012, above, disjoint | 1.039, above, disjoint |

### The traced rounds: every fault in `handle_mm_fault` in each arm's window, a MiB read

Each of X19's lines is stamped with the second it came and its arm's window is that second less its walk's wall; 
a second's faults count toward the arm whose window holds the second's end. One round a side.

| Side | Arm | Busy, µs a MiB (traced) | Shards' pins a MiB | Their µs a MiB | Shards' touches a MiB | Their µs a MiB | io workers' pins a MiB | Driver's touches a MiB |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| after | product | 1127 | 36.89 | 45.29 | 26.88 | 36.82 | 0.00 | 0.00 |
| after | drop_work_1m | 1063 | 2.42 | 3.31 | 7.28 | 9.35 | 0.00 | 0.00 |
| after | drop_work_4m | 1038 | 3.68 | 4.93 | 13.52 | 17.32 | 0.00 | 0.00 |
| after | drop_work_16m | 1080 | 28.49 | 36.40 | 11.72 | 18.15 | 0.00 | 0.00 |
| before | drop_work_16m | 1038 | 0.00 | 0.00 | 60.29 | 77.88 | 0.00 | 1.56 |
| before | drop_work_4m | 1027 | 0.00 | 0.00 | 69.62 | 84.00 | 0.00 | 0.00 |
| before | drop_work_1m | 1036 | 0.00 | 0.00 | 107.00 | 125.95 | 0.00 | 0.00 |
| before | product | 1055 | 0.00 | 0.00 | 99.36 | 134.23 | 0.00 | 0.00 |


## Today's build on X19's cores

Today's build (a2f4320c) again, its shards on cores 1 to 4 as X19's were (`RUN=placed`, `exclude_cores` 0 and 5 to 15, the test's threads on cpus 8-11 and 24-27), `walk` and `kept-none` at the product's pace, one run a side (2026-11-30). Its busy time a MiB is what the run on cores 8 to 11 gives, about half F134's, so the shards' cores did not halve it, and the walk is again the less busy.

| Side | Arm | Pace | Seconds | MiB read | Busy, µs a MiB | Pace waits, µs a MiB | Shards' minor faults a MiB | Scan pages |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A, default | walk | product | 11.85 | 1165 | 512 | 18726 | 0.2 | 1072 |
| A, default | kept-none | product | 11.85 | 1164 | 543 | 18802 | 0.4 | 1088 |
| B, 100 ms | kept-none | product | 11.85 | 1164 | 553 | 18707 | 0.1 | 1088 |
| B, 100 ms | walk | product | 11.85 | 1165 | 519 | 18728 | 0.1 | 1072 |
