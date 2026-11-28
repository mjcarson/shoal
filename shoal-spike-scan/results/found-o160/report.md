## cell-r1-A-cell rw50/b1/none, 120 s measured
### europa: its own get p99 0.12 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 881238 | 807.4 | 8192 | 0.988 |
| wait:query | 168823 | 14.9 | 64 | 0.003 |
| message:Query | 168823 | 7.2 | 16 | 0.002 |
| message:Client | 168823 | 3.6 | 16 | 0.001 |
| message:Apply | 195669 | 2.9 | 16 | 0.001 |
| message:Replication | 255640 | 2.2 | 8 | 0.001 |
| loop:sweep | 881238 | 0.6 | 8 | 0.001 |
| wait:client | 168823 | 2.5 | 32 | 0.001 |
| message:Tick | 1434 | 181.3 | 512 | 0.000 |
| tick:report | 1434 | 169.8 | 512 | 0.000 |
| count:evictable-partitions | 6 | 35217.0 (a count) | 65536 (a count) | - |
| count:sweep-frames | 6 | 35217.0 (a count) | 65536 (a count) | - |
| message:Proposed | 90139 | 2.1 | 8 | 0.000 |
| checkpoint:step | 2178 | 51.3 | 512 | 0.000 |
| loop:yield | 881238 | 0.1 | 1 | 0.000 |
| count:tick-groups | 1434 | 60.0 (a count) | 64 (a count) | - |
| sweep:judge | 195825 | 0.4 | 4 | 0.000 |
| loop:memory | 881238 | 0.1 | 1 | 0.000 |
| loop:idle-steps | 881238 | 0.0 | 1 | 0.000 |
| sweep:retention | 195825 | 0.1 | 2 | 0.000 |
| sweep:frames | 195825 | 0.1 | 2 | 0.000 |
| tick:leadership | 1434 | 2.2 | 32 | 0.000 |
| tick:disk | 1434 | 1.8 | 8 | 0.000 |
| loop:flush | 881238 | 0.0 | 1 | 0.000 |
| tick:stalled | 1434 | 0.9 | 4 | 0.000 |
| message:Admin | 179 | 5.3 | 16 | 0.000 |
| loop:flushed | 881238 | 0.0 | 1 | 0.000 |
| count:segment-groups | 24 | 26.2 (a count) | 32 (a count) | - |
| tick:retired | 1434 | 0.3 | 4 | 0.000 |
| tick:restores | 1434 | 0.2 | 4 | 0.000 |
| message:MarkEvictable | 6 | 55.2 | 64 | 0.000 |
| tick:backups | 1434 | 0.2 | 4 | 0.000 |
| sweep:advance | 195825 | 0.0 | 1 | 0.000 |
| message:CheckpointWritten | 18 | 13.3 | 64 | 0.000 |
| tick:repairs | 1434 | 0.1 | 2 | 0.000 |
| compacted:move | 24 | 6.1 | 16 | 0.000 |
| message:SegmentCompacted | 6 | 24.2 | 32 | 0.000 |
| tick:snapshots | 1434 | 0.1 | 2 | 0.000 |
| tick:gathers | 1434 | 0.1 | 2 | 0.000 |
| sweep:delete | 195825 | 0.0 | 1 | 0.000 |
| tick:moves | 1434 | 0.1 | 2 | 0.000 |
| message:WalSealed | 6 | 4.8 | 8 | 0.000 |
| tick:deadlines | 1434 | 0.0 | 2 | 0.000 |
| tick:cancels | 1434 | 0.0 | 1 | 0.000 |
| compacted:segment | 24 | 0.4 | 2 | 0.000 |
| sealed:judge | 6 | 1.5 | 4 | 0.000 |
| sweep:send | 195825 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 195825 | 0.0 (a count) | 1 (a count) | - |
| tick:held-map | 1434 | 0.0 | 1 | 0.000 |
| message:other | 12 | 0.3 | 2 | 0.000 |
| tick:scrubs | 1434 | 0.0 | 1 | 0.000 |
| message:CoresProbed | 477 | 0.0 | 1 | 0.000 |
| sealed:retention | 6 | 0.3 | 2 | 0.000 |
| count:sealed-segments | 6 | 0.0 (a count) | 1 (a count) | - |
| message:NewClient | 6 | 0.0 | 1 | 0.000 |
| sealed:advance | 6 | 0.0 | 1 | 0.000 |
| sealed:delete | 6 | 0.0 | 1 | 0.000 |
| sealed:frames | 6 | 0.0 | 1 | 0.000 |
| sealed:send | 6 | 0.0 | 1 | 0.000 |

### hyperion: its own get p99 0.48 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 890239 | 655.8 | 8192 | 0.973 |
| wait:query | 138105 | 50.4 | 256 | 0.012 |
| message:Query | 138105 | 27.0 | 64 | 0.006 |
| message:Replication | 362655 | 7.7 | 32 | 0.005 |
| wait:client | 138113 | 17.2 | 128 | 0.004 |
| loop:sweep | 890239 | 2.6 | 32 | 0.004 |
| message:Client | 138113 | 13.1 | 64 | 0.003 |
| message:Apply | 189556 | 7.7 | 32 | 0.002 |
| sweep:judge | 189685 | 4.3 | 32 | 0.001 |
| message:Tick | 1200 | 460.3 | 1024 | 0.001 |
| tick:report | 1200 | 422.1 | 1024 | 0.001 |
| loop:yield | 890239 | 0.6 | 2 | 0.001 |
| message:Proposed | 60168 | 7.9 | 32 | 0.001 |
| sweep:retention | 189685 | 2.4 | 16 | 0.001 |
| sweep:frames | 189685 | 1.2 | 8 | 0.000 |
| count:evictable-partitions | 5 | 35270.2 (a count) | 65536 (a count) | - |
| loop:memory | 890239 | 0.2 | 1 | 0.000 |
| count:sweep-frames | 4 | 35276.8 (a count) | 65536 (a count) | - |
| checkpoint:step | 1740 | 69.8 | 512 | 0.000 |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| loop:idle-steps | 890239 | 0.1 | 1 | 0.000 |
| loop:flush | 890239 | 0.1 | 2 | 0.000 |
| count:sealed-frames | 1 | 35244.0 (a count) | 65536 (a count) | - |
| loop:flushed | 890239 | 0.0 | 1 | 0.000 |
| tick:disk | 1200 | 7.6 | 32 | 0.000 |
| tick:leadership | 1200 | 4.6 | 64 | 0.000 |
| tick:stalled | 1200 | 4.0 | 16 | 0.000 |
| tick:retired | 1200 | 3.3 | 16 | 0.000 |
| sweep:advance | 189685 | 0.0 | 1 | 0.000 |
| tick:restores | 1200 | 2.2 | 16 | 0.000 |
| message:WalSealed | 5 | 410.0 | 2048 | 0.000 |
| sealed:frames | 5 | 377.8 | 2048 | 0.000 |
| tick:backups | 1200 | 1.5 | 8 | 0.000 |
| tick:repairs | 1200 | 1.3 | 8 | 0.000 |
| tick:snapshots | 1200 | 1.2 | 4 | 0.000 |
| tick:gathers | 1200 | 1.1 | 8 | 0.000 |
| sweep:delete | 189685 | 0.0 | 1 | 0.000 |
| tick:moves | 1200 | 1.0 | 8 | 0.000 |
| tick:deadlines | 1200 | 1.0 | 4 | 0.000 |
| message:MarkEvictable | 5 | 168.8 | 512 | 0.000 |
| message:CheckpointWritten | 12 | 27.5 | 64 | 0.000 |
| message:CoresProbed | 405 | 0.8 | 4 | 0.000 |
| message:SegmentCompacted | 5 | 56.2 | 64 | 0.000 |
| count:segment-groups | 13 | 20.4 (a count) | 32 (a count) | - |
| compacted:move | 13 | 13.9 | 32 | 0.000 |
| tick:cancels | 1200 | 0.1 | 2 | 0.000 |
| sealed:judge | 5 | 13.4 | 32 | 0.000 |
| compacted:segment | 13 | 4.2 | 8 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 2 | 0.000 |
| message:other | 10 | 3.8 | 8 | 0.000 |
| sealed:advance | 5 | 7.6 | 64 | 0.000 |
| sweep:send | 189685 | 0.0 | 1 | 0.000 |
| sealed:retention | 5 | 3.2 | 8 | 0.000 |
| sealed:send | 5 | 1.2 | 8 | 0.000 |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 189685 | 0.0 (a count) | 1 (a count) | - |
| count:sealed-segments | 5 | 0.2 (a count) | 2 (a count) | - |
| sealed:delete | 5 | 0.0 | 1 | 0.000 |

### titan: its own get p99 0.44 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 837739 | 699.1 | 8192 | 0.976 |
| wait:query | 109345 | 50.0 | 256 | 0.009 |
| message:Query | 109345 | 26.9 | 64 | 0.005 |
| message:Replication | 370686 | 7.3 | 32 | 0.005 |
| loop:sweep | 837739 | 2.6 | 32 | 0.004 |
| wait:client | 109346 | 14.6 | 128 | 0.003 |
| message:Client | 109346 | 13.7 | 64 | 0.002 |
| message:Apply | 189055 | 7.2 | 32 | 0.002 |
| sweep:judge | 189184 | 4.1 | 16 | 0.001 |
| message:Tick | 1200 | 440.6 | 1024 | 0.001 |
| tick:report | 1200 | 405.1 | 1024 | 0.001 |
| sweep:retention | 189184 | 2.4 | 16 | 0.001 |
| message:Proposed | 57661 | 7.2 | 32 | 0.001 |
| loop:yield | 837739 | 0.4 | 1 | 0.001 |
| sweep:frames | 189184 | 1.0 | 8 | 0.000 |
| count:evictable-partitions | 5 | 35269.4 (a count) | 65536 (a count) | - |
| loop:memory | 837739 | 0.2 | 1 | 0.000 |
| checkpoint:step | 1740 | 70.7 | 512 | 0.000 |
| count:sealed-frames | 3 | 35268.0 (a count) | 65536 (a count) | - |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| count:sweep-frames | 2 | 35271.5 (a count) | 65536 (a count) | - |
| loop:idle-steps | 837739 | 0.1 | 1 | 0.000 |
| loop:flush | 837739 | 0.1 | 2 | 0.000 |
| loop:flushed | 837739 | 0.0 | 1 | 0.000 |
| tick:disk | 1200 | 7.3 | 32 | 0.000 |
| message:WalSealed | 5 | 1358.2 | 4096 | 0.000 |
| sealed:frames | 5 | 1300.8 | 4096 | 0.000 |
| tick:leadership | 1200 | 3.8 | 64 | 0.000 |
| tick:stalled | 1200 | 3.7 | 16 | 0.000 |
| tick:retired | 1200 | 3.0 | 16 | 0.000 |
| sweep:advance | 189184 | 0.0 | 1 | 0.000 |
| tick:restores | 1200 | 1.8 | 8 | 0.000 |
| tick:backups | 1200 | 1.5 | 8 | 0.000 |
| tick:snapshots | 1200 | 1.4 | 8 | 0.000 |
| tick:repairs | 1200 | 1.2 | 4 | 0.000 |
| sweep:delete | 189184 | 0.0 | 1 | 0.000 |
| tick:gathers | 1200 | 1.1 | 4 | 0.000 |
| tick:deadlines | 1200 | 0.9 | 4 | 0.000 |
| tick:moves | 1200 | 0.8 | 4 | 0.000 |
| message:MarkEvictable | 5 | 129.4 | 256 | 0.000 |
| message:CheckpointWritten | 12 | 26.6 | 64 | 0.000 |
| message:SegmentCompacted | 5 | 57.8 | 128 | 0.000 |
| count:segment-groups | 13 | 20.4 (a count) | 32 (a count) | - |
| message:CoresProbed | 404 | 0.6 | 4 | 0.000 |
| tick:cancels | 1200 | 0.2 | 2 | 0.000 |
| compacted:move | 13 | 13.6 | 32 | 0.000 |
| sealed:advance | 5 | 24.2 | 64 | 0.000 |
| sealed:retention | 5 | 10.8 | 64 | 0.000 |
| compacted:segment | 13 | 4.1 | 8 | 0.000 |
| sealed:judge | 5 | 10.4 | 16 | 0.000 |
| message:other | 10 | 3.6 | 8 | 0.000 |
| sealed:send | 5 | 3.6 | 8 | 0.000 |
| sweep:send | 189184 | 0.0 | 1 | 0.000 |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| message:NewClient | 5 | 1.4 | 4 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 1 | 0.000 |
| count:sealed-segments | 5 | 0.6 (a count) | 2 (a count) | - |
| count:sweep-segments | 189184 | 0.0 (a count) | 1 (a count) | - |
| sealed:delete | 5 | 0.0 | 1 | 0.000 |

## cell-r1-A-cell read100/b1/none, 120 s measured
### europa: its own get p99 0.09 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 32200324 | 19.0 | 128 | 0.851 |
| wait:query | 16078207 | 12.3 | 64 | 0.274 |
| wait:client | 16078186 | 6.7 | 32 | 0.149 |
| message:Query | 16078207 | 2.7 | 8 | 0.060 |
| loop:yield | 32200324 | 0.4 | 16 | 0.019 |
| message:Client | 16078186 | 0.7 | 4 | 0.015 |
| message:Tick | 1440 | 180.0 | 512 | 0.000 |
| tick:report | 1440 | 166.9 | 512 | 0.000 |
| loop:memory | 32200324 | 0.0 | 1 | 0.000 |
| message:Replication | 41821 | 2.8 | 8 | 0.000 |
| loop:flush | 32200324 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1440 | 60.0 (a count) | 64 (a count) | - |
| loop:sweep | 32200324 | 0.0 | 1 | 0.000 |
| loop:flushed | 32200324 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 32200324 | 0.0 | 1 | 0.000 |
| tick:leadership | 1440 | 2.4 | 32 | 0.000 |
| tick:disk | 1440 | 2.4 | 8 | 0.000 |
| tick:stalled | 1440 | 1.0 | 4 | 0.000 |
| tick:retired | 1440 | 0.7 | 4 | 0.000 |
| message:Admin | 178 | 5.4 | 16 | 0.000 |
| tick:restores | 1440 | 0.3 | 4 | 0.000 |
| tick:backups | 1440 | 0.2 | 4 | 0.000 |
| sweep:judge | 144 | 1.4 | 8 | 0.000 |
| sweep:retention | 144 | 1.1 | 8 | 0.000 |
| tick:snapshots | 1440 | 0.1 | 2 | 0.000 |
| tick:gathers | 1440 | 0.1 | 2 | 0.000 |
| tick:deadlines | 1440 | 0.1 | 2 | 0.000 |
| tick:repairs | 1440 | 0.1 | 2 | 0.000 |
| tick:moves | 1440 | 0.1 | 2 | 0.000 |
| tick:cancels | 1440 | 0.0 | 2 | 0.000 |
| sweep:frames | 144 | 0.1 | 2 | 0.000 |
| tick:scrubs | 1440 | 0.0 | 1 | 0.000 |
| message:other | 12 | 0.3 | 4 | 0.000 |
| message:CoresProbed | 480 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 144 | 0.0 (a count) | 1 (a count) | - |
| sweep:advance | 144 | 0.0 | 1 | 0.000 |
| sweep:delete | 144 | 0.0 | 1 | 0.000 |
| sweep:send | 144 | 0.0 | 1 | 0.000 |
| tick:held-map | 1440 | 0.0 | 1 | 0.000 |

### hyperion: its own get p99 0.21 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 10836051 | 43.4 | 256 | 0.797 |
| wait:query | 5386124 | 26.0 | 128 | 0.237 |
| wait:client | 5386166 | 13.8 | 64 | 0.126 |
| message:Query | 5386124 | 10.0 | 32 | 0.092 |
| message:Client | 5386166 | 5.0 | 32 | 0.046 |
| loop:yield | 10836051 | 1.4 | 64 | 0.025 |
| message:Replication | 62178 | 12.4 | 32 | 0.001 |
| message:Tick | 1180 | 458.3 | 1024 | 0.001 |
| tick:report | 1180 | 420.8 | 1024 | 0.001 |
| loop:flush | 10836051 | 0.0 | 2 | 0.001 |
| loop:memory | 10836051 | 0.0 | 1 | 0.001 |
| loop:sweep | 10836051 | 0.0 | 1 | 0.001 |
| loop:flushed | 10836051 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 10836051 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1180 | 72.0 (a count) | 128 (a count) | - |
| tick:disk | 1180 | 7.8 | 32 | 0.000 |
| tick:leadership | 1180 | 4.7 | 64 | 0.000 |
| tick:stalled | 1180 | 3.8 | 16 | 0.000 |
| tick:retired | 1180 | 3.4 | 16 | 0.000 |
| tick:restores | 1180 | 2.1 | 16 | 0.000 |
| tick:snapshots | 1180 | 1.5 | 16 | 0.000 |
| tick:backups | 1180 | 1.5 | 16 | 0.000 |
| tick:repairs | 1180 | 1.2 | 8 | 0.000 |
| tick:gathers | 1180 | 1.1 | 16 | 0.000 |
| tick:moves | 1180 | 0.9 | 8 | 0.000 |
| tick:deadlines | 1180 | 0.8 | 16 | 0.000 |
| sweep:judge | 120 | 5.5 | 16 | 0.000 |
| sweep:retention | 120 | 3.6 | 32 | 0.000 |
| sweep:frames | 120 | 1.4 | 8 | 0.000 |
| tick:cancels | 1180 | 0.1 | 4 | 0.000 |
| tick:scrubs | 1180 | 0.1 | 4 | 0.000 |
| message:CoresProbed | 393 | 0.1 | 4 | 0.000 |
| message:other | 10 | 3.4 | 16 | 0.000 |
| tick:held-map | 1180 | 0.0 | 1 | 0.000 |
| sweep:advance | 120 | 0.1 | 16 | 0.000 |
| sweep:delete | 120 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 120 | 0.0 (a count) | 1 (a count) | - |
| sweep:send | 120 | 0.0 | 1 | 0.000 |

### titan: its own get p99 0.24 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 7224247 | 70.1 | 512 | 0.859 |
| wait:query | 3578792 | 25.7 | 128 | 0.156 |
| wait:client | 3578886 | 13.4 | 128 | 0.082 |
| message:Query | 3578792 | 10.3 | 32 | 0.062 |
| message:Client | 3578886 | 6.0 | 32 | 0.036 |
| loop:yield | 7224247 | 1.1 | 64 | 0.014 |
| message:Replication | 64985 | 11.8 | 32 | 0.001 |
| message:Tick | 1180 | 466.9 | 1024 | 0.001 |
| tick:report | 1180 | 432.6 | 1024 | 0.001 |
| loop:flush | 7224247 | 0.1 | 2 | 0.001 |
| loop:memory | 7224247 | 0.1 | 1 | 0.001 |
| loop:sweep | 7224247 | 0.1 | 2 | 0.001 |
| loop:idle-steps | 7224247 | 0.0 | 1 | 0.000 |
| loop:flushed | 7224247 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1180 | 72.0 (a count) | 128 (a count) | - |
| tick:disk | 1180 | 7.5 | 32 | 0.000 |
| tick:leadership | 1180 | 3.9 | 64 | 0.000 |
| tick:stalled | 1180 | 3.4 | 16 | 0.000 |
| tick:retired | 1180 | 2.8 | 16 | 0.000 |
| tick:restores | 1180 | 1.7 | 8 | 0.000 |
| tick:backups | 1180 | 1.5 | 8 | 0.000 |
| tick:snapshots | 1180 | 1.3 | 16 | 0.000 |
| tick:repairs | 1180 | 1.1 | 8 | 0.000 |
| tick:gathers | 1180 | 1.1 | 16 | 0.000 |
| tick:deadlines | 1180 | 0.7 | 8 | 0.000 |
| tick:moves | 1180 | 0.6 | 4 | 0.000 |
| sweep:judge | 115 | 5.0 | 32 | 0.000 |
| sweep:retention | 115 | 4.3 | 32 | 0.000 |
| sweep:frames | 115 | 1.2 | 4 | 0.000 |
| tick:cancels | 1180 | 0.1 | 4 | 0.000 |
| sweep:delete | 115 | 0.4 | 1 | 0.000 |
| message:other | 10 | 3.1 | 8 | 0.000 |
| message:CoresProbed | 394 | 0.1 | 2 | 0.000 |
| tick:held-map | 1180 | 0.0 | 1 | 0.000 |
| tick:scrubs | 1180 | 0.0 | 2 | 0.000 |
| count:sweep-segments | 115 | 0.0 (a count) | 1 (a count) | - |
| sweep:advance | 115 | 0.0 | 1 | 0.000 |
| sweep:send | 115 | 0.0 | 1 | 0.000 |

## cell-r2-A-cell rw50/b1/none, 120 s measured
### europa: its own get p99 0.13 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 905612 | 788.8 | 8192 | 0.992 |
| wait:query | 178685 | 16.1 | 64 | 0.004 |
| message:Query | 178685 | 7.3 | 32 | 0.002 |
| message:Client | 178688 | 3.6 | 16 | 0.001 |
| message:Apply | 199788 | 3.0 | 16 | 0.001 |
| message:Replication | 247788 | 2.2 | 8 | 0.001 |
| loop:sweep | 905612 | 0.6 | 8 | 0.001 |
| wait:client | 178688 | 2.7 | 32 | 0.001 |
| message:Tick | 1440 | 183.9 | 512 | 0.000 |
| tick:report | 1440 | 172.3 | 512 | 0.000 |
| count:evictable-partitions | 6 | 35213.8 (a count) | 65536 (a count) | - |
| count:sweep-frames | 6 | 35213.8 (a count) | 65536 (a count) | - |
| message:Proposed | 98515 | 2.1 | 8 | 0.000 |
| checkpoint:step | 2178 | 49.8 | 512 | 0.000 |
| loop:yield | 905612 | 0.1 | 1 | 0.000 |
| count:tick-groups | 1440 | 60.0 (a count) | 64 (a count) | - |
| sweep:judge | 199944 | 0.4 | 4 | 0.000 |
| loop:memory | 905612 | 0.1 | 1 | 0.000 |
| loop:idle-steps | 905612 | 0.0 | 1 | 0.000 |
| sweep:retention | 199944 | 0.1 | 2 | 0.000 |
| sweep:frames | 199944 | 0.1 | 2 | 0.000 |
| tick:leadership | 1440 | 2.3 | 32 | 0.000 |
| tick:disk | 1440 | 1.8 | 8 | 0.000 |
| loop:flush | 905612 | 0.0 | 1 | 0.000 |
| tick:stalled | 1440 | 1.0 | 4 | 0.000 |
| message:Admin | 179 | 5.6 | 16 | 0.000 |
| count:segment-groups | 24 | 27.7 (a count) | 32 (a count) | - |
| loop:flushed | 905612 | 0.0 | 1 | 0.000 |
| tick:retired | 1440 | 0.3 | 4 | 0.000 |
| tick:restores | 1440 | 0.3 | 4 | 0.000 |
| message:MarkEvictable | 6 | 61.2 | 128 | 0.000 |
| sweep:advance | 199944 | 0.0 | 1 | 0.000 |
| message:CheckpointWritten | 18 | 17.3 | 64 | 0.000 |
| tick:backups | 1440 | 0.2 | 4 | 0.000 |
| compacted:move | 24 | 6.9 | 32 | 0.000 |
| message:SegmentCompacted | 6 | 26.0 | 64 | 0.000 |
| tick:repairs | 1440 | 0.1 | 2 | 0.000 |
| tick:gathers | 1440 | 0.1 | 2 | 0.000 |
| tick:snapshots | 1440 | 0.1 | 2 | 0.000 |
| sweep:delete | 199944 | 0.0 | 1 | 0.000 |
| tick:moves | 1440 | 0.0 | 2 | 0.000 |
| message:WalSealed | 6 | 5.2 | 8 | 0.000 |
| message:CoresProbed | 481 | 0.0 | 2 | 0.000 |
| tick:deadlines | 1440 | 0.0 | 1 | 0.000 |
| sealed:judge | 6 | 1.8 | 4 | 0.000 |
| tick:cancels | 1440 | 0.0 | 1 | 0.000 |
| sweep:send | 199944 | 0.0 | 1 | 0.000 |
| compacted:segment | 24 | 0.3 | 2 | 0.000 |
| count:sweep-segments | 199944 | 0.0 (a count) | 1 (a count) | - |
| message:other | 12 | 0.4 | 2 | 0.000 |
| tick:scrubs | 1440 | 0.0 | 1 | 0.000 |
| sealed:retention | 6 | 0.2 | 2 | 0.000 |
| count:sealed-segments | 6 | 0.0 (a count) | 1 (a count) | - |
| sealed:advance | 6 | 0.0 | 1 | 0.000 |
| sealed:delete | 6 | 0.0 | 1 | 0.000 |
| sealed:frames | 6 | 0.0 | 1 | 0.000 |
| sealed:send | 6 | 0.0 | 1 | 0.000 |
| tick:held-map | 1440 | 0.0 | 1 | 0.000 |

### hyperion: its own get p99 0.50 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 890793 | 644.2 | 8192 | 0.973 |
| wait:query | 137662 | 49.3 | 256 | 0.011 |
| message:Query | 137662 | 26.4 | 64 | 0.006 |
| message:Replication | 364419 | 7.6 | 32 | 0.005 |
| loop:sweep | 890793 | 2.6 | 32 | 0.004 |
| wait:client | 137662 | 15.7 | 128 | 0.004 |
| message:Client | 137662 | 13.3 | 64 | 0.003 |
| message:Apply | 189633 | 7.6 | 32 | 0.002 |
| sweep:judge | 189761 | 4.3 | 32 | 0.001 |
| message:Tick | 1180 | 473.8 | 1024 | 0.001 |
| loop:yield | 890793 | 0.6 | 2 | 0.001 |
| tick:report | 1180 | 436.9 | 1024 | 0.001 |
| sweep:retention | 189761 | 2.5 | 16 | 0.001 |
| message:Proposed | 59802 | 7.6 | 32 | 0.001 |
| sweep:frames | 189761 | 1.1 | 8 | 0.000 |
| count:evictable-partitions | 5 | 35262.6 (a count) | 65536 (a count) | - |
| loop:memory | 890793 | 0.2 | 1 | 0.000 |
| checkpoint:step | 1885 | 69.3 | 512 | 0.000 |
| count:sealed-frames | 3 | 35260.0 (a count) | 65536 (a count) | - |
| count:tick-groups | 1180 | 72.0 (a count) | 128 (a count) | - |
| loop:idle-steps | 890793 | 0.1 | 1 | 0.000 |
| count:sweep-frames | 2 | 35266.5 (a count) | 65536 (a count) | - |
| loop:flush | 890793 | 0.1 | 2 | 0.000 |
| loop:flushed | 890793 | 0.0 | 1 | 0.000 |
| message:WalSealed | 5 | 1857.0 | 8192 | 0.000 |
| sealed:frames | 5 | 1811.0 | 8192 | 0.000 |
| tick:disk | 1180 | 7.5 | 32 | 0.000 |
| tick:leadership | 1180 | 4.1 | 64 | 0.000 |
| tick:stalled | 1180 | 3.8 | 16 | 0.000 |
| tick:retired | 1180 | 3.4 | 16 | 0.000 |
| sweep:advance | 189761 | 0.0 | 1 | 0.000 |
| tick:restores | 1180 | 1.9 | 8 | 0.000 |
| tick:backups | 1180 | 1.5 | 8 | 0.000 |
| tick:snapshots | 1180 | 1.4 | 4 | 0.000 |
| sweep:delete | 189761 | 0.0 | 1 | 0.000 |
| tick:repairs | 1180 | 1.1 | 8 | 0.000 |
| tick:gathers | 1180 | 1.1 | 4 | 0.000 |
| tick:moves | 1180 | 1.0 | 4 | 0.000 |
| tick:deadlines | 1180 | 1.0 | 4 | 0.000 |
| message:MarkEvictable | 5 | 176.4 | 512 | 0.000 |
| message:CheckpointWritten | 13 | 52.8 | 512 | 0.000 |
| count:segment-groups | 14 | 21.1 (a count) | 32 (a count) | - |
| message:SegmentCompacted | 5 | 56.2 | 64 | 0.000 |
| message:CoresProbed | 397 | 0.6 | 4 | 0.000 |
| compacted:move | 14 | 12.6 | 32 | 0.000 |
| sealed:advance | 5 | 19.4 | 64 | 0.000 |
| tick:cancels | 1180 | 0.1 | 2 | 0.000 |
| sealed:judge | 5 | 11.2 | 16 | 0.000 |
| compacted:segment | 14 | 3.7 | 8 | 0.000 |
| tick:held-map | 1180 | 0.0 | 1 | 0.000 |
| message:other | 10 | 3.3 | 8 | 0.000 |
| tick:scrubs | 1180 | 0.0 | 2 | 0.000 |
| sealed:send | 5 | 4.0 | 8 | 0.000 |
| sealed:retention | 5 | 3.2 | 8 | 0.000 |
| sweep:send | 189761 | 0.0 | 1 | 0.000 |
| count:sealed-segments | 5 | 0.6 (a count) | 2 (a count) | - |
| count:sweep-segments | 189761 | 0.0 (a count) | 1 (a count) | - |
| sealed:delete | 5 | 0.0 | 1 | 0.000 |

### titan: its own get p99 0.48 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 826244 | 696.6 | 8192 | 0.976 |
| wait:query | 102492 | 49.2 | 256 | 0.009 |
| message:Query | 102492 | 27.8 | 64 | 0.005 |
| message:Replication | 379551 | 7.3 | 32 | 0.005 |
| loop:sweep | 826244 | 2.7 | 32 | 0.004 |
| wait:client | 102495 | 17.2 | 128 | 0.003 |
| message:Client | 102495 | 14.4 | 64 | 0.002 |
| message:Apply | 188962 | 7.3 | 32 | 0.002 |
| sweep:judge | 189090 | 4.1 | 16 | 0.001 |
| message:Tick | 1180 | 454.4 | 1024 | 0.001 |
| tick:report | 1180 | 418.7 | 1024 | 0.001 |
| sweep:retention | 189090 | 2.4 | 16 | 0.001 |
| message:Proposed | 51129 | 8.0 | 32 | 0.001 |
| loop:yield | 826244 | 0.5 | 1 | 0.001 |
| sweep:frames | 189090 | 1.1 | 8 | 0.000 |
| count:evictable-partitions | 5 | 35269.0 (a count) | 65536 (a count) | - |
| loop:memory | 826244 | 0.2 | 1 | 0.000 |
| checkpoint:step | 1740 | 70.7 | 1024 | 0.000 |
| count:sealed-frames | 3 | 35263.3 (a count) | 65536 (a count) | - |
| count:tick-groups | 1180 | 72.0 (a count) | 128 (a count) | - |
| count:sweep-frames | 2 | 35277.5 (a count) | 65536 (a count) | - |
| loop:idle-steps | 826244 | 0.1 | 1 | 0.000 |
| loop:flush | 826244 | 0.1 | 2 | 0.000 |
| loop:flushed | 826244 | 0.0 | 1 | 0.000 |
| message:WalSealed | 5 | 1723.2 | 4096 | 0.000 |
| tick:disk | 1180 | 7.2 | 32 | 0.000 |
| sealed:frames | 5 | 1665.8 | 4096 | 0.000 |
| tick:leadership | 1180 | 4.0 | 64 | 0.000 |
| tick:stalled | 1180 | 3.7 | 16 | 0.000 |
| tick:retired | 1180 | 3.2 | 16 | 0.000 |
| sweep:advance | 189090 | 0.0 | 1 | 0.000 |
| tick:restores | 1180 | 2.0 | 8 | 0.000 |
| tick:backups | 1180 | 1.6 | 16 | 0.000 |
| sweep:delete | 189090 | 0.0 | 1 | 0.000 |
| tick:snapshots | 1180 | 1.1 | 4 | 0.000 |
| tick:repairs | 1180 | 1.1 | 8 | 0.000 |
| tick:deadlines | 1180 | 1.0 | 4 | 0.000 |
| tick:gathers | 1180 | 1.0 | 4 | 0.000 |
| tick:moves | 1180 | 0.9 | 4 | 0.000 |
| message:MarkEvictable | 5 | 174.4 | 512 | 0.000 |
| message:CheckpointWritten | 12 | 26.8 | 64 | 0.000 |
| message:SegmentCompacted | 5 | 54.8 | 64 | 0.000 |
| count:segment-groups | 13 | 21.0 (a count) | 32 (a count) | - |
| message:CoresProbed | 398 | 0.6 | 4 | 0.000 |
| compacted:move | 13 | 12.8 | 32 | 0.000 |
| sealed:advance | 5 | 30.0 | 64 | 0.000 |
| tick:cancels | 1180 | 0.1 | 2 | 0.000 |
| sealed:judge | 5 | 12.0 | 16 | 0.000 |
| compacted:segment | 13 | 3.8 | 16 | 0.000 |
| message:other | 10 | 3.8 | 8 | 0.000 |
| tick:scrubs | 1180 | 0.0 | 2 | 0.000 |
| sealed:send | 5 | 4.0 | 8 | 0.000 |
| sealed:retention | 5 | 3.0 | 8 | 0.000 |
| sweep:send | 189090 | 0.0 | 1 | 0.000 |
| tick:held-map | 1180 | 0.0 | 1 | 0.000 |
| count:sealed-segments | 5 | 0.6 (a count) | 2 (a count) | - |
| count:sweep-segments | 189090 | 0.0 (a count) | 1 (a count) | - |
| sealed:delete | 5 | 0.0 | 1 | 0.000 |

## cell-r2-A-cell read100/b1/none, 120 s measured
### europa: its own get p99 0.09 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 32162836 | 19.1 | 128 | 0.852 |
| wait:query | 16059526 | 12.2 | 64 | 0.271 |
| wait:client | 16059613 | 6.7 | 32 | 0.150 |
| message:Query | 16059526 | 2.7 | 8 | 0.060 |
| loop:yield | 32162836 | 0.4 | 16 | 0.019 |
| message:Client | 16059613 | 0.7 | 4 | 0.015 |
| message:Tick | 1440 | 178.2 | 512 | 0.000 |
| tick:report | 1440 | 165.3 | 512 | 0.000 |
| loop:memory | 32162836 | 0.0 | 1 | 0.000 |
| message:Replication | 41586 | 2.8 | 8 | 0.000 |
| loop:flush | 32162836 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1440 | 60.0 (a count) | 64 (a count) | - |
| loop:sweep | 32162836 | 0.0 | 1 | 0.000 |
| loop:flushed | 32162836 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 32162836 | 0.0 | 1 | 0.000 |
| tick:leadership | 1440 | 2.4 | 32 | 0.000 |
| tick:disk | 1440 | 2.3 | 8 | 0.000 |
| tick:stalled | 1440 | 1.0 | 4 | 0.000 |
| message:Admin | 179 | 6.3 | 16 | 0.000 |
| tick:retired | 1440 | 0.5 | 4 | 0.000 |
| tick:restores | 1440 | 0.3 | 4 | 0.000 |
| tick:backups | 1440 | 0.2 | 4 | 0.000 |
| sweep:judge | 144 | 1.5 | 8 | 0.000 |
| tick:snapshots | 1440 | 0.1 | 2 | 0.000 |
| tick:repairs | 1440 | 0.1 | 2 | 0.000 |
| tick:gathers | 1440 | 0.1 | 2 | 0.000 |
| sweep:retention | 144 | 0.8 | 8 | 0.000 |
| tick:deadlines | 1440 | 0.1 | 2 | 0.000 |
| tick:moves | 1440 | 0.1 | 2 | 0.000 |
| tick:cancels | 1440 | 0.0 | 2 | 0.000 |
| sweep:frames | 144 | 0.1 | 2 | 0.000 |
| tick:scrubs | 1440 | 0.0 | 1 | 0.000 |
| message:other | 12 | 0.4 | 4 | 0.000 |
| message:CoresProbed | 480 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 144 | 0.0 (a count) | 1 (a count) | - |
| sweep:advance | 144 | 0.0 | 1 | 0.000 |
| sweep:delete | 144 | 0.0 | 1 | 0.000 |
| sweep:send | 144 | 0.0 | 1 | 0.000 |
| tick:held-map | 1440 | 0.0 | 1 | 0.000 |

### hyperion: its own get p99 0.22 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 10929621 | 43.7 | 256 | 0.796 |
| wait:query | 5431179 | 26.3 | 128 | 0.238 |
| wait:client | 5431226 | 14.4 | 128 | 0.130 |
| message:Query | 5431179 | 10.0 | 32 | 0.091 |
| message:Client | 5431226 | 5.3 | 32 | 0.048 |
| loop:yield | 10929621 | 1.4 | 64 | 0.025 |
| message:Replication | 65606 | 12.1 | 32 | 0.001 |
| message:Tick | 1200 | 469.4 | 1024 | 0.001 |
| loop:flush | 10929621 | 0.0 | 2 | 0.001 |
| tick:report | 1200 | 432.4 | 1024 | 0.001 |
| loop:sweep | 10929621 | 0.0 | 1 | 0.001 |
| loop:memory | 10929621 | 0.0 | 1 | 0.001 |
| loop:flushed | 10929621 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 10929621 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| tick:disk | 1200 | 7.7 | 32 | 0.000 |
| tick:leadership | 1200 | 4.4 | 64 | 0.000 |
| tick:stalled | 1200 | 3.7 | 16 | 0.000 |
| tick:retired | 1200 | 3.5 | 16 | 0.000 |
| tick:restores | 1200 | 2.0 | 16 | 0.000 |
| tick:backups | 1200 | 1.6 | 16 | 0.000 |
| tick:snapshots | 1200 | 1.4 | 16 | 0.000 |
| tick:repairs | 1200 | 1.1 | 8 | 0.000 |
| tick:gathers | 1200 | 1.0 | 8 | 0.000 |
| tick:moves | 1200 | 0.9 | 8 | 0.000 |
| tick:deadlines | 1200 | 0.7 | 16 | 0.000 |
| sweep:judge | 120 | 5.7 | 32 | 0.000 |
| sweep:retention | 120 | 3.5 | 16 | 0.000 |
| sweep:frames | 120 | 1.9 | 16 | 0.000 |
| tick:cancels | 1200 | 0.1 | 4 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 2 | 0.000 |
| message:CoresProbed | 400 | 0.1 | 2 | 0.000 |
| message:other | 10 | 2.6 | 4 | 0.000 |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| sweep:advance | 120 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 120 | 0.0 (a count) | 1 (a count) | - |
| sweep:delete | 120 | 0.0 | 1 | 0.000 |
| sweep:send | 120 | 0.0 | 1 | 0.000 |

### titan: its own get p99 0.21 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 7664476 | 66.9 | 512 | 0.854 |
| wait:query | 3799447 | 25.3 | 128 | 0.160 |
| wait:client | 3799468 | 11.2 | 64 | 0.071 |
| message:Query | 3799447 | 10.5 | 32 | 0.067 |
| message:Client | 3799468 | 5.8 | 32 | 0.036 |
| loop:yield | 7664476 | 1.1 | 64 | 0.013 |
| message:Replication | 63951 | 11.6 | 32 | 0.001 |
| message:Tick | 1200 | 449.4 | 1024 | 0.001 |
| tick:report | 1200 | 414.1 | 1024 | 0.001 |
| loop:memory | 7664476 | 0.0 | 1 | 0.001 |
| loop:flush | 7664476 | 0.0 | 2 | 0.001 |
| loop:sweep | 7664476 | 0.0 | 2 | 0.001 |
| loop:flushed | 7664476 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 7664476 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| tick:disk | 1200 | 7.3 | 32 | 0.000 |
| tick:leadership | 1200 | 4.2 | 64 | 0.000 |
| tick:stalled | 1200 | 3.4 | 16 | 0.000 |
| tick:retired | 1200 | 3.1 | 16 | 0.000 |
| tick:restores | 1200 | 2.0 | 16 | 0.000 |
| tick:backups | 1200 | 1.5 | 8 | 0.000 |
| tick:snapshots | 1200 | 1.2 | 8 | 0.000 |
| tick:repairs | 1200 | 1.1 | 8 | 0.000 |
| tick:gathers | 1200 | 1.0 | 16 | 0.000 |
| tick:deadlines | 1200 | 0.8 | 16 | 0.000 |
| tick:moves | 1200 | 0.8 | 8 | 0.000 |
| sweep:judge | 120 | 5.0 | 16 | 0.000 |
| sweep:retention | 120 | 3.6 | 16 | 0.000 |
| sweep:frames | 120 | 1.4 | 16 | 0.000 |
| tick:scrubs | 1200 | 0.1 | 2 | 0.000 |
| tick:cancels | 1200 | 0.1 | 2 | 0.000 |
| message:other | 10 | 4.6 | 16 | 0.000 |
| message:CoresProbed | 400 | 0.1 | 2 | 0.000 |
| tick:held-map | 1200 | 0.0 | 2 | 0.000 |
| count:sweep-segments | 120 | 0.0 (a count) | 1 (a count) | - |
| sweep:advance | 120 | 0.0 | 1 | 0.000 |
| sweep:delete | 120 | 0.0 | 1 | 0.000 |
| sweep:send | 120 | 0.0 | 1 | 0.000 |

## cell-r3-A-cell rw50/b1/none, 120 s measured
### europa: its own get p99 0.12 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 888601 | 804.1 | 8192 | 0.992 |
| wait:query | 163986 | 15.2 | 64 | 0.003 |
| message:Query | 163986 | 7.3 | 16 | 0.002 |
| message:Replication | 275903 | 2.3 | 8 | 0.001 |
| message:Apply | 198333 | 3.0 | 16 | 0.001 |
| message:Client | 163984 | 3.5 | 16 | 0.001 |
| loop:sweep | 888601 | 0.6 | 8 | 0.001 |
| wait:client | 163984 | 2.4 | 32 | 0.001 |
| message:Tick | 1440 | 179.5 | 512 | 0.000 |
| tick:report | 1440 | 168.0 | 512 | 0.000 |
| count:evictable-partitions | 6 | 35218.8 (a count) | 65536 (a count) | - |
| count:sweep-frames | 6 | 35218.8 (a count) | 65536 (a count) | - |
| message:Proposed | 84240 | 2.2 | 8 | 0.000 |
| checkpoint:step | 2178 | 48.2 | 512 | 0.000 |
| loop:yield | 888601 | 0.1 | 1 | 0.000 |
| count:tick-groups | 1440 | 60.0 (a count) | 64 (a count) | - |
| sweep:judge | 198488 | 0.3 | 4 | 0.000 |
| loop:memory | 888601 | 0.1 | 1 | 0.000 |
| loop:idle-steps | 888601 | 0.0 | 1 | 0.000 |
| sweep:retention | 198488 | 0.1 | 2 | 0.000 |
| sweep:frames | 198488 | 0.1 | 2 | 0.000 |
| tick:leadership | 1440 | 2.0 | 32 | 0.000 |
| tick:disk | 1440 | 1.9 | 8 | 0.000 |
| loop:flush | 888601 | 0.0 | 1 | 0.000 |
| tick:stalled | 1440 | 1.0 | 4 | 0.000 |
| message:Admin | 179 | 5.4 | 16 | 0.000 |
| count:segment-groups | 24 | 26.7 (a count) | 32 (a count) | - |
| loop:flushed | 888601 | 0.0 | 1 | 0.000 |
| tick:restores | 1440 | 0.3 | 4 | 0.000 |
| tick:retired | 1440 | 0.3 | 4 | 0.000 |
| message:MarkEvictable | 6 | 61.7 | 128 | 0.000 |
| tick:backups | 1440 | 0.2 | 4 | 0.000 |
| sweep:advance | 198488 | 0.0 | 1 | 0.000 |
| message:CheckpointWritten | 18 | 11.9 | 32 | 0.000 |
| message:SegmentCompacted | 6 | 26.8 | 64 | 0.000 |
| compacted:move | 24 | 6.2 | 32 | 0.000 |
| tick:moves | 1440 | 0.1 | 2 | 0.000 |
| tick:repairs | 1440 | 0.1 | 4 | 0.000 |
| tick:snapshots | 1440 | 0.1 | 2 | 0.000 |
| tick:gathers | 1440 | 0.1 | 2 | 0.000 |
| sweep:delete | 198488 | 0.0 | 1 | 0.000 |
| message:WalSealed | 6 | 4.8 | 8 | 0.000 |
| tick:deadlines | 1440 | 0.0 | 1 | 0.000 |
| sealed:judge | 6 | 2.2 | 4 | 0.000 |
| sweep:send | 198488 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 198488 | 0.0 (a count) | 1 (a count) | - |
| message:other | 12 | 0.4 | 4 | 0.000 |
| compacted:segment | 24 | 0.2 | 2 | 0.000 |
| message:CoresProbed | 482 | 0.0 | 1 | 0.000 |
| message:NewClient | 6 | 0.3 | 2 | 0.000 |
| tick:cancels | 1440 | 0.0 | 1 | 0.000 |
| sealed:retention | 6 | 0.2 | 2 | 0.000 |
| tick:scrubs | 1440 | 0.0 | 1 | 0.000 |
| count:sealed-segments | 6 | 0.0 (a count) | 1 (a count) | - |
| sealed:advance | 6 | 0.0 | 1 | 0.000 |
| sealed:delete | 6 | 0.0 | 1 | 0.000 |
| sealed:frames | 6 | 0.0 | 1 | 0.000 |
| sealed:send | 6 | 0.0 | 1 | 0.000 |
| tick:held-map | 1440 | 0.0 | 1 | 0.000 |

### hyperion: its own get p99 0.44 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 888467 | 657.7 | 8192 | 0.974 |
| wait:query | 130659 | 49.9 | 256 | 0.011 |
| message:Query | 130659 | 26.4 | 64 | 0.006 |
| message:Replication | 383494 | 7.3 | 32 | 0.005 |
| loop:sweep | 888467 | 2.6 | 32 | 0.004 |
| wait:client | 130662 | 16.0 | 128 | 0.003 |
| message:Client | 130662 | 13.2 | 64 | 0.003 |
| message:Apply | 190236 | 7.5 | 32 | 0.002 |
| sweep:judge | 190364 | 4.2 | 32 | 0.001 |
| message:Tick | 1200 | 449.0 | 1024 | 0.001 |
| tick:report | 1200 | 411.6 | 1024 | 0.001 |
| sweep:retention | 190364 | 2.4 | 16 | 0.001 |
| loop:yield | 888467 | 0.5 | 2 | 0.001 |
| message:Proposed | 51775 | 8.1 | 32 | 0.001 |
| sweep:frames | 190364 | 1.2 | 8 | 0.000 |
| count:evictable-partitions | 5 | 35277.6 (a count) | 65536 (a count) | - |
| loop:memory | 888467 | 0.2 | 1 | 0.000 |
| checkpoint:step | 1885 | 70.6 | 512 | 0.000 |
| count:sealed-frames | 3 | 35275.0 (a count) | 65536 (a count) | - |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| count:sweep-frames | 2 | 35281.5 (a count) | 65536 (a count) | - |
| loop:idle-steps | 888467 | 0.1 | 1 | 0.000 |
| loop:flush | 888467 | 0.1 | 2 | 0.000 |
| loop:flushed | 888467 | 0.0 | 1 | 0.000 |
| tick:disk | 1200 | 7.6 | 32 | 0.000 |
| message:WalSealed | 5 | 1698.2 | 4096 | 0.000 |
| sealed:frames | 5 | 1647.6 | 4096 | 0.000 |
| tick:leadership | 1200 | 4.2 | 64 | 0.000 |
| tick:stalled | 1200 | 3.9 | 16 | 0.000 |
| sweep:advance | 190364 | 0.0 | 1 | 0.000 |
| tick:retired | 1200 | 3.4 | 16 | 0.000 |
| tick:restores | 1200 | 2.1 | 16 | 0.000 |
| tick:backups | 1200 | 1.5 | 8 | 0.000 |
| sweep:delete | 190364 | 0.0 | 1 | 0.000 |
| tick:snapshots | 1200 | 1.2 | 4 | 0.000 |
| tick:repairs | 1200 | 1.2 | 4 | 0.000 |
| tick:moves | 1200 | 1.1 | 8 | 0.000 |
| tick:deadlines | 1200 | 1.1 | 4 | 0.000 |
| tick:gathers | 1200 | 1.0 | 4 | 0.000 |
| message:MarkEvictable | 5 | 157.0 | 512 | 0.000 |
| message:SegmentCompacted | 5 | 82.6 | 256 | 0.000 |
| message:CheckpointWritten | 13 | 29.7 | 64 | 0.000 |
| count:segment-groups | 14 | 21.2 (a count) | 32 (a count) | - |
| message:CoresProbed | 403 | 0.7 | 4 | 0.000 |
| compacted:move | 14 | 14.4 | 64 | 0.000 |
| compacted:segment | 14 | 11.6 | 128 | 0.000 |
| sealed:advance | 5 | 25.2 | 64 | 0.000 |
| sealed:judge | 5 | 11.0 | 16 | 0.000 |
| tick:cancels | 1200 | 0.0 | 2 | 0.000 |
| message:other | 10 | 4.0 | 8 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 2 | 0.000 |
| sealed:send | 5 | 4.0 | 8 | 0.000 |
| sweep:send | 190364 | 0.0 | 1 | 0.000 |
| sealed:retention | 5 | 2.8 | 4 | 0.000 |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| count:sealed-segments | 5 | 0.6 (a count) | 2 (a count) | - |
| count:sweep-segments | 190364 | 0.0 (a count) | 1 (a count) | - |
| sealed:delete | 5 | 0.0 | 1 | 0.000 |

### titan: its own get p99 0.48 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 856881 | 682.2 | 8192 | 0.974 |
| wait:query | 126309 | 48.7 | 256 | 0.010 |
| message:Query | 126309 | 28.0 | 64 | 0.006 |
| message:Replication | 336881 | 7.5 | 32 | 0.004 |
| loop:sweep | 856881 | 2.7 | 32 | 0.004 |
| wait:client | 126308 | 16.4 | 128 | 0.003 |
| message:Client | 126308 | 13.6 | 64 | 0.003 |
| message:Apply | 191401 | 7.6 | 32 | 0.002 |
| sweep:judge | 191531 | 4.3 | 32 | 0.001 |
| message:Proposed | 74340 | 7.3 | 32 | 0.001 |
| message:Tick | 1200 | 449.0 | 1024 | 0.001 |
| tick:report | 1200 | 413.2 | 1024 | 0.001 |
| sweep:retention | 191531 | 2.5 | 16 | 0.001 |
| loop:yield | 856881 | 0.5 | 2 | 0.001 |
| sweep:frames | 191531 | 1.1 | 8 | 0.000 |
| count:evictable-partitions | 5 | 35264.2 (a count) | 65536 (a count) | - |
| count:sealed-frames | 5 | 35264.2 (a count) | 65536 (a count) | - |
| loop:memory | 856881 | 0.2 | 1 | 0.000 |
| checkpoint:step | 1885 | 70.7 | 512 | 0.000 |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| loop:idle-steps | 856881 | 0.1 | 1 | 0.000 |
| loop:flush | 856881 | 0.1 | 2 | 0.000 |
| message:WalSealed | 5 | 2492.0 | 4096 | 0.000 |
| sealed:frames | 5 | 2409.0 | 4096 | 0.000 |
| loop:flushed | 856881 | 0.0 | 1 | 0.000 |
| tick:disk | 1200 | 7.1 | 32 | 0.000 |
| tick:leadership | 1200 | 4.3 | 64 | 0.000 |
| tick:stalled | 1200 | 3.6 | 16 | 0.000 |
| tick:retired | 1200 | 3.3 | 16 | 0.000 |
| sweep:advance | 191531 | 0.0 | 1 | 0.000 |
| tick:restores | 1200 | 1.8 | 8 | 0.000 |
| tick:backups | 1200 | 1.6 | 8 | 0.000 |
| tick:snapshots | 1200 | 1.2 | 4 | 0.000 |
| sweep:delete | 191531 | 0.0 | 1 | 0.000 |
| tick:repairs | 1200 | 1.1 | 4 | 0.000 |
| tick:gathers | 1200 | 1.0 | 4 | 0.000 |
| tick:moves | 1200 | 1.0 | 4 | 0.000 |
| tick:deadlines | 1200 | 0.9 | 4 | 0.000 |
| message:MarkEvictable | 5 | 132.4 | 256 | 0.000 |
| message:CheckpointWritten | 13 | 27.2 | 64 | 0.000 |
| count:segment-groups | 14 | 21.2 (a count) | 32 (a count) | - |
| message:SegmentCompacted | 5 | 56.8 | 128 | 0.000 |
| message:CoresProbed | 404 | 0.7 | 4 | 0.000 |
| sealed:advance | 5 | 51.2 | 64 | 0.000 |
| compacted:move | 14 | 13.0 | 32 | 0.000 |
| sealed:judge | 5 | 13.2 | 16 | 0.000 |
| compacted:segment | 14 | 3.9 | 8 | 0.000 |
| tick:cancels | 1200 | 0.0 | 2 | 0.000 |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| message:other | 10 | 3.5 | 8 | 0.000 |
| sealed:send | 5 | 6.6 | 8 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 2 | 0.000 |
| sealed:retention | 5 | 3.4 | 8 | 0.000 |
| count:sealed-segments | 5 | 1.0 (a count) | 2 (a count) | - |
| count:sweep-segments | 191531 | 0.0 (a count) | 1 (a count) | - |
| sealed:delete | 5 | 0.0 | 1 | 0.000 |
| sweep:send | 191531 | 0.0 | 1 | 0.000 |

## cell-r3-A-cell read100/b1/none, 120 s measured
### europa: its own get p99 0.09 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 31964704 | 19.3 | 128 | 0.856 |
| wait:query | 15958561 | 12.1 | 64 | 0.269 |
| wait:client | 15958638 | 7.1 | 32 | 0.157 |
| message:Query | 15958561 | 2.5 | 8 | 0.055 |
| loop:yield | 31964704 | 0.4 | 32 | 0.020 |
| message:Client | 15958638 | 0.6 | 4 | 0.013 |
| message:Tick | 1440 | 171.4 | 512 | 0.000 |
| tick:report | 1440 | 158.5 | 512 | 0.000 |
| message:Replication | 45394 | 2.9 | 8 | 0.000 |
| loop:memory | 31964704 | 0.0 | 1 | 0.000 |
| loop:flush | 31964704 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1440 | 60.0 (a count) | 64 (a count) | - |
| loop:sweep | 31964704 | 0.0 | 1 | 0.000 |
| loop:flushed | 31964704 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 31964704 | 0.0 | 1 | 0.000 |
| tick:disk | 1440 | 2.7 | 16 | 0.000 |
| tick:leadership | 1440 | 2.1 | 32 | 0.000 |
| tick:stalled | 1440 | 1.0 | 4 | 0.000 |
| message:Admin | 179 | 5.7 | 16 | 0.000 |
| tick:retired | 1440 | 0.4 | 4 | 0.000 |
| tick:restores | 1440 | 0.3 | 4 | 0.000 |
| tick:backups | 1440 | 0.2 | 4 | 0.000 |
| sweep:retention | 144 | 1.6 | 8 | 0.000 |
| sweep:judge | 144 | 1.5 | 16 | 0.000 |
| tick:snapshots | 1440 | 0.1 | 2 | 0.000 |
| tick:deadlines | 1440 | 0.1 | 4 | 0.000 |
| tick:repairs | 1440 | 0.1 | 2 | 0.000 |
| tick:gathers | 1440 | 0.1 | 2 | 0.000 |
| tick:moves | 1440 | 0.1 | 2 | 0.000 |
| tick:cancels | 1440 | 0.0 | 2 | 0.000 |
| sweep:frames | 144 | 0.2 | 4 | 0.000 |
| tick:scrubs | 1440 | 0.0 | 1 | 0.000 |
| message:CoresProbed | 480 | 0.0 | 2 | 0.000 |
| message:other | 12 | 0.2 | 2 | 0.000 |
| tick:held-map | 1440 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 144 | 0.0 (a count) | 1 (a count) | - |
| sweep:advance | 144 | 0.0 | 1 | 0.000 |
| sweep:delete | 144 | 0.0 | 1 | 0.000 |
| sweep:send | 144 | 0.0 | 1 | 0.000 |

### hyperion: its own get p99 0.21 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 10655899 | 45.2 | 512 | 0.802 |
| wait:query | 5295491 | 26.2 | 128 | 0.231 |
| wait:client | 5295569 | 16.0 | 128 | 0.141 |
| message:Query | 5295491 | 9.8 | 32 | 0.087 |
| message:Client | 5295569 | 4.8 | 16 | 0.042 |
| loop:yield | 10655899 | 1.6 | 64 | 0.029 |
| message:Replication | 63229 | 11.9 | 32 | 0.001 |
| message:Tick | 1200 | 453.4 | 1024 | 0.001 |
| tick:report | 1200 | 415.4 | 1024 | 0.001 |
| loop:flush | 10655899 | 0.0 | 2 | 0.001 |
| loop:memory | 10655899 | 0.0 | 1 | 0.001 |
| loop:sweep | 10655899 | 0.0 | 1 | 0.001 |
| loop:flushed | 10655899 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 10655899 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| tick:disk | 1200 | 8.0 | 32 | 0.000 |
| tick:leadership | 1200 | 5.0 | 64 | 0.000 |
| tick:stalled | 1200 | 3.9 | 16 | 0.000 |
| tick:retired | 1200 | 3.5 | 16 | 0.000 |
| tick:restores | 1200 | 2.1 | 16 | 0.000 |
| tick:backups | 1200 | 1.5 | 16 | 0.000 |
| tick:snapshots | 1200 | 1.4 | 16 | 0.000 |
| tick:repairs | 1200 | 1.1 | 8 | 0.000 |
| tick:gathers | 1200 | 1.0 | 8 | 0.000 |
| tick:moves | 1200 | 0.9 | 8 | 0.000 |
| tick:deadlines | 1200 | 0.8 | 16 | 0.000 |
| sweep:judge | 120 | 5.5 | 32 | 0.000 |
| sweep:retention | 120 | 4.1 | 16 | 0.000 |
| sweep:frames | 120 | 1.4 | 8 | 0.000 |
| message:CoresProbed | 400 | 0.2 | 4 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 2 | 0.000 |
| tick:cancels | 1200 | 0.0 | 2 | 0.000 |
| message:other | 10 | 3.7 | 16 | 0.000 |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| sweep:advance | 120 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 120 | 0.0 (a count) | 1 (a count) | - |
| sweep:delete | 120 | 0.0 | 1 | 0.000 |
| sweep:send | 120 | 0.0 | 1 | 0.000 |

### titan: its own get p99 0.19 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 7601345 | 67.5 | 512 | 0.856 |
| wait:query | 3768580 | 25.4 | 128 | 0.160 |
| wait:client | 3768626 | 11.6 | 64 | 0.073 |
| message:Query | 3768580 | 10.5 | 32 | 0.066 |
| message:Client | 3768626 | 5.6 | 32 | 0.035 |
| loop:yield | 7601345 | 1.2 | 64 | 0.015 |
| message:Replication | 62529 | 11.8 | 32 | 0.001 |
| message:Tick | 1200 | 445.7 | 1024 | 0.001 |
| tick:report | 1200 | 412.3 | 1024 | 0.001 |
| loop:memory | 7601345 | 0.0 | 1 | 0.001 |
| loop:sweep | 7601345 | 0.0 | 2 | 0.001 |
| loop:flush | 7601345 | 0.0 | 2 | 0.001 |
| loop:flushed | 7601345 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 7601345 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| tick:disk | 1200 | 7.0 | 32 | 0.000 |
| tick:leadership | 1200 | 4.3 | 64 | 0.000 |
| tick:stalled | 1200 | 3.3 | 16 | 0.000 |
| tick:retired | 1200 | 3.2 | 16 | 0.000 |
| tick:restores | 1200 | 1.7 | 8 | 0.000 |
| tick:backups | 1200 | 1.3 | 4 | 0.000 |
| tick:snapshots | 1200 | 1.0 | 4 | 0.000 |
| tick:repairs | 1200 | 0.9 | 4 | 0.000 |
| tick:gathers | 1200 | 0.9 | 4 | 0.000 |
| tick:moves | 1200 | 0.8 | 4 | 0.000 |
| tick:deadlines | 1200 | 0.6 | 8 | 0.000 |
| sweep:judge | 120 | 4.9 | 32 | 0.000 |
| sweep:retention | 120 | 4.0 | 32 | 0.000 |
| sweep:frames | 120 | 1.2 | 4 | 0.000 |
| message:CoresProbed | 400 | 0.1 | 2 | 0.000 |
| tick:cancels | 1200 | 0.0 | 2 | 0.000 |
| message:other | 10 | 2.8 | 8 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 2 | 0.000 |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| sweep:delete | 120 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 120 | 0.0 (a count) | 1 (a count) | - |
| sweep:advance | 120 | 0.0 | 1 | 0.000 |
| sweep:send | 120 | 0.0 | 1 | 0.000 |

## cell-r4-A-cell rw50/b1/none, 120 s measured
### europa: its own get p99 0.13 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 931955 | 769.4 | 8192 | 0.996 |
| wait:query | 208075 | 15.2 | 64 | 0.004 |
| message:Query | 208075 | 7.3 | 32 | 0.002 |
| message:Client | 208074 | 3.5 | 16 | 0.001 |
| wait:client | 208074 | 3.0 | 32 | 0.001 |
| message:Apply | 199456 | 3.0 | 16 | 0.001 |
| loop:sweep | 931955 | 0.5 | 8 | 0.001 |
| message:Replication | 185728 | 2.3 | 8 | 0.001 |
| message:Proposed | 128465 | 2.1 | 8 | 0.000 |
| message:Tick | 1446 | 178.7 | 512 | 0.000 |
| tick:report | 1446 | 167.4 | 512 | 0.000 |
| count:evictable-partitions | 6 | 35208.0 (a count) | 65536 (a count) | - |
| count:sweep-frames | 6 | 35208.0 (a count) | 65536 (a count) | - |
| loop:yield | 931955 | 0.2 | 1 | 0.000 |
| checkpoint:step | 2178 | 48.4 | 512 | 0.000 |
| count:tick-groups | 1446 | 60.0 (a count) | 64 (a count) | - |
| sweep:judge | 199612 | 0.3 | 4 | 0.000 |
| loop:memory | 931955 | 0.1 | 1 | 0.000 |
| loop:idle-steps | 931955 | 0.0 | 1 | 0.000 |
| sweep:frames | 199612 | 0.1 | 2 | 0.000 |
| sweep:retention | 199612 | 0.1 | 2 | 0.000 |
| tick:leadership | 1446 | 2.3 | 32 | 0.000 |
| loop:flush | 931955 | 0.0 | 1 | 0.000 |
| tick:disk | 1446 | 1.8 | 8 | 0.000 |
| tick:stalled | 1446 | 0.9 | 4 | 0.000 |
| message:Admin | 180 | 5.4 | 16 | 0.000 |
| loop:flushed | 931955 | 0.0 | 1 | 0.000 |
| count:segment-groups | 24 | 27.8 (a count) | 32 (a count) | - |
| tick:retired | 1446 | 0.3 | 2 | 0.000 |
| message:MarkEvictable | 6 | 64.7 | 128 | 0.000 |
| tick:restores | 1446 | 0.2 | 2 | 0.000 |
| sweep:advance | 199612 | 0.0 | 1 | 0.000 |
| tick:backups | 1446 | 0.2 | 2 | 0.000 |
| message:CheckpointWritten | 18 | 10.6 | 16 | 0.000 |
| compacted:move | 24 | 6.5 | 32 | 0.000 |
| message:SegmentCompacted | 6 | 25.0 | 32 | 0.000 |
| tick:repairs | 1446 | 0.1 | 2 | 0.000 |
| tick:snapshots | 1446 | 0.1 | 2 | 0.000 |
| tick:gathers | 1446 | 0.1 | 2 | 0.000 |
| sweep:delete | 199612 | 0.0 | 1 | 0.000 |
| tick:moves | 1446 | 0.0 | 2 | 0.000 |
| message:WalSealed | 6 | 4.7 | 8 | 0.000 |
| sweep:send | 199612 | 0.0 | 1 | 0.000 |
| sealed:judge | 6 | 1.5 | 4 | 0.000 |
| tick:cancels | 1446 | 0.0 | 1 | 0.000 |
| tick:deadlines | 1446 | 0.0 | 1 | 0.000 |
| compacted:segment | 24 | 0.2 | 2 | 0.000 |
| count:sweep-segments | 199612 | 0.0 (a count) | 1 (a count) | - |
| message:other | 12 | 0.5 | 4 | 0.000 |
| message:CoresProbed | 483 | 0.0 | 1 | 0.000 |
| sealed:frames | 6 | 0.3 | 2 | 0.000 |
| sealed:retention | 6 | 0.3 | 2 | 0.000 |
| tick:scrubs | 1446 | 0.0 | 1 | 0.000 |
| count:sealed-segments | 6 | 0.0 (a count) | 1 (a count) | - |
| sealed:advance | 6 | 0.0 | 1 | 0.000 |
| sealed:delete | 6 | 0.0 | 1 | 0.000 |
| sealed:send | 6 | 0.0 | 1 | 0.000 |
| tick:held-map | 1446 | 0.0 | 1 | 0.000 |

### hyperion: its own get p99 0.48 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 890418 | 656.8 | 8192 | 0.975 |
| wait:query | 127396 | 49.5 | 256 | 0.011 |
| message:Query | 127396 | 25.5 | 64 | 0.005 |
| message:Replication | 392597 | 7.3 | 32 | 0.005 |
| loop:sweep | 890418 | 2.5 | 32 | 0.004 |
| wait:client | 127396 | 14.3 | 128 | 0.003 |
| message:Client | 127396 | 13.0 | 64 | 0.003 |
| message:Apply | 192181 | 7.0 | 32 | 0.002 |
| sweep:judge | 192311 | 4.0 | 16 | 0.001 |
| message:Tick | 1200 | 442.1 | 1024 | 0.001 |
| tick:report | 1200 | 407.4 | 1024 | 0.001 |
| sweep:retention | 192311 | 2.4 | 16 | 0.001 |
| loop:yield | 890418 | 0.5 | 1 | 0.001 |
| message:Proposed | 49201 | 7.8 | 32 | 0.001 |
| sweep:frames | 192311 | 1.0 | 8 | 0.000 |
| count:evictable-partitions | 5 | 35250.0 (a count) | 65536 (a count) | - |
| loop:memory | 890418 | 0.2 | 1 | 0.000 |
| checkpoint:step | 2030 | 72.2 | 1024 | 0.000 |
| count:sealed-frames | 3 | 35251.0 (a count) | 65536 (a count) | - |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| loop:idle-steps | 890418 | 0.1 | 1 | 0.000 |
| count:sweep-frames | 2 | 35248.5 (a count) | 65536 (a count) | - |
| loop:flush | 890418 | 0.1 | 2 | 0.000 |
| loop:flushed | 890418 | 0.0 | 1 | 0.000 |
| tick:disk | 1200 | 7.5 | 32 | 0.000 |
| message:WalSealed | 5 | 1350.6 | 4096 | 0.000 |
| sealed:frames | 5 | 1295.0 | 4096 | 0.000 |
| tick:leadership | 1200 | 3.9 | 64 | 0.000 |
| tick:stalled | 1200 | 3.6 | 16 | 0.000 |
| sweep:advance | 192311 | 0.0 | 1 | 0.000 |
| tick:retired | 1200 | 2.9 | 8 | 0.000 |
| tick:restores | 1200 | 1.7 | 8 | 0.000 |
| tick:backups | 1200 | 1.4 | 8 | 0.000 |
| tick:snapshots | 1200 | 1.2 | 4 | 0.000 |
| sweep:delete | 192311 | 0.0 | 1 | 0.000 |
| tick:repairs | 1200 | 1.1 | 8 | 0.000 |
| tick:deadlines | 1200 | 0.9 | 4 | 0.000 |
| tick:gathers | 1200 | 0.9 | 2 | 0.000 |
| tick:moves | 1200 | 0.8 | 4 | 0.000 |
| message:MarkEvictable | 5 | 168.0 | 512 | 0.000 |
| message:CheckpointWritten | 14 | 25.9 | 64 | 0.000 |
| count:segment-groups | 15 | 21.5 (a count) | 32 (a count) | - |
| message:SegmentCompacted | 5 | 58.6 | 128 | 0.000 |
| message:CoresProbed | 403 | 0.5 | 4 | 0.000 |
| compacted:move | 15 | 12.5 | 32 | 0.000 |
| sealed:advance | 5 | 29.2 | 64 | 0.000 |
| sealed:judge | 5 | 12.6 | 16 | 0.000 |
| compacted:segment | 15 | 3.7 | 8 | 0.000 |
| message:other | 10 | 3.7 | 8 | 0.000 |
| sealed:send | 5 | 3.8 | 8 | 0.000 |
| sealed:retention | 5 | 3.2 | 8 | 0.000 |
| tick:cancels | 1200 | 0.0 | 1 | 0.000 |
| sweep:send | 192311 | 0.0 | 1 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 1 | 0.000 |
| message:NewClient | 5 | 1.2 | 4 | 0.000 |
| count:sealed-segments | 5 | 0.6 (a count) | 2 (a count) | - |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 192311 | 0.0 (a count) | 1 (a count) | - |
| sealed:delete | 5 | 0.0 | 1 | 0.000 |

### titan: its own get p99 0.43 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 821802 | 713.9 | 8192 | 0.978 |
| wait:query | 84234 | 47.5 | 256 | 0.007 |
| message:Replication | 428673 | 6.9 | 32 | 0.005 |
| message:Query | 84234 | 27.1 | 64 | 0.004 |
| loop:sweep | 821802 | 2.6 | 32 | 0.004 |
| message:Apply | 190786 | 7.0 | 32 | 0.002 |
| message:Client | 84228 | 14.2 | 64 | 0.002 |
| wait:client | 84228 | 12.4 | 128 | 0.002 |
| sweep:judge | 190914 | 3.9 | 16 | 0.001 |
| message:Tick | 1200 | 451.3 | 1024 | 0.001 |
| tick:report | 1200 | 416.8 | 1024 | 0.001 |
| sweep:retention | 190914 | 2.4 | 16 | 0.001 |
| message:Proposed | 32239 | 8.7 | 32 | 0.000 |
| loop:yield | 821802 | 0.3 | 1 | 0.000 |
| sweep:frames | 190914 | 1.0 | 8 | 0.000 |
| count:evictable-partitions | 5 | 35272.6 (a count) | 65536 (a count) | - |
| checkpoint:step | 2030 | 73.4 | 1024 | 0.000 |
| loop:memory | 821802 | 0.2 | 1 | 0.000 |
| count:sweep-frames | 3 | 35277.0 (a count) | 65536 (a count) | - |
| count:tick-groups | 1200 | 72.0 (a count) | 128 (a count) | - |
| loop:idle-steps | 821802 | 0.1 | 1 | 0.000 |
| count:sealed-frames | 2 | 35266.0 (a count) | 65536 (a count) | - |
| loop:flush | 821802 | 0.1 | 2 | 0.000 |
| loop:flushed | 821802 | 0.0 | 1 | 0.000 |
| tick:disk | 1200 | 7.2 | 32 | 0.000 |
| message:WalSealed | 5 | 947.4 | 4096 | 0.000 |
| sealed:frames | 5 | 899.2 | 4096 | 0.000 |
| tick:leadership | 1200 | 3.7 | 64 | 0.000 |
| tick:stalled | 1200 | 3.4 | 16 | 0.000 |
| tick:retired | 1200 | 3.0 | 8 | 0.000 |
| sweep:advance | 190914 | 0.0 | 1 | 0.000 |
| tick:restores | 1200 | 1.7 | 8 | 0.000 |
| tick:backups | 1200 | 1.5 | 16 | 0.000 |
| tick:snapshots | 1200 | 1.3 | 4 | 0.000 |
| sweep:delete | 190914 | 0.0 | 1 | 0.000 |
| tick:deadlines | 1200 | 1.1 | 4 | 0.000 |
| tick:repairs | 1200 | 1.0 | 4 | 0.000 |
| tick:gathers | 1200 | 1.0 | 4 | 0.000 |
| tick:moves | 1200 | 0.7 | 4 | 0.000 |
| message:MarkEvictable | 5 | 131.8 | 256 | 0.000 |
| message:CheckpointWritten | 14 | 26.1 | 64 | 0.000 |
| count:segment-groups | 15 | 21.5 (a count) | 32 (a count) | - |
| message:SegmentCompacted | 5 | 61.6 | 128 | 0.000 |
| message:CoresProbed | 403 | 0.6 | 4 | 0.000 |
| compacted:move | 15 | 13.4 | 64 | 0.000 |
| sealed:advance | 5 | 20.2 | 64 | 0.000 |
| sealed:judge | 5 | 12.2 | 16 | 0.000 |
| compacted:segment | 15 | 3.7 | 8 | 0.000 |
| tick:cancels | 1200 | 0.0 | 2 | 0.000 |
| message:other | 10 | 3.4 | 8 | 0.000 |
| sealed:retention | 5 | 6.0 | 32 | 0.000 |
| tick:scrubs | 1200 | 0.0 | 1 | 0.000 |
| sweep:send | 190914 | 0.0 | 1 | 0.000 |
| sealed:send | 5 | 2.4 | 8 | 0.000 |
| tick:held-map | 1200 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 190914 | 0.0 (a count) | 1 (a count) | - |
| count:sealed-segments | 5 | 0.4 (a count) | 2 (a count) | - |
| sealed:delete | 5 | 0.0 | 1 | 0.000 |

## cell-r4-A-cell read100/b1/none, 120 s measured
### europa: its own get p99 0.09 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 31865683 | 19.2 | 128 | 0.851 |
| wait:query | 15913657 | 12.3 | 64 | 0.272 |
| wait:client | 15913719 | 6.8 | 32 | 0.151 |
| message:Query | 15913657 | 2.6 | 8 | 0.057 |
| loop:yield | 31865683 | 0.4 | 16 | 0.019 |
| message:Client | 15913719 | 0.7 | 4 | 0.014 |
| message:Tick | 1434 | 173.7 | 512 | 0.000 |
| tick:report | 1434 | 160.4 | 512 | 0.000 |
| loop:memory | 31865683 | 0.0 | 1 | 0.000 |
| loop:flush | 31865683 | 0.0 | 1 | 0.000 |
| message:Replication | 36206 | 2.9 | 8 | 0.000 |
| count:tick-groups | 1434 | 60.0 (a count) | 64 (a count) | - |
| loop:sweep | 31865683 | 0.0 | 1 | 0.000 |
| loop:flushed | 31865683 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 31865683 | 0.0 | 1 | 0.000 |
| tick:disk | 1434 | 2.6 | 8 | 0.000 |
| tick:leadership | 1434 | 2.5 | 32 | 0.000 |
| tick:stalled | 1434 | 1.0 | 4 | 0.000 |
| message:Admin | 179 | 5.4 | 16 | 0.000 |
| tick:retired | 1434 | 0.5 | 4 | 0.000 |
| tick:restores | 1434 | 0.2 | 2 | 0.000 |
| tick:backups | 1434 | 0.2 | 4 | 0.000 |
| sweep:judge | 144 | 1.3 | 8 | 0.000 |
| tick:repairs | 1434 | 0.1 | 2 | 0.000 |
| sweep:retention | 144 | 0.8 | 8 | 0.000 |
| tick:snapshots | 1434 | 0.1 | 2 | 0.000 |
| tick:gathers | 1434 | 0.1 | 2 | 0.000 |
| tick:moves | 1434 | 0.1 | 2 | 0.000 |
| tick:deadlines | 1434 | 0.1 | 2 | 0.000 |
| tick:cancels | 1434 | 0.1 | 2 | 0.000 |
| sweep:frames | 144 | 0.1 | 2 | 0.000 |
| message:CoresProbed | 476 | 0.0 | 2 | 0.000 |
| tick:scrubs | 1434 | 0.0 | 1 | 0.000 |
| message:other | 12 | 0.2 | 2 | 0.000 |
| count:sweep-segments | 144 | 0.0 (a count) | 1 (a count) | - |
| sweep:advance | 144 | 0.0 | 1 | 0.000 |
| sweep:delete | 144 | 0.0 | 1 | 0.000 |
| sweep:send | 144 | 0.0 | 1 | 0.000 |
| tick:held-map | 1434 | 0.0 | 1 | 0.000 |

### hyperion: its own get p99 0.22 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 10577450 | 45.1 | 512 | 0.808 |
| wait:query | 5255273 | 26.1 | 128 | 0.232 |
| wait:client | 5255372 | 15.7 | 128 | 0.140 |
| message:Query | 5255273 | 9.4 | 32 | 0.084 |
| message:Client | 5255372 | 4.8 | 32 | 0.043 |
| loop:yield | 10577450 | 1.5 | 64 | 0.027 |
| message:Replication | 65222 | 11.6 | 32 | 0.001 |
| message:Tick | 1180 | 455.9 | 1024 | 0.001 |
| tick:report | 1180 | 421.1 | 1024 | 0.001 |
| loop:flush | 10577450 | 0.0 | 2 | 0.001 |
| loop:sweep | 10577450 | 0.0 | 1 | 0.001 |
| loop:memory | 10577450 | 0.0 | 1 | 0.001 |
| loop:flushed | 10577450 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 10577450 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1180 | 72.0 (a count) | 128 (a count) | - |
| tick:disk | 1180 | 7.5 | 32 | 0.000 |
| tick:leadership | 1180 | 4.2 | 64 | 0.000 |
| tick:stalled | 1180 | 3.5 | 16 | 0.000 |
| tick:retired | 1180 | 2.9 | 16 | 0.000 |
| tick:restores | 1180 | 1.7 | 8 | 0.000 |
| tick:backups | 1180 | 1.5 | 16 | 0.000 |
| tick:snapshots | 1180 | 1.4 | 8 | 0.000 |
| tick:repairs | 1180 | 1.1 | 8 | 0.000 |
| tick:gathers | 1180 | 0.9 | 4 | 0.000 |
| tick:deadlines | 1180 | 0.6 | 8 | 0.000 |
| tick:moves | 1180 | 0.6 | 8 | 0.000 |
| sweep:judge | 115 | 5.8 | 32 | 0.000 |
| sweep:retention | 115 | 3.7 | 16 | 0.000 |
| sweep:frames | 115 | 1.2 | 4 | 0.000 |
| tick:cancels | 1180 | 0.0 | 2 | 0.000 |
| tick:scrubs | 1180 | 0.0 | 2 | 0.000 |
| tick:held-map | 1180 | 0.0 | 1 | 0.000 |
| message:CoresProbed | 393 | 0.1 | 2 | 0.000 |
| message:other | 10 | 2.9 | 8 | 0.000 |
| sweep:advance | 115 | 0.1 | 1 | 0.000 |
| count:sweep-segments | 115 | 0.0 (a count) | 1 (a count) | - |
| sweep:delete | 115 | 0.0 | 1 | 0.000 |
| sweep:send | 115 | 0.0 | 1 | 0.000 |

### titan: its own get p99 0.21 ms (the median of its reports)
| kind | count | mean us | p99 us | share of the window |
| --- | --- | --- | --- | --- |
| loop:waiting | 7610306 | 66.2 | 512 | 0.854 |
| wait:query | 3770702 | 25.2 | 128 | 0.161 |
| wait:client | 3770702 | 10.7 | 128 | 0.068 |
| message:Query | 3770702 | 10.6 | 32 | 0.068 |
| message:Client | 3770702 | 5.8 | 32 | 0.037 |
| loop:yield | 7610306 | 0.9 | 32 | 0.011 |
| message:Replication | 67320 | 11.7 | 32 | 0.001 |
| message:Tick | 1180 | 444.8 | 1024 | 0.001 |
| tick:report | 1180 | 409.5 | 1024 | 0.001 |
| loop:sweep | 7610306 | 0.0 | 2 | 0.001 |
| loop:flush | 7610306 | 0.0 | 2 | 0.001 |
| loop:memory | 7610306 | 0.0 | 1 | 0.001 |
| loop:flushed | 7610306 | 0.0 | 1 | 0.000 |
| loop:idle-steps | 7610306 | 0.0 | 1 | 0.000 |
| count:tick-groups | 1180 | 72.0 (a count) | 128 (a count) | - |
| tick:disk | 1180 | 7.5 | 32 | 0.000 |
| tick:leadership | 1180 | 4.0 | 64 | 0.000 |
| tick:stalled | 1180 | 3.4 | 16 | 0.000 |
| tick:retired | 1180 | 3.1 | 16 | 0.000 |
| tick:restores | 1180 | 1.8 | 16 | 0.000 |
| tick:backups | 1180 | 1.6 | 16 | 0.000 |
| tick:snapshots | 1180 | 1.5 | 16 | 0.000 |
| tick:repairs | 1180 | 1.1 | 8 | 0.000 |
| tick:gathers | 1180 | 1.0 | 16 | 0.000 |
| tick:deadlines | 1180 | 0.7 | 8 | 0.000 |
| sweep:judge | 120 | 5.7 | 32 | 0.000 |
| tick:moves | 1180 | 0.6 | 8 | 0.000 |
| sweep:retention | 120 | 3.3 | 16 | 0.000 |
| sweep:frames | 120 | 1.2 | 4 | 0.000 |
| tick:cancels | 1180 | 0.1 | 2 | 0.000 |
| tick:scrubs | 1180 | 0.0 | 2 | 0.000 |
| message:CoresProbed | 392 | 0.1 | 4 | 0.000 |
| message:other | 10 | 3.4 | 8 | 0.000 |
| tick:held-map | 1180 | 0.0 | 2 | 0.000 |
| sweep:advance | 120 | 0.0 | 1 | 0.000 |
| count:sweep-segments | 120 | 0.0 (a count) | 1 (a count) | - |
| sweep:delete | 120 | 0.0 | 1 | 0.000 |
| sweep:send | 120 | 0.0 | 1 | 0.000 |

