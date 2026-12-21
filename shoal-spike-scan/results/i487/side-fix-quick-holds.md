# Item 487's fix, attributed again on M27's side cluster

`python3 -I holds.py holds/titan.txt holds/hyperion.txt holds/europa.txt --markdown` over
`../shoal-benchmarks/shoal-spike-scan/results/i487/side-fix-quick`: one quick round of `m27-exit-lab.sh` with the lab
branch rebased onto the fix (`i487-lab-fix` at `83498040`, on `8919b4d0`), 2026-12-21 03:10 to 03:39 UTC,
`i487-kernel.bt` on titan and hyperion from 20 µs with the blocking calls left out. Every host identical to its
snapshot after. The trace files are kept compressed (`unxz -k holds/*.bt.txt.xz` before running `holds.py`).

By kind (`python3 -I kinds.py` over the table below): 

```text
europa | own fill into a cache not full (a4112) | 2
hyperion | interrupts | 81
hyperion | own fill (no new page) | 13
hyperion | own fill into a cache not full (a4112) | 13
hyperion | own hand | 4
hyperion | own merge after a page read | 14
hyperion | own merge from the cache | 18
hyperion | own pace | 8
hyperion | own rest | 4
hyperion | own serialize | 7
hyperion | syscall clock_gettime | 8
titan | allocator | 6
titan | interrupts | 12
titan | own begin | 1
titan | own fill (no new page) | 6
titan | own fill into a cache not full (a4112) | 4
titan | own merge after a page read | 2
titan | own merge from the cache | 4
titan | own pace | 2
titan | own serialize | 3
titan | syscall read | 1
titan merge us a key [0.45, 1.06, 1.3, 1.52, 4.96, 5.96]
hyperion merge us a key [0.47, 0.55, 0.6, 0.66, 0.74, 0.78, 0.8, 0.86, 0.93, 1.09, 1.09, 1.13, 1.16, 1.18, 1.19, 1.21, 1.68, 2.13, 2.18, 2.58, 2.66, 3.03, 3.4, 3.49, 3.59, 4.28, 5.31, 5.58, 10.11]
```

| Run | Read | cpu, us | wall, us | keys | rows | parts, us | counts | allocs (big): calls | faults, switches | syscalls, us | interrupts, us | verdict | baseline: merge ns a key, hold mean us |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| titan.txt | titan | 102.8 | 105.5 | 0 | 0 | ser 97.4 bod 1.5 res 6.2 | - | 1 (0): a21664 | 9+0, 0+0 | madvise 45.8 | - | allocator | 195, 17.1 |
| titan.txt | titan | 105.6 | 108.7 | 134 | 134 | fil 77.9 mer 19.1 han 3.7 pac 1.0 res 6.2 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 0+0, 0+0 | madvise 60.8 | - | allocator | 195, 17.1 |
| titan.txt | titan | 267.2 | 270.7 | 0 | 0 | fil 248.3 mer 22.0 | page_reads 1 fills 1 | 6 (0): a4112,a48,f520,f64,a520,a64 | 0+0, 0+0 | madvise 218.2 | - | allocator | 195, 17.1 |
| titan.txt | titan | 140.7 | 143.6 | 145 | 145 | fil 126.4 mer 3.3 han 5.4 pac 1.7 res 6.4 | page_reads 1 | 5 (0): a4112,a48,f520,f64,a18 | 0+0, 0+0 | madvise 108.5 | - | allocator | 195, 17.1 |
| titan.txt | titan | 177.4 | 180.3 | 0 | 0 | ser 172.5 bod 1.1 res 6.3 | - | 1 (0): a21664 | 9+0, 0+0 | madvise 109.0 | - | allocator | 195, 17.1 |
| titan.txt | titan | 100.9 | 104.0 | 128 | 128 | fil 73.1 mer 13.1 han 8.4 pac 1.9 res 6.3 | page_reads 1 | 5 (0): a4112,a48,f520,f64,a18 | 4+0, 0+0 | madvise 35.1 | - | allocator | 195, 17.1 |
| titan.txt | titan | 129.2 | 154.9 | 48 | 48 | beg 1.3 fil 9.5 mer 73.0 han 29.8 res 55.9 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own merge | 195, 17.1 |
| titan.txt | titan | 288.2 | 292.3 | 119 | 119 | fil 254.7 mer 18.3 han 5.5 pac 3.0 res 11.2 | page_reads 1 | 6 (0): a4112,a48,f4096,f520,f64,a18 | 1+0, 0+0 | - | - | own fill | 195, 17.1 |
| titan.txt | titan | 108.3 | 111.8 | 124 | 0 | fil 33.2 mer 4.6 pac 71.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | - | own pace | 195, 17.1 |
| titan.txt | titan | 109.6 | 114.5 | 82 | 82 | fil 45.3 mer 32.8 han 21.3 pac 2.0 res 11.7 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | softirq-net-rx 25.6 | own fill | 195, 17.1 |
| titan.txt | titan | 162.6 | 166.9 | 0 | 0 | beg 1.8 fil 114.4 mer 20.0 res 8.0 | runs 2 page_hits 2 fills 3 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-net-rx 34.1 | own fill | 195, 17.1 |
| titan.txt | titan | 136.0 | 138.7 | 0 | 0 | dra 1.0 ser 121.8 bod 10.0 res 6.3 | - | 1 (0): a21664 | 0+0, 0+0 | - | softirq-timer 43.5 | interrupts | 195, 17.1 |
| titan.txt | titan | 125.9 | 133.9 | 64 | 64 | fil 90.5 mer 31.5 han 2.4 pac 2.0 res 6.2 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+1 | - | softirq-net-rx 43.3, softirq-timer 31.7 | interrupts | 195, 17.1 |
| titan.txt | titan | 118.5 | 121.5 | 0 | 0 | dra 1.4 ser 106.1 bod 4.4 res 9.8 | - | 4 (0): a21664,a128,a64,a96 | 0+0, 0+0 | - | - | own serialize | 195, 17.1 |
| titan.txt | titan | 131.9 | 134.3 | 0 | 0 | dra 1.1 ser 27.4 bod 1.7 res 5.8 | - | 1 (0): a21664 | 0+0, 0+0 | clock_gettime 82.4 | softirq-net-rx 49.0 | interrupts | 195, 17.1 |
| titan.txt | titan | 137.7 | 140.0 | 16 | 16 | fil 53.2 mer 79.3 res 24.3 | runs 2 page_hits 2 fills 2 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own merge | 195, 17.1 |
| titan.txt | titan | 100.4 | 345.4 | 51 | 51 | fil 301.1 mer 7.9 han 14.4 pac 2.5 res 19.0 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+1 | - | softirq-net-rx 20.3 | own fill | 195, 17.1 |
| titan.txt | titan | 126.9 | 130.8 | 117 | 117 | fil 58.1 mer 20.9 han 3.6 pac 2.0 res 44.1 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | softirq-net-rx 22.2 | own fill | 195, 17.1 |
| titan.txt | titan | 108.3 | 111.0 | 48 | 48 | fil 5.3 mer 86.6 han 1.7 pac 1.6 res 15.2 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | softirq-timer 48.9 | interrupts | 195, 17.1 |
| titan.txt | titan | 101.5 | 109.4 | 0 | 0 | dra 15.5 ser 80.2 bod 2.2 res 5.8 | - | 1 (0): a21664 | 0+0, 0+0 | - | softirq-timer 43.2 | interrupts | 195, 17.1 |
| titan.txt | titan | 106.0 | 121.7 | 80 | 80 | fil 3.0 mer 84.6 han 16.5 res 15.1 | runs 2 page_hits 2 fills 2 ranges 1 | 1 (0): a18 | 0+0, 0+1 | - | - | own merge | 195, 17.1 |
| titan.txt | titan | 103.9 | 107.6 | 144 | 144 | fil 3.8 mer 76.0 han 4.0 res 22.1 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | softirq-timer 38.4 | interrupts | 195, 17.1 |
| titan.txt | titan | 100.2 | 103.9 | 48 | 48 | fil 3.7 mer 68.4 han 21.3 res 8.3 | runs 2 page_hits 2 fills 2 ranges 1 | 1 (0): a18 | 0+0, 0+0 | - | softirq-timer 38.3 | interrupts | 195, 17.1 |
| titan.txt | titan | 199.6 | 201.8 | 0 | 0 | ser 195.0 res 5.3 | - | 1 (0): a21664 | 1+0, 0+0 | - | - | own serialize | 195, 17.1 |
| titan.txt | titan | 104.1 | 112.0 | 120 | 120 | fil 37.1 mer 53.5 han 5.8 pac 2.7 res 10.9 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | - | own merge | 195, 17.1 |
| titan.txt | titan | 102.0 | 111.5 | 0 | 0 | fil 15.9 mer 94.9 | runs 2 page_hits 2 fills 3 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-timer 56.8 | interrupts | 195, 17.1 |
| titan.txt | titan | 104.1 | 115.7 | 0 | 0 | fil 106.2 | page_reads 1 fills 1 | 7 (0): f48,a48,f4096,f520,f64,a520,a64 | 0+0, 0+0 | - | - | own fill | 195, 17.1 |
| titan.txt | titan | 104.0 | 108.0 | 0 | 0 | fil 91.6 mer 12.9 | runs 2 page_hits 2 fills 3 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-timer 41.6 | interrupts | 195, 17.1 |
| titan.txt | titan | 105.3 | 108.9 | 75 | 0 | fil 8.7 mer 23.1 pac 47.4 | page_reads 1 | 7 (0): f48,a48,f4096,f520,f64,a64,a456 | 0+0, 0+0 | clock_gettime 12.6 | softirq-net-rx 8.3 | own pace | 195, 17.1 |
| titan.txt | titan | 117.7 | 123.5 | 32 | 0 | fil 86.1 mer 24.9 pac 11.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 50.2 | interrupts | 195, 17.1 |
| titan.txt | titan | 122.9 | 127.5 | 32 | 0 | fil 76.5 mer 35.6 pac 12.9 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 40.7 | interrupts | 195, 17.1 |
| titan.txt | titan | 112.4 | 135.8 | 0 | 0 | ser 74.8 bod 12.7 res 61.8 | - | 1 (0): a21664 | 0+0, 0+0 | - | - | own serialize | 195, 17.1 |
| titan.txt | titan | 140.1 | 142.8 | 142 | 54 | fil 125.5 mer 9.0 han 1.7 res 5.3 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 4+0, 0+0 | - | - | own fill | 195, 17.1 |
| titan.txt | titan | 108.3 | 110.8 | 146 | 146 | fil 87.4 mer 12.9 han 3.9 res 5.4 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 4+0, 0+0 | - | - | own fill | 195, 17.1 |
| titan.txt | titan | 166.2 | 168.9 | 161 | 46 | fil 150.3 mer 10.1 han 1.5 res 5.5 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 4+0, 0+0 | - | - | own fill | 195, 17.1 |
| titan.txt | titan | 147.7 | 233.4 | 0 | 0 | beg 1.3 fil 41.3 mer 4.5 res 1.5 | runs 2 fills 1 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | read 177.0 | softirq-tasklet 23.7, softirq-net-rx 23.1 | syscall read | 195, 17.1 |
| titan.txt | titan | 187.3 | 191.1 | 0 | 0 | fil 193.8 | page_reads 1 fills 1 | 6 (0): f48,a48,f520,f64,a520,a64 | 0+0, 0+0 | - | softirq-net-tx 24.0 | own fill | 195, 17.1 |
| titan.txt | titan | 158.2 | 161.6 | 146 | 146 | fil 83.5 mer 61.4 han 4.5 pac 2.6 res 7.5 | page_reads 1 | 6 (0): f48,a48,f520,f64,a18,r20 | 0+0, 0+0 | - | softirq-net-tx 74.0 | interrupts | 195, 17.1 |
| titan.txt | titan | 193.6 | 196.8 | 16 | 16 | beg 62.1 fil 10.9 mer 62.0 han 12.0 res 48.1 | runs 2 page_hits 2 fills 2 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-tasklet 41.0 | own begin | 195, 17.1 |
| titan.txt | titan | 218.5 | 220.7 | 16 | 16 | fil 40.2 mer 95.3 han 79.3 res 5.1 | runs 2 page_hits 2 fills 2 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-rx 53.5 | own merge | 195, 17.1 |
| titan.txt | titan | 122.2 | 125.3 | 37 | 37 | fil 37.0 mer 48.2 han 2.1 pac 19.5 res 16.3 | page_reads 1 | 4 (0): f48,a48,f520,f64 | 0+0, 0+0 | - | - | own merge | 195, 17.1 |
| hyperion.txt | hyperion | 101.4 | 104.6 | 96 | 96 | fil 21.2 mer 63.7 han 2.9 pac 9.2 res 6.2 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 1+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 127.2 | 130.1 | 0 | 0 | beg 2.6 fil 97.3 mer 28.7 | maps 1 runs 3 page_hits 3 fills 4 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 115.2 | 118.1 | 0 | 0 | ser 102.5 bod 2.7 res 12.4 | - | 4 (0): a21664,a128,a64,a96 | 0+0, 0+0 | - | softirq-timer 63.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 100.2 | 102.6 | 16 | 16 | fil 2.1 mer 93.5 res 5.7 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 30.2, softirq-net-rx 21.8 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 105.1 | 108.2 | 32 | 32 | beg 1.0 fil 3.5 mer 47.6 han 2.7 res 35.5 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | clock_gettime 28.6 | softirq-net-rx 41.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 110.7 | 113.9 | 57 | 0 | fil 61.1 mer 41.2 pac 9.7 | page_reads 1 | 6 (0): a4112,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 52.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 116.0 | 136.5 | 62 | 0 | fil 51.9 mer 51.5 pac 50.6 | page_reads 1 | 6 (0): a4112,a48,f4096,f520,f64,a64 | 0+0, 0+0 | getrusage 41.3 | softirq-net-rx 83.8 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 104.9 | 108.1 | 64 | 64 | fil 20.9 mer 76.3 han 2.0 res 8.0 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-tasklet 21.1 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 123.6 | 126.8 | 0 | 0 | dra 1.1 ser 31.4 bod 3.7 res 7.2 | - | 4 (0): a21664,a128,a64,a96 | 0+0, 0+0 | - | softirq-timer 40.1, softirq-net-rx 23.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 273.7 | 277.1 | 81 | 0 | fil 256.0 mer 10.2 pac 10.8 | page_reads 1 | 6 (0): a4112,a48,f4096,f520,f64,a64 | 1+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 111.7 | 121.0 | 69 | 0 | fil 67.6 mer 31.2 pac 8.1 | page_reads 1 | 6 (0): a4112,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 30.8 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 108.5 | 112.8 | 0 | 66 | han 4.2 pac 32.7 res 8.0 | - | 1 (0): f64 | 0+0, 0+0 | - | softirq-net-rx 56.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 119.6 | 124.0 | 65 | 65 | beg 1.0 fil 3.3 mer 31.8 han 2.3 res 18.9 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | clock_gettime 61.8 | softirq-timer 31.2 | syscall clock_gettime | 219, 18.4 |
| hyperion.txt | hyperion | 107.2 | 111.0 | 72 | 0 | fil 67.8 mer 22.2 pac 18.7 | page_reads 1 | 6 (0): a4112,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 25.4 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 109.6 | 115.8 | 0 | 0 | fil 44.7 mer 94.1 res 1.8 | maps 1 runs 3 page_hits 3 fills 4 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | getrusage 24.6 | softirq-net-rx 20.3 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 108.4 | 111.3 | 0 | 0 | fil 66.8 mer 44.2 res 1.6 | maps 1 runs 3 page_hits 3 fills 4 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 107.0 | 113.9 | 32 | 32 | beg 3.6 fil 5.4 mer 53.8 res 50.4 | maps 1 runs 3 page_hits 4 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | clock_gettime 23.6 | softirq-net-rx 27.7 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 121.2 | 125.2 | 41 | 0 | fil 94.5 mer 5.2 pac 23.0 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 39.3, softirq-net-rx 20.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 109.3 | 113.4 | 54 | 0 | fil 9.3 mer 7.9 pac 28.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 53.5 | - | syscall clock_gettime | 219, 18.4 |
| hyperion.txt | hyperion | 235.7 | 265.3 | 16 | 16 | beg 4.0 fil 5.1 mer 49.3 han 129.2 res 9.2 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | clock_gettime 35.6 | softirq-net-tx 44.4, softirq-net-rx 20.1 | own hand | 219, 18.4 |
| hyperion.txt | hyperion | 184.6 | 187.9 | 16 | 16 | beg 4.1 fil 3.5 mer 161.7 han 1.1 res 15.7 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-tx 23.8 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 152.3 | 155.5 | 48 | 48 | beg 3.8 fil 4.0 mer 138.1 han 1.5 res 8.1 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 58.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 102.0 | 200.1 | 16 | 16 | beg 11.2 fil 4.0 mer 41.2 han 1.7 res 33.8 | maps 1 runs 3 page_hits 3 fills 3 ranges 1 | 0 (0): - | 0+0, 0+1 | - | softirq-net-rx 20.6 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 103.8 | 107.6 | 61 | 0 | fil 31.4 mer 52.7 pac 9.7 | page_reads 1 | 7 (0): f48,a48,f4096,f520,f64,a64,a456 | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 124.2 | 246.9 | 42 | 0 | fil 141.3 mer 96.6 pac 7.7 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+1 | - | softirq-timer 31.0, softirq-net-rx 21.5 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 106.8 | 109.9 | 30 | 30 | fil 3.7 mer 11.8 han 1.0 res 21.3 | runs 4 page_hits 5 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 35.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 122.9 | 127.3 | 0 | 0 | fil 88.9 mer 36.3 | runs 4 page_hits 5 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | clock_gettime 73.8 | softirq-timer 44.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 101.2 | 105.3 | 36 | 36 | fil 29.5 mer 11.1 han 2.7 pac 51.9 res 8.8 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | - | own pace | 219, 18.4 |
| hyperion.txt | hyperion | 117.9 | 121.3 | 61 | 61 | fil 6.0 mer 41.1 han 55.7 res 17.7 | runs 4 page_hits 5 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-rx 24.9 | own hand | 219, 18.4 |
| hyperion.txt | hyperion | 163.9 | 168.4 | 0 | 0 | beg 1.5 fil 31.4 mer 41.9 res 2.2 | runs 4 page_hits 5 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | clock_gettime 42.5 | softirq-timer 23.5 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 126.3 | 133.6 | 80 | 0 | fil 21.9 mer 9.7 pac 74.7 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | - | own pace | 219, 18.4 |
| hyperion.txt | hyperion | 118.6 | 132.2 | 54 | 54 | beg 1.1 fil 20.3 mer 19.5 han 1.9 res 24.3 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | clock_gettime 28.9 | - | own rest | 219, 18.4 |
| hyperion.txt | hyperion | 135.9 | 138.9 | 48 | 48 | beg 1.0 fil 4.9 mer 115.9 han 1.5 res 7.4 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 35.7, softirq-net-rx 26.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 125.2 | 129.7 | 32 | 32 | fil 4.1 mer 111.7 han 2.0 res 8.2 | runs 4 page_hits 4 fills 4 ranges 1 | 1 (0): a18 | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 123.7 | 135.1 | 55 | 0 | fil 50.8 mer 9.8 pac 77.5 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 66.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 135.0 | 149.5 | 84 | 84 | fil 97.1 mer 25.3 han 4.9 pac 2.1 res 19.5 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a18 | 0+0, 0+0 | - | softirq-net-rx 48.3 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 112.7 | 120.4 | 90 | 55 | fil 66.7 mer 37.4 han 2.3 pac 1.6 res 11.0 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | softirq-timer 34.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 113.3 | 117.8 | 58 | 58 | fil 8.7 mer 43.0 han 33.2 pac 2.3 res 8.2 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 101.1 | 103.6 | 16 | 16 | fil 2.0 mer 94.8 res 5.8 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 63.0 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 106.8 | 109.8 | 16 | 16 | beg 1.1 fil 17.7 mer 38.4 res 51.8 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own rest | 219, 18.4 |
| hyperion.txt | hyperion | 106.6 | 109.6 | 16 | 16 | beg 1.2 fil 14.5 mer 84.9 res 8.3 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 109.8 | 112.9 | 16 | 16 | beg 1.2 fil 8.2 mer 54.4 han 1.3 res 16.1 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | clock_gettime 23.7 | softirq-net-rx 27.0 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 103.6 | 120.1 | 0 | 0 | fil 44.1 mer 24.9 res 1.8 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | clock_gettime 19.0 | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 147.2 | 150.3 | 0 | 0 | ser 131.4 bod 2.1 res 15.9 | - | 1 (0): a21664 | 0+0, 0+0 | - | softirq-timer 44.3, softirq-net-rx 29.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 100.1 | 103.7 | 16 | 16 | fil 73.5 mer 18.8 han 1.4 res 6.8 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 40.9 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 120.4 | 123.2 | 0 | 0 | fil 75.5 mer 41.7 res 5.2 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-net-rx 21.5 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 120.2 | 122.4 | 0 | 0 | ser 86.7 bod 24.4 res 10.6 | - | 4 (0): a21664,a128,a64,a96 | 0+0, 0+0 | - | - | own serialize | 219, 18.4 |
| hyperion.txt | hyperion | 101.8 | 105.3 | 16 | 16 | fil 3.5 mer 58.6 han 34.0 res 9.1 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-rx 56.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 136.1 | 145.0 | 16 | 16 | beg 1.5 fil 93.7 mer 12.0 han 2.9 res 29.1 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 46.9, softirq-net-rx 26.9 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 160.7 | 167.6 | 16 | 16 | beg 1.4 fil 8.5 mer 125.6 han 19.9 res 8.8 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 59.0 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 133.2 | 136.5 | 16 | 16 | fil 114.6 mer 12.0 res 8.3 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 47.1, softirq-net-rx 42.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 109.1 | 111.9 | 32 | 32 | fil 5.3 mer 97.0 han 1.1 res 7.3 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 111.9 | 116.2 | 115 | 115 | fil 33.5 mer 46.9 han 6.4 pac 19.5 res 8.1 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a18 | 0+0, 0+0 | - | softirq-net-rx 33.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 111.6 | 123.2 | 16 | 16 | fil 6.4 mer 100.3 res 15.3 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 52.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 108.5 | 114.1 | 16 | 16 | fil 84.1 mer 18.2 res 6.4 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 54.5 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 116.8 | 120.8 | 16 | 16 | beg 1.1 fil 48.7 mer 57.4 han 2.1 res 9.1 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 135.4 | 139.9 | 62 | 61 | fil 77.2 mer 8.2 han 9.2 pac 2.9 res 20.8 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | clock_gettime 11.3 | softirq-net-rx 26.2 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 107.3 | 110.3 | 75 | 0 | fil 75.5 mer 24.1 pac 8.5 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 42.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 134.2 | 138.4 | 66 | 0 | fil 91.4 mer 12.7 pac 24.4 res 7.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 117.5 | 134.5 | 0 | 0 | beg 1.1 fil 112.4 mer 21.2 res 1.3 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-timer 42.5 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 159.9 | 164.4 | 79 | 0 | fil 43.3 mer 54.4 pac 64.2 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 28.1, softirq-timer 22.3 | own pace | 219, 18.4 |
| hyperion.txt | hyperion | 205.4 | 209.0 | 16 | 16 | beg 1.0 fil 6.3 mer 157.6 han 1.2 res 43.4 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-rx 106.1, softirq-timer 27.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 105.2 | 114.4 | 71 | 0 | fil 21.2 mer 7.5 pac 83.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 25.2 | softirq-net-rx 27.2 | own pace | 219, 18.4 |
| hyperion.txt | hyperion | 101.1 | 104.9 | 69 | 69 | fil 10.5 mer 79.7 han 3.0 pac 2.5 res 7.2 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 105.6 | 116.6 | 16 | 16 | fil 20.4 mer 34.1 res 8.3 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | clock_gettime 25.1 | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 163.7 | 167.7 | 87 | 0 | fil 132.8 mer 22.6 pac 9.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 69.8, softirq-timer 31.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 107.1 | 111.0 | 70 | 0 | fil 39.3 mer 35.2 pac 33.9 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 20.9 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 108.3 | 112.4 | 72 | 72 | fil 31.0 mer 10.6 han 58.3 pac 2.4 res 8.1 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a18 | 0+0, 0+0 | - | softirq-net-rx 27.2 | own hand | 219, 18.4 |
| hyperion.txt | hyperion | 114.3 | 132.9 | 32 | 32 | beg 1.2 fil 5.4 mer 101.1 han 1.1 res 20.4 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 32.7, softirq-net-rx 20.9 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 200.0 | 204.2 | 71 | 71 | fil 8.4 mer 35.3 han 3.2 pac 2.3 res 8.2 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | clock_gettime 140.6 | softirq-net-rx 102.4, softirq-timer 29.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 117.4 | 122.8 | 32 | 0 | fil 12.1 mer 98.1 pac 9.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 41.8 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 149.2 | 152.4 | 27 | 0 | fil 9.9 mer 133.2 pac 19.9 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 62.0, softirq-timer 29.8 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 101.2 | 110.0 | 55 | 0 | fil 52.5 mer 9.0 pac 46.6 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 34.8 | softirq-net-rx 35.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 179.2 | 182.1 | 0 | 0 | dra 1.1 ser 157.5 bod 16.8 res 7.1 | - | 1 (0): a21664 | 0+0, 0+0 | - | softirq-timer 58.7, softirq-net-rx 28.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 107.5 | 110.8 | 73 | 0 | fil 61.4 mer 13.1 pac 8.8 res 26.1 | page_reads 1 | 7 (0): f48,a48,f4096,f520,f64,a64,a456 | 0+0, 0+0 | - | softirq-net-rx 47.9 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 125.4 | 153.9 | 76 | 0 | fil 9.3 mer 37.6 pac 35.8 res 42.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 26.4 | softirq-net-rx 24.4 | own rest | 219, 18.4 |
| hyperion.txt | hyperion | 110.7 | 113.9 | 0 | 0 | dra 1.1 ser 101.0 bod 3.3 res 7.7 | - | 4 (0): a21664,a128,a64,a96 | 0+0, 0+0 | - | softirq-timer 32.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 110.4 | 113.7 | 53 | 0 | fil 68.8 mer 17.2 pac 34.2 | page_reads 1 | 7 (0): f48,a48,f4096,f520,f64,a64,a456 | 0+0, 0+0 | - | softirq-timer 37.9 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 104.0 | 107.9 | 62 | 0 | fil 29.2 mer 48.5 pac 27.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 120.8 | 135.9 | 50 | 0 | fil 107.7 mer 4.6 pac 21.0 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 60.4, softirq-net-rx 24.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 108.3 | 111.7 | 46 | 0 | fil 7.5 mer 35.9 pac 8.2 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 54.7 | softirq-net-rx 50.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 150.2 | 152.7 | 16 | 16 | fil 131.4 mer 11.9 res 7.3 | runs 4 page_hits 5 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 46.1, softirq-net-rx 34.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 106.1 | 108.8 | 16 | 16 | fil 88.7 mer 11.1 res 7.0 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 51.3 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 108.0 | 111.8 | 41 | 0 | fil 19.6 mer 46.1 pac 9.0 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 29.0 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 123.5 | 127.2 | 68 | 0 | fil 25.2 mer 31.0 pac 32.2 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 18.7 | softirq-timer 9.3 | own pace | 219, 18.4 |
| hyperion.txt | hyperion | 112.1 | 116.6 | 85 | 0 | fil 59.4 mer 26.1 pac 28.7 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 41.5 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 114.1 | 118.4 | 54 | 0 | fil 85.5 mer 20.0 pac 9.8 | page_reads 1 | 7 (0): f48,a48,f4096,f520,f64,a64,a456 | 0+0, 0+0 | - | softirq-net-rx 52.3 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 106.7 | 109.7 | 0 | 0 | beg 2.6 fil 67.6 mer 38.2 res 1.2 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-net-rx 22.5 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 116.2 | 120.7 | 87 | 0 | fil 8.8 mer 52.0 pac 26.2 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 163.3 | 167.6 | 47 | 0 | fil 120.7 mer 33.6 pac 10.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 35.3, softirq-net-rx 30.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 100.9 | 107.2 | 0 | 0 | fil 69.0 mer 12.5 res 1.2 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | clock_gettime 42.4 | softirq-net-rx 21.1 | syscall clock_gettime | 219, 18.4 |
| hyperion.txt | hyperion | 282.0 | 285.0 | 0 | 0 | dra 1.0 ser 272.5 bod 2.6 res 9.4 | - | 1 (0): a21664 | 1+0, 0+0 | - | - | own serialize | 219, 18.4 |
| hyperion.txt | hyperion | 309.4 | 313.4 | 0 | 0 | dra 2.5 ser 296.8 bod 3.2 res 11.8 | - | 1 (0): a21664 | 9+0, 0+0 | - | - | own serialize | 219, 18.4 |
| hyperion.txt | hyperion | 208.4 | 211.0 | 0 | 0 | dra 1.5 ser 198.7 bod 3.8 res 6.9 | - | 4 (0): a21664,a128,a64,a96 | 1+0, 0+0 | - | - | own serialize | 219, 18.4 |
| hyperion.txt | hyperion | 119.5 | 123.6 | 64 | 0 | fil 26.9 mer 77.5 pac 9.5 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 26.9 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 101.6 | 105.6 | 58 | 0 | fil 19.5 mer 7.3 pac 77.9 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 71.7 | softirq-timer 49.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 124.7 | 128.4 | 0 | 0 | fil 105.3 mer 18.7 res 1.0 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-timer 34.7, softirq-net-rx 33.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 156.4 | 160.7 | 76 | 0 | fil 68.0 mer 15.5 pac 68.1 res 7.6 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 25.1, softirq-timer 22.1 | own pace | 219, 18.4 |
| hyperion.txt | hyperion | 109.6 | 117.7 | 65 | 0 | fil 12.0 mer 30.7 pac 70.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 59.6 | softirq-timer 25.7 | syscall clock_gettime | 219, 18.4 |
| hyperion.txt | hyperion | 102.0 | 121.1 | 48 | 0 | fil 64.9 mer 17.8 pac 36.6 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 32.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 112.9 | 115.1 | 0 | 0 | fil 8.7 mer 10.2 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | clock_gettime 92.6 | softirq-timer 74.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 116.5 | 120.4 | 32 | 0 | fil 8.1 mer 70.5 pac 22.1 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 37.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 101.4 | 104.1 | 53 | 53 | fil 11.3 mer 4.4 han 2.4 pac 79.2 res 6.2 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | - | softirq-timer 49.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 132.5 | 137.4 | 44 | 0 | fil 39.0 mer 49.3 pac 67.5 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 37.0 | softirq-net-rx 31.5 | own pace | 219, 18.4 |
| hyperion.txt | hyperion | 102.1 | 108.8 | 22 | 6 | beg 1.1 fil 24.5 mer 12.8 han 1.1 res 66.8 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 29.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 104.6 | 108.6 | 54 | 0 | fil 32.8 mer 43.9 pac 11.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 50.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 127.1 | 131.1 | 54 | 0 | fil 78.0 mer 18.0 pac 32.6 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 107.8 | 112.7 | 39 | 0 | fil 10.1 mer 36.1 pac 10.9 res 23.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 26.9 | softirq-net-rx 22.4 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 188.4 | 207.6 | 28 | 0 | fil 105.8 mer 10.5 pac 9.8 res 64.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 57.4, softirq-timer 27.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 109.7 | 114.2 | 64 | 64 | fil 22.2 mer 70.0 han 3.6 pac 2.3 res 23.0 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a18 | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 105.0 | 109.3 | 32 | 32 | fil 5.4 mer 70.0 han 1.8 res 29.3 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-rx 34.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 231.8 | 258.2 | 44 | 0 | fil 9.6 mer 39.5 pac 181.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 129.1, softirq-timer 34.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 109.4 | 117.3 | 54 | 0 | fil 23.9 mer 40.3 pac 52.6 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 40.0 | softirq-net-rx 20.4 | syscall clock_gettime | 219, 18.4 |
| hyperion.txt | hyperion | 160.6 | 164.7 | 48 | 0 | fil 10.9 mer 70.0 pac 10.8 res 72.0 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 23.7 | own rest | 219, 18.4 |
| hyperion.txt | hyperion | 110.8 | 113.9 | 46 | 46 | beg 1.2 fil 5.3 mer 36.9 han 1.4 res 8.2 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 103.3 | 108.0 | 74 | 74 | fil 8.2 mer 31.5 han 21.2 pac 2.2 res 8.9 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a18 | 0+0, 0+0 | clock_gettime 28.9 | softirq-net-rx 22.7 | syscall clock_gettime | 219, 18.4 |
| hyperion.txt | hyperion | 106.3 | 110.7 | 42 | 0 | fil 9.4 mer 49.5 pac 27.0 | page_reads 1 | 7 (0): f48,a48,f4096,f520,f64,a64,a456 | 0+0, 0+0 | - | softirq-net-rx 25.8 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 124.8 | 134.4 | 0 | 0 | dra 1.3 ser 109.5 bod 8.5 res 15.1 | - | 1 (0): a21664 | 9+0, 0+0 | - | - | own serialize | 219, 18.4 |
| hyperion.txt | hyperion | 100.8 | 127.9 | 64 | 0 | fil 10.5 mer 77.8 pac 10.7 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 73.5 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 115.2 | 120.3 | 32 | 32 | fil 12.0 mer 82.6 han 1.1 res 23.2 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 48.8 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 136.4 | 139.6 | 57 | 0 | fil 8.4 mer 61.9 pac 9.2 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 16.9 | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 107.1 | 131.2 | 0 | 0 | dra 21.6 ser 78.6 bod 2.7 res 28.2 | - | 4 (0): a21664,a128,a64,a96 | 5+0, 0+0 | clock_gettime 22.3 | - | own serialize | 219, 18.4 |
| hyperion.txt | hyperion | 114.4 | 118.0 | 48 | 48 | fil 5.3 mer 87.6 han 15.1 res 8.2 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-rx 34.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 106.5 | 110.5 | 38 | 38 | fil 15.9 mer 18.9 han 65.3 res 24.4 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own hand | 219, 18.4 |
| hyperion.txt | hyperion | 165.2 | 195.1 | 50 | 0 | fil 54.8 mer 10.9 pac 96.6 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 22.6 | softirq-net-rx 33.3, softirq-timer 23.6 | own pace | 219, 18.4 |
| hyperion.txt | hyperion | 119.2 | 122.7 | 48 | 0 | fil 7.6 mer 104.4 pac 9.4 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 21.6 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 106.2 | 110.3 | 55 | 0 | fil 19.3 mer 62.2 pac 34.8 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 119.6 | 122.1 | 0 | 0 | dra 1.0 ser 37.6 bod 77.7 res 5.7 | - | 1 (0): a21664 | 0+0, 0+0 | - | softirq-timer 57.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 107.3 | 110.8 | 64 | 0 | fil 11.3 mer 54.2 pac 23.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 15.2 | softirq-net-rx 49.6 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 148.7 | 154.1 | 52 | 0 | fil 10.2 mer 43.6 pac 31.1 res 54.0 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | getrusage 20.4, clock_gettime 7.2 | softirq-net-rx 63.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 105.9 | 109.0 | 0 | 0 | dra 1.3 ser 45.6 bod 54.4 res 7.8 | - | 4 (0): a21664,a128,a64,a96 | 0+0, 0+0 | - | softirq-timer 30.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 161.4 | 165.3 | 47 | 0 | fil 42.5 mer 5.8 pac 28.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 78.4 | softirq-net-rx 26.5 | syscall clock_gettime | 219, 18.4 |
| hyperion.txt | hyperion | 117.8 | 122.4 | 63 | 0 | fil 54.2 mer 4.8 pac 27.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 20.3 | softirq-net-rx 30.0 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 118.4 | 122.1 | 64 | 0 | fil 7.8 mer 102.7 pac 11.1 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 47.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 105.1 | 109.5 | 61 | 0 | fil 91.2 mer 6.0 pac 19.1 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 103.7 | 107.4 | 0 | 0 | beg 1.2 fil 85.0 mer 16.1 res 1.8 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-timer 36.5 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 135.8 | 139.8 | 82 | 0 | fil 86.6 mer 4.8 pac 46.5 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 73.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 109.5 | 118.7 | 33 | 0 | fil 47.8 mer 11.2 pac 57.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 44.7 | - | syscall clock_gettime | 219, 18.4 |
| hyperion.txt | hyperion | 142.1 | 145.2 | 0 | 0 | fil 24.5 mer 18.3 res 1.2 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | clock_gettime 87.2 | softirq-timer 42.5, softirq-net-rx 28.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 112.0 | 116.1 | 48 | 0 | fil 38.6 mer 65.8 pac 18.9 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-net-rx 28.6, softirq-timer 22.9 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 109.1 | 111.6 | 61 | 61 | beg 1.2 fil 5.8 mer 28.8 han 1.5 res 6.5 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 151.4 | 156.8 | 48 | 0 | fil 47.2 mer 7.5 pac 101.3 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | clock_gettime 90.8 | softirq-timer 28.7, softirq-net-rx 25.3 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 123.0 | 127.3 | 32 | 0 | fil 4.6 mer 111.3 res 7.1 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 36.0, softirq-net-rx 21.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 103.3 | 130.8 | 16 | 0 | beg 1.3 fil 106.2 mer 11.9 res 10.4 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+1 | - | softirq-timer 56.0 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 180.6 | 229.8 | 0 | 0 | beg 1.0 fil 47.8 mer 109.0 res 1.4 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | clock_gettime 43.2 | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 120.0 | 126.7 | 32 | 0 | fil 108.0 mer 4.4 pac 11.1 | page_reads 1 | 6 (0): f48,a48,f4096,f520,f64,a64 | 0+0, 0+0 | - | softirq-timer 47.0, softirq-net-rx 22.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 100.7 | 104.5 | 16 | 0 | fil 5.5 mer 81.6 res 7.3 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-timer 51.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 102.4 | 106.2 | 16 | 0 | beg 4.2 fil 23.6 mer 68.4 res 7.2 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 122.9 | 128.2 | 0 | 0 | fil 114.2 mer 10.0 res 1.5 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | clock_gettime 32.6 | softirq-timer 41.7 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 123.3 | 128.6 | 16 | 0 | beg 21.7 fil 6.3 mer 42.6 res 10.1 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | clock_gettime 15.7 | softirq-net-rx 20.1 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 156.8 | 162.2 | 16 | 0 | beg 1.0 fil 39.2 mer 99.7 res 26.2 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-rx 46.3, softirq-timer 42.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 108.8 | 113.4 | 0 | 0 | fil 74.3 mer 34.2 res 1.5 | runs 4 page_hits 4 fills 5 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-net-rx 20.6 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 101.6 | 105.4 | 16 | 0 | beg 1.1 fil 5.3 mer 89.2 res 8.1 | runs 4 page_hits 4 fills 4 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-rx 24.6 | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 133.7 | 147.0 | 96 | 96 | fil 13.5 mer 52.6 han 2.7 res 22.1 | page_reads 1 | 5 (0): f48,a48,f4096,f520,f64 | 0+0, 0+0 | clock_gettime 15.3 | - | own merge | 219, 18.4 |
| hyperion.txt | hyperion | 126.7 | 130.0 | 0 | 0 | ser 121.1 bod 1.3 res 7.2 | - | 1 (0): a21664 | 0+0, 0+0 | - | softirq-hrtimer 88.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 126.8 | 130.2 | 0 | 0 | fil 59.5 mer 48.3 | page_reads 1 fills 1 | 7 (0): f48,a48,f4096,f520,f64,a520,a64 | 0+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 193.6 | 196.2 | 200 | 0 | fil 179.2 mer 8.8 pac 7.4 | page_reads 1 | 5 (0): a4112,a48,f520,f64,a64 | 5+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 144.2 | 157.6 | 100 | 85 | fil 48.0 mer 18.3 han 36.8 pac 12.5 res 22.7 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 0+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 188.8 | 192.2 | 65 | 65 | fil 152.4 mer 25.9 han 3.4 pac 1.9 res 7.1 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 1+0, 0+0 | - | softirq-net-tx 38.9, softirq-tasklet 26.2 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 253.6 | 256.5 | 44 | 44 | fil 202.8 mer 3.8 han 9.7 pac 1.8 res 15.5 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 4+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 100.9 | 103.6 | 0 | 0 | ser 67.7 bod 2.9 res 31.6 | - | 4 (0): a21664,a128,a64,a96 | 0+0, 0+0 | - | - | own serialize | 219, 18.4 |
| hyperion.txt | hyperion | 121.4 | 322.5 | 44 | 44 | fil 78.6 mer 10.6 han 3.1 pac 2.7 res 27.3 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 1+0, 0+0 | - | softirq-net-rx 30.6 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 249.4 | 264.8 | 33 | 33 | fil 214.0 mer 3.3 han 15.0 pac 2.9 res 7.4 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 1+0, 0+0 | - | softirq-net-rx 82.5 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 149.9 | 152.6 | 0 | 0 | dra 1.8 ser 142.6 bod 2.0 res 6.2 | - | 1 (0): a21664 | 0+0, 0+0 | - | softirq-net-tx 64.7, softirq-net-rx 24.4 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 139.5 | 142.1 | 0 | 0 | fil 138.3 mer 3.1 | runs 1 page_hits 1 fills 2 ranges 1 | 2 (0): a520,a64 | 0+0, 0+0 | - | softirq-net-tx 83.2 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 220.1 | 223.1 | 30 | 30 | fil 178.1 mer 34.3 han 1.3 pac 1.8 res 6.4 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 4+0, 0+0 | - | softirq-timer 32.4 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 157.1 | 159.8 | 16 | 16 | mer 149.7 res 6.4 | runs 1 page_hits 1 fills 1 ranges 1 | 0 (0): - | 0+0, 0+0 | - | softirq-net-tx 100.2, softirq-net-rx 24.1 | interrupts | 219, 18.4 |
| hyperion.txt | hyperion | 121.9 | 126.2 | 17 | 17 | fil 110.1 mer 4.1 han 1.3 pac 1.8 res 22.8 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 1+0, 0+0 | - | softirq-net-rx 22.7 | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 148.5 | 152.6 | 19 | 19 | fil 84.6 mer 2.1 han 40.1 pac 3.2 res 48.3 | page_reads 1 | 4 (0): a4112,a48,f520,f64 | 0+0, 0+0 | - | - | own fill | 219, 18.4 |
| hyperion.txt | hyperion | 220.9 | 223.5 | 193 | 193 | fil 201.7 mer 7.5 han 6.3 pac 1.6 res 5.8 | page_reads 1 | 5 (0): a4112,a48,f520,f64,a18 | 4+0, 0+0 | - | - | own fill | 219, 18.4 |
| europa.txt | europa | 162.3 | 163.2 | 0 | 0 | fil 158.0 mer 5.0 | page_reads 1 fills 1 | 6 (0): a4112,a48,f520,f64,a520,a64 | 4+0, 0+0 | no trace | no trace | own fill | 48, 5.7 |
| europa.txt | europa | 124.8 | 125.4 | 0 | 0 | fil 122.4 mer 2.9 | page_reads 1 fills 1 | 6 (0): a4112,a48,f520,f64,a520,a64 | 5+0, 0+0 | no trace | no trace | own fill | 48, 5.7 |

| Run | Verdict | Holds |
| --- | --- | --- |
| europa.txt | own fill | 2 |
| hyperion.txt | interrupts | 81 |
| hyperion.txt | own fill | 26 |
| hyperion.txt | own hand | 4 |
| hyperion.txt | own merge | 32 |
| hyperion.txt | own pace | 8 |
| hyperion.txt | own rest | 4 |
| hyperion.txt | own serialize | 7 |
| hyperion.txt | syscall clock_gettime | 8 |
| titan.txt | allocator | 6 |
| titan.txt | interrupts | 12 |
| titan.txt | own begin | 1 |
| titan.txt | own fill | 10 |
| titan.txt | own merge | 6 |
| titan.txt | own pace | 2 |
| titan.txt | own serialize | 3 |
| titan.txt | syscall read | 1 |
