# X25 predictions

Written 2026-12-31, before the first run, the QUICK pass included, and committed with the lab
script that runs it (`x25-lab.sh`). Each figure is a range reasoned from figures already on
record, never a result; `x25-report.md` sets each beside what was measured. The design is
[X25](../../docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry) on the filesystem
plan's spike page, which asks Q47: which geometry an attached pool cuts a volume by.

**The method moved off the page's.** The page names X6's harness (`shoal-spike device`), which has
no lane record and no lane chunk. X24's holder has both, so X25 runs on it, `shoal-spike-lane`, with
the geometry chosen when a holder starts:

| Geometry | Stripe | Unit | A chunk's header | A 4 KiB write's apply | A 4 KiB read |
| --- | --- | --- | --- | --- | --- |
| `1m4k` (preferred, X24's) | 1 MiB | 4 KiB | 3 blocks: the header and 2 entry blocks of a label and a checksum a block | writes the block and its entry block | reads the block |
| `4m64k` | 4 MiB | 64 KiB | 6 blocks: 5 entry blocks of 16 labels and one checksum a unit | reads the unit's other 60 KiB first, then writes the block and its entry block | reads the whole unit and checks its checksum |
| `4m4k` | 4 MiB | 4 KiB | 8 blocks: 7 entry blocks of a label and a checksum a block | as `1m4k` | as `1m4k` |

The legs, as `x25-lab.sh` runs them, side by side since they share nothing:

- **evo**: titan's 970 EVO (`/xfs/x25`, XFS on an LVM volume of the drive), three holders on
  127.0.0.1:13510-13512 at cpu 1, one a geometry, and the writer on cpus 2-7.
- **optane**: europa's Optane 900P (`/optane/x25`, XFS), the same three holders at cpu 17 and the
  writer on 13-14 and 29-30.

Every lane is mutual kTLS over loopback, and every holder is one holder, so a figure is one
device's, never the slowest of three as X24's were. Each holder is filled whole first, 8 GiB in
order (`--place fill --blocks 256`), so no cell meets a stripe's first write and every 64 KiB unit
holds written blocks a 4 KiB write must read around. A round runs, for each geometry in turn (forward
in odd rounds, reversed in even ones): write-through at depths 1 and 32, write-back with no flush at
depths 1 and 32, and reads at depths 1 and 32, all 4 KiB and uniformly random over the volume.
After the four rounds the holders stop and `x25-list` lists each one's chunks cold, at depths 1
and 32, four times.

## The figures they rest on

| Figure | Value | Where |
| --- | --- | --- |
| A journalled 4 KiB write | 2.0 ms rested, 6.1 ms loaded on the 970 EVO; 81 µs on the Optane | X6, `docs/src/object-storage/small-writes.md` |
| The lane's write-through at 4 KiB, depth 1, the slowest of three holders | 1,928 µs on the 970 EVO behind 1 GbE; 94.7 µs on the Optane over loopback | X24, `x24-report.md` |
| The same at depth 32 | 5,100 a second on the 970 EVO; 36,133 on the Optane, three holders on one drive | the same |
| Write-back with no flush, depth 1 and 32, the Optane on loopback | 81.9 µs; 38,186 a second, no ring waited on | the same |
| Device bytes a byte written, a copy | 4.00 at depth 1, 3.82 to 3.93 at depth 32 | the same |
| A 4 KiB and a 64 KiB random read at one in flight | about 10 and 30 µs on the Optane 900P; about 70 and 150 µs on the 970 EVO | the drives' rated latency and bandwidth (2.5 and 3.4 GB/s) |
| A flush on the 970 EVO | 0.9 ms rested, about 3 ms after synced writes | W17's *Durability* |

## Writes: does `4m64k` cost a 4 KiB write more than 10 percent?

An apply runs behind the journal, so a write is answered before its apply reads anything. The read
reaches a write's latency only through the device it shares with the journal, and through the ring,
which frees a record only once its apply is synced.

- **Depth 1, write-through: within 10% on both devices, so met.** The 970 EVO: 1.8 to 2.1 ms at p50
  for every geometry, the journal's sync the whole of it; an apply's extra 64 KiB read, about
  0.15 ms, runs while the next write's journal syncs. The Optane: 70 to 100 µs at p50, the read
  about 25 µs beside a sync it does not wait for.
- **Depth 32, write-through: on the Optane within 10%; on the 970 EVO 5 to 20% fewer writes a second
  at `4m64k`, so the verdict there is open.** The 970 EVO: 4,500 to 8,000 a second at `1m4k` and
  `4m4k`, the journal group committed. At `4m64k` every apply round first reads 64 KiB a write,
  about 300 to 500 MB/s of random reads on a drive whose flushes already bound it. The Optane:
  25,000 to 45,000 a second, the holder's one core the bound.
- **Write-back with no flush:** depth 1 at 40 to 90 µs at p50 on europa and 60 to 150 µs on titan
  (Zen1) at every geometry, nothing waited on. At depth 32 the ring fills only if the applies fall
  behind: **predicted apply-bound (`ring_waits` above 0) at `4m64k` on the 970 EVO**, its writes a
  second 10 to 40% under `1m4k`'s, and within 10% on the Optane. A cell that waits on its ring is
  reported as apply-bound, not dropped.
- **`4m4k` writes as `1m4k` does, within 5%:** the same bytes, one entry block of seven written for
  each block, and a quarter of the files.

## Device bytes a byte written

- **Written: 4.0 at depth 1 for every geometry** (the journal's record block and the write's block,
  then the block and its entry block at apply), 3.8 to 4.0 at depth 32. A `4m64k` apply writes the
  laid block, not its unit.
- **Read at apply: 0 at `1m4k` and `4m4k`; 15 to 16 at `4m64k`**, a 64 KiB unit for each 4 KiB
  written, a little under 16 where two writes of one round share a unit.
- The data device's own sectors agree with the holders' counts within 2%.

## Reads: does `4m64k` cost a read nothing?

**No: predicted to fail on both devices.** Every 4 KiB read at `4m64k` reads and checks its whole
64 KiB unit.

- **Depth 1:** the Optane 45 to 80 µs at p50 for `1m4k` and `4m4k`, and 25 to 50% more at `4m64k`;
  the 970 EVO 100 to 200 µs, and 40 to 100% more at `4m64k`.
- **Depth 32:** `1m4k` and `4m4k` 30,000 to 70,000 reads a second, the holder's core the bound;
  `4m64k` 10 to 40% fewer, near each drive's bandwidth in 64 KiB units (about 35,000 a second).
- **Device bytes read a byte read: 1.0 at `1m4k` and `4m4k`, 16 at `4m64k`.**

## Listings: are 1 MiB stripes' listings too slow?

A listing reads each chunk's header and entry blocks, cold, in one read a chunk: 12 KiB at `1m4k`,
24 KiB at `4m64k`, 32 KiB at `4m4k`, with an open and a close each. A TiB is 1,048,576 stripes at
1 MiB and 262,144 at 4 MiB.

- **Depth 1:** 25 to 40 µs a stripe on the Optane, 90 to 140 µs on the 970 EVO, so a TiB of 1 MiB
  stripes in 26 to 42 s on the Optane and 95 to 150 s on the 970 EVO; of 4 MiB stripes in 7 to 11 s
  and 25 to 40 s.
- **Depth 32:** 5 to 10 µs a stripe on the Optane and 10 to 25 µs on the 970 EVO, so a TiB of 1 MiB
  stripes in 5 to 10 s and 10 to 26 s; of 4 MiB stripes in 1.5 to 3 s and 3 to 7 s.
- **The trigger, set here before the run:** the page counts 1 MiB stripes' listings too slow if they
  make a rebuild or a light scrub of a group too slow. Since nothing on the page budgets a listing,
  **it is met if `1m4k`'s listing of a TiB at depth 32 takes more than a tenth of the time to copy
  that TiB at the rate the same device filled its volume, where both 4 MiB geometries' stay under
  it.** A light scrub is listings alone, so its time is the listing's, reported as it is. **Predicted
  not met:** the 970 EVO fills at 0.5 to 1.2 GB/s, so a TiB copies in 15 to 37 minutes and a tenth
  of that is 90 s or more, against 10 to 26 s.

## Headers a TiB

From the formats, which the report checks against what the filesystem allocated (`st_blocks`):

| Geometry | Files a TiB | Header bytes a TiB | Beside the data | Entries if held in memory |
| --- | --- | --- | --- | --- |
| `1m4k` | 1,048,576 | 12 GiB | 1.17% | 6 GiB (24 bytes a block) |
| `4m64k` | 262,144 | 6 GiB | 0.59% | 4.1 GiB (264 bytes a unit of 16 blocks) |
| `4m4k` | 262,144 | 8 GiB | 0.78% | 6 GiB |

XFS adds an inode a file, 512 bytes, so half a GiB a TiB at `1m4k` and an eighth at 4 MiB.

## What would change the design

- **If `4m64k` costs a write no more than 10% and a read nothing**, an attached pool keeps buckets'
  default geometry. Predicted: writes within 10% except perhaps at depth 32 on the 970 EVO, but reads
  cost 25 to 100% more, so **the trigger is predicted not met, and 1 MiB stripes of 4 KiB units stay
  preferred.**
- **If 1 MiB stripes' listings are too slow** by the rule above, 4 MiB stripes with a larger header
  (`4m4k`). **Predicted not met.**
