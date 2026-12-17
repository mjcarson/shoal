# o190-beside-the-cell: predictions

Written 2026-12-17, before any lab run of either side. The harness is
[`o190-lab.sh`](../o190-lab.sh), its report [`lab-report.py`](lab-report.py), and the bench's get pass and repeated
event are [F171](../../../docs/src/features/bench-get-pass-and-event-repeat.md).

## What is being tested

[O190](../../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)
made a listing's encode step capture a row a get left resident as its archive's bytes ([`MaybeLoaded::Accessible`](code:shoal-core/src/server/tables/partitions.rs::MaybeLoaded::Accessible)) as
its fields on the shard's loop, about 320 bytes deserialized and serialized a row. Before it the step shared the row
whole: nothing on the loop, but the page's fold copied the whole row off the loop on the same thread, and the page
counted its inline bytes against its work and its draw. O190 was measured in process alone. Its lab check, decided
with the user, is W7's budget judged beside a listing of `Inline` whose every object was got after the restart,
before and after O190.

The sides, one build (decided with the user on 2026-12-17):

- **Side A** is the node with `M26_RESIDENT_WHOLE=1` in a drop-in of its unit, which arms
  [`faults::capture_resident_whole`](code:shoal-core/src/server/faults.rs::capture_resident_whole) at its start: an `Accessible` row is shared whole, as before O190. A `Loaded` row is
  shared whole too, as before F158, and only object 0 is one: a listing's preload puts it again in every capture.
- **Side B** is the same node without it: O190.

Every arm follows a restart of every node, then a get pass (`--get-buckets Inline`) that gets all 262,144 objects
through each member at `One`, so every copy of every row is resident as read since the restart. Then the cell (`rw50`)
runs 100 s of warmup and 60 s measured, and at 30% of its measured time a listing of `Inline` is asked,
`EVENT_REPEAT` times back to back inside one window (`--event-repeat`). The side cluster is M26's, at 10 GiB a node:
every copy resident counts about 4 GiB a node, past what M26's 6 GiB gave its rows. Four rounds, ABBA by round, each
on a cluster bootstrapped and loaded fresh.

## What the code says that bears on them (read 2026-12-17)

- **A page's walk counts a shared row by its whole bytes**, so side A's pages fill on fewer entries: in process at
  16 KiB, 81 pages against 21 a listing of 20,000 rows, 16,704 bytes walked an entry against 320.
- **Every page costs something of its own**: a barrier for each group it reads, a request and an answer over a link.
  On the cluster a listing's pages are dealt over every member's shards, two in flight a shard. So side A's four
  times as many pages cost more than the fold's copies alone.
- **No device paces either listing.** The scans' ceiling and device time count device reads, and a resident row reads
  none. What paces it is the pages in flight, the scan budget each page draws from, and each link's share (25% of its
  speed) of the answers' bytes, which are fields alone on both sides.
- **A shared row is copied whole at its fold** ([`SharedRecord::handed_out`](code:shoal-core/src/server/tables/walk.rs::SharedRecord::handed_out)), on the shard's thread in the page's merge,
  which W7 counts by its polls past 100 µs (item 471).

## Predictions

1. **Every whole listing lists every object once**, on both sides in every round: 262,144 entries a listing.
2. **The listings read from memory**: at least 99% of the entries on every member, on both sides. The get pass got
   every copy, and no walk loads a row.
3. **The get pass finds every object** on every member, 262,144 gets, none missing, none with other bytes, none
   failed. Each Zen1 member's pass takes 40 s or more, its 4 GiB of answers crossing a 1 GbE link to europa.
4. **No eviction pass of any kind** in any arm at 10 GiB: none by the process's memory, none by a shard's budget,
   none at a floor.
5. **Bytes walked an entry** are about 16.7 KB on side A and about 336 on side B, on every member: M26's fields
   records walked 336 bytes an entry, and O190 in process 16,704 shared whole against 320.
6. **Side B lists faster than side A**, entries a second during the listings, the ranges apart. The guess is 1.2 to 2
   times, from O190's 1.41 in process and side A's four times the pages on a cluster. Not from any lab figure.
7. **Side B's loop costs more an entry**, captures' and encode steps' own cpu, by 100 to 300 ns on each host's
   members, the ranges apart. In process the loop spent 887 ns an entry on fields against 747 shared, and the Zen1
   hosts run slower.
8. **No scan step past 1 ms** on either side, and steps past 100 µs no more than #350's remainders, a few a capture.
   Side A's merges have more polls past 100 µs than side B's, since each of its folds copies 16 KiB an entry.
9. **W7's read and insert clauses hold at the medians on both sides**, the cell's p99 during the listings within
   `max(1.10 × before, before + 0.1 ms)`. Side B's share of the budget is within the overlap of side A's ranges: the
   loop's added cost an entry is a loaded row's under F158, which M26 held to W7.
10. **A whole listing of resident rows takes 1 to 4 s on side B**, so `EVENT_REPEAT` must be more than one for a
    window of about 30 s. N is set from the quick pass and recorded below before any round.

## Amended after the quick pass

The quick pass (`QUICK=1`, 2026-12-17 07:43 to 07:51 UTC: one round, side A then side B, the full bucket, 5 s of
warmup and 15 measured, one listing an arm; [lab-quick-report.md](lab-quick-report.md)) ran every step, and the checks
that had to hold before any round held:

- each arm's nodes ran the environment its label names (`env/o190q-r1-*.txt`);
- side A walked 16,720 bytes an entry and side B 336, on every member;
- every member read every entry from memory, and nothing was evicted by the process's memory, a shard's budget or a
  floor;
- every member's get pass got all 262,144 objects, none missing.

**N is 50.** A whole listing of the resident rows took 0.6 s on side B and 0.7 s on side A beside the cell
(262,144 entries, about 348,000 a second, the window 0.75 s), so one listing's window held about 6,500 of the cell's
reads. Fifty back to back make side B's window about 30 s, the arms run with `EVENT_REPEAT=50`.

No prediction is changed. Three already read differently in the one round, and are judged on the rounds as written:

- prediction 3 said 40 s or more for a Zen1 member's get pass, and it took 37.4 to 39.4 s, about 113 MB/s;
- prediction 6 said side B lists 1.2 to 2 times as fast, and both sides listed at the same rate in the one round;
- prediction 10 said 1 to 4 s for a whole listing, and it took 0.6 to 0.7 s.
