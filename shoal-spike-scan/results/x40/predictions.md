# X40: predictions

Written 2026-11-15, before any timing ran, on the build at 75e1eeb8.

The timing is `shoal/tests/scan_depth.rs`'s ignored `a_deep_tablets_pages_cost`, in release on europa, against a
standalone node of one shard in process: K_max measured first, then one tablet filled to K_max and to four times it
with a `u64` key's partitions, read a page at a time at a client's default bounds (1,000 rows), resident and then
archived after a restart, and one sorted partition of 100,000 rows cut across pages. The rule
([X40](../../../docs/src/future-work/scans/spikes.md#x40-saved-positions-between-pages-priced)): saved positions are
built if at K_max or four times it a page's keys and plan hold its loop past 100 µs, or its pass over its tablet's keys
is 10% or more of its time on the shard, or a cut partition's k-th page costs 1.5 times its first.

1. **K_max is between 5,000 and 10,000 partitions a tablet.** A `u64` key's resident partition is charged 150 to 300
   bytes, and a 6 GiB node of five shards keeps all but its scan budget, about 64 MiB, for rows.
2. **A page's keys pass costs 3 to 6 ns a key it looks at**, a hash set's iteration, a range check and a push, and its
   selection about 2 more. At K_max that is 25 to 60 µs, under 100; at four times it 100 to 240 µs, over.
3. **The keys pass is more than 10% of a resident page's time on its shard at K_max**: a page of 1,000 rows of a
   `u64` key encodes in tens of microseconds, so the pass is a third to a half of it.
4. **A page's keys pass is the same on its first page as on its last**, since every page looks at every key.
5. **An archived tablet's pages look at no key**, its partitions not resident, and cost what their reads cost.
6. **A cut partition's later pages cost about its first**, within 1.2 times: a page's position is trusted by its
   archive's stamp and found by its hint, so it does not read the partition's prefix again.

If 2 or 3 holds, saved positions are built. If neither does, measured, not taken.
