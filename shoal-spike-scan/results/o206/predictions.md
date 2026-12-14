# O206's predictions, written before the candidate is built

## The candidate (chosen with the user, 2026-12-14)

**Small roots laid into their body's buffers.** [`PartitionBody::into_range`](code:shoal-core/src/server/tables/walk/body.rs::PartitionBody::into_range) copies each root of at most
[`LAID_ROOT_MOST`](code:shoal-core/src/server/tables/walk/body.rs::LAID_ROOT_MOST) (2 KiB) into the body's own buffers, behind its head and before its padding, so a run of small
partitions is one part a 64 KiB buffer, as a rows body's chunks are. A root past the bound is still written from where
it lies, as O175 left every root.

A resident root is an encode step's copy, so laying it gives that copy back to its thread's room at once, as a rows
body's task does when it folds it. A read root's share of its read's buffer is let go at once too.

The wire is unchanged: the same chunks, heads, padding and bytes.

The bound of 2 KiB is chosen, not measured. The profile puts what a partition costs outside the counted parts at
about 110 ns a row at either size. A copy at the 20 to 30 bytes a nanosecond of a buffer in cache costs that at about
2.5 KiB. The harness's rows are 64 B and a kibibyte, so a root at the bound is not measured.

## The decision rule (set with the user before either side ran)

Both sides are built at one codegen unit. They run four rounds a side, A B B A B A A B, each round on mimalloc and on
the system's malloc in turn. The candidate is applied only if both hold:

1. On mimalloc, the shard's cpu a row of a resident scan in partitions at the largest page is lower than side A's, the
   ranges disjoint, at 64 B and at a kibibyte.
2. No way is slower than side A beyond its ranges, rows or partitions, resident or archived, by its shard's cpu a row
   or its wall time, on either allocator.

If clause 2 fails, the result goes to the user before anything is decided. Any gap left to rows is placed and filed as
its own O node.

## What each way is expected to do, B against A, on mimalloc

Side A's figures are today's gap (one run, [the record](README.md#todays-gap)). "Saves" is from the profile's groups.

1. **Resident, 64 B, partitions at the largest page: 0.91 to 0.95 times, disjoint.**
   - It saves the kernel's per-iovec copy (about 35 ns), the window (about 19) and most of the range's building (15 to
     25). It saves some of the encode steps' copies into cold room (up to 20).
   - It pays a copy of about 180 bytes a row (5 to 10 ns).
   - It ends at or below rows at the largest page, within 2% of it.
2. **Resident, a kibibyte, partitions at the largest page: 0.91 to 0.95 times, disjoint.**
   - It saves the writer's 55 to 75 ns and 15 to 20 of the range's building.
   - Its copies cycle through their thread's room again, which saves 40 to 60 ns of the encode steps' allocations and
     cold copies.
   - It pays a copy of about 1.1 KB a row (25 to 45 ns).
   - It ends below rows at the largest page.
3. **Resident, partitions at a page's default bounds: 0.91 to 0.96 times** at either size, disjoint.
4. **Archived, 64 B, in partitions: 0.93 to 0.97 times, disjoint.** The same savings as resident but the encode steps',
   less the copy.
5. **Archived, a kibibyte, in partitions: 0.96 to 1.00 times.** It saves the writer's per-part costs and the drops of
   its reads' shares, but copies about 1.1 KB a row from read buffers the walk validated, perhaps out of cache. This is
   the way most likely to gain least, and the one clause 2 is watched on.
6. **In rows: within side A's ranges**, every state and size. A rows body's range is built as before.
7. **The same pages, rows, bytes and archive reads on both sides.** The body's bytes are the same.
8. **Wall time** falls with the cpu in resident scans, and is the device's pace in archived ones, the same within its
   ranges.
9. **On the system's malloc**, the same direction. The encode steps' saving may be larger, since its frees and
   allocations cost more there (+31 ns of allocations in the profile).
10. **The unit test** of a body of 1,000 one-row partitions, half read records and half encode steps' copies:
    - On side B its range is a few parts, one a 64 KiB of its bytes. Every copy's room goes back to its thread, and
      the frames are the body's bytes.
    - On side A it is 2,001 parts and keeps none.
