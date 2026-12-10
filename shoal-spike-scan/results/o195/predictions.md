# O195's predictions, written before any run (2026-12-10)

These are for the in-process sweep on europa (`inproc.sh`, `what_a_merge_holds` at 256 in flight, four rounds a side,
a 30 s window). A *return* is a `madvise` of any behaviour or a `munmap` by the node's threads on the cpus no client
runs on (`o180-alloc.bt`). They were written after reading mimalloc's source and before any run of this harness with a
trace.

1. **`d100` (today's) holds bursts like M27's.** It has dozens to some hundreds of returns past 100 µs a run, and the
   longest is past 1 ms in every round. M27's driver held the order index too, which this harness does not, so the
   counts may be lower.
2. **`off` returns nothing**: no `madvise` past 100 µs. It has the highest resident set at the window's end.
3. **`x0` (`PURGE_EXTEND_DELAY=0`) meets the burst gate.** Its longest return is under 500 µs in every round, and its
   returns past 100 µs are at most a quarter of `d100`'s. It makes more `madvise` calls a second than `d100`, and its
   resident set at the window's end is no higher. Reason: a segment's pending purge no longer recedes with each free,
   so it comes due 100 ms after its first range instead of when the segment goes quiet.
4. **The shorter delays (`d50`, `d25`, `d10`) shorten the longest return as the delay falls**, but take more calls,
   TLB shootdowns and faults a second. `d10` takes the most. None of them stops the receding that `x0` stops, so
   `d50` and `d25` miss the gate.
5. **`free` (`MADV_FREE`) shortens every return** (the kernel frees no page in the call), so its longest is under
   `d100`'s. But its resident set at the window's end is near `off`'s: statm counts a lazily freed page until the
   kernel reclaims it, and europa is under no memory pressure. So it would fail a node's budget.
6. **`nothp` (no huge pages) shortens each return**, since none splits a huge page, and holds a lower resident set
   than `d100`. Whether it meets the gate is not predicted.
7. **v3 at its 1 s default returns more at once than `d100`**, an arena's whole expired range in one page free. Its
   longest is at least `d100`'s. `v3d100` falls between the two.
8. **The rest moves little.** Every side's inserts a second are within 5% of `d100`'s, `d10` perhaps excepted, and
   every side's cpu an insert within 10%.

## Added before the sweep, after the harness's two checks (2026-12-10, 02:20 UTC)

The quick pass (one round of every side, a 3 s warmup and an 8 s window) and a probe (`d100` and `x0`, one run each
at the full 10 s and 30 s) ran with `o180-alloc.bt`. That trace prints each call past 50 µs alone. The checks
showed three things:

- **The measure was the wrong one.** M27's bursts were runs of `MADV_DONTNEED`s back to back in one poll, 31 of them
  in 1,359 µs, each call 10 to 200 µs. The gate the user chose was framed on those bursts. A single call rarely
  passes 100 µs: in the probe's window, 11 did on `d100`, the longest 244 µs.
- **The trace counted a reservation as a return.** On `x0`, one `madvise` of 1 GiB took 854 µs. It was behaviour 14,
  `MADV_HUGEPAGE`, as mimalloc reserved a new 1 GiB arena, and it returned nothing.
- **The node reaches its 6 GiB** by the window's end, at 6.8 to 7 GiB resident.

So the sweep traces bursts (`o195-bursts.bt`): a thread's `MADV_DONTNEED`, `MADV_FREE` and `munmap` calls, each begun
within 20 µs of the last one's end. Other `madvise`s are counted apart. The predictions above stand, each read on
bursts: "longest return" in them means the longest burst, and "returns past 100 µs" the bursts past 100 µs. One more:

9. **Bursts, not calls, carry `d100`'s hold.** `d100`'s longest burst is several times its longest call, and its
   bursts past 100 µs outnumber its calls past 100 µs.
