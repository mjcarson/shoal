# 456. A disk's first batch of applies after cheap ones ran many bounds long

## Symptom

A rotational slice issues its applies a batch at a time, each batch bounded by the device's `apply_batch`, and a
read that arrives behind a batch waits for it ([F91](../../features/rotational-devices.md)). After a run of applies
that cost little, the first batch of applies that cost more ran far past that bound. A read behind it waited all of
it.

`rotational_applies_are_batched_and_bounded` showed it on the Optane: 64 applies at a slow arm of 10 ms went out in
one batch that took 659 ms against a bound of 50 ms, and a read among them waited 628 ms. The same test passed on
btrfs, so whether it passed said more about the device under `CARGO_TARGET_TMPDIR` than about the bound. Since
2026-11-26 it failed every workspace run in `/optane/shoal-target` and passed alone in the repository's `target/`
([flaky tests](../flaky-tests.md)).

## Cause

**A batch was sized by a reckoning of the batches before it.** The applier's loop (`run`,
`shoal-core/src/server/objects/store/applier.rs`) took as many applies as the bound held at what an apply was
reckoned to cost (`batch_size(bound, estimate)`), at least one and at most 128. It issued them all at once and,
after the batch, moved the reckoning a quarter of the way toward what the batch had cost per apply.

Applies that cost almost nothing drove the reckoning to almost nothing, and the next batch took 128, or every apply
pending. That batch ran whole, however much its applies had come to cost. Nothing within a batch looked at what its
applies were taking.

The test's 64 setup applies ran one at a time with no arm, each a batch of one. On the Optane each cost under a
millisecond, so the reckoning fell from 10 ms to almost nothing and the next batch took all 64 at once. On btrfs
each cost over 10 ms, which held the reckoning there and every batch to four.

F91 listed this as a limitation, "the first batch after a change of chunk size or load can run past it by the
difference". That difference was the ratio of the new cost to the old, and it can be many bounds. A whole chunk's
apply is a rename and a unit's is a write into the chunk, so a disk that takes new objects and then updates to them
meets that change.

## Evidence

**Established by reproducing it**, with `a_disks_batch_after_cheap_applies_holds_its_bound` written first and run
against the unfixed tree (343d70fc). In it, 32 applies run first with no arm, then 32 at once under a 50 ms arm with
a bound of 250 ms. The gap between the two costs is wider than any test device's own cost, so the test fails on both
filesystems:

```text
btrfs (target/):
the cheap applies' longest batch 25.621ms; then 3 batches, at most 16 applies a batch, the longest 803.742ms; a read took 752.918039ms
panicked at shoal/tests/device_store.rs:1159:5: a batch of 16 applies past the 6 the bound holds

XFS on the Optane (/optane/shoal-target):
the cheap applies' longest batch 963µs; then 1 batches, at most 32 applies a batch, the longest 1.655463s; a read took 1.554913178s
panicked at shoal/tests/device_store.rs:1159:5: a batch of 32 applies past the 6 the bound holds
```

`rotational_applies_are_batched_and_bounded` on the Optane, in the same run, reproduced the item as filed on
2026-11-26:

```text
1 batches, at most 64 applies a batch, 64 at once, the longest 658.635ms; a read took 628.283543ms
a batch of 64 applies past the 6 the bound holds
```

## The fix

**A batch is issued in parts, measured as it goes, and nothing carries from one batch to the next.**

- **Its first part is one apply, alone** (`FIRST_PART`), so what an apply costs now is seen before a second is
  issued.
- **Each part after it takes as many applies as what is left of the bound holds**, at what an apply of the part
  before took (`part_size(left, seen)`).
- **Each part is whole in flight at once**, as a batch was, and is capped at a quarter of the executor's budget.
- **The batch ends** once what is left holds no apply, once nothing is pending, or at 128 applies in all.
- **Applies that arrive while a part runs** go in the batch's later parts.

The reckoning (`estimate`, `SEED_ESTIMATE` and its quarter-way update) is gone. A batch is still counted once and is
in flight from its first part to its last, so a read still waits for one batch. A slice also keeps the most applies
one part had in flight (`apply_part_peak`).

`rotational_applies_are_batched_and_bounded` now runs its setup applies under the slowed arm too, so it judges the
bound and not the device, and it checks each part, not each batch, for being whole in flight. Both tests now give
the same figures on either filesystem:

```text
a_disks_batch_after_cheap_applies_holds_its_bound
btrfs:   8 batches, at most 4 applies a batch, the longest 203.176ms; a read took 152.68596ms
Optane:  8 batches, at most 4 applies a batch, the longest 202.445ms; a read took 152.136762ms

rotational_applies_are_batched_and_bounded
btrfs:   16 batches, at most 4 applies a batch and 3 a part, 3 at once, the longest 42.99ms; a read took 22.615586ms
Optane:  16 batches, at most 4 applies a batch and 3 a part, 3 at once, the longest 42.299ms; a read took 22.223206ms
```

## Alternatives rejected

- **A reckoning floored at X7's seek and revolution, 10 ms.** It holds the bound only while an apply costs no more
  than 10 ms, so a disk's first batch of dearer applies still runs past it by their ratio. It keeps a disk's batch
  whole in flight, but the bound caps a disk's batch at about ten applies, which a lone first apply and two parts
  cover nearly as well.
- **A reckoning that rises at once and falls slowly.** It changes nothing for cheap applies then dear ones. The
  reckoning is cheap when the dear batch starts.
- **Growing a batch by doubling the one before it.** Many cheap batches grow it to 128, and the dear batch then runs
  as one whole again.
- **A window admitting one apply as each finishes.** It keeps the disk's queue full with no drain between parts, but
  its first admissions still trust whatever the batch before saw. It also gives up X7's shape of a set of applies
  whole in flight at once, which is what the block layer orders.
- **Ending a batch when a read arrives.** A read's wait would be one part, not one batch. But under a steady read
  load a batch would end at its first apply every time, and the journal would fill.

## Invariants to uphold

- **A batch's first apply goes alone**, and each later part fits what is left of the bound at what the part before
  took an apply. Nothing a batch before it cost sizes it.
- **A batch is counted once, and is in flight from its first part to its last**, so a read waits behind at most one
  batch (`read_batches_peak`).
- **Every apply of a part is in flight at once**, so the block layer and the disk's queue order it, as X7 found
  they order a batch.

## Still open

- **Applies whose cost grows within one batch** carry it past its bound by up to the part that meets the change,
  for example a whole chunk's rename followed in the same batch by a unit's write. A part is sized by what the part
  before took, not by its own applies' kinds.
- **Splitting a disk's batch into parts is unmeasured on a real disk.** On a disk at about 10 ms an apply, under the
  100 ms default bound, a batch is a lone apply and then about two parts, not one whole set of about ten. X7's
  capacity rows put the depth a batch gains at about a fifth to two fifths, and F91's lab runs are not yet taken.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_disks_batch_after_cheap_applies_holds_its_bound` (`shoal/tests/device_store.rs`) | After 32 applies with no arm, a batch under a 50 ms arm takes 16 applies (btrfs) or 32 (Optane) and runs 0.8 to 1.7 s against a 250 ms bound, a read waiting 0.75 to 1.55 s |
| `rotational_applies_are_batched_and_bounded` (same) | Reverted with its unslowed setup, the Optane's batch takes all 64 applies and runs 659 ms against 50 ms. As it stands, every apply under the arm, it judges the steady state whatever the device: applies issued one at a time, a part not whole in flight, a batch past its bound, or a read behind two batches |
| `a_part_is_what_is_left_of_its_bound` (`shoal-core/src/server/objects/store/applier.rs`) | A batch's first part is sized by anything but one apply, or a later part by anything but what is left at the cost seen |
| `a_batch_of_parts_holds_its_bound_at_any_cost` (same) | A batch of parts on one arm runs past its bound and one apply at some cost from a microsecond to two and a half bounds, or stops short with room for another apply |

## Related

- [F91](../../features/rotational-devices.md), whose applier this is.
- [X7](../../object-storage/device-store-hdd.md#10-reads-and-stages-beside-applies), which found a batch whole in
  flight kept a disk's offer and a read's wait rose with the batch.
- Items 457, 458 and 460, filed in the same workspace run on the Optane ([Resolved #457](test-disk-that-names-no-cache.md),
  [Resolved #458](start-rotated-log-merged.md), [known issues](../known-issues.md)).
