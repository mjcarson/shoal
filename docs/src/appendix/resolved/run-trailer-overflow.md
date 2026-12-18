# 433. A run's trailer whose footer offset and length overflowed when summed was read, not refused

## Symptom

Every run of the paged archive map ([F76](../../features/paged-archive-map.md)) ends in a trailer of four words: the
footer's offset, its length, its checksum and a magic. `Run::open` reads the footer only once it checks that the
footer lies within the file. That check summed the offset and the length unguarded, so a trailer whose sum
overflowed passed it.

- **In a debug build** the sum panicked, `attempt to add with overflow`, so a corrupt run file ended the shard that
  opened its map.
- **In a release build** the sum wrapped. A trailer of offset `u64::MAX - 7` and length 16 read eight bytes past
  `off_t`'s range and was answered `EINVAL`, an I/O error rather than a corruption named as one. A trailer of
  offset `2^64 - 2^40 + 8` and length `2^40` asked glommio for a terabyte's buffer, and glommio's reactor panicked
  submitting it, `Buffer allocation failed`.

Either way, a run file whose trailer was torn, flipped or written by anything but a run's writer could end its
node at the start that opened it.

## Cause

`shoal-core/src/server/tables/storage/fs/index/run.rs:147` checked `offset + len > size`, two words read from
disk and added as they were. F76's own rule is that every length read off disk is held to its page before
anything is sized by it. That rule held for every other length a run reads, but not for this one.

## Evidence

**Found by reading the source**, by the design review of M27's first step (2026-11-20), which had the spike's copy
of F76's run beside it: the spike summed the same words with `checked_add`. **Reproduced before the fix.**
`a_trailer_whose_footer_overflows_is_refused` writes a run of one page whose trailer names a footer by each of the
two pairs above, and expects `Run::open` to refuse it `MapCorruption`. Against the tree before the fix, in a debug
build:

```text
thread 'server::tables::storage::fs::index::tests::a_trailer_whose_footer_overflows_is_refused' panicked at
shoal-core/src/server/tables/storage/fs/index/run.rs:147:34:
attempt to add with overflow
```

and in a release build, the terabyte's footer first and then the one past `off_t`:

```text
thread '...a_trailer_whose_footer_overflows_is_refused' panicked at glommio/src/sys/uring.rs:358:54:
Buffer allocation failed

thread '...a_trailer_whose_footer_overflows_is_refused' panicked at shoal-core/src/server/tables/storage/fs/index/mod.rs:1731:30:
a trailer naming a footer past the file opened as Err(GlommioIO { source: Os { code: 22, kind: InvalidInput,
message: "Invalid argument" }, op: "Reading", ... })
```

## The fix

**The sum is checked.** `offset.checked_add(len)` must be some end at or below the file's size, or the run is
refused as corrupt, named in its log as every other corruption of a run is, and its file closed.

## Alternatives rejected

- **Bounding the length alone**, by the file's size. An offset near `u64::MAX` and a small length would still
  overflow.
- **Reading the footer from the last page alone**, as the order index's runs read their trailer
  ([F162](../../features/order-index-storage.md)). That would change F76's format, and every run on disk has a
  footer that may span many pages.

## Invariants to uphold

- **A count or an offset read off disk is held to the file it is in by arithmetic that cannot overflow**, before a
  read, an allocation or a loop is sized by it.
- **A run that cannot be read is refused `MapCorruption`**, never panicked on and never reported as an I/O error of
  the device.
- Since [O214](../optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll) a paged run's
  sections are held to both: each begins where the one before it ends and the footer where the filter ends, every
  sum checked, before its words size anything (`a_paged_section_past_its_footer_is_refused`).

## Still open

Nothing of this item.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_trailer_whose_footer_overflows_is_refused` (`shoal-core/src/server/tables/storage/fs/index/mod.rs`) | A debug build panics at the sum, and a release build reads past `off_t` or asks glommio for a terabyte's buffer |

## Related

- [F76](../../features/paged-archive-map.md), whose run's trailer this is.
- [F162](../../features/order-index-storage.md), the order index's storage, whose design review found it.
