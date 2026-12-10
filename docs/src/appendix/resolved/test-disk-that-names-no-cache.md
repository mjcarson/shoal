# 457. A devices test of a disk whose kernel names no cache read the host's disk

## Symptom

`rotational_device_with_its_cache_on_is_refused` (`shoal/tests/devices.rs`) checks that a disk breaking
[F91](../../features/rotational-devices.md)'s cache rule refuses its node's start. It covers:

- a cache that writes back;
- a kernel that names no write cache at all;
- a cache that writes back but which the configuration says is on, which starts with a warning;
- a cache that writes through, which starts.

The second case started the node on the Optane, so the test failed there:

```text
thread 'rotational_device_with_its_cache_on_is_refused' panicked at shoal/tests/devices.rs:214:13:
a start that breaks a disk's rule was not refused ("write cache is unknown")
```

It passed in the repository's `target/` on btrfs. Since 2026-11-26 it failed every workspace run in
`/optane/shoal-target`, and passed alone in `target/` ([flaky tests](../flaky-tests.md)).

## Cause

**The test meant a kernel that names no cache, and said nothing of the cache.** A device test stands disk
facts in through `utils::disk_facts(paths, write_cache)`, which sets the probe's override
(`ProbeOverride`, `shoal-core/src/server/devices/probe.rs`). The test passed `None` for the second case,
meaning a kernel that says nothing of the write cache. But the override's `write_cache: None` means
"leave it to the kernel", and `probe()` reads that answer from
`/sys/class/block/<disk>/queue/write_cache`.

- **On btrfs** the filesystem's device is anonymous (`0:N`), so no disk is found and the answer is unknown.
  The disk is refused as `write cache is unknown`, which is what the test meant.
- **On the Optane's XFS** the device is `nvme1n1p1`, and the kernel says `write through` for `nvme1n1`.
  The disk meets every rule and its node starts.

The override had no way to say "the kernel names no cache". The only value that came near it handed the
answer to whatever disk held the test's directory.

## Evidence

**Established by reproducing it** against the unfixed tree (`07da899c`). The same test was run on each
filesystem, and the disk under the Optane's target directory was read:

```text
$ findmnt -n -o SOURCE,FSTYPE --target /optane/shoal-target
/dev/nvme1n1p1 xfs
$ cat /sys/block/nvme1n1/queue/write_cache
write through

XFS on the Optane (/optane/shoal-target):
test rotational_device_with_its_cache_on_is_refused ... FAILED
thread 'rotational_device_with_its_cache_on_is_refused' panicked at shoal/tests/devices.rs:214:13:
a start that breaks a disk's rule was not refused ("write cache is unknown")

btrfs (target/):
test rotational_device_with_its_cache_on_is_refused ... ok
```

The item as filed named `/sys/block/nvme0n1/queue/write_cache`. That is europa's 990 PRO, whose cache
writes back, and not the Optane, which is `nvme1n1`. The cause it gave stands.

Under `SHOAL_TEST_ROTATIONAL=1` the test failed the same way on btrfs ([item 252](../known-issues.md)).
That run stands a disk in for every device, and its stand-in reported `write through` unless the override
named a cache:

```text
SHOAL_TEST_ROTATIONAL=1, btrfs (target/):
thread 'rotational_device_with_its_cache_on_is_refused' panicked at shoal/tests/devices.rs:214:13:
a start that breaks a disk's rule was not refused ("write cache is unknown")
```

## The fix

**An override can say the kernel names no write cache, apart from saying nothing of it.**

- **`ProbeOverride` gains `write_cache_unknown`.**
  - It reports no write cache for every device, whatever sysfs says of the disk under it.
  - A cache the override names in `write_cache` is reported over it.
  - It is `false` unless set, and left out of the JSON when false, so `SHOAL_TEST_DEVICE_FACTS` reads as
    before.
- **`probe()` lays a test's facts over the kernel's in `lay_over`**, a pure function factored out so a
  unit test can drive it without the process-wide override.
- **The rotational stand-in keeps the same word** (`stood_in_cache`). It reports:
  - the cache the override names;
  - none where the override says the kernel names none;
  - `write through` otherwise, as before.
- **The test's second case calls `utils::disk_facts_naming_no_cache`**, which sets the new field. It now
  never reads the host's disk.
- **`utils::disk_facts` keeps its signature and meaning**, `None` still leaving the cache to the kernel.
  Every other caller names a cache for a disk, or names no disk.

The cache test now passes in `target/` on btrfs, in `/optane/shoal-target` on XFS, and under
`SHOAL_TEST_ROTATIONAL=1`.

## Alternatives rejected

- **`write_cache` as an enum of the kernel's, none, or a named cache.** It says the same thing with one
  field in place of two. But it changes the override's JSON, which a fixture's child reads from its
  environment, and every literal that names a cache, for no difference in what a test can say.
- **A sentinel string, `"unknown"`, read as none.** It is a value the kernel could one day report, and a
  test's word would then be indistinguishable from the kernel's.
- **`disk_facts(paths, None)`, and so `device_facts`, always naming no cache.** Under a rotational run every
  device a test names would then be refused as `write cache is unknown`, and the M14 to M18 suites would
  stop running on disks.
- **Skipping the case where the test directory is not on btrfs.** XFS is the one filesystem a disk may run
  on, so that would test the case nowhere it matters.

## Invariants to uphold

- **An override that says nothing of a fact leaves the kernel's.** A test that means "the kernel names no
  write cache" sets `write_cache_unknown`, or it reads the host's disk.
- **A cache the override names wins over its word of none**, in `probe()` and in the rotational stand-in
  alike.
- **The rotational stand-in honours the override's cache, and writes through only where the override says
  nothing.**

## Still open

- **[Item 252](../known-issues.md)'s other test.** Under `SHOAL_TEST_ROTATIONAL=1`, `for_this_run` gives
  every device a test names a journal beside it, so `rotational_device_needs_a_journal_device` still sees
  its journal-less disk started. This fix leaves item 252 that one test.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_override_can_say_the_kernel_names_no_cache` (`shoal-core/src/server/devices/probe.rs`) | The cases this test checks fail: an override that says the kernel names no cache reports the kernel's `write through`; a cache it names doesn't win over that word; or a rotational stand-in writes through where the override says none |
| `rotational_device_with_its_cache_on_is_refused` (`shoal/tests/devices.rs`) | On the Optane's XFS, and under `SHOAL_TEST_ROTATIONAL=1` anywhere, a disk whose kernel is meant to name no cache starts, and the test fails at `devices.rs:214` |

## Related

- [F91](../../features/rotational-devices.md), whose cache rule the test checks.
- [F85](../../features/devices-and-pools.md#devices-and-slices)'s test override, which this extends.
- [Item 252](../known-issues.md), the same test failing under `SHOAL_TEST_ROTATIONAL=1`, of which this fixes
  the cache test's half.
- Items 456, 458 and 460, filed in the same workspace run on the Optane
  ([Resolved #456](apply-batch-held-to-its-bound.md), [Resolved #458](start-rotated-log-merged.md),
  [known issues](../known-issues.md)).
