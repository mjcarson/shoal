# 518, 519, 520, 521. A Standard page's reads and places at its level, and the log's I/O counted as Standard

## Symptom

Found by M40's review (2026-12-27), reading how a request's level reaches a scan's reads
([F175](../../features/latency-levels-at-a-device.md), [F176](../../features/latency-levels-io-priority.md),
[F178](../../features/latency-levels-places-and-budget.md)).

- **518.** Bulk pages waiting on their floors shed a Standard page: with eight Bulk pages of two principals waiting on
  one shard, a Standard page of the same tablet was shed with *this shard holds as many scan pages waiting on their
  floors and barriers as it may*.
- **519.** With a table's maps and archives on different devices, a Critical or Standard page's map reads were paced
  as Bulk's: they took the maps' device's share.
- **520.** A Standard or Critical page's partition reads carried Bulk's I/O priority, best effort 7.
- **521.** A directly written WAL's segment preparation and seal were never counted as Standard I/O, so a device's
  gate opened to Bulk while a mebibyte of zeros was written ahead of the log.

## Cause

- **518.** F178 gave each level its own scan places, but the cap on pages waiting on their floors and barriers stayed
  one count for the shard (`WaitingPages`, `waiting_full`).
- **519.** `map_pace_beside` built the maps' pace for a page and dropped the page's `ReadAt`, so the maps' reads were
  read as Bulk's, which alone give way.
- **520.** The read wave runs in a task spawned off the page's (`walk/reads.rs`), and `glommio::spawn_local` takes
  the queue it is spawned in, not the page's I/O priority: a page's level was set only on its own task.
- **521.** F175 counted the WAL's batches at Standard, but not the preparation of its next segment (zeros written ahead)
  nor a segment's seal and its `fdatasync` (`wal/mod.rs`).

## Evidence

**Reproduced on the engine before the fix** (`ae94661a`, with the rows below copied in):

```text
thread 'bulk_pages_waiting_on_floors_never_shed_a_standard_page' panicked at shoal/tests/cluster_fixture.rs:35176:22:
the Standard page beside eight waiting Bulk pages was answered Err(Server { ... code: Shedding,
msg: "this shard holds as many scan pages waiting on their floors and barriers as it may" })
test ...::a_critical_pages_map_reads_take_nothing_of_the_maps_device ... FAILED
  assertion `left == right` failed: a Critical page's map reads were paced as Bulk's
  left: 86016
 right: 0
test ...::a_pages_reads_carry_its_levels_io_priority ... FAILED
  a Critical page's reads ran at [IoPriority(0), IoPriority(0)]
test server::wal::tests::a_direct_wals_preparations_and_seals_are_standard_io ... FAILED
  7 Standard I/Os counted for 7 batches, a seal and a preparation
```

518's row first passed on the unfixed tree: the Bulk pages' floor was one no copy had heard of, which is waited a
round of 50 ms ([Resolved #417](floor-wait-held-to-what-is-heard.md)), and they had given up before the Standard page came.
It sends the Standard page 15 ms after them.

## The fix

- **518.** `WaitingPages` counts each level apart, in all and by principal, and a page is held to its own level's
  count (`waiting_full(holder, level)`). So Bulk pages waiting never shed a Standard one, as each level's places never
  did since F178.
- **519.** `map_pace_beside` keeps the page's `ReadAt` (`.at(pace.read_at())`).
- **520.** The read wave is spawned with the page's I/O priority (`with_io_priority(executor().io_priority(), ..)`).
- **521.** `standard_write` holds a Standard `HeldIo` guard over the held file's seal, `seal_unheld`'s sync, the
  inline preparation of a segment and the next generation's spawned preparation, whose guard moves into its task.

## Alternatives rejected

- **One waiting cap with a share kept for Standard.** Each level's places are already apart (F178); the waiting cap
  follows them.
- **Count the snapshot cut's reads at Standard as well.** It reads while a snapshot is built, beside the log, and
  counting them shuts the gate for every snapshot: a behaviour change that wants an A/B, recorded under
  [F175](../../features/latency-levels-at-a-device.md)'s limitations.

## Invariants to uphold

- **A page's waiting places are counted at its level**, as its places are.
- **Every pace built for a page keeps its `ReadAt`**; only a Bulk page gives way.
- **A task a page spawns to read takes the page's I/O priority.**
- **Every write the log makes is counted as Standard I/O on its device**, its preparations and seals with its batches.

## Still open

- The snapshot cut's reads are not counted at any level (F175's limitations).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `cluster_fixture::bulk_pages_waiting_on_floors_never_shed_a_standard_page` | the Standard page is shed for the Bulk pages waiting |
| `walk::reads::tests::a_critical_pages_map_reads_take_nothing_of_the_maps_device` | a Critical page's map reads take the maps' device's share |
| `walk::reads::tests::a_pages_reads_carry_its_levels_io_priority` | a Critical page's reads run at best effort 7 |
| `wal::tests::a_direct_wals_preparations_and_seals_are_standard_io` | a segment's preparation and seal are counted at no level |

## Related

- [F175](../../features/latency-levels-at-a-device.md), [F176](../../features/latency-levels-io-priority.md) and
  [F178](../../features/latency-levels-places-and-budget.md).
- [Resolved #405](scan-waits-shared.md), a principal's share of the waiting places.
