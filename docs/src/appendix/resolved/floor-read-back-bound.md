# 473. Rows read back past a node's floor were bounded as if no check fell inside their read

## Symptom

`resident_floor::a_node_past_its_floor_holds_its_rows_to_a_reserve` (`shoal/tests/resident_floor.rs`) moves a node's
memory far below its floor, so its shard holds its evictable rows to a reserve
([Resolved #338](resident-floor-reserve.md)). It then reads all 10,000 rows back and counts every eviction over the
read-back and the second after it. It asserted that count was at most seven tenths of the rows. From
[Resolved #375](page-hold-was-a-shared-cpu.md)'s workspace run (2026-11-29) on, it failed in every workspace run.
It also failed alone after each one, on the Optane and on btrfs:

- 8,997 or 8,998 lost on O165's tree and on the tree before it;
- 9,345 to 9,997 lost from [Resolved #453](key-named-for-every-table.md)'s tree (2026-12-08) on;
- *rows read back past the floor lost 9900 of 10000 partitions* in I472's run, the last before this fix.

## Cause

**The row's bound was wrong; the reserve held.** The bound was what one pass evicts: the rows above three fifths of
the reserve, about 6,000 of 10,000. That holds only while the read-back fits between two checks of the node's memory.

- **When a check runs.** A shard checks at most every 250 ms (`MEMORY_CHECK`, `Shard::over_memory`), between
  messages.
- **What a pass does past the floor.** A check evicts once the shard's evictable rows pass its reserve: 8 MiB of a
  64 MiB budget, about 6,700 of these rows, each charged 1,040 bytes. The pass pops the least recently used until
  three fifths of the reserve are left (`memory::floor_need`, `Shard::evict_data`).
- **What the read-back meets.** After the first pass the shard lists keys 5164 to 9999. The read-back reads keys 0
  to 9999 in ten gets of 1,000, in order, and each get makes its keys the most recently used. After the fourth get
  the list holds 7,836 rows, past the reserve. The next check evicts 3,000 of them: the least recently used, which
  are the keys the read-back has not reached yet. A get or two later the read-back loads them again, and a later
  pass evicts them again.

Every pass left three fifths of the reserve, as #338 has it. But the read-back loaded all of its 10,000 rows from
disk. What the row counted was what the read-back loaded, plus what was listed before it, less what is listed after
it:

- **At #338's commit,** a debug build's read-back took 222 ms and met no pass past the reserve.
- **On O165's tree,** it met one pass in its middle: 8,997, about the 9,000 that one such pass makes.
- **By December,** it took about 790 ms and met three: 9,664 to 9,997.

The read-back had slowed. Its load of an archived partition takes 2.2 times as long in a debug build as at #338,
and about 15% longer in release ([O226](../optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release)).
O226 has since named it (2026-12-22): item 453's narrowing of a get's names to each partition it parked read every
name of the get, a million names a get of 1,000. A narrowing now searches, and a debug get of 1,000 archived
partitions takes about 41 ms again, against 37 at #338.

## Evidence

**Reproduced, and established by its trace.** The row was given its trace first. `read_all_traced` samples the
shard's eviction figures and its eviction list before the read-back, after each get, and after the settle, through
`ReadVerb::Evictions`. That verb now reports `evictable_partitions` and `evictable_bytes` beside its passes. The
unfixed row ran alone on the Optane (2026-12-12, at `8cb6ec87`, a debug build, europa's tmdb node running) and
failed on its first run:

```text
thread 'a_node_past_its_floor_holds_its_rows_to_a_reserve' (4054400) panicked at shoal/tests/resident_floor.rs:330:5:
rows read back past the floor lost 9664 of 10000 partitions:
      0 ms: floor passes 1 evicting 5164, resident passes 0, evicted 5164, listed 4836 holding 5032851
     78 ms: floor passes 1 evicting 5164, resident passes 0, evicted 5164, listed 5836 holding 6072851
    154 ms: floor passes 1 evicting 5164, resident passes 0, evicted 5164, listed 6836 holding 7112851
    230 ms: floor passes 1 evicting 5164, resident passes 0, evicted 5164, listed 7836 holding 8152851
    312 ms: floor passes 2 evicting 8164, resident passes 0, evicted 8164, listed 5836 holding 6072851
    389 ms: floor passes 2 evicting 8164, resident passes 0, evicted 8164, listed 6836 holding 7112851
    465 ms: floor passes 2 evicting 8164, resident passes 0, evicted 8164, listed 7836 holding 8152851
    550 ms: floor passes 3 evicting 11161, resident passes 0, evicted 11161, listed 5839 holding 6072560
    626 ms: floor passes 3 evicting 11161, resident passes 0, evicted 11161, listed 6839 holding 7112560
    703 ms: floor passes 3 evicting 11161, resident passes 0, evicted 11161, listed 7839 holding 8152560
    791 ms: floor passes 4 evicting 14828, resident passes 0, evicted 14828, listed 5172 holding 5378880
   1792 ms: floor passes 4 evicting 14828, resident passes 0, evicted 14828, listed 5172 holding 5378880
```

- **No pass evicted past three fifths of the reserve.** The reserve was 8,388,608 bytes, and three fifths of it
  5,033,163. The first pass left 5,032,851. Each later pass left the list where a get's 1,040,000 bytes on top of
  it read 6,072,851. The list after the settle held 5,378,880, between three fifths and the whole reserve.
- **Every row was loaded.** 4,836 listed before the read-back, plus 10,000 loaded, less 5,172 listed after, makes
  the 9,664 evicted: every one of the read-back's rows came from disk.
- **The passes came about 240 ms apart.** Each fell between two gets of 76 to 89 ms.

Six more runs alone failed the same way, 9,663 to 9,997, each meeting three passes over the read-back and its settle.
In five the third came during the last get: it evicted about 3,667, so it found the list 660 or so of that get's
loads past its 7,839. In the one that lost 9,997 it came in the settle, which left the list at 5,032,560. A get's
loads span the loop's messages, so a check can fall inside one.

**The read-back against #338's.** `9a5fd046`, #338's commit, was built in a sibling worktree with its own target
dir. Its row gained one timing print a get and nothing else. Both sides ran alone on the Optane, three rounds each,
the first side alternating by round. The first read-back, after the restart and before the floor, is unsampled on
both sides:

| A get of 1,000 archived partitions (gets 2 to 10) | `9a5fd046` (#338) | `8cb6ec87` |
| --- | --- | --- |
| Debug | 35 to 40 ms | 76 to 81 ms |
| Release | 7.2 to 8.1 ms | 8.9 to 9.1 ms |
| The debug read-back past the floor, and the row | 222 to 223 ms, passed 3 of 3 | 791 to 797 ms, failed 3 of 3 |
| The release read-back past the floor, and the row | 44 ms, passed 3 of 3 | 55 ms, sampled, passed 3 of 3 |

At #338's commit a debug read-back past the floor took its first five gets at about 37 ms each, loading. It took
the last five at about 7 ms each, the rows still listed. One pass after it evicted 5,164 again.

## The fix

**The row judges a read-back past the floor by what #338 promises.** It no longer judges it by one pass's share. The
engine is unchanged but for two figures of a read verb.

- **`ReadVerb::Evictions` reports the shard's eviction list.** Its answer carries `evictable_partitions` and
  `evictable_bytes` beside its passes (`shoal-core/src/server/shard/reads.rs`). They are JSON only, and
  `EvictionFigures`, which the wire carries, is unchanged.
- **The row samples the read-back.** It samples the node with one ask a sample, before the read-back, after each
  get and after the settle (`read_all_traced`, `Sample`). It prints the trace, which libtest keeps with any
  failure's output, and asserts:
  - some rows were evicted again, and no pass by the node's resident memory ran across the read-back;
  - **no further than the reserve:** the list after the settle holds more than three fifths of the reserve less a
    row, and no more than the reserve. Every pass stops within the row it popped last, and the settle's checks hold
    the list under the reserve. A row is taken at twice the mean charge, since rows' charges differ by a few bytes;
  - **each partition evicted at most once a listing:** what was evicted is at most what was listed before the
    read-back, plus the 10,000 it loaded, less what is listed after.
- **The first pass keeps its bound of seven tenths,** since nothing is read in its window.

Ten runs alone on the Optane passed after, 12.2 s each, and so did the binary's four rows through `reef test`. After
the settle the list held 5,032,560 to 5,426,720 bytes, with four floor passes. Three release runs passed too. The
workspace run after (2026-12-12, `/optane/shoal-target`, six threads, europa's tmdb node stopped) passed every one of
its 3,799 tests, the row among them, the first workspace run it passed since #375's.

## Alternatives rejected

- **Holding evictions over the read-back** (`faults::hold_evictions`) and letting one pass run after it. The old
  bound would hold exactly, but the row would no longer read back past the floor with its checks running, which is
  what a node past its floor does.
- **Reading back only the keys the first pass evicted.** It reloads nothing still listed, but a slow read still meets
  passes, and its bound still rests on when they fall.
- **Raising the bound to every row.** It holds however the checks fall, and catches nothing.
- **Making the read-back fast again** ([O226](../optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release)).
  A debug read-back of 222 ms already risked a check after its fourth get, so the row would still rest on the
  phase of a 250 ms clock. O226 has since made it fast again, and the row keeps its bound for this reason.

## Invariants to uphold

- **A pass past the floor leaves the eviction list at three fifths of the reserve,** to within the partition it
  popped last (`floor_need`, and `evict_data` popping until its need is met).
- **A row that bounds a window's evictions while it reads must count what it loaded.** A least recently used list
  evicts first whatever a sequential read has still to reach.
- **Every reader of `ReadVerb::Evictions` indexes its answer by name.** A figure added beside `EvictionFigures`
  changes none of them.

## Still open

- **A sequential read of more rows than a shard keeps past its floor loads every one of them from disk.** That is a
  least recently used list's nature past a reserve, not #338's defect. A policy that resists scans would be an
  optimization of its own. None is filed, since a node past its floor is one an operator is told to give more memory.
- ~~**Why the read-back slowed since #338** is not attributed~~ **Attributed and taken back** by
  [O226](../optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release) (2026-12-22):
  item 453's narrowing. What is left over #338, about 0.3 µs a partition in release on europa, is item 453's names
  themselves, kept.

## Tests

| Test | Where | Breaks if |
| --- | --- | --- |
| `a_node_past_its_floor_holds_its_rows_to_a_reserve` | `shoal/tests/resident_floor.rs` | A pass past the floor evicts past three fifths of the reserve, the settle leaves the list over the reserve, a pass by the node's resident memory runs past the floor, or a read-back's evictions pass what was listed and loaded. Reverted to its bound of seven tenths, it fails in every debug run alone on europa (9,663 to 9,997 lost) |

## Related

- [Resolved #338](resident-floor-reserve.md), the reserve this row checks.
- [Resolved #149](node-memory-budget.md), which judged a node's budget on its resident set.
- [O226](../optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release),
  the read-back's slowdown since #338, item 453's narrowing, taken back.
- [Tests That Fail Under Load](../flaky-tests.md#left-the-page), where the row's runs are kept.
- [Memory and eviction](../../tables/memory-and-eviction.md).
