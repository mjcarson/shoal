# O223's predictions, written before any run

O223 gives a client page's merge a step between its cut and its look (`Steps::between` in `split_archived`,
`shoal-core/src/server/tables/walk.rs`). The step reads the clock every time, so at O224's 40 µs budget a poll that
held the cut ends before the look. No step is added before a chunk's serialize, as decided with the user
(2026-12-22): the row loop's step that crosses 64 KiB already falls on the row that fills a chunk.

Committed with O223's code, before any run. Each prediction is judged on its own figures, the two sides set beside
each other.

## In process, europa: `page_holds`' client path, the build before O223 (A) against O223's (B)

O224's set-up: the shard on cpu 8 alone (`PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7`), the harness under
`taskset -c 9-14`, storage on the Optane, mimalloc at a purge delay of 100 ms. One archived 64 MiB partition in records
of 1 MiB, a client's pages of 1,000 rows back to back for 8 s beside a resident cell's gets on the same shard
(`PAGE_HOLD_PATHS=client`). Both sides run at the node's default budget, 40 µs, each from its own release binary: A at
`e0ff7dec` (O224 applied), B at O223's commit. Four runs in the order A B B A.

1. **The long merge polls fall to about none.** On A, 194 to 679 merge polls a run pass 100 µs, each a cut (about
   64 µs) and a look (about 45) together. On B each poll holds one or the other: under 10 a run past 100 µs, and none
   held most by `fit` with a look in it. The longest merge poll is a cut on its own, about 64 µs and its tail, under
   110 µs.
2. **The long polls with a get across their end fall to the task's.** No more than 2 a run on B, against A's 168
   to 579.
3. **The task's long polls do not move.** 0 or 1 a run on both sides, each held most by `chunk` alone (102 to 105 µs
   on O224's runs), since no step is added before a chunk.
4. **The pages' rate and cost do not move.** The pages beside the gets and a page's cost on its shard's cpu overlap
   between the sides: B adds one io poll a page, a few microseconds against a page's 10 ms or so.
5. **Every get's p99 beside client pages stays inside W7's read clause** (alone + 0.1 ms) on both sides. No direction
   is predicted: O224's sweep showed it does not follow a poll's length.

## How the node's criteria are read

- **client-long-polls** is met if, in every B run, no merge poll held most by `fit` and no task poll held most by
  `chunk` passes 100 µs. A chunk alone past 100 µs leaves the task half unmet; it is then filed as an O for a chunk's
  size, as decided with the user.
- **scan-long-polls-with-a-get** is met if, in every B run, no merge or task poll past 100 µs has a get in flight
  across its end.
