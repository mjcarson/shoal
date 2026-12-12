# 472. A `taskset` on an in-process timing placed none of its node's shards

## Symptom

Every in-process timing in `shoal/tests/` documented its run under a `taskset`, mostly `taskset -c 12-15`, as if
that put the node somewhere quiet. It placed only the test's own threads. On europa a node of one shard and no
`exclude_cores` ran its shard on cpu 16, core 0's other thread. That is where europa's tmdb node pins its object
executor, on the core its control thread is on. A second and later shards went to cpus 1, 2 and 3, the tmdb node's
shards' cpus. So the F155, F156, F157, F158 and O197 timings, item 450's and others ran their shards beside a running
node and whatever the scheduler put there, while their commands said `12-15`
([Resolved #375](page-hold-was-a-shared-cpu.md) found it, its get tail being this shared cpu).

## Cause

`Resources::cpus_reserving` (`shoal-core/src/server/conf.rs`) chooses a node's cpus from every online cpu: cpu 0
left out, then `exclude_cores`, the cores reserved for a control thread, and the object cpus. Glommio then pins each
executor to one of them (`PoolPlacement::MaxSpread` with that set). Nothing reads the process's affinity, so a mask
narrowed by a `taskset` reaches only the threads that inherit it and never pin themselves: the test's client, its
runtime and its helpers. A timing placed its shards only where it set `exclude_cores` itself. About fifteen did so,
each through a variable of its own (`SHOAL_O173_EXCLUDE_CORES`, `PAGE_HOLD_EXCLUDE_CORES`, ...). The rest placed
nothing.

## Evidence

**Established by measuring it** (2026-11-29, Resolved #375): under `taskset -c 8-14` and `9-14`, `page_holds`'
shard ran on cpu 16, its sampler reading the shard thread's affinity.

**Reproduced by a test** (2026-12-12). `timing_placement::a_timing_keeps_off_a_core_another_process_pins` was
written first, with its node started from a one-shard conf as every unplaced timing starts one. It pins a `sleep` to
the cpu the shard would take, then asserts that the shard runs on another core. On europa, with the tmdb node and
reef running, it failed:

```text
placement: its shards run on cpus 16 (cores 0)
placement: shoal-control-1 of tmdb-dataset-no (pid 3976782) is pinned to cpus 0, on a shard's core
placement: shoal-objects-0 of tmdb-dataset-no (pid 3976782) is pinned to cpus 16, on a shard's core
placement: iou-wrk-3976809 of tmdb-dataset-no (pid 3976782) is pinned to cpus 16, on a shard's core
placement: sleep of sleep (pid 3984295) is pinned to cpus 16, on a shard's core
thread 'a_timing_keeps_off_a_core_another_process_pins' panicked at shoal/tests/timing_placement.rs:187:5:
the shard ran on cpus [16], on the core of cpu [16], which another process pins: [...]
```

From `/proc` that day, europa's tmdb node pinned cpus 0 to 7, 16 and 23 (its shards on 1 to 7, its control thread
on 0, its object executors on 16, 23 and 7), and reef's store pinned cpu 15.

## The fix

A timing places its shards with **`utils::place_timing`** (`shoal/tests/utils.rs`) and says where they ran with
**`utils::report_placement`**. The engine is unchanged.

- **`place_timing(&mut conf)`** keeps the shards off, in order:
  1. the cores the conf names already, which a timing's own variable set, kept as they are;
  2. else the cores `SHOAL_TEST_EXCLUDE_CORES` names (`0-7` or `0,1,2,3`);
  3. else, found from `/proc`:
     - core 0, whose other thread a standalone node otherwise takes first;
     - the physical core of every cpu of every other process's user thread that is allowed fewer cpus than are
       online (`pinned_threads`, which skips kernel threads);
     - the cores of the calling thread's own mask, a `taskset` around the run, which is where the timing's client
       runs.

  It prints the cores kept off and why. It panics, naming the variable, when the cores left hold fewer cpus than the
  conf's shards.
- **`report_placement(pool.shard_cpus())`** prints the cpus and cores the node pinned its shards to
  (`ShoalPool::shard_cpus`). It then prints every other process's thread pinned on one of those cores, or that
  nothing is, and returns them.
- **Every node-starting timing calls both**:
  - `fields_records`, `listings` (two), `ordered_pages` (three), `ordered_steps`, `key_steps` and `scan_depth`, each
    placed for the first time;
  - `scan_aggregates` (two), `scan_cpu` (six), `scan_pages` (two), `scan_edges` (three, the third placed for the
    first time), `page_holds`, `merge_holds`, `order_runs` and `read_faults`, whose own variables keep winning.

  A timing reports once after its first start of each placed conf, since a conf's cpus do not change between its
  starts. The documented commands of the timings placed for the first time read `taskset -c 12-14`, and say that
  the taskset places the client alone.
- `parse_cpu_list` moved from `io_workers.rs` into `utils.rs`, so both read `Cpus_allowed_list` the same way.

On europa under `taskset -c 12-14` a placed timing of one shard keeps off cores 0 to 7 (the tmdb node), 15 (reef)
and 12 to 14 (its client), and runs on cpu 8. F155's timing, run so in release with the tmdb node and reef up
(2026-12-12, `SHOAL_FIELDS_DIR=/optane/i472`), said so at each of its three sizes, each placed once and started
twice. The 1 KiB size's lines:

```text
placement: its shards keep off cores 0-7,12-15: 12-14 by cargo (pid 3986092); 0 by core 0, the coordinator cpu's; 12-14 by reef (pid 3986084); 15 by server (pid 2632337); 12-14 by this process's taskset; 0-7 by tmdb-dataset-no (pid 3976782)
placement: its shards run on cpus 8 (cores 8)
placement: nothing else is pinned on cores 8
placement: its shards run on cpus 8 (cores 8)
placement: nothing else is pinned on cores 8
| 1 KiB | 4096 | 1344 | 1670 | 2576 | 320 | 691 | 2576 | 2.4 |
```

`cargo` and `reef` are the run's own parents, under the same `taskset`. `server` is reef's store, on cpu 15.

## Alternatives rejected

- **A node takes its cpus from the process's affinity** (`sched_getaffinity`, as the control core is checked by
  `control::cores::allowed_cpus` since C1), so a `taskset` or a unit's `CPUAffinity=` would place it. Rejected with
  the user. A timing's shards would then share the taskset's cpus with its own client, which is the separation every
  placed timing relies on. Every placed timing's documented command (`*_EXCLUDE_CORES=0,1,2,3,4,5,6,7 taskset -c
  12-14`) would also move its shard from cpu 8 onto cpu 12, its client's. It would also change where a deployed
  node's shards land under a unit that narrows its mask, a decision of its own. No unit shoaladm writes narrows
  one. reef's `AllowedCPUs=15` matches its own `exclude_cores`, so it would land where it does.
- **A variable alone**, `SHOAL_TEST_EXCLUDE_CORES` read by every timing with no default. A timing run without it
  would still land on cpu 16, which is how the figures this item names were taken.
- **`place_timing` inside `utils::build_config` or `start_with_conf`**, so every node is placed. Every test of the
  suite would then keep off the cores of the nodes already running, and six threads of fixture rows would run out
  of cores. It is a timing's call alone.
- **Counting this process's other threads as pinned.** An earlier node's executors, or its io_uring workers not yet
  gone, would move a restarted node to another core between a timing's arms. Only the calling thread's mask counts
  from this process.

## Invariants to uphold

- **`place_timing` is called on an ignored timing's path alone**, never in a conf builder an ordinary test shares.
  merge_holds' `conf` serves an ordinary row, so its timing places its own conf in `one_run`.
- **A timing's own variable wins.** `place_timing` keeps any `exclude_cores` the conf names. merge_holds and
  order_runs default theirs to `12,13,14,15`, which on europa puts four shards on cpus 16 and 1 to 3. Their scripts
  (`o192/`, `o193/` and `o195/inproc.sh`) stop the tmdb node for the runs, so that list is theirs to keep, and their
  report now says where the shards ran.
- **A thread counts as pinned by its `Cpus_allowed_list` alone**, narrower than the online cpus. A container's
  cpuset narrower than the host would keep a timing off every core it allows, and leave it nothing. The panic then
  names `SHOAL_TEST_EXCLUDE_CORES`.
- **A core is glommio's `CpuLocation::core`**, which is what `exclude_cores` filters by (`cores_of_cpus`).

## Still open

- **A timing with devices puts its object executor on `utils::object_cpu()`**, the highest online cpu. On europa
  that is cpu 31, core 15's other thread, where reef's store runs. It is not a shard, and no timing quoted reads an
  object executor's time.
- **A lab script's nodes are placed by their own confs** (`exclude_cores` in each scratch conf), and its client by
  its `taskset`. This item is the in-process timings alone.
- **The figures already quoted stand as europa's**, taken where they ran. Each page that quotes one says so. Such a
  figure is read again only if a change is judged on it.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `timing_placement::a_timing_keeps_off_a_core_another_process_pins` | A one-shard timing's shard runs on the cpu another process pins, cpu 16 on europa, and the report names that process's threads on its core |
| `timing_placement::a_timing_keeps_off_the_cores_its_client_runs_on` | A one-shard timing's shard runs on one of its client's three cpus, the taskset's lowest |
| `io_workers::a_shards_io_workers_and_blocking_thread_run_on_the_cpus_named` | Reads every thread's cpus through the shared `utils::parse_cpu_list` |

## Related

- [Resolved #375](page-hold-was-a-shared-cpu.md), whose tail was this shared cpu and which filed this item.
- [C1](../../distributed/node-identity.md), the control core checked against the process's affinity, the
  engine's one reading of it.
- The timings it places: [F155](../../features/listing-fields-apart.md),
  [F156](../../features/shard-aggregates.md), [F157](../../features/scan-cpu-by-part.md),
  [F158](../../features/bucket-listing-on-the-shard.md),
  [O197](../optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone) and
  [item 450](ordered-index-steps-counted.md).
