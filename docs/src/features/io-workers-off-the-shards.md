# F139. A shard's io_uring workers off its cpu

**The scans plan's *After M23* box,
[O147](../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu).**
`resources.io_worker_cpus` says where every shard's io_uring workers run: `own` (each shard's own
cpu, as before), `control` (the control core's cpus), `spare` (the cpus no executor of the node
takes), or a list of cpus. Each shard's glommio blocking thread goes with them
([O170](../appendix/optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu)).
The glommio fork registers the set with each shard's rings (`IORING_REGISTER_IOWQ_AFF`) as the
shard's executor is made. **`own` stays the default, by the user's rule**: measured on the lab
(2026-11-10), the move took each shard's preemptions down tenfold, and cost the cell a quarter of its
inserts. Five shards' syncs sent from two cpus went through two of the 970 EVO's per-cpu queues where
they had five ([O171](../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues)).

## Context

A ring sends what the kernel cannot complete inline to a worker of the submitting thread's io-wq,
an `iou-wrk-<tid>` kernel thread. That covers every WAL batch's `fdatasync`, a standalone node's
intent log syncs, `fallocate`, `statx`, an open that creates, and a direct write that extends its
file. The worker takes its thread's affinity. A shard is pinned to one cpu, so its workers ran on
that cpu and preempted its loop for as long as they ran. Titan's running tmdb node showed it on
2026-11-09: every shard's workers had `Cpus_allowed_list` equal to its own cpu, 2 to 6.

M23's quick passes found the cost (2026-10-31). Beside the cell and a scan of `Big`, titan's shards
were preempted about 430 times a second, 42 to 54 µs each, and spent 18 to 24 ms of every second
runnable but off their cpu. [Item 353](../appendix/resolved/capture-allocations.md) then showed that
a step past 100 µs by the wall alone is a preempted one: titan's `Big` encode steps were 38 past it
by the wall alone and 38 switched. The user decided (2026-10-31) to measure O147 after M23, then
decide whether to move the workers.

Planning this found [O170](../appendix/optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu):
every shard's blocking thread, where its renames and removes run, was pinned to cpu 2, the first
shard's, by glommio's default placement for a pool.

## What it does

- **The setting**, `resources.io_worker_cpus`, in one of four forms:
  - **`own`**, each shard's workers on its own cpu: today's behaviour, and the default, which the
    lab's A/B kept (below).
  - **`control`**, the cpus the node keeps from its shards. On a cluster node that is the control cpu
    and its siblings, or the control cpu alone under `control_core_shared`. On a standalone node it
    is cpu 0 and any sibling of it no shard took.
  - **`spare`**, every online cpu no executor of the node runs on. It leaves out cpu 0, the control
    thread's cpu, the shards', the object executors' and every excluded core's. Where none is left
    it is `control`, and the start's note says so.
  - **a list**, the cpus named.
- **Resolved once, at the start** (`shoal-core/src/server/io_workers.rs`, `resolve`), after the
  shards' and object executors' cpus are known and before anything is claimed. A cpu named twice,
  not online, or a shard's is refused by name (`IoWorkerCpuRefused`), and an empty list or a policy
  that leaves no cpu is refused as invalid. The set is then **proved on a probe**: an executor made
  and dropped on a thread of its own, whose registration the kernel either takes or refuses
  (`IoWorkerCpusUnplaced`). Which set was chosen, and why, is logged once at `INFO`.
- **Applied to the shard pool**: `LocalExecutorPoolBuilder::io_worker_cpus(set)` and
  `blocking_thread_pool_placement(PoolPlacement::Custom([set]))`. The fork's `sys::Reactor::new`
  registers the set right after each executor's main ring is created
  (glommio `ecb1953`, `Registrar::register_iowq_aff`).
- **shoaladm** renders an inventory's `resources.io_worker_cpus` into each node's file, and the wizard
  keeps it as written. For nodes sharing a machine it refuses a named cpu that is another node's
  shard or object executor, and refuses `spare` by name, since a node's start counts only its own
  executors.

## Design choices

- **What Linux 7.0 does decides the rules.** Probed on europa's 7.0.0-38 with liburing, from a
  thread pinned to cpu 2, sending a NOP with `IOSQE_ASYNC` (the lab runs 7.0.0-34):
  - with no set, a new worker is on cpu 2;
  - a set disjoint from the thread's cpu is taken: {0,1} gives `0-1`, {5} gives `5`;
  - **a set that includes the thread's cpu leaves the worker on it**: {0,2}, every cpu but 31, and
    every cpu each gave `2`;
  - a worker started before the registration keeps its cpu;
  - one registration covers every ring of the thread;
  - an offline cpu is taken without an error.

  So the set never holds a shard's cpu, the registration comes before any request is made, and every
  cpu is judged online here, not by the kernel.
- **Registered as the main ring is created.** The thread's io-wq exists once its first ring does,
  and nothing has been submitted by then. Registering from the shard's first task would depend on
  nothing before it punting a request.
- **One set for every shard.** A shard's cpu is not known before glommio's pool places it, and a
  set common to the pool needs no per-shard closure.
- **Judged online, not against the starting thread's affinity**, as object cpus are. The lab starts
  a benchmark's process under `taskset` for its client, and glommio pins executors past that mask.
  The kernel checks the set against the node's cgroup cpuset, and the probe surfaces that check.
- **The probe is an executor made and dropped.** It uses the builder's own path, so the probe
  proves the same call a shard makes, on a thread of its own so no other thread's io-wq is placed.
  Its rings submit nothing, and it takes glommio's least registered memory, 64 KiB.
- **Only the shards.** The control thread's workers are on the control core already. The object
  executors keep their own, since the set may be their cpu and moving them was not measured.

## Alternatives rejected

- **A shard's sibling thread.** O147 named it, but a Zen1 node's five shards hold both threads of
  two cores, so a sibling is another shard.
- **Every cpu the process may use (unbound).** Linux 7.0 leaves a worker on its thread's cpu when the
  set includes that cpu, so the full set moves nothing. Even where it did, the scheduler would wake
  a worker wherever it judged, a busy shard included.
- **Registering from the shard's first task.** Simpler in the fork, but correct only while nothing
  before that task punts a request.
- **Refusing a kernel that cannot place them by skipping the setting.** A node that silently leaves
  its workers where they were is not the node its file describes. A kernel before 5.14 refuses the
  start by name, and `own` starts it.
- **Placing each shard's blocking thread on its own cpu.** That would take O170's cost off the first
  shard without moving it off the shards. It needs the fork to place a pool's blocking threads by
  executor.
- **`control` or `spare` as the default.** Each passed the rule's first half and lost its second: the
  cell's inserts, insert tail and, beside a scan, read tail were disjointly worse (Performance).

## Limitations

- **The default is `own`**, as the lab's A/B decided (below). A node that names another set takes the
  cost measured there, where its drive keeps a queue a cpu and a cache to flush.
- **A sync goes through the queue of the cpu that sends it.** Every shard's workers on a few cpus send
  every shard's syncs through those cpus' queues, and on the lab's 970 EVOs a sync then took 4.5 ms
  longer ([O171](../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues)).
  A drive that writes through, as europa's Optane does, loses nothing.
- **The object executors' workers stay on their own cpus** (todos.md).
- **`spare` sees only its own node.** On a machine of several nodes it would take the other nodes'
  cpus; shoaladm refuses it there, but a node started by hand is not judged.
- **A sync's completion still wakes its shard.** The worker no longer runs on the shard's cpu, but the
  shard's ring is still told of the sync there.
- **The workers share the set's cpus.** Every shard's workers, and the blocking threads, now run
  beside whatever else is on those cpus: the control thread, and on the lab's tmdb layout an object
  executor on cpu 1.
- **The kernel's rule is Linux 7.0's.** An older kernel may place workers on the set's
  intersection with the thread's affinity differently; the set never holds a shard's cpu, so either
  way the workers leave the shards.

## Invariants to uphold

- **The set never holds a shard's cpu.** Linux 7.0 leaves a worker on its thread's cpu when the set
  includes it, so a set that held one would leave that shard's workers home without a word.
- **The registration comes before the executor's first request.** A worker started before it keeps
  the executor's cpu; `sys::Reactor::new` registers right after the main ring is created.
- **Every cpu is judged here.** The kernel takes an offline cpu without an error.
- **A set the kernel refuses refuses the start, by name and before any shard starts**, never as a
  shard that dies before it reports ready.
- **Nothing on a shared machine takes another node's cpus**: shoaladm's machine check.
- **Never default it off `own` without a node's syncs measured where they are sent from.** A sync goes
  through the hardware queue of the cpu that sends it, and five shards' syncs from two cpus lost the
  cell a quarter of its inserts on the lab's 970 EVOs (O171).

## Performance

No query path changes: one registration a shard at its start, and a probe of a few milliseconds.

**Measured on the lab** (2026-11-09 and 10, decided with the user on 2026-11-09;
[the record](../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)).
Three sides ran on one build, `own` (A), `control` (B) and `spare` (C), four side-rounds a side in the
order A B C C B A A B C C B A. The legs were the cell alone, the cell beside a scan of `Big`, and the
mixed TMDB bench. A side would become the default **only if it helps**: O147's figure disjointly lower
and no foreground figure disjointly worse. Medians, a Zen1 host's or the cell's:

| Figure | A, `own` | B, `control` | C, `spare` |
| --- | --- | --- | --- |
| a shard's run-queue wait under the cell, ms a second (titan) | 11.5 | 1.36 | 1.37 |
| a shard's involuntary switches under the cell, a second (titan) | 266 | 28 | 22 |
| scan steps past 100 µs by the wall alone beside the cell, a 10,000 | 3.51 | 0.88 | 0.48 |
| the cell's inserts a second, alone | 1,794 | 1,345 | 1,325 |
| the cell's insert p99, alone | 31.6 ms | 47.2 | 48.0 |
| the cell's read p99 beside a scan of `Big` | 3.25 ms | 6.26 | 6.09 |
| a WAL batch written and synced (titan) | 11.9 ms | 16.5 | 16.6 |
| the mixed bench's operations a second | 92,947 | 93,825 | 101,538 |

Every figure but the last is disjoint from A's on both sides; the mixed bench moved nothing disjointly.
So **neither side is the default**. The preemptions went as far as they could, and the cell paid for it
in its syncs. O147's probe reproduced that on titan's drive alone: five writers' syncs from five cpus
committed 399 a second, and from two, 282.

## Tests

| Test | Proves |
| --- | --- |
| `an_executors_io_workers_run_on_the_cpus_named`, `a_pools_executors_send_their_io_workers_to_the_cpus_named` (glommio fork, `glommio/src/executor/mod.rs`) | An executor's and every pool executor's io-wq workers, started by an `fdatasync`, run on the cpus named and on no other |
| `an_executors_io_workers_take_its_own_cpu_unless_named` (same) | Without a set, a worker takes its executor's one cpu: the behaviour O147 moves |
| `an_empty_io_worker_set_fails_the_executor` (same) | An empty set fails the executor's creation, never leaving its workers wherever the kernel puts them |
| `a_shards_io_workers_and_blocking_thread_run_on_the_cpus_named` (`shoal/tests/io_workers.rs`) | A node in process with a named set: every shard's io-wq workers and blocking thread read the set from `/proc` after its writes |
| `a_shards_io_workers_take_its_own_cpu_unless_named` (same) | Under `own` every shard's workers are on its own cpu and its blocking thread on one shard cpu, O147's and O170's behaviour |
| `a_shards_cpu_named_for_io_workers_refuses_the_start` (same) | A shard's cpu named refuses the start by name, before any shard starts |
| `io_worker_cpus_parse_in_every_form` (`shoal-core/src/server/io_workers.rs`) | Each word and a list read and written back, nothing named reads as `own`, and another word or shape refused saying what the setting takes |
| `control_is_the_cpus_the_node_keeps_from_its_shards`, `spare_is_the_cpus_no_executor_takes` (same) | Each policy on the lab's Zen1 and europa layouts, shared and kept control cores, standalone, excluded cores, and `spare` falling back to `control` where no cpu is spare |
| `a_named_cpu_is_refused_by_name`, `a_policy_with_no_cpu_left_is_refused` (same) | A cpu named twice, not online or a shard's refused by name; an empty list and a policy with no cpu left refused |
| `the_probe_places_workers_on_an_online_cpu` (same) | The probe's registration is taken by this kernel |
| `a_node_file_says_how_it_enters_and_holds_no_password` (`shoaladm/src/deploy/render.rs`) | An inventory's setting is rendered as a word or a list, and left out unnamed |
| `io_workers_on_a_shared_machine_keep_off_the_other_nodes` (`shoaladm/src/deploy/machines.rs`) | A named cpu that is another node's shard is refused, the shared control core is not, and `spare` on a shared machine is refused by name |
| `a_draft_round_trips_an_inventory` (`shoaladm/src/wizard/form.rs`) | The wizard keeps a group's and a node's setting as written |
| `a_rendered_io_worker_setting_reaches_the_engine` (`shoal-bench/tests/deploy_render.rs`) | The rendered setting, a word or a list, is what the engine's own loader reads |

## Related

- [O147](../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)
  and [O170](../appendix/optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu).
- [F130](loop-steps-by-kind.md), which counts a step past its bound by the wall alone, and
  [item 353](../appendix/resolved/capture-allocations.md), which counted its switches.
- [F85](devices-and-pools.md), the object cpus, whose resolution this follows.
- [F138](wal-segments-written-ahead.md), the WAL's syncs these workers run.
- [O171](../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues),
  what moving them costs a drive with a queue a cpu.
