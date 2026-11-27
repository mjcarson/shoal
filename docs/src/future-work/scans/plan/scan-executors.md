---
id: "scan-executors"
title: "Scan work on executors of its own"
group: "after25"
docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own", "../isolation.md#cpu"]
nodes:
  - id: "f157-polled-cpu"
    title: "A page's parts timed by their own cpu"
    status: done
    docs: ["../../../features/scan-cpu-by-part.md"]
    description:
      why: "A page's merge, its wave readers and a scan page's task ran in the scan queue untimed, and a clock held across their work would count its awaits as work."
      what: "A future's own cpu is summed across each of its polls alone (`PolledCpu`, `CountedCpu`), so a page's merge, readers and task are counted beside F130's loop steps without their waits."
  - id: "F157"
    title: "F157 A scan's cpu by its part"
    status: done
    needs: ["f157-polled-cpu"]
    docs: ["../../../features/scan-cpu-by-part.md"]
    description:
      why: "Nothing said how much of a scan's cost to its shards was a page's task, the part an executor of its own could run, which Q37 needed to be asked again."
      what: "A node's scan figures carry each class's `merge_cpu_ns` and `task_cpu_ns`, its shards' own cpu for a page's merge and its task, which X42 read beside the shards' threads."
    acceptance:
      - unit: { text: "A future's own cpu leaves out a timer's wait and the cpu of the tasks that ran between its polls, and a counted future dropped at its wait keeps its first poll's", test: "shoal-core/src/server/step_clock.rs::a_futures_own_cpu_leaves_out_its_waits_and_other_tasks", status: met }
      - unit: { text: "A node's merge and task cpu are its shards' summed, a driver's task counts none, and a build before them reads as zero", test: "shoal-proto/src/shared/protocol/stats.rs::a_pages_own_cpu_is_its_shards_summed", status: met }
      - integration: { text: "A client's scan of every row and one whose filter keeps none count their merges' and tasks' own cpu, and none of it as a driver's", test: "shoal/tests/scans.rs::a_scans_pages_count_their_merges_and_tasks_own_cpu", status: met }
  - id: "X42"
    title: "X42 Scan work on executors of its own, priced"
    status: done
    needs: ["F157"]
    docs: ["../scan-executors-priced.md"]
    description:
      why: "A scan executor was worth a cpu thread only if a page's task was much of a scan's cost to its shards, which nothing had measured."
      what: "In process on europa a page's task was 8 to 11% of a resident scan's cost to its shards and 3 to 5% of an archived one's. Measured, not taken."
      details: "That is under the fifth at which the plan's rule stopped the build. The loop's encode steps held about half of a resident scan's cost and the walk's merge about a quarter, and neither can leave the shards without the walk."
  - id: "Q37"
    title: "Q37 Scan work on the shards or on executors of its own, asked again"
    status: done
    needs: ["X42"]
    docs: ["../contract.md#q37-asked-again-scan-work-stays-on-the-shards-2026-11-18", "../scan-executors-priced.md"]
    description:
      why: "Whether a scan's work stays on its table shards or moves to executors of its own, sparing the queries beside it its cpu, waited to be asked again after M25."
      what: "Settled with the user on X42's record: a scan's work stays on its table shards and no scan executor is built; the loop's encode steps and the merge are filed, O188 and O189."
      details: "It is asked again only with a measurement that finds a scan's own work on its rows past a fifth of its cost to its shards, such as a table of large partitions or of rows of many fields."
---
# Scan work on executors of its own

A scan page's task, with its rows' validation, filter, projection and encoding, run on executors of its own on cpus a
node names, while the walk that reads the rows stays on the table shards: Q37 asked again after M25, as the plan placed
it. It was measured first and not taken. The steps that would have built the executors, their setting, their pages and
shoaladm's key, and the lab's legs that would have judged them, were dropped from the plan when the user settled Q37 on
the measurement; [What's left to do](../whats-left-todo.md#scan-work-on-executors-of-its-own) says what each was and why.
