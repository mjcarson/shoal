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
    description: "A future's own cpu, read across each poll alone, around the walk's merge in the shard's scan queue and a page's task, counted in the scan class's figures beside F130's loop steps."
  - id: "F157"
    title: "F157 A scan's cpu by its part"
    status: done
    needs: ["f157-polled-cpu"]
    docs: ["../../../features/scan-cpu-by-part.md"]
    acceptance:
      - unit: { text: "A future's own cpu leaves out a timer's wait and the cpu of the tasks that ran between its polls, and a counted future dropped at its wait keeps its first poll's", test: "shoal-core/src/server/step_clock.rs::a_futures_own_cpu_leaves_out_its_waits_and_other_tasks", status: met }
      - unit: { text: "A node's merge and task cpu are its shards' summed, a driver's task counts none, and a build before them reads as zero", test: "shoal-proto/src/shared/protocol/stats.rs::a_pages_own_cpu_is_its_shards_summed", status: met }
      - integration: { text: "A client's scan of every row and one whose filter keeps none count their merges' and tasks' own cpu, and none of it as a driver's", test: "shoal/tests/scans.rs::a_scans_pages_count_their_merges_and_tasks_own_cpu", status: met }
  - id: "X42"
    title: "X42 Scan work on executors of its own, priced"
    status: done
    needs: ["F157"]
    docs: ["../scan-executors-priced.md"]
    description: "In process on europa, each part of a scan's pages by its own cpu beside the shards' threads: a page's task, what an executor of its own could run, 8 to 11% of a resident scan's cost to its shards and 3 to 5% of an archived one's. Measured, not taken."
  - id: "Q37"
    title: "Q37 Scan work on the shards or on executors of its own, asked again"
    status: done
    needs: ["X42"]
    docs: ["../contract.md#q37-asked-again-scan-work-stays-on-the-shards-2026-11-18", "../scan-executors-priced.md"]
    description: "Settled 2026-11-18 with the user on X42's record: a scan's work stays on its table shards, no scan executor is built, and what costs the shards is filed as O188 and O189."
---
# Scan work on executors of its own

A scan page's task, with its rows' validation, filter, projection and encoding, run on executors of its own on cpus a
node names, while the walk that reads the rows stays on the table shards: Q37 asked again after M25, as the plan placed
it. It was measured first and not taken. The steps that would have built the executors, their setting, their pages and
shoaladm's key, and the lab's legs that would have judged them, were dropped from the plan when the user settled Q37 on
the measurement; [What's left to do](../whats-left-todo.md#scan-work-on-executors-of-its-own) says what each was and why.
