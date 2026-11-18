---
id: "scan-executors"
title: "Scan work on executors of its own"
group: "after25"
docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own", "../isolation.md#cpu"]
nodes:
  - id: "f157-polled-cpu"
    title: "A page's parts timed by their own cpu"
    status: done
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    description: "A future's own cpu, read across each poll alone, around the walk's merge in the shard's scan queue and a page's rows or aggregate work wherever it runs, counted in the scan class's figures beside F130's loop steps."
  - id: "f157-diagnosis"
    title: "Where a scan's cpu lands on its shards, in process"
    status: in-progress
    needs: ["f157-polled-cpu"]
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    description: "An ignored timing on europa's Optane: resident rows, filtered, projected, a count and archived rows, each part's own cpu a row on the shards, and again with a scan executor once pages run on one."
  - id: "f157-conf"
    title: "`resources.scan_cpus`, judged by name"
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    description: "None by default; a cpu refused by name if it is cpu 0, the control cpu, a shard's, an object executor's, offline or named twice, and a node with scans off refused for naming any; each executor's ring memory carved out of node_memory."
  - id: "f157-executors"
    title: "Scan executors, one a named cpu"
    needs: ["f157-conf"]
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    description: "A pinned glommio executor a cpu, one queue at a 100 µs goal, a bounded mailbox a shard only ever tries, a job's panic caught, started before the shards and stopped after them."
  - id: "f157-pages"
    title: "A page's task on a scan executor"
    needs: ["f157-executors", "f157-polled-cpu"]
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    description: "A shard admits a page and hands its task to a scan executor: its walks asked of the shard's loop as before, its rows validated, filtered, projected and encoded, or folded into an aggregate, off the shard; a guard posts the page's end whatever becomes of it."
  - id: "f157-admin"
    title: "shoaladm names a node's scan cpus"
    needs: ["f157-conf"]
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    description: "An inventory's `scan_cpus`, rendered into every node's file, judged against the other cpus a machine's nodes take, and kept by the wizard."
  - id: "F157"
    title: "F157 Scan work on executors of its own"
    needs: ["f157-pages", "f157-admin", "f157-diagnosis"]
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    acceptance:
      - unit: "A scan cpu is refused by name if it is cpu 0, the control cpu, a shard's, an object executor's, offline or named twice, and a node with scans off is refused for naming one"
      - unit: "A future's own cpu leaves out the cpu of the tasks that ran between its polls and its waits"
      - unit: "A job runs on its scan executor's thread, a full mailbox hands it back, and a panicking job is caught and the next one served"
      - integration: "Every scan suite answers the same with a scan executor named (`SHOAL_TEST_SCAN_CPUS=1`)"
      - integration: "A page's rows are validated, filtered and encoded on its scan executor, its shard counting none of that work"
      - integration: "A page whose executor panicked is refused by name and its shard's place given back, the next page admitted"
      - integration: "A scan across a cluster on scan executors reads every row once"
      - perf: "With no scan cpu named, the reference cell before and after on titan is within on every figure (f157-ab)"
  - id: "f157-ab"
    title: "F157's reference cell before and after on titan"
    needs: ["F157"]
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
  - id: "f157-lab-resident"
    title: "F157 on the lab: titan's resident scans on a scan executor"
    needs: ["F157"]
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    description: "M24's exit harness on a standalone titan, side against side: the cell beside a filtered, a projected and a paced scan of resident rows, and the scans alone, on the shards and with a scan executor on cpu 7."
  - id: "f157-lab-cluster"
    title: "F157 on the lab: Big and Keyword across the cluster on scan executors"
    needs: ["F157"]
    docs: ["../whats-left-todo.md#scan-work-on-executors-of-its-own"]
    description: "M23's harness side against side: the cell beside a whole scan of Big and of Keyword through client pages, on the shards and with a scan executor on the control core's other thread."
  - id: "Q37"
    title: "Q37 Scan work on the shards or on executors of its own, asked again"
    needs: ["f157-lab-resident", "f157-lab-cluster", "f157-ab"]
    docs: ["../contract.md#questions-to-answer"]
    description: "Settled by a rule written before the lab ran: executors of its own where a node names a cpu for them, if on an arm no device or link share holds the cell beside a scan is disjointly better and nothing is disjointly worse; otherwise on the shards, the cpus an opt-in."
---
# Scan work on executors of its own

A scan page's task, with its rows' validation, filter, projection and encoding, run on executors of its own on cpus a
node names, while the walk that reads the rows stays on the table shards: Q37 asked again after M25, as the plan placed
it. The steps are drawn in the order they are built; [What's left to do](../whats-left-todo.md#scan-work-on-executors-of-its-own)
says what each one is and what was decided with the user.
