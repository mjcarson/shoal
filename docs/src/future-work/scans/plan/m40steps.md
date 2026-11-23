---
id: "m40steps"
title: "M40's steps and its exit"
group: "latency-levels"
needs: ["Q63"]
docs: ["../latency-levels.md", "../milestones.md#m40-latency-levels-a-request-names"]
nodes:
  - id: "m40-wire"
    title: "A request's level on the wire and in the client"
    docs: ["../latency-levels.md#on-the-wire"]
    description:
      why: "No request can say how urgent it is: every query reaches a shard at one priority and every scan at its pace."
      what: "A request frame carries its level in two of its flag bits, which a peer round trips, the client's builders, SHQL and shoalctl name it, a forward and a gather carry it, and Critical is a grant `read` and `write` never imply."
    acceptance:
      - unit: "A frame's level round trips through a peer that does not know its bits"
      - integration: "A node built before levels answers a request naming one at its kind's default"
      - integration: "A request naming Critical without its grant is refused by name"
  - id: "m40-shard"
    title: "A shard's loop and its tasks by level"
    needs: ["m40-wire"]
    docs: ["../latency-levels.md#a-shards-cpu"]
    description:
      why: "A shard's loop takes its messages in the order they came and a request's tasks run in the queue its kind chose, so a Critical get waits behind a burst of Standard ones."
      what: "The loop handles the highest level it holds a message of, a lower level guaranteed one within a bound, and a request's tasks run in its level's task queue."
    acceptance:
      - integration: "On a shard saturated by Standard gets, a Critical get is answered ahead of the queue"
      - integration: "Under a steady higher level a Bulk message is handled within its bound"
  - id: "m40-latency-ring"
    title: "A Critical read's completion on the latency ring"
    optional: true
    needs: ["m40-shard"]
    helps: ["m40-exit"]
    docs: ["../latency-levels.md#glommios-rings-and-queues-read-for-this"]
    description:
      why: "A Critical read that completes while a Bulk step runs waits for the next preempt timer, since a disk read's completion lands on the main ring."
      what: "glommio's fork routes a Critical request's disk reads to the latency ring, so their completion preempts at once; built only if X43 finds it buys a Critical get 20 µs or more at its p99."
  - id: "m40-device"
    title: "A device's gate by level"
    needs: ["m40-wire", "I449"]
    docs: ["../latency-levels.md#a-device"]
    description:
      why: "A device's scans are held to their ceiling and their share of its time whether anything else uses the device or not, and its foreground is judged by reads alone, never by a WAL's syncs."
      what: "Every I/O on a device is counted at its level, a WAL's syncs and a merge's writes among them; Critical and Standard are never held, and Bulk reads up to its depth unpaced while nothing higher was in flight within its hold, and is held to its floor otherwise."
    acceptance:
      - unit: "Every I/O on a device is counted at its level, a WAL's syncs among them"
      - integration: "A Bulk scan alone on an idle device is paced by nothing, and beside Standard reads is held to its floor"
  - id: "m40-ioprio"
    title: "Each SQE's I/O priority by level"
    needs: ["m40-device"]
    docs: ["../latency-levels.md#a-device"]
    description:
      why: "A device whose scheduler orders by priority, as the lab's disks' `mq-deadline` does, sees every request at one, since nothing sets an SQE's `ioprio`."
      what: "glommio's fork sets each SQE's `ioprio` from its task queue's level: real time for Critical, best effort for Standard, idle for Bulk."
    acceptance:
      - unit: "A read from each level's task queue carries its level's `ioprio` in its SQE"
  - id: "m40-link"
    title: "A link's gate by level"
    needs: ["m40-wire"]
    docs: ["../latency-levels.md#a-link"]
    description:
      why: "A scan's answers leave a node at a quarter of its link whether anything else is on the link or not."
      what: "A connection's socket takes its level's priority, and a Bulk connection is paced to its floor's share only while a higher level has sent on its link within the hold, unpaced otherwise."
    acceptance:
      - integration: "A Bulk scan's answers on an idle link are paced by nothing, and beside a Standard connection by its floor's share"
  - id: "m40-admission"
    title: "A shard's scan places and its scan budget by level"
    needs: ["m40-wire", "I446"]
    docs: ["../latency-levels.md#places-and-memory"]
    description:
      why: "A shard's scan places and its budget are one pool, so a Standard scan waits behind Bulk pages for a place."
      what: "Places are kept by level and served in turn within one, and the budget's draws are served by level, then by arrival."
    acceptance:
      - integration: "A Standard scan's page takes a place ahead of every Bulk page waiting for one"
  - id: "m40-objects"
    title: "The object store's executors by level"
    needs: ["m40-shard", "m40-device"]
    docs: ["../latency-levels.md#the-object-store"]
    description:
      why: "An object executor's three queues and its background gates order foreground, recovery and scrubs by their kind alone."
      what: "An object operation's foreground runs at its request's level, a rebuild and a move at Bulk, a scrub at Bulk's lowest floor, and its slices' I/O through its device's gate."
    acceptance:
      - integration: "A get at Critical is answered ahead of Standard gets on a busy object executor, and a rebuild finishes under Standard load at saturation"
  - id: "m40-bench"
    title: "The bench's levels and a node's figures by level"
    needs: ["m40-wire"]
    docs: ["../latency-levels.md#the-client"]
    description:
      why: "No bench arm can name a level, and no node counts what each level waited for, so nothing could show the levels working."
      what: "The bench's `--level` for an arm and its event, and each node's requests, waits and gate holds by level in its figures and a capture."
    acceptance:
      - integration: "A capture's arm at each level records its requests and its waits under its level"
  - id: "m40-review"
    title: "M40's review and sweep"
    needs: ["m40-shard", "m40-device", "m40-ioprio", "m40-link", "m40-admission", "m40-objects", "m40-bench"]
    docs: ["../milestones.md#m40-latency-levels-a-request-names"]
    description:
      why: "Nothing has read M40's whole change as one, for defects or for what a client could reach by naming a level."
      what: "A fresh review and a security review of the whole change, every finding reproduced and fixed or filed, and the docs swept, F119's, F128's and F147's pages first."
  - id: "m40-exit"
    title: "M40's exit on the lab"
    needs: ["m40-review"]
    docs: ["../milestones.md#m40-latency-levels-a-request-names", "../latency-levels.md#acceptance-tests"]
    description:
      why: "M40 is not delivered until the levels are shown to keep W7's budget beside a Bulk scan and to let one read at the device's and the link's rate where nothing competes."
      what: "M23's harness: the reference cell beside a whole scan at Bulk and the scan alone, a Critical get beside Standard saturation, and a rebuild under Standard load, with predictions written first."
    acceptance:
      - perf: "The reference cell within W7's budget beside a whole scan at Bulk, on every lab host"
      - perf: "A whole scan alone at Bulk reads at least three quarters of its rate with no pace"
      - perf: "A Critical get's p99 beside Standard gets at saturation within its p99 alone"
      - perf: "A rebuild and a scrub finish under Standard load at saturation"
---
# M40's steps and its exit

M40's steps as planned on 2026-11-22, before Q63 is settled, so they are a sketch Q63 may move: the level on the wire
first, since every other step reads it; then each resource's ordering of the levels, a shard's cpu, a device, a link, a
shard's places and the object store's executors; the bench and the figures; a review; and the exit on the lab. Only
these arrows are needs: every step reads the wire's level; a device's gate needs item 449's cost learned right and a
shard's places item 446's turn; the object store needs a shard's levels and a device's gate. The latency ring is
optional, built only if X43 finds it buys a Critical read enough.
