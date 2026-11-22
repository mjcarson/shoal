---
id: "scans-plan"
title: "The scans plan"
collapsed: false
docs: ["../overview.md", "../whats-left-todo.md"]
nodes:
  - id: "M22"
    title: "M22 The harness and the facts"
    status: done
    needs: ["scans-contract", "F115", "X16"]
    docs: ["../milestones.md#m22-the-harness-and-the-facts"]
  - id: "M23"
    title: "M23 The walk rebuilt for load"
    status: done
    needs: ["m23-clauses"]
    helps: ["F131", "I241"]
    docs: ["../milestones.md#m23-the-walk-rebuilt-for-load"]
  - id: "Q35"
    title: "Q35 What a scan's answer carries"
    status: done
    docs: ["../contract.md#q35-what-a-scans-answer-carries-2026-11-06"]
  - id: "Q36"
    title: "Q36 The cursor and the frames"
    status: done
    docs: ["../contract.md#q36-the-cursor-and-the-frames-2026-11-06"]
  - id: "F132"
    title: "F132 Whole partitions in answers"
    status: done
    docs: ["../../../features/whole-partitions-in-answers.md"]
  - id: "X19"
    title: "X19 The edges"
    status: done
    needs: ["X17", "X17b"]
    docs: ["../the-edges.md"]
  - id: "F133"
    title: "F133 Large sorted partitions as bounded records"
    status: done
    needs: ["X19"]
    docs: ["../../../features/bounded-records.md"]
  - id: "I373"
    title: "Item 373: a page holds its shard through a whole record's verify"
    status: done
    needs: ["F133"]
    docs: ["../../../appendix/resolved/whole-record-holds.md"]
  - id: "O162"
    title: "O162 A walked record handed out from its read buffer"
    status: done
    needs: ["X19"]
    docs: ["../../../appendix/optimizations.md#o162-a-walked-archived-partition-is-copied-while-its-runs-buffer-holds-it"]
  - id: "F135"
    title: "F135 A scan budget of at least the largest row"
    status: done
    needs: ["X19"]
    docs: ["../../../features/scan-budget-floor.md"]
  - id: "M24"
    title: "M24 Scans on one node"
    status: done
    needs: ["m24steps"]
    docs: ["../milestones.md#m24-scans-on-one-node"]
  - id: "X38"
    title: "X38 Which copies a scan reads, two ways"
    status: done
    needs: ["M24"]
    docs: ["../copies-two-ways.md"]
  - id: "Q38"
    title: "Q38 Which copies a scan reads, and its levels"
    status: done
    needs: ["X38"]
    docs: ["../contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14"]
  - id: "Q39"
    title: "Q39 all includes scan, decided with the user"
    status: done
    docs: ["../contract.md#questions-to-answer"]
  - id: "M25"
    title: "M25 Scans across a cluster"
    status: done
    needs: ["m25steps"]
    docs: ["../milestones.md#m25-scans-across-a-cluster"]
  - id: "M26"
    title: "M26 Listing a bucket's objects"
    status: done
    needs: ["m26steps"]
    docs: ["../milestones.md#m26-listing-a-buckets-objects"]
  - id: "X21"
    title: "X21 Declared order, priced"
    status: done
    needs: ["x21steps"]
    docs: ["../declared-order-priced.md", "../spikes.md#x21-declared-order-priced"]
  - id: "Q40"
    title: "Q40 How a declared order is kept"
    status: done
    needs: ["X21"]
    docs: ["../contract.md#q40-how-a-declared-order-is-kept-2026-11-19"]
    description:
      why: "M27 cannot build an ordered scan until it is decided how a declared order is kept: W8 prefers an index in each tablet, maintained at apply, which nothing has priced."
      what: "Settled with the user on X21's record: the index in each tablet at apply, redesigned as M27's first step; an ordered scan answers from it unless it asks for whole rows; a declaration that names no spread is refused."
  - id: "m27-index"
    title: "M27's first step: the order index redesigned, judged again"
    status: done
    needs: ["m27indexsteps"]
    docs: ["../milestones.md#m27-ordered-scans-by-declared-order", "../declared-order.md#the-order-index"]
    description:
      why: "X21's spike of W8's index missed W12's declared-order line: its merges parsed sixteen of a run's pages into owned entries a poll, rewrote each entry three to six times in 40 s, and held a shard past 100 µs where the whole key's table takes no such step."
      what: "The index's runs merged over a page's bytes in place a page a poll, an entry rewritten fewer times and its delta entry fewer allocations, held to W12's declared-order line on X21's legs before the rest of M27 is built."
  - id: "O196"
    title: "O196 An order index's step runs on past its 20 µs where its host stalls it"
    status: done
    needs: ["F162"]
    docs: ["../../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it"]
    description:
      why: "M27's first step missed its step clause on one arm by 10 µs: the index's polls run past its 20 µs step, so a stall of the host's that makes 60 µs of a 20 µs control makes over 100 of them."
      what: "Applied: a commit's or a merge's step begins each unit only where its kind's learned cost leaves the step room, so its polls hold 20 µs at the median in process on both hosts; on the lab the step clause held on seven arms of eight."
    acceptance:
      - unit: { text: "A unit's learned cost rises at most a doubling and 256 ns a sample, lowers by an eighth of the gap, and is held to the step; a unit that does not fit what is left of its step yields first", test: "shoal-core/src/server/tables/storage/fs/order_index/merge.rs::a_units_cost_rises_at_most_a_doubling_and_falls_an_eighth_of_the_gap" }
        status: met
      - unit: { text: "Over a commit and a merge, no page's finish, buffer's write, merge's page or block, or run of entries begins where its learned cost would carry its step past its length", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_unit_its_step_has_no_room_for_waits_for_the_next" }
        status: met
      - kind: performance
        text: "In process, over a commit and a merge of a million entries, a poll's median within half a microsecond of the 20 µs step on europa and titan (inproc-median, titan-inproc-median)"
        metric: inproc-median
        at-most: 20.5
      - kind: performance
        text: "In process, a poll's 99th percentile within a control task's, 20 µs of fixed work polled in turn with it: 23.4 µs on europa at its lowest over the runs after (inproc-p99)"
        metric: inproc-p99
        at-most: 23.4
      - kind: performance
        text: "In process on titan, a poll's 99th percentile within the control's, 23.0 µs at its lowest over the runs after (titan-inproc-p99)"
        metric: titan-inproc-p99
        at-most: 23.0
      - kind: performance
        text: "On X21's writes and mixes legs, no index commit or merge poll past 100 µs of its own cpu, or past the control's longest over an arm's rounds where that is longer, on every arm of both hosts; held on seven arms, missed on europa's insert256 by 12 µs, recorded with the user and item 434 filed (step-over-control)"
        metric: step-over-control
        at-most: 0
      - kind: performance
        text: "The index's part of a job's cpu a write at depth 256 within the third run's and 10%: 414 ns on europa (index-job-cpu); missed by 8 ns, recorded with the user"
        metric: index-job-cpu
        at-most: 414
      - kind: performance
        text: "And 640 ns on titan (titan-index-job-cpu); missed by 11 ns, recorded with the user"
        metric: titan-index-job-cpu
        at-most: 640
    performance:
      labels: [Before O196, O196]
      note: "In process: F162's timing, every commit and merge poll's own cpu, at the commit before O196 and at O196's, three runs on europa and six on titan in ABBA order, medians over the runs with their ranges. On the lab: X21's writes and mixes legs, the third run of M27's first step against O196's fourth, both with the allocator's lab settings, medians over the rounds; a step clause figure is the index's longest poll over an arm's rounds less 100 µs or the control's longest, whichever is longer. The record is [M27's first step on the lab](../m27-index-lab.md#o196-on-the-lab)."
      metrics:
        - name: "europa in process, a poll's median, µs"
          key: inproc-median
          unit: µs
          better: lower
          before: [21.1, 21.1, 21.2]
          after: [19.4, 19.3, 19.6]
        - name: "titan in process, a poll's median, µs"
          key: titan-inproc-median
          unit: µs
          better: lower
          before: [22.1, 22.0, 22.2]
          after: [18.7, 18.6, 18.8]
        - name: "europa in process, a poll's 99th percentile, µs"
          key: inproc-p99
          unit: µs
          better: lower
          before: [23.2, 23.2, 23.6]
          after: [20.9, 20.8, 21.0]
        - name: "titan in process, a poll's 99th percentile, µs"
          key: titan-inproc-p99
          unit: µs
          better: lower
          before: [26.9, 26.6, 27.2]
          after: [21.5, 21.3, 21.6]
        - name: "europa insert256, the index's longest poll less the floor, µs"
          key: step-over-control
          unit: µs
          better: lower
          before: -11
          after: 12
        - name: "europa insert100, the index's longest poll less the floor, µs"
          key: insert100-step-over-control
          unit: µs
          better: lower
          before: 10
          after: -5
        - name: "titan insert256, the longest commit poll a round, µs"
          key: titan-longest-commit-poll
          unit: µs
          better: lower
          before: [91, 77, 115]
          after: [78, 62, 98]
        - name: "europa insert256, index polls past 100 µs a second of their own cpu"
          key: polls-past-a-cpu-second
          better: lower
          before: 3.54
          after: 2.30
        - name: "europa, the index's part of a job's cpu a write at depth 256, ns"
          key: index-job-cpu
          unit: ns
          better: lower
          before: 376
          after: 422
        - name: "titan, the index's part of a job's cpu a write at depth 256, ns"
          key: titan-index-job-cpu
          unit: ns
          better: lower
          before: 582
          after: 651
  - id: "I434"
    title: "Item 434: an order index's polls meet stalls of about 100 µs inside a walk of entries"
    status: done
    needs: ["O196"]
    docs: ["../../../appendix/resolved/memory-wide-stalls.md"]
    description:
      why: "On europa's lab the index's polls still passed 100 µs 22 times at 256 in flight, each a stall of about 100 µs inside a few µs of entries, seven times as often a cpu-second as a control task's."
      what: "Traced: europa's memory system stalls memory-wide under X21's load, on both CCDs at once, and the index meets that less often than code reading memory; no code changed, and M27's exit judges the step clause against a memory control too."
    acceptance:
      - kind: performance
        text: "In the trace rounds of europa's insert256, at least 80% of the index's polls past 100 µs have their stall's window named, by a kernel event covering most of it or by a pin that removes it; neither did, and memory probes on both CCDs named them: all 54 in the probes and pin rounds came as both stalled, no interrupt or SMI covering any (named-share)"
        status: met
      - kind: performance
        text: "On europa's insert256, the index's longest poll within 100 µs or the longer of the two controls' longest stretches over its rounds, an ALU control's and a memory control's; judged on the trace leg's ten rounds, the closing rerun of the writes leg skipped by the user's call (step-over-floor)"
        metric: step-over-floor
        at-most: 0
      - kind: performance
        text: "At insert256, the index's polls past 100 µs a second of their own cpu at most twice the memory control's stretches past 100 µs a second of its own (index-past-ratio)"
        metric: index-past-ratio
        at-most: 2
      - perf: "A fix in the index leaves F162's timing as O196 left it: no code of the index changed, so it stands (inproc-median)"
        status: met
    performance:
      labels: [O196's run, Item 434's trace]
      note: "Europa's insert256 with the index on, under the allocator's lab settings: O196's run of eight rounds (2026-11-21) against item 434's trace leg of ten (2026-11-22), the same index with a memory control added beside the ALU one; nothing in Shoal changed between them. A floor is 100 µs or the longest control stretch over the same rounds, the ALU control's alone in O196's run and the longer of both in the trace's. The record is [M27's first step on the lab](../m27-index-lab.md#item-434-traced)."
      metrics:
        - name: "the index's longest poll less its floor, µs"
          key: step-over-floor
          unit: µs
          better: lower
          before: 12
          after: -22
        - name: "the index's polls past 100 µs a second of their own cpu"
          key: index-past-rate
          better: lower
          before: 2.30
          after: 1.40
        - name: "the ALU control's stretches past 100 µs a second of its own cpu"
          key: alu-past-rate
          better: lower
          before: 0.33
          after: 0.26
        - name: "the index's rate of polls past 100 µs against its judging control's, the ALU control's before and the memory control's after"
          key: index-past-ratio
          better: lower
          before: 7.0
          after: 0.27
  - id: "M27"
    title: "M27 Ordered scans by declared order"
    status: in-progress
    needs: ["m27steps"]
    docs: ["../milestones.md#m27-ordered-scans-by-declared-order"]
  - id: "X22"
    title: "X22 The ordered listing, two ways"
    needs: ["M27"]
    docs: ["../spikes.md#x22-the-ordered-listing-two-ways"]
  - id: "M28"
    title: "M28 The ordered listing"
    needs: ["M26", "X22"]
    docs: ["../milestones.md#m28-the-ordered-listing"]
---
# The scans plan

Every piece of work in the [scans plan](../overview.md), from the contract to the ordered listing, as one graph. [What's left to do](../whats-left-todo.md) draws its parts, and [the whole plan, full width](../whole-plan.md) draws all of it.
