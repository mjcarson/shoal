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
    needs: ["F162"]
    docs: ["../../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it"]
    description:
      why: "M27's first step missed its step clause on one arm by 10 µs: the index's polls run past its 20 µs step, so a stall of the host's that makes 60 µs of a 20 µs control makes over 100 of them."
      what: "A commit's and a merge's every poll holds near its 20 µs budget, where its time past it goes found and cut, before the rest of M27 wires the index and its exit judges the clause on a node."
  - id: "M27"
    title: "M27 Ordered scans by declared order"
    needs: ["m27-index", "O196"]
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
