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
    status: in-progress
    needs: ["x21steps"]
    docs: ["../spikes.md#x21-declared-order-priced"]
  - id: "Q40"
    title: "Q40 How a declared order is kept"
    needs: ["X21"]
    docs: ["../contract.md#questions-to-answer"]
    description:
      why: "M27 cannot build an ordered scan until it is decided how a declared order is kept: W8 prefers an index in each tablet, maintained at apply, which nothing has priced."
      what: "Once settled with the user on X21's record, M27 knows how its index is kept, whether covering is the default, and what spread a declaration needs."
  - id: "M27"
    title: "M27 Ordered scans by declared order"
    needs: ["Q40"]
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
