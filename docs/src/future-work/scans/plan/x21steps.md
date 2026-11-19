---
id: "x21steps"
title: "X21's steps"
group: "scans-plan"
needs: ["M25"]
docs: ["../whats-left-todo.md#declared-order-priced", "../spikes.md#x21-declared-order-priced"]
nodes:
  - id: "x21-rules"
    title: "X21's rules and predictions, written first"
    status: done
    docs: ["../whats-left-todo.md#declared-order-priced"]
    description:
      why: "A spike's verdict is worth nothing unless what would change the design is fixed before anything is measured."
      what: "Three rules (writes, pages, skew) and numbered predictions are committed before any run, the writes rule with a saturation clause the user added."
  - id: "x21-sim"
    title: "X21 Placement values over tablets, simulated"
    status: done
    needs: ["x21-rules"]
    docs: ["../whats-left-todo.md#declared-order-priced"]
    description:
      why: "Nothing says how unevenly skewed placement values load a declared-order table's groups, nor how large a spread evens them out on the lab and on larger clusters."
      what: "A pure, seeded simulation prints every group's, leader's and member's share under uniform and Zipf values, spread 1 to 4,096, the same on every host."
  - id: "x21-build"
    title: "X21 An order index in one table, a spike build"
    status: done
    needs: ["x21-rules"]
    docs: ["../whats-left-todo.md#declared-order-priced"]
    description:
      why: "W8's order index exists only on paper, so its cost to an apply, to a compaction and to an ordered page cannot be measured."
      what: "On a branch never merged: the derive's place, order and cover, an index kept at apply and committed by generation with each compaction job, and ordered pages read two ways."
  - id: "x21-inproc"
    title: "X21's legs in process, europa and titan"
    status: done
    needs: ["x21-build"]
    docs: ["../whats-left-todo.md#declared-order-priced"]
    description:
      why: "An index's cost to a shard's apply, its compactions and its pages has to be read apart from replication's round trips, on an SSD and on a disk."
      what: "A cluster of one in process on each host prices an entry's cpu, a job's commit, writes at depth 32 and 256, and ordered pages covering and not."
  - id: "x21-cluster"
    title: "X21's leg on a side cluster"
    status: done
    needs: ["x21-build"]
    docs: ["../whats-left-todo.md#declared-order-priced"]
    description:
      why: "The user asked for an insert's and a get's p99 through replication, with the index on and off, beside the in-process prices."
      what: "A side cluster of the lab's three hosts runs the bench's inserts, gets and mixture on both tables, the index switched by a unit drop-in, ABBA."
---
# X21's steps

[X21](../spikes.md#x21-declared-order-priced) priced, taken up on 2026-11-19 with its plan approved the same day:
its rules and predictions written first, a pure simulation of placement values over tablets, a spike build of an
order index on a branch never merged, its legs in process on europa and titan and on a side cluster.
[What's left to do](../whats-left-todo.md#declared-order-priced) says what each is and what was decided with it.
