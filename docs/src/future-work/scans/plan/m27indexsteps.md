---
id: "m27indexsteps"
title: "M27's first step, its steps"
group: "scans-plan"
needs: ["Q40"]
docs: ["../whats-left-todo.md#m27s-first-step", "../milestones.md#m27-ordered-scans-by-declared-order"]
description:
  why: "X21's spike of W8's order index missed W12's declared-order line, so M27 cannot build on it until an index that holds the line is built and judged."
  what: "The index's storage built to the product's rules and judged again on X21's four legs in process, on europa and titan, before the rest of M27."
nodes:
  - id: "m27-index-rules"
    title: "M27's first step: its predictions, written first"
    docs: ["../whats-left-todo.md#m27s-first-step"]
    description:
      why: "A judgment is worth nothing unless what it expects of the redesign is written before anything is measured."
      what: "Numbered predictions for each of rule 1's clauses and for the index's own figures are committed before any lab run, beside X21's rules."
    acceptance:
      - feature: "`shoal-spike-scan/results/m27-index/predictions.md` is committed before the first lab run"
  - id: "F162"
    title: "F162 The order index's storage"
    status: done
    docs: ["../../../features/order-index-storage.md"]
    description:
      why: "X21's index parsed sixteen pages into owned entries a poll, rewrote each entry 4.7 to 6.2 times in 40 s, and allocated twice a delta entry, holding shards past 100 µs."
      what: "An order index in the engine: delta maps by generation allocating nothing an inline entry, slotted pages walked in place, runs merged by tiering in steps of 20 µs, commits never skipped."
    acceptance:
      - unit: { text: "Random puts, removes, commits, merges and reopens agree with a model of the live state", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_range_is_its_live_entries_in_order_wherever_they_lie" }
        status: met
      - unit: { text: "A commit takes only its generations, in any order, never skips one under way, and a failed one leaves its entries readable for its retry", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_failed_commit_keeps_its_entries_for_its_retry" }
        status: met
      - unit: { text: "Every flipped byte of a page, a meta page or a trailer is refused, and random bytes never panic", test: "shoal-core/src/server/tables/storage/fs/order_index/page.rs::a_page_whose_checksum_passes_is_still_held_to_its_bounds" }
        status: met
      - unit: { text: "An inline entry's put allocates nothing beyond the tree's own nodes", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::an_inline_entry_allocates_nothing_beyond_its_trees_nodes" }
        status: met
      - unit: { text: "A merge and a commit yield at least once a page at a step of zero", test: "shoal-core/src/server/tables/storage/fs/order_index/tests.rs::a_commit_and_a_merge_give_the_shard_up_a_page_at_a_time" }
        status: met
      - unit: { text: "Equal commits rewrite an entry at most three times over 64 commits and hold at most three runs a level", test: "shoal-core/src/server/tables/storage/fs/order_index/merge.rs::many_commits_rewrite_an_entry_once_a_level" }
        status: met
  - id: "m27-index-lab"
    title: "M27's first step judged on X21's legs"
    needs: ["m27-index-rules", "F162"]
    docs: ["../whats-left-todo.md#m27s-first-step", "../declared-order-priced.md"]
    description:
      why: "The redesign is worth nothing to M27 until W12's declared-order line is judged again where X21 judged it, beside the same table placed by its whole key."
      what: "A lab branch never merged runs X21's writes, mixes, timed and pages legs in process on europa and titan against the product's index, and rule 1 is judged as written."
    acceptance:
      - perf: "The insert and get p99 at depth 32 within max(1.10 × Placed, Placed + 0.1 ms), the ranges overlapping (insert100-p99)"
      - perf: "Inserts a second at depth 256 within 10% of Placed's, the ranges overlapping (insert256-rate)"
      - perf: "No poll of the index's commits or merges past 100 µs of its own cpu in any round (index-polls-past)"
      - integration: "The pages leg's check passes on both hosts: 50 sensors' ranges in order, their covers, and deleted days gone"
---
# M27's first step, its steps

[M27](../milestones.md#m27-ordered-scans-by-declared-order)'s first step, taken up on 2026-11-20 with its plan
approved the same day: its predictions written first, the order index's storage built in the engine to the
product's rules, and a lab branch never merged that runs X21's four legs in process against it.
[What's left to do](../whats-left-todo.md#m27s-first-step) says what each is and what was decided with it.
