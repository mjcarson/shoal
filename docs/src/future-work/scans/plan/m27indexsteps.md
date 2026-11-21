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
    status: done
    docs: ["../whats-left-todo.md#m27s-first-step"]
    description:
      why: "A judgment is worth nothing unless what it expects of the redesign is written before anything is measured."
      what: "Numbered predictions for each of rule 1's clauses and for the index's own figures are committed before any lab run, beside X21's rules."
    acceptance:
      - feature: "`shoal-spike-scan/results/m27-index/predictions.md` is committed before the first lab run"
        status: met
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
    status: done
    needs: ["m27-index-rules", "F162"]
    docs: ["../m27-index-lab.md", "../whats-left-todo.md#m27s-first-step"]
    description:
      why: "The redesign is worth nothing to M27 until W12's declared-order line is judged again where X21 judged it, beside the same table placed by its whole key."
      what: "A lab branch never merged ran X21's four legs on europa and titan against the product's index three times. In the last, with the allocator's lab settings, rule 1 held on the index's part, but for one arm's steps by 10 µs (O196)."
    acceptance:
      - kind: performance
        text: "The insert and get p99 at depth 32 within max(1.10 × off, off + 0.1 ms), the index's part, on every arm of both hosts; europa's insert100 the closest, its bound 2,439 µs (insert100-p99)"
        metric: insert100-p99
        at-most: 2439
      - kind: performance
        text: "Inserts a second at depth 256 within 10% of off's, the index's part, on both hosts; europa's bound 111,733 (insert256-rate)"
        metric: insert256-rate
        at-least: 111733
      - kind: performance
        text: "No poll of the index's commits or merges past 100 µs of its own cpu, or past the control's longest stretch over an arm's rounds where that is longer; missed on europa's insert100 alone, against the control's 104 µs, recorded with the user and O196 filed (index-polls-past)"
        metric: index-polls-past
        at-most: 104
      - integration: "The pages leg's check passes on both hosts: 50 sensors' ranges in order, their covers, and deleted days gone"
        status: met
    performance:
      labels: [Spike, Redesigned]
      note: "X21's spike against F162 on the lab branch's third run, the indexed side's medians over the rounds in process with their ranges, on europa unless named. The spike ran under the allocator's defaults and the third run with its collection at its ceiling and its purge off on every side; under the defaults, in the first run, a commit's longest poll was 26 to 112 µs on europa and 37 to 89 on titan. The step clause's figure is the longest poll over an arm's rounds. The record is [M27's first step on the lab](../m27-index-lab.md)."
      metrics:
        - name: "insert100, insert p99 at depth 32, µs"
          key: insert100-p99
          unit: µs
          better: lower
          before: [2361, 2292, 2468]
          after: [2348, 2218, 2415]
        - name: "insert256, inserts a second at depth 256"
          key: insert256-rate
          better: higher
          before: [109733, 104959, 110629]
          after: [117669, 110666, 122025]
        - name: "insert100, the index's longest poll over its rounds, µs"
          key: index-polls-past
          unit: µs
          better: lower
          before: 586
          after: 114
        - name: "insert256, the longest commit poll a round, µs"
          key: longest-commit-poll
          unit: µs
          better: lower
          before: [1460, 1347, 1709]
          after: [111, 106, 114]
        - name: "titan insert256, the longest commit poll a round, µs"
          key: titan-longest-commit-poll
          unit: µs
          better: lower
          before: [540, 368, 754]
          after: [91, 77, 115]
        - name: "insert256, commit polls past 100 µs a round"
          key: commit-polls-past
          better: lower
          before: [442, 356, 581]
          after: [5, 1, 6]
        - name: "insert256, rewrites an entry"
          key: rewrites
          better: lower
          before: [6.17, 5.75, 6.68]
          after: [2.24, 1.76, 2.33]
        - name: "insert256, job cpu ns a write"
          key: job-cpu
          unit: ns
          better: lower
          before: [3601, 3520, 3774]
          after: [2518, 2404, 2745]
---
# M27's first step, its steps

[M27](../milestones.md#m27-ordered-scans-by-declared-order)'s first step, taken up on 2026-11-20 with its plan
approved the same day: its predictions written first, the order index's storage built in the engine to the
product's rules, and a lab branch never merged that runs X21's four legs in process against it.
[What's left to do](../whats-left-todo.md#m27s-first-step) says what each is and what was decided with it.
