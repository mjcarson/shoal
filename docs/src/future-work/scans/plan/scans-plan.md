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
    description:
      why: "No capture could hold the foreground's tail beside a scan, and nothing checked a scan's history against the contract, so no later gate's exit could be judged."
      what: "The fixture's scan oracle holds a scan to P20 to P22 group by group, its `SCAN` verb drives pages at each group's floor, and the scans' acceptance tables join the book's check."
  - id: "M23"
    title: "M23 The walk rebuilt for load"
    status: done
    needs: ["m23-clauses"]
    helps: ["F131", "I241"]
    docs: ["../milestones.md#m23-the-walk-rebuilt-for-load"]
    description:
      why: "A scan on F87's walk read archived partitions one at a time, a few percent of what its devices give, and held a resident table's loop for milliseconds beside the foreground."
      what: "Delivered as F123 to F130: a page planned on the loop, its archives read in runs paced in device time, its encodes and folds in steps, and the object store's drivers on it."
  - id: "Q35"
    title: "Q35 What a scan's answer carries"
    status: done
    docs: ["../contract.md#q35-what-a-scans-answer-carries-2026-11-06"]
    description:
      why: "M24 could not build an answer until it was decided whether a scan carries rows encoded on the shard or the walk's partitions for a client to decode."
      what: "Rows encoded on the shard by default; an unfiltered, unprojected scan may ask for partitions under `PARTITION_LAYOUT`; a page's rows are handed on only once its whole answer validates."
  - id: "Q36"
    title: "Q36 The cursor and the frames"
    status: done
    docs: ["../contract.md#q36-the-cursor-and-the-frames-2026-11-06"]
    description:
      why: "M24's frames could not be laid out until it was decided what a cursor holds, how floors are kept, and the bytes of a page's request, its answer and the resume token."
      what: "A page's progress is one key, a cursor a key with a sort-key position reserved, floors kept a group as answers name them, fixed frame heads, and a resume token checked, never signed."
  - id: "F132"
    title: "F132 Whole partitions in answers"
    status: done
    docs: ["../../../features/whole-partitions-in-answers.md"]
    description:
      why: "A client could not read a scan's partitions: their types were the engine's alone, which no client links, and no version covered their layout."
      what: "One archived definition in `shoal-proto` that the engine's partitions archive as, versioned by `PARTITION_LAYOUT`, with a chunk head, the shard's writer and the client's reader, for M24 to carry."
  - id: "X19"
    title: "X19 The edges"
    status: done
    needs: ["X17", "X17b"]
    docs: ["../the-edges.md"]
    description:
      why: "M24 and M26 could not set their bounds, nor M24 decide to split a large sorted partition across pages, until a scan's cost at its edges was measured."
      what: "Decided with the user: a large sorted partition is split across pages from bounded records, no row is refused for size, and a listing's fields are kept apart before M26."
  - id: "F133"
    title: "F133 Large sorted partitions as bounded records"
    status: done
    needs: ["X19"]
    docs: ["../../../features/bounded-records.md"]
    description:
      why: "A sorted partition was one archived record however large, so a page verified and folded it in one call on its shard's thread, and a split would re-read it every page."
      what: "A merge writes a sorted partition past 1 MiB as a base and pieces of at most 1 MiB; a page folds a record a step, and a get reads the pieces in place."
  - id: "I373"
    title: "Item 373: a page holds its shard through a whole record's verify"
    status: done
    needs: ["F133"]
    docs: ["../../../appendix/resolved/whole-record-holds.md"]
    description:
      why: "A page verified and folded a large sorted partition's whole record in one call on its shard's thread, holding it milliseconds where W7 allows a scan 100 µs, and no figure counted it."
      what: "A page works on one bounded record at a time, each verified apart and folded in a step, so no call it makes on its shard's thread holds more than one."
  - id: "O162"
    title: "O162 A walked record handed out from its read buffer"
    status: done
    needs: ["X19"]
    docs: ["../../../appendix/optimizations.md#o162-a-walked-archived-partition-is-copied-while-its-runs-buffer-holds-it"]
    description:
      why: "A page copied each walked archived partition while its read's buffer still held it, drawing twice its bytes from the scan budget and refusing one past half the budget."
      what: "Applied as F134: every walk reads into heap buffers its page carries across threads, and a record whose every row is live is handed out where its read put it."
  - id: "F135"
    title: "F135 A scan budget of at least the largest row"
    status: done
    needs: ["X19"]
    docs: ["../../../features/scan-budget-floor.md"]
    description:
      why: "Nothing held the scan budget to the largest row a node admits, and a draw had no turn, so a large row could be refused for size or wait behind pages taking less."
      what: "A node's scan budget is never less than its request body bound and a row's slack of 64 KiB, and the budget serves its waiting draws in the order they came."
  - id: "M24"
    title: "M24 Scans on one node"
    status: done
    needs: ["m24steps"]
    docs: ["../milestones.md#m24-scans-on-one-node"]
    description:
      why: "A client could not scan a table: a tablet's rows reached a client only through the admin walk, as JSON for the lab."
      what: "A client scans a standalone node, typed or by SHQL's `SCAN`, under the `scan` grant: resumable from a token, a large sorted partition split across pages, answers paced to a link's share."
  - id: "X38"
    title: "X38 Which copies a scan reads, two ways"
    status: done
    needs: ["M24"]
    docs: ["../copies-two-ways.md"]
    description:
      why: "Q38 left which of a tablet's voter copies a scan prefers to measurement, by the user's decision: followers then leaders, or every voter alike."
      what: "Followers then leaders: both read as fast and cost the cell the same, so the rule gave followers the tie. Both are fast because they deal tablets out and take from other lanes."
  - id: "Q38"
    title: "Q38 Which copies a scan reads, and its levels"
    status: done
    needs: ["X38"]
    docs: ["../contract.md#q38-which-copies-a-scan-reads-and-its-levels-2026-11-14"]
    description:
      why: "M25 could not be built until it was decided which of a tablet's copies a scan may read, and how a scan at `One` and at `Quorum` is served across its groups."
      what: "Voter copies alone, held at both ends; a level resolved once at a scan's start; a floor waited for at most 250 ms; one barrier a group at `Quorum`; followers then leaders, by X38."
  - id: "Q39"
    title: "Q39 all includes scan, decided with the user"
    status: done
    docs: ["../contract.md#questions-to-answer"]
    description:
      why: "M24 read `scan` from a standalone node's file and had to say whether a grant of `all` reaches a scan: one answer widens old grants, the other makes `all` mean less than everything."
      what: "`all` includes `scan`, so it means read, write and scan; a cluster's grants committed before keep what they named, and `read` still never implies `scan`."
  - id: "M25"
    title: "M25 Scans across a cluster"
    status: done
    needs: ["m25steps"]
    docs: ["../milestones.md#m25-scans-across-a-cluster"]
    description:
      why: "A client could scan one node only; across a cluster a scan has to choose copies, keep a floor a group and ride out kills, moves and restarts without handing a row out twice."
      what: "A client routing by topology scans a cluster past wire 18: each page reads a voter's copy at or past its group's floor, and a scan resumes from its token."
  - id: "M26"
    title: "M26 Listing a bucket's objects"
    status: done
    needs: ["m26steps"]
    docs: ["../milestones.md#m26-listing-a-buckets-objects"]
    description:
      why: "A bucket's paths are scattered over 4096 tablets by their hashes and nothing enumerates them, so no client can list a bucket's objects."
      what: "Once delivered, `client.bucket::<M>().list()` lists every live object of a bucket, unordered, with its stat fields and none of its bytes, under the bucket's `scan` grant, in `shoalctl` and the bench too."
  - id: "X21"
    title: "X21 Declared order, priced"
    status: done
    needs: ["x21steps"]
    docs: ["../declared-order-priced.md", "../spikes.md#x21-declared-order-priced"]
    description:
      why: "M27 waits on Q40: an index in each tablet is preferred for a declared order, but its cost to a write, to an ordered page and under skewed placement values is unmeasured."
      what: "Once run, Q40 rests on measured prices: an order index's cost to an insert's and a get's p99, ordered pages a second, and how skewed placement values fall over tablets."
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
    description:
      why: "A scan's order across tablets is unspecified, so nothing reads a range of keys, keys in order, or every partition under a prefix of a key of several fields."
      what: "Once delivered, a schema declares an order with `place`, `order`, `cover` and a `spread`, each tablet keeps an order index at apply and compaction, and ordered scans hand its partitions out in order."
  - id: "X22"
    title: "X22 The ordered listing, two ways"
    needs: ["M27"]
    docs: ["../spikes.md#x22-the-ordered-listing-two-ways"]
    description:
      why: "M28 waits on Q41: an ordered `ObjectMeta` on W8's index for new buckets, or Q32's pending-then-complete index beside today's layout, and neither's cost to a put or its behaviour under faults is known."
      what: "Once run, both ways are built as spikes on the lab, their put, delete and listing figures taken and their orphans after crashes counted, and Q41 says which M28 builds."
  - id: "M28"
    title: "M28 The ordered listing"
    needs: ["M26", "X22"]
    docs: ["../milestones.md#m28-the-ordered-listing"]
    description:
      why: "The first listing is unordered, so a bucket cannot be listed as S3 lists one: in path order, with a prefix, a delimiter and a continuation."
      what: "Once delivered, a bucket lists in the byte order of its paths, with a prefix, a delimiter's common prefixes and a continuation, on the layout X22 chose."
---
# The scans plan

Every piece of work in the [scans plan](../overview.md), from the contract to the ordered listing, as one graph. [What's left to do](../whats-left-todo.md) draws its parts, and [the whole plan, full width](../whole-plan.md) draws all of it.
