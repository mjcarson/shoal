---
id: "aggregates"
title: "Aggregates pushed to the shards"
group: "after25"
docs: ["../../../features/shard-aggregates.md", "../milestones.md#beside-the-gates"]
nodes:
  - id: "f156-wire"
    title: "A page answered as a partial, on the wire, and wire 20"
    status: done
    docs: ["../../../features/shard-aggregates.md#on-the-wire"]
    description:
      why: "A scan's page could ask only for rows or partitions, and a node of an older build ends a connection on any page it cannot read."
      what: "A page names an aggregate's terms in a section of its own and its answer carries the partial in its frame, no body; a cluster grants them once wire 20 is activated."
  - id: "f156-fields"
    title: "Fields that aggregate, named by their position"
    status: done
    docs: ["../../../features/shard-aggregates.md#which-fields"]
    description:
      why: "A term must name its field in a way both peers read alike, and a field that is not a number must never be one a term can name."
      what: "A numeric field opts in with `#[shoal(aggregate)]`, named in its row's `{Row}Aggregate` by its position, which the fingerprint already pins, so marking one moves no fingerprint; any other type fails to compile."
  - id: "I429"
    title: "Item 429: a walk stopped at its own bound ends its page"
    status: done
    docs: ["../../../appendix/resolved/sub-walks-to-the-pages-bound.md"]
    description:
      why: "A walk that stopped at its own bound ended its page, so a filtered page read about a megabyte of its 4 MiB of work and an aggregate's would end at every walk."
      what: "A page walks a tablet again from where its last walk stopped until one of its own bounds is met, and a later walk's refusal ends it at the last key it covered."
  - id: "I430"
    title: "Item 430: an empty answer gave its place back unwritten"
    status: done
    docs: ["../../../appendix/resolved/empty-answers-hold-their-place.md"]
    description:
      why: "An answer with no body gave its connection's place back before its frame was written, so a client that read nothing could have filtered or aggregate pages answered and queued without bound."
      what: "An answer of no bytes keeps its holds in its range until its frame is written or dropped, so it counts among the eight pages a connection may owe."
  - id: "f156-page"
    title: "A shard folds a page's rows into its partial"
    status: done
    needs: ["f156-wire", "f156-fields", "I429", "I430"]
    docs: ["../../../features/shard-aggregates.md#on-the-shard"]
    description:
      why: "With the frames and the fields in place, nothing on a shard yet turned a page's rows into a count and its terms."
      what: "An aggregate's page reads as a page in rows does and folds each row its filter keeps into every term, a count alone taking each partition's live rows from its walk."
  - id: "f156-client"
    title: "The client folds the pages it accepts"
    status: done
    needs: ["f156-page"]
    docs: ["../../../features/shard-aggregates.md#in-the-client"]
    description:
      why: "A page's partial is only its part of the total, and one folded twice, from a page the scan dropped, or past what its page could hold, miscounts it."
      what: "`client.aggregate(..)` holds each partial to its page's terms and field kinds and folds it once, where a scan of rows hands a page out, so a checkpoint covers exactly what was folded."
  - id: "f156-cluster"
    title: "Aggregates across a cluster, every row once"
    status: done
    needs: ["f156-client"]
    docs: ["../../../features/shard-aggregates.md#in-the-client"]
    description:
      why: "On a cluster a page may be dropped below its floor, refused, asked again or lose its copy under it, and a total must still count every tablet once."
      what: "An aggregate rides M25's scan driver unchanged, its lanes, floors, barriers and refusals a scan's, and counts every row once across a cluster, a copy killed under a page included."
  - id: "f156-shql"
    title: "SHQL's aggregates, shoalctl and the example"
    status: done
    needs: ["f156-client"]
    docs: ["../../../features/shard-aggregates.md#shql-shoalctl-and-the-bench"]
    description:
      why: "A total could be asked only in Rust's typed API: SHQL and shoalctl had no aggregate, and the TMDB example could count a table only by reading its rows."
      what: "SHQL's `SCAN COUNT(*), SUM(f) ... FROM` asks an aggregate, shoalctl draws its total as one row, and the TMDB example counts and averages its movies by one, typed and as text."
  - id: "f156-bench"
    title: "The bench counts a table through client pages"
    status: done
    needs: ["f156-shql"]
    docs: ["../../../features/shard-aggregates.md#shql-shoalctl-and-the-bench"]
    description:
      why: "The bench could drive a scan of a table's rows but not a count of it, so the lab had no way to set an aggregate against a rows scan."
      what: "`shoaladm bench --scan-path count` has a scan arm or the scan event count a table through client pages, recorded as a scan of rows is, each page's rows the rows it counted."
  - id: "F156"
    title: "F156 Aggregates pushed to the shards"
    status: done
    needs: ["f156-cluster", "f156-bench"]
    docs: ["../../../features/shard-aggregates.md"]
    description:
      why: "A count or a sum of a table drained every row to the client, each crossing its link and decoded there to be counted."
      what: "Each page of a scan answers a partial in its own frame, a count and up to sixteen sums, leasts and greatests, and the client folds each page it accepts once."
    acceptance:
      - unit: { text: "An aggregate page and its answer round trip, and a malformed term or partial is refused before anything is sized for it", test: "shoal-proto/src/shared/protocol/scan/frame_tests.rs::an_aggregates_frame_that_cannot_be_right_is_refused", status: met }
      - unit: { text: "A hostile node's partial is refused: a count past its page's rows, a value with no rows, a sum past its rows' largest", test: "shoal-proto/src/shared/aggregates/tests.rs::a_hostile_answer_is_refused_before_it_is_folded", status: met }
      - unit: { text: "A field marked to aggregate moves no fingerprint, and one whose type is not a number does not compile", test: "shoal/tests/fingerprint.rs::marking_a_field_to_aggregate_moves_no_fingerprint", status: met }
      - integration: { text: "A count equals a rows scan's rows over resident, archived and overlaid partitions and across a sorted partition split over pages", test: "shoal/tests/scan_aggregates.rs::a_count_and_its_terms_are_every_row_resident_archived_and_overlaid", status: met }
      - integration: { text: "Sum, min, max and avg equal the client's own over every row, filtered and not, with options and NaN", test: "shoal/tests/scan_aggregates.rs::a_nan_makes_a_sum_nan_and_is_skipped_by_a_least_and_a_greatest", status: met }
      - integration: { text: "Every refusal is named: a projection, a limit, a field the table does not aggregate, too many terms, a connection not granted them", test: "shoal/tests/scan_frames.rs::an_aggregate_page_that_cannot_be_folded_is_refused_by_name", status: met }
      - integration: { text: "A count and a sum across a cluster count every row once, a copy killed under a page", test: "shoal/tests/cluster_fixture.rs::an_aggregate_survives_a_copy_killed_under_a_page", status: met }
      - integration: { text: "A cluster grants aggregates only once wire 20 is activated", test: "shoal/tests/cluster_fixture.rs::aggregates_are_answered_only_once_their_wire_version_is_activated", status: met }
      - kind: performance
        text: "A count of a table takes no longer than a rows scan of it, and answers no body (count-seconds-resident, count-seconds-archived)"
        metric: count-seconds-resident
        at-most: 0.174
    performance:
      labels: [Rows handed out, Count]
      note: "200,000 sales of about 365 bytes on two shards, in process on europa's Optane XFS, every scan setting its default, the median of three runs (`what_an_aggregate_costs_beside_a_scan_of_rows`, 2026-11-17). The count's pages carry no body: 19 against 202 pages and 73 MB of answers."
      metrics:
        - name: a resident table, seconds
          key: count-seconds-resident
          unit: s
          better: lower
          before: 0.174
          after: 0.120
        - name: an archived table, seconds
          key: count-seconds-archived
          unit: s
          better: lower
          before: 2.771
          after: 2.652
  - id: "f156-lab"
    title: "F156 on the lab: a count of Big beside the cell"
    status: done
    needs: ["F156"]
    docs: ["../../../features/shard-aggregates.md#on-the-lab"]
    description:
      why: "In process a resident count beat a rows scan, but what a count of archived rows gains on the lab's cluster, and what it costs the cell beside it, was unknown."
      what: "A count of Big ran at 1.53 times a rows scan's rate from a quarter of the pages, every row counted once, and the cell beside it kept its budget."
      details: "Both sides were held by the 970 EVOs' share of device time, so a count of Keyword's small records gained nothing. The run filed O187: europa answered fewer of a scan's pages through client pages than X38's walk had it answer."
    acceptance:
      - feature: { text: "Every whole scan of Big beside the cell counts, or hands out, its 3,000,000 rows in every round (prediction 1)", status: met }
      - performance: { text: "The cell's inserts and reads beside a count of Big within their ranges beside a rows scan of it (prediction 5)", status: met }
      - kind: performance
        text: "A count of Big alone takes no longer than a rows scan of it through client pages"
        metric: big-alone-partitions
        at-least: 61456
    performance:
      labels: [Rows through client pages, Count through client pages]
      note: "Big's capture on M23's harness and side cluster `m23`, every row from its archives after a restart, one worktree at e8db6c68, eight side-rounds ABBA twice: medians and ranges of four rounds a side (2026-11-17). Both sides were held by the 970 EVOs' share of device time; the predictions and how each was held or missed are on the feature page."
      metrics:
        - name: Big alone, partitions a second
          key: big-alone-partitions
          unit: partitions/s
          better: higher
          before: [61456, 61300, 61560]
          after: [94128, 93609, 94395]
        - name: the whole scan of Big beside the cell
          key: big-whole-scan-beside-cell
          unit: s
          better: lower
          before: [98.25, 82.1, 106.9]
          after: [72.05, 63.4, 72.4]
        - name: every node's cpu ms a 1,000 partitions, Big alone
          key: big-alone-node-cpu
          unit: ms
          better: lower
          before: [92.19, 91.73, 92.42]
          after: [58.11, 57.96, 58.65]
        - name: Keyword alone, partitions a second
          key: keyword-alone-partitions
          unit: partitions/s
          better: higher
          before: [91681, 81580, 92821]
          after: [93496, 89460, 93832]
        - name: the cell's read p99 beside the scan
          key: cell-read-p99-beside-scan
          unit: ms
          better: lower
          before: [4.138, 3.279, 4.575]
          after: [3.522, 3.235, 3.799]
        - name: the cell's insert p99 beside the scan
          key: cell-insert-p99-beside-scan
          unit: ms
          better: lower
          before: [34.86, 32.45, 36.0]
          after: [33.14, 32.24, 34.66]
        - name: the cell's inserts a second beside the scan
          key: cell-inserts-beside-scan
          unit: inserts/s
          better: higher
          before: [1640, 1610, 1701]
          after: [1695, 1647, 1720]
---
# Aggregates pushed to the shards

A count, a sum, a least and a greatest of a table's rows, each page of a scan answering its part of them as a partial
the client folds, as ScyllaDB's parallelized aggregation does ([W3](../prior-art.md#scylladb)). The steps are drawn in
the order they are built; [What's left to do](../whats-left-todo.md#aggregates-pushed-to-the-shards) says what each
one is and what was decided with the user.
