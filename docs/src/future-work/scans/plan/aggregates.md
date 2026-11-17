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
    description: "ScanPage and ScanAnswer carry an aggregate's terms and partials in their reserved bytes, a body of their own; a connection is granted them beside scans, a cluster's once wire 20 is activated."
  - id: "f156-fields"
    title: "Fields that aggregate, named by their position"
    status: done
    docs: ["../../../features/shard-aggregates.md#which-fields"]
    description: "`#[shoal(aggregate)]` on a numeric field, a `{Row}Aggregate` enum by declaration position, and no fingerprint moved."
  - id: "I429"
    title: "Item 429: a walk stopped at its own bound ends its page"
    status: done
    docs: ["../../../appendix/resolved/sub-walks-to-the-pages-bound.md"]
  - id: "I430"
    title: "Item 430: an empty answer gave its place back unwritten"
    status: done
    docs: ["../../../appendix/resolved/empty-answers-hold-their-place.md"]
  - id: "f156-page"
    title: "A shard folds a page's rows into its partial"
    status: done
    needs: ["f156-wire", "f156-fields", "I429", "I430"]
    docs: ["../../../features/shard-aggregates.md#on-the-shard"]
    description: "The page task reads as a rows page reads and folds each live row it keeps, its count from the walk's own rows when nothing else is asked."
  - id: "f156-client"
    title: "The client folds the pages it accepts"
    status: done
    needs: ["f156-page"]
    docs: ["../../../features/shard-aggregates.md#in-the-client"]
    description: "`client.aggregate(..)` yields one partial an accepted page, folded where a rows scan hands its page out, so the checkpoint covers exactly what was folded."
  - id: "f156-cluster"
    title: "Aggregates across a cluster, every row once"
    status: done
    needs: ["f156-client"]
    docs: ["../../../features/shard-aggregates.md#in-the-client"]
  - id: "f156-shql"
    title: "SHQL's aggregates, shoalctl and the example"
    status: done
    needs: ["f156-client"]
    docs: ["../../../features/shard-aggregates.md#shql-shoalctl-and-the-bench"]
  - id: "f156-bench"
    title: "The bench counts a table through client pages"
    status: done
    needs: ["f156-shql"]
    docs: ["../../../features/shard-aggregates.md#shql-shoalctl-and-the-bench"]
  - id: "F156"
    title: "F156 Aggregates pushed to the shards"
    status: done
    needs: ["f156-cluster", "f156-bench"]
    docs: ["../../../features/shard-aggregates.md"]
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
