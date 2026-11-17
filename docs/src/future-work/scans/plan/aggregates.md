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
    needs: ["f156-cluster", "f156-bench"]
    docs: ["../../../features/shard-aggregates.md"]
    acceptance:
      - unit: "An aggregate page and its answer round trip, and a malformed term or partial is refused before anything is sized for it"
      - unit: "A hostile node's partial is refused: a count past its page's rows, a value with no rows, a sum past its rows' largest"
      - unit: "A field marked to aggregate moves no fingerprint, and one whose type is not a number does not compile"
      - integration: "A count equals a rows scan's rows over resident, archived and overlaid partitions and across a sorted partition split over pages"
      - integration: "Sum, min, max and avg equal the client's own over every row, filtered and not, with options and NaN"
      - integration: "Every refusal is named: a projection, a limit, a field the table does not aggregate, too many terms, a connection not granted them"
      - integration: "A count and a sum across a cluster count every row once, a copy killed under a page"
      - integration: "A cluster grants aggregates only once wire 20 is activated"
      - performance: "A count of a table takes no longer than a rows scan of it, and answers about a hundred bytes a page (count-vs-rows)"
  - id: "f156-lab"
    title: "F156 on the lab: a count of Big beside the cell"
    needs: ["F156"]
    docs: ["../../../features/shard-aggregates.md#on-the-lab"]
    acceptance:
      - performance: "The cell's inserts and reads beside a count of Big within their ranges beside a rows scan of it"
      - performance: "A count of Big alone takes no longer than a rows scan of it through client pages"
---
# Aggregates pushed to the shards

A count, a sum, a least and a greatest of a table's rows, each page of a scan answering its part of them as a partial
the client folds, as ScyllaDB's parallelized aggregation does ([W3](../prior-art.md#scylladb)). The steps are drawn in
the order they are built; [What's left to do](../whats-left-todo.md#aggregates-pushed-to-the-shards) says what each
one is and what was decided with the user.
