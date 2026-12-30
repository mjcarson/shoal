# F182. A standalone node's figures

A standalone node answers the `Stats` read about itself, as a cluster of one. shoalctl's sidebar shows what each of its tables and
buckets holds, and its stats tab and `shoaladm stats` work on it as they do on a cluster.

## Context

[`Stats`](cluster-stats.md) is a cluster's read: each member's control thread derives its figures and the control leader holds them all. A
standalone node has no control thread, so it refused the read with every other admin request:

```text
this node is not a cluster member, so there is no cluster to administer
```

Its shards did count most of what the read answers. [F65](query-figures-home-tab.md) counts what a node's clients were answered on every
node, and each shard's archive maps keep the partitions and bytes of every tablet. Nothing put them together. The
[TODOs](../appendix/todos.md) had it under "A standalone node's figures", and shoalctl's `ctl-table-stats` found it again: on a standalone
node the sidebar had nothing to say of a table's size.

## What it does

```rust
// the same read a cluster's leader answers, of a node in no cluster
let kind = AdminKind::Stats { table: None };
let answer = client.admin(&AdminRequest { op: Uuid::new_v4(), expected_version: 0, kind }).await?;
```

- **One member is answered, and the frame is a leader's.** Its role is `standalone`, it is up, and there are no plans.
- **Each table has its tablets, partitions, bytes and chains**, summed over the node's shards. What it holds is what it leads, since nobody
  else holds a copy. It is in no tablet group, so its groups are 0.
- **Each bucket has its objects and bytes**, as its last reclamation pass counted them.
- **The rest is what its shards count**: queries by kind with their rates and latencies, memory, evictions, scans, cancels and shed writes.
- **`Stats { table }` narrows it to one table**, and a table the schema lacks is refused, naming those it has.
- **`shoaladm bench run --addr` records its figures** in the capture, where it recorded why it had none.
- **Every other read of a cluster is refused as before**: `Members`, `Plans` and the rest have nothing to say of a node in none.

Whoever may connect may read it, as on a cluster.

Nothing changed on the wire. `Stats` is an admin kind every node decodes, and a standalone node built before this refuses it by name.

## Design choices

- **The shards are asked when somebody reads, by a message each.** A cluster node's shards report on a tick, since a leader needs the figures
  whether or not anybody looks. Nobody needs a standalone node's until they are read, so an unread node does nothing for this.
- **A shard with no groups says what it holds by table.** Its report has a list for it
  ([`TableHolding`](code:shoal-core/src/server/replication/report.rs::TableHolding)), empty on a cluster node. The same tracker folds it, so a
  figure means the same on both.
- **It answers as a leader.** To a client that means "these are every member's figures", which is true of a cluster of one. Every client built
  before reads the answer whole, and asks no other node for the rest.
- **A shard that does not answer in two seconds refuses the read**, naming it. A sum without it would make a table look smaller than it is.
  shoalctl keeps the figures it had and marks them stale.
- **The rates are over the time between two reads.** One tracker a node is behind a lock every shard shares, since each read may reach
  another shard. After thirty seconds unread it starts again. A ten second rate would otherwise be the average of however long nobody looked.
- **Per-table write rates were left out** (the user's, 2026-12-26). They are counted where a group applies a write, and a standalone node has no
  groups. Counting them adds work to its write path, which wants a before and after on the lab.

## Alternatives rejected

- **Reporting each table as a tablet group.** The tracker would have needed no change. But a report's groups are read as real ones, by
  readiness and by the tests, and these have no log, no term and no members.
- **A ticking thread or task.** It would keep the rates warm on a node nobody reads, and cost every standalone node a report of each shard
  every few seconds.
- **A source of its own, `standalone`.** Every client built before would take it for a follower's, and say the leader could not be asked.
- **Leaving out a shard that did not answer, and naming it in the frame.** No client built before reads such a name.

## Limitations

- **A table's write rates and write totals read zero**, however busy it is, and so does the writes screen of the stats tab. The rates by kind of query count its inserts, updates and deletes over
  all tables.
- **The first read has no rates**, and neither has the first after thirty seconds unread.
- **Partitions and bytes trail the writes**, as a cluster's do. A partition is counted once its writes are compacted, when its intent log turns
  over, and an object at its bucket's next reclamation pass.
- **An ephemeral table is listed with no partitions and no bytes**, since it has no archives.
- **The node's id is nil in the answer**, as in every admin answer of a standalone node. Its hostname names it.
- **What recovery found, and object work in flight, are not in it.** A shard with no groups reports neither.

## Invariants to uphold

- **Never answer a sum that lacks a shard.** Nothing in the frame says that it does.
- **`ShardReplication::tables` is empty on a cluster node**, even before its groups are open. The tracker counts it as led, so a member would
  count its copies as its own.
- **The shards are waited for on a task and never on the loop**, through `KeptReceiver`.
- **The tracker's lock is never held across an await.** It is one for the node's shards, each a thread.
- **A table that hosts tablets is never idle**, or a table with nothing archived is left out of the answer, and a reader can't tell it from one the
  node does not serve.

## Performance

Not measured. Nothing was added to the path a query takes. A read costs each shard one report: three sums of 4,096 counters a table, in memory. The
sidebar reads every 5 s while it is shown, and the stats tab every 2 s.

## Tests

| Test | Where | What fails if the feature is reverted |
| --- | --- | --- |
| `a_standalone_node_answers_what_its_tables_hold` | `shoal/tests/standalone_stats.rs` | The read is refused, a table's partitions are not those written, a bucket's object is not counted, or a node started again says otherwise |
| `a_table_is_narrowed_to_and_a_cluster_read_is_refused` | `shoal/tests/standalone_stats.rs` | One table's figures come with the others', a misspelled table is answered, or `Members` is |
| `a_second_read_has_rates` | `shoal/tests/standalone_stats.rs` | Each shard keeps readings of its own, or none are kept, and no rate is ever answered |
| `a_table_held_with_no_groups_is_summed_over_the_shards` | `shoal-core/src/server/control/stats.rs` | A shard's holdings are dropped, or counted as held and not led, which the sidebar sums |
| `a_tracker_long_unread_starts_again` | `shoal-core/src/server/control/stats.rs` | The first read after a quiet hour answers that hour's average as a ten second rate |
| `a_standalone_node_is_a_cluster_of_one` | `shoal-core/src/server/shard/stats.rs` | The frame is not a leader's, and a client looks for another node |
| `a_groups_usage_summed_in_place_equals_the_copys` | `shoal-core/src/server/tables/storage/fs/map.rs` | A table's sum is not that of its tablets |
| `a_standalone_nodes_figures_are_whole` | `shoalctl/src/figures.rs` | The sidebar marks a standalone node's figures as partial |
| `a_run_against_one_node_writes_a_capture_that_compares` | `examples/bench_dataset/tests/bench_run.rs` | A bench of a standalone node by `--addr` records none of the node's figures |

On the tree before it, each test of `standalone_stats.rs` failed on the refusal above. By hand, on 2026-12-26, shoalctl was opened on the
standalone node of the `bucket_browser` example: the sidebar had its 10,005 objects and 10.5 MiB, and the stats tab the node's figures.

## Related

- [F52. The cluster's figures](cluster-stats.md), the read this answers
- [F65. What the clients were answered](query-figures-home-tab.md), counted on every node
- [F192. What a cluster is running](running-operations.md), answered by the shards in the same way
- [What each table and bucket holds](../operations/shoalctl.md#what-each-table-and-bucket-holds), in shoalctl's sidebar
