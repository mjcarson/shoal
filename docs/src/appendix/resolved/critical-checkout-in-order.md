# 531. A client's bundle takes its nodes' connections in node order

## Symptom

Found by M40's review (2026-12-27). A client routed by topology sending Critical bundles that each reach two nodes,
several at once and in both orders, stalled: a bundle waited a second or more for a connection, its checkout ran out,
and the client marked a healthy node suspect and routed around it. Eight such tasks on two nodes saw a bundle wait six
seconds.

## Cause

`checkout` (`shoal-client/src/client.rs`) took a bundle's node connections one node after another *in the bundle's
order*, holding each while it waited for the next. A node's pool set apart for Critical bundles holds two connections
by default (`critical_connections`, [F174](../../features/latency-levels-in-the-shard.md)). Two bundles holding node
zero's two and two holding node one's two each waited for the other's, a hold and wait broken only by the pool's
checkout timeout, after which `node_conn` marked the node suspect. The shared pools are as exposed, but are larger.

## Evidence

**Reproduced on the engine before the fix** (`ae94661a`, with the row below copied in):

```text
thread 'critical_bundles_reaching_two_nodes_never_wait_on_each_others_connections' panicked at
shoal/tests/cluster_fixture.rs:35126:9:
a Critical bundle waited 6.004709279s for its connections
```

## The fix

`checkout` takes the connections of every node a bundle's runs go to once each, sorted by node id. Two bundles that
reach the same nodes take them in the same order, so neither holds one the other waits for while it waits for one the
other holds.

## Alternatives rejected

- **Take every connection at once, or none.** bb8 has no such checkout, and polling for a set would spin.
- **A larger Critical pool.** It moves the bound; any fixed pool is exhausted by enough bundles in opposite orders.
- **Not marking a node suspect for a full pool.** Worth doing on its own, but a bundle would still wait out the
  timeout; filed under Still open.

## Invariants to uphold

- **A bundle takes its nodes' connections in one global order**, node id ascending, whatever its queries' order.

## Still open

- A checkout that runs out on a full local pool still marks its node suspect (`node_conn`), as one that cannot dial
  it does.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `cluster_fixture::critical_bundles_reaching_two_nodes_never_wait_on_each_others_connections` | a Critical bundle waits out a checkout's second, six seconds in the run above |

## Related

- [F74](../../features/client-routing.md), routing by topology and a bundle's runs by node.
- [F174](../../features/latency-levels-in-the-shard.md), the connections set apart for Critical.
