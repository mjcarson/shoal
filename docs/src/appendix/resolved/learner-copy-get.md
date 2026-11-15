# 393. A get at `One` that reached a learner's shard was served from the learner's copy

## Symptom

A get at `One` that reached the shard of a move's destination before the move was published was answered from the
learner's copy: a copy still being brought current, which may be far behind or, for a learner whose log could not be
read, rebuilt empty. [C6](../../distributed/reads.md#invariants-to-uphold) says `One` reads only complete, eligible
committed state.

## Cause

A shard builds the groups its map's specs name, a move's destination's among them as a learner (`GroupSpec::learner`),
and enters every spec's tablets into `replication.tablets`, a learner's included. A query's only check of whether its
shard serves a tablet was `stale_tablet`, which reads that map, so a learner's copy passed it; `installing_group` and
`quarantined_group` followed, and a read at `One` with no token checked nothing more (`execute_query`,
`shoal-core/src/server/shard.rs`).

No route reached it: a node's read ring sends a learner's tablets to their source (`TabletMap::read_ring_for`), and a
client's route table names no learner.

## Evidence

Filed by reading the source while Q38 was settled (2026-11-14). **Reproduced** by
`a_get_at_one_never_reads_a_learners_copy` (`cluster_fixture.rs`), which has node three's read ring send the tablets it
hosts as a move's learner to its own shard (`faults::read_learners_here`, the child's `READ_LEARNERS on`), holds the
move's destination a learner, and reads a key of the moving set at `One` through node three, on the tree before the fix:

```text
thread 'a_get_at_one_never_reads_a_learners_copy' (3335356) panicked at shoal/tests/cluster_fixture.rs:32097:5:
a get at One was answered from a learner's copy: Ok(Some("base-9304"))
```

## The fix

A read whose tablet's copy here is a move's learner by its map's spec is refused before anything is waited for
(`Shard::learner_copy`, `shard/snapshots.rs`, beside `installing_group`): a client is answered `Unavailable` by name,
which it asks a voter for, and a peer whose map sent it here is answered `StaleTopology`, which it routes again by a
newer map. This was M25's second step's rule for a client's scan page, held for a get by the map's word alone.

## Alternatives rejected

- **The scan page's whole rule, the applied membership too.** Between a move's change of membership and its
  publication a move's source is no voter by the membership it applied, but its map still names it, and a node's read
  ring still sends the set's reads there. Refused, every read at `One` of the moving set would be refused until the move
  published. Its copy is complete and committed, only stale, which `One` allows; a scan's page refuses it, since
  [P22](../../future-work/scans/contract.md#the-contract) asks a voter of it.
- **A peer's read handed elsewhere, as an installing copy's is** ([Resolved #184](installing-copy-reads-elsewhere.md)).
  An installing copy is one the map still names, so another holder answers; a learner is one the sender's map should not
  have named, which `StaleTopology` tells it.

## Invariants to uphold

- **No read is answered from a copy its map marks a learner**, at either level; a driver's walk alone reads one.

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_get_at_one_never_reads_a_learners_copy` (`cluster_fixture.rs`) | A get at `One` that reaches a learner's copy is answered from it |

## Related

- [F152](../../features/cluster-scan-pages.md), the rule a client's scan page is held to.
- [Resolved #184](installing-copy-reads-elsewhere.md), an installing copy's reads.
- [C6](../../distributed/reads.md), what `One` promises.
