# F198. Bindings beyond buckets, and a pool's write policy

A pool says which protocol its stripes are written by, committed with it and never changed, and a volume set or a file tree binds a
pool beside a bucket, each only to a pool of its own kind's writes.

```yaml
storage:
  pools:
    fast:                           # a bucket's: every write a stripe's conditional commit
      class: ssd
      redundancy: {replicas: 3}
    blocks:                         # a volume set's and a file tree's: one attached writer's lane
      class: ssd
      writes: attached
      redundancy: {replicas: 3}
  buckets:
    Posters: {pool: fast}
  volumes:                          # refused as undeclared until M30 declares a volume set
    VmDisks: {pool: blocks}
  trees:                            # and until M36 declares a file tree
    Home: {pool: blocks}
```

## Context

The decision of 2026-10-26 put a stripe's write protocol in its pool
([the volumes' decisions](../future-work/volumes/overview.md#decisions-taken-on-2026-10-26)): `writes: committed` for buckets, every write a
conditional commit through its stripe's row ([S7](../object-storage/write-path.md)), and `writes: attached` for volume sets and a file tree's
files, one attached writer's lane ([W17](../future-work/volumes/writer-lane.md)). Every driver below a binding is to dispatch on the pool and
never ask a consumer what it is.

Nothing could say so. A [`Binding`](code:shoal-proto/src/shared/pools.rs::Binding) was a pool and a consumer id with no kind, only a bucket
could be bound, and a [`PoolSpec`](code:shoal-proto/src/shared/pools.rs::PoolSpec) named no `writes:`
([W14's row](../future-work/volumes/prerequisites.md#bindings-for-consumers-other-than-buckets-and-a-pools-write-policy),
[W16](../future-work/volumes/volumes-and-rows.md#attached-pools)). The policy is committed control state, so its form had to be fixed before
the first attached pool exists. Both the volumes' M30 and the file system's M36 need it, so it stands outside both gates, as reef's node
`pool-write-policy` in the group `fs-base`.

## What it does

- **A pool's `writes` is `committed` unless set, or `attached`** ([`PoolWrites`](code:shoal-proto/src/shared/pools.rs::PoolWrites)). It is
  committed with the pool and never changes. `PoolSpec::new` stays committed, and `PoolSpec::attached` makes one attached.
- **`storage.volumes` and `storage.trees` bind a volume set and a file tree**, beside `storage.buckets`, each by its marker's name
  ([`PoolsConf`](code:shoal-proto/src/shared/pools.rs::PoolsConf), `Storage::bind_volumes` and `Storage::bind_tree`).
- **A binding's kind decides the writes of the pool it binds**
  ([`ConsumerKind`](code:shoal-proto/src/shared/pools.rs::ConsumerKind)): a bucket only a committed pool, a volume set or a file tree only an
  attached one. `PoolsConf::check` checks the configuration on its own first, then against the schema, each refusal by name:
  1. each pool on its own;
  2. a name bound under two kinds (`BoundTwice`), since each kind generates `{Marker}StripeMeta`;
  3. each binding's pool defined;
  4. **each binding's kind matching its pool's writes** (`WrongWrites`): *volume set VmDisks is bound to storage pool fast, whose writes are
     committed; a volume set binds only a pool whose writes are attached, so bind it to a pool with writes: attached*;
  5. each binding declared by the schema as its kind;
  6. each declared consumer bound.

  A bucket's refusals keep their words. A volume set's and a tree's are the same refusals with their kind's noun and key.
- **An attached pool keeps whole copies on solid state devices.** One named with erasure coding is refused by name, since an attached writer's
  positions are merged by their blocks' labels, which parity cannot be ([W17](../future-work/volumes/writer-lane.md#erasure-coding-not-in-these-gates));
  so is one with `media: rotational`, since a disk's chunk of 4 MiB or more holds more blocks than a lane chunk's header labels
  ([W19](../future-work/volumes/lane-chunks.md#the-format)).
- **The policy is one map of bindings by name, each saying its kind.** [`ObjectPolicy::bind`](code:shoal-proto/src/shared/pools.rs::ObjectPolicy::bind)
  mints every kind's ids from one space in the order of their names, so a configuration of buckets alone is given the ids it always was. It refuses
  a name given its id under one kind and bound now as another (`KindChanged`). `ObjectPolicy::pool_of` answers a bucket's binding alone, and
  `pool_of_consumer` finds the consumer a stripe is bound as, whatever its kind.
- **A cluster never changes a committed pool's writes.** An `ExtendSchema` that does is refused by its own message, *pool fast's writes are
  committed and never change*, and the committed policy is kept; any other change to a pool keeps its refusal. Committed bindings are compared
  under their own kind, *volume set X is bound to pool P and stays bound there*.
- **A standalone node records each pool's writes and each consumer's kind in its storage marker**
  (`StorageMeta.pool_writes` and `consumer_kinds`), as it records its consumer ids, and refuses a start that changes either by name. A bucket's
  kind is never written, and the format stays 3.
- **Every pool committed before reads as committed, and every binding as a bucket's.** `committed` and `bucket` are left unwritten, so a
  committed pool and a bucket's binding write the bytes they wrote before.
- **[`Served`](code:shoal-proto/src/shared/grants.rs::Served) has `volume_sets` and `trees`**, empty from `QuerySupport::served()` and from
  the control state until M30 and M36 declare them.

## Design choices

- **The kind goes on the `Binding`, in one map by name** (decided with the user, 2026-12-30). A bucket, a volume set and a file tree share one
  namespace, since each generates `{Marker}StripeMeta`, so one map keeps a name from being bound twice and a stripe's consumer is found by its
  id in one place.
- **A standalone node's marker records both** (decided with the user, 2026-12-30). It has no control group, so its marker is its committed
  policy, as `consumers` has been since F80. A pool no longer in the file stays recorded, as a cluster never drops a committed pool.
- **The kind is checked before the schema.** A binding of the wrong writes is wrong whatever the schema declares, and checking it first refuses
  a volume set's binding for its pool before any schema can declare one, which is how this is tested before M30.
- **The defaults are left unwritten**, so a node, a policy, a marker and a fixture node's file from before F198 read as they did, and an older
  build reads every committed pool this one writes.
- **An attached pool's geometry is buckets' default** until [Q47](../future-work/volumes/contract.md#questions-to-answer) decides it.

## Alternatives rejected

- **A map of bindings a kind in the policy.** A stripe's consumer would be looked up in three maps, and a name bound in two of them would need a
  check the one map makes structural. The configuration keeps a map a kind, since that is where an operator says what a name is.
- **A policy kept a consumer**, a binding saying its writes. A pool's stripes would follow two protocols, and recovery, moves and scrub would
  have to ask each consumer, which is what the decision of 2026-10-26 rules out.
- **A pool's writes taken from its bindings.** A pool bound by nothing would have no policy, and its policy would change as it was bound.

## Limitations

- **Nothing can bind an attached pool yet.** No schema declares a volume set until M30 nor a file tree until M36, so every `volumes` and
  `trees` binding is refused, for its pool's writes or as undeclared. shoaladm's inventories carry neither key yet.
- **No driver dispatches on the policy yet.** Placement, scrub, reclamation, moves and recovery walk every binding alike
  (reef's `m32-dispatch`).
- **An attached pool's geometry is Q47's**, after X25.
- **A pool made attached in the same restart that upgrades a standalone node to this build is taken as new.** A marker written before F198
  records no pool's writes, so its first start records the file's. A consumer's kind has no such gap: a marker before F198 reads every consumer
  as the bucket it was.
- **No wire gates an attached pool.** An older build refuses to read a policy that holds one, since a pool's unknown keys are refused, rather
  than read it as committed. A pool joins a running cluster only by an `ExtendSchema`, which waits for every member to run a build holding the
  new schema.

## Invariants to uphold

- **A pool's writes are committed with it and never change**: `ExtendSchema` refuses a change, and a standalone node's marker holds what it
  first served.
- **A binding's kind decides its pool's writes**: a bucket a committed pool, a volume set and a file tree an attached one
  (`ConsumerKind::writes`).
- **Every kind's names are one namespace, and its ids one space**, minted in name order; a name keeps the kind it was first given its id under.
- **`committed` and `bucket` are never written**, so what was written before F198 is what is written now, byte for byte.
- **`pool_of` answers a bucket alone.** An object operation never reaches a volume set's or a tree's pool by its name.
- **A volume set's or a tree's binding is never committed without an attached pool**, which an older build refuses to read: an older build
  reads a `Binding`'s unknown `kind` as a bucket's.

## Performance

**Nothing on a query's path, and no lab A/B was run.** The checks run at a start and at an `ExtendSchema`'s apply. `pool_of` compares one
byte of kind more on an object operation's lookup of its binding, past what any measurement could resolve.

## Tests

| Test | What fails if this is reverted |
|---|---|
| `objects.rs` `a_volume_set_binds_only_an_attached_pool` | a volume set or a tree on a committed pool, a bucket on an attached one, and one name under two kinds, each refusing a standalone node's start and a bootstrapper's, naming the consumer, its kind and the pool's writes; an attached pool bound by nothing starting |
| `objects.rs` `a_pools_write_policy_never_changes` | a standalone node's restart with `fast` made attached refused naming it, its marker still committed, and the file it had starting again with its object |
| `objects.rs` `an_attached_pool_refuses_erasure_coding_by_name` | an attached pool erasure coded, or rotational, refusing the start by name |
| `cluster_fixture.rs` `pools_committed_by_the_previous_build_read_committed` | a cluster bootstrapped by e91c3385 and restarted on this build reading every pool committed and its binding a bucket's with its id, written as the previous build wrote them; skipped without `SHOAL_PREVIOUS_TEST_BINARY` |
| `shoal-core` `control::types` `an_extension_never_changes_a_pools_writes` | an extension flipping `fast` refused by its own message and the committed policy kept; another change to a pool keeping its refusal |
| `shoal-core` `meta` `a_marker_written_before_writes_reads_every_pool_committed` | a marker from before F198 reading every pool committed and its bucket a bucket's, recording both, and a start changing either refused without a write |
| `shoal-proto` `pools` `a_policy_written_before_writes_reads_every_pool_committed` | e91c3385's JSON of a policy decoding as committed and buckets, and encoding back byte for byte |
| `shoal-proto` `pools` `volumes_trees_and_writes_read_and_write_back` | the shape above read and written back, a committed pool and a bucket's binding writing neither key |
| `shoal-proto` `pools` `a_kind_binds_only_its_pools_writes` | each refusal of the order above, by name |
| `shoal-proto` `pools` `an_attached_pool_keeps_copies_on_solid_state` | the two refusals of an attached pool's facts |
| `shoal-proto` `pools` `consumer_ids_share_one_space_and_a_kind_never_changes` | one id space across kinds in name order, buckets alone given the ids they were, and a kind change refused |

Each was run against e91c3385, the tree before the change, and none compiles there: `PoolWrites`, `ConsumerKind`, `PoolSpec::attached`,
`Storage::bind_volumes` and the marker's two fields do not exist in it.

## Related

- [S4. Storage pools, devices and slices](../object-storage/pools-and-devices.md#pools-and-bindings-are-policy), the policy this extends
- [F80. Objects on the wire](object-wire.md#pools-and-bindings-as-committed-policy), which made pools and bindings committed policy
- [F93. Operations and the real cluster](operations-and-the-real-cluster.md), whose `ExtendSchema` binds new consumers alone
- [W16. A volume in the schema, and its row](../future-work/volumes/volumes-and-rows.md#attached-pools), which asked for attached pools
- [F90. Erasure coded pools](erasure-coded-pools.md) and [F91. Rotational devices](rotational-devices.md), the two facts an attached pool refuses
