# Runbooks

The procedures [C9](../distributed/operations.md#the-runbooks) named, as an operator follows
them: the exact operation, the keys in `shoal.yml` it turns on, what to wait for, and where the
rollback point is. Every operation below is an admin request - sent through a client with a
principal `cluster.admins` names, or typed into the `shoalctl` cluster tab
([`space c`](shoalctl.md#the-cluster-tab)), which previews it and follows its record - except
the three that run on a stopped directory (`force_recover`, `export_standalone`, a rehome),
which are said so, and [15](#15-a-tables-intent-log-failed), which is a restart. What each operation refuses is on the feature page it links; what it costs
the foreground is on [Performance](../distributed/performance.md).

Runbooks [1](#1-bootstrap) and [2](#2-add-a-node) are also a program: `shoaladm deploy`,
`shoaladm bootstrap` and `shoaladm add <node> --rebalance` do every step below from an inventory,
over ssh, and wait where these say to wait ([F51](../features/cluster-deployment.md)). Since
[F63](../features/shoaladm.md) they build the node program too, from the schema's project,
once per cpu class among the hosts; until then they were `shoalctl cluster …` and the program
was the operator's to build.

Read first: **a directory never changes mode or identity**, an operation is **idempotent by
its operation id** (retry it with the same id and it is answered as the first time), and a
mutation is written against a **topology version** and refused `StaleVersion` if the cluster
moved under it - read `Members` again and send it again.

## 1. Bootstrap

**Keys.** On the first node: `cluster.bootstrap: true`, `cluster.replication_factor`,
`cluster.control_voters` (1, 3 or 5), `cluster.admins`, `cluster.port`, `cluster.control_port`,
`cluster.advertise` when the interface is not the address peers reach; `cluster.tls` for
encrypted lanes ([14](#14-rotate-certificates-and-authorities)). On every other node:
`cluster.seeds` naming the first node's control address, `bootstrap: false`.

**Do.** Start the first node; it mints a cluster and a node id into its marker and leads a
control group of one. Start the others; each joins through a seed as a learner and is promoted
to voter up to `control_voters`. Wait until `Members` shows every node `up` and the voters you
asked for. Then `Initialize { nodes }` in the order you want the tablets dealt, once - typed as
`initialize <node> [<node>...]` on the cluster tab, or sent from code: it places
every tablet over those nodes at the factor. Wait for `Readiness.data.default_writes` to say
`Ok` before opening the cluster to clients - `Members = up` is not data readiness.

**With shoaladm.** `shoaladm new -o <inventory>` writes the inventory in a form that
judges it the way bootstrap will, and groups hosts sharing disks so their storage directories are
written once ([F53](../features/inventory-wizard.md)). `shoaladm bootstrap -i <inventory>` preflights every host, stages and
claims each node, issues each a leaf for the id its claim printed, starts them under systemd in
this order, sends `Initialize` once in inventory order, and waits for `default_writes`. It
refuses a cluster its state says it already deployed; `destroy --yes` is its rollback.

**Rollback.** Before `Initialize`, stop everything and delete the directories: nothing has been
placed. After it, the cluster exists; a mistaken order is fixed by moves, not by a second
`Initialize`, which is refused.

**Never.** Start a second node with `bootstrap: true` against an established cluster: it keeps
its own cluster and never joins yours. Load data before `Initialize` on a cluster of more than
one node: it stays where the bootstrapper's rule put it ([F39](../features/membership.md)).

## 2. Add a node

**Keys.** The new node's `cluster.seeds`, its `cluster.weight` if the machines differ.

**Do.** Start it; wait for `Members` to show it `up` and, if you asked for more voters than you
have, `voter`. Read its `free_bytes` and `weight`, and its `roots`, one entry a storage root
with its size, free bytes and uses, through the control leader
([F82](../features/root-capacity.md)). Nothing is placed on it yet: ask for
`Rebalance` and follow `PlanStatus { op }` to `completed`; a `blocked` reason names the set and
the reserve or cap it waits on. A read of the plan's steps is the preview there is.

**With shoaladm.** `shoaladm add -i <inventory> <node> --rebalance` seeds the node through
every committed member's control address, claims it and issues its leaf, starts it, waits for it
`up`, and follows the `Rebalance` plan to its outcome. A step takes at least
`cluster.migration.retire_after` (five minutes by default, the inventory's `retire_after` if it
names one), since a move finishes when its source has reclaimed the retired copy.

**Is it progressing, and how fast.** `shoaladm stats -i <inventory>` shows the
plan's steps moved out of the total, its planned and streamed bytes, how long it has run and
each finished step took, the average and current throughput, and an estimate of what is left;
the new node's row shows its tablets, partitions and applied rate climbing as it is fed. An
estimate is the larger of the bytes at the current pace and the steps at the finished pace,
since every step waits out `retire_after` however small it is
([F52](../features/cluster-stats.md)). On a terminal it charts them: the plan is at the foot,
and the streams and placement tabs draw the new node's line climbing beside the others,
named by its hostname; `--basic --watch` prints the tables instead ([F64](../features/stats-tui.md)).
The home tab the view opens on shows whether the clients feel the move: queries, errors and
the slowest member's p99, and each member's answers and waits in its table
([F65](../features/query-figures-home-tab.md)).
`shoaladm add --rebalance` prints the same line as each step moves.

**Rollback.** A node nothing was placed on is stopped and its directory deleted. One a plan has
moved sets onto is [decommissioned](#4-decommission).

## 3. Replace a dead node

**Keys.** `cluster.auto_remove_after` (thirty minutes by default; `null` never removes on its
own).

**Do.** Start the replacement as a **new identity** (a fresh directory joining through the
seeds). Then either wait for the dead member's grace to expire into a removal plan, or ask for
`Remove { node, replacement }` now, which takes the replacement first and moves every set the
dead member held onto it. Follow the plan. At a factor of three on three machines the plan is
blocked naming the missing member until the replacement has joined; supply the capacity first
and do not wait for the removal.

**On the same host, with shoalctl.** When the host is fine and only its data is lost or bad,
`shoaladm rebuild -i <inventory> <node> --yes` ([F56](../features/cluster-rebuild.md)) does all of
the above in order: it stops the node, waits for it to be committed down, wipes it, joins it as a
new identity, and removes the old one onto it. It refuses while another member is down or a plan
is open.

**Rollback.** A member `Removing` is never brought back; the grace can be
[held](#5-automatic-removal-and-maintenance) before it expires, not after.

**Never.** Copy the dead node's directory onto the replacement: it is the same identity at a
lower or equal incarnation and is fenced, or it is a removed identity and is refused at every
door ([6](#6-a-removed-node-returns)).

## 4. Decommission

**Do.** `Decommission { node }`. The member is `leaving` and still serving; the plan moves
every set it holds to the members the planner picks, one at a time under `moves_per_node`;
follow `PlanStatus`. When every set has moved the member is tombstoned, taken out of the
control group, and its process stops with `ShoalError::Removed`. An impossible target - nowhere
for a set to go - is recorded `blocked` naming why, not refused; add capacity and the plan
resumes on its own. A set whose move failed twice is blocked too (`its move failed 2 times`); once
the cause is dealt with, send the same `Decommission` (or `Remove`) again, which forgives the plan's
failures so far and plans the set afresh ([Resolved #177](../appendix/resolved/blocked-plan-retry.md)).
`shoaladm admin` follows the retried plan. `shoaladm stats` follows the plan's pace and estimate the way it
does a rebalance's, and the leaving member's row shows its tablets and partitions falling
([F52](../features/cluster-stats.md)).

**Rollback.** While the plan runs, a `Decommission` that fails puts the member back to
`member`; there is no cancel. Once tombstoned, the identity never returns.

## 5. Automatic removal and maintenance

**Keys.** `cluster.auto_remove_after`, `cluster.failure_detector`.

**Do.** A member the detector calls `down` opens a grace `Members` shows as
`grace_remaining_ms`. To hold it - a host being repaired - `Maintenance { node, suspend: true }`;
the count stops and the member is not removed. `Maintenance { node, suspend: false }` resumes
it from the committed count. An expired grace records an `Expiry` plan; a `blocked` one is what
to page on. `shoaladm stats` shows a held member as `down (m)` with the grace it has
left ([F52](../features/cluster-stats.md)).

**Rollback.** A held grace is resumed; an expired one is a removal ([3](#3-replace-a-dead-node)).

## 6. A removed node returns

**Do.** Nothing. A tombstoned identity is refused at every door - the hello, observe, admit, its
own report, the join - and the process stops with `ShoalError::Removed`. The directory is
untouched: keep it as evidence, never start it into the cluster. What it held comes back only
through a [backup](#10-backup-and-restore) of a live cluster restored into a new one, or a
`Remove { replacement }` that already moved its sets.

**Never.** Delete the tombstone or the directory to "let it back in". A new identity on the
same host is a fresh directory.

## 7. Rolling upgrade

**Keys.** `cluster.transport.wire_version` to pin a node at the version it spoke before the
upgrade through the window.

**Do.** Read `Members.wire`: `activated`, and the lowest and highest version members speak.
Upgrade one failure domain at a time: stop the node, install the build, start it, wait for
`Readiness` and for its groups to catch up, then the next. ~~(`Replication.lag_max` back to zero, which need not
mean caught up until each group's leader has reached the node)~~ A node's own `lag_max` says nothing of it, since a
copy is told of a commit only by its leader: compare each of its groups' `applied` with the largest `committed` the
other members' `Replication` reports for that group, read a second before, until it holds at none twice. That is how
`shoaladm` judges it since [Resolved #483](../appendix/resolved/upgrade-judged-against-the-others.md).
Inside the window the old and new builds negotiate the older version on every link. When every
member reports the new version, `Activate { wire }`; it is refused naming any member below it.
After the activation no member starts on a build below it, which is the rollback point.

**With `shoaladm`.** On a cluster deployed from an inventory, `shoaladm upgrade -i <inv>` (or `shoaladm deploy`, which builds the new program first)
is this runbook: it refuses an unhealthy cluster, upgrades one node at a time with the leader
last, waits for each to be up and caught up, swaps a node that does not come back onto its
previous program, and stops. `--activate` ends the window, and `--rollback` is the rollback
before it ([F55](../features/cluster-upgrade.md)).

**What a restart costs the clients.** A node stopped by its supervisor (`SIGTERM`) hands every
group it leads to another member before its groups stop, and refuses new writes retriably while
it does ([Resolved #139](../appendix/resolved/leadership-handoff-on-stop.md)). A rolling upgrade
under load then costs the operations in flight on the restarted node (`ConnectionLost`) and a
handful of `NotLeader`. A node that is killed rather than stopped costs its groups' writes the
lease and an election, 15 to 20 seconds at the default `primary_failover_after`.

**An appended table or bucket.** Since [F93](../features/operations-and-the-real-cluster.md) a
build whose schema declares tables or buckets after every existing field is rolled on like any
other: its nodes are judged by their schema's lineage, so old and new serve each other and old
clients through the window, and a node of the new build refuses a query of an appended table
`UncommittedTable` and an appended bucket by name. Bind each appended bucket to a pool in the
inventory first. When every member runs the build, `ExtendSchema { schema, pools }` commits it,
its pools and bindings the inventory's (`shoaladm upgrade --activate` sends it after `Activate`,
and `shoaladm admin "extend-schema <id>"` alone, with the schema id `status` names for the members'
build); the new tables' groups start and the new buckets take
objects. It is refused naming any member whose build does not hold it, and while a move or a
repair is open.

**Rollback.** Before the activation, reinstall the previous build on any node; after it, none.
~~A schema change is not a rolling operation: a node with another `schema_id` is refused, and
the path is a new cluster and a restore ([F48](../features/rolling-compatibility.md)), which the
restore refuses for another schema id as built ([item 255](../appendix/resolved/restore-judged-by-table.md)). From M21 an append of tables or
buckets is rolling ([Q31](../object-storage/contract.md#q31-a-schema-change-a-backup-a-restore-and-force_recover-2026-10-17)).~~
An extension is a rollback point too: once `ExtendSchema` commits, a node of a build that does not
hold the schema stops at its start, so a rollback past it leaves that node down; `shoaladm upgrade
--rollback` says so before it touches a host. A schema change that is not an append, a table
removed, renamed or changed, is still a new cluster and a restore ([10](#10-backup-and-restore)),
which is judged table by table ([Resolved #255](../appendix/resolved/restore-judged-by-table.md)).

## 8. Control quorum lost

**Do.** Established data groups keep serving where their own quorums survive; topology and
admin mutations are refused for want of a leader, and every refusal names the voters, which of
them this node reaches, and the way out. Restore the missing voters from their own directories
- start them again - and the group elects. Nothing rebootstraps: a survivor restarted with
`bootstrap: true` keeps its cluster and mints nothing.

**Rollback.** None needed; nothing was changed. If the voters are gone for good,
[9](#9-permanent-quorum-loss).

## 9. Permanent quorum loss

**Do.** Choose the one survivor whose log is the history; stop it. On its directory:

```rust
shoal::server::recover::force_recover(&conf, &[survivor_node_id])?
```

It refuses a survivor list that is not that node alone. It applies what the control log held
unapplied, rewrites the control membership and every durable tablet group to that node at a
new term, tombstones every lost member with a `Remove` plan each, and records the boundary
(`Recoveries`: `last_committed`). Start the node; it leads alone and serves every key it had
acknowledged. Join fresh identities; the plans rebuild every set on them. A lost member's
directory that comes back is refused as removed.

**Rollback.** None: the recovery is the choice of which log is the history. What the survivor
never held is gone, and a set it was not a member of stays blocked until restored from a
[backup](#10-backup-and-restore). Run again after an interruption, the recovery does nothing
it already did ([F49](../features/backup-and-recovery.md)).

## 10. Backup and restore

**Keys.** `cluster.backup.concurrent`, `cluster.backup.timeout`; wire version 5 activated
([7](#7-rolling-upgrade)).

**Backup.** `Backup { table, path }` - a table, or none for every table. Every group's leader
cuts the group's own snapshot at a committed boundary of its own and copies it to
`<path>/<op>/<table>/<group>-<boundary>.snap` on **its own disk** with a JSON manifest beside
it; follow `BackupStatus { op }` until every group is `Done`, and read each group's outcome:
`Written`, `Skipped` (every ephemeral table), or `Failed` with a reason. Copy the `<path>/<op>`
directory out of the failure domain yourself. ~~Nothing ships it.~~ A restore reads each group's
file on that group's new leader, so every host of the cluster restored into needs every file:
`shoaladm ship-backup -i <inventory> <path>/<op> [--to <new inventory>]` copies each host
the files it lacks and fails unless every host then holds them all
([F59](../features/backup-shipping.md)). It is not one cross-tablet
snapshot; the record says each group's boundary. A bucket is backed up as its objects
([F93](../features/operations-and-the-real-cluster.md#a-bucket-backed-up-as-its-objects)): each
`ObjectMeta` group's leader writes `<path>/<op>/<Bucket>/<group>.objects` with a manifest beside
it, every live object at one state, and every `StripeMeta` group is `Skipped`. `BackupStatus`
names each archive's group; an archive is as large as its objects. **A backup with a `Failed` group
is to be taken again**: its group's rows or objects are in no file, and a restore refuses the backup
naming the failure. ~~A group's backup is not retried
on a transient refusal.~~ A group's archive is tried again after a refusal for now, up to twelve
times, before it fails ([#322](../appendix/resolved/archive-refusals-retried.md)); ~~a table group's backup is not~~
so is a table group's, on a nudge, cut, copy or commit that did not finish in time
([#322, the rest](../appendix/resolved/backup-outcome-record.md)). **Once every group is done, every
node writes the backup's record, `<path>/<op>/backup.json`**, beside the files: every group and what
it came to. Ship the backup only once it is there; `ship-backup` refuses one no host holds the
record of. A backup taken before the record is restored with a build before it.

**Restore.** Bootstrap, join and initialize a **fresh** cluster at the factor and size you want,
with nothing written ([1](#1-bootstrap)). `Restore { path }` with the `<path>/<op>` directory
on every node (`ship-backup`, above); it is refused, first by its record
([#322](../appendix/resolved/backup-outcome-record.md)), naming no `backup.json`, a group that failed,
a written file not under the directory ("not gathered whole": ship it again from the nodes that
wrote it) or a file the record does not name; then ~~naming a schema that is not this cluster's~~
naming a table whose row changed, a table this cluster does not serve or a bucket's rows held as
table files (each judged by its own identity, so a backup cut before an appended table restores
into the schema after it, the new table empty), a gap or overlap in the files' tablets or in a
bucket's archives' tablets (a group whose archive failed;
[#315](../appendix/resolved/archive-coverage.md)), a populated table, a cluster that already
restored, or the cluster the backup was cut in. Bind every
bucket the backup holds archives of to a pool of this cluster: once the tables are done, each
archive's objects are put again into it, under new object ids, and `RestoreStatus` follows each
archive's `put` and `phase`. A member at its stream budget is waited out
([#257](../appendix/resolved/restore-waits-for-stream-budget.md)). Follow `RestoreStatus { op }` until every group is `Done`
and `verified`. Verify by `DIGEST` against the source if you have it, then point clients at the
new cluster: its session tokens are its own, and the old cluster's are refused `WrongCluster`.
A node of the old cluster started against the new is refused as removed.

**A group failed.** ~~A restore that failed is a cluster to delete and bootstrap again.~~ Read
each failed group's `reason` and `failed_in`, deal with the cause (an unreadable file, a full
disk, copies that are not empty), activate wire version 6 if it is not, and
`RetryRestore { restore: <op> }` (`shoaladm admin "restore-retry <op>"`). Only the failed groups,
and the failed archives,
are driven again, from the phase each failed in, and the command follows the restore's record
until every group is done ([#155](../appendix/resolved/restore-retry.md)).

**Rollback.** The backup is files. A restore you want to abandon is a cluster to delete and
bootstrap again. The cluster the backup was cut in is untouched throughout.

## 11. Existing single-node data

**Do.** Stop the standalone node. With its own configuration:

```rust
shoal::server::export::export_standalone::<Schema>(&conf, &export_dir)?
```

It folds the intent logs into the archives - the one thing it writes to the source - and
writes each persistent table's archives as one backup-shaped file with a manifest under
`<export_dir>/<table>/`; it is refused while the node runs (the directory is locked), into a
directory that is not empty, and for a directory that is not a standalone node's. Nothing
ephemeral is exported. Then [restore](#10-backup-and-restore) `<export_dir>` into a fresh
cluster of any shape and verify by `DIGEST` against the source's.

**Rollback.** Start the standalone node again: it has every row. A standalone directory started
with a `cluster:` block is refused naming this path; nothing converts in place.

## 12. Change a node's cores

**Keys.** `resources.cores`; `cluster.slots` is claimed once and never changes.

**Do.** Stop the node, change `resources.cores`, start it. The start is held while the files of
the executors that no longer run are dealt onto the ones that do (`rehoming the storage
directory` in the log, `Hosting` afterwards). More cores than slots is refused: grow past the
slots with a replacement ([3](#3-replace-a-dead-node)).

**Rollback.** Change the count back and start again; a rehome interrupted anywhere is resumed
at its step by the next start at the same count and refused by name at any other
([F47](../features/local-rehome.md)).

## 13. Change a node's address

**Keys.** `cluster.advertise`, `cluster.port`, `cluster.control_port`; on the other nodes,
`cluster.dial` if the member is reached through a different address from each side.

**Do.** Stop the node, change the keys, start it from the same directory. It joins as the same
identity one start later; every member's record of it names the new address at the new
incarnation, the control leader dials it there and writes the address into the membership, and
the data lanes re-dial from the pushed map. Wait for `Members` to show the new address and
`Readiness` on the node. Under `cluster.tls` the leaf has to carry the new address in its
names as well as the node ([14](#14-rotate-certificates-and-authorities)).

**Rollback.** Change the keys back and start again: another restart, another incarnation. A
copy of the directory left running at the old address is the same identity at the same
incarnation from another address, refused as a duplicate, and stops
([F50](../features/cluster-operations.md)).

## 14. Rotate certificates and authorities

**Keys.** `cluster.tls.cert`, `cluster.tls.key`, `cluster.tls.ca` (a bundle is allowed),
`cluster.tls.bind_identity` (on by default).

**Provisioning.** A leaf is issued for a node id, so the id comes first: start the node once
plaintext or read the id `StorageMeta::claim` minted into its marker, issue a leaf whose names
include the address peers dial it at and the URI `shoal-node://<id>`, and start it under
`cluster.tls`. Under the binding a leaf naming another node is refused `IdentityMismatch` and
one naming none `Unauthorized`, on both ends of every lane. A deployment that shares one leaf
across every node sets `bind_identity: false` and accepts that a member can then speak as
another with it.

**Rotate a leaf.** Write the new certificate and key over the files, then `ReloadTls` on that
node (or `reload-tls` in the cluster tab). The report names the node the new leaf carries and
how many certificates the chain holds; every handshake after uses it and nothing established
is dropped. Material that does not parse is refused and changes nothing.

**Rotate the authority.** Write a bundle of the old and new authorities as `ca` on every node
and `ReloadTls` each (`authorities: 2`); reissue every node's leaf under the new authority and
reload each; write the new authority alone and reload each (`authorities: 1`). A node restarted
at any point joins, since every node trusts what every leaf chains to.

**Rollback.** The files: write the previous material back and reload. A leaf reloaded on the
wrong node is refused by every peer naming the certificate until it is put right, and the node
keeps its established connections meanwhile.

## 15. A table's intent log failed

**Symptom.** A standalone table's intent log failed a write or an fdatasync. The shard logs one
`ERROR`, *"this table's intent log failed and takes no more writes until the server is
restarted"*, with the shard, the log's path and its generation. From then on, every write to
that table on that shard is refused `StorageWrite`. Reads, and every other table on the shard,
are served as before. Writes that were waiting on the log when it failed were answered
`OutcomeUnknown`: each one may or may not be on disk
([Resolved #122](../appendix/resolved/intent-log-failure.md)).

**Procedure.**
1. Find out why the device failed: a full filesystem, an `EIO` in the kernel log, a device that went away.
2. Fix it.
3. Restart the server. The restart replays each log up to where it stopped being durable. The
   write that failed, and anything the device took after it, are not replayed.
4. A client that was answered `OutcomeUnknown` reads the row back to learn which outcome it got.

**Rollback.** There is nothing to roll back. The failed log is left as it stopped, and no
operation clears it without a restart.

A cluster node's tables have no log of their own: their writes go through the shard's shared WAL,
whose failures are its tablet groups' to handle.

## 16. Replace a failed disk

**Symptom.** `Devices` names the device `failed` and `retired`; `pool_status` shows its pool's
stale positions and moves. A device whose I/O failed, or that passed ten checksum failures in ten
minutes, is failed by its node, and once its failure is committed it is retired for good: its era
ends, its placement groups move off it and every position it held is rebuilt from the copies that
verify ([F88](../features/recovery-and-moves.md), [F92](../features/reclamation-and-device-lifecycle.md)).

**Do.**
1. Wait for its pool to settle: `pool_status` (`shoaladm admin pools`) shows `moves 0` and
   `stale 0` for it, and nothing behind its target.
2. Remove it: `RemoveDevice { device }` (`shoaladm admin "remove-device <id>"`). A retired device
   is admitted at once; `lost: true` (`--lost`) is the word that it is gone whatever it held, for a
   device whose positions nothing else holds.
3. Fit the new disk at the same path, mounted, empty and of a filesystem the claim takes, and
   restart the node. It is claimed as a new device, with a new id and new slices: a removed id is
   tombstoned and never accepted again.
4. Its pool's target moves onto it, and placement groups move there with no plan asked for; wait
   for `moves 0` again.

**Check.** Read every object back (`tmdb-dataset-loader reclaim read`, or the bench's read-back).

**Rollback.** None needed before step 2. After it the old id is gone for good, and the new disk is
a device like any other.

## 17. Add a disk

**Keys.** A `storage.devices` entry, `{path, class}` with `slices` and, for a disk the kernel calls
rotational, a `journal` on an SSD of the node ([F91](../features/rotational-devices.md)); at least
one cpu in `resources.object_cpus`. In an inventory, devices are set per deployment, per group or
per node, a list taken whole (`shoaladm new --from <inventory>`'s Storage page edits them).

**Do.** Mount the disk, add it to the node's devices, and restart the node (`shoaladm upgrade`
restarts one node at a time with the leader last). The node claims it and its observation commits
it; its pool's target moves to it once the pool is ready there, and the placement groups whose
holders change move onto it, sixteen arriving on a device at once. Wait for `pool_status` to show
`moves 0`.

**Rollback.** Retire it ([18](#18-retire-a-disk)).

## 18. Retire a disk

**Do.**
1. `DrainDevice { device }` (`shoaladm admin "drain-device <id>"`). Its era ends: its placement
   groups move off it, copied from it while it serves its copies, and what they leave on it is
   released.
2. Follow `Devices` and `pool_status` until it holds nothing and its pool shows `moves 0`.
3. `RemoveDevice { device }`, refused by name while anything it holds is still read or arriving.
4. Take it out of the node's devices and restart the node.

**Rollback.** Before step 3, `ReweightDevice` back to its weight does not end a drain; a drained
device is drained. Add it again as a new device ([17](#17-add-a-disk)).

## 19. A node is down past its grace

**Keys.** `cluster.membership.auto_remove_after`, the grace; `Maintenance { node, suspend }` to
hold it.

**What happens.** A node called `Down` is held through its grace: nothing is rebuilt and its
devices' positions are marked missed by the writes they miss. Inside the grace it returns and is
caught up from those records. Past the grace its member expires into a removal plan, its devices
are retired with it, and every position they held is rebuilt on the pool's other devices, which the
pool's failure domains allow ([5](#5-automatic-removal-and-maintenance)).

**Do.** For planned work, `Maintenance { node, suspend: true }` before it goes, and `suspend:
false` once it is back. For a node lost for good, let the grace run, follow the plan and
`pool_status` until `stale 0`, and read every object back.

**A removed node returns** as [6](#6-a-removed-node-returns) has it: its identity is refused, so its
directory and its devices' directories are wiped and it joins as a new node, whose devices are new.

## 20. A pool is nearly full

**Symptom.** `pool_status` names the pool `short` with the devices at their reserve in
`short_of_space`, and `Readiness` carries it. A write that would stage on a device at its reserve
is refused before its commit; nothing fails after one for want of space.

**Do.** Any of:
- add devices ([17](#17-add-a-disk)), or move weight onto the emptier ones with
  `ReweightDevice { device, weight }` (`reweight-device <id> <weight>`);
- delete objects: a retired object's chunks are reclaimed once `reclaim_grace` (five minutes by
  default) has passed, and `buckets` (`BucketStats`) shows each bucket's objects and bytes fall.

**Never** shrink a pool's redundancy to make room: a pool's redundancy does not change on a running
cluster.

## 21. A scrub stopped with evidence

**Symptom.** `pool_status`'s scrub figures count chunks `corrupt`, `disagreed`, `lost` or
`behind`; each is logged by name. A read or a write of a stripe whose row is behind its chunks is
refused `Behind`, its message naming the row's sequence; a stripe declared lost is answered `Lost`.

**Do.**
- **Corrupt**: nothing. The chunk is set aside on its slice and rebuilt from a copy that verifies
  ([F89](../features/scrub-and-repair.md)); once rebuilt, the next deep pass finds nothing.
- **Behind**, which only a `force_recover` that lost a write leaves: decide whether to trust what
  the holders applied. `ResolveStripe { bucket, path, stripe, accept }` at the expected version the
  refusal named (`shoaladm admin "resolve-stripe <bucket> <path> <stripe> accept <sequence>"`)
  commits the label at least `k + f` holders agree on and marks the rest for recovery; it is refused
  if no label has that many. A repeat of the same operation is answered as the first.
- **Disagreed or lost**, or a stripe behind that nothing agrees on: `resolve-stripe … lost
  <sequence>` declares it lost on its row; the object's reads of it answer `Lost`, and the object is
  written again or deleted.
- To check one device or one bucket again, narrow a scrub: `shoaladm admin "scrub <pool> deep device
  <id>"`, or `bucket <name>`, or `slice <id> <index>`.

**Rollback.** None: an accept and a loss are committed on the stripe's row and never undone.
