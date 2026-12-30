# Configuration

Shoal is configured by a `Conf` struct (`shoal-core/src/server/conf.rs`), which can be built
either from a YAML file or programmatically with builder methods. The server takes it once,
at `ShoalPool::start`, and clones it into every shard.

## Sources and precedence

```rust
Config::builder()
    .add_source(config::File::with_name(path).required(false))
    .add_source(config::Environment::with_prefix("shoal"))
    .build()?
```

`shoal-core/src/server/conf.rs:269-278`

Two things follow from this:

- The config file is **optional** (`required(false)`). A missing or misnamed `shoal.yml`
  produces defaults, not an error. A typo in the filename is silent.
- Environment variables prefixed `SHOAL_` override file values.

Unknown keys are rejected inside `resources`, `networking`, `auth` and `cluster`, which are
`deny_unknown_fields` — see [below](#the-exluded_cores-typo--fixed). Since
[F85](../features/devices-and-pools.md) they are rejected directly under `storage` too, and in a
device, as they are in a pool since [F80](../features/object-wire.md), so `storage.device:` is an
error rather than a node with no devices. Everywhere else they are still ignored rather than
rejected, so a misspelling outside those blocks, inside `storage.default` or a table's settings for
one, is still silently dropped.

## The full schema

```yaml
resources:
  cores: 16                          # optional; default is all usable cores
  exclude_cores: [28, 29, 30, 31]    # optional
  memory: "4Gi"                      # REQUIRED if `resources` is present; every shard's own budget
  node_memory: "8Gi"                 # optional; the most the process may hold, judged by its resident memory (item 149)
  object_cpus: [1]                   # optional; one object executor a cpu, never a shard's (F85); required with storage.devices
  object_memory: 256MiB              # default; what object buffers may hold, carved out of node_memory before the rows'
  # object_cache: 2GiB               # an eighth of node_memory unless set, on a node with devices (F107), 0 for none; the units object reads verified, held to answer a read again without its device (F102)
  # scan_memory: 64MiB               # eight mebibytes a shard unless set (F125), none with scans off (F118); every scan page's buffers drawn from it; never under the largest row admitted and 64 KiB (F135)
  io_worker_cpus: own                # default; where every shard's io_uring workers and blocking thread run: own, control, spare or a list of cpus (F139)

networking:
  interface: "127.0.0.1"             # default
  port: 12000                        # default
  max_frame_bytes: 67108864          # default; 64 MiB; every member of a cluster names the same, or its peers refuse its links (#378)
  query_deadline: 10s                # default; how long a bundle may take in all
  max_queued_queries: 65536          # default; messages one shard may have waiting before a query to it is shed
  rto_min: 5ms                       # default; the least a client's connection waits to send lost data again, until it carries an object (TCP_RTO_MIN_US, #304); 0ms the kernel's
  object_congestion: null            # default, the host's; the congestion control a client's connection runs under once it carries an object (TCP_CONGESTION, F112), bbr before F113
  # link_speed: 2.5Gbit              # the most any link but loopback carries; each read from its interface and held to this, a gigabit where one reports none (F177)
  tls:                               # optional; omitting it serves plaintext
    cert: "/etc/shoal/server.pem"    # certificate chain, leaf first
    key: "/etc/shoal/server.key"     # the private key for that chain

auth:                                # optional; omitting it requires nothing
  required: true                     # default false; naming users refuses the start without it
  mechanisms: ["SCRAM-SHA-256"]      # default; the only one that can be selected today
  iterations: 4096                   # default; PBKDF2 rounds for a password named below
  users:
    reader:
      password: "hunter2"            # derived at startup, then dropped
    service:
      scram_sha_256:                 # what a deployment with no password on disk writes
        salt: "mreM7hc9ajmfASxDVtMmYA=="
        iterations: 4096
        stored_key: "mclPl9SbAkgUFigfCfZXDextXlX9lbyXp2EkZKstVVg="
        server_key: "1nuhjMmXMbqkuTxZEZzCClfB/wX0AfVCw/pPihZ48Io="
  grants:                            # what each principal may do to each table (F77)
    reader:
      tables:
        Movie: [read]                  # read, write, or both; nothing implies the other
      buckets:
        Posters: [read]                # a bucket the schema declares, by its marker (F79)
    service:
      tables:
        "*": [read, write]             # every table the schema serves

tracing:
  level: Info                        # Trace | Debug | Info | Warn | Error | Off
                                     # RUST_LOG overrides this, per target
  remote:                            # optional; omit for stdout only
    Otlp:
      endpoint: "http://127.0.0.1:4318/v1/traces"   # the full URL, path included
      headers:                                      # optional
        X-Scope-OrgID: Shoal                        # the tenant, on a multi tenant collector
      timeout_secs: 10               # optional, how long one export may take
      batch_delay_ms: 1000           # optional, how often spans are shipped
      max_queue_size: 8192           # optional, spans queued before new ones are dropped
      sample_ratio: 0.001            # optional, fraction of traces exported; default all of them
  metrics:                           # optional; derived from `remote` when omitted
    endpoint: "http://127.0.0.1:4318/v1/metrics"    # the full URL, path included
    headers: {}                      # optional
    interval_secs: 10                # optional, how often recorded metrics are shipped
    timeout_secs: 10                 # optional, how long one export may take

storage:
  default:
    filesystem:
      latency_sensitive:
        path: "/opt/shoal"
        # media: solid_state         # rotational or solid_state, over what the kernel says of the root's device (F175)
        buffer_size: 512             # floor; bytes, or "4KiB" style strings
        max_buffer_size: "256KiB"    # ceiling the staging buffer sizes itself up to
        write_behind: 128
        intent_log_size: "10MiB"
        durability: Fsync            # Fsync (default) or Async
      throughput_sensitive:
        path: "/opt/shoal"
        buffer_size: "128KiB"
        write_behind: 4
        archive_pass_bytes: "16MiB"  # what one archive pass copies before it yields (O74)
        archive_pass_interval: 1m    # least time between the starts of two archive passes
        archive_pass_live_percent: 50 # an archive at least this live is left alone by a pass; 1-99 (O74)
        fragment_min_bytes: "4KiB"   # a sorted partition this large takes a merge as a fragment (F61)
        fragment_max_chain: 16       # fragments before it is written whole again; 0 for never (F61)
        max_record_bytes: "1MiB"     # a sorted partition past this is written in pieces this large (F133); at least 64 KiB
      map:                           # the archive map, paged (F76); per table, per shard
        delta_entries: 16384         # changed partitions held in memory before a flush into a run
        page_cache_bytes: "2MiB"     # index pages kept cached; below one page caches none
        scan_cache_bytes: "1MiB"     # index pages walks read ahead, apart from the cache (item 392, O181); below one page none
        filter_bits: 10              # bits a key of each run's filter; 0 keeps none
        merge_ratio: 4               # how much larger a run is than the one above before they merge
  flush_interval: 1ms                # longest a busy shard leaves a staged write unwritten
  loop_poll_budget: 100us            # longest a busy shard's loop runs past its last poll of its rings; null for its timer
  tables:                            # per-table overrides, keyed by table name
    movies:
      FS:
        latency_sensitive:
          path: "/mnt/fast"
  pools: {}                          # storage pools, by name; see `#### pools and buckets` below
  buckets: {}                        # which pool each bucket stores its objects in
  volumes: {}                        # which attached pool each volume set stores in (F198; none declared before M30)
  trees: {}                          # which attached pool each file tree stores in (F198; none declared before M36)
  devices:                           # this node's pool devices (F85); see `#### devices` below
    - {path: /mnt/nvme1/shoal, class: ssd}
cluster:                             # absent: a standalone node. see `### cluster` below
  bootstrap: true
scans:                               # optional; what this node does for a scan's pages (F116). see `### scans` below
  enabled: true                      # default
  pages_in_flight: 2                 # default; at each latency level (F178)
  # ceiling, trickle, device_time, device_reads and link_share moved to levels.bulk (F175): set here, the start is refused
  # link_speed moved to networking.link_speed (F177): set here, the start is refused
  # stall_after: 30s                 # a scan's answer its client takes none of for this ends the connection (item 380)
  poll_budget: 40us                  # default; past this since its shard's last io poll a scan's step ends its poll, null for the timer alone (O224)
levels:                              # optional; what each latency level takes of a device and a link (F175). see `### levels` below
  bulk:
    hold: 5ms                        # default; a solid state device stays shut to Bulk this long after Standard or Critical I/O; above 0 and at most 1s (item 534)
    device_time: 75ms                # default; Bulk's floor while shut, a device's busy time a second (F128); a rotational device's share
    depth: 16                        # default; Bulk's reads in flight on a device at once, never under 4 (O146, O155)
    link_share: 25%                  # default; of each link's speed, every Bulk scan answer leaving by it together (F147, F177)
    disk:                            # a rotational device's pace, kept as F119's whatever else uses it
      ceiling: 100MiB                # default; a second, every shard's Bulk reads of one device together
      trickle: 2MiB                  # default; a second, while a Standard or Critical read is in flight on the device
```

### resources

`cores` caps how many shards are started. If unset, Shoal uses every usable CPU.

Two cores are always excluded from consideration:

```rust
let online = CpuSet::online()?
    .filter(|location| location.cpu != 0)
    .filter(|location| !self.exclude_cores.contains(&location.core));
```

`shoal-core/src/server/conf.rs:49-53`

CPU 0 is unconditionally reserved. The comment calls it "the coordinator cpu", though in
practice there is no separate coordinator process — see
[Request Lifecycle](../architecture/request-lifecycle.md) for what actually coordinates.

`memory` is the shard-wide budget that drives eviction: **each shard's own**, so a node holds up to
its shard count times it. It accepts human sizes (`"4Gi"`, `"512MiB"`) via a custom deserializer.
`node_memory`, optional, is a budget for the whole node, judged against the process's resident
memory as the kernel reports it: every shard reads it at most four times a second, and a process
past it has every shard evict. A shard's rows are also held to the smaller of `memory` and its
share of `node_memory`. A deployed node's file sets it from the inventory's `memory`
([Resolved #149](../appendix/resolved/node-memory-budget.md)).

`object_cpus` names the cpus a node's object executors run on, one executor a cpu
([F85](../features/devices-and-pools.md#configuration)). Object work never runs on a table shard
([X9](../object-storage/table-latency.md#recommendation)), so each cpu named is taken off the
shards' candidates before they are chosen, one thread at a time: its sibling stays a shard's. It is
refused by name (`ObjectCpuRefused`) when it is cpu 0, the control cpu, a shard's, not online or
named twice; it is judged as a shard's cpu is, by whether it is online, and not by the starting
thread's affinity. A cluster node may name its control core's other thread, which the control
thread's whole-core reservation leaves idle, as the lab names cpu 1. A `cores` the cpus left cannot
meet is refused, and so is a node with `storage.devices` and no object cpu; a node with neither
runs no object executor.

`io_worker_cpus` names where every shard's io_uring workers run, and its glommio blocking thread
with them ([F139](../features/io-workers-off-the-shards.md)). A ring hands what the kernel cannot
complete inline, every WAL batch's `fdatasync` among it, to an io-wq worker. That worker takes its
shard's cpu unless told otherwise, and preempts the shard's loop for as long as it runs
([O147](../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)). It
takes one of four forms:

- `own`, the default, leaves each on its shard's cpu, with every blocking thread on one shard's.
- `control` is the cpus the node keeps from its shards. On a cluster node that is the control
  core's threads, or the control cpu alone under `control_core_shared`. On a standalone node it is
  cpu 0 and its sibling where no shard took it.
- `spare` is every online cpu no executor of the node runs on, off cpu 0 and the excluded cores, or
  `control` where none is left.
- A list names the cpus.

A cpu named twice, not online or a shard's is refused by name (`IoWorkerCpuRefused`). A shard's is
refused because Linux 7.0 leaves a worker on its own executor's cpu when the set holds it. The set
is judged as object cpus are, by whether it is online, and proved on a probe ring before any
executor starts, so a kernel before 5.14 or a cpu the node's cgroup forbids refuses the start by name
(`IoWorkerCpusUnplaced`).

**`own` is the default because moving them was measured and lost** (2026-11-10). On the lab's Zen1
hosts `control` and `spare` cut a shard's time runnable off its cpu tenfold. They also cut the cell's
inserts to 0.75 times and raised its insert p99 1.5 times. A sync goes through the hardware queue of
the cpu that sends it, and five shards' syncs sent from two cpus went through two of the 970 EVO's
eight queues
([O171](../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues)).
A drive that writes through, as europa's Optane does, lost nothing.

`object_memory`, 256 MiB unless set, is what object buffers may hold, split over the object
executors, and each executor's 16 MiB of registered I/O memory is counted beside it. On a node
with object cpus, both are carved out of `node_memory` before the shards' share of it is, so a
shard's rows are held to the smaller of `memory` and ~~`(node_memory − object_memory − 16 MiB a
cpu) / shards`~~ `(node_memory − object_memory − object_cache − 16 MiB a cpu) / shards` since
F102, and a node where that leaves the rows nothing is refused at start. A draw that
does not fit waits up to 250 ms and is then shed `Budget`, a code a caller retries on.

`scan_memory`, ~~four~~ eight mebibytes a shard unless set ([F125](../features/page-reads-in-runs.md))
and none on a node whose `scans.enabled` is false,
is what a node's scans' pages may hold, every buffer drawn from it before it is allocated
([F118](../features/scan-budget.md)). It is carved out of `node_memory` beside object work's, so a
shard's rows are held to the smaller of `memory` and `(node_memory − object work's − scan_memory) /
shards`, and a node where the two leave the rows nothing is refused at start, whether or not it runs
object work. A draw that does not fit waits up to 250 ms and is shed `Shedding`; a page that needs
more than the whole budget is refused `ResponseTooLarge`. Since [F135](../features/scan-budget-floor.md)
the budget is **never less than the largest row the node admits and a row's slack of 64 KiB**: its request
body bound, `networking.max_request_body_bytes` or `max_frame_bytes`, about 64 MiB at the defaults, and on a cluster
node its `max_frame_bytes` ([Resolved #378](../appendix/resolved/update-row-bound.md)). An update that would grow a
row past that bound is refused `RowTooLarge`, so no row is larger, on a cluster once wire 25 is activated. A default
or a named budget under that is raised to it, said once at the start, so lowering the frame is what lowers
it. Its waiting draws are served in turn, ~~the first to wait~~ by their latency level, then in the order they came
([F178](../features/latency-levels-places-and-budget.md)), a lower level's draw passed over for 10 ms served next: the
draw served next waits up to 10 s for its room, or until its page is given up, and the draws behind it are shed at
their 250 ms.

`object_cache`, ~~none unless set~~ an eighth of `node_memory` unless set on a node that claims
devices since [F107](../features/cache-default-share.md), `0` for none, is what the units object
reads verified may be held in, shared over the object executors by the slices each owns
([F102](../features/read-unit-cache.md)). A node past its memory has its caches give units back
before any shard evicts a row. It is carved
out of `node_memory` beside `object_memory`, and a reader's read of units held at a label it asks
for is answered without the device. A node holds
only what it reads, the gets it coordinates and the reads other nodes ask of its slices, and a
cache gains in proportion to how much of that it holds. On the lab one that held all of it ran
gets at one in flight 1.25 to 3.1 times as fast, and a node's peak memory rose by what it held.
One that held almost none of it cost at most 2% of a get's rate
([F102's figures](../features/read-unit-cache.md#performance)).

> **`memory` has no serde default.** It is the one field in `Resources` without a `#[serde(default)]`
> or a default function (`shoal-core/src/server/conf.rs:22-24`). If you write a `resources:`
> block and omit `memory`, deserialization fails outright. Omitting the whole `resources`
> block is fine — `Conf` marks the field `#[serde(default)]` — and gives you a memory budget
> of **0**, which means eviction triggers immediately and constantly.

### networking

Every shard binds the same address (`shoal-core/src/server/shard.rs:356`). See
[Thread per Core](../architecture/thread-per-core.md#accepting-connections) for how that
works and what it means for which shard receives your query.

~~`Networking::to_addr` prints to stdout as a side effect of formatting the address — a leftover
debug line, so you get a "listening on" message per shard.~~ It no longer does
([Resolved #17](../appendix/resolved/leftover-printlns.md)). The address the shards actually
bound — which differs from the configured one when `port` is `0` — is what `ShoalPool::ready`
and `ShoalPool::bound_addr` return ([F36](../features/cluster-harness.md)).

**Unknown keys in this block are refused.** That is deliberate and it is newer than the rest of the
section: a misspelled `tls:` key under a block that ignored it would produce a server that starts,
listens, and serves every query in clear, with nothing anywhere saying so
([F14](../features/encryption-in-transit.md)).

#### networking.max_frame_bytes

**The largest frame this node reads or writes**, 64 MiB by default, which a client learns at its hello
([F10](../features/framing-and-protocol-evolution.md)). A client's bundle no longer than it, or than
`max_request_body_bytes` where a standalone node streams one past it
([F73](../features/bodies-across-frames.md)), is the largest row the node admits, and the scan budget never goes
under it ([F135](../features/scan-budget-floor.md)). An update that would grow a row past it is refused
`RowTooLarge` ([Resolved #378](../appendix/resolved/update-row-bound.md)).

**Every member of a cluster names the same frame.** Each peer link refuses a peer naming another, by name
(`PeerFrame`, `FrameMismatch`), on the control, replication and object lanes alike, a joiner's included: a row one
member admits has to fit every copy's scan budget, and replication frames its appends at its own bound. So a frame
is changed with every member of the cluster stopped; a member started again alone at another frame keeps its peers
but none of its links, and its copies fall behind until it names the cluster's frame again. `shoaladm` renders no
frame, so a deployed cluster runs the default on every node.

#### networking.query_deadline

**How long a bundle may take in all**, ten seconds by default, on a standalone node as on a
cluster one ([F41](../features/read-consistency.md)). The budget a split query's gather, a
forward to another node and a strong read's barrier and application waits all share, measured
from the moment the bundle's last byte came off the socket. A query still owed an answer when it
runs out is answered `Timeout` once, in its own table variant, and the state waiting for it is
released; before this existed a share that never arrived held its client forever
([Resolved #33](../appendix/resolved/gather-expiry.md)). A bundle may name a shorter budget of
its own through the client's `SendOptions::deadline` and never a longer one. Written the way
`cluster.primary_failover_after` is: `500ms`, `2s`, `1m`.

#### networking.max_queued_queries

**How many messages may wait on one shard's queue before a query routed to it is shed**,
sixty-four thousand by default ([Resolved #15](../appendix/resolved/shard-mesh-admission.md)).
The admission bound on the shard mesh: the shard that accepts a client's bundle judges each
query's shards as it routes it, and a query with a share bound for another shard whose queue
already holds this many messages is answered `Shedding` at once, in its own table variant,
and never enqueued. The channel between shards is not bounded - a send between shards that
blocked would be a deadlock - so this is a bound on what clients may put on it, and the
traffic between shards is bounded by what was admitted. A share for the accepting shard
itself is never shed, since that shard's loop is the one draining its queue. A client with a
retry asks again; nothing ran. The count is of every message on the queue, not only queries,
so a shard busy with releases and loads sheds sooner than one busy with clients alone. At the
frame bound the default is a few gibibytes of queued queries at most.

#### networking.max_pending_writes

**How many writes one table on one shard may hold waiting to be made durable**, sixty-four
thousand by default ([Resolved #15, the remainder](../appendix/resolved/backlog-bounds.md)). An
insert, delete or update arriving at a table whose queue of unacknowledged writes already holds
this many is answered `Shedding` before it is committed, so a device that cannot keep up turns
writes away rather than growing the queue by arrival rate times fsync latency. It also bounds
the burst of answers a log rotation releases. A cluster node's writes do not use this queue and
are bounded by `cluster.replication.pending_bytes` instead.

#### networking.max_parked_queries

**How many queries one table on one shard may hold parked on partition reads**, sixty-four
thousand by default. A query that needs a partition from disk while this many are already
waiting is answered `Shedding` before it parks or asks for a read. A query already parked on
one of its partitions is never shed at the next, and a query answered from memory never parks,
so a slow disk sheds only reads that would have waited on it.

#### networking.max_queued_replies

**How many answers one client connection may owe before it stops being read**, 8,192 by
default. Nothing is refused: the connection's read relay waits until its write relay has
drained below this, so a client that stops reading its answers is pushed back on by TCP
rather than having every answer held for it. At the frame bound this is also a byte bound.

#### networking.rto_min

~~**The least a client's connection waits before it sends lost data again**, 5 ms by default, set on
every connection a shard accepts as `TCP_RTO_MIN_US`.~~ **Removed the day it was added** (2026-10-23).
A client's connection keeps the kernel's 200 ms:
- a pooled connection idles a few milliseconds between gets at one in flight;
- a connection idle past its retransmission timeout restarts its congestion window;
- so with a 5 ms floor each answer went out in slow start again, and 64 KiB gets at one in flight
  across hosts ran 0.61 times as fast.

~~Only the replication and control lanes take a floor, `cluster.transport.rto_min`, 5 ms by default.~~
**Reinstated the same day for a connection until it carries an object**: the floor on the lanes of
rounds alone took their tail off and left the table reads', whose answers to a client are lone
segments too. A shard reads the kernel's minimum at the accept and sets `networking.rto_min`, and
the connection's first object operation gives the kernel's back, since an object's answer is bulk.
The replication and control lanes take `cluster.transport.rto_min`. So kept, the table reads' p99.9
beside a full link was 14.1 ms where it was 111, and no arm of the comparison moved.
A round's frame is one segment, whose loss the kernel probes only after two round trips and the
minimum. Beside gets that filled a 1 GbE link, a table's strong reads across hosts had a p99.9 of
111 ms at the kernel's 200 ms and 13 to 14 ms at 5
([Resolved #304](../appendix/resolved/lone-frame-loss-probe.md)). It takes 2 ms to 200 ms, what the
kernel takes, or `0ms` for the kernel's own, and needs Linux 6.15 or later.

#### networking.object_congestion

**The congestion control a client's connection runs under once it carries an object operation**,
~~`bbr` unless named~~ the host's unless named since [F113](../features/slow-start-after-idle.md), set
as `TCP_CONGESTION` at the connection's first object frame; null leaves the host's. An object's
answers come in bursts with idles between them, and under cubic a connection idle past its
retransmission timeout starts its next burst from a window of ten segments again. BBR keeps the
window it measured, which took
[O131](../appendix/optimizations.md#o131-a-puts-tail-at-one-in-flight-across-hosts-is-twice-as-long-under-tls)'s
put tail at one in flight across hosts; across hosts it also resent 15 to 29 times the segments
where gets met at one link, so a deployment keeps windows with its hosts' setting instead (F113). A
connection that carries no object keeps the host's.

A node not running as root may take only a congestion control whose module is loaded and that its
host allows (`net.ipv4.tcp_allowed_congestion_control`). shoaladm's unit loads ~~`tcp_bbr`~~ the one
an inventory names and allows it before each node starts; a host that refuses it leaves every
connection the host's, and says so once in the node's log. A name is lowercase letters, digits and `_`, at most fifteen, or the start
is refused by the key's name. A client asks for the same on its end
(`ShoalBuilder::object_congestion`), and every object lane by `cluster.transport.object_congestion`
([F112](../features/object-congestion.md)).

#### networking.link_speed

The most any link but loopback is taken to carry, `"1Gbit"`, `"2.5Gbit"` or `"2500Mbit"`; none unless set
([F177](../features/latency-levels-at-a-link.md)). A node reads each interface's speed at its start
(`/sys/class/net/<if>/speed`) and paces a Bulk scan's answers leaving by it at `levels.bulk.link_share` of that
speed ([F147](../features/scan-link-pace.md)). This caps what is read: a link is taken at the lesser of its
interface's reading and this, at this where its interface reports none (`-1`, as `docker0` does), and at a gigabit
where neither says. Set it where the narrowest link is beyond the node's own, as a client's gigabit port behind a
node on 2.5 GbE, or where an interface reports more than it carries, as a container's veth reports 10 Gbit/s.

A speed set too high changes nothing, since every interface's reading is lower. One set too low holds Bulk scans to
a share of it, and slows them alone: a Standard or Critical scan's answers are never paced. Until F177 it was
`scans.link_speed`, which stood in for every interface's reading; set there now, it refuses the node's start,
naming this key.

#### networking.tls

**Omitting this block serves plaintext**, which is what every deployment before
[F14](../features/encryption-in-transit.md) was and what the benchmark config still is. The same
shape `auth` has, and for the same reason: a capture taken against an encrypted server and one
taken against a plaintext server are not the same measurement, so encryption has to be something a
deployment opts into rather than something it gets.

Both fields are required when the block is present, and both are PEM files. The certificate is the
chain leaf first; the key is the private key for it.

**This needs the kernel's TLS module.** Shoal hands the negotiated keys to the kernel and lets it do
the record layer, which is what keeps the response read copy-free — see
[F14](../features/encryption-in-transit.md) for why that matters. Two consequences for a
deployment:

- the kernel needs `CONFIG_TLS` (it is a module on most distributions);
- **`setsockopt` does not autoload it**, so `modprobe tls` has to have run. A machine that has never
  used kTLS answers `ENOENT`, and a server configured for TLS on such a machine **refuses to
  start** rather than falling back to plaintext.

Make it persistent with `echo tls > /etc/modules-load.d/shoal.conf`.

A client reaches such a server with `Shoal::with_options`, naming the authority it trusts:

```rust
let client = Shoal::<MyDbClient>::with_options(
    "shoal.internal:12000",
    ClientOptions::new().tls(TlsClientOptions::new("/etc/shoal/ca.pem")),
)
.await?;
```

There is deliberately no system root store: the client trusts the authority named here and nothing
else. `TlsClientOptions::server_name` overrides which name the certificate is checked against, for
the case where a deployment connects by address to a certificate carrying a hostname.

### auth

**Omitting this block requires nothing of a client**, which is what every deployment before
[F12](../features/authentication.md) was and what the benchmark config still is — `shoal.yml` in
the repository root has no `auth` block on purpose, because turning it on would change what the
[frozen baseline](../performance/baseline.md) measured.

Setting `required: true` refuses every client that cannot do a mechanism this server accepts,
including one built before authentication existed. A client opts in with
`Shoal::with_credentials` rather than `Shoal::new` — see [The Client](../api/client.md).

Each user is spelled one of two ways, and the difference is where the password lives:

- **`password:`** is derived into a salted, iterated credential when the config is read, and the
  password is dropped. The server does not hold it afterwards. The *file* still does.
- **`scram_sha_256:`** is that derivation written out, so nothing on disk is a password. Generate
  one with `cargo run --example scram_credential -- <username>`, which reads the password off
  stdin and prints the block to paste in. A user that names both takes the derivation.

`stored_key` is not a password and cannot be turned back into one, but it **can** be replayed as a
login by anything that reads it. A config file carrying one wants permissions on it.

A user that names neither is a config error and refuses to start, naming the user.

**Users without `required: true` refuse the start**, naming them and the setting
([Resolved #421](../appendix/resolved/users-require-authentication.md)). A server that requires
nothing asks no connection to authenticate, a client offering credentials included, so its users
could never sign in and every connection would hold every table whatever the grants say.

**On a cluster, `required` is the bootstrapper's to set.** It is committed with the cluster's
policy, and a member whose own `required` is false is refused by name where the bootstrapper's was
true, when it joins and when it restarts
([Resolved #478](../appendix/resolved/cluster-requires-authentication.md)). A cluster bootstrapped
before that fix committed none, and holds no member to it.

`iterations` is the PBKDF2 cost, paid by the server once per connection. Raising it raises time to
first query — the pool opens ten connections before it is idle — rather than the cost of an offline
guess against a file an attacker has to have stolen first.

`grants` says what each principal may do to each table ([F77](../features/authorization.md)),
by the name the schema spells the table or `*` for every one of them, as `read`, `write` or both
(`all` reads as both). **A principal it does not name may do nothing**, so a server that requires
authentication and grants nothing answers every query `Unauthorized` - to every principal but a
cluster's `admins`, which hold every table. A grant on a table the schema does not serve refuses
the start by name. Since [F79](../features/bucket-schema.md) `buckets` grants a bucket the schema
declares the same way, by its marker's name or `*`, and a table grant naming one of a bucket's
generated tables refuses the start, naming the bucket to grant on instead: those tables are reached
through their bucket alone, and a client's query of one is refused whatever it was granted. Without `required: true` no connection has a principal, so the grants hold
nobody, and such a server names no users. A standalone server reads them once, at its start. On a cluster node they are the seed
only: the bootstrapping node's commits them into the cluster's policy, a joiner's are ignored as its
`cluster.admins` are, and from then on the `grant` and `revoke` admin operations change them on
every node at once.

### tracing

The section is only as live as the binary reading it: `trace::setup` installs a **global**
subscriber and the application has to call it. The bundled example does, and so does
`shoal-workload` since [F34](../features/benchmark-tracing.md), which is what makes this section
configure a benchmark capture. The tests still install nothing, so this section is
inert for them. It is for `shoalctl` too, whose [log](../operations/shoalctl.md#the-log) has a level of its own ([item 69](../appendix/known-issues.md)).

`RUST_LOG` overrides `level` **entirely**, per target, and is what makes an export problem
diagnosable — the OTLP exporter reports every step of a POST at `DEBUG` on its own targets:

```bash
RUST_LOG=info,opentelemetry-otlp=debug,opentelemetry-sdk=debug,opentelemetry-http=debug
```

Two settings are easy to get backwards. **`level` is what costs and `sample_ratio` is what the
collector sees.** A sampler decides after `tracing` has built the span, so it bounds the export and
not the work; `#[instrument]` defaults to `INFO`, so `level: Info` puts a registry slab insert per
query on three per-query callsites in the server. Turn `sample_ratio` down to protect the collector,
and `level` down to protect throughput.

`metrics` may be omitted. With `remote` set, the metrics endpoint is derived from it by swapping
`/v1/traces` for `/v1/metrics`, carrying the tenant header across, because a collector serves both
on one host and port. An endpoint whose path is not the one that rewrite recognizes derives nothing
rather than guessing at a URL. Set the block explicitly when the two sinks are not on one host.

`Grpc: "<endpoint>"` is still accepted where `Otlp:` goes. It never spoke gRPC — it is the old name
for the same OTLP over HTTP exporter — and it widens into an `Otlp` sink with every other field
defaulted.

See [Observability](../operations/observability.md) for what is instrumented and how to read it.

### storage

Storage settings are resolved per table, falling back to the default:

```rust
match conf.storage.tables.get(R::name()) {
    Some(TableSettings::FS(table_conf)) => Ok(table_conf.clone()),
    None => Ok(conf.storage.default.filesystem.clone()),
}
```

`shoal-core/src/server/tables/storage/fs.rs:306-314`

The lookup key is the table's `name()`, generated by the derive macro from the struct name.

#### Two writer profiles

The filesystem engine splits its configuration in two, matching the two very different IO
patterns it has:

| Profile | Used for | Default buffer | Default write-behind |
| --- | --- | --- | --- |
| `latency_sensitive` | The intent log, the archive map, the map's own intent log | 512 B | 128 |
| `throughput_sensitive` | ~~Archives (compacted partition data)~~ **the archive map's intent log only** — see below | 128 KiB | 4 |

`shoal-core/src/server/tables/storage/fs/conf.rs:19-26`, `:96-102`

The intent log is on the critical path of every write, so it uses small buffers and deep
write-behind: get the bytes moving, keep queue depth high. Archives are written in bulk by a
background compactor where per-write latency is irrelevant, so they use large buffers and
shallow queue depth.

> **The second row is what the settings are *for*, not what they currently reach.**
> `ArchiveMap::get_active_writer` builds the archive writers with no `with_buffer_size` and no
> `with_write_behind` in either branch (`.../fs/map.rs:415`, `:433`), so the archives themselves are
> written at glommio's defaults and `throughput_sensitive` governs only the map's own intent log
> (`:403`). Filed as [item 71](../appendix/known-issues.md) and as
> [O33](../appendix/optimizations.md); the sweeps at
> [Configuration and what each setting is worth](../performance/configuration.md) are expected to be
> flat until it is fixed, and that flatness is the evidence.

`intent_log_size` is the rotation threshold — once the active intent log exceeds it,
compaction is triggered ([Compaction](../storage/compaction.md)). It defaults to 10 MiB.

#### The archive map

`map` sits beside the two profiles and bounds what a table's archive map holds in memory on each
shard, since the map is paged ([F76](../features/paged-archive-map.md)). A tmdb node of six shards
and three persistent tables holds eighteen maps, so each setting is multiplied by that.

| Setting | Default | What it does |
| --- | --- | --- |
| `delta_entries` | 16384 | Changed partitions held in memory before they are flushed into a run, about 90 bytes each. A job's repoints can carry it past this by the partitions they touched |
| `page_cache_bytes` | `2MiB` | Index pages a map keeps cached; a cold read whose page is not here costs one more device read. Below one page caches none |
| `scan_cache_bytes` | `1MiB` | Index pages a map keeps for its walks' read ahead, apart from `page_cache_bytes` so a scan never evicts what lookups cached: a walk's cursor reads sixteen pages at once past its range and its next pages take theirs from here, each page read once a walk ([Resolved #392](../appendix/resolved/scan-map-reads-paced-and-read-ahead.md)), a scan's only through the tablets its own page reads and never past the last of them ([O181](../appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss)). Below one page there is no read ahead, and every walk page reads its own range |
| `filter_bits` | 10 | Bits a key of each run's Bloom filter, about one key in a hundred a run let through. The one part of the map that grows with it; `0` keeps none, and every lookup of a key a run does not hold then reads a page |
| `merge_ratio` | 4 | Runs are merged while the newest times this is at least the next; higher writes less and leaves more runs to look through |

`Stats.archive_map_bytes` reports what a node's maps hold.

`flush_interval` sits beside `default` and `tables` rather than inside a profile, because it is
the shard's and not a table's. A shard writes out every table's partly filled staging buffer
whenever its queue drains, which is what batches writes that arrived together. A shard whose
queue never drains also writes them out once this long has passed since it last did, so a write
waits at most about this long before it is submitted. It defaults to `1ms` and takes the
`500ms`/`5s` form every duration here does. `0ms` writes them out after every message, which
gives up the batching. Before it existed, that wait was unbounded
([Resolved #36](../appendix/resolved/staged-tail-deadline.md)). It applies to a standalone
node's intent logs; a cluster node's WAL has a writer of its own.

`loop_poll_budget` sits beside it, and is the shard's too. A shard's loop takes its next message without
suspending while one is held, and what it hands work to runs only once it yields: its intent logs' writes and
syncs, its connections' relays and its timers. Once this long has passed since its executor last polled its rings,
the loop yields between two messages and the rings are polled before any queue runs again. It defaults to
`100us`, and `null` leaves the loop to its queue's preempt timer, 100 ms, which in a burst held a write's answer
until the queue was empty. `0us` is refused by name. A message taken at Critical also has its staged writes written
out after it, whatever `flush_interval` says
([Resolved #547](../appendix/resolved/log-io-held-by-a-burst.md)).

`buffer_size` is a *floor*, and `max_buffer_size` is the ceiling above it. At startup the floor is
rounded up to at least one block of the backing device's direct IO alignment, because every write to
the intent log has to be block aligned. Setting it below the device block size therefore has no
effect, and setting it small costs write amplification at low load — see
[pad regions](../storage/intent-log.md#pad-regions).

Between the two, the writer sizes each staging buffer to hold about **eight** of the widest record
the previous one held ([F23](../features/self-sizing-staging-buffer.md)). So a table with 8 KiB rows
gets a 64 KiB buffer without being told to, and a table with kilobyte rows gets an 8 KiB one.

~~Setting it below your **row** size costs more than that: a record larger than the buffer is
never batched with another one, so every insert becomes its own aligned write and its own DMA
allocation. If your rows are wider than a few kilobytes, this is the first setting to move.~~
~~That advice is read from `StreamWriter::prep` and not from a measurement.~~ ~~It is measured now,
and it needs one correction: setting the buffer merely *above* your row size is not enough. Size
this to a **multiple** of your widest row, not just past it.~~ **The writer does that itself now.**
The measurement is what chose the multiple: the sweep at 8 KiB rows shows a buffer holding two
records is worth nothing over one holding none, and the gain arrives where 8 to 32 records share a
write — **1.22×** at 64 KiB rows ([F22](../features/row-size-benchmarks.md), captured as
`f22-row-size`).

**`max_buffer_size` is the one still worth setting**, and only if your rows are wide. It defaults to
256 KiB; above it the writer is back to one record per DMA write and one DMA allocation per insert,
which is exactly the behaviour the paragraph above describes. It is also the memory bound on the
staging half of the write path — a writer may hold up to `write_behind + 1` buffers of this size at
once, per table, per shard, and `write_behind` defaults to 128. Setting it equal to `buffer_size`
turns the sizing off and gives back the old allocation exactly. See
[Row size and what it costs](../tables/row-size.md) and
[Tuning](../operations/tuning.md#if-your-rows-are-wide).

#### `durability`

How durable a write has to be before its response is released to the client.

| Value | Acknowledgement means | Trade-off |
| --- | --- | --- |
| `Fsync` (default) | The record has been `fdatasync`ed | Survives power loss. Adds a device round trip, amortised by group commit under load. |
| `Async` | The kernel has accepted the write | Faster. A write can be acknowledged and then lost to power loss, since it may still be in the drive's volatile cache. |

Only one `fdatasync` is in flight at a time, so concurrent writes group commit behind the one
already running and the per-write cost falls as load rises. An isolated write still pays the
full round trip.

> The filesystem underneath matters more than this setting. btrfs is copy-on-write and commits
> a log tree on every `fdatasync`, which makes it a poor host for a write-ahead log; ext4 or
> XFS on a drive with power-loss protection is substantially faster. btrfs also silently falls
> back to buffered IO for a misaligned O_DIRECT write where ext4 and XFS return `EINVAL`.

> `FileSystemThroughputWriterConf::write_behind` is a *count*, but is annotated with
> `deserialize_with = "utils::deserialize_byte_size"`
> (`shoal-core/src/server/tables/storage/fs/conf.rs:116-118`). It works, but it means
> `write_behind: "4KiB"` is accepted and yields 4096 in-flight writes. Also
> [item 71](../appendix/known-issues.md), so the two are fixed together.

#### `pools` and `buckets`

A schema that declares a bucket is served only with that bucket bound to a storage pool
([F80](../features/object-wire.md)):

```yaml
storage:
  pools:
    fast:
      class: ssd                       # the devices it is made of, from M14
      redundancy: {replicas: 3}        # or {data: 4, parity: 2}
      failure_domain: host             # what no two chunks of a stripe share: host by default, or device, rack or zone (F83); a member's are cluster.failure_domains (F81)
      inline: 16KiB                    # at or under this an object stays in its row; at most 16MiB
      placement_groups: 1              # default; placement groups a tablet, a power of two up to 65536 (F85)
      small_writes: 64KiB              # a write in place under this rides its commit (F86); at most 64KiB, 0 for none; absent is 64KiB on devices with a volatile write cache and none otherwise
      missed_record_stripes: 4096      # default; the stripes a position of a placement group is recorded stale on before a backfill walks it (F88)
    bulk:
      class: hdd
      media: rotational                # default solid_state; a pool of disks (F91)
      redundancy: {replicas: 3}        # a rotational pool survives two losses unless accept_rebuild_exposure: true
    blocks:
      class: ssd
      writes: attached                 # default committed; one attached writer's lane, for volume sets and file trees (F198)
      redundancy: {replicas: 3}        # an attached pool keeps copies on solid state: no erasure, no media: rotational
  buckets:
    Posters: {pool: fast}              # a bucket binds only a committed pool
  volumes:
    VmDisks: {pool: blocks}            # a volume set only an attached one; refused as undeclared until M30
```

A pool's `writes` says which protocol its stripes are written by
([F198](../features/pool-write-policy.md)): `committed`, the default, as a bucket's objects are, or
`attached`, one attached writer's lane, as a volume set's and a file tree's will be. It is committed
with the pool and never changes: a cluster refuses an extension that changes it, and a standalone
node, which records each pool's writes in its storage marker, refuses a start. A bucket binds only a
committed pool and a volume set (`volumes`) or a file tree (`trees`) only an attached one, a name
binds under one kind alone, and an attached pool is refused erasure coding and `media: rotational`,
each by name. No schema declares a volume set or a file tree until M30 and M36, so every `volumes`
and `trees` binding is refused until then.

`inline` decides where a pool's small objects live. At or under it an object is a row of its
bucket's entry table: held in memory on every node that keeps a copy, and logged and archived on
each node's own roots with the rows. Past it, an object is stripes on the pool's devices. The
default is 16 KiB. [O120](../appendix/optimizations.md#o120-a-pools-inline-threshold-was-set-by-the-row-path-alone-and-a-64-kib-object-pays-a-whole-chunk)
measured what `inline: 64KiB` changes on the lab, with three copies
([A 64 KiB object could be a row](../object-storage/store-optimizations/inline-threshold.md)):
- **64 KiB puts ran 2.7 to 3.1 times as fast on SSDs, and 10 to 11 times on disks.** Gets ran 1.2
  to 2.7 times as fast.
- **Each node's memory rose about 1.5 GiB** over a 35 second run of puts at sixteen in flight.
  What eviction costs once a node passes its memory limit was not measured.
- **Device bytes a byte put rose 35 to 46%.**
- **On SSDs, the gets' p99 doubled in a mixture of puts and gets at sixteen in flight.**
- **On a pool of disks, its small objects stop being on its disks.** They live on the device that
  holds the nodes' logs.

A pool of small objects read often, which fit in memory, may set it. The default stays 16 KiB.

A pool may also set `f`, the losses an acknowledged write survives beyond its redundancy's own,
and a `stripe` and `unit` size; a chunk, its stripe over its data chunks, is at most 480 units, so
every unit's checksum fits the chunk's header block
([F85](../features/devices-and-pools.md#configuration)). `placement_groups` is fixed when the pool
is made: one is X2's choice for the lab's shape, and a wider cluster wants more
([X2](../object-storage/placement-simulation.md#two-kinds-of-imbalance)). A pool whose
`failure_domain` is a level no member names, `rack` on a cluster with no racks, places by F83's
fallback, each host its own rack, and its readiness says so. Unknown keys are refused. A standalone
node, and a cluster node started with `cluster.bootstrap: true`, refuse to start when a bucket is bound to nothing or to a
pool nobody defined, or when a pool's inline threshold is past 16 MiB or the stream body the node
assembles. On a cluster the bootstrapping node's `pools` and `buckets` are committed once, with
each binding's consumer id. A node that joins later reads its own copy, refuses an unknown key in
it, and otherwise ignores it, as it does its replication factor. The `pools` admin read shows a
node's committed view. ~~No pool has a device before M14~~ Since [F85](../features/devices-and-pools.md)
a pool is made of the devices below, ~~but no client's byte reaches one before M15, so every object
is held in its row and one past the threshold is refused~~ and since
[F86](../features/replicated-pools.md) a replicated pool keeps every object past its threshold as
stripes on them, placed at the generation the pool was pinned at the first time it was ready. Since
[F88](../features/recovery-and-moves.md) that pin is where a placement group starts, and the
pool's placement groups move to its target, the newest generation it is ready at, once wire 10 is
activated; `missed_record_stripes` is committed with the pool, since every copy of a tablet group
derives the record and bounds it alike. ~~An erasure coded pool takes no write until M18.~~ An erasure coded pool, `redundancy: {erasure:
{data: K, parity: M}}`, is written since [F90](../features/erasure-coded-pools.md#configuration), once
a cluster activates wire 12: its stripe must be `K` chunks of whole units (4 MiB of 64 KiB units
unless set), it is at most 32 chunks wide and has at least two data chunks, and its scrub policy's
`parity_every` sets how many deep passes it takes to check every placement group's parity, four
unless set. `small_writes` applies to a replicated pool only, and
only while the rows' own groups survive the pool's `f`. A pool that says `media: rotational`
([F91](../features/rotational-devices.md)) cuts its stripe into `k` chunks of 4 MiB unless its
`stripe` says otherwise and refuses a smaller chunk, and refuses a redundancy that survives fewer
than two losses - two copies, 2+1, one copy - unless `accept_rebuild_exposure: true`, which its
readiness then names in a warning. Its readiness also names a device whose kernel disagrees with
its media.

#### `devices`

A node names the devices a pool's stripe chunks are kept on, and needs `resources.object_cpus` to
serve them ([F85](../features/devices-and-pools.md#configuration)):

```yaml
storage:
  devices:
    - {path: /xfs/shoal-tmdb-pool, class: ssd}   # one slice
    - path: /mnt/nvme1/shoal
      class: ssd                       # the label its pools select it by
      slices: 2                        # default 1, at most 16; each slice owned by one object executor
      weight: 2TiB                     # default its size; its share of a pool
      reserve: 1GiB                    # default cluster.migration.disk_reserve, else 1 GiB; free bytes nothing written ahead, nor a chunk's fresh file, may take
      apply_sync: each                 # default shared on XFS and ext4: one flush for every apply completed before it; each syncs every chunk
      journal_size: 64MiB              # default 256MiB; each slice's journal, written ahead in four segments, at least 4MiB
      free_files: 8                    # default; files removed chunks give back that each slice keeps of each length, 1 to 1024 (F96; written ahead before it)
      recovery_ceiling: 256MiB         # default 256MiB on a device the kernel calls solid state, 64MiB on a disk; the bytes a second its rebuilds and moves move (F88, F91)
      checksum_failures: 10            # default; checksum failures within checksum_window that fail it, 0 for never (F89)
      checksum_window: 10m             # default
      checksum_drain: 3                # default; checksum failures within checksum_drain_window that drain it while it serves, 0 for never (F92)
      checksum_drain_window: 1d        # default
    - path: /hdd/shoal                 # a disk the kernel calls rotational (F91)
      class: hdd
      journal: /optane/shoal-journal   # a directory on an SSD of this node its slices journal in; a disk must name one
      write_cache: on                  # only to start a disk whose cache writes back, warned; leave it out and turn the cache off
      apply_batch: 100ms               # default; the longest one batch of a disk's applies takes
```

**A disk keeps a disk's rules** ([F91](../features/rotational-devices.md)). A device the kernel calls
rotational refuses its node's start, by name, on anything but XFS, cut into more than one slice,
naming no `journal`, or with a write cache the kernel does not say writes through, unless it says
`write_cache: on`. `shoaladm deploy` turns a disk's cache off and keeps it off at boot. Its journal's
directory must exist and is never created; it is claimed and marked as a device is, holds a directory
for each device and slice that journal in it, and is refused on a disk, on tmpfs or btrfs, in or
around a root or a device, or on a filesystem another journal of the node is on. Devices that share
a journal are one `device` failure domain. A journal found empty or someone else's at a start is
replaced, its device served with a warning and its pools scrubbed at once; one moved while its
device holds chunks is refused. A node serving a disk and an SSD needs two `object_cpus`, since a
disk's slice never shares an SSD's executor.

**A device's path is a mounted filesystem, and is never created.** An unmounted disk leaves its
mount point empty or absent, and a claim that made it would take the root filesystem for a new
device. A node claims each device at start, after its storage roots: an empty directory is a new
device, with a new id, even if it was known before, since a replaced disk's chunks are rebuilt; a
marked one is held to this node and cluster; one holding files and no marker is refused by name. A
device nested in or around a storage root or another device is refused, and so are two devices on
one filesystem. A known device that is missing, or emptied, is reported failed under its old id,
and the node still starts.

**The filesystem is probed, not trusted.** tmpfs is refused, since direct I/O is silently off
there, and so is btrfs, where every overwrite allocates. XFS and ext4 are accepted, and anything
else is served with a warning and `apply_sync: each`. A disk the kernel calls rotational under
class `ssd` or `nvme`, or solid state under `hdd`, keeps its class and carries a warning; since F91 a
disk keeps a disk's rules whatever its class says.

Unknown keys are refused, in a device as directly under `storage`. A node's devices are its own
facts, never policy: they do not reach the schema's fingerprint, and the control group commits what
a node reported of them, not what another node's file says.

#### `object_timings`

How a node's object operations wait, and what each holds at once, when it coordinates them
([F86](../features/replicated-pools.md#configuration)). A node's own, never policy:

```yaml
storage:
  object_timings:
    decide_after: 30s        # a stager's time before its holder's node asks the row about its stage
    clear_wait: 2s           # how long a small write's writer waits for every holder to fold it before it clears with k + f
    straggler_wait: 200ms    # how long a stripe's other holders are waited for once k + f hold it
    inflight_stripes: 2      # a put's stripes awaiting their holders at once
    max_read: 4MiB           # the most bytes one read answers; a longer range is asked for again from where it stopped
    put_window_frames: 4     # the frames of a put a connection reads ahead of what its holders took
    recovery: true           # off only for a test of a holder that stays stale (F88)
    recovery_poll: 500ms     # how often a shard reads its led groups' missed records for work
    recovery_inflight: 4     # rebuilds a shard runs at once
    moves_inflight: 16       # placement group moves a shard runs at once
    reclaim: true            # off leaves what nothing refers to where it is (F92)
    reclaim_poll: 60s        # how often a shard walks the object entries of the groups it leads, and shard zero sweeps the node's slices
    reclaim_grace: 5m        # how long a retired object, a slice a move left, or a stray group keeps its bytes for readers
    disk_read_margin: 4      # a read of a pool of copies on disks leaves its local copy only for a holder whose queue is shorter by more than this many reads (F101); null reads the local copy first
```

**Reclamation's grace is a delay and never a permission** ([F92](../features/reclamation-and-device-lifecycle.md)):
the committed retirement allows a removal, and the grace only puts it off on the reclaimer's own clock
for a reader that began before; a new leader of the entries starts it again. The same grace holds a
stray group, one a slice has a directory of that its state neither places there nor names left,
before shard zero of the slice's node reads it and sweeps it.

**A read margin on disks is a node's own** ([F101](../features/disk-read-margin.md)), four by default
since 2026-10-21. A read of a pool of copies on disks leaves its local disk only for a holder whose
queue is shorter by more than the margin. On the lab's disks four moved one read in seventy,
changed no rate, and shortened the tail of 1 MiB reads at sixteen in flight at a higher median.
`null` reads the coordinator's copy first. Zero is F97's choice by queue alone, which filled
europa's link and was slower.

### cluster

Absent, the server is a standalone node and this page above is the whole of it. Present, the
node is a member of a cluster ([Distributed Shoal](../distributed/overview.md)): it mints a
node identity, bootstraps or joins a cluster, runs a control thread on its own core, and records
the replication policy the cluster was created with. Delivered by
[F37](../features/node-identity-control-plane.md), which built the identity, the bootstrap, the
control thread and the policy record, by [F38](../features/inter-node-transport.md), which
built the peer transport - the lanes, their bounds and their encryption - ~~against a static
placement~~, and by [F39](../features/membership.md), which built the membership: a node joins
through `seeds`, the leader promotes voters to `control_voters` and fences a duplicate identity,
the `failure_detector` calls a silent member down, writes are admitted against the write
consistency, and `admins` names who may change the cluster; and by
[F40](../features/replication.md), which built replication: every tablet has a Raft group
whose log is a shared WAL per shard, a default write waits for a durable majority, and the
`replication:` block below bounds what a proposal may hold and how long it may wait.
~~joining and enforcement of the policy are later milestones and~~ ~~Replication is a later
milestone, and~~ The settings that belong to a later milestone are **refused at startup by
name** rather than accepted and ignored.

This is the block with every default written out. A file that says only `cluster:\n  bootstrap:
true` gets exactly this, and `documented_cluster_defaults_match_policy_bootstrap` holds the
two to each other.

```yaml
cluster:
  bootstrap: true                 # create the cluster on an empty directory; keeps it on a claimed one
  seeds: []                       # control addresses to join through; a joiner names them, a bootstrapper none
  port: 12001                     # the data and bulk lanes, bound by every shard with SO_REUSEPORT
  control_port: 12002             # the control lane, bound by the control thread
  control_core: 0                 # the cpu the control thread is pinned to
  control_core_shared: false      # whether a shard may share that cpu's physical core
  control_voters: 3               # 1, 3 or 5
  replication_factor: 3
  write_consistency: Quorum       # One, Quorum or All
  read_consistency: One
  failure_detector:
    interval_ms: 500              # how often a member reports to the control leader
    phi_threshold: 8.0            # the suspicion at which the leader commits Down
    window: 100                   # report arrivals the leader keeps per member
    min_samples: 5                # arrivals the leader needs before it will suspect anybody
  primary_failover_after: "5s"    # base data election timeout
  auto_remove_after: "30m"        # null disables automatic removal of a Down node; counted by the leader in committed eighths and acted on since F46
  admins: []
  weight: null                    # this node's share of the cluster's bytes against the others' (F46); absent or 0 is its executor count
  lead_weight: null               # this node's share of the groups' leads against the other voters' (F58); absent or 0 is one
  failure_domains: {}             # where this node stands (F81): {host: <name>, rack: <name>, zone: <name>}; an absent host is the name the operating system gives the machine, an absent rack or zone the level below's (F83)
  slots: null                     # how many slots this node claims, once, at its first claim (F47); absent is one per core, above the cores is headroom, below them is refused, and changing it later is refused
  transport:                      # the peer lanes (F38); every bound is in bytes
    data_queue_bytes: "64MiB"     # queued to one peer on the data lane; a forward past it is shed
    control_queue_bytes: "8MiB"   # the control lane's queue to one peer
    bulk_queue_bytes: "64MiB"     # the bulk lane's queue to one peer
    inflight_bytes: "64MiB"       # forwarded bytes one accepted connection may hold unanswered
    forward_timeout: "5s"         # after this a forwarded query is answered OutcomeUnknown
    object_read_timeout: "10s"    # after this a reader's read sent over an object lane is refused unanswered, so it goes to another holder or decodes without this one, and the refusal logs what the asking end saw (#316); a rebuild's, a move's and a scrub's reads and every write are not bounded; at least 100ms
    reconnect_min: "100ms"        # the first backoff after a lost link, with a quarter of jitter; a link a frame wants never waits longer than this to redial (F42)
    reconnect_max: "5s"           # the longest, except after a verdict on who the peer is, which backs off to a minute (#172, #193)
    handshake_timeout: "10s"      # to dial and finish the hello
    unacked_timeout: "5s"         # sent data unacknowledged this long aborts a peer connection, which is dialled again (TCP_USER_TIMEOUT, #181); 0 is the kernel's default
    keepalive: "10s"              # a peer connection that carried nothing this long probes its peer, so one whose peer vanished while it owed nothing is aborted once the probes go unanswered for unacked_timeout, its link down and its requests refused by name (SO_KEEPALIVE, #310); a client's connections probe after a minute at both ends; 0 is none
    rto_min: "5ms"                # the least the replication and control lanes wait to send lost data again (TCP_RTO_MIN_US, #304): a round's frame is one segment, whose loss the kernel probes after this and two round trips; the lanes of bytes and a client's connections keep the kernel's 200 ms; 2ms to 200ms, 0ms the kernel's
    object_congestion: null       # the congestion control every object lane runs under at both ends (TCP_CONGESTION, F112), the host's unless named since F113 (bbr before it): BBR keeps a window through the idles between a put's chunks, where cubic restarts it from ten segments, and resends many times the segments where gets meet at one link; a node not running as root takes only what its host loaded and allows, which shoaladm's unit does, and keeps the host's otherwise, said once
    ping_interval: "1s"           # how often a node pings each member over its control lane
    replication_queue_bytes: "64MiB" # queued to one peer on the replication lane; an append past it is refused and retried
    object_queue_bytes: "16MiB"   # queued to one slice of a peer on the object lane (F86); a chunk request past it is refused, its holder counted as not answering
    wire_version: null            # the newest wire version this node advertises (F48); null is the build's newest, a number holds it there through a rolling upgrade; never below the build's floor or the cluster's activated version
  replication:                    # the tablet groups (F40); every bound is in bytes, node-local
    write_timeout: "5s"           # after this a proposal is answered OutcomeUnknown; no longer than forward_timeout
    pending_bytes: "64MiB"        # proposed and unanswered bytes one shard holds per group; a write past it is shed
    segment_bytes: null           # a WAL segment is sealed once it grows past this, and merged into one block of each table's archive; null is 40 MiB (10 MiB before O149), or half of retained_bytes in whole MiB where that cannot hold two, said once at the node's start
    checkpoint_entries: 1024      # entries a group commits between snapshots at its checkpoint
    retained_entries: 100000      # entries kept behind the snapshot for a slow member to catch up from (O67)
    append_batch_bytes: "8MiB"    # the most bytes of entries one append to a member carries, always at least one entry (#202); under max_frame_bytes and replication_queue_bytes
    log_cache_bytes: "16MiB"      # entries the WAL keeps in memory past its durable tail
    volatile_log_bytes: "256MiB"  # every ephemeral table's in-memory log together; a write past it is shed
    snapshot_chunk_bytes: "1MiB"  # one chunk of a snapshot stream on the bulk lane (F43); under max_frame_bytes and bulk_queue_bytes
    snapshot_timeout: "5m"        # after this a snapshot transfer is given up and tried again; no shorter than write_timeout
    install_bytes: "2GiB"         # partial snapshots a shard holds on disk before it refuses a new stream
    retained_bytes: "1GiB"        # sealed WAL a shard keeps for slow members before it forces a snapshot and a purge; at least two named segments
    hold_bytes: "1GiB"            # sealed WAL past retained_bytes a shard keeps while members take snapshots of its groups, so none is purged under an install (#188); 0 holds nothing
    retry_window: "5m"            # how long after a write's identity was minted a retry is still answered its first result (F45); no shorter than write_timeout
    wal_commit_delay: "0ms"       # the most the WAL writer waits after a sync before taking the next batch, and never longer than that batch took to write and sync (F98), so a device syncs fewer, larger batches (O61); at most 10ms, per node
    wal_mode: buffered            # how every shard's WAL writes and syncs (F138): buffered, the default, appends through the page cache; direct writes each batch into segments zero filled ahead, so a sync is the device's flush alone; shared does that with one flush for every shard of the node on a device, refused off XFS and ext4
    lease_reads: false            # serve a strong read on a group this node leads inside the leader's lease, with no round, while a quorum acknowledged it within half the lease (F100); rests on every member's clock running at the leader's rate and never stopping
    append_reserve: "512MiB"      # free bytes on the WAL's root below which this node leads nothing and takes no entries into a durable log, serving reads until there is space again (#156); 0 is off
  repair:                         # scrubs and repairs (F44), node-local
    scrub_interval: null          # how often every group this node leads is verified on its own; absent or null is never, and a pass never installs
    timeout: "5m"                 # one scrub: the entry committed and every member's digest polled; no shorter than replication.write_timeout, and no longer than scrub_interval
    concurrent: 1                 # group repairs one shard drives at a time; at least one
    unreadable: true              # a group's leader repairs a copy that stalled on a partition it could not read, without an operator (item 160)
  migration:                      # moves of a replica set (F45), node-local
    catchup_lag: 64               # entries behind the leader a move's learner may be when it is made a voter
    timeout: "10m"                # one phase of a move; no shorter than replication.snapshot_timeout, since the learner phase is a transfer
    retire_after: "5m"            # how long the source keeps a retired copy's files, refusing every query of them by name, before they are reclaimed
    concurrent: 1                 # group moves one shard drives at a time; at least one
    stream_bytes_per_sec: "64MiB" # one token bucket every snapshot stream this node sends draws on, across every group (F46); 0 is unlimited; no smaller than replication.snapshot_chunk_bytes
    concurrent_streams: 2         # snapshot streams one shard installs at a time; the rest refused at their begin and fed again; at least one
    disk_reserve: "1GiB"          # free bytes every storage root keeps, above what a stream would land on it, checked by the planner and by the receiver (F82)
    snapshot_feed_bytes: "64MiB"  # a move's destination whose log would be at least this, and over twice its set, is fed a snapshot instead (#170)
  rebalance:                      # the plans the control leader drives (F46), read by this node when it leads
    moves_per_node: 1             # moves one member may be the source of, and the destination of, at a time; at least one
    hysteresis: 0.10              # the share of its target a member has to be over before a rebalance moves a set off it; at least 0 and under 1
    plan_interval: "5s"           # how often the leader looks at its open plans; no shorter than failure_detector.interval_ms
  backup:                         # backups this node's groups' leaders drive (F49), node-local
    concurrent: 1                 # group backups one shard drives at a time; at least one
    timeout: "10m"                # one group's backup, the cut and the copy together; no shorter than replication.snapshot_timeout
```

**Lease reads are a deployment's choice, off by default** ([F100](../features/lease-reads.md)).
With `replication.lease_reads: true`, a strong read on a group its node leads is served inside the
leader's lease, with no heartbeat round. On the lab's SSD leg that ran 4 KiB gets 1.9 to 3.1 times
as fast and stats 2.3 to 4.1 times, and took their p99 at sixteen in flight from 7.46 ms to 0.89 and
0.69 ([its figures](../features/lease-reads.md#performance)). It rests on what the round does not:
- every member's clock running at the leader's rate to within half the lease;
- no leader's clock stopping, as a suspended host's or a paused virtual machine's does.

The user kept the round as the default on 2026-10-21, with those figures. A deployment whose hosts
never pause may turn lease reads on, in its inventory's `replication` block.

Two settings have no default and are absent above: `advertise`, the address peers reach this
node at, which defaults to `networking.interface` and **must be given** when that is `0.0.0.0`
or `::`; and `client_advertise`, the client address the topology reports if it differs from the
one bound. ~~`tls` - `cert`, `key`, `ca` - is refused until M2.~~ Two more are absent because
they have no default that means anything:

- `tls` - `cert`, `key`, `ca`, and since [F50](../features/cluster-operations.md)
  `bind_identity` (default `true`) - makes every peer lane mutual TLS 1.3 handed to the kernel,
  exactly as `networking.tls` does for clients: the listener requires a certificate chained to
  `ca`, the dialler presents its own. A file it names that cannot be read is refused at startup.
  Absent, the lanes are plaintext and **peer identity is trusted inside whatever boundary the
  deployment draws around them** - which is the honest statement of what a plaintext lane
  proves, and why C2 asks for it to be written down. ~~The binding of a certificate to one node's
  identity is not checked yet ([F38, Limitations](../features/inter-node-transport.md#limitations)).~~
  Since [F50](../features/cluster-operations.md) the leaf's `shoal-node://<id>` name is bound to
  the node on both ends of every lane under `bind_identity` (on by default; off trusts the chain
  alone, for a deployment sharing one leaf), `ca` may be a bundle during an authority rotation,
  and `ReloadTls` reads the three files again on a live node
  ([runbook 14](../operations/runbooks.md#14-rotate-certificates-and-authorities)). shoaladm renders
  `tls` for every node it deploys unless the inventory names `plaintext_lanes: true`
  ([F103](../features/plaintext-peer-lanes.md)).
- ~~`placement` - a list of `{node, data, control, shards}` naming every node of the cluster by
  the identity in its marker.~~ Gone since [F39](../features/membership.md): the cluster's
  membership is what the control group commits, and a file that still carries the block is
  refused as an unknown field. Tablet `t` still belongs to `nodes[t % N]` and, on that node, to
  shard `(t / N) % shards` - over the nodes the one explicit `Initialize` admin operation named,
  in that order. Before it, the bootstrapping node holds every tablet and a joiner holds none.
- `dial` - a map from a member's node id to `{control, data}`, the addresses *this* node dials
  that member at instead of the ones it advertises, for a network where a member is reached
  through a different address from each side. Either half may be left out. The cluster fixture
  uses it to put a fault proxy on each direction of each lane.

**Two halves.** `advertise`, `port`, `control_port`, `client_advertise`, `control_core`,
`control_core_shared`, `weight`, `lead_weight` and `failure_domains` are this node's - the
weights and the domains are recorded on the node's member record when it observes itself, so
changing one is a restart. Since
[F81](../features/failure-domains.md) `failure_domains.host` names the machine a node stands on,
and absent it is the machine's own name, so two nodes on one machine share a host truthfully; a
host given that is empty, longer than 255 bytes, or holds whitespace is refused by name, and so
is any level but ~~`host`~~ `host`, `rack` or `zone`. Since [F83](../features/rack-and-zone-domains.md)
`failure_domains.rack` names the rack the host stands in and `failure_domains.zone` the zone the
rack stands in, each held to the host's rule. Neither has a default: a level left out is the
nearest one below it the node names, so a node naming no rack is its host's rack. The rebalance
planner prefers a destination ~~on a host a set does not stand on yet~~ in a zone, then a rack,
then on a host a set does not stand in yet, and the control group a learner ~~on a host no voter
stands on~~ in a zone, then a rack, then on a host no voter stands in, falling back to the choice
they made before when none does. `control_voters`, `replication_factor`, the two
consistencies, `failure_detector`, `primary_failover_after`, `auto_remove_after` and `admins`
are the cluster's: the bootstrapping node writes them into the control state as its
`BootstrapPolicy`, and after that a change is an admin operation, not an edit to a file. A
joiner's copy of them ~~will be~~ is ignored ([C1](../distributed/node-identity.md)). ~~**At M1 the policy is recorded and reported, not enforced**: a
one node cluster serves every read and write locally, exactly as a standalone node does, and the
topology view reports the desired replication factor beside the active one (which is 1).~~
**Since [F39](../features/membership.md) the policy is half enforced**: `control_voters` is
the count the leader promotes learners to and never past; `write_consistency` and
`replication_factor` decide how many members must be up before a write is admitted - one for
`One`, `rf / 2 + 1` for `Quorum`, `rf` for `All` - and a write that falls short is refused
`QuorumUnavailable` naming the shortfall, which readiness reports too. ~~What is written still
lives in one copy: the topology reports the desired factor beside the active one, which is 1
wherever a node is placed, until M4 replicates.~~ **Since [F40](../features/replication.md)
the factor is what a tablet is replicated at**: `min(replication_factor, nodes placed)`
copies, on distinct nodes, and the topology reports the desired factor beside that active
one; a `Quorum` write is acknowledged once a majority of the group has fsynced it and this
node applied it (or two heartbeat intervals have passed, [#145](../appendix/resolved/apply-wait-on-a-stalled-copy.md), [#146](../appendix/resolved/apply-wait-on-a-lagging-copy.md)), an `All` write once every voter has it, and `One` is refused at startup
naming C5 - as is a persistent table configured `Async` on a cluster node, since a receipt
that precedes an fsync cannot make a durable quorum. **Since [F41](../features/read-consistency.md)
`read_consistency` is read**: it is the level a read is served at when neither the bundle nor
the table says - `One`, the local replica's applied state, or `Quorum`, a read barrier from the
group's leader and an application wait through it; `All` is refused at validation naming C6,
since the strong read level is `Quorum` and nothing waits on every replica. A table's own level
is versioned control state set by the `SetTableReadPolicy` admin operation - `one`, `quorum`,
or nothing to clear it - and never a YAML setting, so every coordinator resolves a table the
same way. `primary_failover_after` is the base the
groups' timers derive from: a heartbeat every tenth of it, a follower's lease of its leader of
the base itself, an election between half of it and the whole, and under 100 ms it is refused.
Since [F42](../features/primary-failover.md) every node's
groups read it from the map rather than from their own file, and what it makes the failover
window is worth knowing before tuning it: a follower refuses every vote for the base after it
last heard from its leader, and stands itself after the lease and a randomized timeout, so a
dead leader is replaced between one and a half and two times the base later - seven and a half
to ten seconds at the default, where it was ~~two to three~~ three to four times the base before
[F62](../features/failover-window.md) - and a leader that returns sooner is
refused its old term until then ([C7](../distributed/failover.md#the-window-and-what-a-client-sees)).
`admins` names the principals an
authenticated client connection may change the cluster as; a mutation from anybody else is
refused `Unauthorized`. An admin also holds every table whatever `auth.grants` says
([F77](../features/authorization.md)), since it could grant itself any of them. `failure_detector` is the leader's: every member reports at
`interval_ms`, the leader fits the last `window` arrivals ~~once it has `min_samples`~~ with the expected
interval standing in for any of `min_samples` it has not seen yet
([Resolved #101](../appendix/resolved/short-lived-member-detection.md)), and a
member past `phi_threshold` is committed `Down` until it reports again. `seeds` are control
addresses - `control_port`, not `port` - and a node names them or `bootstrap: true`, never
both. A joiner's directory says so in its marker until a leader admits it, and is refused by
`bootstrap: true` until then.

Durations are written with a unit - `500ms`, `5s`, `30m`, `2h` - and a bare number is refused.

**The control core.** `control_core` names a *cpu*, checked against the process's affinity -
a container's cpuset, a `taskset` - rather than against what is online, and refused by name if
it is outside it. Unless `control_core_shared` is set, that cpu's whole physical core, both SMT
threads, is kept away from the shards; on a machine too small for that, set it and the sharing
is recorded in the topology view and in every benchmark artifact rather than hidden. The default
of cpu 0 is the coordinator cpu the shards already leave alone - but standalone mode leaves
only cpu 0 alone and lets a shard run on its sibling, because the benchmark layout depends on
it, so a cluster node with default settings has one fewer shard candidate than a standalone one
on the same machine.

### scans

What a node does for a scan of a table, apart from its own drivers' walks
([F116](../features/scan-admission.md)). A walk page asked as a scan's is admitted by a count of its
own, so a scan never sheds the backfill, copy, scrub or reclamation the object store's recovery
waits on.

| Key | Default | Means |
| --- | --- | --- |
| `enabled` | `true` | Whether this node answers a scan's pages at all; a scan's page is refused `InvalidRequest` when it does not, and its drivers' walks go on either way |
| `pages_in_flight` | `2` | How many scan pages one shard reads at once ~~before it sheds another~~ at each latency level before it queues another of that level ([F178](../features/latency-levels-places-and-budget.md)), beside the two of its drivers'; `0` with scans answered refuses the node's start |
| ~~`ceiling`~~ | ~~none: `256MiB` a solid state device, `100MiB` a rotational one~~ | ~~The bytes a second every shard's scans read of one device together (F119, O208)~~ **moved to `levels.bulk.disk.ceiling`** by [F175](../features/latency-levels-at-a-device.md), a rotational device's alone; set here, it refuses the node's start, naming its new key |
| ~~`trickle`~~ | ~~`2MiB`~~ | ~~The bytes a second they read of it while any shard has a foreground read in flight on it~~ **moved to `levels.bulk.disk.trickle`** by F175; set here, it refuses the node's start |
| ~~`device_time`~~ | ~~`75ms`~~ | ~~The busy time a second every shard's scans take of one device together (F128)~~ **moved to `levels.bulk.device_time`** by F175, Bulk's floor on a solid state device while it is shut; set here, it refuses the node's start |
| ~~`device_reads`~~ | ~~`16`~~ | ~~The most scan reads in flight on one device at once (O146, O155)~~ **moved to `levels.bulk.depth`** by F175; set here, it refuses the node's start |
| ~~`link_share`~~ | ~~`25%`~~ | ~~The share of each link's speed every scan answer leaving by it takes together (F147)~~ **moved to `levels.bulk.link_share`** by F175; set here, `null` included, it refuses the node's start |
| ~~`link_speed`~~ | ~~none~~ | ~~The speed every link but loopback is taken to have, `"1Gbit"`, `"2.5Gbit"` or `"2500Mbit"`, in place of what each interface reports at the node's start; unset, an interface that reports none (`-1`) is taken at a gigabit. Set it where an interface misreports, as a container's does, or where the narrowest link is beyond the node's own~~ **moved to [`networking.link_speed`](#networkinglink_speed)** by [F177](../features/latency-levels-at-a-link.md), where it caps what each interface reports; set here, it refuses the node's start, naming its new key |
| `stall_after` | 30s | How long a scan's answer may wait with none of it taken by its client before the node ends the connection, every answer it owes and their draws on the scan budget let go with it. Far past what a frame takes at any link's share among many connections, so only a client that has stopped reading meets it; a connection whose client takes none for a second meanwhile takes no share of its link ([item 380](../appendix/resolved/unread-scan-answers-bounded.md)) |
| `poll_budget` | `40us` | How long past its shard's last io poll a scan's step ends its poll, asking for a preemption so the shard polls its rings before any queue runs again ([O224](../appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)). A get's arrival is seen only at such a poll, and the scan queue's 100 µs timer alone let a scan's poll run to its first step past it with a get waiting; 40 µs is that goal less a client page's cut, the longest item between two steps. Written with `us`, `ms` or `s`; `null` ends a scan's poll at its queue's timer alone, and `0us` refuses the node's start. Each poll it ends costs an io poll; a driver's walk and a merge never take it |

~~A scan's archived reads are paced by the device their table's archives are on: as fast as the
ceiling and the device's share of time allow while no get or write is reading the device, and at the
trickle while one is.~~ A scan's archived reads are paced by the device their table's archives are on,
by its level, as `levels` below says. A driver's walk is not paced. A ~~scan's~~ Bulk scan's answers are paced too, on
the wire: every connection writing one leaves at no more than its part of `levels.bulk.link_share` of its link (F147),
and a Standard or Critical scan's never are (F177).

### levels

What each latency level takes of a node's devices and links
([F175](../features/latency-levels-at-a-device.md), [Q63](../future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25)).
Only Bulk gives way, so only Bulk has settings: a Critical or Standard request's reads are never held at a device. A
scan, a listing and an aggregate are Bulk unless they name a level, and an ordered page is Standard.

| Key | Default | Means |
| --- | --- | --- |
| `bulk.hold` | `5ms` | How long a solid state device stays shut to Bulk after a Standard or Critical I/O on it was last in flight: a get's read, a WAL's batch or an intent log's write or sync, a merge, an order index's commit. While it is open, Bulk reads up to `depth` at once, paced by nothing. A rotational device has no hold |
| `bulk.device_time` | `75ms` | Bulk's floor while a solid state device is shut, and a rotational device's share always: the busy time a second every shard's Bulk reads take of one device together, at what their own reads have shown a byte of it costs ([F128](../features/device-time-pace.md)). `0`, or more than a second, refuses the node's start |
| `bulk.depth` | `16` | The most Bulk reads in flight on one device at once, every shard's together, open or shut; `0` refuses the node's start, and a number under `4` is raised to it with one warning ([O155](../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold)) |
| `bulk.link_share` | `25%` | The share of each link's speed every Bulk scan answer leaving by it takes together, paced on each connection by the kernel ([F147](../features/scan-link-pace.md)), its packets at `TC_PRIO_BULK` while paced; `null` paces none, and `0%` or past `100%` refuses the node's start. ~~Every scan answer's, whatever its level, until m40-link paces Bulk's alone~~ A Standard or Critical scan's answers are never paced since [F177](../features/latency-levels-at-a-link.md). The link's speed is its interface's, capped by `networking.link_speed` |
| `bulk.disk.ceiling` | `100MiB` | The bytes a second every shard's Bulk reads take of one rotational device together, idle or not ([F119](../features/scan-pacing.md)). A solid state device has none |
| `bulk.disk.trickle` | `2MiB` | The bytes a second they take of it while a Standard or Critical read is in flight on it, so a disk that is never idle never starves Bulk. Either at `0`, or a trickle past the ceiling, refuses the node's start |

Whether a device is rotational is what the kernel says of it, unless a root names its `media`
(`storage.default.filesystem.latency_sensitive.media` or `throughput_sensitive.media`, or a table's own):
`rotational` keeps today's pace on a device the kernel calls solid state, and `solid_state` gates one it calls
rotational. ~~Two roots on one device that name different media refuse the node's start by name.~~ Two roots on one
device that name different media refuse the start of a node whose scans are on, by name. With `scans.enabled: false` a
node makes no table pace, and the object store's own paces read the roots' media
([F179](../features/latency-levels-in-the-object-store.md)): there the node starts, says so once at WARN, and drops
every root's named media, so each object device's claim decides its pace.

### What to set these to

This page says what each setting **is**. What each one is *worth* is measured — nine of them are
swept at [Configuration and what each setting is worth](../performance/configuration.md), which
names, per setting, the value that answered a query fastest, the value that answered the most of
them, and whether the difference between the best and worst arm is larger than the run-to-run noise
at all. [Tuning](../operations/tuning.md) turns that into advice per workload shape.

Read the *Real?* column before acting on any of it: several of these settings do not move anything
measurable for the reference workload, and knowing which is worth more than a recommendation.

## On-disk layout

The path helpers in `FileSystemTableConf` (`.../fs/conf.rs:205-268`) produce this tree per
table. Note that intents and maps hang off the *latency-sensitive* path while archives hang
off the *throughput-sensitive* path, so the two can live on different devices:

```
<latency_sensitive.path>/<table>/
├── intents/
│   ├── Shard-0-active                 # the live WAL for shard 0
│   ├── Shard-0-inactive-3             # rotated, awaiting compaction
│   └── Shard-1-active
└── maps/
    ├── Shard-0                        # checksummed archive map snapshot
    ├── Shard-1
    └── temp/
        └── Shard-0                    # staging file for atomic rename

<throughput_sensitive.path>/<table>/
└── archives/
    ├── <uuid>                         # compacted partition data
    ├── <uuid>
    └── intents/
        └── Shard-0                    # the archive map's own intent log
```

Every filename is prefixed by shard name. ~~This is the mechanism by which shard count becomes
part of the on-disk format~~ Since [F47](../features/local-rehome.md) the shard in the name is
an *executor*, one per core, and `shoal-hosting.json` beside the marker says which executor owns
each tablet and, on a cluster node, hosts each *slot* — see
[Partitioning](../architecture/partitioning.md#limitations).

~~Because of that, **changing `resources.cores` between restarts on the same data directory is
refused**. `shoal-meta.json` in the storage root records the shard count that wrote the
directory, and `ShoalPool::start` errors with `ShardCountMismatch` before any shard spawns
rather than starting and failing to find data that moved to another shard. There is no
migration: to change the core count, start from an empty directory.~~ **Changing
`resources.cores` between restarts on the same data directory runs a rehome** before any shard
starts ([F47](../features/local-rehome.md)): the executors that no longer run have their intent
logs folded into their archives, their records copied onto the executors that remain, their
tablet groups' logs moved, and their files reclaimed, under `shoal-rehome.json`, a manifest a
crash at any point resumes on the next start at the same count. The start is held for it - the
`rehome` group of the benchmarks prices the hold - and the pool logs what moved at INFO. Three
things are still refused by name: a start under a *third* count while a manifest towards a
second is on disk (`RehomeInProgress`, which names the count to start with), a `cluster.slots`
that differs from the one the directory was claimed with (`SlotsFixed`), and on a cluster node
more cores than slots (`CoresExceedSlots`; the way up is a `Replace` onto a fresh identity).

The marker is **format 2** since [F37](../features/node-identity-control-plane.md), format 3
since [F39](../features/membership.md), and since F47 carries an optional `physical`:

```json
{
  "format": 3,
  "shards": 12,             // the count the directory was laid out as; on a cluster node its slots, claimed once
  "physical": 8,            // F47: the executors the files are laid out on now; absent means shards
  "node": "5b1f…",          // minted the first time the directory was claimed, never changed
  "cluster": null,          // the cluster id a bootstrap minted, or null for a standalone node
  "layout": 1,              // the shard layout the data is under; 1 is tablet % shard_count
  "topology": 0,            // the last topology version the control plane observed
  "mode": "standalone",     // F39: standalone, cluster, or joining
  "incarnation": 3          // F39: how many times the directory has been started
}
```

The format is checked first and alone, and a marker in a format this build does not read is
refused before its shard count is trusted - a count read out of a layout we cannot interpret is
a guess, and a guess that happens to match starts the server
([item 45](../appendix/resolved/storage-marker-format.md)). That includes **format 1**, the shape
of every directory written before F37: the refusal names the format found, the formats this
build reads, and ~~that no migration between formats exists yet - M10 owns one, and "delete the
directory" is a development answer rather than an upgrade procedure~~ that a marker is never
migrated in place, which since [F48](../features/rolling-compatibility.md) is the supported
answer rather than a gap: a directory in a format this build does not read is served by the
build that wrote it, or its data brought into a new cluster by a restore of a backup or of an export. The
same marker is what refuses a mode change: a directory bootstrapped into a cluster is refused by
a config with no `cluster:` block, and a standalone directory is refused by one with a block,
naming ~~M10's migration~~ the export and restore that is the supported path
([F49](../features/backup-and-recovery.md)). ~~`topology` is the one field ever rewritten in place~~ `topology`, `incarnation`,
`physical` and - once, for a joiner - `cluster` are the fields rewritten in place; the identities,
the shard count and the layout are written once. Beside it, `shoal.lock` is an advisory lock a
running server holds, so a second process on the same directory is refused rather than claiming
the same node; `shoal-hosting.json` is the executor table, absent until a rehome or a claim with
headroom writes one; and `shoal-rehome.json` exists only while a rehome is in progress.

Every distinct root the storage section names is locked and carries the marker: the default
latency path is the primary, where the hosting file and the rehome manifest live, and every
other path - a table's own `storage.tables` root, or a throughput path apart from the latency
one - takes a mirror of it at the claim and is refused by name when another server wrote it
([Resolved #43](../appendix/resolved/marker-every-root.md)). ~~One hole remains in the guard: a
directory with *no* marker is claimed rather than refused — which includes every directory
written before the marker existed (item 46). If you have a data directory older than the marker,
start from an empty one.~~ A root is claimed only when it is empty - holding nothing but
`shoal.lock`, a staged `shoal-meta.json.tmp` or a filesystem's `lost+found` - or marked by this
node. A root holding files and no marker is somebody's data and is refused, naming it and what
is in it. The primary's marker also lists every other root it mirrored onto, so one of those
found empty later (wiped, or a replaced disk at the old path) is refused rather than served
without its tables' rows, while a root just added to the configuration is mirrored. A root
nested inside another is refused before anything is claimed
([Resolved #46](../appendix/resolved/unmarked-directory-refused.md)). To start a node afresh on
a directory that holds old data, empty it first: `shoaladm deploy --wipe` does that on a
deployed node.

Directories are created at startup by `setup_paths`, which walks each path component and
calls `Directory::create` on it (`.../fs/conf.rs:158-171`, `:276-284`). The parent path
(`/opt/shoal` by default) must already exist and be writable.

## Building a config in code

The tests do this rather than writing YAML, and it is the clearer approach for embedding:

```rust
Conf::default()
    .resources(
        Resources::default()
            .cores(2)
            .memory("100MiB")?,
    )
    .networking(Networking::default().port(port))
    .auth(Auth::default().required(true).user("reader", "hunter2"))
    .storage(
        Storage::default().default_settings(
            DefaultStorageSettings::default().filesystem(
                FileSystemTableConf::default()
                    .latency_sensitive(
                        FileSystemLatencyWriterConf::default().path(temp_dir.path()),
                    )
                    .throughput_sensitive(
                        FileSystemThroughputWriterConf::default().path(temp_dir.path()),
                    ),
            ),
        ),
    )
```

`shoal/tests/utils.rs`, `build_config` and `build_auth_config`. The `auth` line is what
`build_auth_config` adds; every other test omits it and gets a server that requires nothing.

## ~~The `exluded_cores` typo~~ — fixed

> ~~The checked-in `shoal.yml` sets `exluded_cores`, the struct field is `exclude_cores`, and
> because the `config` crate ignores unknown keys **this setting does nothing**.~~

Both halves of this are fixed, and the fix is wider than the typo:
`Resources` is now `#[serde(deny_unknown_fields)]`, so a misspelled resource setting **fails
the load and names the key it could not place** rather than being dropped. Correcting one
spelling would have closed the entry; it would not have closed the class.

Checking that the corrected key did anything then turned up a considerably larger defect —
which cpu each shard ran on was decided by a hash seed and changed on every process start. See
[Resolved #18, #50](../appendix/resolved/excluded-cores-typo.md).

Note the neighbouring hazard this does **not** remove: `Conf::from_file` marks the file
`required(false)`, so a typo in the config file's *path* still runs silently on defaults.
`deny_unknown_fields` catches a bad key inside a file that was found; it cannot catch a file
that was never read.

## Design notes

Making the config file optional and ignoring unknown keys is a deliberate
convenience — Shoal starts with zero configuration. The cost is that every configuration
mistake is silent: a misspelled filename, a misspelled key, and a missing file are all
indistinguishable from "the user wanted defaults". For a database where `memory` defaults to
0 and paths default to `/opt/shoal`, that is an expensive default.

## Limitations

- No config validation and no schema. Unknown keys are dropped silently, except in `resources`,
  `networking`, `auth` and `cluster`, which are `deny_unknown_fields`, in a pool since
  [F80](../features/object-wire.md), and since [F85](../features/devices-and-pools.md) directly
  under `storage` and in a device.
- Credentials are read once, at startup. There is no way to add, remove or rotate a user without
  restarting the server.
- No way to see the effective configuration at runtime; it is not logged at startup.
- `memory` defaulting to 0 when the `resources` block is absent means an unconfigured Shoal
  runs permanently under memory pressure.
- Per-table storage settings are keyed by a string that must match the macro-generated table
  name exactly, with no check that a key matched anything.
- `throughput_sensitive` reaches the archive map's intent log and not the archive writers
  ([item 71](../appendix/known-issues.md)), so tuning it today changes less than its name suggests.
- Nothing here is validated against what is measured. `shoal.yml` can be set to a value
  [Configuration and what each setting is worth](../performance/configuration.md) reports as the
  worst arm of its sweep, and no test minds — the committed file is the baseline every historical
  capture was taken under, so it is deliberately not chased.
