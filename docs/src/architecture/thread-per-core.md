# Thread per Core

Shoal has no locks on its data path. Not "few locks" — none. Every piece of table state is
owned by exactly one thread pinned to exactly one core, and reached only by that thread.
This is the architectural decision that everything else in the server bends around.

## Starting the shards

```rust
let executor_builder =
    LocalExecutorPoolBuilder::new(PoolPlacement::MaxSpread(cpus.len(), Some(cpus)));

let shards = executor_builder.on_all_shards(enclose!((comms, should_shutdown, shard_counter) move || {
    async move {
        let shard: Shard<S> = Shard::new(&conf, comms, &shard_counter).await?;
        shard.start(should_shutdown.clone()).await
    }
}))?;
```

`shoal-core/src/server/shard.rs:697-710`

`MaxSpread` places executors as far apart as the topology allows — spreading across sockets
and NUMA nodes before packing cores. Each executor is pinned; threads never migrate.

Shard identity comes from a shared counter, not from glommio's executor id:

```rust
let shard_id = shard_counter.fetch_add(1, Ordering::Relaxed);
let info = ShardInfo::new(shard_id);   // name = format!("Shard-{id}")
```

`shoal-core/src/server/shard.rs:287-289`

The comment explains why: "A counter to assign shard IDs starting from zero, independent of
executor IDs" (`shoal-core/src/server/shard.rs:695`). Shard names become filenames
(`Shard-0-active`), so they must be stable and dense across restarts. Executor ids are
neither.

> This makes shard identity **assignment-order dependent**. Shard 0 is whichever executor
> reached the counter first, not a fixed core. The id determines both which tablets the shard
> owns and its on-disk filenames, so this is fine within a run and fine across runs *as long
> as the shard count does not change* — ~~which is now checked at startup rather than assumed~~
> and since [F47](../features/local-rehome.md) a changed count is rehomed at startup: the
> files of the executors that no longer exist are moved onto the ones that do, under a
> node-local table that says which executor owns which tablet.
> See [Partitioning](partitioning.md#limitations).
>
> Note the id, not the name, is what routing uses. The vnode ring hashed shard *names* into
> ring positions; the tablet map assigns by index, and `ShardInfo::name` now only names files
> and identifies a `Join`.

## What a shard owns

```rust
pub(super) struct Shard<D: ShoalDatabase> {
    info: ShardInfo,
    conf: Conf,
    ring: Ring,
    comms: Comms<D>,
    pub tables: D,                       // the user's #[db] struct
    table_map: FullArchiveMap<D::TableNames>,
    client_map: HashMap<Uuid, AsyncSender<(Uuid, Span, AlignedVec)>>,
    shard_local_tx: AsyncSender<ServerMsg<D>>,
    shard_local_rx: AsyncReceiver<ServerMsg<D>>,
    loader_channels: HashMap<Loaders, (AsyncSender<..>, AsyncReceiver<..>)>,
    flushed: Vec<(Uuid, Uuid, Span, ResponseKinds)>,
    high_priority: TaskQueueHandle,
    _medium_priority: TaskQueueHandle,
    tasks: Vec<Task<Result<(), ServerError>>>,
    memory_usage: Arc<RefCell<usize>>,
    lru: Arc<RefCell<LruCache<(D::TableNames, u64), usize, BuildHasherDefault<GxHasher>>>>,
}
```

`shoal-core/src/server/shard.rs:219-263`

Note `Arc<RefCell<..>>` for `memory_usage` and `lru`. That combination is normally a red
flag — `RefCell` is not `Sync`, so `Arc<RefCell<T>>` is not `Send` — and here it is
deliberate and correct: the `Arc` shares the cell between the shard and *its own* tables on
the same thread, never across threads. `RefCell` gives interior mutability with no atomic
cost. The shard borrows it directly (`*self.memory_usage.borrow()`,
`shoal-core/src/server/shard.rs:661`) with no synchronisation because there is no other
thread to synchronise with.

## The loop's inbox by level

Since [F174](../features/latency-levels-in-the-shard.md) a shard's loop drains its one kanal channel at each turn into an inbox of four levels, System,
Critical, Standard and Bulk (`shard/inbox.rs`), and handles the head of the highest level that holds a message. A lower
level's head passed over by a higher one is taken ahead of it once it has waited 10 ms, and no sooner than fifty times
its last forced message's hold, a clock a level. A message that came alone while nothing is held is handled as it came.
A connection's opening is handled as it is drained, never held, and a client's cancel and its connection's end wait
behind the lowest level the connection used. The admission bound counts what the inbox holds beside the channel's
length.

## Task queues

~~Each shard creates two glommio task queues with different scheduling characteristics:~~ ~~Each
shard creates four glommio task queues~~ Each shard creates five glommio task queues: the two below,
[F117](../features/scan-class.md)'s scan queue, since
[O192](../appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)
a merge queue its tables' compactors run in, and since [F174](../features/latency-levels-in-the-shard.md) a Critical queue a Critical request's tasks
run in:

```rust
let high_priority = executor.create_task_queue(
    Shares::Static(1000),
    Latency::Matters(Duration::from_micros(500)),
    &high_name,
);
let medium_priority = executor.create_task_queue(
    Shares::Static(500),
    Latency::Matters(Duration::from_millis(100)),
    &medium_name,
);
```

`shoal-core/src/server/shard.rs:294-304`

| Queue | Shares | Latency target | Carries |
| --- | --- | --- | --- |
| high | 1000 | 500 µs | The TCP acceptor (`shard.rs:360`) |
| medium | 500 | 100 ms | ~~Compactor (`fs.rs:130`),~~ loader (`fs.rs:482`), shutdown watcher (`shard.rs:403`), a driver's walk page's reads (F129) |
| merge (O192) | 500 | 500 µs (`steps::MERGE_GOAL`) | Every table's compactor (`FileSystem::spawn_intent_compactor`), and the order index's merges it spawns |
| scan (F117) | 100 | 100 µs | A scan's page's reads, in steps of 64 KiB; since F174 a Bulk request's partition reads and read barriers |
| critical (F174) | 2000 | 50 µs | A Critical request's partition reads and read barriers, the loader, and a Critical connection's read and write relays ~~for its whole life~~ while it carries Critical bundles alone and its principal holds `critical` ([Resolved #538](../appendix/resolved/critical-judged-by-table.md)) |

Glommio uses the shares ratio for proportional CPU time and the latency target to decide how
often to preempt. The intent is clear: accepting connections and serving queries must not be
starved by background compaction, but compaction must still make progress.

**A latency target is what makes a yield real.** glommio's `yield_if_needed` gives the core up
only on a latency-ring event: a ~~socket's receive~~ receive submitted to the ring (`SockRecv`), since
[F181](../features/latency-levels-latency-ring.md) a file read from a Critical queue, another thread's wake, or the preempt timer, which is armed at the shortest target among the queues active at
the reactor's last poll. A Shoal connection's read is none of them: it waits on a `PollAdd` on the main
ring, which only an io poll reaps
([item 471](../appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)), so since
[O224](../appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short) a scan's step
also ends its poll once its shard's last io poll is `scans.poll_budget` past. A disk
completion lands on another ring (a Critical queue's read apart, since F181), so a task that yields in the medium queue, whose target is
100 ms, lets nothing waiting on a sync run before that timer, and `yield_task_queue_now` runs the
next active queue without polling the reactor at all. The shard's loop runs in the executor's default queue, at
no target, so in a burst it gave way only at that queue's 100 ms timer, and every task it spawned waited for it, until
[Resolved #547](../appendix/resolved/log-io-held-by-a-burst.md): its turn now also ends its poll once
`storage.loop_poll_budget` (100 µs) has passed since the last io poll, as a scan's step does, so a burst no longer
holds its logs' writes and syncs, its relays or its timers for the timer's 100 ms. A merge in medium never yielded and held
every write behind it for milliseconds a poll. Since O192 it runs in the merge queue, where its
steps end each poll within its 500 µs target and an item
([Compaction](../storage/compaction.md#a-merge-gives-its-shard-up-between-items)). The merge queue
has medium's shares, so a merge's share of a busy core is what it was, and the write queue's
target, so it never preempts a write's poll sooner than the write queue's own target does: at the
scan queue's 100 µs a saturated shard lost 5.6% of its inserts. Work that must yield to a
write runs in a queue with a target of its own, never in medium.

There is a third, unnamed queue — the executor's default — used by
`glommio::spawn_local` calls that do not specify a queue: the per-client rx/tx relays
(`shard.rs:133-134`, with a `// TODO: do this with a task queue?`) and the intent log's
background writes (`fs/stream.rs:189`). Write completion therefore competes with client IO
on the default queue rather than being explicitly prioritised. The shard's loop runs in that queue too, so
everything it spawns there runs only once the loop yields. In a burst that was the queue's 100 ms timer until
[Resolved #547](../appendix/resolved/log-io-held-by-a-burst.md), since which the loop yields once
`storage.loop_poll_budget` (100 µs) has passed since the last poll of its rings.

`_medium_priority` is stored with a leading underscore because the field is only read when
spawning the shutdown watcher; the handle is otherwise passed to tables at construction.

## Accepting connections

Every shard binds the same address:

```rust
let tcp_sock = TcpListener::bind(self.conf.networking.to_addr())?;
```

`shoal-core/src/server/shard.rs:356`

N shards all binding `127.0.0.1:12000` works because glommio's `TcpListener` sets
`SO_REUSEPORT`, letting the kernel distribute incoming connections across the listeners. The
practical consequences:

- A client connection lands on an arbitrary shard, and that shard becomes the *coordinator*
  for every query on that connection.
- The coordinator is almost never the shard that owns the data. Most queries take one extra
  channel hop - and on a placed cluster node, a query whose owner is on another node takes a
  peer hop instead ([F38](../features/inter-node-transport.md)); the `macro/cluster/hop/` arms
  price the two side by side.
- Because the client keeps a pool of 10–50 connections
  ([The Client](../api/client.md)), a single client is spread across many coordinators.
- A peer's replication lane is the exception. Its hello names the one slot its requests are for,
  and the shard that accepts it hands the connection itself to the executor hosting that slot, so
  its appends are read on the core that applies them rather than hopping
  ([F84](../features/replication-lane-handoff.md)).

## The channel mesh

`Comms<S>` holds one unbounded channel per shard, cloned into every shard so any shard can
reach any other:

```rust
pub(super) struct Comms<S: ShoalDatabase> {
    shards: Vec<(AsyncSender<ServerMsg<S>>, AsyncReceiver<ServerMsg<S>>)>,
}
```

`shoal-core/src/server/comms.rs:11-14`

Both ends of every channel are kept, so `get_shards_channels(i)` hands shard `i` a clone of
its own sender *and* receiver (`.../comms.rs:65-74`). The shard uses the sender to post
messages to itself — which is how loaders, compactors and the shutdown watcher get work back
onto the shard loop.

`broadcast` is used exactly twice: to announce a shard joining the ring
(`shard.rs:370-376`) and to announce a new client to every shard
(`shard.rs:136-138`). The latter is why every shard has a `client_map` entry for every
client: any shard may need to reply directly to any client without a return hop.

## The `Send` escape hatch

kanal channels require `Send`. `ServerMsg::Partition` carries a glommio `ReadResult`, which
is not `Send` because it is tied to the executor that produced it. Rather than restructuring,
the code asserts `Send` by hand:

```rust
/// # Safety
///
/// The Partition variant should not be sent across threads ever.
unsafe impl<D: ShoalDatabase> Send for ServerMsg<D> where ... {}
```

`shoal-core/src/server/messages.rs:131-140`

and again for the container:

```rust
/// # Safety
///
/// This is done to allow kanal mesh to be setup. This is only used internally
/// to Shoal and every variant is Send other then the partition variant which
/// is never sent across threads and that must be upheld by shoal developers
/// by ensuring that loaders only have a channel to their current shard. Loaders
/// should only load data for their shard and no others.
unsafe impl<D: ShoalDatabase> Send for Comms<D> where D::TableNames: Send {}
```

`shoal-core/src/server/comms.rs:16-23`

**This is the single most important invariant in the codebase, and it is enforced only by
convention.** The rule: a `ServerMsg::Partition` may only ever be sent on a shard's own
`shard_local_tx`. It is upheld because `FsLoader` is constructed with a clone of its shard's
sender and no other, and `read_partition` sends to that one channel.

`ServerMsg::PartitionLoadFailed` travels the same sender and so is covered by the same reasoning
([Resolved #16, 51](../appendix/resolved/partition-load-failure.md)). It carries no `ReadResult`,
so it would be safe to send across threads — but it is kept shard local anyway, because the value
of this rule is that it has no exceptions to remember.

If a future change gives a loader, compactor, or any task a sender belonging to a different
shard, `Partition` messages become cross-thread and the program has undefined behaviour with
no compiler error and probably no test failure. Any change touching loader construction
should be read against this invariant.

## Shutdown

Shutdown is polled rather than pushed. `ShoalPool::exit` flips an `AtomicBool`
(`shoal-core/src/server.rs:85-87`) and each shard runs a watcher that checks it every three
seconds:

```rust
loop {
    if should_shutdown.load(Ordering::Relaxed) {
        shard_local_tx.send(ServerMsg::Shutdown).await?;
        break;
    }
    glommio::timer::sleep(std::time::Duration::from_secs(3)).await;
}
```

`shoal-core/src/server/shard.rs:152-164`

So shutdown takes up to three seconds per shard, and the tests pay that cost on every
teardown. Once `Shutdown` reaches the loop, the shard signals its loaders, drains remaining
flushed responses, shuts down tables (which flushes and closes storage), then cancels its
spawned tasks (`shard.rs:645-672`).

## Design notes

**Why thread-per-core at all.** The pitch is that a partitioned workload does not need shared
mutable state, so paying for atomics, cache-line bouncing and lock contention is waste. Shoal
takes that seriously enough to use `Rc` and `RefCell` on the data path and to hand-write
`unsafe impl Send` rather than reach for `Arc<Mutex<_>>`.

**The cost is the routing hop.** Because connections land on arbitrary shards, most queries
cross a channel to reach their data. Shoal accepts this rather than trying to route
connections by key — which would require the client to know the ring.

**Unbounded channels are a deliberate simplification, and a debt.** Every channel in the
system is `kanal::unbounded_async` (`comms.rs:33`, `shard.rs:131`, `fs.rs:276`,
`sorted.rs:175`). Sends never block, so no shard can deadlock waiting on another. But
nothing throttles a client either: a shard that falls behind grows its queue until the
process runs out of memory.

## Limitations

- The `Send` invariant is a comment, not a type. See
  [Known Issues](../appendix/known-issues.md#unsafe-send-invariant).
- Shutdown latency is bounded below by the 3-second poll interval.
- ~~Backpressure at admission only~~ Backpressure by bound, never by a blocking send: a shard's
  mesh queue is judged when a query is routed to it and the channel itself stays unbounded
  ([Resolved #15](../appendix/resolved/shard-mesh-admission.md)), and a table's pending writes and
  parked queries and a connection's owed answers each have a bound of their own
  ([the remainder of item 15](../appendix/resolved/backlog-bounds.md)).
- ~~Failures on the shard loop are handled by `panic!` rather than by degrading — a single
  malformed client message can take down a shard~~ A failure a query meets is answered to that
  query ([Resolved #16](../appendix/resolved/hot-path-panics.md)). An error the shard loop itself
  returns still ends the shard. ~~and a device error reaches it that way~~ A device error on a
  table's intent log no longer does: the table answers the writes it cannot vouch for, refuses
  later ones and keeps serving reads until a restart
  ([Resolved #122](../appendix/resolved/intent-log-failure.md)).
- ~~Per-client relay tasks run on the default task queue rather than a prioritised one
  (`shard.rs:132`, marked TODO).~~ A connection's relays run in the acceptor's queue, and since
  [F174](../features/latency-levels-in-the-shard.md) a Critical connection's in the Critical queue.
