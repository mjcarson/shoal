# The Client

`shoal-client/src/client.rs` — the whole client, ~2700 lines, plus `client/builder.rs`,
`client/messages.rs` and `client/tls.rs`. Unlike the server it runs on tokio, not glommio, so it is
an ordinary async library, and since [F15](../features/client-server-split.md) it is a crate that
links no storage engine.

## Construction

```rust
let client = Shoal::<TestDbClient>::new("127.0.0.1:12000").await?;
```

Against a server that requires authentication ([F12](../features/authentication.md)) there is a
second constructor, which is the only difference at the call site — everything after it is
identical:

```rust
let client = Shoal::<TestDbClient>::with_credentials(
    "127.0.0.1:12000",
    Credentials::scram("reader", "hunter2"),
)
.await?;
```

`Shoal::new` is `with_credentials` with `Credentials::none()`, and both delegate to one private
`connect` so that the ten line `where` clause exists once. Credentials given to a server that
requires nothing are ignored rather than used — the server picks the mechanism, so a client that
holds them still works against every server that has not turned authentication on.

Anything the three constructors do not take goes through the builder
([F16](../features/client-builder.md)) — several servers, a pool sized for this caller, or a
deadline:

```rust
let client = Shoal::<TestDbClient>::builder()
    .endpoints(["10.0.0.1:12000", "10.0.0.2:12000"])
    .pool(PoolConfig { max_size: 200, ..PoolConfig::default() })
    .deadlines(Deadlines { handshake: Duration::from_secs(2), ..Deadlines::default() })
    .credentials(Credentials::scram("reader", "hunter2"))
    .tls(TlsClientOptions::new("/etc/shoal/ca.pem"))
    .build()
    .await?;
```

Every constructor is this builder with everything left at its default, and every default is exactly
the literal it replaced. **An endpoint expands to every address it resolves to**, so a name with
three records behind it produces a client that knows all three; before F16 the client called
`.next()` on that iterator and kept one. One attempt to open a connection walks the whole endpoint
list from a shared turn counter, so a server being down costs one refused connect rather than the
pool's whole connection-timeout budget.

The type parameter is the generated `*Client` marker implementing `QuerySupport`
([Derive Macros](derive-macros.md#step-2-emit-the-supporting-types)), which is what ties the
client to a specific schema.

```rust
pub struct Shoal<S: QuerySupport> {
    pool: bb8::Pool<ShoalConnectionManager>,
    bulk_pool: Option<bb8::Pool<ShoalConnectionManager>>,          // F73
    channel_map: Arc<HashMap<Uuid, Waiter>>,                       // papaya
    channel_queue_tx: AsyncSender<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    channel_queue_rx: AsyncReceiver<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    is_shutting_down: Arc<AtomicBool>,
    dead_conns: Arc<HashMap<u64, ()>>,
    peer_max_frame_bytes: Arc<AtomicU32>,
    peer_max_body: Arc<AtomicU64>,                                 // F73
    streams: StreamConfig,
    proxy_handle: JoinHandle<()>,
    topology: Arc<TopologyState>,                                  // the pushed frame and its routes
    read_options: SendOptions,                                     // F41
    router: Option<Arc<Router>>,                                   // F74, none for Routing::Endpoints
    phantom: PhantomData<S>,
}
```

`shoal-client/src/client.rs`

`channel_map`'s value is a `Waiter { conn: Option<u64>, tx }` rather than a bare sender
([F11](../features/error-channel.md)) — the connection a bundle was written to is recorded beside
the channel its responses go on, so a read loop that dies can fail the queries owed on *its* socket
and no others. `dead_conns` is where a read loop records that it has stopped, and both pool health
checks drain it.

## Split connections

The client's central trick: **write halves go in the pool, read halves go to a proxy.**

```rust
async fn connect_to(&self, addr: SocketAddr) -> Result<ShoalConnection, ConnectError> {
    let mut stream = TcpStream::connect(&addr).await?;
    stream.set_nodelay(true)?;
    let _tls = /* the TLS handshake, under a deadline */;
    let ack = /* the Shoal handshake and the auth exchange, under the same deadline */;
    let id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
    let (tcp_rx, tcp_tx) = stream.into_split();
    self.proxy_tx.send((id, tcp_rx)).await...;
    Ok(ShoalConnection { writer: tcp_tx, id })   // only the write half is pooled
}
```

`shoal-client/src/client.rs`. `ManageConnection::connect` is a loop around this that decides
*which* endpoint to ask ([F16](../features/client-builder.md)); the connection carries an id so a
dead read loop can name itself.

**Longer than a frame.** Since [F73](../features/bodies-across-frames.md) a client asks for streams
at its hello, and `StreamConfig` (`ShoalBuilder::streams`) says what it takes: its frame bound, the
longest answer it assembles (1 GiB), the data frame it cuts its own bundles into (1 MiB), and how
many connections it sets apart for long streams (two). A bundle past the server's frame is sent as
an opener and data frames on one of those; an answer past a data frame arrives as one, assembled by
the connection's reader into one aligned buffer, and nothing above the reader knows. A send whose
answer the caller knows is long is marked `SendOptions::bulk` and goes on a connection set apart
too. `Shoal::connections` says how many of each are open.

```
   Shoal::send  ──▶ pool.get() ──▶ OwnedWriteHalf ──▶ socket
                                                        │
   ShoalTcpProxy ◀── proxy channel ◀── OwnedReadHalf ◀───┘
        │
        │ spawns one TcpProxy task per connection
        ▼
   channel_map[query_id] ──▶ ShoalResultStream
```

The consequence is that **responses are not tied to the connection that sent the request.**
A bundle may go out on connection 3 and its responses arrive on connection 3's read half, but
the demultiplexing is by query id through a shared map, so the streams do not care. This is
what lets the pool hand out connections freely.

Pool settings, all of them `PoolConfig` fields since [F16](../features/client-builder.md) and all
defaulted to the literals they replaced:

| Setting | Default |
| --- | --- |
| `min_idle` | 10 |
| `max_size` | 50 |
| `connection_timeout` | 5 s |
| `idle_timeout` | 300 s |
| `max_lifetime` | 1800 s |

`shoal-client/src/client/builder.rs`, `PoolConfig::default`

`Deadlines::handshake` (10 s) sits beside them and is deliberately *not* on `PoolConfig`:
`connection_timeout` bounds `bb8`'s checkout and retry loop, and the handshake deadline exists
because that timeout does not reach inside `connect`.

`Deadlines::object_attempt` (60 s) bounds an object operation's attempt by its progress: each of
its frames written, then its answer after the last. An attempt past it is given up, a write as
`OutcomeUnknown` and a read as `Timeout`, its connection discarded, and it is tried again under its
identity while its retry budget lasts. Before it an attempt waited with no bound, and the budget
ran only between attempts ([Resolved #308](../appendix/resolved/an-object-attempt-gives-up.md)).

Health checking is partial:

```rust
async fn is_valid(&self, conn: &mut Self::Connection) -> Result<(), Self::Error> {
    // TODO implement a ping/pong type request?
    //
    // reading this entry is what discards the connection, so it is taken rather than peeked
    if self.dead_conns.pin().remove(&conn.id).is_some() {
        return Err(ConnectError::Io(std::io::Error::new(
            ErrorKind::ConnectionAborted,
            "this connection's read half has stopped",
        )));
    }
    conn.peer_addr()?;
    Ok(())
}
```

`shoal-client/src/client.rs`, and `has_broken` does the same check without the `async`

Two different things are being asked. The `dead_conns` half ([F11](../features/error-channel.md))
catches the case these checks used to pass silently: a connection whose **read half** has stopped
is still perfectly writable, and `peer_addr` answers for it, so the pool would hand out a socket
whose answers nobody is listening for. Neither check touches the wire, though — `peer_addr()` asks
the kernel about our own end — so a server that has gone away without its socket being reset still
looks healthy. That needs a `Ping`
([D6](../direction/connection-pool.md#health-checks-that-work),
[item 23](../appendix/known-issues.md#23-client-stream-and-pool-rough-edges)).

## The topology, and routing by it

**Every connection through the endpoints subscribes to the cluster's topology as it opens**
([F39](../features/membership.md)): it writes a `Topology` frame after its handshake, and its
reader installs every frame the server pushes, the newest version winning, into the client's
`TopologyState`. `Shoal::topology()` returns the frame and `topology_changed(since)` waits for a
newer one. A standalone server pushes a frame with no placement.

**Since [F74](../features/client-routing.md) the client routes by it.** Installing a frame builds
a `RouteTable` (`shoal-proto/src/shared/routes.rs`): every tablet's replicas, and the preferred
leader of every table's group over them, by the placement rule the server routes with
(`shoal-proto/src/shared/placement.rs`). Every send then plans its bundle:

- a write, and a read at `Quorum` or on a table whose policy is stronger than `One`, goes to its
  group's preferred leader; a read at `One` to any member holding its tablet, sticking to the run
  it joins and then to the member the client was given as its endpoint, else to a member in turn;
- adjacent queries bound for one node form a run, sent as a frame of its own under the bundle's
  id at its own base index, so every answer comes back under the bundle's indexes; a bundle of
  several runs is read as one stream that ends once every index has been answered;
- a query is never split: a get whose keys live on several nodes goes whole to one, which gathers
  the rest.

```
   Shoal::send ──▶ Router::plan ──▶ runs ──▶ node pools ──▶ each node's sockets
                         │                       │ cannot give one
                    RouteTable ◀── TopologyState  ▼
                                         ▲      endpoint pool
                     pushed frames ──────┘
```

A pool to each node is opened the first time a run goes there (`PoolConfig::per_node`: two kept
idle, at most 32, a one second checkout, set with `ShoalBuilder::node_pool`), from the member's
advertised client address; its connections share the endpoint pool's ids, proxy, credentials and
encryption and do not subscribe. A node that is the client's one endpoint shares the endpoint
pools. A node that cannot give a connection has its runs sent through the endpoints, and one whose
connection died owing answers is routed around for two seconds. `Shoal::routing()` and
`Shoal::node_connections()` say what the client is doing.

| Built with | Sends |
| --- | --- |
| `Shoal::new`, `with_credentials`, `with_options`, `Shoal::builder()` | each query to the node that serves it |
| `ShoalBuilder::routing(Routing::Endpoints)` | every bundle whole through its endpoints, as before F74 |

Routing is advice: the node a query reaches routes it again by its own map, so a stale guess
costs the forward or the hop the query would have taken before F74, never an answer.

## Query ids and channel reuse

Every result stream registers a query id in the shared map:

```rust
let (tx, rx) = match self.channel_queue_rx.try_recv()? {
    Some((tx, rx)) => (tx, rx),
    None => kanal::unbounded_async(),
};
loop {
    if self.channel_map.pin().get(&*query_id).is_none() {
        self.channel_map.pin().insert(*query_id, tx.clone());
        break;
    }
    *query_id = Uuid::new_v4();
}
```

`shoal-client/src/client.rs`

Two things going on. Channel pairs are recycled through `channel_queue` — a finished stream
returns its channels rather than dropping them, so a high-throughput
client stops allocating. And ids are checked for collision and regenerated, so a UUIDv4
collision cannot silently cross two streams' responses.

`channel_map` is a `papaya::HashMap`, a lock-free concurrent map, because the proxy tasks read
it from tokio worker threads while the application registers and removes entries.

Note the check-then-insert is not atomic — two threads could pass the `get` before either
`insert`s. Two independently generated v4 UUIDs colliding makes this unreachable in practice.

## Sending

### One-shot

```rust
pub async fn send(&self, mut queries: Queries<S>) -> Result<ShoalResultStream<S>, Errors>
```

`shoal-client/src/client.rs`

Archive, register the id, grab a connection, write vectored, return a stream. ~~Note the archive
is built *before* the id is finalised by `track_response` — if `track_response` regenerates the
id on collision, the archived bytes carry the old one. Unreachable in practice, but the
ordering is wrong.~~ Since [F42](../features/primary-failover.md) the id is tracked before the
bundle is serialized, so the archived bytes always carry the id the waiter is registered under,
and a pinned id that collides is refused rather than regenerated.

Convenience wrappers:

| Method | Behaviour |
| --- | --- |
| `send_one(query)` | One query, one response, checks success |
| `exec(queries)` | Drains the stream, collects failures into `Errors::BulkError` |
| `exists(query)` | Returns `bool`; missing data is not an error |
| `send_with(queries, &options)`, `send_one_with(query, &options)`, `stream_with(options)` | The same, saying how the bundle's reads are served ([F41](../features/read-consistency.md)) |
| `exec_with(queries, &options)` | Drains the stream into a `Vec<ShoalResponse>`, and retries the whole bundle under its identity when the options say to ([F42](../features/primary-failover.md)) |
| `at(level).send(..)`, `.exec(..)`, `.send_one(..)`, `.stream()` | The same with the client's read options, at a latency level ([F173](../features/latency-levels-on-the-wire.md)) |

`SendOptions` names a read level - `ReadLevel::One`, the local replica's applied state, or
`ReadLevel::Quorum`, a barrier from the tablet's leader and an application wait through it - a
deadline shorter than the server's `networking.query_deadline`, and up to sixteen session tokens
that earlier writes handed back, so the reads are served past them. `ShoalBuilder::read_options`
sets a default for every send. A server that does not read the section is sent none and serves
the bundle as it always has; `ShoalResponse::session_token()` is the token a committed write's
answer carried, if the server sent one.

Since [F173](../features/latency-levels-on-the-wire.md) `SendOptions::latency(LatencyLevel)` names the bundle's
**latency level**, `Critical`, `Standard` or `Bulk`, in two of its frame header's flags rather than the read section, so
every node reads it and a node built before levels keeps it and serves the bundle at its default, Standard.
`client.at(LatencyLevel::Critical)` is a borrowing handle that sends at a level with the client's own options. A level
past what the principal holds is refused by name: Critical needs the `critical` privilege on every table the bundle
names. A bundle at Standard or Bulk needs nothing past its queries' privileges; a whole scan, a listing or an aggregate at
Standard, above its default of Bulk, needs `standard` or `critical` ([Resolved #537](../appendix/resolved/standard-scans-granted.md)). ~~No node honours a level yet; it is carried and judged.~~ Since [F174](../features/latency-levels-in-the-shard.md) a node's shard takes a
Critical bundle ahead of its Standard and Bulk work, and a Bulk one within a bound behind it. A Critical bundle goes
on connections of its own, `StreamConfig::critical_connections` of them to each node (two unless set, opened when
first needed, zero for none), which a node reads and writes in its shard's Critical queue for a principal that may
name Critical; `Shoal::critical_connections()` counts what is open.

Since [F42](../features/primary-failover.md) `SendOptions` also names an **identity** and a
**retry**, neither of which rides the wire. `identity(uuid)` pins the bundle id, which is the
request identity every replicated command carries, so a second send under it is answered by the
group's retry table as the first was - the original result, applied once - across a leader
change and across a restart; a pinned id still in flight is `Errors::Config`. `retry(within)`
makes `send_one_with` and `exec_with` repeat the send with a backoff from twenty milliseconds
to half a second while the answer says to try again - `NotLeader`, `Unavailable`,
`QuorumUnavailable`, `ConnectionLost`, `OutcomeUnknown`, `Timeout`, a lost connection or a dead
pool - and stop on anything definite; `ShoalResponse::attempts()` says how many times and
`bundle()` under which id. A send with a `deadline` has a timer of its own a second past it:
when nothing has answered by then the waiter is withdrawn and the caller gets `Timeout`, an
unknown outcome, which is exactly what the identity is for. `stream_with` ignores `retry`.

`send` and `send_one` each have a `_stamped` twin returning `(…, BatchStamps)` — when the bundle
entered, when it finished serializing, when a pooled connection was acquired, and when its last
byte was written. The plain forms delegate and drop them. `BatchStamps` is a zero sized type unless
the crate is built with `stage-profile`, so this is free for everyone who is not the benchmark
harness's stage layer, which is the only caller
([Resolved #76](../appendix/resolved/stage-join.md)).

`exists` is constrained by a marker trait so only exists queries can be passed:

```rust
pub trait ExistsQuery {}
pub async fn exists<Q: ExistsQuery + Into<S::QueryKinds>>(&self, query: Q) -> Result<bool, Errors>
```

`shoal-proto/src/shared/traits.rs`, `client.rs`

A small, effective use of the type system: the response-kind mismatch this would otherwise
produce is a compile error rather than a runtime `UnexpectedResponseKind`.

### Streaming

```rust
let (mut query_stream, mut result_stream) = client.stream()?;
```

~~`stream()` and `stream_unordered()` return a pair sharing one query id.~~ Each bundle a
query stream sends has **an identity of its own**, a `Uuid::now_v7()` minted as it is sent, and a
slot in the shared map routed to the stream's channel, removed once the bundle's last answer
arrives. A shared id made every write on a stream as old as the stream to a group's retry window,
which refused all of them once the stream outlived it
([Resolved #138](../appendix/resolved/stream-bundle-identity.md)).
Queries can be pushed indefinitely; `ShoalQueryStream::send` advances `base_index` by the
number of queries sent so indices stay globally ordered across bundles, whatever identity each
bundle carries.

Both set `unbounded_queries: true`, which makes the result stream **ignore the server's `end`
flag** and terminate only on `ShoalQueryStream::close`, which posts a local
`ClientMsg::End(base_index)` directly into the response channel. This
is why the server's `end` computation being wrong for streamed bundles never surfaced in
streaming tests — the flag was simply not consulted on that path. It is
[fixed](../appendix/resolved/sorted-limit.md) now, but nothing on this path depends on it.

## Result streams

| Type | Guarantee | State |
| --- | --- | --- |
| `ShoalResultStream` | Strict index order | `BTreeMap<usize, ClientMsg>` of early arrivals |
| `ShoalUnorderedResultStream` | As they arrive | `BTreeSet<usize>` of seen indices, for completion only |

Ordered reassembly (`shoal-client/src/client.rs`): if the head of `pending` is `next_index`,
pop and return it; otherwise wait for the next message, return it if it is `next_index`, else stash
it.

The unordered stream returns everything immediately and tracks `next_index` only to know when
the stream is complete — it advances `next_index` past every
contiguous run of seen indices so it can recognise the end.

**Memory:** an ordered stream holds every out-of-order response until the gap fills. One slow
partition blocks the stream and buffers everything behind it. The unordered stream exists
precisely to avoid that, at the cost of ordering.

### The reorder buffers

This is the only client state that spans responses, it is the part most likely to be wrong, and it
has [no test at all](../appendix/test-coverage.md#the-streaming-client-apis). So what makes it
sound is worth writing down separately from what it does — three facts hold it up, and none of them
is local to the code that depends on them.

**One query index yields exactly one response.** `pending` is a `BTreeMap<usize, ClientMsg>` keyed
by the response's index, and `insert` on a `BTreeMap` overwrites. That would silently drop a
response if two ever shared an index. They cannot: `ResponseAction` has no variant that a query
answers more than once — a get answers `Get(Option<GetRows<T>>)` with every row it found, not a row at a
time, and the `Error` variant [F11](../features/error-channel.md) added is applied *in place of*
whatever a query answered rather than alongside it, at one site per table — and the shard replies
once per query it handles
(`shard.rs:717-744`), merging the shares of a split query before replying rather than forwarding
each (`:765-822`). **Anything that makes a query answer twice breaks the reorder buffer, not just
the caller's row count.** That is the sharp end of
[item 52](../appendix/known-issues.md#52-a-resident-hit-in-exists-answers-a-query-a-blocked-clone-will-answer-again),
which is a path where one does.

**`End` cannot collide with a response.** The terminator shares the same map:
`self.pending.insert(index, ClientMsg::End(index))`. It is safe because
`ShoalQueryStream::close` posts `ClientMsg::End(self.base_index)` *after*
`base_index` has been advanced past every query sent (`:1341`), so its index is always one past the
last response index rather than equal to one.

**A stashed response keeps its own arrival time.** `wait_for_next_response` takes a stashed
`ShoalResponse` back apart into its buffer and its stamps before re-wrapping it (`:960-961`), so a
response that waited in the buffer is not re-stamped when it finally comes out. A stage profile
would otherwise attribute the wait to the server.

~~**What is *not* upheld: releasing the slot.** The `channel_map` entry and the pooled channel pair
are released inside the `if end` arm of `next` (`:1032-1039`), and neither stream type implements
`Drop`. A stream abandoned before its last response — or one whose `next` returns `Err` — leaves
both behind, permanently
([item 60](../appendix/known-issues.md#60-a-result-stream-that-is-not-drained-to-the-end-leaks-its-slot-in-the-client)).
`send_one` and `exists` avoid it only because a single-query bundle's one response *is* the end of
its stream.~~ **Releasing the slot is upheld**: both stream types remove their slot on `Drop`
([Resolved #60, 130, 131](../appendix/resolved/stream-connection-accounting.md)); only the channel
pair of a stream dropped early is not reused (item 60's remainder).

### Abandoning a stream cancels it

Since [F75](../features/client-cancel.md) a result stream that ends before its answers are all
in - dropped, timed out at the client's deadline, or ended by an error - cancels what it is still
owed: one `Cancel` on every connection that still owes it answers, to a server that granted
cancels at the hello. The server stops writing the bundle's answers, cuts a streamed one between
two frames, and answers `Cancelled` instead of running any of its reads still waiting - a write
still runs, and only its answer is dropped; a stream
of a query stream cancels each of its bundles still owed answers. Nothing changes for the caller:
dropping a stream is still how a stream is abandoned, and a retry under the same id sent after it
is answered in full. The server's acknowledgement is read by the client and never returned.

```rust
// read the first answer and let the rest go; the server stops working on them
let mut stream = client.send(queries).await?;
let first = stream.next().await?;
drop(stream);
```

`ShoalBuilder::cancel_abandoned(false)` builds a client that only forgets an abandoned stream, as
every client did before F75.

## ShoalResponse

The zero-copy wrapper — a self-referential struct:

```rust
pub struct ShoalResponse<S: QuerySupport> {
    _buff: AlignedVec,
    archived: *const <S::ResponseKinds as Archive>::Archived,
    phantom: PhantomData<S>,
}
```

`shoal-client/src/client.rs`

`_buff` owns the bytes read off the socket; `archived` points into them. Nothing is copied and
nothing is parsed — accessing a row is a pointer cast.

The safety argument, from the source:

```rust
// SAFETY: AlignedVec is Send, and our pointer points into our own buffer
// which we own and control. As long as we never expose &mut access to _buff,
// this is safe to send across threads.
unsafe impl<S: QuerySupport> Send for ShoalResponse<S> where ... {}

// SAFETY: We never mutate the buffer after construction, and references
// obtained from get() are safe to share across threads as long as
// Archived<T> is Sync.
unsafe impl<S: QuerySupport> Sync for ShoalResponse<S> where ... {}
```

`shoal-client/src/client.rs`

It holds: `_buff` is never exposed mutably, and `AlignedVec`'s heap allocation does not move
when the struct moves. The invariant to preserve is "no `&mut` to `_buff`". `inner(self)`
consumes the struct to return the buffer for recycling, which is fine.

Accessors, all going through `unsafe { &*self.archived }`:

| Method | Returns |
| --- | --- |
| `access::<T>()` | `Option<&ArchivedVec<Archived<T>>>` — the rows, still archived |
| `suceeded(opts)` | Whether the query met the success criteria *(sic)* |
| `kind()` | Which `ResponseActionNames` this is |
| `get_exists()` | `Option<bool>` |
| `get_index()` | The response's index |
| `format_response()` | `(headers, rows)` as strings, for shoalctl |

`shoal-client/src/client.rs`

Typical use:

```rust
let response = client.send_one(TestRecordGet::new(vec![key])).await?;
let access = response.access::<TestRecord>()?.unwrap().first().unwrap();
let record = TestRecord::deserialize(access).unwrap();
```

`shoal/tests/persistent_sorted_table.rs:80-88`

Note that `access` hands back archived rows — deserializing is the caller's choice, so a caller
reading one field of one row never materialises the rest.

## Success criteria

```rust
pub struct QuerySuceededOpts {
    pub insert: bool,
    pub update: bool,
    pub get: bool,
    pub delete: bool,
    pub exists: bool,
}
```

`shoal-client/src/client.rs`

Defaults to `true` everywhere, so by default **a get that finds nothing
is an error**, and so is an update that matched no row. A conditional write that was refused
([F68](../features/conditional-writes.md)) is always an error, whatever the options say:
`Errors::Refused { reason, .. }`, with `reason` one of `RowExists`, `RowMissing` and
`RowMismatch`. An update, conditional or not, that would grow its row past its node's row bound is refused the same way
with `RowTooLarge` ([Resolved #378](../appendix/resolved/update-row-bound.md)), as a declared table's write is with
`KeyCollision` or `OrderEntry`, and every table's write of a key whose identity another key's live partition has
with `KeyCollision` ([Resolved #453](../appendix/resolved/key-named-for-every-table.md)). A caller reading a bundle gets the same reason from `ShoalResponse::refusal()`. `send_one` and `exec` apply the
default, which is why the tests treat a missing row as a failure. To treat absence as normal,
pass an opts value with `get: false`, or use `exists`.

## Buckets and objects

A schema that declares `posters: Bucket<Posters>` reaches the bucket's objects by path, through a
handle, never through a query ([F80](../features/object-wire.md)):

```rust
let posters = client.bucket::<Posters>();
// a whole object, checksummed, under an identity a retry reuses
let info = posters.put("alien/one-sheet.png", &bytes).await?;
// whole, or a range into a buffer, each range's CRC-64/NVME checked once all of it is in
let (info, bytes) = posters.get("alien/one-sheet.png").await?;
let read = posters.read_at("alien/one-sheet.png", 4096, &mut buf).await?;
// what it is, and whether a delete removed one
let info = posters.stat("alien/one-sheet.png").await?;
let removed = posters.delete("alien/one-sheet.png").await?;
// a file that reads and seeks; a seek sends nothing
let mut file = posters.open("alien/one-sheet.png").await?;
// since F86: written in place, appended to and cut, each under an identity a retry reuses
posters.write_at("alien/one-sheet.png", 4096, &patch).await?;
let grown = posters.append("alien/one-sheet.png", &tail).await?;
posters.truncate("alien/one-sheet.png", 1 << 20).await?;
// and a handle that retries for ten seconds at most, or sends each operation once with zero
let patient = posters.retry(std::time::Duration::from_secs(10));
```

`put_with` takes `PutOptions`: attributes (content type, encoding, cache control, user metadata,
tags), an identity of the caller's, and a retry bound. An operation that fails retriably is sent
again under the same identity until `DEFAULT_OBJECT_RETRY`, thirty seconds, and a retried put is the
same write. An object outcome a bucket answers with is `Errors::Object { outcome, .. }`: `NotFound`,
`TooLarge`, `BadPath`, `BadAttributes`, `ChecksumMismatch` or `UnknownBucket`, and since
[F86](../features/replicated-pools.md#the-client) `NotReady` (the bucket's pool cannot take the
write, in readiness's words, or the node's object executors are still starting), `Unsupported` (~~an erasure coded pool, until M18~~ sent by no build since [F90](../features/erasure-coded-pools.md), which writes one; a cluster below wire 12 answers `NotReady` for it), `Busy` (every try
met another write committing over it) or `TooManyFloors` (a truncate past the floors an entry
keeps). `NotReady` and `Busy` are retried under the operation's identity until the bound, as a
retriable failure is. Every other failure is the `Errors::Server` a query would have met.

Object operations travel only on a connection the server granted `CLIENT_CAP_OBJECTS`, which it
grants beside streams, on F73's connections set apart for long streams (on the shared pool only
when a client keeps none apart). A client that routes sends one to the node leading its row. `client.objects(BucketId)` is the same operations untyped, which
is what the bench drives. `.latency(LatencyLevel)` on either names its operations' latency level, Standard unless named;
an operation carries it only to a node whose ack said it reads levels, and Critical needs `critical` on the bucket
([F173](../features/latency-levels-on-the-wire.md)); a listing through the handle at Standard needs `standard` or
`critical` on it ([Resolved #537](../appendix/resolved/standard-scans-granted.md)). ~~Writing in place and truncating are M15's.~~ Since
[F86](../features/replicated-pools.md#the-client) the handle writes in place (`write_at`), appends
(`append`, at the size the server reads, so two appenders never overwrite each other) and cuts or
extends with zeros (`truncate`). An object past its pool's inline threshold is kept as stripes, and
a read of one is answered in ranges of at most 4 MiB: `get`, `read_range` and `ObjectFile` ask for
one after another, pinning the object's id and content version, and start the read again, at most
eight times, if either changes under them. `ObjectFile` is tokio's `AsyncWrite` too: what is written
is buffered to a mebibyte and flushed as a `write_at`. It can be held on a spawned task since
[Resolved #558](../appendix/resolved/an-open-object-on-a-task.md). Until
[Resolved #559](../appendix/resolved/a-stale-range-of-an-open-object.md) a read through it longer than 1 MiB could repeat a range
in place of the next. It checks no whole-object checksum. ~~A caller that reads to the end can hold
what it read to `info().checksum`, as shoalctl's downloads do.~~ `info().checksum` is a `stat`'s, which has one only for an
object kept in its row and is 0 for any other ([Resolved #560](../appendix/resolved/an-object-with-no-checksum.md)). A caller that
must have one version of an object reads it with `read_range`, whose bytes are held to their own checksum, and compares each
answer's `object` and `content_version` with the first's.

## Scans

`client.scan` reads a table whole, a page at a time ([F145](../features/scan-driver.md)). It takes the
`{Row}Scan` the table derive generates beside `{Row}Get`: a get without keys, with the same filter,
limit and projection.

```rust
let released = MovieFilter { status: Some(vec!["Released".to_owned()]), ..Default::default() };
let scan = MovieScan::new().filters(released).projection::<MovieTitle>();
let mut rows = client.scan(scan).start().await?;
while let Some(title) = rows.next().await {
    index.add(title?);
}
```

Rows come back in no order across tablets. `next_page` hands out a whole page at once, which may hold
no row; a short or empty page is not the end, `None` is. `MovieScan::new().partitions()` asks for an
unfiltered scan's answer as whole partitions, which the client decodes into the same rows.

`checkpoint()` is the scan's resume token, bytes to keep anywhere, covering exactly the pages handed
out whole. `client.resume(&token, scan)` goes on from one on any client, and refuses by name a token
that is damaged or was taken from another table's scan or another filter's. `split(n)` cuts a scan into
`n` builders over disjoint tablets for `n` workers. Dropping a scan cancels its pages in flight.

`client.scan_text("SCAN Movie WHERE year = 1982 LIMIT 10")` scans by SHQL's statement
([F146](../features/shql-scan.md)); its rows are each row's values as strings, under the headers
`QuerySupport::parse_scan` names.

`.latency(LatencyLevel)` names a scan's latency level, Bulk unless it is named, as it does an aggregate's and a listing's;
it is no part of the scan's identity nor its token. A page names its level only to a node that said, at its hello, it
reads levels, and goes at its default to any other ([F173](../features/latency-levels-on-the-wire.md)). SHQL's
`AT <level>` before a statement sets it from text.

A scan needs the `scan` privilege on its table, which `read` does not imply. **A get that names no key
is not a scan**: it is refused `InvalidRequest`
([Resolved #381](../appendix/resolved/empty-get-refused.md)).

~~Only a standalone node answers scans today. A cluster's are
[M25](../future-work/scans/milestones.md)'s.~~ A cluster answers them since M25, to a client routing by topology.

### Ordered scans

A table that declares an order ([F163](../features/declared-order.md)) is read in that order by `client.ordered`, one
placement value at a time between two order values ([F167](../features/client-ordered-scan.md)):

```rust
let scan = ReadingScan::under(ReadingPlacement { sensor: 7 })
    .from(ReadingOrder { day: 100 })
    .to(ReadingOrder { day: 200 });
let mut days = client.ordered(scan).start().await?;
while let Some(entry) = days.next().await {
    chart.add(entry?);   // a ReadingEntry: the sensor, the day and the covered fields
}
```

Its entries come from each tablet's order index alone, no partition read; `client.ordered_rows(scan.rows())` hands
out whole rows instead, each partition read where it lies. A value spread over several tablets is merged into one
ordered range. `checkpoint()` and `resume_from(&token)` go on past the last entry handed out on any client. An ordered
scan needs `scan` on its table, and a cluster answers one once wire 22 is activated. Its latency level is Standard unless
`.latency(..)` names another.

## Keys a caller names

`client.step_keys` reads a list of keys the caller already has, in the caller's order
([F149](../features/key-steps.md)). The keys are cut into steps of 64, each one get its closure makes,
and four steps are in flight at once; each key comes back with the rows its step's get found for it,
read in place from the answer.

```rust
let mut steps = client.step_keys::<Movie>(ids, |keys| MovieGet::new(keys).into());
while let Some(found) = steps.next().await {
    let found = found?;
    println!("{:?}: {} rows", found.key(), found.len());
}
```

A key named twice comes back twice, and a key that found nothing comes back with no rows. A key whose partition's
identity another key of its step shares is asked in a step of its own, so it comes back with its own rows alone
([Resolved #453](../appendix/resolved/key-named-for-every-table.md)). The closure's
get keeps its filter, projection and limit, a limit holding each step; a projection's rows are read with
`step_keys_as::<Movie, MovieTitle>`. `.chunk(n)`, `.window(n)` and `.options(SendOptions)` set the
step, the window and how each step is served and retried. A step the node refuses ends the helper by
its refusal, after every key before it, and dropping the helper cancels its steps.

Beside a get a key it saves a round trip a key; beside one get naming every key it holds a window of
answers rather than all of them, and hands out the first keys sooner. It cannot find keys it was not
told about: a table read whole is a scan.

## Shutdown

```rust
impl<S: QuerySupport> Drop for Shoal<S> {
    fn drop(&mut self) {
        self.is_shutting_down.store(true, Ordering::Relaxed);
        self.proxy_handle.abort();
    }
}
```

`shoal-client/src/client.rs`

The flag lets in-flight proxies distinguish a clean shutdown from a server failure — EOF while
shutting down returns `Ok(())` rather than an error. `abort()` stops the
acceptor loop; per-connection proxies are separate tasks and are not aborted, ending when
their sockets close.

## Design notes

**Split the socket, pool one half.** A pool of full-duplex connections would need each response
routed back to the connection that sent it, forcing the caller to hold the connection for the
whole query. Splitting means the write half is held only for the write, and responses are
demultiplexed by id — so a slow query never occupies a connection.

**Recycle channels, not just connections.** Kanal channel pairs are pooled through
`channel_queue`, so steady-state operation allocates neither connections nor channels.

**Zero-copy responses, honestly.** Reading into an `AlignedVec<16>` and holding a pointer is
what makes the response path genuinely allocation-free per row. Note this is only true on the
response side; requests are fully deserialized server-side
([Request Lifecycle](../architecture/request-lifecycle.md#3-coordinating-fan-out)) despite the
branch name.

**What these choices cost later.** Two of them are load-bearing for work that has not been done.
The flat pool of interchangeable connections is what
[D7](../direction/shard-aware-routing.md#what-it-breaks) would have to give up to route a query to
the shard that owns its tablet. *[F74](../features/client-routing.md) gave it up a step: there is
a flat pool to each node now, interchangeable among themselves, and the endpoint pool beside
them; a pool to each shard is what would go further.* And the zero-copy read is the property
[D4](../direction/encryption.md#the-options) had to work around, because
the conventional way to add TLS decrypts into a buffer the TLS library owns and copies from there —
which is correct, measurably slower, and would not be caught by anything in this repository.
**That one has been paid off**: [F14](../features/encryption-in-transit.md) hands the negotiated
keys to the kernel, so `read()` returns plaintext into the `AlignedVec<16>` this page describes and
the read loop is byte for byte what it was. It is worth noting *how close that came to going the
other way* — D4 recommended an API that would have copied while reading as though it did not.

## Limitations

Most of this list is one page: [D6](../direction/connection-pool.md) designs a pool with deadlines,
a health check that works, a builder, an endpoint list, and a `Drop`. **The builder and the endpoint
list are built** ([F16](../features/client-builder.md)); the deadlines and the `Drop` are next, and
the health check needs the `Ping` and `Pong` that are defined and unwired message types
([F10](../features/framing-and-protocol-evolution.md)).

**A connection now shakes hands before it is used.** `Shoal::new` opens ten connections and each
exchanges a `Hello`/`HelloAck` carrying the protocol version, a compile-time fingerprint of the
schema, the largest frame each side will accept, and — since
[F12](../features/authentication.md) — which authentication mechanisms the client can do and which
one the server picked. A client built from a different schema than the server is refused with both
fingerprints in the error:

```rust
Err(Errors::Handshake(ConnectError::Protocol(ProtocolError::SchemaMismatch { ours, theirs })))
```

Because `bb8` retries a failed connect with backoff until its five second connection timeout
elapses, and a schema mismatch is permanent, that error takes about five seconds to arrive. The
same is true of a refused credential, for the same reason.

**Authentication is per connection, and the pool opens ten.** The credentials live on
`ShoalConnectionManager`, which is where `bb8` makes a connection, so a connection the pool opens
to replace a dead one re-authenticates with no code anywhere else. The cost of that is that a cold
`Shoal::with_credentials` runs ten SCRAM exchanges concurrently, each of them three round trips and
a PBKDF2 derivation on both ends. Nothing measures it
([O30](../appendix/optimizations.md), and [F12](../features/authentication.md#performance)).

- Health checks do not detect a dead peer
  ([D6](../direction/connection-pool.md#health-checks-that-work)).
- ~~No retry, no reconnect logic above bb8, and no request timeout anywhere
  ([D6](../direction/connection-pool.md#deadlines), and
  [retries](../direction/connection-pool.md#retries), which are only safe for `Get` and `Exists`).~~
  Since [F42](../features/primary-failover.md) a send with a deadline has a timer, and a send
  under an identity and a retry budget is repeated safely for writes too, since the identity
  is what the server answers a repeat by. Streams still never retry, and there is still no
  reconnect logic above bb8.
- Ordered streams buffer unboundedly behind a gap.
- Routing stops at the node: a query reaching its node is handed to its slot's executor over a
  channel, and a write reaches its group's preferred leader, which an election can move away
  until the lead is handed back ([F74](../features/client-routing.md#limitations)).
- ~~Only one endpoint is ever known — `Shoal::new` takes the first address `lookup_host` returns,
  so there is no failover.~~ Built as [F16](../features/client-builder.md): a client knows every
  address every endpoint it was given resolves to, and one attempt to connect walks all of them.
  What remains is that endpoints are tried in order rather than by health, so a dead one is retried
  on every connection whose turn starts at it.
- ~~No server-side error channel, so failures arrive as closed connections.~~ Built as
  [F11](../features/error-channel.md): a query that failed comes back as
  `Errors::Server { code, msg, .. }`, and `response.error()` answers it directly. What remains is
  that a *frame-level* failure names the bundle rather than one query in it, and that `send_one`
  still treats an empty get as a failure
  ([item 55](../appendix/known-issues.md#55-a-get-that-found-nothing-is-reported-as-a-query-that-failed)).
- ~~**No authentication and no encryption**, so anything that can reach the port can read and
  write any table.~~ Half built as [F12](../features/authentication.md): a client can prove who it
  is with `with_credentials`, and a server can refuse one that cannot. What remains is that there
  ~~is no TLS, so the username and the whole exchange are visible on the path
  ([D4](../direction/encryption.md))~~ is no TLS *by default* — a listener encrypts when its config
  says to ([F14](../features/encryption-in-transit.md)) and serves plaintext otherwise, so on a
  default deployment the username and the whole exchange are still visible; ~~that a principal that
  authenticated may still read and write any table, because there is no authorization;~~ and that a
  server with no `auth` section — the default — still requires nothing of anybody. A principal is
  held to what it was granted since [F77](../features/authorization.md): a query on a table it holds
  no grant for answers `Errors::Server { code: Unauthorized, .. }`, and the rest of its bundle runs.
- **Credentials cannot be changed on a live client.** They are given to the constructor and held
  by the pool for the life of the client, so rotating a password means building a new `Shoal`
  ([D6](../direction/connection-pool.md#a-builder)).
- **A query's response type is not checked at compile time.** `access::<T>()` takes the row type
  from the caller and a wrong one fails at runtime with `Errors::WrongType("Wrong Type!")`, which
  names neither type ([D8](../direction/typed-queries.md)). Since
  [F11](../features/error-channel.md) a query that *failed* is no longer reported that way — it
  answers `Errors::Server`, so "you asked for the wrong type" now means only what it says.
- **The client links glommio**, and therefore io_uring, whether or not it will ever start a server —
  the `server` feature that appears to make it optional does not work
  ([item 54](../appendix/known-issues.md#54-a-schema-still-declares-rkyv-and-deepsize2-itself),
  [D5](../direction/runtimes.md)).
- `ShoalResultStream::skip(0)` panics with an integer underflow
  — the decrement precedes the zero check.
- ~~**A stream that is not drained to its end leaks its slot in `channel_map` and its pooled channel
  pair**, because neither stream type implements `Drop`~~ **A stream that is not drained to its end
  does not return its pooled channel pair to the reuse queue**; its slot is removed on `Drop`, and
  since [F75](../features/client-cancel.md) what it is owed is cancelled
  ([item 60](../appendix/known-issues.md#60-a-result-stream-that-is-not-drained-to-the-end-leaks-its-slot-in-the-client)).
  ~~the release is inside `next`'s `if end` arm~~ — [F11](../features/error-channel.md) moved it so
  that it also runs when `next` returns `Err`, which was one of the three ways to leak. Dropping the
  stream early and `skip`ping past the end are the other two, and both remain.
  Responses the server later sends for that query are then delivered into an unbounded channel with
  no reader.
- `Shoal::send` archives the bundle before the id is finalised.
- Two large blocks of commented-out code remain.
- `suceeded` and `QuerySuceededOpts` are misspelled in the public API.
- ~~**Nothing *attributes* any of this.** `client.rs` carries no `tracing` spans and no `hotpath`
  scopes~~ — it carries both since [F16](../features/client-builder.md), and the `transport/*`
  workloads that bound the total are built ([F13](../features/transport-workloads.md)). So step 0
  of the [Direction](../direction/overview.md) chapter is done and
  [O28](../appendix/optimizations.md) and O30 are adjudicable. **What the spans still do not do is
  reach anything**~~: nothing in the workspace calls `trace::setup`~~ ~~— the bundled example calls
  it now […] `shoal-workload` and `shoalctl` still install no subscriber, so a benchmark capture's
  `tracing` section still configures nothing~~ — **the example and `shoal-workload` both call it**,
  so the client's spans reach a collector on every benchmark run and a capture honors its
  `tracing:` section ([F34](../features/benchmark-tracing.md)). ~~`shoalctl` and~~ The tests still
  install nothing, and `shoalctl` has kept [a log](../operations/shoalctl.md#the-log) since 2026-12-22 ([item 69](../appendix/known-issues.md)). What F16 measured is still a statement
  about spans nobody was listening to: it was taken before any of this, under no subscriber.
  **And they are no longer a trace of their own**: [F35](../features/wire-trace-context.md) put a
  W3C trace context on the request frame, so a client built with `otel` is the *parent* of every
  span the server opens answering it — and the return half rejoins it too, since `Waiter` now parks
  the span a query was sent in and `Shoal::response` and both `next()`s hang off it. Those last
  three are spans this page and
  [Observability](../operations/observability.md) each claimed for two features before either
  had them.
