# Wire Protocol

Shoal speaks a framed binary protocol over TCP. Every frame opens with the same eight bytes; a
connection opens with a handshake that agrees a protocol version, a schema, and — since
[F12](../features/authentication.md) — optionally an authentication mechanism. Since
[F14](../features/encryption-in-transit.md) the whole of it can run inside TLS 1.3, which is
established before the first byte of this format crosses and which the format itself knows nothing
about: the kernel does the record layer, so every layout below describes plaintext either way.

The format lives in one place — `shoal-core/src/shared/protocol.rs`, with `protocol/handshake.rs`,
`protocol/fingerprint.rs`, `protocol/error.rs` and `protocol/auth.rs` beside it. It depends on
`core` and `uuid` and nothing else, which
is deliberate: the server reads with glommio and the client with tokio, and the two share every
decision in the module and none of the I/O ([F10](../features/framing-and-protocol-evolution.md)).

## The header

```
 ┌─────────┬─────────┬──────────┬────────────────────┐
 │ version │  type   │  flags   │   length (u32 LE)  │
 │  (1 B)  │  (1 B)  │  (2 B)   │       (4 B)        │
 └─────────┴─────────┴──────────┴────────────────────┘
```

**These eight bytes mean the same thing in every protocol version.** The version byte is at offset
0 and the length is at offsets 4..8, and neither ever moves. That is what lets a peer read a frame
written in a version it does not speak, report which version it saw, and drain exactly the right
number of body bytes before it replies — which is what a version refusal is made of. A future
version may add meaning to the flag bits or change what follows the header; it may not move these
two fields.

**`length` counts every byte after the header**, including a response frame's query id and a
request frame's trace context. It is not the payload length. That is what lets a peer skip a frame
whose type it does not know, and it is what makes `decode_response`'s "shorter than its own query
id" check possible — and `Header::request_payload_len`'s "shorter than the trace context it claims"
check beside it.

`version` is `PROTOCOL_VERSION`, ~~currently 1~~ ~~currently 3~~ ~~**currently 4**~~ ~~**28 since
O214**~~ ~~**29 since [F172](../features/scrub-shortfall.md)**~~ ~~**30 since [F173](../features/latency-levels-on-the-wire.md)**~~ **31 since [Resolved #537](../appendix/resolved/standard-scans-granted.md)**. ~~A frame naming
any other version is refused.~~ Since [F48](../features/rolling-compatibility.md) a frame is read at any version from
`MIN_PEER_VERSION` (4) up to it, the one a peer link negotiated, and a client's frames name `CLIENT_WIRE_VERSION`
(6); a version moves with a node's own formats as well as its frames, and neither 28 nor 29 moved a frame here, nor did 30, which gates committing the `critical` grant, nor 31, which gates committing the `standard` grant. It went to 2 when a get's answer started carrying the index of the
partitions its rows came from ([F27](../features/grouped-responses.md)), to 3 when a request
frame started being able to carry a trace context ([F35](../features/wire-trace-context.md)),
and to 4 when a tablet group's log gained the scrub entry and the replication lane the digest
and quarantine requests ([F44](../features/repair.md)) - not a framing change on this lane, but
a peer built before it would apply the entry as a write with no payload, and the peer hello's
exact match is what keeps it out.

`type` is one of ~~twelve~~ ~~twenty-seven~~ ~~twenty-nine~~ thirty-one, with discriminants that are explicit, start at 1, and are never reused:

| Type | Byte | Direction | Wired |
| --- | --- | --- | --- |
| `Hello` | 1 | client → server | yes |
| `HelloAck` | 2 | server → client | yes |
| `Auth` | 3 | client → server | yes — [F12](../features/authentication.md) |
| `AuthResponse` | 4 | server → client | yes — [F12](../features/authentication.md) |
| `Queries` | 5 | client → server | yes |
| `Response` | 6 | server → client | yes |
| `Ping` | 7 | both | reserved — [D6](../direction/connection-pool.md) |
| `Pong` | 8 | both | reserved — [D6](../direction/connection-pool.md) |
| `Topology` | 9 | both | yes — [F39](../features/membership.md): a client's subscription after the handshake, and every frame the server pushes under the nil id; ~~[D7](../direction/shard-aware-routing.md) is the routing that would read it~~ since [F74](../features/client-routing.md) a client routes every query by the route table it builds from it, and the frame carries each member's `lead_weight` and the cluster's `tombstones`; a node's own pool's connections do not subscribe |
| `Error` | 10 | server → client | yes — [F11](../features/error-channel.md) |
| `GoAway` | 11 | server → client | reserved — the clean close [item 32](../appendix/resolved/client-gone-broadcast.md#alternatives-rejected) left to it |
| `Cancel` | 12 | client → server, and node ↔ node | yes — [F75](../features/client-cancel.md): a bundle's id, from a client granted `CLIENT_CAP_CANCEL`, answered with one `Error` frame of code `Cancelled`; on a data lane, a forwarded bundle and an attempt bound, to a peer that negotiated `CAP_CANCEL_V1`. ~~reserved — [item 60](../appendix/known-issues.md#60-a-result-stream-that-is-not-drained-to-the-end-leaks-its-slot-in-the-client)~~ |
| 13 – 22 | | node ↔ node | the peer protocol — [F38](../features/inter-node-transport.md) |
| `Admin` | 23 | client → server | yes — [F39](../features/membership.md): an operation as JSON under a query id. Since [F192](../features/running-operations.md) also what a member is running and a stop of one operation, neither of them committed, which a cluster is asked only once wire 34 is activated. Since [F193](../features/hot-partitions.md) also a table's largest and busiest partitions, once wire 35 is |
| `AdminResponse` | 24 | server → client | yes — [F39](../features/membership.md): its answer under the same id |
| 25 – 26 | | node ↔ node | the replication lane — [F40](../features/replication.md) |
| `Data` | 27 | both | yes — [F73](../features/bodies-across-frames.md): a stream's bytes, after an opener, between peers that granted `CLIENT_CAP_STREAMS` |
| `ObjectOp` | 28 | client → server | yes — [F80](../features/object-wire.md): an object operation's fixed head, its path and a put's attributes, to a server that granted `CLIENT_CAP_OBJECTS`; a put of any bytes opens a stream |
| `ObjectAnswer` | 29 | server → client | yes — [F80](../features/object-wire.md): its outcome and what the object is; a read that answers any bytes opens a stream |
| `ChunkRequest`, `ChunkResponse` | 30 – 31 | node ↔ node | the object lane — [F86](../features/replicated-pools.md#the-object-lane): what one node asks of a slice on another, and its answer, under a correlation id ([below](#object-frames)) |

Starting at 1 rather than 0 is what stops a zeroed buffer decoding as a valid type. The ~~five~~
reserved entries exist so that the features that need them are a call site rather than a second
flag day — which is what `Auth`, `AuthResponse` and `Error` turned out to be, and `Cancel` after
them ([F75](../features/client-cancel.md)). `Ping`, `Pong` and `GoAway` are what is left reserved.

`flags` is sixteen bits, ~~five~~ ~~eight~~ ~~nine~~ eleven of which are claimed: `IS_ERROR` (1), `STALE_TOPOLOGY` (2),
`LAST` (4), `REFUSED` (8), `TRACE_CONTEXT` (16), `READ_OPTIONS` (32), `SESSION_TOKEN` (64),
`STREAMED` (128) and, since [F74](../features/client-routing.md), `LEADER_HINT` (256): a
committed write's answer that hopped to its group's leader carries that leader's sixteen byte node
id after its session token, to a client whose hello asked for `CLIENT_CAP_LEADER_HINTS` (bit 2 of
the capability byte); and since [F173](../features/latency-levels-on-the-wire.md) `LATENCY_LEVEL` (bits 9
and 10, `0x600`): a request's latency level, `00` its kind's default, `01` Critical, `10` Standard and `11` Bulk, on a
`Queries` frame or a stream's opener always, and on an `ObjectOp` or a `ScanPage` only down a connection whose node said
it reads levels. On a `Hello` and a `HelloAck` alone bit 9 is `READS_LATENCY_LEVELS` instead, and since
[F174](../features/latency-levels-in-the-shard.md) bit 10 `CRITICAL_CONNECTION`, as `LAST` means something on a `Data` frame alone
([below](#the-handshake)). ~~Three are set today~~ All but `STALE_TOPOLOGY` are set today: `REFUSED`, on a
`HelloAck` that turns a client away; `IS_ERROR`, on every `Error` frame; `TRACE_CONTEXT`, on a
request frame from a client that is tracing ([F35](../features/wire-trace-context.md)) — the first
of the free bits to be spent, and the demonstration that the mechanism below actually works;
`READ_OPTIONS` and `SESSION_TOKEN` since [F41](../features/read-consistency.md); and since
[F73](../features/bodies-across-frames.md) `STREAMED`, on a `Queries` or `Response` frame that opens
a stream, and `LAST`, reserved since F10, on a stream's final `Data` frame. `IS_ERROR` is redundant against the type byte on that frame and
is set anyway, so that "is this a failure" stays one uniform bit test when a `Response` frame
carrying an error payload starts setting it too — **the type byte remains authoritative, and the
flag is never the sole test**. **Unknown bits are preserved, never rejected** — that is the whole
mechanism by which the other ~~eleven~~ five can be spent one at a time without a version bump. ~~It holds for every
frame~~ It holds for a `Queries` frame and every frame read through `RawHeader`, but not for the fixed heads of
an `ObjectOp` or a `ScanPage`: a build before [F173](../features/latency-levels-on-the-wire.md) refuses any flag on a page,
and any but `STREAMED` on an operation, and ends the connection. So a flag spent there takes the hello's gate too.

## Framing

### Client → Server

```
 ┌─────────────────┬──────────────────────┬───────────────────────────┐
 │ header (8 B)    │ trace context (26 B) │ rkyv-archived Queries<S>  │
 └─────────────────┴──────────────────────┴───────────────────────────┘
  ◀── preamble ───▶◀────────only if TRACE_CONTEXT is set ───────────▶
                   ◀───────────── length bytes ──────────────────────▶
```

**This is the one preamble here that is not a fixed size.** Without the flag it is the eight byte
header and nothing else, which is every frame a client that is not tracing sends. With it, a 26
byte W3C trace context follows: a version byte, a 16 byte trace id, an 8 byte span id and the trace
flags ([F35](../features/wire-trace-context.md)).

Written vectored from two slices (`Shoal::send_stamped` and `ShoalQueryStream::send` in
`shoal-client/src/client.rs`) — the preamble is one buffer whichever shape it is, so the payload
stays a slice of its own. Read as an 8-byte header, then the context if the flags say there is one,
then an exact-size body (`client_rx_relay` in `shoal-core/src/server/shard.rs`).

**The context is read separately from the body, and has to be.** The body is an rkyv archive
accessed in place, and the read that fills it allocates exactly its length, so the archive starts at
offset 0. Folding the context into the front of that buffer would put every archived pointer 26
bytes out of alignment.

### Server → Client

```
 ┌─────────────────┬──────────────────┬────────────────────────────┐
 │ header (8 B)    │ query id (16 B)  │ rkyv-archived ResponseKinds│
 └─────────────────┴──────────────────┴────────────────────────────┘
  ◀────── 24-byte preamble ─────────▶◀────── payload bytes ──────▶
  ◀──────────────── length bytes ───────────────────────────────▶
```

Written vectored from two slices (`client_tx_relay`), read as a 24-byte preamble then an
exact-size payload (`TcpProxy::read_frame` in `shoal-core/src/client.rs`). A committed write's
answer may carry a 48-byte session token between the query id and the payload
(`SESSION_TOKEN`, [F41](../features/read-consistency.md)), and after the token a 16-byte leader
hint (`LEADER_HINT`, [F74](../features/client-routing.md)); each is read into its own buffer, so
the payload still lands at the start of an aligned allocation.

The query id stays where it is, after the header: it is a routing field, not a framing field, and
only response frames have one. Nothing goes back the other way for tracing — a client keeps its own
span and needs nothing from the server to stay in its own trace, so the response preamble is
untouched by F35.

**The header costs zero bytes.** The old request frame was an 8-byte `u64` length and the new one
is an 8-byte header; the old response preamble was 16 bytes of query id plus an 8-byte `u64`
length and the new one is 8 bytes of header plus 16 bytes of query id. Narrowing the length to a
`u32` paid for the version, the type and the two flag bytes exactly.
`the_preamble_sizes_are_unchanged` is that claim as an assertion.

The query id is a raw UUID in `Uuid::as_bytes` order — big-endian field order per RFC 4122, *not*
little-endian like the length and the flags. That asymmetry is accidental and harmless; it is
recorded here so that nobody has to rediscover it. Every multi-byte field the protocol itself owns
is little-endian, so it assumes a little-endian peer and does no conversion.

One frame per response, not one per bundle: a bundle of 100 queries produces 100 frames, each
carrying the same query id. That is the argument for the length being a `u32` — it is paid *N*
times per bundle rather than once. ~~One frame per response~~ Since
[F73](../features/bodies-across-frames.md) a response longer than one data frame, to a client that
asked for streams, is an opener and data frames under its query id, written between other answers
rather than ahead of them; and a bundle past the server's frame is an opener and data frames too.
A peer that did not ask for streams is sent one frame per response as before.

### What the framing does when it goes wrong

Nothing in either relay panics. Every failure ends one connection and leaves the shard and every
other client it serves alone:

| Where | On a frame it cannot read | On a write that fails |
| --- | --- | --- |
| Server (`client_rx_relay`, `client_tx_relay`) | log at `ERROR`, `break` | log at `ERROR`, `break` |
| Client (`TcpProxy::read_frame`, `Shoal::send`) | `Errors::Protocol` | `Errors::IO` |

When the read relay ends, the task that owns it cancels the write relay. That matters more than it
looks: the two halves of a split stream keep the stream alive between them, so a read relay that
ended on its own used to leave the write relay parked on an empty channel holding a socket nobody
would ever read from again.

`shoal/tests/framing.rs` is four raw sockets doing four different wrong things beside a healthy
client, each asserting that the raw connection closed **and that the healthy client still answers**.
The second assertion is the one that matters; before [F10](../features/framing-and-protocol-evolution.md)
every one of those four was a way for one peer to kill the database for everybody
([Resolved #34](../appendix/resolved/unvalidated-length-prefix.md)).

**Every frame is bounded.** `Networking::max_frame_bytes` defaults to 64 MiB, is exchanged in the
handshake, and is checked in a pure decoder before any allocation happens. Each side checks its own
bound before it allocates and the peer's before it writes — the second is what turns "the
connection died" into an error naming both sizes. **A stream is bounded too**, by the body bound
each side says at the hello, and is judged frame by frame: in order, within its declared length,
`LAST` exactly at its end ([F73](../features/bodies-across-frames.md)). A stream that breaks those
rules ends its connection; one the receiver will not take is refused by name and drained.
Between the members of a cluster the bound is one: each peer link refuses, at its hello, a peer naming
another `max_frame_bytes`, `FrameMismatch` by name, since a row one member admits has to fit every copy's
scan budget and an append is framed at its sender's own bound
([Resolved #378](../appendix/resolved/update-row-bound.md)).

**A truncated frame is still indistinguishable from a slow one.** `read_exact` on the body waits
for exactly as many bytes as the header claimed, with no deadline
([TODOs](../appendix/todos.md#timeouts)), so a peer that sends a header and then stops leaves the
relay parked. The handshake is the one exception: it runs under a ten second deadline on both
sides.

## The handshake

A connection opens with one 24-byte frame in each direction. **The client always speaks first** —
it writes and then reads; the server reads and then writes. If both waited to read, every
connection would deadlock and nothing in the frame layout would show it.

```
Hello    body, 16 B, client → server : fingerprint u64 LE | max_frame_bytes u32 LE | mechanisms u16 LE | caps u8 | max body log2 u8
HelloAck body, 16 B, server → client : fingerprint u64 LE | max_frame_bytes u32 LE | reason u8 | mechanism u8 | caps u8 | max body log2 u8
```

~~`reserved [u8;2]`~~ The capability byte at offset 14 was spent by
[F41](../features/read-consistency.md), and the last reserved byte, offset 15, by
[F73](../features/bodies-across-frames.md): the longest body each side assembles from a stream, as
a power of two, zero for none. No reserved byte is left in either body. The capability byte's bits
are `CLIENT_CAP_READ_OPTIONS` (1), `CLIENT_CAP_STREAMS` (2), `CLIENT_CAP_LEADER_HINTS` (4,
[F74](../features/client-routing.md)), `CLIENT_CAP_CANCEL` (8,
[F75](../features/client-cancel.md)) and `CLIENT_CAP_OBJECTS` (16, [F80](../features/object-wire.md)),
which a server grants only beside streams; the ack's copy is what the server granted, and a client
sends nothing a bit governs on a connection whose ack lacks it.

**The capability byte is full**, its last three bits spent by scans (32), aggregates (64) and ordered scans (128). So
since [F173](../features/latency-levels-on-the-wire.md) a client asks whether a node reads latency levels by a flag on
the hello's *header*, `READS_LATENCY_LEVELS` (bit 9), which a node that does sets on its ack and a refusal never sets.
A build before it reads the hello with `RawHeader` and never judges its flags, and never sets the bit. The client keeps
the answer per connection, and names a scan page's or an object operation's level only where it was set.

Since [F174](../features/latency-levels-in-the-shard.md) a client opens the connections it sets apart for Critical bundles with `CRITICAL_CONNECTION`
(bit 10) on the hello's header beside it. A node that reads the flag echoes it on its ack, which goes out before the
proof, so the echo means only that the node reads it; after the proof the node runs the connection's relays in its
shard's Critical queue if the principal may name Critical at all (no principal, an admin, or `critical` on any table
or bucket). A refusal never echoes it, and a build before it keeps the flag and never judges it.

Since [item 538](../appendix/resolved/critical-judged-by-table.md) a connection taken as Critical carries `Queries` frames that name Critical, whole or as a
stream's opener, their `Data` frames and `Cancel`s, and nothing else. Any other frame ends it, as a frame that cannot
be right does: a `Queries` frame naming another level or none, a `ScanPage`, an `ObjectOp`, a `Topology`
subscription or an `Admin` request. Its next frame ends it too once a recompile of the grants leaves its principal
holding `critical` nowhere, before the frame's body is read. Whether each bundle waits as Critical is judged where its
shard drains it, against the tables it names, on any connection.

The `mechanisms` and `mechanism` fields were cut out of the reserved tails by
[F12](../features/authentication.md), not appended to the bodies — both are still 16 bytes and the
version byte did not move. That is what those bytes were reserved for. Zero means "none" in both,
which is what an older peer wrote and read.

The bodies are **fixed bytes, not rkyv archives**. The whole purpose of the exchange is to detect
that the peer's schema — and with it, potentially, its rkyv layout — does not match ours, and
decoding it with rkyv would make the detector depend on the thing it detects.

The version is not in the body. It is in the header of every frame, which is why the version byte
is per frame rather than per connection.

`reason` is 0 for accepted, 1 for an unsupported version, 2 for a schema mismatch, 3 for no
authentication mechanism in common. **A refusal is still a `HelloAck`**, with `REFUSED` set in the header and the server's own version and fingerprint
in the body, written before the socket closes — so a client that was turned away learns why rather
than seeing a reset. The server drains the body it was told about before writing that reply, for a
TCP reason rather than a protocol one: closing a socket with unread bytes queued sends a reset,
which would discard the reply.

Both peers compare fingerprints and each names both numbers in its own error, so the refusal is
legible in the server's log *and* in `Shoal::new`'s return value:

```rust
Errors::Handshake(ConnectError::Protocol(ProtocolError::SchemaMismatch { ours, theirs }))
```

Where it runs: on the client, inside `ShoalConnectionManager::connect`, **before the stream is
split** — moving it after the split would send the `HelloAck` down the response path, where it
decodes as a response to a query nobody sent. On the server, inside the per-connection task, before
the split and before `NewClient` is broadcast. That task is why the accept loop never waits on a
peer; a handshake done inline would let one client that connects and says nothing park every
subsequent connection to a single-shard server.

The client's half runs under a `tokio::time::timeout`. This is not optional: `bb8`'s connection
timeout bounds its retry loop and `pool.get()`, not `connect` itself, so without it a server that
accepts and then stalls would park `Shoal::new` forever.

## The authentication exchange

Only when the `HelloAck` named a mechanism, which only happens when the server's config asked for
one. It runs between the ack and the split, on both sides, and under the same ten second deadline
the handshake has — a peer that stalls between its `Hello` and its proof holds exactly as much of
the server as one that stalls before either.

```
Auth         body, 4 B + payload, client → server : mechanism u8 | reserved [u8;3] | SASL payload
AuthResponse body, 4 B + payload, server → client : status u8   | reserved [u8;3] | SASL payload
```

`status` is 1 for a challenge, 2 for success, 3 for a refusal — and a refusal also sets `REFUSED`
in the header, so it can be told from a challenge without reading the body. Both start at 1, so a
zeroed buffer decodes as neither. The payload is opaque to the protocol module: it is RFC 5802's
message text, and what it means lives in `shared::auth`, which is a separate module so that
`protocol` keeps its `core`-and-`uuid`-only dependency list.

**These frames carry no query id**, unlike every other frame a server sends a client. They belong
to the pre-split part of a connection, alongside the handshake, where the reader is
`ShoalConnectionManager::connect` rather than the response proxy and reads one frame at a time
knowing which one it asked for.

**The payload bound is `MAX_AUTH_PAYLOAD_LEN`, 4 KiB — not the connection's `max_frame_bytes`.**
These are the only variable-length frames read from a peer that has proved nothing, and the frame
bound is 64 MiB by default.

## The schema fingerprint

A `u64` computed at compile time by the derive macros, folding:

- the database's name and the protocol version;
- per table, in declaration order: the field name it is held under, the whole type it was declared
  as (which carries the table kind and the storage engine), and the table's own constant;
- per row, in declaration order: each field's name, the spelling of its type, the **size and
  alignment of its archived form**, its position, and the roles it plays in a query;
- per declared projection: its name and its own constant.

The mixing function is FNV-1a 64 as a chain of `const fn`s, with a `0xff` separator after every
value. The separator is load-bearing: without it `("ab", "c")` and `("a", "bc")` hash the same, and
renaming a pair of adjacent fields would pass.

The archived size and alignment matter for one case the spelling cannot catch. A type alias whose
definition changes from `u32` to `u64` leaves every declaration reading `Id` — a false *agreement*,
which is the one dangerous direction. Two spellings of the same type disagreeing is the safe
direction and is left as is.

The constant lives on `QuerySupport`, the only trait both peers see, and is required rather than
defaulted so that a hand-written implementation cannot silently opt out.

**This is a mistake detector, not authentication.** A hostile peer can send whatever fingerprint it
likes, and a 64-bit hash can collide. `bytecheck` remains the second line of defence on both paths.
Proving who a peer is is [F12](../features/authentication.md), which runs *after* this check and is
a separate exchange for exactly this reason — the fingerprint says two peers were built from the
same schema, and says nothing about whether either of them should be talking to the other.

## Payloads

### `Queries<S>`

```rust
pub struct Queries<S: QuerySupport> {
    pub id: Uuid,
    pub queries: Vec<S::QueryKinds>,
    pub base_index: usize,
}
```

`shoal-core/src/shared/queries.rs`

`id` is the correlation key. The client generates it, ensures it is unique within its own channel
map, and the server echoes it in the preamble of every response.

`base_index` supports streaming. `ShoalQueryStream` sends several bundles under one id and advances
`base_index` by the number of queries already sent, so indices stay globally ordered across
bundles.

`QueryKinds` is generated per database — one variant per table, wrapping that table's
`SortedQuery<T>` or `UnsortedQuery<T>` (`shoal-derive/src/structs/query_kinds.rs`).

~~An unsorted table's get, exists, delete and update carry `names: T::KeyNames` beside their partitions'
identities ([Resolved #441](../appendix/resolved/key-named-beside-its-identity.md)). It is `()` for a table that declares no order, which
archives to no bytes, so such a table's queries are exactly what they were, and `KeyEncodings` for one that
does: each named key's identity and order encoding, sorted by identity.~~ Every table's get, exists, delete and
update carry `names: KeyEncodings` beside their partitions' identities, an unsorted table's since
[Resolved #441](../appendix/resolved/key-named-beside-its-identity.md) and every table's since
[Resolved #453](../appendix/resolved/key-named-for-every-table.md): each named key's identity and name, a declared table's
order encoding and every other table's partition fields' `OrderedKey` encodings, sorted by identity. Every query but an
insert moved with it, so `CLIENT_WIRE_VERSION` is 6 and a client of 5 is refused at the hello by name. A declared table's
queries are its own bytes as well, which `DECLARED_LAYOUT_VERSION` mixes into its fingerprint, so a client of another
layout is refused at the hello by name.

A forward carries a client's bundle whole ([`peer/forward.rs`](../../../shoal-proto/src/shared/protocol/peer/forward.rs)),
so it crosses only between nodes whose data lane granted `CAP_NAMED_BUNDLES_V1` (bit 9 of the peer hello's
capabilities, optional): a node fails by name each share it would send to a peer up without it, and refuses one that
comes up such a lane (Resolved #453).

### `ResponseKinds`

Also generated. It has one variant per table, mirroring `QueryKinds`, **and one per projection** —
a get that named a projection answers as that type rather than as its table's row type, so the
client can `access::<MovieSummary>()` it ([F2](../features/projections.md#design-choices)). An
archived enum is the size of its largest variant and every `Response<T>` archives to the same size
— a relative pointer and a length — so the extra variants cost nothing on the wire. They do cost
a fingerprint change, because an archived enum's discriminants are wire state.

Every variant wraps:

```rust
pub struct Response<T> {
    pub id: Uuid,
    pub index: usize,
    pub data: ResponseAction<T>,
    pub end: bool,
}

pub enum ResponseAction<T> {
    Insert(bool),
    /// since F27: the rows, plus an index of the partitions they came from
    Get(Option<GetRows<T>>),
    Delete(bool),
    Update(bool),
    Exists(bool),
    Error(ResponseError),
    /// since F68: a conditional write whose condition did not hold, and why
    Refused(ConditionRefusal),
    /// since F195: what the rows a get names come to, and none of them
    Total(TotalAnswer),
}
```

`shoal-core/src/shared/responses.rs`

Mutations return only a boolean, so a failed insert and a rejected insert are both `Insert(false)`.
~~**There is still no error channel in the protocol**~~ — [F11](../features/error-channel.md) built
it. A query that *could not run* is `Error(ResponseError { code, msg })`, where the code is a pinned
`u16` from `protocol::error::ErrorCode`, so a get that found nothing and a get whose partition could
not be read are no longer the same answer. The variant is appended, never inserted: rkyv derives the
wire representation from the declaration order. `Refused` is appended after it by
[F68](../features/conditional-writes.md): a conditional write whose row was not as its writer
expected answers `RowExists`, `RowMissing` or `RowMismatch`. That is a definite answer, not an
`ErrorCode`, and the client raises it as `Errors::Refused`. `Total` is appended after that by
[F195](../features/partition-totals.md), its payload boxed so an answer is no larger, and answers `Aggregate`, appended to both kinds of query
and boxed too. A cluster answers one only once wire 37 is activated. A build before it ends the connection on the query, so the client
asks for the activated wire before it sends one. The query it answers is
`UnsortedQuery::Conditional` or `SortedQuery::Conditional`, also appended, which leaves
`CLIENT_WIRE_VERSION` at 4. A replicated one needs wire 7 activated. ~~`CLIENT_WIRE_VERSION` is
4~~ ~~It is 5~~ It was 5 since [F93](../features/operations-and-the-real-cluster.md#bundles-across-builds), which
boxed every `QueryKinds` payload so an appended table's row changes no bundle's stride, and
ordered `ResponseKinds` a table then its projections, so an append renumbers nothing before it, and is 6 since
[Resolved #453](../appendix/resolved/key-named-for-every-table.md), which named every query's key beside its identity.

A bucket's two generated tables are variants of a schema's query and response enums like any
table's ([F79](../features/bucket-schema.md)), which is schema and not framing: the fingerprint
moves with them and the client lane's version does not. A client's query of one is answered
`Error` of code `GeneratedTable` (56), naming the table and its bucket, by the coordinating shard
before it is routed and whoever sent it.

### The `Error` frame

For a failure with no response to attach it to, the server sends a frame of its own:

```text
 ┌──────────────────┬──────────┬───────────┬─────────────────────┐
 │ query id (16 B)  │ code     │ reserved  │ message (UTF-8)     │
 │                  │ (u16 LE) │  (2 B)    │  len = rest of body │
 └──────────────────┴──────────┴───────────┴─────────────────────┘
```

The query id is at exactly the offset a response frame puts one, which is what lets a client read
one fixed 24-byte preamble for both and dispatch on the type afterwards. A nil id means the frame is
about the connection rather than about a query. The message is bounded at four kibibytes
independently of `max_frame_bytes`, so the error channel cannot become an allocation channel while
staying inside the frame bound, and it is decoded lossily — a garbled message must not be allowed to
swallow the code in front of it.

This is what `client_tx_relay` sends when a response is too large to frame: it holds an opaque
`AlignedVec` and cannot build a `ResponseKinds`, and closing the connection was the only other thing
it could do ([Resolved #56, 61](../appendix/resolved/response-error-channel.md)).

### The `Cancel` frame

```text
 cancel : [header, type 12, no flags][bundle id 16 B]
```

A client granted `CLIENT_CAP_CANCEL` sends one for a bundle it stops reading
([F75](../features/client-cancel.md)). It covers every arrival of the bundle on its connection
before it and none after, and the server answers it with exactly one `Error` frame of code
`Cancelled` (33) under the bundle's id: the last frame the cancelled arrivals produce on that
connection. A client reads that frame as an acknowledgement and never hands it to a caller. The
flags are kept clear, and a cancel carrying one, or a body other than sixteen bytes, ends the
connection rather than being guessed at; a per-query cancel is a flag and a capability later. A
query a server answers `Cancelled` because its client cancelled it is a response in the query's
own variant, as every refusal is, and its relay drops it.

### Object frames

```text
 op     : [header, type 28, STREAMED for a put of any bytes, LATENCY_LEVEL to a node that reads levels][id 16][bucket 8][kind 1][level 1]
          [path len 2][attributes len 4][offset 8][length 8][crc64 8][path][attributes]
 answer : [header, type 29, STREAMED when a read answers bytes][id 16][outcome 1][kind 1]
          [tail is attributes 1][reserved 1][tail len 4][object 16][content version 8][size 8]
          [offset 8][length 8][crc64 8][created ms 8][modified ms 8][tail]
```

Every field is little-endian, and neither frame is an archive
([F80](../features/object-wire.md)). A put's bytes, and a read's range, follow their frame in
`Data` frames named by the operation's id, the last carrying `LAST`, judged by the same
`stream::Inbound` a query's stream is. The CRC is CRC-64/NVME, of a put's bytes in its operation
and of a read's range in its answer. A frame that cannot be right ends its connection. A
well-formed operation a bucket does not serve is answered by name, in the outcome. A failure of
the machinery under one is an `Error` frame under the operation's id, with the code a query would
have had.

Since [F86](../features/replicated-pools.md) (M15) an operation's kind is one of `put` (1) to
`delete` (4) as F80 had them, and `write_at` (5), `truncate` (6) and `append` (7); its outcome is
one of F80's, `Done` (0) to `UnknownBucket` (6), or `NotReady` (7), the bucket's pool cannot take the write and readiness says why,
`Unsupported` (8), an erasure coded pool until M18 (sent by no build since [F90](../features/erasure-coded-pools.md)), `Busy` (9), every try met another commit over
it, and `TooManyFloors` (10), a truncate past the sixteen floors an entry keeps. `NotReady` and
`Busy` are the outcomes a client tries again under the same identity. The error code
`IdentityReused` (74) answers an identity reused on a bucket's generated table with another payload,
saying "applied" or "refused", which only the server's own object layer ever sees.

**The object lane** between nodes ([F86](../features/replicated-pools.md#the-object-lane)) is a
fifth peer lane, `Lane::Object` (5), dialled one connection a remote slice, behind the peer
capability `CAP_OBJECT_LANE_V1` (`1 << 8`) and wire version 9, `OBJECT_WIRE_VERSION`, which a
cluster activates before any is dialled. Its hello is the peer hello with the slice's sixteen bytes
after the record, so every other lane's hello is unchanged; the acceptor reads exactly that much
before it hands the connection to the object executor owning the slice. Its two frames are fixed
little-endian heads and never an archive:

```text
 request  : [header, type 30][id 8][kind 1][flags 1][reserved 6][the kind's fields]
 piece    : [stream 8][chunk 48][label 16][chunk bytes 8][unit bytes 4][crcs 4][length 8][offset 8]
            [last 1][reserved 7][a CRC-64/NVME a unit][whole units]
 response : [header, type 31][id 8][answer 1][code 1][reserved 6][a refusal's text, a label, or bytes]
 chunk    : [consumer 8][tablet 2][sub 2][reserved 4][object 16][stripe 8][position 1][reserved 7]
 label    : [sequence 8][tag 8]
```

A request is a piece of a put's whole chunk, a piece of a staged whole chunk, the new values of
some units, an apply, a discard, a confirmation, a fold or a read; an answer is done, refused with
a store code, a label, or bytes. Every request is answered once, under its id. An asker refuses its
own reader's read whose answer has not come within its bound, and lets an answer under that id go
if it comes after ([Resolved #316](../appendix/resolved/unanswered-read-bound.md)). A frame that cannot
be right - a head too short for its counts, a kind it does not read, a marked label, units that do
not fill it - ends its connection.

Since [F88](../features/recovery-and-moves.md#budgets) (M16) the request's head carries a flags
byte where ~~`[reserved 7]`~~ the first reserved byte was. Its one flag marks a **background**
request, a rebuild's or a move's, which its slice serves only while no foreground request is in
flight there and under its device's ceiling; a flag a build does not read is malformed. A request
may also be a `List` (9), a page of at most 4,096 of a placement group's chunks after a place in
it, answered `Listed` (4) with each chunk's label and length and whether more follow. Between peers,
`ReplicateKind::Placement` (13) asks a group's leader for some placement groups' state as a
linearizable read. Until a cluster activates wire version 10, `RECOVERY_WIRE_VERSION`, no pool has
a target, no device is retired, no move is admitted and no rebuild is sent.

Since [F89](../features/scrub-and-repair.md#pacing) (M17) the flags byte has a second flag, a
**scrub's** request, which its slice serves only while neither a foreground request nor a rebuild's
or move's is in flight there, one at a time, under its device's ceiling; a request carrying both
flags is malformed. A request may also be a `Verify` (10), `[chunk 48][label 16][offset 8][len 8]`,
the units of a range of a chunk read and checked where they lie, answered `Verified` (5),
`[label 16][count 4][reserved 4]` and each unit's CRC-64/NVME of its bytes alone, or `Corrupt` (6),
the same head and the units that failed, once the holder set the chunk aside. A `Listed` entry gains
a flags byte and seven reserved: 1 for a chunk set aside, 2 for a whole chunk staged and not yet
applied. The control log gains an operator's request for a scrub and a tablet group's log a scrub's
cursor. Wire 11, `SCRUB_WIRE_VERSION`: until a cluster activates it, nothing is scrubbed, verified or
asked for.

Since [F90](../features/erasure-coded-pools.md#the-wire) (M18) a request may also be a `StageParity`
(11), a parity holder's stage of a change to some data chunks of an erasure coded stripe,
`[chunk 48][makes 16][length 8][unit bytes 4][data 1][parity 1][reserved 2][expects: count 2,
reserved 6, labels][changes: count 4, reserved 4]` and each change `[data chunk 1][reserved 7]` and its
units as a stage's units are written; a holder folds each into its own parity at the label it
expects and stages the new values. Or a `VerifySummary` (12), laid out as a `Verify`, answered
`Summarised` (7), `[label 16][count 4][summary length 4]`, each unit's checksum and the units'
summary, 4,096 bytes, the XOR of their 4 KiB blocks where they lie. A piece's
`[last 1][reserved 7]` is `[last 1][reserved 3][stripe length 4]`, and a `Listed` entry's
`[flags 1][reserved 7]` is `[flags 1][reserved 3][stripe length 4]`: how much of the chunk's stripe
held bytes, zero where not recorded. Wire 12, `ERASURE_WIRE_VERSION`: until a cluster activates it,
an erasure coded pool takes no write.

### Scan frames

A scan of a table is read a page at a time ([F140](../features/scan-frames.md),
[F144](../features/scan-pages-on-the-wire.md)), on a connection granted `CLIENT_CAP_SCANS` (bit 5),
which a standalone node grants only beside streams and cancels and a cluster node does not grant yet.

- **`ScanPage`** (type 32), client to server: `[8-byte header][96-byte head][512-byte tablet bitmap]`
  `[16 bytes a cursor][16 bytes a floor][the cursors' positions, padded to 16][the scan's archived spec]`.
  The head is little-endian fields at fixed offsets, never an archive: the page's id and the scan's, the
  table's id and fingerprint, the partition layout the client reads, the body it asks for, and its bounds
  on rows, answer bytes, work and time. Its header carries no flag but a latency level (`LATENCY_LEVEL`, since
  [F173](../features/latency-levels-on-the-wire.md)), and that only to a node whose ack said it reads levels: a page
  with any other flag ends the connection, as one with any flag did before F173.
- **`ScanAnswer`** (type 33), server to client: `[8-byte header][16-byte page id][80-byte head][groups]`
  `[refusals][map][position]`, with `Flags::STREAMED` exactly when a body follows. The head says why the
  page ended, the last key it covered, and what its body holds.
- **The body** follows in `Data` frames under the page's id, each at most 256 KiB: a run of chunks, each
  a 32-byte head and an rkyv root padded to 16, rows (`GetRows<P>`) or the table's partitions.
- **An aggregate's page** ([F156](../features/shard-aggregates.md)), on a connection granted
  `CLIENT_CAP_SCAN_AGGREGATES` (bit 6) too, asks body 2 and carries its terms, 4 bytes each, between the
  positions and the spec. Its answer has no body and is never `STREAMED`: its count is the head's rows out, and
  each term's value is 32 bytes between the map and the position. A cluster grants the bit only once wire 20 is
  activated.
- **An aggregate's page by group** ([F191](../features/grouped-aggregates.md)) is one that bounds its answer's bytes, which no
  other aggregate's page may. Its spec section opens with an 80-byte ask: a head of 16 bytes, and sixteen slots of 4, each
  an operation and a field's position. Its answer is `STREAMED` when it kept a row, its body chunks of kind 6
  (`Vec<GroupEntry>`), with no values in its head. A cluster answers one only once wire 33 is activated, refusing
  `WireVersion` before. A build before it refuses one `InvalidRequest` and keeps the connection, so it takes no
  capability bit. An ask by two to six fields ([F194](../features/group-by-several-fields.md)) is version 2 of the same 80 bytes,
  their count in byte 3 and their positions a `u16` each from byte 4, answered from wire 36.
- **A page with null tests** ([F196](../features/null-tests.md)), of rows, an aggregate or groups, has a trailer after its archived spec: a `u16` a test,
  its field's position with the top bit set for `IS NULL`; their count, a `u16`; a version byte, 1; five zero bytes; and sixteen of `0xFF`. A build
  before it reads the `0xFF` as the spec's projection, refuses the page `InvalidRequest` and keeps the connection, so it takes no capability bit. A
  cluster answers one only once wire 38 is activated, refusing `WireVersion` before.
- **A scan someone else stopped** ([F192](../features/running-operations.md)) has its pages answered with one `Error` frame each of code
  `Stopped` (34), those in flight and any asked in the ten minutes after. It is not `Cancelled` (33), which a client drops as
  the acknowledgement of its own cancel.
- **An ordered page** ([F166](../features/ordered-pages.md)), target kind 3, on a connection granted
  `CLIENT_CAP_ORDERED_SCANS` (bit 7, the hello's last) too, names a table that declares an order and exactly one tablet,
  its spec section an `OrderedSpec`: `[flags][3 reserved][lower length u16][upper length u16][row spec length u32]`
  then the bounds, encodings of that tablet, and for whole rows the table's row spec. Its entries come in chunks of
  kind 5, `GetRows<OrderedEntry>`; its whole rows in chunks of kind 1 in the index's order. Its position is the last
  encoding it covered. A cluster grants the bit only once wire 22 is activated, and a node ends a connection that sends
  one ungranted, as a build before it ends one that names kind 3.

A page the node will not serve is answered by one `Error` frame under the page's id, by name
(`Unauthorized`, `WrongFingerprint` 59, `UnknownLayout` 75, `InvalidRequest`, `Shedding`, and the rest),
and its connection goes on. A frame that cannot be right ends the connection. A tablet another executor
of the node hosts is refused inside the answer, `HostedElsewhere` (58). `Cancel` names a page's id and
is answered by one `Cancelled`. The byte layouts are on
[W4](../future-work/scans/cursor-and-pages.md#the-request-scanpage).

## Ordering and completion

Responses arrive in whatever order shards finish. Two fields make reassembly possible:

- **`index`** — the query's position in the logical stream, assigned by the coordinator as
  `index + base_index`.
- **`end`** — set on the last query of a bundle.

`ShoalResultStream` keeps `next_index` and a `BTreeMap<usize, ClientMsg>` of early arrivals,
returning responses strictly in index order. `ShoalUnorderedResultStream` returns them as they
land, tracking a `BTreeSet` of seen indices purely to know when the stream is complete.

For streams the client sets `unbounded_queries: true` and ignores the server's `end` entirely,
terminating on a locally generated `ClientMsg::End(base_index)` sent by `ShoalQueryStream::close`.
This is why the `end` computation being wrong for streamed bundles never showed up in stream tests
— the flag is simply not consulted on that path. It is
[fixed](../appendix/resolved/sorted-limit.md) now, but this path still does not consult it.

## Alignment

rkyv requires archives to be aligned. The client reads its preamble into a stack array and its
payload into a freshly allocated `AlignedVec<16>`:

```rust
let mut preamble = [0u8; protocol::RESPONSE_PREAMBLE_LEN];
self.reader.read_exact(&mut preamble).await?;
let frame = protocol::decode_server_frame(&preamble, self.max_frame_bytes)?;
let aligned_buff = read_payload(&mut self.reader, frame.rest_len).await?;
```

`TcpProxy::read_frame`, `shoal-client/src/client.rs`. The payload read is a helper rather than a
`read_exact` because the buffer is no longer zeroed before it
([F25](../features/read-buffers-are-filled-not-zeroed.md)); it fills the allocation through tokio's
`ReadBuf` and claims the length only once the reader has reported every byte written.

**That two-read structure is the zero-copy read path, and it must not be merged into one.** It puts
the archive at offset zero of a sixteen-byte-aligned allocation, which is what makes
`ShoalResponse` a pointer cast rather than a parse. A single read of preamble plus payload lands
the payload at offset 24, and offset 24 of a sixteen-byte-aligned allocation is never itself
sixteen-byte aligned — so the zero-copy read would end silently. Merging the two `read_exact` calls
looks like an obvious optimization, which is why
`the_response_payload_lands_on_a_sixteen_byte_boundary` parameterises over seven awkward payload
lengths rather than one.

The server does not do this. It reads requests into a `RequestBody` — a `BytesMut` behind a private
field, so that the read that fills it is the only way one can be built
([F25](../features/read-buffers-are-filled-not-zeroed.md)) — which carries no alignment guarantee,
and then calls `Queries::access` on it, which succeeds because rkyv's `access` validates and because
in practice the allocator returns suitably aligned memory. **That is why the removal of the zeroing
could not change the allocation path**: `with_capacity` and `zeroed` allocate the same way, and
anything that did not would end this paragraph's "in practice". The request path also fully
deserializes anyway, so it gains nothing from alignment today.

## Validation

| Direction | Validation |
| --- | --- |
| Header, both directions | Version, type, and length against the frame bound, in a pure decoder over a fixed-size array |
| Client → Server | `Queries::access` runs `bytecheck` validation before use (`shared/queries.rs`) |
| Server → Client | `ShoalResponse::new` runs `RkyvSupport::access`, also validated (`client.rs`) |
| Server → Client, a scan's answer in partitions (M24's frames) | `PartitionPage::read` (`shared/protocol/scan.rs`): the layout first, every length before anything is allocated, each chunk's head, each root validated as exactly its own bytes with its depth bounded (which holds its B-tree's stored count to its entries, below), its keys' order, and the page's counts, all before any row is handed out ([F132](../features/whole-partitions-in-answers.md)) |
| Connection open | Protocol version and schema fingerprint, in the handshake |

**Every archived map is held to its count by that validation**, since rkyv 0.8.18
([Resolved #368 and #470](../appendix/resolved/archived-map-counts.md)). A B-tree's stored count is
checked against the entries its nodes hold, and a hash table's against its full buckets, wherever
either lies: a row's map field in a bundle or an answer, or a partition's rows. rkyv 0.8.12 checked
neither count, and both maps' iterators count down from it. The workspace requires 0.8.18, and
`shoal-proto`'s `traits::tests` fail on an older rkyv.

There is one deliberately unchecked path: `ShoalDatabase::unarchive_queries` uses
`rkyv::access_unchecked` (`server/database.rs`). ~~It is not called on the live request path,
which goes through the validated `Queries::access`.~~ **It is now the live request path**, and
what changed is not the validation but where it happens
([F26](../features/archive-routed-requests.md)).

A bundle is validated **once**, on the coordinator, by `Queries::access` — exactly as the table
above says. The coordinator then hands the same buffer to every shard that owns one of the
partitions the bundle names, and each of those shards reads its own query out of it with
`unarchive_queries` rather than walking the whole bundle again with `bytecheck` to reach one query
in it.

Two things make that sound, and both are invariants rather than conventions:

- the coordinator validates **before** it shares, in `handle_client`, and
- what it shares is a `bytes::Bytes`, which cannot be written to.

`unarchive_queries` is an `unsafe fn` carrying that precondition in a `# Safety` block. It used to
be a safe fn wrapping `access_unchecked`, which meant any caller could hand it any bytes — a hole
that existed for as long as the function had no callers at all.

The other unchecked read is a `PartitionPage`'s (`partitions`, `rows`): it reads a root with
`access_unchecked` only at a span its own `read` validated with that type, in a body the page owns and
never writes, and a page exists only once every span of it passed
([F132](../features/whole-partitions-in-answers.md)).

## Design notes

**One module, one encoder, one decoder.** The four hardcoded call sites this format used to live at
are how the two directions came to disagree about endianness. The sizes are constants and the
codec is pure functions over fixed-size arrays, so a length can never reach an allocation without
passing its bound.

**The correlation id is per bundle, not per query.** Routing responses needs only the id; ordering
within the bundle is the `index` field's job. That keeps the preamble at 24 bytes and lets the
server stream responses as they complete.

**Vectored writes on both sides.** Header and payload are separate allocations that are never
concatenated, on either direction of the connection. The encoders return stack arrays rather than
`Vec`s precisely to keep that true.

## Limitations

- ~~**No authentication, no TLS.**~~ Half built as [F12](../features/authentication.md): a server
  can require SCRAM-SHA-256 and refuse a client that cannot do it, and a connection that completes
  one carries a `Principal`. **What is left is the larger half.** ~~There is no TLS, so the username
  and the whole exchange are visible to anything on the path
  ([D4](../direction/encryption.md))~~ — there is TLS now
  ([F14](../features/encryption-in-transit.md)), and it is off unless a config asks, so on a default
  deployment the username and the whole exchange are still visible on the path; ~~there is no
  authorization, so a principal that authenticated
  can still read and write *any* table;~~ and a server with no `auth` section — which is the default
  and every deployment today — still lets anything that reaches the port do anything. A principal
  that authenticated is held to its grants since [F77](../features/authorization.md), and a query it
  holds none for is answered by an `Unauthorized` response under its own index, never by a frame.
- ~~**No error responses.**~~ Built as [F11](../features/error-channel.md). What is left is that an
  `Error` **frame** names a bundle rather than one query in it, because a query id is a bundle id —
  so an oversize response fails a whole result stream. The two reserved bytes after the code are
  where an index would go.
- **~~Five~~ ~~Four~~ Three message types are defined and unwired.** `Ping`/`Pong`, ~~`Cancel`,~~ `GoAway` ~~,
  `Topology`~~ - `Topology` is wired since [F39](../features/membership.md), and `Cancel` since
  [F75](../features/client-cancel.md).
  Each is now a call site rather than a flag day, which is what `Auth`/`AuthResponse` turned out
  to be.
- **Little-endian assumed** for every field the protocol owns.
- **No deadline on a frame** once the handshake is done. A peer that sends a header and then stops
  parks the reader indefinitely ([D6](../direction/connection-pool.md#deadlines)).
- **No keepalive or ping.** The pool's health check still calls `peer_addr()`, which does not detect
  a dead peer ([D6](../direction/connection-pool.md#health-checks-that-work)). The message type it
  needs exists.
- **A client learns one frame bound.** `peer_max_frame_bytes` is a single value shared across the
  pool, and since [F73](../features/bodies-across-frames.md) so is the server's body bound. Every
  connection in a pool goes to one address today, so this cannot bite yet; it becomes real with
  [D7](../direction/shard-aware-routing.md)'s per-shard endpoints.

**What the transport itself is not.** TCP is a decision rather than an inheritance, and the case
for keeping it — including why QUIC's stream multiplexing is already implemented one layer up in
`channel_map`, and why its mandatory crypto would end the zero-copy read described under
[Alignment](#alignment) — is in [D1](../direction/transport.md).
