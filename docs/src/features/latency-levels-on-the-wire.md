# F173. A request's latency level on the wire and in the client

## Context

No request could say how urgent it is. A scan is held to its pace whether anything competes with it or not, and a get
or an insert is served as every other. [W43](../future-work/scans/latency-levels.md) designs levels a request names, and
[Q63](../future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25) settled them with the user on
2026-12-25: Critical, Standard and Bulk. Critical is a privilege of its own, granted by name alone and never part of
`all`, and a level past a principal's grant is refused by name. This is M40's first step (`m40-wire`): the level travels
from the client to every node that serves the request, and is judged where the request is admitted. **No resource honours
it yet.** A shard's cpu, a device, a link and admission are each a later M40 step.

Three things W43 had not seen changed its wire design, each decided with the user on 2026-12-25 (the
[decision record](../future-work/scans/contract.md#m40-wire-the-level-on-the-wire-2026-12-25)):

- **A node built before levels refuses a flag on a scan's page or an object's operation.** W43 said a peer round trips a
  flag it does not know. That holds for a bundle's header alone: `ScanPage::decode_parts` refused any header flag, and
  `ObjectOp::decode` any but `STREAMED`, and either ended the connection. So a page or an operation names a level only
  to a node that said it reads levels, by a flag on the hello.
- **`.level(..)` was taken.** A scan builder's `.level(ReadLevel)` names its read consistency. A latency level is
  `.latency(LatencyLevel)`, and `client.at(LatencyLevel::Critical)` is the handle.
- **A member built before levels cannot read a committed grant naming `critical`**, as one built before scans could not
  read `scan` ([F151](scan-wire-version.md)). So wire 30 gates committing it.

## What it does

- **The levels.** `shoal_proto::shared::levels::LatencyLevel` is `Critical`, `Standard` or `Bulk`, written
  `critical`, `standard` and `bulk`. A request that names none takes its kind's default
  (`LatencyLevel::or_default`): Standard for a bundle of queries, an object's operation and an ordered scan; Bulk for a
  whole scan, a listing and an aggregate. System, above them, is never named.
- **Two header flag bits.** Bits 9 and 10 of a frame's header flags (`Flags::LATENCY_LEVEL`): `00` the kind's default,
  `01` Critical, `10` Standard, `11` Bulk.
  - **A bundle always carries its level**, on a whole frame (`RequestHead::with_latency`) and on a stream's opener. A
    node built before levels keeps the bits and never reads them, so it serves the bundle at its default.
  - **A scan's page and an object's operation carry theirs only down a connection whose node said it reads levels.**
    Their decoders accept the level's bits and still refuse every other flag.
- **The hello flag.** The hello's body is full: its capability byte uses all eight bits and no byte is reserved. So
  `Flags::READS_LATENCY_LEVELS` (bit 9, meaningful on `Hello` and `HelloAck` alone, as `LAST` is on `Data`) rides
  the hello's header. A node that reads levels sets it on its ack when the hello set it. The client keeps it per
  connection (`ShoalConnection::levels`), and names a page's or an operation's level only where it is set. Elsewhere it
  sends `00`. A build before levels reads the hello with `RawHeader` and never judges its flags, and never sets the bit
  on its ack.
- **Forwards.** A bundle's level rides `ForwardPreamble`'s free byte 33, as the client named it, to every node a share
  of it is forwarded to, a second forward and a gather's share included. A build before levels writes the byte as zero
  and never reads it. The serving node records it on the forward's span and re-judges nothing: the origin admitted it.
- **Where it is judged.** A Critical request needs `critical` on what it names, beside the grant its work needs. Without
  it the request is refused `Unauthorized` by name, never lowered:
  - a bundle, a query at a time (`Coordinator::authorize`): *owner may not read Ledger at critical: it holds all on it*;
  - a scan's page, an ordered page and an aggregate (`judge_scan`, `judge_ordered`): *... may not scan Film at critical*;
  - a listing, on its bucket (`judge_listing`): *... may not list bucket Posters at critical*;
  - an object's operation, on its bucket (`handle_object`): *... may not read bucket Posters at critical*.

  An admin, and any connection to a server that requires no authentication, is held to nothing, as for every privilege.
- **The `critical` privilege.** `Privileges::CRITICAL`, a fourth bit. `all` is read, write and scan, never `critical`.
  `all` and `critical` together are written `[all, critical]`. ~~`Privileges::admits(level)` says whether a set holds
  what a level needs.~~ `Privileges::admits(kind, level)` says whether a set holds what a level needs of a request's
  kind, and `Privileges::needed_for` what that is: since [Resolved #537](../appendix/resolved/standard-scans-granted.md) Standard on a whole scan, a listing
  or an aggregate needs `standard`, a fifth bit, or `critical`, and wire 31 gates committing `standard` as 30 does
  `critical`.
- **Wire 30** (`LEVELS_WIRE_VERSION`). No grant naming `critical` commits below it:
  - ~~the proposer takes `critical` out of a grant that names something else, and refuses a grant of nothing else
    `WireVersion` by name;~~ the proposer refuses a grant or a revoke naming `critical` `WireVersion` by name,
    whatever stands beside it, and commits nothing (`Privileges::committed_at`, since
    [Resolved #540](../appendix/resolved/grants-refused-below-their-wire.md));
  - every replica refuses one at apply, from committed state alone;
  - a bootstrap's seeded grants are held to ~~what a grant is~~ below every wire version
    (`Privileges::held_below(0)`, `scan` and `critical` out), each grant changed warned of by name.

  `shoaladm`'s bootstrap and `upgrade --activate` grant the inventory's grants again once their versions are
  activated, as far as the activated wire allows (`grant_seeded_scans`). A standalone node grants `critical` from its
  file at once. The level's bits themselves need no wire version.
- **The client.**
  - `SendOptions::latency(level)`, carried in the header and never in the read options section.
  - `client.at(level)`, a borrowing handle (`At`) whose `send`, `exec`, `send_one` and `stream` take the client's
    own options with the level beside them.
  - `.latency(level)` on a scan's builder, which a listing and an aggregate share, on an ordered scan's builder and on
    a bucket's `Objects`. It is no part of a scan's identity nor its token, so a scan resumed may name another.
- **SHQL.** `AT CRITICAL`, `AT STANDARD` or `AT BULK`, in any case, goes before any statement
  (`parser::latency_prefix`). An `AT` naming anything else, or naming a level and no statement, is refused by name at
  the word. The client's text entry points (`scan_text`, `aggregate_text`, `list_text`, `ordered_text`) take it, and
  a refusal of the statement after it points into the whole query (`parser::within`). Completion offers `AT` where a
  query starts and the three levels after it.
- **shoalctl.** A tab has a level, which the shortcut key ~~`l`~~ `Space L` moves on: each kind's default, critical, standard, bulk
  (`Space L` since ShoalCtlImprovements' keymap was put onto ScanSupport, where `Space l` goes to the log).
  The status bar shows it. A query's own `AT` wins over the tab's.
- **Spans.** A bundle's root span (`Shoal::request`) and a forward's (`Shoal::forwarded`) carry a `level` field: the
  level named, or a bundle's default.

## Design choices

- **The hello flag, not a capability bit nor a wire version**, decided with the user. The capability byte is full, and
  a wire version would hold levels from a cluster until every member runs this build, when the bundle's bits need
  nothing. The flag costs nothing a build before it reads: it is in a header that build never judges.
- **A bundle carries its level whatever the connection said.** Its header's unknown bits were never refused, so the
  hello flag would only hold back what every build serves.
- **Named as named, resolved where served.** The wire and the forward carry `00` for no level rather than the
  resolved default, so a serving node resolves by the request's kind, and a change of a default moves no wire.
- **Refused, never lowered.** A client misconfigured to ask for Critical finds out at once (Q63).
- **`critical` held out at a bootstrap with `scan`**, through one table of what each wire version allows
  (`held_below`, since [Resolved #540](../appendix/resolved/grants-refused-below-their-wire.md) read from
  `Privileges::GATED`), so a third privilege gated later is one line, as `standard` was at 31
  ([Resolved #537](../appendix/resolved/standard-scans-granted.md)). A grant or a revoke naming it below wire 30 is
  refused whole since Resolved #540, as a request is.
- **`.latency(..)`**, decided with the user: a scan builder's `.level(..)` was its read level, and a second meaning
  of the word on the same builder would be read wrong.

## Alternatives rejected

- **The level in the read options section.** Only a server that asked for the section reads it, and a bundle with no
  read options would grow one to name a level.
- **A level on every page and operation, trusting the bits to be round tripped.** A build before levels ends the
  connection, as found above.
- **A new byte in the hello's body.** Every byte of its sixteen is spoken for, and a longer hello is refused by a build
  before it.
- **`.at(..)` on every builder.** A scan's builder would have `.at` beside `.level`, and neither name says which is the
  read and which the latency.
- **Lowering a Critical request its principal may not make to Standard.** Rejected by Q63.

## Limitations

- ~~**Nothing honours a level yet.** A Critical request is judged and carried, and served as a Standard one is.~~ Since
  [F174](latency-levels-in-the-shard.md) a shard's loop and its task queues honour it. Each other resource is a later
  M40 step: m40-device, m40-ioprio, m40-link, m40-admission and m40-objects.
- ~~**Messages between one node's shards carry no level.** The coordinating shard knows it, and a shard it routes to does
  not (m40-shard).~~ Since [F174](latency-levels-in-the-shard.md) a routed query carries the level its coordinator
  resolved (`QueryMetadata::latency`), and a scan's calls between shards still carry none.
- **A scan's page and an object's operation to a build before levels go at their defaults**, whatever was named. Such a
  node judges no Critical grant either.
- ~~**The level of a bundle the object layer builds on a shard is none**: an object's bundles to its generated tables take a
  bundle's default (m40-objects).~~ Since [F179](latency-levels-in-the-object-store.md) an object operation's bundles to its generated tables carry its
  level, and a background driver's go at Standard.
- ~~**`shoal-bench` and `shoaladm bench` name no level** (m40-bench).~~ Since [F180](bench-latency-levels.md)
  `shoaladm bench` runs an arm, its scan event and its paced stream at a level. **`shoal-bench` names none.**
- **`At` has no `exists`**: `at(level).send_one(..)` of an `Exists` query reads the same.
- ~~**Standard on a whole scan, a listing or an aggregate takes no grant**, though each one's default is Bulk and Standard
  escapes every Bulk limit (item 537, its question Q67).~~ Since [Resolved #537](../appendix/resolved/standard-scans-granted.md) it takes `standard`, a
  privilege of its own granted by name alone, which `critical` admits too, as
  [Q67](../future-work/scans/contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29) settled on 2026-12-29.
- ~~**Below wire 30 a grant naming `critical` beside another privilege commits the rest** and answers `Applied`, saying
  nothing of what it held out ([item 540](../appendix/known-issues.md)).~~ Since
  [Resolved #540](../appendix/resolved/grants-refused-below-their-wire.md) it is refused `WireVersion` whole, naming
  the version `critical` waits on, and commits nothing.
- ~~**A listing through a handle at a level lists at its default.**~~ An object handle's level reaches its listing since
  [Resolved #532](../appendix/resolved/m40-review-edges.md), and SHQL's completion offers `AT` once (#533).

## Invariants to uphold

- **A scan's page and an object's operation name a level only down a connection whose ack set
  `READS_LATENCY_LEVELS`** (`client::scans::leveled`), since a build before levels ends the connection on the flag.
- **Their decoders refuse every header flag but the level's** (and `STREAMED` on an operation), so a new flag there needs
  the hello's gate too.
- **`READS_LATENCY_LEVELS` means something on `Hello` and `HelloAck` alone**; on any other frame bit 9 is a level's.
- **No grant naming `critical` commits below wire 30**, at the proposer, at every replica and at a bootstrap. The
  proposer refuses a grant or a revoke naming it there whole, never lowered to the rest, and so passes nothing the
  apply refuses ([Resolved #540](../appendix/resolved/grants-refused-below-their-wire.md)).
- **A level above its kind's default takes that level's grant**, and one at or below it none (`Privileges::needed_for`,
  since [Resolved #537](../appendix/resolved/standard-scans-granted.md)).
- **`all` never includes `critical`**, nor `standard`, and a level never widens a grant: a Critical request is judged beside its work's
  grant, never in place of it.
- **The level is no part of a scan's identity nor its token.**
- **`ForwardPreamble`'s byte 33 is the level**, zero for none, as a build before it writes.

## Performance

A bundle's level is a mask of its header's flags at the relay, and a branch beside each grant where a principal is held
to grants. A forward writes one byte it already sent as zero. A page or an operation down a connection that reads levels
is the same length. Nothing a benchmark measures moved, and no query path does more work, so there is no capture and no
lab A/B. M40's later steps, which honour the level, take theirs.

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| `a_frames_level_round_trips_through_a_peer_that_does_not_know_its_bits` | `shoal-proto/src/shared/protocol/tests.rs` | A request head's level, whole or streamed, does not survive being read as every build reads a header and written again |
| `a_hello_asks_for_levels_in_its_header_and_an_ack_answers` | `shoal-proto/src/shared/protocol/tests.rs` | A hello cannot ask, an ack cannot answer, or a refusal answers that it reads levels |
| `flag_bits_are_stable` | `shoal-proto/src/shared/protocol/tests.rs` | The level's bits or the hello flag move |
| `a_pages_latency_level_rides_its_header_and_nothing_else_does` | `shoal-proto/src/shared/protocol/scan/frame_tests.rs` | A page loses its level, or takes a flag other than it |
| `an_operations_latency_level_rides_its_header_beside_its_stream` | `shoal-proto/src/shared/protocol/object.rs` | An operation loses its level or its stream flag, or takes another |
| `a_forwards_level_round_trips_and_an_older_preamble_names_none` | `shoal-proto/src/shared/protocol/peer/tests.rs` | A forward loses its level, or a build before levels' preamble reads as one |
| `a_levels_bits_read_back_and_leave_every_other_flag`, `each_kind_takes_its_default_and_a_named_level_wins`, `a_level_parses_from_its_name_and_nothing_else_does` | `shoal-proto/src/shared/levels.rs` | The codec, the defaults or the names move |
| `all_never_includes_critical` | `shoal-proto/src/shared/grants.rs` | `all` holds `critical`, or `critical` is not written, parsed or round tripped |
| `each_privilege_is_held_out_until_its_wire_version` | `shoal-proto/src/shared/grants.rs` | A bootstrap commits `scan` or `critical` before its wire version |
| `a_grant_naming_a_privilege_its_wire_holds_out_is_refused_whole` | `shoal-proto/src/shared/grants.rs` | A grant naming `critical` below wire 30 is lowered to the rest rather than refused, or the refusal does not name it and its version ([Resolved #540](../appendix/resolved/grants-refused-below-their-wire.md)) |
| `a_statement_names_its_latency_level_with_at` | `shoal-proto/src/shared/queries/parser/tests.rs` | SHQL's `AT` does not parse, parses a field named `at`, refuses at the wrong word, or a refusal after it points into the statement alone |
| `an_at_expects_a_level_and_then_the_query` | `shoal-proto/src/shared/queries/parser/complete/tests.rs` | Completion offers no level after `AT`, or loses the query after it |
| `a_critical_grant_is_refused_at_apply_below_its_wire_version` | `shoal-core/src/server/control/types.rs` | A replica applies a grant naming `critical` below wire 30, or `all` is refused there |
| `a_level_is_named_only_to_a_node_that_reads_levels`, `a_statements_level_is_split_off_and_its_refusals_point_past_it` | `shoal-client/src/client/scans.rs` | A page or an operation names a level to a build before levels, or a client's text entry point mislays a refusal |
| `a_critical_request_without_its_grant_is_refused` | `shoal/tests/authorization.rs` | A get or a write at Critical without `critical` is answered, or one with it is refused, or Standard and Bulk need a grant |
| `a_critical_scan_needs_its_grant` | `shoal/tests/scans.rs` | A scan's page at Critical is answered without `critical`, or the level never reaches the node |
| `a_critical_object_or_listing_needs_its_grant` | `shoal/tests/listings.rs` | An object's operation or a listing at Critical is answered without `critical` on the bucket, or the hello flag never lets a level through |
| `critical_is_grantable_only_after_activation` | `shoal/tests/cluster_fixture.rs` | A cluster commits `critical` before wire 30, a grant or a revoke naming it beside another privilege there commits the rest ([Resolved #540](../appendix/resolved/grants-refused-below-their-wire.md)), or it is not committed as asked after |
| `a_node_before_levels_runs_a_named_one_at_its_default` | `shoal/tests/cluster_fixture.rs` (with `SHOAL_PREVIOUS_TEST_BINARY`) | A cluster built before levels refuses a bundle at Critical, or ends the connection of a page or an operation this build named a level on |

`a_node_before_levels_runs_a_named_one_at_its_default` was run against a `cluster_fixture` built at `22eb36f6`, the
commit before levels (its newest wire 29), with this build's client, beside `rolling_upgrade_from_previous_binary`:

```bash
git worktree add ../shoal-prev 22eb36f6
cd ../shoal-prev && CARGO_TARGET_DIR=/optane/shoal-prev-target cargo test -p shoal --test cluster_fixture --no-run
cd - && SHOAL_PREVIOUS_TEST_BINARY=/optane/shoal-prev-target/debug/build/shoal/<hash>/out/cluster_fixture-<hash> \
    reef test -p shoal --test cluster_fixture -- --test-threads 6 a_node_before_levels_runs_a_named_one_at_its_default \
    rolling_upgrade_from_previous_binary
```

Both passed (2026-12-25, europa, 6.5 s). With `client::scans::leveled` made to name a level whatever the ack said, the
row fails at its object get at Critical, the old build ending the connection on the operation's flag:
*Server { code: ConnectionLost, msg: "the connection to the server failed: IO(Custom { kind: UnexpectedEof, error:
"early eof" })" }*.

## Related

- [W43](../future-work/scans/latency-levels.md): the design, and every later step that honours a level.
- [Q63](../future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25): the levels, their defaults
  and Critical's grant.
- [F77](authorization.md): grants, and [F151](scan-wire-version.md): the wire version that gates `scan`, which this
  mirrors for `critical`.
- [Resolved #404](../appendix/resolved/seeded-scan-grants.md): a bootstrap's seeded grants held to what a grant is below
  every wire version.
- [F48](rolling-compatibility.md): the wire versions, and what 29 to 30 moved.
- [F10](framing-and-protocol-evolution.md): the header's flags.
