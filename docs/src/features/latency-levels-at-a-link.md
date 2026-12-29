# F177. A link's levels, Bulk at F147's share

## Context

[F147](scan-link-pace.md) paces a scan's answers on the wire. Every connection writing one is held to its part of a
share of its link's speed, `levels.bulk.link_share` since [F175](latency-levels-at-a-device.md), a quarter unless
set. Until this step that held **every** scan's answers whatever their level, a Standard ordered page's as much as a
whole scan's. No socket said what level its answers were.

[W43's link section](../future-work/scans/latency-levels.md#a-link) first drew a link's gate, Bulk paced only while
a higher level had sent on the link. [X43](../future-work/scans/latency-levels-priced.md#leg-3-a-link-the-gate-against-f147s-share-and-fqs-bands)
measured it and kept F147's share for Bulk instead:

- with two members answering one gigabit client, the gate left a Standard connection's p99 at 3.7 to 3.8 times the
  share's, since the member whose Bulk stream filled the client's port answered no Standard request;
- `sch_fq`'s bands held a Standard connection worse than the share with one member and with two.

So Bulk keeps the share, and Standard and Critical leave it. This is M40's fifth step (`m40-link`). Four choices were
made with the user on 2026-12-26 while planning it:

- **`scans.link_speed` moves to `networking.link_speed`**, the old key refused by name as F175 refused the others.
  It says what a link carries, which is no scan's own.
- **A named speed caps a link, never stands in for it**: the lesser of what the interface reports and the named
  speed. The speed was read from each interface already (`/sys/class/net/<if>/speed`; europa's `br0` reads 2500).
  Under F147 a named speed set too high left Bulk paced at a share of a speed the link does not have, which is no pace
  at all; now it changes nothing.
- **Only Bulk's socket priority is lowered**, to `TC_PRIO_BULK`. Standard and Critical keep the kernel's 0.
- **The client keeps its scan pages apart by level**, so a Standard page never shares a connection a Bulk answer
  paces.

## What it does

| Level | Its scan's answers on the wire | Its socket's `SO_PRIORITY` | Its pages' connections in the client |
| --- | --- | --- | --- |
| Bulk (a whole scan, a listing and an aggregate by default) | Paced to its part of `levels.bulk.link_share` of its link, F147's | 2, `TC_PRIO_BULK`, while paced | The scans' Bulk pool |
| Standard (an ordered scan by default) | At the link's speed, never paced | The kernel's, 0 | The scans' other pool |
| Critical | At the link's speed, never paced | The kernel's, 0 | The scans' other pool |

**A scan's answer carries its page's level to its write relay.**

- `ScanPage::request_kind` and `ScanPage::latency_level` (`shoal-proto/src/shared/protocol/scan/frames.rs`)
  resolve a page's level: the one it names, or its kind's default (F173). The node and the client read it the
  same way.
- A scan's reply is `ReplyKind::Scan { latency }` (`server/messages.rs`), set by `scan_reply` from the page it
  answers (`shard/scan.rs`). `ReplyKind::is_bulk_scan` is true for a Bulk scan's alone.
- In `write_replies` (`server/shard.rs`) a Bulk scan's stream decides the pace (`is_bulk`): its frames call
  `ConnPace::before_bulk_frame`, and a connection counts on its link while its outbox holds one
  (`scans_owed`). Every scan's stream, at any level, is still what the write watch reads
  ([item 380](../appendix/resolved/unread-scan-answers-bounded.md)).

**A paced connection's packets carry bulk's priority** (`server/link_pace.rs`).

- `ConnPace::before_bulk_frame` is F147's `before_scan_frame`. On the frame that first paces a connection, it
  reads the socket's priority once (`PaceSocket::priority`), and sets
  [`BULK_PRIORITY`](code:shoal-proto/src/shared/sockets.rs::BULK_PRIORITY), 2, with `SO_PRIORITY`
  (`sockets::set_priority_of`).
- `ConnPace::before_other_frame` runs before a frame of any other stream: a Standard or Critical scan's, an
  object's or a long answer's. Once the connection owes no Bulk answer, it puts back the rate, the unsent bound and
  the priority it read.
- A socket that will not say its priority keeps its own, and is paced all the same.

**A link's speed is capped by the config** (`Links::of`, `capped`):

| The interface reports | `networking.link_speed` | The link is taken at | `SpeedFrom` |
| --- | --- | --- | --- |
| A speed | Unset, or at least that speed | What it reports | `Interface` |
| A speed | Less than that speed | The named speed | `Named` |
| None (`-1`, `docker0`'s), or an address no interface held | Set | The named speed | `Named` |
| None | Unset | A gigabit | `Assumed` |

Loopback is never read, and never paced unless a test asks.

**`scans.link_speed` is refused by name** at a node's start, with the five keys F175 moved, whatever it holds:

```yaml
networking:
  link_speed: 2.5Gbit    # the most any link but loopback carries; each is read from its interface, held to this
levels:
  bulk:
    link_share: 25%      # of each link's speed, every Bulk scan answer leaving by it together; null for none
```

**The client keeps two pools of scan connections** (`ScanPools`, `shoal-client/src/client/scans.rs`), each up to
`StreamConfig::scan_connections` and opened when first needed, to its endpoints and to each node:

- a Bulk page goes on the Bulk pool, a Standard or Critical page on the other (`ScanPools::for_level`), its level
  read before an old node's page drops it (F173);
- each pool has its own places, eight pages a connection (item 386);
- a client that sets none apart (`scan_connections: 0`) sends every level's pages on its shared pool, as before,
  and the levels then look for places there as one;
- `Shoal::scan_connections` counts both pools, and `Shoal::foreground_scan_connections` the other pool alone.

## Design choices

- **Bulk keeps F147's share, a link at a time, always.** X43 measured both other ways worse (*Context*). The share
  is what F147's sweep chose, and Bulk's alone now.
- **Standard and Critical are never paced.** A Standard scan is the foreground under W43, as a get is. Its answers
  leave as fast as the link takes them, as every answer that is not a scan's always has.
- **Bulk's priority lowered, the others' left.** `TC_PRIO_BULK` is under the kernel's default, so a queueing
  discipline with bands that reads it (`pfifo_fast`, and `sch_fq` since 6.8) puts a Bulk answer's packets in its
  lowest band. No connection is raised: a Standard or Critical answer is never above the replication and control
  lanes, at 0, and no capability is needed. Priorities 0 to 6 need none, and 7 and past need `CAP_NET_ADMIN`.
- **The priority is set by the connection's own write relay, with its pace.** It is read once before it is first
  set and put back when the socket is let go, as F147's unsent bound is. A connection that carries a Bulk answer
  and then a Standard one is then paced and lowered only while the Bulk answer streams.
- **A named speed is a cap.** A speed set too high can no longer unpace Bulk, and one set too low only slows Bulk
  scans. So the safe mistake is the only one left, and it is the one an operator makes on purpose, to name a
  narrower link beyond the node's own.
- **The client splits its pools, rather than the node pacing a page.** A pace is a socket's. A Standard page on a
  connection carrying a Bulk answer would be held to Bulk's pace while that answer streams, whatever the node
  decides. Two pools keep them apart at the cost of more connections, each opened only when a level first needs it.

## Alternatives rejected

- **A link's gate**, Bulk unpaced while no higher level has sent on its link within a hold: X43 leg 3, 3.7 to 3.8
  times the share's Standard p99 with two members.
- **`sch_fq`'s bands alone**, by priority, with no share: X43 leg 3 again, worse than the share with one member and
  two. Priority is set beside the share, never in place of it.
- **Raising Critical**, to `TC_PRIO_INTERACTIVE` (6) or past it. It would put a client's answers above the lanes a
  group replicates on, and 7 and past need a capability the lab's nodes lack. The user chose Bulk lowered only.
- **The node alone**, the client's scan pool shared by every level. A Standard page beside a Bulk one on a
  connection would be paced while the Bulk answer streams.
- **A named speed in place of the reading**, as F147 had it. Set too high, it paced Bulk at a share of a speed no
  link had.
- **The key under `scans`**, beside `levels.bulk.link_share`, or under `levels.bulk`. A link's speed is what the
  link carries, read by everything that paces a link, and no scan's or level's own.

## Limitations

- **The lab's NICs read no priority.** Every lab host runs `fq_codel`, which has no bands, so Bulk's lowered
  priority orders nothing there. The share does the work, as it did.
- **A Bulk scan alone is held to a quarter of its link.** The share is taken whether anything competes or not, so at
  [M40's exit](../future-work/scans/m40-exit.md#big-alone) each Zen1 member's part of a whole scan of `Big` alone read
  35 MiB a second over its 1 GbE link, against 131 with every Bulk limit lifted. The user kept the share at M40's
  delivery (2026-12-27); a gate that opens for a scan alone is
  [X46](../future-work/scans/spikes.md#x46-a-links-gate-for-a-bulk-scan-alone-priced)'s to price.
- **A Standard scan of resident rows may fill its link.** That is what a Standard request is under W43, and a whole
  scan, a listing or an aggregate is Standard by naming it, with no grant ([item 537](../appendix/known-issues.md)) until
  item 537's fix builds [Q67](../future-work/scans/contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29)'s `standard`. What it
  costs another Standard request beside it was M40's exit's to measure (`m40-exit`), which [ran no Standard
  scan](../future-work/scans/m40-exit.md), so it is still unmeasured.
- **A client of an older build keeps one scan pool.** A Standard page and a Bulk one may share a connection, and
  the Standard page is paced while the Bulk answer streams. A client from before F173 names no level, so its ordered
  scans are Standard and unpaced, and its whole scans Bulk.
- **The node sees its own link alone** (F147's limitation). A client on a narrower link than its node's is
  protected only by a `networking.link_speed` that names it, which then holds every link of the node to it.
- **Speeds are read at the start**, as F147's were.
- **The peer lanes take no priority.** A driver's walk is still unpaced and at the kernel's priority.

## Invariants to uphold

- **Only a Bulk scan's frames pace a connection** (`ReplyKind::is_bulk_scan`), and **every scan's stream, at any
  level, is what the write watch reads** (items 380 and 397).
- **A page's level is resolved by [`ScanPage::latency_level`](code:shoal-proto/src/shared/protocol/scan/frames.rs::ScanPage::latency_level)**
  on both ends, so the client's pool and the node's pace agree.
- **Only a connection's own write relay sets its socket's priority**, as its pace. It reads the kernel's before it
  first sets it, and puts it back when it lets the socket go.
- **No socket's priority is raised.** A Bulk answer's is `BULK_PRIORITY` (2), under the kernel's default, and no
  priority needs a capability.
- **A named link speed never raises a link's speed** above what its interface reports
  ([`capped`](code:shoal-core/src/server/link_pace.rs::capped)).
- **With scan connections set apart, a Bulk page and a page at another level never share a connection**
  ([`ScanPools::for_level`](code:shoal-client/src/client/scans.rs::ScanPools::for_level)).

## Performance

- **A Standard or Critical scan's frame** costs a match on its reply's level, and at most a branch in
  `before_other_frame`. It now leaves at the link's speed, as no scan's answer did before.
- **A Bulk scan's frame** costs what F147's did. On the frame that first paces a connection there is one more
  `setsockopt`, and a `getsockopt` once in the connection's life; letting the socket go adds one more
  `setsockopt`.
- **The client** may open up to `scan_connections` more connections to a node, each only once a page of a level
  first needs one.
- **No lab A/B was run.** The work added to a Bulk stream is two system calls at its start and end, and none on a
  Standard path. The lab's `fq_codel` reads no priority, so the priority would show nothing there. ~~M40's exit
  (`m40-exit`) measures the levels whole, a link among them.~~ [M40's exit](../future-work/scans/m40-exit.md) measured the levels whole: the
  link's quarter is what kept the reference cell within W7's budget beside a whole scan at Bulk (1.02 of before), and
  with it lifted the cell's read p99 rose 1.37. Alone, each Zen1 member's scan read 35 MiB a second against 131 with it
  lifted, a quarter of its 1 GbE link.

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| `a_standard_scan_beside_a_bulk_one_is_not_paced` | `shoal/tests/scan_link_pace.rs` | A Standard scan alone is paced, or beside a Bulk scan from the same client, or goes on a Bulk page's connection. With every scan paced again it failed: a Standard scan's 5.1 MB alone took 1.11 s, past the share's 1.02 s |
| `only_a_bulk_scans_answer_is_paced_on_its_link` | `shoal-core/src/server/messages.rs` | A Standard or Critical scan's answer, or an object's or a whole answer's, is taken for a Bulk scan's |
| `a_pages_level_is_its_own_or_its_kinds_default` | `shoal-proto/src/shared/protocol/scan/frame_tests.rs` | A page's level is not the one it names, or an ordered page's default is not Standard, or another kind's not Bulk |
| `a_connection_is_paced_only_while_a_scan_streams` | `shoal-core/src/server/link_pace.rs` | A paced connection's priority is not lowered on its first paced frame, is not put back when it is let go, or another stream's frame lets it go while a Bulk answer is owed |
| `a_named_speed_caps_what_an_interface_reports` | `shoal-core/src/server/link_pace.rs` | A named speed above an interface's reading replaces it, or one below it does not |
| `an_unknown_speed_takes_the_named_or_one_gigabit` | `shoal-core/src/server/link_pace.rs` | A named speed is not taken where an interface reports none, or stands in for a NIC's reading |
| `a_sockets_priority_is_set_and_read_back` | `shoal-proto/src/shared/sockets.rs` | `SO_PRIORITY` is not set or read back, or a priority past 6 is set without a capability |
| `a_link_share_and_speed_parse_and_are_refused_out_of_range` | `shoal-core/src/server/conf.rs` | `networking.link_speed` does not parse, write back, or stay unwritten when unnamed |
| `an_old_scans_pace_key_is_refused_by_name` | `shoal-core/src/server/conf.rs` and `shoal/tests/scan_admission.rs` | `scans.link_speed` starts a node, or its refusal does not name `networking.link_speed` |
| `a_scan_takes_connections_of_its_own` | `shoal/tests/scans.rs` | A whole scan's Bulk pages go on the connections kept for Standard and Critical pages |

## Related

- [W43. Latency levels a request names](../future-work/scans/latency-levels.md), its link section
- [X43. Latency levels, priced](../future-work/scans/latency-levels-priced.md), leg 3
- [F147. A scan's answers paced by a share of their link](scan-link-pace.md), the pace Bulk keeps
- [F173. A request's latency level on the wire and in the client](latency-levels-on-the-wire.md), the level a page
  names and its defaults
- [F175. A device's gate by level](latency-levels-at-a-device.md), which moved the other pace keys
- [F176. Each SQE's I/O priority by level](latency-levels-io-priority.md), a device's priority by level, as this is a
  link's
