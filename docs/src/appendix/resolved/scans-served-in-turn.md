# 446. One principal's scans past a shard's places starved: a freed place went back to the scan that freed it

## Symptom

M27's exit's mixed layout ran sixteen ordered scans of whole rows at once on europa's four shards, eight scan places
between them. One scan went sixty seconds without a page, and a scan shed for that long spends its patience and ends
`Shedding` or `Timeout`. Any client running more scans on a shard than its scan places could see some of them fail
this way, while the scans already holding places read on. No earlier lab ran more scans than a shard's places: the
bench reads two pages a shard, which is a shard's default class.

## Cause

Three rules, each sound on its own, together handed every freed place back to the scan that freed it.

- **A shard sheds a page that finds its scan class full, and queues nothing** ([F116](../../features/scan-admission.md)).
  A shard reads `scans.pages_in_flight` scan pages at once, two unless set.
- **A scan whose page just ended asks again at once, and one that was shed waits.** The client's driver sends a page
  that moved the scan on again with no wait (`stream.wait = Duration::ZERO`), within a round trip of the answer. A shed
  page is asked again only after a wait that doubles from 2 to 250 ms (`SHED_WAIT_MIN`, `SHED_WAIT_MAX`). So a freed
  place was taken by the scan that freed it unless a shed scan's retry happened to land in that round trip.
- **The fair share yields between principals, never within one** ([F148](../../features/scan-shares.md)). `FairShare`
  counted places and waits by principal alone. Every scan of one tenant, or of a node that authenticates nobody, was
  one waiter. A principal never gave a place way to itself, so a scan of the principal shed beside its sibling had
  nothing to hold the place for it.

Where pages are short, as when a scan's device share holds it back and its pages end each second, the scans holding
the places kept them for as long as they read. A scan shed meanwhile asked every quarter second and never got in.

## Evidence

**Reproduced first** (2026-11-22) by `scans_past_a_shards_places_are_served_in_turn` (`shoal/tests/ordered_pages.rs`),
ignored until the fix. It runs six ordered scans of whole rows at once on a node with one scan place a shard, a ceiling
and trickle of 64 KiB a second so every page ends short after a second's wait, and a patience of 8 s:

```text
a scan past its shard's places was starved: Server { query_id: Some(01a20369-1a14-73a0-bd80-e3bd51f0f9b8), index: None, code: Shedding, msg: "this shard is reading 1 scan pages already" }
```

It failed the same way on 2026-11-26 on the fixed tree with the scan rule turned off, in 18.04 s, and passed twice with
it on, in 49.26 s and 49.27 s. Most of that time goes to writing the rows and waiting for them to leave memory.

The share's own model reproduces the same defect: `one_principals_scans_on_a_class_of_two_take_turns`
(`server::scan_shares`). Six scans of one principal share a class of two. The place held longest ends each round, and
the scan that freed it asks first, as a scan whose page just ended does. With the scan rule turned off:

```text
a scan starved: [501, 501, 0, 0, 0, 0]
```

## The fix

A shard's fair share takes turns among each principal's scans by the same rule it already used among principals, a
level down. The user chose this over a queue on the shard on 2026-11-26.

**Since [O198](../optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) (2026-12-10) the turn is taken among pages waiting in a queue on the shard**, the alternative this fix
passed over: a freed place goes to the queued page whose principal, then whose scan, holds the fewest places, the one
waiting longest first, so no place is held free for a scan that is not there. `admit`, `GaveWay` and `ShedCause::Turn`
are gone, `shed_turn` is counted no more, and the rows below that held a place for a scan's next ask are struck.

- **A scan is known by the identity every page of it carries** (`ScanPage::scan`, a v7 UUID the same on every page and
  in its token). `ScanCall::scan` carries it to the page's host, and `Scanned::scan` carries it back. A page a node asks
  of itself (`ShoalPool::ask_scan`) is the nil scan, so every such page is one scan, as it was one principal before.
- **`FairShare` counts the places each scan holds and the scans shed lately** (`scans`, `scans_waiting`), keyed by
  principal and scan. A page shed for a full class marks its scan waiting beside its principal.
- ~~**`FairShare::admit` judges the principal first, then the scan**, and says which made it give way (`GaveWay`):~~ (since O198, `FairShare::next` ranks queued pages the same way)
  - `Share`: another principal waits holding no more places, as F148 has it.
  - `Turn`: another scan of the same principal waits holding no more places than this scan, ties to the one shed
    longest ago. This scan is shed and counted as waiting itself.

  So the scan whose page just ended gives its place way to its sibling that waited, and the sibling takes it on its
  next ask.
- **A turn's shed is answered by name**: `Shedding`, *this shard's scan class gives its free place to another of
  principal X's scans, which waited for it longer*. It is counted apart as `ShedCause::Turn`, a node's
  `ScanPageFigures::shed_turn` (serde default), so F148's `shed_share` still counts what it did.
- **A scan's place is given back with its principal's**, in `handle_scanned` and where a page's task could not start.

## Alternatives rejected

- **A queue on the shard**: a page that finds the class full waits in a short queue in the order pages came, and starts
  as a place frees, so every place stays busy. ~~Filed as O198, not taken.~~ **Taken since as [O198](../optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)** (2026-12-10), once
  sixteen fresh scans of one principal on one shard read about a thousandth of the pages two did. Several things come
  with it, and O198 does each:
  - a queued page has already drawn its first chunk of the scan budget, up to a mebibyte by default. It would hold
    that draw while it waits, which the running pages need, unless it gives the draw back and draws again off the loop
    with its place held;
  - its deadline has to restart at its place, and its waiter's patience be renewed;
  - past the queue's bound a page is shed again. A scan whose page just ended would then take the queue's free slot as
    it took the place, unless the queue's door were fair by scan too. So a queue needs this rule anyway.
- **A shorter shed wait, or none, at the client.** That narrows the window but does not close it: the scan whose page
  ended still asks within a round trip, which a wait of any length loses to. And every shed scan would spend asks.
- **A scan whose page ended waits before it asks again.** Every client would have to cooperate, older clients would
  keep the shard unfair, and the place idles the same.
- **Turns by connection.** A connection of `scan_pool` carries pages of several scans: an ordered scan's tablets, a
  split's parts and a caller's other scans. So a connection names no scan. The page's own identity does.

## Invariants to uphold

- **A scan's place in a shard's class is taken and given back with its principal's**, on every way out:
  `handle_scanned` gives both back, and a page whose task never started gives both back as it is refused.
- **The principal's share is judged before the scan's turn.** A turn only ever hands a place to a scan of the same
  principal. A principal never gains a place over another by running more scans.
- ~~**A scan yields only to a scan of its own principal that waits**, shed at that shard within `FAIR_SHARE_WAIT`, and
  since [Resolved #463](scan-turn-after-asking-again.md) one that asked again since it was first shed.~~ Since [O198](../optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)
  **a place goes only to a page that is queued**, the one `FairShare::next` ranks first, so nothing is held for a scan
  that is not there.
- **`FAIR_SHARE_WAIT` stays past the longest a client waits before it asks a shed page again**, a quarter second, and a
  round trip. ~~Otherwise a scan still asking is forgotten between its asks, and the scan that freed the place takes it
  back as before.~~ Since O198 it ranks a scan shed for a full queue at the door when it asks again; shorter, it would be
  ranked as a scan asking for the first time.
- **A scan is the identity its pages carry.** A client that mints a new one for each page gains nothing over its own
  principal's other scans: a scan that was never shed holds no seniority, and the principal's share is judged first.

## Still open

- ~~**A freed place is idle until the waiting scan asks again**, up to its shed wait of 250 ms at every handoff, and only
  while one principal's scans outnumber the places. On pages of about a second, as when a device's share holds a scan
  back, that is about a tenth of a place. On short pages it is more.~~ **Measured and closed by [O198](../optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)**: sixteen fresh
  scans of one principal on one shard of two places read 15 to 20 resident pages a second where two read about 26,000,
  every place idle but for a page's turn in a quarter second's waits. The queue keeps every place busy.
- **A page is ranked only once it is queued**, so pages that end while nothing waits pass to whichever page asks first.
  Since [F178](../../features/latency-levels-places-and-budget.md) it is ranked only among its own latency level's
  pages, each level keeping places, a queue and a share of its own.
  ~~A scan is waiting only once it was shed, as a principal is (F148's limitation).~~
- ~~**Not measured on the lab.** M27's exit's run again (`m27-exit-again`) runs the mixed layout's sixteen scans on this
  fix.~~ **Measured on the lab** by [M27's exit again](../../future-work/scans/m27-exit-again.md#the-pages-leg)
  (2026-11-27), whose pages leg ran sixteen ordered scans of whole rows at once on both hosts. On the day-major mixed and
  disk layouts no page failed, 64 a layout on each host, where the first run's failed 28 to 31 of 33 to 36.
- ~~**A scan that never asks again keeps its turn for 500 ms**, so a principal asking each page under a new scan's
  identity is shed by its own shed scans for as long as it asks within that (item 463), found by
  `one_principals_waits_never_take_every_waiting_place` failing intermittently since this fix.~~ Since
  [Resolved #463](scan-turn-after-asking-again.md) **a scan holds a turn only once it has asked again since it was first
  shed**, so a scan shed once and gone holds none. One that asked again and then went away still holds its turn for up
  to 500 ms.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `scans_past_a_shards_places_are_served_in_turn` (`shoal/tests/ordered_pages.rs`) | Six ordered scans of whole rows over one place a shard: one is starved, shed for its patience of 8 s, *this shard is reading 1 scan pages already* |
| `one_principals_scans_on_a_class_of_two_take_turns` (`shoal-core`'s `server::scan_shares`) | Six scans of one principal on a class of two: the two that hold the class keep it, `[501, 501, 0, 0, 0, 0]`; an unauthenticated client's alike |
| ~~`a_scan_gives_way_to_another_of_its_principals_waiting_with_fewer` (`server::scan_shares`)~~ | ~~A scan whose page ended takes its place back while its sibling waits holding none~~; since O198 `the_door_takes_back_a_principals_share_and_a_scans_turn`: a scan holding a place keeps its queued page ahead of one holding none |
| ~~`a_scan_that_stops_asking_holds_no_place` (`server::scan_shares`)~~ | ~~A place is held for a scan that went away past a retry's wait~~; since O198 `a_scan_shed_for_a_full_queue_is_ranked_by_its_first_shed`: a scan that stopped asking is still ranked by its first shed |

Since [Resolved #463](scan-turn-after-asking-again.md) the waiting scans of `turns()` and of the last two rows ask
again while the class is full, as a scan the driver reads does, since a scan holds a turn only once it has asked
again. With the scan rule turned off the six scans still starve, `[501, 501, 0, 0, 0, 0]`.

F148's rows in `server::scan_shares` (`a_lone_principal_takes_every_place`,
`a_holder_gives_way_to_a_principal_waiting_with_fewer`, `three_principals_on_a_class_of_two_take_turns`,
`a_principal_that_stops_asking_waits_no_more`) name a scan now, one scan a principal, and pass as they did.

Since [O198](../optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) the model is the queue's:
`turns()` is `queued_turns()`, in which a freed place goes at once to the queued page the share ranks first.
`one_principals_scans_on_a_class_of_two_take_turns` runs sixteen scans on a class of two with a queue of eight, each
taking 62 or 63 places of 1,000, none waiting past eight handoffs, and `scans_past_a_shards_places_are_served_in_turn`
prints its scans' own time: 42.1 s before O198 and after, held by its ceiling of 64 KiB a second.

## Related

- [F148](../../features/scan-shares.md), whose rule this applies to one principal's scans.
- [F116](../../features/scan-admission.md), the scan class that sheds a page finding it full.
- [M27's exit](../../future-work/scans/m27-exit.md), which found it, and decided with the user to fix it before M27 is
  delivered.
- [W43](../../future-work/scans/latency-levels.md#places-and-memory), whose places by level take turns within a level
  by this rule.
- [O198](../optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard), the queue not taken.
