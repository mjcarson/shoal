# 463. A principal's new scan gave its place way to its own shed scans that never asked again

## Symptom

Since [Resolved #446](scans-served-in-turn.md), the fixture's row for [Resolved #405](scan-waits-shared.md),
`one_principals_waits_never_take_every_waiting_place`, failed about one run in three alone. Bob's page was asked again
20 ms after each shed, and it was shed twenty times in a row:

```text
thread 'one_principals_waits_never_take_every_waiting_place' (3133618) panicked at shoal/tests/cluster_fixture.rs:32527:22:
bob's page beside alice's waiting ones was answered Err(Server { query_id: Some(01a21960-6f8b-7c12-a285-c002c2b50f2d), index: None, code: Shedding, msg: "this shard's scan class gives its free place to another of principal bob's scans, which waited for it longer" })
```

Any client that asks each page under a new scan's identity met the same thing once a shard had shed one of those scans
in the last half second. Each new scan gave its place way to the ones shed before it, and was shed itself, for as long
as the client kept asking. A scan read by the client's driver was not caught, since the driver asks a shed page again
under its own scan's identity.

## Cause

Since #446 a scan shed by a shard's scan class is counted as waiting there for `FAIR_SHARE_WAIT` (500 ms) after its
last shed. A page of another scan of the same principal that holds no more places gives its free place way to the one
shed longest ago (`GaveWay::Turn`), and is then shed and counted as waiting itself.

Nothing asked a waiting scan to come back:

- **A scan shed once that never asked again kept its turn for the whole 500 ms.**
- **Every scan shed by that turn became one more waiting scan**, shed earlier than whichever scan asked next.

So a principal whose every ask was a new scan formed a chain: each ask was shed by the asks before it, as long as each
came within half a second of the last one.

The fixture asks each of bob's pages through `note_page`, which makes a fresh scan identity, and asks again 20 ms
after each shed. Each page also waits its 250 ms on its floor (`FLOOR_WAIT`) before it reaches the class. So once his
first ask was shed, every later one reached the class about 270 ms after the one before it.

## Evidence

**Established by running it** (2026-11-26):

- It failed in [Resolved #461](ordered-entries-handed-out-in-place.md)'s workspace run.
- Alone at three threads, it failed in 6 of 20 runs of a build at `b37d9285`, and in 11 of 20 of the same build with
  #461's change. #461 takes no path of a table's scan page.

**Reproduced first** by two tests written before the fix and run against the unfixed tree on 2026-11-26.

The share's model, `a_scan_shed_once_and_gone_holds_no_turn` (`server::scan_shares`). Twenty new scans of one
principal are each shed once while a class of one is held, and the place is then freed:

```text
assertion `left == right` failed: a new scan gave way to scans that never asked again
  left: Err(Turn)
 right: Ok(())
```

A node in process, `a_principals_new_scans_are_never_held_by_its_scans_that_never_ask_again` (`shoal/tests/scans.rs`).
A node of one executor with one scan place, held by a page whose reads are held. Beside it run a driven scan and ten
one-page scans, one after another, each ask a new scan's:

```text
a one-page scan was answered Err(Server { query_id: Some(01a21a36-e13c-79f3-a3d9-07439817f36e), index: None, code: Shedding, msg: "this shard's scan class gives its free place to another of an unauthenticated client's scans, which waited for it longer" }) after 5.005986048s
```

On the fixed tree:

- the in-process row passed six runs of six, in 0.88 to 0.89 s;
- the fixture row, its bob asking again under one scan, passed 20 runs of 20 alone at three threads (1.98 to 5.56 s)
  and once at six.

## The fix

**A scan holds a turn only once it has asked again since it was first shed.** The user chose this on 2026-11-26, at
the scan level only.

- `FairShare::scans_waiting` keeps, beside each scan's `Waiting`, whether it has asked again (`ScanWaiting::asked_again`).
  - `FairShare::shed` sets it when it sheds a scan that already waits. A first shed leaves it false.
  - Every shed goes through `shed`: the class's shed when it is full (`shard/scan.rs`), and `admit`'s two, for a share
    and for a turn.
- **`admit`'s turn counts only waiting scans that asked again.** Their seniority is as it was: `since` is still the
  first shed, compared as before.
- **The principal's share is unchanged** ([F148](../../features/scan-shares.md)).
- **The fixture row asks bob's page again under one scan's identity**, a fresh page each time, as the client's driver
  does.

The driver asks a shed page again 2 ms after its first shed (`SHED_WAIT_MIN`), so a scan it drives holds its turn from
then on, as under #446. A scan shed once and gone holds nothing.

## Alternatives rejected

- **Forgetting a scan's waiting at the client's longest shed wait**, 250 ms, rather than the principal's 500 ms. It
  narrows the window, and only for asks spaced as the fixture's happened to be, about 270 ms apart because each waited
  on its floor first: asks 20 ms apart chain as before. It also breaks #446's invariant. A scan backing off at 250 ms
  would be forgotten between its asks and lose its seniority, and the scan that freed a place would take it back.
- **The same rule for principals.** That level was not regressed. A principal shed once and gone holds its share for
  at most 500 ms, and the principals it sheds meanwhile form no chain, since one principal's asks never lengthen
  another's wait. The user kept F148's rule and its rows as they are.
- **A turn only after several asks again.** One ask again is what the driver's first retry gives, 2 ms after the
  shed. Every ask more would delay a real scan's turn by one more backoff.
- **Counting only a full class's sheds as waiting**, not a turn's. A scan shed once by a full class and then gone
  would still hold its turn, and the chain would start again at every full shed.

## Invariants to uphold

- **A scan holds a turn only once it asked again since it was first shed.** Never give `admit`'s turn to a waiting
  scan whose `asked_again` is false.
- **Every shed of a scan goes through `FairShare::shed`**: the class's shed when full, and both of `admit`'s. A shed
  counted any other way never sees the scan's ask again, and a scan the driver reads would hold no turn: #446 again.
- **A scan's `since` is its first shed, never its ask again.** An ask again moves only its `last`.
- **`SHED_WAIT_MIN` stays short beside a page.** A scan's turn begins at its first ask again, so a shed scan's first
  retry at 2 ms is what keeps #446's turns as they were. Since [O220](../optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait) it is `SCAN_SHED_WAIT_LEAST`, which
  bounds a shard's place queue too: the queue holds as many pages as it drains in it.
- **`FAIR_SHARE_WAIT` stays past the client's longest shed wait**, a quarter second, and a round trip, as #446 has it.

## Still open

**Since [O198](../optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) (2026-12-10) nothing here holds.** A freed place goes only to a page waiting in the shard's queue, so no
scan holds a turn it is not there to take, and `asked_again` is gone with `admit`. A scan shed for a full queue is
remembered for `FAIR_SHARE_WAIT` only to rank its next page at the queue's door, and forgotten if it stops asking.
What follows was open until then.

- **A scan that asked again and then went away holds its turn** for up to 500 ms after its last shed, as under #446:
  for instance, a driven scan whose patience ran out while shed, or whose caller dropped it. Its principal's other
  scans give way to it until then. This forms no chain, since a scan they shed holds no turn until it asks again.
- **A client that asks each page under a new scan holds no seniority.** Its pages take a free place only while no
  scan of its principal that asked again is waiting, and a full class sheds them beside a scan whose page just ended.
  That is #446's invariant, *a client that mints a new one for each page gains nothing over its own principal's other
  scans*. Now its own earlier asks never hold it back either.
- **The principal level is unchanged.** A principal shed once that never asks again holds its share for 500 ms
  (F148's limitation).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| ~~`a_scan_shed_once_and_gone_holds_no_turn` (`shoal-core`'s `server::scan_shares`)~~ | ~~Twenty new scans are each shed once while a class of one is held, and the first new scan after the place frees gives way to them: `Err(Turn)`~~; gone with `admit` since O198, whose `a_scan_shed_for_a_full_queue_is_ranked_by_its_first_shed` forgets a scan that stopped asking |
| `a_principals_new_scans_are_never_held_by_its_scans_that_never_ask_again` (`shoal/tests/scans.rs`) | Ten one-page scans of a principal, each ask a new scan's, beside its driven scan on a class of one: the first is shed for its patience of 5 s, *gives its free place to another of an unauthenticated client's scans* |
| `one_principals_waits_never_take_every_waiting_place` (`shoal/tests/cluster_fixture.rs`) | Not broken by a revert: bob now asks again under one scan, which never gives way to itself. It is the row the regression was found by, and now asks as a client does |

#446's model rows (`turns()`, `a_scan_gives_way_to_another_of_its_principals_waiting_with_fewer` and
`a_scan_that_stops_asking_holds_no_place`) now have their waiting scans ask again while the class is full, as a scan
the driver reads does. With the turn rule turned off, `one_principals_scans_on_a_class_of_two_take_turns` still
starves `[501, 501, 0, 0, 0, 0]`. `scans_past_a_shards_places_are_served_in_turn` (`ordered_pages.rs`) passes in
49.26 s, as it did. Since [O198](../optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) those
model rows are the queue's, and `a_scan_shed_once_and_gone_holds_no_turn` went with `admit`.

## Related

- [Resolved #446](scans-served-in-turn.md), whose turns this holds to scans that ask again.
- [Resolved #405](scan-waits-shared.md), whose fixture row found it.
- [F148](../../features/scan-shares.md), the principal's share, unchanged.
- [M27's exit](../../future-work/scans/m27-exit.md#before-m27-is-delivered), whose items it was found among.
