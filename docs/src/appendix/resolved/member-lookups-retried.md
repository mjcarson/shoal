# 416. A member whose address failed to resolve once was routed through the endpoints until its address changed

## Symptom

A client that routes by topology ([F74](../../features/client-routing.md)) opens a pool to each member the first time a
run is sent there. If the lookup of the member's advertised name failed that once (a resolver that blinked, a name not
yet in DNS while the member joined), the member stayed cut off until the topology pushed a new address for it or dropped
it:

- every run bound for it went through the client's endpoints and was forwarded, a hop each;
- since [F153](../../features/cluster-scan-driver.md), every scan page to it was refused `Unavailable`, so its tablets
  were read from other copies, and a scan ended at its patience on a tablet it held the only copy of.

A lookup that never answered was worse: every send to that member waited on it, with no bound of the client's own.

## Cause

`Router::pools` (`shoal-client/src/client/routing.rs`) built a node's pools once, in a `tokio::sync::OnceCell<Option<NodePools>>`.
`Router::build` answered `None` when `tokio::net::lookup_host` failed, or when its answer was an address no client could
dial, and the cell kept that `None` for the life of the node's entry. An entry is made again only when the member's
advertised address changes or a newer table no longer names it. `build`'s lookup had no timeout, and every caller of
`pools` for that node waited on the first one's build.

**The client's homes had the same cache.** `Router::homes` matches a member that advertises a name to the client's own
endpoints once a background resolution has resolved it, so a read at `One` keeps going where the client was pointed. That
resolution ran once a route table version. A member whose lookup failed in it was judged not to be a home, final for the
version. Its lookups had no timeout either, and one that never answered left `pending` set, so no later version was
resolved at all.

## Evidence

**Reproduced** on the unfixed tree (`1834041a`). The only change was a seam that sends every lookup through `Lookups`,
whose test-only `arm` makes the next lookup of an address fail or hang. Three of the new tests then fail:

```text
running 12 tests
...
test client::routing::tests::a_failed_build_is_tried_again_after_its_backoff ... FAILED
test client::routing::tests::a_lookup_that_never_answers_is_given_up ... FAILED
test client::routing::tests::a_home_whose_name_failed_is_resolved_again ... FAILED

---- client::routing::tests::a_failed_build_is_tried_again_after_its_backoff stdout ----
thread '...' panicked at shoal-client/src/client/routing.rs:1529:9:
a member whose lookup failed once was not built again after its backoff

---- client::routing::tests::a_lookup_that_never_answers_is_given_up stdout ----
thread '...' panicked at shoal-client/src/client/routing.rs:1550:9:
a lookup that never answered held its send for 5.001728566s

---- client::routing::tests::a_home_whose_name_failed_is_resolved_again stdout ----
thread '...' panicked at shoal-client/src/client/routing.rs:1596:13:
a member whose name failed to resolve once was never matched to the endpoints

test result: FAILED. 9 passed; 3 failed; 0 ignored; 0 measured; 70 filtered out; finished in 6.14s
```

The second test's five seconds are its own outer timeout: the build would have waited for good. M25's security review
of the client half found the item (2026-11-15) and filed it as established by reading the source. The homes' half was
found while fixing it.

## The fix

**A failed build is kept only for a backoff.**

- `NodeEntry::pools` is a `OnceCell<NodePools>`, beside a `retry: Mutex<Backoff>`.
- `pools` calls `get_or_try_init`:
  - its init gives up at once while the backoff runs;
  - a failed `build` records the failure in `retry` before the init returns, so the waiters behind it, each handed
    the init in turn, give up at once too and never ask the resolver one after another.
- A success is kept for good, as before.
- `Backoff` waits `REBUILD_AFTER` (1 s) after the first failure, doubling each time to `REBUILD_AFTER_MOST` (30 s).
- `build` returns why it failed, and `pools` logs it once a failure at `WARN` with the wait until the next try.
- A new address still makes a fresh entry, its backoff with it.

**Every lookup is bounded.** `Lookups::first` gives a lookup up at the node pool's `connection_timeout`, which is
already the bound on a send's wait for a node's connection (`PoolConfig::per_node`'s second by default), and reports it
as an address that "did not resolve within" it. The resolver's own thread may finish the lookup unheard.

**The homes' resolution is run again.** It records a failure on a `Backoff` of its own in `Resolved` when any member's
lookup failed, and clears it when none did. `homes` counts a name that failed for the version as not yet known, so the
homes are not final. A new resolution starts when the version moved or the backoff has passed. Each failure is logged
at `DEBUG`.

During a backoff a member is exactly where it was before the fix: its runs go through the endpoints, and a scan's page to
it is refused `Unavailable` and read from another copy. The difference is that the backoff ends.

## Alternatives rejected

- **Build in the background and answer `None` meanwhile**: a send would never wait on a resolver, but a member's first
  run would always hop through the endpoints, and a scan's first page to each member would be refused. A bounded wait
  costs the first send at most the checkout bound it already accepts.
- **A fixed backoff**: a name that no longer resolves would cost a lookup and a warning every second or two for as long
  as the member is named. Doubling to thirty seconds costs twice a minute.
- **A lookup bound of its own** (a constant or a setting): the lookup is part of getting a node's first connection, and
  the pool's `connection_timeout` is the bound a caller already chose for that.
- **Marking the member suspect on a failed build**, so the planner routes around it rather than through the endpoints:
  a change of what a failure does, not of how long it lasts, and the endpoints forward what they are sent.

## Invariants to uphold

- **A failed build is never kept in the `OnceCell`.** Only `Ok` initializes it.
- **The backoff is recorded inside the init, before it returns `Err`.** `tokio`'s `OnceCell` hands a failed init to the
  next waiter, so a failure recorded after it would let every queued send ask the resolver in turn.
- **Every lookup a router makes goes through `Lookups::first`**, which is bounded.
- **A name that failed to resolve leaves the homes not final** for the version, so the retried resolution is read.

## Still open

- **The endpoints' own lookups are not bounded by the client**: `resolve_endpoints` (`builder.rs`) and `Shoal::resolve`
  (`client.rs`). They run once, while a client is built. A failure there is returned to the caller rather than cached, and
  a caller bounds the build with its own timeout. Not filed.
- **A member is not marked suspect while its build waits out a backoff** (see *Alternatives rejected*).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal-client` `routing::tests::a_failed_build_is_tried_again_after_its_backoff` | A member whose first lookup failed answers `None` for good, past its backoff; or, without the backoff, each send asks the resolver again |
| `shoal-client` `routing::tests::a_lookup_that_never_answers_is_given_up` | A lookup that never answers holds the send past its five seconds |
| `shoal-client` `routing::tests::a_home_whose_name_failed_is_resolved_again` | A member advertising a name that failed once is never matched to the client's endpoint for the version |
| `shoal-client` `routing::tests::a_failing_builds_wait_doubles_to_its_cap` | The wait does not start at a second, double to thirty seconds and start again once cleared |

## Related

- [F74](../../features/client-routing.md), client routing, whose node pools and homes these are.
- [F153](../../features/cluster-scan-driver.md), the cluster scan's driver, which refuses a page to a member no
  connection could be had to.
- [Resolved #414, #415](cluster-scan-held-to-its-cluster.md) and [#417 to #420](floor-wait-held-to-what-is-heard.md),
  the rest of M25's security review.
