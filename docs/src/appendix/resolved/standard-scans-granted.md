# 537. Standard on a whole scan, a listing or an aggregate takes the `standard` grant

## Symptom

Found by M40's security review (2026-12-27).

- **A principal holding `scan` could name Standard on a whole scan, an aggregate or a bucket's listing with no further
  grant.** Each one's default is Bulk, so naming Standard asked for more than its kind's default.
- **Such a page escaped every Bulk limit.** It took Standard's places and fair share apart from Bulk's
  ([F178](../../features/latency-levels-places-and-budget.md)). It never waited at a device's gate, nor at F119's
  ceiling on a disk. It streamed its answers past F147's link share and drew from the scan budget ahead of queued Bulk
  draws.
- **It shut Bulk's gate for everyone else.** As Standard I/O it kept every device's Bulk gate shut, so another
  tenant's Bulk scans and the object store's rebuilds read at their floor.
- **Before M40 every scan was held to those limits.** M40 opened the gap, and
  [Q63](../../future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25) chose it on purpose:
  *a client may always ask for less*, which is false where the default is Bulk.

## Cause

- **`Privileges::admits` (`shoal-proto/src/shared/grants.rs`) asked a grant of Critical alone.** It took the level a
  request named and nothing else, so it could not tell Standard on a bundle, which asks for nothing more, from
  Standard on a whole scan, which asks for more than its default.
- **The scan pages' judges (`judge_scan` and `judge_listing`, `shoal-core/src/server/shard/scan.rs`) asked only
  that.** Their refusal text even said *at critical* whatever was asked.
- **No privilege could grant Standard on these kinds.** `Privileges` had four bits, and nothing an operator could
  grant or withhold named this level.

## Evidence

**Reproduced by a test before the fix**, at `aac49c5a`. The first half of `a_standard_scan_needs_its_grant` asks
for a whole scan at Standard as `owner`, who holds `all` and nothing more on `Film`:

```text
running 1 test
test a_standard_scan_needs_its_grant ... FAILED
thread 'a_standard_scan_needs_its_grant' (1720839) panicked at shoal/tests/scans.rs:2177:18:
a scan at standard was not refused: Some(Ok(9))
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 34 filtered out; finished in 0.45s
```

The node handed out film 9 from its first page at Standard, where the test expected `Unauthorized`.

## The fix

Built as [Q67](../../future-work/scans/contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29)
settled it with the user on 2026-12-29: **a level above a kind's default takes that level's grant.**

- **`Privileges::STANDARD`, a fifth bit, granted by name alone.** `all`, `read`, `write` and `scan` never imply it
  and `ALL` never holds it. It is parsed as `standard`, written beside `all` and before `critical`
  (`[all, standard, critical]`), and named in every refusal of an unknown privilege. On a table it covers the
  table's whole scans and aggregates. On a bucket it covers the bucket's listing.
- **`Privileges::needed_for(kind, latency)` says what a level asks of a kind**, as the privileges any one of which
  admits it:
  - a level at or below its kind's default asks nothing: Bulk on anything, no level at all, and Standard on a bundle,
    an object operation or an ordered scan;
  - Critical asks `critical` on every kind, as Q63 settled;
  - Standard on a whole scan, a listing or an aggregate asks `standard` or `critical`, since a principal that may
    ask ahead of every request may ask for less than that.
- **`Privileges::admits(kind, latency)` takes the request's kind** (`RequestKind`) and holds any one of what
  `needed_for` names. Every judge passes its own kind: `judge_scan` passes the page's (`ScanPage::request_kind`,
  Scan or Aggregate), `judge_listing` passes Listing, `judge_ordered` passes Ordered, a bundle's check passes Queries
  and an object operation's passes Object.
- **A page without it is refused `Unauthorized` by name, never lowered**: *owner may not scan Film at standard: it
  holds all on it*, or *… may not list bucket Posters at standard …*. Every judge's refusal now names the level asked.
- **An ungranted page waits as Bulk until it is refused.** `ServerMsg::placement`'s judge takes the level asked
  (`impl FnOnce(LatencyLevel) -> bool`), and the shard's `admits_level` (once `admits_critical`) judges Standard on
  a scan's page by the table it reads or the bucket it lists (`scan::page_holds`). A page it does not admit waits a
  level down, as a Critical one not admitted waits as Standard ([Resolved #538](critical-judged-by-table.md)), so an
  ungranted page is never taken ahead of Bulk work. A connection's relay admits none, so its fences wait behind Bulk.
- **Wire 31, `STANDARD_GRANT_WIRE_VERSION`, gates committing it**, one more row in `Privileges::GATED`.
  `PROTOCOL_VERSION` ~~is~~ went to 31, and to 39 on FileSystemSupport, where ShoalCtlImprovements' gates came after it
  ([rolling compatibility](../../features/rolling-compatibility.md#clusters-activated-before-the-branches-met)), and no frame moved. Below 31 a grant or a revoke naming `standard` is refused whole at the
  proposer (`Privileges::committed_at`, [Resolved #540](grants-refused-below-their-wire.md)), a bootstrap holds it out
  of its seed, and `shoaladm` grants the inventory's again once an activation crosses 31
  ([Resolved #530](seeded-grants-on-crossing.md)). A standalone node grants it from its file at its start.
- **Every replica's apply now refuses whatever `Privileges::GATED` holds out.** It had judged `scan` and `critical`
  by name, each in a block of its own, so the first build of this fix applied a grant of `standard` at wire 30:
  `a_standard_grant_is_refused_at_apply_below_its_wire_version` failed with *a grant of standard applied below the
  standard grant's wire version: Applied*. The proposer would have refused it first, but the apply is what every
  replica judges from committed state. `change_grants` keeps its two blocks and then refuses any privilege
  `held_below` the activated wire with `GrantError::NotYetGrantable`'s text, so a privilege gated later cannot be
  missed there.
- **`shoaladm` and `shoalctl` learn the name** through `Privileges::parse`. The `grant` and `revoke` commands'
  usage text lists every privilege, and the bench's `--levels` says what Standard on a scan arm needs. A bench run
  as one of the inventory's users (`SHOAL_USER`) that names Standard on a scan arm or event needs `standard` in that
  user's grant; as the admin, the default, it needs nothing.
- **A test reads a standalone node's figures by level**: `ReadVerb::Levels`, a shard's `LevelsFigures`.

An admin, and any connection to a node that asks no authentication, is held to nothing, as for Critical.

**No lab A/B was taken.** No frame or fingerprint moved. A page's judge does one more mask and comparison, and a
Standard page from a principal who is not an admin borrows the shard's grants once as its shard drains it, as a
Critical page already did. Both are per page, never per row.

## Alternatives rejected

Q67's record weighed these with the user (2026-12-29):

- **Standard scans held to a share of their own.** That is a fourth class inside Standard with keys of its own, still
  counted as Standard I/O at a device's gate, so it would still shut Bulk's.
- **Standard refused outright on these kinds.** No client could then run an aggregate for an interactive view ahead
  of Bulk work.
- **`critical` asked for Standard on them.** One grant would then hand out Critical gets along with Standard scans.
- **Q63 standing.** That leaves item 537 as designed.

Built here, not taken:

- **Waiting an ungranted Standard page at Standard until it is refused**, as before. It is refused either way, but at
  Standard it was taken ahead of every Bulk message queued before it.

## Invariants to uphold

- **A level above its kind's default takes that level's grant, and one at or below it none.** `Privileges::needed_for`
  is the one rule, read by every judge and by the inbox. A new request kind whose default is Bulk needs `standard` to
  be named at Standard. One whose default is Standard does not.
- **`critical` admits Standard wherever `standard` would.**
- **`all` never holds `standard`**, nor `critical`.
- **Refused, never lowered.** A page naming a level past its grant is refused by name. It only waits a level down in
  the inbox until it is.
- **`Privileges::GATED` is the one table of gated privileges**, read by the proposer, every replica's apply, a
  bootstrap's seed and `shoaladm`'s grants after an activation.

## Still open

- **Some Standard reads still keep a device's Bulk gate shut**, by Q67's design and recorded there. An ordered scan
  is Standard by its kind and takes no grant, a declared order's table read whole included. Gets at Standard keep a
  device's gate shut as any Standard I/O does. The grant closes what M40 opened, not every way to keep Bulk's gate shut.
- **Wire 31 means another feature on ShoalCtlImprovements** (`PARTITIONS_WIRE_VERSION`). The two branches already
  disagree from 29 up, and reef's `base-merge` reconciles them. Its details name ScanSupport's 31 as `standard`.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_standard_scan_needs_its_grant` (`shoal/tests/scans.rs`) | A principal holding `all` scans or aggregates at Standard, the refusal does not name `standard`, an unnamed or Bulk scan is refused, or a principal granted `standard` (or `critical`) is refused at Standard or not served there beside a Bulk scan |
| `a_standard_listing_needs_its_grant` (`shoal/tests/listings.rs`) | A principal holding `all` on a bucket lists it at Standard, through the builder's level or the handle's, or its objects at Standard are refused |
| `an_ungranted_standard_scan_page_waits_at_bulk` (`shoal/tests/levels.rs`) | A whole scan's, an aggregate's or a listing's page at Standard waits as Standard without asking its grant, or an ordered page or an unnamed one asks it |
| `a_level_above_its_kinds_default_takes_its_grant` (`shoal-proto`'s `shared::grants`) | A level at or below its kind's default asks a grant, or Standard above a Bulk default is admitted by `all` or refused to `standard` or `critical` |
| `all_never_includes_standard` (`shoal-proto`'s `shared::grants`) | `all` or another privilege holds `standard`, or it is not parsed, written and read back by its name |
| `each_privilege_is_held_out_until_its_wire_version` (`shoal-proto`'s `shared::grants`) | `standard` is not held out below 31 |
| `a_standard_grant_is_refused_at_apply_below_its_wire_version` (`shoal-core`'s `server::control::types`) | A replica applies a grant naming `standard` below wire 31, or `all` beside `critical` is refused there |
| `standard_is_grantable_only_after_activation` (`shoal/tests/cluster_fixture.rs`) | A cluster commits `standard` below wire 31, a revoke naming it there commits the rest, or a grant is not committed as asked after |
| `an_activation_grants_only_what_it_crosses` (`shoaladm`'s `deploy::ops`) | An activation across 31 does not grant the inventory's `standard` |
| `a_critical_scan_needs_its_grant`, `a_critical_object_or_listing_needs_its_grant` | Rewritten: a principal holding `all` no longer scans or lists at Standard, and still gets and puts objects there |
| `bulk_pages_waiting_on_floors_never_shed_a_standard_page` (`cluster_fixture.rs`) | Rewritten: its principal is granted `standard` for its Standard page beside the Bulk ones. The fix's workspace run found that page refused (*alice may not scan Note at standard: it holds read, scan on it*) |

## Related

- [Q67](../../future-work/scans/contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29), the
  decision this builds, and [Q63](../../future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25),
  the levels and their defaults.
- [F173](../../features/latency-levels-on-the-wire.md), a request's level and the `critical` grant.
- [F178](../../features/latency-levels-places-and-budget.md), [F175](../../features/latency-levels-at-a-device.md) and
  [F177](../../features/latency-levels-at-a-link.md), the limits a Standard scan escaped.
- [Resolved #538](critical-judged-by-table.md), Critical judged by what a message names.
- [Resolved #540](grants-refused-below-their-wire.md), a grant naming a held-out privilege refused whole.
- [F77](../../features/authorization.md), grants as committed cluster policy.
