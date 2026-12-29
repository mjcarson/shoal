# 540. A grant naming a privilege its wire holds out is refused, never lowered

## Symptom

Found by M40's review (2026-12-27).

- **Below wire 30, a grant of `[read, critical]` committed `read`** and answered `Applied`. Nothing logged or replied
  that `critical` was held out.
- **No later activation granted it.** `shoaladm upgrade --activate` grants only the inventory's grants
  ([Resolved #530](seeded-grants-on-crossing.md)), so an ad hoc `critical` granted in the window was never committed,
  and nothing told the operator.
- **A revoke did the same.** A revoke of `[read, critical]` revoked `read` alone and answered `Applied`.
- **`scan` below wire 18 had done the same since [F151](../../features/scan-wire-version.md).** A grant of
  `[read, scan]` committed `read`. F151's page said the operator "is told what it held out", which was never so.

## Cause

- **The proposer held the privileges out and proposed the rest.** The `AdminKind::Grant | Revoke` arm of the control
  thread (`shoal-core/src/server/control/plane.rs`) took every privilege `Privileges::held_below` the activated wire
  out of what was asked (`asked.without(held)`). It refused only a grant left with nothing, and proposed whatever
  remained.
- **The answer carried nothing of it.** A committed command's answer is `Applied`, which has no room for what the
  proposer took out.
- **The apply never saw it.** Every replica's apply (`change_grants`, `control/types.rs`) refuses a grant naming
  either privilege below its wire, but the proposer never sent one. It was the only place that lowered a grant.

## Evidence

**Reproduced by tests before the fix**: `36721c6b`, with the two fixture rows rewritten as below and
`Privileges::committed_at` added but not yet called by the proposer.

```text
test scan_is_grantable_only_after_activation ... FAILED
test critical_is_grantable_only_after_activation ... FAILED
thread 'scan_is_grantable_only_after_activation' (1417076) panicked at shoal/tests/cluster_fixture.rs:5917:46:
scan was granted below its wire version: Applied { version: 4 }
thread 'critical_is_grantable_only_after_activation' (1417075) panicked at shoal/tests/cluster_fixture.rs:5986:46:
critical was granted below its wire version: Applied { version: 5 }
test result: FAILED. 0 passed; 2 failed; 0 ignored; 0 measured; 348 filtered out; finished in 0.65s
```

- **`scan`, below 18.** The first grant the row asks, `[read, scan]` on `Note`, was answered `Applied`.
- **`critical`, at 29.** The first grant the row asks, `[all, critical]` on `Row`, was answered `Applied`.

Both rows pass since the fix, as does `a_bootstraps_seeded_grants_hold_no_scan_before_activation`, the seed's row.

## The fix

- **`Privileges::committed_at(activated)`** (`shoal-proto/src/shared/grants.rs`) says what a grant or a revoke
  commits on a cluster that has activated a wire version:
  - `all` below the scans' version drops its `scan`, as it always has: `all` meant reading and writing before
    scans, and its `scan` comes from `all` and is not named;
  - anything else named that the wire holds out refuses the whole grant, with
    `GrantError::NotYetGrantable { held, activated }`;
  - otherwise the grant is committed as asked.
- **The refusal names what waits and on what.** Its text names each privilege held out, the wire version it waits on,
  the version activated, and that nothing was committed. For example: *nothing was committed: critical is granted
  only once wire version 30 is activated, and this cluster has activated 29*.
- **`Privileges::GATED` is the one table of gated privileges** and their versions: `scan` at
  `SCAN_WIRE_VERSION` and `critical` at `LEVELS_WIRE_VERSION`. `held_below` walks it in a const loop, and
  the refusal's text reads it, so a third gated privilege is one row.
- **The proposer refuses `WireVersion` with that text** and proposes nothing. A grant of `critical` or `scan`
  alone is refused as before, in the new words.
- **The apply's checks are unchanged.** They already refuse whatever the proposer now refuses.

This reverses [F151](../../features/scan-wire-version.md)'s design choice *Held out, not refused, below the version*,
decided with the user (2026-12-29). It brings grants in line with [Q63](../../future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25)'s
*refused, never lowered*, which already held for requests.

## Alternatives rejected

Both were weighed with the user (2026-12-29).

- **Naming what was held out in the reply.** `Applied` carries no text, so every client and `shoalctl` would have to
  read a new outcome or field. A script that checks for `Applied` would still commit half a grant without noticing.
- **Refusing `critical` only, leaving `scan` held out.** That keeps two rules for one situation, and `scan` below 18
  has the same silence.

A third was not taken:

- **Refusing `all` below 18.** `all` was committed as reading and writing before scans existed, and its `scan` is
  not named. Refusing it would break every inventory and script that grants `all` to a cluster not yet on 18.

## Invariants to uphold

- **The proposer passes nothing the apply refuses.** Both judge a gated privilege by the activated wire alone, and a
  change to one is a change to the other.
- **`Privileges::GATED` is the one table** of gated privileges. `held_below`, `committed_at` and the refusal's text
  all read it.
- **Refused, never lowered.** A grant or a revoke naming a privilege its wire holds out commits nothing.

## Still open

- **A bootstrap's seed keeps its warned hold-out** (`seeded_grants`, [Resolved #404](seeded-scan-grants.md)). A node's
  `auth` section naming `critical` or `scan` below its wire has the rest committed and each grant changed warned of
  by name, and `shoaladm` grants what it held out once it has activated the wire
  ([Resolved #530](seeded-grants-on-crossing.md)). This fix leaves it out of scope.
- **`[read, write, scan]` below 18 is committed as reading and writing.** It is `all`'s bit pattern, and
  `Privileges` keeps no record of whether `all` or the three names were written, so it is not refused for naming
  `scan`.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_grant_naming_a_privilege_its_wire_holds_out_is_refused_whole` (`shoal-proto`'s `shared::grants`) | A grant naming `critical` below 30 or `scan` below 18 is lowered rather than refused, a refusal names a privilege that was not held out, or `all` below 18 is refused rather than committed as reading and writing |
| `critical_is_grantable_only_after_activation` (`cluster_fixture.rs`) | A grant naming `critical` beside `all` or `read` below wire 30 commits the rest, or a revoke naming it revokes the rest |
| `scan_is_grantable_only_after_activation` (`cluster_fixture.rs`) | A grant of `read` and `scan` below wire 18 commits `read`, or `all` there is refused |

## Related

- [F151](../../features/scan-wire-version.md), the scans' wire version, whose design choice this reverses.
- [F173](../../features/latency-levels-on-the-wire.md), the `critical` grant and its wire.
- [Resolved #404](seeded-scan-grants.md), the seeded grants' hold-out, which stays.
- [Resolved #530](seeded-grants-on-crossing.md), what an activation grants again.
- [F77](../../features/authorization.md), grants as committed cluster policy.
