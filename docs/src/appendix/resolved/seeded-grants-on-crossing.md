# 530. An activation grants the inventory's `scan` and `critical` only where they are owed

## Symptom

Found by M40's review (2026-12-27). `shoaladm upgrade --activate` granted the inventory's `critical` and `scan`
grants again on every activation, so a `critical` an operator had revoked on a live cluster came back at the next
activation of any wire.

## Cause

[Resolved #419](scan-regrant-on-activate.md) made `upgrade --activate` make the inventory's `scan` grants whole
whenever the scans' wire was active, *whether or not there was an activation to make*, so a bootstrap whose activation
or grants failed part way would be mended by it. [F173](../../features/latency-levels-on-the-wire.md) added
`critical` at wire 30 the same way. `grant_seeded_scans` granted every privilege the inventory's grants held out
below the active wire, and `upgrade` called it on every activation. Nothing told a grant owed from one already made
and since revoked.

## Evidence

**By reading the source.** The tree before the fix has no function an activation's grants could be asked of apart from
the cluster; the decision this fix makes is a unit test.

## The fix

**The cluster record keeps the wire the seeded grants were last made at, and an activation grants only what is gated
between it and the wire activated now.**

- `ClusterRecord::seeded_through`: a bootstrap sets it to 0 with `initialized`, and to the wire it activated once its
  grants are made; `upgrade --activate` sets it to the wire activated once its grants are made.
- `crossed_privileges(from, to)` is what is gated between two wires, `held_below(from)` without `held_below(to)`, and
  `grant_seeded_scans(shoal, from, to)` grants of it only what the inventory writes, and nothing when it is none.
- `grants_from(seeded_through, activated_before)` is where an activation judges from: the lower of the two, or the
  wire it found active in a record written before this fix. So a bootstrap that failed before its grants is owed all
  of them at the next activation, as #419 meant, and one whose grants were made is owed nothing until a wire past them.

## Alternatives rejected

- **Grant only on the activation that crosses a privilege's wire.** The first fix. A bootstrap whose activation
  succeeded and whose grants failed would never be granted, which #419 mended.
- **Remember what was revoked.** The cluster's grants are the record of that; what shoaladm needs is what it still owes.
- **Never grant on an activation.** A cluster bootstrapped below 18 needs its inventory's `scan` at its activation.

## Invariants to uphold

- **An activation grants only what was gated between the wire the seeded grants were last made at and the wire it
  activated**, and records the latter once they are made.
- **A bootstrap records the seeded grants owed from wire 0 before it makes them.**

## Still open

- A record written before this fix judges from the wire its activation found active, so a bootstrap of such a record
  whose grants failed is not mended by an activation that crosses nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `deploy::ops::tests::an_activation_grants_only_what_it_crosses` | an activation that crosses neither wire grants `scan` and `critical` again, or a bootstrap's unfinished grants are not owed |

## Related

- [Resolved #419](scan-regrant-on-activate.md), the activation that mends a bootstrap's grants, narrowed by this.
- [Resolved #404](seeded-scan-grants.md), the grants a bootstrap holds out.
- [F173](../../features/latency-levels-on-the-wire.md), the `critical` grant.
