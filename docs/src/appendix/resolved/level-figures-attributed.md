# 528, 529. A level's figures count only what a request's level placed

## Symptom

Found by M40's review (2026-12-27), reading what [F180](../../features/bench-latency-levels.md)'s figures by level
count.

- **528.** Standard's `held` and `forced` counted every internal message: a scan's steps (`Scan`, `ScanServed`,
  `Walk`, `EncodeStep`) and every other message no request names, which wait beside Standard's requests. A node
  serving scans alone reported Standard requests held and forced.
- **529.** A Critical bundle refused for want of its grant was counted and timed as a Critical answer: three refused
  bundles read as three Critical answers.

## Cause

- **528.** Everything `ServerMsg::placement` did not name was `Placement::At(Standard)`, and the inbox counted every
  message it took at its level.
- **529.** `handle_client` metered a bundle at the level it named before `authorize` refused it. The inbox had placed
  it at Standard, since its connection's principal may not name Critical, but the meter read the bundle's own flag.

## Evidence

**Reproduced on the engine before the fix** (`ae94661a`, with the rows below copied in):

```text
thread '...inbox::tests::only_a_requests_message_is_counted_at_its_level' panicked at shard/inbox.rs:648:9:
assertion `left == right` failed: [0, 3, 0]
  left: 3
 right: 1
thread 'a_critical_request_without_its_grant_is_refused' panicked at shoal/tests/authorization.rs:273:5:
assertion `left == right` failed: a refused Critical request was counted as a Critical answer
  left: 3
 right: 0
```

The inbox row was first written with `Placement::At` for the internal message, as the tree before had it.

## The fix

- **528.** `Placement::Beside(level)` waits in a level's queue and is counted at none; the default arm is
  `Beside(Standard)`. A held message carries whether a request's level placed it, and `pop` counts only those. A fence
  is counted at none too.
- **529.** A bundle naming Critical from a connection whose principal may not name it is metered at Standard, the level
  the inbox placed it at. Since [Resolved #538](critical-judged-by-table.md) both judge it by the tables it names.

## Alternatives rejected

- **A level's figures subtract the internal messages after.** Nothing counts them apart to subtract.
- **Meter after `authorize`.** A refused bundle is still an answer at its level; only Critical's figure was wrong, and
  the inbox's judgment is the one the bundle waited by.

## Invariants to uphold

- **Only a message a request's level placed is counted at that level.**
- **A bundle is metered at the level ~~its connection may name~~ the inbox judges it at**: since
  [Resolved #538](critical-judged-by-table.md), Critical only where every table it names holds `critical` for its
  principal.

## Still open

- Nothing known.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `inbox::tests::only_a_requests_message_is_counted_at_its_level` | a scan's internal step and a fence are counted at Standard |
| `authorization::a_critical_request_without_its_grant_is_refused` | the three refused Critical bundles are counted as Critical answers |

## Related

- [F174](../../features/latency-levels-in-the-shard.md), the inbox's placements.
- [F180](../../features/bench-latency-levels.md), the figures by level.
