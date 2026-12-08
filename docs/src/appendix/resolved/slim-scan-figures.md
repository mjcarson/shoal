# 428. A slim capture kept every member's scan figures for every second

## Symptom

`shoaladm bench slim` writes a capture again "small enough to commit" ([F94](../../features/bench-object-endpoints.md#slim-captures)),
yet an object A/B of eight arms of four runs slimmed to 8.9 MB a capture (F155's put A/B, 2026-11-17), where F100's of
fifteen arms had slimmed to 1.1 MB. 7.8 MB of each was every member's scan figures, in every second's sample of the
nodes, though nothing in an object A/B scans and no object report reads them. F155's slims were committed only after a
script took those figures out by hand.

## Cause

`slim` drops each run's per-second series of the driver (`series`) unless `--keep-series` names its arm, and keeps the
nodes' series (`server_series`) whole. Since [F123](../../features/walk-and-scan-counters.md) each sample of the nodes
carries each member's `ScanFigures` (`ServerSample::scans`), and since item 353 its scan steps by shard (`scan_shards`).
A member counts its walks from its start, and a driver's walk (the object store's drivers, an operator's walk) counts
its pages, steps and captures, so the figures are there in every sample of a member that walked anything, scan or
none. They are about 14.7 KB a sample on three members in F155's capture against about 1.6 KB for everything else in
it, and 15.8 KB a sample as today's build writes them.

## Evidence

**Established by reading a slim capture**, F155's, whose `server_series[].scans` were 7.8 MB of its 8.9 MB, and **then
reproduced**. `slim_drops_scan_figures_when_asked` was written first against the unfixed `slim`, asserting a slim of
three samples each holding a member's scan figures kept none of them:

```
---- bench::store::tests::slim_drops_scan_figures_when_asked stdout ----
thread 'bench::store::tests::slim_drops_scan_figures_when_asked' panicked at shoaladm/src/bench/store.rs:687:13:
{"titan": ScanFigures { driver: WalkClassFigures { pages: 1, shed_full: 0, refused: 0, ...
```

Re-slimmed by today's build, M23's committed `m23-drivers-after-r2.json` (758 samples of the nodes, three members) is
13,382,292 bytes, of which its members' scan figures are 12,005,197. With `--drop-scans` it is 1,371,208 bytes, and
every sample is the same apart from them. M23's `m23-r8-big.json` goes from 4,262,829 bytes to 615,283.

## The fix

`bench slim --drop-scans` clears `scans` and `scan_shards` from every sample of every arm's `server_series`. Both are
`skip_serializing_if = "BTreeMap::is_empty"`, so they leave the file. Nothing else in a sample changes, and `compare`
reads none of them, so a slim compares as the whole capture does. Without the flag a slim is what it was.

`shoal-spike/results/stores-lab.sh` passes it in both its fetches: `ab-fetch`, an object A/B's, and `fetch`, the store
comparison's legs. Its `ADM` is whatever `shoaladm` was built in the lab's worktree, so both refuse by name an `ADM`
built before the flag (`slim_drops_scans`), rather than have it refuse every capture and leave no slim.

## Alternatives rejected

- **Dropping the figures unless the arm's series are kept**, as the item's fix direction had it. The item said a scan's
  A/B is read from the captures themselves (`ab-report.py`), never from slims. That was wrong. `ab-report.py`,
  `m23-report.py`, `m27-exit-report.py` and `o191-report.py` read the members' scan figures from slims, and several of
  those slims are of arms no `--keep-series` names: m27-exit's `alone` and `fresh` captures, m23's and m26-exit's
  catch-all slims, and o191's `*-load`. They would have lost what their reports read on their next fetch. The store
  comparison's legs keep three arms' series for their charts, and those three would have kept every figure.
- **Dropping them by default, with a `--keep-scans`.** Every scan lab script that slims (m23, m26-exit, m27-exit, o191,
  x16, x18) would have had to pass it. x16 slims each side with that side's own build, and m23's drivers captures with
  their own loader, builds from before the flag that would refuse it.
- **Keeping only a sample's totals of them.** The scan reports read them a second at a time: `ab-report.py big` counts
  each member's dry seconds from its node's 2 s series.

## Invariants to uphold

- **A slim drops the members' scan figures only when asked.** The scan labs' reports read them from slims.
- **No scan lab script's fetch passes `--drop-scans`**, and an object one's does.
- `compare` reads nothing from `server_series`, so dropping any of it changes no compared number
  (`slim_drops_scan_figures_when_asked` compares both).

## Still open

Nothing. F155's committed slims had the figures taken out by hand, and no other object slim in `../shoal-benchmarks`
(`stores/` and `stores-ab/`) carries any.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `slim_drops_scan_figures_when_asked` (`shoaladm/src/bench/store.rs`) | A slim asked keeps a sample's scan figures or scan steps by shard, drops anything else of the sample, or compares differently; or a slim not asked drops them |
| `slim_keeps_every_compared_number` (`shoaladm/src/bench/store.rs`) | Unchanged but for the flag's argument: a slim keeps a series it was told to drop, or `compare` reads another number |

## Related

- [F94](../../features/bench-object-endpoints.md#slim-captures), which slims a capture.
- [F123](../../features/walk-and-scan-counters.md), which put each member's walk and scan figures in the nodes' series.
- [F155's performance](../../features/listing-fields-apart.md#performance), whose slims were taken out by hand and found
  this.
