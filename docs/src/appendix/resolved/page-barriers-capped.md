# 418. One scan page could ask 255 barriers at once

## Symptom

A `Quorum` page names at most 255 groups, and each that it names no floor for takes the group's barrier, every one at
once ([F152](../../features/cluster-scan-pages.md)): on a follower each is a hop to its leader and a heartbeat round there.
One small frame over every tablet of a shard of many groups asked 255 rounds of their leaders, again and again.

## Cause

`Shard::page_copies` (`shoal-core/src/server/shard/scan.rs`) bounded a page's groups by what an answer carries and its
barriers by nothing more.

## Evidence

Found by M25's security review of the node half (2026-11-15), **established by reading the source**. Not reproduced: a
page of more than 64 groups needs a shard hosting that many groups of one table.

## The fix

**A page takes at most `MAX_PAGE_BARRIERS` (64) barriers**, as many as a client's driver asks tablets of a page; a group
past them is refused for now, `Unavailable`, and asked again.

## Alternatives rejected

- **One barrier a group shared by the pages waiting on it at once.** It would need a wait the pages share across their
  tasks; the cap bounds a frame's cost with none.

## Invariants to uphold

- **No page asks more barriers than a client's own page would.**

## Still open

Nothing.

## Tests

None of its own: no fixture cluster hosts 64 groups of a table on a shard. F152's barrier rows run the path.

## Related

- [Resolved #417](floor-wait-held-to-what-is-heard.md), found by the same review.
