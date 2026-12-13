# 477. A scan at `One` read nothing from a copy its row never waited for

## Symptom

`a_scan_at_one_never_shows_an_uncommitted_write` (`shoal/tests/cluster_fixture.rs`) checks
[F153](../../features/cluster-scan-driver.md)'s promise that a scan at `One` never hands out a write its group has
not committed. It writes a note through node zero, which leads the note's group, and waits until a read through
node two finds it. It then cuts node zero's appends to both other nodes, writes the note again, and scans the note's
tablet at `One` three ways: from followers, from leaders and from any copy (`Prefer::Voters`). It expects every scan
to read the first text.

Under the workspace's load it failed four times, each a scan that read no note at all, and each passing alone after:

- **O172's workspace run** (2026-11-30): *a scan from Voters read []*.
- **I432s**, the whole fixture on btrfs with europa's tmdb node running (2026-12-06): *a scan from Followers read []*.
- **O191's workspace run** (2026-12-06): the same.
- **I460's workspace run** (2026-12-10): the same.

```text
assertion `left == right` failed: a scan from Voters read []: ScanStats { pages: 1, rows: 0, bytes: 0, rows_read: 0,
asked_again: 0, hosted_elsewhere: 0, cut: 0, dropped: 0, refused: 0, streams: 6, longest_frame: 0 }
  left: []
 right: ["committed"]
```

## Cause

**The row's expectation was wrong; the scan was right.** The row waited for the first note on one copy and then read
whichever copy its scan was dealt to.

- **The first write commits on two of three.** Node zero and node two make a quorum, so the write is answered
  before node one holds it, or before node one learns it is committed.
- **The row waited on node two alone.** Under load node one could still be behind when node zero's appends were
  cut. Only the leader replicates, so after the cut nothing reached node one.
- **A scan deals its tablet to a copy its own id draws.** `ClusterState::new` deals each tablet through
  `scan_lanes::deal`, which breaks ties between copies by a mix of the scan's seed, the tablet and the member
  (`shoal-client/src/client/scans/cluster.rs`). The seed comes from the scan's random id. So a scan from followers
  went to node one half the time, and a scan from any copy a third of the time. The failures fit this: three from
  followers, one from any copy.
- **`One` allows that answer.** A page at `One` takes no barrier, and the scan's client held no session token from
  the write, which another client made. A page served by node one's copy read the partition as that copy held it,
  with no note.

Nothing in the scan's dealing was at fault: a page at `One` is a voter copy's committed, applied state
([P22](../../future-work/scans/contract.md)), and node one's copy had not applied the note.

**The row's last scan had the same flaw.** After the links heal, the row writes "healed", waits for it through node
two alone, and scans at the table's policy. That is `One`, the cluster's default read consistency. Node one, still
catching up on the cut write and "healed", could serve that scan with the cut write alone. No workspace run met it,
but the fixed row met it alone (below).

## Evidence

**Reproduced by holding node one behind.** The row was first changed in three ways, still waiting on node two alone:

- node zero's data link to node one lagged by 400 ms over the first write
  (`cluster.data_link(0, 1).lag(..)`);
- its scans repeated until node one's copy had served one;
- each failure names the node that served every page, and the group's boundary it read at (`PageFacts::node`,
  `PageFacts::groups`).

Run alone at `88d66700` with that change, it failed three runs of three, in 1.38 to 1.75 s, each the same way:

```text
thread 'a_scan_at_one_never_shows_an_uncommitted_write' (237040) panicked at shoal/tests/cluster_fixture.rs:34207:13:
assertion `left == right` failed: a scan from Followers served by [(Some("37596a07-a61c-48fd-8f10-93ef616efcec"),
[(6633844645363895518, 1)])] (node one is 37596a07-a61c-48fd-8f10-93ef616efcec) read []: ScanStats { pages: 1,
rows: 0, bytes: 0, rows_read: 0, asked_again: 0, hosted_elsewhere: 0, cut: 0, dropped: 0, refused: 0, streams: 3,
longest_frame: 0 }
  left: []
 right: ["committed"]
```

This is the workspace's failure exactly: one page, no rows, three streams for a scan from followers. The page was
served by node one's copy, which read the note's group at boundary 1, before any note.

**The last scan, established the same way.** With every copy waited for before the cut, the row failed two runs in
thirteen at its last assertion, *read ["uncommitted"]* where it expected *["healed"]*. Its scan was given the same
naming, and each copy's read at `One` right after:

```text
the scan after the heal served by [(Some("d470046c-75e2-4b83-a20d-5c5b386f2c16"), [(2604885739000044924, 3)])]
(node one is d470046c-75e2-4b83-a20d-5c5b386f2c16) read ["uncommitted"]: ScanStats { pages: 1, rows: 1, bytes: 96,
rows_read: 1, asked_again: 0, hosted_elsewhere: 0, cut: 0, dropped: 0, refused: 0, streams: 3, longest_frame: 96 };
the cut write came to Ok(()), and each copy reads [Ok(Some("healed")), Ok(Some("healed")), Ok(Some("healed"))]
```

- **The cut write committed before "healed" was written.** It was answered `Ok(())` once the links healed, and the
  row awaits that answer before it writes "healed".
- **Node one's copy served the scan,** at boundary 3, two past the first scans' 1.
- **A moment later every copy read "healed".** So node one had applied the cut write and not yet "healed": a copy
  behind, not a write handed out out of order.

## The fix

**The row waits for each write on every copy before it reads one it may be dealt.** Only the row changed; the engine
did not.

- **`wait_note_on_every_copy`**, a new helper, reads the note at `One` through a client pinned to each node, so each
  node's own copy answers. It waits until each reads the text (`wait_note_with`, `wait_note` with `SendOptions`).
  `barrier_read_observes_prior_quorum_write` relies on the same: a pinned `One` read is the node's copy.
- **Before the cut** the row waits on every copy for "committed", in place of node two alone.
- **After the heal** it waits on every copy for "healed" before its last scan.
- **Node one is held behind on purpose.** Node zero's link to node one lags 400 ms over the first write, so node one
  is the copy waited for last, as under the workspace's load. The cut replaces the lag. 400 ms is well under the
  group's lease at the fixture's failover base of 1 s, and pre-vote is on, so node one stands for nothing. Node
  zero sees one slow peer of two, which the slow-link handback
  ([Resolved #182](slow-link-leadership.md)) does not act on.
- **The scans go round until node one's copy has served one.** There are at most eight rounds of the three scans;
  each round misses node one a third of the time. So a revert of the wait fails nearly every run, where one round
  would have missed node one about a third of the time.
- **Every failure names its copy.** Each scan's message names the node that served each page and the boundary it read
  each group at (`served_by`). The last scan's also gives the cut write's answer and what each copy reads at `One`
  then. A next failure says which copy it read without child logs.

Forty runs alone in a row passed after, in 2.59 to 3.14 s, against 1.4 s before. The workspace run after
(2026-12-13, `/optane/shoal-target`, six threads, europa's tmdb node stopped) passed every one of its 3,805 tests, the
row among them ([Tests That Fail Under Load](../flaky-tests.md#runs), I477).

## Alternatives rejected

- **Scanning after the first write's session token** (`.after(token)`), as
  `a_scan_reads_every_tablet_once_from_followers_spread_over_nodes` does. A copy behind a token refuses the page, and
  the scan asks another copy. The row would then never read node one's copy behind, which is what
  `a_session_token_is_its_groups_floor` tests already. This row's promise is a plain scan at `One` from any copy.
- **Waiting through node one at the table's default level** (`wait_note`). It reads at `One` today only because the
  cluster's default read consistency is `One`. A pinned read named `One` says which copy answers whatever the
  default.
- **Keeping child logs on the row's next failure,** which the item's fix direction asked for. The page's facts already
  name the node that served each page and its boundary, so the failure message says which copy it read.
- **Changing the dealing**, for instance to deal a scan at `One` to the leader first. That would hide a copy behind,
  which `One` allows, and spend the leader's capacity, which F153 spreads over followers on purpose.

## Invariants to uphold

- **A fixture row that reads at `One` through a copy it may be dealt waits for what it expects on every such copy.**
  A quorum write is answered before every copy holds it, and a cut keeps the one left out behind.
- **A pinned read named `One` is answered by the node's own copy.** `wait_note_on_every_copy` depends on it, as does
  `barrier_read_observes_prior_quorum_write`.
- **The lag over the first write stays under the group's lease,** half the fixture's failover base, or node one may
  ask to stand.

## Still open

Nothing of this item. The other rows that scan after waiting on one node, `a_session_token_is_its_groups_floor` and
`a_quorum_pages_apply_wait_is_bounded_after_its_barrier`, scan after a token or at `Quorum`, so a copy behind refuses
or waits rather than reading what it holds.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_scan_at_one_never_shows_an_uncommitted_write` (`cluster_fixture.rs`) | Waiting on node two alone before the cut, the scans read no note from node one's copy, held behind by the lag, every run: three of three. Waiting on node two alone after the heal, the last scan reads the cut write from node one's copy about one run in seven. |

## Related

- [F153](../../features/cluster-scan-driver.md), the cluster's scan driver and its dealing.
- [The scans' contract](../../future-work/scans/contract.md), P22's `One`.
- [Tests That Fail Under Load](../flaky-tests.md), the row's failures.
- [Resolved #182](slow-link-leadership.md), a node's slow links.
