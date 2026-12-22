# Optimizations

Work that would make Shoal faster, indexed the same way as [Known Issues](known-issues.md): each
entry names what the code does, where, and why it costs. Item numbers are prefixed `O` and are
never reused.

~~**None of these are measured.** They come from reading the source, and they are ordered by the
size of the argument for them, not by observed benefit. Anything here should be confirmed against
a profile before it is acted on — [Benchmarking](../performance/benchmarking.md) and the `hotpath`
feature are what that is for.~~

That was true of every entry below when it was filed, and it is worth keeping because it says
what the entries *are*: arguments from the source, ordered by the strength of the argument
rather than by observed benefit. What has changed is that there is now somewhere to settle
them. [F3](../features/performance-harness.md) built a harness that can resolve a few percent,
[Performance Baseline](../performance/baseline.md) records what the system currently
does, and the `hotpath` feature — which until then was wired up in a way that produced an empty
profile — reported 57 scopes on a `tmdb` run, which was the workload the figure was taken
from before [F8](../features/purpose-built-workloads.md) retired it.

So the rule is now stronger rather than weaker. **An entry is not acted on until a benchmark
exists that would show the difference**, and the entry says which one. An entry with no such
benchmark is asking for the benchmark first. A change that removes work from a path nothing is
waiting on is a change that only adds risk, and a change that cannot be measured is
indistinguishable from one.

**The first entry settled this way was [O3 + O23](#o3-every-archived-read-is-fully-validated-inside-a-tracing-span)**,
and [F4](../features/validated-archives.md) is worth reading for what the rule cost and bought. It
cost an extra capture: the benchmark that would show the difference did not exist and could not be
written without part of the change, so the enabling half landed and was measured on its own first.
It bought a 99.5% result with a control, a null, and a confirming repeat behind it — and it caught a
[measurement defect](#o24-two-benchmarks-move-with-the-shape-of-the-binary-around-them) that would
otherwise have read as a regression the change caused.

Defects are in [Known Issues](known-issues.md); several entries below share a root cause with one
and say so. An entry that has been done is struck through and kept, with what replaced it, for the
same reason a resolved issue keeps its page.

**Every citation on this page was re-resolved against the tree in August 2026**
([Review](review-2026-08.md)) and most had drifted. Two things that sweep is worth knowing about:
the quoted *original* text of a struck-through entry keeps its **original** line numbers, which now
point at unrelated live code — O6's and O17's are called out where they appear — and O2's code
snippets were still showing the pre-[F2](../features/projections.md) lines that the paragraph below
them said had changed.

## How these are ranked

Every open entry carries a scorecard under its heading, and [the priority queue](#the-priority-queue)
orders all of them. Four axes, graded the same way everywhere.

**Impact** is graded by *what backs the claim*, not by how large the claim is. That distinction is
the whole point of the rule above, so it is a column rather than a caveat:

| Grade | Means |
| --- | --- |
| **Measured** | A micro-benchmark or a baseline figure, cited on the entry |
| **Profiled** | A `hotpath` scope. Attribution only — [never a result](../performance/baseline.md#profile--where-the-time-goes) — so a call count is worth more here than a duration |
| **Asymptotic** | The cost grows in something a caller controls, so it is established without a number |
| **Argued** | Source reading alone. The default, and the weakest |

**Difficulty**:

| Grade | Means |
| --- | --- |
| **S** | A local edit or a type annotation |
| **M** | Contained to one module |
| **L** | Crosses module boundaries, or changes an internal type that travels between them |
| **XL** | Reaches the wire format, the on-disk format, or the client |

**Tradeoff** is `None`, `Contained` (a local behaviour change, revertible), or `Major` (safety,
determinism, or a compatibility break). A `Major` entry is not a worse entry — O3 is the best one
here — but it is one that needs a decision rather than a patch.

**Depends on** and **Blocks** carry hard edges only. **A missing benchmark is a dependency**, since
this page forbids acting without one, and it is the most common one. ~~Five~~ ~~Four entries are
blocked on a benchmark rather than on any code, after `f22-row-size` discharged O34's.~~ **The count
was never enumerated, and it was low.** Enumerated, the entries whose only blocker is an instrument
are: **O5**, **O12** and **O13** (a table-layer bench, unbuilt); **O11** and **O21** (a storage
write-path bench, unbuilt); **O25** (a with/without capture, which is a build rather than a bench);
**O27** (a workload over a schema that mixes table kinds, which none does); and **O30** (a `connect`
workload, where the missing benchmark *is* the entry). That is **eight**, not four.

~~**O11** and **O29** are blocked differently and should not be counted with them. Their instrument
exists and is [repaired](resolved/stage-join.md); what they wait on is a *capture* taken with it.~~
**That capture was taken** — `f24-routing` — so what those two waited on is discharged. O11 stays on
the list above, because the stage layer says *which* stage its copies live in and only a write-path
bench says what removing one is worth; ~~O29 comes off it entirely~~ **O29 came off it and has since
been done**, by [F25](../features/read-buffers-are-filled-not-zeroed.md) — which also found that the
stage reading of O29 was wrong, since the body read happens before the bundle's clock starts and no
stage contains it at all.

**A benchmark that runs is not the same as a benchmark that answers**, and this page has had one
instance of each failure. O35's ran and came back *negative* — it reattributed the entry's evidence
to load depth and cost it its rank, which is the dependency working. O11 and O29's ran and returned
*nothing*, because the layer it lives in joined no records for the workloads it was pointed at
([Resolved #76](resolved/stage-join.md)) — and when it was re-run and did join, the reading taken
off it for O29 named a stage that cannot contain what it was said to
([F25](../features/read-buffers-are-filled-not-zeroed.md)). **A benchmark that answers is not the
same as an answer to the question asked**, which is the third failure and the one this page had not
had an instance of. The second is worse than having no benchmark, because the
artifact it produced has the right shape and an empty middle. **When a Benchmark row here says a
capture exists, check that it joined** — the collector checks that per report now rather than across
the artifact, so a future capture cannot repeat it.

**That second failure is now closed.** `f24-routing` is the first capture taken with the repaired
instrument, and all four of its stage reports join completely — 20,000, 20,000, 512 and 200,000
records, with **zero** server-only and **zero** client-only on every one. So the question the stage
layer was pointed at three widths to answer, and could not, has an answer; it is quoted under
[O2](#o2-every-returned-row-is-copied-at-least-twice--the-resident-half-is-done-done) and
[O11](#o11-a-fresh-alignedvec-per-write-and-per-response) rather than here.

## The priority queue

Tiered rather than a single 1-to-N ordering, because an entry backed by a measurement and an entry
backed by an argument are not comparable on one scale, and pretending otherwise would undo the rule
this page opens with. Ordered inside each tier.

**Tier A — the cost is established and the change is contained.** These are actionable now.

| # | Entry | Impact | Diff | Depends on | Tradeoff | Adjudicable today |
| --- | --- | --- | --- | --- | --- | --- |
| ~~**A1**~~ | ~~[**O3** + **O23**](#o3-every-archived-read-is-fully-validated-inside-a-tracing-span)~~ — **done**, by [F4](../features/validated-archives.md) | Measured — 29.89 µs of a 30.43 µs cold single-row get | M | — | Contained | it was, and it was |
| ~~**A2**~~ | ~~[**O17**](#o17-handle_flushed-runs-on-every-message)~~ — **done**, by [F5](../features/flushed-sweep-gate.md) | Profiled — 711,638 calls became 21,279 | S | — | Contained | it was, on the profile alone |
| ~~**A3**~~ | ~~[**O34**](#o34-a-record-wider-than-the-staging-buffer-defeats-intent-log-batching)~~ — **done**, by [F23](../features/self-sizing-staging-buffer.md) | Measured, before and after — 1.22× at 64 KiB rows became **+22.0%** at the shipped setting, on disjoint intervals, and the sweep's spread collapsed 1.225× → 1.010× | S–M | ~~a `latency_buffer` sweep above the buffer~~ — discharged | Contained | it was, and it was, twice |
| **A4** | [**O13**](#o13-a-multi-partition-get-is-quadratic-in-the-partitions-it-names) (+ [**O12**](#o12-to_blocked-clones-the-whole-filter-set-per-blocked-partition) and [**O39**](#o39-routing-a-multi-partition-get-is-quadratic-before-the-query-reaches-a-table) beside it) — the quadratic multi-partition get, **twice**: once in the table and once in the router | Asymptotic — O(n²) in a caller-set n. **O39 measured** — 4.13 ns·n + 0.0109 ns·n² | S | — | None | O39 **yes**, by `routing/split_by_shard/get` ([F24](../features/routing-benchmarks.md)); O13 and O12 still need a bench over `PersistentSortedTable::get` |
| **A5** | [**O5**](#o5-the-hottest-maps-use-siphash), [**O14**](#o14-fixed-thousand-element-preallocations-on-per-call-paths), [**O28**](#o28-the-client-takes-two-guards-on-its-response-map-for-every-query-it-sends), [**O36**](#o36-every-get-re-collects-its-rows-into-a-fresh-vec-even-when-it-read-one-partition), [**O38**](#o38-a-response-that-arrives-out-of-order-is-validated-twice), [**O42**](#o42-a-get-replayed-after-a-disk-read-copies-rows-its-partition-is-now-holding), [**O43**](#o43-a-borrowed-row-costs-a-discriminant-it-usually-does-not-need) — hasher, allocation sizes, a doubled map guard, a re-collect per get, a second validation per reordered response, the one get per partition read that still copies, and the discriminant every borrowed row now carries | Argued, except O38 which is **asymptotic** in the row width | S | — | None | no — needs a table-layer bench, and O28 needs the client measured at all. **O38 is the exception**: `macro/transport/stream` against `stream_unordered` is a ready-made control |
| **A6** | [**O25**](#o25-two-instrument-spans-remain-on-per-query-paths) — two `#[instrument]` spans on per-query paths | Argued — but the cost is in the *uninstrumented* binary | S | — | Contained | no — needs a with/without capture |
| **A7** | [**O44**](#o44-one-trace-per-request-costs-a-span-per-query-and-one-per-frame) — one trace per request costs a span per query and one per frame | Argued — one more registry slab insert per query at `level: Info` | S | — | **Not contained** — every span on the query path re-parents off it | no, and the run that would settle it is the same one A6 wants: one capture at `level: Off` against one at `level: Info` |
| **A8** | [**O45**](#o45-the-clients-return-half-costs-two-spans-per-response) — the client's return half costs two spans per response | Argued — two more registry slab inserts per **response** at `level: Info`, and in the client rather than the server | S | — | **Not contained** — `Shoal::response` is what carries an answer back into the trace its send opened | no, and it is the *third* entry the one capture at `level: Off` against `level: Info` would settle |

~~**Do O34 first.**~~ **Done**, by [F23](../features/self-sizing-staging-buffer.md). It moved from
the bottom of this tier to the top on the strength of one capture, was for one release **the only
entry on this page whose cost was both measured and contained**, and was then acted on. Both
cautions that came with it were carried into the fix rather than around it. The *shape* correction
— the gain is in how many records share an aligned write, not in whether the record fits — is why
F23 is a sizing rule and not a larger default: it became `TARGET_RECORDS_PER_BUFFER = 8`, read off
the rung where the capture says the gain arrives. `f23-staging-buffer` then re-took the same fifteen
arms and confirmed it: **+22.0%** at 64 KiB rows for the shipped setting, and a sweep whose spread
collapsed from 1.225× to 1.010×. The boundary at 4096 is **still unbracketed**,
because the width axis still jumps 1024 → 8192 around it, and that is the one thing this entry still
cannot state.

**A4 is the head of the queue now**, and it is the first one here that a profile cannot settle: it
needs a benchmark over `PersistentSortedTable::get` that does not exist yet. So the tier has gone
back to being blocked on measurement rather than on code — which is the state this page prefers to
be honest about, since A3 is the only entry that has ever left it by being built.

**A4 grew a third entry, and it changes how its own evidence reads.**
[O39](#o39-routing-a-multi-partition-get-is-quadratic-before-the-query-reaches-a-table) is a second
O(n²) in the same caller-set *n*, in `group_by_shard` on the routing path rather than in the table —
found and measured by [F24](../features/routing-benchmarks.md), which built the `routing` bench this
page had wanted since [F3](../features/performance-harness.md). The consequence for O13 is the part
worth reading: **`macro/fanout/n` now has two known quadratics under it.** That curve is the only
evidence O13 has, the note under [the F8 block](#which-entries-a-benchmark-can-currently-adjudicate)
already says it answers O13's question rather than its cost, and this is a second and sharper reason
— a bend in it is not attributable to either entry until the isolated table-layer bench exists.
O39 itself is small in absolute terms and the entry says so.

A1, A2 and A3 are struck rather than deleted because what each got wrong is the useful part — A1
claimed the narrow form needed no `unsafe`, and there is no such form; A2 accepted a rotation delay
that turned out not to be necessary, and would have quietly changed what four tests exercise if it
had been; A3 described a step and was a slope. See
[O3](#o3-every-archived-read-is-fully-validated-inside-a-tracing-span),
[O17](#o17-handle_flushed-runs-on-every-message) and
[O34](#o34-a-record-wider-than-the-staging-buffer-defeats-intent-log-batching).

**A6 is ranked last despite being the smallest diff**, because unlike everything else here its
impact is argued rather than profiled — a span's cost is invisible to the profile that would
normally rank it, which is precisely what makes it worth filing. **A7 and A8 are behind it for the
same reason**, and the three of them now share one experiment: a capture at `level: Off` against
one at `level: Info` on the same commit settles all three at once, which is an argument for taking
it rather than for taking it three times.

**Tier B — argued, contained, waiting on its benchmark.** The profile is what orders this tier:
`write_helper` is 30.5 ms per call against roughly 350 ns for the insert it persists, so a write-path
entry is removing work from a path that is [already waiting on the
device](../performance/baseline.md#profile--where-the-time-goes). O9 and O8 lead it
because they are the exception — their cost scales with data on disk rather than with request rate,
so they get worse by existing longer rather than under load.

| # | Entry | Impact | Diff | Depends on | Tradeoff | Adjudicable today |
| --- | --- | --- | --- | --- | --- | --- |
| **B1** | [**O9**](#o9-every-intent-log-rotation-walks-the-entire-on-disk-partition-set) → [**O8**](#o8-partitions-are-read-one-at-a-time-each-with-its-own-dup-and-close) (with [**O22**](#o22-recovery-loads-the-partitions-it-scanned-one-await-at-a-time) in the same change) | Argued — but O(data on disk) | M, then L | O9 before O8 | Contained | no |
| **B2** | [**O4**](#o4-deep_size_of-is-a-recursive-walk-called-on-every-mutation) — carry a row's measured size | Argued | M | — | Contained | no — and it settles [item 22](known-issues.md#22-size-accounting-inconsistencies) either way |
| **B3** | [**O10**](#o10-serializedmapsave-snapshots-by-cloning), [**O15**](#o15-one-partition-load-costs-a-dup-and-a-close) (its first half built, by [F120](../features/one-operation-a-record-read.md)), [**O21**](#o21-a-forced-rotation-of-an-empty-intent-log-does-the-whole-rotation-anyway) — contained cleanups | Argued | S–M | — | Contained | no |
| **B4** | [**O11**](#o11-a-fresh-alignedvec-per-write-and-per-response) — reuse the serialization buffer. ~~[**O29**](#o29-a-request-body-is-zeroed-and-then-immediately-overwritten) and [**O37**](#o37-the-client-zeroes-a-response-buffer-and-immediately-overwrites-it) beside it — a buffer zeroed and overwritten, on each end of the same round trip~~ — **both done**, by [F25](../features/read-buffers-are-filled-not-zeroed.md), which built the benchmark this row said neither had | Argued; ~~O37 **asymptotic** in the row width~~ measured, both ends | M | a storage write-path bench (O11); ~~nothing (O29, O37)~~ `wire_codec/width/{request,response}/body` | None | no |
| **B5** | [**O46**](#o46-the-shared-wal-is-a-buffered-file-where-the-intent-log-was-direct-io) — the shared WAL is a buffered file where the intent log was direct I/O | Argued — a kernel copy per batch, on a path waiting on the sync | M | a capture of the replication arms on the benchmark host | Contained | no |
| **B6** | [**O47**](#o47-a-followers-fsync-may-be-waiting-for-the-leaders-rather-than-running-beside-it) — a follower's fsync may wait for the leader's rather than run beside it | Indicated — 2.1× the single-copy median at smoke scale on a shared device | S to establish | the same capture, on separate devices | Not yet known | no — one host, one device |
| **B7** | [**O48**](#o48-resolving-a-segment-scans-every-groups-whole-index) — resolving a segment scans every group's whole index | Argued — `groups × retained_entries` comparisons per handoff, off every query path | S | — | Contained | no |
| **B8** | [**O49**](#o49-one-barrier-per-group-per-bundle-rather-than-per-read) — one barrier per group per bundle rather than per read | Indicated — 590 µs a barrier at smoke scale, paid once per `Quorum` read whatever the bundle | M | `macro/cluster/reads/barrier` at a depth above one query a bundle, which no arm sends yet | Contained | no |
| **B9** | [**O50**](#o50-a-read-plan-is-built-and-cloned-per-share), [**O51**](#o51-every-committed-write-answers-with-a-forty-eight-byte-token) — a plan per share, a token per write | Argued — a clone of an `Rc` and a `Copy` per share; forty-eight bytes and one more `IoSlice` per committed write down a capable connection | S | `macro/cluster/replication/durable` for O51 | Contained | no |
| **B10** | [**O52**](#o52-a-snapshot-copies-every-record-of-the-archives-into-one-file) — a snapshot copies the archives rather than pinning them | Argued — every byte of a group's tablets read, written, synced and read again per cut, on the table's one compactor, before a byte reaches the lane | L | `macro/cluster/catchup/snapshot` on the benchmark host | Contained on the wire, not on the compactor | no |
| **B11** | [**O53**](#o53-the-assembler-keeps-a-map-of-received-chunks-and-forgets-them-on-a-restart) — the assembler keeps a map of received chunks and forgets them on a restart | Argued — a `BTreeMap` entry per chunk out of order, and a stream started over after the receiver restarts | S | `macro/cluster/catchup/snapshot` with a receiver restart, which no arm does | Contained | no |
| **B12** | [**O54**](#o54-a-scrub-reads-every-archived-partition-of-a-group-once-per-pass) — a scrub reads every archived partition of a group once per pass | Measured in shape — the background arm's `bytes` is the group's archives whole, per pass | M | `macro/cluster/background/repair` at full scale, where the archives are wider than memory | Contained | no |
| **B13** | [**O55**](#o55-a-learner-inside-the-retained-log-is-fed-a-snapshot-when-the-leaders-cached-cut-is-newer-than-its-purge-point) — a learner inside the retained log is fed a snapshot when the leader's cached cut is newer than its purge point | Argued — a whole group's archives on the bulk lane where a log tail would do | M | `macro/cluster/migration/move` at full scale, whose `bytes` is zero when the log fed the destination | Contained | no |
| **B14** | [**O56**](#o56-the-planner-recomputes-every-rule-set-on-every-look) — the planner recomputes every rule set on every look | Argued — four thousand rule derivations per open plan per look, on the control core | S | none; the rebalance arms' windows would carry a control stall as a tail | Contained | no |
| ~~**B15**~~ | ~~[**O57**](#o57-tablet-bytes-are-rescanned-from-the-whole-archive-map-on-every-report) — tablet bytes are rescanned from the whole archive map on every report~~ **done**, a counter kept by the map, measured on the lab | Argued — a pass over every archived partition of a table per report tick, on the shard | S | none; a grid cell on a persistent table under writes is where the pass would show | Contained | no |
| **B16** | [**O58**](#o58-a-rehomes-moved-records-are-copied-and-a-donors-archives-keep-the-dead-ones) — a rehome's moved records are copied, and a donor's archives keep the dead ones | Argued — a read and a write per moved record at start, and a growth's donor holding dead records until its own compaction | M | `macro/rehome/shrink`, whose `bytes` over `millis` is the copy's pace | Contained | no |
| **B17** | [**O59**](#o59-the-rehome-runs-on-one-core-and-blocks-the-start) — the rehome runs on one core and blocks the start | Argued — the start held for the whole move while every other core idles | M | `macro/rehome/shrink`, whose `millis` is the hold | Contained | no |
| **B18** | [**O60**](#o60-a-nodes-figures-ride-its-status-report-as-verbose-json) — a node's figures ride its status report as verbose JSON | Measured in shape — about 7.4 KB a report for four busy tables, one report in four, 1.6× the leader's intake at 64 members | S | none; the spike's `fanout` table prices it, and no arm drives a cluster of that size | Contained | no |
| ~~**B19**~~ | ~~[**O61**](#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page) — a fast device syncs the WAL in batches too small to fill a page~~ **done**, a per-node setting off by default | Measured on the lab — 6.8× the device writes of the slower hosts for the same replicated rows, 5.6k `fdatasync`s a second against 680 | S–M | the lab's insert `bench` with disk counters | Latency for wear | yes, on the lab |
| ~~**B20**~~ | ~~[**O62**](#o62-every-compaction-rewrites-the-shards-whole-archive-map) — every compaction rewrites the shard's whole archive map~~ **done**, measured and kept | Measured — 70% of a node's writes under load, in bursts that stalled its fsyncs | S | the lab's mixed `bench` with bytes per file | A longer replay at start | it was |
| ~~**B21**~~ | ~~[**O63**](#o63-leadership-never-returns-to-a-groups-placement-primary) — leadership never returns to a group's placement primary~~ **done**, measured and kept | Measured — one node leading every group cost about a sixth of the throughput and a quarter of the write p99 | S | the lab's mixed `bench`, skewed against spread | One transfer per group handed back | it was |
| **B22** | [**O64**](#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab) — a shorter failover base halves write throughput on the lab | Measured — 1 s: 20–24k rows/s and 4 s failover; 5 s: 40–46k rows/s and 16 s failover | ? | the lab's load at each base | Crash failover against write throughput | yes, on the lab |
| ~~**B23**~~ | ~~[**O65**](#o65-heartbeats-to-followers-that-just-acknowledged-replication) — heartbeats to followers that just acknowledged replication~~ **done**, no measurable effect, kept | Indicated — a heartbeat per follower per group every tenth of the base, under load and in a partition | S | the lab's load at 1 s and 5 s | none expected | yes, on the lab |
| ~~**B24**~~ | ~~[**O66**](#o66-a-partitioned-peer-floods-the-log) — a partitioned peer floods the log~~ **done**, measured and kept | Measured — 50–60k lines suppressed by journald per node in a 20 s partition | S | the lab's partition test | Per-attempt warnings need `RUST_LOG` | it was |
| ~~**B25**~~ | ~~[**O67**](#o67-ten-thousand-retained-entries-is-seconds-of-a-busy-group) — ten thousand retained entries is seconds of a busy group~~ **done**, measured and kept | Measured — a 20 s partition cost 13 snapshot installs and 70 s of refused reads on the returning node | S | the lab's partition test | About 0.5 GB more WAL a node under load | it was |
| ~~**B26**~~ | ~~[**O68**](#o68-every-archive-compaction-copies-the-shards-whole-partition-index) — every archive compaction copies the shard's whole partition index~~ **done**, contained | Measured in shape — the one Shoal frame in a page fault profile, 9.5% | S | a page fault profile under the insert bench | CPU for memory | no |

**Tier C — blocked on a design pass, not on effort.**

**One entry has now left this tier by being built**, which is the first time that has happened
here — Tier A's A3 was the only other entry on this page ever to leave a tier that way.
[F26](../features/archive-routed-requests.md) did O1, and what it cost is worth recording next to
what the tier means. "Blocked on a design pass" turned out to be accurate: the change is four
files of plumbing and one new trait, and none of it was hard, but deciding *where* the deserialize
should happen — on the coordinator, on the executing shard, or nowhere — was a decision no amount
of effort substitutes for. It also found a second copy nobody had filed, which is an argument for
scheduling the design pass rather than waiting for the entry to look actionable: the entry never
would have, because what made it worth doing was not in the entry.

| # | Entry | Impact | Diff | Depends on | Tradeoff | Adjudicable today |
| --- | --- | --- | --- | --- | --- | --- |
| ~~**C1**~~ | ~~[**O1**](#o1-queries-are-fully-deserialized-on-arrival) — zero-copy the request half~~ — **done**, by [F26](../features/archive-routed-requests.md) | Argued — and **understated**: there were two copies per write, not one | L | ~~a `wire_codec` bench~~ (built, [F10](../features/framing-and-protocol-evolution.md)); ~~the `BytesMut` reaching the shard~~ — it reaches it as a `Bytes` | Contained | it was not, and it was taken anyway — the design pass is what found the second copy |
| ~~**C1a**~~ | ~~[**O2**](#o2-every-returned-row-is-copied-at-least-twice--the-resident-half-is-done-done) + [**O18**](#o18-the-gathered-reorder-rehashes-every-rows-partition-key), together~~ — **done**, by [F27](../features/grouped-responses.md) and [F28](../features/rearchived-rows.md) | **Measured per byte** — the response codec grows ×432.8 on decode, and `r100` says the read path owns the wide end | ~~**XL**~~ **M**, twice | each other; ~~a `wire_codec` bench~~ — discharged | ~~**Major** — wire format and the client~~ **none** — the bytes are identical either way | it was, on the per-byte half — and the change turned out not to need the format break it was ranked on |
| **C3** | [**O30**](#o30-nothing-can-see-what-a-connection-costs-to-open) — the connect path is unmeasured | **Unknown, and that is the entry** | S for the workload, unknown for whatever it finds | a `connect` workload | — | **no, and that is the point** |
| **C4** | [**O31**](#o31-the-disjointness-rule-cannot-tell-a-result-from-a-saturated-workload) — a saturated workload passes the rule that decides what is real | **Measured** — four points report encryption making queries faster | S to detect, M to decide | nothing | Contained | **yes, it already has been** |
| ~~**C5**~~ | ~~[**O35**](#o35-the-per-connection-response-relay-writes-one-response-at-a-time) — one response written at a time, per connection~~ — **moved to Tier D**, its evidence reattributed to load depth | ~~Argued, indicated — a 45× p50-to-p99 spread at 512 KiB~~ | M to reorder, **XL** to interleave | [D2](../direction/framing.md), for the interleaving form only | Contained, or **Major** | it was, and it came back negative |

~~**C1a is where the largest win now sits, and it is still not actionable.**~~ **Done**, by
[F27](../features/grouped-responses.md) and [F28](../features/rearchived-rows.md), and the way it
came out is worth more than the entry was. `f22-row-size` gave O2 a measurement on exactly the half
that grows in what a caller controls, and the mixture sweep put the wide end of the axis on the read
path — so for anyone storing rows of hundreds of kilobytes, the response copies are the thing. It
sat in Tier C on a difficulty estimate that named the wire format and the client, and **the wire
format never moved**: `RowRef` and `ArchivedRef` archive as the row's own archived type, so a reply
written out of rows the server is holding is byte for byte the reply the copying path wrote. The
**Major** tradeoff this row carried for four features was an artifact of assuming the response type
had to change to stop copying, and it did not. What was actually hard was the thing the entry did
not mention: rkyv has no serializer for an archived value, and one had to be generated.

**The lesson is about the estimate, not the win.** An XL that reaches the wire format is scheduled
differently from an M that does not, and this one was mis-tiered for as long as it was filed. The
design pass is what corrected it — the same thing that happened to [O1](#o1-queries-are-fully-deserialized-on-arrival),
where the pass found a second copy nobody had filed.

**Tier D — declined, kept with the reason.** A rejected optimization is recorded, not dropped.

| Entry | Why it is not in the queue |
| --- | --- |
| [**O35**](#o35-the-per-connection-response-relay-writes-one-response-at-a-time) | Was **C5** until `f22-row-size`. The 45× p50-to-p99 spread it was ranked on is queueing, not the relay: at one outstanding query the spread collapses to 1.3–2.5× at *every* width, including the 512 KiB arm the entry quoted. The mechanism is real and the entry keeps its reasoning, but it has no evidence of its own and nothing separates reordering the relay from simply not queueing thirty-two wide queries — which [Row size](../tables/row-size.md#what-to-do-today) now recommends with a factor of eighteen behind it. Declined on evidence, not on difficulty |
| [**O20**](#o20-a-sort-key-get-reads-a-partition-it-may-not-need) | Makes the cost of a query depend on what happens to be resident, which turns a reproducible latency into a flaky one. Declined on determinism, not on difficulty |
| [**O22**](#o22-recovery-loads-the-partitions-it-scanned-one-await-at-a-time) standalone | Startup path, and the set is normally small. It rides along with O8 in **B1** or it does not happen |
| [**O16**](#o16-compaction-shares-the-shards-executor) | Not an actionable entry — it is a consequence of thread-per-core. Its effect on this page is that it **raises O8 and O9**, since it means their cost lands on query serving rather than in the background |

### Dependency edges

Rendered as a table rather than a graph. The book renders mermaid since the
[distributed chapter](../distributed/overview.md)'s diagrams; this table predates that and reads
well enough as it is.

| Edge | Why |
| --- | --- |
| ~~**O23 ⊂ O3**~~ | Not two entries. O23 was the measurement of O3, and they were taken as one — [F4](../features/validated-archives.md) |
| **O9 → O8** | O9 replaces the full scan with an incremental total. Doing O8 first means grouping reads inside a walk that O9 would have deleted |
| **O8 ↔ O22** | The same edit — group by archive file, issue concurrently — in the compactor and in recovery |
| **O2 ↔ O18** | Both change `ResponseAction::Get`. Landing either alone means paying the wire-format break twice |
| ~~**O18 → F2**~~ | ~~A projection is [required to carry its table's partition key](../features/projections.md#limitations) only so that O18's rehash can work. Taking O18 lifts that~~ **Discharged**: [F27](../features/grouped-responses.md) took O18 and lifted the reason, and [Resolved #365](resolved/projection-without-its-partition-key.md) the derive's requirement, which had outlived it |
| **O4 → item 22** | The mismatched size bases exist *because* the size is re-derived at each site. One edit closes both |
| **O16 raises O8, O9** | Compaction shares the query executor, so their cost is not background cost |
| **O3 → archive checksums** | Only for the *drop validation outright* form, which [F4](../features/validated-archives.md) did **not** take. ~~Still unpaid: validation, now once per read rather than once per query, is still the only thing between a corrupt archive and a bad pointer~~ **Paid** by [F44](../features/repair.md): a format 2 record is verified against its checksum before rkyv sees it. The unchecked form is now *possible*, and still not taken - a checksum catches a flipped byte, not a compactor that wrote a well formed archive of the wrong type, and a format 1 archive is unverified until it is rewritten |
| ~~**`wire_codec` bench → O1, O2, O18**~~ | ~~Unbuilt~~ **Discharged for O1 and O2** — built by [F10](../features/framing-and-protocol-evolution.md) and captured in `f22-row-size`. O1 has since been [done](#o1-queries-are-fully-deserialized-on-arrival). **O18 was never really on this edge**: it is *uncovered* rather than unbuilt, because no arm of `wire_codec` varies the thing it is about |
| **table-layer bench → O5, O12, O13** | Unbuilt, and until recently believed to exist — see below. [F4](../features/validated-archives.md) closed half the gap by making `MaybeLoaded` constructible, but all three of these live a layer above it in `PersistentSortedTable` |
| **write-path bench → O11, O21** | Unbuilt, and it is the layer that dominates the profile |
| ~~**a width-aware `latency_buffer` sweep → O34**~~ | **Discharged.** Built by [F22](../features/row-size-benchmarks.md) and captured in `f22-row-size`; O34 is measured and O34's *shape* was corrected by it |
| **O35 ↔ D2** | Only the interleaving form. Reordering the relay's queue needs no format change; splitting a response across frames is [D2](../direction/framing.md) |
| **row width raises ~~O1,~~ O2, O11, ~~O29~~** | ~~All four~~ ~~**Three**~~ **Two** are per-byte costs filed as constants. They do not get worse under load — they get worse per query as the caller's rows widen ([Row size](../tables/row-size.md)). **Measured for O1 and O2** by the codec width axis; still argued for O11. O1 is [done](#o1-queries-are-fully-deserialized-on-arrival), and this row is why it was worth doing: it was the entry on it whose cost landed on a single core. ~~and O29, whose instrument is broken rather than absent~~ **O29 does not belong on this row at all**: `BytesMut::zeroed` is `alloc_zeroed`, so it is a cost the allocator may decline to pay, and it is [done](#o29-a-request-body-is-zeroed-and-then-immediately-overwritten) either way |
| ~~**a stage capture → O11, O29**~~ | **Discharged for O11, and never possible for O29.** `f24-routing` is the first capture taken with the repaired instrument and all four reports join completely. The breakdown at 1 KiB, 8 KiB and 512 KiB says `reply_serialize` grows **238×** on the read path and `client_serialize` **503×** on the write path, which are O11's response buffer and its client-side bundle buffer respectively. ~~and `decode` ×199 O29's `memset`~~ — O29's buffer is read *before* the bundle's clock starts, so it falls in `net_in` beside wire time and no stage isolates it ([F25](../features/read-buffers-are-filled-not-zeroed.md)) |
| **load depth → O35** | Not a dependency so much as the reason O35 left the queue: the depth-1 ladder explains its whole observation, so nothing can rank it until something measures the relay under a bounded queue |

### Which entries a benchmark can currently adjudicate

| Entry | Benchmark that would show it |
| --- | --- |
| O1, O18, O19 | ~~none yet~~ `wire_codec/request/decode/{access,deserialize}/*` and the **width** axis beside it, `wire_codec/width/request/decode/*` ([F22](../features/row-size-benchmarks.md)). **Captured.** The per-byte half is ×61.5 for `deserialize` and ×171.5 for `access` over 64 B → 64 KiB, against a control flat to 0.25%. O18 and O19 are still uncovered: neither is about a payload width |
| O2 | `partition_sorted/maybe_loaded/get_all` and `archived/walk_all`, with `get_all` for the resident twin; and `wire_codec/width/response/*` for the per-byte half ([F22](../features/row-size-benchmarks.md)). **Captured, and it is the steepest curve in the micro layer** — decode ×432.8, encode ×72.2. The `r100` width sweep adds which half of the mixture pays it: the read path owns everything past ~64 KiB |
| ~~O3, O23~~ | `partition_sorted/maybe_loaded/get_key` and `exists_key`, against `codec/access` — **settled**, see [F4](../features/validated-archives.md#performance) |
| O5, O12 | **none yet** — an isolated bench over `PersistentSortedTable::get` is still unbuilt ([TODOs](todos.md#benchmark-coverage-the-harness-does-not-have)). `maybe_loaded/*` reaches `MaybeLoaded`, one layer below where both live |
| O13 | ~~none yet~~ `macro/fanout/{resident,evicted}/n` since [F8](../features/purpose-built-workloads.md) — **the question, not the isolated cost**. See the note below |
| O20 | ~~none yet — a `routing` bench over `Ring::find_shard` and `split_by_shard` is unbuilt~~ — **built** ([F24](../features/routing-benchmarks.md)), and it does **not** adjudicate this entry. `routing/*` prices the placement decision; O20 is about *residency* — whether a get should read a partition it may not need — and nothing in the micro layer varies what happens to be resident. The bench this row asked for exists and the entry it was asked for is still uncovered, which is worth recording as a case of a benchmark being specified by the code it touches rather than by the question it answers |
| O11, ~~O29~~, ~~O37~~ | the `r0` width sweep against the `r100` one — **captured**, and it says the write path owns the axis below ~64 KiB, which is where O11's three passes live. ~~The per-stage breakdown that would say *which* stage they are in ran at three widths and **joined zero queries at all three**~~ — **it has now run and answered**, in `f24-routing`, the first capture taken after [Resolved #76](resolved/stage-join.md). `client_serialize` ×503 and `reply_serialize` ×238 are O11's two buffers. ~~`decode` ×199 contains O29's `memset`~~ — **it does not**, and could not: that buffer is filled before the bundle's clock starts. **O29 and O37 have their own instrument now** — `wire_codec/width/{request,response}/body/{zeroed,uninit}`, which runs the old shape and the new one in one build ([F25](../features/read-buffers-are-filled-not-zeroed.md)) — and both entries are done. This was for one release the only row in this table where a capture made things worse than an absent benchmark, because an absent one is honest; the correction above is the second half of that lesson, since a capture that joins can still be read to say something it does not |
| O21 | `hotpath` `fs::commit` and `stream::prep` only; no micro-benchmark of the write path exists, though [F8](../features/purpose-built-workloads.md) built the standalone binary that would host one |
| ~~O34~~ | ~~**none yet**~~ ~~built and not yet captured~~ `macro/conf/storage/latency_buffer/r50/w8192/*` and `.../w65536/*` ([F22](../features/row-size-benchmarks.md)). **Captured, and it settled the entry**: 1.22× at 64 KiB rows on disjoint intervals against 1.06× at the reference cell — and it corrected the shape, because crossing the buffer threshold at 8 KiB bought nothing while 8–32 records per buffer bought 6%. The sweep that could not see this now can, and the entry it settled has been **acted on** ([F23](../features/self-sizing-staging-buffer.md)). The same arms re-judged the fix, in `f23-staging-buffer`, and the `w65536` rungs **converged**: 1.225× of spread became 1.010×, which is a sweep whose knob is now a floor under a ceiling having less to say the wider the rows get — the shape of a knob that stopped mattering |
| O35 | ~~none~~ ~~built, not captured~~ `macro/grid/depth/1/<width>` against the `r50` width sweep ([F22](../features/row-size-benchmarks.md)). **Captured, and it came back negative.** The test was the entry's own: a p99 that collapses at one outstanding query is a queue rather than a cost inside the relay. It collapses — 1.3–2.5× at every width against 37–52× at depth 32 — so the entry lost its evidence and left the queue |
| O36 | none — `macro/fanout/*` drives the many-partition path this entry is *not* about, and no isolated bench reaches a single-partition get. The table-layer bench O5, O12 and O13 want would cover it |
| ~~O37~~ | ~~none — the client's socket read is measured by nothing. `wire_codec/width/response/decode` starts *after* the read this entry is about.~~ — **built**, as `wire_codec/width/response/body/{zeroed,uninit}` ([F25](../features/read-buffers-are-filled-not-zeroed.md)), and the entry is **done**. A stage capture would place it in `net_in`, which is still true and is why one was never going to settle it: so is the whole of the server's socket read |
| O38 | `macro/transport/stream/*` against `macro/transport/stream_unordered/*` — the unordered mode never reorders, so the pair is a control with the entry's cost in one half and not the other. **Built and captured**, but at one row width, so the per-byte half of it is invisible |
| O28, O30, O31 | ~~none — **the client is not instrumented at all**. No `tracing` span, no `hotpath` scope, and no workload that isolates it.~~ **False against a committed artifact.** `shoal-client/src/client.rs` carries eleven instrumentation sites — `#[instrument]` spans on `connect_to`, `send`, `send_stamped` and `ShoalQueryStream::send`, and `hotpath::measure` on those plus `track_response`, `read_frame` and both `next` implementations — and `f22-row-size.hotpath.json` reports five of them: `read_frame` at 200,022 calls, `next` at 200,001, `send` at 2,001, `connect_to` at 35, `track_response` at **2**. What is still missing is the **subtraction**: a macro sample bounds client and server together and nothing separates them, and no workload isolates the connect path (O30). **And the scope O28 asked for does not measure O28**: `track_response` is entered twice in a run of 200,000 queries, so whatever it wraps, it is not the per-query double guard the entry is about |

> This table previously claimed that `partition_sorted/insert` and `get_key` adjudicated **O5**,
> and that `seek_bytes/*` adjudicated **O12** and **O13**. ~~It was wrong about all three.~~ Those
> benchmarks construct a `SortedPartition` directly (`shoal/benches/partitions.rs`) and never build
> a `PersistentSortedTable`, which is where all three entries live — the `partitions` and `blocked`
> maps, `to_blocked`, and the quadratic loop are in `persistent/sorted.rs` and
> `shared/queries/sorted.rs`, none of which those benches reach. `seek_bytes/new` measures
> `SeekBytes::new` and nothing around it. **The three cheapest entries on this page were the three
> whose evidence was furthest away**, and the table said the opposite.

> **What F8 changed, and what it did not.**
> [F8](../features/purpose-built-workloads.md) built `macro/fanout/{resident,evicted}/n` over
> *n* ∈ {1, 2, 4, 16, 64, 256} — a get over *n* partition keys against both a resident table and
> one that has to be read. That is the shape [TODOs](todos.md) asked for, and it needed no glommio
> executor inside criterion, because driving `PersistentSortedTable::get` through a live server
> does not need one.
>
> It adjudicates **O13's question** and not **O13's cost**. Every sample includes the wire, the
> routing, `split_by_shard`, the response merge and the client, so the absolute number is not a
> cost of the table method. But a quadratic per-partition term bends the curve against a flat
> control at *n* = 1 whatever constant overhead sits on top of it.
>
> **The first full capture does not settle it.** `f8-powersave` puts the median below the chord at
> both *n* = 16 and *n* = 64, which is the right sign, but the marginal cost between adjacent
> points — 0.91, 0.64, 1.11, 0.83, 1.12 µs — does not rise monotonically and is consistent with
> noise around a straight line. A smoke-scale run had suggested a clean rise off forty samples and
> did not survive contact with the full one, which is worth recording as a caution about reading
> smoke runs rather than as evidence about O13.
>
> **O5 and O12 are not touched**: neither is about how cost scales with the partition count, so
> neither shows up as a bend.
>
> The isolated, criterion-sampled bench remains unbuilt and remains the thing that would settle
> all three.

---

## Read path

### ~~O1. Queries are fully deserialized on arrival~~

**Done**, by [F26](../features/archive-routed-requests.md). The coordinator no longer deserializes
anything: it validates the bundle once, reads the partition keys and limit straight out of the
archive, and hands each destination shard the buffer itself as a shared `Bytes`. The shard that
answers a query is the shard that turns it back into one.

**The entry understated it, and the way it did is the useful part.** O1 counted one copy per
query — the deserialize. There were two on every write, because `split_by_shard`'s write arms end
in `self.clone()` and `SortedQuery::Insert { key, row }` carries the row. So an insert's row was
deserialized out of the archive and then deep-copied again, both times on core 0. An entry filed
by reading one function found the cost that function pays and missed the one the function it calls
pays, which is an argument for walking the callees when filing rather than for filing less.

**Two things it got right that were worth the wait.** The obstacle it named was the real one —
`ServerMsg::Query` had to give up its owned `QueryKinds`, and that is exactly what the fix does.
And the machinery it pointed at, `ShoalDatabase::unarchive_queries`, was indeed what this needed;
it had been sitting callerless since it was written. It became `unsafe fn` on the way, because as
a *safe* fn wrapping `rkyv::access_unchecked` it let any caller hand it any bytes — which is a
defect the entry did not notice while quoting it as ready to use.

**Not closed: the table layer still executes against owned queries.** The remaining copy is one per
query rather than two, and it is paid on the shard that reads the row rather than on the
coordinator, but it is still paid. Executing against `&ArchivedQueryKinds` reaches every table
method and the derive's filter and update codegen, and it is filed in
[TODOs](todos.md) rather than kept here, because it is a different entry: `XL` rather than `L`, and
with a lower ceiling than it looks, since an insert needs an owned row for its partition map
whatever the query layer does.

**Sequencing note, now moot.** The entry asked for this to be taken together with
[D2](../direction/framing.md) to avoid two visits to the same code. D2 landed as
[F10](../features/framing-and-protocol-evolution.md) before this was picked up, so the two visits
happened anyway — and the second one was cheaper for it, since F10 is what built the `wire_codec`
benchmark this was blocked on.

The original entry follows.

| | |
| --- | --- |
| **Rank** | ~~**C1** — blocked on a design pass~~ — **done**, [F26](../features/archive-routed-requests.md) |
| **Impact** | **Measured per byte**, argued per call — `request/decode/deserialize` grows ×61.5 and `request/decode/access` ×171.5 over 64 B → 64 KiB, against a header-decode control flat to a quarter of a percent. The request half is the smaller one: the response's decode grows ×432.8 |
| **Difficulty** | L — the `BytesMut` has to survive as far as the shard that executes the query |
| **Depends on** | ~~A `wire_codec` bench~~ (built, [F10](../features/framing-and-protocol-evolution.md)); `ServerMsg::Query` giving up its owned `QueryKinds` |
| **Blocks** | nothing |
| **Tradeoff** | Contained — a lifetime on the query type, not a format change |
| **Benchmark** | `wire_codec/request/decode`, which runs the validated `access`, the unchecked `access_unchecked` and the full `deserialize` as three separate functions at 1, 10 and 100 queries per bundle — so the gap between the second and the third is what this entry is worth. **Plus `wire_codec/width/request/decode/*`** ([F22](../features/row-size-benchmarks.md)), which sweeps the same three at five row widths and is the half that grows in what the caller controls. Both captured in `f22-row-size` |

```rust
// load our arhived query from buffer
let archived = Queries::access(&data)?;
// deserialize our queries
let queries = <Queries<D::ClientType> as RkyvSupport>::deserialize(archived)?;
```

`shard.rs:1182-1184`, `Shard::handle_client`

Every `String`, `Vec`, and filter in every query of the bundle is allocated and copied out of a
buffer that already holds them in a readable layout. This branch is named for making *responses*
zero-copy; the request half was not converted.

The machinery for it already exists and is unused: `ShoalDatabase::unarchive_queries`
(`shoal-core/src/server/database.rs:98`, `ShoalDatabase::unarchive_queries`) returns `&ArchivedQueries` via `access_unchecked` and has no callers.

The obstacle is real, though, and worth stating: `send_to_shard` consumes the queries by value
(`shard.rs:1061`, `Shard::send_to_shard`) and `ServerMsg::Query` carries an owned `QueryKinds` (`messages.rs:159-163`), so
this is not a call-site swap. It needs the archived form to survive as far as the shard that
executes the query, which means the `BytesMut` has to travel with it.

**Sequencing, filed while writing [Direction](../direction/overview.md).** This is not a format
change and does not need [D2](../direction/framing.md) — but D2 *is* a format change, it rewrites
both read loops, and ~~it is the point at which the server's `BytesMut::zeroed(len)` gets replaced
anyway~~ — the zeroing was replaced ahead of it, by
[F25](../features/read-buffers-are-filled-not-zeroed.md), so what D2 now finds there is a
`RequestBody` whose invariant it has to keep rather than a buffer to fix. Taking this in the same
pass still costs one visit to that code instead of two, and the `wire_codec` bench both are blocked
on is the same bench.

**This cost is proportional to the row, not constant.** It was filed against the reference cell's
1 KiB rows, where it is small. The [row-size sweep](../performance/row-size.md) is where it stops
being small: a 4 MiB bundle is 4 MiB of `String` and `Vec` allocated and copied out of
a buffer that already holds them. Its *Impact* grade should be read as **Asymptotic** in the row width —
a quantity the caller chooses — rather than as the *Argued* constant above. See
[Row size and what it costs](../tables/row-size.md#the-payload-is-walked-about-six-times-per-round-trip).

### O2. Every returned row is copied at least twice — ~~*the resident half is done*~~ **done**

**Done**, in two halves: the resident one by [F27](../features/grouped-responses.md), and the
archived one by [F28](../features/rearchived-rows.md), which was filed as
[O40](#o40-a-row-read-out-of-an-archive-is-materialized-before-it-is-re-serialized) in between so
that the open remainder could not be rediscovered inside this entry.

**The resident half.** A get that named no projection and read only resident partitions no longer
copies its rows at all on the way out. The reply is serialized from the rows the partition is
holding, through a `RowRef<'a, T>` whose archived type *is* the row's archived type, so the bytes
are identical to what the copying path wrote and no wire version had to move for it. The claim is
a count and is tested as one: a resident unprojected scan of three rows copies **zero** of them,
against a projected control that builds all three.

**The archived half.** A partition read from disk stays an archive, and what it holds is
`Archived<T>`. rkyv has no `Serialize` for an archived value back into its own layout, so
[F28](../features/rearchived-rows.md) generates one — a mirror per row type, emitted field by field
against rkyv's own archived struct, with a **per-field** fallback for a type the derive cannot see
inside so that no schema is refused and no row loses more than that one field costs. The same count
test says so: an archived unprojected scan of three rows now builds **zero** of them, against a
projected control that builds all three, on both tables.

**What is still copied, and it is no longer this entry.** A projection is a strict subset of its
row and has to be built whatever its partition is held as. A share of a split get is owed to
another shard, which has to merge it. And a get that *parked* on a disk read copies on its replay —
filed as [O42](#o42-a-get-replayed-after-a-disk-read-copies-rows-its-partition-is-now-holding),
because it is a property of parking rather than of archives.

~~**And one thing neither half reached, which is the finding that matters.**~~ **Reached now**, by
[Resolved #80](resolved/never-flushed-partitions.md). The sorted table did not take the new path
at all, because `check_disk` was set when a partition was created and nothing cleared it when
storage reported there was never anything on disk to read. So a sorted partition that had only
ever been written to was judged non-resident for ever, and refused the borrowing path correctly
but permanently. Found by probing the path rather than by reasoning about it — both paths answer
identically, so nothing failed. **The unsorted table always took it**, throughout its integration
suite.

**The archived half is now measured**, by `f28-rearchive`: `partition_sorted/maybe_loaded/get_all`
fell **95.5%** at 1024 rows and **95.8%** at 4096, against a `build_all` arm in the same build that
holds the old behaviour at 53.55 µs and 215.1 µs. Writing the reply out of an archive rather than
copying the rows first is **5.8×** (38.9 µs against 224.2 µs at 4096 rows). Together that is about
**9× on the whole answer path** of a wide archived get. It cost something, and that is filed as
[O43](#o43-a-borrowed-row-costs-a-discriminant-it-usually-does-not-need) rather than netted off
here.

**The resident half is still not measured end to end.** The count
tests are over `RowSink` rather than over a running server, and no *macro* capture has been taken
since the sorted table became eligible — which is precisely the capture
[F27](../features/grouped-responses.md) said would show the feature working, and predicted would
show nothing while item 80 stood.

The rest of this entry stands as written, and describes what the copies *were* — the difficulty and
tradeoff rows in particular, which are what the change proved wrong:


| | |
| --- | --- |
| **Rank** | **C1a**, with O18 — the largest read-path win, and the largest change |
| **Impact** | **Measured per byte**, argued per row — the response codec grows ×432.8 on decode and ×72.2 on encode over 64 B → 64 KiB. And the `r100` sweep says the read path owns the wide end of the axis: at 4 MiB a pure-read mixture runs at 0.3% of its own 64 B rate against a pure write's 0.9% |
| **Difficulty** | ~~**XL** — `ResponseAction::Get` reaches the wire format and the client~~ **M, twice.** `ResponseAction::Get` never had to change: a reply written out of borrowed or archived rows archives as the same bytes as one written out of owned rows |
| **Depends on** | O18, which changes the same shape; ~~a `wire_codec` bench~~ (built, [F10](../features/framing-and-protocol-evolution.md)) |
| **Blocks** | O18 |
| **Tradeoff** | ~~**Major** — a wire-format break, and `FromShoal::retrieve`'s signature with it~~ **None.** There was no format break: the bytes are identical either way, `PROTOCOL_VERSION` did not move, and `FromShoal::retrieve` kept its signature. F10's version byte and schema fingerprint went unused by this after all |
| **Benchmark** | `partition_sorted/archived/walk_all` and `get_all` bound the copies; `wire_codec/response/encode` and `/decode` at 16, 256, 1024 and 4096 rows are the wire half. **Plus `wire_codec/width/response/*`** at five row widths ([F22](../features/row-size-benchmarks.md)), which is the per-byte half and the steepest curve in the micro layer. Captured in `f22-row-size` |

`SortedPartition::get` copies out of the `BTreeMap`:

```rust
found.push(P::from_row(row));
```

`tables/partitions.rs:585`, and `:293` for unsorted

The archive path is worse — it materializes an owned value from bytes per row
(`tables/partitions.rs:1092`, and `:363` for unsorted):

```rust
found.push(P::from_archived(archived));
```

Then `Shard::reply` serializes the whole `Vec<T>` back into bytes (`shard.rs:1212`, `rkyv::to_bytes`). A read served
from an `Accessible` partition therefore goes **bytes → owned rows → bytes**, and a read served
from memory goes **rows → cloned rows → bytes**.

~~The response type is what forces it: `ResponseAction::Get(Option<Vec<T>>)`
(`shoal-proto/src/shared/responses.rs:89`) can only hold owned rows.~~ **This was the mistake in
the entry, and it is what mis-tiered it.** `Vec<T>` is generic, and `T` does not have to be an
owned row: [F27](../features/grouped-responses.md) instantiates it at `RowRef<'a, R>` and
[F28](../features/rearchived-rows.md) at the archived variant of the same enum, both of which
archive as `<R as Archive>::Archived`. Nothing about the response type had to change, and so
nothing about the wire format did.

**Narrowed, not closed, by [F2](../features/projections.md).** The two lines above used to read
`found.push(row.clone())` and `let loaded = R::deserialize(row).unwrap(); found.push(loaded)`;
they are now `P::from_row` and `P::from_archived`, where `P` is what the get asked to be answered
with. A get that named a projection copies only the fields that projection declared, so the archive
path materializes a smaller owned value and the wire carries less. A get that named none still
copies the whole row twice — the identity projection is exactly the two lines above — so the shape
of this entry is unchanged and only its magnitude moved.

~~**A third entry now wants the same flag day.**~~ **There was no flag day.** This and O18 were
believed to have to land together to avoid paying the wire break twice
([dependency edges](#dependency-edges)); they did land together, in
[F27](../features/grouped-responses.md), and broke nothing, so
[D2](../direction/framing.md) is now the *first* break rather than a third. The paragraph is kept
because the reasoning is right about breaks that are real — it was simply applied to one that was
not. As written: **The expensive part of a wire-format change is
the flag day, and it is paid per break rather than per field** — so if D2 is taken first and these
two later, the cost is two. Whether they can realistically be designed together is the open
question, since D2 is a header change and these are a payload change; but the sequencing decision
should be made deliberately rather than by whichever is picked up first.

**This cost is proportional to the row, not constant.** It was filed against the reference cell's
1 KiB rows, where it is small. The [row-size sweep](../performance/row-size.md) is where it stops
being small: two copies of a 4 MiB row is 8 MiB of memory traffic for one get, and the
archive path's `from_archived` materialization is a third.

**The stage layer now names both copies, and they are the two fastest-growing stages on the read
path.** `f24-routing` profiled `macro/grid/unsorted/r50/{1024,8192,524288}` with a join on every
record, which is what [Resolved #76](resolved/stage-join.md) had to be fixed for. Over 1 KiB →
512 KiB, at the p50 of a get:

| Stage | 1 KiB | 512 KiB | Growth | Share of a 512 KiB get |
| --- | ---: | ---: | ---: | ---: |
| `reply_serialize` — `rkyv::to_bytes(&response)` | 364 ns | 86.8 µs | **×238** | 21.6% |
| `execute` — `P::from_row` out of the partition | 826 ns | 54.1 µs | **×65** | 13.5% |
| `socket_write` | 12.3 µs | 127.0 µs | ×10.3 | 31.6% |
| `net_out` | 4.56 µs | 50.8 µs | ×11.1 | 12.6% |
| *whole get* | 36.9 µs | 401.8 µs | ×10.9 | — |

**This entry's two copies are 35% of a wide get**, and they are the only two stages growing faster
than the query around them — everything else on the path grows at or below the ×10.9 the whole query
does. That is a sharper statement than the `r100` sweep could make: that said the read path owns the
wide end of the axis, and this says which two stages inside it, by name, with the rest of the
pipeline as the control. Its *Impact* grade should be read as **Asymptotic** in the row width —
a quantity the caller chooses — rather than as the *Argued* constant above. See
[Row size and what it costs](../tables/row-size.md#the-payload-is-walked-about-six-times-per-round-trip).

### ~~O3. Every archived read is fully validated, inside a tracing span~~

**Done, in the narrow form**, by [F4](../features/validated-archives.md), together with
[O23](#o23-a-cold-get-of-one-row-validates-the-whole-partition-it-landed-in) as this page said it
had to be. A partition read off disk is validated once, when the read lands, and held as a
`ValidatedArchive` that carries that fact; the thirteen `access(read).unwrap()` sites on the
`MaybeLoaded::Accessible` arms became `read.archived()`. `SeekBytes` took the same treatment, so a
sort key is validated once per query rather than once per key per partition.

The original entry read:

> **Take the narrow form first.** Validating once when a partition is read off disk, and holding the
> validated form, removes the per-get walk without a single `unsafe` and without depending on
> checksums — and O23's measurement says that is where nearly all of the cost is. `access_unchecked`
> is a second, separable decision; the precedent for it already exists in the tree, at
> `shared/traits.rs` for queries and in `sorted.rs` for intent replay, both on data this process
> wrote moments earlier.
>
> ```rust
> #[instrument(name = "RkyvSupport::access", skip_all, err(Debug))]
> fn access(raw: &[u8]) -> Result<&<Self as Archive>::Archived, rkyv::rancor::Error> {
>     rkyv::access::<<Self as Archive>::Archived, rkyv::rancor::Error>(raw)
> }
> ```
>
> `shared/traits.rs:62-77`
>
> `rkyv::access` is the *checked* entry point: it runs `bytecheck` over the whole buffer, O(bytes),
> every call. The `#[instrument]` adds a span creation and enter on top of that.
>
> The bytes were written by this process and read back from a file it owns, so they are validated
> once per read from disk at best and once per *query* as it stands. Validating at load and using
> `access_unchecked` afterwards removes both the walk and the span from the read path — at the cost
> of making [archive checksums](todos.md#archive-checksums) matter more, since validation is
> currently the only thing standing between a corrupt archive and a bad pointer.
>
> This is the entry with the best ratio of cost removed to code changed.

It was right about the ranking, right that the narrow form was the one to take, and right that
`access_unchecked` everywhere is a separate decision — which is **still not taken**. It ~~still
depends on~~ no longer waits on [archive checksums](todos.md#archive-checksums), which
[F44](../features/repair.md) delivered: a format 2 record is verified against its checksum
before rkyv sees it, so the validation is now the *second* check on the bytes rather than the
only one. What still argues against dropping it is that a checksum proves the bytes are the
ones the compactor wrote, not that the compactor wrote a valid archive of this row type, and
that every format 1 archive is unverified until archive compaction rewrites it.

**It was wrong about `unsafe`, and that is the part worth keeping.** ~~"without a single
`unsafe`"~~ — there is no such form. `rkyv::access` returns a reference *into* the buffer, so
holding "the validated form" means holding a reference beside the thing it borrows from, which is
self-referential. What is holdable is the *fact* that validation happened, and reading through that
fact is one `unsafe` block behind a private constructor. Every byte is still validated, exactly
once, by the same validator. See
[F4's invariants](../features/validated-archives.md#invariants-to-uphold) before touching it.

The `#[instrument]` was kept rather than removed: it now fires once per partition load, which is
where a span belongs.

### O5. The hottest maps use SipHash

| | |
| --- | --- |
| **Rank** | **A5** — near-free, do it whenever the surrounding code is open |
| **Impact** | Argued — one SipHash per query at minimum, more on a parked one |
| **Difficulty** | S — a type annotation |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | none — the `partition_sorted/*` benches never build a `PersistentSortedTable` |

`partitions: HashMap<u64, MaybeLoaded<..>>` and `blocked: HashMap<u64, ..>`
(`.../persistent/sorted.rs:142`, `:167`, `:238`, `:257`; `.../persistent/unsorted.rs:95`, `:113`,
`:184`, `:201`) all use std's default hasher. `partitions` is looked up at least once per query.

Two more have joined them since this was filed, and both are keyed by ~~`(Uuid, usize)`~~ a
`ParkKey` - client, id, index and attempt since
[Resolved #123](resolved/parked-get-key.md) - rather than by a `u64`: ~~sixteen~~ forty-eight
bytes of SipHash instead of eight: `PendingGets::parked`
(`.../tables/persistent.rs`) and `pending_exists` (`.../persistent/sorted.rs`). They are
touched only by a query that parked on a disk read, which is the path that is already waiting, so
they are the less interesting half of the entry.

The LRU sitting beside them already uses `BuildHasherDefault<GxHasher>` (`shard.rs:320`, and `shared/traits.rs:307`),
and `gxhash` is already a dependency, so this is a type annotation rather than a change.

Since F87 `partitions` is a `ResidentPartitions`, a map a tablet (`tables/resident.rs`), and each
tablet's map still uses std's hasher. The keys are hashes already, but they are not a reason to
reach for an identity hasher: every key of one tablet shares its top twelve bits, which is where
hashbrown takes its control byte from, so an identity or a rotation would put a tablet's keys under
one tag. `GxHasher`, as the LRU has, is still the annotation.

### O12. `to_blocked` clones the whole filter set per blocked partition

| | |
| --- | --- |
| **Rank** | **A4**, beside O13 — same function, same loop |
| **Impact** | Argued — one filter-set clone per cold partition named |
| **Difficulty** | S — an `Rc`/`Arc` around the filters, or a borrowed narrowed query |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | none — needs the table-layer bench |

`SortedGet::to_blocked` (`shared/queries/sorted.rs:445`) calls `for_partitions` (`:422-443`), which
clones `sort_select` and `filters` into the narrowed query, and `get` calls it once for every
partition that has to be read from disk (`.../persistent/sorted.rs:617`). A get across 100 cold
partitions makes 100 copies of the same filters and the same selection, all of which are then held
in `blocked` until the loads land. A range clones two bounds rather than a key set, so it is the
cheaper of the two selections to copy — but the filters dominate either way.

`SortedExists::to_blocked` (`:516`, calling `:496-514`) and the unsorted twin
(`shared/queries/unsorted.rs:165`, `:207`) have the same shape, reached from
`.../persistent/sorted.rs:713` and `.../persistent/unsorted.rs:570`.

### O13. A multi-partition get is quadratic in the partitions it names

| | |
| --- | --- |
| **Rank** | **A4** — the best difficulty-to-argument ratio on the page |
| **Impact** | **Asymptotic** — O(n²) in *n*, the partition count a caller sets directly |
| **Difficulty** | S — a rank index on `PendingGet`, and a running count in `filled_before` |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | ~~none — needs the table-layer bench~~ `macro/fanout/{resident,evicted}/n` since [F8](../features/purpose-built-workloads.md), which shows the curve bend but not the isolated cost — see [the table above](#which-entries-a-benchmark-can-currently-adjudicate) |

**This entry was filed against code that has since moved, and it came out broader.** It used to
read — and, like every quoted original on this page, **its line numbers point at code that is no
longer there**:

> ### ~~O13. `blocked.retain(..)` runs inside the per-key loop~~
>
> `.../persistent/sorted.rs:424`, `:473`, `:630` — a linear scan of the blocked list per partition
> key, making a get over *n* keys O(n²). Small *n* today, but *n* is the number of partitions a
> single query names, which is the one thing a caller controls directly.

Two of those three sites are gone, and the surviving `blocked.retain` is not on the get path at
all. What is left, and what was found in its place:

| Where | Per key | Reached by |
| --- | --- | --- |
| `PendingGet::rank` — `keys.iter().position(..)` (`.../tables/persistent.rs:58`) | scan of every key the get named | **every** multi-partition get |
| `PendingGet::filled_before` — walks `slots[..rank]` (`:93`) | scan of every slot before this one | every multi-partition get **with a limit** |
| `blocked.retain(..)` (`.../persistent/sorted.rs:727`) | scan of the keys still outstanding | an `exists` replayed after a disk read |

So the quadratic term did not go away when [items 26 and 39](resolved/partition-order.md)
introduced slot-based gathering — it moved from the blocked list into `PendingGet`, and **widened
in the process**. The old shape cost O(n²) only on a get whose partitions were being read from
disk; `rank` is called once per key on the resident path too, so every multi-partition get pays it
now, and a limited get pays `filled_before` on top. That is worse than what was filed, on a path
that is not waiting for anything.

It is still small *n* today and still O(n²), and *n* is still the one quantity a caller controls
directly — which is the argument for fixing it while it is cheap. `PendingGet` already owns `keys`
and `slots` side by side, so a `HashMap<u64, usize>` built once in `new` answers `rank` in O(1),
and carrying a running row count answers `filled_before` the same way.

**Filed on the way:** the entry's original claim is now false as written, which is why the old text
is kept above rather than edited in place. Nothing here is a defect — a quadratic term in a small
*n* is a cost, not a bug — so it stays on this page rather than moving to
[Known Issues](known-issues.md).

### ~~O19. A wanted sort key is re-archived for every archived partition it is sought in~~

**Done**, by [F1](../features/sort-key-ranges.md). `MaybeLoaded::seek_archived` used to serialize
and validate the key it was looking for once per key per partition, so a get naming *k* sort keys
across *p* archived partitions did that *k × p* times for *k* distinct values.

`SeekBytes` (`.../tables/partitions.rs`) now owns the archived forms of a query's keys and bounds,
and `PersistentSortedTable::get`/`exists` build it **at most once per execution** — lazily, on the
first partition actually being read in place, so a get every one of whose partitions is resident
still builds none of it. Serialization is down from *k × p* to *k*; validation is still per
archived partition, because holding a `&Archived<Sort>` across the loop would need a
self-referential struct.

Kept here rather than deleted because the shape it settled on is the one an equivalent change
elsewhere should copy: bytes in the carrier, references built at the point of use.

### O20. A sort-key get reads a partition it may not need

| | |
| --- | --- |
| **Rank** | **Tier D — declined.** Not on difficulty; on determinism |
| **Impact** | Argued — saves a whole archive read, but only when the *entire* key set hits in memory |
| **Difficulty** | M |
| **Depends on** | a `routing` bench; the invariant in [item 8](resolved/sort-keys.md#invariants-to-uphold) |
| **Blocks** | nothing |
| **Tradeoff** | **Major** — makes query cost depend on residency, turning a reproducible latency into a flaky one |
| **Benchmark** | none — `routing` is unbuilt, and no bench varies residency |

An in-memory row or tombstone shadows whatever an archive holds for the same key
(`SortedPartition::merge_from_disk`), so a get whose named sort keys are *all* resolved in memory —
as live rows or as tombstones — could answer without reading the partition at all, even with
`check_disk` set. The read is currently unconditional, which is deliberate: see the invariant in
[item 8](resolved/sort-keys.md#invariants-to-uphold). Recorded here rather than lost, with two
warnings attached. It pays only when the *whole* key set hits, and it makes the cost of a query
depend on what happens to be resident, which is the kind of thing that turns a reproducible
latency into a flaky one.

**It does not extend to a range.** A key set can in principle be checked off; a range cannot,
because there is no way to know that the rows in memory are *all* of the rows in that span without
reading the archive that might hold more. Ranges made this optimization strictly narrower rather
than more attractive — see [F1](../features/sort-key-ranges.md#invariants-to-uphold).

---

### ~~O18. The gathered reorder rehashes every row's partition key~~

**Done**, by [F27](../features/grouped-responses.md), together with the resident half of
[O2](#o2-every-returned-row-is-copied-at-least-twice--the-resident-half-is-done-done) as this page said it had to be. A get's
answer carries an index of the partitions its rows came from, so the shard collecting the shares
of a split get ranks the **groups** — as many lookups as the query named partitions — instead of
hashing every row's partition key. Nothing is hashed there at all now.

The shape the entry proposed is not quite the shape that was built, and the difference is the
whole reason it was cheap. It suggested a share carry `Vec<(u64, Vec<T>)>`; what landed is a flat
`Vec<T>` beside a `Vec<RowGroup>` index. Both carry the same information. The nested one would have
changed the payload a client walks from an `ArchivedVec<Archived<T>>` into a vec of vecs, rewriting
all sixty-eight `access::<T>()` call sites in the tree; the flat one leaves every one of them
untouched, because `ShoalResponse::access` reaches into `.rows` and keeps its signature. The entry
graded itself **XL** on the strength of that rewrite. It was **M**.

**What it unblocked is worth more than what it saved.** `order_by_partitions` no longer needs
`T: PartitionKeySupport`, and that bound was the only reason a projection had to carry its table's
partition key — a constraint [F2](../features/projections.md) recorded as a limitation and could
not lift on its own. ~~A projection of a title alone is now expressible.~~ The derive kept refusing a
projection of a title alone until [Resolved #365](resolved/projection-without-its-partition-key.md),
which is when it became expressible.

The original entry read:


| | |
| --- | --- |
| **Rank** | **C1a**, with O2 — the same shape, so the same change |
| **Impact** | Argued — one gxhash per row of a split query |
| **Difficulty** | **XL** — a grouped share is a wire-format change |
| **Depends on** | O2; ~~a `wire_codec` bench~~ — built ([F10](../features/framing-and-protocol-evolution.md)), and it does not reach this entry. See the Benchmark row |
| **Blocks** | [F2](../features/projections.md#limitations) — a projection must carry its partition key only because of this |
| **Tradeoff** | **Major** — wire format, shared with O2 |
| **Benchmark** | ~~none — `wire_codec` is unbuilt~~ ~~**Uncovered, not unbuilt.**~~ **Built**, by [F27](../features/grouped-responses.md): `wire_codec/response/gather/{hash,groups}` runs both shapes in one build over 1024 rows swept across 1 → 256 partitions. It says the entry had the axis right and the direction wrong — the win is ×15.8 at four partitions and ×1.16 at 256, because ranking groups only beats ranking rows while there are many fewer groups than rows. Captured as `f27-grouped-responses` and again as `f27-row-sink`, which agree to within a percent on these arms |

`ResponseAction::order_by_partitions` (`shared/responses.rs:109`) sorts the merged rows of a split
query by where their partition was named. A `Response` carries rows and nothing else, so the only
way to ask a row which partition it came from is to hash its partition key again:

```rust
rows.sort_by_cached_key(|row| ranks.get(&row.get_partition_key()).copied().unwrap_or(usize::MAX));
```

`sort_by_cached_key` keeps that to one hash per row rather than one per comparison, and for a
string partition key a gxhash over the field is cheap next to the row clone that already happened
to get here. Still, the information was known and thrown away: every shard produced its rows
grouped by partition already, in the right relative order.

Two ways out, both bigger than they look. A k-way merge over the shares by partition rank would
be `O(n)` with no hashing, but `merge` is called pairwise as shares arrive rather than once at
the end, so it means buffering the shares and merging them together. Alternatively a share could
carry its rows grouped — `Vec<(u64, Vec<T>)>` rather than `Vec<T>` — which removes the question
entirely, at the cost of a wire format change that lands on the same `ResponseAction::Get` shape
**O2** wants to change for a different reason. Worth doing with O2 rather than before it.

[F2](../features/projections.md) added a second argument for the grouped share. A projection has to
carry its table's partition key for no reason other than this rehash, which is a real constraint on
what a projection is allowed to leave out — a projection of a title alone is not expressible. Taking
this entry would lift that requirement as well as removing the hash.

---

### ~~O23. A cold get of one row validates the whole partition it landed in~~

**Done**, by [F4](../features/validated-archives.md), as one unit with
[O3](#o3-every-archived-read-is-fully-validated-inside-a-tracing-span). This was never a separate
entry — it was O3's measurement, and it is the reason O3 was taken before anything else on this
page.

The first entry here that was found by measurement rather than by reading, and it is worth keeping
for what the measurement said:

| Partition rows | Access, then project one row |
| --- | --- |
| 16 | 158 ns |
| 256 | 1.93 µs |
| 1,024 | 7.89 µs |
| 4,096 | 31.0 µs |

Linear in the partition, for a query whose answer is one row — the same shape
[F1](../features/sort-key-ranges.md) removed from the *resident* path, still present on the archived
one. `partition_sorted/get_range_64` is flat at ~3.03 µs across those same sizes.

The entry closed with a warning that was worth having and turned out to matter:

> Worth confirming against a realistic row shape before acting: the benchmark rows are small, so
> this measures validator overhead per row at close to its worst ratio.

That is still true, and it bounds what F4 claims. The rows here are two short strings, so the
validator does the most work it can per byte of payload. On a wide row the same partition is more
bytes of payload and fewer relative pointers to check, and the ratio moves. What does not move is
the *shape*: the cost was per query and is now per read.

**A benchmark that reached the real code did not exist when this was filed.**
`archived/access_and_one_row` mimicked `MaybeLoaded::Accessible` by hand because that variant could
not be constructed outside a running server. `partition_sorted/maybe_loaded/*` is the group that
actually calls it, and `archived/*` and `codec/*` are kept beside it as controls — they exercise
`RkyvSupport::access` directly, which F4 did not change, so if they move the machine moved.

## Write path

### O4. `deep_size_of()` is a recursive walk called on every mutation

| | |
| --- | --- |
| **Rank** | **B2** — the entry whose *correctness* value exceeds its performance value |
| **Impact** | Argued, and discounted — the write path is [waiting on the device](../performance/baseline.md#profile--where-the-time-goes), not on this |
| **Difficulty** | M — 13 call sites, but they all want the same thing |
| **Depends on** | nothing |
| **Blocks** | [item 22](known-issues.md#22-size-accounting-inconsistencies) — the same edit settles it |
| **Tradeoff** | Contained — a row's size becomes state that can go stale, which is the thing to test |
| **Benchmark** | none; `partition_sorted/insert` covers the partition but not the accounting |

Ranked above the other write-path entries despite the profile, because it is the only one that
buys a correctness fix with the same edit. Take it for item 22 and treat the cost removal as
change left over.

It measures the whole object graph, so its cost is proportional to the row, not constant. Call
sites on the write path:

| Where | Calls per operation |
| --- | --- |
| `SortedPartition::insert` (`tables/partitions.rs:481`, `:487`) | Two — the new row and the one it replaced |
| `SortedPartition::update` (`:809`, `:813`) | Two — before and after |
| `SortedPartition::remove` (`:708`), `tombstone` (`:731`) | One |
| `UnsortedPartition::new` (`:228`), `update` (`:313`) | One — and `update`'s is a walk of the whole partition, not of the row |
| `merge_from_disk` (`:774`) | Every live row in the merged result |

Carrying a row's measured size alongside it would make all of these O(1). It would also settle
[item 22](known-issues.md#22-size-accounting-inconsistencies) — the mismatched bases between
`UnsortedPartition::new` and `update` exist precisely because the size is re-derived at each site
instead of being owned by one.

### O11. A fresh `AlignedVec` per write and per response

| | |
| --- | --- |
| **Rank** | **B4** — last in its tier, because the profile says its path is already waiting |
| **Impact** | Argued — one allocation and one extra copy per write and per response |
| **Difficulty** | M — rkyv can serialize into a caller-supplied buffer |
| **Depends on** | a storage write-path bench, which is [the biggest gap in the harness](todos.md#benchmark-coverage-the-harness-does-not-have) |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | ~~none usable yet~~ — **captured**, in `f24-routing`, the first capture taken with the repaired instrument ([Resolved #76](resolved/stage-join.md)). All four reports join completely. `client_serialize` grows **×503** over 1 KiB → 512 KiB on the write path and `reply_serialize` **×238** on the read path: this entry's two buffers are the two fastest-growing stages in the whole nineteen. What is still absent is a **write-path micro benchmark** that would say what reusing them is worth, as opposed to what they cost |

- `FileSystem::commit` (`.../fs.rs:368`) allocates via `RkyvSupport::serialize`, then copies the
  bytes a second time into the DMA buffer (`.../fs.rs:387`) — and hashes the whole record in
  between (`.../fs.rs:373`), so that one function walks the payload **three** times. The checksum
  is a separate pass only because the copy it could ride along with happens five lines later.
- `Shard::reply` (`shard.rs:1212`) allocates one per response.
- `Shoal::send` (`shoal-client/src/client.rs:1023`) allocates one per bundle on the **client** side,
  which this entry never mentioned and which is on the same round trip.
- `write_map_intent!` (`.../fs/compactor.rs:85`) allocates one per archive entry written, and
  `write_partition` (`:305`) allocates one per partition.

rkyv can serialize into a caller-supplied buffer, so all three could reuse one. `commit` is the
interesting one, because the destination buffer it copies into is already there — `prep` hands
back a `&mut [u8]` sized for the record (`.../fs/stream.rs:755-768`).

**This cost is proportional to the row, not constant.** It was filed against the reference cell's
1 KiB rows, where it is small. The [row-size sweep](../performance/row-size.md) is where it stops
being small: `commit` alone walks the record three times at 4 MiB — serialize,
checksum, copy into the DMA buffer — before the device sees a byte. Its *Impact* grade should be read as **Asymptotic** in the row width —
a quantity the caller chooses — rather than as the *Argued* constant above. See
[Row size and what it costs](../tables/row-size.md#the-payload-is-walked-about-six-times-per-round-trip).

### ~~O17. `handle_flushed` runs on every message~~

**Done**, by [F5](../features/flushed-sweep-gate.md). The shard sweeps its tables when a write has
landed or a log is due to rotate, and not otherwise: **711,638 calls became 21,279** over the same
workload, and the time in them fell from 1.344 s to 0.453 s summed across twelve shards.

The original entry read:

> | | |
> | --- | --- |
> | **Rank** | **A2** — the cheapest entry with evidence behind it |
> | **Impact** | **Profiled** — 705,886 calls, 1.8 µs each, 11% of wall clock |
> | **Difficulty** | S — a dirty flag, or gate it on `DataFlushed` having arrived |
> | **Depends on** | nothing |
> | **Blocks** | nothing |
> | **Tradeoff** | Contained — a compaction check is delayed by at most one message |
> | **Benchmark** | `hotpath` `shard::handle_flushed`; no micro-benchmark |
>
> **Why a `hotpath` number is enough here, when the page says it is attribution only.** The
> [caveat](../performance/baseline.md#profile--where-the-time-goes) is about *durations* —
> the instrumented binary perturbs them. The **call count** is not perturbed: 705,886 calls against
> 617,175 queries is a structural fact about the loop, and it is the part of this entry that matters.
> The 1.8 µs is the soft half of the claim.
>
> `shard.rs:844` calls it unconditionally each loop iteration — and `:852` again after the loop — and
> it reaches
> `tables.handle_flushed` → per-table `get_flushed` → `compact_if_needed`
> (`.../persistent/sorted.rs:1097-1116`).
>
> *(Those line numbers are the pre-F5 ones. The gate is now `shard.rs:980-983` and
> `get_flushed` is `.../persistent/sorted.rs:1172`.)* So every message pays a pass over every table, including
> every `DataFlushed` wakeup — of which there is one per completed write.

**It was right about the ranking and about the evidence, and wrong about the tradeoff.** The
"compaction check is delayed by at most one message" was accepted here and then not paid: rotation
is driven by bytes *accepted*, and the accepted byte count is two field reads away, so a synchronous
`compaction_due()` predicate keeps rotation firing on exactly the message it fired on before. That
mattered more than it looks — `build_pressured_config` forces rotation every few writes on purpose,
and a gate that let it drift would have changed what four eviction tests exercise while leaving them
green.

**It also missed half of its own cost.** The `#[instrument]` on `handle_flushed` created an INFO span
per call, and unlike everything else the profile attributes, *that* cost is in the uninstrumented
binary too. It is removed. The same reasoning applies to two more spans on hot paths and is filed as
[O25](#o25-two-instrument-spans-remain-on-per-query-paths).

### ~~O34. A record wider than the staging buffer defeats intent-log batching~~

**Done**, by [F23](../features/self-sizing-staging-buffer.md). `latency_sensitive.buffer_size` is now
a floor and a new `max_buffer_size` a ceiling, and between them `StreamWriter` sizes each staging
buffer to hold about eight of the widest record the last one held. The entry is kept because what it
got wrong is the useful part: it described a step and the behaviour is a slope, and that correction
is what decided the fix. A bundle of 128 rows of 8 KiB took 128 DMA writes and 128 DMA allocations
before the change and takes 16 after it. ~~**The capture has not been re-taken** — the prediction is
below.~~ **It has been**, as `f23-staging-buffer` at `57b44d7`: the same fifteen `latency_buffer` arms
re-run against the new writer, at **+22.0%** for the shipped floor on 64 KiB rows, with the sweep's
spread collapsing from 1.225× to 1.010×. The prediction below is kept beside what it predicted.

| | |
| --- | --- |
| **Rank** | ~~**A1** — the head of the queue. The only entry that moved from argued to measured with a contained fix~~ — done |
| **Impact** | **Measured** — **1.22×** across the sweep at 64 KiB rows (`256Ki` 2.46 ms against `4Ki` 2.82 ms, run intervals disjoint), against 1.06× at the reference cell. It grows with the row width, which is a quantity the caller chooses |
| **Difficulty** | S–M — `prep`, `write` and `alloc_buffer` are one file, but whether the buffer should size itself from observed records or stay a configured floor is a decision rather than a patch |
| **Depends on** | ~~a `latency_buffer` sweep taken at a width above the buffer~~ — **discharged** by `f22-row-size` |
| **Blocks** | any tuning advice about wide rows |
| **Tradeoff** | Contained if the fix is a larger default — padding on a partial flush, and a larger DMA allocation per shard. A self-sizing buffer is a behaviour change and needs the decision above. **It was the self-sizing buffer**, and the tradeoff it actually carries is the one the ceiling bounds: up to `write_behind + 1` buffers of `max_buffer_size` per table per shard |
| **Benchmark** | `macro/conf/storage/latency_buffer/r50/w8192/*` and `.../w65536/*`, the same five rungs above the staging buffer ([F22](../features/row-size-benchmarks.md)). **Captured**, and it corrected the shape of this entry as well as sizing it |

`StreamWriter::prep` flushes the staging buffer whenever the next record will not fit. **What it
allocated when this entry was filed and measured**, kept with its original line numbers the way this
page keeps every struck entry's original text (`.../fs/stream.rs:655-665`, now
`self.staging_target(size)`):

```rust
pub async fn prep(&mut self, size: usize) -> &mut [u8] {
    // if we don't have enough usable space then write our current buffer out
    if self.usable() < size + self.buff_pos {
        // we won't have enough space to write this new data to out buffer so get a new one
        // make this new buffer big enough for our next write or bigger
        let new_usable = std::cmp::max(self.default_buffer_size, size);
        // write but not sync our current buffer to disk
        self.write(new_usable).await.unwrap();
    }
```

and `write` then calls `alloc_buffer(new_usable)` (`:617`), a fresh `alloc_dma_buffer` sized to the
record. `default_buffer_size` is `align_up(max(conf.buffer_size, alignment), alignment)` (`:149`),
and the committed `shoal.yml` sets `latency_sensitive.buffer_size: 4096`.

So a table whose rows exceed about four kilobytes gets **one DMA write and one DMA buffer allocation
per insert**, and the group commit that amortizes the durability barrier across concurrent writers
has nothing left to group. ~~The transition is a step at the buffer size, not a slope.~~ **It is a
slope, in records per buffer** — see below.

~~**Why the sweep that names this setting says nothing about it.**~~ It was swept at
`macro/grid/unsorted/r50/1024` — 1 KiB rows against a 4096 byte buffer, which is the one width where
the setting cannot bite — and came back at 1.06× with a `yes` in the *Real?* column. **The same five
rungs now run at 8 KiB and 64 KiB** ([F22](../features/row-size-benchmarks.md)), and they settle it:

| Buffer | 1 KiB rows | 8 KiB rows | 64 KiB rows |
| ---: | ---: | ---: | ---: |
| `512` | 50,492 | 36,433 | 20,885 |
| `4Ki` | 53,285 | 36,465 | 18,537 |
| `16Ki` | 52,587 | 36,319 | 19,726 |
| `64Ki` | 53,222 | 38,419 | 20,535 |
| `256Ki` | 52,499 | 38,619 | **22,701** |

**The entry is confirmed and its shape is wrong.** Confirmed: the setting is worth 1.22× at 64 KiB
rows on disjoint run intervals, against 1.06× at the reference cell, so it does grow with the row
exactly as the entry claimed. Wrong: the gain is not at the threshold. At 8 KiB rows, going from a
buffer that cannot hold one record (`4Ki`) to one that holds two (`16Ki`) buys **nothing** — 36,465
against 36,319 — and the gain arrives only at `64Ki` and `256Ki`, where 8 and 32 records share a
write. What matters is how many records share an aligned write, not whether the record fits.

**This changes the fix, not just the description.** A larger default sized to "just above the widest
expected row" is the obvious patch and the measurement says it would buy nothing. The default has to
be a multiple of the row, or the buffer has to size itself from what it observes — which is the
decision in the *Difficulty* row, and it is now a decision with a number attached.

**It was decided as the self-sizing buffer** ([F23](../features/self-sizing-staging-buffer.md)). The
number this paragraph asked for became `TARGET_RECORDS_PER_BUFFER = 8`, taken from the rung where the
table above says the gain arrives, and the memory the *Tradeoff* row worried about became a
configured ceiling rather than an unbounded consequence. What the fix does **not** change is
anything above that ceiling: a 4 MiB row still gets one write and one allocation to itself, which is
this entry's mechanism still fully in force at widths the sweep never reached.

**Reproduced before it was fixed**, which this entry never was while it was open — it was filed from
source reading and sized by a capture, and neither of those is a reproduction.
`intent_log_batching::wide_records_share_an_aligned_write` sends one bundle of 128 rows of 8 KiB at a
4096 byte buffer and reads the shard's intent log back off disk:

```
128 rows were written in 128 flushes, which is one record per write
```

16 flushes afterwards, of eight records each, and 5.1% fewer bytes on disk because the per-record pad
regions are gone.

**Re-captured as `f23-staging-buffer`**, the same fifteen arms at `57b44d7` on a clean tree, and it
confirms the fix on the prediction written down before it ran — the `w65536` rungs converge at or
above the 22,701 that `256Ki` alone reached, the `w8192` rungs converge near 38,619, and the
reference cell does not move:

| Buffer | 1 KiB before | after | 8 KiB before | after | 64 KiB before | after |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `512` | 50,492 | 52,993 | 36,433 | 38,474 | 20,885 | 22,592 |
| `4Ki` | 53,285 | 53,156 | 36,465 | 38,497 | **18,537** | **22,619** |
| `16Ki` | 52,587 | 51,863 | 36,319 | 38,182 | 19,726 | 22,665 |
| `64Ki` | 53,222 | 52,551 | 38,419 | 37,768 | 20,535 | 22,813 |
| `256Ki` | 52,499 | 53,052 | 38,619 | 38,305 | 22,701 | 22,691 |

**The sweep's spread went 1.225× → 1.010× at 64 KiB rows**, 1.063× → 1.019× at 8 KiB, and
1.055× → 1.025× at 1 KiB. For the shipped `buffer_size: 4096` that is **+22.0%** at 64 KiB rows
(18,537 → 22,619, disjoint) and **+5.6%** at 8 KiB (36,465 → 38,497, disjoint), against −0.24% and
overlapping intervals at the reference cell.

**Read the shape rather than the headline.** The rungs that already held eight records did not move
— `256Ki` at 64 KiB rows went 22,701 → 22,691, and `64Ki`/`256Ki` at 8 KiB rows are flat or a shade
down — because at those widths the ceiling is what sizing resolves to anyway. The fix moved the bad
rungs up to the good ones and left the good ones alone, which is a floor replacing a fixed size and
not a general speedup. **The 1.22× this entry was ranked on was therefore real and is now
unavailable to tune for**: it was the distance between a badly set knob and a well set one, and
there is no longer a badly set setting of it at these widths.

The width axis corroborates the mechanism from the other side: over 1 KiB → 8 KiB the persistent
arms lose 31% of their throughput while the ephemeral arms — the same tables with `NoStorage` and
nothing else changed — lose 5%, and the `r0`/`r100` split says that octave is the **write** path
(58.8% of its own 64 B rate against the read path's 96.7%). See
[Row size and what it costs](../tables/row-size.md#the-intent-log-batches-fewer-records-as-rows-widen).

**What is still not measured** is the boundary itself. The fixed widths jump 1024 → 8192 with
nothing between them and the staging buffer sits at 4096 inside that gap, so a discontinuity there
would be invisible. Two arms at 2 KiB and 4 KiB would bracket it
([TODOs](todos.md#the-row-size-axis)).

---

## Recovery

### ~~O7. Startup reads the same archive once per update intent~~

**Done**, as a side effect of fixing [item 31](resolved/multi-log-recovery.md) rather than as an
optimization in its own right — the correctness fix and this wanted the same change.

`scan` used to be called once per intent record and, per call, allocate a set sized for a
thousand keys in order to hold at most one:

```rust
// build a set of partitions to load from disk
let mut to_load = HashSet::with_capacity(1000);
```

It then called `load_partition_direct` for that key, which opens, reads, and closes an archive.
Because the set was per record, nothing deduplicated across records: *N* update intents against
one partition cost *N* archive reads.

`scan` was split into a synchronous `scan_keys` that only names partition keys, and the loading
moved into `read_intents`, which unions the keys across **every** log and then loads each one
once. So the deduplication is now across all logs rather than merely across the records of one —
and doing it only per log was never an option, because loading after a replay is precisely what
item 31 was.

The set is allocated once per recovery instead of once per record.

Note in passing that recovery still holds every record's `ReadResult` in memory before replaying
any of them, and now does so for every log at once rather than one log at a time, so peak memory
went from the size of the largest log to the total size of all logs. That is a deliberate
trade — see [Recovery](../storage/recovery.md#limitations).

### O22. Recovery loads the partitions it scanned one await at a time

| | |
| --- | --- |
| **Rank** | **B1** as a passenger on O8; **Tier D** on its own |
| **Impact** | Argued — one serial await, one `dup` and one `close` per scanned partition |
| **Difficulty** | S once O8 exists — it is the same grouping applied to a second loop |
| **Depends on** | O8 |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | none; startup is not measured at all |

`FileSystem::load_scanned` (`.../storage/fs.rs`) walks the key set the prescan built and awaits
one load per key:

```rust
for partition_key in to_load {
    if partitions.contains_key(&partition_key) { continue; }
    if let Some(partition_read) = self.load_partition_direct(partition_key).await? {
```

This is [O8](#o8-partitions-are-read-one-at-a-time-each-with-its-own-dup-and-close)'s shape on
the recovery path rather than the compaction one, and each iteration also pays
[O15](#o15-one-partition-load-costs-a-dup-and-a-close)'s `dup`/`close`. Neither of those covers
this loop, so it is filed separately — but it should be fixed in the same change as O8, since
grouping by archive file is the same work in both places.

What makes it newly worth filing is that [item 31](resolved/multi-log-recovery.md) is what made
it possible. Under the old `scan` the loads were interleaved with reading, one key at a time,
discovered as each record went past — there was no set to batch. The whole key set is now known
before a single load happens, which is exactly the precondition for grouping them by archive and
issuing them concurrently. The correctness fix handed this optimization its opening.

Worth taking together with the [item 22](known-issues.md#22-size-accounting-inconsistencies)
bullet about this same loop: it is where a partition enters the memory counter in archive bytes,
so whatever touches it next is already reading that line.

**Not taken**, because it is on the startup path rather than a hot one, and the set is normally
small — an interrupted compaction is rare and the active log usually names few partitions.

---

## Compaction

### O8. Partitions are read one at a time, each with its own `dup` and `close`

| | |
| --- | --- |
| **Rank** | **B1**, after O9 and carrying O22 |
| **Impact** | Argued — but O(partitions changed), and [O16](#o16-compaction-shares-the-shards-executor) means it lands on query serving |
| **Difficulty** | L — grouping by archive plus concurrent reads, in two loops and in recovery |
| **Depends on** | **O9 first** — otherwise the grouping is built inside a walk O9 deletes |
| **Blocks** | O22 |
| **Tradeoff** | Contained — concurrency against a `RefCell` borrow that is [already held across awaits](known-issues.md#35-a-refcell-borrow-is-held-across-three-awaits-in-the-compactor) |
| **Benchmark** | none; compaction is not measured at all |

Worth taking with [item 35](known-issues.md#35-a-refcell-borrow-is-held-across-three-awaits-in-the-compactor)
rather than around it — this is the loop that holds the borrow, and issuing the reads concurrently
is exactly the change that would turn that latent defect into a live one.

```rust
for partition in self.changes.keys() {
    if let Some(entry) = self.map.to_archive.borrow().get(partition) {
        let handle = self.map.get_archive(&entry.archive).await?;
        let read = handle.read_at(entry.offset, entry.size).await?;
```

`.../fs/compactor.rs:230-241`

Serially awaited, one read per partition, with no grouping by archive file and no coalescing of
entries that happen to be adjacent in the same archive. ~~`get_archive` returns a `dup` of a cached
handle (`.../fs/map.rs:481-509`) and the caller closes it, so each read also costs a `dup`/`close`
pair.~~ Since [F120](../features/one-operation-a-record-read.md) (2026-10-30) `get_archive` hands out
a share of the cached file, so a read costs no `dup` and no close, and what this entry still names is
the reads one at a time. `compact_archives` (`:443-500`) has the same shape.

Grouping `changes` by `entry.archive` before reading would let one handle serve many reads, and
glommio's read APIs can issue them concurrently rather than one await at a time.

(This is also the loop with the borrow-across-await in
[item 35](known-issues.md#35-a-refcell-borrow-is-held-across-three-awaits-in-the-compactor).)

### O9. Every intent log rotation walks the entire on-disk partition set

| | |
| --- | --- |
| **Rank** | **B1** — the head of Tier B, and the entry that ages worst |
| **Impact** | Argued — but **O(total partitions on disk) per rotation**, regardless of how few changed |
| **Difficulty** | M — maintain a per-archive used-byte total in `set_partition` and `remove_partition` |
| **Depends on** | nothing |
| **Blocks** | O8, O21 |
| **Tradeoff** | Contained — an incremental total is state that can drift from the truth it summarises |
| **Benchmark** | none; compaction is not measured at all |

Ranked first in its tier because it is one of the two entries whose cost grows with how long the
database has existed rather than with how hard it is being used. Everything else on this page gets
worse under load; this gets worse while idle.

`compact_if_needed` queues a `CompactionJob::Archives` on every rotation
(`.../fs.rs:460-461`), and that job calls `sort_by_load` (`.../fs/map.rs:551-585`), which iterates
all of `to_archive` and **copies every `ArchiveEntry`** into a fresh
`HashMap<Uuid, Vec<ArchiveEntry>>`:

```rust
for (_, archive_entry) in self.to_archive.borrow().iter() {
    let entry: &mut usize = used_by.entry(archive_entry.archive).or_default();
    *entry += archive_entry.size;
    let entries_entry = sorted.entries.entry(archive_entry.archive).or_default();
    entries_entry.push(*archive_entry);
}
```

The cost is O(total partitions on disk) per rotation, regardless of how few of them changed.

`compact_archives` then opens **every** candidate archive with `DmaFile::open`
(`.../fs/compactor.rs:460`) — bypassing the handle cache in `loaded_archives` that
`get_archive` maintains — purely to call `file_size()`, and closes it again for the ones it skips
on the 50% utilization test (`:462-478`).

Maintaining a per-archive used-byte total incrementally in `set_partition` and `remove_partition`
would replace the whole scan, and archive sizes are already known to the writer.

### O10. `SerializedMap::save` snapshots by cloning

| | |
| --- | --- |
| **Rank** | **B3** — a contained cleanup |
| **Impact** | Argued — a full copy of the archive map per serialization |
| **Difficulty** | S — serialize from the borrow rather than from a copy of it |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained — the clone is what keeps the borrow short, so removing it holds a `RefCell` open across serialization. Compare [item 35](known-issues.md#35-a-refcell-borrow-is-held-across-three-awaits-in-the-compactor) before doing it |
| **Benchmark** | none |

```rust
all_archives: map.all_archives.borrow().clone(),
to_archive: map.to_archive.borrow().clone(),
```

`.../fs/map.rs:205-206`, inside `SerializedMap::save` (`:202`) — a full copy of the archive map
before every serialization. Both `HashSet` and `HashMap` are also rebuilt at
`with_capacity(1000)` (`:194-195`), so the copy allocates for a thousand entries whether or not
there are that many.

### O16. Compaction shares the shard's executor

| | |
| --- | --- |
| **Rank** | **Tier D — not an actionable entry.** It is a consequence of thread-per-core |
| **Impact** | Argued — and it is what makes O8 and O9 foreground costs rather than background ones |
| **Difficulty** | n/a — changing it means giving up the design |
| **Depends on** | nothing |
| **Blocks** | nothing. It **raises** O8 and O9 |
| **Tradeoff** | The design itself: no cross-core locking, in exchange for compaction competing with queries |
| **Benchmark** | none |

Kept in the queue as a rank of its own because it changes how two other entries should be read, and
a reader who skips it will under-rate them.

~~The compactor and the loader are both spawned onto `medium_priority` on the same glommio executor
as the query loop (`.../fs.rs:164-167`, `:594`).~~ The loader is spawned onto `medium_priority`, and
since [O192](#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll) the compactor onto a
merge queue of its own, on the same glommio executor as the query loop. A long `compact_archives` competes directly
with query serving, and the task queue's share (`Shares::Static(500)` against the high priority
queue's 1000, `shard.rs:356-366`) is the only lever over ~~it~~ how much of a busy core it takes. Since O192 a
merge's loops also give the core up between items within the merge queue's 500 µs goal, so a merge no longer
holds a write for milliseconds a poll; an archive pass's loops do not yet step. That is a deliberate design — it is
what thread-per-core buys — but it means O8 and O9 are not merely background costs.

~~Note also that `write_partition` iterates `self.loaded`, a `HashMap`
(`.../fs/compactor.rs:303`), so partitions land in the archive in hash order and reads of
related partitions get no locality from it.~~ Since [F121](../features/merges-in-key-order.md)
(2026-10-30) `write_partition` writes a job's partitions in key order, so a tablet's records of a
merge lie together ([O142](#o142-a-merge-writes-its-partitions-in-a-hash-maps-order)).

### O21. A forced rotation of an empty intent log does the whole rotation anyway

| | |
| --- | --- |
| **Rank** | **B3** — but take only the cheap two thirds |
| **Impact** | Argued — startup cost only, per restart per shard, dominated by the O9 walk behind it |
| **Difficulty** | S for suppressing the `Archives` job; **L** for skipping the rotation itself |
| **Depends on** | O9 removes most of what makes this expensive |
| **Blocks** | nothing |
| **Tradeoff** | None for the cheap form. **Major** for the full form — the generation counter, `FlushProgress.rotated` and `MarkEvictable` are all keyed off the rotation happening |
| **Benchmark** | none; startup is not measured |

**The split is the whole entry.** Queue the `Archives` job only when a rotation had changes to
compact: S, no tradeoff, and it removes the expensive part. Suppressing the rotation is a separate,
much larger decision that touches generations, and it should not be bundled in.

`compact_if_needed` rotates on `force` without looking at whether the active log holds anything
(`.../fs.rs:435-475`), and startup always forces one
(`.../tables/persistent/sorted.rs:274`). A table nobody wrote to therefore pays, per restart per
shard, a rename, a fresh file for the new active log, a `CompactionJob::IntentLog` that reads a
zero length file, the `glommio::io::remove` that now deletes it
([item 14](resolved/empty-rotated-logs.md)), and a `CompactionJob::Archives` behind it — which is
[O9](#o9-every-intent-log-rotation-walks-the-entire-on-disk-partition-set)'s full walk of the
on-disk partition set, the expensive part by some margin.

Skipping the rotation when the log is empty is not a local change, which is why item 14 cleaned up
after the rotation instead of preventing it: the generation counter, `FlushProgress.rotated`, and
the `MarkEvictable` that advances a table's compacted generation are all keyed off the rotation
happening. Suppressing the `Archives` job alone — queue it only when a rotation had changes to
compact — is the cheap two thirds of this and does not touch generations at all.

Startup cost only, not per write, which is why it is here rather than in Known Issues.

---

## The harness itself

### O24. Two benchmarks move with the shape of the binary around them

| | |
| --- | --- |
| **Rank** | **Tier B**, unranked inside it — this is a measurement defect, not a cost in Shoal |
| **Impact** | **Measured** — `codec/access` and `archived/access_and_one_row` moved +9% to +13% across a change that does not touch the function they call |
| **Difficulty** | M — the fix is a benchmark harness question, not a Shoal one |
| **Depends on** | nothing |
| **Blocks** | nothing, but it **widens the noise band** for anything validated against those two ids |
| **Tradeoff** | None |
| **Benchmark** | itself |

Found while taking [F4](../features/validated-archives.md), which carried both of these ids forward
untouched precisely so that they would act as controls.

Both moved together, outside the ±5% band, and a repeat capture put them within 0.7% of the first —
so the shift is reproducible within a build and meaningless across builds. It is not the change that
was being measured: nothing in F4 touches `RkyvSupport::access`, and `archived/walk_all`, which calls
the same function, moved −4% in the opposite direction at the same time.

**Having a third baseline is what identified which run was wrong**, and it is the argument for
keeping `B1` frozen. The *post*-change build sits +3.5% to +4.1% from B1 — inside the band. It was
the *pre*-change capture that was the outlier, at 27,835 ns against B1's 29,891 ns for
`codec/access/4096`. With only a trailing baseline the drift would have looked like a regression the
change caused.

What the two that moved have in common is that they are dominated by a linear walk over one
`AlignedVec` built at group setup. `AlignedVec` guarantees 16-byte alignment and nothing about where
the buffer lands relative to a cache set or a page, so adding a benchmark group ahead of them in the
binary changes what they are walking over. This is the between-process variation
[Performance Baseline](../performance/baseline.md#what-the-micro-layer-can-actually-resolve)
says a confidence interval cannot see, caught in the act.

**Fix direction:** neither obvious nor free. Allocating the buffer at a known page offset would pin
it, at the cost of measuring an alignment production does not have — a `ReadResult` off a DMA read is
page aligned, an `AlignedVec` is not, so the honest fix may be to make the benchmark buffers match
the DMA case rather than to pin them arbitrarily. Until then, treat a movement in
`codec/access` or `archived/access_and_one_row` of under ~15% as saying nothing.

### O25. Two `#[instrument]` spans remain on per-query paths

| | |
| --- | --- |
| **Rank** | **A6** — last in Tier A, because it is the only entry there a profile cannot rank |
| **Impact** | Argued — 617,175 INFO spans each, per run, in the **uninstrumented** binary; see [O44](#o44-one-trace-per-request-costs-a-span-per-query-and-one-per-frame) for what tracing the whole request added |
| **Difficulty** | S — delete an attribute, or set `level = "trace"` |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained — it is observability, and `reply`'s span is a real parent |
| **Benchmark** | none — and the point of this entry is that the obvious one does not exist |

Filed while taking [F5](../features/flushed-sweep-gate.md), which removed a third one.

`Shard::handle_query` and `Shard::reply` both carry `#[instrument]`, both default to
`INFO`, and the subscriber is a `Registry` with a `fmt` layer filtered at `Info` (`server/trace.rs`)
against a `shoal.yml` that sets `level: Info`. So both callsites are enabled: each call allocates a
span in the registry's slab, enters, exits and closes it. At 617,175 calls apiece that is 1.2 million
span lifecycles per run.

**There is a third one now, and it is not a candidate for removal.**
[Resolved #89](resolved/fragmented-query-traces.md) moved `Coordinator::send_to_shard`'s
function-level span into its routing loop as `Coordinator::route`, one per query rather than one
per bundle, and that span is the parent every other span on the query path re-parents off. Deleting
it does not flatten one edge of the trace the way deleting `reply`'s would; it fragments the whole
of it, because an empty parent starts a new trace rather than an orphan. The same now applies to
`reply`'s more strongly than when this entry was written. **`handle_query`'s is still the one to go
if only one goes** — nothing takes it as a parent.

**This is the entry the profile is structurally unable to rank**, which is why it is filed rather
than taken. `hotpath` attributes time to *its own* scopes; a span inside a scope is counted as part
of that scope's duration and never appears as a row. Worse, the cost is present in the baseline
binary and absent from nothing — so unlike every other entry on this page, there is no capture in
`docs/perf/` that contains the number. Settling it needs a purpose-built pair of runs with the
attributes present and absent, which is a capture nobody has taken.

**The two are not equivalent, and should not be decided together.** `reply`'s span uses
`parent = &span` to attach a reply to the query that caused it, so it carries the one piece of trace
structure this path has; deleting it flattens the trace. `handle_query`'s is a plain wrapper around a
function that is already the top of its own `hotpath` scope. If only one goes, it is `handle_query`'s.

**Fix direction:** `level = "trace"` on both is the conservative form — the callsite survives for a
debugging session and costs a cached interest check rather than a slab insert. F5 removed its span
outright instead, but that one had no fields, no children, and wrapped a function that usually did
nothing. Neither of these is that.

## Routing and memory

### ~~O6. The ring is a 1000×N `BTreeMap` answering a question arithmetic would answer~~ — done

**Taken, with [items 11, 12 and 37](resolved/tablet-ring.md).** The ring was replaced by a tablet
map: `find_shard` is now a shift and two indexed loads into a 4096-entry `Vec<u16>` — 8 KiB,
against a 16,000-entry `BTreeMap` — and there is no search at all.

The original entry read — **its line numbers describe code that no longer exists**, and `ring.rs`
today is the tablet map (`Ring::new` at `:72`, `find_shard` at `:140`, `TABLET_BITS` at `:25`):

> `ring.rs:26-44` builds it, `ring.rs:51-68` searches it, and `find_shard` runs once per partition
> key per query. At 16 shards that is a 16,000-entry `BTreeMap` — pointer-chasing, one allocation
> per node — consulted on the hot path.
>
> As built it does not need to be a search structure at all. Every shard uses the same fixed stride
> `RING_JUMP`, so the ring is exactly periodic and the owning shard is computable directly; that is
> the same property that makes the vnodes useless in item 12. Once item 12 is fixed and positions
> become independent, a search is needed again — but a sorted `Vec<(u64, usize)>` with
> `partition_point` is still strictly better than a `BTreeMap` for a structure that is built once
> and then only read.
>
> The two items should be done together: fixing item 12 without touching this doubles down on the
> structure that costs the most.

It was right that the two had to move together, and right that arithmetic could answer the
question — but it framed the choice as *periodic ring, so compute* versus *independent positions,
so search*. Tablets are neither: an explicit assignment table is a third option that is both O(1)
*and* evenly balanced, which is the combination the entry assumed was unavailable. The reason to
prefer it is not speed, though — it is that a stored assignment can be **moved**, which a computed
one cannot, and that is what a distributed Shoal needs.

~~Still unmeasured, as everything on this page is. The array is small enough to stay cache resident
where the `BTreeMap` was not, but that is an argument, not a profile.~~ **Measured**, by
`routing/find_shard` ([F24](../features/routing-benchmarks.md)): **392 ps, flat to 0.4% across 1, 4,
12 and 64 shards.** A lookup that does not move across a 64× change in the ring is a lookup that is
not searching it, which is what this change was for and what nothing had checked. The cache-residency
argument above is still an argument — the benchmark says the cost is constant, not why.

### O14. Fixed thousand-element preallocations on per-call paths

| | |
| --- | --- |
| **Rank** | **A5** — near-free, do it whenever the surrounding code is open |
| **Impact** | Argued — a 1,000-element allocation to hold a handful of entries |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | none |

- `evict_data` allocates a `Vec::with_capacity(1000)` per table it touches, to hold however many
  victims that table has (`shard.rs:861`), plus a `HashMap::with_capacity(10)` per call (`:852`) —
  and it is called on **every message** while a shard is over its memory limit, including when it
  can free nothing at all ([item 59](known-issues.md#59-a-shard-that-cannot-free-anything-keeps-trying-on-every-message-in-silence)).
- `write_partition` allocates `to_mark` at 1000 per call (`.../fs/compactor.rs:299`).
- `SerializedMap::save` rebuilds both halves of the map at 1000 per serialization
  (`.../fs/map.rs:194-195`), which is [O10](#o10-serializedmapsave-snapshots-by-cloning)'s clone
  seen from the allocation side.
- ~~The per-record `HashSet` in [O7](#o7-startup-reads-the-same-archive-once-per-update-intent).~~
  Gone — it is allocated once per recovery now.

### O15. One partition load costs a `dup` and a `close`

| | |
| --- | --- |
| **Rank** | **B3** — a contained cleanup, with a second half that is not one; since [W42](../future-work/scans/scan-speed.md) (2026-10-29) the first half is required for M23's rate, a [W1 row](../future-work/scans/prerequisites.md#one-operation-a-record-read). **The first half is built** (2026-10-30), by [F120](../features/one-operation-a-record-read.md); the second, evicting from `loaded_archives`, stays B3 |
| **Impact** | ~~Argued — two syscalls per partition read~~ Measured in part by W42: a scan's page pays the `dup` and the close for each of a tablet's 732 partitions, one after another at a depth of one, on a Zen1 host spending up to 73 µs of cpu a partition; the pair's own share is estimated at 2 to 5 µs until X17's profile ([O141](#o141-a-walked-partition-costs-a-zen1-host-about-73-microseconds-of-cpu)); measured by X17 (2026-10-30) once [F120](../features/one-operation-a-record-read.md) removed them: 12.1 µs of a Zen1 host's node cpu a partition at a depth of one, 58.5 µs against 46.4, and 1.9 µs at sixteen in flight |
| **Difficulty** | S for the `dup`/`close`; M for evicting from `loaded_archives` |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained — borrowing the cached handle means the cache's lifetime now bounds the read's |
| **Benchmark** | ~~none~~ X17's arm of one operation a record against three, `scan/Big/none` on X16's side cluster |

Since W42 the pair is in `ArchiveMap::read_record` (`shoal-core/src/server/tables/storage/fs/map.rs:1298-1305`),
which every get, merge load, archive pass and walk takes; the lines below are where it stood when
this was filed.

**Built, the first half:** a read takes a share of the cached archive's file, `OpenArchive`, an
`Rc<DmaFile>` beside its format, and lets it go with `release`, glommio's `close_rc`, which closes
the file for the last holder alone ([F120](../features/one-operation-a-record-read.md)). A record's
read is one operation. It is judged by X17's arm of one operation against three, which its page's
Performance section will carry. Building it found two races in the handle's lifetime,
[Resolved #341](resolved/held-handle-reads-verified.md) and
[#342](resolved/removed-archive-cached-again.md). The second half below is untouched: a descriptor
an archive is still held for the life of the process, though a read no longer adds one of its own.

**The second paragraph of this entry is not an optimization.** A file descriptor held per archive
for the life of the process is a resource leak with a hard ceiling behind it, and it gets worse as
a table accumulates archives. It is filed here because it was found here, but it should be read as
a defect that has not been filed as one — the reason it has not is that no `EMFILE` has been
observed, so it is an argument rather than a symptom.

It is no longer only an argument about the future, though. `EMFILE` is the failure the loader's
retry classification exists for: an archive that cannot be opened is the one error class worth
attempting again, precisely because the descriptor another read is holding may come back
([Resolved #16, 51](resolved/partition-load-failure.md#the-fix)). Doing this optimization would
narrow what that retry is for.

`read_partition_helper` closes the handle the map just handed it (`.../fs/loader.rs:92-94`), even
though `ArchiveMap` caches open handles in `loaded_archives` specifically so it does not have to
reopen (`.../fs/map.rs:338`, `:481-509`). Borrowing the cached handle rather than duplicating it
would remove both syscalls from every partition read.

**The retry loop multiplies it.** A read is now attempted up to `MAX_LOAD_ATTEMPTS` times
(`.../fs/loader.rs:25`, three), so a `Retryable` failure pays the `dup`/`close` pair once per
attempt. That is the right behaviour and it is worth noticing here, because the descriptor
shortage the retry exists to ride out is the one this entry's second paragraph is about — the
retry is treating a symptom that borrowing the cached handle would reduce the incidence of.

The cache has the opposite problem at the other end: nothing evicts from `loaded_archives` except
`remove_archive` (`.../fs/map.rs:538-548`) and the shutdown drain (`:615`), so a table with many
archives holds a file descriptor per archive for the life of the process. It is preallocated for a
thousand of them (`:382`), which is the shape of the expectation.

### O27. An ephemeral write makes a mixed database sweep every table

| | |
| --- | --- |
| **Rank** | **Tier B**, last — the cost only exists in a database that mixes table kinds |
| **Impact** | Argued — one extra walk of every table per shard loop iteration that had an ephemeral write in it |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None, but the fix has to preserve [F5](../features/flushed-sweep-gate.md)'s gate exactly |
| **Benchmark** | none — needs a workload over a schema holding both kinds, which no workload does |

`ShoalDatabase::compaction_due` is generated as an OR across every table
(`shoal-derive/src/traits/db.rs`), and the shard sweeps when
`data_flushed || tables.compaction_due()` ([F5](../features/flushed-sweep-gate.md)). An ephemeral
table answers `true` from the moment a row is inserted until the next sweep releases its response,
which is correct and necessary — it is the only thing that wakes the shard to answer that insert
([F9](../features/ephemeral-tables.md#design-choices)). But the sweep it asks for is a sweep of
*every* table, so a persistent table sharing the database has `get_flushed` called on it — a
`compact_if_needed`, a pending-response scan — for a wakeup that had nothing to do with it.

An all-ephemeral or all-persistent database pays nothing: in the first case every table genuinely
had something to release, and in the second nothing changed. The cost is exactly the mixed case,
and it scales with how many persistent tables share the database with a busy ephemeral one.

The shape of the fix is a sweep that asks each table rather than the database — `handle_flushed`
already visits every field, so the gate could move to the same place as the visit instead of
sitting above it. That is a change to F5's mechanism, which is why it is filed rather than taken:
F5 exists because that sweep used to run unconditionally, and the way to get this wrong is to
reintroduce that.

**No benchmark would show it today.** Every workload drives one table. A workload over a schema
holding both kinds is the thing to build first, and it is worth having for its own sake — a mixed
database is the shape a real use of ephemeral tables has.

---

## The client

### O28. The client takes two guards on its response map for every query it sends

| | |
| --- | --- |
| **Rank** | **A5**, beside O5 and O14 — near-free, and on a path whose cost nobody has measured |
| **Impact** | Argued — two `papaya` guard acquisitions per query where one would do, plus one owned guard per response |
| **Difficulty** | S — a single `pin()` held across the check and the insert |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | `macro/transport/send_one/small`, and it is **adjudicable now** — ~~`client.rs` has no `tracing` spans and no `hotpath` scopes at all~~, it has both since [F16](../features/client-builder.md) |

`Shoal::track_response` registers a query's response channel by asking whether an id is taken and
then inserting under it:

```rust
if self.channel_map.pin().get(&*query_id).is_none() {
    // insert this id
    self.channel_map.pin().insert(*query_id, tx.clone());
```

`shoal-core/src/client.rs:195-197`

`channel_map` is a `papaya::HashMap`, where `pin()` acquires a guard into the collector's epoch.
Two calls means two guards for one logical operation, and the pair is not atomic either — which
does not matter here, since a single-threaded caller cannot race itself for an id it just
generated, but does mean the two-call shape is buying nothing.

The other side pays a heavier one: `TcpProxy` uses `pin_owned()` once per response arriving
(`:536`), and an owned guard is the variant that allocates rather than borrowing the caller's.

**Why this is filed at all, given how small it is.** It is on the one layer of the system that has
no instrumentation whatsoever. `docs/src/appendix/todos.md` records that "`client.rs` has neither
`tracing` spans nor `hotpath` scopes, so the share of measured latency that is the harness's own is
unknown" — every macro number in
[Benchmark Results](../performance/overview.md) includes this code and none of them can
attribute anything to it. That makes a client-side entry worth *recording* even when it is too
small to act on, because the total it belongs to has never been bounded.

**Established by reading the source**, during the [August 2026 review](review-2026-08.md).

**Fix direction:** hold one guard — `let map = self.channel_map.pin();` — across the check and the
insert. `papaya` also has an `entry`-shaped API that expresses "insert if absent" in one operation,
which is what this loop actually wants. ~~Neither should be taken before
`transport/{send_one,send_batched,stream,stream_unordered}`
([TODOs](todos.md#what-f8-left-undone)) exists, which is the workload that would give the client
half a number at all.~~ **That workload exists** ([F13](../features/transport-workloads.md)), so
this entry is adjudicable for the first time — and the arm to adjudicate it on is
`macro/transport/send_one/small`, where a per-query cost is not buried under the bytes. It stays
open because nothing has been measured, not because nothing can be.

~~**That workload was blocking more than this entry, and half of that is now unblocked.**~~
**Both halves have landed.** The [Direction](../direction/overview.md) chapter is nine design pages
about the client, and its step 0 — before any of them — is exactly what this entry asks for: spans
and `hotpath` scopes in `client.rs`, plus the `transport/*` workloads
([D6](../direction/connection-pool.md#how-it-would-be-measured)). The workloads landed with
[F13](../features/transport-workloads.md) and the instrumentation with
[F16](../features/client-builder.md), which put a `hotpath` scope on `track_response` itself. **Step
0 is done and this entry is adjudicable for the first time since it was filed.**

**F16 deliberately did not take the fix**, and the reason is a rule worth reusing: it landed the
instrumentation and measured that, so that the capture carrying the instrumentation's cost is not
also the capture carrying this fix's benefit. Two changes in one capture is one number nobody can
attribute. The fix is still one guard instead of two, and it is still small; what it now has is a
before and an after that mean something.

**One thing to know before measuring it.** F16's own capture found no result in 144 metrics across
sixteen `transport` workloads, at spreads of a few percent on the `small` arms. A pair of `papaya`
guard acquisitions is nanoseconds against a wall clock of ~60 µs per query, so this is very likely
below what the macro layer can see at all, and the honest place to adjudicate it may be a
`hotpath` capture over the `client::track_response` scope rather than a `transport` wall clock.

## The wire

### ~~O29. A request body is zeroed and then immediately overwritten~~

**Done**, by [F25](../features/read-buffers-are-filled-not-zeroed.md), together with
[O37](#o37-the-client-zeroes-a-response-buffer-and-immediately-overwrites-it) — the same defect on
the other end of the same round trip. `ServerMsg::Client` carries a `RequestBody` whose field is
private and whose only constructor is the read that fills it, which is the shape change the
*Difficulty* grade below was about.

| | |
| --- | --- |
| **Rank** | ~~**B4** — free bytes on every request, behind a shape change that is not free~~ — **done** |
| **Impact** | ~~Argued — one `memset` of the whole bundle per request, discarded on the next line~~ **and the shape was wrong.** `BytesMut::zeroed(len)` is `BytesMut::from_vec(vec![0; len])`, and `vec![0u8; n]` is `alloc_zeroed` — **calloc, not an unconditional `memset`**. A size the allocator serves out of its heap really is memset; one it serves with a fresh `mmap` arrives zeroed from the kernel. So this entry's cost was never asymptotic in the row width the way the note at the foot of it claimed, and [O37](#o37-the-client-zeroes-a-response-buffer-and-immediately-overwrites-it) — an unconditional write at every size, over the larger payload — is the half that is |
| **Difficulty** | M — `ServerMsg::Client` has to stop carrying an owned `BytesMut` |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained — a shape change inside the server, no format change |
| **Benchmark** | ~~none usable yet~~ ~~— **captured**, in `f24-routing`. `wire_codec` measures the codec and not the relay's allocation, but the stage breakdown now locates it: `decode`, the stage that contains this `memset` and the deserialize beside it, grows **×199** over 1 KiB → 512 KiB on the write path~~ — **that reading was wrong, and no stage contains this at all.** `base`, the stamp every offset is measured from, is taken in `client_rx_relay` *after* `read_exact` returns, and `decode` is the span from `bundle_dequeued` to `decoded`. The allocation and the read both happen before the bundle's clock starts, so they fall in **`net_in`** — `base.since(client.written)` — mixed in with real wire time. The instrument that does adjudicate it is `wire_codec/width/request/body/{zeroed,uninit}`, built by [F25](../features/read-buffers-are-filled-not-zeroed.md), which runs both shapes in one build |

```rust
// allocate a buffer that is exactly the right size
let mut data = BytesMut::zeroed(header.body_len());
// wait for messages from our client
if let Err(error) = tcp_rx.read_exact(&mut data).await {
```

`shard.rs`, `client_rx_relay`

`zeroed` writes the whole buffer and `read_exact` overwrites every byte of it on the next line. At
a hundred queries a bundle that is tens of kibibytes of `memset` per request, for nothing.

[Item 34](resolved/unvalidated-length-prefix.md) named this alongside the unbounded allocation, and
[F10](../features/framing-and-protocol-evolution.md) fixed the allocation and left the zeroing. It
is now *bounded* waste, which is the part that item was actually about.

The reason it was left is worth stating, because the fix looks like a one-line swap for
`BytesMut::with_capacity` plus `unsafe { set_len }` and is not: `ServerMsg::Client` carries the
`BytesMut` by value across a channel into `handle_client`, so the buffer's initialization state
becomes a property of a message type that several call sites construct. Doing this with `MaybeUninit`
or an `unsafe` `set_len` needs the read that fills it to be the only way that message can be built,
which `server/messages.rs` does not currently guarantee.

~~**This cost is proportional to the row, not constant.** It was filed against the reference cell's
1 KiB rows, where it is small. The [row-size sweep](../performance/row-size.md) is where it stops
being small: a bundle of 4 MiB rows is a 4 MiB `memset` per request, for nothing. Its *Impact* grade should be read as **Asymptotic** in the row width —
a quantity the caller chooses — rather than as the *Argued* constant above.~~ **Not asymptotic, and
`alloc_zeroed` is why** — see the *Impact* row above. A bundle of 4 MiB rows is not a 4 MiB
`memset`; it is a 4 MiB allocation the allocator may or may not have to write, and a loaded server
recycling that size is the case where it does. See
[Row size and what it costs](../tables/row-size.md#the-payload-is-walked-about-six-times-per-round-trip)
and [F25](../features/read-buffers-are-filled-not-zeroed.md).

### O35. The per-connection response relay writes one response at a time

| | |
| --- | --- |
| **Rank** | **Tier D** — declined for now. ~~**C5** — blocked on the same design pass as the framing.~~ The capture took its evidence away |
| **Impact** | **Argued from the source only.** ~~Indicated by the capture — a 45× p50-to-p99 spread at 512 KiB on a fully resident table.~~ That spread is **queueing**: at one outstanding query it collapses to 1.7× at the same width, and to 1.3–2.5× at every width on the axis |
| **Difficulty** | M as a scheduling change; **XL** if it reaches the framing |
| **Depends on** | nothing to reorder; [D2](../direction/framing.md) to interleave |
| **Blocks** | nothing |
| **Tradeoff** | Contained while it stays a scheduling change. **Major** if the fix is chunking, because the protocol frames a response whole and splitting one is a format change |
| **Benchmark** | `macro/grid/depth/1/<width>` against the `r50` width sweep ([F22](../features/row-size-benchmarks.md)). **Captured, and it came back negative** — the alternative explanation turned out to be the whole explanation |

`client_tx_relay` (`shard.rs:200`) is one task per client connection, and it is a serial loop: take a
response off the channel, `write_vectored` it to completion, then look at the next one. Every shard's
replies for that client funnel through it.

```rust
let mut bufs = &mut [IoSlice::new(&preamble), IoSlice::new(&archived)][..];
while !bufs.is_empty() {
    match tcp_tx.write_vectored(bufs).await {
```

So a response's wall clock is its own write plus every write already queued in front of it, and
nothing orders that queue by size. ~~At 512 KiB the persistent unsorted arm reads at a 333.55 µs p50
and a 15.19 ms p99, against 2× at 8 KiB, on a table with nothing to load from disk.~~

**The depth-1 ladder refutes that reading.** The p50-to-p99 spread this entry was ranked on exists
only at a load depth of 32:

| Row | depth 1 | depth 32 |
| ---: | ---: | ---: |
| 8 KiB | 1.3× | 2.0× |
| 32 KiB | 1.5× | 6.7× |
| 64 KiB | 1.8× | **37.4×** |
| 128 KiB | 1.8× | **52.0×** |
| 512 KiB | 1.7× | 46.8× |
| 4 MiB | 2.5× | 7.4× |

A cost *inside* the relay would survive the collapse — one outstanding query still writes a 512 KiB
response through the same serial loop, and it comes back at 119.37 µs p50 and 201.54 µs p99. It does
not survive. The tail belongs to the queue thirty-two outstanding queries build in front of the
relay, and this entry has no evidence of its own left.

**Kept rather than deleted, and moved to Tier D.** The mechanism is still real — a wide response
does block narrow ones behind it whenever a queue exists — and the reasoning that produced the entry
was sound. What is gone is any reason to believe it is worth paying for: nothing separates the
benefit of reordering the relay's queue from simply not queueing thirty-two wide queries, and
[Row size](../tables/row-size.md#what-to-do-today) now recommends the latter with a factor of
eighteen behind it. Reopen this when something measures the relay under a bounded queue.

**Two fixes, and they are not the same size.** Reordering — serving the shortest queued response
first, or round-robining across shards — is contained to this function and changes no format, but it
only redistributes the wait and starves nothing only if it is bounded. Interleaving — chunking a
large response so a small one can pass it — actually removes the blocking and needs the wire to carry
a partial response, which is [D2](../direction/framing.md)'s territory. The cheap fix is worth
measuring first, and neither is worth doing before something can see the difference.

See [Row size and what it costs](../tables/row-size.md#a-wide-response-blocks-every-narrow-one-behind-it--the-tail-was-the-queue).

---

## ~~Suggested order~~ — superseded by [the priority queue](#the-priority-queue)

Kept because it was right about more than it was wrong about, and because what it left out is the
clearest argument for why the queue above exists. It read:

> 1. **O3**, then **O1** — both remove work from every read, neither changes an on-disk or wire
>    format. O3 is the smaller change and the larger win; do it first, and read
>    [archive checksums](todos.md#archive-checksums) before dropping validation.
> 2. **O4** — retires a real correctness wart
>    ([item 22](known-issues.md#22-size-accounting-inconsistencies)) with the same edit that removes
>    the cost, which makes it the easiest one to justify.
> 3. **O9**, then **O8** — the only entries whose cost scales with total data on disk rather than
>    with request rate. Everything else gets worse under load; these get worse just by existing
>    longer.
> 4. **O5** and **O14** — near-free, and worth doing whenever the surrounding code is open.
>
> **O6** has been taken, together with items 11, 12 and 37 as this list said it had to be.
>
> **O2** is deliberately not on this list. It is the largest single win available on the read path
> and also the largest change, because it needs `ResponseAction::Get` to hold something other than
> `Vec<T>`, which reaches the wire format and the client. It is worth its own design pass rather
> than a slot in an ordering.

**What it got right, and the queue keeps.** O3 first. O9 before O8. O4 justified by the correctness
fix rather than by the cost. O5 and O14 as near-free. O2 as a design pass rather than a queue slot —
the queue puts it in Tier C for exactly the stated reason, and only adds that O18 has to go with it.

**What it got wrong.** It paired **O1 with O3**, on the grounds that both remove work from every
read. That grouping does not survive the evidence: O3 is the one entry a benchmark already settles,
and O1 is one of five that no benchmark can currently see at all. They belong two tiers apart, and
the thing that separates them is not size but whether the claim can be checked.

**What it left out is the larger point.** It covered seven entries. It was silent on **O23**, which
turned out to be the only measured entry on the page; on **O17**, the cheapest change with evidence
behind it; and on **O13**, which was quietly getting worse the whole time — its quadratic term moved
onto the resident get path and the entry was never updated. Three of the top four ranks were not on
the list, which is what a flat catalogue with an ordering bolted to the end will do.

### O30. Nothing can see what a connection costs to open

| | |
| --- | --- |
| **Rank** | **C3** — not actionable, because there is nothing to act on yet |
| **Impact** | **Unknown.** Every other entry on this page is at least argued from the source; this one cannot be, because the quantity is a wall clock and no clock is started |
| **Difficulty** | S to build the workload. Unknown for whatever it then shows |
| **Depends on** | a `connect` workload in `shoal-bench`. The *instrumentation* half is done ([F16](../features/client-builder.md) put a `hotpath` scope and a span on `ShoalConnectionManager::connect_to`), so what is missing is now only the workload |
| **Blocks** | any judgement about [F12](../features/authentication.md)'s cost, and about [D4](../direction/encryption.md)'s and [D6](../direction/connection-pool.md)'s |
| **Tradeoff** | — |
| **Benchmark** | the missing one *is* the entry |

Every macro number in [Benchmark Results](../performance/overview.md) is measured against an
already-warm pool. `Shoal::new` runs before the timer starts, so the ten connections it opens, the
ten handshakes they exchange, and — since [F12](../features/authentication.md) — the ten SCRAM
exchanges and twenty PBKDF2 derivations that go with them, are all invisible to every capture this
repository has taken.

That was defensible while a connection was a `TcpStream::connect` and a `set_nodelay`. It is
becoming less so with each thing added in front of the first query:

| Change | What it added per connection |
| --- | --- |
| [F10](../features/framing-and-protocol-evolution.md) | one round trip, two 24 byte frames |
| [F12](../features/authentication.md) | two more round trips and a PBKDF2 derivation on each end, when a config asks for it |
| [D4](../direction/encryption.md) | a TLS handshake, when it exists |
| [D6](../direction/connection-pool.md) | whatever a real health check costs on a connection that is being created |
| [F16](../features/client-builder.md) | nothing per connection — but a client with several endpoints may now try, and be refused by, more than one before it opens one |

**What is needed is not a query workload.** The `transport/*` workloads
~~[TODOs](todos.md#benchmark-coverage-the-harness-does-not-have) plans~~ —
**built** ([F13](../features/transport-workloads.md)) — still measure a warm
pool, because that is what they are for, so this entry is no more adjudicable than it was. This
wants time to first successful query from a cold
client, with `min_idle` as a parameter, run against a server with and without an `auth` section —
the second being a control-and-null pair in the sense [F4](../features/validated-archives.md)
settled on, where the axis is whether authentication happened at all.

[D3](../direction/authentication.md#how-it-would-be-measured) predicted this and predicted it
correctly, which is why it is filed here rather than argued: the rule this page opens with does not
stop applying once something has shipped.

**[F14](../features/encryption-in-transit.md) tried to close this and did not.** Its client sweep
opens *n* independent `Shoal` instances, each with its own pool and therefore its own handshakes,
on the theory that the per-connection cost would appear as the count rose. It does not, and the
reason is worth recording so nobody builds the same thing twice: **`bb8` fills `min_idle` inside
`Pool::build()`**, so all ten connections of every client have connected, framed and authenticated
before the constructor returns and long before the first sample is taken. The sweep measures steady
state with *n* warm pools.

Opening more connections is not the same experiment as timing one. This entry still wants a clock
around `Shoal::new` itself.

### O31. The disjointness rule cannot tell a result from a saturated workload

| | |
| --- | --- |
| **Rank** | **B** — not a speed change at all, a correctness change to how speed is judged |
| **Impact** | **Measured.** Four points of the `f14-encryption` capture report encryption making queries 14% to 47% *faster*, and every one of them passes the rule that decides whether a difference is real |
| **Difficulty** | S to detect, M to decide what to do about it |
| **Depends on** | nothing |
| **Blocks** | trusting any macro comparison taken near saturation |
| **Tradeoff** | Contained — a workload that is refused or flagged is one that produced a number nobody should have read |
| **Benchmark** | `macro/encryption/depth/*/128`, which is the thing that exposed it |

The macro layer calls a difference a result when the two sides' **observed intervals are disjoint**
— when the slowest run of one is still faster than the fastest run of the other. That is a good rule
and it is doing its job. What it cannot do is notice that the workload was not measuring what its
name says.

At a load depth of 128 the encryption sweep leaves the regime where a service time means anything.
Throughput *falls* as depth rises — 351,150 queries a second at depth 32 against 277,402 at depth
128, for 256 byte rows on the plaintext arm — which is the signature of a queue past its knee, and
the p50 stops being a latency and becomes a measure of how long the queue is. In that regime the
encrypted arm measured **faster**:

| Row | depth 32 | depth 128 |
| ---: | ---: | ---: |
| 256 B | +5.7% | **−23.5%**, separated |
| 4 KiB | +11.3% | **−46.8%**, separated |

Both of the depth-128 rows are cleanly separated across five runs. They are reliably weird, and the
rule detects *reliably* different, not *meaningfully* different.

**This is not an argument for dropping the rule**, which is the only thing standing between the page
and a curve drawn through noise. It is an argument that disjointness is necessary and not
sufficient, and that a workload has no way today to say "the number I just produced is outside the
regime I am for".

**Fix direction**, cheapest first. A workload could record its own **throughput against the previous
point on its axis** and flag a capture where more load bought less work — the data is already in the
artifact, since `wall_clock_ns` and the query count are both recorded, so this is an analysis
change and not a measurement one. Beyond that, a saturating sweep wants a declared knee: an axis
that stops where throughput stops rising, which is a property of the machine rather than of the
workload and would have to be found once and recorded.

Found while reading the first capture that held the sweeps, which is the only way it could have
been found — every point of it is correct, the harness did nothing wrong, and the numbers are still
not readable.

**Partly addressed by [F17](../features/workload-grid.md), and still open.** The grid ships a
four-rung **load depth ladder** at its reference cell — depths 1, 8, 32 and 128, identical in every
other respect — and [Access patterns](../performance/access-patterns.md) draws throughput and
latency against depth together and states in prose whether throughput fell at any rung. That makes
the knee *visible* for the one cell every grid arm's depth was chosen from, which is the first time
anything here could see it at all. What it does not do is either half of the fix direction above:
nothing computes the flag automatically, no axis carries a declared knee, and the ladder covers one
cell rather than every sweep. **The entry stays open.**

### O32. `Queries::deserialize` costs about nine nanoseconds more than it did

`shoal-core/src/server/shard.rs:1184`, `<Queries<D::ClientType> as RkyvSupport>::deserialize`

The server deserializes the whole request bundle once per client request. Measured before and
after [F15](../features/client-server-split.md) moved `Queries` and `RkyvSupport` into
`shoal-proto`:

| `wire_codec/request/decode/deserialize` | before | after |
| --- | --- | --- |
| 1 query | 29.52 ns | 38.28 ns (+29.7%) |
| 10 queries | 400.12 ns | 423.43 ns (+5.8%) |
| 100 queries | 5.79 µs | 5.89 µs (+1.7%) |

**Measured, and reproduced.** A second capture on the same tree put the one-query case at 38.91 ns,
so it is not a noisy reading. The cost is roughly constant in absolute terms and dilutes as the
bundle grows, which is the signature of a fixed per-call overhead rather than a slower loop — the
shape a function that stopped being inlined leaves.

The obvious cause is not the cause. `RkyvSupport::serialize` and `deserialize` are default trait
bodies that moved crates, so both were given `#[inline]`; that recovered `encode/serialize/1`
(70.58 → 64.04 ns, outside the noise band) and moved `deserialize/1` not at all. Whatever this is,
it is not the trait method's own inlining.

**It does not show up end to end.** The macro layer over the transport and fanout workloads has no
reproducible movement — see F15's Performance section — and nine nanoseconds against a p50 get of
roughly 30 µs is about 0.03%. It is filed because it is real and unexplained, not because it is
urgent.

**Where to start:** compare the generated code for `<Queries<S> as RkyvSupport>::deserialize`
across the boundary; check whether rkyv's `Pool` allocation is being hoisted differently; and note
that [item 66](known-issues.md) means there is no LTO to hide any of this, so whatever it is would
likely vanish under `lto = "thin"` — which is itself worth measuring before chasing this further.

### O33. The archives are written with glommio's defaults, and nothing can tune them

| | |
| --- | --- |
| **Rank** | **C** — measured. The sweeps that would show the wiring are flat, so the defect is confirmed and the *value* of fixing it is still unknown |
| **Impact** | Unknown. The bulk write path uses whatever `DmaStreamWriterBuilder` defaults to, and the setting that appears to govern it does not |
| **Difficulty** | S — thread `&self.conf` into two branches of one function |
| **Depends on** | [item 71](known-issues.md), which is the same finding as a defect |
| **Blocks** | any tuning advice about bulk ingest |
| **Tradeoff** | None known. It is a setting that already exists reaching code it already names |
| **Benchmark** | `macro/conf/storage/throughput_buffer/*` and `macro/conf/storage/throughput_write_behind/*` ([F20](../features/configuration-sweeps.md)) |

`ArchiveMap::get_active_writer` builds a `DmaStreamWriter` with no `with_buffer_size` and no
`with_write_behind`, in both its branches (`map.rs:415`, `:433`), while `new_writer` twelve lines
above configures the map's own intent log from `throughput_sensitive`. So the archives — the actual
bulk data — are written at glommio's default buffer size and queue depth, and the only thing
`throughput_sensitive` reaches is a small latency-shaped write.

**Argued from reading the source, and the reading is now confirmed.** The `F20-conf` capture of
2026-08-22 swept both settings and both came back at **1.01×**, failing the *Real?* gate — which is
what a setting that never reaches the code it names looks like from the outside. What makes this
worth an `O` number rather than only a defect is
that the default may well be *wrong* for the workload: the archive writer is the one place in the
engine that streams whole compacted partitions, which is exactly the case a deep queue and a large
buffer exist for, and it is running at whatever a general-purpose default chose.

**How to adjudicate it.** The two sweeps named above *were* flat, and that flatness is
[item 71](known-issues.md)'s evidence. Half of this entry is therefore settled: the wiring is broken
as described. The other half is not, and cannot be until the wiring is fixed — flat sweeps say
nothing about what the setting would be worth if it reached anything. Fix it, re-run
`--group conf/storage` against `F20-conf` as the before, and the same two sweeps say whether the
setting is worth turning — if they are still flat afterwards, glommio's default was fine all along
and this entry closes as measured-and-declined rather than as taken. Nineteen minutes of machine
time settles it either way.

### ~~O26. `handle_query` cloned a `QueryMetadata` for a gather almost no query has~~

| | |
| --- | --- |
| **Rank** | **B** — measured as free, taken because it was free, not because it was ranked |
| **Impact** | One `QueryMetadata` clone per query removed — 617,175 per baseline run |
| **Difficulty** | S — one line, already taken |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None — the clone was only ever read on a path that checked the same condition |
| **Benchmark** | none of its own; folded into no F6 number, see below |

**Done**, by [F6](../features/stage-breakdown.md) — filed and taken in the same change, which is why
it carries no before-and-after of its own. Struck through late: it was taken long before it was
marked, and the page's own convention says a done entry is struck and kept.

`Shard::handle_query` (`shard.rs:695`) cloned the whole `QueryMetadata` before handing it to the
tables:

```rust
// keep a copy of our metadata, since handling this query consumes it and a
// share of a split query has to travel back with the metadata it came from
let gathered_meta = meta.clone();
```

The copy is read in exactly one arm — the one taken when `meta.gather` is `Some`, meaning the
query was split across shards. Every other query paid for a clone of a `Uuid`, a `Uuid`, a
`usize`, a `bool`, an `Option<ShardContact>` and a `Span` and then dropped it. In the `tmdb`
workload **no query is ever split**: `MovieGet::new(vec![movie.id])` names one partition, so
`found.len() == 1` and `gather` is `None` for all 617,175 of them.

It is now cloned only when there is something to clone it for:

```rust
let gathered_meta = meta.gather.is_some().then(|| meta.clone());
```

F6 made this worth doing rather than merely tidy: [`StageStamps`](../features/stage-breakdown.md)
rides on `QueryMetadata`, so under a profiling build the clone got bigger, and a stage profile
that pays for its own instrumentation on a path it is measuring is the thing to avoid.

**Deliberately not measured as part of F6's capture.** An F6 run is a `stage-profile` build,
whose absolute latencies are not comparable to a shipping one, so folding a shipping-build
optimization into that capture would produce a number that means nothing. It needs its own
before-and-after macro capture against the frozen baseline, which has not been taken.

### ~~O36. Every get re-collects its rows into a fresh `Vec`, even when it read one partition~~

**Done**, by [F27](../features/grouped-responses.md), and it took the fix this entry proposed:
`GetRows::from_slots` hands over the first run rather than copying it, so a get that read one
partition answers with the `Vec` the scan already filled. It was `S`, as filed, and it was done
because [O18](#o18-the-gathered-reorder-rehashes-every-rows-partition-key) rewrote `finish` anyway
— which is the argument for taking near-free entries with whatever reaches their code rather than
on their own.

The original entry read:


| | |
| --- | --- |
| **Rank** | **A5**, beside O5, O14 and O28 — near-free, and on the path every get takes |
| **Impact** | Argued — one allocation and one full walk of the row set per get, including the single-partition case where there is nothing to merge |
| **Difficulty** | **S** — a length check and an `into_iter().next()` on the one-slot path |
| **Depends on** | a table-layer bench, the same one O5, O12 and O13 want |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | none yet. `macro/fanout/*` drives the many-partition path this is *not* about; what would show it is the single-partition get, which no isolated bench reaches |

`PendingGet::finish` flattens its slots into the rows a get answers with:

```rust
// collect every row we found, partition by partition, in the order they were named
let mut data: Vec<R> = self.slots.into_iter().flatten().flatten().collect();
```

`shoal-core/src/server/tables/persistent.rs:196-198`, `PendingGet::finish`

The slots are `Vec<Option<Vec<R>>>`, one per partition the query named, and the `collect` allocates a
new `Vec` and moves every row into it. That is the right shape when a get named several partitions
and their rows have to be concatenated in the order they were named. **It is the overwhelmingly
common case that it is wrong for**: a get naming one partition has one `Some(rows)`, and those rows
are already in the order and the container the caller wants. The walk is shallow — row structs are
memcpyd, their heap contents are not — but the allocation is per query and the walk is O(rows).

**Why it is not on the six-walk list.** [Row size and what it costs](../tables/row-size.md) counts
the copies that are O(*bytes*); this one is O(*rows*), so it does not grow with the row width and it
does not appear on that page's table. It grows with **cardinality** instead, which is the axis
`macro/fanout/*` and `wire_codec/response/*` sweep. That makes it a different entry from
[O2](#o2-every-returned-row-is-copied-at-least-twice--the-resident-half-is-done-done) rather than a part of it, and it is why it went
unfiled while four entries were written about the bytes.

**Found while tracing the response path end to end** for the row-size page's copy accounting, which
had never been walked in code against the source it was derived from.

### ~~O37. The client zeroes a response buffer and immediately overwrites it~~

**Done**, by [F25](../features/read-buffers-are-filled-not-zeroed.md), with
[O29](#o29-a-request-body-is-zeroed-and-then-immediately-overwritten). Taken as the second of the
two options under *Difficulty*: `ReadBuf::uninit` over the allocation, and `set_len` only once
`ReadBuf` reports the whole of it filled. **This was the larger half of the pair** — an
unconditional write at every size over the larger payload, against a server side that was calloc
and therefore only sometimes a write at all.

| | |
| --- | --- |
| **Rank** | ~~**B4**, beside O29 — the same defect on the other end of the same round trip~~ — **done** |
| **Impact** | **Asymptotic** in the row width — one `memset` of the whole response payload per response, discarded by the `read_exact` on the next line |
| **Difficulty** | S–M — `read_buf` over `MaybeUninit`, or `set_len` after a checked read |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained — but it reaches `unsafe` if taken as `set_len` |
| **Benchmark** | ~~none yet, and the client is the half nothing measures. `wire_codec/width/response/decode` measures the decode and not the read that precedes it; a stage capture would put it in `net_in`~~ — **built**, as `wire_codec/width/response/body/{zeroed,uninit}`, which runs both shapes in one build so a single capture adjudicates it. The stage note was right about `net_in` and is worth keeping for that reason: it is where O29 turned out to live too, and no stage separates either of them from wire time |

```rust
// Create an aligned vec to act as a pool of bytes
let mut aligned_buff = AlignedVec::<16>::with_capacity(frame.rest_len);
// resize our aligned vec
aligned_buff.resize(frame.rest_len, 0);
self.reader.read_exact(&mut aligned_buff).await?;
```

`shoal-client/src/client.rs:1489-1492`, `TcpProxy::read_frame`

This is [O29](#o29-a-request-body-is-zeroed-and-then-immediately-overwritten) exactly, with the
client reading a response where the server reads a request: a full write of zeroes over a buffer
whose every byte is overwritten before it is read. O29 was filed against `BytesMut::zeroed` on the
server and never mentioned that the client does the same thing to the larger of the two payloads.

**What must not be done to fix it.** The two `read_exact` calls are deliberate and are guarded by
two tests — `the_response_payload_lands_on_a_sixteen_byte_boundary` and
`an_error_frame_does_not_disturb_the_response_read`. Reading the 24-byte preamble and the payload
into one buffer would land the archive at offset 24 and silently destroy the alignment the whole
zero-copy read depends on. The fix is to stop zeroing, not to stop splitting the reads.

### O38. A response that arrives out of order is validated twice

| | |
| --- | --- |
| **Rank** | **A5** — small, contained, and on a path that already exists |
| **Impact** | **Asymptotic** in the row width — a second full `bytecheck` traversal of the whole payload, per out-of-order response |
| **Difficulty** | S — hold the wrapped response in the reorder map instead of the raw buffer |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | `macro/transport/stream/*` against `macro/transport/stream_unordered/*` — the unordered mode never reorders, so the pair is a control. Neither is swept at a width that would make the per-byte half visible |

`ShoalResultStream::next` builds a `ShoalResponse` to find out where a response belongs:

```rust
// wrap our response so we don't have to keep repaying access costs
let response = ShoalResponse::<S>::new(response, stamps)?;
// get the index for this message
let index = response.get_index();
```

`shoal-client/src/client.rs:2020-2023`

`ShoalResponse::new` runs the **validating** `rkyv::access` (`shoal-proto/src/shared/traits.rs:61`),
which walks every row, every string bound and every relative pointer. If the index is the one the
stream wants, that walk is paid once and the comment above it is correct. If it is not, the response
is torn back apart into raw bytes and re-wrapped:

```rust
let (buff, stamps) = response.inner();
let rewrapped = ClientMsg::Response(buff, stamps);
self.pending.insert(index, rewrapped);
```

`shoal-client/src/client.rs:2043-2046`

and `ShoalResponse::new` — and the whole traversal — runs **again** when it is popped
(`client.rs:1986`). The comment *"so we don't have to keep repaying access costs"* describes what
the code does on the fast path and the opposite of what it does on the slow one.

Two ways out, both small: keep the `ShoalResponse` in the `BTreeMap` rather than the `AlignedVec`,
or read the index out of the frame so the archive is never touched until the response is returned.
The first is the smaller change; the second is what would let a response be validated exactly once
whatever order it arrives in.

**Affects `send()` and `stream()` and not `stream_unordered()`**, which returns responses as they
land and never reorders — which is also what makes the pair a ready-made control.

**Found while tracing the response path end to end**, with O36 and O37.

### O39. Routing a multi-partition get is quadratic before the query reaches a table

| | |
| --- | --- |
| **Rank** | **A4**, beside O13 — the same asymptotic in the same caller-set *n*, one layer earlier |
| **Impact** | **Measured** — a quadratic term of **0.0109 ns·n²** beside a linear **4.13 ns·n**, fitted to the two widest points of `routing/split_by_shard/get`. That is 3% of the split at *n* = 16, **14.5%** at 64, **40%** at 256, and a projected 73% at 1024 |
| **Difficulty** | **S** — a `HashSet<u64>` of placed keys, or sort-and-dedup the key list once |
| **Depends on** | ~~a `routing` bench, which is unbuilt~~ — **discharged**, built as [F24](../features/routing-benchmarks.md) |
| **Blocks** | nothing |
| **Tradeoff** | None — the dedup and the ordering both survive |
| **Benchmark** | `routing/split_by_shard/get` at *n* ∈ {1, 2, 4, 16, 64, 256}, against `routing/split_by_shard/write` as the control ([F24](../features/routing-benchmarks.md)). **Built and run.** The control is flat to **0.3%** across all six points at 2.72 ns, so every nanosecond the get arm moves is the key count and not the call. `macro/fanout/*` sweeps the same *n* end to end and cannot attribute anything here |

`group_by_shard` places each partition key with the shard that owns it, and deduplicates by
scanning every key it has already placed:

```rust
// a key we have already placed names a partition we are already reading
if grouped.iter().any(|(_, keys)| keys.contains(key)) {
    continue;
}
```

`shoal-core/src/server/routing.rs:36-40`, `group_by_shard`

`grouped` holds one `Vec<u64>` per shard, and `keys.contains` is a linear scan. So placing the
*i*-th key costs a walk over the *i*−1 keys already placed, and routing a get naming *n* partitions
costs **O(n²)** comparisons — before the query is serialized to a shard, before a table is reached,
and on the coordinating shard that every share of that query passes through.

The `find` on the next lines is a second linear scan, over shards rather than keys. That one is
bounded by the core count and is not the problem.

**Why this is not [O13](#o13-a-multi-partition-get-is-quadratic-in-the-partitions-it-names).** O13
is `PendingGet::rank` and `filled_before`, inside a table, on the shard that answers a share. This
is `group_by_shard`, in `routing.rs`, on the shard that splits the query. They are the same
asymptotic in the same *n* — a number the caller chooses directly, by naming partition keys — at two
different layers, and a fix for either leaves the other. **A `macro/fanout/n` curve that bends
therefore has two candidate causes and cannot tell them apart**, which is worth knowing before that
curve is used as evidence for O13: the note under
[the adjudication table](#which-entries-a-benchmark-can-currently-adjudicate) says `fanout` answers
O13's *question* rather than its cost, and this entry is a second reason that is true.

**The fix is smaller than O13's.** The keys only need to be deduplicated, and the order within a
shard preserved — a `HashSet<u64>` of what has been placed does both and changes nothing else. The
ordering guarantee this function carries, which
[Resolved #26/#39](resolved/partition-order.md#invariants-to-uphold) depends on, is a property of the
per-shard `Vec` and not of the dedup scan.

**Established by reading the source**, while tracing the response path for the copy accounting on
[Row size and what it costs](../tables/row-size.md). It was found by looking for something else,
which is the usual way, and it had gone unfiled because the routing layer had no benchmark pointing
at it. **It has one now** ([F24](../features/routing-benchmarks.md)), written in the same change,
and the entry was measured before it was ranked rather than after.

**What the measurement says, including the part that argues against acting on it.** The curve is
superlinear and the control is flat, so the quadratic is real:

| *n* | `split_by_shard/get` | per key | quadratic share |
| ---: | ---: | ---: | ---: |
| 1 | 11.32 ns | 11.32 ns | 0.1% |
| 2 | 35.10 ns | 17.55 ns | 0.1% |
| 4 | 38.02 ns | 9.51 ns | 0.5% |
| 16 | 93.06 ns | 5.82 ns | 3.0% |
| 64 | 309.08 ns | 4.83 ns | **14.5%** |
| 256 | 1.774 µs | 6.93 ns | **40.4%** |

**But routing is nanoseconds against a query that costs tens of microseconds.** At *n* = 256 — the
widest arm `macro/fanout` runs — the whole split is 1.77 µs, of which 717 ns is the quadratic, against
a read service time of roughly 40 µs. Removing it entirely would buy under 2% of that query and
nothing at all of a query naming one partition, which is almost all of them. **So this is a correct
entry that does not deserve a high rank**, and the honest reading is that the axis has to reach
*n* = 1024 before the term dominates its own function, by which point the query is doing a thousand
partition reads that dwarf it anyway.

It is filed at **A4** beside O13 because it is S-sized, has no tradeoff, and is a genuine asymptotic
in a caller-set quantity — not because a capture is waiting on it. The more useful thing the
measurement bought is the warning above: **`macro/fanout`'s curve now has two known quadratics under
it**, and anybody about to read that curve as evidence for O13 has to subtract this one first.

**`find_shard` is not the problem, and that is now measured too.** `routing/find_shard` is **flat at
392 ps across 1, 4, 12 and 64 shards** — 0.4% of spread across a 64× change in the ring — which is
the tablet ring answering in constant time exactly as
[Resolved #11/#12/#37](resolved/tablet-ring.md) said it would. The lookup this entry calls once per
key is not what makes the function quadratic; the dedup scan around it is.

---

### ~~O40. A row read out of an archive is materialized before it is re-serialized~~

**Done**, by [F28](../features/rearchived-rows.md), and with it
[O2](#o2-every-returned-row-is-copied-at-least-twice--the-resident-half-is-done-done). An unprojected get whose partition is still
an archive now points at each archived row where it lies and serializes the reply straight from
those pointers. The missing direction — a serializer from an archived value back into its own
layout — is generated per row type by `shoal-derive`, field by field, against rkyv's own archived
struct.

**Measured at −95.5% and −95.8%** on `partition_sorted/maybe_loaded/get_all` at 1024 and 4096 rows
(`f28-rearchive`), against a `build_all` arm carrying the old behaviour in the same build.

**Two things this entry got wrong, both worth keeping.** The **XL** grade rested on the derive
having to recurse through field types it cannot see; the answer was to stop trying, and fall back
**per field** rather than per row — a type the derive cannot see inside materializes that one
field, and every field around it is still written out of the archive. Nothing is refused, no schema
stops compiling, and the change came out **M**. And the entry did not mention `Option`, which is
the one shape that could not be written by hand at all, because `ArchivedOption`'s tag type is
private to rkyv; it is served by substituting `ArchivedRef<'_, T>` into rkyv's *own* generic impl,
which is the trick that makes the whole thing compose.

**The last paragraph of the entry — that item 80 left the sorted table with no control — was
overtaken** by [Resolved #80](resolved/never-flushed-partitions.md), which landed first. Both
tables reach both paths now, and both are tested for it as counts.

The entry as filed:


| | |
| --- | --- |
| **Rank** | **C1a**, inheriting [O2](#o2-every-returned-row-is-copied-at-least-twice--the-resident-half-is-done-done)'s place — the open half of the largest established win |
| **Impact** | **Measured per byte** as part of O2: the response codec grows ×432.8 on decode and ×72.2 on encode over 64 B → 64 KiB, and the `f24-routing` stage breakdown puts `execute` at ×65 over 1 KiB → 512 KiB. What is *not* separated is how much of that belongs to the archived path rather than the resident one, because no capture distinguishes them |
| **Difficulty** | **XL** — a per-row-type re-serializer emitted by `shoal-derive`, recursing into field types it cannot see |
| **Depends on** | nothing that is missing; the design question is the whole of it |
| **Blocks** | nothing |
| **Tradeoff** | Contained — no wire format change. The bytes are the same either way, which is the property [F27](../features/grouped-responses.md) already relies on |
| **Benchmark** | `partition_sorted/maybe_loaded/get_all` against `partition_sorted/get_all` — the archived scan against the resident one — is the pair that would price it, and both already exist. What is missing is an arm that runs the same rows both ways in one build, the way [F25](../features/read-buffers-are-filled-not-zeroed.md) ran `body/{zeroed,uninit}` |

`MaybeLoaded::collect_archived` builds an owned row per row returned:

```rust
found.push_built(P::from_archived(row));
```

`partitions.rs`, and the unsorted twin beside it. [F27](../features/grouped-responses.md) removed
the same copy from the resident path by pointing at the row instead
(`found.push_resident(identity(row))`), and cannot do it here, for a reason worth stating precisely
because it is not a matter of effort.

**rkyv has no way to serialize an archived value back into its own layout.** There is no
`impl Archive for ArchivedString`, none for `ArchivedVec`, and none for any type the derive
generates. The only archived types that are re-serializable are the ones whose archived form is
themselves — rkyv's own `rend` scalars, `u8`, `i8`, `bool`, `()`. Verified against
`rkyv-0.8.12/src/impls/`.

The pieces to build one exist, one level deep. `ArchivedString::serialize_from_str`
(`string/mod.rs:81`) writes exactly what `impl Archive for String` writes;
`ArchivedVec::serialize_from_slice` (`vec.rs:90`) does the same for a slice whose element archives
to itself. So a mirror is writable field by field for a row of scalars, `String`s and
`Vec<u8>`-shaped collections.

**Where it stops is `Vec<Tag>` for any `Tag` the schema declares elsewhere.** `ArchivedVec<ArchivedTag>`
cannot be borrowed back into anything serializable, and `shoal-derive` sees only the *syntax* of a
field's type — it cannot look inside `Tag`, which may live in another crate. So the derive would
have to emit a re-serializer that recurses through types it cannot enumerate, or the feature would
have to be refused for any row with a nested user type, which is a rule a schema author would hit
without warning.

**Two things make this smaller than it looks.** The first is that only the *first* copy is at
stake: the archived path loses `PendingGet::finish`'s re-collect and the gather's rehash the same
way the resident path did, since those are [O36](#o36-every-get-re-collects-its-rows-into-a-fresh-vec-even-when-it-read-one-partition)
and [O18](#o18-the-gathered-reorder-rehashes-every-rows-partition-key) and both are done. The
second is that a projection is not covered by this or by O2 either way — a projection is a strict
subset of its row and has to be built whatever the row is held as.

~~**And it is not reachable on the sorted table today for an unrelated reason.**
Item 80
keeps `check_disk` set on any sorted partition that was never written to disk, which refuses that
table the resident path as well. Fixing that is `S` and would be worth doing before anyone prices
this one, because until it is fixed the sorted table's archived path is the *only* path it has and
the comparison has no control.~~ Item 80 is fixed
([Resolved #80](resolved/never-flushed-partitions.md)): a sorted partition that was never written to
disk has its `check_disk` cleared, which is what refused the sorted table the resident path.

---

### O41. Reordering a gathered get allocates a `Vec` per partition

| | |
| --- | --- |
| **Rank** | **A5**, beside the other near-free entries on paths every split get takes |
| **Impact** | **Measured** — it is what is left of `order_by` at high group counts, and it is why [O18](#o18-the-gathered-reorder-rehashes-every-rows-partition-key)'s win falls from ×15.8 at four partitions to ×1.16 at 256 |
| **Difficulty** | **S** — a different way of moving the runs, in one function |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None |
| **Benchmark** | **Built and it is what found this**: `wire_codec/response/gather/{hash,groups}`, 1024 rows swept across 1, 4, 16, 64 and 256 partitions ([F27](../features/grouped-responses.md)) |

`GetRows::order_by` puts the runs of a merged get back into the order the query named their
partitions in. It ranks the groups — which is the part that replaced hashing every row — and then
moves the rows, like this:

```rust
// cut the rows into their runs, from the back so each cut is the tail of what is left
let mut rows = std::mem::take(&mut self.rows);
let mut runs: Vec<Vec<T>> = Vec::with_capacity(self.groups.len());
for group in self.groups.iter().rev() {
    let at = rows.len() - group.len as usize;
    runs.push(rows.split_off(at));
}
```

`shoal-proto/src/shared/responses.rs`, `GetRows::order_by`

**One allocation per group**, plus one per `append` back into the output. The moves themselves are
O(n) in the rows and unavoidable — the rows genuinely have to be permuted — but the allocations are
O(*groups*) and are not.

**This is the whole of what is left at the wide end.** The captured numbers on
[F27](../features/grouped-responses.md#performance) put the grouped reorder at 1.02 µs against the
hashing one's 16.08 µs over four partitions, and at 15.79 µs against 18.29 µs over 256 — same rows,
same total moves, 256 allocations instead of four.

**Two ways out, and the obvious one is worse than it looks.** Collecting into a `Vec<Option<T>>`
and taking each row out in ranked order is one allocation total, and costs `size_of::<Option<T>>()`
per row instead of `size_of::<T>()` — for a wide row with a niche that is free, and for one without
it is a whole extra tag per row on a path that exists to stop copying wide rows about. The better
shape is probably to compute the permutation and apply it in place with a cycle walk, which needs
no second buffer at all and is a well-known routine; the reason it is filed rather than done is
that it is fiddly to get right and the payoff is bounded by a case — many partitions holding few
rows each — that the fan-out workload drives and the grid does not.

**Worth taking with whatever next touches this function**, which is the same argument
[O36](#o36-every-get-re-collects-its-rows-into-a-fresh-vec-even-when-it-read-one-partition) was
eventually closed under: it was `S` for four features and was done in an afternoon by the change
that rewrote the code around it.

---

### O42. A get replayed after a disk read copies rows its partition is now holding

| | |
| --- | --- |
| **Rank** | **A5**, with the other near-free entries — one flag on one branch, on a path every cold read takes |
| **Impact** | **Argued, and bounded to one get per partition read.** It is the full cost [O2](#o2-every-returned-row-is-copied-at-least-twice--the-resident-half-is-done-done) used to be — a deserialize and a serialize per row — paid once, on the first get after a partition comes off disk. Every get after it is answered out of the archive |
| **Difficulty** | **S–M** — the flag is one line; what it needs is for a replayed get to be able to answer in place, which is a question about `PendingGets` rather than about rows |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained — no wire format change, the same as F27 and F28 |
| **Benchmark** | None, and the micro layer cannot reach this: it is about *which* path a running server takes, not what either path costs. `macro/get_sorted` against a cold table is the shape that would show it |

A get naming a partition that is on disk and not resident parks on the read and is replayed once
the load lands. `can_answer_in_place` refuses the sealed path to any get that has parked:

```rust
// a get that has already parked holds rows from an execution that has ended
if self.pending_data.is_parked(&(meta.id, meta.index)) {
    return false;
}
```

`persistent/sorted.rs`, and the unsorted twin beside it

That is correct as written — a parked get's earlier executions found rows that have to outlive the
execution that found them, so they are owned by definition. But by the time of the replay the
partition it was waiting for is `Accessible`, and its rows are exactly the rows
[F28](../features/rearchived-rows.md) can now write straight out of the archive. So the get that
paid for the disk read also pays the old copy, and the getters behind it do not.

**Found by probing rather than by reading.** With a probe on `RowSink::push_archived` and another
on `RowSink::into_owned`, the first get off disk reaches both and the second reaches only the first.
Nothing failed and no test could have caught it, because both paths answer identically — the same
trap that hid [item 80](resolved/never-flushed-partitions.md) inside F27, which is why the probe
was run at all.

**The shape of a fix.** A replay whose *only* outstanding partition is the one that just loaded
holds no rows from an earlier execution — `PendingGets` is empty for it — so it could take the
sealed path unchanged. That is a narrower condition than `is_parked` and is cheap to test for. A
get that parked on several partitions genuinely cannot, and should keep copying.

---

### O43. A borrowed row costs a discriminant it usually does not need

| | |
| --- | --- |
| **Rank** | **A5**, with the near-free entries — but it is a **regression this repository introduced**, not a cost that was always there |
| **Impact** | **Measured, in isolation, back to back on one machine**: `wire_codec/response/build/borrowed` is **+34.1%** at 16 rows, **+33.8%** at 256, **+38.5%** at 1024 and **+40.4%** at 4096, comparing `a1b0cff` against [F28](../features/rearchived-rows.md) |
| **Difficulty** | **M**, and possibly not worth taking — see below |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Any fix has to keep one `Vec` holding rows of both kinds, which is what the enum is for |
| **Benchmark** | **Built**: `wire_codec/response/build/{owned,borrowed,archived}` at 16, 256, 1024 and 4096 rows |

[F28](../features/rearchived-rows.md) made `RowRef<'a, T>` a two-variant enum so that one reply can
carry rows pointed at in a resident partition beside rows pointed at in an archive. A get across
several partitions is routinely a mixture of the two, so the reply cannot be homogeneous.

The cost is paid per row on **every** borrowed reply, including the ones with no archived row in
them at all:

- the `Vec` element is **16 bytes instead of 8** — a pointer and a discriminant, padded — so a
  4096-row reply writes 32 KiB more than it needs to;
- `resolve` and `serialize` each gained a match, with an arm that is `unreachable!()` because the
  value and its resolver must be the same variant. That arm is per row.

**It is not a reason to revert anything.** The resident path is still **6.3×** faster than copying
the rows first (35.5 µs against 224.2 µs at 4096 rows), which is the whole of what
[F27](../features/grouped-responses.md) bought; this gives back a third of the margin on top of that
win, in exchange for making the archived path 24× faster. But it is a real cost on the path most
gets take, and it went in without being noticed until the arm that prices it was read.

**Two things to try, in order.** First, check whether it is the discriminant or the panic: the
unreachable arm may be blocking inlining or dragging panic machinery into a per-row loop, and
restructuring so the match is on the resolver alone would settle that without changing the layout.
Second, if it is the layout, there is no obvious safe fix — `&T` and `&Archived<T>` are both
non-null so no niche is available for a two-pointer-kind enum, and pointer tagging would depend on
an alignment a `#[repr(C)]` row of bytes does not have to give. Measure the first before designing
for the second.

### O44. One trace per request costs a span per query and one per frame

| | |
| --- | --- |
| **Rank** | **A7** — beside [O25](#o25-two-instrument-spans-remain-on-per-query-paths), and unrankable for the same reason |
| **Impact** | Argued — one extra registry slab insert per query and one per frame, at `level: Info` |
| **Difficulty** | S — the cost is one `info_span!` call, and lowering it means losing what it bought |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | **Not contained** — every span on the query path re-parents off `Coordinator::route`, so removing it fragments the trace rather than shortening it |
| **Benchmark** | none, and the honest reason is [O25](#o25-two-instrument-spans-remain-on-per-query-paths)'s: the cost is in the baseline binary and absent from nothing in `docs/perf/` |

Filed by [Resolved #89](resolved/fragmented-query-traces.md) against itself, because a fix that
adds work to the per-query path should say so on this page rather than in its own *Performance*
section alone.

What that change did to the per-query cost, at `level: Info`, which is what the committed
`shoal.yml` names:

| Span | Per | Net |
| --- | --- | --- |
| `Coordinator::route` | query | **replaces** `Coordinator::send_to_shard`'s, which was per bundle |
| `Shoal::request` | frame | one more |
| the loader's two | partition read | none — they existed, and only gained parents |
| the response write | response | none — covered by entering the query's own span, which is what the relay already did |

So for a bundle of one, which is the common case and every arm of the isolating set, the query path
is **one span heavier** — the request root. For a bundle of *n* it is *n* heavier, because the span
that used to be shared is now per query. [F5](../features/flushed-sweep-gate.md) counted 711,638
slab inserts per run for a single per-message span, which is the order of magnitude to hold this
against.

**The cheap fix is the wrong one.** Dropping `Coordinator::route` to `DEBUG` would cost nothing at
`Info` and would silently re-root every span beneath it into its own trace, because `tracing` turns
an empty parent into a new root rather than an orphan — the exact defect item 89 fixed, reintroduced
by a level. Every span on this path has to sit at one level, because every one of them is a parent
to something. A *leaf* could safely sit lower, and item 89 built one — a span around the socket
write — then removed it, because the query's own span already covers those instants.

**What would actually settle it** is the pair of runs [O25](#o25-two-instrument-spans-remain-on-per-query-paths)
asks for and nobody has taken: one capture at `level: Off` and one at `level: Info`, on the same
commit. That measures both entries at once, which is a reason to take it once rather than twice.
Until then this is argued, and the number to argue against is F5's.

**The trace this prices now spans two processes.** [F35](../features/wire-trace-context.md) joined
the client's half to the server's, which changed nothing in the table above — every span here is on
the server and none of them moved — and added two more on the *client's* per-query path. Those are
[O45](#o45-the-clients-return-half-costs-two-spans-per-response) rather than more rows here,
because they are in a different process and a different crate, and because the run that would
settle them is the same one this entry has been waiting for.

### O45. The client's return half costs two spans per response

| | |
| --- | --- |
| **Rank** | **A7** — beside [O44](#o44-one-trace-per-request-costs-a-span-per-query-and-one-per-frame) and [O25](#o25-two-instrument-spans-remain-on-per-query-paths), and unrankable for the same reason |
| **Impact** | Argued — two extra registry slab inserts per **response** at `level: Info`, in the client |
| **Difficulty** | S — the cost is two callsites, and removing either loses what it bought |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | **Not contained** — `Shoal::response` is what carries a query's answers back into the trace its send opened, so removing it does not shorten a trace, it truncates one |
| **Benchmark** | none, and for the same reason as O44: the cost is in the baseline binary and absent from nothing in `docs/perf/` |

Filed by [F35](../features/wire-trace-context.md) against itself, the way O44 was filed by
[Resolved #89](resolved/fragmented-query-traces.md). A feature that adds work to a per-query path
says so here rather than in its own *Performance* section alone.

What it added, per **response** rather than per query — which for a bundle of *n* is *n* times, and
for a stream is once per row group:

| Span | Per | Net |
| --- | --- | --- |
| `Shoal::response` | frame read back | one more, in `TcpProxy::relay` |
| `ShoalResultStream::next` | response handed to the caller | one more |
| `Shoal::send_stamped` | bundle | none — it existed, and only started being parked in the `Waiter` |
| the trace context itself | traced frame | not a span: 26 bytes and one `read_exact`, and only when the client is tracing |

**This is on the client, which is the half that is meant to be cheap.** `shoal-client` links no
engine, and the 374 workloads drive it as hard as they drive the server — so two spans per response
is the same order of magnitude as O44's, arriving in the process that has the least other work to
hide it. F5's 711,638 slab inserts per run for one per-message span is the number to hold it
against, as it is for O44.

**The cheap fix is the wrong one, in the same way.** Dropping `Shoal::response` to `DEBUG` would
cost nothing at `Info` and would re-root every response into a trace of its own, since `tracing`
turns an empty parent into a new root — the defect item 89 fixed and
[item 90](resolved/divergent-layer-filters.md) fixed from the other side, reintroduced by a level.
`ShoalResultStream::next` is the one of the two that *is* a leaf and could safely sit lower; it is
at `INFO` because a query whose answer took a long time to be collected is exactly what somebody
reading a trace is looking for, and a leaf nobody can see is not worth a callsite either.

**What is genuinely contained here** is that `tracing.level` still decides all of it. The committed
`shoal.yml` names `Warn`, at which neither callsite is enabled and both cost a filter check. This
entry is about what a deployment at `Info` pays, which is the level
[F34](../features/benchmark-tracing.md) made a capture honor.

### O46. The shared WAL is a buffered file, where the intent log was direct I/O

| | |
| --- | --- |
| **Rank** | **B5** — argued and contained, waiting on the replication arms' capture |
| **Impact** | Argued — a page-cache copy per batch on the write path and a page-cache read per segment scan, on a node whose quorum cost is the fsync those pages precede |
| **Difficulty** | M — the frame format is fixed, but a batch of frames from many groups is not block aligned, and a DMA writer needs padding the reader has to skip |
| **Depends on** | a capture of `macro/cluster/replication/durable` on the benchmark host |
| **Blocks** | nothing |
| **Tradeoff** | Contained — the frame and the store's contract do not move; the alignment does |
| **Benchmark** | `macro/cluster/overhead/nodes/3` against `macro/grid/unsorted/r50/1024` at matched shards, which does not exist yet ([todos](todos.md#distribution)) |

Filed by [F40](../features/replication.md) against itself. The standalone intent log writes
O_DIRECT through a `DmaStreamWriter` that rounds every buffer up to the device's alignment
([F23](../features/self-sizing-staging-buffer.md)); the shared WAL writes a batch of frames from
every group a shard hosts with one `write_at` on a `BufferedFile` and one `fdatasync`, and reads a
sealed segment for compaction and for openraft's replication below the durable watermark with
`read_at` on the same file. The choice was made for the sync: what a quorum counts is the
`fdatasync`, a batch is whatever appended while the last one was in flight, and padding every
batch to an alignment so that DMA could take it would spend the bytes the batch was meant to save.
What it costs is a kernel copy per batch and a page-cache read the archive reader avoids -
neither is measured, and the write path this sits on is
[waiting on the device](../performance/baseline.md#profile--where-the-time-goes) by thirty
milliseconds a call on the benchmark host, which is why this is Tier B and not Tier A.

### O47. A follower's fsync may be waiting for the leader's rather than running beside it

| | |
| --- | --- |
| **Rank** | **B6** — argued from one smoke run, waiting on the capture that would show it |
| **Impact** | Indicated — the durable quorum's median was 2.1× the single-copy median on the development host, which is what two syncs in series cost and not what two in parallel do |
| **Difficulty** | S to establish, unknown to change — the order is openraft's, and the shared device is the host's |
| **Depends on** | a capture of the three replication arms on the benchmark host, and a per-shard stage record of the append path |
| **Blocks** | nothing |
| **Tradeoff** | Not yet known — the question is whether the leader replicates an entry before or after its own `IOFlushed`, and whether three processes fsyncing one device serialize in the device rather than in the code |
| **Benchmark** | `macro/cluster/replication/durable` against `macro/cluster/overhead/nodes/3`, the F40 smoke numbers on the [F page](../features/replication.md#performance) |

Filed by [F40](../features/replication.md). The [C5](../distributed/replication.md#what-it-costs)
model of a healthy write is `max(local_sync, min(follower_B, follower_C))` - a leader that sends
the entry to its followers and syncs its own copy at the same time pays one sync's latency plus a
round trip. The smoke run paid two: 52.3 ms at the median against 24.8 ms for the same write
replicated to nobody, on the same three nodes with the same cores. Two explanations fit, and the
entry exists to name both rather than pick one: openraft's leader may append locally and replicate
only once its own flush completes, in which case the fix is in how the store signals; or the three
processes' `fdatasync`s queue in the one device the host has, in which case there is nothing to fix
on one machine and the benchmark host's capture on separate devices is the measurement. The volatile
arm, which pays the round trip and no sync, came in at 1.7 ms - so whichever it is, the second sync
is what the durable quorum costs here, and the lane is not.

### O48. Resolving a segment scans every group's whole index

| | |
| --- | --- |
| **Rank** | **B7** — argued, contained |
| **Impact** | Argued — `frames_in` walks every entry of every group named in a segment to find the ones in it, on every sweep that hands a segment over; the index is bounded by `retained_entries` per group, so the walk is `groups × retained` per handoff |
| **Difficulty** | S — a per-segment list of the frames it holds, built as they are staged and pruned as they are truncated or purged |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained — the list is the index's mirror, and the invariant is that the two agree |
| **Benchmark** | none that exercises it: a sweep runs every ten deadline ticks and hands over at most a few segments, so the walk is off every query path |

Filed by [F40](../features/replication.md). The store keeps one `BTreeMap` of index to location per
group and a per-segment record of each group's last log id in it; resolving a segment for the
compactor asks for the frames of some groups that lie in one generation, which the store answers by
walking each group's map and keeping the entries whose location names it. At ten thousand retained
entries and thirty-six groups a node that is a third of a million comparisons per handoff, on the
shard loop, between two messages. It is off every query path and it is bounded, which is why it is
filed and not fixed; a per-segment frame list is the fix when a sweep shows up on a profile.

A sweep did show up: [O160](#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds)
measured a 40 MiB segment's hand-off at 1 to 4 ms of a Zen1 shard's loop. [O200](#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)
took the hold rather than the walk:

- each group's walk ends at its last entry in the segment, so no later segment's entries are walked;
- each table's groups are walked in id order, so nothing is sorted;
- the walk is taken 1,024 entries a step, past its first from the loop's second inbox.

The walk still visits each group's entries from its checkpoint, so a checkpoint far behind the segment costs
steps, not a hold. The per-segment list is still not built: it would add a push to every append and a mirror
of the index that truncations, exclusions and forgets have to keep in step, against a walk that no longer
holds the loop.

### O49. One barrier per group per bundle rather than per read

| | |
| --- | --- |
| **Rank** | **B8** — indicated, contained |
| **Impact** | Indicated — the smoke run of `macro/cluster/reads/barrier` paid a barrier of 590 µs on average per read, 147 of 200 of them a hop to the leader; a bundle of many `Quorum` reads over one group pays it once per read |
| **Difficulty** | M — the barrier's read index is a bound for every read of that group issued after it was obtained, so one per group per bundle serves them all; the plan travels per share and would have to say which barrier it may share |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained — the reads in a bundle already promise no common snapshot, so a shared barrier promises nothing less than a barrier each |
| **Benchmark** | `macro/cluster/reads/barrier`, once an arm sends more than one read a bundle; the current arm sends one |

Filed by [F41](../features/read-consistency.md). `await_read_barrier` obtains a read index per
group per read, on a task per read, because a read is the unit that reaches it. A ReadIndex
barrier is a bound on everything acknowledged before it was asked, so every strong read of the
same group in the same bundle - issued after the barrier - may apply through the same index; the
heartbeat round is the cost, and one round covers them. The saving is the round and the hop,
which is most of what a strong read costs over a `One` read at smoke scale. Not taken because no
arm and no fixture test sends a bundle of strong reads over one group, so nothing would show it,
and because the plan is per share: a shared barrier needs an identity on the plan and a table of
barriers in flight per group on the shard, which is a design pass.

### O50. A read plan is built and cloned per share

| | |
| --- | --- |
| **Rank** | **B9** — argued, contained |
| **Impact** | Argued — `read_plan` builds a `ReadPlan` per query on the coordinator and every local share clones it for its slot; the tokens are an ~~`Rc<[SessionToken]>`~~ `Arc<[SessionToken]>` so the clone is ~~a count~~ an atomic count and two words, and a remote share copies the tokens into its entry |
| **Difficulty** | S — a plan per query held once and a slot beside the metadata, or the tokens filtered once per bundle rather than once per query |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained |
| **Benchmark** | none that would show it: the clone is one ~~`Rc`~~ atomic increment on a path that then sends over a channel |

Filed by [F41](../features/read-consistency.md). Every query in a bundle filters the bundle's
tokens to its table and builds a plan, and every share of it takes a clone; a bundle of a hundred
gets over one table with sixteen tokens filters sixteen tokens a hundred times. It is a few
hundred nanoseconds on the coordinator, which the `grid` arms did not move at smoke scale, and it
is filed because the number of tokens is the one thing here a client controls.

**The `Rc` was a defect, not an optimization.** A share's plan is cloned on the coordinator and
dropped on the shard that runs it, so the count was raced on by two threads and a get naming two
partitions crashed the node ([Resolved #133](resolved/read-plan-rc-across-shards.md)). The `Arc`
that replaced it costs one atomic increment per share, which is still below anything a benchmark
here could show.

### O51. Every committed write answers with a forty-eight byte token

| | |
| --- | --- |
| **Rank** | **B9** — argued, contained |
| **Impact** | Argued — a committed write's answer down a connection that granted `CLIENT_CAP_READ_OPTIONS` carries a 48 byte token and a third `IoSlice`, whether or not the caller will read it; every client this repository builds asks for the capability |
| **Difficulty** | S — a per-connection or per-send opt-in for the token, or a client that asks only when a `SendOptions` will use one |
| **Blocks** | nothing |
| **Tradeoff** | Contained — a client that never reads tokens loses nothing but the bytes |
| **Benchmark** | `macro/cluster/replication/durable`, whose every write now carries the token, against the F40 capture of the same arm |

Filed by [F41](../features/read-consistency.md). The token is minted in `answer_proposal` for
every `Applied` and `Duplicate` outcome and framed by the relay whenever the connection's hello
asked for the section, which the client always does. Forty-eight bytes against a response of a
few hundred, and one more slice in a vectored write that was already two. Filed rather than
gated because the alternative - a client that decides per send whether it will want the token of
a write it has not yet seen the answer to - is a worse API than the bytes are a cost, until a
capture says otherwise.

### O52. A snapshot copies every record of the archives into one file

| | |
| --- | --- |
| **Rank** | **B10** — argued, contained on the wire and not on the compactor |
| **Impact** | Argued — `cut_snapshot_file` reads every partition of every tablet the group covers, writes each into the snapshot file, fdatasyncs it and hands the path to the lane, which reads it again; a group's snapshot costs the table's compactor twice the archives' bytes in I/O before a byte moves, and the sender holds a second copy of the rows on disk until the transfer's retirement |
| **Difficulty** | L — pinning means the compactor may not delete or rewrite a partition file under a snapshot, so the archive map needs a reference per generation and the lane a reader that walks the pinned set in a stable order; the manifest already carries the boundary and the checksum a pinned set would have to be computed over lazily |
| **Blocks** | nothing |
| **Tradeoff** | Contained on the wire — the receiver's format is the same either way; not contained on the sender, where a pinned generation is what O9's rotation walk and the compactor's merges would have to respect |
| **Benchmark** | `macro/cluster/catchup/snapshot` on the benchmark host, whose `snapshot_bytes` and `seconds_to_converge` are the cut's cost plus the transfer's; the fixture's `snapshot_has_one_stable_boundary_under_writes` is what keeps a pinned cut honest |

Filed by [F43](../features/node-recovery.md). The copy was chosen because it makes the cut's
boundary a property of one file rather than of a set of files and a map, which is what the
crash matrix and the checksum are computed over, and because the table's compactor is the one
writer of the archives, so cutting there needs no lock. The cost is paid once per snapshot per
group, off the foreground, and a snapshot is taken only when a member is behind the purge
point or the retention budget forces one. Filed rather than gated because a cut that is one
file was the smaller thing to get right first.

**Priced in round 14.** On titan under the mixed bench a Movie set's cut took 5.5 to 8.4 s and
its send and install 1.4 s, so streaming the cut could have overlapped at most the smaller part.
The cut's time was its reads, one per record, which
[O78](#o78-a-snapshot-cut-read-one-record-at-a-time-in-key-order) addressed instead. The disk a cut
holds on the sender is still this entry's, and matters at a terabyte a node, not at the lab's
scale.

### O53. The assembler keeps a map of received chunks and forgets them on a restart

| | |
| --- | --- |
| **Rank** | **B11** — argued, contained |
| **Impact** | Argued — `Assembler` keeps a `BTreeMap` of the chunks received past the prefix, one entry per out of order chunk, and its state lives in memory; a receiver that restarts mid-stream answers the next `End` with `Resume { from: 0 }` and the sender starts over, whatever was on disk |
| **Difficulty** | S — a bitmap over `total / chunk` bits replaces the map, and the prefix's extent written beside the partial after each fdatasync is what a restart would resume from; the marker and the redo at open already know the directory |
| **Blocks** | nothing |
| **Tradeoff** | Contained — the sender's side is unchanged, since `Resume { from }` is already the protocol |
| **Benchmark** | `macro/cluster/catchup/snapshot` with a receiver restarted mid-stream, which no arm does; the fixture's `snapshot_duplicates_and_resume_are_safe` covers the resume within a process |

Filed by [F43](../features/node-recovery.md). The map is the simpler structure and a lane
delivers in order, so it holds nothing in the common case; the restart is the real gap, and
it was left because a restart mid-install is the crash matrix's problem and a restart
mid-stream is only a slower catch-up.

### O54. A scrub reads every archived partition of a group once per pass

| | |
| --- | --- |
| **Rank** | **B12** — measured in shape, contained |
| **Impact** | Measured in shape — a canonical cut hashes every resident partition on the loop and reads every non-resident one off the archives on a task, so a pass over a group costs the group's disk once: `cluster.background.bytes` on `macro/cluster/background/repair` is exactly that, and a scheduled scrub spends it every `scrub_interval`. At smoke scale on the development host every partition was resident and the cost was the loop's hashing alone; at full scale the archived pass is the whole of it |
| **Difficulty** | M — an incremental per-partition digest kept in the archive map, written by the compactor beside each entry and folded by the cut without reading the record, would make a pass a walk of the map rather than of the disk; the digest has to be the canonical one over re-serialized rows, so the compactor pays the re-serialization it already does for the write, and a record read for any other reason still verifies its checksum |
| **Blocks** | nothing; a scheduled default for `scrub_interval` ([Q12](../distributed/protocol.md#q12-at-m8)) waits on the full-scale measurement first |
| **Tradeoff** | Contained — the map grows by eight bytes an entry and the `SerializedMap` format moves, and a digest in the map is a digest a corrupt map could misreport, which the map's own checksum covers |
| **Benchmark** | `macro/cluster/background/repair`, whose `bytes` over `seconds` is the rate a pass reads at and whose `during` against `before` is what it costs the foreground |

Filed by [F44](../features/repair.md). A cut that reads the disk was the smaller thing to get
right first, and it is what makes the digest independent of anything the compactor wrote
beside the record - which is worth keeping in mind before the map carries the digest, since a
digest the compactor computed is not evidence against the compactor.

### O55. A learner inside the retained log is fed a snapshot when the leader's cached cut is newer than its purge point

| | |
| --- | --- |
| **Rank** | **B13** — argued, contained |
| **Impact** | Argued — a move's destination starts with no log, and openraft feeds a member with no log from the leader's earliest retained entry unless the leader has a snapshot past that entry, in which case the snapshot goes first. A group that has cut a snapshot since its purge point - which under `LogsSinceLast(checkpoint_entries)` is most groups most of the time - therefore feeds every new learner the whole of its archives over the bulk lane and then the tail, where a group whose retained log reaches back far enough could have fed the log alone. The migration arm's `bytes` says which happened: zero at smoke scale, where the log fed it |
| **Difficulty** | M — the choice is openraft's, made from `last_purged_log_id` against the snapshot's `last_log_id`; shoal decides what it *offers* as its current snapshot, and could decline to offer one to a replication stream whose target is a learner the retained log covers. The cost of getting it wrong is a learner that waits for a log the leader purges under it, which the library recovers from by sending the snapshot after all |
| **Blocks** | nothing; a transfer budget ([C8](../distributed/rebalancing.md#transfer-budgets), M9b) is where the bytes would be paced either way |
| **Tradeoff** | Contained — a snapshot fed to a learner is the same file a returning member gets, and a log fed to one is the same entries a follower gets |
| **Benchmark** | `macro/cluster/migration/move`, whose `bytes` against `entries` says which path fed the destination and whose `catching_up` says what it took |

Filed by [F45](../features/replica-migration.md). The arm was built to price the transfer
before anything decided how to shape it.

### O56. The planner recomputes every rule set on every look

| | |
| --- | --- |
| **Rank** | **B14** — argued, contained |
| **Impact** | Argued — `drive_plans` builds a `TabletMap` from the state and asks `rule_sets_served` and `groups_of` for every table each time it looks at an open plan, which is `TABLET_COUNT` rule derivations and a configuration scan per tablet, per look: every `plan_interval` and every quarter second the state or the capacity moved while a plan is open, on the control core. At the fixture's scale it is a millisecond; at a thousand groups it is the same loop over the same four thousand tablets, since the sets are a function of the placement and the configurations and both change rarely |
| **Difficulty** | S — the sets could be cached on the map by its version, or the planner given the `GroupSpec`s the map already derives for `replica_groups`, which are the same sets keyed the same way |
| **Blocks** | nothing; a plan is looked at seconds apart |
| **Tradeoff** | Contained — a cache keyed by map version is invalidated by exactly what invalidates the sets |
| **Benchmark** | none names it; the rebalance arms' `cluster.rebalance` windows would carry a control-core stall as a foreground tail, and the Q13 spike is where a control-plane cost is priced |

Filed by [F46](../features/capacity-rebalancing.md). `TabletMap::from_state` is what
`under_replicated_sets` and `apply_tombstone` build too, so the same cache would serve three.

### O57. Tablet bytes are rescanned from the whole archive map on every report

| | |
| --- | --- |
| **Rank** | ~~**B15** — argued, contained~~ **done** — applied and measured on the lab |
| **Impact** | Argued — `replication_report` asks each table's archive map for its bytes per tablet once per report, which is one pass over `to_archive` - every archived partition of the table on the shard - summing sizes into a vector of four thousand; a report is built on every deadline tick and sent when it differs from the last, and with `bytes` on it a shard under writes differs on most ticks. A shard with a million archived partitions walks a million entries a few times a second on its own core |
| **Difficulty** | S — a counter per tablet maintained at `set_partition` and `remove_partition` and rebuilt at open, which is what the first plan for this feature sketched; the pass was chosen because it cannot drift from the map, and the drift a counter risks is exactly the compactor's replace-in-place paths |
| **Blocks** | nothing |
| **Tradeoff** | Contained — a counter is the same figure without the pass, and `tablet_bytes_follow_the_map` is the test that would catch it drifting |
| **Benchmark** | none names it; the grid's `r50` cells on the persistent tables would carry a per-tick pass as a shard-core cost, and the kill arm's placement is where a report is built under load |

**Since [F76](../features/paged-archive-map.md)** the counters are what the map has: its index is
paged and a pass over it reads it from disk, so they are kept by each change from the chain it
replaces, carried in the manifest so an open does not count them, and `tablet_usage_by_pass` is a
scan a test compares them to.

Filed by [F46](../features/capacity-rebalancing.md). Since [F52](../features/cluster-stats.md)
the same pass counts each tablet's partitions as well (`ArchiveMap::tablet_usage`), so a counter
that replaces it has to keep both figures, or they drift apart.

**Applied** in the [cluster testing's section 11](../cluster-testing/correctness.md#11-overload-silence-and-a-nearly-full-disk)
change. `ArchiveMap` keeps a `TabletUsage` of both figures. It is counted as the map is loaded at
open, and moved by `set_partition` (the old entry off, the new one on) and `remove_partition`,
which are the only two ways `to_archive` changes. `tablet_usage` copies it, and
`tablet_usage_by_pass` keeps the old pass for the drift test. **Measured:** on titan under the
lab's mixed bench, `ArchiveMap::tablet_usage` was 1.36% of the node's samples on `ebf237e` and
absent on the fixed build ([performance](../cluster-testing/performance.md#the-admission-gate-and-the-bench)).
`tablet_bytes_follow_the_map` now also churns 2,000 inserts, replacements and removals and
checks the counters against a pass.

### O58. A rehome's moved records are copied, and a donor's archives keep the dead ones

| | |
| --- | --- |
| **Rank** | **B16** — argued, contained |
| **Impact** | Argued — an `Archives` step reads every moved record verified through `read_record` and writes it as a fresh record through `write_record` into one new archive on the destination, so a shrink costs a read and a write per record of the vanished executors, linear in what they held; and a growth's donor only drops the moved entries from its map, so its archives hold the dead records - and the space - until its own compaction rewrites them, which `compact_archives` does at fifty percent utilization and not before |
| **Difficulty** | M — archive files are table-wide and a moved entry could be re-pointed rather than copied, but `all_archives` is per executor and a compactor deletes what it owns, so a shared file needs a reference count or an owner the reclaim respects; and a donor could rewrite its live records into a fresh archive at the reclaim, which is a compaction the rehome would then own |
| **Blocks** | nothing |
| **Tradeoff** | Contained — the copy is what makes the reclaim a plain delete and the redo a plain re-copy; a shared file would make both conditional on who else names it |
| **Benchmark** | `macro/rehome/shrink` ([F47](../features/local-rehome.md)), whose `cluster.rehome.bytes` over `millis` is the copy's pace, and whose growth twin - not built - would carry the dead records as a donor's archive size |

Filed by [F47](../features/local-rehome.md).

### O59. The rehome runs on one core and blocks the start

| | |
| --- | --- |
| **Rank** | **B17** — argued, contained |
| **Impact** | Argued — `Rehome::run` builds one executor on the first shard cpu and runs every step of the manifest on it in order, and `ShoalPool::start` waits for it before the shard pool is built, so a node changing its core count holds its start for the whole move while every other core idles; the steps of different tables and different source-destination pairs are independent and could run on every core the node has |
| **Difficulty** | M — an executor per source, each with its own slice of the manifest, and the manifest's marks written from one place; the crash points and the idempotence argument are per step and survive it, the ordering between a source's copies and its reclaim does not without a barrier |
| **Blocks** | nothing |
| **Tradeoff** | Contained — one core is what makes the manifest one writer and the crash matrix one sequence; the saving is start time on a node that is already down |
| **Benchmark** | `macro/rehome/shrink` ([F47](../features/local-rehome.md)), whose `cluster.rehome.millis` is the hold |

Filed by [F47](../features/local-rehome.md).

### O60. A node's figures ride its status report as verbose JSON

| | |
| --- | --- |
| **Rank** | **B18** — measured in shape, contained |
| **Impact** | Measured in shape — `cargo run -p shoal-spike --release -- fanout` prices a `StatusReport` carrying a `NodeStats` for four busy tables at 7,766 bytes against 323 without; on one report in four (`STATS_EVERY_REPORTS`) that takes the leader's intake from 387 KB/s to 621 KB/s at 64 members and from 1.3 KB/s to 8.7 KB/s at three. Every figure is a named JSON field, every rate three floats printed at full precision, and every table carries both its hosted and its led rates |
| **Difficulty** | S — round the rates to three significant figures before serializing, send only the led rates and the applied totals and let the leader derive the rest, or carry the figures as rkyv on the control lane; each is local to `NodeStats` and its tracker |
| **Blocks** | nothing |
| **Tradeoff** | Contained — the report is the control lane's and nothing on a query's path waits on it; zero rates and idle tables are already left out, so a real report is smaller than the priced one |
| **Benchmark** | none; the spike's `fanout` table is the price, and no arm drives a cluster of 64 |

Filed by [F52](../features/cluster-stats.md).

### O61. A fast device syncs the WAL in batches too small to fill a page

| | |
| --- | --- |
| **Rank** | ~~**B19**~~ **done** — applied as a per-node setting, measured on the lab; off by default. The lab's delays, 2 and 3 ms, measured beside none on the store comparison's legs (2026-10-20 and 21): on the SSDs no faster without them, on europa's loopback 2.2 to 3.4 times as fast for 17 to 44% more device bytes ([the figures](../object-storage/store-optimizations/group-commit-delay.md#on-europas-loopback)). Since [F98](../features/commit-delay-bounded-by-the-sync.md) the delay is the most the writer waits, never longer than its last batch took to write and sync, the user's choice. Measured with the lab's delays (2026-10-22): on europa's loopback 2.2 to 3.2 times as fast as before it and within 7% of none, keeping half the device bytes the delay saved at sixteen in flight; on the SSDs no rate moved ([F98's figures](../features/commit-delay-bounded-by-the-sync.md#performance)) |
| **Impact** | Measured — on the three-node lab, one 30 s insert run wrote 16.6 GB to europa's Optane and 2.45 GB to each Zen1 host's NVMe for the same replicated rows: 6.8×. The node process itself was charged 4,776 MB of writeback on europa and about 875 MB on each other host for 554,450 inserts, and it issued 5.6k `fdatasync`s a second against about 680 on titan. **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): on europa's loopback 4 KiB puts, under F98 with the lab's delays as their ceiling, ran 3.4 times as fast at one in flight as the first run's and lead every store but SeaweedFS at sixteen in flight; on the SSDs and disks they moved by 6% or less |
| **Difficulty** | S to M — a group-commit delay in the WAL writer: once a batch completes, wait a bounded time for more frames before taking the next, but only while batches are arriving back to back |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Latency for wear and CPU: every write on a node that delays waits up to the delay longer for that node's sync. On a node that is not the slowest of a write's quorum it may cost nothing, and on the slowest it costs the delay |
| **Benchmark** | the lab's insert-only `bench` with `/proc/diskstats` and `/proc/<pid>/io` before and after ([cluster testing](../cluster-testing/performance.md#write-amplification-by-device-and-filesystem)); `macro/cluster/replication/durable` on the benchmark host for the latency side. Since [F71](../features/bench-device-memory.md) every `shoaladm bench` capture keeps the device counters of every run, so an insert arm of it shows this by itself |

Found by the [distributed cluster testing](../cluster-testing/performance.md#write-amplification-by-device-and-filesystem)
chapter. The WAL writer takes whatever frames arrived while the last batch was being written and
synced, writes them with one `write_at` and syncs them with one `fdatasync` (`server/wal/mod.rs`,
`writer`). The faster the sync, the smaller the next batch. Every batch re-dirties the page that
holds the file's tail, so the kernel writes that page back once per sync, and on btrfs each sync
also commits log-tree metadata. On europa a sync completes about every millisecond per shard, so
batches are small. The Zen1 hosts' NVMe completes one about every nine, so theirs are about eight
times larger. `nodatacow` on europa's storage directory (`chattr +C`) left the device bytes
unchanged at 16.6 GB, so this is not btrfs copying data. The remaining 1.8× between the process's
writeback and the device's writes on europa, against 1.26× on ext4, is the filesystem's
per-sync metadata. The group-commit delay is tried in [cluster testing](../cluster-testing/performance.md#o61-a-group-commit-delay),
which records the outcome.

**Applied:** `cluster.replication.wal_commit_delay`, at most 10 ms, zero by default. After each
sync the shard's WAL writer waits ~~that long~~ that long, or since [F98](../features/commit-delay-bounded-by-the-sync.md) no longer
than the batch took to write and sync, before it takes the next batch, and appends that
arrive in the wait join it (`writer` in `server/wal/mod.rs`, set by `ShardWal::set_commit_delay`
at the shard's open). Only a writer that has just synced waits, so the first append after an idle
spell is written at once. `a_commit_delay_groups_appends_into_fewer_syncs` checks the mechanism:
~~200 appends half a millisecond apart took 200 syncs with no delay and 22 with 5 ms~~ 200 appends
half a millisecond apart took 200 syncs with no delay and 22 with 5 ms before F98; since it, the test
holds each sync 4 ms, and a 5 ms delay takes at most two thirds the syncs none does.

**Outcome on the lab**, europa alone set in its `shoal.yml`, the insert bench at each setting,
europa's syncs counted by a probe on its io_uring submissions and its device writes read from
`/proc/diskstats`:

| europa's delay | europa's syncs in 10 s | europa's device writes in 30 s | Cluster inserts | p50 | p99 |
| --- | --- | --- | --- | --- | --- |
| 0 | 45,123 | 15.6 GB | 18,357/s | 25.3 ms | 506 ms |
| 3 ms | 14,215 | 7.7 GB | 18,649/s | 25.3 ms | 520 ms |
| 0 | 44,162 | 14.9 GB | 17,401/s | 25.9 ms | 601 ms |

Three milliseconds cut europa's syncs by two thirds and its device writes by half, with the
cluster's throughput and latency unchanged. A write's latency is set by the quorum, and a quorum
always includes a Zen1 host whose own sync takes longer than the delay. An earlier sequence, 0,
1 ms, 3 ms and 0 in that order, put 1 ms at 13.1 GB, −18%. Its throughput numbers could not be
used, because the table's growth moved them by more than the settings did. **Kept, off by
default.** On a device whose syncs are already slow, a batch fills while the last one syncs, and
the delay would only add latency. It is for the fast device in a mixed cluster, which the lab
has. ~~A deployment inventory cannot set it per group yet, filed in [todos](todos.md).~~ Since
[F57](../features/cluster-reconfigure.md) an inventory sets it per deployment, group or node.

**Beside the store comparison** (2026-10-20,
[the lab's group commit delay](../object-storage/store-optimizations/group-commit-delay.md#on-the-ssds)).
The comparison ran every Shoal capture at the lab's delays, 3 ms on europa and 2 ms on titan and
hyperion, and on one host found Shoal's 4 KiB puts at half Ceph's rate. On the SSD leg the same
build with no delay on any node, beside the lab's delays, in both groups:
- **No arm ran faster.** 4 KiB puts and the mixture, at one in flight and sixteen, were within in
  every run.
- **The delay saved what it was set to.** Without it titan's and hyperion's NVMe flushed 8 to 18%
  more an operation and were 10 to 16 points busier. The device bytes a byte put rose 4 to 13% in
  all but one arm.
- **At one in flight it moved a put's latency both ways.** It held the puts' p50 0.25 to 0.34 ms
  lower and their p99 1.4 to 1.5 ms higher, each apart in every run of the mixture.

The loop leg, where the comparison found the gap, is measured after the disk leg. A delay taken
only while appends are queued, the change the comparison's page plans, is designed on its
figures: on these it would behave as no delay at one in flight and win nothing.

### O62. Every compaction rewrites the shard's whole archive map

| | |
| --- | --- |
| **Rank** | ~~**B20**~~ **done** — measured on the lab, applied, kept |
| **Impact** | Measured — on the lab under a mixed load, map saves were 1,573 MB of the 2,235 MB one Zen1 node wrote in 28 seconds (70%), in bursts of up to 400 MB in one second that stalled every fsync behind them |
| **Difficulty** | S — a fold threshold proportional to the map instead of a fixed mebibyte |
| **Depends on** | [Resolved #140](resolved/intent-log-read-ahead.md), without which the longer intent logs it leaves failed a start |
| **Blocks** | nothing |
| **Tradeoff** | A restart replays up to a quarter of the map as intents instead of at most a mebibyte, and the intent log on disk is that much larger. With #140's read-ahead that replay costs seconds, not minutes |
| **Benchmark** | the lab's mixed `bench` with a bpftrace count of bytes written per file ([cluster testing](../cluster-testing/performance.md#o62-the-archive-map-rewrite)) |

**Superseded by [F76](../features/paged-archive-map.md).** ~~The fold at a quarter of the saved
map~~ There is no whole map to rewrite: a flush writes the delta as a new run and merges runs while
the newest one times `merge_ratio` is at least the next, so a partition's entry is written about
log4(N / delta) times and the whole map is rewritten only when a merge reaches the oldest run. The
map is flushed once its delta holds `delta_entries` partitions, and its intent log is begun again
once it passes 1 MiB or `delta_entries` times 128 bytes, whichever is more, so a restart replays at
most that.

Found by the [distributed cluster testing](../cluster-testing/performance.md#o62-the-archive-map-rewrite)
chapter. A table's archive map is saved whole, the map of every archived partition on the shard,
and changes between saves go to its intent log. The compactor folded the log into a new map
whenever the log passed one mebibyte (`current_flushed_pos() > Byte::MEBIBYTE`, at four places in
`compactor.rs`). With about a million partitions per shard a map is about 85–125 MB, so every
mebibyte of intents cost a hundred mebibytes of map rewrite.

**Applied:** `ArchiveMap::compaction_due` folds the log once it passes a quarter of the map as last
saved (`saved_bytes`, set at every save and read from the file at open), and never below the old
mebibyte (`MAP_FOLD_RATIO`, `MAP_FOLD_FLOOR`). A fold now writes at most four bytes of map per byte
of intent.

**Outcome:** over the same 30 second mixed bench, map saves on hyperion went from 1,573 MB to
26 MB. An A/B on the same cluster, rolling back to the old fold with `cluster upgrade --rollback`
and forward again, excluding the first run after each roll (caches cold, leadership moved):

| | Operations per second | Write p99 | Write max |
| --- | --- | --- | --- |
| Old fold, two runs | 91,000–106,000 | 174–198 ms | 461–596 ms |
| New fold, five runs | 99,500–142,800 | 128–201 ms | 290–389 ms |

Throughput rose and the worst write fell by about a third, because the bursts that stalled the
Zen1 hosts' fsyncs are gone. The median run moved less than the spread between runs, so the
change is not claimed for the median. The first rollout exposed [#140](resolved/intent-log-read-ahead.md):
hyperion's longer intent log, read one direct read per field, failed its start. **Kept**, with
#140.

### O63. Leadership never returns to a group's placement primary

| | |
| --- | --- |
| **Rank** | ~~**B21**~~ **done** — measured on the lab, applied, kept |
| **Impact** | Measured — after a few restarts and rolling upgrades, one Zen1 node led all 36 groups and proposed every write: 81,000 operations a second at a write p99 of 300 ms, against 90,000–97,000 at 217–234 ms with the leads spread 12, 12, 12 |
| **Difficulty** | S — a shard hands a group it has led for a while back to the group's placement primary |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | One leader change per group handed back, which costs that group's writes one transfer. An even spread is right for equal members, and not the best spread for unequal ones: on this lab, europa leading more than its share beat the even split |
| **Benchmark** | the lab's mixed `bench` with every group led by one node against the same with the leads spread ([cluster testing](../cluster-testing/performance.md#leadership-after-a-restart)) |

Found by the [distributed cluster testing](../cluster-testing/performance.md#leadership-after-a-restart)
chapter, and listed before that as unbuilt on [C15](../distributed/open-issues.md#filed-as-unbuilt)
("leadership moved … back to a returning node"). The placement puts each group's primary first in
its voters and spreads primaries evenly, and a group's first leader is its primary. An election
after a crash, or a handoff on a planned stop ([Resolved #139](resolved/leadership-handoff-on-stop.md)),
moves the lead to another voter, and nothing moved it back. The handoff made it worse: it picks the
most caught-up voter, so a rolling upgrade that ends with the leader tends to pile the leads onto
whichever node was restarted first.

**Applied:** `Shard::balance_leadership`, on the shard's tick. Every five seconds a shard hands at
most one group back to its placement primary, and only when all of these hold:

- it has led the group for ten seconds;
- the primary is up in the map;
- every voter is within 16 entries of its log, and a voter it has no progress for counts as behind;
- no repair, move, backup or restore is working on the group, and none of its copies here is
  quarantined;
- it has not tried to hand this group back in the last minute.

**The first cut restarted a snapshot install.** `snapshot_duplicates_and_resume_are_safe` failed
three times in three. A member being fed a snapshot had no progress in the leader's metrics, which
the check read as index zero, and in a group whose log was shorter than the allowed lag that
counted as caught up. The transfer to it failed, another voter was elected, and the member's
install started over, every fifteen seconds. Treating no progress as behind, and a one minute
retry per group, fixed it (three of three, then the whole fixture suite).

**Outcome:** after a rolling upgrade the leads went from 6/24/6 to 12/12/12 within 30 seconds.
Against every group led by titan, two runs each and the first after the upgrade excluded:

| Leads (europa/titan/hyperion) | Operations per second | Write p99 | Write max |
| --- | --- | --- | --- |
| 0/36/0 | 81,000, 81,000 | 300 ms, 299 ms | 614 ms, 610 ms |
| 12/12/12 | 96,700, 90,300 | 235 ms, 217 ms | 612 ms, 539 ms |

**Kept.** Earlier runs with europa leading 18 or 24 groups reached 99,000–143,000 operations a
second, because europa is the fastest host. Weighting the primaries by a member's capacity, which
the planner already reads for data placement, would do better than an even spread on unequal
hardware. It is filed in [todos](todos.md#leadership-is-spread-evenly-whatever-each-member-can-do).

**A test it made stale, found later.** `down_within_grace_moves_no_replicas` asserted that a
member back within its grace "leads nothing on its return". Once catching up took longer than
the settle time, which it did under the full suite's load, the member had been handed back a
group it is the primary of, and the test failed. It now asserts what still holds: a group the
returning member leads is one it is the placement primary of, never one an election gave it.

### O64. A shorter failover base halves write throughput on the lab

| | |
| --- | --- |
| **Rank** | **B22** — measured on the lab, cause not isolated, default kept |
| **Impact** | Measured — the full TMDB load at `primary_failover_after` 1 s ran at 19,800–24,200 rows a second in four runs, at 2 s at 30,300, and at the default 5 s at 40,200–46,500 in four runs. Crash failover went the other way: about 4 s of refused writes at 1 s, 8 s at 2 s, 16 s at 5 s |
| **Difficulty** | Unknown until the cause is found |
| **Depends on** | finding the cause |
| **Blocks** | a shorter default failover base |
| **Tradeoff** | Crash failover time against write throughput, on this hardware |
| **Benchmark** | `target/lab/failover-test.sh` and `profile-load.sh` in the [cluster testing](../cluster-testing/performance.md#failover-time-against-primary_failover_after) chapter |

Found by the [distributed cluster testing](../cluster-testing/performance.md#failover-time-against-primary_failover_after)
chapter while measuring failover against the base. A group's timers derive from the base alone
(`group_config`): a heartbeat every tenth of it, an election timeout of one to two bases, and a
leader lease of two. The mixed bench barely moved (108,000 operations a second at 1 s, 118,000 at
2 s and at 5 s), and no election happened under load at any base. The write-only load halved.

What was measured on titan during a load, over the same 10 seconds:

| Base | WAL `fdatasync`s | WAL bytes | user / system / idle / iowait |
| --- | --- | --- | --- |
| 5 s | 3,576 | 107 MB | 36 / 32 / 12 / 20 |
| 1 s | 1,836 | 51 MB | 22 / 41 / 9 / 28 |

At 1 s the node wrote and synced half as much. Its disk was busier and its cpu spent more of its
time in the kernel, with context switches up from 25,000 to 27,700 a second on half the work. A
`perf` profile of titan at 1 s is flat. The allocator leads (`_mi_page_malloc` 4.4%), and glommio's
`insert_timer` appears at 0.5%, which it does not in the 5 s profile. What is ruled out:
heartbeats do not fsync (an empty append completes without a batch), and the committed index is
staged, not waited on. The leading hypotheses are the heartbeat timers themselves, ten a second
per follower per group, and a follower applying commits in batches a fifth the size.

**Timers, measured after.** A count of titan's io_uring submissions by opcode over ten seconds of a
load:

| Base | Rows/s | `TIMEOUT` | `ASYNC_CANCEL` | Timer submissions per row |
| --- | --- | --- | --- | --- |
| 5 s | 43,900 | 84,700/s | 82,700/s | 3.8 |
| 1 s | 18,700 | 115,300/s | 113,700/s | 12.2 |

glommio arms an io_uring timeout for every timer and cancels it when the future completes first.
openraft ticks each group every 13/64 of a heartbeat interval, about 20 ms per group at a 1 s base,
and times out every RPC, heartbeat and replication wait through the runtime Shoal gives it. At 1 s
a node does three times the timer work per row, and even at 5 s a four core Zen1 host submits
170,000 timer operations a second. That is the leading explanation, not a proven one: heartbeat
suppression ([O65](#o65-heartbeats-to-followers-that-just-acknowledged-replication)) did not
change it, and nothing here moved the tick.

**Not applied.** The default stays at 5 s: a planned stop no longer waits for failover at all
([Resolved #139](resolved/leadership-handoff-on-stop.md)), and only a crash pays the window. An
operator who prefers the shorter window can set `failover` in the inventory, now knowing its cost
on hardware like this.

**Revisited on 2026-09-25, with every fix through [#157](resolved/destroy-mount-point.md)
deployed: the halving does not reproduce.** Each arm was a fresh bootstrap, one load to fill it
and then measured loads (`target/lab/sys-count.sh`), with the leads 12/12/12 before each measured
load (`wait-balanced.sh`):

| Arm | Load, rows a second |
| --- | --- |
| 1 s base, fresh bootstrap | 46,400, 48,300, 49,700 |
| 5 s base, fresh bootstrap | 34,300, 34,500, 33,500 |

The direction had reversed, so the 1 s base's timers were separated one at a time on the 5 s
cluster, through a temporary environment override that was never committed:

| Arm at the 5 s base, leads balanced first | Load, rows a second |
| --- | --- |
| defaults | 35,300, 34,300 |
| heartbeat 100 ms (a fiftieth of the base) | 48,100, 48,700 |
| heartbeat 100 ms, election timeout 1–2 s | 44,100, 46,700 |
| heartbeat 500 ms, apply wait bounded at 200 ms | 45,500, 46,200, then 35,200 on the next build |

The apply wait (`wait_applied_here`) was instrumented next. Over a whole load it never reached
its bound: europa's writes waited 5.6 ms on average when they waited at all, titan's 25 ms, and
none of 2.5 million waits ran out. With the bound at 200 ms the same instrumented build loaded at
35,200. So the high arms above are not explained by what each changed. **The load's throughput on
this cluster is bimodal, near 35,000 or near 46,000–50,000 rows a second, from one restart to the
next**, and none of the timer settings chose the mode reliably. The earlier figures for this entry
(19,800–24,200 at 1 s, 40,200–46,500 at 5 s) are what that variance looks like beside a real
difference. The candidate not yet tested is which node leads the groups holding the keyword
table's hottest partitions. Twelve leads each do not mean equal work, and europa is the fastest
host. Per-member stats cannot show it, since every member applies every row.

**Status:** the cause of the original halving is not established, and it is not present on the
current tree. The default stays at 5 s. ~~What would settle the mode question is per-group write
rates in `Stats`, filed in [todos](todos.md#per-group-write-rates-in-stats).~~

**The hypothesis tested, and not supported.** `Stats` now names each member's busiest led groups
(`NodeStats::hot_groups`, [cluster testing, round 11](../cluster-testing/performance.md#who-leads-the-busiest-groups)).
Five fresh bootstraps, each loaded whole, with the stats read 20 s into the load
(`target/lab/r11/o64.sh`):

| Run | Rows a second | The ten busiest groups, by the host leading them |
| --- | --- | --- |
| 1 | 40,023 | europa 5, titan 3, hyperion 2 |
| 2 | 39,389 | europa 5, titan 5 |
| 3 | 40,618 | titan 8, europa 1, hyperion 1 |
| 4 | 49,856 | europa 5, titan 4, hyperion 1 |
| 5 | 42,713 | hyperion 7, titan 2, europa 1 |

The fastest run and the two slowest had the same spread, europa leading five of the ten. And the
busiest groups each wrote about a thousand rows a second, within a few percent of each other: no
single hot group decides anything. The mode is still unexplained.

The investigation also found [#158](resolved/runtime-waker-lists.md), and tried
[O69](#o69-every-idle-moment-parks-an-executor).

**Round 12: five more candidates ruled out, and the resource named.** About forty fresh loads with
a rate every five seconds and each member's storage pipeline in `Stats`
([cluster testing, round 12](../cluster-testing/performance.md#o64-in-round-12-what-the-mode-is-not)):
the page cache, TRIM after `destroy`, the disks' flush latency before a load, one shard carrying
more than its share, who leads, and how a node's leads fall on its shards made no difference. The spread, 36,000 to 48,000 rows a second,
is set in a load's first ten seconds. A write-only load is paced by the Zen1 hosts' 970 EVOs, which
flush their cache on every `fdatasync` (3 ms for one writer, about 900 synced writes a second for
six). A 2 ms `wal_commit_delay` on those hosts made the slow mode rarer (1 of 8 loads under 42,000
against 9 of 15), which is what a group commit with two equilibria would show. The mixed bench under it showed no
latency cost and about 8% more throughput, so it is **applied to the lab's inventory** (a
deployment setting, not a default). ~~**Status:** the cause of the mode is still not established;
the next step is a batch-size distribution per sync on the Zen1 WALs, to see the two equilibria
directly.~~

**Round 13: there are no two equilibria.** `Stats` now carries each member's WAL sync time,
appends per sync and a distribution of sync sizes (`NodeStats::wal_sync_ms`,
`wal_appends_per_sync`, `wal_sync_sizes`). Twelve fresh loads at the 2 ms delay ran at 44,100 to
58,600 rows a second
([cluster testing, round 13](../cluster-testing/performance.md#o64-in-round-13-the-batches-seen)).
In every one of them each Zen1 node's six WAL writers synced 450 to 630 times a second at 7 to
11 ms a sync, which is the device's limit with six writers and the delay, and the batches were
mostly 16 to 64 KiB. A slow load and a fast one had the same distribution. The group commit does
not settle on small batches. It is saturated in every load, and a load's pace is how many appends
each sync happens to carry. A longer delay does not make that more: 5 ms gave batches of 9 to 13
appends and 350 to 450 syncs a second, 45,600 rows a second on average against 52,500 for the
interleaved 2 ms loads. So 2 ms stays. **Status:** the spread between bootstraps is not explained,
but it is not the WAL's batching. A Zen1 sync costs the same from 16 KiB to 256 KiB, so what would
move a write-only load on these devices is fewer syncs per device: fewer WAL writers than shards on
one disk, or one WAL a node. That is a design change, filed in
[todos](todos.md#fewer-wal-syncs-per-device).

**Round 14: the device is busy with archives, not the WAL.** Round 13's *a sync costs the same
from 16 KiB to 256 KiB* was half wrong. On idle titan a buffered append's sync was mostly ext4's
journal commit for the file's new size: six writers overwriting files written ahead with
`O_DIRECT` committed twice as often as six appending ([F60](../features/shared-wal-flush.md)).
That was built, as a direct WAL and as one flush shared by a device's shards, and under a load it
made no difference (46,600 to 55,900 rows a second in every mode) and the write p99 worse. A
trace of titan's writes by file during a load found why: the node wrote 114 MB/s to archives,
68 of them MovieByKeyword's, against 24.5 MB/s to the WAL, while it applied 15 MiB/s of rows.
Every WAL sync flushes the device's cache with the compactor's writes in it. The merges rewrite
each keyword partition whole every segment, which is
[O79](#o79-a-merge-rewrites-every-partition-it-touches-whole), and 40 MiB segments halved the
archive writes and made loads about 24% faster. **Status:** ~~what paces a write-only load on these
hosts is the merges' write amplification.~~ Round 15 removed most of the amplification
([F61](../features/fragmented-partitions.md)): the keyword table's archive writes fell by four
fifths and a node's by half, and the loads did not move (41,400 to 56,200 rows a second with and
without fragments). So the archives' write volume is not what paces a load either, and round
14's 40 MiB arms were faster by the spread between bootstraps
([cluster testing](../cluster-testing/performance.md#o79-in-round-15-fragments)). What differs
between one bootstrap and the next is still not named; the spread persists at every segment size,
WAL mode and archive volume tried, and is set within a load's first five seconds. And the halving this entry was filed for is gone: six loads at
a 1 s base ran at 42,600 to 55,000 rows a second, the same as at 5 s, with and without
[#190](resolved/append-answer-thrown-away.md)'s floor on an append's wait.

**Round 16: not the hosts' frequency governor.** The one candidate outside Shoal nobody had
varied: the Zen1 hosts run `schedutil` from 1.6 GHz. Ten fresh loads, six under `schedutil` and
four with both hosts on `performance`, with every Zen1 cpu's frequency sampled through each
([cluster testing](../cluster-testing/performance.md#o64-in-round-16-not-the-governor-either)):
under a load the cores run at 3.1 to 3.3 GHz on average whichever governor is set, the slow
load's cores 80 MHz below the fast ones', and the spread was the same under both (43,100–55,500
against 48,400–55,900). Nine candidates are ruled out, and the lab stays on `schedutil`.

### O65. Heartbeats to followers that just acknowledged replication

| | |
| --- | --- |
| **Rank** | ~~**B23**~~ **done** — applied, no measurable effect, kept |
| **Impact** | Indicated — every group's leader heartbeats every follower every tenth of the failover base, whether or not replication just proved the follower alive: at the default base, 36 groups × 2 followers × 2 a second on a three node cluster, and five times that at a 1 s base, where the load ran at half the throughput ([O64](#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab)). In a partition every missed one is an openraft warning, and journald on the lab suppressed 43,954 of a node's lines |
| **Difficulty** | S — openraft 0.10's `heartbeat_min_interval`, off by default |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | none expected: a replication response proves what a heartbeat does and moves the lease the same way |
| **Benchmark** | the lab's full load at 1 s and at 5 s ([O64](#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab)) |

Found by the [distributed cluster testing](../cluster-testing/correctness.md#partition-one-node)
chapter.

**Applied:** `group_config` sets `heartbeat_min_interval` to the heartbeat interval, so a follower
that acknowledged replication within the last interval is not also sent a heartbeat. openraft
requires the interval, this and one tick to fit under the minimum election timeout, which a tenth,
a tenth and a fiftieth of the base do. `group_config` falls back to openraft's defaults when a
config does not validate, so `a_group_config_keeps_the_timers_its_base_derives` checks the derived
timers survive at bases from 100 ms to 30 s. Since [Resolved #358](resolved/control-answers-waited-for.md) the control group does too, at its 50 ms interval:
there it is a correctness setting as much as a saving, since a control follower that acknowledges appends late would
otherwise be sent heartbeats that fail at openraft's own 50 ms budget.

**Outcome: no measurable effect on throughput.** Two loads each, fresh bootstraps:

| Base | Before | With suppression |
| --- | --- | --- |
| 5 s | 40,200–46,500 rows/s | 35,800 (the first after a bootstrap) and 43,000 rows/s |
| 1 s | 19,800–24,200 rows/s | 18,600 and 18,800 rows/s |

So heartbeats are not what makes a short base slow
([O64](#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab) has what was found instead).
It does nothing in a partition either, where the heartbeats that fail are to a follower that
acknowledges nothing. **Kept**, as the configuration openraft documents for sustained writes, at no
measured cost. The log flood in a partition is not addressed by it.

### O66. A partitioned peer floods the log

| | |
| --- | --- |
| **Rank** | ~~**B24**~~ **done** — applied, measured and kept |
| **Impact** | Measured on the lab — with one node cut off, every group leading a copy on it logged openraft warnings for each failed heartbeat and replication attempt, twice a heartbeat. journald on titan suppressed 43,954 of the node's lines in one partition test and 50,000–60,000 in later ones, and both journald and the node spent a Zen1 host's cpu formatting and writing them |
| **Difficulty** | S — a default filter directive |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | openraft's per-attempt warnings are gone at the default level; the peer being unreachable is still said once by the link and by the failure detector, and `RUST_LOG` brings them back |
| **Benchmark** | the lab's [partition test](../cluster-testing/correctness.md#partition-one-node), counting journald's suppressions |

Found by the [distributed cluster testing](../cluster-testing/correctness.md#partition-one-node)
chapter, and not addressed by [O65](#o65-heartbeats-to-followers-that-just-acknowledged-replication),
which only drops heartbeats to followers that are answering.

**Applied:** the default filter (`directives_from` in `shoal-core/src/server/trace.rs`) holds
`openraft::core::heartbeat`, `openraft::engine::handler::replication_handler` and
`openraft::replication` to errors when the configured level would show warnings. At `Error` or `Off`
the directives are left out, since there they could only turn those targets on. `RUST_LOG` still
replaces the whole default. The table stores' `mark_evictable` event, logged at INFO once per
partition made evictable, moved to DEBUG for the same reason: under a load it was most of what a
node logged at INFO.

**Outcome:** the same 20 second partition under the mixed bench made journald suppress **none** of
any node's lines, against 50,000–60,000 before, and each node logged about 7,000–8,000 lines over
the whole run. Throughput during the partition did not measurably change: the lines were a cost to
the host, not the cause of the stalls that followed the heal, which the
[partition test](../cluster-testing/correctness.md#partition-one-node) follows up. **Kept.**

### O67. Ten thousand retained entries is seconds of a busy group

| | |
| --- | --- |
| **Rank** | ~~**B25**~~ **done** — applied, measured and kept |
| **Impact** | Measured on the lab — a node partitioned for 20 s under the mixed bench came back behind the purge point of its groups. Several were fed a snapshot two or three times over, because the leader purged past each install's boundary while it ran. Its reads of those groups were refused `Unavailable` for about 70 s after the heal, and a read-back through it 35 s after the heal timed out |
| **Difficulty** | S — a default |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | more WAL on disk under a heavy load (about 0.5 GB a node on the lab), still bounded per shard by `retained_bytes` |
| **Benchmark** | the lab's [partition test](../cluster-testing/correctness.md#partition-one-node), counting installs; a restart timed after a minute of load; each node's resident memory after 90 s of inserts |

Found by the [distributed cluster testing](../cluster-testing/correctness.md#partition-one-node)
chapter. `replication.retained_entries` is how far behind its snapshot a group keeps its log for
a member to catch up from. openraft purges to it after every snapshot, and a snapshot is taken
every `checkpoint_entries` (1,024). Under the lab's mixed bench a group purged about 7,000 entries
every few seconds, so ten thousand held roughly ten seconds of log. None of the purges in the
test were the bytes bound's (`enforce_retention` forced nothing). The entries preference alone
decided it. [F43](../features/node-recovery.md#retention-in-bytes) describes the repeated
snapshot as what a stream that cannot keep up pays. Here it was paid by a node that was only
twenty seconds away.

**Applied:** the default is 100,000. It changes nothing about the bound: `retained_bytes` still
forces a purge past a member that would hold the WAL past a gibibyte a shard.

**Outcome**, one partition test each on the running cluster (the setting edited into each node's
`shoal.yml` and the nodes restarted one at a time):

| | 10,000 (t05e) | 100,000 (t05f) |
| --- | --- | --- |
| Snapshot installs on hyperion after the heal | 13 over 72 s, up to three per group | 0 |
| Reads refused `Unavailable` after the heal | 90–1,300 a second until the run ended | none |
| Read-back of every acknowledged insert through hyperion 10 s after the run | timed out | passed first time |
| Throughput from the heal to the end | 29,000–74,000 ops/s | 39,000–81,000 ops/s |

The costs, measured in matched pairs (set everywhere, nodes restarted, settled, then loaded):

| | 10,000 | 100,000 |
| --- | --- | --- |
| Titan's WAL after a minute of the mixed bench | 1.6, 1.7 GB | 2.1, 2.3 GB |
| Titan's restart to every member up | 24.3, 27.5 s | 22.9, 27.5 s |
| Resident memory after 90 s of inserts (europa, titan, hyperion) | 5.5, 4.8, 5.8 GB | 4.7, 4.6, 6.0 GB |
| Mixed bench, gets a second | 36,900, 33,900 | 32,900, 37,400 |

Restart time, memory and throughput did not move beyond run-to-run noise. The WAL index holds a
slot per retained entry, but a bundle's rows share one entry per tablet, so the entries are far
fewer than the rows. **Kept.**

A cluster benchmark arm that runs at the default retention (`macro/cluster/catchup/log`) now runs
a different server. Its captures from before this change do not describe it, and a new capture
belongs to the benchmark host, not the lab.

### O68. Every archive compaction copies the shard's whole partition index

| | |
| --- | --- |
| **Rank** | ~~**B26**~~ **done** — applied, contained |
| **Impact** | Measured in shape — `ArchiveMap::sort_by_load` was the one Shoal function in a page fault profile of a lab node under load, 9.5% of its faults. It copies every entry of the table's index, five million a shard on the lab, into vectors per archive, on every archive compaction, which runs after every sealed 10 MiB WAL segment |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | an archive's entries are gathered with a pass over the index when it is compacted, so a compaction of several archives passes over it several times: CPU for memory |
| **Benchmark** | the lab's insert bench with a page fault profile; `macro/grid/unsorted/*` for the compaction path's CPU |

**Since [F76](../features/paged-archive-map.md)** the index is on disk, so a pass over it an archive
would read it once for each: `sort_by_load` reads live bytes per archive that every change keeps,
and a pass chooses its archives first and gathers all of their records in one scan
(`ArchiveMap::gather`). ~~CPU for memory~~ One read of the index a pass, for no memory but the
records the pass moves.

Found by the [distributed cluster testing](../cluster-testing/performance.md) chapter while chasing
[#149](resolved/node-memory-budget.md). `sort_by_load` ranks a table's archives by the bytes they
still hold, so the compactor can rewrite the least used. It also built, for every archive, a vector
of every entry in it: a transient copy of the whole index, 40 bytes an entry, about 200 MB a shard
at the lab's size, on every compaction. The compactor uses the entries of the archives it
compacts, which is those under half used, not all of them.

**Applied:** `sort_by_load` counts bytes per archive and copies nothing, and the compactor asks
`entries_of(archive)` for each archive as it compacts it. The index is not changed until the pass
ends, so an archive's entries gathered then are the ones the old copy held.
`archives_are_ordered_by_load_and_gathered_one_at_a_time` pins both halves (since
[F76](../features/paged-archive-map.md) `archives_are_ordered_by_load_and_gathered_in_one_pass`). The memory is no
longer allocated. The node-level effect is folded into [#149](resolved/node-memory-budget.md)'s
runs, which changed several things at once, so it has no figure of its own. **Kept.**

### O69. Every idle moment parks an executor

| | |
| --- | --- |
| **Rank** | **B27** — tried on the lab, not kept |
| **Impact** | Measured — a lab node under the TMDB load issued 7,700 `membarrier` calls a second, and 16,800 context switches, from executors going to sleep. A 200 µs spin before parking cut the barriers tenfold, and the load's throughput did not move |
| **Difficulty** | S — glommio's `spin_before_park` on the shards' pool |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | cpu time on an idle core, and power, for fewer sleeps |
| **Benchmark** | `target/lab/sys-count.sh`: a TMDB load with `perf stat` counting titan's syscalls for 10 s |

Found by the [distributed cluster testing](../cluster-testing/performance.md#spinning-before-parking)
chapter while chasing [O64](#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab). O64
counted 170,000 io_uring timer operations a second on titan. glommio's reactor re-arms its two
preemption timers on every turn, so those count reactor turns, not openraft's timers. And every
time an executor sleeps it issues `membarrier(PRIVATE_EXPEDITED)`, which interrupts every core
the process runs on. A thread-per-core server usually polls briefly before sleeping, and Shoal
never set glommio's `spin_before_park`.

**Tried:** a `resources.spin_before_park` setting, applied to the shards' pool. Titan, over 10 s
of the load:

| Spin | Rows a second | `membarrier` | `io_uring_enter` | Context switches |
| --- | --- | --- | --- | --- |
| none | 33,900 | 102,000 | 4.4 M | 208,000 |
| 50 µs | 34,200 | 54,000 | 5.6 M | 150,000 |
| 200 µs | 33,700 | 11,400 | 8.2 M | 133,000 |

**Not kept.** The barriers fell tenfold and the throughput stayed where it was, while spinning
executors entered the ring twice as often. A setting with no measured benefit is surface
area and a way to burn a core, so the change was reverted. Worth trying again only on a
workload that is latency-bound at low load, where a sleep is on the critical path, and against
the microbenchmarks, not the lab's load.


### O70. A snapshot cut reads its records one at a time

| | |
| --- | --- |
| **Rank** | ~~**B28**~~ **done** — applied, contained |
| **Impact** | Measured on the lab — a repair's cut of a Movie group finished two to three minutes after it was asked for under the update bench, once it held 66,000 to 146,000 partitions, and each time the repair, and the stalled copy with it, waited on it. The cut reads every archived record of the group with a direct read at its offset, one awaited after another, in key order, which is random order on disk |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | 32 records' buffers held at once, about 13 MB for the lab's rows; the file is still written in key order |
| **Benchmark** | the lab: `repair` of a group under `bench --mix get:40,update:45,insert:15`, timed from the compactor's `cutting a snapshot` to its `cut a snapshot` |

Found by the [distributed cluster testing](../cluster-testing/correctness.md#7-a-copy-that-cannot-read-a-partition)
chapter while proving [#160](resolved/unreadable-partition-stalls-one-copy.md) on the lab.
`cut_snapshot_file` read each record with `read_record(entry).await` inside its loop, so the
device saw one request at a time, and under the bench's load each one waited its turn behind the
node's own reads and writes.

**Applied:** the records are read through a stream `buffered(32)`, which keeps 32 reads in flight
and yields them in the order asked, so the file's bytes and its checksum are what they were. On
the lab, the cut of a group of 268,753 partitions took **18 s** under the same bench, and one of
320,561 took **4 s** idle. The old cut's own duration was never logged (only its end), so the
before figure is the time from the request to the end, which includes the wait for the compactor's
job in progress. The new `cutting a snapshot` line at the start is what makes the two parts
separable now. **Kept.**

**Tried with it and not kept:** taking a cut out of turn, ahead of the merges queued before it in
the compactor. A cut is exact wherever it runs among merges, so it was safe. But with it in place,
a repair's cut on the third run still started 78 s after the request. The wait was the job in
progress, not the queue, and nothing measured a difference from the reordering, so it was
reverted.

### O71. A held snapshot is cut again whenever the checkpoint moves

| | |
| --- | --- |
| **Rank** | ~~**B29**~~ **done** — applied, contained |
| **Impact** | Measured on the lab — europa cut group `2c0307…`'s 125 MB snapshot 17 times in 97 s, once for every try its openraft made to send a snapshot to titan's stalled copy, because the held file was below a checkpoint that moved every few seconds under load |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | a receiver may install an older snapshot and take more of the log after it, which the log still holds by construction |
| **Benchmark** | the lab's stall runs: `cutting a snapshot` lines per group while a member needs one |

`handle_build_snapshot` answered with the held file only if its boundary was at or past the
group's checkpoint. A receiver needs no more than a file whose boundary the leader's log still
follows: everything above the boundary is replicated to it after the install.

**Applied:** a held file is the answer while the log's purge point is at or below its boundary
(or it is at the checkpoint, as before). Because a caller can need a newer one, a build now names
`at_least`, the lowest boundary its caller can use, and `build` asks again if a cut already in
flight lands below it:

- openraft's transmitter asks for any (0);
- a backup asks for its applied index, since everything applied before it was asked for has to be
  in the file;
- a repair asks for any, and then for past the target's checkpoint once the target has answered
  `Behind`;
- the fixture's `SNAPSHOT` asks for the checkpoint.

On the lab's next stall runs, each group was cut once per repair. **Kept.**

### O72. A refused snapshot build logs four lines per apply

| | |
| --- | --- |
| **Rank** | ~~**B30**~~ **done** — applied, contained |
| **Impact** | Measured on the lab — 3,604 lines in five minutes on europa, `push snapshot building command`, `build snapshot`, `snapshot building is refused by state machine` and `snapshot building deferred`, while compaction was behind the bench |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | openraft's snapshot handler and state machine worker say nothing below `WARN` by default, including an install's `install complete snapshot`, which Shoal logs itself |
| **Benchmark** | `journalctl -u shoal-tmdb \| grep -c "snapshot building is refused"` over a stall run |

openraft asks the state machine for a snapshot once `LogsSinceLast(checkpoint_entries)` entries
have been applied since the last. The machine refuses until its checkpoint has moved and is durable
(`try_create_snapshot_builder`), which, while compaction lags, is every apply. Each refusal is four
`INFO` lines from two openraft targets.

**Applied:** `openraft::core::sm::worker` and `openraft::engine::handler::snapshot_handler` join
O66's quiet targets, at `warn`. The fifth line is `openraft::engine::engine_impl`'s, which also
logs elections, so it is left. The refusal itself costs a message to the worker and back and is
left as it is. **Kept.**

### O73. A snapshot is cut for a member that cannot be reached

| | |
| --- | --- |
| **Rank** | ~~**B31**~~ **done** — applied, contained |
| **Impact** | Measured on the lab — during a rebuild, the leaders cut two or three snapshots of 270 MB a group for the rebuilt node's old identity, down until its removal reached each group, and failed each send as unreachable (15 failures over 22 minutes). The moves refilling the replacement cut from the same compactors |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | a member heard from again gets its snapshot on openraft's next retry, not at once |
| **Benchmark** | the lab's rebuild under the bench: `cut a snapshot` lines for groups no move names |

openraft sends a snapshot to a follower behind the leader's purge point, and our transmitter
(`GroupPeer::full_snapshot`) cut the file before its first RPC, so a member that could not be
reached cost a whole cut per try. It now refuses at once, before cutting, when the link has heard
nothing from the member for the hop-silence bound ([#143](resolved/silent-partition-hops.md)'s
two seconds). A member that returns is heard from again and is cut its snapshot on the next try.
**Kept**; the rebuild's time was not measured again with it, so its effect on that number is not
claimed.

### O74. A Zen1 node's compactor falls hundreds of jobs behind under the bench

| | |
| --- | --- |
| **Rank** | ~~**B32**~~ **done** — applied; the cost of reclaiming space at the rate the bench makes garbage is measured and kept |
| **Impact** | Measured on the lab — titan's `Movie` compactor had 180 jobs queued when a snapshot cut reached the front after 9.4 minutes, under the mixed bench through all three members ([#174](resolved/snapshot-cut-queue.md)). Sealed segments wait for their merge, the groups' logs pass `retained_bytes`, and the retention budget forces purges ("forcing a group past a sealed segment") |
| **Difficulty** | M |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | about 6% of steady-state throughput on the Zen1 hosts under a rewrite-heavy bench, which is the archive passes reclaiming space the backlog used to leave on disk; the WAL no longer grows 1.7 GB every five minutes |
| **Benchmark** | the lab's rebuild under the bench (`rebuild-exp.sh`), read from the compactor's `a compaction job ran long` phases, the cuts' `queued_ms`, the forced purges and the rebuild's time; and a steady-state A/B of builds on one cluster (`target/lab/o74/ab.sh`), read with each arm's archive and WAL bytes |

Since #174 a cut no longer waits for the backlog, but every other job still does, and a backlog is
held WAL. A cut still waits for the job running when it arrives. Rebuild 8 saw that cost 147 s,
behind a backlog that was mostly archive passes, each redundant with the next.

**Partly applied first: coalesced archive passes.** An archive pass with another queued behind it
is skipped (`is_redundant`), since a pass compacts whatever qualifies when it runs. Rebuild 9, on
the cluster rebuild 8 left:

| | Rebuild 8, passes not coalesced | Rebuild 9, coalesced |
| --- | --- | --- |
| Longest wait for a snapshot cut | 147.5 s | 39.5 s |
| Cuts' median and p90 wait | 0 and – | 0 and 6.2 s |
| Whole rebuild | 979 s | 748 s |

**Measured: where a merge's time goes.** A job that holds the compactor over 5 s now logs its
phases: the frames it read, the partitions it read from the archives, the apply, the writes, the
syncs and a map fold (`JobPhases`). On a fresh cluster under the bench with hyperion rebuilt
(run *base*, build `3e1133b`), the average long segment merge:

| Phase | titan (762 long merges) | hyperion (424) |
| --- | --- | --- |
| Whole job | 6.8 s | 6.5 s |
| Reading ~19,000 frames from the segment | 0.88 s | 0.85 s |
| **Reading ~9,500 partitions from the archives** | **5.8 s** | **5.4 s** |
| Apply, write ~14,000 records, sync, map fold | 0.19 s | 0.18 s |

So nearly all of it was one direct read at a random offset after another, about 0.6 ms each on a
busy four-core node. That is O70's shape again: O70 fixed it for a snapshot cut, and a merge still
had it. Not the merge's own work, not the map's intents (O62), and not the scheduling. The archive
passes were the same shape, and hyperion's longest took 294 s.

**Applied:**

1. **A merge reads its partitions 32 at a time** (`MERGE_READS_IN_FLIGHT`, `buffer_unordered`).
   Run *c1*: the long merges fell to 4 on titan and 1 on hyperion. The peak backlog fell from 139 to
   18, forced purges from 3 to 0, and the rebuild from 430 s to 315 s.
2. **Archive passes are paced.** The fast merges exposed a cost the backlog had hidden. A pass is
   queued behind every segment, and with no backlog nothing made it redundant, so one ran after
   every merge. A steady-state A/B on one cluster, 300 s arms, measured the c1 build 10% below the
   timing-only one: update p99 111 → 155 ms, get p99 roughly doubled. On titan the passes copied
   2,139 MiB in five minutes, against 42 MiB. Running a pass as soon as an archive crosses half
   live is the worst time to run one. A later pass finds the archive deader and copies less for the
   same space. So a new pass now waits out `archive_pass_interval`, a minute, since the last one
   began.
3. **A pass stops at its budget, inside an archive if it must.** The index is repointed only when
   a pass ends, so a queued cut waits for a whole pass, and one archive can hold hundreds of
   megabytes. Run *c2* had passes of up to 228 s and a cut that waited 32.9 s. A pass now checks
   `archive_pass_bytes` (16 MiB) after every record, repoints what it copied, leaves the rest of the
   archive for its next turn, and is queued again behind the jobs waiting. It keeps 16 reads in
   flight. 8 made each pass hold the compactor longer, and 32 took the foreground's device.
4. **A merge reads its frames as one span** of the segment, not one read per frame. Merges that
   met a segment out of the page cache spent 9–23 s reading 18,000 frames.
5. **A job's end syncs the archive once**, not twice.

The rebuild on each build, each on a fresh cluster loaded from the csv (section 10 of
[Correctness](../cluster-testing/correctness.md#10-the-compactors-backlog-and-four-rebuilds)
checked the data):

| | base | c1 | c2 | **c3** |
| --- | --- | --- | --- | --- |
| Build | phases logged | + 32 reads in flight | + passes paced, 8 in flight, span reads | + budget inside an archive, 16 in flight |
| Long merges, titan / hyperion | 762 / 424 | 4 / 1 | 0 / 0 | **0 / 0** |
| Long archive passes on titan, and the longest | 2, 23 s | 24, 67 s | 35, 228 s | **15, 5.9 s** |
| Peak backlog on titan | 139 | 18 | 76 | **4** |
| Longest wait for a cut on titan | 6.1 s | 3.5 s | 32.9 s | **0.7 s** |
| Forced purges on titan | 3 | 0 | 0 | **0** |
| Whole rebuild | 430 s | 315 s | 534 s | **272 s** |

The steady state, on one cluster, arms alternated so each build follows the other:

| A/B, 300 s arms | Build | ops/s, each arm | Update p99 | Titan's archives, each arm | Titan's WAL, each arm |
| --- | --- | --- | --- | --- | --- |
| first | phases logged (`3e1133b`) | 34,368 / 35,045 | 111 / 112 ms | passes copied 42 MiB in an arm | – |
| | c1: 32 in flight, passes unpaced (`3e1133b`) | 31,518 / 30,878 | 149 / 160 ms | passes copied 2,139 MiB in an arm | – |
| last | phases logged (`3e1133b`) | 35,824 / 32,852 | 109 / 125 ms | **+2,523 / +2,576 MB** | **+805 / +514 MB** |
| | c3, kept (`3e1133b`) | 32,762 / 31,354 | 133 / 143 ms | −948 / −736 MB | +62 / +53 MB |

**What it costs.** The kept build serves about 6% fewer operations a second than the timing-only
one in a 300 s window, with update p99 about 20 ms higher. The timing-only build is faster because it
is not doing the work. Its merges are backlogged, so nearly every archive pass is skipped as
redundant, and the space the bench's rewrites leave dead stays on disk: titan's archives grew
2.5 GB in each of its arms, where the kept build's shrank. Its WAL grows too, by 0.5 to 1.7 GB an
arm across the A/B runs, against a 1 GiB retention budget. That is where the forced purges come
from, and the snapshot installs they cause. The kept build reclaims the space as it is made, and its
WAL stays flat. A 5-minute interval against 1 minute moved throughput and p99 within the runs'
noise (`target/lab/o74/ab3`) and held more dead bytes, so the minute is the default. Europa, on the
Optane, logged no long compaction job in any run. The cost is the Zen1 hosts' devices, and the
cluster's throughput follows its slowest members.

**Kept.** Filed on the way: [#179](resolved/archive-usage-prefix.md), an archive's live bytes counted
without its records' prefixes.

~~**Still open:** the 50% threshold is hardcoded, and neither a merge nor a pass sorts its reads by
offset.~~ Both done in the [cluster testing's round 11](../cluster-testing/performance.md#o74s-remainder):

- **The threshold is a setting**, `throughput_sensitive.archive_pass_live_percent`, 50 by default
  and held to 1–99. It is not swept yet: the rewrite-heavy bench is where a sweep would show it.
- **Sorting the reads by offset was tried and not kept.** A merge's reads sorted by archive and
  offset, a pass's by offset, against the same build without, A B B A with 180 s of the
  rewrite-heavy mix: 35,606 and 34,863 operations a second sorted, 36,136 and 36,450 not. On the
  lab's NVMe with 16 to 32 reads in flight the order does not matter, and a sort costs a pass
  over the entries.

### O75. Every query formatted its metadata into a tracing span

| | |
| --- | --- |
| **Rank** | ~~**B33**~~ **done** — applied and measured on the lab |
| **Impact** | Measured — on titan under the lab's mixed bench, formatting and span bookkeeping were 3.4–3.6% of the node's samples; with the arguments skipped, 2.3% |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | The console and the collector lose the query's metadata on `PersistentTable::handle`, and its id on the three shard spans below `Coordinator::route`, which still carries it |
| **Benchmark** | a `perf` profile of a Zen1 node under the lab's bench (`target/lab/r11/profab.sh`); the grid's `r50` cells on the benchmark host would carry it as a per-query cost |

Found by the [distributed cluster testing](../cluster-testing/performance.md#where-the-time-goes)
chapter, where about 2% of titan's samples went to formatting strings for tracing fields.

`#[instrument]` records every argument it is not told to skip, with `Debug`, and the console layer
(`tracing_subscriber::fmt`) formats a span's fields when the span opens, whether or not an event
is ever written under it. At the default `Info` level every per-query span is open, so:

- `PersistentTable::handle`, on both table kinds, skipped only `self` and the query, and formatted
  the whole `QueryMetadata` and the seal with `Debug` for every query;
- `Coordinator::handle_client` recorded the bundle's `Stamp`;
- `Shard::handle_query`, `handle_released` and `handle_gathered` each built a `String` of the
  query's id.

**Applied:** the two `handle`s and `handle_client` skip every argument, and the three shard spans
keep only `index`. The id is on their parent, `Coordinator::route`, which every trace hangs off.
In an A B B A run on one cluster (`target/lab/r11/prof-o75`), the tracing and formatting symbols in
titan's profile, the slab of span data included, fell from 3.39% and 3.60% on the build before
to 2.35% and 2.29%. `DebugStruct::field`, `str`'s `Debug`, and the console's ANSI styling were gone
from the profile. Throughput was 93,941 and 91,703 operations a second before, 93,591 and 108,420
after: within the lab's spread, so the saving is claimed only as the CPU it measures.

**What is left** is the spans themselves: `sharded_slab`'s pool, 0.8% of titan's samples, is a
slot per open span. Dropping the per-query spans below `Info` would remove it, and the traces a
collector gets at `Info` with it ([F35](../features/wire-trace-context.md)).

### O76. A write through a lagging copy waits its whole apply bound

| | |
| --- | --- |
| **Rank** | ~~**B34**~~ **done** — applied, measured in the fixture and on the lab |
| **Impact** | Measured — on the lab with hyperion's storage delayed 50 ms, the write p99 was 1,022 ms for the whole fault: every write coordinated through hyperion waited the bound |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None a client can rely on: a write whose wait runs out is answered unapplied either way; a lagging copy now says so after a poll rather than a second |
| **Benchmark** | the lab's slow-disk scenario (`target/lab/r11/slowdisk.sh`, [cluster testing, section 12](../cluster-testing/correctness.md#12-scenarios-nobody-had-run)); `writes_through_a_lagging_copy_are_not_held_for_the_bound` |

Found by the [distributed cluster testing](../cluster-testing/correctness.md#12-scenarios-nobody-had-run)
chapter's slow disk. A write committed through a follower waits for the follower's own copy to
apply it, so a `One` read through the same node sees it, for at most two heartbeat intervals: a
second at the default base ([Resolved #146](resolved/apply-wait-on-a-lagging-copy.md)). A copy
behind a slow device applies every write late, so every write through its node waited the whole
second, and was then answered unapplied anyway.

**Applied:** `MachineState::apply_lagging` records that this copy's last wait ran out. While it is
set, the wait is one `APPLY_POLL` (50 ms). The first write whose apply lands inside the wait clears
it (`wait_applied_here` in `server/shard/groups.rs`). A copy that is keeping up never sets it, and
waits as before.

**Measured.** In the fixture, ten writes one after another through a follower whose appends
complete 1.5 s apart, at the default base: 8.0 s before, 2.1 s after (the first waits its second,
the rest a poll each). On the lab, hyperion's storage delayed 50 ms again
(`r11/sc/slowdisk-50ms-o76`): the write p99 reached a second for the fault's first two seconds,
while each group's first wait ran out, and held at 107–253 ms for the rest of it, where it had
been 1,022 ms throughout. Throughput was 50–79k operations a second, as before, and all 540,837
acknowledged inserts were read back through each member.

### O77. An abandoned proposal logs a warning when it applies

| | |
| --- | --- |
| **Rank** | **done** — applied |
| **Impact** | Observed — about 1,000 lines a second on titan during a load past what the cluster commits (192,332 in three minutes), each `ProgressResponder.complete_tx.send: is_ok: false` |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | openraft's line is gone at the default levels. The proposer already answered the write `OutcomeUnknown` and counted it in `unknown_outcomes`, so nothing is lost. `RUST_LOG` brings it back |
| **Benchmark** | none: a log volume, read from the journal (`journalctl -u shoal-tmdb \| grep -c WARN`) |

Found by the [distributed cluster testing](../cluster-testing/correctness.md#13-round-12) chapter's
#180 sweep, with the admission gate switched off on a lab build. openraft warns once for every
entry whose proposer dropped the channel it would have been answered on. Shoal drops it for
every write it stops waiting for: at `write_timeout`, when a silent partition's hop watch gives
up ([#143](resolved/silent-partition-hops.md)), or when a leader falls quiet with the write
already appended. A write piled up in openraft past its deadline is one line when it finally
applies. Titan's storage shares its root device with the journal and `/var/log/syslog`, which
is how openraft's debug tracing once filled it
([round 8](../cluster-testing/correctness.md#8-an-unplaced-member-coordinates)).

**Applied:** `openraft::raft::responder=error` joins the targets `server/trace.rs` holds down at
any level that would show warnings, beside [O66](#o66-a-partitioned-peer-floods-the-log)'s and
[O72](#o72-a-refused-snapshot-build-logs-four-lines-per-apply)'s.

### O78. A snapshot cut read one record at a time in key order

| | |
| --- | --- |
| **Rank** | **done** — applied |
| **Impact** | Measured on the lab — under the mixed bench titan cut a Movie set of 52 to 55 MB in 5.5 to 8.4 s, and 0.55 s after, where europa cut the same shape in 0.5 s; the cut was 73 to 85% of each step titan sent, the send and install the rest (`target/lab/r14/tb/cuts.py` over round 13's and round 14's journals). A set is about 80,000 records of about 700 bytes, each a direct read at its own offset, in key order, which is random order on disk, on a device whose queue is full of the WAL's flushes |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A cut's file is in disk order, not key order, so two cuts of one state are one file only while the archives do not move between them; a stream resumed across a compaction starts over. The installer never read the order. Up to eight runs of a mebibyte held at once, where 32 records were |
| **Benchmark** | the lab: a rebuild under `bench --mix get:40,update:45,insert:15`, each cut timed from the compactor's `cutting a snapshot` to its `cut a snapshot` (`cuts.py`) |

Found by the [distributed cluster testing](../cluster-testing/correctness.md#15-round-14) chapter
while pricing [O52](#o52-a-snapshot-copies-every-record-of-the-archives-into-one-file), which
would stream a cut instead of writing it first. On titan that could overlap at most the 1.4 s a
set's send and install took, against a cut of 5 to 8 s, so the cut's reads were the larger cost.
[O70](#o70-a-snapshot-cut-reads-its-records-one-at-a-time) had put 32 reads in flight and kept the
file in key order.

**Applied:** the cut sorts the group's records by archive and offset and splits them into runs
(`cut_runs`, `shoal-core/src/server/tables/storage/fs/compactor.rs`): records of one archive
whose span is at most 1 MiB and whose gaps of other groups' records are at most 128 KiB. Each run
is one read (`ArchiveMap::read_run_from`), every record in it verified against its checksum as a
single read verifies it, and eight runs are in flight. The file is written in the order read.

Measured on the lab with the same rebuild under the mixed bench as before
(`target/lab/r14/tb/o78`), the cuts timed by `cuts.py`:

| Sender | A Movie set's cut, before | After |
| --- | --- | --- |
| titan | 5.5–8.4 s (52–55 MB) | 0.55 s (50 MB) |
| europa | 0.5 s | 0.16 s |

The rebuild took 175 s, the fastest on the lab so far (187 s in round 13 on the same inventory),
and streamed 877.5 MiB for 878.1 MiB moved. Every acknowledged insert and the whole csv read back
through each member alone. **Kept.**

### O79. A merge rewrites every partition it touches whole

| | |
| --- | --- |
| **Rank** | ~~**B35**~~ **done** — the design built as [F61](../features/fragmented-partitions.md) in round 15 and measured on the lab |
| **Impact** | Measured on the lab — under a whole load titan wrote 114 MB/s to archives (MovieByKeyword 68, Movie 33, the maps' temp files 10) and 24.5 MB/s to its WAL while it applied about 15 MiB/s of rows, so about seven archive bytes for every byte inserted, and about sixty for the keyword table, whose rows are small and whose partitions hold thousands of them. Every WAL sync flushes the device's cache with those writes in it, which is what paces a write-only load on the 970 EVOs ([O64](#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab)) |
| **Difficulty** | S for the setting, L for the design |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A larger `segment_bytes` rewrites a busy partition less often and makes each merge job larger: at 40 MiB loads ran about 24% faster and the mixed bench about 8%, while its update p99 rose from about 116 ms to about 141 ms |
| **Benchmark** | the lab: `target/lab/r14/o64/seg.sh`, a fresh cluster per arm, a whole load and a 120 s mixed bench, each traced by table on titan (`tables15.bt`) |

Found by the [distributed cluster testing](../cluster-testing/performance.md#o64-in-round-14-the-journal-not-the-flush)
chapter while measuring F60, whose shared flush made no difference under load. A segment merge
(`FileSystemCompactor`, `load_partitions`, `apply_intents`, `write_partition`) reads every
partition the segment's frames touch, applies them, and writes each partition as one new record.
A keyword partition is a sorted list of every title carrying the keyword, so a popular one is
rewritten whole each time a segment holds one more title for it. A segment is sealed every
`segment_bytes` of a shard's WAL, about every 2.5 s per shard under a load at the default 10 MiB
(40 MiB since [O149](#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)).

The inventory can now set `segment_bytes` (`replication.segment_bytes`), and round 14 measured it
on buffered WALs, each arm a fresh cluster:

| `segment_bytes` | Loads, rows a second | Archive writes during a load | Mixed bench, ops a second | Update p99 |
| --- | --- | --- | --- | --- |
| 10 MiB (the default) | 43,975, 42,411 | 108, 93 MB/s | 39,433, 40,079 | 118, 115 ms |
| 20 MiB | 51,796, 44,513 | 99, 94 MB/s | 42,679, 42,193 | 123, 131 ms |
| 40 MiB | 52,328, 54,486 | 50, 60 MB/s | 43,165, 43,407 | 138, 144 ms |

~~**Not applied as a default.**~~ Applied as the default since 2026-11-09 by
[O149](#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer), on a scan's
reads, with the mixed bench's update p99 1.18 times at its median and not disjoint. Round 14's reading: it trades the write tail for throughput, and a deployment that loads
in bulk can set it. The fix that removes the amplification instead of spreading it out is a
partition written as fragments, filed in [todos](todos.md#a-large-sorted-partition-written-as-fragments).

**Acted on in round 15** as [F61](../features/fragmented-partitions.md): a merge writes a large
sorted partition's inserts and deletes as a fragment chained after its base, and readers fold the
chain. On the lab, at 10 MiB segments, the keyword table's archive writes during a load fell from
55–80 MB/s to 15–19 MB/s and the node's from 98–136 MB/s to 55–66, with the mixed bench, its update
p99 and cold keyword reads unchanged. Loads did not get faster, which is what moved
[O64](#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab)'s status. The benchmark is
`target/lab/r15/seg.sh` with an inventory that sets `fragment_max_chain: 0` against one that does
not.

### O80. Every query opens spans a collector may never read

| | |
| --- | --- |
| **Rank** | **not taken** — measured, and smaller than what removing it would cost |
| **Impact** | Measured on the lab — `sharded_slab`'s pool, a slot for every open span, was 0.8% of titan's samples under the mixed bench after [O75](#o75-every-query-formatted-its-metadata-into-a-tracing-span) stopped the spans formatting their fields |
| **Difficulty** | M — a sampling layer that decides per trace whether its spans are opened, below the per-query spans and above the console and the collector |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Dropping the per-query spans below `Info` would remove the cost and every trace a collector gets at `Info` ([F35](../features/wire-trace-context.md)), which is the one way to see where a slow query spent its time across nodes |
| **Benchmark** | a `perf` profile of a Zen1 node under the lab's bench (`target/lab/r11/profab.sh`), `sharded_slab` symbols |

Filed from what O75 left, which [what is left](../cluster-testing/todo.md) carried as not filed.
A span is a slot in the subscriber's slab from the moment it opens, whether or not anything records
under it, and every query opens several (`Coordinator::route`, `Shard::handle_query`,
`PersistentTable::handle`). Not taken: 0.8% is inside the lab's run-to-run spread, and the only
way to remove it without losing the traces is a sampled layer, which is a design of its own. It
is worth revisiting if a profile of a faster node shows the slab as a larger share.

### O81. A map save kept a copy of the map

| | |
| --- | --- |
| **Rank** | ~~**B36**~~ **done** — found by a heap profile on the lab in round 15 and applied |
| **Impact** | Measured on the lab — at ten copies of the dataset, rkyv's thread-local arenas held 768 MiB of a node at the end of a bench, each at the size of the largest archive map its shard had serialized, and every save cloned the map first |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Every save allocates its scratch anew and frees it, where the thread's arena was reused. A save is at most one per quarter of the map written as intents ([O62](#o62-every-compaction-rewrites-the-shards-whole-archive-map)) |
| **Benchmark** | the lab's memory arm, `target/lab/r15/mem.sh`, and a heap profile of the node (`jemalloc-prof`, `target/lab/r15/prof/heap.py`) |

Found by the [distributed cluster testing](../cluster-testing/performance.md#memory-at-ten-times-the-dataset)
beside [#191](resolved/raft-channels-preallocated.md). `SerializedMap::save` cloned `to_archive`,
the fragments and the archive set into a `SerializedMap` and serialized that with
`rkyv::to_bytes`, which borrows a thread-local `Arena` that keeps the capacity of the largest thing
it has ever built. A map is by far the largest thing a shard serializes, so each shard kept a
scratch arena the size of its map's hash table for good, and briefly held the map twice more
during a save. **Applied:** the save serializes a `SerializedMapRef` that borrows the live index,
archived as a `SerializedMap` is (same fields, same order), with an `Arena` of its own that is
dropped when the save ends. The map tests read back what it writes.

### O82. A table's partition index kept the capacity of its peak

| | |
| --- | --- |
| **Rank** | ~~**B37**~~ **done** — found on the lab in round 15 and applied |
| **Impact** | Measured on the lab — a table's `partitions` map held 480 to 576 MiB of a node's heap at ten copies of the dataset, sized for the most partitions it had held at once, which no budget counts ([#150](resolved/inline-partition-buckets.md) boxed the rows; the buckets stayed) |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A rehash of the entries left when an eviction leaves the map under a quarter full, and a grow again if it fills |
| **Benchmark** | `table_index_bytes` on `Stats`, the lab's memory arm (`target/lab/r15/mem.sh`) |

A `HashMap` never gives back capacity on its own, so a table that once held every partition of a
load kept the buckets for all of them after eviction. **Applied:** ~~`shrink_if_sparse`
(`tables/persistent.rs`) shrinks a table's index to twice what it holds once it holds under a
quarter of its capacity and more than 4,096 buckets, after every eviction.~~ Since F87 a table's
index is a map a tablet (`ResidentPartitions`, `tables/resident.rs`), and
`ResidentPartitions::shrink_if_sparse` runs after every eviction over each tablet's map: a tablet
holding nothing gives its map back, and one holding under a quarter of its capacity and more than
64 buckets is shrunk to twice what it holds. `Stats` reports each node's `table_index_bytes` and
`archive_map_bytes` beside its rows, and `cluster stats` shows them.

### O83. The partition index held forty-eight bytes a partition

| | |
| --- | --- |
| **Rank** | ~~**B38**~~ **done** — found on the lab in round 15 and applied |
| **Impact** | Measured on the lab — the archive map was the largest structure a node held at scale: 1.2 GiB for 11.8 million partitions, 4.6 GiB for about 48 million, of an 8 GiB budget it is not counted against |
| **Difficulty** | M |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | An entry is built from its slot on every lookup, one index into a small table; archive ids are kept in a table that grows by one per archive a map has ever written to, 16 bytes each |
| **Benchmark** | `archive_map_bytes` on `Stats` at ten copies of the dataset, `target/lab/r15/scale.sh` |

**Since [F76](../features/paged-archive-map.md)** there is no `PartitionIndex` in memory: the slot
lives on as a page's 28 byte entry on disk, its archive a number into the run's own table, and
what a partition costs in memory is its share of a run's filter, about a byte and a quarter at ten
bits a key, where O83 had brought it to about twenty five.

Found by the [distributed cluster testing](../cluster-testing/performance.md#memory-at-ten-times-the-dataset).
`to_archive` was a `HashMap<u64, ArchiveEntry>`: the key, then an entry that repeated the key,
named its archive by a 16 byte `Uuid`, and its size as a `usize`, 48 bytes a bucket and a control
byte, at hashbrown's load factor and its doubling. **Applied:** the map holds a `PartitionIndex`,
a `HashMap<u64, Slot>` of 16 byte slots (the archive as a `u32` number into the index's own table
of ids, a `u32` size, a `u64` offset) with the table beside it, in memory and in the saved map, so
a start loads the compact form and a fold writes it. rkyv's relative pointers bound a record
below 4 GiB, so the size fits. Every reader still sees an `ArchiveEntry`, built from the slot. A
loaded map is also taken as rkyv deserialized it, where it used to be copied entry by entry into a
second map that grew by doubling from a thousand.

**Measured on the lab** (`target/lab/r15/scale2/`), a fresh cluster grown to ten copies of the
dataset, 11.8 million Movie partitions a node: the archive maps held 615 MiB a node, where the same
data held 1.2 GiB before, and a node started again on it was 1.4 GiB resident, where it was 2.7 to
2.9 GiB.

### O84. An erasure code is run on bytes that have left the cache

| | |
| --- | --- |
| **Rank** | ~~**design input** for [M18](../object-storage/milestones.md#m18-erasure-coding): nothing is built that runs a code yet~~ **not taken** at M18: under the contiguous layout the user chose, a unit row is a unit of every data chunk, and they arrive a chunk apart, so a put encodes its stripe once it is whole ([F90](../features/erasure-coded-pools.md#a-put)); only round-robin units, which were rejected, would let a row be encoded as it arrives |
| **Impact** | Measured by [X4](../object-storage/erasure-coding-crates.md): the chosen crate encodes 4+2 at 64 KiB units at 20 GiB/s on europa when the stripe has left the cache and 97 when it has not, and at 7.6 and 9.9 on titan |
| **Difficulty** | M — the write path encodes a unit row as soon as its bytes are in, rather than once a chunk or a stripe has been gathered |
| **Depends on** | M18's write path; [Q26](../object-storage/contract.md#questions-to-answer)'s frame size, which sets how much of a stripe arrives at once |
| **Blocks** | nothing |
| **Tradeoff** | Contained — encoding a row at a time holds the parity of a partial stripe in memory until the stripe is whole, and a short write still encodes once |
| **Benchmark** | `shoal-spike-erasure` cold against hot; at M18, a Zen1 node's encode rate inside the write path against X4's two figures for the same crate |

Filed from X4. X4 measured every code twice: once over rows taken in turn from an arena larger
than any cache, which is what encoding a stripe gathered from a socket a while ago would see, and
once over one row in cache, which is what encoding bytes that just arrived would see. On europa
the fastest three Reed-Solomon crates and plain XOR all stopped at the same rate cold, about
20 GiB/s, which is what memory feeds one Zen4 core; in cache the chosen crate's GFNI kernels ran
almost five times as fast. On titan, with no GFNI, the gap is a third. A node that buffers a
stripe and then encodes it pays the cold figure. One that encodes each unit row while its bytes
are still in L2, which a frame of a few unit rows allows, pays the hot one. The same holds for a
degraded read's decode and for a parity delta. The decision belongs to M18, and the number to
hold it to is X4's. ✅ Decided by M18: the contiguous layout puts every row's last unit in the stripe's
last chunk, so the encode pays the figure for bytes gathered a stripe ago; F90's lab figures are a
Zen1 node's encode rate inside the put against X4's two.

### O85. A CRC is combined by the general method

| | |
| --- | --- |
| **Rank** | **design input** for [M13](../object-storage/milestones.md#m13-the-wire-and-the-baseline): nothing combines a checksum yet |
| **Impact** | Measured by [X5](../object-storage/checksums.md#a-combine): `crc-fast`'s `checksum_combine` takes 124 to 236 µs for CRC-64/NVME on titan, and 23 to 40 µs on europa, by the length of the second part. Zlib's method with the multiplier for a unit's length made once takes 78 ns on titan and 50 ns on europa |
| **Difficulty** | S. About sixty lines, the harness's `CrcMath` (`shoal-spike-checksum/src/sums.rs`), held to one call over the whole by the check X5 ran |
| **Depends on** | M13 taking the checksum X5 chose |
| **Blocks** | a chunk's digest made from its units' checksums, and a client's checksum bound to its unit's place, both of which are only worth doing at the cheap figure |
| **Tradeoff** | None. It is the definition's arithmetic, so it cannot disagree with the crate except by a defect the check finds |
| **Benchmark** | `shoal-spike-checksum`'s combine pass; at M13, a combine inside the write path against X5's 78 ns |

Filed from X5. A CRC whose initial value equals its final xor combines as `crc(a ‖ b) = crc(a)
· x^(8·|b|) mod P ⊕ crc(b)`. Every crate measured computes the multiplier `x^(8·|b|) mod P` on
every call. `crc32c` and `crc-fast` do it by zlib's older method, squaring a GF(2) matrix as
wide as the CRC (`crc32c` `src/combine.rs:39-85`, `crc-fast` `src/combine.rs:60`), which is why the
call costs more than checksumming the bytes would. A chunk unit has one
length, fixed by its pool, so the multiplier is made once a pool and a combine is one carry-less
multiplication modulo P. The harness does that multiplication bit by bit; a PCLMULQDQ form would
be faster still, and is not needed at 78 ns.

### O86. A unit is checksummed after its bytes have left the cache

| | |
| --- | --- |
| **Rank** | **design input** for [M13](../object-storage/milestones.md#m13-the-wire-and-the-baseline) and [M15](../object-storage/milestones.md#m15-replicated-pools-across-nodes): nothing checksums a unit yet |
| **Impact** | Measured by [X5](../object-storage/checksums.md#against-the-code): CRC-64/NVME at 64 KiB runs at 40.5 GiB/s on europa with the unit out of cache and 75.0 with it in, and at 11.4 and 13.1 on titan. A 4+2 stripe checksums half as many bytes again as it encodes, which on titan costs as much CPU as the encode |
| **Difficulty** | M. The unit is checksummed as its frames arrive, by the incremental interface, which X5 measured at 40.1 GiB/s cold and 62.1 hot on europa fed 4 KiB at a time, rather than in a pass over a buffered chunk |
| **Depends on** | [Q26](../object-storage/contract.md#questions-to-answer)'s frame size; [O84](#o84-an-erasure-code-is-run-on-bytes-that-have-left-the-cache), which asks the same of the encode |
| **Blocks** | nothing |
| **Tradeoff** | Contained. A unit's checksum is held as a running state until its last frame arrives; a CRC's state is eight bytes |
| **Benchmark** | `shoal-spike-checksum` cold against hot; at M13, a node's checksum rate inside the write path against X5's two figures |

Filed from X5, beside O84. On Zen1 the cache hardly matters: the CRC is bound by its own
arithmetic, 11.4 against 13.1. On Zen4 it is bound by memory out of cache and runs nearly twice
as fast in it. So the gain is a Zen4 node's, as O84's is. The parity units a code writes are in
cache when the code finishes them, so checksumming each as it is produced is the same idea on
the other side of the encode.

### O87. A placement answer is computed again on every lookup

| | |
| --- | --- |
| **Rank** | ~~**design input** for [M14](../object-storage/milestones.md#m14-devices-and-pools-on-one-node): nothing places a chunk yet~~ **built** by [F85](../features/devices-and-pools.md) as `PlacementCache`, and not yet acted on: ~~nothing places a chunk an operation until M15, whose stage is the first thing the benchmark below can time~~ [F86](../features/replicated-pools.md)'s coordinator builds its pool's view an operation and places every stripe it touches without the cache, which on the lab's three devices is a stripe's 132 ns; its stage is now what the benchmark below can time |
| **Impact** | Measured by [X2](../object-storage/placement-simulation.md#a-lookup): weighted rendezvous over a pool's slices costs about ten nanoseconds a slice on a Zen1 core. That is 132 ns on the lab, 12 µs at fifty hosts of twenty-four devices, and 40 µs when each of those devices has four slices; europa takes about half as long |
| **Difficulty** | S. A placement group's answer at a generation never changes, so a node keeps the answers it has computed, keyed by placement group and generation, and drops a generation's when no group it holds is at it |
| **Depends on** | M14's pool map and its generations |
| **Blocks** | nothing |
| **Tradeoff** | Contained. A cached answer is up to sixteen slice ids, 64 bytes, so the cache is bounded by the groups a node stages or reads for; a miss costs one lookup |
| **Benchmark** | `shoal-spike placement lookups`; at M14, a stage's and a read's time spent placing, against X2's figures for the pool's shape |

Filed from X2. The cheap lookup was drawing down the hierarchy, a host and then a device in
it, which costs 3.9 µs on titan where flat costs 40. X2 rejected it because a device's change
moves its host's weight and then moves chunks off devices that did not change, at 1.5 to 2.3
times the least. A cache makes flat's cost a cost per map change and per group, where the
hierarchy's cost is in bytes moved on every change. On the lab, with six slices, nothing needs
caching: the lookup is 132 ns.

### O88. A configured set lists its tablets one by one

| | |
| --- | --- |
| **Rank** | **low**: the frame is pushed per topology version, not per query |
| **Impact** | Measured by [X2](../object-storage/placement-simulation.md#todays-tablet-frame-again): at sixty-four members and sixteen tables the topology frame is 16,555 bytes, and 50,004 once sixty-four replica sets are configured. That is three times what it encodes and copies to every subscriber on every version: 88 µs to encode on titan where an unconfigured frame takes 30 |
| **Difficulty** | S. `ConfiguredSet::tablets` (`shoal-proto/src/shared/protocol/admin.rs:424`) is a list of every tablet the set serves, which for a set the rule made is the tablets `t ≡ k (mod N)`. Written as the rule's residue and modulus, or as runs, a set is a few bytes. That is a wire change to the topology frame, so it rides a frame version |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained. A client that reads the frame expands the set, which is what `TabletMap` does with the rule already |
| **Benchmark** | `shoal-spike fanout`'s table of configured sets |

Filed from X2, which measured the tablet frame again before holding the pool map's against it.
F45 publishes a configured set for every replica set a move changes, and a rebalance that moves
every set leaves every set configured. A cluster that has been rebalanced pushes three times the
frame of one that has not, for the same placement.

### O89. A reactor waiting on a fast device does not sleep

| | |
| --- | --- |
| **Rank** | **low** until a node shares cores: it costs power and a sibling's time, not throughput |
| **Impact** | Measured by [X6](../object-storage/device-store-ssd.md#8-one-device-several-slices) on europa's Optane, one executor reading at depth one. With 4 KiB reads completing in 17 µs, the executor thread slept 0.03 times a read and was on its cpu 99% of the window, at 55,000 reads a second. With 64 KiB reads completing in 43 µs it slept once a read and was 46% busy, and on the 970 EVO, at 100 µs, it slept every read. glommio's own runtime, without its waiting, was a quarter to a half of the thread's time |
| **Difficulty** | Unknown. The executor parks when no task is runnable (`glommio/src/executor/mod.rs:1520-1535`), and the reactor sleeps only when no ring has work and nothing woke (`glommio/src/sys/uring.rs:1795-1860`). Which condition keeps it awake with one read in flight was not traced |
| **Depends on** | nothing |
| **Blocks** | nothing; [S13](../object-storage/isolation.md)'s choice of executors for slices reads executor cpu, and should read it knowing this |
| **Tradeoff** | Contained: a reactor that sleeps on a fast device pays a wake-up a completion, which may cost latency. The trade is measured, not argued |
| **Benchmark** | `shoal-spike device slices`, its `depth-r4` rows: thread cpu and sleeps a read at depth one |

Filed from X6. The thread's cpu time is therefore not what a slice needs: for 4 KiB reads at depth
32 it was 100% of a core while glommio's own runtime was 32% on Zen1 and 51% on Zen4. The rate a
slice reaches is the measure X6 judged by; a node that put a slice beside a table shard on one core
would find this thread competing for it.

### O90. The WAL keeps a hundred bytes of memory for every retained entry

| | |
| --- | --- |
| **Rank** | **low** until a node holds many busy groups: it is bounded by retention, not by rows |
| **Impact** | Measured by [X10](../object-storage/stripe-row-costs.md#2-bytes-a-row) on the lab. After a load of four million rows and a restart, every node's WAL index held 414 MB, about 100 bytes an entry, beside 159 MB of archive map for the same rows: the process held 204 bytes a cold row where the rows' own index was 39. The WAL on disk was 1.65 to 1.69 GB a node. Every entry of the load was still retained: a group keeps 100,000 entries behind its checkpoint ([O67](#o67-ten-thousand-retained-entries-is-seconds-of-a-busy-group)), up to 1 GiB of sealed WAL a shard |
| **Difficulty** | M — the index of a sealed segment is read only to serve an append to a slow member or a snapshot, so it could be kept compact (an offset a segment and a dense array of lengths), or on disk beside the segment and read when a member falls behind |
| **Depends on** | nothing |
| **Blocks** | nothing; [S2](../object-storage/buckets.md#what-it-costs) counts a bucket's groups, and each busy one can hold up to 10 MB of this index |
| **Tradeoff** | Contained: a lookup into a sealed segment for a member far behind would cost a read, which a snapshot already costs more than |
| **Benchmark** | `x10 spike rows` (`shoal-spike-rows`), its `cold` side: `wal_index_bytes` against `archive_map_bytes` on every member |

Filed from X10. The index is `(u64, wal::Slot)` an entry with a B-tree's fill
(`shoal-core/src/server/wal/mod.rs`, `index_bytes`), and `Stats` reports it as `wal_index_bytes`.
A cluster with few busy groups never notices: it is a few hundred megabytes at most on the lab's
shape. A node hosting many groups, as buckets add two tables each, holds it for every busy group
whose entries are inside the retention window.

### O91. A merge reads the archived row an insert replaced whole

| | |
| --- | --- |
| **Rank** | **low**: a background read, off the commit path |
| **Impact** | Measured by [X10](../object-storage/stripe-row-costs.md#1-rows-a-second-a-group) on the lab, at depth 32 in one group: an overwrite of a resident row, a whole insert over it, read 139 to 254 device bytes a row while it ran, and an insert of a new key 23 to 49, on disjoint intervals. Within 15 s windows only part of a cell's segments were merged, so the whole cost is larger than the in-window figure |
| **Difficulty** | S — the compactor gathers the keys a sealed segment changed and reads the base of every one the archive map names before folding (`compactor.rs`), whatever the first intent for it is. A key whose first intent in the segment is an insert needs no base |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Contained: the fold already throws such a base away (`unsorted.rs`, the merge's insert arm) |
| **Benchmark** | `x10 spike rate`, the `overwrite` cells against the `insert` cells: device bytes read a row |

Filed from X10, where the code reading had found it first. Object metadata is written by
conditional updates, which do need their base, so the object store gains little from this; a table
of whole-row overwrites gains a read a key a merge.

### O92. A group reads the rows its parked batch needs one at a time

| | |
| --- | --- |
| **Rank** | **medium** for the object store: a stripe row is cold whenever its stripe was last written long ago |
| **Impact** | Measured by [X10](../object-storage/stripe-row-costs.md#thirty-two-at-a-time) on the lab: thirty-two writers committing cold stripe rows in one group committed 0.62× (0.47 to 0.63) the rows a second of thirty-two committing resident ones when a Zen1 host led it, and 0.91× when europa did, its archives on the Optane. At depth one a cold commit cost what a warm one did. A writer of resident rows beside eight writers of cold ones in its group had a p99 1.24× its p99 beside eight writers of resident ones |
| **Difficulty** | M — `run_apply` parks the batch on the first command that needs a load and returns; `resume_parked` re-runs it when that one load lands, and the next cold command parks it again (`shoal-core/src/server/shard/groups.rs`). Requesting a load for every cold command of the batch at once, and resuming when all have landed, turns N reads in series into N in parallel. The loader already reads on a task each |
| **Depends on** | nothing |
| **Blocks** | nothing; [S7](../object-storage/write-path.md)'s read before a commit hides the leader's read from the commit either way |
| **Tradeoff** | Contained: the batch still applies in committed order once every row is in |
| **Benchmark** | `x10 spike rows`, its depth 32 `cold` and `warm` sides on the group a Zen1 host leads |

Filed from X10. On the leader the read is on the client's path, since the proposer waits on its
own apply; on a follower it delays only that follower's apply.

### O93. kTLS receivers are not told records carry no padding

| | |
| --- | --- |
| **Rank** | **medium**: every byte a node or a client receives under TLS pays it, and object streams make that most bytes |
| **Impact** | Measured by [X11](../object-storage/streamed-bodies.md#1-one-connection-rate-and-cpu-by-frame) over loopback: a 1 MiB read stream's receiving cpu a gibibyte fell from 943 to 796 ms on titan and from 347 to 288 on europa when the receiving socket was told TLS 1.3 records carry no padding, and the host's from 1,890 to 1,754 on titan; at 4 MiB frames 869 to 734 and 310 to 266. A read stream to europa's file rose from 1,876 to 2,559 MiB/s at 4 MiB frames |
| **Difficulty** | S — one `setsockopt(SOL_TLS, TLS_RX_EXPECT_NO_PAD, 1)` after `ktls::enable` sets `TLS_RX` (`shoal-proto/src/shared/tls/ktls.rs`), on Linux 6.0 and later, where an older kernel's refusal is ignored. rustls never pads a TLS 1.3 record it sends. A peer that does pad is still read correctly: the kernel falls back for that record and counts it |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None found; a padded record costs a retry of its decryption, and no Shoal peer sends one |
| **Benchmark** | `shoal-spike stream` section 1, its `ktls` and `ktls-nopad` sides; for the product, the `f14-encryption` transport arms before and after |

Filed from X11, which set it on both ends of its own connections and found the receiving side's
cpu lower on reads, where the client receives, and within noise on writes, where the server's file
was the bound.

### O94. A node's sockets set no `TCP_NOTSENT_LOWAT`

| | |
| --- | --- |
| **Rank** | **low**: long streams travel on connections of their own since [F73](../features/bodies-across-frames.md), so only a long answer on a pooled connection has small answers behind it |
| **Impact** | Measured by item 213's repeat of [X11](../object-storage/streamed-bodies.md#3-a-small-request-beside-a-stream)'s section 3, with the server writing small frames first: across 1 GbE from titan to hyperion, a small request's p99 beside a 1 MiB kTLS read stream on the same connection fell from 31.2 ms to 10.4 ms with the sending socket's low water mark at 16 KiB, and from 8.6 to 3.8 ms beside 256 KiB frames. A connection of its own was 1.6 ms, so the low water mark narrows the gap and does not close it |
| **Difficulty** | S — one `setsockopt(IPPROTO_TCP, TCP_NOTSENT_LOWAT, …)` on an accepted client connection, where the outbox (`shoal-core/src/server/shard/outbox.rs`) already writes every whole answer before the next data frame. Without the low water mark the kernel takes megabytes of a long answer at once, and the outbox's order decides nothing |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | More wakeups for the writer of a long answer: the repeat measured a 16 KiB mark costing a read stream's server 1.2 to 1.8 times its cpu a GiB across the network, more the larger the frame (1.70 to 1.77 at 1 MiB under kTLS). Under kTLS on the *sending* side of a write stream X11 also measured it making the tail far worse, so it is set on a node's answers only, never on a client's requests |
| **Benchmark** | `shoal-spike stream` section 3, its `shared` and `shared-lowat-16K` read sides; for the product, a small query's tail beside a long answer on one pooled connection, which no arm drives yet |

Filed from item 213's repeat of X11's section 3 ([Resolved #213](resolved/x11-setup-fifo.md)), which
found that X11's "the low water mark cannot help a read" had measured a server writing first in
first out: with small frames first the mark helps a read several times.

### O95. A wide row's bytes are copied and faulted in on every write

| | |
| --- | --- |
| **Rank** | **medium** while stripes could be rows ([S7](../object-storage/write-path.md)'s candidate A), **low** once they are not: tables of small rows barely pay it |
| **Impact** | Measured by [X3](../object-storage/bytes-through-groups.md#5-what-the-cpu-went-to) on europa, in a put arm of rows of 1 MiB and 4 MiB: 36 to 48% of a node's cpu was one loop in libc, its AVX-512 `memmove` copying backwards, and 11 to 14% the kernel zeroing pages a node had just allocated (`kernel_init_pages`, 19% of the node inclusive of the fault path at 4 MiB). Shoal's own code was 9 to 10%. Rows of 4 MiB stored about 30% less a core than rows of 1 MiB, on one node and on three, and the copy's share grew with the row, from 41% to 48% on the one node |
| **Difficulty** | M to find, unknown to fix. perf's DWARF unwinding stopped at the `memmove`, so its caller is not known: a WAL frame built by copying a row in, a row's `Vec<u8>` moved into a batch, rkyv's serializer growing its buffer, or a buffer grown in place by a reallocation that copies. A build of `x3-node` against a libc with frame pointers, or `perf record --call-graph lbr` on a host that has it, would name it. The faults say each copy lands in fresh memory, which a reused buffer would not |
| **Depends on** | nothing |
| **Blocks** | nothing; X3's comparison is two writes a byte against one, which no copy changes |
| **Tradeoff** | Unknown until the caller is: a pool of reused buffers trades the faults for memory held between writes |
| **Benchmark** | `x3 spike europa --size 4194304` (`shoal-spike-bytes`), its `put` side, with `results/x3-supplement.sh`'s pidstat and perf around it; for the product, `macro/grid/unsorted/r50/*` at its widest rows |

Filed from X3. A node storing rows of 1 MiB at a factor of three received each one, wrote it to its
WAL, sent it twice over kTLS and merged it, and 58 to 67% of its cpu went to moving the bytes:
the copy and the zeroing above, kTLS, and the kernel's own copies, sockets' and files', 5 to 7%. How much of the user space copy a row
needs is the question the caller answers.

### O96. A deep scrub reads every unit twice: once for its checksum and once for its summary

| | |
| --- | --- |
| **Rank** | **low**: the parity check runs on a sample of deep scrubs since [X12](../object-storage/recovery-scrub-rates.md), so its cost is the sample's, and at a device's scrub rate the fold is 0.2% of a Zen1 core on a disk and 2% on the 970 EVO |
| **Impact** | Measured by [X12](../object-storage/recovery-scrub-rates.md#1-a-cores-cpu)'s `codec`, one pinned core, 4 MiB chunks out of cache: CRC-64/NVME through `crc-fast` alone at 11.56 GiB/s on Zen1 and 50.5 on Zen4; with each unit then folded into its summary while it is in cache, 7.76 and 28.9. The fold adds 0.49 of the checksum's cost on Zen1 and 0.71 on Zen4, and a summary one 4 KiB block long instead of a unit long saves little, 0.43 and 0.62: the cost is a second pass over every byte, which a Zen1 core checksums at the rate it reads memory |
| **Difficulty** | M: a kernel of Shoal's own that XORs each 64-byte block into the summary inside the checksum's loop, so every byte is loaded once. `crc-fast` exposes no such hook, so it is either a fork of its x86 kernels or a CRC of Shoal's own held to CRC-64/NVME's published check value, which [X5](../object-storage/checksums.md) already holds every candidate to |
| **Depends on** | M17's deep scrub existing (✅ [F89](../features/scrub-and-repair.md)), and M18's parity check, which is what folds (✅ [F90](../features/erasure-coded-pools.md): its summary is folded in a second pass over each verified unit, as measured) |
| **Blocks** | nothing; with it the parity check could run on every deep scrub, which [P1](../object-storage/recovery-scrub-rates.md#how-it-was-judged) decided against at today's cost |
| **Tradeoff** | A checksum kernel of Shoal's own is a second implementation of a frozen definition, which is the risk X5 chose `crc-fast` to avoid |
| **Benchmark** | `shoal-spike device codec`, its `crc` and `crc+fold` ops; for the product, M17's background arm with the parity check on every scrub |

Filed from X12, whose P1 line fired on every host as written and in its supplement: the parity
check's fold is not expensive in absolute terms, but it is half again the checksum's pass.

### O97. A write bundle routed by topology is sent as many small frames

| | |
| --- | --- |
| **Rank** | **low** until the lab says otherwise: a bundle of one query, the common case, is one frame as before |
| **Impact** | ~~Predicted, not yet measured~~ The cut itself is not isolated, but cut this way routed bundles of 16 and 64 writes were 1.40 and 1.43 times as fast as the same bundles sent whole through one member on the lab ([F74](../features/client-routing.md#performance)), so the runs cost less than the hops they remove. Predicted: a bundle's runs are contiguous by construction, so at N nodes with keys spread evenly a bundle of n writes, each bound for its group's leader, is about 1 + (n − 1)(N − 1)/N runs - about eleven frames for sixteen writes on the lab's three nodes, and about 43 for 64 - over at most N connections. Each run is a frame of its own, coordinated by its node on its own: a header, an id, a base index and the archive of its queries, and a pass of `Queries::access` and routing. Before [F74](../features/client-routing.md) the bundle was one frame and two thirds of its writes took a proposal hop instead |
| **Difficulty** | S to M. Either a floor on a run's length, below which a query joins its neighbour's run and takes the hop; or a frame that names its queries' indexes, so one frame a node carries every query bound there, which changes `Queries` and every place the server derives an index from an offset |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A floor gives back some of the hops routing removed; indexes on the wire cost bytes on every bundle and a change to the server's hottest loop |
| **Benchmark** | `shoaladm bench run --routing topology` against `--routing endpoints`, `insert100` and `rw50` at bundles 16 and 64, which F74's page reports bundle size by bundle size |

Filed from F74, which cut a bundle where its neighbours belong on different nodes because its runs
then need nothing new of the server.

### O98. A get whose keys live on several nodes is still gathered by one

| | |
| --- | --- |
| **Rank** | **low**: on a cluster whose factor equals its size every node holds every key, and a read at `One` is served whole where it lands |
| **Impact** | Unmeasured. A get of k keys over N nodes at a factor below N goes whole to the node holding the most of them, which forwards the rest and gathers the shares: a hop for each share on another node, and the gather's state, where a client sending each share to its holder and merging the answers would take none |
| **Difficulty** | M: the split, and the merge, order and limit `ShoalResponseSupport` already defines, run in the client, with an answer under the query's one index made from several frames' |
| **Depends on** | nothing; D7's step 4 ([D7](../direction/shard-aware-routing.md#4-client-side-merge)) |
| **Blocks** | nothing |
| **Tradeoff** | Merge work moves to the client, and a query's one answer is assembled from several connections, which the reorder buffer does not do today |
| **Benchmark** | the cluster fanout arms (`macro/cluster/fanout/*`) with a routing client beside the pinned one |

Filed from F74, which deliberately never splits a query.

### O99. A write's leader hint lapses with a read's, so a lead held away re-hops every group's writes in flight

| | |
| --- | --- |
| **Rank** | **low**: under one write in a hundred hopped on the lab, against three in five unrouted |
| **Impact** | Measured by F74's lab A/B at `084f615`: routed writes hopped about 150 proposals a second at bundles of 16 and 440 at 64, where at `f7f6edd`, before hints lapsed, they hopped about 50. A lead the balancer cannot hand back under writes stays away; its hint lapses every five seconds ([Resolved #223](resolved/leader-hints-lapse.md)), and every bundle planned before the next hop's answer returns goes to the preferred leader and hops. No throughput difference between the two commits was established |
| **Difficulty** | S: follow a write's hint without the lapse, and keep the lapse for strong reads, which nothing else corrects; and follow a hint only to a member that holds the tablet, so a hint naming a former holder cannot send writes to be forwarded for good |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A strong read of a group whose lead is held away then hops once its hint lapses, unless writes to the group keep teaching it; with the lapse on both, the writes' re-hops are what keep the reads' hints fresh |
| **Benchmark** | `shoaladm bench` `insert100` and `rw50` at bundles of 16 and 64 with `--routing topology`, the members' `proposals_hopped` beside the rate |

Filed from F74's lab A/B, measured after the fix it follows from.

### O100. A table's archives on a rotational disk slow a load to a tenth and shed its writes

| | |
| --- | --- |
| **Rank** | **low**: no deployment puts a table's archives on a rotational disk, and rotational devices are M19's to build for objects |
| **Impact** | Measured on the lab by [F82](../features/root-capacity.md#performance)'s check on 2026-10-12, at F82's tree. The tmdb cluster had each node's archives under `/hdd`, the hosts' rotational disks (XFS), with its WAL and maps on its SSD as before. The full TMDB load ran three passes, each stopping in 86 to 124 s on `Shedding` (a group's log queue at 1,208 writes, a write waiting 1.7 s for a place) or a lapsed lease. Each started near 42,662 rows/s and fell to 2,000 to 9,600, and every `/hdd` was 90 to 98% busy with no client running while the merges drained. The same build with the archives beside the WAL wrote the whole dataset in 38.0 s at 89,114 rows/s |
| **Difficulty** | M to L, and not established where the time goes. A shard's compactor writes the archives on the shard's executor, beside the WAL and the queries. [X7](../object-storage/device-store-hdd.md) found a rotational device wants an executor of its own, never shared with an SSD's work ([Q23](../object-storage/contract.md#q23-what-a-rotational-device-needs-2026-10-06)). An archive root on such a disk would want the same, or writes in larger sequential runs |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | An executor apart for archives is a core apart from the shards, as X9 found for object work |
| **Benchmark** | `tmdb-dataset-loader load` against an inventory whose groups name `throughput:` on a rotational root, its rows a second and whether it finishes; or `shoaladm bench insert100` on the same inventory |

Filed from F82's lab check, which put the archives on a disk of their own to show every root reported.

### O101. A quorum read of every row runs at less than half its rate once every node has restarted

| | |
| --- | --- |
| **Rank** | **medium**: every rolling upgrade and every reconfigure restarts every node, and three whole reads after it the rate had not come back |
| **Impact** | Measured on the lab by [F83](../features/rack-and-zone-domains.md#the-tmdb-cluster)'s check on 2026-10-12. The tmdb cluster, up for hours since its load, read its 1,187,691 movies back with `verify --read quorum` in 4.1 s and its 1,188,009 release rows in 2.2 s. After a `reconfigure` restarted all three nodes, the same reads took 24.7 s and 10.1 s, then 10.6 s and 7.9 s, then 9.9 s and 8.4 s, with europa leading its 49 groups again by the third. F82's build, rolled back to and so restarted the same way, read them in 9.1 s and 9.0 s, then 8.4 s and 7.9 s, so it is not F83's. The keyword partitions moved less, 1.7 s against 1.8 to 3.0 s |
| **Difficulty** | Not established where the time goes. A node up since the load still holds rows it was written in memory, and a restarted one reads them from its archives through the paged index ([F76](../features/paged-archive-map.md)) and its page cache, under direct I/O that the kernel's page cache does not help. Whether that is the whole difference, and whether the rate comes back after more reads or never does, was not measured |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Unknown until the cause is |
| **Benchmark** | `tmdb-dataset-loader verify --read quorum` on a cluster up since its load, then again after `reconfigure` or `upgrade` restarts every node, several times over; or `shoaladm bench read100` against a cluster freshly restarted and one that is not |

Filed from F83's lab check, which restarted every node to commit a rack and a zone and put them back.

### O102. A whole chunk costs its device twice its bytes

| | |
| --- | --- |
| **Rank** | ~~**design input** for [M15](../object-storage/milestones.md#m15-replicated-pools-across-nodes), whose writes are whole chunks first~~ ~~**wanted**: [F86](../features/replicated-pools.md) built M15 on the store as it is, every put's chunk written whole this way~~ **built** by [F96](../features/chunk-file-classes.md): nothing is written ahead, and [X15](../object-storage/short-chunk-files.md) measured a whole 4 MiB chunk at 1.00 device byte a byte against 2.0; ~~its before and after on the lab is the store comparison's 16 MiB puts~~ on the lab's SSDs a 16 MiB put with three copies wrote 3.0 device bytes a byte against 6.0, at a rate europa's link bounds there ([F96's figures](../features/chunk-file-classes.md#on-the-lab)); ~~the disk leg judges its rate~~ on the disks, which bound it, 3.1 against 6.1, and sixteen in flight ran 1.58 times as fast; at 2+1 1.5 against 3.0, and 1.14 times |
| **Impact** | Not measured as its own figure. A whole chunk is written into a file the slice's pool zero-wrote ahead, and renamed over the chunk; the pool's refill then zero-writes a file of the same length to replace it, and a chunk written again frees its old file. So a device takes a whole chunk's bytes twice, once as zeros. [F85's retake](../features/devices-and-pools.md#on-the-lab) wrote whole 1 MiB chunks, one at a time, at 0.36 to 0.39 of one file synced each on titan's 970 EVO and 0.41 to 0.42 on europa's Optane, where X6 measured a recycled file alone, six at once, at 0.71 and 0.93. The refill is one of three steps the product adds to X6's, with the record's sync and the directory's, and how much of the gap it is was not measured apart. **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): 16 MiB puts wrote 3.0 device bytes a byte with three copies and 1.5 at 2+1, as Ceph's do, and on disks ran 1.21 to 1.54 times as fast as the first run's at sixteen in flight |
| **Difficulty** | M. A chunk's old file, once its rename is durable, goes back to the pool instead of being freed, holding old bytes that never verify under another chunk's identity (P15), as X6's `chunk-recycle` leg did. The refill then writes only what the device lacks. The free pool's invariant that a file enters it whole stays: an old chunk is whole |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A recycled file holds a chunk's old bytes until it is overwritten, which matters only to an operator reading the device raw. A rename that keeps the old inode needs a link before the rename and a directory sync after |
| **Benchmark** | `shoal-spike store --only whole`, and the device counters of `shoal-bench`'s `object-load` beside the reference cell |

Filed from [F85](../features/devices-and-pools.md), whose store writes whole chunks this way as X6
chose it, and whose quick run found the rate below X6's. A stripe shorter than its chunk pays a
whole chunk's file and its refill, not twice its own bytes: that is
[O107](#o107-a-stripe-shorter-than-its-chunk-costs-its-device-the-whole-chunk).

[F96](../features/chunk-file-classes.md) took another way than the difficulty above: it retired the
refill, and makes a whole chunk's file for it, rather than giving a replaced chunk's file back to the
pool. With nothing written ahead, a recycled file would save only a fresh file's allocation, so a
replaced chunk's file is still freed (F96's limitations).

### O103. A small write costs three times X6's on a device whose cache writes through

| | |
| --- | --- |
| **Rank** | ~~**design input** for [M15](../object-storage/milestones.md#m15-replicated-pools-across-nodes), whose small writes are staged and applied this way~~ **wanted**: [F86](../features/replicated-pools.md) stages and applies every write in place this way, and folds a small write's bytes through the same apply |
| **Impact** | Measured by [F85](../features/devices-and-pools.md#on-the-lab)'s retake on europa's Optane, XFS, under `performance`: a 4 KiB unit staged and applied one at a time took 255 to 258 µs at the median (stage 92 to 93 µs, apply 161 to 163 µs), where X6's harness took 81 µs for the same two flushes. On titan's 970 EVO the flushes dominate, 2.5 to 2.65 ms against X6's 2.0 ms rested, so it shows only where a flush is cheap |
| **Difficulty** | Not established where the time goes. An apply opens its chunk's file and closes it again, verifies every unit of its record, writes the unit and then the header as two writes, and joins a flush; a stage encodes, checksums and appends its record and waits on the committer. Each is a candidate, and the open-file cache in [todos](todos.md#what-f85-left-for-later) is the first to try |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Unknown until the cause is |
| **Benchmark** | `shoal-spike store --only small` on the Optane, against X6's `device` harness's partial write on the same device |

Filed from F85's lab retake.

### O104. An object lane copies a read's bytes twice and a stage's once more

| | |
| --- | --- |
| **Rank** | ~~**wanted** once a striped read's rate across nodes is measured against its device's~~ ~~**wanted**, small: measured on 2026-10-22, its two copies are about 8% of an object executor's time in 2+1 gets of 1 MiB on one host, where the executor is a node's busiest thread ([where the executor's time goes](../object-storage/store-optimizations/object-lane.md#where-the-executors-time-goes))~~ **built** by [F106](../features/lane-copies.md) (2026-10-23): a holder writes a read's answer from the buffers its store read it into, and the asker keeps the bytes in the body its link read; a stage's bytes are one allocation every holder's request shares, sent as a part of its frame and taken as a slice of the body where it arrives. On europa's loopback F106's own step ran the 2+1 gets 1.05 to 1.24 times as fast and the puts 1.03 to 1.08, its shards spending 0.78 to 0.88 of the cpu a GiB; with F105, the 2+1 gets ran 1.05 to 1.26 times as fast as on the build before both, every range apart, and three copies' 1 MiB gets at sixteen in flight 1.07 ([F106's figures](../features/lane-copies.md#on-europas-loopback), [both together](../object-storage/store-optimizations/object-lane.md#before-and-after)). Across hosts on SSDs F106's step spent 0.86 to 0.96 of the nodes' cpu a GiB on every arm and ran the puts at one in flight 1.04 and 1.05 times as fast, every range apart; the gets at sixteen in flight were europa's link's ([its SSD leg](../features/lane-copies.md#on-the-ssd-leg)) |
| **Impact** | ~~Not measured.~~ Measured on the lab's loop leg (2026-10-22): at 2+1 and sixteen in flight the executor's copies are 20% of its samples, these two about two fifths of them, beside the lane's TCP at 18% and its kTLS at 15%. A holder answers a read by encoding a `ChunkResponse` body, which copies the bytes into it; the requester's link reads the payload into an allocation of its own and `ChunkReply::decode_parts` copies it into the answer's `Vec`. A request is read whole into a `Vec` and decoded into its units' own. At 4 MiB a read, two copies a mebibyte on each node beside the kTLS and the device. **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): on europa's loopback the 1 MiB gets at 2+1 ran 1.76 to 1.90 times as fast as the first run's, F107's cache beside these copies' removal, and are within Ceph and, at sixteen in flight, MinIO |
| **Difficulty** | S to M. The holder writes the head and the bytes as two parts of one vectored frame, as a forward's preamble and bundle are; the requester decodes the answer's bytes in place in the payload it read |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A reply that borrows its buffer outlives the frame's allocation only as the answer it is |
| **Benchmark** | `shoaladm bench` `get100` at 1 MiB and 4 MiB on the lab and over loopback, each member's cpu a gibibyte read |

Filed from [F86](../features/replicated-pools.md), whose lane chose the simplest encoding first.

The [store comparison](../object-storage/store-comparison.md#without-the-link-europas-optane-over-loopback)'s
loop leg (2026-10-19) measured a striped read beside its devices: 1 MiB gets at 2+1, sixteen in
flight, ran at 1,749 to 1,779 a second with each device half busy and europa's cpus four fifths
idle, behind Ceph and MinIO by at least 40%. ~~Whether this entry's copies on a node's one object
executor are the bound is not established ([A 2+1 get crosses the object lane](../object-storage/store-optimizations/object-lane.md)).~~
O104's diagnosis (2026-10-22) found that executor a node's busiest thread at 77 to 85% of a cpu, and
these copies about 8% of its time. The lane's TCP over loopback and its kTLS are a third of it, and
the holder's own two copies of every read another 12%, filed as
[O127](#o127-a-holder-copies-every-byte-it-reads-twice-before-it-leaves-the-store) ([A 2+1 get crosses the object lane](../object-storage/store-optimizations/object-lane.md#where-the-executors-time-goes)).

### O105. A write in place covering a whole chunk is cut and checksummed on a table shard

| | |
| --- | --- |
| **Rank** | **wanted** if the reference cell's p99 moves beside writes in place |
| **Impact** | Not measured. A put's bytes are cut, checksummed and sent from an object executor, as X9 placed them. A write in place is coordinated on the shard the operation reached, and one that covers a whole chunk is cut into pieces with every unit's CRC-64/NVME computed on that shard, 0.4 to 1 ms of a core a 4 MiB chunk; a stage of units computes theirs there too, a few microseconds |
| **Difficulty** | S. The cut and its checksums run as a job on an object executor, as the put pipeline does, the shard waiting on its answer |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A hop to an object executor and back for every whole-chunk write in place |
| **Benchmark** | `shoaladm bench` `--paced` beside `patch100` at a whole chunk's size, the paced table's p99 |

Filed from [F86](../features/replicated-pools.md).

### O106. Every object executor dials its own lane to every remote slice

| | |
| --- | --- |
| **Rank** | low until a node runs several object executors |
| **Impact** | Not measured. A node holds one object lane a remote slice for each of its object executors that sends to it, so a node of `e` executors in a pool of `s` slices on other nodes can hold `e × s` connections, each with a kTLS handshake, its buffers and a queue bound of its own. The lab runs one executor a node |
| **Difficulty** | M. Senders dealt by holder, so one executor holds one slice's lane and every other hands its requests over, which is what a table shard's request does today, at the hop's cost X11 measured |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Fewer connections against a put's bytes hopping an executor, 1.3 to 1.7 times the cpu a gibibyte by X11 |
| **Benchmark** | `shoaladm bench` `put100` at 4 MiB on a node of two object executors, connections and cpu a gibibyte |

Filed from [F86](../features/replicated-pools.md), which chose a lane an executor so a put's bytes
never hop.

### O107. A stripe shorter than its chunk costs its device the whole chunk

| | |
| --- | --- |
| **Rank** | ~~**wanted**: every object past the inline threshold and under a few MiB pays it, and on the lab's 970 EVO it, not the network, bounds a put up to 1 MiB~~ **built** by [F96](../features/chunk-file-classes.md): a chunk's file is the class of units it holds, made for it and synced by itself, once a cluster activates wire 16. [X15](../object-storage/short-chunk-files.md) measured a 64 KiB chunk at 1.13 to 1.29 device bytes a byte against 65; ~~its before and after on the lab is the store comparison's put arms~~ on the lab's SSDs with three copies a 64 KiB put wrote 4.8 device bytes a byte against 197 and ran 3.9 times as fast at sixteen in flight, 1 MiB 1.32 times; on the lab's disks 4.6 against 203, 3.1 times as fast at sixteen in flight, 1 MiB 2.3 times, and at 2+1 3.4 against 131, 2.5 times and 1 MiB 2.2 times; on europa's loopback 4.6 against 195 and 8.0 times with three copies, 3.1 against 64 and 3.0 times at 2+1 ([F96's figures](../features/chunk-file-classes.md#on-the-lab)); what bounds a 64 KiB put now is [O124](#o124-a-64-kib-put-keeps-its-970-evo-busy-at-a-tenth-of-its-bytes), on the disks as on the SSDs |
| **Impact** | On titan's 970 EVO, one node and eight in flight, a put of 64 KiB to 1 MiB ran at 48 to 58 a second whatever its size, a p50 of 119 to 141 ms, where [M13's rows](../features/object-wire.md#the-baseline) ran 726 a second at 64 KiB and 110 at 1 MiB; at 4 MiB and up both are the network's. On the lab's three nodes it was 49 to 59 a second against the rows' 540 and 63. The pool's device wrote about 300 MiB/s throughout ([F86's figures](../features/replicated-pools.md#on-the-lab)). Every stripe takes a free file of the pool's whole chunk length, 4 MiB and its header block at the default geometry, whatever its length. It writes only the units holding bytes into it, and the pool's refill zero-writes another file of the same length to replace it. So a put whose stripe holds `n` bytes costs its device about `4 MiB + n`: 66 bytes written for each byte sent at 64 KiB, 17 at 256 KiB, 5 at 1 MiB, and the two of [O102](#o102-a-whole-chunk-costs-its-device-twice-its-bytes) at 4 MiB. **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): 64 KiB puts wrote 3.3 to 5.6 device bytes a byte where they wrote 67 to 217, and ran 2.6 to 4.7 times as fast at sixteen in flight, still behind every store but RustFS on SSDs, by at least 22% to 3.0 times; 1 MiB puts are within a few per cent there |
| **Difficulty** | M. A stripe's chunk written into a file of its own length, the units it holds and its header, written whole so no extent is left unwritten, which keeps the shared flush's rule; and a write in place or an append past that length staging the chunk whole again rather than its units, since a chunk is never extended in place. O102's recycling spares the refill only where a chunk replaces one, so it does not reach a store that grows |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A short chunk's file is made for it, with its sync, instead of taken ready from the pool; an append that grows a short chunk rewrites it whole, which a small write past an object's end pays once a stripe |
| **Benchmark** | `shoaladm bench` `put100` at 64 KiB, 256 KiB and 1 MiB on one node and three, ops/s and device bytes a byte |

Filed from [F86](../features/replicated-pools.md)'s lab run, whose bench read the pool devices
for the first time.

### O108. A small write in its commit carries whole units, and is slower than staging it

| | |
| --- | --- |
| **Rank** | **wanted** before the small-write threshold's default is relied on: on the lab the path it chooses is the slower one |
| **Impact** | On the lab's three nodes, a 4 KiB write in place into a 1 MiB object rode its commit at 73 a second, p50 12.8 ms and p99 28.7, at one in flight, and 201 a second, p50 24.9 and p99 195, at eight. With `small_writes: 0`, staged, the same writes ran at 93 a second, p50 10.3 and p99 18.9, and 263 a second, p50 24.5 and p99 102 ([F86's figures](../features/replicated-pools.md#on-the-lab)). A row's pending bytes are whole units, 64 KiB at the default geometry, so a 4 KiB write commits 64 KiB through the row's log on every member, and its fold and clear are a second commit. [X8](../object-storage/small-writes.md) measured the commit carrying the write's own bytes, and found it cost more than a stage from 128 KiB up |
| **Difficulty** | M. Pending bytes kept as byte ranges rather than units, so a write commits only what it wrote; a read laying them over and a fold applying them take ranges, and a unit's checksum is computed at the fold |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Ranges in a row merge less simply than units, and the 64 KiB bound counts bytes rather than units |
| **Benchmark** | `shoaladm bench` `patch100` and `patch100-32k` at 1 MiB, one and eight in flight, `small_writes` at 64 KiB and at 0 |

Filed from [F86](../features/replicated-pools.md)'s lab run, whose patch leg ran both paths on the
same hosts.

### O109. A tablet's resident map starts empty and grows by doubling

| | |
| --- | --- |
| **Rank** | **watch**: a lean the lab's rule does not call a result |
| **Impact** | Measured on hyperion, not a result: `macro/insert_ephemeral` ran at 0.90 and 0.91 times its median before F87's resident maps, over four rounds and then eight, the ranges overlapping both times (120,771 [90,129–141,941] against 108,446 [101,074–116,126] at four, 124,665 [114,888–146,179] against 113,054 [97,436–134,509] at eight); every other arm was within noise ([F87](../features/tablet-walk.md#performance)). A table held one map, made with room for a thousand partitions, that grew by doubling as one; it holds a map a tablet now, each made empty at its tablet's first partition and doubling on its own, so a load into a fresh table allocates and rehashes about once a tablet a doubling where it did once a doubling |
| **Difficulty** | S. Make a tablet's map with room for a few partitions, or for the table's partitions a tablet when it was last shrunk |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A map a tablet sized ahead costs its buckets in every tablet a shard holds anything of, which is the memory F87 gave back: on the lab a node's tables' indexes held 28.7 MiB where they had held 36.1 MiB |
| **Benchmark** | `macro/insert_ephemeral` and `macro/insert_unsorted`, before and after, eight rounds or more on a Zen1 host |

Filed from [F87](../features/tablet-walk.md)'s before and after, which repeated the arm at eight
rounds when four leaned and found it leaning the same way.

### O110. A rebuild's bytes pass through the node that drives it

| | |
| --- | --- |
| **Rank** | **wanted** once a rebuild's rate is measured against its link's |
| **Impact** | Not measured apart. A rebuild and a move are driven on the leader of the stripe's tablet group, which reads the chunk from a current holder and writes it to the destination, each over the object lane: where the driver's node is neither, every byte crosses the network twice, and on the lab's 1 GbE a rebuild between two other nodes runs at half the link at best. X12 rebuilt at 0.95 of the link's rate with the destination fetching for itself ([X12](../object-storage/recovery-scrub-rates.md#7-a-rebuild-across-hosts)) |
| **Difficulty** | M. A request to the destination's object executor naming its source, the label and the units, which reads the source over its own lane and answers once the chunk is written; the driver commits as it does now |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A destination holds a request open while it reads another node, and the background gate runs on both ends of a request it did not make |
| **Benchmark** | `shoaladm bench` `--events device_fail` at 1 MiB on the lab, the rebuild's rate and each member's network bytes |

Filed from [F88](../features/recovery-and-moves.md#design-choices), which chose the driver's read
and write so a destination serves no request it did not already serve.

### O111. A placement group's move costs two control commits beside its own three

| | |
| --- | --- |
| **Rank** | **watch** until a pool of more placement groups than the lab's moves |
| **Impact** | ~~Measured in the fixture only~~ On the lab, these commits are what a failed device's moves wait for: under `rw50` at two in flight, about 2,700 placement groups moved in 3.4 to 4.8 minutes, while each move's own work, its begin to its switch, took 30 to 120 ms at the median and under a second at the most ([F88](../features/recovery-and-moves.md#on-the-lab), `3bb30b7`). The control leader's node, europa, finished its share in one to two and a half minutes; titan and hyperion moved 1.8 to 2.7 groups a second each to the end, and their admissions and frees that took over 250 ms, thousands a run, took 0.76 to 3.5 s at the median and up to 6.2 s, against 0.27 s for the leader's own. With nothing written beside the moves, 256 MiB objects read one at a time, the same members' took 0.36 to 0.47 s, they moved 9 to 11 groups a second, and the device's groups settled in 90 s. Why a member's proposal through the leader slows so under a write load is not established; the followers' control logs share their device with the tables' WAL. In the fixture: a failed device's two thousand placement groups, most of them empty, moved in about a minute alone, sixteen at a time onto the device that took them, and in more than three beside the suite's other clusters at six threads, which `move_serves_reads_and_writes_throughout` found at its first deadline ([F88](../features/recovery-and-moves.md#performance)). Each move is admitted and freed by a commit of the control group, `AdmitMove` and `MoveDone`, beside its tablet group's begin and switch; ~~every one moves the topology version, so each map is pushed again to every shard of the cluster~~ since [Resolved #243](resolved/move-slots-on-the-map.md) neither moves the topology version, and an admission is asked for only where the applied slots leave room, so a refusal is no longer a commit. A device of a pool with many groups a tablet moves tens of thousands |
| **Difficulty** | S to M. Admit a batch of a group leader's moves in one command, and free them in one as they finish |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A batch admitted together holds its slots until its last move ends unless it is freed piece by piece |
| **Benchmark** | the fixture's `an_operator_fails_a_device_and_its_groups_move_off_it` timed, and `shoaladm bench` `--events device_fail` |
| **Since** | [Resolved #250, the rest](resolved/empty-groups-move-without-a-slot.md) (2026-10-28): a group that holds nothing moves with no slot, so its move costs neither commit, and most of a failed device's groups hold nothing on a cluster not full of data. A group that holds stripes still costs both. Not timed, so not taken |

Filed from [F88](../features/recovery-and-moves.md).

### O112. A put under load marks its slow holder missed, and hands recovery a rebuild

| | |
| --- | --- |
| **Rank** | **watch** until a pool's stale positions are read beside its foreground on a busier lab |
| **Impact** | Measured on the lab, not apart: under `rw50` at 1 MiB, two in flight, ~~a pool held 500 to 1,250 stale positions in the steady arm with no device failed and nothing moving~~ a pool held 915 stale positions when a failed device's moves settled and 1,254 two and a half minutes later, while 46 were rebuilt (`pools`, 2026-10-15, at `422c58a`; that sentence misread the run, whose device had failed). The same engine's other runs of the arm ended at 0, 1, 1 and 238 and falling, and its steady arms held none at any poll ([item 247](known-issues.md#247-a-failed-devices-pool-gathered-stale-positions-after-its-moves-settled)). A put that has `k + f` holders waits `straggler_wait`, 200 ms, for the others and marks a slower one missed ([F86](../features/replicated-pools.md#a-put-past-the-threshold)), so every stripe a slow holder was late for is a whole chunk a rebuild later copies through the same busy slices, in their idle time ([F88](../features/recovery-and-moves.md#budgets)). On 1 GbE a 1 MiB piece behind two others is about 20 ms, and a slice behind the moves of a failed device far more |
| **Difficulty** | S to M. A straggler wait scaled by the piece's bytes over the link's rate, or a holder that answered its stage given until its write is durable before it is marked |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A put that waits longer for its last holder has a longer tail; one that marks it sooner leaves more for recovery |
| **Benchmark** | `shoaladm bench` `rw50` at 1 MiB, two and eight in flight, the pool's stale positions and rebuilds per second beside the put's p99 |

Filed from [F88](../features/recovery-and-moves.md)'s lab run, whose device arms waited for no stale
position once this was seen. It is one candidate for the part of item 247 a full device does not
explain.

### O113. Recovery rebuilds the stripes of objects already replaced

| | |
| --- | --- |
| **Rank** | ~~**watch** until M20, whose grace says when a replaced object's stripes need no copies~~ **acted on in part** by [F92](../features/reclamation-and-device-lifecycle.md#a-retired-object): a reclaimed object's rows are tombstoned and deleted past its grace, which takes its stripes out of the record; inside the grace they are still rebuilt, and dropping them sooner is left |
| **Impact** | Inferred from the lab, not counted: in each of `shoaladm bench`'s three `kill` runs, `rw50` at 1 MiB over 64 objects, the pool rebuilt 533 to 583 positions in the half minute after titan returned, the puts it missed while it was down ([F88](../features/recovery-and-moves.md#on-the-lab), `3bb30b7`). A put replaces its object whole, and the replaced object's stripes and rows stay until M20 reclaims them, so their missed positions stay in the record; at most 64 of those rebuilds were of an object not replaced since. Under a load of overwrites, what a returning node copies grows with the writes it missed, not with the live data |
| **Difficulty** | S, with M20. A rebuild of a stripe whose owner is retired and past its grace is dropped from the record instead of copied |
| **Depends on** | M20's grace and retirement |
| **Blocks** | nothing |
| **Tradeoff** | A reader that began before the replace, inside the grace, reads a stripe one copy short until it finishes |
| **Benchmark** | `shoaladm bench` `rw50` `--events kill`, rebuilds counted in `pools` beside the objects live |

Filed from [F88](../features/recovery-and-moves.md)'s lab figures.

### O114. A scrub pass commits a step for every placement group, empty ones included

| | |
| --- | --- |
| **Rank** | **low**: a pass is daily or weekly, and its steps are small commits on a reserved tablet |
| **Impact** | Measured in the fixture: a deep pass over a pool's 4,096 placement groups on three nodes took about seventy seconds with two objects stored, most of it a `ScrubStep` committed and three holders listed for groups that hold nothing ([F89](../features/scrub-and-repair.md#in-the-fixture)). On the lab, under `rw50` at 1 MiB, a pass that read about a gigabyte a host committed its 4,096 steps in 40 to 43 seconds, about a hundred a second beside the arm's own writes, and the put's p50 rose from 68 ms to 110 through it ([F89](../features/scrub-and-repair.md#the-foreground-through-a-deep-scrub)). A pool of one placement group a tablet commits 4,096 steps a pass a kind |
| **Difficulty** | S. A step every several placement groups, or after one that found anything, with the cursor naming the last group committed; a holder's listing of a group could also say it holds none of the group's chunks without a page each |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A new leader goes back to the last step committed, redoing the groups after it: resumption is coarser by as many groups as a step covers |
| **Benchmark** | `shoaladm bench` `--events deep_scrub` on an object arm, its done mark against its request; `flipped_bit_is_found_by_a_read_and_by_a_deep_scrub`'s pass time in the fixture |

Filed from F89's fixture runs, and measured by its lab figures.

### O115. An erasure coded position is rebuilt whole for one missed unit

| | |
| --- | --- |
| **Rank** | **medium**: a write a node down missed costs its rebuild `k` whole chunks read and one written, where a replicated position's costs the units it missed |
| **Impact** | By construction: at 4+2 with 1 MiB chunks, a 4 KiB write missed by one position is rebuilt by reading 4 MiB and writing 1 MiB; a replicated position reads and writes 4 KiB ([F88](../features/recovery-and-moves.md)'s ranged record) |
| **Difficulty** | L: X1's model gives units only to a replicated chunk, so an erasure coded position's ranged entry has to be modelled first - the label a position was last current at, now one a row, has to be one a position, and a range rebuilt by decode stands on the sources' labels as well as the target's |
| **Depends on** | X1's model extended to it |
| **Blocks** | nothing |
| **Tradeoff** | A stripe row a label longer by `k + m - 1` labels, and a missed record that knows each position's base |
| **Benchmark** | `shoaladm bench` `--events kill` on an erasure coded pool, the background bytes a rebuild moved against the bytes the writes it missed changed |

Filed from [F90](../features/erasure-coded-pools.md#limitations), which rebuilds an erasure coded
position whole, as the model has it.


### O116. An erasure coded stripe's first data chunk favours the heaviest device

| | |
| --- | --- |
| **Rank** | **medium**: every read of an object shorter than a chunk is served by one device, and the placement rule picks a heavy device for it more often than its weight's share |
| **Impact** | Measured on [F90](../features/erasure-coded-pools.md#on-the-lab)'s lab, 64 objects of 1 MiB: at 2+2 and 3+2 by device, every read of the first run without an event came off europa's two devices (12.2 and 11.2 GiB) and titan's and hyperion's four read nothing; at 2+1 by host europa served 94 to 97% of the bytes read, and at 4+2, which places on all six devices, 59 to 66% |
| **Difficulty** | S to M: a stripe's positions are the rule's answer in score order, lowest first; drawing the set by weight and then the order by an unweighted draw of the group keeps the set and evens the order. It changes where an existing erasure coded pool's chunks are, so it waits for a pool map generation that moves them, or a pool made after it |
| **Depends on** | Nothing; the move of an existing pool's groups is F88's |
| **Blocks** | nothing |
| **Tradeoff** | None by weight: the devices chosen are the same, only which position each holds changes. A replicated pool's copies are alike, and it is unaffected |
| **Benchmark** | `shoaladm bench` `get100` at 1 MiB on a 2+2 or 4+2 pool by device, each host's device reads from the capture, before and after |

Filed from [F90](../features/erasure-coded-pools.md#limitations). `View::rule_indices`
sorts the chosen domains by their best slice's score, and a weighted rendezvous score is lower for a
heavier device, so position zero goes to the heaviest domain in the set more often than its share.
For a replicated pool the order is nothing; for a code it is which device holds data chunk zero,
the only chunk an object shorter than a chunk has. On the lab europa's Optane, the largest device,
won it.


### O117. An archive restore reads each archive two or three times, and copies each object on every try

| | |
| --- | --- |
| **Rank** | **medium**: a restore is rare, but what it reads grows with how far a resume has come, and part of its work is on shard zero's loop |
| **Impact** | Asymptotic. `ArchiveReader::open` verifies every record whole and checksums each object twice (`objects/archive.rs`, 580 and 588), `skip` decodes and checksums every record already put, and `next` reads the rest, so a resume of a 50 GiB archive past 40 GiB of puts reads 100 GiB. `put_again` (`shard/objects/archive.rs`, 232) computes again the CRC its record carried, and each try of a striped object copies it whole into owned 1 MiB pieces (249), up to `PUT_TRIES`, 32, one after another. `next`'s checksum, `put_again`'s and the copy run on shard zero's loop, about a second a 10 GiB object, and `read_manifest` is a synchronous `std::fs::read` on it (`shard/restore.rs`, 1026) |
| **Difficulty** | M: `skip` reads an entry and a length and seeks past the bytes, which `verify` proved; the record's CRC rides `ArchivedObject`; an object is one `Bytes` its pieces are slices of, which needs the stream channel to carry `Bytes`; the checksum moves into the blocking closure |
| **Depends on** | nothing; [item 264](known-issues.md#264-a-corrupt-length-in-an-archive-record-kills-shard-zeros-blocking-thread-and-its-restore-hangs)'s bound on a record's length is in the same function, [resolved](resolved/archive-record-length-bound.md), and its open half, an object held whole outside the assembly budget, is this entry's pieces |
| **Blocks** | nothing |
| **Tradeoff** | None for a valid archive: `verify` still reads every byte once |
| **Benchmark** | None exists. A restore of a bucket's archive in the fixture (`objects_survive_a_backup`), timed whole and from a resume, with shard zero's loop's longest stall through it |

Filed from a code review of [F93](../features/operations-and-the-real-cluster.md), read again
against the source before it was filed. The work on shard zero's loop makes F93's page wrong where
it says nothing of an archive runs on a shard's loop; the page says so beside the claim.

### O118. A striped get pays two strong reads, its entry's and its stripes' rows'

| | |
| --- | --- |
| **Rank** | ~~**wanted**~~ **decided, no default change** (2026-10-21): every get and stat a client sends without a level is a strong read, and a get past the inline threshold is two, one after the other. [F100](../features/lease-reads.md#performance)'s lease reads take each one's round away, small reads 1.9 to 4.1 times as fast on the lab's SSDs, and the user kept the round as the default: lease reads are a deployment's choice, since they rest on its clocks |
| **Impact** | Measured as a gap, not attributed. On the lab's SSD leg at one in flight, three copies, Shoal got 547 to 597 objects of 64 KiB a second (p99 2.76 to 2.98 ms) where Ceph's RGW got 1,193 to 1,222 (1.21 to 1.32 ms), and 2,007 to 2,159 of 4 KiB (one strong read, the object inline) where Ceph got 2,325 to 2,412 ([Shoal beside the others](../object-storage/store-comparison.md#where-shoal-is-better-and-where-worse)). An object read takes its entry at the operation's level, `Quorum` unless it names one (`shard/objects/mod.rs`, 105; `read.rs`, 81), then every stripe's row at `Quorum` whatever the operation asked (`read.rs`, 191; `mod.rs`, 696), each through openraft's `ReadPolicy::ReadIndex` (`shard/reads.rs`, 959): a round to a quorum of the group before it answers, [O49](#o49-one-barrier-per-group-per-bundle-rather-than-per-read)'s 590 µs at smoke scale. The rest of the 64 KiB gap is the chunk read, direct I/O every time, against an OSD answering from BlueStore's cache. Measured by [F95](../features/bench-object-read-levels.md) on the SSD leg, three copies (2026-10-20): at `One` a 64 KiB get at one in flight ran 1,591 a second against 593 at `Quorum`, and a 4 KiB get 13,334 against 2,094, every difference disjoint. A get at `One` goes to its client's own node, so at one in flight every one was answered on the driver's host and never crossed the link. Across the link a 4 KiB get at `One` took about 0.27 ms, on the driver's host 0.075, and at `Quorum` 0.48: the round, and what waits on it, is about 0.3 ms of a small read. At 64 KiB `One` takes the entry's round alone, since a get reads its stripes' rows at `Quorum` whatever it asked ([One beside Quorum](../object-storage/store-optimizations/strong-reads.md#one-beside-quorum)). **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): every read still strong, 4 KiB gets and stats across hosts lead Ceph at sixteen in flight by at least 10% to 60%, and 64 KiB gets at one in flight are behind Ceph by at least 13% to 35%: with three copies on SSDs 809 to 855 a second against Ceph's 1,193 to 1,222 |
| **Difficulty** | M for a stripe row read under its entry's barrier where both groups are led on one node; L for a lease (`ReadPolicy::LeaseRead`, which openraft 0.10 has), since every strong read of every table would then rest on it |
| **Depends on** | a benchmark: `shoaladm bench` `get100` at 64 KiB at one in flight on three nodes, with the barriers counted, before and after; ~~since [F95](../features/bench-object-read-levels.md) the same arm at `--read-level one` beside the default says how much of the gap the rounds are~~ the same arm at `--read-level one` beside the default was measured with F95 (2026-10-20); ~~a choice among one round, a lease and `One` by the caller, which those figures inform~~ the choice made with them (2026-10-20): the small reads' tail placed first, by [F99](../features/strong-read-rounds.md); [O125](#o125-every-strong-read-sends-a-round-of-its-own-however-many-of-its-groups-are-in-flight) built if the round's queue is its cause; a lease decided on O125's figures. F99 placed the tail on busy shards, not on a group's queue of rounds, so O125 was not built, and the user chose a lease measured first (2026-10-21): [F100](../features/lease-reads.md), lease reads as a setting, off by default, measured beside the round; then the default. Measured on the SSD leg (2026-10-21): with lease reads on, 4 KiB gets ran 1.9 to 3.1 times as fast and stats 2.3 to 4.1 times, their p99 at sixteen in flight 0.69 to 0.89 ms where it was 7.46 ([F100's figures](../features/lease-reads.md#performance)) |
| **Blocks** | nothing |
| **Tradeoff** | `Major` for a lease: it holds only while clocks drift less than its margin, which nothing on a node measures. A stripe row read at `One` after a strong entry is linearizable only if every commit that changes a stripe's row is ordered behind the entry the read saw, which nobody has established; a holder found ahead of its row already sends a read back to the rows (`read.rs`, 205-212), and whether that is enough is the argument this entry would need |
| **Benchmark** | None isolates it. The store comparison's `get100/s64k/c1` is the figure it would move |

Filed from the [store comparison](../object-storage/store-comparison.md)'s SSD leg, read against the
source at the commit the leg ran.

### O119. A get from a pool of copies reads its coordinator's own copy, so each disk serves the gets its node leads

| | |
| --- | --- |
| **Rank** | ~~**wanted**: on a pool of copies, the share of a pool's reads that each disk serves is its node's share of the bucket's leaders, whatever the disk and whatever its queue~~ **built** by [F97](../features/disk-reads-by-queue.md) on disks: a read goes to the current holder with the fewest reads queued, a local copy on a tie; ~~its before and after on the lab is the comparison's gets on disks~~ measured on the lab's disks with F96 in (2026-10-21): **slower** at sixteen in flight, by 28% at 64 KiB and 11% at 1 MiB, since the reads it moved filled europa's 1 GbE link, which a choice by queue does not see ([F97's figures](../features/disk-reads-by-queue.md#performance)); ~~whether it stays is the user's choice~~ the user chose a margin, measured (2026-10-21): [F101](../features/disk-read-margin.md) reads the local copy first unless a node sets `disk_read_margin`, and then leaves it only for a queue shorter by more than the margin. On the disk leg a margin of four moved one or two reads in a hundred and lost nothing, and two captures a side could not tell it from each deployment's draw of leaders ([F101's figures](../features/disk-read-margin.md#performance)). With eight captures a side it changed no rate and shortened the tail of 1 MiB reads at sixteen in flight, and the user made it the default (2026-10-21) |
| **Impact** | On the lab's HDD leg, three copies, at sixteen in flight: 64 KiB gets kept europa's disk 95% busy and titan's and hyperion's 53 to 54%, at 586 to 595 a second; the same arm at 2+1, where an object this short lies in a data chunk placement put on some host, kept all three 72 to 92% busy at 1,395 to 1,408 a second. At 1 MiB europa's disk read 65 to 74 MiB/s at 95 to 96% busy while the others read 38 to 49 MiB/s at 46 to 60% ([Shoal beside the others, on disks](../object-storage/store-comparison.md#on-disks)). A get is sent to the leader of its path row's group unless it reads at `One` (`shoal-client/src/client/objects.rs`, 666-671), and that coordinator tries the current positions with its own first (`read.rs`, 371-373), so with three copies over three nodes every get is read from the coordinator's own disk. A fresh deployment's node ids draw again which groups each node leads, which is the drift between two of its captures. **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): with F107's cache answering the working set, Shoal's disks were all but idle in the 64 KiB and 1 MiB gets at sixteen in flight, which lead Ceph and SeaweedFS with three copies by at least 37% and 28% at 64 KiB. A working set larger than the cache, read off disks, was not run, and there this stands |
| **Difficulty** | S to choose among the current holders by turn rather than by locality; M to choose by load, since a coordinator knows the queues of its own slices and no report carries a remote one's |
| **Depends on** | a benchmark: `get100` at 64 KiB and 1 MiB, sixteen in flight, on a three-copy pool of disks across three nodes, each disk's busy share read beside it, before and after |
| **Blocks** | nothing |
| **Tradeoff** | A remote read crosses a link a local one does not. On the SSD leg the local read is what put Shoal ahead at large gets over 1 GbE, so a choice that ignores locality would lose there what it wins on disks; the choice wants the local copy while its slice keeps up and another holder once its queue costs more than the link |
| **Benchmark** | None isolates it. The store comparison's `get100/s64k/c16` on the HDD leg with three copies is the figure it would move |

Filed from the [store comparison](../object-storage/store-comparison.md)'s HDD leg, read against the
source at the commit the leg ran.

### O120. A pool's inline threshold was set by the row path alone, and a 64 KiB object pays a whole chunk

| | |
| --- | --- |
| **Rank** | ~~**wanted**~~ **decided, no default change** (2026-10-21): the cheapest change the store comparison points to, a default rather than code, for objects between 16 KiB and the size at which a row stops paying. Measured on the SSD leg since 2026-10-20, where it is a trade rather than a gain alone, and on the disk leg since 2026-10-21, where it moves small objects off the disks onto the nodes' SSDs; ~~the default is the user's choice with both legs' figures~~ the user kept the default at 16 KiB, and `inline: 64KiB` is a pool's own choice, documented with these figures ([configuration](../getting-started/configuration.md#pools-and-buckets)) |
| **Impact** | An object at or under its pool's inline threshold is a row committed through its tablet group; past it, a stripe on a whole chunk ([O107](#o107-a-stripe-shorter-than-its-chunk-costs-its-device-the-whole-chunk)). In the store comparison Shoal's 4 KiB puts, rows, were within Ceph on SSDs and ahead of every store on disks, while its 64 KiB puts, stripes, were behind every store on every leg, by at least 2.2 to 15.7 times beside Ceph and SeaweedFS on disks ([on disks](../object-storage/store-comparison.md#on-disks)). On titan's 970 EVO, one node and eight in flight, M13's rows put 726 objects of 64 KiB a second where F86's stripes put 48 to 58 (O107). The default of 16 KiB is where X10's row path bent ([S18](../object-storage/contract.md), T3: an even mixture of inline puts and gets kept 0.58 to 0.71 of its 1 KiB rate at 16 KiB and 0.32 to 0.55 at 32 KiB), measured before a stripe's cost on a device was ([F86](../features/replicated-pools.md#on-the-lab)). Measured on the lab's SSD leg with three copies (2026-10-20, [On the SSDs, three copies](../object-storage/store-optimizations/inline-threshold.md#on-the-ssds-three-copies)). At `inline: 64KiB` Shoal put 683 objects of 64 KiB a second at sixteen in flight, against 257 at the default, and 131 against 41.9 at one, every run apart. Its gets of 64 KiB ran 1.24 to 2.16 times as fast, and the 4 KiB arms were no worse. The costs: each node's peak memory rose about 1.5 GiB over a 35 second run of puts at sixteen in flight, every object put resident on every node; the device bytes a byte put rose from 4.8 to 5.1 to 7.0 to 7.3, while the flushes a put fell from 2.75 to 1.02; and in the mixture at sixteen in flight the gets' p99 doubled, from 10.4 to 22.9 ms, at 2.58 times the rate. On the disk leg (2026-10-21, [On the disks, three copies](../object-storage/store-optimizations/inline-threshold.md#on-the-disks-three-copies)) the 64 KiB puts ran 10.4 and 11.0 times as fast at one and sixteen in flight, 132 and 681 a second against 12.7 and 62.0. Each object became a row on its nodes' SSDs, where the lab keeps every node's logs, rather than a stripe on three disks, which wrote nothing in those arms. Memory and device bytes rose as on the SSDs. **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): at the default 16 KiB, after F96, 64 KiB puts are behind every store but RustFS on SSDs, by at least 22% to 3.0 times, and behind Ceph and SeaweedFS on disks by at least 33% to 9.9 times |
| **Difficulty** | S for a pool's default (`inline` is a pool's setting already); M to choose it from the pool's media, since a rotational pool's stripe costs a seek and a 4 MiB chunk where its rows are on the SSD |
| **Depends on** | ~~a benchmark: the comparison's `put100`, `get100` and `rw50` at 64 KiB, Shoal at `inline: 16KiB` and at `inline: 64KiB`, on the SSD and HDD legs, with the 4 KiB arms and each node's peak memory beside them~~ that benchmark, run on the SSD leg (`o120-ssd-rep3`) and the disk leg (`o120-hdd-rep3`); ~~the disk leg's is the first run of the disk chain.~~ ~~Then the user's choice of a default~~ The user kept 16 KiB (2026-10-21) |
| **Blocks** | nothing |
| **Tradeoff** | Every inline byte replicates through its group's WAL and is held in its tablet's partitions, so larger rows slow the row path for every object and table on the shard (X10's knee). An inline object is kept at the group's replication factor whatever its pool's redundancy, so at 2+1 a 64 KiB inline object costs three copies, not one and a half |
| **Benchmark** | ~~None yet.~~ `stores-lab.sh ab`, one build with its pool at `inline: 16KiB` and at `inline: 64KiB`, the comparison's arms at 4 and 64 KiB (`o120-ssd-rep3`, `o120-hdd-rep3`). The store comparison's `put100/s64k` is the figure it would move ([Shoal beside the others: optimizations](../object-storage/store-optimizations/inline-threshold.md)) |

Filed from the [store comparison](../object-storage/store-comparison.md).

### O121. Every get reads its bytes off the device, however often the object is read

| | |
| --- | --- |
| **Rank** | ~~**wanted**~~ **built** as [F102](../features/read-unit-cache.md), a setting ~~off unless named~~ an eighth of node memory unless named since [F107](../features/cache-default-share.md), for objects read again soon: every other store in the comparison served most of its repeated gets from memory. Measured on 2026-10-22: with 2 GiB a node, gets at one in flight ran 1.25 to 3.1 times as fast on every leg, the devices reading 0.00 to 0.05 bytes a byte served where they read 1.00 to 1.07; at sixteen in flight across hosts the bench driver's 1 GbE link held both sides back ([F102's figures](../features/read-unit-cache.md#performance)). Whether a node keeps one by default is the user's choice, with these figures |
| **Impact** | Measured as a gap. On the SSD leg at 64 KiB the other stores read 2 to 16% of the bytes they served off their devices and Shoal read 107 to 184%, and at one in flight Shoal's gets of 64 KiB and up were behind every store by at least 0.9% to 49%. On disks its 64 KiB gets at one in flight ran at 130 a second with a p99 of 27 to 45 ms, where the others read at most 3 MiB/s off any disk and answered at 1.3 to 2.1 ms ([on disks](../object-storage/store-comparison.md#on-disks)). A slice reads a chunk's range with direct I/O for every request (`server/objects/store/`), by design: the page cache was rejected because object bytes held there are held twice and counted by nobody ([S6](../object-storage/device-store.md#alternatives-rejected)). **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): with the default eighth, on SSDs Shoal's devices read 4 to 31% of what it served of 64 KiB, where they read 107 to 184%, and its 64 KiB gets at one in flight ran 1.33 to 1.47 times as fast there and 4.4 to 5.5 times on disks, still behind every store by at least 8.5% to 35% |
| **Difficulty** | M: a cache of chunk units by chunk and label, ~~drawn from the object budget and counted in it~~ a budget of its own, the user's choice (F102), on the executor that owns the slice; a read takes from it only bytes at the label its row names, as it takes from a holder. [A cache of chunks a disk read](todos.md#a-cache-of-chunks-a-disk-read) is the narrower form already filed |
| **Depends on** | a benchmark: the comparison's `get100` at 64 KiB and 1 MiB, one in flight and sixteen, on the SSD and HDD legs, device bytes read a byte served beside each |
| **Blocks** | nothing |
| **Tradeoff** | Memory ~~taken from the object budget~~ of its own, `resources.object_cache`, carved out of `node_memory` beside the object budget, and a cache that ~~only helps a working set that fits in it~~ helps the reads it holds, in proportion (F102 on the lab's disks: 256 MiB a node, about half of what europa read, ran 1 MiB gets at one in flight 1.79 times as fast where 2 GiB ran them 3.11; 4 MiB a node, holding one 1 MiB read in a hundred on europa's loopback, ran those gets within the range of none, 2% slower at the median): the comparison's 1,024 objects of each size fit every host's memory, and a working set larger than memory costs every store a device read. A write in place, a rebuild and a reclamation must each drop what they change |
| **Benchmark** | ~~None isolates it. The store comparison's `get100/s64k/c1` is the figure it would move~~ F102's before and after: the comparison's `get100` at 64 KiB and 1 MiB on each leg, with no cache beside one, `stores-lab.sh ab` with `AB_<side>_CACHE` (`f102-*` under `shoal-spike/results/stores-ab/`), and device bytes read a byte served beside each ([Shoal beside the others: optimizations](../object-storage/store-optimizations/read-cache.md)) |

Filed from the [store comparison](../object-storage/store-comparison.md).

### O122. A small read's p99 across hosts is six times its mean, and nobody knows why

| | |
| --- | --- |
| **Rank** | ~~**to diagnose**~~ **placed, the change to choose**: ~~the cause is not known, so neither is the change~~ the tail is the strong read's, since it goes at `One` ([F95](../features/bench-object-read-levels.md)); ~~which part of the round is not known, so neither is the change~~ since [F99](../features/strong-read-rounds.md) it is placed on the round's work on busy shards of the Zen1 hosts, and the change is the user's choice. The user chose a lease, measured first: with [F100](../features/lease-reads.md#performance)'s lease reads on (2026-10-21), the p99 of 4 KiB gets and stats at sixteen in flight was 0.89 and 0.69 ms, where it was 7.46 |
| **Impact** | On the SSD leg at sixteen in flight Shoal's 4 KiB gets and stats had a p99 of 5.8 to 7.5 ms against a mean of about 1.1 ms, where Ceph's p99 was 1.8 to 3.3 ms; on disks 6.3 to 7.9 ms. On europa's loopback leg, three copies, the same arms had a p99 of 0.79 to 0.86 ms against a mean of 0.41 to 0.43 ms, below Ceph's 0.88 to 1.04 ([the comparison](../object-storage/store-comparison.md#where-shoal-is-better-and-where-worse)). Every one of these reads is a strong read, a ReadIndex round from the leader to a quorum ([O118](#o118-a-striped-get-pays-two-strong-reads-its-entrys-and-its-stripes-rows)); the tail comes with the link between hosts. At `One` (F95, 2026-10-20) the tail goes: the p99 at sixteen in flight was 0.60 ms for gets and 0.43 for stats, against 6.62 and 6.63 at `Quorum`, though ten of the sixteen streams read across the link at `One`. At `Quorum` it begins between four and eight in flight, and at sixteen a tenth of the reads take more than 3 ms while the median is 0.54 ([At One and by depth](../object-storage/store-optimizations/small-read-tail.md#at-one-and-by-depth)). Placed with [F99](../features/strong-read-rounds.md)'s counts (2026-10-20, [A round by its parts](../object-storage/store-optimizations/small-read-tail.md#a-round-by-its-parts)). At sixteen in flight the barriers hyperion waited for had a p99 of 5.89 ms, titan's 2.13 and europa's 0.51, though europa waited for more than half. Europa answered appends within 0.04 ms at the p99, yet hyperion's barriers took longer than its appends, and a tenth of the appends hyperion answered as a follower waited more than 1.05 ms. Every strong read sent a round of its own, two appends. **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): every read still strong and no lease, the p99 was 2.2 to 3.6 ms on the SSD and disk legs against a mean near 0.7 ms, and 0.52 to 0.65 ms on loopback; what halved it was not separated |
| **Difficulty** | ~~Unknown until the cause is found~~ That of the change chosen ([O118](#o118-a-striped-get-pays-two-strong-reads-its-entrys-and-its-stripes-rows)) |
| **Depends on** | ~~the driver naming a read level ([F94](../features/bench-object-endpoints.md#limitations))~~ the driver names one since [F95](../features/bench-object-read-levels.md), so the same arm ~~can be run~~ was run at `One`, which takes no round, and the tail went; then a trace of a slow read's barrier, or each peer lane's socket queues sampled while the arm runs. [O125](#o125-every-strong-read-sends-a-round-of-its-own-however-many-of-its-groups-are-in-flight), a round for every strong read, ~~is the candidate openraft's source suggests~~ was the candidate openraft's source suggests; F99's counts placed the tail instead (2026-10-20), and the change is the user's choice |
| **Blocks** | nothing |
| **Tradeoff** | None known |
| **Benchmark** | The store comparison's `get100/s4k/c16` and `stat100/s4k/c16` on the SSD leg, p99 at `Quorum` and at `One` ([Shoal beside the others: optimizations](../object-storage/store-optimizations/small-read-tail.md)) |

Filed from the [store comparison](../object-storage/store-comparison.md).

### O123. A whole chunk staged into a fresh file pays its own sync and its pool directory's beside its record's

| | |
| --- | --- |
| **Rank** | **wanted**: every whole stage on a device that flushes its cache pays it, a write's whole chunk and every erasure coded write's |
| **Impact** | Measured by [F96](../features/chunk-file-classes.md#the-stores-own-figures)'s retake of the store: 1 MiB whole chunks of a 1 MiB pool, staged and applied one at a time under the shared flush, ran at 67 to 68 MiB/s on titan's 970 EVO against 75 to 76 at the commit before F96, every round apart, and 4% faster on europa's Optane, where a sync costs no flush. Since F96 a staged whole chunk's fresh file is made durable by its own `fdatasync`, renamed into the pool and the pool's directory synced, then named by its record and that synced; before it a file of the pool was overwritten and made durable by the record's sync alone, since the journal is on the chunk's device. On the 970 EVO each sync is a cache flush. A put's chunk is placed without a record, and X15 measured that path faster with fresh files at every size |
| **Difficulty** | S to M. The adopt's rename and its directory sync could go: a record could name the file under its temporary name, which a start then keeps rather than removes, though the file's directory entry still has to be durable before the record is. Or the directory syncs of stages in flight together could be one, as the shared flush is one flush for every apply completed before it |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A record that names a temporary file makes the start's rule about temporary files one with an exception, which the dm-log-writes test would have to hold too |
| **Benchmark** | `shoal-spike store --only whole,short` on the 970 EVO and the Optane; and writes in place on an erasure coded pool, every one of which is staged, which the store comparison's arms do not run: its puts, erasure coded ones too, are placed |

Filed from [F96](../features/chunk-file-classes.md), whose retake of the store measured it.

### O124. A 64 KiB put keeps its 970 EVO busy at a tenth of its bytes

| | |
| --- | --- |
| **Rank** | **wanted**: what is left of the largest gap the store comparison found, 64 KiB puts behind Ceph and SeaweedFS with three copies and behind Ceph and MinIO at 2+1, once F96 took away their bytes |
| **Impact** | Measured by [F96](../features/chunk-file-classes.md#on-the-lab)'s before and after on the lab's SSD leg, with three copies and sixteen in flight. Shoal put 263 objects of 64 KiB a second. Titan's and hyperion's 970 EVOs were 94% busy writing 24 MiB/s, and took 7.4 device write requests a put. Before F96 they were 95% busy writing 287 MiB/s. In the comparison's capture Ceph put 529 a second, its 970 EVOs 90% busy writing 39 MiB/s, at 4.2 writes a put ([the comparison](../object-storage/store-comparison.md)). Beside that capture, which ran on another day, Shoal is still behind Ceph by at least 31% and SeaweedFS by at least 43%. The writes were not counted by their source; the source says where they can come from (read 2026-10-20). **A holder places a put's chunk with four syncs of its own** (`Slice::apply_whole`, and the whole write's finish, `store/slice.rs`): the fresh file's `fdatasync`; the placement group's directory, after the object's directory is made in it; the object's directory, after the rename; and the pool's, which the file left. Each directory is opened afresh, and none of the four is shared with another chunk in flight. Before F96 the same three directory syncs followed the shared flush. **A put commits its object's row twice**, at registration and to make it current, and its stripe's row as well only when a holder was missed. Every member of the row's group syncs each entry in its shard's WAL batch, with a commit marker after it, and appends that arrive during a sync share the next. Each sync is a cache flush on the 970 EVO. Shoal's 4 KiB puts, rows alone, took 1.35 writes a put at 1,225 a second on the same devices. At 2+1 the same day Shoal put 301 a second, its 970 EVOs 93 to 94% busy writing 19 MiB/s at 6.0 to 6.1 writes a put, though each holds a chunk of only two puts in three. **The count of writes does not order the stores.** In the comparison's captures SeaweedFS's 970 EVOs took 1.1 to 1.2 writes a put at 510 puts a second, 94 to 95% busy, with three copies; at 2+1 RustFS's took 3.2 at 321 a second, 91% busy, and Ceph's 4.1 to 4.3 at 645. What each write costs the device, a cache flush or not, is what the LVs' counters cannot show. **On the disks a 64 KiB put is bound by its writes too** (2026-10-21, F96's before and after with three copies). Each disk made 143 to 148 writes a second before F96 and after it, their write caches off. A 64 KiB put took 2.6 to 2.7 of them at 55.5 puts a second, down from 8.1, and titan's and hyperion's disks were 87 to 91% busy writing 4.1 MiB/s. **Measured again in the comparison** (2026-10-25 and 26, [Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)): Shoal put 261 to 272 objects of 64 KiB a second, titan's and hyperion's 970 EVOs 93% busy writing 24 MiB/s, still behind Ceph by at least 31% and SeaweedFS by at least 43%; on disks the same arm kept the disks 67 to 93% busy writing 3.3 to 4.6 MiB/s |
| **Difficulty** | Not known until the writes are counted by source: the flushes a put on the NVMe device under the LV (the LV's own counters report none), and the WAL's syncs apart from the chunk's. If the chunk's syncs are most of them, S to M: XFS and ext4 commit metadata through one journal in order, which the shared flush already relies on, so one directory sync after the object's directory is made and the file renamed makes both durable; and the directory syncs of chunks placed together could be one, as [O123](#o123-a-whole-chunk-staged-into-a-fresh-file-pays-its-own-sync-and-its-pool-directorys-beside-its-records) proposes for stages. The file's own sync stays before its rename |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A directory sync left to the journal's order holds on XFS and ext4, the filesystems a device may be, and not on a filesystem that orders nothing; the dm-log-writes test would have to replay it |
| **Benchmark** | The store comparison's `put100/s64k/c16` with three copies on the SSD leg: puts a second, and each 970 EVO's writes and flushes a put and its busy share, beside Ceph's |

Filed from [F96](../features/chunk-file-classes.md)'s before and after on the lab.

### O125. Every strong read sends a round of its own, however many of its group's are in flight

| | |
| --- | --- |
| **Rank** | ~~**a candidate** for [O122](#o122-a-small-reads-p99-across-hosts-is-six-times-its-mean-and-nobody-knows-why)'s tail: read in openraft's source, and not yet shown to be its cause~~ **not taken**: not O122's cause on the lab ([F99](../features/strong-read-rounds.md), 2026-10-20). Every strong read does send a round of its own, but the comparison's reads spread over a table's 90 groups, so a read seldom finds its group's round out. Kept for a workload whose reads crowd few groups |
| **Impact** | Not measured. A `Quorum` read's barrier on its group's leader is openraft's `ReadPolicy::ReadIndex` (`shard/reads.rs`, `read_barrier`), and openraft 0.10.0-alpha.34 answers each one with a round of its own (`handle_ensure_linearizable_read`, `core/raft_core.rs`): an empty append to every other voter, a task for each, and one more task to wait for a quorum of their answers. Each follower's core takes each append in turn. So sixteen strong reads of a group in flight are sixteen rounds, where one round sent after they had all arrived would confirm every one of them. [F95](../features/bench-object-read-levels.md)'s figures fit this without showing it. At `Quorum` on the SSD leg the rate rose 21% from eight reads in flight to sixteen, against 55% from four to eight, while a tenth of the reads took more than 3 ms. At `One`, which sends no round, there was no tail, and on loopback, where a round costs little, there is none at `Quorum` either ([At One and by depth](../object-storage/store-optimizations/small-read-tail.md#at-one-and-by-depth)) |
| **Difficulty** | M: one round in flight a group, and every read that arrives while it is out waits for the next, which answers them all. It could be built in Shoal's barrier or in openraft, whose source plans the same ("do not spawn, manage read requests with a queue by RaftCore") |
| **Depends on** | ~~O122's trace of a slow read~~ ~~[F99](../features/strong-read-rounds.md)'s counts of a round's parts, to show reads waiting on rounds~~ F99's counts, taken on 2026-10-20: they show reads waiting on busy shards, not on one group's rounds ([A round by its parts](../object-storage/store-optimizations/small-read-tail.md#a-round-by-its-parts)); then a benchmark, before and after |
| **Blocks** | nothing |
| **Tradeoff** | A read may share only a round sent after it arrived, or it is not linearizable. A read that arrives just after a round left waits out the rest of that round and the whole of the next, up to two rounds where it paid one. At one in flight nothing changes |
| **Benchmark** | The store comparison's `get100/s4k/c16` and `stat100/s4k/c16` on the SSD leg at `Quorum`: rate and p99 |

Filed from F95's figures for O122, against openraft 0.10.0-alpha.34's source as read on 2026-10-20.

### O126. A holder syncs two directories for every chunk it reclaims

| | |
| --- | --- |
| **Rank** | **wanted** where small striped objects are deleted or replaced often. Found by [O120](#o120-a-pools-inline-threshold-was-set-by-the-row-path-alone-and-a-64-kib-object-pays-a-whole-chunk)'s before and after, where it slowed the reads that ran beside it |
| **Impact** | Measured on the lab's SSD leg with three copies (2026-10-20, [Deleting them](../object-storage/store-optimizations/inline-threshold.md#deleting-them)). The bench deleted about 9,000 objects of 64 KiB, each a stripe. Over the next 37 to 47 seconds titan's and hyperion's NVMe each made 1.9 to 2.1 flushes and wrote 45 to 50 KB for each object; putting them had taken 2.75 flushes a put. A run of 4 KiB gets at one in flight beside the reclamation had a p99 of 2.83 ms, against 0.81 beside nothing, and the devices wrote 25 MB/s across the hosts during it. Objects held inline cost nothing like it: deleting 24,000 to 26,000 rows of 64 KiB made 0.6 flushes an object while the deletes ran, and almost none after. The flushes were not counted by their source; the source says where two can come from (read 2026-10-20). **A holder syncs a directory for each step of a chunk's removal** (`Slice::free_file` and `remove_empty`, `store/slice/reclaim.rs`). First the object's directory, once the chunk's file is unlinked from it, or that and its pool's directory when the file is renamed into its pool. Then the group's directory, once the object's emptied directory is removed from it. Each sync is a cache flush on the 970 EVO, and none is shared with another chunk's removal |
| **Difficulty** | S to M, as [O124](#o124-a-64-kib-put-keeps-its-970-evo-busy-at-a-tenth-of-its-bytes)'s directory syncs are: the syncs of chunks removed together could be one, as [O123](#o123-a-whole-chunk-staged-into-a-fresh-file-pays-its-own-sync-and-its-pool-directorys-beside-its-records) proposes for stages |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A file renamed into its pool is given back only once its new name is durable (`free_file`), so a sync shared by several removals gives each file back later |
| **Benchmark** | None isolates it. In O120's arms it is the cost to a 4 KiB read arm at one in flight run after `put100/s64k/c16`. The same objects put, deleted and waited out with `tmdb-dataset-loader reclaim fill`, `delete` and `wait`, with each NVMe's flushes counted beside them, would isolate it |

Filed from O120's before and after on the lab.

### O127. A holder copies every byte it reads twice before it leaves the store

| | |
| --- | --- |
| **Rank** | ~~**wanted**: about 12% of an object executor's time in 2+1 gets of 1 MiB on one host, and every read pays it.~~ **built** by [F105](../features/store-reads-in-place.md) (2026-10-23): a range is read as one run on every device, verified where the device put it, and answered from those buffers; a local read copies it once to cross to its shard, and what is left is [O129](#o129-a-local-read-still-copies-its-range-once-to-cross-to-its-shard-and-scrubs-and-records-copy-theirs). On europa's loopback its 1 MiB gets ran 1.19 and 1.18 times as fast at 2+1 and 1.31 and 1.07 with three copies, every range apart, their object executors spending 0.78 to 0.85 and 0.40 to 0.47 of the cpu a GiB; its 64 KiB gets, one unit each, were within ([F105's figures](../features/store-reads-in-place.md#on-europas-loopback)). Across hosts on SSDs its 1 MiB gets at one in flight ran 1.15 times as fast, 1.08 between two captures that drew alike how many gets europa's own node answered, and at sixteen in flight they were europa's link's ([its SSD leg](../features/store-reads-in-place.md#on-the-ssd-leg)). Found by [O104](#o104-an-object-lane-copies-a-reads-bytes-twice-and-a-stages-once-more)'s diagnosis |
| **Impact** | Measured on the lab's loop leg (2026-10-22, [where the executor's time goes](../object-storage/store-optimizations/object-lane.md#where-the-executors-time-goes)). `read_exact` copies each piece of a unit out of glommio's DMA buffer into a `Vec`, and `read_chain` copies each unit's covered part into the range's own. At 2+1 and sixteen in flight an executor's copies are 20% of its samples, and these two are about three fifths of them |
| **Difficulty** | S to M. The range's units are read into one buffer the range owns, verified where they lie, and answered as it is |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | The buffer is held until the read is answered, and a cache of read units ([O121](#o121-every-get-reads-its-bytes-off-the-device-however-often-the-object-is-read)) still copies the units it keeps |
| **Benchmark** | `get100` at 1 MiB on the loop leg with three copies and at 2+1, each thread's cpu (`pidstat -t`) and the executor's profile |

A copy of glommio's buffer is how `read_exact` gives every caller an owned `Vec`, and the range's
copy is how `read_chain` lays units from records, memory and the file side by side. Both are the
simplest form, chosen before any read's rate was measured.

### O128. A coordinator copies a read's range twice before it answers, and checks it again

| | |
| --- | --- |
| **Rank** | ~~**wanted** once F105 and F106 are measured~~ ~~**wanted**: the copies a get's bytes still take on a table shard, the largest cost left in a 2+1 get since F105 and F106 were measured (2026-10-23).~~ **built** by [F109](../features/reads-from-stripe-buffers.md) (2026-10-24), ~~to be measured in lab 3b~~ measured in lab 3b (2026-10-25): on loopback the 1 MiB gets ran 1.06 to 1.37 times as fast, their table shards spending 0.67 to 0.94 of the cpu a GiB and `memmove` 2% of the shards' samples where it was 23%. A read's range is the parts its stripes were read in, its frames written from them and its checksum folded from them a step at a time, a hole's by its length. There were three copies in a 2+1 get, not two: `read_parts` laid each data chunk's part into a buffer of its own first. What is left is the checksum's one pass ([O132](#o132-a-coordinator-checksums-every-byte-of-a-reads-range-its-holders-checked-already)) and the client's copies ([O133](#o133-a-client-copies-every-object-answer-out-of-the-buffer-its-frames-filled)). Found by reading the read path while O104 was planned |
| **Impact** | Argued from the source (2026-10-23). A get's coordinating shard appends each stripe's bytes to the range it answers (`read_stripes`), copies the range again into the answer's buffer behind its head (`answer_reply`), and takes the range's CRC-64/NVME over it, where every unit was checked on its holder. That is two copies and a pass of every byte a get moves, on a table shard. Measured on lab 2's loop leg (2026-10-23): after F105 and F106, the shards' copies in user space were 24% of their samples in 2+1 gets of 1 MiB at sixteen in flight, 322 samples a GiB the gets moved, where they were 313 before both and the object executor's own copies fell from 295 to 45 ([where the executor's time goes since](../object-storage/store-optimizations/object-lane.md#where-the-executors-time-goes-since)) |
| **Difficulty** | M. The answer would be written as its head and the stripes' bytes where they arrived, as a vectored frame, and its checksum combined from the units' |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | An answer that holds its stripes' buffers until it is written holds them on the shard |
| **Benchmark** | `get100` at 1 MiB on the loop leg, each coordinating shard's cpu (`pidstat -t`) |

Filed with [F106](../features/lane-copies.md), which took the lane's copies off and left the
coordinator's.

### O129. A local read still copies its range once to cross to its shard, and scrubs and records copy theirs

| | |
| --- | --- |
| **Rank** | ~~**wanted** where local reads' rate matters: the copy every local get pays.~~ **built** by [F110](../features/store-checks-in-place.md) (2026-10-24), ~~to be measured in lab 3b~~ measured in lab 3b (2026-10-25), where it moved nothing: every rate within and the object executors' cpu a GiB 0.97 to 1.08 of F109's, a heap buffer's read costing about what the copy did ([O136](#o136-a-local-read-into-a-heap-buffer-forgoes-the-rings-registered-buffers)). A read whose answer crosses to a shard fills a buffer of the heap's with the fork's new `read_into_at` and hands it over whole, its draw with it; the scrub's, the verification's and the headers' reads check where the device put the bytes, and a record's units are applied from the journal's buffers. A cache's fill still copies the units it keeps ([O130](#o130-a-lanes-buffers-are-fresh-allocations-a-cache-hit-is-copied-to-be-sent-and-answers-go-a-frame-a-call)). Found by reading the store while [F105](../features/store-reads-in-place.md) took two copies off every read |
| **Impact** | Argued from the source (2026-10-23). Since F105 a read off a slice is answered from the buffers the device put it in, but a few paths still copy what they read. A local read's span crosses to its shard as a `Vec`, a step at a time (`Span::into_vec`): once a byte, on the executor. A deep scrub's and a verification's units (`verify`, `verifies`) are copied out of glommio's buffers by `read_exact`, as a chunk's header is. A staged record's units come from the journal as owned buffers (`Journal::read_units`), and a range they overlay is laid out once |
| **Difficulty** | M for a local read: the buffer it reads into would need to be one a shard can hold, which takes a read in the glommio fork that fills a caller's buffer and gives it back. S for the scrub's and the verification's units, which can be checked where they lie as a read's are |
| **Depends on** | a read into a caller's buffer in the glommio fork, for the local read |
| **Blocks** | nothing |
| **Tradeoff** | A buffer handed to a shard holds its draw until the shard drops it, on another thread |
| **Benchmark** | `get100` at 1 MiB on the loop leg with three copies, where every get is local, each executor's cpu (`pidstat -t`) |

Filed from F105, which built [O127](#o127-a-holder-copies-every-byte-it-reads-twice-before-it-leaves-the-store) and left these.

### O130. A lane's buffers are fresh allocations, a cache hit is copied to be sent, and answers go a frame a call

| | |
| --- | --- |
| **Rank** | ~~**wanted**, small, after F106 is measured.~~ **built** by [F111](../features/lane-buffers.md) (2026-10-25), ~~to be measured in lab 3b~~ measured in lab 3b (2026-10-25): at 2+1 the 1 MiB gets at sixteen in flight ran 1.11 times as fast, with three copies the 1 MiB puts 1.02 and 1.04, the object executors' cpu a GiB 0.83 to 0.94 where it moved and `memmove` 4.8% of their samples where it was 12.9%. A served lane writes every answer ready together in one call within 64 answers and 4 MiB; a cache hit is slices of the units it holds; a whole chunk's piece is read straight into the buffer its device writes from; and every other request body is read into the lane's arena. The client relay and the asking link still write a frame a call ([O134](#o134-a-client-relay-and-an-asking-link-write-a-frame-a-call)). Found by reading the lane while F106 was built |
| **Impact** | Argued from the source (2026-10-23). Every frame body a link reads is a fresh allocation, whose pages the kernel zeroes as it maps them, though `read_body` no longer does. A read the cache of read units answers is copied into a buffer of the span's own before it is written ([F102](../features/read-unit-cache.md) keeps copies). A whole chunk's piece arrives in a body and is copied again into the device's aligned buffer to be written. And each answer is a frame and a `sendmsg` of its own: answers ready together are not written in one call |
| **Difficulty** | M |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Buffers kept for reuse hold memory between frames, and answers held to be written together wait for each other |
| **Benchmark** | `get100` and `put100` at 1 MiB on the loop leg at 2+1, each executor's cpu, and its page zeroing in `perf` (`stores-ab-perf.py`) |

Filed with [F106](../features/lane-copies.md).

### O131. A put's tail at one in flight across hosts is twice as long under TLS

| | |
| --- | --- |
| **Rank** | ~~**to diagnose**: the cause is not known, so neither is the change. Mutual TLS is every deployment's default~~ ~~**to build** as F112, BBR on Shoal's object sockets, the user's choice with lab 3a's figures (2026-10-24)~~ ~~**built** by [F112](../features/object-congestion.md) (2026-10-25), to be measured in lab 3b: the object lanes, and a client's connection once it carries an object, run under BBR at both ends, which each node's unit loads and allows~~ **built** by [F113](../features/slow-start-after-idle.md) (2026-10-25), ~~to be measured in lab 3c~~ measured in lab 3c (2026-10-25): shoaladm keeps every connection's window through an idle on every node's host, and the 64 KiB and 1 MiB puts at one in flight ran 1.11 and 1.07 times as fast with p99s of 30.4 and 48.9 ms where they were 62.7 and 80.2, every other arm within 1% of F111's and the retransmissions F111's. Lab 3b measured F112's BBR gaining the puts and slowing the gets across hosts, resending 15 to 29 times the segments where they met at one link, and F113 made it opt-in |
| **Impact** | Measured on the lab's SSD leg at 2+1 (2026-10-23, [F103's figures](../features/plaintext-peer-lanes.md#on-the-ssd-leg)), one build beside itself with plaintext lanes. 64 KiB puts at one in flight had a p99 of 63.8 ms under TLS and 30.5 plaintext, 62.8 to 64.9 in every run against 29.5 to 35.4. 1 MiB puts had 106 and 80.0. Their p50 moved by 1 ms or less and their p90 by 5 to 8 ms, so most of the difference is in the slowest tenth. On europa's loopback the same arms' p99 were within each other's ranges, and at sixteen in flight on the SSD leg too. Lab 2 (2026-10-23, `w2-ssd-ec21`) ran the same build under TLS again, each settle waiting out its arm's reclamation ([Resolved #301](resolved/a-settle-waits-for-reclamation.md)). Its 64 KiB puts' p99 was 63.5 ms [62.5–65.7], and F105's and F106's builds had 63.8 and 62.1, so that half repeated. The 1 MiB half did not: TLS ran those puts at 25.0 to 25.4 a second with a p99 of 79.4 to 85.6 ms, where lab 1's TLS ran 17.6 to 17.9 with 101.6 to 108.8. Lab 1's 1 MiB arm ran beside the reclamation of the 64 KiB puts before it on both sides, writing 2,038 to 2,065 MB a run against lab 2's 1,905 to 1,956, so its 106 against 80.0 was not the lanes' alone. Plaintext has not run since the fix. [Resolved #304](resolved/lone-frame-loss-probe.md)'s first build set a minimum RTO of 5 ms on every connection, and with it this tail halved: a p99 of 32.2 ms at 64 KiB where it was 62.5, and 55.9 at 1 MiB where it was 80.9 (`w2-ssd-ec21-fix`). ~~So the tail is a lone segment's loss probe, on a connection its put's bytes cross.~~ The fix as kept holds the floor on a client's connection only until it carries an object, so a put's connection keeps the kernel's, and this tail stayed: a p99 of 62.6 ms beside 62.8 (2026-10-24, `w2-ssd-ec21-client`). Taking it off would need the window kept across an idle ([todos](todos.md#a-clients-connections-take-a-minimum-rto)). **Diagnosed in lab 3a (2026-10-24, below): it is that window.** With every host's `net.ipv4.tcp_slow_start_after_idle` at 0 and no floor, the same build's 64 KiB puts at one in flight ran 1.12 times as fast with a p99 of 30.3 ms where it was 62.9, and its 1 MiB puts 1.08 times with 50.7 where it was 81.5; no other arm moved |
| **Difficulty** | ~~Unknown until the cause is found~~ Small: a socket's congestion control set on two kinds of connection, and a module shoaladm loads as it loads kTLS's (F112); a host setting shoaladm writes in a file of each unit and takes back (F113) |
| **Depends on** | ~~a trace of a slow put's frames across its lanes, or each peer lane's socket queues sampled while the arm runs, TLS beside plaintext~~ nothing: every bench connection's kernel state was sampled beside lab 3a's captures |
| **Blocks** | nothing |
| **Tradeoff** | ~~None known~~ BBR paces its sends and probes the path's bandwidth on its own schedule, so an object socket beside a full link behaves otherwise than under cubic. Lab 3a ran BBR only with a 5 ms minimum RTO beside it, which alone halved this tail in item 304's first build, so BBR's own effect is first measured by F112's A/B. It was (lab 3b, 2026-10-25): BBR does not slow down for loss, and where many object flows met at one 1 GbE port the gets resent 15 to 29 times as many segments, the lanes of rounds beside them lost segments too, and the 1 MiB gets at sixteen in flight ran 0.94 times as fast with a p99 of 818 ms where it was 444. F113's host setting is host-wide: every connection on a node's host keeps its window through an idle, every program's |
| **Benchmark** | ~~`f103-ssd-ec21`'s~~ `put100/s64k/c1` and `put100/s1m/c1` on the SSD leg at 2+1, ~~TLS beside plaintext (`AB_<side>_PLAIN`),~~ each settle waiting out its arm's reclamation, as `f103-ssd-ec21`'s did not: lab 3a's arms (`w3-ssd-ec21-o131`), F112 beside the build before it (`w3-ssd-ec21-w3b`), and F113 beside F111 (`w3-ssd-ec21-f113`) |

Filed from [F103](../features/plaintext-peer-lanes.md)'s run on the lab. A put at one in flight
crosses several lanes in series, staging its chunks on their holders and replicating its commit,
and between puts each lane is idle. The tail appears only across hosts, and only at one in flight.

**Diagnosed in lab 3a (2026-10-24).** Item 304's build as kept (65cf7eb2) ran on the SSD leg at 2+1,
its puts and gets at 64 KiB and 1 MiB, one and sixteen in flight.
- Each side set every host's TCP for its captures and put it back after them (`AB_<side>_SYSCTL`).
- Every bench connection's kernel state and every host's TCP counters were sampled each second beside
  the runs (`stores-sample.sh`).
- A follow-up took side e alone, beside two more captures of side a. The first follow-up was lost
  to [item 306](resolved/lab-run-restarted-over-its-cluster.md) and taken again.

Operations a second and p99, every run of two captures a side (side a, four):

| Side | Every host's TCP | 64 KiB puts, one in flight | 1 MiB puts, one in flight |
| --- | --- | --- | --- |
| a | as deployed | 40.0–41.2, 62.8–63.5 ms | 25.5–26.5, 80.8–85.3 ms |
| b | `tcp_rto_min_us=5000`, `tcp_slow_start_after_idle=0` | 44.8–45.5, 30.1–35.6 ms | 27.3–28.1, 48.7–49.6 ms |
| c | `tcp_rto_min_us=5000`, congestion control `bbr` | 44.7–45.1, 34.6–34.9 ms | 27.4–27.8, 49.7–50.2 ms |
| e | `tcp_slow_start_after_idle=0` alone | 45.4–45.6, 30.2–31.4 ms | 27.7–28.0, 49.4–51.3 ms |

The puts' p50 moved by 2 ms or less. Gets at both sizes and the arms at sixteen in flight were within
side a's runs on every side (`stores-ab-report.py` over `w3-ssd-ec21-o131e2`: every other arm 0.97
to 1.01).

The samples, read by `stores-ab-sockets.py` and `stores-ab-idle.py`
(`shoal-spike/results/stores-ab/w3-o131-sockets.txt`, `w3-o131-idle.txt`):
- **It is not loss.** No bench connection retransmitted a segment in side a's puts at one in flight.
  The loss probes its hosts counted sent new data.
- **Connections sit idle past their RTO between sends.**
  - The client's connections: about 28 sent in each arm, each idle for seconds between puts.
  - The object lanes: each host's eight lanes of bytes were idle past their RTO in a third to a half
    of their samples, a median of 110 to 190 ms against an RTO of about 200.
- **Each such send restarts its sender's window.** Linux does so while `tcp_slow_start_after_idle` is
  1, halving the window for each RTO idle, down to the initial ten segments.
  - On side a, titan's and hyperion's lanes of bytes had a median window of 10. On side e it was 68
    to 124.
  - The holders' hosts counted 75 to 161 loss probes in a run of 64 KiB puts on side a, and none on
    side e.

So the time is the restarted window's: a put's bytes go out in a window cut back to its start. A 5 ms
floor shortened the tail too (item 304's first build, side c), though it restarts windows more often.
That fits the wait being on delayed ACKs, which Linux caps at a socket's minimum RTO less one. Why
F103's plaintext lanes escaped the tail was not established: that run predates the sampler.

**The fix, the user's choice (2026-10-24): BBR on Shoal's object sockets** (F112). Linux skips a
window's restart after an idle for a congestion control with a control of its own (`cong_control`),
as BBR has.
- The object lanes, and a client's connection once it carries an object, set `TCP_CONGESTION` to
  `bbr` at both ends.
- shoaladm loads `tcp_bbr` on the node hosts, as it loads kTLS's module.
- A client on a host without the module keeps cubic.

[F112](../features/object-congestion.md) built it on 2026-10-25. A host that refuses it, by its
module or its allowance, leaves the connection under its own congestion control and says so once.

Two other fixes were not chosen:
- a host setting shoaladm writes, `tcp_slow_start_after_idle=0`, which is what side e measured but
  changes every connection on the host;
- documentation alone.

**Lab 3b (2026-10-25) measured F112 beside F111 on the same arms, and it failed its own check.** The
puts gained what side e's had: 64 KiB at one in flight 1.08 times as fast with a p99 of 34.8 ms where
it was 62.2, 1 MiB 1.04 times with 49.5 where it was 79.6. But three of the four get arms ran 0.89 to
0.94 times as fast, the 1 MiB gets at sixteen in flight had a p99 of 818 ms where it was 444, and in
that arm the nodes' ends of the bench's connections resent 272,069 to 411,649 segments a capture where
F111's resent 12,247 to 16,153. Every get's bytes meet at europa's port, where the bench reads them,
and BBR does not slow down for loss. The lanes of rounds beside them, still under cubic, resent 15 to
21 times as many. Side c had shown the same in `w3-o131-sockets.txt`, unread by its write-up
([F112's figures](../features/object-congestion.md#performance)).

**So the user chose the host setting after all (2026-10-25), and
[F113](../features/slow-start-after-idle.md) built it**: shoaladm sets
`net.ipv4.tcp_slow_start_after_idle = 0` on every node's host from an inventory's
`slow_start_after_idle`, false unless named, in a file of each unit under `/etc/sysctl.d` that
`destroy` takes back, and F112's BBR is null, the host's own, unless named.

**Lab 3c (2026-10-25) measured F113 beside F111 on the same arms, and it did what side e had.** The
64 KiB puts at one in flight ran 1.11 times as fast with a p99 of 30.4 ms where it was 62.7, and the
1 MiB puts 1.07 times with 48.9 where it was 80.2, every run apart. Every get and every arm at sixteen
in flight was within 1% of F111's, and every kind of connection resent what F111's did. Through the
idles the lanes of bytes on the holders' hosts kept a median window of 66 to 92 segments in the
64 KiB puts and 140 to 167 in the 1 MiB, where F111's had 10 to 14 in the 64 KiB
([F113's figures](../features/slow-start-after-idle.md#performance)). Europa ran kernel 7.0.0-38 for
it, the other hosts 7.0.0-34, both sides alike.

### O132. A coordinator checksums every byte of a read's range its holders checked already

| | |
| --- | --- |
| **Rank** | ~~**to weigh** in lab 3b's profile~~ **not now**: the last pass a get's bytes take on a table shard since F109, which lab 3b's profile put at 2.8% of the table shards' samples with F109 and 4.5% with F111, about 0.04 cpu-seconds a GiB of a 1 MiB get at sixteen in flight on loopback (2026-10-25): too little for a wire change. Found while [F109](../features/reads-from-stripe-buffers.md) was built |
| **Impact** | Argued from the source (2026-10-24). A read's answer carries the CRC-64/NVME of its range, which the coordinating shard takes over every part's bytes, 64 KiB at a time. Every unit of those bytes was checked against its own checksum on its holder a moment before, which computes each unit's CRC as it verifies it and throws it away (`store/chunk.rs`) |
| **Difficulty** | L to XL. A holder would answer its range's checksum beside its bytes, made from its units' and the pieces at the range's edges, and the coordinator would fold the parts' by the combine; a decoded part would still be checksummed where it was decoded. The lane's answer changes, so a wire version gates it, as F96's classes were |
| **Depends on** | ~~lab 3b's profile of F109, for the share of a shard's samples the pass is~~ nothing: measured in lab 3b |
| **Blocks** | nothing |
| **Tradeoff** | A holder's checksum would vouch for bytes after they crossed the lane, where the coordinator's covers the lane too: the lane's own checks (kTLS's tag, or a plaintext lane's nothing) would be what stands between |
| **Benchmark** | `get100` at 1 MiB on the loop leg at 2+1, each coordinating shard's cpu (`pidstat -t`) and its profile (`stores-ab-perf.py`) |

Filed from F109.

### O134. A client relay and an asking link write a frame a call

| | |
| --- | --- |
| **Rank** | **wanted** where many small frames go out together: the relays F111 left. Found while [F111](../features/lane-buffers.md) batched a served lane's answers |
| **Impact** | Argued from the source (2026-10-25). A shard's client relay writes each answer's frame in a call of its own (`write_whole`, `write_stream_frame`, `server/shard.rs`), and so does a link asking a peer, its requests one frame a call (`peer/link.rs`). A burst of small answers or requests is a call each, where F111's served lane writes every answer ready in one |
| **Difficulty** | M. The relay drains its outbox's ready frames into one vectored write, within a count and a byte bound, as F111's writer does; a link the same with its queue |
| **Depends on** | lab 3b's figures for F111, for what batching saved a served lane |
| **Blocks** | nothing |
| **Tradeoff** | A batch holds its frames' rooms until the call is written |
| **Benchmark** | the comparison's 4 KiB gets and stats at sixteen in flight, each relay's cpu (`pidstat -t`) |

Filed from F111.

### O133. A client copies every object answer out of the buffer its frames filled

| | |
| --- | --- |
| **Rank** | **wanted** where a client's cpu matters: two copies of every byte a get returns. Found while [F109](../features/reads-from-stripe-buffers.md) was built |
| **Impact** | Argued from the source (2026-10-24). A client reads an object answer's data frames into one aligned buffer, copies it into a `Vec` once the last frame is in (`done.buff.to_vec()`, `client.rs`), checks it whole, and a range read copies it again into the range it returns (`read_range`, `client/objects.rs`). The bench driver pays both on every get, beside the nodes it measures |
| **Difficulty** | M. The answer's buffer would be handed back as it is, and a range read of one server read would return it without appending |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None: the buffer is the client's already |
| **Benchmark** | `get100` at 1 MiB, the bench driver's cpu a GiB beside the nodes' |

Filed from F109.

### O135. Pages zeroed as they are allocated are a tenth of a get path thread's samples

| | |
| --- | --- |
| **Rank** | **to diagnose**: where the pages come from is not known. Found in lab 3b's profile of F111 |
| **Impact** | Measured on europa's loopback (2026-10-25, lab 3b, `shoal-spike/results/stores-ab/w3-perf.txt`): through a 1 MiB get at sixteen in flight at 2+1, `kernel_init_pages` was 7.0% of the object executors' samples and 10.8% of the table shards' with F111, and the kernel's page zeroing and allocation 11.5% and 12.8% in all. It is the kernel zeroing every page it allocates, as `init_on_alloc`, on by default in Ubuntu's kernels, has it do: the sockets' buffers and the process's fresh anonymous memory alike. Without call stacks the profile cannot split them |
| **Difficulty** | Unknown. Where it is the process's fresh memory, an answer body that crossed to a shard handed back to the executor that read it (a `Send` way back) would reuse pages already zeroed, as F111's arena does for bodies that stay. Where it is the sockets' buffers, it is the host's: `init_on_alloc=0` on the kernel's command line, a hardening the kernel's default chose |
| **Depends on** | a profile with call stacks (`perf record -g`) through the same arm |
| **Blocks** | nothing |
| **Tradeoff** | A way back holds an executor's buffers for longer, and a pool of them is memory a node keeps; `init_on_alloc=0` gives up the zeroing that keeps one allocation's old bytes from another |
| **Benchmark** | `get100/s1m/c16` at 2+1 on the loop leg, each thread's cpu (`pidstat -t`) and a profile with call stacks |

Filed from lab 3b's profile of [F111](../features/lane-buffers.md), which had left an answer body that
crosses to a shard a fresh allocation until a profile said what zeroing costs.

### O136. A local read into a heap buffer forgoes the ring's registered buffers

| | |
| --- | --- |
| **Rank** | **to weigh**: the cost is measured and small, and so was the copy it replaced. Found in lab 3b's figures for [F110](../features/store-checks-in-place.md) |
| **Impact** | Measured on europa's loopback (2026-10-25, lab 3b): with three copies, where every get reads its local copy, a 64 KiB get at one in flight cost the object executors 0.44 cpu-seconds a GiB with F110 where it cost 0.41 with F109, every run apart; at sixteen in flight and at 1 MiB the ranges overlapped, at 0.99 to 1.08 of F109's. Every rate was within. Since F110 a read whose answer crosses to a shard reads into a heap buffer (`read_into_at`), whose pages the kernel pins for each read, where the ring's registered buffers are pinned once (`read_fixed`) |
| **Difficulty** | M. A pool of registered buffers that can cross to a shard and come back, as `OwnedDmaBuffer` crosses today, so the read keeps `read_fixed` and the copy stays gone |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A registered buffer held by a shard until its client is written is one the ring cannot lend another read |
| **Benchmark** | `get100` at 64 KiB and 1 MiB with three copies on the loop leg, the object executors' cpu a GiB (`stores-ab-cpu.py`) |

Filed from lab 3b's figures for F110.

### O137. A 1 MiB put's p99 at sixteen in flight across hosts is 8% longer with F109 to F111

| | |
| --- | --- |
| **Rank** | **to diagnose**: which of F109 to F111 it belongs to is not known, nor why. Found in lab 3b's check of the SSD leg, and repeated in lab 3c |
| **Impact** | Measured on the lab's SSD leg at 2+1 (2026-10-25). In lab 3b (`w3-ssd-ec21-w3b`, two captures a side, the hosts on kernel 7.0.0-34) the 1 MiB puts at sixteen in flight had a p99 of 372 ms [365–382] with F111, where the build before F109 had 344 [332–359], every run apart. The rate was the same, 95.0 a second against 96.5, and no kind of connection resent more. The p90 rose with it, 258 ms to 274. Lab 3c's two captures of F111 (`w3-ssd-ec21-f113`, europa on 7.0.0-38) had 379 [370–385], and F113's 369 [355–380]. On europa's loopback the same puts' p99 fell a little at each of F109, F110 and F111, 35.4 ms to 34.7 at 2+1, so it shows only where a put's chunks cross 1 GbE |
| **Difficulty** | Unknown until it is placed |
| **Depends on** | the build before F109 beside F109, F110 and F111 each, on the SSD leg |
| **Blocks** | nothing |
| **Tradeoff** | None known |
| **Benchmark** | `put100/s1m/c16` on the SSD leg at 2+1, each step beside the one before it, with the sampler beside them (`stores-sample.sh`) |

Filed from lab 3b's check of [F109](../features/reads-from-stripe-buffers.md#performance) to
[F111](../features/lane-buffers.md#performance) on the SSD leg, where europa's link bounds the arms at
sixteen in flight, which lab 3c repeated.

### O138. A cancel cuts a stream only once its shard hands it on, which a client reading at memory speed outruns under load

| | |
| --- | --- |
| **Rank** | ~~**to measure**: what a cancelled stream costs a loaded node before its cut~~ **built** by [F114](../features/early-cancel-cut.md) (2026-10-27): the read relay leaves a cancel for the write relay as it reads it, which cuts the bundle's stream begun and holds its other streams until the shard's word is acknowledged, and the write relay yields between stream frames so the read relay runs under a long stream; ~~to be measured on the lab with `abandon`, and its yield's cost with object gets~~ measured on the lab (2026-10-27, [F114's figures](../features/early-cancel-cut.md#performance)): an abandoned bundle of 16 MiB wrote 0.83 times the bytes it did before and had 2.3 times the streams cut, one of 64 MiB 0.88 times and 1.4 times, every range disjoint, and object gets of 64 KiB and 1 MiB moved within noise |
| **Impact** | Found by [item 321](resolved/cancel-row-waits-for-its-cancel.md)'s loop (2026-10-26). A connection's read relay reads a cancel at once and hands it to its shard's queue behind the bundles it read; the shard records it and hands it to the connection's writer, which cuts a stream between two frames. A client that keeps reading at memory speed after its cancel, as a pooled connection's reader does for its other answers, was sent the whole of a 16 MiB stream in four of fifteen runs beside five other suites, and 254 of its 257 frames in a fifth. Every answer was right; the bytes the cancel could have spared were written |
| **Difficulty** | Moderate. A stream of the cancelled bundle already begun on the connection when the relay reads the cancel was an arrival before it, since a client writes its cancels ahead of any retry, so the relay could have the writer cut it then and leave the shard to bound what has not begun |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Two paths would cut one bundle. The shard's bound would still decide every answer not yet begun, which is what keeps a retry's answer from being taken for the cancelled one's |
| **Benchmark** | `tmdb-dataset-loader abandon -i <inventory> --cancel true`, which prints what the members wrote and were spared, run under load |

Filed from item 321, whose row read a cancelled stream at memory speed and so measured how soon the
shard handed on the cancel rather than whether the writer cut the stream.

### O139. A scan driver asks a shed tablet again where another tablet would be answered

| | |
| --- | --- |
| **Rank** | ~~**to measure**: what moving a shed stream to another tablet saves the driver and the members, beside what it costs a scan's order; since [W42](../future-work/scans/scan-speed.md) (2026-10-29) before X17 and X18, since a Zen1 node answered 1,500 to 1,700 sheds a second through X16's scans, a part of its cpu a partition those spikes measure~~ **applied** (2026-10-30), before X17 and X18 as W42 asked: a shed stream puts its tablet back on the scan's queue with its whole cursor and takes the next ([F115](../features/bench-scans.md)); a stream shed twice in a row with no page answered between still waits 2 ms, so a member whose shards are all full, or out of its scan budget, is asked no faster than before; since [O148](#o148-a-scan-driver-asked-a-shed-page-again-every-2-ms-beside-pages-paced-for-tens) each shed after that doubles its wait, up to 64 ms. ~~Its figures, sheds a page answered and partitions a second each way, are taken in the scans plan's next lab window~~ Measured by [X17](../future-work/scans/page-rebuilt.md#a-partitions-cost) (2026-10-30, four rounds, today's walk with the pace lifted): sheds a page answered 23.7 [20.4, 25.8] before and 19.2 [15.7, 21.1] after, partitions a second 153,000 and 150,000, the Zen1 hosts' cpu a partition 47.6 and 46.4 µs, each pair's ranges overlapping; europa's cpu a partition 20.9 [20.0, 21.7] µs before and 17.3 [16.5, 18.1] after, the one disjoint. Sheds fall with a page's time, not with this: 2.1 a page answered in runs, whose pages are fourteen times shorter |
| **Impact** | Found by [X16](../future-work/scans/walk-beside-the-foreground.md#what-was-found-on-the-way)'s quick passes (2026-10-29). The bench's scan driver ([F115](../features/bench-scans.md)) runs two streams a shard of every member, 32 on the lab's side cluster, and each walks the tablet the seeded queue gives it to its end. A client cannot know which shard of a member hosts a tablet, so streams meet on a shard past its two pages and are shed, and a shed stream asks for the same page again 2 ms later, `SHED_AFTER` and its jitter (`shoal-loadgen/src/scans.rs`). The longer a page, the worse: on X16's quick passes, a tenth of the rows, the driver answered about 1,100 to 3,400 pages a second and was shed about 4,400 times a second; on its full run a page of `Big` was a whole tablet's 732 partitions and took about 150 ms, and the driver answered about 125 pages a second and was shed about 3,800 times a second, some thirty sheds a page answered, every one a round trip and an admission check on a member, and a stream idle meanwhile |
| **Difficulty** | Small. A shed stream puts its tablet back on the queue, at its cursor, and takes the next one, so it is asked on another shard while the full one drains; a tablet taken back and shed again waits its turn |
| **Depends on** | nothing |
| **Blocks** | nothing, though M24's client driver ([W6](../future-work/scans/distribution.md)) meets the same choice |
| **Tradeoff** | A scan's tablets finish in an order further from the queue's, which nothing reads; a stream may hold several tablets' cursors |
| **Benchmark** | `scan/<Table>/none` beside its own shed count, which a capture keeps (`scan.shed`), on X16's side cluster |

Filed from X16, whose before and after kept the driver as it is on both sides, so the comparison
is fair.

### O140. A resident read's p99 beside the cell's inserts is six times ScyllaDB's on the same hosts

| | |
| --- | --- |
| **Rank** | ~~**to measure**: where a resident read's tail beside synced inserts goes, before anything is changed for it~~ **measured** (2026-11-06): its p99 was [item 352](resolved/core-probes-off-the-loop.md)'s and its p999's longest holds [O159](#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds)'s, both fixed; Shoal's cell now reads at a p99 of 0.77 ms beside synced inserts, where ScyllaDB's synced cell reads at 3.11 |
| **Impact** | Found by [X20](../future-work/scans/scylladb-scan-sources.md#what-the-run-says) (2026-10-29). X16's cell on the lab's side cluster, four closed-loop workers of half reads at `One` of resident rows and half inserts, a bundle of one, has a read p50 of 0.43 ms but a p99 of 7.66 ms and a p999 of 31.8 ms, the medians of eight captures ([X16](../future-work/scans/walk-beside-the-foreground.md#the-cell-alone)). ScyllaDB 2026.3.4 on the same hosts and cpus, driven with the same mixture from a Python client, had a read p50 of 0.57 ms, a p99 of 1.15 ms and a p999 of about 3.4 ms, at a higher rate. Shoal's inserts sync their WAL before they answer (a p50 of 11.7 ms and a p99 of 24.5 ms) and ScyllaDB's do not (`commitlog_sync: periodic`), so what a synced write costs the reads beside it on a shard is the first suspect, not a finding |
| **Difficulty** | Unknown until measured. The candidates: a read queued on its shard behind an apply or a WAL batch's completion, a read at `One` answered by a Zen1 holder busy with every insert's apply, or the bench client's own pool |
| **Depends on** | nothing |
| **Blocks** | nothing; [W7's budget](../future-work/scans/isolation.md#the-budget) is a ratio, judged the same either way |
| **Tradeoff** | None known until the cause is |
| **Benchmark** | `rw50/b1/none` beside `read100/b1/none` on X16's side cluster, each also with `--routing endpoints` pinned to one member at a time, since a table arm's capture keeps no figures by member; and ScyllaDB's own figure with `commitlog_sync: batch`, which syncs its writes as Shoal's are |

Filed from X20, whose figures for ScyllaDB came from a slower client than Shoal's, driven faster, so
the gap is if anything wider than it reads.

**Measured** (2026-11-05 and 06), on the `m23` side cluster with the cell alone (`CELL_ONLY`: a cluster
bootstrapped fresh at 6 GiB a node, the cell's first 100,000 rows preloaded, `rw50` and `read100` at a
bundle of one, each warmed 100 s past item 351's change of flush and measured 120 s, every member's own
figures read each second).

- **Which reads.** X16's 7.66 ms was its build's, at 4 GiB a node beside its other tables; by `e82b68b8`,
  with items 338, 350, 353 and the rest in, the cell alone read at a p99 of 2.42 ms beside its inserts.
  Each member's own get p99 was 0.14 ms on europa and 0.45 to 0.49 ms on the Zen1 hosts, so the client's
  figure was not one member's.
- **Where on the shard.** A `loop-profile` build ([the observability page](../operations/observability.md#the-loop-profile),
  `shoal-spike-scan/results/found-o140/`) found a shard's loop idle 97 to 99% of `rw50`: a client's bundle
  waited 3 to 14 µs at the mean to be taken and a routed query 16 to 48 µs, 64 to 256 µs at the p99. What
  held it longest were two messages about every six seconds, a compacted segment's checkpoint write,
  16 ms at the mean on a Zen1 host, and its evictable marking, 4 ms.
- **The p99 was item 352's.** A shard asked each of its 54 groups' cores in turn whether it ran after
  every batch it applied. Its fix took the cell's read p99 beside its inserts from 2.42 to 0.75 ms and its
  inserts a second up 11%, every range disjoint over eight side-rounds
  ([Resolved #352](resolved/core-probes-off-the-loop.md#evidence)): under ScyllaDB's 1.15 ms with its writes
  unsynced.
- **The p999's holds were O159's.** Both became steps of a quarter of a millisecond at most
  ([O159](#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds)),
  and the read p999 fell to 0.78 of what it was at the median over sixteen side-rounds, 2.39 ms against
  3.07, disjoint over the second eight. What holds a shard's loop longest now is its tick and a sealed segment, under a millisecond at
  the mean ([O160](#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds)).

**ScyllaDB with each write synced** (2026-11-06, `shoal-spike/results/x20-batch/`): X20's procedure again,
its nodes started with `--commitlog-sync batch --commitlog-sync-batch-window-in-ms 2`, which each
node's API read back as `batch` and 2, and four rounds of its cell before the scan from X20's client,
reads at ONE and inserts at QUORUM as Shoal's cell's are. Its commit log is opened `O_DSYNC`
(`commitlog_use_o_dsync`, true by default, `db/config.cc:963` at `daef9dad`), and an `O_DSYNC` direct
write into a written extent of XFS on a drive with FUA, as both 970 EVOs report, is made durable by a FUA
write, which issues no flush: the Zen1 hosts' drives completed 13 to 33 flushes in a round's 65 s, where
Shoal's WAL, which syncs by `fdatasync`, issues one a batch. The cell before the scan, the median of the
rounds and their range; Shoal's is O159's side B above, the cell alone on the same hosts:

| | ScyllaDB, sync every 10 s (X20) | ScyllaDB, each write synced | Shoal, each write synced |
| --- | --- | --- | --- |
| Reads a second | 3,408 [3,387, 3,443] | 1,128 [1,122, 1,134] | 1,705 [1,697, 1,707] |
| Read p50 | 0.57 [0.56, 0.57] ms | 0.54 [0.53, 0.55] ms | 0.231 [0.229, 0.232] ms |
| Read p99 | 1.15 [1.14, 1.17] ms | 3.11 [3.01, 3.15] ms | 0.772 [0.762, 0.812] ms |
| Read p999 | 2.28 [1.94, 3.36] ms | 4.52 [4.46, 4.60] ms | 2.58 [2.17, 2.81] ms |
| Insert p50 | 0.57 [0.57, 0.58] ms | 2.50 [2.49, 2.51] ms | 17.8 [17.8, 17.9] ms |
| Insert p99 | 1.07 [1.07, 1.09] ms | 5.60 [5.54, 5.68] ms | 33.6 [32.8, 34.1] ms |

Synced, ScyllaDB's read p99 beside its inserts rose 2.7 times and its p999 doubled, so the suspicion
O140 was filed with was right for it: a synced write costs the reads beside it. Shoal's, with item 352
and O159 fixed, is a quarter of ScyllaDB's synced p99 and below its unsynced one, its p999 between the
two. The clients differ (X20's is Python and adds to ScyllaDB's figures), so the comparison is a guide,
never a verdict. What it does show is the other side of the same table: ScyllaDB's synced insert is 2.5 ms
at the p50 where Shoal's is 17.8. It is not the sync itself: ScyllaDB's is a FUA write, which on these
drives costs twice the write and flush Shoal's WAL makes
([O161](#o161-a-wal-batch-is-made-durable-by-a-flush-where-a-fua-write-would-do), measured the same day). Where
a synced insert's 17.8 ms goes, its members' syncs in series or beside each other among it, is
[O47](#o47-a-followers-fsync-may-be-waiting-for-the-leaders-rather-than-running-beside-it)'s question,
not measured here.

### O141. A walked partition costs a Zen1 host about 73 microseconds of cpu

| | |
| --- | --- |
| **Rank** | ~~**to measure first**: a profile of a walked partition, then the cuts it names; required for M23's cost budget ([W12](../future-work/scans/performance.md#the-budgets), [W42](../future-work/scans/scan-speed.md))~~ **measured** (2026-10-30) by [X17](../future-work/scans/page-rebuilt.md#a-partitions-cost): 46.4 µs of a Zen1 host's node cpu one record at a time, 22.3 µs with sixteen reads in flight and 5.6 µs in runs in disk order over merges in key order, which meets M23's cost budget; M23's walk is the cut it names |
| **Impact** | Measured by W42 from X16's captures (2026-10-29): `scan/Big/none` cost titan 75 µs and hyperion 73 µs of host cpu a partition (user, system and interrupts, not idle or I/O wait), every host's busy time over every partition the arm read, so an upper bound on the walk's own. The code path accounts for an estimated 20 to 40 µs: three operations a record at a depth of one, with an executor's park and wake around each; the `dup` and the close ([O15](#o15-one-partition-load-costs-a-dup-and-a-close)); the checksum, the bytecheck and a 1 KiB copy; and the shed streams' answers ([O139](#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered)). At 73 µs five Zen1 shards stop near 68,500 partitions a second, under the default ceiling's 100,800 |
| **Difficulty** | Unknown until profiled |
| **Depends on** | nothing; O15 and O139 are parts of it |
| **Blocks** | M23's cost budget: at most a fifth of today's cpu a partition, about 15 µs |
| **Tradeoff** | Whatever the profile names; the bytecheck after a checksum is not traded without [F4](../features/validated-archives.md)'s reason weighed |
| **Benchmark** | X17's profile on titan and europa (`perf` of a node during `scan/Big/none`: user, kernel and interrupts, ring operations a partition), and an arm with only the background running, which no capture has |

Filed from W42, which split the gap to ScyllaDB's scan into factors and found this one estimated
at 6.8 times, the largest that is a mechanism rather than a choice.

**Measured:** X17's reads half (2026-10-30) took the node process's cpu a partition by the
partitions each host's member read, which leaves out the driver's and the kernel's work for other
processes that X16's host figure held. One record at a time it was 46.4 µs on the Zen1 hosts and
17.3 µs on europa; the three operations of before [F120](../features/one-operation-a-record-read.md)
were 12.1 µs of it on a Zen1 host. A profile of titan's node found the ring's submission and
completion and the kernel's syscall path a quarter of its samples one record at a time, and Shoal's
own code 3%. Sixteen reads in flight halved the cost; runs in disk order over merges in key order cut
it to 5.6 µs, the per-partition work then leading: the walk's fold and checksum, rkyv's validation,
the allocator, and in the spike a channel a record a product's runs would not need. Paced at the
default ceiling, runs cost 11.7 µs, so a page's waits for credit are worth a look before M23 counts
its cpu ([O143](#o143-a-paced-scan-pages-waits-for-credit-double-its-cost-a-partition)).

### O142. A merge writes its partitions in a hash map's order

| | |
| --- | --- |
| **Rank** | ~~**required at M23** for its rate, a [W1 row](../future-work/scans/prerequisites.md#merges-written-in-key-order), priced by [X37](../future-work/scans/spikes.md#x37-a-tablets-records-together-priced)~~ **built** (2026-10-30), by [F121](../features/merges-in-key-order.md), ahead of M23 as W1 asked; priced on the lab by X37 |
| **Impact** | Found by [W42](../future-work/scans/scan-speed.md#how-a-tablets-records-lie-on-disk) (2026-10-29). `write_partition` writes a merge's `loaded: HashMap<u64, T>` in its iteration order (`shoal-core/src/server/tables/storage/fs/compactor.rs:411`, `:752-773`), which std seeds at random, so every 10 MiB merge block holds every tablet's partitions of its segment in no order, and an archive pass rewrites in key order only archives under half live. A table loaded once keeps that order for good: on a Zen1 shard a tablet's records are about 12 a block, about 870 KB apart, and a scan's page reads them a read each. [O78](#o78-a-snapshot-cut-read-one-record-at-a-time-in-key-order)'s runs, which made a snapshot cut ten times faster, would read about six times a page's bytes to spare a seventh of its reads |
| **Difficulty** | S: the keys sorted before the loop |
| **Depends on** | nothing |
| **Blocks** | W5's runs over a tablet's records |
| **Tradeoff** | A sort of some 9,800 keys a segment on the compactor, and a vector of them; a snapshot cut's runs change shape, denser; archives written before it keep their order until a pass copies them |
| **Benchmark** | X37: a merge's time and memory each way; a tablet's stretches on a shard, from the map; the reads a page and device bytes a partition of a walk with runs; a get's p99 and a cut's time beside |

Filed from W42. Nothing reads a merge's order today, since every reader finds a record through the
map and the compactor's tests order jobs, not records, which is what makes it free to change.

**Applied:** `write_partition` sorts the job's whole records and fragments by key together and writes
them in that order ([F121](../features/merges-in-key-order.md)). In process, a merge of 2,000 items
into one block wrote 1,017 after a larger key before and none after. ~~Its lab figures, a merge's time
and memory each way and a tablet's stretches on a shard, are X37's.~~ On the lab
([X37](../future-work/scans/tablet-records-together.md), 2026-10-30) the sort took 302 µs of a merge of
9,150 entries at the median, 0.45% of its time, and the order 215 KiB at most; a tablet's records lay
in stretches of 11.3 partitions, and a walk in runs across 4 KiB read 11.1 partitions a device read
against 1.01, and 1,720,000 partitions a second for the cluster against 500,000.

### O143. A paced scan page's waits for credit double its cost a partition

| | |
| --- | --- |
| **Rank** | ~~**to measure**: where a paced page's cpu goes, before M23 counts a scan's cost at its ceiling ([W12](../future-work/scans/performance.md#the-budgets))~~ **built** (2026-10-31), by [F128](../features/device-time-pace.md), M23's sixth step; its lab figure is M23's exit's |
| **Impact** | Found by [X17](../future-work/scans/page-rebuilt.md#the-default-pace-binds) (2026-10-30). A walk in runs over merges in key order cost a Zen1 host 5.6 µs of its node's cpu a partition unpaced and 11.7 µs at the product's default ceiling, 100 MiB a second a device, where a page spent 38 ms of its 41 ms waiting for its device's credit. The node's background accounts for about 2 µs of it at the paced rate. The rest is likely the waits themselves: a page that finds no credit asks its pace again every millisecond (`PACE_POLL`, `shoal-core/src/server/scans.rs`), each ask a timer, a wake and a lock of the device's bucket, and at the ceiling every shard's pages are waiting. At about 96,000 partitions a second the difference is half a core of a Zen1 node's five shards |
| **Difficulty** | Unknown until measured. The candidates: a waiter told when credit is due rather than polling, one pacer a device that hands credit out rather than pages taking it, or credit taken for a whole run at once |
| **Depends on** | nothing |
| **Blocks** | nothing; M23's cost budget is judged alone at a scan's rate, which is the ceiling's |
| **Tradeoff** | A pacer that hands out credit is one more task a device; a page told when credit is due is woken later than one that asks, by up to its poll |
| **Benchmark** | X17's `g4k16` at the default pace and with the pace lifted, its Zen1 hosts' node cpu a partition, on X16's side cluster; or X18's arms, whose every pace binds |

Filed from X17's first full run, whose scans ran at the default pace, against its second, which
lifted it.

**Applied:** a read is taken in as few chunks as every bucket holds whole, most often one, and each
waits exactly until it is due; only a trickle a foreground read holds is asked again a millisecond
later ([F128](../features/device-time-pace.md)). The waiter told when its credit is due, the first
candidate, without a pacer's task. In process a mebibyte the ceiling holds is taken on one ask where
the credits asked sixteen, and the next waits once, for exactly a tenth of a second
(`a_paced_read_asks_its_device_once_a_wait`). What it saves a Zen1 node a partition at the pace is
judged by M23's exit, beside the device-time share that came with it.


### O144. A scan page holds its reads beside the partitions folded from them

| | |
| --- | --- |
| **Rank** | ~~**to weigh with M23's fifth step**, which settles where a scan page's folds run~~ ~~**open**~~: the fifth step folds a page's partitions in steps in key order ([F127](../features/folds-in-steps.md)), so a run's buffer is still held until its last record is folded; ~~to weigh beside the scan budget's peak at M23's exit~~ ~~**optional, after M23**~~, since the exit's rounds (2026-10-31) did not report the budget's peak; to weigh beside it ([W5](../future-work/scans/tablet-reader.md#5-fold-filter-project-and-encode-in-the-scan-queue)); **moot** since [F134](../features/walked-records-uncopied.md) (2026-11-07): a page holds its bytes once because the partitions it hands out are its reads' own buffers, so no copy is left to let a buffer go for |
| **Impact** | Found building [F125](../features/page-reads-in-runs.md) (2026-10-31). A scan page reads its archived partitions in runs ahead of its merge, and the merge folds each into a copy as it reaches it in key order, so a run's buffer is held until the merge passes its last record. In a tablet's fresh layout every run of a page spans its key range, so a page holds every buffer it read beside every partition it built, about twice its byte bound; F125 doubled the scan budget's default to eight mebibytes a shard to hold two pages so. Folding a run's records as it arrives would give its buffer back at once, a page holding its bytes once: four mebibytes a shard of `node_memory` given back to the rows, or room for twice the pages |
| **Difficulty** | Moderate: a fold out of key order draws its output before it allocates and keeps a step's bound, both of which the merge does now in key order; a fold's refusal, or a draw's shed, has to wait on its partition until the merge reaches it |
| **Depends on** | ~~M23's fifth step, which moves folds into the scan queue's steps~~ nothing since F127 |
| **Blocks** | nothing |
| **Tradeoff** | Folds done out of key order are done for partitions a page that ends sooner never hands out |
| **Benchmark** | The scan budget's peak (`NodeStats.scans.budget_peak`, [F123](../features/walk-and-scan-counters.md)) under X17's `g4k16`, before and after |

### O145. A planned partition's encode step is a message through its loop each

| | |
| --- | --- |
| **Rank** | ~~**to measure at M23's exit**, beside the drivers' own figures and a resident table's scan cost~~ ~~**optional, after M23**~~: the exit's drivers' figures were no worse (2026-10-31), so it is not M23's; to price beside a resident table's scan cost. ~~**Built** (2026-11-08) as [F137](../features/encode-steps-together.md), to be measured on the lab~~ **Applied** (2026-11-08) as [F137](../features/encode-steps-together.md), measured on the lab below: a `Keyword` scan beside the cell took 0.72 encode steps a resident partition against 1.33, disjoint, and nothing the cell, the scan or the drivers read moved past its noise |
| **Impact** | Found building [F129](../features/drivers-on-the-rebuilt-walk.md) (2026-10-31). Argued from the source. A planned page encodes each resident partition in a step of its own (`ServerMsg::EncodeStep`): a message on its loop's channel, a dispatch, a fresh lookup and a oneshot answer. A page of a thousand small resident partitions makes a thousand round trips through its loop, where a capture made one step. A scan's step also waits for the second inbox's idle time. A driver's is taken in order with the loop's messages, so under load each waits behind whatever the loop has queued, and a driver's page over a placement group of many resident stripe rows waits that many times. Batching consecutive small partitions into one step keeps every bound [F126](../features/encodes-in-steps.md) holds, a fresh lookup each and at most 64 KiB together, and divides the round trips by the partitions a step holds |
| **Difficulty** | Moderate: an encode ask names several keys, each looked up fresh in one step, its answers in order; a partition taken in pieces keeps its cursor of one key's rows |
| **Depends on** | nothing |
| **Blocks** | nothing; a regression in the drivers' figures at M23's exit would make it M23's |
| **Tradeoff** | A step of several partitions holds its loop for up to 64 KiB of them, as one large partition's step does now |
| **Benchmark** | M23's exit: the drivers' figures, a rebuild's and a move's time beside the reference cell, before and after; and X17's `Keyword` scan's cpu a partition |

**As built** (2026-11-08), [F137](../features/encode-steps-together.md). A partition's first step asks
for the small planned partitions after it in its page's capture, up to `ENCODE_KEYS` (64) and a step's
bytes by their estimates; one table call a step (`encode_tablet`) takes the first as before and each
after it whole into what is left of the step's bytes and rows, or leaves it for a step of its own, never
cut, and starts none past the copy's deadline. The difficulty this entry named, a key's cursor of rows
taken in pieces, is met by asking a continued partition alone. The tradeoff it named holds: a step of
several partitions holds its loop up to 64 KiB of them, as one large partition's step does. Item 372's
rule needed one change, that a step its rows allowance ended teaches however few rows it took. In
process, 200 one-row partitions take 7 steps where they took 200.

**Measured** (2026-11-08) on the lab, the scans plan's rule for the box: before (`270a1000`) against after
(`ac47a329`), four rounds a side in the order A B B A A B B A, each a round's preload and its `Keyword`
capture, the cell beside a full scan of `Keyword` written into by X16's paced stream, on a cluster
bootstrapped fresh, the hosts at the `performance` governor (`KEYWORD_ONLY=1 AB_SIDES=1` in `m23-lab.sh`,
`ab-report.py keyword`, `shoal-spike-scan/results/o145/`). Medians and ranges of the four, every member's
figures over the arm:

| Figure | Before | After | After / before | Disjoint |
| --- | --- | --- | --- | --- |
| encode steps a resident partition | 1.33 [1.20, 1.39] | 0.72 [0.66, 0.87] | 0.54 | yes |
| encode wall µs a resident partition | 24.0 [19.3, 26.7] | 16.3 [14.2, 21.8] | 0.68 | no |
| `Keyword`'s partitions a second | 398 [329, 458] | 401 [322, 411] | 1.01 | no |
| node cpu ms a 1,000 partitions, the cell's beside it | 18,660 [17,330, 20,120] | 18,420 [18,160, 20,470] | 0.99 | no |
| scan steps past 100 µs | 5.5 [3, 8] | 7 [6, 11] | 1.27 | no |
| the cell's inserts a second over the scan | 1,617 [1,593, 1,634] | 1,596 [1,565, 1,609] | 0.99 | no |
| the cell's read p99 ms over the scan | 4.68 [4.26, 4.98] | 5.05 [4.87, 5.18] | 1.08 | no |

Before, every step took one partition; after, 1.6 to 1.8 and 21 to 27 rows, where a step took 11 to 18 rows
before. A `Keyword` partition is a keyword's movies, 11 to 18 rows on average, so a step reaches its rows
allowance, 50 µs at what its table's steps have shown a row costs ([item 347](resolved/encode-steps-by-rows.md)),
after one or two partitions, long before 64 keys or 64 KiB: the cut is about half, not the in-process
test's 28 times. The cell's read p99 over the scan was 1.08 times before's, the ranges overlapping. It is
the clusters' and not the scan's: before the scan was asked, where no encode step runs, the medians were
5.08 and 5.53 ms, 1.09 times, and after it ended 4.16 and 5.12, 1.23 times.

The drivers, before against after on the bench's copy of `tmdb_cluster.yaml`, two rounds a side in the order
A B B A, each an object arm of rw50 at 1 MiB beside no event, a device failed, a deep scrub and a device
drained (`DRIVERS_ONLY=1`, `m23-report.py`, `shoal-spike-scan/results/o145-drivers/`). Every driver reads its
stripe rows on the rebuilt walk, so every window holds their encode steps:

| Event | Figure | Before | After | Disjoint |
| --- | --- | --- | --- | --- |
| none | get p99 ms | 29.0 [29.0, 29.0] | 28.8 [27.6, 29.9] | no |
| none | put p99 ms | 104 [103, 105] | 101 [100, 102] | yes, lower |
| a device failed | settled after, s | 18.5 [16, 21] | 163 [20, 306] | no |
| a device failed | get p99 ms during | 58.2 [55.2, 61.2] | 42.4 [33.5, 51.3] | yes, lower |
| a device failed | put p99 ms during | 187 [178, 196] | 152 [128, 176] | yes, lower |
| a deep scrub | get p99 ms during | 27.2 [25.8, 28.7] | 27.0 [26.3, 27.8] | no |
| a deep scrub | put p99 ms before it | 87.7 [87.4, 88.1] | 90.5 [90.0, 90.9] | yes, higher |
| a deep scrub | put p99 ms during | 159 [157, 160] | 155 [152, 157] | no |
| a device drained | settled after, s | 394 [391, 397] | 390 [389, 392] | no |
| a device drained | get p99 ms during | 31.6 [31.3, 31.9] | 31.7 [30.9, 32.4] | no |
| a device drained | put p99 ms during | 160 [159, 162] | 159 [156, 163] | no |

The round of 306 s is a failure settling with three stale positions left at its event's end, as three of
M23's exit's four drivers' rounds did on both sides of it (26 or 306 s before M23, 305 and 306 after). The
one figure disjoint the wrong way, the puts' p99 before a deep scrub was asked, 1.03 times, is two rounds a
side, and the same figure of the arm with no event was disjoint the other way (104 to 101 ms), so it is read
as the rounds' noise. By the rule the change is applied: the figure the entry names fell with disjoint
ranges, and nothing else moved past its noise.

### O146. Four scan reads a device held a scan alone to two thirds of its rate

| | |
| --- | --- |
| **Rank** | **applied** (2026-10-31), at M23's exit: `scans.device_reads` is sixteen unless set, a page's sixteen runs, where F128 set four |
| **Impact** | Found by M23's quick lab passes (2026-10-31), once [item 346](resolved/paced-reads-alone.md) sent a paced page's reads to their device a group at a time. A group overlaps on its device only as far as the device's bound on scan reads in flight lets it, and the share is spent by the time any of them is in flight. A scan of a tenth of `Big` with nothing beside it, at each bound, the Zen1 hosts' 970 EVO: at four, 8.5 MiB a second a device, 8.2 to 8.7 ms of busy time a MiB, 76 to 84 µs of node cpu a partition; at sixteen, 11.9 to 13.4 MiB, 5.2 to 5.8 ms and 52 to 56 µs; at sixty four, 12.9 to 14.6 MiB, 5.0 to 5.7 ms and 49 to 51 µs. The cluster read 20,700 partitions a second at four and 33,800 to 40,700 at sixteen and past it. Past sixteen a page's wave, at most sixteen runs, bounds a group before the device does |
| **Difficulty** | A default |
| **Depends on** | [Item 346](resolved/paced-reads-alone.md), without which no two paced reads were in flight together whatever the bound |
| **Blocks** | nothing; M23's exit runs at sixteen |
| **Tradeoff** | A foreground read can find sixteen of a scan's reads queued ahead of it on a device, where it found four. X18's depth supplement hinted that two runs in flight a page moved the cell's read tail less than sixteen at one byte rate (its ranges overlapped), and M23's exit judges the read clause at sixteen |
| **Benchmark** | `scan/Big/none` of M23's churn round, quick, `SCANS="device_reads: <n>"` in `m23-lab.sh` |

The share's 75 ms still buys a 970 EVO far less than the 32 MiB a second the plan expected. X18's
2.3 ms a MiB was the device's busy time over a scan reading 200 MiB a second, its reads overlapping
deeply. At sixteen a scan's busy time a MiB is more than twice that, so at 75 ms its share is about
13 MiB a second. M23's exit records it for the user, who chose the share.

### O147. Each shard's io_uring workers run on the shard's own cpu

| | |
| --- | --- |
| **Rank** | **Measured, not taken as the default** (2026-11-10): [F139](../features/io-workers-off-the-shards.md) moves the workers where a node names, and `own`, today's place, stays the default by the user's rule. Off the shard's cpu each shard's run-queue wait fell tenfold, but the cell's inserts fell to 0.75 times, its syncs sent through fewer of the 970 EVO's hardware queues ([O171](#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues), below). ~~**to measure after M23**, decided with the user on 2026-10-31 ([the decisions](../future-work/scans/m23-exit.md#decided-with-the-user-2026-10-31)): what a shard's loop and a foreground read's tail lose to its ring's workers, then whether to move them. M23's step clause is read on a step's own work meanwhile, a step past 100 µs by the wall alone named as this one's. Since [F130](../features/loop-steps-by-kind.md) (2026-11-01) a node counts those steps itself, each kind's `past[0] - past_cpu[0]` (`StepFigures::past_by_wall_alone`), so a run names this one's share without sampling `schedstat`.~~ **Built** as [F139](../features/io-workers-off-the-shards.md) (2026-11-09): `resources.io_worker_cpus` moves every shard's workers to the control core's cpus, the spare cpus or a list |
| **Impact** | Found by M23's quick lab passes (2026-10-31). Every io_uring worker a glommio executor's ring starts (`iou-wrk-<tid>`, io-wq) has its executor's one-cpu affinity, read on titan with `taskset -cp`. So the fdatasync of every WAL batch, and anything else a ring punts to a worker, runs in a kernel thread on its shard's own cpu, preempting the shard's loop for as long as it runs. A scan's loop steps that copied little held their loop 220 to 590 µs, past W12's 100. ~~There were 8 of them beside the paced stream's 200 inserts a second and 33 beside the cell's 2,400, so they grew with the syncs.~~ There were 8 of them beside the paced stream's 200 inserts a second and 33 beside the cell's 2,400, in a quick pass each. M23's rounds did not bear the rise out: 8 to 15 a capture of `Big` alone beside the paced stream, and 3 to 16 beside the cell. Most of the rounds' steps past 100 µs were large resident partitions' instead, at the shards preempted least ([item 350](resolved/encode-copy-deadline.md)). A foreground step is held the same way. Each shard's `/proc/<tid>/schedstat` and its involuntary switches over 30 s of M23's full rounds (2026-10-31) say how much: beside the cell and a scan of `Big`, every one of titan's shards was preempted about 430 times a second, 42 to 54 µs each on average, and spent 18 to 24 ms of every second runnable but off its cpu, about 4% of its time on it; beside a scan of `Keyword` and the paced stream alone, 142 to 257 times a second at 29 to 38 µs on titan, and 108 to 181 at 10 to 13 µs on europa. A step of 50 µs that meets a preemption from that distribution's tail passes 100 |
| **Difficulty** | Moderate: the glommio fork registers each ring's io-wq affinity (`IORING_REGISTER_IOWQ_AFF`, Linux 5.14) when its executor starts, to a set the caller names. Which set is the question: the control core and its sibling, or a shard's sibling thread |
| **Depends on** | nothing |
| **Blocks** | nothing; W12's step clause is judged at M23's exit with the workers where they are, their share of its long steps named. ~~At the exit that share was the light steps', 3 to 16 a capture beside the cell, and item 350's the rest.~~ At the exit the light steps, 3 to 16 a capture beside the cell, were put down to it, and item 350's were the rest. Item 350's run on F130's build (2026-11-01) found most light steps past 100 µs on their own cpu, not by the wall alone, so not this one's as it stands; the lab's kernels charge a cpu's interrupts to the thread they interrupt, which may be what they are ([item 353](resolved/capture-allocations.md)). Item 353's six rounds (2026-11-02) counted each long step's switches: as many long steps were switched off their cpu as passed 100 µs by the wall alone, titan's `Big` encode steps 38 and 38 and hyperion's 29 and 28, so a step past the bound by the wall alone is a preempted one, as this entry has it ([item 353](resolved/capture-allocations.md)) |
| **Tradeoff** | ~~The workers' cpu moves to another core, which a node's other threads then share; a sync's completion still wakes its shard~~ Measured (below): the workers' cpu was nothing a capture could see, but **where a sync is sent from decides which of a drive's hardware queues it goes through**. Five shards' workers on two cpus sent every WAL sync through two of a 970 EVO's eight queues, and each batch took 16.5 ms to write and sync where it took 12.0 |
| **Benchmark** | ~~M23's exit: the scan class's steps past 100 µs and the cell's p99, a node's rings' workers on their executors' cpus against another set~~ `m23-lab.sh`'s cell alone, mixed bench and cell beside a scan of `Big`, three sides by `AB_<side>_IOWQ`, each capture's threads read at its start and end (`o147-threads-report.py`) |

**Decided with the user** (2026-11-09), before the measurement. Three sides on one build: `own` (A, as
before), `control` (B, the control core) and `spare` (C, the cpus no executor takes). A side would become
the default **only if it helps**: O147's figure disjointly lower, each shard's run-queue wait or its scan
steps past 100 µs by the wall alone, and **no** foreground figure disjointly worse. The foreground
figures are the cell's insert and read p99 and its rates alone, the cell beside a scan of `Big`, and the
mixed bench's operations a second and its update, insert, get and keyword p99. If both passed, the lower
O147 figure would win, and `control` if they were not disjoint. If neither passed, `own` would stay and
the cause of the loss be named, filed and brought to the user before any fix.

**Measured** (2026-11-09 and 10) on the lab, the scans plan's rule for an A/B. All sides ran on one build,
`0e2f7884`, built for znver1. Each shard's io-wq workers and blocking thread were placed so:

| Side | Setting | Zen1 hosts, m23 | europa, m23 | Zen1 hosts, mixed | europa, mixed |
| --- | --- | --- | --- | --- | --- |
| A | `own` | each shard's cpu, 2 to 6 | each shard's, 1 to 6 | each shard's | each shard's |
| B | `control` | 0-1 | 0,16 | 0-1 | 0,16 |
| C | `spare` | 1,7 | 7-31 | 7 | 7-15,17-31 |

The run had four side-rounds a side in the order A B C C B A A B C C B A, each on a cluster bootstrapped
fresh. The nodes had 6 GiB each and buffered WALs, under the `performance` governor with the tmdb nodes
stopped. Every host matched its snapshot afterwards. The legs were `CELL_ONLY=1 CELL_ARMS=rw50,insert100`,
`MIXED_ONLY=1` and `BIG_ONLY=1 AB_SIDES=1` of `m23-lab.sh`, 5 h 42 min in all. Every capture read every
node's threads at its start and end, so each side's placement above is what the nodes ran. The captures
and reports are in `shoal-spike-scan/results/o147/` (`threads-report.md`, `cell-report-*.md`,
`mixed-report-*.md`, `big-report-*.md`). Medians and ranges; a difference only where the ranges are
disjoint:

| Leg | Figure | A, `own` | B, `control` | C, `spare` | Disjoint from A |
| --- | --- | --- | --- | --- | --- |
| The cell alone | a Zen1 shard's run-queue wait, ms a second | 11.5 [11.1, 12.0] (titan) | 1.36 [1.26, 1.42] | 1.37 [1.30, 1.45] | both |
| | the same, europa | 10.4 [10.2, 10.6] | 0.21 [0.16, 0.25] | 0.18 [0.17, 0.20] | both |
| | a Zen1 shard's involuntary switches a second | 266 [254, 278] (titan) | 28 [20, 37] | 22 [16, 33] | both |
| | rw50 inserts a second | 1,794 [1,786, 1,813] | 1,345 [1,324, 1,353] | 1,325 [1,306, 1,343] | both, 0.75 and 0.74 |
| | rw50 insert p99 ms | 31.6 [30.9, 31.9] | 47.2 [46.5, 47.8] | 48.0 [47.0, 48.8] | both, 1.49 and 1.52 |
| | rw50 read p99 ms | 0.734 [0.684, 0.764] | 0.715 [0.684, 0.773] | 0.686 [0.659, 0.713] | neither |
| | insert100 inserts a second | 1,788 [1,781, 1,817] | 1,367 [1,353, 1,374] | 1,343 [1,339, 1,362] | both |
| | a WAL batch written and synced, ms, titan | 11.9 [11.9, 12.0] | 16.5 [16.4, 16.5] | 16.6 [16.4, 16.9] | both |
| | the same, europa | 0.139 [0.133, 0.142] | 0.115 [0.113, 0.117] | 0.125 [0.123, 0.127] | both, lower |
| | WAL appends a sync, titan | 4.99 [4.98, 5.01] | 5.06 [5.03, 5.07] | 5.03 [4.99, 5.05] | B only |
| The cell beside a scan of `Big` | cell inserts a second during the scan | 1,698 [1,692, 1,732] | 1,357 [1,321, 1,384] | 1,381 [1,335, 1,400] | both |
| | cell read p99 ms during the scan | 3.25 [3.15, 3.33] | 6.26 [6.09, 6.65] | 6.09 [6.02, 6.32] | both, 1.93 and 1.88 |
| | cell insert p99 ms during the scan | 32.7 [32.2, 33.1] | 45.6 [44.9, 47.8] | 45.1 [44.1, 46.9] | both |
| | Zen1 scan steps past 100 µs by the wall alone beside the cell, a 10,000 | 3.51 [2.23, 3.70] | 0.88 [0, 1.79] | 0.48 [0, 0.96] | both |
| | `Big` alone partitions a second | 65,900 [63,000, 76,100] | 66,900 [65,400, 71,700] | 80,700 [66,900, 86,900] | neither |
| | a Zen1 shard's run-queue wait, ms a second | 9.39 [9.23, 9.70] (titan) | 1.47 [1.42, 1.53] | 1.46 [1.45, 1.48] | both |
| The mixed bench | operations a second | 92,947 [84,314, 99,622] | 93,825 [90,278, 101,127] | 101,538 [96,548, 121,104] | neither |
| | get, keyword, update, insert p99 | 41, 46, 634, 637 ms | 41, 46, 589, 590 | 38, 45, 413, 414 | none |
| | europa shard run-queue wait, ms a second | 39.8 [38.6, 43.4] | 0.30 [0.26, 0.33] | 0.19 [0.16, 0.20] | both |
| | titan's NVMe flushes a second over the bench | 318 [289, 349] | 247 [242, 297] | 198 [195, 249] | C only |

**By the rule neither side is the default.** Both moved O147's figure as far as it could go: a Zen1 shard
was runnable but off its cpu about a tenth as long. Both cost the cell a quarter of its inserts and half
again on its insert tail, and doubled its read tail beside a scan of `Big`. The mixed bench, whose writes
queue behind its reads, moved nothing disjointly. `control` and `spare` differed from each other only on
europa, where `spare` left its shards' waits lower (0.83 and 0.64 times) and its syncs 0.01 ms slower. **`own` stays the default**, F139 stays an opt-in, and the cause
is filed as O171.

**Why the cell lost.** Each shard's batch was the same, five appends a sync, but it took 4.5 ms longer to
write and sync on the Zen1 hosts, and 0.02 ms less on europa. Europa's Optane writes through, so its
flushes do nothing, and there moving the workers only took them off the shards. Titan's and hyperion's
970 EVOs keep a write-back cache and a hardware queue a cpu (`/sys/block/nvme0n1/mq/*/cpu_list`). A
request goes through the queue of the cpu that sends it, so with the workers off the shards five shards'
syncs went through the queues of two cpus. O147's probe (`shoal-spike/results/o147-lab.sh`,
`shoal-spike-scan/results/o147/probe/`) asked titan's drive alone, with no Shoal and no io_uring. Five
writers made their own 8 KiB appends durable with `fdatasync`, warmed past the drive's change of flush, in
four rounds rotating the order:

| Writers sync from | Commits a second | Flushes a commit | p50 ms | p99 ms |
| --- | --- | --- | --- | --- |
| a cpu each, 2 to 6 | 399 [397, 406] | 1.00 | 12.1 | 19.7 |
| cpus 0 and 1 | 282 [278, 284] | 0.92 | 16.9 | 31.8 |
| cpus 1 and 7 | 284 [282, 391] | 0.92 | 16.9 | 31.0 |

The probe reproduces the cell's 12 against 16.5 ms. So the loss is where the syncs are sent from, not the
workers' scheduling: the drive completed concurrent syncs faster when they arrived on more of its queues.
blk-mq keeps one flush in flight a hardware queue and merges those waiting behind it, which fits the
eight percent fewer flushes a commit. It does not explain all of the 29%, and the rest, in the kernel or
in the drive, was not pinned down.


### O148. A scan driver asked a shed page again every 2 ms beside pages paced for tens

| | |
| --- | --- |
| **Rank** | **applied** (2026-10-31), at M23's exit: a stream shed twice in a row waits 2 ms, and each shed after that doubles its wait up to 64 ms, until a page of it is answered (`shed_wait`, `shoal-loadgen/src/scans.rs`) |
| **Impact** | Found by M23's quick lab passes (2026-10-31). The bench's scan driver runs two streams a shard of every member, 32 on M23's side cluster, and asks its tablets' followers first, which on the lab are titan and hyperion, ten scan pages each. A stream shed twice in a row waited 2 ms and asked again, [O139](#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered)'s wait, chosen when a page ended in about a millisecond. Under F128's pace a page takes tens to hundreds of milliseconds, so the surplus streams asked about 2,000 times a second a Zen1 member, 16 to 33 sheds a page answered. Each shed was a round trip through the member's front door and an admission check on its shard |
| **Difficulty** | Small |
| **Depends on** | nothing |
| **Blocks** | nothing; M23's exit judges a scan's cpu a partition with it |
| **Tradeoff** | A shard's freed place waits a little longer for a stream to ask it, which the other streams' waits, spread by their jitter, keep short |
| **Benchmark** | `scan/Big/none` of M23's churn round, its sheds a page and its Zen1 hosts' cpu a partition, before and after |

### O149. Larger WAL segments keep a tablet's records together four times longer

| | |
| --- | --- |
| **Rank** | ~~**to decide after M23**, as the user decided on 2026-10-31 ([the decisions](../future-work/scans/m23-exit.md#decided-with-the-user-2026-10-31)): whether `replication.segment_bytes` defaults to 40 MiB, once what a larger segment costs a node's foreground, its memory and its start is measured; W12's rate is read again at the segment it sets~~ **Applied** (2026-11-09, measured on the lab below): `replication.segment_bytes` defaults to 40 MiB, or to half of `retained_bytes` where that cannot hold two. By the user's rule, no foreground figure was disjointly worse, nothing was evicted on either side, and a restarted node caught up as fast. W12's rate is read again at it ([the scans plan](../future-work/scans/performance.md)) |
| **Impact** | Found by [M23's exit](../future-work/scans/m23-exit.md) (2026-10-31). A merge writes the partitions of one WAL segment into one block of its archive, in key order since [F121](../features/merges-in-key-order.md), so a tablet's records lie in one stretch a block, as long as a segment holds of them. `Big` loaded once and scanned with nothing beside it: at today's 10 MiB segments a Zen1 host read 10.5 partitions a device read, its 970 EVO 19.8 MiB a second at 3.81 ms of busy time a MiB, and 22.6 µs of its node's cpu a partition, 10.1 above its idle; at 40 MiB, 40 partitions a device read, 35 MiB a second at 1.95 ms, and 12.2 µs a partition, 5.2 above idle, the cluster 99,300 partitions a second against 50,600. W12's cost budget is met gross at 40 MiB and missed at 10. After an hour of X17's churn the stretches shorten where they were long and stay where they were short: at 10 MiB 10.6 partitions a device read and 22.0 µs, at 40 MiB 23.6 and 16.8 µs, 60,600 partitions a second, every figure above idle under 6 µs at 40 MiB. |
| **Difficulty** | A default, once its costs are known |
| **Depends on** | nothing |
| **Blocks** | nothing; ~~W12's cost budget at the default segment is a decision M23's exit leaves to the user~~ W12's cost is read above the idle node since 2026-10-31, held at 10 MiB segments, and W12's rate is read again at the segment this sets |
| **Tradeoff** | ~~A segment is the unit of a merge, of a replay and of the log's memory: a larger one holds four times the log in memory and in its index before it is merged, makes each merge four times larger, and takes longer to replay after a crash. None of it was measured at the exit~~ A segment is the unit of a merge and of a replay, not of the log's memory, which its cache and its index bound whatever the segment (below). A larger one makes each merge's working set four times larger and keeps up to four times the rows unevictable between merges. Measured: a node's peak resident set 12 to 22% higher under the cell and 3 to 4% higher at the preload's peak, which came within 4% of a 6 GiB node's memory, with no eviction either side; the mixed bench's update p99 1.18 times at its median, not disjoint; the cell's insert p999 under inserts alone 1.05 times, disjoint, its p99 lower |
| **Benchmark** | M23's churn round at each size, `scan/Big/none` alone; and, not run at the exit, the cell beside a scan, a node's memory and its start at 40 MiB |

**What a segment's size governs** (read from the code on 2026-11-09, before the measurement). The Tradeoff
row above has one part wrong: the log's memory does not grow with the segment. A shard's cache of its
entries is `log_cache_bytes` (16 MiB) whatever the segment, and its WAL index is sized by
`retained_entries` and the purge point. What does grow, about four times at 40 MiB:

- **A merge's working set.** A merge is one table's frames of one sealed segment
  (`tables/storage/fs/compactor.rs`, `compact_segment`). It reads them as one span of up to a segment
  ([O74](#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)), decodes every intent,
  and loads every partition they touch before it folds and writes them. Only the reads in flight are bounded
  (32), not what they hold. None of it is drawn from a budget, so it shows in the resident set, which the
  node's memory check evicts rows against every 250 ms. Each table on each shard merges the same segment.
- **Rows no eviction can free.** A row written since its segment was last merged is in no eviction list
  ([item 338](resolved/resident-floor-reserve.md)), so a shard keeps about a segment or two of rows resident
  that nothing can evict while its compactors keep up.
- **A start's replay.** A node opens every segment on disk before ready, bounded by retention rather than by
  segment size. Each group then applies from its checkpoint, which moves once its segment and every one before it is merged
  ([Resolved #260](resolved/checkpoint-in-segment-order.md)), so a node replays its active segment and every
  segment not yet merged. Nothing seals a segment on a timer, and a clean stop seals none, so a shard
  written lightly holds a partly filled segment's rows unevictable until writes fill it, and replays them at
  its next start.
- **Each step of the shard loop's segment work.** ~~Handing a sealed segment to its compactors gathers and
  sorts a table's frames on the loop in one step (`shard/groups.rs`, `sweep_segments`).~~ Handing a sealed
  segment to its compactors finds its frames 1,024 index entries a step, unsorted, past its first step from
  the loop's second inbox
  ([O200](#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)). Marking the merged
  partitions evictable is stepped 256 at a time (O159). Both stay bounded.
- **The granularity of checkpoints, purges and retention.** These move about once a merged segment, a
  quarter as often at 40 MiB and each step four times larger. A 1 GiB `retained_bytes` holds about 25
  sealed segments where it held about 100. Validation needs `retained_bytes` of at least two segments.
- **A direct WAL's prepared segment** ([F138](../features/wal-segments-written-ahead.md)): one ahead at
  `segment_bytes` plus 1 MiB, 82 MiB a shard on disk at 40 MiB against 22.

A standalone node's merge size is `intent_log_size`, a setting of its own, which this does not touch.

**Decided with the user** (2026-11-09), before the measurement. 40 MiB would become the default only if
three things held:

- **No foreground figure disjointly worse**: the cell's insert and read p99 and its rate alone, the cell
  beside a scan, and the mixed bench's operations a second and its update, insert, get and keyword p99.
- **Memory under `node_memory`**, with no more eviction passes of any cause, and no more floor checks, than
  at 10 MiB.
- **A restarted node's catch-up**: its median at 40 MiB at most twice its median at 10 MiB, and every run
  under 60 s.

If 40 MiB lost, the cause would be named and filed and the user asked before any fix.

**Measured** (2026-11-09) on the lab, the scans plan's rule for an A/B. The sides were 10 MiB (A) against
40 MiB (B), named in each side's inventory, on one build: `95b91f4f`, whose engine is `0f061065`'s, built
for znver1. Each leg ran four side-rounds a side in the order A B B A A B B A, each on a cluster bootstrapped
fresh. The nodes had 6 GiB each, buffered WALs, and every host at the `performance` governor with its tmdb
node stopped, put back after; every host matched its snapshot afterwards. The legs were
`CELL_ONLY=1 CELL_ARMS=rw50,insert100 CELL_RESTART=1`, `MIXED_ONLY=1` and `BIG_ONLY=1 AB_SIDES=1` of
`m23-lab.sh` with `AB_A_SEGMENT=10MiB AB_B_SEGMENT=40MiB`. The captures are in
`shoal-spike-scan/results/o149/`, beside each leg's report (`cell-report.md`, `mixed-report.md`,
`big-report.md`). Medians and ranges; a difference only where the ranges are disjoint:

| Leg | Figure | 10 MiB | 40 MiB | 40 / 10 | Disjoint |
| --- | --- | --- | --- | --- | --- |
| The cell alone, rw50 | inserts a second | 1,758 [1,743, 1,767] | 1,790 [1,780, 1,809] | 1.018 | yes |
| | insert p99 ms | 32.1 [32.0, 32.5] | 31.6 [31.4, 31.7] | 0.983 | yes |
| | read p99 ms | 0.758 [0.723, 0.805] | 0.754 [0.741, 0.845] | 0.994 | no |
| The cell alone, insert100 | inserts a second | 1,766 [1,763, 1,770] | 1,797 [1,790, 1,800] | 1.017 | yes |
| | insert p99 ms | 32.3 [32.1, 32.5] | 31.8 [31.8, 31.9] | 0.984 | yes |
| | insert p999 ms | 39.6 [39.2, 39.8] | 41.4 [40.4, 42.6] | 1.047 | yes |
| The cell, hyperion restarted under it | restart to caught up, s | 4.99 [3.98, 6.88] | 4.96 [4.28, 5.28] | 0.995 | no |
| | insert p99 ms | 41.9 [41.3, 42.3] | 34.5 [33.4, 36.0] | 0.824 | yes |
| | read p99 ms | 3.61 [3.52, 3.72] | 3.59 [3.52, 3.83] | 0.995 | no |
| | inserts refused | 61 [43, 73] | 54 [50, 58] | 0.877 | no |
| Memory | evictions of any cause, floor checks | none | none | - | - |
| | peak resident MiB in the cell's arms, titan | 1,522 [1,500, 1,539] | 1,718 [1,696, 1,745] | 1.129 | yes |
| | the same, europa | 1,564 [1,542, 1,577] | 1,915 [1,834, 1,971] | 1.224 | yes |
| | peak resident MiB in Big's preload, titan | 5,558 [5,555, 5,575] | 5,745 [5,709, 5,786] | 1.034 | yes |
| | the same, europa, of 6,144 | 5,643 [5,608, 5,654] | 5,868 [5,851, 5,883] | 1.040 | yes |
| | WAL segments a node holds, mean | 120 [119, 121] | 33 [33, 33] | 0.27 | yes |
| The mixed bench | operations a second | 90,670 [84,463, 97,267] | 97,539 [85,922, 113,774] | 1.08 | no |
| | get p99 ms | 46.4 [41.9, 51.1] | 39.2 [34.5, 40.5] | 0.844 | yes |
| | keyword p99 ms | 53.9 [51.5, 58.9] | 48.1 [41.0, 50.3] | 0.892 | yes |
| | update p99 ms | 486 [286, 645] | 575 [395, 744] | 1.18 | no |
| | insert p99 ms | 487 [288, 639] | 576 [392, 746] | 1.18 | no |
| | the load's seconds | 52 [51, 59] | 53 [51, 56] | 1.02 | no |
| The cell beside a scan of `Big` | inserts a second | 1,657 [1,651, 1,663] | 1,703 [1,685, 1,705] | 1.028 | yes |
| | read p99 ms | 3.39 [3.35, 3.42] | 3.25 [3.23, 3.30] | 0.958 | yes |
| | insert p99 ms | 34.1 [34.0, 34.4] | 32.7 [32.5, 33.9] | 0.959 | yes |
| The cell after a restart, `Big` on disk | read p99 ms | 4.01 [3.70, 4.26] | 3.61 [3.60, 3.68] | 0.900 | yes |
| `Big` scanned alone | the cluster's partitions a second | 29,500 [25,800, 40,400] | 69,600 [65,800, 83,700] | 2.36 | yes |
| | MiB a second a Zen1 host's 970 EVO | 13.9 [13.0, 14.5] | 26.7 [25.8, 26.9] | 1.92 | yes |
| | partitions a device read, Zen1 hosts | 9.83 [9.82, 9.84] | 37.5 [37.4, 37.7] | 3.81 | yes |
| | a Zen1 host's node cpu µs a partition, gross | 56.2 [55.1, 59.0] | 28.2 [27.8, 28.7] | 0.503 | yes |
| A loaded cluster restarted | to every member up, s | 12.0 [11.3, 13.7] | 13.0 [9.0, 15.7] | 1.08 | no |

**What it says.** Every clause holds:

- **No figure the rule names was disjointly worse.** Several were disjointly better: the cell's inserts
  alone, the cell beside a scan, the cell's reads after a restart, the mixed bench's get and keyword p99,
  and the inserts' p99 through a node's restart. The one disjoint loss is the cell's insert p999 under
  inserts alone, 1.8 ms on 39.6, with its p99 lower. The mixed bench's update and insert p99 rose 1.18 times
  at their medians, the direction round 14 saw, with the ranges overlapping by most of their width.
- **Nothing was evicted and no check found a node past its floor**, at either size, in any leg. A node
  held more: 12 to 22% more at its peak under the cell, and 3 to 4% more at the preload's peak, which at
  40 MiB came within 4% of the nodes' 6 GiB.
- **A node restarted under the cell was caught up in five seconds at either size.**

A scan reads four times as many partitions a device read and twice the bytes a second of its share, at half
the cpu a partition, which is what O149 was filed for.

**How a restart was timed.** By `reconfigure --force` on hyperion inside the cell's measured window, which
stops the node with SIGTERM, starts it, and waits until the node itself has every shard and group up, admits
writes, ~~lags its leaders by nothing~~ reports no lag of its own (a copy is told of a commit only by its
leader, so this need not have meant it caught up, and the five seconds are the wait's, not a measured catch-up;
since [Resolved #483](resolved/upgrade-judged-against-the-others.md) the wait judges the node against the other
members' copies instead)
and installs no snapshot (shoaladm's rule since
[Resolved #137](resolved/upgrade-waits-for-groups.md)). The bench's `kill` event was not used, for two
reasons. The bench never takes a node of an attached cluster down. And its catch-up reads the lag a member
that stayed up reports, where a node whose groups are still starting reads as none
(item 379, since [resolved](resolved/bench-catch-up-on-the-victim.md) with item 209, the node itself judged against the
other members' copies). A clean stop seals and
merges nothing, so the restarted node replays what a killed one would.

**As built** (2026-11-09). `DEFAULT_SEGMENT_BYTES` is 40 MiB (`server/conf/cluster.rs`), and every path
that opens a WAL reads the size through `Replication::segment_bytes()`: the shard, the rehome and a
survivor's recovery. `segment_bytes` is now an `Option`.

- **A node that names none** keeps 40 MiB where `retained_bytes` holds two of them. Otherwise it keeps half
  of `retained_bytes` in whole mebibytes, never under one, and says so once at its start. A node that set
  its budget for the old default's segments, as the deploy render's own test does at 32 MiB, would otherwise
  be refused at its next start.
- **A segment a node names** is kept and refused past half its budget, as before.

`an_unnamed_segment_fits_its_retention_budget` holds both. A node with segments of the old size on disk
replays them as they are and grows new ones at the new size: nothing on disk records a segment's size.

### O150. A merge reads the archived record of every partition an insert replaces whole

| | |
| --- | --- |
| **Rank** | ~~**after M23**, optional.~~ Found by reading the merge path while [item 351](resolved/the-cells-fall-is-the-drives.md) was planned (2026-11-01). ~~**Built** (2026-11-08), to be measured on the lab~~ **Applied** (2026-11-08, measured on the lab below): a merge reads an unsorted partition's archived record only when the first intent it folds for it is an update or a conditional write. The cell overwriting archived rows read 0.97 device reads an insert on the Zen1 hosts before and 0.028 to 0.036 after, disjoint. A table that declares an order reads it too for every partition the merge deletes, to learn the entry it removes ([Resolved #436](resolved/order-index-follows-its-merges.md), 2026-11-22): a live row's encoding is its key's, so an insert or an update needs none |
| **Impact** | Argued, with a figure beside it. Before it folds a segment's intents, a merge reads the archived record of every partition the map names among them, 32 at a time ([O74](#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)) (`load_partitions_for_intents`, `tables/storage/fs/compactor.rs`). A persistent unsorted table's plain insert replaces its partition whole: `apply_intents` (`tables/persistent/unsorted.rs`) sets the partition anew on `UnsortedIntents::Insert`. So for a partition whose first intent in the job is a plain insert, the record read is thrown away. M23's controls overwrite rows archived before a restart, and on the Zen1 hosts they read 1.5 to 1.9 device reads an insert. The arms beside them, which insert new rows, read 0.22 to 0.29. How much of that difference is the merge's read is not measured. On a 970 EVO those reads share the device with the WAL's flushes |
| **Difficulty** | S |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A partition is read only when an intent needs it: a conditional write, an update, or an update after a delete. Where a fold starts then depends on the kind of each partition's first intent, and every table kind's `apply_intents` would have to say which. A sorted table's insert adds a row to its partition and does not replace it |
| **Benchmark** | M23's control round (the cell overwriting archived rows): its device reads an insert and its insert p99, before and after |

**As built** (2026-11-08). `IntentReadSupport::replaces_whole` names the intents whose fold leaves
nothing of a partition's archived copy: an unsorted table's plain insert and delete, and nothing of
a sorted table's, whose insert adds a row. `load_partitions_for_intents`
(`tables/storage/fs/compactor.rs`) still looks up every partition's old chain, which its write hands
the map to retire and count, and reads only those whose first folded intent needs the copy; a long
job's report counts the rest as `skipped`. A conditional write never replaces its partition whole,
even one whose write is an insert, since it is judged against the row the fold holds. Every fold
that begins with an insert or a delete, followed by up to three updates, deletes, inserts and
conditional writes, ends with the same row, verdict and counts over the archived copy as over none
(`an_unsorted_fold_from_an_insert_or_delete_needs_no_archive_copy`). Item 166's row, which reached a
merge's read of a corrupt record with an insert, failed on this tree with *the merge's corrupt record
never quarantined its copy*; it now reaches it with an update over a resident copy the fixture's
fault keeps (`CORRUPT <table> <key> kept`), and
`a_plain_insert_over_a_corrupt_record_merges_without_reading_it` holds the new half
([Resolved #166](resolved/segment-compaction-corrupt-loop.md)).

**Measured** (2026-11-08) on the lab, the scans plan's rule for the box: before (`d6610b09`) against after
(`535837d8`), four rounds a side in the order A B B A A B B A, each on a cluster bootstrapped fresh, the
Zen1 hosts at the `performance` governor (`REWRITE_ONLY=1` in `m23-lab.sh`, `ab-report.py rewrite`,
`shoal-spike-scan/results/o150/`). A round preloads the first 100,000 rows of the rounds' cell, restarts
so every row starts from its archives, then runs rw50 on the cell, whose feed inserts the same 100,000
keys again, so every insert overwrites a row archived; warmed 100 s past the 970 EVO's change of flush
and measured 120 s. Medians and ranges:

| Figure | Before | After | After / before | Disjoint |
| --- | --- | --- | --- | --- |
| titan's device reads an insert | 0.966 [0.964, 0.974] | 0.0278 [0.0274, 0.0282] | 0.029 | yes |
| hyperion's device reads an insert | 0.975 [0.972, 0.982] | 0.0358 [0.0355, 0.0361] | 0.037 | yes |
| titan's node cpu ms an insert | 0.534 [0.529, 0.565] | 0.510 [0.506, 0.527] | 0.956 | yes |
| hyperion's node cpu ms an insert | 0.542 [0.524, 0.563] | 0.523 [0.519, 0.646] | 0.965 | no |
| inserts a second | 1,695 [1,681, 1,710] | 1,706 [1,698, 1,712] | 1.006 | no |
| insert p99 ms | 33.6 [33.4, 34.5] | 33.6 [33.2, 34.1] | 0.999 | no |
| read p99 ms | 0.823 [0.749, 0.829] | 0.775 [0.747, 0.898] | 0.942 | no |

So nearly every device read an overwrite cost was its merge's read of the record it replaced, and the
merge now skips it: a Zen1 drive reads about one record a thousand inserts where it read one an insert.
The cell's rate and tails did not move, since its writes are bound by the WAL's flushes on these drives
([O151](#o151-a-zen1-nodes-wal-syncs-are-bound-by-its-970-evos-flushes-once-the-drive-is-loaded)), not by
its reads; what the reads saved is the drive's time beside them and a little cpu.

### O151. A Zen1 node's WAL syncs are bound by its 970 EVO's flushes once the drive is loaded

| | |
| --- | --- |
| **Rank** | ~~**after M23**, optional.~~ Found by [item 351](resolved/the-cells-fall-is-the-drives.md)'s run (2026-11-01). **Probed** (2026-11-08): on titan's loaded 970 EVO one flush covering five writers' direct writes committed 2.3 times what their own buffered syncs did, disjoint, so the user's rule builds F60's `direct` and `shared` modes as an opt-in `cluster.replication.wal_mode`, buffered unless set. **Built** (2026-11-08) as [F138](../features/wal-segments-written-ahead.md), ~~to be A/B'd on the lab against buffered on the cell alone and the mixed bench~~ A/B'd on the lab against buffered. **On the cell alone** (2026-11-09) shared inserted 1.94 times as many rows a second at 0.59 times the insert p99, disjoint; its reads, at twice the rate in the cell's closed loop, had 1.65 times the read p99. ~~The mixed bench decides with it~~ **On the mixed bench** (2026-11-09) shared ran 0.67 times the operations a second at 2.15 times the write p99, and `direct` 0.86 times at 2.26, each tail disjoint. Neither wins it, so O151 is **measured, not taken as the default**: `buffered` stays the default and F138 an opt-in, as the user's rule has it |
| **Impact** | Measured on the lab. Under M23's cell alone (about 2,470 inserts a second through three nodes at factor 3), each Zen1 node's five shards synced their WALs about 592 times a second, one device flush each, at 0.82 ms a flush: 0.49 s of every second. About 75 s into the cell's synced writes the 970 EVO's flush went to 2.83 ms ([X6](../object-storage/device-store-ssd.md#two-things-about-the-labs-970-evos)'s loaded state), and the drive then gave 324 a second, 0.92 s of every second. A WAL batch's write and sync went from 6.1 to 13.2 ms, its appends from 3.96 to 4.35, and the cell's inserts from 2,471 to 1,454 a second. Each shard's writer flushes for itself, so the drive completes five flushes where one covers the same writes |
| **Difficulty** | M |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | [F60](../features/shared-wal-flush.md) built one flush a device for every shard whose WAL was on it, and withdrew it in round 14: under the mixed bench then, the lab's devices were not bound by the WAL's syncs, and a shared flush made the write tail worse. Under the cell, in the drive's loaded state, they are. A shared flush makes every shard's commit wait for the slowest batch beside it, and a segment it covers must hold no unwritten extent, as F60's `direct` mode made sure |
| **Benchmark** | M23's cell alone for 200 s with every host sampled (`FALL_ONLY=1 sh shoal-spike-scan/results/m23-lab.sh start`, `m23-fall-report.py`): inserts a second, flushes a second and ms a flush after the step, before and after |

**Probed** (2026-11-08, decided with the user: the shared mode is built only if it beats each shard's own sync
with disjoint intervals in the drive's loaded state). `shoal-spike/results/o151-flushprobe.py`, run on titan by
`o151-lab.sh` with its node stopped and its governor at `performance`, both put back: five writer processes
pinned to the shards' cpus, each writing 8 KiB at a time and making each write durable as fast as it can, three
ways, each warmed 100 s past the drive's change of flush and measured 60 s, the whole NVMe's flushes counted
around the measured window, four rounds, the order rotating (`shoal-spike/results/o151/`). *Buffered* is today's
WAL: appends to a growing file through the page cache and the writer's own `fdatasync`. *Direct* is F60's:
`O_DIRECT` overwrites of the whole blocks a batch touches in a file written and synced before the run, and the
writer's own `fdatasync`. *Shared* is the same writes made durable by one flusher's `fdatasync` begun after the
write completed, one flush in flight at a time.

| Way | Commits a second, median [range] | Flushes a second | p50 ms | p99 ms, median [range] |
| --- | --- | --- | --- | --- |
| Buffered, own sync | 374 [371, 386] | 374 | 13.8 | 20.1 [19.8, 20.4] |
| Direct, own sync | 819 [805, 851] | 819 | 4.3 | 14.4 [12.4, 14.6] |
| Direct, one flush shared | 850 [788, 905] | 342 | 6.1 | 11.0 [9.8, 12.1] |

Both direct ways beat the buffered one with disjoint intervals, so the rule is met. Most of the gain is the
writes, not the sharing: an overwrite inside written extents changes no metadata, so its sync is a flush and
nothing else, where an append's grows the file. Sharing the flush gave the device 2.4 times fewer flushes for the
same commits, the same commits a second as each writer's own (the ranges overlap), and a p99 below every round of
direct's own (9.8 to 12.1 ms against 12.4 to 14.6). The cell and the mixed bench decide whether either becomes the
default, which stays buffered unless both win.

**The cell alone** (2026-11-09). F138's build (`1f38a298`) on both sides, side A's WALs buffered and side B's
shared, eight side-rounds in the order A B B A A B B A. Each was a cluster bootstrapped fresh, the cell's first
100,000 rows preloaded, then rw50 and insert100, each warmed 100 s past the drive's change of flush and measured
120 s, every member's figures read each second (`CELL_ONLY=1 CELL_ARMS=rw50,insert100 AB_A_WAL=buffered
AB_B_WAL=shared` in `m23-lab.sh`, `cell-ab-report.py`, `shoal-spike-scan/results/o151-ab/`). The first try was
stopped in its second round by the cell's wrap guard: shared inserted about 6,900 rows a second, which runs past
M23's cell of 1,100,000 rows inside an arm. So the rounds were run again on a cell of 2,100,000 rows (its first
1,100,000 M23's) in a dataset folder of its own. Medians and ranges:

| Figure | Buffered | Shared | Shared / buffered | Disjoint |
| --- | --- | --- | --- | --- |
| rw50, inserts a second | 3,523 [3,476, 3,547] | 6,837 [6,783, 6,915] | 1.94 | yes |
| rw50, insert p99 ms | 17.2 [17.1, 17.3] | 10.2 [10.1, 10.6] | 0.59 | yes |
| rw50, reads a second | 3,522 [3,475, 3,546] | 6,842 [6,787, 6,917] | 1.94 | yes |
| rw50, read p50 ms | 0.215 [0.214, 0.216] | 0.223 [0.221, 0.229] | 1.04 | yes |
| rw50, read p99 ms | 0.956 [0.921, 0.983] | 1.58 [1.47, 1.63] | 1.65 | yes |
| insert100, inserts a second | 3,567 [3,532, 3,589] | 6,873 [6,061, 6,959] | 1.93 | yes |
| insert100, insert p99 ms | 17.6 [17.5, 17.7] | 11.1 [10.8, 14.2] | 0.63 | yes |
| titan's MiB written a second, rw50 | 13.8 [13.7, 14.0] | 32.1 [32.0, 32.2] | 2.32 | yes |

Shared doubled the cell's writes and cut their tail by two fifths. The cell is a closed loop at a bundle of one, so
its reads ran at twice the rate too. Their p99 rose 1.65 times, but that is not a read made slower at the same load:
a node served twice the work on the same cores. The Zen1 hosts wrote 1.15 to 1.20 times the bytes an insert (4.1 to
4.3 KB buffered, 4.9 shared), since a direct mode writes a batch's partial block again (F138's Limitations).
europa's Optane wrote 0.93 to 0.94 times. Every node held about 1.55 times the memory at the end, because the cell
keeps every row it inserts and shared inserted twice as many. The NVMe's flushes were not counted: the run went
from a copy of the lab script without its sampler beside it, so no round's sampler started. The bytes written are
each capture's device counters. On the cell, shared wins on writes, and the mixed bench decides with it.

**The mixed bench** (2026-11-09). F138's build (`1f38a298`) on both sides, eight side-rounds in the order A B B A A B B A. Each was a
TMDB side cluster on `tmdb_cluster.yaml`'s hosts, cores and commit delays, bootstrapped fresh in its side's
mode, then the whole csv loaded (1,188,548 movies, about 55 s) and 120 s of the loader's `drive` at its
default mix (gets 70, keywords 15, updates 10, inserts 5; eight workers, 128 queries each in flight), every
host's whole NVMe sampled each second (`MIXED_ONLY=1` in `m23-lab.sh`, `mixed-ab-report.py`). This is round
14's bench, which [F60](../features/shared-wal-flush.md) lost on. The bench begins about 55 s into the load's
synced writes and so crosses the 970 EVO's change of flush early in its 120 s. Shared against buffered first
(`shoal-spike-scan/results/o151-mixed/`), medians and ranges:

| Figure | Buffered | Shared | Shared / buffered | Disjoint |
| --- | --- | --- | --- | --- |
| the bench's operations a second | 66,930 [59,893, 73,046] | 44,522 [42,439, 57,941] | 0.67 | yes |
| gets a second | 46,853 [41,928, 51,130] | 31,161 [29,703, 40,565] | 0.67 | yes |
| get p99 ms | 47.7 [44.3, 54.0] | 40.6 [38.0, 49.0] | 0.85 | no |
| keyword p99 ms | 59.1 [57.4, 65.6] | 53.5 [51.0, 62.5] | 0.91 | no |
| update p99 ms | 1,270 [1,176, 1,378] | 2,738 [1,879, 2,933] | 2.16 | yes |
| insert p99 ms | 1,270 [1,180, 1,377] | 2,733 [1,882, 2,949] | 2.15 | yes |
| the load's seconds | 53.5 [50, 54] | 55.5 [53, 60] | 1.04 | no |
| hyperion's flushes a second, the bench | 526 [519, 532] | 790 [697, 825] | 1.50 | yes |
| titan's flushes a second, the bench | 429 [342, 533] | 523 [355, 708] | 1.22 | no |

Shared lost the bench. It ran two thirds of buffered's operations a second, and its writes' p99 was more than
twice buffered's, both disjoint. Its writes' p50 was lower (5.9 to 7.1 ms against 14.8 to 18.5). Two of its
rounds shed writes from a group's full log queue, and one of those gave some up at their deadline; no buffered
round did either. Its reads' tails were lower only because there were fewer of them. The probe had put most of
O151's gain in the direct writes rather than the sharing, so `direct` against buffered was run the same way
next (`shoal-spike-scan/results/o151-mixed-direct/`):

| Figure | Buffered | Direct | Direct / buffered | Disjoint |
| --- | --- | --- | --- | --- |
| the bench's operations a second | 76,770 [67,731, 84,250] | 66,102 [56,548, 71,356] | 0.86 | no |
| get p99 ms | 48.0 [46.6, 51.0] | 39.2 [37.6, 41.7] | 0.82 | yes |
| keyword p99 ms | 55.4 [52.0, 59.6] | 51.2 [46.6, 52.9] | 0.92 | no |
| update p99 ms | 823 [671, 1,106] | 1,846 [1,652, 3,070] | 2.24 | yes |
| insert p99 ms | 818 [666, 1,107] | 1,847 [1,645, 3,023] | 2.26 | yes |
| the load's seconds | 55 [54, 58] | 56.5 [51, 61] | 1.03 | no |
| titan's flushes a second, the bench | 292 [284, 316] | 513 [466, 559] | 1.75 | yes |
| hyperion's flushes a second, the bench | 292 [287, 492] | 503 [472, 807] | 1.73 | no |

Direct lost the bench's write tail too, at 2.26 times buffered's, disjoint, though its operations a second
overlap buffered's. One of its rounds shed writes as shared's did. Under the bench's thousand writes in flight, each direct mode reached the Zen1 hosts'
NVMe as more flushes a second than buffered's syncs did; why is not measured here. Buffered's own figures
moved between the two runs (66,930 and 76,770 operations a second), which is why each mode is read only
against the buffered rounds beside it. Neither mode wins the mixed bench, so by the user's rule `buffered`
stays the default. [F138](../features/wal-segments-written-ahead.md) stays an opt-in for a node whose writes
are few at a time, as the cell's are.

### O152. A step's own cpu read only past its bound

| | |
| --- | --- |
| **Rank** | ~~**after M23**, optional.~~ Found while [F130](../features/loop-steps-by-kind.md) was built (2026-11-01). ~~**Built** (2026-11-08), to be measured on the lab: the stop's read only past the bound, for one step in eight, or for an encode step that teaches~~ **Measured, not taken** (2026-11-08), and reverted: on the lab it left the stop's read out of 0.13 steps a partition of a `Keyword` scan, about 32 µs of the cluster's cpu a second, and nothing the scan, the cell or the nodes' cpu read moved past its noise. It would have made every short step's own cpu an estimate from one in eight, so every stop reads its cpu again, as F130 built it |
| **Impact** | Measured on the lab. F130 reads a thread's cpu clock (`CLOCK_THREAD_CPUTIME_ID`) at the start and the stop of every step a walk page holds its loop for, a system call each: 0.62 µs a read on titan and hyperion, 0.45 on europa, so 1.25 µs a step on a Zen1 host, 2.5% of the 50 µs an encode step is sized to. Only a step past 100 µs by the wall needs its own cpu to be judged: reading the stop's cpu only then would halve it, to 0.62 µs a step |
| **Difficulty** | S: `StepClock::stop` takes the bound, and reads the cpu only past it |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Every shorter step's own cpu goes unread, so `all.cpu_ns` would count a short step's wall as its cpu, or be dropped, and the mean step's own cpu that item 350's attribution reads against the long steps' would be gone. ~~Not taken while that attribution needs it.~~ Item 350's attribution is done ([Resolved #350](resolved/encode-copy-deadline.md), 2026-11-01), and it read exactly that: its long steps' rows and cpu a row against every step's. Not taken while [item 353](resolved/capture-allocations.md)'s attribution may need it. The start's read cannot be saved: a step's length is known only at its stop. Item 353's counters of a long step's page faults and switches (2026-11-01) are read this way already, at every start and at the stop only past the bound, since no figure reads a short step's |
| **Benchmark** | The scan class's steps past 100 µs and W12's cost a partition on M23's rounds again, a node's clock read both ways; and the read's own cost (`clock_gettime` against `Instant::now`, two million reads pinned to a core) |

**As built** (2026-11-08), and reverted once measured (below). The tradeoff this entry named, every shorter step's own cpu gone and with it
the mean step's that item 350's attribution read, is met by a sample: one step in eight of each kind has
its own cpu read whatever its length (`StepFigures::sampled`), the first among them, so a kind's mean
own cpu is `sampled.cpu_ns / sampled.wall_ns` of `all.wall_ns`, unbiased by length. Item 350's learning
needs every teaching encode step's own cpu, which `EncodeCosts::teaches` names before the clock stops,
so those are read too (`CpuRead::Always`). A step neither long, sampled nor teaching has its cpu unread
(`StepSample::cpu_unread`) and counts nowhere its cpu would, never as its wall; `StepTotals::cpu_steps`
counts the read ones, zero in a figure from before it. A step that did not ask has its cpu read after the
wall when it passes the bound, clamped to it. `m23-report.py` reads the mean from the sample and
`m23-i353-report.py` its exposure. The saving is 0.62 µs of a step's 1.64 µs of system calls on a Zen1
host, on seven in eight of the short steps that do not teach: since
[F137](../features/encode-steps-together.md) most encode steps of small partitions teach, so it falls
mostly on captures.

**Measured** (2026-11-08) on the lab, the scans plan's rule for the box: before (`ac47a329`) against after
(`e7978d43`), four rounds a side in the order A B B A A B B A, each a round's preload and its `Keyword`
capture, the cell beside a full scan of `Keyword` written into by X16's paced stream, on a cluster
bootstrapped fresh, the hosts at the `performance` governor (`KEYWORD_ONLY=1 AB_SIDES=1` in `m23-lab.sh`,
`ab-report.py keyword`, `shoal-spike-scan/results/o152/`). Medians and ranges of the four, every member's
figures over the arm:

| Figure | Before | After | After / before | Disjoint |
| --- | --- | --- | --- | --- |
| `Keyword`'s partitions a second | 396 [305, 408] | 334 [266, 458] | 0.84 | no |
| node cpu ms a 1,000 partitions, the cell's beside it | 18,650 [17,910, 21,390] | 20,190 [17,740, 22,290] | 1.08 | no |
| scan steps past 100 µs | 8 [6, 9] | 7 [5, 14] | 0.88 | no |
| encode steps a resident partition | 0.77 [0.61, 0.84] | 0.76 [0.64, 0.91] | 0.98 | no |
| encode wall µs a resident partition | 17.7 [11.9, 20.3] | 17.6 [12.9, 22.7] | 1.00 | no |
| the cell's inserts a second over the scan | 1,581 [1,562, 1,606] | 1,554 [1,542, 1,602] | 0.98 | no |
| the cell's read p99 ms over the scan | 5.02 [4.89, 5.28] | 5.34 [4.81, 5.44] | 1.07 | no |

After, a scan arm read the stop's cpu for 12.5% of its captures, the sampled eighth, and for 39 to 57% of
its encode steps, the sampled, the long and those that taught their table's cost: since F137 a step's rows
allowance ends most `Keyword` steps, and such a step teaches. That left out 0.066 reads a partition at
captures and 0.061 at encode steps, about 0.08 µs of cpu a partition at titan's 0.63 µs a read, or 32 µs of
the cluster's cpu a second at the scan's 400 partitions a second, against 18.7 ms of the nodes' cpu a
partition. No figure the lab reads could show that, and none moved past its noise: after's medians of the
scan's rate and the nodes' cpu were 0.84 and 1.08 times before's, the ranges overlapping, and round 6, an
after round, had the best rate of all eight.

By the rule, a change no figure separates is kept only if it removes work and loses no figure. This one
removed a little, but it made every short step's own cpu, `all.cpu_ns`, an estimate from one step in eight,
and it added a lookup of a table's cost to every encode step before its stop. The lab met that loss at
once. The fetch slimmed the after rounds' captures with before's build, which knows neither `sampled` nor
`cpu_steps`, so those copies read the unread steps' cpu as nothing. The counts above are from the raw
captures, and the after rounds were slimmed again by their own build. So it is not taken. `StepClock::stop`
reads the thread's cpu at every stop again, as F130 built it, and `m23-report.py` and `m23-i353-report.py`
still read the sample in a capture from a build that kept one.

### O153. Always-on measuring logic behind a feature flag, measured

| | |
| --- | --- |
| **Rank** | ~~**after M23**, optional.~~ Filed at the user's request while [item 353](resolved/capture-allocations.md)'s counts were planned (2026-11-01). **Inventoried, its costs measured and its two cheap fixes built** (2026-11-08); ~~the A/B of a build with every candidate figure stubbed against one with them follows on the lab, and a feature is built only if it shows a difference and the user decides for it~~ the feature **measured, not taken** (2026-11-09): a build with every candidate figure stubbed out moved nothing the cell, a scan or the nodes' cpu read past its noise, so no figure is compiled out and the two fixes stand |
| **Impact** | Not measured. Every figure a node keeps always on adds a small cost to a hot path, each judged alone and found small: [F130](../features/loop-steps-by-kind.md)'s thread cpu clock, two system calls a step, 1.25 µs a step on a Zen1 host; item 353's `getrusage(RUSAGE_THREAD)`, one more a step, 0.40 µs; and the counters a query, a write or an object operation bumps on its way, among them [F99](../features/strong-read-rounds.md)'s rounds, [F104](../features/memory-in-a-capture.md)'s evictions, [F108](../features/object-work-in-flight.md)'s object work in flight and item 291's apply waits. Many costs of about a microsecond could add up to something a node's foreground or a scan's cost shows. The question is whether their sum is worth compiling out of a product build behind one feature, as `hotpath` and `stage-profile` are, kept in the lab's and the fixture's builds |
| **Difficulty** | Moderate: first an inventory of every always-on measurement on a query's, a step's and an object operation's path, each with its cost an operation measured on europa and a Zen1 host; then, if the sum is worth it, one feature that compiles them to nothing; then an A/B |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A product node's figures and captures lose what is compiled out, so a defect met in production carries no evidence and its first lab run has to be on another build; two builds to test, the fixture rows that read the figures run only under the feature; and the lab's evidence comes from a build that is not the one shipped. Cheaper first: read a figure only where it is judged ([O152](#o152-a-steps-own-cpu-read-only-past-its-bound)'s kind), or sample it |
| **Benchmark** | The cell's p99 and inserts a second, and W12's cost a partition beside a scan, on a node built with the figures in and out, ABBA on M23's side cluster; and the inventory's own costs an operation, each read pinned to a core |

**The inventory** (2026-11-08) is on [the observability page](../operations/observability.md#always-on-figures-and-what-they-cost),
each primitive timed by `shoal-spike figures` (`shoal-spike/results/o153/`). On europa a step's clock reads
cost 456 and 345 ns, a wall read 16.5, a relaxed add 1.5; on titan 631, 410, 26.0 and 8.4. What a path pays
is about 1.3 µs a walk step on europa and 1.7 on a Zen1 host (0.8 and 1.1 a short step whose cpu went unread under
O152, measured and not taken),
and about 0.1 µs a query, a replicated write or an object operation. Two figures were fixed with no evidence lost: `count_op` made two strings an object operation
by its owned keys, 21.3 ns on europa and 49.4 on titan, and finds them by name since, 6.2 and 17.4;
`served_on` took a system call, a lock and an insert every object store request for two tests, 3.8 and
18.6 ns, and is kept since only while `faults::track_served_on` asks for it, 0.2 and 0.4.

**Measured** (2026-11-09) on the lab, the scans plan's rule for the box: A5's build (`10225859`) against a
spike of it with every candidate figure stubbed out (branch `o153-stubbed`, `bd60ab6a`, never merged). The
spike compiles to nothing a step's kernel counters (`getrusage` at a step's start and at a long one's stop),
a capture's part clock, the query meter's arrival, answer and bytes, F99's round timings, item 291's apply
waits and F41's strong read waits. A step's own cpu reads stay in both sides, since an encode step's cost a
row is learned from them. Four rounds a side in the order A B B A A B B A, each a round's preload and its
`Big` capture on a cluster bootstrapped fresh, the hosts at the `performance` governor (`BIG_ONLY=1
AB_SIDES=1` in `m23-lab.sh`, `ab-report.py big`, `shoal-spike-scan/results/o153/`). Medians and ranges of
the four:

| Figure | With the figures | Stubbed | Stubbed / with | Disjoint |
| --- | --- | --- | --- | --- |
| the cell's inserts a second beside the scan | 1,558 [1,527, 1,579] | 1,541 [1,530, 1,558] | 0.99 | no |
| the cell's read p99 ms beside the scan | 4.29 [3.98, 4.58] | 4.37 [4.11, 4.50] | 1.02 | no |
| `Big` alone, partitions a second | 29,320 [28,600, 29,670] | 28,550 [26,590, 38,630] | 0.97 | no |
| node cpu ms a 1,000 partitions, `Big` alone | 166.1 [162.9, 167.3] | 170.2 [126.9, 179.7] | 1.02 | no |

Nothing moved past its noise, and where the medians moved at all the stubbed side's were the worse. What
the inventory priced, about 0.1 µs a query or a replicated write and 0.4 µs a step's kernel counters on a
Zen1 host, is far below what the lab can read beside a scan whose partition costs the nodes 166 µs of cpu.
One stubbed round read 38,630 partitions a second, the best of the eight, and another 26,590, the worst. By
the user's rule a feature that compiles figures out is built only if this A/B shows a disjoint, material
difference, so none is: every figure stays in every build, the lab's evidence stays the shipped build's,
and the two fixes above are kept as work removed with no figure lost.

### O154. A capture's view allocates nothing on the loop

| | |
| --- | --- |
| **Rank** | ~~**after M23**, optional.~~ Filed when [item 353](resolved/capture-allocations.md)'s fix closed (2026-11-02), decided with the user. ~~**Built** (2026-11-08) as [F136](../features/capture-allocates-nothing.md), to be measured on the lab~~ **Applied** (2026-11-08) as [F136](../features/capture-allocates-nothing.md), measured on the lab below: a warmed capture's step asks the allocator for nothing. The Zen1 hosts' long `Big` captures fell from 21 in 36,428 to 1 in 35,992, not disjoint round by round, kept as work removed with no figure lost |
| **Impact** | Measured as what is left: after item 353's fix the Zen1 hosts' `Big` captures pass 100 µs on their own cpu 11.4 times a 10,000, against `Keyword`'s 0.6, and 39 of those 65 are held by their view, 26 by its copy of the delta's entries and 13 by its run cursors, with the same 9 or 10 entries and 2 or 3 runs as every capture (`shoal-spike-scan/results/m23-i353f-fixed/`). Each is an allocator event, not the view's work: a capture's view still allocates four times on its shard's loop, the delta's copy, its ranges shared by the cursors, its sources and the merge's heads, and the page around it twice more. A view that allocates nothing would leave the allocator's slow paths out of the step altogether |
| **Difficulty** | Moderate: the delta a view reads kept as a snapshot it can share rather than copy (a persistent map, or the delta's entries in an `Rc` slice made again only when it changes), and a scan's cursors and merge made at its first read off the loop; the index's invariant that a scan sees the map as it stood when it began kept by the snapshot |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A shared snapshot makes every write to the delta pay for it, a copy on write or a persistent map's nodes, where today only a scan's start pays; and a cursor made off the loop must take the runs as they stood at the scan's start, never as they stand at its first read |
| **Benchmark** | M23's exit rounds on the Zen1 hosts, the long `Big` captures a 10,000 by the part that held them (`m23-report.py`'s captures by their parts), against item 353's confirmation, and the cell's inserts a second beside them |

**As built** (2026-11-08), [F136](../features/capture-allocates-nothing.md). Of the two ways this entry
named, the second: the delta's copy stays at the scan's start, which a page's view of the map as it
stood needs, and goes into a buffer its thread kept from an ended scan; the delta's values are
`Rc<Change>`, so the copy takes counts and never clones a chain's pieces or fragments on the loop; the
runs are taken by their `Rc` and their cursors and merge made at the first read; the range is held
inline; and the capture's keys, its captured partitions and its page's reader figures come from buffers
its thread kept or are made with its first wave. In process, a capture and a scan's start that made 2
and 4 allocations, 405 with 200 chained delta entries, make none warmed. A shared snapshot of the whole
delta was not built: every compactor commit would have paid for it on the loop's thread.

**Measured** (2026-11-08) on the lab, the scans plan's rule for the box: before (`535837d8`) against after
(`270a1000`), six rounds a side in the order A B B A A B B A A B B A, each a round's preload and its `Big`
capture on a cluster bootstrapped fresh, the hosts at the `performance` governor (`BIG_ONLY=1 AB_SIDES=1` in
`m23-lab.sh`, `ab-report.py big`, `shoal-spike-scan/results/o154/`). Medians and ranges of the six:

| Figure | Before | After | After / before | Disjoint |
| --- | --- | --- | --- | --- |
| Zen1 captures past 100 µs on their own cpu a 10,000, `Big` alone | 7.26 [0, 8.64] | 0 [0, 1.67] | 0 | no |
| of those, held by their view, a 10,000 | 2.49 [0, 6.31] | 0 [0, 0] | 0 | no |
| `Big` alone, partitions a second | 30,280 [27,360, 41,600] | 29,350 [26,920, 46,200] | 0.97 | no |
| node cpu ms a 1,000 partitions, `Big` alone | 158.7 [117.6, 176.4] | 164.6 [106.8, 173.0] | 1.04 | no |
| the cell's inserts a second beside the scan | 1,605 [1,586, 1,621] | 1,610 [1,566, 1,616] | 1.00 | no |
| the cell's read p99 ms beside the scan | 3.64 [3.56, 3.93] | 3.67 [3.56, 4.25] | 1.01 | no |

The long captures are rare events, a handful a round, so a round's figure is often zero. Summed over the six
rounds, the Zen1 hosts' long captures fell from 21 in 36,428 to 1 in 35,992, 5.8 a 10,000 to 0.28. Before,
3 were held by their keys, 3 by their plan, 9 by their view and 6 by the rest; after, the one was held by its
plan. One round before had none and one after had one, so no figure is disjoint round by round, and by the
rule the change is kept as work removed: a warmed capture's allocations fall to none in process (F136's
table), no figure is lost, and nothing the cell or the scan reads moved. A capture's view time now reads as
taking its runs, its cursors' cost being the page's first read's.

### O155. Two scan reads a device collapse a scan's rate ninefold

| | |
| --- | --- |
| **Rank** | ~~**after M23**, optional.~~ Found by [item 359](resolved/the-cells-own-climb.md)'s run (2026-11-04). ~~**To attribute on the lab** (2026-11-08), the figures it needs built: a node's dearest device's cost a byte, and the scan reads and the pages' takes that waited for their device, each with how long~~ **Attributed and applied** (2026-11-08): the share charges each of few reads its whole latency, so `scans.device_reads` is never under four (`SCAN_DEVICE_READS_FLOOR`), a number named under it raised at a node's start with one warning. **Measured with the floor** (2026-11-09): at two reads named, raised to four, a scan of `Big` read 1.45 times as many partitions a second alone and 1.91 times beside the cell, the cell unmoved |
| **Impact** | Measured once: beside the cell, a whole scan of `Big` at `scans.device_reads: 2` read 1,476 partitions a second against 12,876 at the default sixteen, and did not finish inside its event's 1,200 s (`shoal-spike-scan/results/m23-i359/`). [O146](#o146-four-scan-reads-a-device-held-a-scan-alone-to-two-thirds-of-its-rate) measured four reads a device at two thirds of sixteen's rate before items 346 and 355 changed how a device's pages take their reads. So the rate falls far faster than the depth below four, and an operator lowering it to spare a device would stop a scan nearly dead. The shards' cores rose with the scan about as much at two reads as at sixteen, so at two a partition cost about ten times the cpu |
| **Difficulty** | Unknown until attributed: whether a wave's group of reads (item 346), the turn queues for a device's places (item 355), or the share learned from fewer reads in flight holds a page back |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | None known; sixteen stays the default, and two is a setting nobody runs. ~~None known~~ Since the floor (2026-11-08) an operator cannot hold a device's scans to one to three reads in flight; on the lab doing so bought the cell's tail nothing |
| **Benchmark** | The Big capture alone at two, four, eight and sixteen scan reads a device (`BIG_ONLY=1` with `SCANS_ALT`), the scan's partitions a second and its shards' cpu a partition; the floor's, the same capture at two reads before and after it |

**The figures for its attribution** (2026-11-08). Item 359's capture kept a device's idle and trickled
bytes and its busy time, from which the cost a byte and the read sizes can be worked out, but not the
learned cost itself nor how long a page's reads and takes waited. A node's scan figures now carry its
dearest device's learned cost a byte (`ScanFigures::cost_ps`) and every device's scan reads that waited
for a place among its reads in flight and pages' takes that waited for it, with how long
(`read_waits`, `read_wait_us`, `take_waits`, `take_wait_us`), each in a capture's per-second series.
Read from item 359's two rounds by their busy time, idle bytes and reads, before these figures: at two
reads a device titan's 970 EVO took 162 ms of busy time a MiB against 14.5 at sixteen, 900 µs a read
against 148, its reads 5.7 KiB against 10.4, and 749 of 1,524 pages ended short against 22 of 1,659.
That reads as the share counting each read's whole latency once few overlap, a wave thinned by the higher
cost, and polls for a place and a turn spending cpu; the attribution run says which.

**Attributed** (2026-11-08, `shoal-spike-scan/results/o155/report.md`, its predictions written first beside it):
`Big`'s capture at two, four, eight and sixteen reads a device, two rounds each on A6's build, every scan event
cut at 420 s. Of the three readings, the first holds at every depth: a 970 EVO's busy time a MiB rose 3.4 times
from sixteen reads to two with the scan alone (5.1 to 17.5 ms) and 11 to 22 times beside the cell, and the
scan's rate fell with it, to a third alone (8,774 to 8,907 partitions a second against 26,280 to 27,990) and a
fifth beside the cell (2,103 to 2,571 against 12,770 to 12,990). The second holds beside the cell at two alone:
the scan's reads fell from 10.5 KiB to 3.8 to 5.7 and half to two thirds of its pages ended short, against 2% at
most at every other depth. The third does not: reads waiting for a place were under one a second at two, the
takes that waited were the pace's own waits for its share, about as many waiting seconds a second at every
depth, and the shards' 0.62 to 0.81 cores a Zen1 host over the scan alone held whatever its rate, so a
partition's higher cpu at two is the node's background spread over fewer partitions. The cell gained nothing at
two: its read p99 over the scan was 3.66 to 3.92 ms against 3.64 to 3.73 at sixteen, and its inserts a second a
little fewer (1,539 to 1,569 against 1,604 to 1,614); at eight its tail was below sixteen's (3.35 to 3.45).

**Applied** (2026-11-08), the third of the fixes the user allowed: a floor of four reads a device
(`SCAN_DEVICE_READS_FLOOR`, `Scans::settle_device_reads`, run after `Scans::check` at a node's start), the fewest
at which the scan's runs held their size and its pages ended short no more than at sixteen. A setting at or past
it still trades a scan's rate for the cell's tail, as eight's did. Not applied: waking a waiting read or take
when a read ends or a turn moves (neither held a scan back nor spent the cpu), and a wave sized from a floor the
cost cannot thin (its runs thinned only under the new floor, and a larger wave would hold a page its device holds
back for longer, where F128 sized it so such a page hands out what it has soon). Held by
`a_scans_reads_on_a_device_are_raised_to_their_floor`; [F128](../features/device-time-pace.md)'s page carries the
table and the limitation.

**Measured with the floor** (2026-11-09) on the lab, the scans plan's rule for the box: A6's build (`d99f12ec`)
against A8's (`9aaa9181`), which differ in the floor alone, every node's file naming `scans.device_reads: 2`. At
four and more the two builds read alike, so two is the only setting the floor changes. Two rounds a side in the
order A B B A, as the plan set this A/B, each a round's preload and its `Big` capture on a cluster bootstrapped
fresh, every scan event cut at 420 s, the hosts at the `performance` governor (`BIG_ONLY=1 AB_SIDES=1
SCANS="device_reads: 2"` in `m23-lab.sh`, `ab-report.py big` and `pace`, `shoal-spike-scan/results/o155/ab/`).
Every node of the after side logged the floor's warning at both of a round's starts, and no node of the before
side did. Medians and ranges:

| Figure | Before, two reads | After, raised to four | After / before | Disjoint |
| --- | --- | --- | --- | --- |
| `Big` alone, partitions a second | 8,983 [8,979, 8,988] | 13,010 [12,160, 13,860] | 1.45 | yes |
| node cpu ms a 1,000 partitions, `Big` alone | 546.6 [542.6, 550.5] | 367.3 [341.1, 393.5] | 0.67 | yes |
| the scan beside the cell, partitions a second | 2,228 [2,084, 2,371] | 4,263 [4,207, 4,318] | 1.91 | yes |
| the cell's inserts a second beside the scan | 1,532 [1,521, 1,543] | 1,542 [1,534, 1,549] | 1.01 | no |
| the cell's read p99 ms beside the scan | 4.13 [4.08, 4.19] | 4.08 [3.98, 4.17] | 0.99 | no |

Beside the cell, the scan's reads of a 970 EVO were 3.9 to 5.0 KiB before and 10.5 to 10.6 after, and its pages
ended short 59% to 69% of the time before and 1.0% to 1.4% after. The after side read as the attribution's four
reads did (4,452 to 5,140 partitions a second beside the cell, 14,040 to 22,350 alone). The cell neither gained
from two reads nor lost to four. The three scan figures' ranges are far apart, and the cell's overlap.

### O156. An integer sort key priced beside a padded string

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional~~ **measured** (2026-11-06): an integer key saves a fifth of a resident get of named keys, a tenth of a range or a page and a ninth of a partition's load. Moving `Event`'s or TMDB's key is a baseline decision, not taken. Found by [Resolved #42, #207](resolved/sort-keys-of-any-type.md) (2026-11-05) |
| **Impact** | Unmeasured. Two sorted tables still order by numbers padded into strings, written when a sort key could only be a `String`: the bench's `Event.at` and `MemEvent.at` (`shoal-bench/src/workloads/schema.rs`, twenty digits a key) and TMDB's `MovieByKeyword.order`, a title joined to a padded id. An integer key is eight bytes inline where a padded one is an archived string's header and its twenty bytes beside it, a heap block a resident row, and a byte comparison at every step of a seek. What that saves a sorted grid arm, a range scan or a resident partition's memory is the question |
| **Difficulty** | Easy to measure, costly to adopt: a second sorted row in the workload schema keyed by `u64`, and a pair of workloads differing in the key alone, as F9's ephemeral pairs differ in the storage engine alone. Moving `Event` itself to `u64` moves the fingerprint of every workload and parts the corpus from the frozen baseline; moving TMDB's is a new lineage for the lab's cluster ([F93](../features/operations-and-the-real-cluster.md)) |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Two more workloads in every capture, and a schema change that orphans nothing only if it is added beside `Event` rather than made to it |
| **Benchmark** | The new pair, read against each other the way the isolating pairs are: a get of named keys, a range and a paged walk of one partition, each resident and archived, and the bytes a partition charges |

**Built** (2026-11-05), the user deciding the pair lives in shoal-bench: `Bench` gains `NumberedEvent`, `Event` field
for field with its sort key a `u64`, appended after every table before it so each keeps its fingerprint, and `Event`
keeps its padded key. Twelve workloads, `macro/sort_key/{padded,u64}/{get,range,walk}/{resident,evicted}`
(`shoal-bench/src/workloads/sort_key.rs`, family `sort-key` on the table types page): 64 partitions of 1,024 rows of
256 bytes on one shard, eight named keys, the 64 rows between two keys, or a page of 64 after a cursor, each pair held
to one difference by `the_pair_differs_only_in_its_key`. A resident row is 352 bytes with the padded key and 304 with
the integer (`a_rows_resident_bytes_by_its_key`: the `String` where a `u64` was and its twenty digits on the heap),
an eighth more a row. ~~What the reads cost is the lab's run, recorded below once run.~~

**Measured** (2026-11-06) on titan (a Zen1 Ryzen Embedded V1756B, the `performance` governor), as
CLAUDE.md's *Before and after on the lab* has it: the twelve arms in four rounds, the padded form first
in odd rounds and the integer first in even ones, each on a wiped `/opt/shoal`, two shards on cpus 2 and
4 and the client on 6 and 7, locked memory unlimited (`shoal-spike/results/o156-host.sh`,
`o156-conf.yml`; the runs and `o156-report.py`'s table in `shoal-spike/results/o156/`). Each resident arm
times 7,600 reads of 64 partitions at eight in flight; each evicted arm restarts its server after
seeding and times 973 reads, every one of a partition no read before it loaded, so each loads a whole
partition of 1,024 rows from its archive. The median of the four rounds, the range beside it, in
microseconds; every pair's ranges are disjoint.

| Read | Residency | Padded p50 | Integer p50 | Integer / padded, p50 | Mean | p99 |
| --- | --- | --- | --- | --- | --- | --- |
| eight named keys | resident | 270 [270, 274] | 209 [208, 210] | 0.77 | 0.78 | 0.82 |
| 64 rows between two keys | resident | 294 [292, 295] | 264 [264, 266] | 0.90 | 0.91 | 0.93 |
| a page of 64 after a cursor | resident | 285 [279, 286] | 262 [261, 264] | 0.92 | 0.92 | 0.92 |
| eight named keys | evicted | 3,017 [3,016, 3,053] | 2,680 [2,678, 2,722] | 0.89 | 0.88 | 0.83 |
| 64 rows between two keys | evicted | 3,034 [3,018, 3,056] | 2,701 [2,694, 2,721] | 0.89 | 0.88 | 0.83 |
| a page of 64 after a cursor | evicted | 3,025 [3,008, 3,071] | 2,695 [2,665, 2,707] | 0.89 | 0.89 | 0.84 |

An integer key is cheaper everywhere a key is touched. A resident get of named keys, which seeks each
key, saves a fifth of its time; a range or a page, which seeks once and copies 64 rows, saves a tenth;
and loading a partition from its archive, which validates and builds every row and its key, saves a
ninth, a sixth at the p99. The first run of the evicted arms (`runs-first/`) read 64 partitions 8,000
times, so its warmup loaded every one and it timed resident reads: its evicted figures were the
resident ones (fixed by `1923f16a`). Nothing here moves `Event`'s key or TMDB's: `Event` is the frozen
baseline's schema and TMDB's `MovieByKeyword.order` the lab cluster's lineage, so either move is a
baseline decision for its owner to take, and this is the figure it would be taken on.

### O157. A node's heap on transparent huge pages

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional~~ **measured, not taken** (2026-11-06): without huge pages a node holds half as much at ready and a tenth less loaded, and its foreground's tails lose, at 6 GiB and at 1 GiB, so the default stays; at a memory its floor binds it keeps a node near its budget, which a deployment may choose ([todos](todos.md#a-nodes-huge-pages-a-deployments-choice)). Found by [Resolved #338](resolved/resident-floor-reserve.md) (2026-11-05) |
| **Impact** | About a quarter of a gibibyte of every node's floor. mimalloc 2 on Linux defaults `allow_large_os_pages` to 2, which madvises its arenas `MADV_HUGEPAGE`, and the lab's hosts run THP `madvise` with khugepaged's `max_ptes_none` at 511, so a 2 MiB page is resident once any byte of it is touched and a free inside it returns nothing. On europa's loopback cluster each tmdb node held 410 to 436 MiB at ready as deployed and 149 to 157 MiB with `MIMALLOC_ALLOW_LARGE_OS_PAGES=0`, and 1,145 to 1,181 MiB against 929 to 969 MiB at rest after 100,000 movies. Europa's tmdb node held 1.82 GiB of its 1.85 resident in huge pages. jemalloc, which madvises nothing, held what mimalloc held without them |
| **Difficulty** | Easy: `Environment=MIMALLOC_ALLOW_LARGE_OS_PAGES=0` in every unit shoaladm renders, beside item 353's `MIMALLOC_PURGE_DELAY` (`shoaladm/src/deploy/unit.rs`), and its test |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A huge page covers 512 small ones in one TLB entry, so a node whose rows, maps and indexes are spread over gigabytes may take more TLB misses on its foreground. A node's memory budget is judged on its resident set ([Resolved #149](resolved/node-memory-budget.md)), so the quarter gibibyte goes to rows instead. [O218](#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds) (2026-12-10) found, in process on europa with each run's heap cold, merge polls of 34 to 151 ms of mostly the kernel's time on huge-page arenas and none past 3.8 ms without them; measured again (2026-12-19), they are a huge-page fault compacting on a host whose cache is full, and the host's `defrag` at `defer` ends them as surely as huge pages off while the process keeps more huge pages than as deployed, so what O157 kept huge pages for need not cost them ([O240](#o240-the-hosts-thp-defrag-at-defer-beside-the-cells-tails)) |
| **Benchmark** | A before and after on the lab, four rounds or more at the cell's mixture (`shoaladm bench run`, rw50 and read100), the units' environment the only difference, each member's resident set and rows kept in the capture beside the ops and the get p99, and the nodes at a `node_memory` their floor binds as well as at 4 GiB |

**Measured** (2026-11-06) on the `m23` side cluster, the cell alone (`CELL_ONLY`,
`shoal-spike-scan/results/found-o157/`): O158's build (`84ff8f79`) both sides, side B's nodes started
with `MIMALLOC_ALLOW_LARGE_OS_PAGES=0` through a drop-in on their unit, read back from each node's
environment; eight side-rounds in `A B B A A B B A` at 6 GiB a node, each a cluster bootstrapped fresh,
the cell's first 100,000 rows preloaded, `rw50` and `read100` at a bundle of one, warmed 100 s and measured
120 s. The median of four side-rounds a side, the range beside it.

| At 6 GiB a node | Huge pages, as deployed | None | None / huge | Disjoint |
| --- | --- | --- | --- | --- |
| Resident set at ready, europa / hyperion / titan | 289 / 283 / 281 MiB | 153 / 143 / 144 MiB | 0.51 to 0.53 | yes |
| Of it in huge pages, once loaded | 683 / 658 / 648 MiB | 0 | 0 | yes |
| Resident set once loaded | 1,411 / 1,386 / 1,388 MiB | 1,287 / 1,264 / 1,265 MiB | 0.91 | yes |
| `rw50` read p99 | 0.744 [0.716, 0.778] ms | 0.774 [0.766, 0.784] ms | 1.04 | no |
| `rw50` read p999 | 2.97 [2.72, 3.07] ms | 4.29 [3.41, 6.38] ms | 1.44 | yes, worse |
| `rw50` insert p999 | 41.2 [40.3, 42.0] ms | 43.1 [42.0, 44.8] ms | 1.05 | yes, worse |
| `rw50` inserts a second | 1,703 [1,684, 1,717] | 1,697 [1,696, 1,701] | 1.00 | no |
| `read100` read p99 | 0.410 [0.338, 0.453] ms | 0.394 [0.351, 0.517] ms | 0.96 | no |

With O158 in, huge pages hold half a node's resident set at ready and about a tenth once it is loaded,
and taking them away costs the foreground's tail: a read beside the cell's inserts at the p999 is 1.44
times slower, an insert's 1.05, each disjoint. At a memory nothing binds, the default stays.

At a memory the floor binds, 1 GiB a node (`shoal-spike-scan/results/found-o157f/`, four side-rounds in
`A B B A`, so two a side and a range of two), huge pages are most of what a node holds past its budget:

| At 1 GiB a node | Huge pages, as deployed | None | Disjoint |
| --- | --- | --- | --- |
| Resident set once loaded, europa / hyperion / titan | 1,683 / 1,020 / 1,619 MiB | 1,598 / 1,016 / 1,005 MiB | yes |
| Of it in huge pages | 945 / 293 / 1,047 MiB | 0 | yes |
| `rw50` read p50 | 0.346 [0.332, 0.359] ms | 0.258 [0.255, 0.260] ms | yes |
| `rw50` read p99 | 5.67 [5.50, 5.85] ms | 5.50 [5.31, 5.68] ms | no |
| `rw50` read p999 | 11.9 [11.9, 12.0] ms | 12.4 [12.3, 12.5] ms | yes, worse |
| `rw50` inserts a second | 1,587 [1,575, 1,598] | 1,621 [1,615, 1,626] | yes |
| `read100` read p99 | 0.756 [0.728, 0.783] ms | 0.818 [0.810, 0.826] ms | yes, worse |
| `read100` read p999 | 1.17 [1.12, 1.22] ms | 1.33 [1.29, 1.36] ms | yes, worse |

Titan's node held 1.62 GiB against its gibibyte with huge pages and 1.0 without, and the cell's reads
beside its inserts were a quarter faster at the median, its inserts 2% faster. The tails still lost, a
read alone 8% at the p99 and 13% at the p999. So a node's default keeps its huge pages: what they cost a
node near its floor is offered as a choice its deployment may make
([todos](todos.md#a-nodes-huge-pages-a-deployments-choice)), not taken for every node.

### O158. What openraft holds of every node's floor

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional~~ **applied** (2026-11-05), the forks and the table below, and measured on the lab: a node's resident set at ready a quarter of what it was and loaded 0.62 of it, the foreground unmoved. Found by [Resolved #338](resolved/resident-floor-reserve.md)'s heap profile (2026-11-05) |
| **Impact** | About 0.2 GiB a node of the lab's loopback shape, a quarter of what its heap held after 100,000 movies. Three parts: (1) `Engine::new` allocates `EngineOutput::new(4096)`, a `VecDeque` of 4,096 commands a group (`openraft-0.10.0-alpha.34/src/engine/engine_impl.rs`), 156 to 162 MiB a node. It is #191's shape again: a ring whose head moves on with every command, so its pages become resident as load passes through and are never given back. (2) Each group's runtime stats, and once a process the scale tables of `base2histogram` behind them (`LOG_SCALES`, a `LazyLock` built whole on first use), 39 to 40 MiB together. (3) Each group's remembered requests, `LruCache::new(REMEMBERED_REQUESTS = 4096)` (`shoal-core/src/server/replication/machine.rs`), 6 to 11 MiB |
| **Difficulty** | (1) and (2) are openraft's: a patch through `[patch.crates-io]` sizing the engine's queue as it fills (openraft's own `command_scheduler.rs` asks for 8) and building the histograms' scales on demand, then offered upstream. (3) is Shoal's own constant |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A patched openraft is a fork to carry until upstream takes it. A queue that grows as it fills reallocates under a burst, which a pre-sized one never does |
| **Benchmark** | The profile `target/lab/i338` took, again on the loopback cluster after the same load (`jemalloc-prof`, `shoal-spike/results/heap.py`), the three stacks' bytes before and after; and every node's resident set at ready, loaded and at rest |

**Applied** (2026-11-05), the user deciding to carry forks of both crates as glommio's is: `../openraft`
(`29cc78e`) and `../base2histogram` (`319f4d3`), each the published crate in its first commit, patched through the
workspace's `[patch.crates-io]`, never pushed.

- **openraft**: the engine's command queue starts at 64 and its four respond queues at 16, each growing as it fills
  and giving back room a burst grew it past 1,024 or 256 once drained (`EngineOutput::release_idle`, after
  `RaftCore` runs its commands); openraft's 551 library tests pass, with one of its own for the release.
- **base2histogram**: a log scale's tables are built for the width asked for, a `OnceLock` a width, not all sixteen
  on first use.
- **Shoal**: a group's retry table starts at 64 identities and doubles as it fills, up to `REMEMBERED_REQUESTS`,
  forgetting only past it as before (`the_retry_table_grows_to_its_bound_and_forgets_only_past_it`); and
  `group_config` sizes openraft's never-written log of entry stages to one (`log_stage_capacity`).

The same loopback run as #338's (three tmdb nodes on europa, 100,000 movies loaded and walked,
`shoal-spike/results/o158/`), the build before against the build with it, jemalloc profiling every 128 MiB:

| | Before (`67fb117d`) | After |
| --- | --- | --- |
| One node's live heap, loaded (sampled) | 0.85 GiB | 0.63 GiB |
| `Engine::new`'s queues | 120.2 MiB | gone from the top 40 |
| `PendingResponds::new` | 38.2 MiB | gone |
| `LogScale::new` (`LOG_SCALES`) | 28.7 MiB | gone |
| `MachineState::at`'s pre-sized retry table | 10.5 MiB | gone; its entries 8.5 then 17.4 MiB as tables grew |
| Resident set at ready, each node | 155 to 163 MB | 127 to 134 MB |
| Resident set loaded | 836 to 843 MB | 765 to 772 MB |
| Resident set at rest | 849 to 856 MB | 765 to 772 MB |

~~What it costs a node's foreground on the lab is the cell's A/B, recorded below once run.~~ On the lab
(2026-11-05), the cell alone on the `m23` side cluster (`CELL_ONLY`, `shoal-spike-scan/results/found-o158/`):
eight side-rounds in `A B B A A B B A`, each a cluster bootstrapped fresh at 6 GiB a node, the cell's
first 100,000 rows preloaded, then `rw50` and `read100` at a bundle of one, each warmed 100 s past item
351's change of flush and measured 120 s. Side A is the build before (`67fb117d`), side B this one
(`84ff8f79`). Every figure is the median of its four side-rounds, the range beside it; a difference is
a result only where the ranges are disjoint.

| | Before | After | After / before | Disjoint |
| --- | --- | --- | --- | --- |
| Resident set at ready, europa / hyperion / titan | 1,188 / 1,131 / 1,138 MiB | 289 / 283 / 283 MiB | 0.24 to 0.25 | yes |
| Of it in huge pages at ready | 1,142 / 1,083 / 1,094 MiB | 250 / 230 / 229 MiB | 0.21 to 0.22 | yes |
| Resident set once loaded | 2,264 / 2,233 / 2,212 MiB | 1,425 / 1,378 / 1,378 MiB | 0.62 to 0.63 | yes |
| Resident set 60 s after | 2,260 / 2,232 / 2,209 MiB | 1,421 / 1,377 / 1,372 MiB | 0.62 to 0.63 | yes |
| `rw50` inserts a second | 1,701 [1,678, 1,715] | 1,695 [1,673, 1,707] | 1.00 | no |
| `rw50` insert p99 | 33.7 [33.2, 34.3] ms | 33.7 [33.5, 34.4] ms | 1.00 | no |
| `rw50` read p99 | 0.776 [0.740, 0.792] ms | 0.774 [0.736, 0.790] ms | 1.00 | no |
| `rw50` read p999 | 3.15 [2.78, 3.61] ms | 2.92 [2.74, 3.19] ms | 0.92 | no |
| `read100` reads a second | 215,074 [204,321, 221,650] | 215,814 [205,580, 221,668] | 1.00 | no |
| `read100` read p99 | 0.386 [0.356, 0.467] ms | 0.400 [0.367, 0.452] ms | 1.04 | no |

A node of the side cluster's shape hosts many more groups than the loopback run's, so what openraft
allocated whole at every group's start was most of its resident set at ready: 0.85 to 0.9 GiB of each
node's, nearly all of it in huge pages. Nothing the foreground does moved; every range overlaps.

### O159. A compacted segment's checkpoint and its evictable marking hold a shard's loop for milliseconds

| | |
| --- | --- |
| **Rank** | ~~**to build** (2026-11-05), the user deciding on O140's attribution to fix both holds and A/B them on the lab~~ **applied** (2026-11-06, `ab1558db`): both holds a step of a quarter of a millisecond at most on a Zen1 shard, where they were 16 and 4 ms, measured on the lab. Found by [O140](#o140-a-resident-reads-p99-beside-the-cells-inserts-is-six-times-scylladbs-on-the-same-hosts)'s attribution (2026-11-05) |
| **Impact** | Profiled, on the lab, by `shoal-core`'s `loop-profile` build: two side-rounds of the cell alone on the `m23` side cluster (`shoal-spike-scan/results/found-o140/`). A shard's loop is idle 97 to 99% of the cell's `rw50`, and the two longest things that hold it are rare: a compacted segment (`ServerMsg::SegmentCompacted`), 15.7 to 16.1 ms at the mean and 32 ms at the p99 on the Zen1 hosts and 6.7 to 7.3 ms on europa, about 21 to 24 times a node in 120 s; and the evictable marking of its partitions (`ServerMsg::MarkEvictable`), 3.9 to 4.3 ms at the mean and 16 ms at the p99 on the Zen1 hosts. A read on that shard waits behind them, and the cell's read p999 beside its inserts is 3.3 to 4.4 ms against 0.57 to 0.61 ms with no inserts, its max 29 to 71 ms |
| **Difficulty** | M. A segment's compaction moves the checkpoint of every group of its table, and `write_checkpoint` (`shoal-core/src/server/shard/groups.rs`) then builds the whole retry sidecar on the loop: every persistent group's remembered identities through its checkpoint, up to 4,096 a group (`remembered_through`), each walked through the retry table's `LruCache` (a heap node an identity), walked a second time for the group's floor (`retry_floor`), and the file and the sidecar cloned once more each to keep them; about 2.4 MB a shard on the lab's nodes. `mark_evictable` walks every partition the segment held in one step |
| **Depends on** | nothing |
| **Blocks** | nothing; [W7's budget](../future-work/scans/isolation.md#the-budget) is a ratio |
| **Tradeoff** | The sidecar is what a group's restart seeds its retry table from, and its crash safety is [Resolved #115](resolved/retry-sidecar-crash-window.md)'s: a group's entries must stay those through the checkpoint the file names beside them. A marking taken in steps leaves a partition unevictable for a few more messages |
| **Benchmark** | The cell alone side against side on the lab (`CELL_ONLY`), both sides `loop-profile` builds with sub-marks inside the two handlers: each message kind's hold by member, and the read p99 and p999 beside the inserts |

**Split first** (2026-11-06): side A of its A/B (`20ff80bc`) times the parts of both holds in a
`loop-profile` build, one side-round of the cell alone (`shoal-spike-scan/results/found-o159a/`). On
titan a compacted segment's 15.8 ms were 8.9 ms of capture (73,700 identities of 54 groups, every one in
one of the 18 groups the segment moved, so reusing the groups whose checkpoint had not moved would have
saved nothing), 0.8 ms of the two copies kept, under 0.1 ms finding the segment and moving its groups'
checkpoints, and about 6 ms the sidecar's encoding, which ran inside the message because glommio's
`spawn_local` polls the task it spawns before it returns. A marking walked 8,800 partitions at the
median, about 440 ns each.

**Built** (2026-11-06, `ab1558db`), the user deciding on the attribution to fix both holds:

- **A checkpoint write is its task's, a group a step.** The task yields first, so nothing is taken inside
  the message; then it reads each persistent group's checkpoint and entries in one borrow and yields
  (`capture_checkpoints`), puts the capture whole where a group started from then reads it
  (`KeptCheckpoint`, shared by `Rc`, never copied), and encodes the sidecar a group a step
  (`RetriesEncoder`, byte for byte the whole encoding, its checksum filled into room left for it) before
  it stages, writes and promotes as before.
- **A group's entries and its floor come from one walk**, sized at once (`remembered_and_floor`).
- **A compacted segment's partitions are marked 256 a step** (`MARK_STEP`), the first chunk in the
  message and the rest from the loop's second inbox (`IdleStep::MarkEvictable`), each judged against the
  generation when its step runs.

**On the lab** (2026-11-06, `shoal-spike-scan/results/found-o159/`): the cell alone on the `m23` side
cluster, eight side-rounds in `A B B A A B B A`, both sides `loop-profile` builds, side A `20ff80bc`
(its holds timed by their parts) and side B `ab1558db`. The median of four side-rounds a side, the
range beside it.

| | Side A | Side B | Disjoint |
| --- | --- | --- | --- |
| A compacted segment's hold, titan / hyperion, mean | 16.0 / 16.0 ms | 64 / 62 µs | yes |
| Its p99, the Zen1 hosts | 32,768 µs's bucket | 128 to 256 µs's | yes |
| A segment's marking's hold, titan / hyperion, mean | 4.2 / 4.3 ms | 133 / 125 µs | yes |
| Its p99, the Zen1 hosts | 16,384 µs's bucket | 256 µs's | yes |
| A checkpoint write's step, the Zen1 hosts, mean (p99) | none: the write was one hold | 113 to 114 µs (1,024 µs's bucket) | - |
| A routed query's wait to be taken, titan, mean (p99) | 48 µs (256's) | 47 µs (256's) | no |
| `rw50` read p999 | 3.63 [2.68, 4.34] ms | 2.58 [2.17, 2.81] ms | no |
| `rw50` read p99 | 0.784 [0.753, 0.796] ms | 0.772 [0.762, 0.812] ms | no |
| `rw50` inserts a second | 1,698 [1,690, 1,701] | 1,705 [1,697, 1,707] | no |
| `read100` read p99 | 0.409 [0.387, 0.529] ms | 0.413 [0.359, 0.466] ms | no |

The two holds are gone: the longest thing either does on a Zen1 shard's loop is a step of a quarter of
a millisecond at most, where it was 16 and 4 ms. The cell's read p999 beside its inserts fell to 0.71 of
side A's at the median, but the ranges overlap at four side-rounds a side, so it is not yet a result.
Eight more side-rounds, side B first (`shoal-spike-scan/results/found-o159r/`), put it at 2.93 [2.62,
3.12] ms against 2.27 [2.12, 2.55], 0.78 and disjoint; across all sixteen it is 3.07 [2.62, 4.34] against
2.39 [2.12, 2.81], 0.78 at the median with one side-round of each side inside the other's range. The read
p99, 0.780 against 0.764, and everything else stay where they were.
With the holds gone, a routed query waits at most 256 µs at the p99 on a Zen1 shard either side, so
what is left of the client's p999 is not the shard's loop: the longest holds left are its tick and a
sealed segment ([O160](#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds)).
Nothing else moved.

### O160. A shard's tick and a sealed segment hold a Zen1 shard's loop for up to two milliseconds

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional, **to measure**: where the tick's time goes, before anything is changed for it~~ **measured** (2026-11-28, `618c1f17`): nine tenths of the tick is its replication report, built whole on every tick ([O199](#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)), and nineteen twentieths of a sealed segment is the hand-off of its frames, which a sweep between messages pays as often ([O200](#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)). Nothing is changed for either here. Found by [O159](#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds)'s A/B (2026-11-06) |
| **Impact** | Profiled, by `loop-profile` builds of the cell alone on the `m23` side cluster (`shoal-spike-scan/results/found-o159/`). With O159's two holds gone, the longest things holding a Zen1 shard's loop beside the cell's inserts are a peer message, 0.40 ms at the mean and in the 1,024 or 2,048 µs bucket at the p99, about ten a second, nearly all of them the loop's tick (`PeerEvent::Tick`); and a sealed segment (`ServerMsg::WalSealed`), 0.43 to 0.53 ms at the mean and 2,048 µs's bucket at the p99, about every six seconds. On europa the tick is 0.20 ms and a sealed segment 4 µs. Each is under a millisecond at the mean, so what either adds to a read's tail is small beside what O159 took away |
| **Difficulty** | Unknown until measured. The tick sweeps the gathers and the deadlines, reports, checks the disk, balances leadership, builds deferred snapshots, and drives repairs, moves, backups, restores, scrubs, stalled copies and retired ones, each over the shard's groups, ten times a second, much of it finding nothing to do |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Work the tick does less often is noticed later: a deadline, a move or a repair waits up to the longer period |
| **Benchmark** | The cell alone side against side (`CELL_ONLY`), `loop-profile` builds with the tick timed by its parts and the sealed segment by its own |

**Timed by its parts** (2026-11-28, `618c1f17`): a `loop-profile` build counts the tick as a kind of its own,
`message:Tick`, each of its fifteen steps a `tick:*` part, and a segment sweep's six parts under the name of whoever
asked for it, `sealed:*` for a sealed segment's message and `sweep:*` for the sweeps between messages
([Observability](../operations/observability.md), "Parts of a hold"). `a_ticks_and_a_sealed_segments_parts_are_counted`
(`shoal/tests/cluster_fixture.rs`, behind the feature) holds every part to one count each time it runs.

**Measured** (2026-11-28) on the lab: the cell alone on the `m23` side cluster, four side-rounds of that one build
(`AB_ORDER="A A A A"`, `shoal-spike-scan/results/found-o160/`, its data in `../shoal-benchmarks` at the same path), the
tmdb nodes and timers held and the Zen1 hosts at the performance governor, titan and hyperion on Ubuntu's 7.0.0-44 and
europa on 7.0.0-38. Each member runs five shards of 72 groups on a Zen1 host and six of 60 on europa, each ticking twice
a second. The figures are `rw50`'s 120 s measured, every shard of a member summed: each the median of the four rounds'
means with their range. `read100`'s tick is the same within a few microseconds.

| Part, mean | titan | hyperion | europa |
| --- | --- | --- | --- |
| The tick (`message:Tick`) | 450 [441, 454] µs | 455 [442, 474] µs | 180 [179, 184] µs |
| its p99 | 1,024 µs's bucket | 1,024 µs's | 512 µs's |
| `tick:report`: the replication report built, compared with the last and sent | 415 [405, 419] µs | 417 [407, 437] µs | 169 [167, 172] µs |
| `tick:disk` | 7.2 µs | 7.5 µs | 1.8 µs |
| `tick:leadership` | 3.9 µs | 4.2 µs | 2.2 µs |
| `tick:stalled` | 3.7 µs | 3.8 µs | 0.9 µs |
| `tick:retired` | 3.1 µs | 3.3 µs | 0.3 µs |
| the other ten steps together | 9 µs | 9 µs | under 1 µs |
| A sealed segment (`message:WalSealed`) | 1,541 [947, 2,492] µs | 1,524 [410, 1,857] µs | 4.8 [4.7, 5.2] µs |
| `sealed:frames`: each handed segment's frames found and sorted | 1,483 [899, 2,409] µs | 1,471 [378, 1,811] µs | 0 |
| `sealed:advance`, `sealed:judge`, `sealed:retention`, `sealed:send` | 27, 12, 4.7, 3.8 µs | 22, 12, 3.2, 3.9 µs | 0, 1.6, 0.2, 0 µs |
| `sealed:delete` | 0 | 0 | 0 |
| Frames a handed segment (`count:sealed-frames`, `count:sweep-frames`) | 35,265 | 35,256 | 35,215 |

Three things follow.

- **The tick is its report.** Building it is 92% of the tick on every host, about 5.8 µs a group on a Zen1 shard and 2.8
  on europa's, against at most 8 µs for any other step. `maybe_report_replication` builds every group's report on every
  tick, openraft's whole metrics cloned among it, compares the whole with the last one sent and sends a clone when anything
  moved, which under writes is every tick ([O199](#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)). In this build the report also carries the shard's loop
  profile, about 63 kinds a shard, built, compared and cloned with it, so part of `tick:report` is the measurement's own;
  how much is not separated here. [O199](#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop)
  took it (2026-12-12): its parts put the loop profile's own at 25 µs of a Zen1 shard's 415, and a tick now only
  starts its report, built in steps of a few tens of microseconds.
- **A sealed segment's hold is its hand-off, and the sweep between messages pays it as often.** Finding and sorting a
  40 MiB segment's 35,000 frames is 96% of a sealed segment on the Zen1 hosts. Europa's sealed segment is 4.8 µs only
  because none of its segments is resolved at its seal (`count:sealed-segments` 0): every one of its six hand-offs a window
  runs in a sweep between messages, under `loop:sweep`, where O159's figures could not see it. Read from each window's
  buckets over the four rounds, a hand-off at its seal or between messages held a Zen1 shard 1 to 4 ms (titan's 20: 6
  under 2 ms, 14 of 2 to 4 ms; hyperion's 20: 5, 13, and 2 of 4 to 8 ms) and europa's 1 to 2 ms (all 24), about five a
  node in 120 s ([O200](#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)).
  [O200](#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step) took it (2026-12-12): a
  hand-off now walks only its segment's entries, unsorted, in steps of about 50 µs on a Zen1 shard, and the sealing
  message holds it about 70 µs.
- **No other peer event holds the loop.** With the tick counted apart, `message:Peer` counted no event at all in any
  member's measured window in any round, so every peer message O159's figures counted there was the tick.

Both are small beside what O159 took away: the tick is under a tenth of a percent of a shard's time and a hand-off comes
about once in 24 s a node, so either is worth changing only for the tail of a read that lands behind it. Each is filed
optional and unscheduled.

### O161. A WAL batch is made durable by a flush where a FUA write would do

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional, **to measure**: what a FUA write costs these drives beside a flush, before the WAL is changed for it~~ **measured, not taken** (2026-11-06): on the lab's 970 EVOs a FUA write costs twice a write and a flush, so the WAL keeps its `fdatasync`. Found by [O140](#o140-a-resident-reads-p99-beside-the-cells-inserts-is-six-times-scylladbs-on-the-same-hosts)'s ScyllaDB run (2026-11-06) |
| **Impact** | Argued, from that run. Shoal's WAL writes a batch with one `write_at` and makes it durable with one `fdatasync` (`shoal-core/src/server/wal/mod.rs`), which on a drive with a volatile cache is a flush, and the lab's 970 EVOs flush in 0.9 ms rested and about 2.8 ms after a minute of synced writes ([Resolved #351](resolved/the-cells-fall-is-the-drives.md)). ScyllaDB opens its commit log `O_DSYNC`, and XFS makes an `O_DSYNC` direct write into a written extent durable by a FUA write when the drive supports one, as both 970 EVOs report (`/sys/block/nvme0n1/queue/fua`): in its synced run the Zen1 hosts' drives completed 13 to 33 flushes in a 65 s round, and its inserts at QUORUM answered at a p50 of 2.5 ms where Shoal's cell's answer at 17.8, most of which is not the flush but is paid on every member's WAL behind each batch |
| **Difficulty** | M. A FUA write needs nothing of the file's metadata to change: a segment written into its preallocated length only once its extents are written, so each segment is zeroed ahead, as F96's chunk files are written whole before they are named, and opened `O_DSYNC` beside `O_DIRECT`. A drive without FUA makes the kernel flush instead, as today; europa's Optane, write-through, needs neither |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | Every WAL byte is written twice, once as zeros ahead and once as a frame, unless segments are recycled already written; a FUA write on a consumer drive may be a flush inside it, which is what the measurement is for |
| **Benchmark** | fio on titan's 970 EVO first: 4 KiB `O_DSYNC` direct writes into a written file against `write` and `fdatasync`, the flushes counted and each write's latency, rested and after a minute; then the cell alone side against side (`CELL_ONLY`) for its inserts' p50 and p99 and the reads beside them |

**Measured** (2026-11-06) on titan's 970 EVO, its tmdb node stopped for the run
(`shoal-spike/results/o161-fua.sh`, its output in `shoal-spike/results/o161/`): 4 KiB direct writes at one
in flight for 20 s into a file written whole first, so no write changes its metadata, made durable two
ways, the drive's flushes counted around each.

| Made durable by | Durable writes a second | Flushes | Latency, p50 / p99 / p99.9 |
| --- | --- | --- | --- |
| `O_DSYNC`, a FUA write | 523 | 8 | 1.89 / 2.04 / 10.7 ms |
| `write` and `fdatasync`, a flush, as the WAL does | 1,095 | 21,901 | the write 0.040 / 0.064 / 0.086 ms, its sync 0.84 / 1.38 / 4.05 ms |

The drive reports FUA and honours it as the kernel asks, since the FUA writes issued no flush, but a FUA
write costs it twice what a write and a flush do, rested. The WAL's `fdatasync` is the cheaper of the two
here, and ScyllaDB's synced insert of 2.5 ms in O140's run is mostly its FUA write. Nothing is taken. A
drive whose FUA is cheaper than its flush, as an enterprise drive with power-loss protection may be,
would answer otherwise, and the script runs there unchanged.

### O162. A walked archived partition is copied while its run's buffer holds it

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional, **to measure**: what a scan's archived page holds and copies, priced by [X19](../future-work/scans/spikes.md#x19-the-edges)'s huge partition~~ ~~**required before M24**, since [X19](../future-work/scans/the-edges.md#what-it-says-for-the-design) (2026-11-07): the user decided that a row that cannot be split is never refused for size, and a page that holds each archived row once scans two 16 MiB rows at once where it held one~~ **applied** (2026-11-07) as [F134](../features/walked-records-uncopied.md): every walk reads its archives into heap buffers its page carries across threads, a record whose every row is live is handed out where its read put it, and a page draws its reads in whole blocks and copy room only for the pieces a fold over fragments makes. Measured below. Found by [Resolved #370](resolved/scan-partition-past-its-budget.md) (2026-11-07) |
| **Impact** | Argued. A scan's page reads an archived partition into its wave's run buffer, and its merge's fold hands a record that needs no fold out as an aligned copy of it (`walk_fold` and `aligned`, `shoal-core/src/server/tables/persistent/sorted.rs` and `unsorted.rs`) while the run's buffer still holds it. The page draws both from the scan budget, so an archived partition costs a page twice its bytes, and a partition past half the budget is refused by name where the budget would hold it once. Every record starts at a sixteen byte boundary since [item 228](resolved/aligned-records.md), so the record already lies where a reader could validate it |
| **Difficulty** | M. `WalkedPartition::bytes` is an owned `AlignedVec`, and every consumer takes it so: the partitions body ([F132](../features/whole-partitions-in-answers.md)), the drivers, the admin answer. A shared slice of the run's buffer, which [F120](../features/one-operation-a-record-read.md) already hands a walked record as, would have to be carried to each, and the run's buffer held until the page's answer is written |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A page's run buffers live as long as its answer, so a page that hands out one record of a long run holds the whole run; the draw would follow the buffer, not the record |
| **Benchmark** | [X19](../future-work/scans/spikes.md#x19-the-edges)'s E2, an archived sorted partition at sizes up to the budget: a page's draw against its bytes, and its time, before and after |

**Priced by X19** (2026-11-07, [its record](../future-work/scans/the-edges.md#e2-one-sorted-partition-past-a-page)):
an archived 15 MiB partition of kibibyte rows drew 30.1 MiB of a four-shard node's 32 MiB budget, its read and
its copy, and one of 17 MiB was refused by name; a 16 MiB inline object, a row no split can cut, needed about
32 MiB, past the whole budget of a node of one or two shards. Since [Resolved #374](resolved/scan-draws-held-and-waited.md)
a wave draws its partitions' copies with their reads, so a page that copies nothing draws them too: X19's filter
that keeps nothing drew 8.1 MiB at a 4 MiB work bound, and at 16 MiB its pages outgrew the budget and waited for
room, a page's p99 80 ms before that fix and 299 ms on it. With no copy a wave draws its reads alone.

**Measured** (2026-11-08, [F134's page](../features/walked-records-uncopied.md#performance)) by X19's E2 and E4
in process on europa, on the tree before F134 and on F134, four rounds in alternating order, each figure a median
of four with its range:

- **The draw.** An archived 15 MiB partition of kibibyte rows drew **15.1 MiB** where it drew 30.1, and 64 MiB drew
  64.3 where it drew 128. Under the default budget, one of 17 MiB was served in 169 ms where it was refused. E4's
  filter that keeps nothing drew 4.10 MiB at a 4 MiB work bound where it drew 8.09. At 16 MiB its pages no longer
  waited for room, which took their unpaced p99 from 300 ms to 78 and their walk from 2.81 s to 2.50.
- **The loop.** The longest step a page took on its shard fell from 0.13 to 0.04 ms for E2's 15 MiB partition,
  and from 0.72–0.88 ms to 0.02 in E4. Beside 8 MiB pages, a get's p99 on the scanned shard rose 4% where it rose
  17%. Both are disjoint.
- **What is unchanged.** A page's time, which its device's pace sets, is the same. So is an overlaid or resident
  partition, whose fold makes the bytes it hands out.
- **What it cost.** A paced walk that hands every row out is 2% slower, disjoint: its reads spend longer in
  flight. That is filed as
  [O169](#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight), attributed since (2026-11-30)
  to fresh pages pinned as its reads were issued, which no build after F134 pays. A partition with fragments
  ~~still costs~~ still cost twice its bytes, filed as
  [O168](#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made), applied since
  (2026-11-29): its bytes and one record's room.

### O163. A partition the scan budget cannot hold is read, or encoded, before it is refused

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional, and **moot once M24 lands**: M24 splits a sorted partition across pages and keeps a scan budget of at least the largest row, so nothing is left to refuse for size ([X19's decisions](../future-work/scans/the-edges.md#what-it-says-for-the-design)).~~ Found by [X19](../future-work/scans/spikes.md#x19-the-edges)'s E2 (2026-11-07). The floor is built ([F135](../features/scan-budget-floor.md), 2026-11-08) and holds a row once, so a resident or overlaid row past half the budget ~~is still refused and ~~still~~ was encoded or read first (item 377): this stays worth taking for those until item 377 is fixed~~ was refused until [Resolved #377](resolved/resident-row-held-once.md) (2026-12-04) held it once; this stays worth taking for a partition past the whole budget. ~~**Built** (2026-11-28), to be measured below~~ **Applied** (2026-11-28, measured in process on europa below): a planned partition in pieces is judged after its first encode step by what that piece projects its page will hold, every step after it by what its parts' copies alone would take, and an overlay's archive read is drawn with the fold's copies before it is read. Each refusal X19's E2 met takes one step, 0.05 to 0.08 ms where it took 83 to 177 ms, and the cell's insert p99 beside back-to-back asks of one is 1.30 times its p99 alone where it was 2.70 |
| **Impact** | Measured, by X19 on europa in process: a resident 15 MiB sorted partition, past what a four-shard node's budget holds beside its encode steps' parts, was refused `ResponseTooLarge` after 226 ms of encode steps at every ask, and back-to-back asks of it raised the cell's insert p99 on its shard 2.8 times its p99 alone, more than any page that was served. An overlaid 17 MiB partition is read and folded for 259 ms before it is refused. Since [Resolved #370](resolved/scan-partition-past-its-budget.md) a page's draw is judged by what it would hold, but a resident partition's holding is known only as its steps encode it. ~~An archived 17 MiB partition is read whole before its merge's draw is refused, 178 ms~~: since [Resolved #374](resolved/scan-draws-held-and-waited.md) a wave draws a partition's copy with its read, so an archived one past the budget is refused before it is read |
| **Difficulty** | S. A partition's size is known before it is read or encoded: an overlay's archived records from the map, a resident one's bytes from its charge. Judging those against the whole budget before the first read or step would refuse it at once |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A resident partition's charge is an estimate of what its encode steps hold, so a refusal by charge alone could refuse one the steps would have fitted. ~~Judged by its charge~~ The charge counts each row's slot of a node, which its archived form does not hold, so it runs over the encoded bytes (the step's bound does too, [F126](../features/encodes-in-steps.md)'s Limitations): judged after its first step instead, the charge scaled by that piece's own bytes for what it counted, a partition is refused for its first step's work, and wrongly only if its later rows encode much larger for their count than its first piece's |
| **Benchmark** | X19's E2 beside the cell: a page of a partition past the budget, its time to refusal and the cell's p99 beside it, before and after |

**As built** (2026-11-28). A page holds a planned partition it encodes in pieces about twice: its steps' parts,
and at their end the pieces its fold makes beside them; an overlay holds its archive's read and the fold's copy
of it too. `PendingWalk::encode_in_steps` (`tables/walk.rs`) judged that only at the fold's draw, after every
step and the archive's read. It now judges it three times, each a draw past the whole budget refused at once,
as [Resolved #370](resolved/scan-partition-past-its-budget.md) refuses one, so a page that covered a key ends
short and one that covered none is refused `ResponseTooLarge` by the partition's key:

- **After its first step, by projection** (`judge_projected`). A step's piece says its size as its table counts a
  partition's (`Captured::Piece::counted`) and its whole partition's by the same count as the step found it
  (`of`), and `projected_hold` makes the parts the partition's count at the piece's bytes a counted byte, twice,
  with an overlay's archive read and its bytes from the map beside them. `PageDraws::refuse_past` refuses the
  rest of it past what the page holds. A page that cuts a partition (F142) holds only what it has left of it,
  and is not judged so.
- **At every step after, exactly.** A page whose holding and the copies its fold will make of the parts taken so
  far pass the budget is refused before its next step: the fold draws at least that much, so nothing that fits
  is refused, and a projection that came out low is caught here.
- **At an overlay's archive, exactly.** Its read is drawn with the fold's copies of the parts and the archive
  (`cover_ahead`, as [Resolved #374](resolved/scan-draws-held-and-waited.md) draws a wave's), so a fold that
  could never fit is refused before its archive is read.

`scan_edges.rs` holds each: a resident 1.5 MiB partition under a 2 MiB budget is refused after one encode step
an ask, where the tree before took 75 (`left: 75, right: 1` on `3d6318c6`); an overlay of a few rows over a
1.2 MiB archive is refused with its device's pace untouched, where the tree before took 1,232,896 bytes of it
to read the archive first; and a resident 0.75 MiB partition is still handed out whole. An unsorted row is
copied once by its step and never folded, so none of this judges it. ~~Item 377 stays open: such a row is
still refused, for one step's work now rather than its whole encoding.~~ Since [Resolved #377](resolved/resident-row-held-once.md)
(2026-12-04) a page holds a resident partition's parts once and an overlay's archive without a copy, so the
projection counts the parts once beside an overlay's read and its fold's room, and these rows hold partitions
past the whole budget: 2.5 MiB resident and a 2.1 MiB archive under 2 MiB.

**Measured** (2026-11-28) in process on europa, as the Benchmark row asks: `scan_edges::what_a_refusal_past_the_budget_costs`,
X19's E2 rebuilt as a test. The node is standalone, four shards, a 32 MiB scan budget and every row resident, its
storage on the Optane (XFS), the whole process on cpus 12 to 15 under the `performance` governor, the tmdb node
stopped. Three partitions of kibibyte rows are archived by two starts: two rewritten whole over their archives,
X19's resident, and one with 16 rows over its archive unread, X19's overlaid. Each is asked five times. The
reference cell's mixture, half gets and half inserts, four in flight on the 15 MiB partition's executor, runs
20 s alone and 20 s beside back-to-back asks of it. The tree before (`3d6318c6`, the test copied in) ran against
O163 (`d0eaf766`), four rounds a side in the order A B B A A B B A, release builds one after the other. Each figure
is the sides' median with the range of the runs; every difference below is disjoint:

| Figure | Before | After |
| --- | --- | --- |
| Resident 8 MiB, refused after | 82.6 ms [82.5, 82.6], 139 encode steps | 0.078 ms [0.077, 0.084], 1 step |
| Resident 15 MiB, refused after | 156 ms [156, 156], 262 encode steps | 0.075 ms [0.072, 0.077], 1 step |
| Overlaid 17 MiB, refused after | 177 ms [177, 177], 1 step and its archive's read | 0.054 ms [0.052, 0.054], 1 step |
| Cell's insert p99 beside the asks, against alone | 2.70× [2.64, 2.94] | 1.30× [1.25, 1.34] |
| Cell's get p99 beside the asks, against alone | 1.47× [1.41, 1.73] | 1.28× [1.21, 1.35] |
| Asks of the 15 MiB partition in 20 s | 128 | 227,000 [221,000, 231,000] |

The cell alone is the same on both sides, an insert p99 of 589 µs [537, 595] before and 572 [557, 580] after,
a get's 112 and 112. X19's spike measured the insert ratio at 2.81 times. O163's asks come about 1,800 times as
often, each a step of its shard's loop, and still cost the cell under half what the tree before's did.

A first run archived its partitions by one start. That start replayed what its logs still held into memory, over
the archive of what they had compacted, so its overlaid partition was about 8,300 resident rows over a 9,100-row
archive, not X19's state. The test was corrected and both sides run again. The record, both runs' data and the
first run's set apart are `shoal-spike-scan/results/o163/report.md`, its data in `../shoal-benchmarks` at that path.

### O164. A partition past 128 bounded records is cut into 128 larger ones

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional. Filed by [F133](../features/bounded-records.md) (2026-11-07)~~ **Applied** (2026-11-29): a slot whose pieces it cannot name a cell each packs them in runs, so a merge cuts a partition within its bound up to 945 records, a cluster's once wire 23 is activated (below) |
| **Impact** | Argued. An index page's slot counts a partition's pieces in the seven bits its flags byte has free, so a base continues in at most 127 pieces (~~`MAX_BASE_RECORDS`~~ `UNPACKED_BASE_RECORDS`, 128 records). Past 128 times `max_record_bytes`, 128 MiB at the default, a merge cuts the partition into 128 records of a 128th of it each. A page then verifies and folds a record of more than the bound in one call, as item 373 measured: about 0.1 ms a MiB of small rows on europa. No partition on the lab is near 128 MiB |
| **Difficulty** | M. A slot has no spare byte left. A page of a new format, a wider slot with a count of its own named by the header's reserved word, would read old pages by their format; or a chain past a page's room could name a record that lists its pieces, at a read more for every reader of it |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A wider slot fits fewer partitions on a page, about 4% more pages for every map; a list record costs every read of a large partition one more read |
| **Benchmark** | ~~`bounded_records::the_longest_hold_a_scan_page_makes_on_its_shard`~~ `page_holds::what_a_large_partitions_page_holds_its_shard_for` at 256 MiB (`PAGE_HOLD_SIZES=256`), its shard placed on a core nothing else uses ([Resolved #375](resolved/page-hold-was-a-shared-cpu.md)), before and after |

**What was done.** Neither the wider slot nor the list record. A page's room caps a chain at about 254 cells
whatever a slot's counts, so a wider slot alone would have raised the limit to about 254 records at 7% more pages
for every map; a list record is a read more for every reader of a large partition, and a form of chain every reader
of one (the sweep, the counters, a pass, a rehome, a get, a walk) has to learn. Every writer of pieces writes them
back to back in one archive through `write_record`, so a run of them is named by its first record's offset and
archive and each record's size, and the rest of its offsets are where `write_record` lays each record after the one
before (`index::page::next_offset`). A slot whose pieces it cannot name a cell each, past 127 or past a page's room,
**packs** them: bit 14 of its first-fragment index set, the flags' seven bits counting runs, each run a head cell
`[offset u64][archive u32][records u32]` and its sizes four a cell. The encoder checks every piece against the rule
and starts a run where one breaks it. `ChainEntry` is unchanged in memory, so no reader of a chain changed, and a
page without a packed chain is the bytes it always was. A page holds a base, one run of 944 pieces and the default
sixteen fragments over them: `MAX_BASE_RECORDS` is 945, and a merge's cut takes what its map allows
(`ArchiveMap::base_records`). A build before it reads bit 14 as part of an index past its page and panics, so a
cluster node cuts at 128 (`UNPACKED_BASE_RECORDS`) until `PACKED_PIECES_WIRE_VERSION`, 23, is activated, as F155's
fields records wait for 19; a standalone node packs from its start. Past 945 records the records grow, a 945th of
the partition each.

### O165. A get's load of a partition in pieces validates every piece in one handler call

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional.~~ **Acted on** (2026-11-29). Filed by [F133](../features/bounded-records.md) (2026-11-07) |
| **Impact** | ~~Argued. A get's read of an archived partition is validated where its answer lands, on the shard's loop, in one call. Since F133 a large partition arrives as its pieces, and the call validates each in turn: a hold of the whole partition's validation, as before F133, and no longer. It is the foreground's twin of [item 373](resolved/whole-record-holds.md), which F133 cured for a scan's page alone~~ **Measured** (`page_holds`' get arm, in process on europa, `shoal-spike-scan/results/o165/`). Gets of one line of 64 MiB partitions in 85 records, each loading every piece, beside a resident get on the same shard. Before, every load held the shard about 4.6 ms in one call, and one get beside waited for it: 210 and 211 gets past 1 ms for 211 loads in 8 s, the longest 4,582 and 4,617 µs. After, none passed 1 ms, the longest 302 and 294 µs. The p99 beside rose from 67 to 135 µs: a get's path waits a piece for each queue it wakes, about 55 µs a piece, where most gets waited for no load before. The loads ran 3% fewer |
| **Difficulty** | M. ~~The pieces could be validated in the loader's task, a step between each, if a validated archive could cross from it to the table; today `ValidatedArchive::new` is its only constructor, by design (F4), and the loader holds no partition type. A table's fold function pointer, as F61 hands the map one, could build the `ValidatedPieces` there~~ As this said. The table gives its archive map a check of its partition type (`ArchiveMap::set_checker`, beside F61's `set_folder`). The loader checks each piece with it (`CheckedRecord::check::<P>`), sleeping 1 µs between two (`loader::checked`), and the table makes each an archive by `ValidatedArchive::from_checked`, which validates nothing and refuses a record checked as another type (its `TypeId`) |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A get of a large partition answers no sooner; only the loop's other work is answered sooner beside it. Measured: its loads 3% fewer, a resident get's p99 beside them doubled at 135 µs, and its longest a fifteenth |
| **Benchmark** | A get of a 64 MiB partition beside the reference cell on its shard, the cell's p99 before and after: `page_holds` with `PAGE_HOLD_PATHS=get` (ignored), and `piece_checks::a_gets_load_of_a_partition_in_pieces_holds_its_shard_a_piece_at_a_time`, which stretches each piece's check |

**What was taken.** A piece is a record of at most `max_record_bytes`, so no poll of the loader validates more
than one bounded record, and the loop makes each checked piece an archive at no cost. A whole partition, one
record, is validated on the loop as it always was. A check that fails is the last piece handed on, so the table
refuses it as it refuses any partition that does not validate: `CorruptArchive`, with no quarantine, as before.

**Why a sleep and not a yield.** `yield_if_needed` gives nothing up in the loader's queue, whose goal is 100 ms.
`yield_task_queue_now` keeps the queue active, so the executor polls its reactor only once that preemption comes,
and a get that arrived during a piece is not read until then. Beside pieces stretched to 20 ms, one get waited
121 ms behind it in every run. A sleep leaves the queue idle, so the reactor is polled after every piece, and the
longest wait was 81 ms. Either way a get's path through the shard waits a piece for each queue it wakes, since
glommio activates a woken queue just behind the queue that was running (`maybe_activate`, at the least active
vruntime and one). That is the 40 to 80 ms of the stretched rows, and the doubled p99 of the measured ones.

**Left.** ~~A get that merges a partition's pieces under its resident rows still deserializes every piece in one
call ([O201](#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call)),~~
Since O201 (2026-12-12) a get's merge under its resident rows has the loader decode each piece too, a step of its
own after its check, and the loop replays only its resident rows. A whole record a build before F133 wrote is
validated whole until a merge or a pass cuts it.

### O166. A snapshot cut and an export fold a partition in pieces into one record

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional.~~ **Applied** (2026-11-29). Filed by [F133](../features/bounded-records.md) (2026-11-07) |
| **Impact** | ~~Argued. A snapshot file and a backup's export hold one record a partition, so a cut folds a partition in pieces as it folds an F61 chain: every piece deserialized, joined and serialized again, where a whole record before F133 was read as it lay. The install then cuts it again. Only partitions past the bound pay, on paths no client waits for, but a cut of a group with many such partitions holds its compactor's thread for the folds~~ **Measured** (`page_holds`' cut arm, in process on europa, `shoal-spike-scan/results/o166/`). A cluster of one's backups of four 64 MiB partitions in 85 records each, one after another beside a resident get on its shard, two arms a side in the order 23, 24, 24, 23 (one build: the cut's format follows the activated wire). Folded at wire 23, a cut held the shard for each partition's fold in one poll of its compactor: the get's longest wait was 119 and 144 ms, and 37 and 32 gets in 8 s waited past 5 ms. Carried as pieces at 24, none waited past 5 ms, and the longest, 2.07 and 2.14 ms, was the get's own longest alone, about 2.1 ms. A backup took 433 ms against 907 and 1,008, so twice as many ran in the 8 s, and the get's p99 beside them rose from 98 and 143 µs to 164 and 166 |
| **Difficulty** | M. ~~A snapshot record of a partition could be a piece, several records of one key in sort order, once the snapshot's format says so: a version the cluster activates (F48), since an older install would write the second over the first~~ As this said: snapshot format 4, which a cluster writes once wire 24 is activated (`SNAPSHOT_PIECES_WIRE_VERSION`), a partition in pieces its records of one key in a row |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A receiver's pieces would be the sender's cut, which no rule depends on, so only the format moves. Measured: a backup in half the time, so twice as many in a window, and the resident get's p99 beside them 164 and 166 µs against 98 and 143; its longest wait from 119 and 144 ms to 2.1 ms. An export is format 4, which a build before O166 refuses by name, so it restores only into a build past O166, and one holding pieces only into a cluster past wire 24 |
| **Benchmark** | A snapshot cut of a group holding a 64 MiB partition, its time and its compactor's longest job, before and after: `page_holds` with `PAGE_HOLD_PATHS=cut` (ignored), a cluster of one's backups of four 64 MiB partitions at wire 23 and at wire 24 beside a resident get on its shard, the compactor's longest poll read as that get's longest wait |

**What was done.** A snapshot file of format 4 carries a partition in pieces as its records: its base and each piece,
in sort order, under its key, in a row. Its header and trailer are version 3's, and `records` counts records. A
cluster cuts format 4 only once wire 24 is activated, since a build before it would install each later record of a
key over the one before and keep the last piece alone (F48's rule, `SnapshotProvenance::at`).

- **The cut** (`cut_snapshot_file`) sends a chain of pieces with no fragment over it as its records, read a run at a
  time as whole records are (`write_cut_records`). A run never reaches back to an earlier offset, so each partition's
  records come out in its own order. A chain with fragments is folded with `read_chain` and sent whole, as before.
- **The install** reads the file a partition at a time (`SnapshotReader::next_partition`, which from version 4 takes
  every record of a key in a row). It validates each record as the table's partition type and holds them together
  to `IntentReadSupport::check_pieces`: each holds a row, and each begins past the last row of the one before. An
  unsorted partition is refused in more than one record, which keeps a declared order's entries and F155's fields
  records, both unsorted, out of this path. The records are then written as they came, never decoded. One in more
  records than this map names is joined and cut again. A key the file names twice is refused, in any version.
- **A backup** is the group's cut, so it carries pieces past wire 24 too. **A restore** keeps a partition's records
  in order through its stable sort by key, and below wire 24 refuses a backup holding pieces by name
  (`in_pieces_past`): its file goes to every member, and none may be written past the activated format.
- **An export**, as the user chose (2026-11-29), is written at format 4 from its start (`SNAPSHOT_V4_FROM_WIRE`), its
  records counted by a scan of each map before the header. A build before O166 refuses a format 4 file by name, so
  an export now restores only into a build past O166, and one holding pieces only into a cluster past wire 24 too.

**Left.** A partition with fragments over it is still folded by a cut, and its install cuts it again, until a merge
ends its fragments. A receiver whose bound is smaller than the sender's keeps the sender's larger records, which a
reader takes at any size but holds for longer. A scrub's cut still folds, since it hashes one whole partition.

### O167. A merge rewrites every piece of a large partition it merges whole

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional.~~ **Applied** (2026-11-29): a merge rewrites only the pieces its batch and its fragments land in, found by the pieces' first keys, and a pass moves only the pieces in the archives it empties. Filed by [F133](../features/bounded-records.md) (2026-11-07) |
| **Impact** | ~~Argued. A merge of a batch an F61 fragment cannot carry - an update, a conditional write, a batch past a record's bound, a chain full - reads every record of the partition, folds them, applies the batch and writes every piece again, as it rewrote the one record before. A batch touching one piece of a 64 MiB partition writes 64 MiB~~ **Measured** (`page_holds`' merge arm, in process on europa, `shoal-spike-scan/results/o167/`). A cluster of one merged one-line updates to a 64 MiB partition in 85 records at the 1 MiB bound, one after another for 8 s beside a resident get on its shard, two arms a side. Rewritten whole, each merge wrote 69,022 KiB, kept no piece and took a median 181 and 177 ms. The get's longest wait beside them was 82.3 and 82.0 ms, and 44 and 45 gets waited past 5 ms, one a merge, the shard on its cpu for 3.5 s of the 3.5 s its slow gets spanned. In pieces, each merge wrote 503 KiB, kept 84 pieces, rewrote one and took 4 ms: 137 times fewer bytes and about 45 times faster, so 1,475 and 1,472 merges ran in the 8 s against 45 and 46. No get waited past 5 ms, and the longest waited 1.05 and 1.12 ms. The get's p99 beside them rose from 136 and 137 µs to 504 and 505, since 32 times as many merges ran in the window, each one's work on the shard's loop |
| **Difficulty** | L. ~~The merge would find each intent's piece by its sort key and rewrite only those pieces, keeping the rest's records, which needs each piece's last key: the map holds none, and reading every piece's to find them is the cost this removes~~ As this said, but for the last key. A write lands in the last piece whose first key is at or before its own, so only first keys are needed. A search reads a piece only where the places still to place span it (`fs/pieces.rs`), about log2 of the records for each piece a batch lands in, so it reads 7 of a partition's 85 records for one write |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | As this said: a chain whose pieces were kept and rewritten lies over more archives, and ~~a pass then moves record by record~~ since this a pass moves only the pieces that lie in the archives it empties, as the user chose (below). A partition that deletes thin keeps its small pieces until its records pass twice what its bytes need, and is then rewritten whole |
| **Benchmark** | ~~F61's keyword load on the lab, the keyword table's archive writes, before and after, with partitions past the bound~~ `page_holds` with `PAGE_HOLD_PATHS=merge` (ignored), in process, the user's choice. A cluster of one merges one-line updates to a 64 MiB partition in pieces, one after another, beside a resident get on its shard. One build measures both sides: `faults::rewrite_pieces_whole` forces the old path, and the arms run whole, pieces, pieces, whole |

**What was done**, as the user chose (2026-11-29). The merge probes pieces as it needs them rather than reading
every piece, routes a fragment's rows into their pieces too, and the archive pass moves only the records in its
archives; the before and after were measured in process, not on the lab.

- **Where a write lands.** Every sorted intent writes one row at its sort key (`IntentReadSupport::place_of`), and
  a condition judges that row alone (`judge_whole`). A piece holds the rows from its first sort key up to the next
  piece's. So a write lands in the last piece whose first key is at or before its own, or in the base before every
  one. A batch applied piece by piece leaves what it leaves applied whole.
- **Finding the pieces** (`fs/pieces.rs`, `search`). The places to place are the batch's sort keys and every
  fragment's (`places`). They are split at each piece the search reads (`first_place`), and a piece is read only
  where places span it.
  - A batch and its fragments whose places number at least a quarter of the records have every piece read at once.
  - A piece read with no row, or first keys that do not rise, is no partition a merge's cut wrote, and is merged whole.
- **The merge** (`load_in_pieces`, `merge_placed`). Each piece a write or a fragment lands in is decoded. Each
  fragment is cut at the read pieces' first keys (`split_at_places`) and its parts folded into their pieces. The
  batch is split by piece and applied to each (`apply_alone`), and each piece is cut again at the bound, or dropped
  once it holds nothing. This happens in the load, not the apply, since a chain that does not hold is read whole
  instead, and a read that fails there is tried again.
- **When it is rewritten whole instead** (`pieces_hold`):
  - its records would pass what its map allows, or a page's room, judged with the new records laid back to back;
  - they would be more than twice what its bytes need at the bound, or more than one where one record holds them,
    which re-cuts a partition deletes thinned;
  - a record it keeps is larger than a whole cut of it would write, so a cluster's records cut at 128 below wire 23
    converge on the bound.

  A declared table's partition and one that keeps fields apart are always rewritten whole, as is every partition
  while the test fault is set.
- **The write** (`write_slots`). The new records are written back to back and the kept ones named where they lie,
  with an `Entry` for one record and a `Pieces` intent for more, repointed with the job as before. No format moved:
  every reader takes a chain's records one by one in chain order, a page's runs break where a piece is not back to
  back, and the counters subtract a chain before they add its successor.
- **The archive pass** (`read_moving`). A chain in pieces with no fragment and records outside the archives the pass
  empties moves only its records in them, written back to back, and keeps the rest where they lie.
- **Figures.** A long job's report names its pieces kept and rewritten and its bytes (`JobPhases`), every merge
  counts them process wide for a measurement (`faults::merge_counts`), and the fixture's `FieldsRecords` answers the
  most runs a partition's records lie in (`most_runs`).

**Left.**
- A chain spread over archives keeps each of them alive until a pass moves its pieces.
- The small pieces deletes leave stay until the partition passes twice the records its bytes need.
- A partition holding a row past the bound, in a record of its own, is rewritten whole at every merge, since that
  record is larger than a whole cut writes at the bound.
- A merge deserializes and serializes the pieces it touches in one poll of the compactor, as it did a whole
  partition.

### O168. A fold over fragments holds every record of its partition until its last piece is made

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional, and **moot for a sorted partition once M24 splits it across pages**, a page holding no more than its work bound.~~ **Applied** (2026-11-29): a fold reads its base a record at a time and gives each record's room back once it has read past it, so a page of a partition with fragments draws its read and one record's room. M24's split bounds a client's page at its work bound, but such a page still drew twice its window, and a whole tablet's walk as a scan (the admin walk, the bench's `--scan-path walk`) or a partition within its page paid twice the partition. Found by [F134](../features/walked-records-uncopied.md)'s lab run (2026-11-08) |
| **Impact** | Measured, by X19's E2 on F134 in process on europa. In the run's quick round, a merge left an archived sorted partition of 17 MiB of kibibyte rows with a fragment over its base. It was refused `ResponseTooLarge` at once, needing 35,791,616 bytes of a four-shard node's 32 MiB scan budget. In each of the four rounds, one of the same size with no fragment was served drawing 17.1 MiB, and one of 32-byte rows drawing 17.9. An overlay is folded over its archive the same way, and X19's overlaid 15 MiB partition drew 30.1 MiB before F134 and after it. A chain with fragments is folded into pieces of the page's own (`walk_pieces`), which validates and holds every record of it, base, pieces and fragments, until the fold's last piece is made, so its page draws its read and the pieces together, about twice its bytes. Whether a partition has a fragment depends on where its writes' segments sealed. **Measured after** (`scan_edges`' `what_a_fragmented_partition_draws`, in process on europa, `shoal-spike-scan/results/o168/`, 284159ba against O168, ABBA twice): a page's peak draw over its partition's bytes fell from **2.006, 2.001 and 1.999 to 1.245, 1.061 and 1.015** at 4, 16 and 64 MiB with a fragment over the base, the same in all eight rounds, its bytes and one record's room; one with no fragment drew 1.001 on both sides. E2's case, 17 MiB with a fragment on a four-shard node at its default 32 MiB, was refused needing 37,222,312 bytes and is served drawing 19,675,128. A page's time is its pace's and did not move, 666.6 ms against 668.4 at 64 MiB, the ranges overlapping, and its merge's own cpu there fell from 41.0 to 21.8 ms |
| **Difficulty** | M. ~~The fold reads its base and pieces in sort order (`DiskRows`), so a base record could be let go, and its room given to the pieces, once the fold has read past its last row; only the fragments, which lie over every record, must be held to the end. The wave would then draw the read and one record's room ahead rather than the whole copy, and a page's draws would be given back a record at a time~~ As this said. `DiskRows` is a view of one record of the base at a time, and says when that record is read past and another is needed; the fold's loop owns one record an iteration, so no struct borrows a record it holds, and the parts' place is kept across records. A `FoldRoom` draws each piece as it is made and gives each record's read back once passed; the wave draws `fold_room` ahead with the reads, the largest record of the base, the fragments and a step |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A fold that lets its records go as it passes them holds them in a type of its own rather than a slice of validated archives, and the draws given back mid-fold need the same care item 374 took with the ones drawn ahead: ~~as this said~~ a page draws its reads and the fold's room together, so a piece is drawn past that room, and may wait for it while the page holds reads, only where the pieces encode to more than the records they came from by more than a step |
| **Benchmark** | ~~X19's E2 with its partitions written so every one has a fragment over its base: the most a page draws against its bytes, before and after~~ `scan_edges`' `what_a_fragmented_partition_draws` (ignored), in process on europa, the user's choice (2026-11-29): X19's harness is a spike branch never merged, and a page's peak draw is a count of bytes, which repeats. Partitions of 4, 16 and 64 MiB of kibibyte rows with a fragment over the base and without, each on a node of one shard of its own, walked whole five times, then E2's case |

**What was done**, as the user chose (2026-11-29), for the two folds over fragments alone: a whole partition's at the merge
(`fold_records`) and a split one's window (`split_archived`). The fold (`walk_pieces`) validates its fragments first and
holds them to its end, then reads its base a record at a time: each is validated as the fold reaches it, merged with the
fragments' rows and the parts' own (`DiskRows`, `PartRows`), dropped once the fold has read past its last row and given
back to the page (`FoldRoom::passed`). A record no part reaches is never validated. Each piece is drawn as it is made
(`FoldRoom::made`), the last too, and what the reads still hold, the fragments' among it, goes back at the fold's end
(`FoldRoom::ended`), never more than the page counted for them, so a read that followed a moved partition gives back
what it drew. The wave plans a chain with fragments at its reads and `fold_room`, where it planned its reads and a copy
of the whole, and the merge draws `fold_room` ahead where its read followed the partition onto fragments its view did not
name. An overlay's fold under a resident partition (`encode_in_steps`) and a split's straddling record without fragments
take `FoldRoom::unbudgeted()`: the fold lets their records go too, but their callers draw and give back as before.

**Measured** (2026-11-29, in process on europa, one shard off cores 0 to 7 and the test's threads on cpus 12 to 14, the
system allocator, the release test binaries of 284159ba and of O168, ABBA twice):

| Partition | Peak / bytes before | Peak / bytes after | Page before (ms) | Page after (ms) | Merge cpu before (ms) | Merge cpu after (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 MiB, a fragment over it | 2.006 | 1.245 | 22.0 | 22.0 | 1.54 | 1.58 |
| 16 MiB, a fragment over it | 2.001 | 1.061 | 166.8 | 166.1 | 7.05 | 6.79 |
| 64 MiB, a fragment over it | 1.999 | 1.015 | 666.6 | 668.4 | 41.0 | 21.8 |
| 64 MiB, no fragment | 1.000 | 1.001 | 668.8 | 667.9 | 4.98 | 4.93 |
| E2: 17 MiB and a fragment, four shards at 32 MiB | refused, needs 37,222,312 | served, peak 19,675,128 | | | | |

Each figure is the median of four rounds, each round's the median of five pages; every peak repeated to the byte. A
page's time is its pace's at the default 100 MiB/s ceiling, so it did not move: the ranges overlap at every size. A first
run of the same code, before the merge's cpu was read, found the 64 MiB pages 664.4 to 665.6 ms before and 669.6 to
670.6 after, disjoint; this run did not repeat it, 664.0 to 667.9 against 667.3 to 670.8. The merge's own cpu at 64 MiB
halved, 39.2 to 46.5 ms against 20.7 to 36.0, and is the same at the smaller sizes.

**Left.**
- ~~An overlay's fold still draws its archive's read and a copy of it before it begins, and O163 projects that hold, so an
  overlaid partition past half the budget is still refused (item 377); its records are let go as the fold passes them,
  which a `FoldRoom` drawn as the fragments' folds draw it would turn into room.~~ Done by
  [Resolved #377](resolved/resident-row-held-once.md) (2026-12-04): an overlay's fold draws its read and a record's room through a `FoldRoom`, and a
  record of one row past a step is handed out where its read put it.
- The fragments are held to the fold's end, and their rows land in the pieces too, so a partition whose fragments are
  large holds them twice. ~~A fragment of one lone row is too.~~ Since [Resolved #481](resolved/fragment-row-held-once.md)
  (2026-12-15) a fragment of one live row past a step's bytes is handed out where it lies, and a page whose fold room
  could never fit its budget draws the least, every fragment of a step or more left out. A fragment of many rows is still
  held beside its pieces.
- ~~A part's own rows (an overlay's or a resident rest's) are held to the fold's end beside the pieces made from them.~~
  Done by [Resolved #377](resolved/resident-row-held-once.md): the fold lets each part go, and gives its draw back, once it is done with it, and hands a
  part of one row past a step out where its step wrote it.

### O169. A paced walk's reads into fresh heap buffers take longer in flight

| | |
| --- | --- |
| **Rank** | ~~**any time**, optional, **to attribute first**~~ **attributed and not taken** (2026-11-30): F134's gap was fresh pages its shards pinned as they issued its reads, and no build since pays it, in process or over the wire, so the pool is not built (decided with the user before the run, 2026-11-29). Found by [F134](../features/walked-records-uncopied.md)'s lab run (2026-11-08) |
| **Impact** | ~~Measured, not attributed.~~ **F134's run.** X19's E4 ran in process on europa: a scan of a million archived kibibyte partitions, paced at its device's share, handing out every row. On F134 its pages waited **28.4 to 28.7 ms** for their pace at the median, against 27.7 to 27.9 before F134. Its page p50 was 31.1 to 31.4 ms against 30.5 to 30.8, and its whole walk 16.54 to 16.85 s against 16.28 to 16.45. Every range is disjoint, and both sides made as many reads (8,190 to 8,257 a walk) of the same device bytes. A walk of the same partitions that hands nothing out (`drop_work_1m`) paced alike on both sides, 27.6 ms. E2's control, 15 MiB in kibibyte partitions beside the cell, read 1,152 to 1,163 pages in its arm against 1,173 to 1,185. Unpaced, the same walk was no slower. The device-time pace learns a byte's cost from the time its scans' reads are in flight ([F128](../features/device-time-pace.md)), so the reads of a walk that hands its records out took longer. **The first suspect:** since F134 a walk reads into a heap buffer allocated for the read (`OwnedDmaBuffer`). A buffer handed out is freed on whichever thread drops its page, so the shard's allocator may take fresh pages for its next reads, which the kernel faults in as it pins them for the device. A walk that drops its rows frees its buffers on the shard, which takes them again. Before F134 a walk read into glommio's buffers, and the loop copied every record it handed out. The loop's longest step, which X19 found in a run's record verify, was 0.72 to 0.88 ms then and is 0.02 now. **Attributed** (2026-11-29 to 30, europa, `performance`; [the report](../../../shoal-spike-scan/results/o169/report.md), its data in `../shoal-benchmarks`). F134's own binaries, X19's E4 run again on today's europa, reproduce its gap: the product's walk kept its device busy **1,084 µs a MiB read** [1,079, 1,089], its drop arm **1,046** [1,045, 1,046] and the build before's product arm 1,050 [1,049, 1,051], its pages waiting 28.7 ms for their pace against 27.6 and 27.4, every range disjoint. Traced, F134's product arm took **36.9 pins a MiB** on its shards, faults the kernel took in `get_user_pages` pinning a read's buffer for the device, 45 µs a MiB of them; its drop arm took 2.4, 3.3 µs, and the build before none. The extra 42 µs a MiB of pinning covers the extra 38 µs a MiB of busy time, on the shards, none on an io_uring worker. **Today's build no longer pays it.** `read_faults.rs` read the same table, a node of four shards in process: at the product's pace a walk handing every record out keeps its device busy **531 µs a MiB** [525, 535] against **548** [541, 561] for a client's scan whose shard drops every record, at a deployed node's purge delay of 100 ms, and 524 against 550 at mimalloc's default, the walk *less* busy, disjoint on both sides. Every arm's shards took under 1.5 minor faults a MiB and, traced, under one pin a MiB, all their faults under 3 µs a MiB. A scan in partitions, its buffers freed by whichever executor wrote its body, overlapped the scan keeping nothing (665 [530, 738] at 100 ms). **What is left unattributed**: busy time a MiB has halved since F134 on the same layout and reads, 1,050 to about 530, and not by the shards' cores, since today's build on X19's cores 1 to 4 is as busy; a node of one shard keeps its device busy 1.37 to 1.39 times as long a MiB as four shards' scan keeping nothing, disjoint, with no more faults; and one round of rows written every tablet at once had the walk 5% busier, under 3 faults a MiB, one round and no result |
| **Difficulty** | Not taken. ~~S to M. Attribute first.~~ A long step's own faults are counted since item 353, but a read's are not: the shard thread's minor faults around a wave's reads would tell. So would the run again with the in-process driver's allocator at a longer purge delay, as a deployed node's unit sets it (100 ms, item 353's fix). If the faults are the cause, a shard could keep a pool of read buffers that a dropped page's answer hands back, bounded by the scan budget that already counts them |
| **Depends on** | nothing |
| **Blocks** | nothing |
| **Tradeoff** | A pool holds memory between scans unless it is let go when idle, and a buffer freed on another thread needs a way back to its shard. 2% of a paced walk is a small cost beside a draw halved and a loop's longest step cut forty-fold; and since no build after F134 pays it, a pool would buy nothing measured |
| **Benchmark** | ~~X19's E4 paced `product` arm and E2's control: a page's pace wait, pages in an arm, and the shard thread's minor faults, before and after~~ `shoal/tests/read_faults.rs`'s ignored `what_a_paced_walks_reads_fault`, run by `shoal-spike-scan/results/o169-lab.sh`: E4's table read by a walk handed out, a scan keeping nothing, a scan in partitions and one on a node of one shard, each thread's faults and the device's scan busy time a MiB, `SHOAL_READ_FAULTS_TRACE` counting every fault by kind; and `RUN=control` and `RUN=control-traced`, X19's E4 from F134's own binaries |

### O170. Every shard's blocking thread runs on the first shard's cpu

| | |
| --- | --- |
| **Rank** | **built with [F139](../features/io-workers-off-the-shards.md)** (2026-11-09), where a node names where its shards' io_uring workers run: each shard's blocking thread goes with them. Measured in [O147](#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)'s A/B (2026-11-10), too small to measure apart, and **an opt-in with it**: the A/B kept `own`, under which every blocking thread stays on the first shard's cpu. Found while planning O147 (2026-11-09) |
| **Impact** | Read on titan's tmdb node (2026-11-09) from `/proc/<pid>/task/*/status`. Every one of the five shards' glommio blocking threads had `Cpus_allowed_list` 2, the first shard's cpu. Each shard's rename, remove, mkdir, truncate, `copy_file_range` and `spawn_blocking` runs there, so the shard on cpu 2 is preempted by all five shards' file work. `LocalExecutorPoolBuilder::new` defaults the blocking placement to `placement.shrink_to(1)`, one cpu of the pool's set for every executor, and Shoal's shard pool set none (`shoal-core/src/server/shard.rs`, `start`). The threads had run 2.6 to 3.3 ms of cpu each over the node's hours: a WAL segment's removal, an archive's rename and the sweep's unlinks are rare, so the cost is small and lands on one shard |
| **Difficulty** | Small: `.blocking_thread_pool_placement(PoolPlacement::Custom(vec![set]))` on the shard pool, with the set F139 resolves. Placing each shard's blocking thread on its own cpu instead would need the glommio fork to place a pool's blocking threads by executor, which its builder cannot say |
| **Depends on** | F139's set: under `resources.io_worker_cpus: own` the blocking threads stay where glommio puts them |
| **Blocks** | nothing |
| **Tradeoff** | A blocking thread's work moves to the set's cpus beside the io-wq workers; a shard waits as long for a rename, which it awaits through its ring's eventfd either way |
| **Benchmark** | O147's A/B, beside the workers it moves with |

### O171. A node's syncs sent from fewer cpus go through fewer of its drive's queues

| | |
| --- | --- |
| **Rank** | **to decide with the user**, optional, any time. Found by [O147](#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)'s A/B (2026-11-10) and reproduced by its probe; nothing is built for it |
| **Impact** | An NVMe drive keeps a hardware queue a cpu, as the lab's 970 EVOs do (eight on a Zen1 host), and a request goes through the queue of the cpu that sends it. A shard's io_uring workers send its WAL's writes and syncs, so moving five shards' workers onto two cpus ([F139](../features/io-workers-off-the-shards.md)'s `control` or `spare`) sent every sync through two queues. A Zen1 node's WAL batch then took 16.5 ms to write and sync where it took 12.0, the same five appends a sync, and the cell's inserts fell to 0.75 times. On titan alone five writers syncing their own appends committed 399 a second from five cpus and 282 from two, with no Shoal and no io_uring. blk-mq keeps one flush in flight a hardware queue, merging those behind it, and the flushes a commit fell to 0.92, which explains part of it. The rest, in the kernel or in the drive, is not pinned down. A drive that writes through, as europa's Optane does, flushes nothing and lost nothing: its syncs got faster |
| **Difficulty** | Unknown until a remedy is chosen. The candidates: a set of io-wq cpus a shard, each shard's workers on a cpu no shard holds and no other shard's workers share, which a Zen1 node's three spare threads cannot give five shards; a sync sent from the shard's own cpu while its other punted work goes elsewhere, which io-wq cannot place by opcode; or F138's `shared` WAL mode, one flush a device for the node, whose flusher's cpu then chooses one queue for every shard by design |
| **Depends on** | F139's setting, to place the workers |
| **Blocks** | O147's move as a default: until a node's syncs keep their queues off the shards' cpus, `own` stays |
| **Tradeoff** | A remedy that keeps each shard's syncs on a queue of its own keeps its workers off its cpu only where the machine has a spare cpu a shard |
| **Benchmark** | `o147-lab.sh`'s probe for a layout's syncs on one host, then O147's three legs |

### O172. A partition handed out part way under an overlay or fragments reads more than its page

| | |
| --- | --- |
| **Rank** | ~~**optional**, any time. Found building [F142](../features/split-partitions.md) (2026-11-10); nothing is built for it~~ **Applied** (2026-11-30): a page cut inside a sorted partition under an overlay reads a window of its archive's records and the overlay's rows within it, and reads only the fragments that meet its window once their spans are known. Found building [F142](../features/split-partitions.md) (2026-11-10). Building it found [item 476](resolved/overlay-judged-with-its-archive.md), an overlay judged by its rows alone, fixed with it |
| **Impact** | A sorted partition too large for a page is handed out a window of records a page, and a page going on inside it reads nothing before where the last stopped. Two cases still read more than their page. **A resident overlay over a large archived partition**: rows written to it since its last merge lie in memory over its archive, and each page's fold of them reads every record of the archive, so a partition of `n` records being appended to while it is scanned costs `n` records a page until a merge folds the overlay in. **Fragments**: every fragment over the partition is read for every page of it, since a fragment's rows may fall anywhere in its sort order. Neither loses or repeats a row. **Measured** by the counts below: the big group of `scan_pages.rs` written again a row in four read its 744 KiB archive 1.89 times in pages of 64 KiB and reads it once, and with two fragments past its base read 1.32 times its bytes in pages of 128 KiB and reads its base once and its fragments twice on a node's first such scan, once after |
| **Difficulty** | Moderate. An overlay's steps already carry the sort keys they span (`WalkPart::after`, `last`), so the archive under one could be read as the same window of records a split of the archive alone reads, the position's hint choosing its first; what is missing is cutting the steps' pieces and the window at one key. Fragments need a first and last sort key kept beside each, in the chain or in the fragment's own head, so a page reads only those that overlap its window. ~~As this said~~ The cut needed a table's order of two sort keys (`WalkOrder`) and a record's first and last (`WalkSpan`) beside its edge, set together as `SortKeys`; the spans are kept in memory, neither in the chain nor in a head |
| **Depends on** | F142 |
| **Blocks** | Nothing |
| **Tradeoff** | ~~A fragment's bounds are sixteen bytes or more a fragment in an index slot that has none to spare, or a read of each fragment's head~~ Kept in memory by where each fragment lies, the bounds cost no format, and each node reads a fragment once before it knows them. A page under an overlay may hold twice its bytes, its window's and the overlay's within it |
| **Benchmark** | ~~X19's huge partition leg (`x19-lab.sh`, `LEGS=huge`) with a paced stream of inserts into the partition while it is scanned, reading each page's archive bytes against the page's own~~ The counts `scan_pages.rs` holds a scan to, the user's choice (2026-11-30): the bytes a scan's reads took of their device's pace against a scan of whole pages, and its pages' cuts and largest page. `a_partition_under_a_dense_overlay_reads_its_archive_about_once`, `a_partition_under_a_small_overlay_is_cut_by_its_archive`, `a_partition_under_an_overlay_past_half_the_budget_is_served` and `a_split_partition_reads_only_the_fragments_over_its_window`, each printing its figures under `--nocapture`. X19's harness is a spike branch never merged, and these are counts, which repeat |

**What was done**, as the user chose (2026-11-30):

- **An overlay's window** (`split_overlaid`, `shoal-core/src/server/tables/walk.rs`).
  - A planned partition handed out part way asks its first encode step alone, and an answer of new rows over its
    archive (`Captured::Overlay`, an overlay's `Piece`) sends it here.
  - The page reads a window of the archive's records from the position, as `split_archived` reads one (the record
    loop is `read_window` now, shared by both), with what the page has left.
  - It asks the overlay's steps on until a piece reaches the window's last key (by `order`), the overlay ends, or the
    pieces hold what the page has left. It is cut at the nearer of the window's end and where they stopped
    (`clamp_parts`), and the parts' bytes past the cut are given back. Since
    [Resolved #377](resolved/resident-row-held-once.md) (2026-12-04) a part whose own rows all lie past the cut gives
    them back too, keeping its bounds, and a first step that took a lone row past a step's bytes lets it go before the
    window is read, taking it again only once the window reaches it, so a page never holds a row it does not hand out
    beside its window.
  - It takes the chain again after the last step and reads the window again if it moved, so the archive folded is
    the map's after every step, as W5's third fact has it.
  - A cut inside the window is hinted at the record it lies in, marked `SEARCHING`, which the next page's search
    finds straddles the position.
  - The overlay's rows, the window and the fragments that meet it go into one fold, its records given back as it
    passes them (O168). The page's `from_archives` now counts the window's reads, which the whole-archive fold did
    not.
- **Fragments' spans** (`window_fragments`, and `FragmentSpans` on `ArchiveMap`, `storage/fs/map.rs`).
  - Every fragment a page reads has its first and last sort keys taken by `WalkSpan` and kept by its archive's id
    and offset: at most 256 spans and 64 KiB of keys a table's map, the oldest let go, a span past 4 KiB never
    kept.
  - A page skips a fragment whose span lies wholly at or before its position or wholly past its window's end, and
    drops one it read that meets nothing.
  - `split_archived` folds only when a fragment meets the window or the position lies inside its first record.
    Otherwise it hands the window's records out as they lie.
- **Item 476.** A planned overlay is judged by its estimate and its archive's bytes together, so a large archive
  under a few rows is cut, or ends a page that covered a key, never handed out whole. Before, it was read whole and
  handed out in one page, or refused `ResponseTooLarge` past half the scan budget.

**Measured** (2026-11-30, in process on europa, one shard, `split_conf`'s records of at most 64 KiB, the test binary
of 0dc758a5 with the new rows against O172's; a count, so one run each):

| Row | Pages | Cut | Largest page (B) | Read by the pace (B) | Archive (B) |
| --- | --- | --- | --- | --- | --- |
| A row in four written again, pages of 64 KiB, before | 3 | 1 | 361,056 | 1,437,696 | 761,856 |
| after | 6 | 5 | 128,920 | 761,856 | 761,856 |
| Ten rows past its end, pages of 128 KiB, before | 2 | 0 | 647,160 | 761,856 | 761,856 |
| after | 4 | 3 | 193,144 | 761,856 | 761,856 |
| Two fragments past its base, pages of 128 KiB, before | 5 | 3 | | 1,122,304 | 851,968, 90,112 of it fragments |
| after, the node's first scan of it in small pages | 5 | 3 | | 942,080 | 851,968 |
| after, its spans known from an earlier scan | 5 | 3 | | 851,968 | 851,968 |
| Four rows over it, a 1 MiB scan budget, pages of 128 KiB, before | refused `ResponseTooLarge`, needing 1,281,568 | | | | |
| after | 4 | | peak draw 773,664 | | |

`Read by the pace` is what the scan's reads took of their device's pace, in the whole blocks each read; `Archive` is
what a scan of whole pages read of the same table. The page's own `from_archives` missed the archive an overlay's
fold read, 5,840 bytes against 761,856, which is why the rows read the pace. With fragments, a node's first scan of
the partition in small pages reads both fragments on the page that first meets it, to learn their spans, and again
on the last page, which folds them: the 90,112 bytes past the archive. Once the spans are known, as the row's own
scan finds them after `until_archived` scanned the table in the same pages, only the last page reads them. The row
holds a scan to the first case's bound.

### O173. A record is validated up to three times on a page that cuts it

| | |
| --- | --- |
| **Rank** | **optional**, ~~any time~~ **applied** (2026-12-02): a record a page reads is validated once, by the first look the page takes at it, and keeps that it was. Since [O225](#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step) a record its read verified against its checksum is not validated at all, so of an archived scan's records only a format 1 archive's are. In process a scan in rows of a 64 MiB sorted partition cut at every page cost the shard 0.897 times its cpu from its archive and 0.818 held in memory, and one in partitions held in memory 0.600, every range disjoint; an archived scan's wall time is its device's pace and did not move ([the record](../../../shoal-spike-scan/results/o173/README.md)). Found by M24's exit review (2026-11-12), by reading; ~~nothing is built or measured for it~~ reproduced first by a count of validations, and measured in process |
| **Impact** | A page that hands a sorted partition out part way asks its table where each record ends (`walk_edge`, `shoal-core/src/server/tables/persistent/sorted.rs`), which validates the whole record and walks its rows to the last. It is asked once to see whether a record lies before the position, again for the last record taken when the page is cut, and the fold or the hand-out validates the record once more; a page answered in rows validates every piece again as it reads its rows (`tables/walk/rows.rs`). Each is one run on the shard of up to a record, a mebibyte at the default, and none yields inside it. **Reproduced first** (2026-12-02), by a count of every validation on a walk's path added for it (`ScanFigures::validated`): the tests' big group, 600 rows of a kibibyte archived as ten records of 64 KiB, scanned in pages of 64 KiB, validated 14 records (891,856 bytes) for the 10 it read (634,032) in partitions, and held in memory as its archive's records it validated 18, where it need validate none. In process, at the default record bound, a 64 MiB partition's 68 records were validated 2.49 times their bytes by a scan in rows and 1.49 times in partitions, and 202 and 134 times held in memory. **Applied:** each record is validated once a page, by its first look, wherever that is: the span a cut or a search needs, or the fold. Nothing after it validates it again, the encoders in rows, aggregates and listings included, on every page and not only a cut one. A resident partition's records are validated by no walk, and a page in rows validates the copy it hands out, once |
| **Difficulty** | ~~Low to moderate. Keep a record's validated view, or its first and last sort keys, with its bytes from the first look (`RecordBytes`), and have the rows encoder take a piece the walk already validated as validated~~ Low to moderate, and built so, on F4's and O165's pattern. A `RecordBytes` keeps what validating it found, the archived type's `TypeId` and its root's position (`RecordBytes::check`); its tables read it through a `Look`, which validates only where nothing is kept as that type and keeps what it found; a fold over pieces takes a kept record with no validation (`ValidatedArchive::from_record`); the encoders read a piece by `RecordBytes::archived::<R::Partition>()`. The engine's partitions archive `as` `shoal-proto`'s layouts, so the table's archived type and `R::Partition` are the one type and the unchecked read is sound by construction (`PartitionedRow::Partition` is `'static` for it). `walk_edge` is gone: a record's span, its first and last sort keys (`WalkSpan`), is learned by its first look and kept beside it for the cut, and where it lies beside a position is its span ordered against the position's key (`past_of`). A resident archive shares its records keeping its load's validation (`SharedRecord`, `ValidatedArchive::shared_record`) only where a clone of its bytes is a handle to the same buffer (`SharedBytes`: a `ReadResult`'s, a `Bytes`'s) |
| **Depends on** | F142, F143 |
| **Blocks** | Nothing |
| **Tradeoff** | ~~A validated view borrows its bytes, so what is kept is a flag and two keys, and a flag that says "validated" is one more thing every path that makes a `RecordBytes` must get right~~ A validated view borrows its bytes, so what is kept is a type and a root's position beside them, and two keys beside the window's records. The flag is not left to every path to get right: it is private, set only by validating the very bytes it is kept with, every constructor sets none, and a clone keeps it only as a handle to a read record's buffer. A path that forgets one validates again rather than trusting bytes no validation saw. **Not taken:** keeping a look across a copy between sixteen byte boundaries, which would need the archive's validity to hold wherever it is moved to, an argument from rkyv's alignments the copy's one validation does not justify; and marking the pieces a fold makes as valid by construction, which the encoder validates once, their only validation |
| **Benchmark** | ~~X19's huge partition leg (`x19-lab.sh`, `LEGS=huge`), a scan's long steps and its cpu a row before and after; `scan_encodes.rs`'s step figures for a page in rows~~ `x19-lab.sh` has no huge leg, and its driver is on the x19-spike branch, never merged. Measured in process instead, as decided with the user (2026-12-02): `what_a_cut_partition_costs` (`scan_pages.rs`), a group of 65,536 rows of a kibibyte, 68 records at the default bound, scanned whole at a page's default bounds in rows and in partitions, archived and then resident as its archive's records, each run's wall time, shard cpu, pages' merges' and tasks' cpu and long polls, and validations; and `where_a_scans_cpu_lands` (`scan_cpu.rs`), since O173 placed and printing each way's validated bytes a row. The commit before against O173, [the predictions](../../../shoal-spike-scan/results/o173/predictions.md) written before either ran. **Run** (2026-12-02, [the figures](../../../shoal-spike-scan/results/o173/inproc-report.md)): europa, release, the cut partition's one shard on cpu 8 and `scan_cpu`'s two on 8 and 9, the client on 12 to 14, storage on the Optane, its tmdb node stopped; the commit before (`eb9815ee`, with the harness and the count) against O173 (`ff4de637`), four rounds a side in the order A B B A B A A B. <ul><li>The cut partition validated each record it read once: 68 records a run (69.0 MB) archived, in rows against 169 (171.9 MB) and in partitions against 101; held in memory none in partitions against 134, and the 68 copies in rows against 202.</li><li>Its shard's cpu a row fell in every way, the ranges disjoint: archived 344.2 ns [336.9, 349.2] to 308.6 [301.8, 311.8] in rows and 246.0 to 236.5 in partitions; resident 191.6 to 156.7 in rows and 117.4 [117.1, 117.6] to 70.4 [70.2, 70.7] in partitions, whose wall time fell 7.70 ms to 4.63.</li><li>The pages' tasks' polls past 100 µs in archived rows fell from 24 a run to 2, and the merges' in resident partitions from 34 to 0; none passed a millisecond on either side.</li><li>`where_a_scans_cpu_lands`: the archived ways' validated bytes a row halved, 2,144 to 1,072, their tasks' cpu a row fell 14 to 32% and their shard threads' 0.8 to 1.1%, the resident ways the same.</li></ul> Every prediction held, one in resident rows only just: its merges' long polls fell from 34 to 32, each page's merge still copying the records it hands out |

### O174. A page takes one round trip of its shard's loop for every tablet that holds anything

| | |
| --- | --- |
| **Rank** | **optional**, ~~any time~~ **applied** (2026-12-03), as decided with the user after its in-process A/B failed one clause of the rule set before either side ran. An archived sparse scan beside a busy loop took 0.062 times as long and a resident one 0.531, disjoint, and no scan on an idle loop was slower. But the foreground's get p99 while the archived scan ran rose 1.41 times, disjoint. A second A/B placed it: the same scan work, 0.72 times the shard's cpu, done in a sixteenth of the time, no step or poll past 100 µs; over one window holding the scan the foreground's p99 was lower, 0.986 times, disjoint ([the record](../../../shoal-spike-scan/results/o174/README.md)). Found by M24's exit review (2026-11-12), by reading; ~~nothing is built or measured for it~~ measured first by `what_a_sparse_scan_costs` |
| **Impact** | A scan's page reads its tablets one at a time, each a walk page of its own: a message to the loop, a capture from the second inbox, a message back and a channel made for it (`shoal-core/src/server/shard/scan.rs`, `read_tablet`). The second inbox's steps run only while no message waits, or one every 10 ms ([F117](../features/scan-class.md)), so beside a busy foreground a page gets through about a hundred tablets a second whatever they hold, and a small table spread thin over a shard's tablets takes pages of a few rows each. Tablets that hold nothing are already skipped on the loop from counts ([F141](../features/scan-pages-over-tablets.md)). **Measured first** (2026-12-02, a debug run of the harness on the tree before): beside a loop paced as a busy one, 64 tablets of one row each took exactly a step every 10 ms, 64 captures and 64 encode steps resident in 1.28 s and 64 captures archived in 0.64 s. **Built:** a capture step of a page's tablet also captures up to 16 of the page's next tablets ahead of their walks (`AHEAD_TABLETS`), each kept on its shard until the walk that asks for it starts its reads on the message that asks, with no step of the second inbox. ~~A resident tablet still takes its encode step, which [O205](#o205-a-capture-step-encodes-its-small-tablets-planned-partitions) would fold into the capture~~ Since [O205](#o205-a-capture-step-encodes-its-small-tablets-planned-partitions) the same step encodes those tablets' planned partitions too, within an encode step's bound |
| **Difficulty** | Moderate, ~~plan several small tablets in one capture, as [F137](../features/encode-steps-together.md) takes several small partitions in one encode step; the page's bounds and its `reached` are already a tablet's sum~~ and built so: the page's bounds and its `reached` were already a tablet's sum, and nothing of the page's task changed but what its walks name. <ul><li>**What a step takes.** A tablet's first walk names its page's number on its shard and the page's next tablets, each with its own floor, up to the first a page before left part way (`PageTask::ahead_of`). Its capture step takes them in order (`capture_ahead`, `shard/walk.rs`) until one is not small, by its table's counts (`tablet_counts`: at most `AHEAD_RESIDENT`, 64, resident partitions, and the run's partitions within the page's rows left), or a test refuses it, or it fails a check its own capture would make, or the step has held its loop 50 µs (`AHEAD_TIME`, an encode step's bound). So a step overruns its bound by one small tablet's capture at most, which that tablet's own step would have held.</li><li>**How one is kept.** With its page's number, its first walk's ask, its copy as its capture found it and its own capture's time, in one deque the shard keeps (`Walks::ahead`). A capture that holds bytes of its own, captured whole, is let go, since no draw covers it until its walk asks.</li><li>**How one is used.** The walk that asks for it takes it only while it is what that walk would capture (`ahead_holds`): the same tablet's first walk, of the same kind, fields, count and floor, asking no more of it than its capture took, on the same copy (its group, its installs, and an applied index no lower). Its bounds are lowered to the walk's (`PendingWalk::lower_to`, which never raises one), and its reads are judged when they land against its copy as its capture found it, so an install begun since refuses it as it would any page. Anything else lets it go, and the walk is captured as every walk was.</li><li>**When one is let go.** When its page's task ends, answered, refused or given up (`handle_scanned`, before anything else), when its page passes it, and when its shard stops. A node counts every tablet taken ahead, read and let go (`WalkClassFigures::ahead`, `ahead_read`, `ahead_dropped`).</li></ul> |
| **Depends on** | F141 |
| **Blocks** | Nothing |
| **Tradeoff** | ~~A capture of several tablets holds the loop longer, so it needs the bound an encode step has~~ A capture step that takes tablets ahead holds its loop up to an encode step's 50 µs and one small capture, where a sparse tablet's alone held it a few µs; it takes no tablet past that, so it never holds the loop past a step of either kind. Measured, a step of 16 one-row archived tablets held its loop about 9 µs of its own cpu. **A scan that runs faster is denser beside its foreground:** the archived sparse scan's work, 0.72 times what it was, ran in a sixteenth of the time, so about one get in fifty sent while it ran waited behind one of its short polls, and the gets' p99 while it ran rose from 63.6 µs to 89.3. Over one window holding the scan the p99 was lower, 60.8 µs against 61.7, at the same rate; no step or poll of either side passed 100 µs. A page that ends before its tablets taken ahead lets them go, captured for nothing, at most a step's worth. A tablet taken ahead starts its reads on its walk's own message, in the loop's main inbox, where its capture's step waited for the second: a spawn, which a walk's message cost before only as a push. A thread keeps 16 more small deques and 16 more delta copies for the run's captures (`RESIDENT_SMALL_BUFFERS`, `DELTA_POOL_BUFFERS`), so a warmed step asks the allocator for none |
| **Benchmark** | ~~X19's empty and sparse tablet legs (`x19-lab.sh`, E1) with a few rows a tablet, a scan's rate beside the cell~~ `x19-lab.sh`'s driver is on the x19-spike branch, never merged, so measured in process instead, as decided with the user: `what_a_sparse_scan_costs` (`shoal/tests/scan_pages.rs`, ignored), an unsorted table of one row in each of 256 tablets scanned whole, resident and archived, on an idle loop and beside a busy one: every second-inbox step paced as a never-idle loop's (`faults::force_idle_steps`), beside four tasks keeping gets in flight. **Run** (2026-12-02 and 03, [the first A/B](../../../shoal-spike-scan/results/o174/inproc-report.md) and [the second](../../../shoal-spike-scan/results/o174/inproc-diag-report.md)): europa, release, the shard on cpu 8, the client on 12 to 14, storage on the Optane, its tmdb node stopped; the commit before (`6813df03`) against O174 (`13e7d83d`), four rounds a side in the order A B B A B A A B, [the predictions](../../../shoal-spike-scan/results/o174/predictions.md) written before either ran. <ul><li>Beside the busy loop, archived 2.5624 s [2.5623, 2.5625] to 0.1601 [0.1600, 0.1601], 256 capture steps to 16; resident 5.1233 s to 2.7214, its 256 encode steps the same, two pages to one.</li><li>On an idle loop, archived 0.0535 s [0.0533, 0.0545] against 0.0539 [0.0521, 0.0554], overlapping; resident 0.0027 to 0.0024, disjoint.</li><li>No capture, step, merge, reader or task poll past 100 µs on either side; 240 tablets taken ahead a run, every one read.</li><li>The foreground while the archived busy scan ran: p99 63.6 µs [63.4, 63.8] to 89.3 [80.0, 89.6], 3% fewer gets a second. The second A/B, adding a control, the scan's cpu by part and a fixed 6 s window: the scan's own shard cpu 4.60 ms to 3.32, the foreground alone at 60.0 to 60.5 µs, and over 6 s holding the scan 61.7 to 60.8, disjoint.</li></ul> Every prediction held but the foreground's p99 while the archived scan ran, expected 5 to 10% higher and 41% |

### O175. A body in partitions allocates twice a partition, and its frames are cut by a search from its first part

| | |
| --- | --- |
| **Rank** | **optional**, ~~any time~~ **applied** (2026-12-03), by a rule set before either side of its in-process A/B ran: a resident scan of 64 B one-row partitions at the largest page spent 0.898 times its shard's cpu a row, disjoint, and no way of reading the table was slower beyond its ranges ([the record](../../../shoal-spike-scan/results/o175/README.md)). Found by M24's exit review (2026-11-12), by reading; ~~nothing is built or measured for it~~ measured first by `what_a_body_in_partitions_costs`. Building it found [O206](#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part) |
| **Impact** | A page's body is handed to its connection's writer as a range of parts (`range_of`, `shoal-core/src/server/tables/walk/body.rs`): each chunk's head copied into a vector of its own and its root wrapped in a `Bytes` with an owner, so a page of ten thousand one-row partitions makes some twenty thousand small allocations and thirty thousand parts. The writer then cuts the range into data frames with `RangeParts::window` (`server/objects/range.rs`), which looks for each frame's first part from the range's first, so the cut is quadratic in the parts. **Measured first** (2026-12-03, a unit test written for the change, on the tree before): a body's range of 1,000 one-row partitions took 2,012 allocations and 3,000 parts. **Built:** <ul><li>**One buffer for heads and padding.** Every chunk's head and its root's padding are laid out in one buffer (`gaps_of`, `walk/body.rs`), so the gap between two roots is one slice of it, and a chunk is two parts where it was three.</li><li>**Roots as they lie, with no owner.** A read record goes in as its read's `Bytes` and bytes of its own as their aligned vector (`RecordBytes::into_chunk`, `ChunkBytes::Framed`), a rows body's roots too.</li><li>**The range holds the page's holds.** Its draws and its place among its connection's pages, for every answer, as [item 430](resolved/empty-answers-hold-their-place.md) had it hold an empty answer's; `HeldRoot` is gone.</li><li>**A cursor across windows.** `RangeParts` keeps the part its last window started in, and a window in order looks for its first part from there, so a writer cutting a range into data frames steps over each part once; a window before it looks from the first part.</li></ul> A range of 1,000 or of 10,000 one-row partitions now takes 5 allocations and 2N + 1 parts |
| **Difficulty** | Low, ~~the heads in one buffer shared by every part, and a cursor kept across a range's windows~~ and built so, with the roots' owners taken out too, as decided with the user |
| **Depends on** | F144 |
| **Blocks** | Nothing |
| **Tradeoff** | None known; a cursor in `RangeParts` is the object store's reads' too, which take few parts and gain nothing. `RangeParts::window` takes the range mutably for its cursor, which its one caller, the writer, holds so already. A body's gaps buffer is sized for the most padding, up to 15 bytes a chunk it may not use, freed with the range |
| **Benchmark** | ~~M24's lab exit, a scan in partitions of the cell's small rows: the node's cpu a row against a scan in rows.~~ [Measured there](../future-work/scans/m24-exit.md#what-a-row-costs-a-scan-alone) (2026-11-12) at a kibibyte a row, one a partition: the node's threads spent 23.2 µs a row in partitions against 22.4 in rows, 1.04 times, the ranges disjoint, on a scan its device held to 17,000 rows a second. Measured in process instead, as decided with the user: `what_a_body_in_partitions_costs` (`shoal/tests/scan_cpu.rs`, ignored), 200,000 unsorted items one a partition, of a kibibyte and of 64 bytes, each scanned whole through the client in rows at the largest page and in partitions at the default and the largest, resident and archived. **Run** (2026-12-03, [the A/B](../../../shoal-spike-scan/results/o175/inproc-report.md)): europa, release, the shard on cpu 8, the client on 12 to 14, storage on the Optane, its tmdb node stopped; the commit before (`3bdfb1bf`) against O175 (`67f1ed0a`), four rounds a side in the order A B B A B A A B, [the predictions](../../../shoal-spike-scan/results/o175/predictions.md) written before either ran. The shard's cpu a row, its connection's writer's included: <ul><li>Resident in partitions at the largest page, 64 B 1,261.5 ns [1,245.4, 1,301.7] to 1,133.2 [1,125.0, 1,140.3] and a kibibyte 1,808.4 to 1,704.6; at a page's default bounds 1,336.6 to 1,230.0 and 1,651.1 to 1,567.1. Every one disjoint, their wall times 0.913 to 0.959 times.</li><li>Archived in partitions 0.942 to 0.988 times, disjoint, at the device's pace on both sides.</li><li>In rows, every state and size within its ranges, 0.986 to 1.009 times.</li><li>The same pages, bytes and archive reads on both sides; the loop's steps, the merges and the tasks a row the same but a resident 64 B largest page's steps, 403.6 to 392.0: the saving is in the writer and the drops.</li></ul> Every prediction held but the archived 64 B scans', expected 0 to 3% less and 4.0 and 5.8%. A scan in partitions still costs its shard more than one in rows, outside its counted parts: [O206](#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part) |

### O176. A scan's spec is copied for every page and read again for every tablet

| | |
| --- | --- |
| **Rank** | **optional**, ~~any time~~ **applied** (2026-12-03), by a rule set before either side of its in-process A/B ran: a resident scan in rows filtered by one kind and 3,000 titles spent 0.350 times its shard's cpu a page, disjoint, and no way of reading the table was slower beyond its ranges, built as one codegen unit a side. Built with the default 16, one way was 1.020 times, in code O176 does not change; the user had that confirmed so before it was applied ([the record](../../../shoal-spike-scan/results/o176/README.md)). Found by M24's exit review (2026-11-12), by reading; ~~nothing is built or measured for it~~ measured first by `what_a_spec_costs`. Building it found [O207](#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row) |
| **Impact** | A spec may be 64 KiB. The client's driver copies it out of its `Arc` into every page's frame (`shoal-client/src/client/scans.rs`, `page_of`); the node copies it again into the page's ask (`ScanAsk::of_page`), validates and deserializes it on the loop at admission to see whether it is plain (`scan_plain`), and validates and deserializes it once more for every tablet whose rows it writes (the generated `scan_rows`). Each is bounded and each tablet's yields between; a page over many small tablets with a large filter pays for its spec many times. **Measured first** (2026-12-03, tests written for the change and a counter of the specs a shard reads, `ScanFigures::specs_read`, on the tree before): a page in rows over 2,118 walks read its spec 2,121 times for 2 pages, an aggregate's 2,124, and an ordered page of whole rows 11 times for 2 pages over 7 walks, its row spec read again every 32 entries of its index. A debug run of `what_a_spec_costs` read a 53,848-byte spec of 3,000 titles 4,059 times for one page, 2.3 s of the 2.66 s its shard spent, every walk's poll past 100 µs. **Built:** <ul><li>**One read, carried typed.** A page's first admission reads its spec once (`ShoalDatabase::read_scan_spec`, which replaces `scan_plain` and `scan_projects`) into a `ReadSpec` (`shoal-core/src/server/tables/walk/spec.rs`): the table's own `ScanSpec<R>` behind an `Arc`, whether it is plain and whether it projects judged as it is read. The page's ask carries it (`ScanAsk::read`) through its route to another executor, its wait for its copies and its task, and the generated `scan_rows` and `scan_aggregate` take it as it is, read back only as the table it was read for (`ReadSpec::of`).</li><li>**No copy on the node.** A page's spec is `Bytes`: the read relay takes it as a slice of the frame's body (`ScanPage::decode_shared`), and `ScanAsk::of_page` shares it. An ordered page's spec section is decoded once.</li><li>**No copy on the client.** A scan's spec is one `Bytes` every page shares, and a page is written as two parts of one frame, its head (`ScanPage::encode_head`) and the spec, the bytes on the wire unchanged.</li></ul> Every page now reads its spec once: the counts above are 2, 2 and 2 |
| **Difficulty** | Low to moderate, ~~the client writes the spec as a part of a vectored frame; the node reads it once into the page's task and hands the encoder the typed spec~~ and built so, the spec read at the page's first admission rather than in its task, so its route and its wait carry it too |
| **Depends on** | F143, F144 |
| **Blocks** | Nothing |
| **Tradeoff** | ~~The typed spec is the schema's, so the task that carries it is generic over the database where today it carries bytes~~ The task was generic over the database already; the page's ask, which crosses executors and is not, carries the typed spec behind `Arc<dyn Any + Send + Sync>`, so a spec's filter has to be `Send` and `Sync`, as every table's is. A page holds its spec's deserialized values for its life, where each walk held them for its own: a few pages a shard, a filter's values each. A node's frame body lives as long as its page's spec, a frame's bytes at most |
| **Benchmark** | M24's lab exit's filtered arm with a filter of some thousands of values, the node's cpu a page. [The exit's](../future-work/scans/m24-exit.md) filter was one value, so it priced nothing here. In process since (decided with the user, 2026-12-03): `what_a_spec_costs` (`shoal/tests/scan_cpu.rs`, ignored), 200,000 64 B items over every tablet of one shard scanned in rows with no filter, one kind, that kind and 300 and 3,000 titles, and as a sum under the largest, the commit before against O176 by [a rule written first](../../../shoal-spike-scan/results/o176/predictions.md). **Measured** (2026-12-03, europa, release, the shard on cpu 8, four rounds a side), the shard's cpu a page: <ul><li>**3,000 titles:** 80.35 ms [76.83, 83.96] against 29.06 [29.01, 29.31], 0.362 times; as one codegen unit a side 80.30 against 28.08, 0.350. Its page tasks 372.7 ms against 20.4, their polls past 100 µs 27 to 1,311 a run against none.</li><li>**The aggregate under it:** 0.359 times, and 0.349 as one unit.</li><li>**300 titles:** 0.873 times, and 0.854 as one unit.</li><li>**No filter and one kind:** 1.009 and 1.020 times, disjoint; as one codegen unit a side 1.015 and 1.000, neither disjoint. A profile placed the default build's miss in the loop's capture and encode steps, which O176 does not change: the two builds inline differently there ([item 66](known-issues.md#66-the-release-profile-nothing-has-been-reading)).</li></ul> A release read of the 55,848-byte spec costs about 90 µs; every page now reads its spec once |

### O177. Small copies a chunk and a row in a scan's answer, and shoalctl formats every row again at each page

| | |
| --- | --- |
| **Rank** | **optional**, ~~any time~~ **applied** (2026-12-03): measured in process, both sides one codegen unit, a row read in partitions cost its client 0.680 times what it did, and a row in rows its shard 0.972 to 0.985 times, no way slower ([the record](../../../shoal-spike-scan/results/o177/README.md)). Found by M24's exit review (2026-11-12), by reading. Reading shoalctl for it found [item 480](resolved/long-views-scroll-to-their-end.md), fixed beside it |
| **Impact** | The rows encoder clones a chunk's groups and builds a second vector of its rows to serialize them, and makes three vectors afresh for every chunk (`tables/walk/rows.rs`, `flush`, `Gathering::new`). A client reading a body in partitions deserializes each row and then builds the row it hands out from that (`shoal-client/src/client/scans.rs`, `read_body`), two copies where a whole row needs one. `shoalctl`'s scan view formats every row it has kept each time a page arrives, which is quadratic over a long scroll, and keeps its rows without bound. **Measured first** (2026-12-03, debug, by tests written for the change and run on the tree before it): a client reading 5,000 rows of two out of line strings each made 4.01 allocations a row in partitions against 2.01 in rows (`a_row_read_in_partitions_allocates_as_one_read_in_rows`). The encoder's root also grew from empty by powers of two, about a dozen times for a chunk of a step's bytes, copying what it had written at each |
| **Difficulty** | Low, each on its own, and built so (2026-12-03). **The encoder** serializes a chunk from what it gathered where it lies (`RowsRef`, as `ordered.rs`'s `ChunkRef` does for entries since [item 461](resolved/ordered-entries-handed-out-in-place.md)), its rows borrowed one at a time and its groups as a slice, into a root reserved at its size in line (`Gathering::inline_bytes`, never more than the root comes to but its padding); and the next chunk gathers into the vectors the last left behind (`Gathering::take`, `recycle`), one spare a page's call. A warmed chunk of rows held in line gathers with no allocation and is serialized with one, its root's, the bytes an owned `GetRows` makes (`a_warmed_chunk_allocates_only_its_root`). **The client** reads a page in partitions through `PartitionPage::into_projected`, each row deserialized once from where it lies: 2.01 allocations a row in partitions after, as in rows. **shoalctl's view** keeps its latest 10,000 rows (`SCAN_VIEW_ROWS`) and draws each once as it comes (`ScanView::push_page`); a page that widens a column, the row number's at each new digit among them, draws the rows kept again, at most the cap. A page costs the view its own rows and a bounded copy of what it keeps (`ScanView::content`) |
| **Depends on** | F143, F145, F146 |
| **Blocks** | Nothing |
| **Tradeoff** | None known for the first two; shoalctl's view needs a cap on the rows it keeps, which is a choice of what a reader may scroll back to. **Chosen with the user** (2026-12-03): 10,000 rows, about 20,000 lines; the earliest are let go as later pages come, a line above the rows kept saying how many, and the rows on a reader's screen stay where they are. A root reserved at its size in line saves only the first doublings of a root whose rows lie mostly out of line, a kibibyte's body; reserving more would hold bytes the scan budget does not count |
| **Benchmark** | M24's lab exit: the client's cpu a row, in rows and in partitions. [Measured there](../future-work/scans/m24-exit.md#what-a-row-costs-a-scan-alone) (2026-11-12): 0.69 µs a row in rows and 0.77 in partitions, 1.12 times, the ranges disjoint. In process since (decided with the user, 2026-12-03): `what_small_copies_cost` (`shoal/tests/scan_cpu.rs`, ignored), 200,000 one-row partitions of 64 B and of a kibibyte, resident, scanned in rows and in partitions at the default page and the largest, the shard's cpu and the client's a row, the commit before against O177, both built as one codegen unit, by [a rule written first](../../../shoal-spike-scan/results/o177/predictions.md). **Run 2026-12-03** on europa (the shard on cpu 8, the client on 12 to 14, powersave, the tmdb node stopped), four rounds a side A B B A B A A B, `3504e64e` against `0ac92531`: the client's cpu a row in partitions at the largest page 187.1 [184.3, 189.2] ns to 127.2 [125.4, 130.0] at 64 B (0.680) and 448.5 to 336.3 at a kibibyte (0.750), disjoint, so a row in partitions now costs its client 1.22 times one in rows, against 1.79; the shard's cpu a row in rows 0.972 to 0.985, every way disjoint, the encoder's 15 to 43 ns. In partitions the shard spent less too, 2.0 and 8.9% at a kibibyte, disjoint, in its merges and wave readers, as its client held each answer for less of a run; that is not placed. Every run took the same pages and bytes, and none was slower beyond its ranges, so both clauses held ([the tables](../../../shoal-spike-scan/results/o177/inproc-cgu1-report.md)) |

### O178. A client's connection probes three in a hundred of its small answers for a loss that did not happen

| | |
| --- | --- |
| **Rank** | **optional**, ~~any time~~ **not taken**: measured on the lab (2026-11-30, [the record](../future-work/scans/link-pace.md#the-clients-minimum-o178)), the extra segments cost the cell nothing a run shows, and a client's connection keeps its 5 ms floor, as decided with the user. Found by [M24's lab exit](../future-work/scans/m24-exit.md#the-link) (2026-11-12), in both hosts' TCP counters; nothing is built for it |
| **Impact** | A client's connection holds `networking.rto_min`, 5 ms, until it carries an object ([Resolved #304](resolved/lone-frame-loss-probe.md)), so the kernel probes a lone answer it has not heard acknowledged after about that long. Beside the reference cell at sixteen in flight, 1,400 operations a second, titan's node resent 40 segments a second, every one a loss probe and every one answered by the client as a duplicate (`TCPLossProbes` 4,008 and `TCPDSACKRecv` 4,008 on the node over 100 s, `TCPDSACKOldSent` 4,005 on the client): about three answers in a hundred sent twice. A scan alone, on connections that keep the kernel's minimum, resent nothing. The cost seen is a small segment each; ~~whether a probe ever holds an answer back was not measured~~ **measured since** (four rounds of the cell alone on titan, 3,183 operations a second): the probes are the client's delayed acknowledgements, 40 ms, racing the node's probe. They were 14.5 a second at 5 ms, and none with the client acknowledging at once or at any floor of 20 ms or more. The 5 ms floor also has the node acknowledging the requests it cannot answer within about the floor, 1.44 segments out an operation against 1.28, about 470 a second more. No arm moved the cell's rate or its read or insert p99 |
| **Difficulty** | Low to try: the minimum is a setting. What to set it to is the question, since Resolved #304 measured what the kernel's 200 ms costs a strong read beside a full link |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A longer minimum is a longer wait for an answer that was lost: about 20 ms at a 20 ms floor against 5, which Resolved #304 measured only at 5 and 200 ms (a paced read's p99.9 14 against 111 ms beside a full link). The cure at the client, a cap on its delayed acknowledgement (`TCP_DELACK_MAX_US`), keeps the 5 ms wait and is rejected: with europa's route set `quickack` it sent 2.12 segments an operation against 1.37, 2,400 a second to end 14.5 probes |
| **Benchmark** | ~~The exit's control arm (`m24-exit-lab.sh`, the cell alone) at two values of `networking.rto_min`, the node's resent segments and the cell's p99 beside each~~ Run 2026-11-30: the cell alone at 5 (the control), 20, 50 and the kernel's 200 ms, and at 5 ms with the client acknowledging at once (`PACE_ONLY=1`, `SHARES` naming `cell,rto=<floor>` and `cell,quickack=1`, four rounds; [the predictions and result](../../../shoal-spike-scan/results/o178/predictions.md)). Moving the default to 20 ms would owe Resolved #304's paced-reads A/B at 20 ms first |

### O179. A shard holds its cpu through its EEVDF slice while the io-wq worker running its fdatasync waits

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **not taken**: measured again after item 392 (2026-11-14, [the record](../future-work/scans/link-pace.md#the-slice-again-after-item-392)), it bought the inserts nothing. Found chasing [item 391](resolved/paced-scan-reads-and-inserts.md)'s insert part on the lab (2026-11-13, [the record](../future-work/scans/link-pace.md#a-shorter-slice-for-the-nodes-threads)); nothing is built for it, and it is taken only if the user asks |
| **Impact** | A shard's io_uring workers run each fdatasync of its intent log (and a cluster node's WAL) on the shard's own cpu (`io_worker_cpus: own`, F139), and an fdatasync sleeps and wakes more than once. Linux 7.0's EEVDF lets the task running on a cpu finish its slice before a woken task of the same slice preempts it (`RUN_TO_PARITY`); titan's base slice is 2.8 ms. Beside a 25% scan of resident rows the workers waited past a millisecond about ten times a second against one, 87% of those waits straight after a shard's executor ran. With every thread of the node at a custom slice of 100 µs (`sched_setattr`'s `sched_runtime` under `SCHED_OTHER`, which `chrt -o -T` sets and a forked thread inherits), those waits fell to the cell alone's and the cell's insert p99 rose 1.04 [1.03, 1.25] times against 1.34 [1.31, 1.39], the ranges disjoint. But one round of the three still rose 1.25, the kernel's fdatasync p99 9 ms longer, and in the other two the drive flushed more often and faster beside the scan than before it, which no arm at the default slice did; whether the slice brings that on is not settled. The scan's own reads of its map ([item 392](resolved/scan-map-reads-paced-and-read-ahead.md)) were the same at either slice. A spike since ([the map in memory](../future-work/scans/link-pace.md#the-map-in-memory-the-cause-shown)) showed those reads to be item 391's insert part, and the long waits to cost the fdatasyncs nothing: beside a scan reading no map they stayed, 8.7 a second, and the inserts did not rise. **With item 392 fixed** (four rounds, 2026-11-14) the slice still took the waits away, 9.8 a second beside a 25% scan to 0.2, but the cell's insert p99 rose 0.95 [0.94, 1.10] times at 100 µs against 0.99 [0.93, 1.05] at the default, the ranges overlapping; the kernel's fdatasync p99 and the drive's flushes were the same at either slice, and so were the scan's steps past 100 µs, by the wall and on their own cpu |
| **Difficulty** | Low to build: each shard's executor asks for its slice as it starts, before its first file is opened, so the io-wq workers it forks inherit it (`shard.rs`, the closure `on_all_shards` runs). A kernel before 6.12 takes no slice for `SCHED_OTHER`, so a refusal is a warning and nothing more |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A shard preempted sooner by every task that wakes on its cpu: its own workers, but titan's etcd and kubelet too, which share the shards' cpus there. The cell alone held its tail at 100 µs (inserts 0.99, reads 1.03, and again 0.99 and 0.99 after item 392), and a scan's steps past 100 µs were as many (135.4 in 10,000 by the wall against 133.4); the reference cell's rate on a Zen1 host was not measured, since the slice bought nothing to weigh it against |
| **Benchmark** | ~~The slice test's arms (`m24-exit-lab.sh`, an item's `nodeslice=`) again once item 392 is fixed, more rounds, and the reference cell before and after on a Zen1 host (`m24-ab-host.sh`)~~ Run 2026-11-14: the slice test's arms again after item 392 (`PACE_ONLY=1`, `SHARES` naming `nodeslice=100000`, four rounds; [the predictions and result](../../../shoal-spike-scan/results/o179/predictions.md)). The Zen1 A/B (`m24-ab-host.sh`) runs only if a later run shows the slice lowering the inserts |

### O180. A paced resident scan's encode steps run past their bound on their own cpu about once in ninety

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **placed and kept apart**: measured on the lab (2026-11-30, [the record](../future-work/scans/link-pace.md#the-encode-steps-long-tail-o180)), the extra long steps are the kernel's work inside them, as decided with the user, and the purge's part is filed as [O202](#o202-an-encode-steps-copies-from-room-its-shard-keeps), built since (2026-12-13). Found at M24's confirmation on the lab (2026-11-14, [the record](../future-work/scans/link-pace.md#the-confirmation)). It is the step clause's remainder, kept apart from M24 as M23's were, as decided with the user (2026-11-13). Nothing is built for it |
| **Impact** | W7's step clause asks that no loop step pass 100 µs ([the budget](../future-work/scans/isolation.md#the-budget)). Beside the reference cell, a scan of a million resident rows paced to a quarter of titan's gigabit passes it in 122 to 139 steps in 10,000 by the wall, and 100 alone. 92 to 96% of the steps that pass on their own cpu are encode steps. Over eight rounds, 1 to 5 an arm pass a millisecond, none passes 10 ms, and the longest is 4.3 ms. The longest steps are preemptions: a 4.0 ms step had 45 rows, 25 µs of its own cpu and an involuntary switch. The steps past 100 µs on their own cpu are their rows' cost. They took 14.7 rows each against a step's mean of 27.3, at 12.8 µs of cpu a row against 0.96, and 10% of them took page faults. That is more than the exit's unpaced scan (34 and 77 in 10,000) and the sweep's paced scans before item 392's fix (88 to 115). ~~The share's sweep read a slower scan's steps as finding their shard idler and colder; that reading is not shown.~~ **Placed since** (2026-11-30, two runs on titan). The mimalloc purge was ruled out as the main cause: with the allocator never purging, a paced scan's encode steps still passed 100 µs on their own cpu 57.5 [53.0, 61.1] times a 10,000, against 62.0 [59.8, 70.9] at the default and 35.1 [31.4, 37.6] unpaced, four rounds. A trace that took each long step apart, three rounds, found the paced scan's extra ones to be the kernel's work inside them, a 10,000 of the steps traced: 13.4 more held by softirqs, mostly TCP's pacing timer sending a paced socket's next burst on the shard's cpu that armed it, a packet at a time on titan's r8169, which has no segmentation offload (a median of 95 µs inside a step); and 9.4 more by the purge's `madvise` (a median of 121 µs) and its faults. Their own work held fewer of them than an unpaced scan's, 39.3 against 48.9, and a step made after an idle gap was rare in both. With the purge off every encoded row also cost 0.77 µs of its step's own cpu against 0.93. The cell's reads beside the scan rise as its twin's do, and its inserts held beside every scan, so these steps cost the foreground nothing a run has measured |
| **Difficulty** | ~~Unknown until placed. The first step is a diagnostic: the steps' cache misses beside a paced scan and an unpaced one, by `perf stat` on a shard's cpu, and whether an encode step made after an idle wait costs more~~ Placed (the cache misses and an idle wait were both measured, and neither holds them). The pacing timer's part is the host's: on a NIC with segmentation offload a burst would be one packet to the driver, and moving the timer off a shard's cpu would move the connection's writes. The purge's part is [O202](#o202-an-encode-steps-copies-from-room-its-shard-keeps), whose copies are written into room their shard keeps since 2026-12-13 |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~Not yet known.~~ None taken. A step bound in rows lower than item 347's would cost more steps a scan, each a message through its loop ([O145](#o145-a-planned-partitions-encode-step-is-a-message-through-its-loop-each)), and would not move the kernel's work out of the steps |
| **Benchmark** | ~~The confirmation's resident arms (`CONFIRM=1`, `m24-exit-lab.sh`), the node's steps past 100 µs on their own cpu a 10,000 by kind, beside the share's sweep's unpaced arm (`PACE_ONLY=1`, `SHARES=none`)~~ Run 2026-11-30: the share's sweep (`PACE_ONLY=1`) with `SHARES` naming `none=null`, `25%` and `25%,purge=-1`, each with `alloctrace=1` and `perf=1`, four rounds; then `none=null` and `25%` with `stepstrace=1`, three rounds ([the predictions and results](../../../shoal-spike-scan/results/o180/predictions.md)) |

### O181. A walk of one tablet in no key order reads its map's sixteen pages ahead for its next walk to miss

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-11-30), as decided with the user: a scan's walk reads its map ahead only through the tablets its own request reads, never past the last of them, and a driver's as before. Measured on the lab, four rounds a side: a Zen1 member's map bytes a partition 0.51 of what they were and a scan of Big 3 to 6% faster, the cell beside it unmoved ([the record](../future-work/scans/map-ahead-own-tablets.md#on-the-lab)). Found by X38's control on the lab (2026-11-14, [the record](../future-work/scans/copies-two-ways.md#why-the-rotated-driver-is-slower-at-this-commit)) |
| **Impact** | Since [item 392](resolved/scan-map-reads-paced-and-read-ahead.md), a scan page's cursors read its table's archive map sixteen index pages (64 KiB) at a read, past the page's tablet, into the scans' cache. Each read is paced from its device's share. The walk that would use those pages is its executor's next tablet in key order. The bench's admin walk asks one tablet at a time in its driver's seeded order, so the next tablet a member walks is seldom that one. On hyperion, in one round of `Big` alone, 7,975 map reads (about 127,600 pages) served 4,339 walk pages, and the scans' cache answered 1,765 pages. That is about 29 pages read for each walk of a tablet holding about 1.7 a run. The map's bytes were 15.7% of the data bytes on the 970 EVOs under both drivers. With the learned cost a byte about a quarter higher than at O147, unexplained, the rotated driver's scan of `Big` alone read 49,200 partitions a second against O147's 65,900 four days before. [F155](../features/listing-fields-apart.md#performance)'s lab leg (2026-11-17) met it again in X19's listing driver, which asks one tablet at a time, the last first: both walks of a bucket read the same bytes beyond their records, 363 to 1,845 an entry on europa, now most of a listing's device bytes of fields alone at 16 KiB (1,831 of 2,167). It was not counted, since that driver reads no `map_reads`. **Since M25** the bench scans through a client's pages, and the one-tablet walk runs only under `--scan-path walk`. On the default path a cluster's page names up to 64 tablets of one member's slot, dealt from a lane in an order drawn from the scan's id: read in ascending order, but about thirteen of a shard's tablets apart, past the nine a read covers. M25's exit read the map so on the Zen1 hosts in sixteen-page reads, 137 to 141 bytes a partition, 13.2 to 13.6% of the data's bytes |
| **Difficulty** | ~~Low to place, unknown to judge. Three ways: bound the read-ahead at the tablet for a walk that asks one tablet (the admin walk's `WalkAsk` names its tablet; `SCAN_PAGES` in `fs/index/run.rs`); or have the bench's driver ask a member's tablets in key order a shard; or let the read-ahead go past the tablet only once it has served a walk~~ Low, built the first way and widened to a client's page: a walk's bounds carry `ReadOn`, its `to` its own range's last key and its `then` the tablets its page reads, which a run's cursor reads on through within one read (`ReadAhead::last_page`). The drivers' order was left alone: a lane read in key order is still a third of a shard's tablets on the lab, most of each read another member's |
| **Depends on** | Nothing |
| **Blocks** | Nothing. ~~M25 moves the bench onto client pages: a page over one executor's tablets reads them in ascending order ([F141](../features/scan-pages-over-tablets.md)), so a stream whose next page continues its last reads ahead for itself. Whether M25's driver meets this depends on the order its streams ask a shard's tablets in, which [W6](../future-work/scans/distribution.md#choosing-copies) deals in an order drawn from the scan's id~~ M25's driver meets it: a cluster's page takes its tablets from a lane dealt in an order drawn from the scan's id, and since O181 its walks read the map only through those tablets |
| **Tradeoff** | ~~A bound at the tablet is the alternative item 392 rejected. For a walk that goes on through its executor's tablets in key order, it would re-read every boundary page. The read-ahead is what saves those reads~~ None found where it is taken. A driver's walk, which goes on through its tablets in key order, keeps the read ahead past its tablet, and a standalone client's page names every tablet of its executor and reads sixteen pages a read as before. A scan's admin walk asked in key order, which nothing in the product asks, reads its boundary page again a tablet a run. A read runs on through the pages between two of its page's tablets within one read, since a read costs a device more than the pages it spans |
| **Benchmark** | ~~X38's control's Big leg (`BIG_ONLY=1 AB_SIDES=1`, `AB_A_BENCH="--scan-copies rotated"`, `ab-report.py big`). It reads the Zen1 members' `map_reads`, `map_bytes` and `map_cached` against their scan bytes, and `Big` alone's rate, before and after~~ In process (2026-11-30): a scan's walks of a quarter of the tablets one at a time in a seeded order read 237,568 map bytes in 57 reads, where before it read 458,752 in 11, sixteen pages a read; a scan of three tablets a thirty-second of the key space apart read 4,096 bytes in one read, where it read 65,536. On the lab (2026-11-30), M23's Big rounds through client pages, the commit before against O181's, four rounds a side (`BIG_ONLY=1 AB_SIDES=1`, `ab-report.py big`, [the predictions](../../../shoal-spike-scan/results/o181/predictions.md)): the Zen1 members' map bytes a partition over Big alone 139.1 [137.5, 140.6] to 70.8 [70.6, 72.0], 65.4 KB a read to 31.2, their reads 1.07 times as many; Big alone's partitions a second over its arm 71,870 [71,450, 72,210] to 74,150 [73,610, 74,450], and a whole scan beside the cell 53.4 s to 50.0; the cell's inserts and p99s overlapping. Its measured minute fell 0.911 times, which the scan's cycle inside that minute accounts for ([the record](../future-work/scans/map-ahead-own-tablets.md#on-the-lab)) |

### O182. A client's default of one scan stream a shard

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-01), as decided with the user: a client's scan asks one page at a time of each executor unless it names more. Six rounds on titan's node found one stream a shard as fast as two and the cell beside it no worse by a disjoint range ([the record](../future-work/scans/one-stream-a-shard.md#on-titans-node)). On the lab's cluster, eight rounds found it faster: a scan of Big alone 1.26 times as many partitions a second, a whole scan beside the cell 0.66 of the time, the cell unmoved, europa answering 0.62 of the pages rather than 0.43 ([the record](../future-work/scans/one-stream-a-shard.md#on-the-cluster)). Found by X39 on the lab (2026-11-15, [the record](../future-work/scans/cursor-sent-ahead.md)) |
| **Impact** | A client's scan asks two pages at once of each executor unless told otherwise (`DEFAULT_STREAMS_PER_SHARD`, [F145](../features/scan-driver.md)), which is a shard's whole scan class at the defaults. On titan's standalone node from europa, a scan alone at one stream a shard read archived rows as fast as at two, the ranges overlapping, and resident rows 0.15% to 0.5% slower, disjoint in both of X39's runs: a paced scan is bound by its link's share or its device's, and while one stream is between pages the others take its part. At one stream a shard a scan would hold half its node's scan class, room [F148](../features/scan-shares.md) shares with other principals |
| **Difficulty** | Low: the constant, the docs that name two streams a shard, and the tests that count a scan's streams. ~~Taking it needs the cell measured beside one stream~~ Measured on titan's node: two tests that needed two streams an executor now name them |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~Up to half a percent of a resident scan alone, on the lab's link. Nobody measured the cell beside a scan at one stream a shard without X39's ahead, which taking it needs: with the ahead, the cell's reads were 1.06 times slower second by second~~ None by the rule. A resident scan alone was 1.0000 times two's time and an archived one 1.0034, both overlapping. The cell's inserts beside one stream were 0.96 to 0.99 times two's. Its reads lean higher by their medians, 1.22 times over the window and 1.11 second by second, every range overlapping. Part of that lean is the order the cells ran in: in five rounds of six, the cell arm run first read higher |
| **Benchmark** | `m24-exit-lab.sh` with ~~`STREAMS_ONLY=1` for the scan alone (X39's pre-check, `x39-report.py`), and the cell beside a resident scan at `streams=1` against the default, both ways, as `AHEAD_ONLY=1`'s cell arms run it~~ `ONE_STREAM_ONLY=1`, six rounds (2026-12-01): the scans alone at one and two streams a shard, resident and archived, the cell beside a resident scan at each, and the cell alone, every arm naming its streams (`x39-report.py o182`, [the record](../future-work/scans/one-stream-a-shard.md#on-titans-node)). Then M23's Big rounds through client pages, `BIG_ONLY=1 AB_SIDES=1`, the commit before against O182's, four rounds a side (`ab-report.py big`, [the record](../future-work/scans/one-stream-a-shard.md#on-the-cluster)) |

### O183. A page in rows shed at a chunk cuts back further than it needs

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-02): a partition that ended inside a placed chunk is marked there, and a shed cuts the body back to it by making that chunk again up to the partition's end, under the chunk's own draws (`RowsBody::cut_inside`, `walk/rows.rs`). Found by the After M24 exit's review of the node half (2026-11-15). ~~Nothing is built for it, and nothing waits on it~~ Nothing waits on it |
| **Impact** | A page in rows whose chunk is shed by the scan budget cuts its body back to the last place a chunk ended a partition whole ([Resolved #389](resolved/rows-page-shed-answers-what-it-covered.md), `RowsBody::mark_whole`). A partition is marked whole only where a chunk's end falls on its last row, so for partitions of many rows the mark lags far behind the rows handed out, and a shed page gives up more of what it read than it must. The answer is right; the page is asked again from further back. **Applied:** a shed page gives up only the rows past the last partition its placed chunks ended. A tablet of four documents of ten 8 KiB lines, whose ends no chunk's end falls on, was refused whole, `Shedding`, with its fourth chunk shed, and asked again from the tablet's start; it now answers with its first two documents, 20 of the 24 rows it had placed, and ends by its budget at the second |
| **Difficulty** | Low: mark a partition whole at its last row as it is encoded, whatever chunk it ends in. Built so: the encoder marks where a partition ended inside the chunk it is gathering, and once that chunk is placed keeps it, its rows up to the mark, until a later mark. A shed makes it again from those rows, which the encoder holds while it writes the tablet. A mark inside the shed chunk itself is in no placed chunk, and the mark before it is cut back to. A bucket's listing, which writes the same body ([F158](../features/bucket-listing-on-the-shard.md)), keeps its marks at chunk ends: its rows hold one entry but for paths that collide, so a chunk of its ends at a row's end nearly always |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~None found~~ The encoder holds the last placed chunk a partition ended inside, up to that end, until a later mark: its rows' references and, for a projection, the projections built for them. That is at most one chunk's, outside the scan budget, as every chunk's rows are while it is gathered. Each chunk copies the body's few counters before it is placed, and a shed page serializes one chunk again. A chunk made again that would come to more than it drew is never placed, and the shed cuts back to the mark before it |
| **Benchmark** | ~~None yet: a scan of large sorted partitions beside a small scan budget, counting the rows read against the rows handed out~~ In process, as decided with the user (2026-12-02), and not on the lab: what it adds to the path is a copy of a few words a chunk and a mark a partition, never a draw, an allocation or a wait. `shoal/tests/rows_page_sheds.rs` sheds one chunk of a page of one tablet of four documents. Of whole rows with the fourth chunk shed, the page handed out 0 rows before and 20 after, two whole documents. Of projections whose filter left nothing of the second document, with the third chunk shed, it handed out 0 before and 10 after, ending at the document it handed nothing out of. Each was refused whole before |

### O184. A count's resident partitions counted on the loop without their copy

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-02), as decided with the user: measured in process, not on the lab, since the lab's counts read archived rows, which it leaves alone; and a sorted partition counted at the capture only within an allowance of its rows. A count's walk counts a resident partition's live rows at its capture, where it lies, and hands it out by its rows alone (`Captured::Counted`). In process a count of 200,000 resident sales took 0.069 s against 0.116, no encode step against 4,193 a run, every other way of reading the table unmoved. Found by [F156](../features/shard-aggregates.md)'s measurement (2026-11-17). ~~Nothing is built for it, and nothing waits on it~~ Nothing waits on it |
| **Impact** | A page that counts its rows alone, no filter and no term, reads no row: its count is each partition's live rows as the walk counted them. ~~A resident partition is still planned and copied off the loop in encode steps, as a page of rows takes it, only for its copy to be counted and dropped. In process a count of 200,000 resident rows took 0.120 s against a scan handing them out's 0.174 s, and two sums cost the same as the count, so the copy is most of what is left~~ **Applied:** a resident partition is counted where it lies, on the loop at its page's capture, with no message, step or copy. An unsorted partition is one row. A sorted one is counted while the capture's rows stay within `COUNT_ROWS`, 1,024 with tombstones among them, judged by its length before any row is counted. Past them it is planned as before. A sorted partition written before it was read holds only its new rows (`check_disk`), as every partition a write made does until a read loads it. It is counted as an overlay, and handed out by that count only where the page's view of its archive, taken in the same step, holds no record of it. One over an archived record, and a partition the page goes on inside, are planned at the merge and encoded as before |
| **Difficulty** | ~~Medium: a count-only page's plan would take each resident partition's live rows from its resident copy at its capture, with no encode step, keeping the walk's rules for overlays, deletes and a partition cut across pages~~ Medium, built so. A count's walk asks its capture to count (`WalkAsk::counts`, `WalkBounds::counts`). A counted partition stands in its page's bound and work at the size its table counts, as its encoded copy did, so a count's pages end where they did, and is never cut. An encode step takes the counted overlays beside a planned partition as it takes planned ones (F137), so a count's overlays take no more steps than a page of rows's. Where the merge then hands one out by its count, the step's answer is let go and its draw given back. A first build branched on the count inside the unsorted table's capture closure. The compiler then called the closure out of line for every key, and every page's capture, a rows scan's among them, cost 8.6 to 9.0 µs of its own cpu against 6.4 to 6.5 (`perf`: `walk::{closure#1}` at 2.2% self where it had been inlined into `capture_saving`). The unsorted table now takes what its unchanged capture planned as counted, in a pass of its own over the page's captures |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~A second way a page counts a resident partition, which must count exactly what the encode step would hand out~~ A second way a page counts a resident partition, which counts exactly what the encode step would hand out: `a_count_of_resident_partitions_takes_no_encode_step` and `a_count_over_archives_counts_overlays_deletes_and_rows_read_back` hold each count to the rows a scan hands out. Counting a sorted partition costs its loop a step through every row, bounded by the allowance. A sorted partition written since it was archived is counted at the capture and then planned all the same. In the measurement's sorted table, where merges had archived every partition its writes made, a count's captures took 2.5 µs of their own cpu against 2.1, and its time was within range |
| **Benchmark** | ~~`what_an_aggregate_costs_beside_a_scan_of_rows`, resident~~ `what_an_aggregate_costs_beside_a_scan_of_rows` (`shoal/tests/scan_aggregates.rs`, ignored), which since O184 also reads a sorted table of 10,000 partitions of ten readings each, and prints each way's encode steps and its captures' own cpu. Europa, release, two shards on cpus 8 and 9 (`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client on 12 to 14, storage on the Optane, the `powersave` governor (intel_pstate), its tmdb node stopped. The commit before against O184, four rounds a side, alternating which went first, each round the median of three runs (2026-12-02). Resident: a count of 200,000 sales 0.116 s [0.108, 0.116] before, 0.069 [0.066, 0.072] after, 0.59 times, disjoint; encode steps a run 4,193 to 0; captures' own cpu 6.5 µs to 6.4. A scan handing every row out 0.162 [0.140, 0.164] to 0.161 [0.146, 0.171], two sums 0.121 to 0.120, a filter's count 0.117 to 0.119, each overlapping with its captures unmoved. The sorted table's count 3.720 [3.540, 3.906] to 3.878 [3.627, 3.955], overlapping, its encode steps a run 4,733 to 4,549. Every archived way within 0.5% |

### O185. A count from an archive's row counts without reading its rows

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied in part** (2026-12-02), as decided with the user: an unsorted table's half, whose every archived entry is one live row and needs no change to the index. A sorted table's half needs each chain's slot to keep its rows, and is [O203](#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot). In process an archived count of 200,000 sales took 0.064 s against 2.561, and on the lab a count of `Big` read 7.74 times as many partitions a second ([the record](../../../shoal-spike-scan/results/o185/README.md)). Found by [F156](../features/shard-aggregates.md) (2026-11-17). ~~Nothing is built for it, and nothing waits on it~~ Nothing waits on it |
| **Impact** | An archived count reads every record of every partition from its device, at the scan class's pace, to count rows the merge that wrote them already counted: in process a count of 200,000 archived rows took 2.65 s against a scan handing them out's 2.77 s, both paced at about 27 MB a second. An archive whose index kept each record's live rows beside its key would let a count read the index alone, where nothing overlays it. **Applied, for an unsorted table:** a page that counts its rows alone takes each archived partition's one row from its index entry (`EntryRows`, `ReadState::Counted`). The entry goes into no wave: nothing is drawn, paced or read for it. The merge hands it out by its row, no bytes, and it stands in its page's bound at its record's size, so a count's pages end where they did. Its index pages are read, paced and drawn as before. Reproduced first: on the tree before it, a count of 1,500 archived sales issued 1,249 archive reads (`a_count_of_archived_unsorted_rows_reads_no_record`, `left: 1249, right: 0`) |
| **Difficulty** | ~~High: a change to what an archive's index holds, its map's intents and every pass that rewrites them; an overlay, a delete or a fragment over a partition still reads its record~~ For an unsorted table, low, and built so: no index change. An unsorted partition is one row, never written as fragments or pieces. A merge prunes a partition whose row was deleted (`apply_intents`, `ShouldPrune::Yes`) and never archives its tombstone. So every entry the map names is one live row, and `chain.is_single()` says so. The table names its count only for a page that counts alone (`PendingWalk::with_entry_rows`), after its capture and outside its closure (O184's lesson). A resident copy over an entry still shadows it, as its capture is counted. For a sorted table ~~still~~ high, and built since as [O203](#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) |
| **Depends on** | Nothing |
| **Blocks** | [O203](#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot), whose sorted table ~~would name~~ names a count from its slots through the same `EntryRows` |
| **Tradeoff** | ~~An archive format change, and a count that reads two ways~~ A count that reads two ways, and that no longer reads, so no longer verifies, an unsorted record it counts. A record changed under its map is counted as its merge wrote it: the fixture's `ERASE`, which writes a tombstone as a record, and `CORRUPT`, which flips a byte of one. Finding that is a scrub's job, never a count's. No format, wire or rollback change |
| **Benchmark** | `what_an_aggregate_costs_beside_a_scan_of_rows`, archived, which since O185 prints each way's archive reads and map reads. On the lab, `Big`'s count through client pages on M23's harness. Both are the commit before against O185, [the predictions](../../../shoal-spike-scan/results/o185/predictions.md) written before either ran. **In process** (2026-12-02, [the figures](../../../shoal-spike-scan/results/o185/inproc-report.md)): europa, release, two shards on cpus 8 and 9 (`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client on 12 to 14, storage on the Optane, its tmdb node stopped. The commit before (`d9295008`, with the harness) against O185 (`baa5eff1`), four rounds a side in the order A B B A B A A B, each round the median of three runs. <ul><li>An archived count of 200,000 sales took 0.064 s [0.063, 0.064] against 2.561 [2.554, 2.567]: 0.025 times, disjoint, and as fast as a resident count (0.065).</li><li>Its archive reads a run fell from 61,060 to none. Its map reads, 264, and its pages, 18, were the same on both sides.</li><li>Every other way, resident and archived, overlapped, its reads unmoved: an archived rows scan 2.699 s to 2.695, two sums 2.564 to 2.556, a filter's count 2.562 to 2.564, the sorted table's count 2.002 to 1.992.</li></ul> **On the lab** (2026-12-02, [the report](../../../shoal-spike-scan/results/o185/report.md)): M23's harness and its side cluster `m23`, both sides counting `Big` through client pages (`--scan-path count`), eight side-rounds ABBA twice, every row read from its archives after a restart, every host identical to its snapshot after. <ul><li>A count of `Big` alone read 836,600 partitions a second [814,000, 845,200] against 108,050 [107,100, 108,500]: 7.74 times, disjoint. It was no longer held by the 970 EVOs' share of device time: the Zen1 hosts read their maps alone, 504 partitions a device read against 33, and europa answered 0.73 of the pages against 0.59.</li><li>The whole count beside the cell took 9.75 s against 47.05, and every node's cpu a 1,000 partitions fell to 0.15 of before.</li><li>The cell kept its budget: its inserts a second and insert p99 overlapped, and its read p99 fell, 3.10 ms against 3.32.</li><li>Every row was counted once, 3,000,000 a whole count in every round. `Keyword`'s sorted count overlapped, 180,197 partitions a second against 176,563.</li><li>Pages a million partitions rose 0.26%, 254.4 against 253.7, just disjoint: the one prediction missed, in its letter.</li></ul> |

### O186. An aggregate's walk past `WALK_MAX_LIMIT` partitions

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-02), measured first as decided with the user, by a rule set before either side ran: applied only if an aggregate of small partitions was faster, the ranges disjoint, with no more captures past 100 µs. In process an archived count of small partitions took 0.925 times as long and a sum 0.916, both disjoint, every resident way and every capture unmoved ([the record](../../../shoal-spike-scan/results/o186/README.md)). Found by [F156](../features/shard-aggregates.md)'s plan review (2026-11-17). ~~Nothing is built for it, and nothing waits on it~~ Nothing waits on it |
| **Impact** | A walk hands a page at most 10,000 partitions (`WALK_MAX_LIMIT`), a bound sized for rows a page hands out. An aggregate's page hands none out, so a table of small partitions ends each of its walks at 10,000 and reads on in another walk of the same page ([Resolved #429](resolved/sub-walks-to-the-pages-bound.md)), planning its map's view again each time. **Narrower than it read**, found by reading the source before anything was built: each walk of an aggregate's page is also held to its 1 MiB answer bound, which it never fills ([O204](#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)), and since O204 a count's walk to its work, up to 4 MiB, which meets the limit first for partitions standing in its bound at under 64 bytes. So the limit came first only for partitions standing in the walk's bound at under about 105 bytes, in a tablet holding more than 10,000 of them in the page's range. O185's sales, about 49 a tablet, and the lab's `Big`, about 730, never reach it. **Applied:** an aggregate's walk asks up to 65,536 partitions (`AGGREGATE_WALK_LIMIT`), which its 1 MiB ends first for any partition of 16 bytes or more. Its capture still takes at most 10,000 resident keys (`CAPTURE_KEYS_MAX`), its walk ending at the last of them, so a tablet dense with resident partitions walks as it did and only archived partitions run on to the walk's bytes. Every other page still asks at most `WALK_MAX_LIMIT` (`most_partitions`), and a node counts a walk its capture's bound ended as ended at its limit |
| **Difficulty** | Low: ~~a larger limit for an aggregate's walks, bounded by its work as every walk is~~ a larger limit for an aggregate's walks, bounded by their bytes, and the capture held to the old limit, since a count's capture of 10,000 resident partitions already holds its loop about 1.2 ms of its own cpu (42 of 43 such captures past 100 µs in the measurement, the same on both sides) |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A walk's partitions vector grows with the limit, held until the walk is folded: about 96 bytes a partition by its fields, so about 2.4 MB for a walk of the measurement's ticks at its 1 MiB, and never past 6 MiB at 65,536. **And an aggregate's walk now meets its bytes first, which ~~ends its page~~ ended its page** as if its answer were full ([item 479](resolved/aggregate-pages-read-on-to-their-work.md)), until its page read on past a full walk to its work since [Resolved #479](resolved/aggregate-pages-read-on-to-their-work.md). The archived count took 14 pages a run against 4, each ending at about a quarter of its work, and was faster all the same for its 16 walks against 43. In process a page is cheap; across a network each is a round trip, not measured |
| **Benchmark** | ~~None yet: a count of a table of one-row partitions, its walks a page counted~~ `what_a_count_of_small_partitions_costs` (`shoal/tests/scan_aggregates.rs`, ignored): 400,000 ticks, a `u64` key and a `u32`, packed into four tablets, a rows scan, a count and a sum, resident and archived. In process on europa (2026-12-02, [the figures](../../../shoal-spike-scan/results/o186/inproc-report.md)), release, two shards on cpus 8 and 9, the client on 12 to 14, storage on the Optane, its tmdb node stopped. The commit before (`495a8963`, with the harness) against the candidate on the lab branch `lab/o186-candidate` (`92619404`, whose code this change is), four rounds a side in the order A B B A B A A B, each round the median of three runs, [the predictions](../../../shoal-spike-scan/results/o186/predictions.md) written first. <ul><li>The archived count took 0.1235 s [0.121, 0.126] against 0.1335 [0.132, 0.135]: 0.925 times, disjoint. Its walks a run fell from 43 to 16, 37 of side A's ending at their limit and none of side B's, its map reads from 200 to 182, and its pages rose from 4 to 14 (item 479), 4 again since [Resolved #479](resolved/aggregate-pages-read-on-to-their-work.md) with 18 walks.</li><li>The archived sum took 0.4485 s [0.441, 0.456] against 0.4895 [0.469, 0.495]: 0.916 times, disjoint, with the same walks and pages.</li><li>Every resident way, and the rows control in both states, overlapped side A's range, its walks, captures and captures past 100 µs the same.</li></ul> Two predictions missed: the time was expected to overlap and moved disjointly, and the pages were expected to stay as many and rose. No lab leg, since no walk of `Big`'s tablets meets the limit |

### O187. What holds europa's share of a scan through client pages

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-03), as decided with the user: a cluster scan's stream asks twice the tablets its last page read into, 4 to 64, rather than 64. Eight rounds on the lab's cluster found a scan of Big alone 1.31 times as fast and a whole scan beside the cell 0.49 of the time, the cell unmoved, europa answering 0.72 of the pages rather than 0.62 and idle for none of a scan ([the record](../future-work/scans/batch-by-reach.md#on-the-cluster)). Found by [F156](../features/shard-aggregates.md#on-the-lab)'s lab leg (2026-11-17) |
| **Impact** | ~~A scan of the lab's cluster through client pages is held by the Zen1 hosts' share of their 970 EVOs' time, so how soon it ends rests on how much of it europa answers. Over `Big` alone europa's scans read 43 to 51 MiB a second, its device busy about 29 ms of its 75 ms share a second and under half its 100 MiB byte ceiling, and its pages' takes waited all the same, 145 to 167 times a second for 28 to 39 ms each. It answered 0.43 of a rows scan's pages and 0.55 of a count's. X38's walk, through the bench's own driver, had it answer 0.69 at 131,000 partitions a second. Not followed: whether europa's lane runs dry before the Zen1 hosts' do and its streams steal too little (the bench records a tablet taken from another lane only on its own walk's path, never through client pages), or its takes wait their turn behind each other's ([item 355](resolved/scan-pages-served-in-turn.md)), which a take's wait counts too. **O182's cluster A/B** (2026-12-01, [the record](../future-work/scans/one-stream-a-shard.md#on-the-cluster)) moved it: at the client's default of one stream a shard europa answered 0.62 [0.61, 0.62] of Big alone's pages against 0.43 [0.42, 0.43] at two, and Big alone read 1.26 times as many partitions a second over its arm, the Zen1 members' own rate the same. A second page of each europa shard held europa back; how was not followed~~ **Found** (2026-12-03, [the cause](../future-work/scans/batch-by-reach.md#the-cause)): the arm's averages above took in each scan's tail, in which europa read nothing. Within a 2 s sample of its reading, europa is paced at 99.9 MiB a second, its byte ceiling, at one stream a shard and at two, and its takes wait on that ceiling. What held its share was its idle seconds, 29.6 a minute of Big alone at two streams a shard and 17.2 at one: a stream filled its page with 64 tablets and read about 1.4, a page in flight holds its batch out of every stealer's reach, and a member's streams refill from their own lane first, so each Zen1 member's last 64 tablets a stream were read at its device's share while europa stood idle. Two streams a shard hold twice as many. X38's walk asks a tablet at a time, so nothing was out of reach |
| **Difficulty** | ~~Unknown until its cause is found: the bench's client pages recording their steals first, then each member's streams' idle time and its takes' turns~~ Low: a stream keeps the tablets its next page asks (`Stream::want`), set from each page that moved; a page's facts count the tablets it took from another lane, and `ab-report.py` reads each member's dry seconds from its node's own series |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~None known. A change to how a client's driver deals or steals moves which copies a scan reads, which [Q38](../future-work/scans/copies-two-ways.md) settled~~ Measured on the lab: the Zen1 members read 2.2% fewer partitions a second, their map reads ahead through fewer tablets ([O209](#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets), applied since: a stream's batch taken nearest in key order, and the Zen1 members 1.070 times as fast as before it); Big alone took 1.7% more pages a million partitions, at its tail; leaders answered 0.39 of a scan's pages beside the cell against 0.28, which [Q38](../future-work/scans/copies-two-ways.md) settled as europa's to carry on the lab |
| **Benchmark** | `m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`, `ab-report.py big` for each member's share of the pages and `ab-report.py pace` for each device's share, and since O187 each member's dry seconds a minute, its paced MiB a second while it reads and its tablets taken from another lane (`ab-report.py big`), the pace of every member (`ab-report.py pace`). Measured 2026-12-03, d699fb57 against 771bfc28, four rounds a side |

### O188. A resident partition's encode step costs its loop about half a microsecond

| | |
| --- | --- |
| **Rank** | **optional**, **applied** (2026-12-04), sides B and C both, as the user chose on their figures. Found by [X42](../future-work/scans/scan-executors-priced.md) (2026-11-18), which settled [Q37](../future-work/scans/contract.md#q37-asked-again-scan-work-stays-on-the-shards-2026-11-18) on it: what costs a scan's shards is to be made cheaper on them, not moved off them. Taken up as three sides, decided with the user: A the tree before, B the same answers made cheaper, C B with the scan's filter and projection applied on the loop. **B**: every partition an encode step copies is written through one serializer for the step (`StepSerializer`) into a buffer reserved at its counted size, a sorted piece from its rows where they lie (`SortedPartition::piece_ref`), and the copy deadline's clock is read every fourth row. **C**: a scan's page in rows that filters or projects carries its spec to its encode steps (`WalkCall::spec`, `WalkBounds::spec`, `EncodeAsk::spec`), and an unsorted table's step holds each loaded row to the filter (`R::is_filtered`) and builds a kept row as its projection (`P::from_row`, dispatched by the generated `encode_tablet`), answering `Captured::Dropped` or `Captured::Projected`. Each hides the row's archive, is handed out as `WalkedKind::Dropped` or `Projected` and counted toward its page's bounds by the row's estimate; the rows encoder counts a dropped row as read and gathers a projection as it lies, and such a page reads on past a walk full of its bytes alone. Rows held as their archive's bytes, sorted tables, aggregates, listings and ordered pages are as on B. The record is `shoal-spike-scan/results/o188/README.md` |
| **Impact** | **Measured** in process on europa, two shards, 200,000 rows of a kibibyte, each its own partition: a resident scan's loop steps, its captures and encode steps, cost 518 to 549 ns of their loops' own cpu a row by F130's clock, every way of reading the table alike, about half of everything the shards' threads spent on the scan (1,177 to 1,599 ns a row). The step copies each planned partition off the loop as its archived form ([F126](../features/encodes-in-steps.md), [F137](../features/encode-steps-together.md)), so a table of one row a partition pays a step's fixed costs for every row: the lookup of its key, its serialization and the answer's message. Titan's shards spent about 2.8 times europa's a row on the same kind of scan, and its loop steps took 1.35 µs a row in [the link-pace sweep](../future-work/scans/link-pace.md#the-sweep), where a filtered resident scan moved the cell's read p99 3.19 times. **Applied, measured** (2026-12-04), side A against B and C, each built as one codegen unit. In process on europa (`what_an_encode_step_costs`, one shard, four rounds a side on the system's malloc and on mimalloc): a kibibyte item's encode step a row in rows cost 0.707 and 0.923 times A's on B, a sorted piece 0.607 and 0.650; a filtered scan's steps cost 0.126 and 0.167 times A's on C, a projected one's 0.318 and 0.276, and their shard 0.618 and 0.678, 0.725 and 0.747, every one disjoint. On titan (M24's exit harness's resident arms at the default share, the node on mimalloc, four rounds): the scan steps' own cpu a row read 0.800 to 0.836 times A's on B and 0.376 (filtered) and 0.438 (projected) on C, and the cell's read p99 beside a filtered scan 2,337 µs [2,277, 2,465] on A against 1,116 [958, 1,235] on C, 0.478, beside a projected one 0.627, both disjoint; beside a scan in rows, and on B, no move past the ranges |
| **Difficulty** | ~~Unknown until profiled.~~ **Profiled** on side A (europa, release, one shard, frame pointers, `shoal-spike-scan/results/o188/perf.sh` and `perf-groups.py`): a kibibyte item's encode steps were 74% allocator under the system's malloc and 48% under mimalloc, most of it `realloc` as `rkyv::to_bytes` grew each row's buffer from empty, 8 to 16% a serializer built for each row, 10 to 20% copies, and 1 to 2% the key's lookup and hash; a sorted table of a hundred kibibyte rows a partition spent 42 to 52% of its steps cloning a piece's rows into a partition of their own and 26 to 30% copying them. The encode steps were about three quarters of the loop steps' cost, the captures the rest. Moderate: a serializer for the step, buffers reserved at their size, and a piece written from where its rows lie |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~Not yet known.~~ B's buffers are reserved at the size a table counts a partition by, more than it archives to, the difference held until the page lets the bytes go. B's piece is cut over its rows where they lie, so item 350's deadline bounds its cut and its serialization follows, bounded by its rows and bytes. C moves W5's filter and projection onto the loop for a loaded unsorted row: the loop evaluates the typed filter where the task read archived rows, its pages are cut by its rows' counted sizes (a filtered scan took one page more), and in process a filtered scan of 64 B items cost its client 1.057 times A's under the system's malloc, that page, the one figure C's rule missed by. C's steps cost the sorted events 1.024 to 1.037 times B's in its shard, not placed |
| **Benchmark** | `what_an_encode_step_costs` (`shoal/tests/scan_cpu.rs`, ignored), `inproc-cgu1.sh` and `inproc-report.py`; titan's resident arms on M24's exit harness with sides (`PACE_ONLY=1 AB_ORDER="A B C"`, `p25`, `filtered`, `projected`), `lab-report.py` |

### O189. A scan page's merge costs more a partition than its work on its rows

| | |
| --- | --- |
| **Rank** | **optional**, **applied** (2026-12-05), sides B and C both, as the user chose on their figures. Found by [X42](../future-work/scans/scan-executors-priced.md) (2026-11-18). Taken up as O188 was, decided with the user: side A, the tree with its harness, profiled first in user and kernel cycles, the sides' designs taken to the user before either was built, and each measured in process on europa. **B** keeps every answer and moves and allocates less a partition: a partition's fit to its page judged by reference (`page_fit`) and only one it cuts moved into `split`, an earlier step's answer that needs no fold taken as it stands (`held_capture`), a partition of one record handed out with no vector of its pieces (`Handed`), an archived record a run read of a partition of one record folded where it lies (`fold_piece`), the page's containers reserved. **C** is B and the archive map's view stepped with no await wherever its next entry is read already or its page is in the scans' cache (`RunCursor::ready`, `MergeCursor::try_next`, `Scan::try_next`, `PageReads::head_now`), awaiting only where a map page must be read. The archived scan's reads were filed as [O211](#o211-a-walk-of-archived-one-row-partitions-reads-a-run-a-merge-job-a-tablet-at-a-time) and its clocks as [O212](#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice). The record is `shoal-spike-scan/results/o189/README.md` |
| **Impact** | **Applied, in process** on europa (`what_a_merge_costs`, one shard, the Optane, each side one codegen unit, four rounds a side on the system's malloc and mimalloc), kibibyte one-row partitions in rows on mimalloc: a resident page's merge 437 ns a row on A, 331 on B and 295 on C (0.674), its shard 0.872 times A's and its wall time 0.877; an archived page's merge and wave readers 1,711, 1,508 and 1,475 (0.862), the merge alone 0.758, its shard 0.953 and its wall time held by the device's pace. Every one disjoint, and the system's malloc alike. ~~**Measured** in process on europa, the same table of a row a partition: a scan page's merge, `PendingWalk::finish` with its wave readers, spent 370 to 390 ns of its shard's cpu a resident row and 1,244 to 1,296 ns an archived one by [F157](../features/scan-cpu-by-part.md)'s clock, against 93 to 230 ns for the page's task to validate, filter, project and encode the same rows. Resident, it takes each partition the loop encoded: a draw and a release on the scan budget, the encode step's answer awaited and its bookkeeping. Archived, it reads, verifies and hands out each record of its waves. And an archived scan's shards spent about 3,350 ns a row outside every counted part, the reactor's reads and its wakes while the device's share paced the page~~ (X42's, two shards) |
| **Difficulty** | ~~Unknown until profiled.~~ **Profiled** on side A (europa, release, one shard, frame pointers, user and kernel cycles, `shoal-spike-scan/results/o189/perf.sh` and `perf-groups.py`). A scan walks each of 4,096 tablets as a walk of its own, and two densities fit a resident merge as 2.1 µs a walk and 371 ns a partition, so its cost is its partitions', the walk's a tenth. Resident, 47% of the merge's cycles were its own code moving a partition's capture, archived entry and read state by value across awaits (`judge`, `encode_in_steps`, though an unsorted partition is never cut and a step's answer was held for nearly every partition), 32% the archive map's cursor stepped under resident keys for an entry a planned partition throws away, 9% the allocator. Archived, the reactor was 55% of the shard's cycles, io_uring's submission, completion and interrupts of 19 device reads a walk of 48 records ([O211](#o211-a-walk-of-archived-one-row-partitions-reads-a-run-a-merge-job-a-tablet-at-a-time)); the merge's own code 44% of its cycles, the allocator 18%, the map's cursor 18%, validation under 3%. F157's own clocks were 4 to 5% of the shard ([O212](#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)) |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~Not yet known.~~ None found. Both sides keep every answer, the merge's draws, its reads' checks and its key order (F118, F120, W5): B decides as `judge` decided and takes a held answer as `encode_in_steps` took it, and C's step with no await reads nothing of the device, so every map read is still admitted by its page's `RunReads` ([item 392](resolved/scan-map-reads-paced-and-read-ahead.md)). No way, table or state was slower than side A beyond its ranges by its shard's cpu, its client's or its wall time. A walk's fixed costs, about 2 µs of its merge, are untouched, so a table of few partitions a tablet saves less a row (0.78 at 12 a walk) |
| **Benchmark** | ~~`where_a_scans_cpu_lands`~~ `what_a_merge_costs` (`shoal/tests/scan_cpu.rs`, ignored): its merges' and readers' cpu and polls a row, the shard thread's cpu and kernel time a row, resident and archived; `inproc-cgu1.sh` and `inproc-report.py` |

### O190. A listing shares a recently read row whole, its inline bytes counted against its page

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-06), the second way: a page of fields alone captures a row held as its archive's bytes as its fields on the loop, made where it lies by `fields_apart_archived`, which the derive makes beside `fields_apart` and which never reads an inline byte (`BytesApart::without_bytes_archived`), and serializes it as the partition a loaded row's fields make ([F158](../features/bucket-listing-on-the-shard.md)). Measured in process alone, as decided with the user (below). Found by M26's review (2026-11-18). Nothing waits on it |
| **Impact** | **Measured** in process on europa (`what_a_listing_costs_an_entry`, the Optane, 20,000 inline objects a node of two shards). A get leaves the row it read resident as its archive's bytes (`MaybeLoaded::Accessible`), and a page of fields alone shares such a row whole, uncopied, since [F158](../features/bucket-listing-on-the-shard.md) captures only a loaded row as its fields. So a listing of objects of 16 KiB that were each read since the last restart walked 16,090 bytes an entry against 320 for rows captured as their fields, took 78 pages against 23, and listed 309,195 entries a second against 419,104 (389,277 to 466,808), the rate of rows captured whole. It copied about 12 bytes an entry on its loop. Each page's work bound counts the whole rows, and its draw holds them from the scan budget, so beside other listings or scans it sheds sooner. At 1 KiB it walked 1,019 bytes an entry and took no more pages. **Applied**, measured the same way twice on 2026-12-06, eight listings of every object got after the restart, captured as their fields and shared whole alternating ([F158's page](../features/bucket-listing-on-the-shard.md#a-recently-read-row-as-its-fields-o190)): at 16 KiB 414,234 entries a second (369,689 to 442,998) against 294,761 (289,832 to 297,853), and 411,360 against 293,318 in the second run, the ranges apart in both, walking 320 bytes an entry against 16,704 in 21 pages against 81, as rows captured as their fields do. The loop's captures and encode steps took 887 ns an entry against 747, about 100 more than a loaded row's fields take, and no step passed 100 µs on either side. At 1 KiB the ranges overlap |
| **Difficulty** | Low to place, unknown to judge. Three ways: plan an accessible row of a page of fields alone as archived where its chain has a fields record, so the walk reads the 320 bytes from its device rather than sharing 16 KiB of memory; capture it as its fields on the loop, ~~deserializing the whole row to strip it, which costs the loop a copy of its bytes~~ deserializing every field of the row where it lies but its inline bytes, as built, which costs the loop what a loaded row's fields cost it; or count a shared record against a page's work and draw by its fields' bytes alone, since sharing allocates nothing |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | The first trades a device read for memory already held, which a cold device makes dearer than the bytes it saves; the second spends the loop's time, which W7's step clause bounds, for a draw; the third lets a page hold more than its draw says while the row stays resident. Each needs a listing beside the cell measured before it is taken. **As taken:** the first was rejected on F158's own figures, its archived listing paced by its device's share at about 12,000 entries a second against some 300,000 shared from memory; the third on reading, since a shared row's fold copies it whole into the page's body off the loop (`SharedRecord::handed_out`), so a page counted by its fields' bytes would hold a copy of every inline byte it never drew for, and save nothing. The second, deserializing only the fields, costs the loop for a recently read row what F158 costs it for a loaded one, about 320 bytes deserialized and serialized, and takes the 16 KiB copy each row's fold made off the loop away from the same thread. M26's exit never judged that capture beside the cell: its listings beside the cell read `Inline` after a restart, from its fields records. So it was measured in process alone, the loop's step cpu and its steps past 100 µs beside the rate, as decided with the user on 2026-12-06, and ~~a lab check beside the cell is [filed as optional](todos.md#a-listing-of-recently-read-rows-beside-the-cell)~~ **judged on the lab beside the cell** (2026-12-17, [the record](../../../shoal-spike-scan/results/o190/README.md)), the cell beside 50 listings of `Inline` whose every copy was got after the restart, four rounds ABBA, one build with the row shared whole on side A: W7 held after O190 at the medians, the read p99 at 0.916 of its budget and the insert p99 at 0.845, where before it they were 1.01 and 0.977, the ranges overlapping and the read p99 during the listings the same (4.03 ms against 4.12). The fields capture cost the loop 74 to 242 ns more an entry and halved the page merges' polls past 100 µs (188 against 366), but the cluster listed 0.711 times as fast beside the cell ([O236](#o236-a-listing-of-recently-read-rows-lists-about-29-slower-beside-the-cell-since-o190)), and three capture steps passed 1 ms on their own cpu, none before ([item 495](known-issues.md#495-a-listing-of-recently-read-rows-holds-a-capture-step-past-1-ms-on-its-own-cpu-a-few-times-an-arm-since-o190)) |
| **Benchmark** | `what_a_listing_costs_an_entry`'s ~~`resident, read` leg against its `resident, fields` leg~~ `read, fields` and `read, shared` sides, beside its `resident, fields` leg: entries a second, bytes walked an entry, pages, and the loop's ns an entry and steps past 100 µs, at 1 KiB and 16 KiB |

### O191. A listing of inline objects reads its fields records a few at a time, scattered by merge job

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ ~~**built** (2026-12-06)~~ **applied** (2026-12-06), with [O211](#o211-a-walk-of-archived-one-row-partitions-reads-a-run-a-merge-job-a-tablet-at-a-time) by the same change: a scan page reads on into its next tablets' records and keeps them, the way decided with the user. Found by [M26's exit](../future-work/scans/m26-exit.md) (2026-11-18). Measured in process on europa first, side A first to check that its harness lays rows out as the lab's cluster did, then an A/B on M26's exit's harness; the record is `shoal-spike-scan/results/o191/`. Nothing waits on it |
| **Impact** | **Measured** on the lab, four rounds of a cluster of three listing 262,144 objects of 16 KiB held inline, every row archived after a restart: the listing read 1,335 and 1,207 device bytes an entry on titan's and hyperion's 970 EVOs and 1,016 on europa's Optane, where each entry walked 336 bytes. It read 3.0 entries a device read on the Zen1 hosts and 3.5 on europa, and its map 377, 367 and 302 bytes an entry. A bucket of 262,144 objects of 64 KiB held as stripes, whose rows walk the same 336 bytes an entry whole, read 21.7 archived entries a read and 194 map bytes an entry on the Zen1 hosts. A listing is paced by its devices' share of busy time ([F128](../features/device-time-pace.md)), so Inline listed alone at 26,463 entries a second [26,000, 27,200] and Striped at 95,000 [94,000, 98,100], part of that because 57% of Striped's rows on the Zen1 hosts were still resident. The cause by reading: a WAL segment of 40 MiB holds about 2,500 rows of 16 KiB objects, ~~so each merge job writes less than one row a tablet~~ and a merge job is one shard's, whose 700 to 800 tablets it holds about three rows of each, and F155 writes a job's fields records together after its whole records, in key order. A tablet's 64 fields records are then spread over about ~~64~~ 21 jobs' stretches, each read alone in 4 KiB, its few records followed at once by the shard's next tablets', and its map holds a run for each. In process (`what_a_scattered_listing_reads`, one shard, 256 tablets of 64 objects, a job holding 2.9 rows of each tablet and a tablet's rows in 21.9 jobs) a listing read 2.8 archived entries a device read and 511 device bytes an entry, the lab's layout. **Applied**, measured
in process on europa (2026-12-06, `inproc.sh`, four listings a side, reading on held and on alternating in one release
binary): **43.9 archived entries a device read against 2.8**, 347 device bytes an entry against 511, and 188,387
entries a second [174,701, 206,433] against 37,491 [36,426, 38,018], every range apart, at 16 KiB and alike at 1 KiB;
15,557 of the 16,384 entries came from records an earlier walk of their page kept. **On the lab** (2026-12-07, M26's
cluster, `Inline` alone, four rounds ABBA of two builds listing one load in turn): 45,600 entries a second [45,469,
46,017] against 41,092 [40,837, 41,387], 3.75 archived entries a read on the Zen1 hosts against 3.10, both apart, 18% of
their archived entries kept; but 1,049 device bytes an entry on the Zen1 hosts against 1,040, the ranges overlapping,
and 692 on europa against 665. A cluster's pages take shuffled tablets, so a run reads across other pages' records to
reach its own page's next tablet: it saves reads there, not bytes ([the record](../../../shoal-spike-scan/results/o191/README.md)) |
| **Difficulty** | ~~Unknown.~~ Moderate, as built. Three ways were weighed: an archive pass that gathers a tablet's fields records into one stretch, as a merge gathers its job's; a page's wave reading across a larger gap between a tablet's fields records ([F125](../features/page-reads-in-runs.md)'s run gap, 4 KiB); or fields records written per tablet into a file of their own. **The way taken** is none of them: a run a wave already makes reads on through its page's next tablets' records lying right after it, within the run gap and span and short of its next run, so it adds no read, and the page keeps those verified records, each in a buffer of its own, for the walk of their tablet, which takes one only where its own view names that very place ([F125](../features/page-reads-in-runs.md#reading-on-into-the-pages-next-tablets-o191), [F141](../features/scan-pages-over-tablets.md#what-a-page-keeps-for-its-later-walks-o191)). What it reads on is drawn apart and never waited for, and the page lets what it keeps go before it waits for room |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A pass that gathers fields records rewrites bytes no get reads; a wider gap reads whole records' bytes between fields records, which is what F155 set them apart to avoid; a file of fields records moves F155's invariants (the base is always the whole partition, a fields record dropped by any new base) onto two files. Each is measured by M26's exit's harness before it is taken. **As taken:** the wider gap was ruled out by reading, since a job's 40 MiB of whole records lies between two jobs' fields stretches, so no gap a run could read across joins them; the gathering pass was not taken, since the archive pass never visits a live, insert-only archive (`compactor.rs`), which a bucket of objects put and never replaced is. Reading on keeps up to a quarter of the scan budget and a second of its device's scans, and copies each record it reads on once; a run it grows past twice its own records' bytes copies its own records out too (F134). It pays most where a page's next tablets lie right after its own in a job: a standalone node's listing reads a page's tablets in order, but a cluster's deals them in an order drawn from the scan's id ([F153](../features/cluster-scan-driver.md)), so a page's next tablet lies several of its shard's tablets on, and a run grown through a gap of up to 4 KiB reads other pages' records to reach it: on the lab 18% of the Zen1 hosts' archived entries were kept, and their device bytes an entry did not fall, filed as [O213](#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records). **Since O213** (2026-12-17) a cluster scan deals its tablets in runs along each member's slot, and the Zen1 hosts' device bytes an entry fell to 0.810 times, their kept share of the archived 0.695 |
| **Benchmark** | M26's exit's `list/Inline/none` (`m26-exit-lab.sh`, `m26-exit-report.py`): device bytes an entry, entries a read and map bytes an entry by host, and entries a second; in process `what_a_scattered_listing_reads` (`shoal/tests/listings.rs`, ignored), held and on alternating by `faults::hold_read_on` |

### O192. A segment's merge holds its shard's thread for milliseconds a poll

| | |
| --- | --- |
| **Rank** | ✅ **Applied** (2026-12-07): a merge runs in a task queue of its own at the write queue's 500 µs goal and takes a step between items in every loop. ~~**optional**, unsettled.~~ Found by [X21](../future-work/scans/declared-order-priced.md#found-on-the-way) (2026-11-19). It is what [O16](#o16-compaction-shares-the-shards-executor) argued, measured. What it leaves past 1 ms is filed as [O214](#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll) (applied 2026-12-18, the map's commit stepped) and [O215](#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard) (measured 2026-12-19: at a node's allocator setting a merge's polls past 1 ms were 0.053 of `held`'s at 256 in flight and 0.0065 at 32, each left one item made long by a huge-page fault's compaction, mimalloc's collection or a map's doubling) |
| **Impact** | **Measured before** in process on a cluster of one, every poll of every compaction job of a table of 1 KiB rows timed by its own cpu (X21's spike build, `Polled`, `CLOCK_THREAD_CPUTIME_ID`), inserts of new partitions 32 and 256 in flight for 30 s, eight rounds, the table placed by its whole key and no index anywhere. On europa (four shards, the Optane) half of a job's polls ran past 100 µs of their own cpu, 7,834 of 15,377 a run at 32 in flight and 19,486 of 36,088 at 256, the longest 16.0 ms [15.6, 17.0] and 26.0 ms [23.7, 45.0]; the inserts' p50 was 0.52 ms and their p99.9 12.0 ms, their longest 33.7 ms. On titan (two shards, its 970 EVO) 572 of 705 at 32 in flight and 4,752 of 6,276 at 256, the longest 31.7 ms and 33.2 ms. **And on a side cluster** of the lab's three hosts (X21's cluster leg, eight side-rounds of two tables' `insert100` and `rw50` through `shoaladm bench`, 32 in flight): each table's jobs on titan and hyperion held a shard's thread 42 to 138 ms of its own cpu in one poll, 6,000 to 8,100 polls past 100 µs a node a side-round, with or without the index; europa's 17 to 31 ms in 2,500 to 3,500. Every write a shard holds waits behind such a poll, whatever its table. **Measured after** in process on europa (`shoal/tests/merge_holds.rs`, X21's writes shape, four shards, eight rounds a side, the merges' steps held and on alternating in one binary, [the record](../../../shoal-spike-scan/results/o192/README.md)): a job's longest poll fell from 18.0 ms to 1.24 ms at 32 in flight and from 28.5 to 2.8 ms at 256, none past 10 ms where held had 44 and 100 a run; the inserts' p99.9 fell from 11.5 to 5.8 ms and from 32.8 to 10.7 ms, the ranges apart, and their p99 at 256 from 10.7 to 7.2 ms, with no fewer inserts a second (1.02 and 1.03 of held's) and a merge job 1.16 and 1.41 times as long. **And on the lab** (the cell's `insert100` on M23's cluster of three, eight side-rounds ABBA, the commit before against the change): the inserts' p99.9 fell from 31.6 to 21.1 ms, the ranges apart, their p99 from 17.19 to 16.95, their rate and p50 the same, and each node's peak resident set 6 to 8% lower |
| **Difficulty** | ~~Low to place. By reading: a segment's job sorts every partition it took (`write_partition`, `compactor.rs:977-987`) and writes them back to back through a `DmaStreamWriter` (`write_records`), whose writes complete at once while its buffers have room, so its loop over a segment's tens of thousands of partitions awaits nothing that suspends and yields only when a buffer waits. A `yield_if_needed` a partition, or a bound on the bytes serialized a poll, and the sort taken in steps, would end each poll at the task queue's 100 µs goal~~ Moderate, and built so. **The compactor's queue had no goal to end a poll at**: it ran in the shard's `MediumPriority` queue, whose goal is 100 ms, and glommio's `yield_if_needed` gives the core up only on a latency-ring event, so a yield there let a write wait for its WAL sync's completion until that timer fired, and `yield_task_queue_now` never polls the reactor at all (O165 found the same). Side A's phases showed every part of a merge holding: a segment's decode in one poll, the apply, the sort and the first writes in another, the map's lookups, the repoint and the map's commit. So: a fourth queue a shard, `MergePriority`, at medium's 500 shares and the write queue's 500 µs goal (`steps::MERGE_GOAL`); a step (`steps::merge_step`) after every frame, partition, fields record and repointed entry, and every 64 keys of the map's `lookup_many`, its stage and its run merges; a segment read in spans of 512 KiB, since a buffered read's kernel copy runs in the poll that submits it; and the sort by keys in runs of 2,048 merged by a heap ([Compaction](../storage/compaction.md#a-merge-gives-its-shard-up-between-items)). The goal was planned at the scan queue's 100 µs: it cut the tails as much but cost a saturated shard 5.6% of its inserts and 15% on their p50, so 500 µs was taken with the user |
| **Depends on** | Nothing |
| **Blocks** | Nothing. It **raised** every write's tail on a shard that merges, which W12's write budgets and a declared order's ([X21](../future-work/scans/declared-order-priced.md)) are judged beside |
| **Tradeoff** | Measured: a merge takes its share of a busy shard in steps where it held the shard until it suspended, so a job ran 1.16 times as long at 32 in flight and 1.41 at 256 (its longest 1.21 and 1.62), its rows resident that much longer; its jobs kept up with the inserts either way, a window's partitions merged over inserted 1.02 and 1.01 on against 1.03 and 1.01 held. On the lab a Zen1 host had a segment compacting half as often again (a mean of 0.064 against 0.042 on hyperion), its WAL retaining the same segments. The goal's timer and the steps cost a saturated shard nothing measurable in inserts a second |
| **Benchmark** | `shoal/tests/merge_holds.rs`'s `what_a_merge_holds`, run by `shoal-spike-scan/results/o192/inproc.sh` and read by `inproc-report.py`: every job's polls past 100 µs, 1 ms and 10 ms of their own cpu by the phases they ran in, the longest, the inserts' latencies and a job's wall, `faults::hold_merge_yields` running the tree as before in the same binary; and the cell's `insert100` on the lab (`m23-lab.sh`, `CELL_ONLY=1`), an A/B of two builds. X21's own harness (`x21-host.sh`) runs on its spike branch alone. No `shoal-bench` capture was taken, as for O191: the A/Bs are the evidence |

### O193. An order index's runs grow as the log of its commits

| | |
| --- | --- |
| **Rank** | ✅ **Applied** (2026-12-08): an index's oldest run takes in the stretch of four right above it once they hold a quarter of it, lazy leveling with a size ratio of 4, chosen with the user over leveling above level 2 and a log behind the delta. ~~**optional**, unsettled.~~ Found by [F162](../features/order-index-storage.md#limitations) (2026-11-20), M27's first step. Nothing waits on it. Reading the index for its harness found [item 484](resolved/order-index-page-reads-counted.md), fixed first |
| **Impact** | ~~**Simulated, not measured on a node.**~~ F162 merges an order index's runs by tiering, four of a level into one of the next, which rewrites an entry once a level: 3.0 times over 64 commits of one size and 5.7 over 10,000, where X21's spike's rule rewrote 4.7 to 6.2 in 40 s. It holds three runs a level: 14 after 1,000 commits, 19 after 10,000 and 24 after 100,000, ~~where every merge is taken as its commit lands~~ since [Resolved #447](resolved/order-index-merges-strand-no-run.md) also where merges run beside commits, as they do: before it titan's index on M27's exit's SSD layout held 51 to 60 runs, and its covering pages read 45 index pages a page. A covering ordered page reads an index page from each run whose span covers its value, 2.5 to 3.1 pages over X21's few runs, so up to several times that over many; and each run's filter adds its false positives, under one in a hundred at 12 bits a key as F162's filter test holds them, to a probe's unknowns, which M27's collision check would read a page for. **Levels count merges, not entries**, so an index whose live entries stop growing keeps gaining them. **Measured** in process on europa (2026-12-08, `shoal/tests/order_runs.rs`, a standalone node of two shards whose intent logs rotate at 16 KiB, four million writes making about 13,500 commits an index, four rounds a side, the rule held to tiering by `faults::hold_lazy_merges` in the same binary, [the record](../../../shoal-spike-scan/results/o193/README.md)). Where the live entries stop growing (`bounded`, random days of a fixed set, one write in eight a delete): **at most 15 runs an index against 21**, 8.0 on average over the load against 10.6, and **a covering page's first page read 2.6 index pages from the device against 6.7**, answering 4,729 pages a second against 654, every range apart. Where every write is a new entry (`grow`): 20.5 runs at the most against 21.5, overlapping, 10.1 on average against 10.9, and 5.7 index pages a page against 7.0, apart. The writes a second and the process's cpu a write were the same on every side |
| **Difficulty** | ~~Moderate. Two levers, alone or together: a log behind the delta, flushed into runs only at a size cap, as the archive map's intent log is, so a run holds thirty or more commits and the levels are fewer; or lazy leveling with a size ratio, the oldest run alone at the bottom and absorbing the level above it only when that level is full, which the simulation priced at about the same rewrites and two runs fewer a level.~~ Low, as built: `merge::plan` takes a ratio, and where the stretch it chooses lies right above an unheld oldest run of a higher level and holds at least a quarter of its entries (`ABSORB_RATIO`), the merge takes the oldest in too, five inputs (`MOST_INPUTS`), its level kept and its removals dropped; a reservation holds five ids, and a merge is known by its stretch's level. No format changes. **The simulation's "about the same rewrites and two runs fewer a level" does not hold**: the oldest run alone is lazy leveling, and the levels above it still hold three runs each. Modelled over 100,000 commits it is about the same rewrites and 13 runs at the most against 24 where the live entries stop at 300 commits' worth, but while they keep growing a run fewer for 1.3 more rewrites an entry, and 29 to 34% more rewrites over 64 to 1,000 commits. A fixed cap on the runs was simulated and rejected (F162's alternatives); so were leveling above level 2, at about 1.9 times the writes, and a log behind the delta, at about 90 MB of delta a table a shard (F162's alternatives, with the model's figures) |
| **Depends on** | M27 wiring the index, so a node's commits are what make its runs |
| **Blocks** | Nothing. It ~~**raises**~~ raised a covering ordered page's index reads on a long-lived node and a probe's unknowns |
| **Tradeoff** | ~~A log costs a write of every entry at its commit and the delta's memory until its flush; fewer runs cost rewrites at the bottom. Both trade write cpu, which X21's rule 1 judges, for read pages, which its rule 2 does.~~ **Measured**: an entry was rewritten 1.25 times as often on `bounded` (6.65 against 5.32) and 1.18 on `grow` (6.93 against 5.87), every range apart, at this harness's 13,500 commits an index of about 154 entries each. The writes a second and the process's cpu a write did not move, but a merge here is small and runs on its shard's compactor queue: a saturated shard's inserts (X21's rule 1) and a Zen1 host's merges, two to three times europa's an entry, were not measured. At a half of the oldest run (`faults::set_absorb_ratio`, `lazy2`) the rewrites were within 2% and 8% of tiering's, for 17 runs at the most and 3.7 device pages a page on `bounded`: the cheaper trade, kept as the lever if the rewrites show |
| **Benchmark** | `what_an_index_of_many_commits_costs` (`shoal/tests/order_runs.rs`, ignored), run by `shoal-spike-scan/results/o193/inproc.sh` and read by `inproc-report.py`: each index's runs at the most and on average over a load, an entry's rewrites, the writes a second and the process's cpu a write, and a covering page's index pages from the device and cached after a restart, by shape and side (`tiered`, `lazy`, `lazy2`) in one binary. ~~X21's pages leg on F162's lab branch (covering pages' index reads by run count) beside its writes leg (`x21-host.sh`, `x21-report.py`), on an index of many commits~~: X21's legs run only on a lab branch never merged, and their indexes held a few hundred commits. No `shoal-bench` capture was taken, as for O191 and O192 |

### O194. A shard's allocator walks its whole heap every 10,000 slow allocations

| | |
| --- | --- |
| **Rank** | ~~**optional**, unsettled~~ **applied** (2026-12-09): every unit `shoaladm` renders sets `Environment=MIMALLOC_GENERIC_COLLECT=1000000` (`ALLOCATOR_GENERIC_COLLECT`, `deploy/unit.rs`), beside item 353's purge delay, once its memory beside the cell was measured ([the record](../../../shoal-spike-scan/results/o194/README.md)). Found by [M27's first step](../features/order-index-storage.md#performance) on F162's lab branch (2026-11-20), chasing the order index's few polls of 600 to 1,321 µs. Taken in the lab for that step's rerun (`x21-host.sh` exports `MIMALLOC_GENERIC_COLLECT=1000000` on every side), ~~**not for deployed nodes**, which run mimalloc's default~~ and for deployed nodes since. A node run by hand keeps mimalloc's 10,000 unless its environment names another, and so did O192's in-process merge harness and every merge figure taken with it until [O214](#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)'s record found it (2026-12-18): at the ceiling a merge's polls past 1 ms fell by nine in ten and more, the stall [O215](#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard) read as late timers. At the ceiling a collection still takes 0.9 to 1.4 ms, and holds about 4.5 of a merge's polls past 1 ms a run at 256 in flight (O215's trace, 2026-12-19) |
| **Impact** | **Measured** in process on europa (four shards, a table of 1 KiB rows, inserts 256 in flight, the order index on). mimalloc v2 (`libmimalloc-sys` 0.1.44) runs `mi_heap_collect` from `_mi_malloc_generic` every `generic_collect` slow-path allocations, 10,000 by default, and that collection visits every page the thread's heap holds. Counted by a uprobe on `mi_heap_collect_ex`: **each shard collected 1,823 to 2,048 times in a run of about a minute, some thirty a second, 577 to 612 µs on average and up to 1.4 to 3.8 ms, nine in ten past 100 µs**, about 2% of every shard's cpu, each one inside whatever poll made the allocation. At 1,000,000, mimalloc's ceiling, 21 or 22 a run, 658 to 722 µs on average. Inserts a second were 105,383 to 110,745 at the default and 111,291 to 117,084 at the ceiling, four rounds each, the ranges disjoint. Every sample bpftrace's timer took inside three of the order index's long polls was `mi_heap_collect_ex` or `_mi_page_free_collect`; a control task of fixed work that allocates nothing never met one. **On the lab's cell** (2026-12-09, `m23-lab.sh` `CELL_ONLY=1`, `rw50` and `insert100`, eight side-rounds a leg, one build, side A put back to 10,000 by the drop-in): at 6 GiB a node, each host's resident set at the ceiling was 1.018 to 1.044 of the default's at the medians, the ranges overlapping, and what it held beyond its rows and indexes 0.905 to 1.033, no node evicting on either side; at 1350 MiB, every node evicting, each host's partitions evicted for its memory were 0.973 to 1.031 of the default's over both arms. The cell's rates and its insert and get p99 moved under 4% on both legs, the ranges overlapping: its tail in the drives' loaded state is their flushes, and a Zen1 shard's collections were not timed |
| **Difficulty** | Low to place, as item 353's purge delay was: `Environment=MIMALLOC_GENERIC_COLLECT=1000000` in every unit `shoaladm` renders (`deploy/unit.rs`, beside `ALLOCATOR_PURGE_DELAY_MS`), ~~or the option set at a node's start~~ as built, its test `every_unit_collects_its_allocators_heap_at_its_ceiling`. The ceiling leaves a collection once every few seconds a shard, each as long as before; taking it off a shard's polls altogether, mimalloc v3's heaps or a collection the node schedules itself, is unexplored |
| **Depends on** | Nothing |
| **Blocks** | Nothing. It **raises** every shard's poll that allocates: every write's and read's tail, and W12's step budgets for scans and for a declared order's index, which M27's first step judges |
| **Tradeoff** | A thread frees a page it emptied itself as it empties, whatever the setting. What the periodic collection adds is the pages other threads emptied, blocks a shard allocated and another thread freed, which wait for a collection or for an allocation that scans their size's queue. Collected a hundred times less often, a shard may hold such pages longer, and a node's memory is judged on its resident set every 250 ms ([Resolved #149](resolved/node-memory-budget.md), item 353). ~~Measured on each node's resident set and evictions beside the cell before it is taken~~ **Measured**: beside the cell a node at the ceiling held no more memory beyond what its engine counts at 6 GiB, and evicted no more at a budget under the cell's peak. A load whose shards free many of each other's blocks in size classes they then stop allocating in would hold more until a collection, which the cell does not make |
| **Benchmark** | X21's writes leg (`x21-host.sh`, `GENERIC_COLLECT` of 10,000 against 1,000,000) and the reference cell on the lab (`m23-lab.sh`, `CELL_ONLY=1`, ~~`AB_A_ENV`/`AB_B_ENV`~~ `AB_A_ENV="MIMALLOC_GENERIC_COLLECT=10000"` over a build at the change, at 6 GiB and at 1350 MiB), each node's resident set, evictions and insert p99 beside the inserts a second, read by `cell-ab-report.py` and `o194/overhead-report.py` (what a node holds beyond its rows and indexes, and its evictions a thousand rows). No `shoal-bench` capture was taken, as for O192 |

### O195. A shard returns what it freed to the kernel in bursts of milliseconds

| | |
| --- | --- |
| **Rank** | ~~**optional**, unsettled~~ **measured, not taken** (2026-12-10), as decided with the user: no setting of mimalloc's bounds a burst, and the purge off, the only setting that met the gate, evicts at every check past a node's memory. The purge stays at 100 ms; a purge a thread spends from a budget, in a fork, is [O219](#o219-a-threads-purge-spends-from-a-budget). Found by [M27's first step](../features/order-index-storage.md#performance) on F162's lab branch (2026-11-20), chasing the order index's polls of 230 to 1,359 µs in its reap and its sync, which its second run met with O194 already taken. Taken in the lab for that step's last run (`x21-host.sh` exports `MIMALLOC_PURGE_DELAY=-1` on every side), **not for deployed nodes**, which may not run it ([Resolved #149](resolved/node-memory-budget.md)). **Swept in process** (2026-12-10, [the record](../../../shoal-spike-scan/results/o195/README.md)): no setting of mimalloc v2's and neither of v3's met the gate the user set (no burst past 500 µs, a quarter of today's past 100 µs); only the purge off did. ~~The lever is the user's to choose~~ |
| **Impact** | **Measured** in process on europa (four shards, a table of 1 KiB rows, inserts 256 in flight, the order index on, O194's ceiling set). mimalloc v2 returns what a thread freed to the kernel once its purge delay has passed (100 ms, item 353's), and a free that empties a page or a segment then purges every range whose delay ran out, all at once. Every `madvise` of the driver past 5 µs, counted by bpftrace: **each shard returned 0.5 to 3.4 GiB in 42 s by `MADV_DONTNEED`, in 231 to 245 bursts, of which 24 to 55 held its thread past 100 µs, the longest 1.3 to 3.7 ms and 30 to 64 MiB.** One of the index's polls, 1,359 µs in its run's sync, held 31 of them back to back, one of 10 MiB for 203 µs, and bpftrace's timer took its samples in the kernel's freeing of pages. With the purge off (`-1`) against 100 ms, four rounds each in ABBA order, no index poll passed 117 µs, against 230, 335 and 628 µs in three of the four at 100 ms; inserts a second were 93,609 to 100,660 off and 98,542 to 102,125 on, the ranges overlapping, and no row was evicted on either side. The memory is the whole shard's, its rows' and its jobs' far more than the index's: a burst lands in whichever poll frees as the delay runs out, the index's reap and sync among them because they free a run's directory and its writer's buffers. **The sweep** (2026-12-10, in process on europa, `what_a_merge_holds` at 256 in flight, four shards, a 30 s window, four runs a side, each a process of its own; a *burst* is a thread's `MADV_DONTNEED`s, `MADV_FREE`s and `munmap`s each begun within 20 µs of the last one's end, by `o195-bursts.bt`). At 100 ms, today's: 231 [203, 250] bursts past 100 µs a run, about 58 a shard, the longest 1.0 to 2.5 ms and 26 to 45 MiB, about one of v2's 32 MiB segments, where no single call passed 327 µs. `PURGE_EXTEND_DELAY=0`, which stops a segment's purge receding with each free, returned 30% more often in bursts as long (1.25 times as many past 100 µs); delays of 50, 25 and 10 ms made 1.6 to 3.2 times as many bursts of the same length, with up to 2.5 times the faults and twice the TLB shootdowns; `MADV_FREE` lengthened every call (bursts of 4.2 to 5.8 ms) but spared the refaults (1,157 faults a second against 16,513); without huge pages there were 1.28 times as many; mimalloc v3 returned rarely (44 past 100 µs at its 1 s default) and in bursts of 10.6 to 16.7 ms and up to 191 MiB, an arena's expired ranges at once. With the purge off, none, and its resident set at the window's end was no higher (6,609 MiB against 6,697, the ranges overlapping): every side ends at the 6 GiB budget, where eviction holds it. A burst is what a poll's frees brought due together, not what piled up while the purge receded |
| **Difficulty** | ~~Moderate, and unexplored.~~ **Moderate at the least, as swept**: no setting a unit can carry bounds a burst. A node cannot leave the purge off: its budget is judged on its resident set every 250 ms, so what is never returned is counted as held. **Measured** (2026-12-10, in process at a node memory of 4 GiB, two runs a side, `MERGE_HOLD_NODE_MEMORY`): past its memory a node with the purge off evicts at every check, since its resident set never falls, 171.5 passes a run against 11.5 and 1.70 times the partitions, and sits past its floor at 151.5 checks a run against none. Without a node memory it held no more than at 100 ms. ~~The levers are to purge on a task the node schedules between its polls rather than inside a free, to keep each burst small (a shorter delay purges more often and less at a time, the opposite of item 353's move from 10 ms to 100 ms, which halved the long captures then), to return memory by `MADV_FREE` (`MIMALLOC_PURGE_DECOMMITS=0`), which defers the freeing to the kernel's reclaim, or mimalloc v3's heaps~~ Shorter delays, `MADV_FREE`, no huge pages and v3 were swept and none bounds a burst. What is left: a purge a thread spends from a budget, the rest held for a later free or allocation or for a purge the node schedules between its polls, which needs a fork of `libmimalloc-sys` (v2 has no call that purges alone, and a cap on one segment's purge would not bound a poll that frees across segments); ~~or the frees themselves, if a few structures dropped whole make the bursts, kept in use as [F136](../features/capture-allocates-nothing.md) kept a capture's collections, found by a trace of a long burst's callers~~ not the frees: traced on a build with frame pointers, what empties the pages the purge returns is the shard's whole churn (35.5 GiB emptied in two 25 s windows, about ten times what was returned), merges about 29% of the bytes, the apply path's intents 22%, the shard loop's own frames 12%, eviction 10%, the WAL 8%, the paged index's commit 4% and the resident map's growth 3.5%, so no few structures can be kept in use instead; and a burst lands in whatever allocation or free next touches a due segment, an intent's deserialization and the resident map's rehash the most, none a quarter |
| **Depends on** | Nothing |
| **Blocks** | Nothing. It **raises** every shard's poll that frees as a purge comes due: every write's and read's tail, and W12's step budgets, which M27's first step judges |
| **Tradeoff** | Memory returned later, or lazily, is counted in the resident set until it is, and a node past its budget evicts rows to make room it already holds ([Resolved #149](resolved/node-memory-budget.md), item 353). Measured on each node's resident set and evictions beside the cell before it is taken |
| **Benchmark** | ~~X21's writes leg (`x21-host.sh`, `PURGE_DELAY` of 100 against -1, or whatever lever is tried) with bpftrace on the driver's `madvise`~~ In process: `shoal-spike-scan/results/o195/inproc.sh`, `what_a_merge_holds` (`shoal/tests/merge_holds.rs`) one run a process a side of mimalloc's settings, with `o195-bursts.bt` on the node's threads, read by `o195/inproc-report.py` (bursts past 100 µs and 500 µs, the longest, returns and faults a second, TLB shootdowns, resident set, inserts a second and merge polls). On the lab: the reference cell (`m23-lab.sh`, `CELL_ONLY=1`, `AB_A_ENV`/`AB_B_ENV`), each node's resident set, evictions and insert p99 beside the inserts a second |

### O196. An order index's step runs on past its 20 µs where its host stalls it

| | |
| --- | --- |
| **Rank** | ~~**wanted before the rest of M27 wires the index**, as decided with the user on 2026-11-21~~ **applied** (2026-11-21): a step plans each unit of its work by what that kind has cost and gives the shard up before one that would carry it past 20 µs ([F162's page](../features/order-index-storage.md#design-choices)). On X21's writes and mixes legs again ([O196 on the lab](../future-work/scans/m27-index-lab.md#o196-on-the-lab), 2026-11-21) the step clause held on seven arms of eight, the arm that had missed among them, and missed on europa's `insert256` by 12 µs. There, every index poll past 100 µs is a stall of about 100 µs inside a unit of a few microseconds, met seven times as often as the control meets one: europa's memory system's, which a control that reads memory meets more often still ([Resolved #434](resolved/memory-wide-stalls.md)). As decided with the user, O196 is applied with that arm and the job cpu's bound recorded as unmet. Found by [M27's first step](../future-work/scans/m27-index-lab.md) on F162's lab branch, whose step clause, judged per arm against a control task's longest stretch, missed on one arm by 10 µs and held on the other seven. M27's exit judges the step clause again on the product |
| **Impact** | **Measured** in process on europa (four shards, a table of 1 KiB rows, inserts 100 in flight, the allocator's collection at its ceiling and its purge off, O194's and O195's lab settings). Over the eight rounds of `insert100`, 6 of the index's 126,635 commit and merge polls passed 100 µs of their own cpu, at 104 to 114 µs, at most one a run: five in a commit's or a merge's step and one in a page's seal and write into its run's stream, with no page fault or switch in any. The control task, 20 µs of arithmetic every millisecond in the same queue, reached 104 µs over the same rounds, but in five of the six rounds the index's long poll came in, its longest was 55 to 63 µs while the index's reached 104 to 111. The second run missed the same arm by 4 µs (109 against 105). On every other arm of both hosts the index's longest stayed within the control's. F162's own timing put a commit's longest poll at 25 to 50 µs on europa and 34 to 50 on titan, and a merge's at 35 to 47 and 52 to 65, against a step of 20 µs, so a stall of the host's, the 50 µs or so the control meets, lands on a poll already longer than the control's |
| **Difficulty** | ~~Low to moderate, and unexplored: first find where a step's time goes past its 20 µs. A step reads its clock every 16 entries and at every page, about 2 µs apart on europa; the time after its last read is a page's finish and, when its 128 KiB buffer is full, a direct write's submission (34 to 42 µs of a poll on titan in F162's timing); and the wall a step measures includes a stall it met, so it yields at its next read, not before it. The levers are a clock read before a page's finish and before a write is submitted, a write's submission in a poll of its own, a shorter `STEP` or `CHECK_ENTRIES`, or a step measured by its own cpu~~ Moderate, as built: `merge::Budget` begins every unit through `make_room`, its costs learned and kept on the index (`StepCosts`), one budget through a commit's or a merge's drain and reap, and a run's read handle duplicated from its writer's file. A write's submission was never the cost F162's timing took it for: the page that fills the buffer costs 0.4 to 2 µs at the median |
| **Depends on** | Nothing |
| **Blocks** | The rest of M27, as decided: its exit judges W12's step clause on a node with the index wired |
| **Tradeoff** | Each yield and each clock read is cpu a write: the index's part of a job's cpu at 256 in flight was 376 ns a write on europa and 582 on titan in the third run. A shorter step yields more often for the same entries. As built, titan's commits and merge took 31% more polls in F162's timing and about 5% more cpu an entry; europa's cpu ranges overlapped. On the lab the index's part of a job's cpu at 256 was 422 ns on europa and 651 on titan, past the acceptance's 10% (414 and 640) by 8 and 11 ns, where the side without the index, the same build, moved 265 ns on europa between the two runs |
| **Benchmark** | F162's timing (`the_longest_poll_of_a_merge_of_a_million_entries`, each poll's own cpu) and X21's writes leg on F162's lab branch (`x21-host.sh`, `x21-report.py`), the step clause judged per arm against the control's longest stretch over the same rounds |

**Where the time went** (2026-11-21), found first on a branch never merged (`o196-diag`) that marked each unit's
edges by the wall, beside a control task polled in turn with the index in F162's timing:

- On europa the index's polls past 25 µs came at the control's rate, about one in a thousand. Its own part was a
  step's last unit, a microsecond at the median: polls of 21.1 µs at the median and 23 at the 99th percentile.
- On titan a merge's polls were 22.8 µs at the median, and 8.8% of them passed 25 µs where 1.3% of the control's did.
  A run of 16 merged entries costs 4 to 7 µs there, and a step that had run 19 µs began one.
- A commit's longest polls on titan held three turns in one poll: the finished run's open (24 to 32 µs of glommio's
  `statx`, `fstatfs` and sysfs reads), the install and the manifest's page.
- The diagnostic's own sample buffers, grown as it ran, first showed blocks of 16 and 32 page faults in the index's
  polls. Every buffer it fills is written before it is timed since.

**As built**, the same timing at the commit before and at O196's (three runs on europa, six on titan in ABBA order),
every commit and merge poll's own cpu:

| | europa before | europa after | titan before | titan after |
| --- | ---: | ---: | ---: | ---: |
| a poll's median, µs | 21.1 to 21.2 | 19.3 to 19.6 | 22.0 to 22.2 | 18.6 to 18.8 |
| a poll's 99th percentile, µs | 23.2 to 23.6 | 20.8 to 21.0 | 26.6 to 27.2 | 21.3 to 21.6 |
| polls past 25 µs a run | 23 to 38 | 4 to 9 | 1,015 to 1,485 | 61 to 74 |
| the control's 99th percentile, µs | 23.3 to 23.7 | 23.4 to 23.7 | 20.1 to 24.5 | 23.0 to 25.6 |

**On the lab** ([O196 on the lab](../future-work/scans/m27-index-lab.md#o196-on-the-lab)), X21's writes and mixes legs on the lab branch with O196's planned steps,
against the third run of M27's first step. Each figure is the index's longest commit or merge poll over an arm's rounds,
and its floor, 100 µs or the control's longest stretch over the same rounds, whichever is longer, in µs:

| Arm | Third run | O196 | Index polls past 100 µs, third run against O196 |
| --- | ---: | ---: | ---: |
| europa `insert100` | 114 against 104, missed | 110 against 115, held | 6 against 3 |
| europa `insert256` | 114 against 125, held | 126 against 114, **missed** | 35 against 22 |
| europa `rw50` | 103 against 106 | 101 against 110 | 1 against 1 |
| titan `insert256` | 115 against 169 | 98 against 124 | 2 against 0 |
| every other arm | held | held | none |

Europa's long polls held their longest stretch in a walk of entries, a page's write or a drain, with no page fault, and
came 2.30 times a second of the index's own cpu at 256 in flight (3.54 before O196) against the control's 0.33.
They were traced to europa's memory system, which stalls memory-wide under that load: a control that reads memory met
them 5.28 times a second of its cpu where the index met them 1.40, and judged against it the arm held, 122 µs against 144
([Resolved #434](resolved/memory-wide-stalls.md)).

### O197. An ordered page of whole rows walks each partition alone

| | |
| --- | --- |
| **Rank** | ~~Not scheduled.~~ Found building [F166](../features/ordered-pages.md) (2026-11-22). ~~Taken within M27, no longer optional, as the user decided after [M27's exit](../future-work/scans/m27-exit.md#before-m27-is-delivered) (2026-11-22)~~ **Applied** (2026-11-23): a step of an ordered page's partitions is one walk of their keys, named in the index's order ([a walk of named keys](../features/tablet-walk.md#a-walk-of-named-keys)). Measured in process below; the side cluster's figure is [`m27-exit-again`](../future-work/scans/whats-left-todo.md#finishing-m27)'s to take |
| **Impact** | ~~**Not measured.**~~ **Measured in process** (2026-11-23, below), and **on the lab** by M27's exit again (2026-11-27 and 28, below): resident whole rows 25.6 times as fast and archived 4.7 times on europa's Optane, archived 2.7 times on its disk with the read value's records scattered day-major, a walk a step where it was one a row. Before it: a page of whole rows reads its index 32 entries a step and walks each entry's partition alone (`PageTask::walk_span` over the one key): a message to its shard's loop, a planned walk and an encode step an entry, beside the read of the partition itself. On a disk the partition's seek is most of it, X21's 300 to 430 a second; resident, the walk's own work is all of it. **Measured by [M27's exit](../future-work/scans/m27-exit.md)** (2026-11-22): in process at one in flight, 2,765 partitions a second on europa's Optane and 476 on titan's 970 EVO, and 12 to 14 on a disk, each paced at its device's time a partition, 0.008 to 6.0 ms; on the side cluster, a placement value's whole rows alone after a restart at 1,315 a second against 284,585 of its entries, and 210 beside the reference cell. Every partition is a device read of its own, so a device's share binds read by read, and a lone small record's read teaches its device a cost a byte past its own ([item 449](resolved/scan-cost-taught-by-device-bytes.md), since resolved) |
| **Difficulty** | Moderate, as built: a walk of named keys (`NamedKeys`, riding `WalkCall` and the second inbox beside a position, held to its range by `named_refusal`), a capture that looks each key up alone (`capture_named`), an archive view of exactly those keys (`PagedIndex::scan_points`, `ArchivedWalk::in_order`), and five comparisons of the walk's merge, reads ahead and encode answers moved onto one order (`walk_before`). The page covers the prefix of its step the walk covered (`cover_named`), and a shed's cut is mapped to its entry (`cut_through`) |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A walk of several keys holds them all in its page's draw until the last is read, as the plan said. Its view reads every named key's map pages before its first archived partition is merged, since it is read whole to be put in the index's order; at most a step's 32 keys a walk, each a page of a run at most |
| **Benchmark** | The bench's ordered kind with `--order-rows` ([F168](../features/bench-ordered-scans.md)), resident and after a restart, on the side cluster at `m27-exit-again`; in process, `what_an_ordered_page_of_whole_rows_costs` (`shoal/tests/ordered_pages.rs`, ignored), one sensor's whole rows through `client.ordered_rows`, resident and after a restart, its storage where `SHOAL_ORDERED_DIR` names |

**As built** (2026-11-23). Each of a step's 32 walks paid, beside its partition's read, a budget draw and a message to
its shard's loop, two copy checks, a wait in the loop's second inbox for its capture, a capture that looked at every
resident key of the tablet, a view that read 16 of the map's pages ahead of its key, a wave of one read, an encode step,
and a `take` of a chunk of its own. Now one walk does each of these once for a step. It looks up only its keys, and
its view reads only the map pages that hold them. Its records go out in one wave, joined into runs where they lie
together, up to sixteen in flight and paced a group at a time (item 346). Its resident partitions are encoded in
batches (F137).

**In the index's order, not by key.** A walk in key order, its partitions put in the index's order after it, was
rejected. A walk stops part way at its page's bytes, its budget, or a second of its device's pace, and then it has
covered a prefix of its keys in *its* order. In key order that is a scattered set of the step, and the page could hand
out only the prefix of it in the index's order, reading the rest again on the next page. Under a binding pace that is
most of every page: a disk's first wave holds about a second of its pace, some fifteen records, and the index's prefix
of the fifteen smallest keys of 32 is about one entry, where a walk a partition hands out thirteen. So the walk merges
its resident capture and its archive's view in the order its keys were named. Every comparison it makes goes through
that order, and every cut lands on a prefix of the step.

**Measured in process** (2026-11-23) on europa, a standalone node ~~on cpus 12 to 15 under `taskset`~~ of two shards on
cpus 16 and 1, beside europa's tmdb node, its `taskset -c 12-15` placing the client alone
([Resolved #472](resolved/timings-placed-off-pinned-cores.md); the figures stand as europa's), every scan setting
its default, by `what_an_ordered_page_of_whole_rows_costs` (`ordered_pages.rs`, ignored), each side's release build of
the test at `92da10e2` and at this change. Four runs a side in ABBA order, two rounds, each run reading the sensor whole
through `client.ordered_rows` several times resident and then again after a restart that evicts every row. Medians and
ranges are of every read, and every run's median was disjoint between the two sides:

| Leg | State | Before, rows a second | After | Ratio | Walks a row | Archive reads a row |
| --- | --- | ---: | ---: | ---: | --- | --- |
| Optane, one sensor's 20,000 rows of ~100 bytes, 16 reads a side | resident | 24,308 [23,797, 25,148] | 621,626 [573,898, 640,102] | 25.6 | 1.000 to 0.032 | none |
| | after a restart | 3,228 [2,827, 3,460] | 15,022 [13,895, 15,910] | 4.7 | 1.000 to 0.032 | 1.000 to 0.936 |
| Disk, 64 sensors' 1,000 days of ~4 KiB rows day-major (256 MB), one sensor read, 8 reads a side | after a restart | 231 [150, 332] | 632 [310, 1,143] | 2.7 | 1.000 to 0.035 | 1.000 to 0.418 |

On the disk each run's median was 211 to 288 before and 400 to 996 after. Two legs are left out of the table. On the
disk with one sensor's 1,000 small rows, adjacent and inside the drive's own cache, a read went from 812 to 9,748 a
second, which says nothing of a seek. On the Optane with the scattered layout a read of 1,000 rows took about 10 ms
after, too short to time. Neither is M27's exit's case of 12 to 14 a second on a disk, whose rows of 150 bytes lay
scattered over a long load: that is the pages leg's again at `m27-exit-again`, beside the side cluster's figure.

**Measured on the lab** by [M27's exit again](../future-work/scans/m27-exit-again.md) (2026-11-27 and 28):

- **In process**, X21's pages leg, archived pages of 100 partitions one in flight
  ([its table](../future-work/scans/m27-exit-again.md#the-pages-leg)):
  - *On the SSD layouts*: 8,403 partitions a second on europa and 1,664 on titan, 3.0 and 3.5 times the first exit's.
    They are the same reads, 1.11 and 1.14 a partition, in flight together.
  - *Sensor-major on the mixed layouts*, where a step's partitions lie together: 282 and 242, 3.2 and 3.4 times, a read
    covering about three.
  - *Day-major on a disk*: 11 to 18 a second, a seek a partition still, where the first exit read 11 to 14. Each
    partition's record lies apart, so the walk saves no seek there.
- **On the side cluster**, `Series`' 150-byte rows ([its tables](../future-work/scans/m27-exit-again.md#ordered-scans-alone)):
  - *Alone after a restart*: 3,513 a second, 2.7 times the first exit's 1,315.
  - *Alone after a read of rows*: 4,765, the first exit's 2.13.
  - *Beside the cell*: 891, 4.2 times its 210.

**Found on the way.** Its test of a chunk shed inside a step found the page ending `Deadline` on the tree before it,
where a page in rows shed at a chunk ends `Budget`, which this change fixed
([Resolved #454](resolved/ordered-page-shed-ends-by-its-budget.md)). Its first loaded runs found
`an_ordered_pages_index_reads_take_a_place_and_teach_their_device` reading its index before the start's replay was
committed, the test's own race ([Tests That Fail Under Load](flaky-tests.md#left-the-page)). And item 449's
`a_lone_small_records_read_teaches_its_device_the_block_it_read` now reads its rows a page a row: a page of 64 of them
reads its step's small records in a few runs, short of the mebibyte a cost is learned from, which is the point of O197.



### O198. A page past a shard's scan places waits on the shard

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled. Found fixing [item 446](resolved/scans-served-in-turn.md) (2026-11-26), whose other direction it was. The user chose the turn among a principal's scans instead~~ **Applied** (2026-12-10), as planned with the user: measured first in process, and built because sixteen scans past a shard's two places read under 0.8 times the pages of two, by three orders of magnitude. Found fixing [item 446](resolved/scans-served-in-turn.md) (2026-11-26), whose other direction it was |
| **Impact** | ~~**Not measured.**~~ **Measured in process** (2026-12-10, [the record](../../../shoal-spike-scan/results/o198/README.md)): on one shard of two places, sixteen fresh ordered scans of one principal at once read 1.34 times the resident covering pages a second of two at once [1.32, 1.36] where they read 0.0007 times [0.0006, 0.0007] before, 35,345 pages a second against 18.4; whole rows 1.06 times [1.06, 1.08] against 0.0016, and after a restart 1.32 and 0.95 times [0.90, 1.01] against 0.0007 and 0.027, four rounds a side ABBA. At one and two at once nothing moved. Its page p99 at 16 fell from about two seconds to 3.26 ms, still 44 times the p50 at two, since six of the sixteen are shed past the queue and wait out the client's shed wait ([O220](#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)). As filed: Since item 446's fix, a place freed while one principal's scans outnumber a shard's places is held for the scan shed longest ago, and others are shed meanwhile. It is idle until that scan asks again, up to its shed wait of 250 ms (`SHED_WAIT_MAX`) at every handoff: about a tenth of a place on pages of a second, as a device's share holds a scan to, and more on short pages. A page held on the shard and started as a place frees would leave no place idle |
| **Difficulty** | Moderate, as built below, which follows this sketch but for the door: since the user chose it on 2026-12-10 a lone principal may fill the queue, and a page finding it full displaces the page ranked last where it ranks ahead. As filed: A page that finds its class full waits on its shard's loop, in the order the turns choose, and starts as a place frees. A queued page has drawn its first chunk of the scan budget, up to a mebibyte by default (`SCAN_DEFAULT_ANSWER_BYTES`). It gives that draw back while it waits and draws it again off the loop once its place is held, as a cluster's page waiting on its floors does ([F152](../features/cluster-scan-pages.md)). Its deadline counts from its place and its waiter's patience is renewed. Past the queue's bound a page is shed as now, and the turns hold the queue's door as they hold the class's |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | State a page held on every shard, each a principal's waiting places bounded as F152's waits are ([Resolved #405](resolved/scan-waits-shared.md)), and a cancel or a connection's end that has to find a queued page. Taken only once a measurement shows the idle places costing a scan's rate |
| **Benchmark** | More scans than a shard's places, at short pages and at paced ones: `scans_past_a_shards_places_are_served_in_turn` (`shoal/tests/ordered_pages.rs`) timed, and the bench's scans at `--scan-streams` past a shard's `scans.pages_in_flight`. As run: `what_scans_past_a_shards_places_read` (`shoal/tests/ordered_pages.rs`, ignored), one shard of two places, 1 to 16 fresh ordered scans at once, entries and whole rows, resident and after a restart, by `shoal-spike-scan/results/o198/inproc.sh` and `report.py` |

**As built** (2026-12-10). A page that finds its shard's scan class full, or a place free with pages already
queued, waits in the shard's place queue (`Walks::place_queue`, ~~four a place, `QUEUED_PER_PLACE`~~ since [O220](#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait) as many as it drains in a client's least shed wait, four to 32 a place), its first draw
given back and its waiter's patience renewed (`Shard::queue_scan`, `shard/scan.rs`). Every freed place, whatever
freed it, goes before the loop waits again to the queued page `FairShare::next` ranks first: the principal holding
the fewest places, then within it the scan holding the fewest, ties to the page waiting longest. That page's place is
held for it (`placing`, counted in the class) while a task draws its first draw again off the loop and posts it back
(`ScanCall::placed`), which takes the place; a page given up meanwhile, or whose draw is shed, gives it back for the
next. Its deadline counts from its place. A page finding the queue full is judged at its door (`FairShare::door`): it
displaces the queued page ranked last, by its principal's places held and queued, then its scan's, then how long it
has waited, where it ranks ahead of it, and is shed otherwise, *this shard is reading 2 scan pages and holds 8 more
waiting for a place*. A scan shed so is remembered for `FAIR_SHARE_WAIT` and ranked by its first shed when it asks
again. Pages that are gone, cancelled, given up or of a connection that ended, leave the queue at the next page that
asks for a place or the next place that frees, counted given up and answered by nobody. A cluster's page that must
wait on its floors is shed before it waits only if its class and its queue are both full.

`FairShare::admit`, its give-way (`GaveWay`), `ShedCause::Turn` and item 463's `asked_again` are gone: the share's
rule and item 446's turn are judged among the pages that wait, so no place is held for a scan that is not there.
`ScanPageFigures` gains `queued`, `placed_ahead` (placed ahead of a page queued before it, the share and the turn at
work), `queue_displaced` and `queued_us`; `shed_turn` is counted no more. F148's two integration rows judge the share
by `placed_ahead` where they judged it by `shed_share`.

Not built: an admin walk asked as a scan's page is never queued; it is shed at a full class as before, and takes a
free place even while pages wait, as an operator's walk.

### O199. A shard's tick builds its whole replication report on the loop

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled~~ **applied** (2026-12-12, `5f350668` and `c866ad9d`): a tick only starts its report, which is built sixteen groups a step on the loop's second inbox, so the report holds a Zen1 shard's loop 32 µs at the mean where it held it 466 in one, measured on the lab. Found by [O160](#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds)'s measurement (2026-11-28) |
| **Impact** | ~~Measured, by O160's parts on the lab: building the report is 92% of a tick, 415 µs at the mean on a Zen1 shard of 72 groups and 169 µs on europa's of 60, the tick in the 1,024 and 512 µs buckets at the p99, twice a second on every shard. A read that arrives behind it waits up to a millisecond. In that `loop-profile` build the report carries the shard's loop profile too, so part of the figure is the measurement's own, not separated~~ **Measured, before and after** (below): in the cell's `rw50` the report's hold went from 466 µs (titan), 479 (hyperion) and 180 (europa) at the mean, one hold a tick, to steps of 31.7, 31.5 and 11.2, each in the 128 µs bucket at the p99 or under; the tick from about 505 µs to 45 on a Zen1 shard. The cell's read p99 and p999 do not move |
| **Difficulty** | ~~S to M. `maybe_report_replication` (`shoal-core/src/server/shard/groups.rs`) calls `replication_report` on every tick. That builds a `GroupReport` for every group the shard hosts (openraft's whole `RaftMetrics` cloned, the table's name made a `String`, its tablets and members cloned, its tablets' usage summed) beside the shard's other figures, compares the whole with the last report sent and sends a clone when anything moved, which under writes is every tick. A report rebuilt only for the groups whose figures moved, or built at most once a second, or the metrics read in place rather than cloned, would each take most of it~~ M, as built. A report built in place and sent behind an `Arc` (`5f350668`) took it only from about 420 µs to 240 on a Zen1 shard, since every group's state and its tablets' counters are read cold each tick; summing a group's usage only once its table's map moved and building the report in steps (`c866ad9d`) took the rest. See *What was built* below |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~The control thread folds these reports into the view an admin read and the planner see, kept "at most a tick behind the shard". A report sent less often makes that view staler, and a report kept in parts has to stay equal to the whole one it replaces~~ The report is still started every tick, but lands a tick and its steps behind the shard: a few milliseconds where queries wait, as the second inbox runs a step ahead of a waiting message only every 10 ms or fifty of its holds. A group added below a stepped report's cursor waits for the next tick's, and one removed is reported once more. Every step's state is read when the step runs, so a report's groups are not one instant's |
| **Benchmark** | The cell alone side against side (`CELL_ONLY`), `loop-profile` builds at O160's commit and after: `tick:report` and `message:Tick` by member, then the cell's read p99 and p999 beside its inserts in product builds, since the attribution build's report is the larger. ~~then the cell's read p99 and p999 beside its inserts in product builds~~ The user chose the `loop-profile` A/B alone (2026-12-12), since the tick was under a tenth of a percent of a shard's time: its cell's read figures do not separate, as expected, and no product build was run |

**What was built** (2026-12-12). O199's parts timed `tick:report` first (`e9248cb2`, a `loop-profile` build's
`report:*` kinds, [Observability](../operations/observability.md), "Parts of a hold"), and on a Zen1 shard of 72
groups in `rw50` put it at 133 µs for each table's tablet usage, copied whole and summed (`report:usage`), 184 for
building every group's report (`report:groups`), 74 for sending a deep copy and freeing the last report sent
(`report:send`), 29 for the loop profile's own figures (`report:profile`), and 16, 11, 6 and 5 for the shard's other
figures, the indexes' bytes, the comparison and the stripe groups. Then:

- **Built in place** (`5f350668`): each group's usage summed under the archive map's borrow
  (`ArchiveMap::usage_over`), the map's index bytes read from a count of its delta's heap that every apply and flush
  keeps (`PagedIndex::delta_heap`, no walk of up to 16,384 entries), openraft's metrics read under the watch's borrow
  rather than cloned, the table's name made once a group, the WAL's segments counted without copies, and the report
  sent behind an `Arc` the shard keeps as its last one and the control thread stores, copied out only when readiness
  or the `Replication` admin read folds it. A quick pass took `tick:report` to 237 µs (titan) and 249 (hyperion):
  the send's 54 µs went, but summing in place was still 72 and the groups' reports 104, every group's state and about
  10,000 counter lines read cold, which a Zen1 core pays in misses to memory.
- **Built in steps** (`c866ad9d`): a tick only starts the report (`maybe_report_replication`), which the loop's
  second inbox builds sixteen groups a step (`IdleStep::Report`, `Shard::report_step`, `REPORT_STEP`), in id order
  behind a cursor, then the shard's own figures, the comparison and the send in a last step of their own; a report
  still building at the next tick is left to finish. Each group's usage is summed again only once its table's map
  changed, against the map's usage version (`ArchiveMap::usage_version`: the map's number among every map the process
  made and its count of changes). A report asked for is built whole, as before.

**Measured** (2026-12-12) on the lab: the cell alone on the `m23` side cluster, eight side-rounds A B B A A B B A of
`loop-profile` builds, A at `e9248cb2` and B at `c866ad9d`, titan and hyperion on 7.0.0-48 and europa on 7.0.0-44,
the governors at `performance` ([the record](../../../shoal-spike-scan/results/o199/report.md), its data in
`../shoal-benchmarks` at the same path). Each figure is the median of a side's four rounds' means with their range,
every shard of a member summed; every range below is disjoint from the other side's.

| `rw50`, at the mean | titan A | titan B | hyperion A | hyperion B | europa A | europa B |
| --- | --- | --- | --- | --- | --- | --- |
| The report's hold: A's `tick:report`, B's `step:report` | 466 [448, 470] µs | 31.7 [31.0, 32.1] µs | 479 [479, 480] µs | 31.5 [31.2, 31.7] µs | 180 [175, 189] µs | 11.2 [10.8, 11.3] µs |
| its p99 | 1,024 µs's bucket | 128 µs's | 1,024 µs's | 128 µs's | 512 µs's | 32 µs's |
| The tick (`message:Tick`) | 502 µs | 44.3 µs | 516 µs | 45.0 µs | 191 µs | 13.9 µs |
| `report:usage`, B's a step | 133 µs | 1.9 µs | 138 µs | 1.9 µs | 72 µs | 0.4 µs |
| `report:groups`, B's a step of sixteen | 184 µs | 21.9 µs | 190 µs | 21.2 µs | 60 µs | 6.9 µs |
| `report:send` | 74 µs | 6.6 µs | 76 µs | 6.5 µs | 22 µs | 1.7 µs |

`read100` is the same within a few microseconds. B's last step sums its parts to 61.8 µs on titan and 62.6 on hyperion,
30 and 31 of them the loop profile's own figures, which only this attribution build carries: about 32 in a product
build. The cell's read p99 and p999 and its rates are within each other's ranges on both arms; `rw50`'s insert p999
alone is disjoint, 39.8 ms against 38.8.

### O200. A segment's hand-off finds and sorts every frame on the loop in one step

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled~~ **applied** (2026-12-12): a hand-off finds its frames 1,024 index entries a step, each group walked to its last entry in the segment and in id order, so nothing is sorted; its first step runs in the sweep that judged the segment, the rest from the loop's second inbox, and its finish judges everything again. Measured on the lab below: its target, no hold past a quarter of a millisecond, ~~is met on europa and not on the Zen1 hosts, where about one step of each hand-off still passes it, filed as~~ was met on europa and not on the Zen1 hosts, where about one step of each hand-off still passed it, a huge page faulted in for the hand-off's fresh list; since [O222](#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond) (2026-12-21) the list comes from room its shard keeps, and it is met on the Zen1 hosts too. Found by [O160](#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds)'s measurement (2026-11-28) |
| **Impact** | ~~Measured, by O160's parts on the lab: handing a 40 MiB segment's 35,000 frames to the compactors held a Zen1 shard's loop 1 to 4 ms (titan's 20 hand-offs over four rounds, 14 of them past 2 ms; hyperion's 20, two past 4 ms) and europa's 1 to 2 ms (24), about five a node in 120 s of the cell. It is 96% of a sealed segment's hold (`sealed:frames`) on the Zen1 hosts. On europa no segment is resolved at its seal, so every hand-off runs in the sweep between messages (`sweep:frames`), which a message's figures never showed~~ **Measured, before and after** (below): in the cell's `rw50` a hand-off held a Zen1 shard's loop 2,163 µs (titan) and 1,857 (hyperion) at the mean in one hold, its top bucket 4,096 µs, and now holds it in steps of 50.1 and 51.1 µs, its sealing message 73.5 and 68.8 µs where it was 2,238 and 1,919; europa's steps are 27.3 µs and none reaches 128. Of the Zen1 hosts' 1,280 steps, 7 passed 256 µs and none 512. The cell's read p99 and p999 do not move |
| **Difficulty** | S to M. `sweep_segments` (`shoal-core/src/server/shard/groups.rs`) finds each table's frames with `ShardWal::frames_in` (`shoal-core/src/server/wal/mod.rs`), which walks every group's index from its checkpoint to its end, any later segment's entries among them, keeps those of the segment's generation and pushes each, then sorts the whole list by group and index. Bounding each group's walk by the segment's own last entry (`segment.last` has it), taking the groups in order so the list needs no sort, or finding the frames a step at a time from the loop's second inbox would each shorten the hold. Which of the walk and the sort is most of it is not split |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A hand-off taken in steps reaches its compactor a little later, and must still hand segments in order and each once, with the frames it would have found whole. As built, the hand-off is judged again at its finish, so what it hands is what a whole hand-off would hand at that moment; a segment's merge begins a few steps of the second inbox later |
| **Benchmark** | The cell alone side against side (`CELL_ONLY`), `loop-profile` builds: `sealed:frames`'s and `sweep:frames`'s top buckets by member over each window, ~~then the cell's read p999 beside its inserts~~ and since the fix `step:handoff`'s. The user chose the `loop-profile` A/B alone (2026-12-12), as for O199: a hand-off comes about once in 24 s a node, so the cell's read tails would not separate |

**What was built** (2026-12-12). The walk and the sort were not split first: at O160's ~42 ns a frame found and
sorted, a hand-off made at its seal walks little more than its own segment's entries, so neither bounding the walk nor
dropping the sort could take 35,000 frames under a quarter of a millisecond on a Zen1 core. Both were done, and the
walk taken in steps:

- **A bounded walk that resumes** (`ShardWal::frames_step`, `shoal-core/src/server/wal/mod.rs`): one group's index
  after a given entry through its last entry in the segment (`SegmentView.last`, the greatest of the group's indexes
  there, which append keeps and truncation recomputes), a budget of entries spent as it visits them. `frames_in` is
  built on it, so `rehand_segments` no longer walks later segments either.
- **A hand-off that steps** (`Handoff`, `shoal-core/src/server/shard/handoff.rs`): a segment's groups split by table
  and put in id order, so each table's frames come out in the `(group, index)` order a compactor merges by with no
  sort, and each table's list sized once to the most frames its groups' entries could hold, so no step pays for its
  growth. A group's checkpoint is read as its walk begins.
- **Steps of the second inbox** (`IdleStep::Handoff`, `Shard::handoff_step`, `HANDOFF_STEP` of 1,024 entries, lowered from 4,096 by its first run on the lab): the
  sweep that judges a segment resolved takes the first step, so a small segment is still handed in that sweep, and a
  sweep never walks a hand-off already begun. Once the walk is done it is finished in the same call: each table's
  job sent without waiting (the compactors' channels are unbounded), the segment marked handed and its compacting
  tables recorded, so no compactor's answer can reach the loop before its table is.
- **Judged again at its finish** (`Handoff::finish`). Between two steps an install can move a group's checkpoint, a
  repair's restart can bring its applied index back to the install's boundary, and a group can be forgotten or stop
  being hosted. The finish judges the segment resolved again and waits if it is not; it drops a gone group's frames
  and a moved checkpoint's frames at or below it, and begins again if a group it left out is hosted since. A hold
  (`HOLD_COMPACTION`) keeps a walked hand-off from finishing. The fixture's `COMPACT` finishes a hand-off whole, and
  `HANDOFF_STEP <entries>` sets a node's step for a test.
- **Counted in every build**: each shard's report carries its hand-offs (`handoffs`: segments, frames, the holds that
  walked or sent one, and the longest of them), and a `loop-profile` build counts each step as `step:handoff`.

| Test | What breaks if it is reverted |
| --- | --- |
| `a_segments_frames_found_in_steps_are_those_found_whole` (`wal/tests.rs`) | A walk resumed at any budget finds other frames than a whole one, or a blank is handed |
| `a_segments_walk_stops_at_its_last_entry` (`wal/tests.rs`) | A segment's walk visits a later segment's entries |
| `a_hand_off_in_steps_hands_what_a_whole_one_does_in_group_order` (`shard/handoff.rs`) | A table's frames are not in `(group, index)` order, or differ by the budget |
| `a_group_forgotten_or_moved_between_steps_hands_only_what_is_left` (`shard/handoff.rs`) | A forgotten or departed group's frames, or a moved checkpoint's, are handed |
| `a_finish_waits_while_a_group_applies_short_of_its_last_entry` (`shard/handoff.rs`) | A segment is handed while a group applies short of it |
| `a_group_hosted_after_the_hand_off_began_begins_it_again` (`shard/handoff.rs`) | A group hosted since the hand-off began is left out |
| `a_segment_handed_in_steps_reaches_its_compactors_whole` (`cluster_fixture.rs`) | A segment handed three entries a step loses or repeats a frame, its checkpoints stall, or no step is taken |

**Measured** (2026-12-12) on the lab: the cell alone on the `m23` side cluster, eight side-rounds A B B A A B B A of
`loop-profile` builds, A at `c866ad9d` (the tree before O200) and B at `3bd312e7`, titan and hyperion on 7.0.0-48 and
europa on 7.0.0-44, the governors at `performance` ([the record](../../../shoal-spike-scan/results/o200/report.md),
its data in `../shoal-benchmarks` at the same path). Each mean is the median of a side's four rounds' means with their
range, every shard of a member summed; the top bucket is the longest hold of any round, a bucket of 256 µs meaning
every hold was under 256 µs.

| `rw50` | titan A | titan B | hyperion A | hyperion B | europa A | europa B |
| --- | --- | --- | --- | --- | --- | --- |
| The hand-off's hold at the mean: A's whole at its seal (`sealed:frames`), B's step (`step:handoff`) | 2,163 [2,089, 2,428] µs | 50.1 [42.9, 56.4] µs | 1,857 [1,071, 2,218] µs | 51.1 [45.3, 52.4] µs | in `sweep:frames` | 27.3 [25.5, 28.0] µs |
| its top bucket | 4,096 µs | 512 µs | 4,096 µs | 512 µs | 2,048 µs | 128 µs |
| B's steps past 256 µs | | 3 of 640 | | 4 of 640 | | 0 of 768 |
| The sealing message (`message:WalSealed`) | 2,238 µs | 73.5 µs | 1,919 µs | 68.8 µs | 4.2 µs | 4.2 µs |
| its top bucket | 4,096 µs | 256 µs | 4,096 µs | 256 µs | 16 µs | 8 µs |
| The sweep's hand-off part (`sweep:frames`), top bucket | 4,096 µs | 256 µs | 4,096 µs | 512 µs | 2,048 µs | 64 µs |

**The step was lowered once.** The first run, at 4,096 entries a step (B at `51713db3`), held a Zen1 shard 178 µs
(titan) and 171 (hyperion) a step at the mean, about 43 ns an entry, and europa's 98; 19 and 11 of 160 steps passed
256 µs on the Zen1 hosts, none of europa's 192. So `HANDOFF_STEP` went to 1,024. **The tail did not go with it:** a
step past its usual hold came about once a hand-off at both sizes (at 4,096, 30 steps past 256 µs over the Zen1 hosts'
40 hand-offs; at 1,024, 33 past 128 µs over 40), so it is a cost a hand-off pays once, not one an entry pays, and a
smaller step would not take it away. ~~Its cause is not established: the likeliest is~~ Its cause, established by
O222's attribution (2026-12-21), was the hand-off's frame list, about
1 MiB of fresh memory a segment on arenas mimalloc madvises for huge pages
([O157](#o157-a-nodes-heap-on-transparent-huge-pages), [O218](#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)),
whose first push into each 2 MiB region faulted in a zeroed huge page inside the step.
It ~~is~~ was filed as [O222](#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond),
which keeps the list in room its shard's thread keeps: since it no step of a hand-off passed 128 µs in the cell's
measured windows on titan and hyperion.
`sweep:frames`'s one hold in the 512 µs bucket on hyperion is one of about 760,000 sweeps; the sweep's judgment,
as many holds and under 5 µs at the mean, reached the 1,024 µs bucket on both Zen1 hosts on both sides.

`read100` hands nothing and is the same within a few microseconds. The cell's read p99 and p999, its inserts and its
rates are within each other's ranges on both arms in both runs: `rw50`'s read p999 1.442 ms against 1.373, its insert
p999 39.5 against 39.3.

### O201. A get's merge of a partition in pieces under its resident rows deserializes every piece in one call

| | |
| --- | --- |
| **Rank** | ~~**optional**, any time.~~ **Acted on** (2026-12-12). Found building [O165](#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call) (2026-11-29) |
| **Impact** | ~~Argued, not measured. A sorted partition written to while it was not resident is held loaded with `check_disk`, and the next read of it loads its archive and merges its rows under the resident ones (`PersistentSortedTable::load_partition`, the `Loaded` arm). For a partition in pieces, `decode_read` deserializes every piece and joins their rows in one call on the shard's loop. Since O165 each piece was checked by the loader already, so nothing is validated twice, but the deserialization is the whole partition's, which costs more than its validation. That is O165's hold on a rarer path: a write to a cold large partition, then a read of it~~ **Measured** (`page_holds`' `overlay` path, in process on europa, `shoal-spike-scan/results/o201/`). Four partitions of 64 MiB in 85 records at the 1 MiB bound, each with a line written over its archive unread before a get of one of its archived lines, so every get merged every piece under that line. That ran beside a resident get on the same shard, two rounds a side. Before, every merge held the shard about 60 ms in one call: 85 gets of the cell passed 5 ms for 86 merges in 8 s, the longest 59.6 and 59.9 ms. After, the longest was 31.6 and 31.8 ms and 38 and 39 passed 5 ms. Those are not the merge: a profile of the slowest puts 95% of the shard's samples in them in dropping a deserialized partition's tree, which the shard's eviction of a merged partition does in one call ([O229](#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop)), before as after. The p99 beside rose from 134 to 604 µs, since a get waits for a piece's decode, about a millisecond's poll, where it waited for no merge before. Merges ran 8% fewer, and each cost its shard 100.5 ms of cpu against 92.5, its tree grown a row at a time |
| **Difficulty** | M. ~~The pieces could be deserialized one a step, on a task of the table's or from the loop's second inbox, and the partition left loading until the last. Or the resident rows could be kept as an overlay on the pieces held in place, as a scan's page folds an overlay over its archive ([F127](../features/folds-in-steps.md)), so nothing is deserialized at the load~~ The first way, in the loader's task, where O165 checks the pieces, rather than on a task of the table's or the loop's second inbox, which a busy loop takes a step of every 10 ms. The partition stays loading until its read lands, as any read does |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~A partition whose merge is taken in steps is neither resident nor loaded until it ends, and every query on it waits that long; an overlay over pieces held in place is a new way for a partition to be held, which every reader of one learns~~ Measured: the merge's queries wait for its decode's steps, its merges 8% fewer, each 9% more of its shard's cpu, and a resident get's p99 beside them 4.5 times higher, at 604 µs. Its longest waits about half as long, and for the eviction's drop rather than the merge |
| **Benchmark** | ~~`page_holds` with a path that writes a line to each large partition while it is evicted and then gets it, beside the cell: the cell's longest get before and after~~ `page_holds` with `PAGE_HOLD_PATHS=overlay`, and `piece_merges::a_gets_merge_of_a_partition_in_pieces_holds_its_shard_a_piece_at_a_time`, which stretches each piece's decode: before, a resident get waited 344.6 ms beside a merge of 17 pieces decoded in 340 ms, after, 41.7 ms |

**What was taken.** The table asks a read as a merge when the partition is held loaded with `check_disk`
(`merges_on_load`, `LoaderMsg::Request`'s `merge`). For such a read of pieces the loader, after checking each one
(O165), sleeps again and deserializes it in a poll of its own, through a decode the table gave the archive map
(`set_decoder`, `decode_piece::<P>`). It joins the pieces as they come (`IntentReadSupport::join_piece`,
`SortedPartition::append_piece`), the first recounted and each later one adding its entries' heap, so nothing
walks the whole partition. Each piece's bytes go once it is decoded. The loop gets one decoded partition
(`PartitionRead::Decoded`) and replays only its resident rows over it (`merge_counted`), each changing the copy's
count by its own delta, which leaves the rows and size `merge_from_disk`'s recount leaves. A decoded read that lands
on a partition evicted since it was asked is held loaded, as a folded chain is. One that lands on a copy held in
place is dropped, with no bytes to compare. A piece that fails its check is handed on alone, and the table refuses
it as before; one that fails its decode is refused the same way, `CorruptArchive`.

**Why the loader and not the loop.** A merge is a foreground read with queries parked on it. The loop's second inbox
takes a step only while no message waits, or one every 10 ms beside a busy loop, which would hold a merge of 85
pieces for most of a second. Steps of the loader's task end at a 1 µs sleep, as O165's checks do, so the reactor
is polled after each. The partition's state is decided where it lands, as any read's is, so nothing new is held
between two steps.

**Limitations.**

- **A read asked before rows were written over the archive still merges whole.** The flag is decided when the
  read is asked. Rows written while it is in flight land as pieces, which the `Loaded` arm deserializes on the
  loop in one call, as before. Only a write that does not read first makes them, which since
  [item 453](resolved/key-named-for-every-table.md) is a log's replay or a cluster below wire 26.
- **The decoded tree is grown a row at a time**, `O(log n)` a row at its right edge, where `join` built it once.
  Most likely that is the 9% more cpu a merge costs: a profile of the after side puts 15% of the shard's cpu in
  `BTreeMap::insert`, each piece's own tree as rkyv builds it and the joined one, though no profile of the before
  side was taken to compare. Its nodes are about half full where
  a built tree's are full, which the size model counts as two thirds. Nightly's `btree_cursors` would append at the edge without a search from
  the root; it was not taken, since it is a feature gate shoal-core does not use.
- **A dropped decoded copy is freed on the loop**, a whole partition's tree in one call, where one lands on a copy
  held in place. Two reads of one partition are rarely in flight, since `block_on_load` parks behind either.

**Left.** The eviction of a loaded partition drops its tree in one call ([O229](#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop)), and a write into a
partition held in place in pieces deserializes it whole
([O227](#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call)). A get of
pieces under a fragment folds the whole partition twice
([O228](#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each)).

### O202. An encode step's copies from room its shard keeps

| | |
| --- | --- |
| **Rank** | ~~**optional**, any time.~~ ~~**Built** (2026-12-13), the second way below, to be measured on the lab~~ **Applied** (2026-12-13), the second way below, measured on titan ([the record](../../../shoal-spike-scan/results/o202/README.md)): a paced scan's long encode steps fell to a tenth and every row's step cost a quarter less, its shards' purge halved, and what they still purge is filed as [O230](#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps). Found by [O180](#o180-a-paced-resident-scans-encode-steps-run-past-their-bound-on-their-own-cpu-about-once-in-ninety)'s runs on the lab (2026-11-30, [the record](../future-work/scans/link-pace.md#the-encode-steps-long-tail-o180)), and filed as decided with the user. ~~Nothing is built for it~~ |
| **Impact** | **Measured** on titan, beside the reference cell. An encode step copies each resident partition it takes into a buffer of its own (`Captured::Whole`'s `AlignedVec`, from `encode_batch`, `tables/walk.rs`), and the page drops it once it is encoded. A scan paced to a quarter of the link waits on its link between pages, so the memory those copies freed lies empty past mimalloc's 100 ms purge delay. It is purged (`madvise(MADV_DONTNEED)`, 16.1 calls a second on the shards' cpus against 1.8 beside an unpaced scan) and faulted back as it is used again (1,494 faults a second against 557). Of a paced scan's encode steps past 100 µs, 9.4 a 10,000 were held most by the purge's `madvise`, a median of 121 µs inside the step and at most 529, and 0.8 by faults. With the allocator never purging, every encode step's rows cost 0.77 µs of its own cpu against 0.93 at the default, four rounds each, disjoint: a sixth of a row |
| **Difficulty** | Moderate. [F136](../features/capture-allocates-nothing.md) did this for a capture's collections: kept buffers a thread fills and gets back, emptied, within bounds. An encode step's copies are a page's, held until its answers are encoded, so the room would be the page's: ~~one buffer a step the partitions are copied into one after another, given back with the page's answers. It may also be~~ a pool of the copies' sizes the thread keeps, as built: one buffer a step, each partition a range of it, would hold the whole step's buffer until its last partition was done with, so a fold that gives a record's room back as it passes it ([O168](#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)) would free nothing, and rkyv's writer grows its buffer, which a range of it cannot survive. ~~Either~~ It keeps the memory a paced scan's steps use in use between its pages, so nothing of it empties for a purge to find. [O195](#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)'s levers are the allocator's for every shard. This is the encode path's alone |
| **Depends on** | Nothing |
| **Blocks** | Nothing. It would take the purge's part out of O180's remainder, about 10 of a paced scan's encode steps a 10,000 past 100 µs, and lower every row's cost |
| **Tradeoff** | Memory a shard keeps for its pages' copies counts in its resident set while no scan uses it ([Resolved #149](resolved/node-memory-budget.md)). Bounded as F136's pools are, it is a few buffers a shard. A page whose rows outgrow the room copies them fresh, as today |
| **Benchmark** | O180's run on the lab: the share's sweep (`m24-exit-lab.sh`, `PACE_ONLY=1`) at `25%` with `alloctrace=1` before and after, four rounds. Read each shard's `madvise` calls and faults beside the scan, its encode steps past 100 µs on their own cpu a 10,000, every step's own cpu a row, and each node's resident set beside the cell. Since [O188](#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond) (2026-12-04), which made every row's step cheaper after O180's runs, the arm with the purge off is run again on both sides, since O180's 0.93 µs against 0.77 is no longer the tree's |

**What was taken** (2026-12-13). Every copy an encode step makes is written into room its shard's thread keeps
(`StepCopy`, `shoal-core/src/server/tables/walk/serializer.rs`). `StepSerializer::serialize` takes an emptied
buffer of the copy's size class from the thread's room, or makes one at the class's room, and writes into it as
before, so a copy's bytes are still `rkyv::to_bytes`'s. The classes are four a doubling from 64 bytes to a step's
64 KiB, so a copy is given at most a quarter more room than it asks. The copy goes where a copy went: a
`Captured::Whole`, `Overlay`, `Piece` or `Projected`, a planned partition's `WalkPart`, a sorted fold's held part
and a walk's `RecordBytes` (`HeldBytes::Step`). When it is dropped on the thread that took it, its buffer goes back
to that thread's room, emptied, filed under the greatest class it holds. A scan of rows drops a tablet walk's copies
on that shard once its rows are written into the page's chunks (`shard/scan.rs`), so a paced scan's next page writes
its copies into the room its last page used, and nothing of it lies empty for mimalloc to purge.

~~A scan in partitions moves each copy into its answer's range as a buffer of the heap's (`StepCopy::into_vec`),
freed once its frames are written, so its steps allocate afresh.~~ Found by
[O206](#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part)'s profile: 38 ns
a kibibyte row of allocations and 25 of copies into cold room. Since O206 a scan in partitions lays each copy of at
most 2 KiB into its body's own buffers and drops it where the range is made, on its thread, so it goes back to the
room as a rows scan's does. Only a larger copy still leaves.

**Its bounds.** A thread keeps at most 4 MiB of room together (`STEP_COPIES_KEPT_BYTES`, a page's largest answer),
and no buffer past a step's 64 KiB (`STEP_COPY_KEPT_MOST`). A copy past it is made as it asks and freed as before.
The room is kept by the thread it came from alone: a copy names its thread's room, and one dropped on any other
thread is freed as any buffer is.

**In process.** A warmed step of forty kibibyte rows allocated 40 times before, once a copy, and none after
(`a_warmed_step_copies_into_kept_room`).

**On titan** (2026-12-13, [the record](../../../shoal-spike-scan/results/o202/README.md)). O180's run with sides: the
cell beside a scan of a million resident kibibyte rows in rows, unpaced, at 25% of the link and at 25% with the
allocator never purging, `a91797d6` against `5465c402`, four rounds, each side's figure the median of its rounds
`[least, greatest]`, every arm traced by `o180-alloc.bt` (predictions written first,
[marked](../../../shoal-spike-scan/results/o202/predictions.md#the-runs-result-2026-12-13)):

| Paced at 25% | Before | After |
| --- | --- | --- |
| Encode steps past 100 µs on their own cpu, a 10,000 | 144.2 [137.1, 177.2] | **13.8 [11.0, 15.4]** |
| Of them faulted, a 10,000 | 8.8 [7.0, 12.1] | 0.0 [0.0, 0.4] |
| Every encode step's own cpu a row, µs | 0.788 [0.786, 0.830] | **0.589 [0.584, 0.602]** |
| `MADV_DONTNEED` a second on the shards | 58.5 [51.8, 65.5] | 26.1 [25.0, 28.3] |
| Faults a second on the shards | 3,590 [3,377, 3,897] | 2,354 [2,312, 2,457] |
| The node's resident set, peak, MiB | 2,005 [1,985, 2,017] | 1,989 [1,984, 1,993] |

- **A paced scan's encode steps no longer meet the purge.** Every figure here is disjoint but the resident set. Their
  long steps fell below even the purge-off arm's before, 53.1 [49.0, 60.5], and their cost a row to 0.036 µs above
  its 0.553. O180's 0.93 against 0.77 was the tree before [O188](#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond).
- **The kept room took the allocator's own slow paths out of the steps too.** With the purge off, the after side's
  long steps were 10.7 [6.0, 14.7] a 10,000 against the before's 53.1, and its cost a row 0.514 against 0.553: a
  warmed step allocates no copy, so it never waits on mimalloc's page and segment work, as a capture's step since
  [F136](../features/capture-allocates-nothing.md) does not.
- **The shards still purge, about half as often**, above the unpaced scan's 21.1 [9.0, 23.4] a second, and fault
  twice as often as beside it: what a paced page frees outside its encode steps
  ([O230](#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps)).
- **Nothing else moved past its range.** No node evicted or checked its floor, and every resident set stayed near
  2 GiB of its 6. The cell's read p99 and operations overlapped beside every scan, as did the unpaced scan's figures,
  though its `madvise` calls, faults and system calls past 100 µs were each a little higher after.

**Limitations.**

- **A scan answered in partitions frees its copies as before.** Its copies are moved into the frames a connection
  writes ([F132](../features/whole-partitions-in-answers.md)), on the connection's shard once the last is written,
  which may be another thread's: `RecordBytes::into_chunk` takes them out of their thread's keeping. A walk forwarded
  to a driver on another shard, and an in-process caller's page, free them the same way.
- **The room is kept while no scan uses it**, up to 4 MiB a shard, and counts in the node's resident set as held
  ([Resolved #149](resolved/node-memory-budget.md)). Eviction frees none of it.
- **A cold thread's first copies allocate**, one a copy, until its room holds a buffer of each class its pages use at
  once.

**Left.** What a paced scan's shards still purge, filed as
[O230](#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps). The rows path's chunks,
which a scan in rows writes its page's rows into (`Gathering::serialize`, `walk/rows.rs`), are made fresh for each
page and freed on the connection's shard after the paced write; a sorted fold's pieces (`FoldedPieces::make`) are made
fresh too. Either may still leave memory empty between a paced scan's pages; neither is traced.

### O203. A sorted partition's live rows kept in its index slot

| | |
| --- | --- |
| **Rank** | ~~**optional**, unsettled. Filed from [O185](#o185-a-count-from-an-archives-row-counts-without-reading-its-rows) (2026-12-02), as decided with the user, which took an unsorted table's half. Nothing is built for it, and nothing waits on it~~ **Applied** (2026-12-13), measured in process and on the lab as O185 was, the user's choice. Filed from [O185](#o185-a-count-from-an-archives-row-counts-without-reading-its-rows) (2026-12-02), as decided with the user, which took an unsorted table's half. Nothing waits on it |
| **Impact** | ~~**Argued.** A count of a sorted table still reads every archived record nothing lies over, to count rows its merge counted, since no index slot keeps a chain's live rows. Not measured: the in-process measurement's sorted table holds new rows over every partition, which a count folds over their records whatever the slot says. On the lab a count of `Keyword`'s small sorted records ran at 1.02 times a rows scan's rate ([F156](../features/shard-aggregates.md#on-the-lab)), held by the 970 EVOs' share of device time~~ A count of a sorted table takes each archived partition whose slot keeps its live rows from the slot, and reads none of its records: a whole record or a base and its pieces, with no fragment over them and nothing resident over it. **The measurement was wrong about its own table**: read before anything was built, the in-process measurement's sorted table holds nothing over its partitions after its restart (10,000 sensors read from their archives, none resident, 8,150 archive reads a run, the same after a second restart), so it measures this as it stands. **Measured**: an archived count of those 10,000 sensors in 0.010 times the commit before's time, and on the lab a count of `Keyword` alone at 7.56 times its partitions a second, below |
| **Difficulty** | ~~High, from O185's exploration (2026-12-02): <ul><li>**The slot has no room.** It is 28 bytes and its flags byte is full. A page format would be named by the header's reserved word (bytes 12 to 16, never written nor read), with 32-byte slots: about 145 entries a page to 127.</li><li>**The intent log.** `LoggedChain` is pinned and `MapIntent` grows only by a boxed variant, at which an older build ends its log. So a cluster writes it only once wire 25 is activated, as F155 (19) and O164 (23) were, and a standalone node always.</li><li>**Every writer of a chain carries the count:** `ChainEntry` through `apply_change`, the delta and run merges.<ul><li>A whole merge knows its partition's rows.</li><li>O167's piece merge knows its touched pieces' rows before and after, never its kept ones'. Its new count is the old one's less and plus those, unknown where the old one was.</li><li>A fragment leaves the base's count to be read past.</li><li>An archive pass copies it, or counts it where it decodes a chain; `gather` hands singles back bare and would have to carry it.</li><li>A rehome, which knows no row type, copies it.</li><li>An install counts each record it validates.</li></ul></li></ul>~~ High, as built: <ul><li>**A page of counted slots.** The 28-byte slot has no room, so a page that holds any counted chain lays every slot out 32 bytes long, the rows after the flags (`u32::MAX` for a chain nothing counted beside them), and names format 1 in its header's last word, never written before. A page with no counted chain is the bytes it always was, so an unsorted table's map never changes. A page naming a later format is `MapCorruption`. The reserved word alone protects nothing: a build before never reads it.</li><li>**The intent log.** `LoggedChain` is pinned, so a counted chain is a new boxed `MapIntent::Counted`, at which an older build ends its log. **A cluster counts only once wire 27 is activated** (`ROW_COUNTS_WIRE_VERSION`), not 25, which [item 378](resolved/update-row-bound.md) took since this was filed, through the map's gate beside F155's and O164's; a standalone node always.</li><li>**What `rows` counts.** The live rows of the base and its pieces, never its fragments', which a count reads past; a fragment keeps its base's count, so a piece merge over fragments can still take and add. A sorted partition counts them (`IntentReadSupport::live_rows`, `archived_rows`, `record_rows`); an unsorted one never.</li><li>**Every writer carries it.** A whole merge counts its partition before it is cut. O167's piece merge takes the old count less its rewritten pieces' rows before anything lands and plus theirs after, and has none where the old chain had none. A fragment, a pass that moves records as they lie (Part, Records), `gather`'s singles (`ArchiveContents::rows`) and a rehome copy it. A folding pass counts what it folded, from the decoded partition or the folded record. An install counts each record it validated. `apply_change`'s check that a writer's old chain is what the index holds caught every rebuild that dropped it.</li><li>**Two cut checks.** A count's chain in pieces past the page's bytes was read alone (reads.rs's `oversize`) and cut (`page_fit`). A chain its entry counts is exempt from both, and marked counted where it ends a page at its head, as O184's counted resident partitions are never cut.</li></ul> |
| **Depends on** | [O185](#o185-a-count-from-an-archives-row-counts-without-reading-its-rows), whose `EntryRows` it names for a sorted table |
| **Blocks** | Nothing |
| **Tradeoff** | ~~An index format change behind a wire version, and every map's pages about an eighth more: every lookup and every scan's view reads more of them~~ A sorted table's map pages hold 127 bare entries in place of 145, about an eighth more pages for every lookup and scan's view of it; an unsorted table's are unchanged. A chain written before the wire keeps no count until a whole merge, an install or a folding pass writes it, and a piece merge over it carries none: a large partition only ever rewritten a piece at a time stays read by a count ([todos](todos.md#counts-for-chains-written-before-wire-27)) |
| **Benchmark** | ~~None yet: the in-process measurement's sorted table restarted again once its overlays are merged, so nothing lies over any partition, its count's time and archive reads before and after. And on the lab, `Keyword`'s count~~ `what_an_aggregate_costs_beside_a_scan_of_rows`, which since O203 also gets every sensor back, the guard for the wider slots; and on the lab M23's `Big` capture counted through client pages, as O185's was, `Keyword` alone its headline. Both are the commit before (`7158c7f4`, with the harness) against O203 (`d4c68a9f`), [the predictions](../../../shoal-spike-scan/results/o203/predictions.md) written before either ran, [the record](../../../shoal-spike-scan/results/o203/README.md) beside them. **In process** (2026-12-13, [the figures](../../../shoal-spike-scan/results/o203/inproc-report.md)): europa, release, two shards on cpus 8 and 9, the client on 12 to 14, storage on the Optane, its tmdb node stopped, four rounds a side in the order A B B A B A A B, each the median of three runs, then again with both sides at one codegen unit. <ul><li>An archived count of 10,000 sorted sensors took 0.0195 s [0.018, 0.022] against 1.977 [1.971, 1.988]: 0.010 times, disjoint, and 0.011 at one unit. Its archive reads fell from 24,450 over three runs to 33, about eleven sensors a run, not followed; its pages were the same, 26.</li><li>The sorted rows scan read 8 map pages a run for 6, its 10,000 entries in 79 counted pages for 69.</li><li>Every other way overlapped but one in each build, a different one each time: at sixteen codegen units a get of every archived sensor ran 1.008 times, disjoint (0.818 s against 0.8115), and at one unit it overlapped (0.802 against 0.808) while a resident filter count of the unsorted sales, which O203 does not touch, ran 1.029 times, disjoint. Neither is O203's by this.</li></ul> **On the lab** (2026-12-13, [the report](../../../shoal-spike-scan/results/o203/report.md)): M23's harness and its side cluster `m23`, both sides counting through client pages (`--scan-path count`), eight side-rounds ABBA twice, every row read from its archives after a restart, every host identical to its snapshot after. <ul><li>A count of `Keyword` alone read 3,220,000 partitions a second [2,524,000, 3,708,000] against 426,000 [412,500, 437,800]: 7.56 times, disjoint, far past the two to three predicted. Every node's cpu a 1,000 partitions fell to 0.168 of before, and the Zen1 hosts read 868 partitions a device read against 53.</li><li>`Big` alone, unsorted, its map's slots plain, overlapped (1.004 times), and its whole count beside the cell came to 3,000,000 in every round.</li><li>The cell kept its budget beside the count: its read p99, insert p99 and inserts a second overlapped.</li></ul> |

### O204. An aggregate's walk sized by its work, not its answer

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied for counts** (2026-12-14), as decided with the user: a page that counts its rows alone sizes each walk by its work, its draw judged apart and unchanged, and a sum's or a filtered count's walk keeps its answer bound. Measured in process alone, since the lab's `Big` tablets are under 1 MiB, one walk each already ([the record](../../../shoal-spike-scan/results/o204/README.md)): an archived count of ticks took 10 walks a run against 18 at the same median time, with a slow tail filed as [O231](#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow), and an archived count of sales 0.70 times as long. Filed from [O186](#o186-an-aggregates-walk-past-walk_max_limit-partitions)'s plan (2026-12-02), as decided with the user: O186 kept this bound and measured its own. ~~Nothing is built for it, and nothing waits on it~~ Nothing waits on it |
| **Impact** | **Argued from the source.** A scan's page sizes each walk of a tablet by `ScanAsk::read_chunk`, the fewer of the answer bytes and the work it has left (`PageTask::walk_span`, [Resolved #429](resolved/sub-walks-to-the-pages-bound.md)'s one rule). An aggregate's page answers no body and never adds to its answer's bytes, so every walk of it is held to the whole answer bound, 1 MiB unless the client names more, which it never fills. ~~A walk that meets it ends `full` before the partition that would pass it (F142), and its page takes that as its answer having no room: **the page ends there, `AnswerBytes`, with three quarters of its 4 MiB of work left** (item 479). So an aggregate over tablets past 1 MiB takes about four times the pages its work allows. Measured by O186's A/B, whose archived count of small partitions took 14 pages a run against 4 once its walks met their bytes before their limit. Sized by its work, the walk would end its page at its work, and item 479 with it.~~ Since [Resolved #479](resolved/aggregate-pages-read-on-to-their-work.md) a walk full of that bound is read on from, past the partition that did not fit or inside the one it cut, so the page ends at its work: O186's archived count takes 4 pages a run again. **What is left is walks**: each page takes about four walks of a tablet where its work would allow one, 18 a run for that count against 16 when its pages ended at the bound, each a round trip of its shard's loop and a draw of its own. Sized by its work, one walk would read the page's work. **Applied, for a page that counts its rows alone** (no filter, no term): it holds almost nothing of what it walks, its resident partitions counted where they lie ([O184](#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)) and its archived ones from their entries ([O185](#o185-a-count-from-an-archives-row-counts-without-reading-its-rows), [O203](#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)). `PageTask::walk_span` asks its walk the work it has left (`ScanAsk::walk_bytes`, up to `SCAN_MAX_BYTES`, 4 MiB), and draws before it what it always drew, `read_chunk`. A full walk of a count is full of its work, so it ends its page `Work`. A sum's or a filtered count's walk holds what it walks until it is folded, so it keeps walks of its answer bound, as does every page in rows or partitions. **Measured** below: a count's walks fell to between 0.33 and 0.56 of before, its pages and every sum's walks unmoved |
| **Difficulty** | ~~Low for the walk's bound: an aggregate's page sized by its work left alone. Its draw is the hard half: the walk's draw from the scan budget is sized by the same `read_chunk` and drawn before the walk starts, so it would need a size of its own~~ Low, built so: the draw needed no size of its own. A walk's permit is drawn before its capture and held until its page is dropped, and whatever the walk holds past it is drawn as it is held (`PageDraws::cover` and `cover_ahead`, waiting their turn, and a capture's excess at once), so a count's walk keeps its draw of `read_chunk` and draws past it only for what it holds. Two alternatives were set aside with the user: a second bound in the walk itself, on what it holds beside what it stands for, which would have let a sum walk by its work too but threads through the capture, the waves, the fit, the split and the merge; and every aggregate's walk sized by its work, whose sum would hold up to 4 MiB a walk until folded |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~**The draw.** A walk sized by 4 MiB of work would draw 4 MiB of a shard's default 8 MiB scan budget (F118) before reading anything. Two aggregate pages in flight on a shard would hold all of it and shed every other scan's page.~~ **The draw**, read from the source before anything was built, was smaller than it read: the scan budget is the node's, `max(8 MiB × shards, Conf::scan_floor)`, about 64 MiB at the defaults since [F135](../features/scan-budget-floor.md)'s floor, and a page in rows asking its largest answer already draws 4 MiB a walk. A count's resident and archived counted partitions draw nothing of their own, so its draw ~~could be~~ is sized apart from its byte bound, ~~but~~ and a sum's or a filtered count's reads draw as a page in rows's do. **What applying it costs:** <ul><li>**A count's walk can hold up to 4 MiB** where its partitions are not counted where they lie: new rows over an archive, a partition it goes on inside, a sorted resident partition past its capture's `COUNT_ROWS`, and a sorted chain whose slot keeps no count. It draws past its 1 MiB as it holds them, never past `SCAN_MAX_BYTES`, as a page in rows may.</li><li>**A resident count's capture runs on to 10,000 keys** (`CAPTURE_KEYS_MAX`) where its 1 MiB ended it at about 2,200 sales, so each holds its loop for more keys, within the bound O186 kept for a count's capture of small partitions.</li><li>**A full count walk ends its page `Work`** before the partition that did not fit its work, where a page reading on took it whole in a new walk, passing its work by it.</li></ul> |
| **Benchmark** | ~~None yet: O186's `what_a_count_of_small_partitions_costs` (`shoal/tests/scan_aggregates.rs`), its pages and walks a run and seconds, with the scan budget's peak and sheds beside an aggregate's pages, before and after; and `what_an_aggregate_costs_beside_a_scan_of_rows` with sales packed into a few tablets, whose 365-byte partitions meet the 1 MiB at about 2,870 a walk~~ O186's `what_a_count_of_small_partitions_costs` (`shoal/tests/scan_aggregates.rs`, ignored), which since O204 also counts and sums 44,000 sales packed into four tablets, and prints each way's slowest run, its devices' waits and its merges' cpu. In process on europa (2026-12-14, [the record](../../../shoal-spike-scan/results/o204/README.md), [the predictions](../../../shoal-spike-scan/results/o204/predictions.md) written first): release, two shards on cpus 8 and 9, the client on 12 to 14, storage on the Optane, its tmdb node stopped. The commit before with the harness (`4337eb6e`) against O204 (`5a0f2775`), four rounds a side in the order A B B A B A A B, each the median of three runs; again at one codegen unit; and six rounds a side with the waits harness (`5fad1501`), as decided with the user. <ul><li>**The archived tick count** took 10 walks a run against 18, four of them ended at `AGGREGATE_WALK_LIMIT`, and 176 map reads against 183, its pages 4 either side. Its median time overlapped in every set: 0.121 s [0.119, 0.132] against 0.1215 [0.121, 0.123], 0.996 times; 1.111 at one codegen unit; 0.992 in the waits set. **But its slowest run of three was 1.107 times side A's, disjoint**, 0.1445 [0.142, 0.157] against 0.1305 [0.129, 0.132]. That run waits on no device: its pages' waits for their device's pace fell to a fifth, 13.8 ms a run against 69.4. And its shards spend no more cycles, within 2% over a profiled run a side, the merges' cpu rising half again for work moved out of captures and walk set-ups. Not placed: [O231](#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow).</li><li>**The archived sales count** took 6 walks against 18, 19 map reads against 30, and 0.70 times as long, 0.014 s against 0.020, disjoint; 0.683 at one codegen unit.</li><li>**The resident sales count** took 11 walks against 20, its captures ending at `CAPTURE_KEYS_MAX`'s 10,000 keys: each 358 µs of its own cpu against 197, under the 1,223 of a resident tick count's 10,000-key capture in the same runs, its captures past 100 µs a third as many, its time unmoved.</li><li>**Every sum kept its walks**, ticks and sales, resident and archived, and every rows control and resident tick way its walks and captures. At the workspace's codegen units the resident tick count and sum ran 0.987 and 0.980 times, disjoint; at one unit both overlapped, the build's layout.</li></ul> |

### O205. A capture step encodes its small tablets' planned partitions

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ ~~built, its A/B to come~~ **applied** (2026-12-14), by the rule set with the user before its in-process A/B ran: a resident sparse scan beside a busy loop took 0.056 times as long, 16 steps where it took 272, and the foreground's p99 over a window holding it was 0.985 times, disjoint. The rule's second clause failed by its letter on the archived idle scan, 1.036 times, disjoint, a path O205 returns from at its first check; as decided with the user both sides were built again at one codegen unit, where it overlapped, 1.010 times, and every other clause held again ([the record](../../../shoal-spike-scan/results/o205/README.md)). Filed from [O174](#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)'s plan (2026-12-02), as decided with the user: O174 takes a page's small tablets several to a capture step and leaves their encode steps as they were, so this half is decided on O174's measured split. ~~Nothing is built for it, and nothing waits on it~~ **built** (2026-12-14), applied only by the rule set with the user before its in-process A/B ran (below); nothing waits on it |
| **Impact** | **Argued from the source.** A planned capture names each resident partition by its estimate and copies nothing (M23), and each is encoded later in a step of the loop's second inbox, several small ones of one tablet a step ([F137](../features/encode-steps-together.md)). Beside a busy foreground the second inbox takes one step every 10 ms, so a tablet of a resident row or two costs a step of its own however its capture was taken. With O174 a sparse archived table takes a capture step for every 17 tablets, and a sparse resident one still a step a tablet for its encodes: about half its steps gone, against about sixteen in seventeen of an archived one's. A capture step that encoded a small tablet's planned partitions within an encode step's bounds would take a sparse resident table's tablets several to a step too **Built** (2026-12-14), for a scan page's tablets alone: <ul><li>**What a step encodes.** After its captures, a capture step encodes the planned partitions of its own tablet, when its capture holds at most `AHEAD_RESIDENT` (64) resident partitions and goes on inside none, then of each tablet it took ahead, in order (`encode_at_capture`, `shard/walk.rs`). Each tablet is one `encode_tablet` call in a mode that takes every key, its first among them, whole into the room left or leaves it, never a piece (`EncodeBatch::whole`), and says what it held and counted (`EncodeTook::held`, `rows`), so the room carries to the next tablet. The first tablet left short ends it.</li><li>**The room.** One encode step's, summed over the step: `STEP`'s 64 KiB, the rows its table's cost allows and `ENCODE_ROWS_WHOLE` at most, `ENCODE_KEYS` keys, and the copy's `ENCODE_COPY_TIME` from its start, never past the step's `AHEAD_TIME`.</li><li>**Where the answers wait.** In each walk's page, by key, as an encode step's answers past its first do (`PendingWalk::hold_encoded`), in a deque its thread keeps (`HeldAnswers`). The keys it answers are the first of the tablet's planned keys, so the merge takes each held answer as F137's (`take_encoded`, `held_capture`) and asks a step only for those left.</li><li>**The draw.** The own tablet's answers within its walk's draw, so its page's capture holds them as it holds a copied partition (`start_reads`). A tablet taken ahead holds its answers before its walk draws anything, so the step draws once for them without waiting (`Budget::try_draw` of what its room has left), gives each tablet its share (`Permit::split_off`, `Ahead::drawn`) and the rest back; the share goes with the tablet to its walk, or back when it is let go. With no room in the budget then, they stay planned. A page that cuts a held partition gives its draw back (`split_planned`).</li><li>**What it counts and teaches.** Its keys, rows and bytes are the capture step's (F130), and a node counts the partitions it encoded (`WalkClassFigures::capture_encoded`). Its own cpu teaches the table's row cost as an encode step's does, a step whose rows ran out however few it took (item 372).</li></ul> |
| **Difficulty** | ~~Moderate. The capture step would run `encode_tablet` over a small tablet's planned keys within an encode step's bounds summed over the step (64 KiB, the rows its table's cost allows, the copy's 25 µs), and keep the answers in its page's `encoded`, as [F137](../features/encode-steps-together.md)'s answers past the first wait for the merge. The page's draw would have to count what those answers hold from its capture, which today holds nothing of a planned page's, and a capture would copy, which [F124](../features/scan-page-planned.md) and [item 353](resolved/capture-allocations.md) took out of it~~ Moderate, and built so. The draw was the one piece the sketch left open: as decided with the user, an ahead tablet's encodes are drawn at the step itself, one draw split among them, rather than held undrawn until its walk asks, which would put up to 64 KiB a step outside the scan budget (F118's invariant) |
| **Depends on** | O174 |
| **Blocks** | Nothing |
| **Tradeoff** | A capture step holds its loop ~~up to an encode step's bound more~~ no longer than O174's bound, `AHEAD_TIME` and a small capture, and three rows past it at most, since its encodes start no partition past it, so a step whose captures took the bound encodes nothing; it makes the copies an encode step makes, from the room its thread keeps (O202); a capture of a page that ends before its tablets are read encodes them for nothing. A step that encodes reads its thread's cpu twice more, which teaches its table's row cost; one that plans nothing to encode reads no clock. **A planned page no longer copies nothing in its capture's step** ([F124](../features/scan-page-planned.md)): a scan page's small tablets copy what an encode step would, within its bound |
| **Benchmark** | ~~None yet: O174's `what_a_sparse_scan_costs` (`shoal/tests/scan_pages.rs`), its resident scan beside a busy loop, before and after, with the foreground's get p99 and the steps past 100 µs on their own cpu~~ O174's `what_a_sparse_scan_costs` (`shoal/tests/scan_pages.rs`, ignored), which since O205 also prints the partitions its capture steps encoded (`capture_encoded`). In process on europa, as O174 ran it, [the predictions](../../../shoal-spike-scan/results/o205/predictions.md) written first. **Run** (2026-12-14, [the record](../../../shoal-spike-scan/results/o205/README.md)): europa, release, the shard on cpu 8, the client on 12 to 14, storage on the Optane, the `powersave` governor, its tmdb node stopped; the commit before with the predictions (`e6589754`) against O205 (`4c19c07c`), four rounds a side in the order A B B A B A A B, each the median of three runs, and again at one codegen unit. <ul><li>**Beside the busy loop, resident**, 2.7142 s [2.7140, 2.7143] to 0.1507 [0.1506, 0.1507], 0.056 times: 16 capture steps either side, 256 encode steps to none, every partition encoded by a capture step; the scan's own cpu on its shard 2.26 ms to 1.00.</li><li>**On an idle loop, resident**, 0.00243 s to 0.00169, 0.697 times, disjoint; 0.674 at one codegen unit.</li><li>**Archived**, which O205 encodes nothing of: busy 0.1505 s either side. Idle 0.00237 s to 0.00245, 1.036 times, disjoint, and its busy scan's cpu 1.040 times; at one codegen unit 1.010 and 1.004, overlapping, so the build's layout, as O204 found of its controls.</li><li>**The step and the foreground.** A capture step's own cpu 13.2 µs to 18.2, about 0.3 µs a partition it encoded; no step or poll past 100 µs on either side. The gets' p99 over a 6 s window holding the resident busy scan 62.1 µs to 61.1, 0.985 times, disjoint (0.982 at one unit); over the scan's own run 63.5 to 67.1 and its p99.9 75.3 to 178.4, the same work in an eighteenth of the time beside them, as O174's archived scan's was.</li></ul> |

### O206. A scan in partitions costs its shard more than one in rows, outside every counted part

| | |
| --- | --- |
| **Rank** | ~~**optional**, unsettled.~~ **Applied** (2026-12-14), the candidate chosen with the user from its profile, by a rule set before either side ran: on mimalloc a resident scan in partitions at the largest page spent 0.926 times its shard's cpu a row at 64 B and 0.972 at a kibibyte, disjoint, and every scan in partitions 2.3 to 8.6% less on either allocator ([the record](../../../shoal-spike-scan/results/o206/README.md)). The rule's second clause failed by its letter on one figure, a scan in rows the change does not touch, and the user decided to apply it. Found by [O175](#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part)'s in-process A/B (2026-12-03). ~~Nothing is built for it, and nothing waits on it.~~ What is left is [O232](#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows) |
| **Impact** | **Measured** in process on europa, after O175, a resident table of one row a partition scanned whole at the largest page ([the record](../../../shoal-spike-scan/results/o175/README.md#what-a-scan-in-partitions-still-costs)): the shard spent 1,704.6 ns a kibibyte row in partitions against 1,521.2 in rows, and 1,133.2 a 64 B row against 1,051.2. The pages' tasks spend 137 and 78 ns a row less in partitions, but what lies outside every part the scan class counts (its connection's writer, the sends and the drops of what the body held) spends 211 and 134 ns a row more, and a kibibyte's resident partitions take 86 ns a row more of the loop's steps. A scan in partitions is the one the node is told it spends less on ([F132](../features/whole-partitions-in-answers.md)), and it does not. ~~A body in partitions is two parts a row to its writer, where a rows body is a few a page, and each resident partition is a buffer of its own freed as its range goes; neither is measured as the cause~~ **Placed** (2026-12-14, [the record](../../../shoal-spike-scan/results/o206/README.md#where-it-goes)), by a profile of the shard's cycles, user and kernel, on both allocators. By then the gap was 1.024 and 1.070 times rows resident on mimalloc, 104 to 125 ns a row outside the counted parts in every state. Against rows at the largest page, a body in partitions cost: <ul><li>its writer 74 to 107 ns a row more: the kernel copying a frame's ~3,000 iovecs one by one (`_copy_from_iter`, +33 to +36) and the range's window stepping its two parts a partition (+19 to +29);</li><li>the range's building in `into_range` 33 to 36 more: a head, a gap slice's refcount and two parts a partition;</li><li>a resident kibibyte row's encode steps 38 more in allocations and 25 in copies into cold room, since each copy left its thread's room as a buffer of the heap's (`StepCopy::into_vec`), where a rows body's task gives it back ([O202](#o202-an-encode-steps-copies-from-room-its-shard-keeps)).</li></ul> |
| **Difficulty** | ~~Unknown until profiled: the writer's cpu a frame by its slices, the sends' by their vectors, and the drops', in partitions and in rows~~ Low, once placed. `PartitionBody::into_range` lays each root of at most `LAID_ROOT_MOST` (2 KiB) into the body's own buffers of at most `LAID_BUFFER` (64 KiB, a rows body's chunk), behind its head and before its padding, a part each buffer. A laid root is dropped there, on the thread that walked it, so an encode step's copy goes back to its thread's room and a read record lets its read's buffer go. A larger root is a part of its own where it lies, as O175 left every root. The wire is unchanged |
| **Depends on** | O175 |
| **Blocks** | Nothing |
| **Tradeoff** | ~~Not yet known~~ A root of at most 2 KiB is copied once on its shard, which F132 had a body never do. A root as a part of its own cost the writer and the kernel about 110 ns a partition in the profile; a copy in cache costs that at about 2.5 KiB, so the bound is chosen below it. Not measured at the bound: the harness's rows are 64 B and a kibibyte. A larger root keeps F132's promise |
| **Benchmark** | `what_a_body_in_partitions_costs` (`shoal/tests/scan_cpu.rs`): the shard's cpu a row in partitions against in rows, resident and archived, before and after. **Run** (2026-12-14, [the A/B](../../../shoal-spike-scan/results/o206/inproc-cgu1-report.md)): europa, release, one codegen unit, the shard on cpu 8, the client on 12 to 14, storage on the Optane, its tmdb node stopped; `0d56a4e3` against O206 (`41533423`), four rounds a side A B B A B A A B, each on mimalloc and the system's malloc in turn, [the predictions](../../../shoal-spike-scan/results/o206/predictions.md) written before it was built. On mimalloc, the shard's cpu a row: <ul><li>Resident in partitions at the largest page, 64 B 919.5 ns [917.7, 921.7] to 851.3 [848.8, 852.6] and a kibibyte 1,251.5 [1,241.0, 1,262.7] to 1,216.5 [1,171.5, 1,239.2]; at a page's default bounds 0.940 and 0.936. Every one disjoint.</li><li>Archived in partitions 0.940 to 0.974, disjoint, at the device's pace on both sides.</li><li>In rows within their ranges but two, on a path the change does not touch: the archived 64 B scan 1.010, disjoint by 0.1 ns, every part overlapping and 1.002 on the system's malloc, and the resident 64 B scan 0.989.</li><li>The same pages and bytes on both sides.</li></ul> Against rows at the largest page, a scan in partitions now costs its shard 0.985 to 1.008 times, but a resident kibibyte row's on mimalloc, 1.034 ([O232](#o232-a-resident-kibibyte-scan-in-partitions-at-the-largest-page-still-costs-its-encode-steps-more-than-in-rows)) |

### O207. A filter of many values is matched by a search of every value for every row

| | |
| --- | --- |
| **Rank** | **optional**, ~~any time~~ ~~built, its A/B to come~~ **applied** (2026-12-14), by [a rule set with the user before either side ran](../../../shoal-spike-scan/results/o207/predictions.md), all three of its clauses holding: a resident scan of 200,000 items by 3,000 titles alone spent 0.152 times its shard's cpu a page, disjoint, no way of the harness was slower, and a long filter now costs a page 1.072 times a short one ([the record](../../../shoal-spike-scan/results/o207/README.md)). Found by reading while building [O176](#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet)'s harness (2026-12-03); ~~nothing is built or measured for it~~ its cut-over measured (below). Scans, gets and conditions in scope, as decided with the user (2026-12-14). Building it found [O233](#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition), and its A/B [O234](#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation) |
| **Impact** | A table's filter is a set of values for each filterable field, and the table derive matches a row against each field's values with a linear search (`filter_vals.iter().any(...)`, `shoal-derive/src/tables.rs`, `is_filtered_archived` and `is_filtered`). A scan's filter may name as many values as 64 KiB of spec holds, some 3,000 short strings or 15,000 integers, so a scan that keeps rows by a long list compares every row it reads against every value: 200,000 rows against 3,000 titles is 600 million comparisons. A get's filter, and a conditional write's, are matched the same way. O176's harness keeps it out of its figures by checking one kind first, which leaves the titles to one row in a hundred. **Measured** (2026-12-14, in process, [the record](../../../shoal-spike-scan/results/o207/README.md#the-ab)): a resident scan of 200,000 64 B items by 3,000 titles alone cost its shard 102.7 ms a page of 25,000 rows, 6.9 times the same scan by 3, and by 10,000 kinds 67.9 ms, 4.5 times one kind's; twenty gets of 10,000 items by 3,000 titles 10.6 ms a get, 2.7 times by 3 |
| **Difficulty** | ~~Low to moderate. A field's values sorted, or hashed, once a spec is read ([O176](#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet) reads it once a page, so once is a page), and each row looked up in them; an archived field's value compared with an owned one needs an order or a hash the two agree on~~ **Built** (`shoal-proto/src/shared/filters.rs`). The derive gives each table a `{Row}FilterSet`, an `Option<Lookup>` for each filter field of a type it knows by name (`String` and the integer primitives; it sees only syntax, so an alias, a bool, a date, a float or an enum is searched as before). A `Lookup` is an open addressed table of the positions of the filter's own values, at least twice their count, so it clones and borrows nothing: a string hashed by gxhash and an integer by a multiply, its archived form hashed alike, and a match confirmed by the line search's own `==`. It is built only past its type's cut-over (`LookedUp::LISTED_MOST`). `ShoalTableSupport` gains `filter_set`, `is_filtered_by` and `is_filtered_archived_by`, and `is_filtered` is the same with a set holding nothing. A scan builds the set once a page, beside its spec (`HeldSpec`, `walk/spec.rs`); a get builds it once on each shard (`filter_set_for`) and passes it to every partition (`get_by`, `exists_by`). A get of one row, an unsorted exists and a conditional write judge one row and search in a line, since a lookup built for one row never pays |
| **Depends on** | O176 |
| **Blocks** | Nothing |
| **Tradeoff** | A few values are faster searched in a line than looked up; the cut-over is a figure to measure, not to guess. **Measured** (2026-12-14, `what_a_lookup_costs` in `shoal-proto`, release, europa's cpu 8, 100,000 archived rows matching no value, [the table](../../../shoal-spike-scan/results/o207/README.md#the-cut-over)): a line search costs about 2 ns a value of eleven byte titles and 0.25 ns of `u32` or `u64`, and a lookup 8 to 14 ns a title and about 0.8 ns an integer, so a line search is faster through 4 titles and 2 integers, each type's `LISTED_MOST`. A build costs about 2.5 ns a title and 0.7 ns an integer, so a get of one row past the cut-over would pay more to build than it saves, and builds nothing. A filter held as a set is a filter's layout no more than today's, but its read builds the set: a slot of 4 bytes, twice a field's values rounded up to a power of two |
| **Benchmark** | `what_a_spec_costs` (`shoal/tests/scan_cpu.rs`) with its titles checked first, or without the kind: the shard's cpu a row read against the values a filter names, before and after. **Run** (2026-12-14, [the A/B](../../../shoal-spike-scan/results/o207/inproc-cgu1-report.md)): europa, release, one codegen unit, mimalloc, the shard on cpu 8, the client on 12 to 14, storage on the Optane, its tmdb node stopped; `eae75aec`, which added O207's ways, against O207 (`bf6f1e9b`), four rounds a side A B B A B A A B, [the predictions](../../../shoal-spike-scan/results/o207/predictions.md) written before it was built. The shard's cpu a page, median [range]: <ul><li>3,000 titles alone 102.683 [100.783, 105.031] ms to 15.612 [15.570, 15.662], 0.152; 300 titles 0.664; 30 titles 0.987, overlapping; 3 titles, still searched in a line, 0.984.</li><li>10,000 kinds 67.897 [67.804, 67.998] to 14.838 [14.737, 14.969], 0.219.</li><li>Twenty gets of 10,000 items by 3,000 titles 10.556 [10.526, 10.578] ms a get to 4.074 [4.032, 4.106], 0.386, the rest of a get's cost reading its 3,000-title filter; by 3 titles 0.953.</li><li>O176's five ways 0.947 to 0.983, and no filter 0.983: about 1.5 to 2% of every way is the build, one codegen unit inlining the two trees differently, as in O176's A/B.</li><li>On side B, 3,000 titles alone cost 1.072 times 3 titles alone (6.941 on side A), and 10,000 kinds 1.006 times one kind (4.518).</li><li>The same pages, walks, specs read and spec bytes on both sides.</li></ul> In place a lookup costs a resident row 29 to 42 ns, not the 10 measured in isolation ([O234](#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)) |

### O208. A device's scan byte ceiling is one figure whatever the device

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-14), by [a rule set before any round](../../../shoal-spike-scan/results/o208/predictions.md), all three of its clauses holding: Big alone read 1.130 times as many partitions a second and the whole scan of Big beside the cell took 0.920 times as long, both disjoint, and the cell's read and insert p99 beside the scan overlapped ([the record](../../../shoal-spike-scan/results/o208/README.md)). Found by [O187](#o187-what-holds-europas-share-of-a-scan-through-client-pages) (2026-12-03, [the record](../future-work/scans/batch-by-reach.md)). The form decided with the user (2026-12-14): by what the kernel says of a device's disk, as a pool device's recovery ceiling is. Nothing waits on it |
| **Impact** | `scans.ceiling` bounds the bytes a second every shard's scans read of one device together, ~~100 MiB unless named, the same for an Optane as for a 970 EVO or a disk~~ since O208 256 MiB a solid state device and 100 MiB a rotational one unless named ([F119](../features/scan-pacing.md), under [F128](../features/device-time-pace.md)'s share). On the lab's cluster europa's Optane held every scan of Big at ~~that~~ the 100 MiB ceiling while it read: 99.9 MiB a second within a 2 s sample, 84,000 to 87,000 partitions a second, its device busy 60 ms of its 75 ms share, its takes waiting on the ceiling 361 to 382 times a second (O182's captures, read again by O187). The Zen1 members' 970 EVOs are held by their share at about 21 MiB a second each and never reach it. **Measured** (2026-12-14, the lab's cluster, one build, every member at 100 MiB against 256): europa read Big alone at 117.1 MiB a second while it read against 99.2, its scans keeping the Optane busy 73.8 to 74.3 ms a second against 62.8 to 63.3, its cost a byte unmoved at 0.63 to 0.64 ms a MiB; it answered 0.746 of the pages against 0.708; Big alone read 134,100 partitions a second over its arm against 118,600, and the whole scan beside the cell took 25.8 s against 28.05. The Zen1 members, the cell alone and Keyword alone did not move |
| **Difficulty** | ~~Low to place, unknown to judge: a ceiling for each class of device (`ssd`, `hdd`), or one learned from the device's own cost a byte as F128's share is, its default chosen by a measurement of the cell beside a scan at each~~ **Built** (`shoal-core/src/server/conf.rs`, `scans.rs`). `scans.ceiling` is optional: named, every device's as before; unnamed, `scan_ceiling` gives a device the ceiling of the kind of disk the kernel says it is on, `SSD_SCAN_CEILING` (256 MiB) or `HDD_SCAN_CEILING` (F119's 100), from the probe `Paces::of` already read once a device for [item 467](resolved/scan-cost-taught-by-device-wakes.md)'s wakes. The probe tells a rotational disk from a solid state device and nothing finer, so an Optane and a 970 EVO take one default; the 970 EVO's share holds it far under either. A ceiling learned from the cost a byte was rejected: the ceiling is the bound F128 keeps whatever the cost says, and a cost learned wrongly low would lift it with the share. `Scans::check` refuses a trickle past the smallest ceiling a device could get |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | The ceiling is what bounds a scan's bytes when its device's share does not, a bound on what a scan takes from the device's queues and the node's memory bandwidth beside the cell. A higher one on a fast device may cost the cell's reads there, which europa's leaders mostly serve on the lab. **Measured**: it did not, the cell's p99s beside the scan overlapping; the Optane's share leaves it idle most of each second whichever bound holds. A solid state device faster than the lab's Optane is held by 256 MiB before its share, and a scan on it costs its node's shards the cpu of 256 MiB a second of rows. [M40](../future-work/scans/latency-levels.md) would retire the ceiling as a cap altogether |
| **Benchmark** | `m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`, each side a `SCANS` of its own ceiling (`AB_A_SCANS`, `AB_B_SCANS`): Big alone's partitions a second over its arm, europa's paced MiB a second while it reads (`ab-report.py big`), its busy ms a second (`ab-report.py pace`), and the cell's p99s beside the scan. **Run** (2026-12-14, [the record](../../../shoal-spike-scan/results/o208/README.md)): one build (69e70d88, znver1, one codegen unit), side A every member at 100 MiB and side B at 256, A B B A A B B A, four rounds a side, a fresh cluster a round, the hosts under `performance`, every host identical to its snapshot after. Median [range]: <ul><li>Big alone over its arm 118,600 [118,500, 119,000] to 134,100 [133,500, 134,500] partitions a second, 1.130.</li><li>The whole scan beside the cell 28.05 [27.8, 28.3] to 25.8 [25.6, 25.9] s, 0.920.</li><li>The cell's read p99 beside it 1.60 [1.57, 1.80] to 1.66 [1.59, 1.72] ms and its insert p99 17.5 [17.3, 17.8] to 17.6 [17.5, 17.8], overlapping.</li><li>Europa's paced MiB a second while it reads Big alone 99.2 [98.9, 133.6] to 117.1 [116.3, 117.5], round 8's 133.6 a dry sample's undercount; beside the cell 92.0 [86.9, 98.3] to 110.2 [109.1, 111.3], disjoint.</li><li>Node cpu a 1,000 partitions over the arm 16.20 to 14.68 ms, 0.906, disjoint: each node's cpu over the arm is mostly a fixed cost a second, spread over more partitions.</li></ul> |

### O209. A page's map reads ahead only through its batch, which O187 made a few tablets

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-15), as decided with the user: a cluster stream's batch past its first tablet is its own lane's nearest in key order, steals as they were. By [a rule set before any round](../../../shoal-spike-scan/results/o209/predictions.md), every clause holding: the Zen1 members read Big alone 1.070 times as fast and Big alone over its arm went 1.044 times as fast, both disjoint, and the whole scan beside the cell and the cell's p99s beside it overlapped ([the record](../future-work/scans/batch-near-in-key.md)). Found by [O187](#o187-what-holds-europas-share-of-a-scan-through-client-pages)'s A/B on the lab (2026-12-03, [the record](../future-work/scans/batch-by-reach.md#on-the-cluster)). Nothing waits on it |
| **Impact** | Since [O181](#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss) a scan page reads its table's archive map ahead only through the tablets its own request names (`ReadOn`'s `then`). Since O187 a cluster scan's stream asks twice the tablets its last page read into, four to six for a page of Big's rows rather than 64. On the lab's 970 EVOs the map's reads fell from 30.3 KB to 21.7, the pages the scans' cache answered from 0.28 a page read to 0.18, and the device's time a MiB rose from 3.50 to 3.55 ms to 3.60 to 3.67. So the Zen1 members' share bought 2.2% fewer partitions a second, 35,200 against 35,980, the ranges disjoint, though the map's bytes a partition fell from 70.6 to 66.6. The cause by reading: a stream took its batch from the front of its lane, in the order dealt from the scan's id, so a batch of four to six lay about 150 of a Zen1 slot's tablets apart, past what a map read covers. **Measured** (2026-12-15, the lab's cluster, the commit before against O209's, four rounds a side): the Zen1 members' map reads 38.2 KB against 24.7 and 1.51 a 1,000 partitions against 2.09, the scans' cache answering 0.296 of a page read against 0.135. More of the gain was records: O191's reading on reached a page's next tablets, 131.6 records read on and kept a 1,000 partitions against 27.5, the data reads 37.1 against 40.7. Their device's busy ms a MiB 3.30 against 3.50, the Zen1 members 37,940 partitions a second against 35,450, Big alone over its arm 141,500 against 135,500, Keyword alone 1.25 times as fast, all disjoint |
| **Difficulty** | ~~Low to place: a page could name the next tablets of its stream's lane as tablets its map may be read ahead through without being asked, which the client knows as it fills a batch; or a map's read could keep a floor of pages whatever its page's tablets. Either reads ahead what the stream will ask next, which O181 found the bench's walk seldom did~~ Low, built in the client alone: a stream's first tablet is its lane's front, as before, and each after it the lane's nearest to the batch in key order (`take_near`, `shoal-client/src/client/scans/cluster.rs`), so a stream sweeps its lane upward and a page's few tablets lie within the reads its walks run on through. Both ways the entry named were rejected: naming the next tablets on the wire needs a client lane version bump, every hello capability bit being spent, and a floor of pages reads other members' tablets, O181's waste |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | Read-ahead a stream does not use is a 970 EVO's share spent on bytes no page reads, which is what O181 took away. A lane's next tablets are its stream's to read only while no faster member takes them, and at a scan's tail it does. **Measured**: a map read runs on through the pages between a page's tablets, so the Zen1 members' map bytes a partition rose 1.12 times, 57.8 against 51.6; Keyword's records read on and dropped rose from 9.9 to 51.5 a 1,000 partitions, its data reads falling from 258 to 194. A stealer's pages lie as far apart as before |
| **Benchmark** | `m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`: the Zen1 members' partitions a second and map bytes a read and a partition (`ab-report.py big`), and their device's time a MiB (`ab-report.py pace`). Measured 2026-12-15, `c5b2dc45` against `386f6565` (the code `ad7a8ca8`), A B B A A B B A; the records read on from each node's `scan.read_on` and `scan.kept` |

### O210. A sorted partition written fresh stays an overlay after its merge, so a scan reads its archive

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ **applied** (2026-12-15, 1acb8836), as decided with the user: a sorted partition a write starts where the archive map rules its key out starts whole, rather than being cleared at its merge. Found by [O188](#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s harness (2026-12-03), and measured on it in process, both of its node's performance criteria held ([the record](../../../shoal-spike-scan/results/o210/README.md)). Nothing waits on it |
| **Impact** | **Measured** in process on europa (`what_an_encode_step_costs`, side A, release, one shard, the Optane): a scan of 200,000 sorted events of a kibibyte, a hundred a partition, every partition resident since it was written, read 1,946 archived records for its 2,000 partitions and took 1.91 to 2.01 s, where its shard's threads spent 0.29 to 0.32 s of cpu and as many unsorted items took 0.34 s. The cause by reading: a write to a key not resident makes its partition with `SortedPartition::new`, which says it may have rows on disk (`check_disk`), and only a get that reads storage and finds nothing clears it ([Resolved #80](resolved/never-flushed-partitions.md), `mark_absent_from_disk`). A merge that archives the partition from that very copy leaves it set, so a scan plans every such partition as new rows over an archive, folds its pieces over a read of the archive after its last step (F126), and paces each read by its device's share of busy time (F128). The archive holds nothing the resident copy lacks. **Applied, measured** (2026-12-15, the same harness on mimalloc, side A at abcf1b45 against O210's 1acb8836, each one codegen unit, four rounds a side alternating, median [range]): the events' scan in rows read **7 archived records against 1,946** and took **0.167 s [0.165, 0.168] against 1.880 [1.785, 1.885]**, 0.089 times as long; filtered to one kind in a hundred, 0.099 s [0.099, 0.101] against 1.854 [1.755, 1.869]. Its shard spent 152 ms of cpu [150, 153] against 293 [287, 299] and its client 44.4 ms against 67.9, every range apart. The items' ways did not move, their ranges overlapping: in rows at a kibibyte 0.266 s [0.266, 0.269] against 0.277 [0.262, 0.296]. The seven reads left are partitions whose first insert met a false positive of the map's filters (the harness's map commits a run every 256 entries), as the Tradeoff says |
| **Difficulty** | ~~Low to place, careful to judge. A merge could clear `check_disk` on a resident copy whose key had no archived record before the merge, since every row of the record it writes passed through that copy first (Resolved #80's argument), for instance in the step that marks a compacted segment's partitions evictable (O159). A partition evicted and written again blind is made anew, assuming disk again~~ Low, as built: item 453's judgment of an insert already probes the archive map for a key nothing resident holds (`judge_insert_named`), and now says beside its verdict whether it ruled the partition out unasked for a read. The standalone `insert` and a cluster's named `apply_insert` start such a partition with `SortedPartition::whole`, `check_disk` clear, by Resolved #80's argument: nothing of it is on disk, and every row a merge later archives of it passes through that copy first. It adds no state and no work: the bool is the probe the judgment made. **The merge-time clear was rejected**: [O159](#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds) marks a large merge's keys in idle steps after the message that brings them, and a load sends a mark of its own, so a copy can be evicted and rebuilt blind before its key's clear runs, and the clear would then fall on a copy that lacks the archived rows. Making it safe needs a birth generation on every resident sorted copy, eight bytes each, and a guard after every `evict_tablets` drop |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A copy wrongly said whole would hide archived rows a scan or a get would miss, so the rule has to hold for every way a partition is made: a write, a read of its archive, a move or an install. **As taken**, only an insert's judgment that probed the map and found the key ruled out starts a partition whole; an install or a move drops the tablets' resident copies when it lands, as it did a copy read from its archive. Left as overlays as before: a partition a judgment tried a read for (`skip_disk`), since the read may have failed; one whose probe met a filter's false positive (about 1% at ten bits a key, seven of the harness's 2,000), whose read finds nothing but whose insert is released as one a read was tried for; an unnamed apply below wire 26 and `faults::blind_sorted_inserts`, which ask the map nothing; and a start's replay of its logs. A test that needs a new partition over the disk arms `faults::sorted_partitions_over_disk`, as Resolved #80's does. Nothing was added to a write's path, so the cell's writes beside it were not measured on the lab |
| **Benchmark** | `what_an_encode_step_costs` (`shoal/tests/scan_cpu.rs`): the events' reads and seconds a run, before and after. Run by `shoal-spike-scan/results/o210/inproc.sh`, reported by its `inproc-report.py` |

### O211. A walk of archived one-row partitions reads a run a merge job, a tablet at a time

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ ~~**built** (2026-12-06)~~ **applied** (2026-12-06) by [O191](#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)'s change, its second way: a wave reads on into its page's next tablets' records and the page keeps them. Found by [O189](#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)'s profile (2026-12-05), and filed by the user's choice rather than built in it. Measured on its own harness by the same change. Nothing waits on it |
| **Impact** | **Measured** in process on europa (`what_a_merge_costs`, side A, release, one shard, the Optane 900P with its queue unpolled, mimalloc). A scan of 200,000 kibibyte one-row partitions, every row archived after a restart, walked each tablet's 48 records in 19 device reads, one for each merge job that wrote the tablet's rows: about 0.4 reads a row. The shard spent 5,012 ns of its cpu a row, 2,650 of them in the kernel, and 55% of its cycles were the reactor's: io_uring's submission of each read (34% of the thread's kernel cycles), its completions and wakes (15%), `io_uring_enter` itself (8%) and interrupts (6%). The page's merge and its wave readers spent 1,544 ns a row between them. A table of 64 B rows, written by fewer jobs, walked 4 reads a tablet and cost its shard 2,028 ns a row. The scan read 25,000 rows a second, paced by its device's share of busy time. **Applied** by O191, measured on the same harness (2026-12-06, `SHOAL_O191_AB`, four runs a side alternating in one release binary, mimalloc): the kibibyte table read **1.80 reads a walk against 18.99**, and its shard spent **2,415 ns of its cpu a row [2,371, 2,503] against 4,939 [4,890, 6,918]**, 675 of them in the kernel against 2,575; a scan took 2.40 s against 7.76. The 50,000-row table read a fortieth of the reads and its shard 2,769 ns a row against 6,778, the 64 B table 1,218 against 1,932, every way and every range apart; the resident legs did not move ([the record](../../../shoal-spike-scan/results/o191/README.md)) |
| **Difficulty** | ~~Unknown.~~ Moderate, as built by O191. By reading: a merge job writes its partitions in key order, and a tablet is the top twelve bits of a key, so in each job's stretch a tablet's records lie together and the next tablets' right after them. A walk reads one tablet (`PageTask` asks each tablet's walk alone), so it reads one short run of each job. Three ways: a page's walk over several small consecutive tablets with one wave, its runs crossing them; **a wave that reads its runs on into the next tablets' records and keeps them for the page's next walks**, as [item 392](resolved/scan-map-reads-paced-and-read-ahead.md) keeps a walk's map pages, **which is the way taken** ([F125](../features/page-reads-in-runs.md#reading-on-into-the-pages-next-tablets-o191)); or an archive pass that gathers a table's records by tablet across jobs, [O191](#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)'s first way for whole records. A polled queue on the device would cut the interrupts and wakes, not the submissions |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A walk across tablets moves what a walk is: each tablet's copy checks (W5's sixth step), its resume, and the budget a wave holds at once. Reading ahead holds bytes a next walk may never ask for, since a page may end or a tablet move. A gathering pass rewrites bytes no get needs. Each is measured by O189's harness before it is taken. **As taken:** reading on holds what it read on only in its page, never past it, at most a quarter of the scan budget and a second of its device's scans, and lets it go before the page waits for room; a walk takes a kept record only where its own view names that place, so each tablet's copy checks are its own walk's as before. A run it grows copies its own records out where they fill less than half its buffer, a copy of each kibibyte record a scan of whole records did not make before |
| **Benchmark** | `what_a_merge_costs`'s archived legs (`shoal/tests/scan_cpu.rs`): archive reads a walk, the shard thread's cpu and its kernel time a row, and the wall time, at a kibibyte and at 64 B |

### O212. A scan page's every poll reads its thread's cpu clock by syscall, twice

| | |
| --- | --- |
| **Rank** | **optional**, **applied** (2026-12-17), the wall with the thread's clock on a test's ask, as the user chose. Found by [O189](#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows)'s profile (2026-12-05). A page's merge, its wave readers and its task count each poll's wall as their own cpu and read no thread clock (`PollClock::Wall`, `step_clock.rs`), unless `faults::exact_poll_cpu(true)` or, for `shoal/tests/scan_cpu.rs`'s measurements, `SHOAL_EXACT_POLL_CPU=1` asks for the thread's (`PollClock::Thread`). [F130](../features/loop-steps-by-kind.md)'s steps keep the thread's clock: their cpu teaches an encode step's rows (item 372) and the order index's cost a key (item 468), and the step clause judges it |
| **Impact** | **Measured** in process on europa (`what_a_merge_costs`, side A's profile, mimalloc, user and kernel cycles). [F157](../features/scan-cpu-by-part.md) reads `CLOCK_THREAD_CPUTIME_ID` at both ends of every poll of a page's merge, its wave readers and its task (`step_clock::poll_timed`), and [F130](../features/loop-steps-by-kind.md) at both ends of every loop step, with `getrusage` beside it. On Linux that clock is a syscall, not the vDSO. Its kernel cycles and its readers' user side came to about 4% of a resident scan's shard cycles and about 5% of an archived one's, where the readers poll 7.6 times a walk and the merge 4. **After** (2026-12-17), in process on europa (`what_a_merge_costs`, one shard on cpu 8, mimalloc, eight rounds A B B A B A A B, A at `f44ea802` and B at O212's commit, europa's tmdb node stopped, [the record](../../../shoal-spike-scan/results/o212/README.md)): the shard thread's cpu a row fell on every way of the harness, every pair of ranges disjoint. An archived kibibyte row handed out cost 2,220 ns [2,217, 2,230] against 2,367 [2,361, 2,373], 147 ns less; archived ways fell 6 to 14%, resident ways 7 to 22%, the most where a walk holds about 12 partitions. Resident scans ended 7 to 21% sooner by the wall. By the profiles, the page parts' clock syscalls went from 339 to 668 M cycles a table and state to none, and the clock in all from 3.3 to 10.3% of the shard to 0.3 to 2.7%: what is left is F130's steps', filed as [O235](#o235-a-walks-loop-step-reads-its-threads-cpu-clock-by-syscall-twice-and-its-counters-once) |
| **Difficulty** | ~~Moderate. Ways: read the thread's cpu only on a poll whose wall passed a bound, and count a short poll by its wall, which a pinned shard's thread spends on its cpu but for an interrupt; or read the thread's task clock through a perf event the thread maps, which user space reads with no syscall. Either keeps F157's figure; the first makes it an upper bound on short polls~~ **Low, as built.** Neither way stood. A poll's length is known only at its end, so its start's read is taken on every poll or on none, at best one syscall a poll. A mapped perf event is refused to an unprivileged process at europa's `perf_event_paranoid` of 4, and the lab's nodes run as the unprivileged `shoal`; only a hardware counter is read from the mapped page with no syscall besides, and it counts cycles. On europa's 7.0 kernel the thread's clock still takes about 470 ns a read against 34 for the monotonic clock (measured 2026-12-17). So every poll counts its wall, the clock already read at both ends, and nothing a node decides reads the sums |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | ~~A short poll counted by its wall counts what the kernel took from it, an interrupt or a preemption, as its own. A mapped perf event costs a file descriptor a thread and may be refused where perf events are restricted (`perf_event_paranoid`), where the syscall would still be needed~~ **As built**, each part's cpu (`merge_cpu_ns`, `task_cpu_ns`, each part's `polls.cpu_ns`) is an upper bound: a poll's wall counts what the kernel took from its thread inside it, a preemption or a wait it blocked in, as its own. An interrupt's time is the thread's own cpu either way, since europa's and the lab's kernels have no irq time accounting. X42's and O189's figures were read by the thread's clock, and `SHOAL_EXACT_POLL_CPU=1` reads them so again |
| **Benchmark** | `what_a_merge_costs` (`shoal/tests/scan_cpu.rs`): the shard thread's cpu a row and its kernel time, before and after, and the clock's share in a profile taken by `shoal-spike-scan/results/o189/perf.sh`. Read by `shoal-spike-scan/results/o212/` (`inproc.sh`, `inproc-report.py`, `perf.sh`) |

### O213. A cluster's scan deals its pages shuffled tablets, so their walks read on past other pages' records

| | |
| --- | --- |
| **Rank** | **optional**, **applied** (2026-12-17), by a rule written before the lab's rounds ([the record](../future-work/scans/deal-in-runs.md)). Found by [O191](#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)'s lab A/B (2026-12-07). A cluster scan deals its tablets to lanes in runs of up to 64 of a member's slot's tablets in key order (`scan_lanes::deal_runs`), passing over those the member leads |
| **Impact** | **Measured** on the lab before (M26's cluster of three, `Inline`'s 262,144 objects of 16 KiB listed alone, four rounds ABBA): O191's reading on lifted the Zen1 hosts' archived entries a read from 3.10 to 3.75 and the cluster's entries a second by 11%, but its device bytes an entry not at all (1,049 against 1,040), and europa's rose 4%. In process, where a page reads its shard's tablets in order, the same change read 43.9 entries a read against 2.8 and 347 device bytes an entry against 511. The cause by reading: a cluster's client deals a scan's tablets to lanes in an order drawn from its scan's id (`order_of`, `shoal-client/src/client/scans/cluster.rs`), and a stream's page takes the next of its lane's tablets its executor hosts, so in each merge job a page's next tablet lies several of its shard's tablets on. A run reaches it only by reading across other pages' records, which their own pages read again. **After** (2026-12-17, side A `05ae8ed3`, side B `2ca8b347`, both built for znver1 with one codegen unit, each capture driven by its own side's client):<br>- **Inline alone** (four rounds ABBA): the Zen1 hosts read 750 device bytes an entry [668, 751] against 927 [859, 970], 0.810 times; their map bytes an entry fell 0.670 times and their record bytes an archived entry 0.823 times; their archived entries a read rose 1.395 times; the listing ran 1.238 times as fast; europa's bytes an entry overlapped. All of these but europa's were disjoint.<br>- **M23's Big rounds** (eight, A B B A A B B A): the Zen1 members read Big alone 1.096 times as fast, their records read on and kept rose 1.88 times and their data reads fell 0.874 times. Big alone over its arm went 1.044 times as fast and a whole scan beside the cell took 0.938 of the time, all disjoint. The cell's p99s and every member's dry seconds overlapped |
| **Difficulty** | ~~Low to place, unknown to judge. Deal a scan's tablets to lanes in runs of consecutive tablets, each run's place drawn from the scan's id as a tablet's is now, so a page's tablets are mostly its shard's next and concurrent scans still begin in different places.~~ **Met in part by [O209](#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets)** (2026-12-15): a stream takes its batch past its first tablet nearest in key order within its own lane, the deal left alone, and on M23's Big rounds the Zen1 members' records read on and kept rose from 27.5 to 131.6 a 1,000 partitions, their data reads falling from 40.7 to 37.1. **Low, as built.** Consecutive tablet ids lie on one slot only three at a time (`(t / 3) % slots`), and each of a three is in another group with its own leader. So a run follows the slot of the member it goes to, and passes over the tablets that member may not be dealt (under followers, those it leads). Each tablet not dealt yet of the order drawn from the scan's id starts a run, so concurrent scans still begin in different places. A run ends at a tablet another run holds, or once its member is a run ahead of the member dealt the fewest |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | F153 deals tablets one at a time so every member's lane holds an even share and a member out of tablets takes from the back of the longest lane: runs make both coarser, and a slow member's tail longer. A run's tablets on one shard also share one page's budget and deadline. Measured by M26's exit's harness and a scan of `Big` beside the cell before it is taken. **As built**, the lanes stay within a run of each other, and steals are unchanged. Under followers a run passes over about a quarter of a Zen1 member's tablets and half of europa's, which go to the other members as runs of one or two, so europa's own lanes gain little. On Keyword, a table of small partitions, the records read on and dropped rose three times, filed as [O237](#o237-a-page-of-small-partitions-drops-a-third-of-the-records-its-runs-read-on-into) |
| **Benchmark** | `o213-lab.sh` and `o213-report.py` (`shoal-spike-scan/results/o213/`, O191's with each arm driven by its own side): device bytes an entry, archived entries a read and entries a second by host group; and `m23-lab.sh`'s Big rounds with `ab-report.py big` and `pace`, for O187's spread of a scan's tail across members |

### O214. A map commit writes and opens a large run's footer in one poll

| | |
| --- | --- |
| **Rank** | ✅ **Applied** (2026-12-18): a flush takes its entries out of the delta a step a batch, and a run's directory and filter are sections of their own, written and read a 64 KiB block a step, behind wire 28. ~~**optional**, unsettled.~~ Its criterion, no settle poll past 1 ms one item held, ~~is **not met**~~ **is met** with [O219](#o219-a-threads-purge-spends-from-a-budget)'s budget (2026-12-19, eight rounds at 256 at the node's setting: 0 [0, 10] a run, rounds 2 to 8 none, round 1, the session's first and slow in every phase, 10 of mostly system time; [the record](../../../shoal-spike-scan/results/o214/README.md#with-o219s-purge-budget-2026-12-19)). Before it it was not met: at a node's allocator setting (O194's ceiling) 0.5 [0, 2] a run are left, ~~each a settle poll with no step in it, not attributed (below)~~ **attributed** since (every await of the commit marked, below): a merge's filter zeroed whole, now zeroed a step at a time, and otherwise the allocator's returns ([O195](#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)'s purge, gone with the purge off) and first touches ([O218](#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)), landing in whichever stretch allocates or frees; no stretch of the commit's own work holds a poll. ~~**Kept open, blocked on [O219](#o219-a-threads-purge-spends-from-a-budget)**~~ (decided with the user, 2026-12-18): its criterion is measured again once a thread's purge spends from a budget, which every unit has done since 2026-12-19. Found by [O192](#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)'s A/B in process (2026-12-07). Nothing waits on it |
| **Impact** | **Measured before** as what O192 left in a merge's `settle` phase, its map's commit: in process on europa (four shards, new 1 KiB partitions, eight rounds, the merge queue at 500 µs), 20 polls a 30 s window past 1 ms of their own cpu in that phase alone at 32 in flight and 91 at 256, the longest 2.2 and 2.7 ms, where every loop of the commit takes a step. ~~**By reading**, what is left unstepped is a run's footer.~~ **By reading again** (2026-12-18), two stretches were left unstepped, and the entry first named only the second. **The delta's take-out**: after every flush `stage` installed its run and removed the delta's 16,384 entries in one loop, a B-tree get, a compare, a remove, and the `Rc` and its change dropped for each. It ran on every flush, and about 91 a window matches about one long poll a flush, so it is probably most of the figure. **A run's footer**: `RunWriter::finish` serialized it (`rkyv::to_bytes` of a filter at the map's bits a key and a first key a page), hashed it and copied it into its tail in one poll, and `Run::open` read it back, hashed, copied, validated and deserialized it in another; about 1.3 MiB a million entries, almost all filter, so only a large merge makes a large one. **After** (`shoal-spike-scan/results/o214/README.md`; eight rounds a side at `dcaaff56`, `on` against `mapheld` in one binary): settle's polls past 1 ms of their own cpu **89 [42, 112] a run to 11 [7, 19] at 256 in flight**, 0.12, the ranges apart, and 5.5 [1, 15] to 0.5 [0, 2] at 32; a confirmation at `2e7a704d` gave 85 to 13 and 9 to 1, the ranges apart at both. A 10,000 of its polls past 100 µs, settle's went from 57.8 to 7.8 at 256, below every other stepped phase of the same runs (apply 13, repoint 71, write 158, read 519). Its longest poll did not fall (1.8 against 1.7 ms at 256, the ranges overlapping). Inserts a second 1.005 and 0.999 of `mapheld`'s, a merge job's wall 1.004 and 0.992, every tail's range overlapping. **What held them**: `mapheld`'s long settle polls were nearly all a poll with no step in it, the delta's take-out (149 of 170 in the confirmation); `on`'s left are a merge's page encode and a cursor's decode of a 16-page read holding 1.1 to 1.4 ms of the thread's cpu where they take microseconds to hundreds, the same stall as every other phase's long polls (O215). **Those runs left mimalloc at its default collection**, every 10,000 slow allocations, which no deployed node runs since [O194](#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations), and that collection is what the stall mostly was. **At the node's setting** (`MIMALLOC_GENERIC_COLLECT=1000000`, four rounds at 256 at `2e7a704d`): settle's polls past 1 ms **83 [63, 101] to 0.5 [0, 2]**, 0.006, the ranges apart; a merge's 96.5 to 13.5; inserts a second 1.028 and insert p99.9 1.001 of `mapheld`'s, the ranges overlapping. The three left were each a settle poll with no step in it, 1.1 to 1.3 ms, mostly system time by `getrusage` (whose split a millisecond's poll barely samples)~~: the manifest's save, whose temporary file is removed by a blocking `std::fs::remove_file`, or the old runs' drop freeing as a purge (O195), not told apart~~. **Attributed** (`attribute`, `attribute2` and `attribute2-purge-off`, eight rounds of `on` at 256 each, one after the other, every await of the commit marked and each long poll's user and system time and minor faults kept): of 17 settle polls past 1 ms, **6 were a merge's writer zeroing its filter whole**, sized for both runs' keys, about 350 faults a poll; 5 a merge's end, 1 a retired run let go, and 5 a merge's entries, a page's write or a rotation's start. With the filter zeroed in steps, 18 on a noisier host, none in the writer's making and 4 at a merge's cursors let go, 1.2 to 1.6 ms of system time with few faults each. **With mimalloc's purge off** (a diagnostic's setting, never a node's): 5, four in the first round at 1.0 to 1.06 ms and one a zeroing step of 7.0 ms of system time with 64 faults, consistent with a huge page's compaction on first touch (transparent huge pages where asked, mimalloc's arenas asking), [O218](#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)'s stall. The manifest's save held none on any side. **With [O219](#o219-a-threads-purge-spends-from-a-budget)'s budget at the node's setting** (2026-12-19, `916ea7e0`, the fork at `178cf74`, eight rounds at 256): settle polls past 1 ms 0 [0, 10] a run on `on` against `mapheld`'s 90.5 [58, 107]. Rounds 2 to 8 left none, their longest settle poll 521 to 954 µs; round 1, the session's first run, left 10, 16.8 ms of system time against 1.9 of user in the 7 attributed, while its read phase made 912 polls past 1 ms against 12 to 40 in the other rounds. Inserts a second 1.004, a merge job 1.002 |
| **Difficulty** | Moderate, as built. ~~Hash and copy the footer in steps of a page; or keep the filter and the first keys out of the rkyv footer, as pages of their own written as the run's pages are, read and checked a page a step at open; or hand the open a run the writer already holds in memory rather than reading its footer back~~ The second and third of the sketch, decided with the user: **a paged run format** (`SHOALRN2`) whose directory and filter are sections after the pages, each block of 64 KiB (`steps::STEP`) encoded into one buffer, hashed and written with a step between, a small rkyv footer naming each section's offset, word count and block sums with the archive table; its open checks each section's place with checked sums before reading it a block a step. **A run built from its writer**, whole or paged, never read back. **The delta taken out a step a batch** of 64 (`INDEX_STEP`), each entry only while the delta still holds the change written, so the invariant moved from "installed and taken out with nothing awaited between" to "installed first, then taken out in steps": a reader sees a change in the delta, the run or both. `PROTOCOL_VERSION` 28 (`PAGED_FOOTER_WIRE_VERSION`), `ArchiveMap::pages_footers` beside O203's gate; a whole footer is still serialized in one poll, into a buffer reserved at its size with no second copy. The measurement: each merge step marks the clock while polls are timed, so a phase counts its polls past 1 ms whose longest item passed the goal (`past_1ms_long_item`), and `faults::hold_map_commit_steps` runs the commit as before. ~~It sets O215's late timers apart.~~ It did not: every long poll counted, in every phase. So each step keeps its call site (`#[track_caller]`) and a long poll names the steps its longest item ran between (`faults::merge_long_items`), and an item's wall is judged less its poll's time off its cpu, which changed nothing. **Every await of a map's commit is marked** too (`steps::mark_step`, a load when nothing measures), and each long-item poll's tally keeps what `getrusage` says its thread used, which found the last stretch of the commit's own: **a merge's filter is zeroed a step at a time** (`Bloom::new_in_steps`), reserved untouched and zeroed 64 KiB a step |
| **Depends on** | ~~Nothing~~ [O219](#o219-a-threads-purge-spends-from-a-budget), for its criterion alone (decided with the user, 2026-12-18): what is left of it is the allocator's returns, which no stretch of the commit can step and only O219 bounds. Once O219 lands, `o214/inproc.sh` runs `on` again at the node's setting, eight rounds at 256 |
| **Blocks** | Nothing. It is part of what keeps [O192](#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)'s longest poll past 1 ms |
| **Tradeoff** | Accepted with the user: **a format a build before wire 28 cannot read**, so a cluster writes it only once 28 is activated and a node is never rolled back past it after a flush, as O203's; and **a footer the device stored wrongly is found at the next open**, a table's start, not at the commit that wrote it, since nothing is read back. A paged open is a read a 64 KiB block where it was one read; a whole footer before wire 28 still costs its one poll |
| **Benchmark** | `shoal/tests/merge_holds.rs` (`what_a_merge_holds`, sides `on` and `mapheld`), run by `shoal-spike-scan/results/o214/inproc.sh` and read by `inproc-report.py`: the `settle` phase's polls past 1 ms, those one item held, and its longest, with inserts a second and a merge job's wall, before and after; where each long poll was held and what the kernel says it used (`attribution-report.md`), with `MIMALLOC_PURGE_DELAY=-1` as a diagnostic side |

### O215. A merge's step sees its goal's timer up to a millisecond late on a saturated shard

| | |
| --- | --- |
| **Rank** | ✅ **Measured and attributed** (2026-12-19, [the record](../../../shoal-spike-scan/results/o215/README.md)): at a node's allocator setting a merge's polls past 1 ms of their own cpu are 34 a run at 256 in flight, under a tenth of O192's, and none is a step that saw its goal late; each left is one item made long by what ran inside it. ~~**optional**, unsettled.~~ Found by [O192](#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)'s A/B in process (2026-12-07). Nothing was built for it, and nothing waits on it. Its found work is [O238](#o238-a-merges-map-of-a-jobs-partitions-grows-by-doubling-inside-one-item) and [O239](#o239-a-shards-eviction-list-and-resident-maps-grow-by-doubling-in-one-poll) |
| **Impact** | **Measured** in process on europa (four shards, new 1 KiB partitions, the merge queue at 500 µs): with a step after every frame, partition and map entry, 0.3 to 1% of a merge's polls still ran past 1 ms of their own cpu at 256 in flight, in the read, write and settle phases alike, the longest 1.0 to 1.5 ms in a diagnostic run. Split by the thread's own `getrusage`, those polls were 88% user time and took about one involuntary context switch each (115 polls, 118 switches; 207 and 168). ~~So a step ran on past its goal until something brought the thread into the kernel, as if the preempt timer's completion on the latency ring were seen late.~~ **Not so** (O214's runs, 2026-12-18, `shoal-spike-scan/results/o214/README.md`): every such poll, in every phase, is one item past the goal on the thread's own clock, its wall less the poll's time off its cpu, between two adjacent steps of ordinary per-item work: a frame's decode (read, 1,036 polls in two runs at 256), a partition's write (351), an entry's repoint, a merge of runs' page encode, a cursor's decode, each a millisecond or more where it takes microseconds. The user and system split says nothing of one poll: without `nohz_full` a thread's `getrusage` lays its lifetime's tick ratio over its exact runtime. **They were mostly mimalloc's heap collection** ([O194](#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)): O192's harness, and O214's until it was found, left mimalloc collecting every 10,000 slow allocations, which no deployed node does, and each collection lands in whatever item allocates. At the node's ceiling, `on` at 256 in flight, two rounds of each setting twice in turn, polls past 1 ms a run fell from 382 to 416 to 4 to 54 in read (one first run's 485 apart), 201 to 215 to 2 to 11 in write, 6 to 13 to none in repoint and 9 to 12 to 0 to 2 in settle; a merge's polls past 1 ms were 11 to 24 a run, and inserts a second rose from 113,619–115,344 to 119,160–123,221. ~~What is left at the ceiling (apply's four a run, one a shard; read's and write's few; settle's whole polls with no step) is unattributed, and this kernel (7.0.0-48-generic) has no `CONFIG_IRQ_TIME_ACCOUNTING`, so interrupt time on a shard's cpu lands on its thread's clock too. Apart from them, one poll in eight runs of a few phases (read, load, write) held tens of ms, 30 to 72 ms, cause unknown~~ **Measured at a node's allocator setting** (2026-12-19, [the record](../../../shoal-spike-scan/results/o215/README.md): O192's sides in one binary, eight rounds at 32 and 256 in flight, mimalloc's collection at 1,000,000 and its purge at 100 ms from [O219](#o219-a-threads-purge-spends-from-a-budget)'s 50 µs budget): a merge's polls past 1 ms were 34 [18, 436] a run at 256 against `held`'s 647.5 [582, 724], and 1.5 [0, 138] at 32 against 232 [222, 249], the ranges apart; inserts a second 1.041 and 1.037 of `held`'s, a merge job 1.476 and 1.243 times as long. **Attributed** by eight rounds at 256 whose every poll past 1 ms was kept whole and joined by its thread and end to a bpftrace of the shards' cpus (`o215-polls.bt`), all 278 joined: in the session's first run 155 of 163 were huge-page faults, 79% of their cpu direct compaction ([O218](#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)); in the seven after, 58 of 115 were huge-page faults, only while the host compacted (none from the sixth run), every poll past 10 ms among them, the longest 137 ms with one fault in it; 36 of the eight runs' were mimalloc's collection at its ceiling, 0.9 to 1.4 ms each ([O194](#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)); and 29 were the merge's own work, one apply item a shard a run, the compactor's map of a job's partitions doubling ([O238](#o238-a-merges-map-of-a-jobs-partitions-grows-by-doubling-inside-one-item)). Interrupts and softirqs were 1 to 2% of the polls' cpu, `madvise` and `munmap` under 0.1%. The same session found a shard's eviction list and a tablet's resident map doubling in one foreground poll of up to 136 and 62 ms ([O239](#o239-a-shards-eviction-list-and-resident-maps-grow-by-doubling-in-one-poll)) |
| **Difficulty** | ~~Unknown.~~ Done as planned below. ~~Since [O214](#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll) a timed poll says its longest item, the wall between two of a merge's steps, so a phase's long polls are split into those one item held (`past_1ms_long_item`) and the rest, whose items were each short: those are this entry's.~~ Since O214 a timed poll names its longest item and the steps it ran between (`long_items`), and every long poll is one item's. First measure O192's figure again at the node's allocator setting, which may already meet this entry's criterion; then attribute what is left, with `long_items` and a bpftrace of the shard's cpus as M27's step did (`mi_heap_collect_ex`, `madvise`, `irq:softirq_entry`). ~~First find where the timer's completion waits: how the fork's latency ring arms its timeout and whether the kernel posts it at once or as task work the thread runs on its next entry, which a 1,000 Hz tick bounds near a millisecond. Then catch the outliers with the poll clock's phases and a sample of the shard's stack past 10 ms~~. What is left cannot end within the goal and an item by stepping: each is one item made long by what ran inside it, a fault's compaction, a collection or a rehash. Its levers are elsewhere: the host's `defrag` or the node's huge pages (O218), a collection the node schedules (O194), and a map sized for its job (O238) |
| **Depends on** | Nothing |
| **Blocks** | Nothing. ~~It is most of what keeps [O192](#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)'s longest poll past 1 ms, criteria 2 and 3 of its node~~ What keeps O192's longest poll past 1 ms (its node's criterion 2) at a node's setting is the kernel's huge-page faults (O218), 2.4 ms at 32 in flight and 52 ms at 256 at the median; its polls past 1 ms are 0.0065 of `held`'s at 32 and 0.053 at 256, so its criterion 3, a hundredth, holds at 32 alone |
| **Tradeoff** | None: a measurement. ~~A step that reads a clock as well as the ring would bound a poll by the clock alone, for a clock read a step~~ Its probes cost the traced run 0.89 of the A/B's inserts a second |
| **Benchmark** | `shoal/tests/merge_holds.rs` (`what_a_merge_holds`): a merge's polls past 1 ms and their user and system time (`long_polls`), before and after; since O215 each kept whole (`long_polls_each`), run by `shoal-spike-scan/results/o215/inproc.sh` (`TRACE=1` puts `o215-polls.bt` on the shards' cpus) and read by `o214/inproc-report.py` and `o215/trace-report.py` |

### O216. An insert into an evicted partition reads it back whole to judge one key

| | |
| --- | --- |
| **Rank** | **optional**, unsettled. Found by [Resolved #453](resolved/key-named-for-every-table.md) (2026-12-08), which took it on deliberately: nothing is built for it, and nothing waits on it |
| **Impact** | Unmeasured until #453's before and after on the lab. An insert of a table that declares no order is judged against the key its partition's live row is, so where nothing of the partition is resident and the archive map may hold it, the insert is parked for a read of the whole partition first. An unsorted overwrite of an evicted row reads its record, and a sorted insert into an evicted partition reads every piece of it, once a cycle of eviction, where it used to overlay it blind; a filter's false positive reads nothing and costs its probe |
| **Difficulty** | Moderate. Read only what names the key: a sorted partition's first record's first live row, or keep a key's name beside its entry in the archive map, which moves the map's format |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A first-row read is a second read path beside the whole partition's, and a name in the map is bytes a partition in every map and a format moved |
| **Benchmark** | The lab's before and after of #453: an unsorted overwrite and a sorted insert into partitions evicted under a tight budget, before and after |

### O217. A get pays about 1.5 µs on a Zen1 host for its keys' names

| | |
| --- | --- |
| **Rank** | **optional**, unsettled. Found by [Resolved #453](resolved/key-named-for-every-table.md)'s lab A/B (2026-12-08), which made every query name its key: nothing is built for it, and nothing waits on it |
| **Impact** | **Measured** on titan (Zen1, `performance`, a node of two shards, four rounds a side, `shoal-spike-scan/results/i453/`): `macro/get_resident` took 8.9% longer, disjoint (801 to 873 ms for 48,000 gets of one key, about 1.5 µs a get), and `macro/fanout/evicted/64` 8.1% longer with its p50 16.5% higher, both disjoint (about 0.3 µs a key). `macro/get_archived`'s 5% is within its ranges, and the grids' reads and writes moved nothing |
| **Difficulty** | Low to moderate, once attributed. The candidates: `KeyEncodings::narrowed`, which builds three new buffers for every shard a get is split to and every partition a get parks on, where a get of one key could keep its names whole; `name_keys`'s sort on the client; the names' deserialization; and a live row's key encoded into a buffer and compared, where an integer key could be compared in place |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | None expected: each candidate keeps the names exact |
| **Benchmark** | `shoal-spike-scan/results/i453/ab-host.sh`'s `macro/get_resident` and `macro/fanout/evicted/64`, before and after; a profile of a resident get by its callers first (`profile-shards-with-frame-pointers`) |

### O218. A shard's poll faults in huge pages for tens of milliseconds

| | |
| --- | --- |
| **Rank** | ✅ **Measured and attributed** (2026-12-19, [the record](../../../shoal-spike-scan/results/o218/README.md)): on a host whose page cache has taken its free huge pages, a shard's huge-page fault compacts the host's memory inside its poll, and the host's THP `defrag` at `defer` ends it in process while keeping the huge pages; its measure beside the cell's tails is [O240](#o240-the-hosts-thp-defrag-at-defer-beside-the-cells-tails). ~~**optional**, unsettled.~~ Found by [O195](#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)'s sweep in process (2026-12-10, [the record](../../../shoal-spike-scan/results/o195/README.md)), and bears on [O157](#o157-a-nodes-heap-on-transparent-huge-pages)'s choice to keep huge pages. Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured** in process on europa (`what_a_merge_holds`, four shards, 256 in flight, a 30 s window, each run a process of its own, so its heap starts cold). On every side whose arenas mimalloc madvises for huge pages (`allow_large_os_pages` 2, its default) and that returns memory to refault, the longest merge poll was 45 to 151 ms of its own cpu in 16 of 20 runs at purge delays of 100, 50, 25 and 10 ms and with `PURGE_EXTEND_DELAY=0`, and 35 and 42 ms in 2 of 4 with the purge off. Almost all of it was the kernel's: in those 16 the long polls' system time was 0.2 to 1.1 s a run against 22 to 118 ms of their user time, with 530 to 9,290 minor faults inside them, most in a merge's `read`, which decodes a segment's frames into fresh memory. Without huge pages (`ALLOW_LARGE_OS_PAGES=0`) no merge poll passed 3.8 ms in any of four runs, with `MADV_FREE` none passed 3.4 ms, and with mimalloc v3 none passed 15 ms. In the same run as a 70 ms merge poll, an arena's reservation, `madvise(MADV_HUGEPAGE)` of 1 GiB, took 66.9 ms on a shard's cpu, likely waiting for the mmap lock behind the same fault; no other non-return `madvise` passed 307 µs in 40 runs. europa runs THP `madvise` with `defrag` at `madvise`, under which a fault in a `MADV_HUGEPAGE` range may compact memory synchronously; ~~that this is the cause is **not established**~~ **that it is the cause is established** in process at a node's allocator setting by [O215](#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)'s trace (2026-12-19), each merge poll past 1 ms joined to what its thread did inside it: in a session's first run 155 of 163 such polls at 256 in flight were huge-page faults, 1.42 s of their 1.43 s of cpu, 79% of it direct compaction (`try_to_compact_pages`) and 19% direct reclaim; in the seven runs after, 58 of 115, while the host compacted (2,408 stalls in the first run, none from the sixth), every poll past 10 ms among them, the longest a settle poll of 137 ms with one huge-page fault and 136 ms of compaction in it. The host's swap was 6.1 of 8 GiB used. Each run here starts its heap cold, so it faults in far more fresh memory than a deployed node does after its start, which refaults only what its purge returned. **With and without huge pages** (2026-12-19, [the record](../../../shoal-spike-scan/results/o218/README.md): `o218/inproc.sh`, a process a side of three runs, its first run's heap cold, each process begun on a host whose page cache was filled until its free 2 MiB blocks were no more than 800, as europa held them that day, `/proc/vmstat`'s counters around every run and the kernel's stack sampled in every long poll): in a process's first run, merge polls past 1 ms were **643 [560, 955]** a run on huge pages as deployed against **11.5** without them and **11.5** with the host's `defrag` at `defer`, polls past 10 ms 50 against none, the longest 55.9 ms against 3.4 and 1.7, insert p99.9 27.1 ms against 11.0 and 11.5, and 4,928 compaction stalls in the window against none, every range apart; in the runs after, 52 against 10 and 10, the ranges apart; inserts a second and cpu an insert the same on every side. 89.5% of the huge side's stack samples past each long poll's first millisecond were in `try_to_compact_pages` under `do_huge_pmd_anonymous_page`, mostly migrating the host's page-cache folios to free a block, and 4.6% direct reclaim; 88% of its compactions failed, so it ended a first run with fewer huge pages than `defer` (1,365 against 2,387 MiB). Begun on a host with free 2 MiB blocks to give, no side compacted at all: the stall needs a host whose free huge pages its cache has taken, which a host that has run a while has |
| **Difficulty** | **Easy, a host's setting**: `/sys/kernel/mm/transparent_hugepage/defrag` at `defer`, kept across boots by a `systemd-tmpfiles` line, under which a fault takes a free huge page or falls back to small ones and wakes kswapd and kcompactd, and khugepaged collapses later; measured in process (above), on the lab it is [O240](#o240-the-hosts-thp-defrag-at-defer-beside-the-cells-tails). `defer+madvise` is no lever: under it a `MADV_HUGEPAGE` range, which every mimalloc arena is, compacts in the fault as under `madvise`. ~~Unknown until attributed. First a run of the same harness with `/proc/vmstat`'s `compact_stall`, `compact_fail`, `thp_fault_alloc` and `thp_fault_fallback` read before and after each run, and a long poll's kernel stack sampled. If it is the fault's compaction, the levers are~~ ~~Unknown. It is the fault's compaction ([O215](#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)'s trace), so the levers are THP `defrag` at `defer` or `defer+madvise` on the hosts, which leaves compaction to kcompactd;~~ The other levers end it by giving the huge pages up: none for the node (O157's lever, whose foreground's tails lost on the lab), or mimalloc v3, whose arenas this sweep did not see fault so |
| **Depends on** | Nothing |
| **Blocks** | Nothing. It **raises** every shard's poll that faults in fresh memory as a cold heap grows or a purge's return is refaulted: a merge's read above all, ~~and perhaps one step of each segment's hand-off~~ and one step of each segment's hand-off, until [O222](#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond) kept its list (2026-12-21), and [O214](#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)'s last settle polls: with the purge off, one 64 KiB step of a merge's filter zeroed held 7.0 ms of mostly system time with 64 faults (2026-12-18) |
| **Tradeoff** | The host's `defrag` is the host's, beside every process it runs: under `defer` no process's fault compacts, each fallback wakes kswapd and kcompactd, and memory faulted while no huge page is free stays in small pages until khugepaged collapses it. Huge pages off cost a node's foreground its tails on the lab (O157) |
| **Benchmark** | ~~`shoal-spike-scan/results/o195/inproc.sh` at `SIDES=d100,nothp`, with the vmstat counters around each run and the merge polls' kernel figures (`long_polls`, `phases` in each run's line), read beside the cell's tails on the lab if a lever is tried~~ `shoal-spike-scan/results/o218/inproc.sh` with `FILL_BLOCKS=800`, each process begun on a host whose cache is full, and `TRACE=1` for the kernel's stacks, read by `o218/report.py`; beside the cell's tails, O240 |

### O219. A thread's purge spends from a budget

| | |
| --- | --- |
| **Rank** | **optional**, ~~unsettled~~ ~~built, being measured~~ **built and measured in process and on the lab's cell** (2026-12-18, [the record](../../../shoal-spike-scan/results/o219/README.md)), ~~**not deployed**~~ **applied** (2026-12-19, the user's choice after the fifth cell): the fork is `../libmimalloc-sys`, off unless `MIMALLOC_PURGE_BUDGET` is set, and ~~no node's unit sets it~~ every unit `shoaladm` renders sets it to 50 (`ALLOCATOR_PURGE_BUDGET_US`, `deploy/unit.rs`, its test `every_unit_spends_its_allocators_purges_from_a_budget`). A budget of 50 µs meets the burst gate by a wide margin, in process and on every lab host. ~~Whether it goes on to the lab's cell and into every node's unit is the user's to choose.~~ The user took it to the lab's cell, and **the cell did not agree**. On titan and hyperion it held 11 to 12% more resident at 6 GiB and evicted 12 to 25% more under pressure, both past the 5% gate, because the fork prices a return by its 64 KiB units where a Zen1 return's cost is its call's. ~~A cost per call learned apart is the next step, the user's to choose.~~ The user chose to fix the price: the fork's `51a7662` learns a cost per call and a cost per unit apart, measured in process, and ~~the lab's second cell is its measure~~ **the lab's second cell did not agree either** (2026-12-19): 13 to 14% more resident at 6 GiB and 15 to 23% more evictions under pressure on titan and hyperion, and bursts past 100 µs left at 0.30 to 0.39 of 100 ms's there. The likely cause is a price whose call's part reaches the budget on a Zen1 host, so a whole budget buys one unit. ~~What comes next is the user's to choose.~~ The user chose to read the price first, and **the read found the trap** (2026-12-19, [the record](../../../shoal-spike-scan/results/o219/README.md#reading-the-price-2026-12-19-the-users-choice)): on every host a return's length costs nothing, so the fit's unit part sits at its floor and its call part is the whole price, and on titan and hyperion that call is about the budget. ~~Which fix, if any, is the user's to choose.~~ The user chose a whole run a whole budget (2026-12-19): the fork's `5a8e0a6` makes each piece its run's whole rest up to the next huge page, a whole budget paying for one whatever the price, and the price deciding only whether what is left pays for the next ([the record](../../../shoal-spike-scan/results/o219/README.md#a-whole-run-a-whole-budget-the-forks-5a8e0a6-the-users-choice)). ~~The lab's third cell is its measure.~~ **The third cell did not agree either** (2026-12-19, [the record](../../../shoal-spike-scan/results/o219/README.md#on-the-labs-third-cell-2026-12-19-a-whole-run-a-whole-budget)): resident within 5% on europa and hyperion but 5.9% on titan, 7 to 19% more evictions under pressure, and on titan and hyperion more bursts past 100 µs than side A at 6 GiB, each a single return, though the longest stayed under 0.7 ms against side A's 5 ms. ~~What comes next is the user's to choose.~~ The user chose to return before evicting (2026-12-19, [the record](../../../shoal-spike-scan/results/o219/README.md#returned-before-evicting-the-forks-0d219d5-the-users-choice)): the fork's `0d219d5` adds `mi_thread_purge_owed_whole`, and a shard whose check finds its node past its memory returns what its own thread owes, whole, before any cache or row (`memory::return_owed`), counted as `owed_returns` and `owed_bytes`. ~~The lab's fourth cell is its measure.~~ **The fourth cell closed most of the eviction gap and brought back long bursts under pressure** (2026-12-19, [the record](../../../shoal-spike-scan/results/o219/README.md#on-the-labs-fourth-cell-2026-12-19-returned-before-evicting)): evictions at 1350 MiB 1.043 and 1.046 on europa and hyperion but 1.071 on titan, disjoint; side B's longest burst there 1.19 to 1.40 times side A's, each a whole payment of 8 to 14 MiB in one poll; and at 6 GiB, where nothing differs, the Zen1 hosts' single returns still made more bursts past 100 µs than side A's. ~~What comes next is the user's to choose.~~ **The user chose to pay it in steps** (2026-12-19): since the fork's `178cf74` a check that finds the node past its memory pays the first piece of what its shard owes and a task the rest, a piece a poll, and puts that check's eviction off to the next, measured on the lab's fifth cell ([its predictions](../../../shoal-spike-scan/results/o219/lab-predictions.md#the-fifth-cell-paid-in-steps)). [The fifth cell](../../../shoal-spike-scan/results/o219/README.md#on-the-labs-fifth-cell-2026-12-19-paid-in-steps) took the long bursts back out: at 1350 MiB none past 500 µs but one, side B's longest a single return of 0.14 to 0.42 ms against side A's 1.8 to 3.1, its evictions the fourth cell's. What it leaves is what the budget did in every cell: the Zen1 hosts' single returns past 100 µs, titan's evictions past 5% (1.098 this time, hyperion 1.064), and a resident at 6 GiB at the edge of 5%. ~~What comes next is the user's to choose.~~ **The user chose to deploy it at 50 µs** (2026-12-19), with criteria 6, 9 and 10 restated to what the cells measured: resident at 6 GiB at most 6% above side A's, evictions at 1350 MiB at most 10% above, and no burst past 500 µs on side B with bursts past 100 µs at most a quarter of side A's on europa and 1.25 and 0.65 of them on the Zen1 hosts at 6 GiB and 1350 MiB. Filed by [O195](#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds) (2026-12-10), measured and not taken, as what is left of it: the one lever its sweep found that could bound a shard's bursts of returns with memory still returned under pressure |
| **Impact** | **Measured in process** on europa (2026-12-18, `what_a_merge_holds` at 256 in flight, four shards, the fork at `996af4d`). At a node's 6 GiB, four rounds a side: bursts of returns past 100 µs a 30 s run fell from 235 [228, 240] at 100 ms to 2.5 [1, 6] at a 50 µs budget and 8 [3, 14] at 25 µs, none past 500 µs; the longest in any round from 1,574 µs to 245 and 433. Each burst left is one return the kernel took that long over, as long as 100 ms's longest single return. Inserts a second, their p99 and the resident set are unchanged within the ranges; faults fell by a third, as a range due is used again before the budget reaches it. At a node memory of 4 GiB, ten rounds a side: 347 [292, 400] bursts past 100 µs against 3 [0, 7]; partitions evicted for memory 2,632,089 [2,138,579, 3,396,479] against 2,785,157 [2,451,282, 3,263,576], 1.058 times, not told apart; no check past the floor on either side. Its cost: 1.55 times the returns a second and 1.33 times the TLB shootdowns sent under pressure. **Measured on the lab's cell** (2026-12-18, O194's cell alone, eight side-rounds a leg, one build, side B given the budget through the drop-in, every node traced by `ALLOCTRACE=1`). **Bursts:** those past 100 µs over a side-round's measured arms fell to 0.000 to 0.158 of 100 ms's at 6 GiB and 0.009 to 0.240 at 1350 MiB. At 100 ms a Zen1 shard returned in runs of up to 154 calls, 3.5 to 6.5 ms long; with the budget the longest was 0.25 to 0.74 ms, and every burst left past 500 µs but one was a single 64 KiB return the kernel was slow on. **Memory, on titan and hyperion:** resident at 6 GiB 1.114 and 1.117 times, disjoint (europa's 1.029); partitions evicted at 1350 MiB over both arms 1.121 and 1.245 times, disjoint (europa's 1.118, within its range); hyperion checked its floor where 100 ms's never did. **Why:** a Zen1 return costs 20 to 25 µs a call and about 1 µs a 64 KiB unit, and the fork learns one cost a unit from its own small pieces, about 11 µs, so it returns about 100 KiB a call and only 0.51 to 0.83 of 100 ms's MiB a second. **Clients:** inserts, their p99 and the get p99 stayed within the criteria. **Priced per call and per unit, in process** (the fork's `51a7662`, 2026-12-18, [the record](../../../shoal-spike-scan/results/o219/README.md#priced-per-call-and-per-unit-the-forks-51a7662-the-users-choice)): beside the old price in one session at 6 GiB, four rounds a side, the same bursts past 100 µs (0.110 and 0.105 of 100 ms's, none past 500 µs), with 0.74 of the old price's returns a second and TLB shootdowns sent, and 0.94 of its resident set (0.96 of 100 ms's, the ranges overlapping); at 4 GiB, 0.019 of 100 ms's bursts, evictions 0.984 of 100 ms's, returns 0.95. **Priced per call, on the lab's second cell** (2026-12-19, the same cell at `63329833`, [the record](../../../shoal-spike-scan/results/o219/README.md#on-the-labs-second-cell-2026-12-19-the-fork-priced-per-call-and-per-unit)): bursts past 100 µs 0.062 of 100 ms's on europa, but 0.30 to 0.39 on titan and hyperion in both legs, every burst left past 500 µs a single return. Resident at 6 GiB 1.137 and 1.132 times on hyperion and titan, disjoint (europa's 1.026); partitions evicted at 1350 MiB over both arms 1.149 and 1.227 times (europa's 1.048); hyperion again checked its floor where 100 ms's never did. A Zen1 return was 246 KiB at the mean, 2.4 times the first cell's and 0.55 of 100 ms's, and side B returned 0.56 to 0.69 of 100 ms's MiB a second. Of its single returns past 50 µs on the Zen1 hosts, 61% were one 64 KiB unit, 3.2 times side A's count. Clients again within the criteria. **The price read** (2026-12-19, side B alone with the second cell's node, every node traced by `o219-price.bt`, two side-rounds a leg): on titan and hyperion the call's part read 77 µs at the median of each thread's readings, 82 and 90% of them at or past 45 µs, and the unit's part 1 ns, its floor, on every host; 0.84 to 0.93 of whole budgets paid for no unit past the call, and a piece got 1.2 to 1.6 units where its run's rest could give 6.3 to 8.2. A 2 MiB return took 24 to 28 µs there and a 64 KiB one 43 to 44 µs (europa 12 and 23 µs). The probes' own time, about 20 µs a return, raised the price further while they read, so it overstates the untraced cell's trap, whose call part would sit near the budget. **A whole run a whole budget, on the lab's third cell** (2026-12-19, the fork's `5a8e0a6`): at 6 GiB side B's bursts past 100 µs over both arms were 0.116 of side A's on europa but 1.286 and 1.188 on hyperion and titan (0.092, 0.918 and 0.854 at 1350 MiB), almost all single returns, 5.6% of the Zen1 hosts' returns past 100 µs against 1.7% in the second cell; none past 500 µs was more than one return, and the longest burst fell from 1.0, 4.8 and 5.5 ms to 134, 454 and 492 µs. Resident 1.042, 1.044 and 1.059; partitions evicted at 1350 MiB 1.074, 1.187 and 1.177. Its Zen1 returns were 394 KiB at the mean, at 0.77 to 0.86 of side A's MiB a second and 0.69 to 0.74 of its faults: it keeps ranges it uses again before returning them. Clients within the criteria. **Returned before evicting, in process** (2026-12-19, the fork's `0d219d5`, a short check of two rounds a side at a 4 GiB node): one `b50` round returned what its shards owed at 2 of its 14 checks, 3.4 MB together, and the other none; it shows the return happens under load, and that little was owed at a check on europa. **Returned before evicting, on the lab's fourth cell** (2026-12-19, the fork's `0d219d5` at `0b79ade5`, the third cell again): at 1350 MiB side B's nodes returned what their shards owed at 74, 32 and 28 checks a side-round (europa, hyperion, titan), 1,021, 271 and 311 MiB, side A's at none; partitions evicted over both arms 1.043, 1.046 and 1.071 (titan disjoint), against the third cell's 1.074, 1.187 and 1.177, and hyperion's floor checks none at the median. Its bursts past 100 µs there were 0.302, 0.569 and 0.628 of side A's and past 500 µs 16.5, 15 and 12.5 against 40, 61 and 51, but its longest burst 1.8, 3.2 and 3.8 ms against side A's 1.5, 2.4 and 2.7, the whole payments being runs of returns (16 to 31 runs past 100 µs a side-round, against 0 to 3.5 in the third cell). At 6 GiB no node was past its memory: resident 1.049, 1.023 and 1.038, the third cell's code reading 1.042, 1.044 and 1.059, and bursts past 100 µs 0.143, 1.364 and 1.390, none past 500 µs, the longest 137, 344.5 and 329 µs. Clients within the criteria. **Paid in steps, in process** (2026-12-19, the fork's `178cf74` at `dbdf32d3`, two rounds a side at a 4 GiB node and one at a 1% share): at the default 25% no check met anything owed; at 1% six checks began payments of 689 pieces, 250 MiB, none past 500 µs, the longest 271 µs. **Paid in steps, on the lab's fifth cell** (2026-12-19, the fourth cell again at `dbdf32d3`): at 1350 MiB side B's nodes began payments at 82, 22 and 54 checks a side-round, in 2,595, 1,299 and 1,754 pieces of 976, 255 and 386 MiB, and put 78, 22 and 48 evictions off; no burst passed 500 µs but one round's one on hyperion, against side A's 45, 58.5 and 56.5, and the longest was a single return of 144.5, 406 and 416 µs against side A's 1,780.5, 2,350 and 3,123.5 (the fourth cell's 1.8 to 3.8 ms). Bursts past 100 µs 0.094, 0.565 and 0.602 of side A's. Partitions evicted over both arms 1.025, 1.064 and 1.098 (titan disjoint), side B's own within the fourth cell's ranges; titan's floor checks 368 against side A's 0.5, a titan round reaching its floor whichever side it is. At 6 GiB, as the fourth cell: resident loaded 1.021, 1.055 and 1.053, bursts past 100 µs 0.104, 1.143 and 1.208, none past 500 µs. Clients within the criteria. As filed: O195's 231 bursts past 100 µs a run, the longest 1.0 to 2.5 ms, each landing in whatever allocation or free next touches a segment whose purge is due |
| **Difficulty** | **As built** (2026-12-18, the fork's ~~`996af4d`~~ `51a7662`): a thread's budget is its time, `MIMALLOC_PURGE_BUDGET` µs, renewed at `MIMALLOC_PURGE_BUDGET_SHARE` percent of the thread's time (25 unless set). A thread's own due segment is returned in pieces of at most 2 MiB, none crossing a huge page's boundary, each sized ~~to what is left of the budget at what a 64 KiB unit's return has cost the thread~~ by the thread's price of a return: a call's part and a 64 KiB unit's part, learned apart by a fit over about its last 32 returns (seeded at 15 µs and 1 µs, a return taken at most at twice its price), a piece being what is left of the budget past one call at a unit's part each, so a purge ends near its budget rather than a whole piece past it. A thread returns in episodes: one starts only once its budget has renewed whole and spends it in one go, so a spent budget never trickles a unit back each time a little of it returns (the quick pass's finding). What is left stays due on its segment, which goes on the thread's list of purges owed, paid by the thread's later page frees and allocations as the budget renews (or by `mi_thread_purge_owed`). A segment leaves the list when freed or abandoned, or when a range of it used again puts its purge off. An arena's purge pass is left as mimalloc makes it, its time spent from the budget. Since the fork's `0d219d5`, `mi_thread_purge_owed_whole` pays everything a thread owes at once, each owed segment's due ranges as mimalloc's own purge returns them, outside the budget, and says the bytes; each shard calls it as the first step of a check that finds the node past its memory (`memory::return_owed` in `Shard::over_memory`, shoal-core now depending on `libmimalloc-sys`'s `extended` bindings, one load of a thread local where nothing is owed). Tested by the fork's `tests/purge_budget.rs`, also under mimalloc's own checks. As filed: moderate, and a fork to keep. mimalloc v2 returns a segment's expired ranges all at once (`mi_segment_try_purge`), and a poll that touches several due segments returns from each, so a cap on one segment's purge would not bound a poll: the budget is a thread's, spent across its purges and renewed with time, and what is due beyond it stays due for a later free or allocation (the purge mask kept, its expiry left passed). It is `libmimalloc-sys`'s C, cloned beside the repo and entered through `[patch.crates-io]` as glommio's, openraft's and base2histogram's forks are, with an option of mimalloc's to set the budget. A purge the node schedules between its polls, the other half of O195's first lever, needs a call v2 lacks (`mi_collect` walks the whole heap), which the fork could add. ~~Since the fork's `0d219d5` a node past its memory returns whole what its shard owes at the check.~~ Since the fork's `178cf74` (2026-12-19) it pays it a piece a poll: `mi_thread_purge_owed_piece()` returns the first due run on the thread's oldest owed segment up to the next huge page's boundary, one return outside the budget; the check that finds the node past its memory pays the first itself (`memory::return_owed_piece`) and a task in the shard's medium queue the rest (`memory::pay_owed`), sleeping after each piece for the rest of the budget's share of its time (three times it at 25%, never under 10 µs), so a payment spends no more of its thread than the budget would. The check that begins a payment puts its eviction off to the next, never two running, counted as `owed_pieces` and `owed_deferrals` |
| **Depends on** | Nothing |
| **Blocks** | ~~Nothing.~~ ~~[O214](#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)'s criterion, kept open on it with the user (2026-12-18) and measured again once it lands.~~ Nothing since it landed: [O214](#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)'s criterion, kept open on it with the user (2026-12-18), was met with it on 2026-12-19. It would lower every shard's poll that a due purge lands in, O214's last settle polls among them: a merge's cursors and a retired run let go held 1.2 to 1.6 ms of system time with few faults, and none was left with the purge off (2026-12-18) |
| **Tradeoff** | Memory returned more slowly while a thread's budget is spent, which a node past its memory judges as held: the budget has to return as fast as eviction frees, or the node evicts again before its last eviction shows (Resolved #149, O195's purge off). In process at 4 GiB it did not show past the noise of ten rounds (1.058 times the evictions, ranges overlapping), and a share of 50% read 0.999 times over six. **On the lab's Zen1 hosts it did**: 11 to 12% more resident at 6 GiB and 12 to 25% more evictions under pressure, as the fork's pieces there were sized by a cost a unit that was the call's, and as much again with the price per call (13 to 14% and 15 to 23%), its pieces still about half of 100 ms's returns, and with a whole run a whole budget 4 to 6% and 7 to 19%, its pieces 0.9 of 100 ms's but ranges used again before their return kept; on a Zen1 host single returns past 100 µs, 5.6% of a whole run's returns; since `0d219d5` a node past its memory holds a poll for whatever its shard owed, at those checks alone, which on the lab's fourth cell made side B's longest bursts under pressure 1.19 to 1.40 times side A's (1.8 to 3.8 ms) while evictions there came within 5% on europa and hyperion but not titan (7.1%); since `178cf74` an eviction a check would have made waits a check, 250 ms, when that check begins a payment; more returns, each smaller, and so more TLB shootdowns; and a fork of `libmimalloc-sys` to carry onto each release of mimalloc |
| **Benchmark** | [`o219/inproc.sh`](../../../shoal-spike-scan/results/o219/inproc.sh) (O195's in-process harness with the budget's sides `b<N>` and `b<N>s<P>`) and [its report](../../../shoal-spike-scan/results/o219/inproc-report.md), the data in `../shoal-benchmarks`. As planned: O195's in-process harness, the fork's budget against 100 ms, unpressed and at `MERGE_HOLD_NODE_MEMORY` under the run's peak, with `o195-bursts.bt`; then the reference cell on the lab at 6 GiB and 1350 MiB as O194's, `ALLOCTRACE=1` beside it, as run: `m23-lab.sh` with `AB_B_ENV="MIMALLOC_PURGE_BUDGET=50"`, and [`lab-alloc-report.py`](../../../shoal-spike-scan/results/o219/lab-alloc-report.py) over each host's trace ([the 6 GiB returns](../../../shoal-spike-scan/results/o219/lab-alloc-report.md), [under pressure](../../../shoal-spike-scan/results/o219/lab-pressed-alloc-report.md)). The price per call, in process: [6 GiB](../../../shoal-spike-scan/results/o219/inproc-priced-report.md), [4 GiB](../../../shoal-spike-scan/results/o219/inproc-priced-pressed-report.md) and [the two prices in one session](../../../shoal-spike-scan/results/o219/inproc-prices-report.md), the old price run by `inproc.sh`'s `ALT_BIN`. The price per call on the lab's second cell: [6 GiB](../../../shoal-spike-scan/results/o219/lab2-report.md), [its returns](../../../shoal-spike-scan/results/o219/lab2-alloc-report.md), [1350 MiB](../../../shoal-spike-scan/results/o219/lab2-pressed-report.md), [beyond the rows](../../../shoal-spike-scan/results/o219/lab2-pressed-overhead-report.md) and [its returns](../../../shoal-spike-scan/results/o219/lab2-pressed-alloc-report.md). The price read: [`o219-price.bt`](../../../shoal-spike-scan/results/o219-price.bt) by `m23-lab.sh`'s `PRICETRACE=1`, and [its 6 GiB](../../../shoal-spike-scan/results/o219/price-report.md) and [1350 MiB](../../../shoal-spike-scan/results/o219/price-pressed-report.md) reports. The third cell: [6 GiB](../../../shoal-spike-scan/results/o219/lab3-report.md) and [1350 MiB](../../../shoal-spike-scan/results/o219/lab3-pressed-report.md), [beyond the rows](../../../shoal-spike-scan/results/o219/lab3-pressed-overhead-report.md) and [its returns](../../../shoal-spike-scan/results/o219/lab3-alloc-report.md). The fourth cell: [6 GiB](../../../shoal-spike-scan/results/o219/lab4-report.md) and [1350 MiB](../../../shoal-spike-scan/results/o219/lab4-pressed-report.md), [beyond the rows](../../../shoal-spike-scan/results/o219/lab4-pressed-overhead-report.md), [its returns](../../../shoal-spike-scan/results/o219/lab4-alloc-report.md) and [under pressure](../../../shoal-spike-scan/results/o219/lab4-pressed-alloc-report.md), and [what was returned first](../../../shoal-spike-scan/results/o219/lab4-pressed-owed-report.md) by `lab-owed-report.py`. The fifth cell: [6 GiB](../../../shoal-spike-scan/results/o219/lab5-report.md) and [1350 MiB](../../../shoal-spike-scan/results/o219/lab5-pressed-report.md), [beyond the rows](../../../shoal-spike-scan/results/o219/lab5-pressed-overhead-report.md), [its returns](../../../shoal-spike-scan/results/o219/lab5-alloc-report.md) and [under pressure](../../../shoal-spike-scan/results/o219/lab5-pressed-alloc-report.md), and [what was paid in steps](../../../shoal-spike-scan/results/o219/lab5-pressed-owed-report.md) |

### O220. A page shed past a shard's place queue waits out its client's shed wait

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled~~ **Applied** (2026-12-19), as planned with the user: the queue bound by how fast it drains, measured in process on europa only, as O198 was. Found by [O198](#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)'s measurement (2026-12-10), the criterion of its own it missed |
| **Impact** | **Measured before and after in process** (2026-12-19, [the record](../../../shoal-spike-scan/results/o220/README.md)) on europa, one shard of two places, four rounds a side ABBA: at sixteen fresh ordered scans at once no page is shed, where the door shed 8,887 an arm, and the page p99 is 9.0 times two's p50 [8.5, 9.3] against 46.0 [45.6, 47.3], 638 µs against 3.26 ms; whole rows 12.0 against 20.4, and at 32 at once 19.4 against 50.7. The rate past the places rose too, 1.46 times two's resident covering pages against 1.37, ranges apart. Whole rows at 32 still shed about 19,000 an arm against 33,700, their queue draining about seventeen pages in the least shed wait, at 29.1 times; archived whole rows, which a device's share binds, keep O198's eight and moved nothing. At 1 and 2 at once nothing moved. As filed: **Measured in process** on europa, one shard of two places, sixteen fresh ordered scans of one principal at once, four rounds: since O198 they read 1.34 times the resident covering pages a second of two at once, but the six past the two places and the eight queued are shed at the queue's door and ask again after the client's shed wait, which doubles from 2 to 250 ms. About 8,900 door sheds a 10 s arm. The page p99 was 3.26 ms against a 360 µs p50, 44 times the p50 at two at once where O198 asked at most 16 times; 19 times for whole rows (4.74 ms). Where a device's share binds, as for archived whole rows, every page waits on the device alike and the p99 was 7.8 times |
| **Difficulty** | **S, as built below**: a longer queue, bounded by how fast it drains rather than by a count, so a page past it is shed only where its client's least wait is the shorter. As filed: ~~S to M, one of: a longer queue, bound by more than four a place (`QUEUED_PER_PLACE`), since a queued page holds no draw; or the client's wait after a shed that names a full queue kept at its least, since the queue frees a place every page's time; or the door answering with how long the queue takes to drain, for the client to wait that long~~. Neither of the others could reach a short page's tail: tokio's timer waits in whole milliseconds, 27 pages' time at 74 µs, and the door saying how long would have needed a wire and met the same timer |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A longer queue holds more pages a shard, each with no draw but its connection's place, and lengthens the wait of the page queued last; a shorter client wait asks more often while the queue is full. As built, the page queued last waits no longer than a client's least shed wait, by the drain measured, and a shard holds at most 32 pages a place, 64 at the default two. A burst that finds a queue measured fast before a slow spell queues at the old figure until its first placements move the mean |
| **Benchmark** | `what_scans_past_a_shards_places_read` (`shoal/tests/ordered_pages.rs`, ignored) at 16 and past, by `shoal-spike-scan/results/o198/inproc.sh`: the page p99 against two at once's p50, and the door's sheds. As run: 1 to 32 at once, the queue's figures beside each arm, by `shoal-spike-scan/results/o220/inproc.sh` and `report.py` |

**As built** (2026-12-19). A shard's place queue holds as many pages as it drains in a client's least shed wait,
`SCAN_SHED_WAIT_LEAST` (2 ms, in `shoal-proto`, which the client's `SHED_WAIT_MIN` now is), never under four a place
(`QUEUED_PER_PLACE`), all it holds before it has measured anything, nor over 32 a place (`QUEUED_MOST_PER_PLACE`)
(`Walks::queue_bound`, `QueueDrain::bound_for`, `shard/walk.rs`). How fast it drains is the mean time between pages
placed from it while it held more (`QueueDrain::placed`), each interval moving the mean an eighth; a placement that
emptied the queue starts no interval, so its idle time is never counted. `place_next` reads the clock once for each
page it places, for that page's wait and for the drain, so a page that never queues does no new work. At two places,
a queue of 74 µs pages places one every 37 µs and holds 54; one of pages of 500 µs or more keeps eight. A page past
the bound is judged at the door as before (`FairShare::door`), and `wait_for_copies` sheds a cluster's page before
its wait by the same bound. `ScanPageFigures` gains `queue_peak`, the most pages one shard's queue held at once, the
largest of a node's shards. The queue is made with room for its largest bound, so it never asks the allocator on the
loop. A test sets the drain with `faults::set_queue_drain`, since a test whose pages are held cannot time one.

### O221. A failing member's append reads its batch of entries at every retry

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled~~ **Applied** (2026-12-20), as planned with the user: in the openraft fork, `GroupPeer::backoff`'s pace kept. Found by [Resolved #464](resolved/cut-member-holds-forced-purge.md) (2026-12-10), which kept a heartbeat's pace of retries to the moments a forced purge waits on them because of it |
| **Impact** | **Measured before and after** (2026-12-20) by `a_cut_member_is_sent_no_entries_until_it_answers` on europa, the fixture in the repository's `target/` on btrfs, three runs a side: with node two's data lanes cut under about 50 writes a second through node zero, nodes zero and one sent it 822 to 837 appends in the row's 10 s window, every one failing. 35 of them carried entries in each run before, 1,498 to 1,551 entries each read from the log, and none after. As filed: **Argued, not measured.** openraft's replication task builds each append before it sleeps its backoff: it reads the batch of entries after the member's matching point, up to `append_batch_bytes` (8 MiB) or 300 entries, from the log cache or the segment, then sleeps, then sends, and the send to a cut member fails (`StreamState::next_request`, `../openraft/src/replication/stream_state.rs`). So a member that is down is read a batch for at every retry: about once a second a group at openraft's pace, and ten times a second while a forced purge of its group is in flight. It lasts until the leader purges past the member and feeds it a snapshot instead, which past a forced purge is at once and otherwise takes `retained_entries` (100,000) more of the group's writes. A batch of entries written before the member went down is likely out of the 16 MiB log cache and read from the segment |
| **Difficulty** | **M, as built**: in the openraft fork (`0cd023b`), `StreamState::next_request` sleeps the backoff first and, while it holds, sends the member's matching point alone, an append with no entries; an answer clears the backoff, and the next append reads and carries the batch. As filed: ~~M, in the openraft fork: sleep the backoff before reading the batch, so a retry reads only when it is about to send; or send a request that carries no entries first after a failure, and read the batch only once the member answers~~. Sleeping first alone was rejected: it still reads a batch at every retry, only later |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | Sleeping before the read lengthens nothing a reachable member waits for, since a member that answers clears the backoff; a probe first adds a round trip to every retry that reaches the member. As built the round trip comes once, at the first retry a member answers after failing: shoal's networks send one append at a time (`stream_append_sequential`), so the answer clears the backoff before the batch is built. A network that pipelined would sleep again and send another empty append before the answer arrived |
| **Benchmark** | As filed: the WAL reads of a node with one member's lanes cut under writes, counted over a minute, before and after. As run: the appends carrying entries, and their entries, sent to the cut member over the row's 10 s window, read from the `GROUPS` answers' per-shard `appends` |

**As built** (2026-12-20). The fork's `StreamState::next_request` (`../openraft/src/replication/stream_state.rs`, `0cd023b`)
sleeps the backoff before it reads anything, and `backoff_if_enabled` says whether one held. While one holds, the request
covers the member's matching point alone, `(prev, prev]`, so `read_log_entries` takes its heartbeat branch. The engine
takes the answer as it takes an empty append's in `LogsSince` mode: `Inflight::ack` at the range's own start changes
nothing. A failed empty append ends the session as a failed batch did, its range still in flight until the failure is
reported, so [Resolved #464](resolved/cut-member-holds-forced-purge.md)'s timing is unchanged. `GroupPeer::backoff` keeps
openraft's pace outside a forced purge: with the read gone, heartbeat-paced retries would cost only the failures each
reports to its group's engine, ten times as often, which item 464 measured no lower peak for. A shard's replication
report, when it is asked for (the fixture's `GROUPS`), carries what its appends to each member came to (`appends`: sent,
carrying entries, their entries, failed), summed over its groups; a tick's report carries none. Tested by the fork's
`a_retry_backing_off_reads_no_entries_until_answered` and the fixture's `a_cut_member_is_sent_no_entries_until_it_answers`,
each of which failed against the old order.

### O222. One step of each hand-off holds a Zen1 shard's loop past a quarter of a millisecond

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled~~ **applied** (2026-12-21): each table's frame list is taken from room its shard's thread keeps between hand-offs (`FrameList::with_room`, `shoal-core/src/server/wal/kept.rs`), and given back emptied when its compactor, on the same thread, lets it go. Attributed first on the lab, then measured before and after ([the record](../../../shoal-spike-scan/results/o222/report.md)). Found by [O200](#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step)'s measurement on the lab (2026-12-12, [its record](../../../shoal-spike-scan/results/o200/report.md)) |
| **Impact** | ~~**Measured, not attributed.**~~ Since O200 a sealed segment's hand-off holds a Zen1 shard's loop in steps of about 50 µs at the mean (1,024 index entries a step), but about one step of each hand-off takes far longer: in the cell's `rw50`, 33 steps past 128 µs over the Zen1 hosts' 40 hand-offs, 7 of them past 256 µs and none past 512. At 4,096 entries a step the same came about once a hand-off too (30 steps past 256 µs over 40, the steps 175 µs at the mean), so it is a cost a hand-off pays once and a smaller step does not take it away. europa's steps never passed 128 µs. A hand-off comes about once in 24 s a node, so it is the tail of a read that lands behind it alone. **Attributed** (2026-12-21, two side-rounds traced by `o222-faults.bt`): every hand-off step past 256 µs on titan and hyperion held one 2 MiB page's fault, 29 of 29, 28 of them where the step's pushes first reached a 2 MiB region of the table's fresh list. Of a fault's 186 to 363 µs, 170 to 331 was the page's allocation, zeroed by the kernel's `init_on_alloc`, and no fault compacted or reclaimed. **Measured, before and after** (eight side-rounds): in the cell's measured windows `step:handoff`'s top bucket is 128 µs on titan and hyperion where it was 512, none of 640 steps a host past 128 µs where 7 and 8 passed 256. One step a host faulted where 200 and 148 had, and the mean step fell about a fifth (45.3 to 35.1 µs on titan, 45.4 to 36.0 on hyperion, 28.8 to 23.1 on europa). The cell's reads and inserts do not move |
| **Difficulty** | ~~Unknown until attributed.~~ **S, as built.** ~~**The likeliest cause** is~~ **The cause was** the hand-off's frame list: each table's list ~~is~~ was sized fresh for each hand-off to the most frames its groups' entries could hold, about 1 MiB a segment (33,500 frames of 32 bytes), on arenas mimalloc madvises for huge pages ([O157](#o157-a-nodes-heap-on-transparent-huge-pages)). The last hand-off's list was freed by its compactor seconds before, and freed memory is purged after 100 ms, so the frames a step ~~pushes may fault~~ pushed faulted in a whole 2 MiB page, zeroed ~~(and under `defrag` at `madvise` perhaps compacted)~~ inside that step, as a merge's fresh memory was in [O218](#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds). ~~Attribute it first: count a step's minor faults and `thp_fault_alloc` beside its hold (a `loop-profile` kind, or `perf trace -F` on a shard's cpu). If it is the fault, the levers are a list the shard keeps between hand-offs, given back by the compactor emptied as [F136](../features/capture-allocates-nothing.md)'s pools are, so its memory stays faulted in; the list's memory madvised `MADV_NOHUGEPAGE`, so a step faults 4 KiB pages as it fills them; or O218's host and allocator levers~~ The attribution counts each step of the loop's second inbox by what it did (`handoff:finish`, `handoff:faulted`, `handoff:clean`), its faults and the 2 MiB regions of a list its pushes reached first, and logs a step past 128 µs whole (`O222STEP`) for a kernel trace of its thread to be joined to. Of the levers, the user chose the list the shard keeps (2026-12-21), as [O202](#o202-an-encode-steps-copies-from-room-its-shard-keeps)'s step copies are kept, over the list's memory madvised `MADV_NOHUGEPAGE` or O218's host and allocator levers. Each thread keeps at most four emptied lists and 4 MiB; a fresh list gets an eighth to spare for the next hand-off's bound. A compaction job holds its list shared (`HandedFrames`), since the compactor runs each job on a clone and keeps the original for a retry, a clone that had copied the whole list each run |
| **Depends on** | Nothing. ~~O218's attribution would settle whether a huge page's fault is the cost~~ O218's attribution (2026-12-19) settles when a huge page's fault costs: only on a host with no free 2 MiB block, where it compacts inside the fault, tens of milliseconds on europa; on a host with free blocks a fault takes one and zeroes it. ~~So a step of a hand-off is held by the fault only on a host whose cache has taken its free huge pages, which titan's and hyperion's had on the evening of 2026-12-19: about 10.3 of each one's 14.1 GiB in cache, and one free 2 MiB block or none in its Normal zone~~ The hand-off's fault was the second kind: the hosts began each round with hundreds of free 2 MiB blocks, and the zeroing alone held the step |
| **Blocks** | Nothing. O200's target, no hand-off hold past a quarter of a millisecond, ~~is met on europa and not on the Zen1 hosts because of it~~ is met on the Zen1 hosts too since O222 |
| **Tradeoff** | A list the shard keeps is about ~~1 MiB~~ 1.25 MiB of each shard's resident set held while no hand-off runs ([Resolved #149](resolved/node-memory-budget.md)), at most 4 MiB~~, and a channel back from each compactor~~. No channel was needed: a compactor runs on its shard's executor and lets the list go on its thread. A node's resident set at rest was about 1% larger on B, its ranges overlapping. ~~A list off huge pages costs more TLB misses for the few hundred milliseconds it lives~~ (not built). **Not taken:** a list made and touched as a shard starts. A shard's first hand-off after its start still faults its lists in, since its room is empty, 237 to 506 µs a step on the Zen1 hosts; that is once a start, before the cell's measured windows, and touching the lists at the start would hold their memory from then on, whether or not the shard hosts a group |
| **Benchmark** | O200's: the cell alone side against side (`CELL_ONLY`), `loop-profile` builds, `step:handoff`'s steps past 128 and 256 µs over the segments handed ~~(`o200-report.py`'s `B's steps`)~~ on titan and hyperion, by `o222/report.py`, with `FAULTTRACE=1` to join each slow step to its thread's huge-page faults, compactions and reclaims |

### O223. A client page's cut and its look, and a chunk's rows and its serialize, share one poll

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled.~~ **Applied** (2026-12-22) as a step between a client page's cut and its look (`Steps::between`), [the record](../../../shoal-spike-scan/results/o223/README.md); its criteria are unmet by a chunk alone, carried by [O244](#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run). Found by [item 471](known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)'s attribution (2026-12-12), and taken up apart from it with the user. ~~Its effect waits on [O224](#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)~~ Since [O224](#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short) (2026-12-22) a step it offers ends a poll, and it carries O224's first criterion |
| **Impact** | **Measured.** Beside back-to-back client scan pages of one archived 64 MiB partition in records of 1 MiB (`page_holds`, europa, the shard on a core of its own), 432 to 480 merge polls a run in 516 pages passed 100 µs, each the page's cut (`fit`: its fit and split, finding where a page of 1,000 rows ends inside a record, `walk_edge`, 59 to 60 µs at the mean) and the look at the piece it hands out (45 to 47 µs), with no step between them (`PendingWalk::finish`, `shoal-core/src/server/tables/walk.rs`). 10 to 61 task polls a run passed it too, each a chunk's draw, serialize and place (76 to 83 µs, `write_chunk` in `walk/rows.rs`) after the rows gathered for it (14 to 17 µs). Each part is under 100 µs and the poll past it. All but two of the merge's had a get in flight across their end, which waited for nearly all of the poll. **With O224's budget at 40 µs** (2026-12-22, six runs, [the record](../../../shoal-spike-scan/results/o224/README.md)) 194 to 679 merge polls a run still passed 100 µs, every one held most by `fit` with the look behind it (fit 64 µs, look 45 at the mean), and 168 to 579 of them had a get in flight across their end; a task's long polls fell to none or one a run, a chunk's serialize alone at 102 to 105 µs, which a step before it would not shorten. **With the step** (2026-12-22, eight runs alternating a build before it and one with it, both at 40 µs): a client page's merge polls past 100 µs fell from 302 [211, 569] a run to none in any run, the longest from 147 to 83 µs, and its long polls with a get across their end from 223 [182, 485] to 1.5 [1, 2], every one left a task's poll held by its chunk alone, 97 to 129 µs of it ([O244](#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run)) |
| **Difficulty** | Low, as built. ~~A step offered (`Steps::offer`) after a page's fit and split, before the look, and one at a chunk's draw, before its serialize.~~ A step between parts (`Steps::between`, `steps.rs`), which reads the clock every time where an offer reads it once in sixteen, taken in `split_archived` (`tables/walk.rs`) once a window is read and before its records are folded. A step yields only when a preemption is due, so alone it changes nothing: the preempt timer is 100 µs from the last io poll, and the cut and the look together run past it before a step finds it due. With O224 ending a poll by its own clock, it ~~would end~~ ends a poll there. **No step before a chunk**, decided with the user: the row loop's step that crosses 64 KiB falls on the row that fills a chunk, `RowsBody::place`'s `take(made)` setting both counts back together, so the clock is read just before every chunk already, and the task's long polls left are a chunk alone ([O244](#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run)) |
| **Depends on** | [O224](#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short), for any effect: applied |
| **Blocks** | Item 471, ~~with O224 and O225~~ whose client path's long polls are its items since O224, and O224's first criterion, which it carries. Since O223 a client page's merge holds no poll past 100 µs on europa, and what is left of both criteria, a chunk alone, is [O244](#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run)'s |
| **Tradeoff** | ~~Two checks of the latency ring a page, each a load and a comparison~~ A read of the clock a page cut inside a partition; a poll O224 ends at it costs an io poll. **Measured**: the pages beside the gets (752 a side) and a page's cost on its shard's cpu did not move, and every get's p99 beside client pages rose from 87.5 [83, 93] to 94.5 [94, 98] µs, the ranges apart, inside W7's read clause (alone + 0.1 ms), its max not moving. Why two polls of 64 and 45 µs where there was one of 109 raise it is not established: a get reaped at the io poll between them waits for the look's whole poll first ([O242](#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll)), and more gets meet a poll of 40 to 100 µs |
| **Benchmark** | `page_holds`, its long polls recorded by their parts (`PAGE_HOLD_PATHS=client`): no merge poll held most by `fit` and none held most by `chunk` past 100 µs, beside the gets in flight across their end |

### O224. A scan's poll ends only at its queue's preempt timer, which a get's arrival cannot cut short

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled.~~ **Applied** (2026-12-22) as `scans.poll_budget`, 40 µs by default ([the record](../../../shoal-spike-scan/results/o224/README.md)). Found by [item 471](known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)'s attribution (2026-12-12), and taken up apart from it with the user |
| **Impact** | **Measured.** A get's socket readiness is a `PollAdd` on glommio's main ring (`glommio/src/net/stream.rs`, `sys/uring.rs`'s `ring_for_source`), never its latency ring, and `yield_if_needed` yields only at a latency-ring event: in practice the preempt timer, armed at each io poll at the shortest goal of the queues then active, 100 µs while the scan queue is. So a scan's poll ends at its first step after the timer, whatever waits. Beside back-to-back pages of a 64 MiB partition, 92% of a walk page's long merge polls and 99.5% of a client page's merge and task polls had a get in flight across their end, which had waited for 104 to 120 µs of the poll at the median. Those gets took 150 to 159 µs at the median beside client pages and 258 to 271 µs beside walk pages, against 25 µs for every other get: 0.1 to 0.2% of the gets, so the p99 stayed within W7's read clause. Beside a walk page each such get was in flight across the ends of about two long polls, ~~which is not attributed~~ since a queue woken while another runs waits for that queue's next poll ([O242](#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll)). **With the budget** (`page_holds` on europa, four runs alternating, and a sweep of 0 to 80 µs): a walk page's merge polls past 100 µs fell from 1,302 a run to none, its longest from 157 to 90 µs, and its long polls with a get across their end from 1,258 to none. Each had been two records' looks of about 58 µs, not one as item 471 read it. A client page's merge polls past 100 µs fell from 729 to 226 [194, 679] and its task polls from 42 to 1, its long polls with a get from 705 to 173 [168, 579], the gets across their end from 254 to 192 µs at p99; what is left is a page's cut and look in one poll ([O223](#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll)). **On the lab** (twelve rounds, the timer alone, 40 and 20 µs): every member's long scan polls fell, a Zen1 member's task polls past 100 µs scanning Big alone from 5,740 to 770 a 10,000 and its merge polls from 1,134 to 430, every range apart, and nothing a scan's rate, the cell or a partition's cpu shows moved |
| **Difficulty** | Moderate, as built. In the glommio fork (`../glommio`, `ff55577` on its branch, never pushed), a preempt request that `need_preempt` honours until the next io poll (`preempt_asked`, cleared in `run` after `poll_io`), and `glommio::yield_if_past(budget)`, which asks for one once `last_poll` is the budget past. A scan step (`Steps::scan(budget)` in `steps.rs`) yields by it at every 64 KiB and every sixteenth offer, the rest by `yield_if_needed`; a driver's steps (`Steps::yielding`) keep the timer alone. `scans.poll_budget` (`ScanResources::poll_budget`) sets it, 40 µs unless set, `null` for the timer alone, zero refused |
| **Depends on** | Nothing |
| **Blocks** | Item 471, with O223 and O225; O223's effect |
| **Tradeoff** | **Measured.** In process, more gets meet a scan's poll: every get's p99 beside the pages rose, beside walk pages from 49 to 53 µs and beside client pages from 70 to 96 [87, 98] µs, where 20, 60 and 80 µs left it at 69 to 74; both inside W7's read clause (`alone + 0.1 ms`), why at 40 µs and not at 20 not established. On the lab a scan's polls end more often, a Zen1 member's task polls 2.5 times as many, at no cost its rate shows: Big's whole scan beside the cell 26.55 s on both sides, Big alone 151,700 against 150,600 partitions a second, the cell's read p99 beside it 2.877 against 3.04 ms, every range overlapping. A small-row scan's long merge polls rose about a tenth while its long task polls fell by nine tenths ([O243](#o243-a-small-row-scans-long-merge-polls-rise-about-a-tenth-under-o224s-budget)). A budget of 20 µs measured as 40 did in both places, so 40 µs, the rule's tie, stays. Rejected beside it: the scan queue's goal lowered under 100 µs, which shortens every queue's poll while a scan runs (O192 measured 5.6% of a saturated shard's inserts lost at a 100 µs goal against 500 µs); and socket reads moved to the latency ring, where glommio warns against volume and every readiness would end every queue's poll |
| **Benchmark** | `page_holds` with `PAGE_HOLD_POLL_BUDGETS` (µs, 0 for the timer alone), both paths: the merge and task polls past 100 µs with a get in flight across their end, and the gets across a long poll's end against every other; `m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1` and `AB_A_SCANS="poll_budget: null"` for the scan's own rate beside the cell, and `results/o224/lab-polls.py` for each member's long polls |

### O225. A 1 MiB record's look holds its shard about 120 µs in one step

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled, **a decision first**, and **not needed on europa** since [O224](#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short) (2026-12-22): a Zen1 look is measured first.~~ ~~**Measured on Zen1 and decided** (2026-12-22, [the record](../../../shoal-spike-scan/results/o225/README.md)): a look on titan is about 221 µs, nine tenths of it validation, and the user chose to skip the validation of a record its reader verified by checksum on the scan path; being built.~~ **Applied** (2026-12-22, `4f3ef30f`, [the record](../../../shoal-spike-scan/results/o225/README.md#the-fix-before-and-after)): a look on titan was about 221 µs, nine tenths of it validation, and the user chose to skip the validation of a record its read verified by checksum on the walk's path. On titan's walk at 1 MiB and 40 µs no merge poll passes 100 µs in four runs (2,436 a run before), and a get beside the pages waits 163 µs at p99 against 491. Found by [item 471](known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)'s attribution (2026-12-12), and taken up apart from it with the user |
| **Impact** | ~~**Measured.** Every long merge poll of a walk page is one record's look:~~ **Misread, and corrected by O224's runs** (2026-12-22, [the record](../../../shoal-spike-scan/results/o224/README.md)): every long merge poll of a walk page at the scan queue's timer alone was two records' looks, not one. A look is `fold_piece` (`shoal-core/src/server/tables/walk.rs`) validates a whole archived record and counts its live rows in one call, and the page's step comes only after it. A record of 1 MiB, the default bound ([F133](../features/bounded-records.md)), takes ~~116 to 122 µs at the mean on europa, about 100 of it the validation (a task's count of a 1,000-row piece's live rows is 6 to 8 µs)~~ about 58 µs on europa, so the 100 µs timer fired inside each poll's second look: ~~503 to 504 polls past 100 µs in 12 pages~~ 42 polls past 100 µs a page of a 64 MiB partition of 85 records, half its records (503 to 504 in item 471's 12 pages, 1,300 to 1,302 in O224's 31), 117 µs at the mean, 92 to 97% of them with a get in flight across their end. With O224's budget at 20 or 40 µs a poll ends after its first look: at 40 µs none passed 100 µs on europa in six runs, and at 20 one did in two, at 102 µs. The longest merge poll, a look's own length since a poll holds one at least, was 82 to 102 µs. ~~A Zen1 core's look is longer, and not measured~~ **On a Zen1 host** (titan in process, four runs at `fc1fb7fc`, the shard on a core of its own): a 1 MiB look takes about 221 µs, 201 of it validation and about 20 its count, 3.8 times europa's, so at either budget every record a page reads is a merge poll of its own past 100 µs, 2,436 a run, 2,352 of them with a get in flight across their end, and every get beside the pages took 488 µs at p99 against 126 alone. Since `fc1fb7fc` a look's validation is a part of its own in a long poll's parts (`validate`); on europa it was 111 of 124 µs of a poll of two looks. **Applied, before and after in process** (`fc1fb7fc` against `4f3ef30f`, four rounds a side alternated): on titan at 1 MiB and 40 µs the walk's merge polls past 100 µs went from 2,436 a run to 0, the longest from 315 µs to 90, and a get beside the pages from 491 µs at p99 to 163 (126 alone). A page cost its shard 4.1% less cpu at 40 µs and 6.7% less at the timer alone. On the client path the merge polls a look held past 100 µs went from 376 a run to 0, leaving a page's cut alone, 1 to 4 a run ([O245](#o245-a-zen1-client-pages-cut-alone-holds-its-merge-past-100-µs-a-few-times-a-run)). On europa no figure got worse at 40 µs, and a walk page's cpu did not move. At the timer alone a poll of several looks' counts still passes 100 µs on either host, and europa's client task polls held by a chunk rose from 20 a run to 82 (O244) |
| **Difficulty** | **A choice, each with a cost**, ~~to be made~~ made with the user once titan measured it (2026-12-22): **not validating a record its reader verified by checksum, on the scan path**, built so: the archive map's shared reads make a format 2 record `RecordBytes::verified`, and its first look keeps it as its type with no validation (`Kept::verified`), with no switch to turn validation back on. Gets, cuts, format 1 records and bytes a fold or an encode step made validate as before. Building it found that an archive pass wrote a format 1 record under a fresh checksum unvalidated, which a walk would then trust; a pass now holds such a record to its type first (`decodes_as`) and keeps one that is not where it lies. A smaller default bound (256 KiB, a look of about ~~30~~ 57 µs on titan, where one look-held poll still passed 100 µs in three runs of four and a page cost its shard 17% more cpu) quadruples a partition's records, nearer O164's 945 a slot, and moves the benchmark configuration. Not validating a record its reader verified by checksum (a look of about 20 µs, its count alone) makes an archive the engine wrote wrong undefined behaviour rather than a refusal, against [F4](../features/validated-archives.md)'s validated archives and the rkyv floor kept for Resolved #368 and #470. rkyv's checks offer no validation in steps |
| **Depends on** | ~~A decision with the user, and a Zen1 look's length measured~~ both taken (2026-12-22); ~~[O224](#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short) for a poll to end before a 100 µs timer and a look together~~ O224, applied, ends a walk page's poll at its first look |
| **Blocks** | Item 471, with O223 and O224 |
| **Tradeoff** | ~~As in its difficulty~~ **A walk trusts a checksum in place of a validation.** An archive the engine wrote wrong, or bytes a path wrote under a checksum without serializing or validating them, are undefined behaviour on a walk rather than a refusal; a get of the same partition still refuses them. Every path that writes a checksum serializes or validates first, and [F4](../features/validated-archives.md)'s invariant 6 says so. A standalone node started by a build whose row type changed over its old archives is now read as the new type by a walk, where validation refused it wherever its bytes did not hold, since a standalone node records no fingerprint beside its data ([item 503](known-issues.md#503-a-standalone-node-never-judges-the-row-types-its-archives-were-written-as)). A flipped bit is still refused by the checksum, as before |
| **Benchmark** | `page_holds`, `PAGE_HOLD_PATHS=walk`, ~~on europa~~ on a Zen1 host (`results/o225/host.sh`, `BINS=before,after` for the fix): no merge poll held most by `look` or its `validate` past 100 µs; for a smaller bound, `PAGE_HOLD_BOUNDS=256` beside 1024. Europa's before and after by `results/o225/europa.sh` |

### O226. A get of archived partitions loads 2.2 times slower in a debug build than at Resolved #338, about 15% in release

| | |
| --- | --- |
| **Rank** | ~~**optional**, not scheduled.~~ **Attributed and applied** (2026-12-22, [the record](../../../shoal-spike-scan/results/o226/README.md)): a bisect named Resolved #453's `fb0da259`, whose narrowing of a get's names to each partition it parked read every name of the get; a narrowing now finds its identities' names by a search. Found by [Resolved #473](resolved/floor-read-back-bound.md)'s attribution (2026-12-12) |
| **Impact** | **Measured, not attributed.** A get of 1,000 archived partitions of 1 KiB rows on one shard (`resident_floor`'s first `read_all`, after a restart; the Optane; europa with its tmdb node running; three rounds a side, alternating) took 35 to 40 ms in a debug build at `9a5fd046` (Resolved #338, 2026-11-05) and 76 to 81 ms at `8cb6ec87` (2026-12-12), and 7.2 to 8.1 ms in release against 8.9 to 9.1, the intervals disjoint. In release that is about 1.2 µs more a partition loaded; in debug about 40 µs, which took item 473's read-back past the 250 ms memory check every run. Nothing outside a test has been seen to suffer it |
| **Difficulty** | ~~Low to find, unknown to fix: a bisect of the same timing between the two commits, debug and release, the row's binary built at each in a sibling worktree with its own target dir (about a minute a debug build)~~ **Low, both.** `git bisect run` over the 405 commits in debug, nine steps of a harness built in a sibling worktree (`archived_gets_timed`, the record's), named `fb0da259`: 38.8 ms a get at its parent, 78.2 at it, and in release 7.78 ms against 9.02, disjoint. A table parks each partition a get reads from disk as a get of that partition alone (`to_blocked`), whose names `KeyEncodings::narrowed` narrowed by reading every name of the get, so a get of 1,000 archived keys read a million names, 40 µs a partition in debug and 1.2 µs in release. A query's names hold together only in order of their identities, so `narrowed` now searches for each identity it keeps and reads its names alone; a share of a get split to shards is narrowed the same way |
| **Depends on** | Nothing |
| **Blocks** | Nothing: item 473's row no longer rests on the read-back's speed |
| **Tradeoff** | ~~Unknown until attributed; a part of the debug build's slowdown may be checks a release build compiles away~~ **None**: a query whose names hold together is narrowed to exactly the names it was before (`narrowing_keeps_what_a_scan_of_every_name_kept`). Names out of order, which cover nothing, keep only what a search of them finds, each a name they held, so a narrowing still never names a key its query did not |
| **Benchmark** | `resident_floor`'s first `read_all` timed a get at a time at both commits, debug and release; once attributed, a get-heavy workload of archived partitions on the lab as an A/B |

### O227. A write into a sorted partition held in place in pieces deserializes every piece in one call

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found building [O201](#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call) (2026-12-12), and filed apart as decided with the user: O201 took a get's merge alone. Nothing is built for it, and nothing waits on it |
| **Impact** | **Argued from the source.** A sorted partition a get read is held where it lies (`MaybeLoaded::Accessible`), as its pieces' archives since [F133](../features/bounded-records.md). A write into it turns it into a loaded partition first: an insert, a delete, an update or a conditional write, standalone or applied through its group, deserializes every piece and joins them on the shard's loop in one call (`deserialize_resident`, `persistent/sorted.rs`). That is O201's hold on the write path. Since [Resolved #453](resolved/key-named-for-every-table.md) it is the more common of the two: an insert into an evicted partition reads it first ([O216](#o216-an-insert-into-an-evicted-partition-reads-it-back-whole-to-judge-one-key)), so it lands on the copy held in place and deserializes all of it, where it used to overlay the archive blind and leave the merge to a later get |
| **Difficulty** | Moderate to high. A write that meets a partition held in place in more than one piece would park while its pieces are decoded a step each off the loop, with O201's decode (`DecodeFn`, `SortedPartition::append_piece`), and be released once the decoded copy replaces the one held in place. The held pieces' buffers would be handed to the loader's task by handle. It is a new reason for a write to park, and every write arm would take it |
| **Depends on** | Nothing. It would reuse O201's decode |
| **Blocks** | Nothing |
| **Tradeoff** | A write into a large partition held in place answers later by its decode's steps, and every query behind it on that partition waits as long. Today the write waits for the same work in one call, with the whole shard |
| **Benchmark** | `page_holds` with a path that inserts one line into each large partition right after a get has read it in place, beside the cell: the cell's longest get before and after |

### O228. A get of a partition in pieces with a fragment over it folds and deserializes the whole partition, in one call each

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found building [O201](#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call) (2026-12-12), whose `page_holds` `overlay` path keeps fragments off its partitions (`fragment_max_chain: 0`) so that its gets read pieces. Nothing is built for it, and nothing waits on it |
| **Impact** | **Argued from the source.** A get's read of a partition is handed on as its pieces only when no fragment lies over them (`ArchiveMap::read_loadable`). Otherwise the loader folds the chain into one partition (`join`, `fold_records`, the table's `fold_chain`): every piece and fragment is validated, deserialized, folded and serialized again, in one poll of its task. The loop then holds the folded partition loaded, validating and deserializing it whole in one call (`PartitionRead::Whole(PartitionBytes::Folded)`). So such a get holds its shard for the whole partition twice, where one of pieces with nothing over them holds it a piece at a time ([O165](#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call), O201). How often a get meets such a partition is not counted: a fragment lies over a partition's pieces until a merge folds it into them ([O167](#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)) |
| **Difficulty** | Moderate. The loader could decode the pieces a step each, as O201's merge does, and fold the fragments over the decoded copy last, each a step, handing the loop one loaded partition as it gets today. Or it could cut each fragment at the pieces' first keys, as a merge's cut does (`split_at_places`), fold each part into its piece, and hand on pieces held in place |
| **Depends on** | Nothing. The first way reuses O201's decode |
| **Blocks** | Nothing |
| **Tradeoff** | The first holds the partition loaded, as today, and answers no sooner; the second keeps it in place but makes the loader's read a fold of every piece a fragment touches |
| **Benchmark** | `page_holds`' `get` path with `fragment_max_chain` above zero and one line merged over each partition between its gets, so each read finds a fragment over its pieces: the cell's longest get before and after |

### O229. An eviction drops a loaded partition's whole tree in one call on the shard's loop

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O201](#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call)'s runs (2026-12-12). Nothing is built for it |
| **Impact** | **Measured** in O201's `overlay` runs, in process on europa (`shoal-spike-scan/results/o201/`). After O201 the cell's gets past 5 ms in 8 s, 38 and 39, the longest 31.6 and 31.8 ms, were not the merge. A profile of the shard's cpu put 95% of its samples inside the 20 slowest gets in dropping one `BTreeMap<String, MaybeRow<Line>>` (`IntoIter::dying_next`, its `drop`, `mi_free`): the shard's eviction of a merged 64 MiB partition. `Shard::evict_data` runs on the loop, and `PersistentSortedTable::evict` removes each victim from the table's map and drops it there, so a deserialized partition of about 160,000 rows is freed in one call of about 30 ms. Before O201 the same drops ran, hidden under each merge's 60 ms. A partition held in place frees a few read buffers and costs nothing; a loaded one pays, whether merged, deserialized by a write ([O227](#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call)), folded from a chain or built of writes |
| **Difficulty** | Moderate. The victims could be handed to a task that frees them a step at a time, a tree split into parts (`split_off`) or drained a bounded number of rows a step, the memory counter lowered at eviction as now. Freed from another thread, mimalloc would return each block to the shard's thread-free list, which the shard collects later, so that moves the cost rather than ending it |
| **Depends on** | Nothing |
| **Blocks** | Nothing waits on it. It holds O201's measured longest get short of half of before's |
| **Tradeoff** | Memory freed a step at a time stays resident until its last step, and a node past its budget is judged by its resident set ([Resolved #149](resolved/node-memory-budget.md)); a check that ran before the steps ended could evict again |
| **Benchmark** | `page_holds` with `PAGE_HOLD_PATHS=overlay`: the cell's longest get, and its gets past 5 ms, before and after |

### O230. A paced scan's shards still purge what its pages free outside its encode steps

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O202](#o202-an-encode-steps-copies-from-room-its-shard-keeps)'s run on titan (2026-12-13, [the record](../../../shoal-spike-scan/results/o202/README.md)). Nothing is built for it |
| **Impact** | **Measured** beside the reference cell on titan, after O202. A scan of a million resident kibibyte rows paced to 25% of the link: its shards called `madvise(MADV_DONTNEED)` 26.1 [25.0, 28.3] times a second against 21.1 [9.0, 23.4] beside an unpaced scan, and faulted 2,354 [2,312, 2,457] times a second against 1,106 [864, 1,514], four rounds each. Its encode steps no longer take the purge (13.8 a 10,000 past 100 µs on their own cpu, none faulted), so the calls land in the rest of the shards' work, the pages' tasks among them, and so do their faults. Their system calls past 100 µs were 9.27 [8.61, 10.32] a second against 11.18 [8.84, 14.90] before O202, not disjoint. No run has measured a cost of them to the cell |
| **Difficulty** | Unknown until attributed. What empties the pages a purge returns is not traced. The candidates are what a paced page frees after it waits on its link: the rows path's chunks (`Gathering::serialize`, `walk/rows.rs`), made fresh for each page and freed on the connection's shard after the paced write, the page's own collections, and a sorted fold's pieces (`FoldedPieces::make`). Attribute it first: `o195-page-frees.bt` on a build with frame pointers beside the paced arm, each emptied page weighed by its size and its caller. A chunk crosses threads, so room kept for chunks would be the connection's shard's, given back across threads, not a thread's own as O202's is |
| **Depends on** | Nothing |
| **Blocks** | Nothing waits on it |
| **Tradeoff** | Room kept for a page's chunks counts in the node's resident set while no scan uses it ([Resolved #149](resolved/node-memory-budget.md)), as O202's does |
| **Benchmark** | O202's run with sides (`m24-exit-lab.sh`, `PACE_ONLY=1`, `AB_ORDER`, `o202/lab-report.py`): each shard's `madvise` calls and faults beside a paced scan against an unpaced one |

### O231. A count's walk of 65,536 small archived partitions now and then runs slow

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O204](#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)'s in-process A/B (2026-12-14, [the record](../../../shoal-spike-scan/results/o204/README.md)), filed as decided with the user. Nothing is built for it |
| **Impact** | **Measured, not placed.** Since O204 a count of archived ticks, about 42 bytes a counted entry, walks a tablet 65,536 entries at a time (`AGGREGATE_WALK_LIMIT`), 10 walks a run where 18 walks of its 1 MiB answer bound took the same median time. In six rounds a side the slowest of each round's three runs took 0.1445 s [0.142, 0.157] against side A's 0.1305 [0.129, 0.132], 1.107 times, disjoint, and in other sets a round's median now and then too (0.132, 0.135, 0.158), where every side-A round took 0.120 to 0.123. **Ruled out:** a wait for its device's pace, which fell to a fifth (13.8 ms a run against 69.4); a wait for a place among its device's reads in flight, none either side; and its shards' cpu, within 2% of side A's over a profiled run a side (`perf record -e cycles`), the merges' own cpu rising half again for work moved out of more, smaller walks' captures and set-ups. A count of sales, about 10,000 entries a walk, ran 0.70 times as long with no tail |
| **Difficulty** | Unknown until placed. First, which run is slow: the harness prints a way's median and slowest, not each run's, so whether it is the cold first run after the rows scan, whose 65,536-entry walks read their map's runs with less overlap between the shards' reads and their merges, is not shown. Then an off-cpu profile of that run (`perf sched` or `offcputime`) on the shards and the client |
| **Depends on** | O204 |
| **Blocks** | Nothing waits on it |
| **Tradeoff** | Not yet known. A walk held to fewer partitions would give back what O204 saved in walks |
| **Benchmark** | `what_a_count_of_small_partitions_costs` (`shoal/tests/scan_aggregates.rs`, ignored) with every run's time printed, its archived count's slowest run against its median, before and after |

### O232. A resident kibibyte scan in partitions at the largest page still costs its encode steps more than in rows

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O206](#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part)'s in-process A/B (2026-12-14, [the record](../../../shoal-spike-scan/results/o206/README.md#what-a-kibibytes-largest-page-still-costs)). Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured, not placed.** Since O206 a scan in partitions costs its shard within 1% of the same scan in rows in every way but one. A resident table of one kibibyte row a partition, scanned at the largest page on mimalloc, costs 1.034 times rows, 39.5 ns a row. Its loop steps cost 51 ns a row more than in rows at the largest page, and 15 at a page's default bounds, where it costs 1.003 times rows. On the system's malloc the same scan costs 0.997 times rows |
| **Difficulty** | Unknown until placed. The likely cause, not measured, is the room a thread keeps for its encode steps' copies. A largest page holds about 3,900 kibibyte partitions, each copy in a class of 1,280 bytes, about 5.0 MB against the 4 MiB a thread keeps (`STEP_COPIES_KEPT_BYTES`, [O202](#o202-an-encode-steps-copies-from-room-its-shard-keeps)). So a part of each page's copies is freed as O206's laying drops them, and the next page's steps allocate it afresh. A default page's 1 MiB of copies fits. First: count the copies a step takes from the room against those it makes, at each page size |
| **Depends on** | O206 |
| **Blocks** | Nothing waits on it |
| **Tradeoff** | Room a thread keeps counts in its node's resident set while no scan uses it ([Resolved #149](resolved/node-memory-budget.md)). A larger bound keeps more of it, a page's largest answer and more |
| **Benchmark** | `what_a_body_in_partitions_costs` (`shoal/tests/scan_cpu.rs`, ignored): a resident kibibyte scan in partitions at the largest page against in rows, its loop steps a row, on mimalloc, before and after |

### O233. A get parked on a partition it must read copies its whole filter for that partition

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O207](#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)'s harness (2026-12-14), by a smoke run, then by reading. Nothing is built for it, and nothing waits on it |
| **Impact** | A get parks once for each partition it must read from disk before it can answer: one not resident, or a sorted one that may hold rows on disk. Each park makes a copy of the get for that one partition (`UnsortedGet::to_blocked`, `SortedGet::to_blocked`, `SortedExists::to_blocked` and `UnsortedExists::to_blocked`, through `for_partitions`), and the copy clones the get's whole filter. So a get naming N partitions to be read under a filter of V values clones N × V values: 3,000 titles over 8,000 partitions is 24 million strings a get. **Not measured in release.** In O207's debug smoke run, twenty gets each naming 10,000 items of a table holding 2,000 parked 8,000 times apiece, and took 98 s by 3,000 titles against 70 s by 3. That is 175 µs more a park, about what cloning 3,000 strings costs in a debug build |
| **Difficulty** | Low to moderate. A parked copy could share its filter with the get it came from rather than own a copy: an `Arc` on the server's side of the query, or the park keyed to the original get. The query types are archived as they are sent, so the filter's wire form stays and only the copy the server keeps changes |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A copy shares nothing with the get a client sent, and every replay reads its own. Sharing ties a parked replay's filter to the original's life |
| **Benchmark** | None yet. A get naming many partitions the shard must read under a filter of 3,000 values, its shard's cpu a get before and after; `what_a_spec_costs`'s gets name only items the table holds, so it needs a way of its own |

### O234. A string filter's lookup costs a resident row about four times what it costs in isolation

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O207](#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)'s in-process A/B (2026-12-14, [the record](../../../shoal-spike-scan/results/o207/README.md#in-place-a-lookup-costs-more-than-in-isolation)). Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured, not placed.** `what_a_lookup_costs` put a title's lookup at about 10 ns a row over archived titles lying side by side, and its cut-over at 4 titles. In O207's harness a resident scan of 200,000 items costs its shard 29 to 42 ns a row more by 30, 300 or 3,000 titles alone, each looked up, than by 3 titles alone, searched in a line; in the loop's steps, where every resident row is held to the filter, 38.8 ms a scan by 30 titles against 31.2 by 3. At 30 titles a lookup costs about what a line search of 30 does in place (0.987 times, the ranges overlapping, against the build's 0.984). So a filter of 5 to about 30 strings may cost a resident scan's row more looked up than it did searched, by up to some 30 ns, about 5% of the row's ~580 ns; no way of the harness measured those counts, and none was slower |
| **Difficulty** | Low once placed. The likely cause, not measured: a resident row's title is an allocation of its own, which a lookup reads to hash for every row, while a line search reads it only for a value of the row's own length, and the 3 titles are shorter than most rows'. If so, a lookup could skip by length first, a mask of its values' lengths checked before the hash, and the cut-over be measured over resident rows too. First: a resident arm in `what_a_lookup_costs`, its rows scattered allocations, with values of the rows' lengths and of others |
| **Depends on** | O207 |
| **Blocks** | Nothing |
| **Tradeoff** | A mask costs a lookup a load and a test a row, which a filter whose values take every length the rows do never gets back. A higher cut-over leaves a filter of a few dozen strings to the line search, whose cost grows with every value |
| **Benchmark** | `what_a_lookup_costs` with resident rows, and `what_a_spec_costs` with titles alone at 5 to 30, of the rows' lengths and of lengths they lack, the shard's cpu a page before and after |

### O235. A walk's loop step reads its thread's cpu clock by syscall twice, and its counters once

| | |
| --- | --- |
| **Rank** | **optional**, unsettled. Found by [O212](#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice)'s profile (2026-12-17). Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured** in process on europa (`what_a_merge_costs`, O212's side B, mimalloc, user and kernel cycles, `shoal-spike-scan/results/o212/clock-share.py`): once O212 took the page parts' clocks away, the thread-cpu clock's system calls a page's capture and encode steps make (`StepClock`, [F130](../features/loop-steps-by-kind.md)) were 2.0 to 2.7% of a resident scan's shard cycles, 99 to 205 M cycles a table and state, besides their syscall entry and exit and the `getrusage` each step reads as it starts. An archived scan takes few loop steps, and they were under 0.2% of its shard |
| **Difficulty** | Unknown. O212's way, the wall, does not carry over: a step's own cpu teaches an encode step's rows ([item 372](resolved/encode-cost-relearned.md)) and the order index's cost a key ([item 468](resolved/ordered-index-steps-by-their-cost.md)), and the step clause is judged on it, so a preemption counted as a step's work would shrink a bound or fail a scan. Ways to weigh: read the thread's counters (`getrusage`, used only for a step past 100 µs by the wall) somewhere other than every step's start; read the clock only on the steps whose cpu teaches or is judged; or read both a batch of steps at a time where a capture encodes several tablets ([O205](#o205-a-capture-step-encodes-its-small-tablets-planned-partitions)) |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | Whatever a step stops reading it can no longer say: the faults and switches of a long step (item 353) or its own cpu beside its wall (F130), which is how a step held by a preemption is told from one held by its work |
| **Benchmark** | `what_a_merge_costs` (`shoal/tests/scan_cpu.rs`): the shard's cpu a resident row, and the clock's share by `shoal-spike-scan/results/o212/perf.sh` and `clock-share.py`, before and after |

### O236. A listing of recently read rows lists about 29% slower beside the cell since O190

| | |
| --- | --- |
| **Rank** | **optional**, unsettled. Found by o190-beside-the-cell's lab run (2026-12-17, [the record](../../../shoal-spike-scan/results/o190/README.md)). Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured** on the lab, M26's side cluster at 10 GiB a node, the cell beside 50 whole listings of `Inline` (262,144 objects of 16 KiB) back to back, every copy of every row got after the restart, four rounds ABBA by round of one build, side A with `faults::capture_resident_whole` armed: with a recently read row captured as its fields ([O190](#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)), the cluster listed 177,029 entries a second [155,345, 198,495] against 249,084 [241,630, 263,668] with the row shared whole, 0.711 times, the ranges apart; 1.48 s a whole listing against 1.05. In process O190 listed 1.41 times as fast. Side B's pages hold 673 to 693 entries to side A's 88 or 89, and europa answered 85 to 90% of the entries on both sides, about 26,000 entries a second a shard on side B and 37,000 on side A, two pages in flight a shard. Its loop's captures and encode steps cost a europa shard 675 ns an entry against 601, 12% more, and a Zen1 shard 1,701 against 1,459, so the loop's own cost does not account for the rate. The cell beside it held W7 at the medians on side B (read 0.916 of its budget, insert 0.845) |
| **Difficulty** | Unknown until attributed. What a page of side B waits on is not in the captures: they count each part's cpu and polls, not a page's time from its ask to its answer, nor where it waited. Ways to look: the client's page latency by member and the pages' queue waits (`queued_us`, `barrier_us`) beside the cell, a europa shard's scan queue share while the cell runs, and whether a page of 686 fields-captured entries meets a bound a page of 88 shared ones never reaches (its encode steps' deadline, the scan budget's draw, the link's share of its answer) |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | Side A's speed came with whole-row copies at each page's fold: its merges' polls past 100 µs were 366 an arm against side B's 188. A faster side B must not bring them back |
| **Benchmark** | `shoal-spike-scan/results/o190-lab.sh` with `lab-report.py`: entries a second during the listings, seconds a whole listing, loop ns an entry and merge polls past 100 µs, a side each |

### O237. A page of small partitions drops a third of the records its runs read on into

| | |
| --- | --- |
| **Rank** | **optional**, unsettled. Found by [O213](#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records)'s lab A/B (2026-12-17, [the record](../future-work/scans/deal-in-runs.md)). Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured** on the lab's cluster, M23's Big rounds, Keyword scanned alone, the Zen1 members' own `scan.read_on`, `scan.kept` and `scan.kept_dropped` over the arm. With a page's tablets dealt in runs, the records a page's runs read on rose to 516 a 1,000 partitions from 252, and of them 152 [144, 160] were dropped against 51 [46, 52], about 30% of what was read on. A page of Keyword's small partitions ends at its answer's bytes before the tablets its runs read into, and what it kept for them goes with it (a page holds what it read on only in its page, never past it). Their stream's next page asks those tablets next (O209's sweep), and reads them again. Keyword's data reads and its rate overlapped side A's, so what this costs a scan is unmeasured |
| **Difficulty** | Moderate. Bound a run's reading on by what is left of its page's answer, or keep a page's dropped records for its stream's next page, which a node cannot name (the hello has no capability bit left, [O209](#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets)'s first way) |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A run bounded by its page's answer reads less on, and a stream whose next page would have used it reads it again. Records kept past a page hold scan budget between pages, which [O191](#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job) bounded by letting go of them at the page's end |
| **Benchmark** | `m23-lab.sh`'s Big rounds (Keyword scanned alone) and `o209/readon.py`: records read on, kept and dropped a 1,000 partitions, data reads, and Keyword's partitions a second |

### O238. A merge's map of a job's partitions grows by doubling inside one item

| | |
| --- | --- |
| **Rank** | **optional**, unsettled. Found by [O215](#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)'s attribution in process (2026-12-19, [the record](../../../shoal-spike-scan/results/o215/README.md)). Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured** in process on europa (`what_a_merge_holds`, four shards, new 1 KiB partitions, 256 in flight, a node's allocator setting): every merge poll past 1 ms in the apply phase, four a run, one a shard, in each of the A/B's eight runs and the traced run's eight, was one item between two of apply's steps (`compactor.rs:1905`), mostly user time. A uprobe on hashbrown's `reserve_rehash` found a rehash in each that returned 9 or 10 µs before the poll ended, on its thread: 1,222 to 5,181 µs of polls of 1,406 to 5,305 µs of cpu, in one run. perf's samples inside each named `HashMap<u64, UnsortedPartition<_>>::insert`, the rehash and the hashing of its keys, with `kernel_init_pages` for the new table. The map is the compactor's `loaded`, made with room for 1,000 partitions (`fs.rs:404`) and keeping what it grows to, so it rehashes every partition it holds whenever a job holds more than any before it, and the largest of those doublings passes 1 ms: in this harness, whose every run starts its node, once a shard a run; on a deployed node once a table a shard after each start, and again when a job outgrows every earlier one. The linker folds the rehash with the identical code of a `HashMap<u64, HashSet<_>>` of the same 56-byte entry, so both tools name that map. The merge's `changes` grows the same way in the read phase, 628 µs at the most here |
| **Difficulty** | Low. Make room in `loaded` for the job's partitions (`changes.len()`) as the job begins, while the map is empty, so growing it moves nothing; `changes` likewise from the segment's frames, or both made with room for a job's partitions |
| **Depends on** | Nothing |
| **Blocks** | Nothing. It keeps four of a merge's polls past 1 ms a run in O215's measure, one a shard, in a harness that starts its node each run |
| **Tradeoff** | A map given room ahead holds its buckets whether a job fills them, as `loaded` already does once grown; [O82](#o82-a-tables-partition-index-kept-the-capacity-of-its-peak) bounded a table's map for that reason |
| **Benchmark** | `what_a_merge_holds` through `shoal-spike-scan/results/o215/inproc.sh`: the apply phase's polls past 1 ms (`phases.apply.past_1ms`), before and after, eight rounds at 256 |

### O239. A shard's eviction list and resident maps grow by doubling in one poll

| | |
| --- | --- |
| **Rank** | **optional**, unsettled. Found by [O215](#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)'s probe of hashbrown's growth (2026-12-19, [the record](../../../shoal-spike-scan/results/o215/README.md)). Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured** in one run in process on europa (`what_a_merge_holds`, four shards, new 1 KiB partitions, 256 in flight, a node's allocator setting, 3.2 million inserted in its window, a uprobe on every `reserve_rehash` of the binary, `o215-rehash.bt`): on the shards' threads a shard's eviction list (`memory::EvictionList`'s `LruCache`, keyed by table and partition) rehashed in one call 10.7 to 12.6 ms at one doubling, about halfway through the run, and 27.8 to 135.7 ms at the next, near its end, at about a million partitions a shard; and a tablet's resident map (`MaybeLoaded` partitions by key) 13.7 to 61.6 ms at its last ones: 19 and 10 rehashes past 1 ms in the run, each in one poll of whatever inserted the partition that filled it. The run's longest insert was 146.8 ms, a 135.7 ms rehash in its window; in O215's A/B the inserts' longest at 256 in flight was 59.9 to 148.4 ms on `on` and 71.6 to 170.2 ms on `held`, which these likely are, joined in the one run only. A doubling moves every entry into a fresh table, a cache miss each, and first touches its pages. A deployed node's eviction list stops growing once its budget evicts, so it doubles only on the way up after a start, but each doubling holds its shard in one poll, the last the longest. [O109](#o109-a-tablets-resident-map-starts-empty-and-grows-by-doubling) priced what a tablet's map doubling costs a load's rate; this is what it costs one poll |
| **Difficulty** | Moderate. Grow the maps in steps, an incremental rehash that moves a few entries an insert into the next table, or give them room ahead: the eviction list for what the node's memory can hold resident, a tablet's map as O109 weighed |
| **Depends on** | Nothing |
| **Blocks** | Nothing. It **raises** the longest write on a shard whose resident partitions reach a doubling, whatever its table |
| **Tradeoff** | Room ahead is buckets held whether they fill, memory a node's budget does not count, which [O82](#o82-a-tables-partition-index-kept-the-capacity-of-its-peak) gave back; an incremental table costs each lookup a second probe while it moves |
| **Benchmark** | `what_a_merge_holds` (`o215/inproc.sh`) with `o215-rehash.bt` on its binary, read by `o215/rehash-report.py`: the rehashes past 1 ms by table and the inserts' longest, before and after; then the cell's `insert100` on the lab |

### O240. The hosts' THP defrag at defer, beside the cell's tails

| | |
| --- | --- |
| **Rank** | **optional**, unsettled. Filed by [O218](#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds) (2026-12-19, [the record](../../../shoal-spike-scan/results/o218/README.md)), whose in-process A/B found the host's `defrag` at `defer` ends a shard's huge-page fault stalls and keeps its huge pages. Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured in process** on europa (O218, a process's first run, its heap cold, the host's cache filled to 800 free 2 MiB blocks): `defer` took a merge's polls past 1 ms from 643 to 11.5 a run, its longest from 55.9 to 1.7 ms and the insert p99.9 from 27.1 to 11.5 ms, every range apart, and the process ended its run with 2,387 MiB in huge pages against 1,365 as deployed; inserts a second and cpu an insert unchanged. The cell's hosts are where the stall lives: on the evening of 2026-12-19 titan and hyperion each held about 10.3 of its 14.1 GiB in cache, and one free 2 MiB block or none in its Normal zone. **Not measured**: a deployed node's foreground beside the cell on hosts whose cache is full, where [O157](#o157-a-nodes-heap-on-transparent-huge-pages) found huge pages win the tails (a read beside the cell's inserts 1.44 times slower at the p999 without them), and what khugepaged's collapses and kswapd's and kcompactd's work behind each fallback cost a 4-core Zen1 host |
| **Difficulty** | Easy to try: each cell host's `/sys/kernel/mm/transparent_hugepage/defrag` at `defer` for side B's rounds, held and put back on every way out as the lab script's governor is. If taken, a host setting kept across boots by a `systemd-tmpfiles` line, which the deploy docs name and `shoaladm status` could read |
| **Depends on** | [O218](#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds), done |
| **Blocks** | Nothing |
| **Tradeoff** | The host's for every process it runs. Under `defer` a fault that finds no free huge page takes small ones, so a node's memory after its start may sit in small pages until khugepaged collapses it, fewer huge pages for its foreground's TLB for a while, though in process `defer` kept more than `madvise` did |
| **Benchmark** | The lab's reference cell (`m23-lab.sh`, `CELL_ONLY=1`, `rw50,insert100` and `read100`), eight side-rounds A B B A A B B A at 6 GiB and at 1350 MiB a node, side B with every cell host's `defrag` at `defer`, each host's page cache filled before each round as O218's `FILL_BLOCKS` does; each member's compaction stalls, fallbacks and huge pages beside the get and insert p99 and p99.9 |

### O241. A read of entries takes two fifths more index steps since its chunks are a quarter of a step

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [Resolved #487](resolved/ordered-index-steps-held-to-their-time.md)'s measurement (2026-12-21, [the record](../../../shoal-spike-scan/results/i487/README.md)), whose chunk of a quarter of a step bought it. Nothing is built for it, and nothing waits on it |
| **Impact** | **Measured in process** (`what_an_index_step_costs`, four rounds ABBA, `4ecc9346` against `8919b4d0`): a read of 50,000 entries at one map takes 477 or 478 steps where it took 331 or 332, on titan and on europa, and 5 to 10% more of its own cpu in all: on europa a key costs 75.5 ns [74.0, 77.0] where it cost 70.0 [70.0, 73.0] in a first resident read and 97 [96, 99] where 94 [94, 95] after a restart, and on titan 194 [192, 208] where 183 [178, 188] after a restart, each pair's ranges apart; elsewhere the sides' ranges overlap. Each step pays the step clock's reads of its thread's cpu and its rusage and a chunk's place whatever it holds. **Not measured** on a cluster: M27's side cluster's ordered reads beside the cell, whose throughput #487's side run did not compare |
| **Difficulty** | M. A chunk ends its step since [item 455](resolved/ordered-chunks-placed-apart.md) placed each chunk in a step of its own, so a smaller chunk is more steps. A step could take a second chunk when the first is placed with time left, or a chunk's root could be serialized into room the shard keeps, so a half-step chunk faults in nothing ([item 499](known-issues.md#499-an-ordered-reads-index-holds-on-a-zen1-host-still-spend-100-µs-of-their-own-on-m27s-side-cluster)) |
| **Depends on** | Nothing |
| **Blocks** | Nothing |
| **Tradeoff** | A larger chunk serializes a larger root in one poll: a half step's 43 KiB root held a Zen1 shard 57 to 145 µs after a restart, which #487 quartered for |
| **Benchmark** | #487's: `what_an_index_step_costs` through `host.sh`, four rounds ABBA on titan and europa, the cost a key and the steps a read at one map (`ab.py`) |

### O242. A queue woken while another runs waits for that queue's next poll

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O224](#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)'s in-process runs (2026-12-22, [the record](../../../shoal-spike-scan/results/o224/README.md)), and not taken up with it: it changes every queue's turn on every shard, not the scan queue's alone |
| **Impact** | **Established by reading glommio's scheduler**, and consistent with every run that set a get beside a long scan poll. A queue that wakes is given the active queues' least vruntime plus one (`ExecutorQueues::maybe_activate`, `glommio/src/executor/mod.rs`), and the executor runs the queue of least vruntime next, so a get's queue woken at an io poll while a scan runs comes after the scan queue's next whole poll. A get that arrives during a scan's poll waits for the rest of it, the io poll that reaps its readiness, and then a second poll. That is [item 471](known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)'s unexplained two polls a get: beside a walk page at the scan queue's timer alone, 650 to 656 gets were in flight across the ends of 1,257 to 1,260 long polls, 258 to 263 µs at the median against 25 for every other get. Under O224's budget the second poll is a budget and an item long rather than the timer's, so the budget shortens such a wait by about half, not to the rest of one poll |
| **Difficulty** | Low to place, a decision to take. A woken queue given the least vruntime less one, or less a credit bounded as CFS bounds a sleeper's, runs at the next pick. But a queue woken often would then run ahead of a busy one at every wake: a closed loop of gets would take the scan queue's turns, and a scan's share would rest on how often its neighbours sleep rather than on its shares |
| **Depends on** | Nothing. Its effect is largest beside O224, whose budget ends the poll a get waits behind |
| **Blocks** | Nothing filed |
| **Tradeoff** | A busy queue's share against a woken queue's wait, on every shard and for every queue: the glommio fork's scheduler, not the scans' |
| **Benchmark** | `page_holds`, both paths: a get across a long poll's end is across one, and its wait the rest of that poll; every get's p99 and max beside the pages, and the pages' rate; then the cell beside a full scan on the lab |

### O243. A small-row scan's long merge polls rise about a tenth under O224's budget

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O224](#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)'s lab rounds (2026-12-22) |
| **Impact** | **Measured, not attributed.** Scanning Keyword alone on the lab, its merge polls past 100 µs a 10,000 rose on europa from 405 to 409 a round at the timer alone to 450 to 472 at 40 µs and 451 to 458 at 20, and on hyperion from 1,521 to 1,753 to 1,832 to 1,890, every range apart; titan's overlapped. Its task polls past 100 µs fell by nine tenths (1,108 to 116 a 10,000 on titan), so its long polls together are about as many: the long polls moved from the scan's tasks to its merges. A merge's polls past 100 µs beside a 1 MiB record's partition fell under the budget, so what rose belongs to pages of small rows |
| **Difficulty** | Unknown until attributed: `page_holds` beside pages of small partitions, `faults::record_long_polls` naming each long merge poll's parts, at the timer alone and at 40 µs |
| **Depends on** | O224 |
| **Blocks** | Nothing |
| **Tradeoff** | Not yet weighed. Keyword's rate and its cpu a partition did not move with the budget (each side bimodal alike) |
| **Benchmark** | `m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1` and `results/o224/lab-polls.py`: Keyword alone's merge polls past 100 µs a 10,000, each member, no higher at 40 µs than at the timer alone |

### O244. A chunk's serialize alone holds a scan's task past 100 µs, about once a run

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O223](#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll)'s in-process runs (2026-12-22, [the record](../../../shoal-spike-scan/results/o223/README.md)), and carries O223's criteria, which a chunk alone left unmet, as decided with the user before the runs |
| **Impact** | **Measured, not attributed.** Beside back-to-back client pages of a 64 MiB partition in records of 1 MiB (`page_holds`, europa, the shard on a core of its own, O224's budget at 40 µs), one or two of a run's task polls pass 100 µs both before O223 and with it, each held most by `chunk` (`write_chunk` in `shoal-core/src/server/tables/walk/rows.rs`: the chunk drawn, its root serialized from where its rows lie, and placed), 97 to 129 µs of a 101 to 155 µs poll at a run's mean, where item 471's long task polls held their chunk 76 to 83 µs. Every one had a get in flight across its end. A run's one such poll took 18 or 19 page faults, and two of them 71 or 72 between them; 19 pages are 76 KiB, about a chunk's root for 64 KiB of rows, so such a chunk is likely one whose root was made in memory the allocator had purged. That is not established: a poll under 100 µs is not recorded, and no chunk's faults are counted apart. A step before it ends nothing, since the poll is the chunk. **Since [O225](#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)** (2026-12-22, [the record](../../../shoal-spike-scan/results/o225/README.md#the-fix-before-and-after)): at 40 µs one such poll a run is left on titan and 0 or 1 on europa, as before it; with the scan queue's timer alone europa's rose from 20 a run [9, 30] to 82 [36, 104], disjoint, and titan's did not move (818 to 782). Not attributed; one reading is that a record's validation had warmed its lines before the chunk's copy read them |
| **Difficulty** | Unknown until attributed. If it is the root's fresh pages, roots made in memory the page keeps warm; if it is the serialize's own length, a chunk of fewer bytes, which moves every page's count of chunks and their heads |
| **Depends on** | Nothing |
| **Blocks** | O223's criteria (`client-long-polls`' task half and `scan-long-polls-with-a-get`), and with them item 471's client path |
| **Tradeoff** | Not yet weighed. Memory kept warm for roots is held on the shard's heap between pages; a smaller chunk is more heads and draws a page |
| **Benchmark** | `page_holds` with `PAGE_HOLD_PATHS=client`, read by `results/o223/report.py`: no task poll held most by `chunk` past 100 µs in a run, and each long poll's faults |

### O245. A Zen1 client page's cut alone holds its merge past 100 µs a few times a run

| | |
| --- | --- |
| **Rank** | **optional**, not scheduled. Found by [O225](#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)'s before and after on titan (2026-12-22, [the record](../../../shoal-spike-scan/results/o225/README.md#the-fix-before-and-after)), both before O225 and with it |
| **Impact** | **Measured, not attributed.** Beside back-to-back client pages of a 64 MiB partition in records of 1 MiB (`page_holds`, titan, the shard on a core of its own, O224's budget at 40 µs), 1 to 4 merge polls a run of about 280 pages pass 100 µs held most by the page's cut (`fit`), 101 to 173 µs, with a get in flight across the end of most; 0 to 2 a run before O225, when a look's validation held hundreds more. On europa a cut is about 60 µs and none passes 100 µs ([O223's record](../../../shoal-spike-scan/results/o223/README.md)). With the scan queue's timer alone 250 to 296 a run pass it on titan, each the cut with what follows it in its poll. Which cuts are long is not known: a poll under 100 µs is not recorded |
| **Difficulty** | Unknown until attributed. A cut finds where a page ends in its partition's records; if its length follows the rows it passes, it can step by rows as a fold does ([F127](../features/folds-in-steps.md)) |
| **Depends on** | Nothing |
| **Blocks** | O223's first criterion (`client-long-polls`' merge half) on a Zen1 host; it was judged on europa |
| **Tradeoff** | Not yet weighed |
| **Benchmark** | `page_holds` with `PAGE_HOLD_PATHS=client` on titan (`results/o225/host.sh`), read by `results/o225/report.py`: no merge poll held most by `fit` past 100 µs in a run at 40 µs |
