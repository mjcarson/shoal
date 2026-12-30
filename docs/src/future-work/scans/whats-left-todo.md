# What's left to do

**The order of the work, drawn.** The pages before this one say what has to be done and why; this one
says in what order, ~~on two diagrams: the work up to the first gate, and the gates after it~~ on a
diagram of each part: the work up to the first gate, the gates, what is left of M23, and the work
beside the gates; and at its end on [one diagram of the whole plan](#the-whole-plan). ~~As of
2026-10-25, when this plan was drawn, nothing on either diagram is done.~~ As of 2026-10-29 the contract
is agreed ([W13's record](contract.md#before-m22-the-contract-agreed-2026-10-29)), and the bench's scan
kind and event ([F115](../../features/bench-scans.md)), the admission class
([F116](../../features/scan-admission.md)), the scan class ([F117](../../features/scan-class.md)), the
budget ([F118](../../features/scan-budget.md)) and the device pacing ([F119](../../features/scan-pacing.md))
are built, and X16 is measured ([its record](walk-beside-the-foreground.md)), so M22's three inputs are
in and X17 and X18 can start; X20, optional, is read and run ([its record](scylladb-scan-sources.md)); and
since [W42](scan-speed.md), the same day, two more W1 rows and X37 feed M23, which is now judged on a
scan's own rate and cost too. ~~Nothing else on either diagram is done.~~ Since 2026-10-30 those two rows
are built ([F120](../../features/one-operation-a-record-read.md), [F121](../../features/merges-in-key-order.md)) and
M22 is delivered ([F122](../../features/scan-oracle.md)), so the first gate is behind the plan; ~~nothing else is
done~~ and X37, both halves of X17 and X18 are measured ([X37](tablet-records-together.md),
[X17](page-rebuilt.md), [X18](table-reads-paced.md)), X17 drawn as its two halves. ~~Nothing else is done.~~
Since 2026-10-31 M23's seven steps are built (F123 to F129) and its exit is run on the lab
([its record](m23-exit.md)): its box stays open, ~~since four of its clauses are the user's to read on the
record's evidence, and its step clause waits on
[item 350](../../appendix/resolved/encode-copy-deadline.md)~~
since the user decided its four open clauses the same day ([the decisions](m23-exit.md#decided-with-the-user-2026-10-31)):
item 350 is fixed and the exit's rounds are run again with a cell whose feed does not wrap, which
[Finishing M23](#finishing-m23) draws, and O147 and O149 follow M23. Since 2026-11-01 that cell is
built and checked on the lab ([its record](m23-exit.md#the-cell-for-the-rounds-again)). It found item
351, the cell's own inserts falling about 75 s into every arm, wrap or not, which the rounds again
~~wait for too~~ waited for too. Item 351 is resolved the same day: the lab's 970 EVOs flush three
times slower after about 75 s of synced writes, so the rounds again warm every cell arm past it
([Resolved #351](../../appendix/resolved/the-cells-fall-is-the-drives.md)). Item 350 is fixed the same
day, once a lab run of F130's counts named its steps as encode steps that took three to five times
too many rows ([Resolved #350](../../appendix/resolved/encode-copy-deadline.md)); ~~its box turns green
once the same rounds on the fixed build confirm it~~ the same rounds on the fixed build confirmed it, and
its box is green. Item 353, which that run found, is M23's to attribute before the rounds again, decided
with the user the same day. ~~Nothing else is done.~~ It is attributed since 2026-11-02, by six of the
exit's rounds that counted each long step's faults and each shard's steps beside its cpu's interrupts,
two of them with the NIC's interrupt moved off the shards: the light steps are their own work, not the
interrupts their cpu takes, and its box is green. Its fix, a capture timed by its parts and the part that
holds a long one bounded, ~~is under way since the same day~~ is done since the same day, and its box is
green: no part's work held them, but the allocator inside a capture's allocations, so every node's
allocator hands freed pages back at 100 ms and a capture allocates each collection once
([Resolved #353](../../appendix/resolved/capture-allocations.md)). ~~Nothing else is done.~~ The exit's
rounds were run again on 2026-11-03, with four controls among them, and their box is green
([their record](m23-exit.md#the-rounds-again)). The insert clause held over the whole arm beside both
scans. The read clause beside `Big` missed at 1.14 times, since the cell reads faster without a scan
than it did
([item 359](../../appendix/resolved/the-cells-own-climb.md)).
The step clause missed, on remainders already placed after M23. ~~Both are the user's to decide before
M23 closes. Nothing else is done.~~ Item 359's runs showed the 1.14 is the cell's own climb, not the
scan's: a twin of the arm with its scan paced to almost nothing rose as far
([Resolved #359](../../appendix/resolved/the-cells-own-climb.md)). **M23 closed on 2026-11-04**, decided with the user
([the decisions](m23-exit.md#decided-with-the-user-2026-11-04)): the read clause held against that
twin, and the step clause met with its remainders apart, each after M23. Every box of
[Finishing M23](#finishing-m23) is green. M24 is next, under way since 2026-11-10 and drawn down to its
steps under [Finishing M24](#finishing-m24). Since 2026-11-06 Q35 is settled with the user
([its record](contract.md#q35-what-a-scans-answer-carries-2026-11-06)): rows encoded on the shard by
default, and partitions for an unfiltered, unprojected scan that asks, which the box *Whole partitions in
answers* ~~builds with M24~~ built ahead of it the same day, and its box is green
([F132](../../features/whole-partitions-in-answers.md)): the body of an answer in partitions, below M24's
frames, which M24 carries. Item 365, found on the way, is filed under *Found on the way, any time*,
and is fixed (2026-11-28): a projection may leave its table's partition key out, as F27 meant
([Resolved #365](../../appendix/resolved/projection-without-its-partition-key.md)).
Q36 is settled the same day by design ([its record](contract.md#q36-the-cursor-and-the-frames-2026-11-06)):
a page's progress one key, cursors that are keys with a sort-key position reserved, floors a group
learned from the answers, and fixed heads for `ScanPage` and `ScanAnswer`. The user settled it before
X19, which ~~still comes~~ came before M24 and decided whether M24 splits a sorted partition across pages in the
reserved position. Item 366, found on the way, is filed beside 365, and is fixed (2026-11-28): the wire's comments
say what its code does, and both object heads are pinned by their bytes
([Resolved #366](../../appendix/resolved/wire-comments-and-answer-head.md)). F132's items 367 and 368 are filed beside
them, and 367 is fixed (2026-11-28): the partitions micro bench compiles and runs again, and `CLAUDE.md` builds it
([Resolved #367](../../appendix/resolved/partitions-bench-build.md)). 368 is fixed the same day, and with it item 470, its
twin in rkyv's hash table, found on the way: the workspace requires rkyv 0.8.18, whose own check holds every archived
B-tree's and hash table's count to what it holds, and the reader's count pass is gone
([Resolved #368 and #470](../../appendix/resolved/archived-map-counts.md)). **X19 reported on 2026-11-07** ([its record](the-edges.md)), and its box is green. The user decided from it
([the decisions](contract.md#x19-measured-the-edges-decided-with-the-user-2026-11-07)) that no partition may fail or
go missing from a scan: M24 splits a sorted partition too large for a page across pages, and three pieces of work
land before it, on [the work beside the gates](#the-work-beside-the-gates). A listing's fields kept apart is
required before M26. **M24 was delivered on 2026-11-14**, once
[the confirmation](link-pace.md#the-confirmation) held its exit's resident half at the default share on item 392's fix,
with the scan's twin in every round. Every box of [Finishing M24](#finishing-m24) is green, and M25 is next.
Q38, which copies a scan reads and how its levels are served, ~~is the one question left before it~~ was the one
question left before it, **settled on 2026-11-14**. Its levels and which copies may be read at all are settled by
design. The user asked to have measured which of a tablet's voter copies a scan prefers, followers then leaders
against every voter alike: spike [X38](spikes.md#x38-which-copies-a-scan-reads-two-ways), drawn before Q38 on the
gates' diagram. It read the two as alike, and the rule gave the tie to followers then leaders
([its record](copies-two-ways.md)). Its control ran the bench's rotated driver at the same commit and found what both
options share, dealing and taking, worth 5.1 times beside the cell. It also found that walks of one tablet at a time,
asked in no key order, read their map ahead for nothing: [O181](../../appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss),
which is optional and drawn under *Found on the way*, and built on 2026-11-30
([its record](map-ahead-own-tablets.md)). Nothing is left open before M25. ~~**M25 is under way since
2026-11-15**, drawn down to its steps under [Finishing M25](#finishing-m25).~~ **M25 was delivered on 2026-11-16**, once
its exit's rounds, run again on item 423's fix, held W7 as they had held it before
([the record](m25-exit.md#the-rounds-again-on-item-423s-fix)). Every box of [Finishing M25](#finishing-m25) is green.
Next come X21, which prices declared order for M27, and a listing's fields kept apart, which M26 requires. The three
pieces of work after M25 sit beside them. **A listing's fields are kept apart since 2026-11-17** ([F155](../../features/listing-fields-apart.md)), its box
green: a merge writes a fields record beside each row of inline objects and a walk of fields alone reads it, behind
wire 19. Items 424 to 426, three defects of inline objects found on the way, were reproduced and fixed first, and
item 427 filed; all four are the object storage plan's. Its lab run listed a bucket of 16 KiB objects 2.7 times as
fast for fields alone on titan and found a put's cost within its ranges either side, and filed item 428, a slim
capture's size, under *Found on the way, any time*, fixed on 2026-12-08 by `bench slim --drop-scans`
([Resolved #428](../../appendix/resolved/slim-scan-figures.md)). M26 waits on nothing but M25 now, which is done. ~~**Aggregates
pushed to the shards are under way since 2026-11-17**~~ **Aggregates pushed to the shards are done** (2026-11-17,
[F156](../../features/shard-aggregates.md)), drawn down to their steps under
[Aggregates pushed to the shards](#aggregates-pushed-to-the-shards), with items 429 and 430, found and fixed on the
way. Its lab leg filed O187 under *Found on the way, any time*. ~~**Scan work on executors of its own is under way
since 2026-11-18**~~ **Scan work on executors of its own was measured and not taken** (2026-11-18,
[X42](scan-executors-priced.md)), Q37 asked again and settled on the shards, drawn under
[Scan work on executors of its own](#scan-work-on-executors-of-its-own); its figures are
[F157](../../features/scan-cpu-by-part.md), and it filed O188 and O189 under *Found on the way, any time*.
~~**M26 is under way since 2026-11-18**~~ **M26 was delivered on 2026-11-18**, its plan approved with the user the
same day and drawn down to its steps under [Finishing M26](#finishing-m26). **X21 reported on 2026-11-19**
([the record](declared-order-priced.md)), drawn under [Declared order, priced](#declared-order-priced), and Q40 was
settled on it with the user: M27 waits on nothing now but its own first step, the order index redesigned.

**The diagrams are views of one graph** since 2026-11-16. ~~Each was a mermaid flowchart, every box drawn again
on each diagram that showed it and on the whole plan, and kept in step by hand.~~ Each piece of work is a node
written once, in the frontmatter of a file under `plan/` beside this page, and every diagram on this page, on
[W1](prerequisites.md#the-order) and on [W42](scan-speed.md#the-order) is a [reef](whole-plan.md) view of part of
that one graph, so no two of them can disagree. [The whole plan, full width](whole-plan.md) draws all of it.

**How to read them.**

- An arrow points from a piece of work to what requires it. Things on one level, with no arrow
  between them, can be done in parallel.
- A green box ~~with a ✅~~ is done. A box with a blue border is ready: everything it and its groups
  need is done, so it can start now.
- A box ~~titled *(optional)*,~~ with a dashed border is optional: it can be left out without anything built
  having to change; a dashed arrow means *helps*, not *requires*. Each one's reason is on the page that
  lists it.
- A box with ▸ is a group, with how many of its boxes are done: ▸ opens it, and an arrow to a group
  reaches every box in it. A view of one part draws that part's group open and its neighbours faded
  around it.
- Click a box for its page, what it needs and what needs it. Hover lights everything upstream and
  downstream, `/` searches by number or title, and *Full page* opens the whole plan.
- A box beside a gate lands no later than the start of that gate, and nothing stops it landing
  sooner ([W1](prerequisites.md#the-order)).
- A box named for an item or an O number is a defect or an optimization found on the way, drawn
  where it belongs: before what it blocks, after what it is scheduled after, or under *Found on the
  way, any time* when no gate waits on it.

The full list of what each gate requires is on [the milestones page](milestones.md#the-gates-at-a-glance);
the diagrams draw an arrow only where no longer path already implies it.

**Wrapping up, since 2026-12-28.** Decided with the user before moving on to the filesystem plan: what ScanSupport
must still fix before it merges is drawn in [Before the merge](#before-the-merge), beside M27's delivery (done 2026-12-30). Everything
else left open, the optimizations, the defects no gate needs and the later features, the ordered listing among them,
was carried to the filesystem plan, after its gates; that section lists where each went. Each node keeps its number,
its page and its history.

## Before the first gate

~~Everything in the first box can start now. The spikes after it wait on X16's baseline, which says
which part of the walk hurts a foreground first.~~ The work the plan began with is one group, and all of it
is done: the contract, W1's rows, a group of their own inside it, and the first spikes. The spikes after
X16 waited on its baseline, which says which part of the walk hurts a foreground first.

```reef
focus = "first-gate"
direction = "LR"
expand = ["w1"]
page = "whole-plan.md"
```

The two W1 rows and X37 that [W42](scan-speed.md) added feed M23, on the second diagram. X20 feeds no
gate. It read ScyllaDB's scan path at a pinned release and ran a ScyllaDB on the lab
beside X16's foreground; [W3](prior-art.md) marks what it confirmed, and W13 records its run as
evidence for Q33, Q34 and Q37 ([the record](contract.md#x20-run-evidence-for-q33-q34-and-q37-none-settled-2026-10-29)).

## The gates

Every group is closed here, so the gates and the questions that close them stand out; ▸ opens one.

```reef
root = "scans-plan"
expand = "none"
page = "whole-plan.md"
```

The chain is the claim [the milestones page](milestones.md#the-order-is-a-claim) argues for: the engine
before the wire, one node before a cluster, scans before a listing, the listing before ordered scans,
ordered scans before the ordered listing. Two of its places are convenience: M26 needs M25 and nothing
after it, and M27 can start beside M26 once X21 reports, which the diagram draws as the siblings they
are. ~~The rest of the optional work, a stepped-keys helper, scan work on executors of its own, the next
cursor sent ahead of a page's rows and a count of scans a principal, is on the milestones page; it
changes no box here.~~ The work that was optional, any time, is planned since 2026-10-31 and drawn
below, beside the gates it follows.

## Finishing M23

~~M23's box on the diagram above stays open until the work drawn here is done.~~ The work drawn here is done, and M23's box on the diagram above is green since 2026-11-04 ([the decisions](m23-exit.md#decided-with-the-user-2026-11-04)). Its seven steps are built,
and its exit ran on the lab on 2026-10-31. The exit's quick passes found four things, fixed before its
rounds; the rounds left four clauses to the user, decided the same day
([the decisions](m23-exit.md#decided-with-the-user-2026-10-31)). Two of those decisions leave work in
M23: item 350, attributed and then fixed, and a cell whose own feed does not wrap inside an arm. The
cell is built since 2026-11-01 ([its record](m23-exit.md#the-cell-for-the-rounds-again)): 1,100,000
rows, and the nodes at 6 GiB, decided with the user, since a cell that never wraps keeps every row it
inserts. Its check round found that the wrap was not what changed the cell's inserts: they fall about
75 s into every arm, wrap or not, scan or not
([item 351](../../appendix/resolved/the-cells-fall-is-the-drives.md)).
Item 351 is M23's, decided with the user the same day, and is found and fixed before the rounds again.
~~It is~~ It was the lab's 970 EVOs: about 75 s into the cell's synced writes their flush goes from
0.82 ms to 2.83 ms and stays until they rest, and fio alone does the same with no Shoal unit up. So
the rounds again warm every cell arm 100 s before it measures, decided with the user on 2026-11-01
([Resolved #351](../../appendix/resolved/the-cells-fall-is-the-drives.md)). The exit's rounds are then
run again, a control beside them, and the insert and step clauses read on those rounds. The other two clauses are read on the evidence there is: W12's cost above the idle node,
and W12's rate as the share's.

The rounds again ran on 2026-11-03 at `29db1304`, with every fix above
([their record](m23-exit.md#the-rounds-again)). There were eight rounds and four control rounds, one
after every two, decided with the user the same day. A control round is the cell alone in a
`Keyword` capture's place, for longer than any whole scan, read a second at a time beside the scan
arms. Their box is green. They leave a box after it, the read and step clauses decided with the
user, before M23 closes:

- **The insert clause held** over the whole arm, 1.04 times beside `Big` and 1.00 beside `Keyword`.
  The control's inserts rose as far.
- **The read clause beside `Big` missed**, 1.14 times [1.10, 1.17], where the first exit read 1.07.
  The cell alone over the same seconds fell, so the rise ~~is~~ looked like the scan's. The scan did not get dearer:
  the cell reads about half a millisecond faster without it since `fd756814`, and its p99 beside the
  scan stayed at 5.8 ms
  ([item 359](../../appendix/resolved/the-cells-own-climb.md)).
- **The step clause missed**, on the remainders the user has placed after M23: europa's `Keyword`
  encode steps (Resolved #350's), `Big`'s long captures (O154's) and steps past 100 µs by the wall
  alone (O147's), at the confirmation runs' rates.

~~Whether item 359 is M23's, or W7's read clause is restated for a scan as decision 1(c) of M23's plan
allows, is the user's to decide ([the record](m23-exit.md#for-the-user-to-decide-1)), and so is
whether the step clause is read as met with those remainders apart.~~ Item 359's runs (2026-11-04)
showed the 1.14 is the cell's own climb: the arm with its scan paced to almost nothing rose as far.
So the user decided the same day ([the decisions](m23-exit.md#decided-with-the-user-2026-11-04)):
- item 359 is resolved as not the scan's;
- the read clause is held, judged against that twin;
- the step clause is met, its remainders apart, each after M23.

M23 closes, and its box is green on every diagram of this plan.

```reef
focus = "m23steps"
direction = "LR"
page = "whole-plan.md"
```

Counting a loop's steps by kind, a page's capture apart from an encode step, with each step's bytes,
rows and own cpu beside its wall time, ~~comes~~ came first: item 350 is not yet reproduced, and its three
candidates need different fixes. It is done since 2026-11-01
([F130](../../features/loop-steps-by-kind.md)): a node counts each kind's steps past 100 µs by the
wall and on their own cpu, and what a long step held, and `m23-report.py` prints them by arm and
member. Item 350's lab run reads them first, decided with the user the same day. That run (2026-11-01, four of the
exit's rounds) named item 350's steps as encode steps, held on their own cpu with three to five times
the rows of their arm's steps, and a piece's copy now ends at a deadline
([Resolved #350](../../appendix/resolved/encode-copy-deadline.md)). ~~Its box turns green once the same
rounds on the fixed build confirm it.~~ The same rounds on the fixed build confirmed it: `Keyword`'s
long steps hold 1.3 to 3.5 times their arm's rows where they held 3 to 6.5, and on the Zen1 hosts they pass
100 µs as often as the light steps every arm holds. The run also found those light steps past 100 µs
that F130 counts as their own cpu, on kernels that charge a cpu's interrupts to the thread it
interrupts
([item 353](../../appendix/resolved/capture-allocations.md)),
~~drawn under what was found on the way until it is decided whether it is M23's~~ and the user decided
the same day that it is M23's to attribute before the rounds again, so the step clause is read knowing
whether a step's own cpu is its work; a fix waits for what that shows. It is attributed since
2026-11-02, and its box is green: on the shard whose cpu took every NIC
interrupt the light steps passed 100 µs as often as on the others, moving the NIC changed nothing, they
followed no softirq, almost none faulted, and `Big`'s captures passed thirty times as often as `Keyword`'s
on the same cpus at about the same length. They are the steps' own work, `Big`'s long captures in the part
of a capture past its keys
([item 353](../../appendix/resolved/capture-allocations.md)).
The user decided the same day that its fix is M23's, before the rounds again: a capture timed by its
parts to name the one that holds a long `Big` capture, then that part bounded, as items 347 and 350
bounded an encode step; the rare long encode steps, about once in 10,000, are read by the step clause as
the steps' own. Since 2026-11-02 a capture is timed by its parts, each by the wall
([F130](../../features/loop-steps-by-kind.md), extended), and ~~six of the exit's rounds on that build name
the part; its bound follows from what they name, decided with the user the same day, and its box turns
green once six more rounds on the fixed build confirm it~~ six of the exit's rounds on that build named
no part: each long capture held one part 100 to 300 µs, whichever ran when an event of its own size
came. Two rounds with the allocator's hand-back of freed pages off halved them, the plan's nearly all
gone, so every node's unit now runs mimalloc's purge at 100 ms, and the view's own parts are timed for
the rest, decided with the user the same day. ~~Two rounds on that build name the view's, six more
confirm it, and its box turns green then.~~ Two rounds on that build found the 100 ms delay moved the
plan's half little and the view's held by its delta's copy, its allocations' and not its work's, so a
capture now allocates each of its collections once at its size, decided with the user the same day;
~~two rounds show whether its long captures fall, six more confirm it, and its box turns green then~~
six rounds on that build confirmed it, and its box is green
([Resolved #353](../../appendix/resolved/capture-allocations.md)): the Zen1 hosts' long `Big` captures
fell from 21.8 to 11.4 a 10,000, the plan's from 9.1 to 2.1. The rest, inside the view's few
allocations left, the step clause reads as the steps' own, and O154 is filed for them. The step clause is
read on a step's own work, and a step past 100 µs by the wall alone is named as O147's, which follows
M23. Items 348 and 349, also found by the
exit's rounds, are not M23's: each was the same before M23. Item 349 is drawn below, ~~and~~ fixed since 2026-11-05
([Resolved #349](../../appendix/resolved/shed-pages-logged-quietly.md)), and item 348,
the object store's, on [its plan's diagram](../../object-storage/whats-left-todo.md#the-gates).

## Finishing M24

M24's plan was agreed with the user on 2026-11-10. Three things were decided with it:

- **The lab exit is part of the gate**: M24 is built, its exit run on the lab, and only then marked
  delivered, as M23 was.
- **`all` includes `scan`**, which settles [Q39](contract.md#questions-to-answer) ahead of M25, since
  M24 reads the `scan` privilege from a standalone node's file and has to say what `all` means there.
- **M24 is built in steps, a feature page and a commit each**, drawn here in the order they are built.

Each step lands with its acceptance rows passing. The frames come first, since every later step speaks
them; the page over a shard's tablets, with its bounds, and then the split of a sorted partition across
pages, are the engine's half and are proven in process before anything is on a wire; the answer in rows follows
it, then the page served to a connection, the client's driver, and what a caller sees: SHQL's `SCAN`,
`shoalctl`'s paging, the bench's client scan and the example. The exit is a workspace run and its
counts, a security review of the gate's changes, the reference cell before and after on a Zen1 host,
and the budget beside a client's scan over the wire to a standalone node on the lab
([the milestones page](milestones.md#m24-scans-on-one-node) has its evidence).

The frames are built since 2026-11-10 ([F140](../../features/scan-frames.md)), and their box is green:
`ScanPage`, `ScanAnswer` and the resume token as bytes in `shoal-proto`, the three refusal codes, the
capability bit, and `scan` as a privilege `read` never implies. Nothing sends one yet.

The second step was cut in two as it was built, and the steps after it renumbered: the page and its
bounds first, then the split of a sorted partition too large for a page, which changes the walk of one
tablet where the page does not. **The page is built** since 2026-11-10
([F141](../../features/scan-pages-over-tablets.md)), its box green: a page over the tablets of one
executor, read in ascending order until its rows, its answer bytes, its work, its deadline or the end
of its tablets, a tablet another executor hosts refused `HostedElsewhere`, a tablet that holds nothing
skipped on the loop, and its progress one key. It is a task over M23's walk of one tablet, admitted
once.

**The split is built** the same day ([F142](../../features/split-partitions.md)), its box green: a page
judges each partition before it reads it, ends before one that does not fit what it has left, and hands
a sorted partition that fits no page out part way, cut after a record of its archive or a piece of it
in memory. Its answer's position is the last sort key handed out, and the next page goes on from that
row, each record read once. [O172](../../appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page),
found building it, is drawn under *Found on the way, any time*: a partition under a resident overlay,
or fragments, still reads more than its page. It is optional and before no gate. It was applied on
2026-11-30: such a page reads a window of its archive with the overlay's rows within it, and only the fragments
that meet the window; building it found [item 476](../../appendix/resolved/overlay-judged-with-its-archive.md),
an overlay judged by its rows alone, fixed with it.

**The answer in rows is built** the same day ([F143](../../features/scan-rows.md)), its box green: a
page's rows held to the scan's filter and built as its projection on the shard, in chunks of a get's
answer, and `MovieScan` generated beside each get. A page's bytes are then its rows' and its work what
it read, so a filter that keeps little ends its page at its work.

**The page on the wire is built** ([F144](../../features/scan-pages-on-the-wire.md)), its box green: a
standalone node grants scans beside streams and cancels, judges a page and refuses by name what it will
not serve, streams its answer from the buffers the page was read into with the page's draw held until
its last frame is written, and stops a cancelled page at its next step.
[Item 380](../../appendix/known-issues.md), found building it, is drawn under *Found on the way, any
time*: an answer queued to a client that never reads holds its draw until that client's connection ends.
It blocks no gate; a count of scans a principal, after M24, is the larger half of its cure.

**The client's driver is built** ([F145](../../features/scan-driver.md)), its box green:
`client.scan(MovieScan::new())` reads a table whole from a standalone node, its streams learned from
the pages' own `HostedElsewhere` refusals, its rows handed on only once a page's answer is whole and
held to its page, a shed or cut page asked again under a fresh id, a resume token over exactly the pages
handed out, and `split(n)`. Its acceptance row for P24 found
[item 381](../../appendix/resolved/empty-get-refused.md), fixed with it and drawn green under *Found on
the way*: a get that named no key was never answered at all, where the contract had called it refused.

**SHQL's `SCAN`, shoalctl's paging, the bench's client scan and the example are built**
([F146](../../features/shql-scan.md)), its box green, and with it every build step of M24. What is
left is the gate's exit: the workspace run, the reviews, the query path's before and after on a Zen1
host, and the lab exit.

**The workspace run, the counts and the review are done** since 2026-11-12, their box green. Every
check and feature build of the runbook passed. The workspace run (ws22) ran 3,200 tests: 3,198
passed, and two of `shoaladm`'s unit tests failed on an expectation F140 had made stale, `read,
write` being every privilege, corrected; nothing failed under load. The gate's changes, some 12,400
lines of Rust over `f604062c`, were then read by two readers given the diff and not each other's
conclusions, one for what a client, a node and a token can do to each other, one for stability and
cost, and every finding was checked against the source before anything was done with it. Neither
found a memory safety defect, a way round the `scan` privilege or a panic a frame can reach: every
count is capped before anything is sized by it, a spec and every chunk are validated before they are
read, the refusals keep their order, a cluster node grants no scans, and a get's path gained one
compare.

Four defects were found, each reproduced by a test before it was fixed, drawn green under *Found on
the way*:

- [Item 382](../../appendix/resolved/dropped-rows-stepped.md): a scan in rows held its shard for
  every row its filter dropped, since only the chunks it wrote were counted into its steps.
- [Item 383](../../appendix/resolved/stalled-page-answered.md): a page given up for making no
  progress was never answered, its `Timeout` dropped as a cancelled page's answer is.
- [Item 384](../../appendix/resolved/scan-patience-counts-its-own-wait.md): a scan's patience
  counted the time its caller took between pages, so a paused scan ended at its next shed page.
- [Item 385](../../appendix/resolved/position-search-bounded.md): a page looking for its position
  after a merge, or from a position a client changed, read the whole partition outside its work.

Four more are filed and drawn, none of them before M24: [item 386](../../appendix/resolved/scan-pages-held-to-the-bound.md), a
scan asking more pages of a connection than its node serves there, on a node of more than a few
executors, whose cure is a choice of what that bound means and is the user's; [item 387](../../appendix/resolved/reached-never-in-a-refused-tablet.md), a page that
refuses a tablet part way answering a key its own client refuses, which no standalone node produces
and which is drawn before M25; [item 388](../../appendix/resolved/scan-body-held-to-its-page.md), a
client allocating a page's body before its answer is held to the page that asked it; and [item 389](../../appendix/resolved/rows-page-shed-answers-what-it-covered.md), a page in rows shed at a chunk refused whole. Five
optimizations, [O173](../../appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)
to O177, are optional and before no gate. The three tests the fixes added take the count to 3,203.

**The reference cell before and after is done** since 2026-11-12, its box green
([F144's page](../../features/scan-pages-on-the-wire.md#the-reference-cell-before-and-after-m24) has
its table). The grid's reference cell on titan, the commit before M24's first against M24 as built,
eight rounds with the first side alternating: every figure within, the cell's rate 8,087 operations a
second before and 8,064 after. The same cell reading alone and the storage-free control were run
beside it, since the cell's writes wait on a sync that would hide a small cost a query; both within,
the reads-only arm over twenty-four rounds once its first eight left its mean 2.8% apart inside
overlapping ranges. M24's comparison in the read relay and its arm in the loop's dispatch cost a query
nothing these arms can see, and nothing was filed. ~~What is left of the gate is the lab exit.~~

**The exit's rounds on the lab are run** since 2026-11-12, their box green ([M24's exit](m24-exit.md)).
Eight rounds of a client's scan over the wire to a standalone node on titan, the reference cell on the
scan's own client on europa, every scan handing out every row once. Beside a scan of archived rows the
budget held, in rows, in partitions, filtered and projected. **Beside a scan of resident rows it
missed**: nothing paces a resident row, the scan filled the gigabit link, and the cell's read p99 rose
3.5 times and its insert p99 1.63 times.
[Item 390](../../appendix/resolved/resident-scan-fills-the-link.md) is that
miss, drawn between the exit and the gate: **M24 is not marked delivered until the user decides what
the budget asks of a link**. The exit also priced [item 386](../../appendix/resolved/scan-pages-held-to-the-bound.md), a page shed
for nearly every page answered at the client's defaults on five shards, and found
[O178](../../appendix/optimizations.md#o178-a-clients-connection-probes-three-in-a-hundred-of-its-small-answers-for-a-loss-that-did-not-happen),
a client's connection probing its small answers for a loss that did not happen, optional and drawn under
*Found on the way*. Its node and driver add seven tests, which takes the count to 3,210.

**Item 390's cure is built and swept** since 2026-11-13, both boxes green. The user chose that the node paces a
scan's answers to a share of its link's speed ([F147](../../features/scan-link-pace.md)). [The sweep](link-pace.md#the-sweep)
on the exit's resident arm found the pace taking off what the link added: at a quarter of the link and under,
the cell's read median is its own, its read p99 falls from 3.33 to about 2 times, and its insert p99 from 1.59 to
1.16. No share holds the budget, though. A resident scan costs the reads beside it ~~on its node~~ about 0.4 ms at p99 at
any rate, beside another client's cell too, and more beside scans that send almost nothing:
[item 391](../../appendix/resolved/paced-scan-reads-and-inserts.md),
drawn before the gate. **Decided with the user the same day**: item 390 is resolved as the link's part, its box green,
item 391 is chased next and M24 waits on it, and the share stays at 25%
([the decisions](link-pace.md#decided-with-the-user-2026-11-13)). F147's fourteen tests take the count to 3,224, every one passing in a workspace run.
Chasing item 391's insert part found its cause, [item 392](../../appendix/resolved/scan-map-reads-paced-and-read-ahead.md):
a scan's walk reads its table's archive map from the device on every page, unpaced and uncounted, even over resident
rows, beside the intent logs' fdatasyncs ([the record](link-pace.md#a-scans-walk-reads-the-map-from-the-device)), drawn
before item 391; and [O179](../../appendix/optimizations.md#o179-a-shard-holds-its-cpu-through-its-eevdf-slice-while-the-io-wq-worker-running-its-fdatasync-waits),
a shard holding its cpu through its scheduler slice while the worker running its fdatasync waits, optional and drawn
under *Found on the way*. **Item 392 is fixed** (2026-11-14), its box green: a spike that served the map from memory showed
it the insert part, and decided with the user a walk's cursors now read the map sixteen pages ahead into a scans' cache of
its own, each read of a scan's page drawn from its budget and paced by its device. ~~Item 391 waits on the lab's rounds
with the fix, and O179 is measured again after them.~~ **The lab's rounds with the fix** (2026-11-14,
[the record](link-pace.md#the-fix-on-the-lab)) held the cell's inserts at 1.01 to 1.04 times their own second by second
beside the 25% scan, and its reads, set beside the scan's twin in the same rounds, rose as a paced bulk flow of the scan's
rate with no Shoal in it raises them, within its spread ([the twin](link-pace.md#the-read-part-beside-its-twin)). What is
left before the gate is [the confirmation](link-pace.md#the-confirmation): M24's exit's resident half again at the default
on the fix's node, eight rounds with the twin in each, which item 391 is resolved or kept open on. ~~O179 is measured again
after it.~~ **The confirmation ran on 2026-11-14** ([its record](link-pace.md#the-confirmation)), and its box is green:
eight rounds, every scan whole. Beside every resident scan the cell's inserts held the budget at the median, 1.00 to
1.04 times, and its reads overlapped the twin's. The archived half held as at the exit. So
[item 391](../../appendix/resolved/paced-scan-reads-and-inserts.md) is resolved, its box green, and **M24 is
delivered** (2026-11-14), its box green, as decided with the user: the read clause against the twin, and the step clause
with its remainder apart. That remainder is
[O180](../../appendix/optimizations.md#o180-a-paced-resident-scans-encode-steps-run-past-their-bound-on-their-own-cpu-about-once-in-ninety):
a paced resident scan's encode steps pass 100 µs on their own cpu about once in ninety. It is optional, drawn after
M24, and the confirmation adds no tests.
O179's slice was measured again after the confirmation (2026-11-14, [the record](link-pace.md#the-slice-again-after-item-392)),
four rounds as decided with the user: with item 392 fixed it still took the io-wq workers' long waits away, 9.8 a second
to 0.2, but the cell's inserts held at either slice, the ranges overlapping, and a scan's steps were as many. It is
measured and not taken, and its box is green.
O178 was measured on 2026-11-30 ([the record](link-pace.md#the-clients-minimum-o178)), four rounds of the cell alone.
- A client's connection at the 5 ms floor has its answers probed for the client's 40 ms delayed acknowledgement, and
  has the node acknowledging early: about 490 segments a second, the probes 14.5 of them.
- Any floor of 20 ms or more ends both, and a client acknowledging at once ends the probes for 2,400 segments more.
- No arm moved the cell's p99.

It is measured and not taken, the floor kept for a lost answer's short wait, and its box is green.

O180 was placed on 2026-11-30 ([the record](link-pace.md#the-encode-steps-long-tail-o180)), in two runs on titan.
- With the allocator never purging, a paced scan's encode steps still passed 100 µs on their own cpu as often as at
  the default, so the purge is not what holds them.
- A trace that took each long step apart found the paced scan's extra ones to be the kernel's work inside them. Most
  were the paced sockets' sends, which TCP's pacing timer makes on the shard's cpu that armed it, a packet at a time on
  titan's NIC. The rest were the purge's `madvise` and faults. Their own work held fewer of them than an unpaced
  scan's.

It is kept apart as decided with the user, and its box is green. The purge's part is filed as
[O202](../../appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps), ~~optional, any time~~
applied on 2026-12-13: an encode step's copies drawn from room its shard keeps. On titan a paced scan's long encode
steps fell to a tenth and every row's step cost a quarter less; what its shards still purge is
[O230](../../appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps),
~~optional, any time~~ applied on 2026-12-24: a page in rows' chunk roots kept by their shard's thread, after which a
paced scan's shards purge and fault less often than beside an unpaced one.

```reef
focus = "m24steps"
direction = "LR"
page = "whole-plan.md"
```

## Finishing After M24

The *After M24* box was taken up on 2026-11-15, the user asking for every row of it, each marked done and committed as
it lands. Four things were decided with its plan:

- **Three rows are measured before they are kept**: the next cursor sent ahead, which W4 left "priced on M24's
  streams"; saved positions, W5's optional row; and a scan's connection handed to its executor, which W6 left
  "measured first". Each has a rule written before its run, on [the spikes page](spikes.md) as
  [X39](spikes.md#x39-the-next-cursor-sent-ahead-priced), [X40](spikes.md#x40-saved-positions-between-pages-priced)
  and [X41](spikes.md#x41-a-scan-answers-hop-between-shards-priced). A row that does not pay is recorded as measured
  and not taken, its change reverted and its box green, as O152, O153 and O179 were.
- **Item 386's cure is the client's**: it holds its pages in flight on a connection to what its node serves there,
  and opens more connections for a scan that wants more.
- **A count of scans a principal is a fair share when contended.** A shard holds each principal to an equal share of
  its scan class only while another principal was shed there, so a lone tenant keeps the whole class; and one
  principal's answered and unwritten pages may hold at most half its node's scan budget. A node that authenticates
  nobody has one principal.
- **The found items on these paths are fixed with them**: items 380, 386, 387, 388 and 389, each reproduced by a test
  first. Items 386 and 388 come before the cursor sent ahead, which raises a stream's pages in flight, and item 380
  lands with the count a principal, the larger half of its cure.

The steps are drawn in the order they are built. Only these arrows are needs: the cursor sent ahead needs items 386
and 388, each measured row needs its spike, and item 380's cure needs the count a principal. Items 380, 386, 388 and
389 leave *Found on the way* for their places among these steps, on this page's diagrams and the whole plan's; item
387 is drawn before M25 too, which it was filed against. The exit is a workspace run and its counts, a security
review of the changes, and the reference cell before and after on a Zen1 host, since items 380 and 386 touch a
connection's write relay.

**Item 388 is fixed** (2026-11-15), its box green ([Resolved #388](../../appendix/resolved/scan-body-held-to-its-page.md)):
a page's slot carries its page's body bound, which the client's reader holds a declared body to before it allocates
a byte of it, so a node can no longer make a client reserve more for a page than the page could have been answered
with. Its reproduction is the count's one more test. Its rest, found by the plan's review the same day, is fixed
too: an answer of another kind under a page's id is drained unassembled and refused by name, where it had been
allocated up to a gibibyte, and a page's body is reserved no further than twice its answer bytes before its bytes
arrive. Its two tests take the count to 3,248.

**Item 386 is fixed** (2026-11-15), its box green ([Resolved #386](../../appendix/resolved/scan-pages-held-to-the-bound.md)),
the user's choice of cure: the client holds its pages in flight on each connection to its node's eight. A page takes a
place on a connection with room before it is written, the reader gives the place back as it delivers the answer, so a
paused scan holds none its answers have left, and a scan's pages have connections of their own, eight unless set. A lone
scan on six executors that had 48 pages shed in 350 now has none. Its two tests took the count to 3,246.

**Item 387 is fixed** (2026-11-15), its box green ([Resolved #387](../../appendix/resolved/reached-never-in-a-refused-tablet.md)):
a page's progress goes no further than the last of its tablets it did not refuse, and a node holds every answer to its
page as its client will before it sends it, so a cluster's copy that refuses a tablet where it stands, from M25, ends its
scan by that refusal's own code. A test fault that refuses a hosted tablet reproduced it on a standalone node. Its two
tests take the count to 3,250.

**Item 389 is fixed** (2026-11-15), its box green ([Resolved #389](../../appendix/resolved/rows-page-shed-answers-what-it-covered.md)):
a page in rows marks where its body holds each partition whole, and a chunk the scan budget sheds cuts the body back to
the last mark, its draws given back, the page ending short there by its budget, refused only if it covered nothing. Its
test takes the count to 3,251.

**The count a principal is built** (2026-11-15), [F148](../../features/scan-shares.md), its box green, and with it
**item 380 is fixed** ([Resolved #380](../../appendix/resolved/unread-scan-answers-bounded.md)), its box green too.
Item 380 came in three parts: a connection owes at most eight pages until their answers are written, a cancel or its
end giving their places back; a write relay whose client takes nothing stands aside on its link after a second and
ends its connection after `scans.stall_after` (30 s), and one that ends for any reason shuts its read side, so a
connection its node ended holds nothing; and one principal's unwritten answers hold at most half the scan budget, a
page past it shed by name before it draws. A shard's scan class is shared fairly among the principals that contend
for it, a page giving its free place way to another principal waiting with no more places, the longest waiting
first, so a lone tenant keeps the whole class and three on a class of two take turns. Every part was reproduced by a
test first; the count is 3,263.

**The helper stepping through keys is built** (2026-11-15), [F149](../../features/key-steps.md), its box
green: `client.step_keys` cuts a caller's keys into steps of 64, each one get its closure makes, four in flight,
and hands each key back in the caller's order with its own rows, read in place from its step's answer. An answer
whose index does not describe its rows is refused, a refused step ends it by name, and dropping it cancels its
steps. It reads about eighty times a get a key's rate on a node in process. The count is 3,271.

**X39 is reported and the next cursor sent ahead is measured, not taken** (2026-11-15,
[the record](cursor-sent-ahead.md)), both boxes green. Its pre-check, a scan alone at one and two streams a shard,
found one stream 0.5% slower resident, the ranges disjoint, and as fast archived, so the ahead was built behind a
setting and run side against side. One stream a shard with it read as fast as two without it, both ways, but the
cell beside it read 1.06 times slower at the p99 second by second, disjoint, and at two streams it bought nothing.
Its client half is reverted. What one stream a shard is worth without it is filed as
[O182](../../appendix/optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard), optional, under
*Found on the way*.

O182 was measured on 2026-12-01 ([the record](one-stream-a-shard.md)) by a rule written before the rounds, and
taken: a client's scan now asks one page at a time of each executor unless it names more.
- **On titan's node**, six rounds: a scan alone at one stream a shard was as fast as at two, resident and archived.
  The cell beside it was no worse by a disjoint range, though its reads lean higher by their medians, partly by the
  order the cells ran in.
- **On the lab's cluster**, M23's Big rounds through client pages, four a side: Big alone read 1.26 times as many
  partitions a second, and a whole scan beside the cell took 0.66 of the time, the cell unmoved. Europa answered 0.62
  of the pages rather than 0.43, which O187 now carries.

**O187 was found and taken** on 2026-12-03 ([the record](batch-by-reach.md)), its box green. O182's own captures,
read member by member every 2 s, showed europa at its byte ceiling whenever it read, at one stream a shard and at
two. Then it stood idle for each scan's tail, 29.6 s a minute of Big alone at two streams and 17.2 at one, while the
Zen1 members read the 64 tablets a stream their pages held, out of every stealer's reach. A cluster scan's stream now
asks twice the tablets its last page read into, 4 to 64. On M23's Big rounds, four a side by a rule written before
them, Big alone read 1.31 times as many partitions a second and a whole scan beside the cell took 0.49 of the time,
the cell unmoved. Europa answered 0.72 of the pages and stood idle for none of a scan. Two optimizations were found
on the way and wait beside the rest: O208, europa's byte ceiling, one figure for every device; and O209, a smaller
batch reading less of a Zen1 member's map ahead, 2.2% of its partitions a second. **O208 was applied on 2026-12-14**
([the record](../../../../shoal-spike-scan/results/o208/README.md)): a device's ceiling follows what the kernel says of
its disk, 256 MiB a solid state one and 100 MiB a rotational one, and on the same Big rounds europa read at its share,
117 MiB a second, Big alone 1.130 times as fast, the cell's p99s beside the scan overlapping. **O209 was applied on
2026-12-15** ([the record](batch-near-in-key.md)): a stream takes its batch past its first tablet nearest in key
order within its own lane, so a node's reads of a page's map and records run on into its next tablets. On the same
rounds the Zen1 members read Big alone 1.070 times as fast, Big alone over its arm went 1.044 times as fast and Keyword
alone 1.25 times, the cell's p99s overlapping. Most of it was records read on into a page's next tablets, part of what
O213 was filed for. **O213 was applied on 2026-12-17** ([the record](deal-in-runs.md)): a cluster scan deals its tablets to lanes
in runs along each member's slot, passing over those it leads. On M26's cluster the Zen1 hosts listed `Inline` alone
at 0.81 of the device bytes an entry and 1.24 times as fast. On M23's Big rounds they read Big alone 1.096 times as
fast and a whole scan beside the cell took 0.938 of the time, the cell's p99s and every member's dry seconds
overlapping. O237 was found on the way: Keyword's pages drop three times the records their runs read on into.

**X40 is reported and saved positions are built** (2026-11-15, [the record](saved-positions-priced.md),
[F150](../../features/saved-positions.md)), both boxes green. At the depth a lab-sized node holds of the smallest
rows, 62,914 partitions a tablet, a planned page's pass over its tablet's resident keys held its loop up to 840 µs
and was 55% of its time on its shard, past both of the rule's bounds. A page that passes over its tablet now saves
its range's keys under the tablet's stamp, and the page after it takes its keys from them, sorting a bucket at a
time: every page after the second finds its keys in about 7 µs, and the pass is 7.8% of the pages' time. A key added
to the tablet moves its stamp. The count is 3,277.

**X41 is reported and the hand-off is measured, not taken** (2026-11-15, [the record](answer-hop-priced.md)), both
boxes green. Priced in process first, as the plan's review asked: a 4 MiB answer written after a hop to another
executor cost 1.06 times the cpu a gibibyte of one written where it was filled on europa and 1.07 times on titan,
0.07% of a Zen1 core at the default link share. The lab's spike build was not made.

**The exit is done** (2026-11-15), its box green, and with it the *After M24* box. A review of the changes by two
fresh readers, one of the client half and one of the node's, found seven defects, each reproduced by a test first and
fixed ([Resolved #394](../../appendix/resolved/scan-place-search-on-its-own.md) to
[#400](../../appendix/resolved/reused-channel-drained.md)): a paused scan held every other scan of its client from a
place, a crafted page made a saved position's search quadratic on its loop, a principal's burst passed its share of
the budget, a connection escaped the stall bound by blocking on another frame or by trickling, saved positions cost more
than their bound said, a body past its reservation grew to a power of two, and a reused channel could hand on its last
query's failure. It filed [item 401](../../appendix/resolved/anonymous-scan-share.md),
[item 402](../../appendix/resolved/uncancelled-page-place.md)
and [O183](../../appendix/optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs), under
*Found on the way* (items 401 and 402 among [M25's steps](#finishing-m25) since 2026-11-15). The workspace run found item 394's first fix wanting, a place found for a paused scan held by a
page never written, and a page's whole front is a task of its own since; finishing it filed
[item 403](../../appendix/resolved/torn-client-write.md),
drawn among M25's steps since 2026-11-15 and fixed as their first. The run again found F148's row asserting a share shed its premise did not need, which it changed, and F148's page
corrected its claim that a lone tenant's default scan holds a class against another: two asking as many pages take
turns without the share. Each run passed 3,283 of 3,284 ([Tests That Fail Under Load](../../appendix/flaky-tests.md#runs),
ws25 and ws26). The reference cell before and after on titan, `7f9f159f` against `168a1d75`, eight rounds of it, its
read-only twin and the ephemeral get, was within on every figure, the cell's operations 0.999 times
(`shoal-spike-scan/results/after24-ab/b07a2b9d/`). What came after it changes the client's scan pages, which none of
those arms asks, a test, and moves two of the client's bookkeeping steps into functions of their own, unchanged.

```reef
focus = "after24"
direction = "LR"
expand = ["review24"]
page = "whole-plan.md"
```

## Finishing M25

M25 was taken up on 2026-11-15, its plan approved the same day, the user asking for it built, marked done and
committed. Four things were decided with its plan:

- **A refusal carries no applied index.** Q38 had a copy behind a floor refuse "with its applied index", which no
  frame has a field for: the node counts the floor waits it gave up and logs the index, and no frame moves
  ([the amendments](contract.md#amended-at-m25s-plan-2026-11-15)).
- **The bench scans through client pages by default** on a cluster that activated the scans' wire version, its
  copies named by `--scan-copies followers|leaders|voters`, and a spec from before reads back as the admin walk, as a
  spec from before F74 reads back as routing by endpoints, so every capture taken before stays comparable.
- **The found items on M25's paths are fixed with it**, each reproduced by a test first: items 393 and 401 to 403,
  and item 404, filed by the plan: a bootstrap's seeded grants commit `scan` before the activation every other grant
  waits for.
- **M25 is delivered only once its lab exit is run**, as M24 was: the fixture's rows, a workspace run and a review,
  then the budget on the lab's three nodes and its record.

**Item 403 is fixed** (2026-11-15), its box green ([Resolved #403](../../appendix/resolved/torn-client-write.md)):
a write that stops part way through its bytes, dropped or failed, tears its connection, which then writes nothing more
and is never handed out again, so the rest of a cut frame is never read from the next. Its test takes the count to
3,285.

**F151 is built** (2026-11-15), its box green, and with it **item 404 is fixed**, its box green too
([F151](../../features/scan-wire-version.md), [Resolved #404](../../appendix/resolved/seeded-scan-grants.md)): the
scans' wire version is 18, a cluster's node grants a connection scans once it is activated, judged once a connection
at its accept, and refuses a page below it by name; `scan` is committed in a grant only from 18, at the proposal and
at every replica's apply, and a bootstrap's seeded grants are held to the same, `shoaladm`'s bootstrap granting again
what it held out. Every node paces a scan's answers to its link's share. Its five tests take the count to 3,290.

**F152 is built** (2026-11-15), its box green ([F152](../../features/cluster-scan-pages.md)): a cluster's node judges
every tablet of a client's page by its group before an empty one is finished, a voter's copy alone by its map and its
applied membership, reads each group at or past its floor and, at `Quorum`, past a barrier, and names each group and its
boundary. What has to be waited for is waited for off the loop before the page takes a place, every group at once, a
floor at most 250 ms, a floor far past the copy's log or a frozen copy refused at once, and the waiting pages bounded a
shard. Its five tests take the count to 3,295.

**Item 393 is fixed** (2026-11-15), its box green ([Resolved #393](../../appendix/resolved/learner-copy-get.md)): a
read whose copy here its map marks a move's learner is refused before anything waits, `Unavailable` to a client and
`StaleTopology` to a peer, F152's rule held for a get by the map's word alone, since a move's source its membership has
left is still read at `One` until the move publishes. A test fault that routes a learner's tablets to its own shard
reproduced it; the count is 3,296.

**The lanes are shared** (2026-11-15), their box green: X38's dealing and taking are one pure rule in `shoal-proto`
(`shared::scan_lanes`), generic over what a lane holds and seeded by its caller, which the bench's driver deals by
unchanged, its six tests passing as they were, and the client's driver will; a stream may be narrowed to the tablets its
executor hosts, and a third choice, leaders first, is what M25's exit sets beside followers. Its three tests, W6's
`a_member_out_of_tablets_takes_one_it_follows_before_one_it_leads` among them, take the count to 3,299.

**F152's review is done** (2026-11-15). A fresh reader of the node's page found six defects in its wait path, filed and
fixed together, their boxes green: one principal's waiting pages took every waiting place of a shard and a cancelled
page's wait held its place ([Resolved #405](../../appendix/resolved/scan-waits-shared.md)); a barrier's apply was waited
for to the page's deadline ([#406](../../appendix/resolved/scan-barrier-apply-bounded.md)); and a capture held to its need,
a moved tablet unseen, figures lost and a deadline started again after the wait
([#407](../../appendix/resolved/scan-wait-path.md)). The first two were reproduced, and their tests take the count to 3,301.

**F153 is built** (2026-11-15), both its boxes green ([F153](../../features/cluster-scan-driver.md)): a client routing by
topology knows its cluster at a scan's start, and its driver deals every tablet once to a voter copy's lane, followers
first, reads each member's executors by streams of their own, each stream taking from its own lane before any takes
from another's, keeps a floor a group from its answers and its caller's tokens, drops a page read below the floor held
at its ask, takes one barrier a group at `Quorum`, and sends every refusal to another copy, a newer map or a page of its
own, a member whose connections are lost suspended for two seconds. A client pinned to its endpoints is refused a
cluster's scan by name, and F145's standalone path and its tests are as they were. Its seventeen tests, twelve on the
driver's state and five through the fixture, take the count to 3,318. Its fixture rows found one defect of the driver
before it was committed: a stream looked at first took a small scan's every tablet from the lanes they were dealt to,
so a stream now takes from its own lane before any stream steals.

**Items 401 and 402 are fixed** (2026-11-15), their boxes green, each reproduced first: on a node that authenticates
nobody, what a connection's pages hold of the scan budget and of a shard's waiting places is counted by the connection,
so one slow reader holds its own share and no other client's ([Resolved #401](../../appendix/resolved/anonymous-scan-share.md)),
F148's two rows of a principal's share now run as one named principal across connections; and a client that sends no
cancels leaves an abandoned page's place to its reader, given back as its answer arrives or its connection ends, as its
node gives back its own ([Resolved #402](../../appendix/resolved/uncancelled-page-place.md)). Their tests take the count
to 3,320.

**F153's review is done** (2026-11-15). A fresh reader of the driver found eight defects, filed and fixed together as four
items, their boxes green, each reproduced by a test on the driver's state first: the scan's loop spun once a member's
suspension or a stream's wait had passed ([Resolved #408](../../appendix/resolved/cluster-scan-spin.md)); a tablet
refused `StaleTopology` or refused alone again was asked without end, refusals counted as progress, and a tablet put back
with no copy left was stranded ([#409](../../appendix/resolved/cluster-scan-refusals-end.md)); a tablet's group was never
learned again after a placement change or a drop, an answer could raise any group's floor, and a lone tablet skipped its
group's barrier ([#410](../../appendix/resolved/cluster-scan-groups.md)); and a page was timed later than its floors were
held, a scan's streams an executor unbounded ([#411](../../appendix/resolved/cluster-scan-facts-and-streams.md)). The
reviewer found no way for a tablet to be in two places or read twice, and P21 held on every path. Eight tests take the
count to 3,328.

**The failure rows are in** (2026-11-15), their box green: a client's scan of a cluster through a copy killed under its
page, a move of its tablets' set part way, a copy left behind its floor, a move's learner, and a resume from its token
on a client made afresh, each handing every note out once and each history held to M22's oracle, built from the
driver's page facts (`scan_history`, `cluster_fixture.rs`: one page a tablet each read, its group, boundary, cursors
and values). They passed at once and four times in a row, and take the count to 3,333.

**F154 is built** (2026-11-15), its box green ([F154](../../features/bench-client-scans.md)): `shoaladm bench` scans
through a client's pages unless `--scan-path walk` names the admin walk, a cluster's through a client routed by topology,
and a spec from before reads back as the walk, its digest where it was; `--scan-copies leaders` joins followers and
voters, and each page is recorded under the member that answered it and whether it led, as X38's report reads them. Its
three tests take the count to 3,336.

**The workspace run and the security review are done** (2026-11-15). The run passed whole, 3,336 tests and none
failing. Two fresh readers then reviewed the gate's changes, one the client half and one the node's. They found eight
defects, now fixed and green, each reproduced by a test first where a test can reach it:

- a client that sends no cancels kept a page left to a connection that ended, with its socket
  ([Resolved #412](../../appendix/resolved/left-page-slot-forgotten.md));
- a page's ask read its connection's stopped reader only after the pool's return had cleared it
  ([#413](../../appendix/resolved/stopped-reader-checked-before-return.md));
- a scan took a map of another cluster, and counted a member's copy as often as a frame named it
  ([#414](../../appendix/resolved/cluster-scan-held-to-its-cluster.md));
- a page was judged only by the groups its answer named, and one member's older build ended the scan
  ([#415](../../appendix/resolved/cluster-scan-answers-judged-whole.md));
- a floor nothing had committed held a shard's waiting place for 250 ms
  ([#417](../../appendix/resolved/floor-wait-held-to-what-is-heard.md));
- a page could ask 255 barriers ([#418](../../appendix/resolved/page-barriers-capped.md));
- a failed activation lost a bootstrap's `scan` grants for good ([#419](../../appendix/resolved/scan-regrant-on-activate.md));
- every new connection of a node that authenticates nobody swept every holder's count
  ([#420](../../appendix/resolved/holders-swept-in-batches.md)).

Three older defects the readers met are filed under *Found on the way, any time*:

- ~~[item 416](../../appendix/known-issues.md), F74's: a member whose name failed to resolve once~~,
  [resolved](../../appendix/resolved/member-lookups-retried.md): a failed build is tried again after a backoff, every lookup bounded;
- ~~[item 421](../../appendix/known-issues.md), F45's: a node naming users that requires none~~,
  [resolved](../../appendix/resolved/users-require-authentication.md): such a node refuses to start, by name;
- ~~[item 422](../../appendix/known-issues.md), F115's: the admin walk's refusal naming its admins~~,
  [resolved](../../appendix/resolved/admin-refusal-names-no-admins.md): every admin refusal names who asked, never the admins.

The exit's scan through a rebalance onto a spare, held to the oracle, is in beside the failure rows. With it the
review's tests take the count to 3,343.

**The reference cell before and after on titan is done** (2026-11-15), and with it the box. It compared `331ffa4e`, the
commit before M25, against `c56a4257`, the review's, over eight rounds each of four arms:

- the cell;
- its read-only twin;
- the ephemeral get;
- the cluster overhead arm, `macro/cluster/overhead/nodes/1`, which takes the cluster's path through a connection's
  accept and a get's learner check (item 393).

Every figure was within on every arm. The cell's operations were 1.006 times, the cluster arm's 0.997, its read p99
1.02 (`shoal-spike-scan/results/m25-ab/4c4c34a5/`). The cluster arm's control thread needs cpu 0, so it ran under
`CPUS=0,1,6,7`, which `m24-ab-host.sh` takes since. A run the same day at `04fb919b`, before the review, read the same
on the three standalone arms.

**The exit's rounds on the lab are done** (2026-11-16), and with them its box ([the record](m25-exit.md)):

- the cell held W7's budget beside a client's whole scan of either table, and every scan read its rows once;
- reading followers or leaders cost the cell the same;
- the step clause missed as M23 counted it, on the two remainders
  [Resolved #350](../../appendix/resolved/encode-copy-deadline.md#still-open) leaves open. The user decided to read it
  as met with them apart.

The run found [item 423](../../appendix/resolved/own-host-scans-unpaced.md): a client on europa that reached its node at
europa's network address was paced as europa's gigabit. It is fixed, reproduced by a test first. As the user decided,
the rounds were run again on the fix before M25 was delivered, the last box before it. On the fix (2026-11-16):

- europa's node paced nothing;
- the cell held W7 as it had;
- every scan read its rows once;
- europa answered 0.62 of `Big`'s pages beside the cell against 0.50, and `Big` alone read 1.15 times as fast;
- beside the cell the whole scan took as long as it had.

**M25 is delivered** ([the rounds again](m25-exit.md#the-rounds-again-on-item-423s-fix)).

A review of the plan by a fresh reader found six rules of Q38's record that could not be built as written, recorded
beside it as [the amendments](contract.md#amended-at-m25s-plan-2026-11-15): a page is judged against the floor held
when it was asked; a group's boundary is its copy's applied index at the page's admission; every tablet's copy is
judged before an empty one is called finished; a caller's token is held back at `Quorum` until its group is named; at
`Quorum` one page a route set until its group is named; and a floor far past a copy's log refuses at once, the pages
waiting on floors bounded a shard.

The steps are drawn in the order they are built. Only these arrows are needs: the node's page needs the wire
version; item 393 shares the page's voter rule; the driver needs the node's page, the dealing, its cluster's pools and
item 403; the failure rows and the bench need the driver; the exit needs every step. Items 393 and 401 to 403 leave
*Found on the way* for their places among these steps, on this page's diagrams and the whole plan's.

```reef
focus = "m25steps"
direction = "LR"
expand = ["review152", "review153", "review25"]
page = "whole-plan.md"
```

## Aggregates pushed to the shards

Taken up on 2026-11-17, the first of the three pieces of work after M25, its plan approved the same day with the user
asking for it built and committed. Four things were decided with it:

- **What a page computes.**
  - A count of the rows a page kept, and up to sixteen terms, each a sum, a least or a greatest of one field.
  - Integer fields of up to 64 bits, and options of them, are summed exactly in 128 bits.
  - Floats are summed in 64-bit floats, whose last bits depend on the order pages are folded in.
  - An average is the client's: a sum divided by its count.
- **Which fields.** A field opts in with `#[shoal(aggregate)]`, and a page names it by its position in its row. The
  fingerprint already pins that position, so marking a field moves no fingerprint, and a node that does not aggregate
  the field refuses it by name.
- **The gate is wire 20 and a capability of its own.** A cluster grants it only once wire 20 is activated, as wire 18
  gated scans, so no member that would end a connection on the new page is ever sent one.
- **What measures it.** A timing in process, the reference cell before and after on titan, and a lab leg: a count of
  Big alone and beside the cell, against a rows scan of it.

**Item 429** was found while the plan was written and is fixed among the steps, reproduced first. A walk of a page's
tablet that stops at its own bound ends the whole page, as if its deadline had passed. So a filtered page reads at
most a megabyte, never its work bound, and a page answered as a partial would end at every walk. **Fixed**
(2026-11-17, [Resolved #429](../../appendix/resolved/sub-walks-to-the-pages-bound.md)), its box green: a page reads a
tablet on, a walk at a time, its progress moved before each, and a later walk's refusal ends the page at the last key
it covered. The frames and wire 20, and the fields that aggregate, are green too. **A shard folds a page's rows into
its partial** (2026-11-17), its box green: its walks read as a page in rows does and fold each row kept, a count alone
summing each partition's live rows, and the answer carries the partial in its frame. Its review found **item 430**, an
answer with no body giving its connection's place back before it was written, fixed in the same change
([Resolved #430](../../appendix/resolved/empty-answers-hold-their-place.md)), its box green.

**The client's fold, the cluster's rows, SHQL, shoalctl and the bench's `--scan-path count` followed the same day, and
F156 is done**, every box green. On titan its reference cell stayed within its ranges on every arm. **Its lab leg** counted
Big on M23's harness against a rows scan of it, ABBA over four rounds a side. It ran at 1.53 times the rate, from a
quarter of the pages, and the cell kept its budget beside it. Both sides were held by the 970 EVOs' share of device
time, so a count of Keyword's small records was no faster. It filed
[O187](../../appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages): europa answered
less of a scan through client pages than of X38's walk, below its own share
([on the lab](../../features/shard-aggregates.md#on-the-lab)).

```reef
focus = "aggregates"
direction = "LR"
page = "whole-plan.md"
```

## Scan work on executors of its own

Taken up on 2026-11-18, the second of the three pieces of work after M25, its plan approved the same day with the user
asking for it built and committed. It asks [Q37](contract.md#questions-to-answer) again: whether a scan's work stays on
the table shards, under its paces, or moves to executors of its own.

**Why now.** Every scan the lab ran since M23 was held by its device's share of busy time or its link's share, never by
cpu, and beside those the cell kept W7's budget. One kind of scan was held by neither: a scan of resident rows with a
filter or a projection, which reads every row and sends almost nothing. On titan it read about 430,000 rows a second,
kept every shard about 37% busy against the control's 8%, and moved the cell's read p99 3.19 times
([link-pace.md](link-pace.md#the-sweep)). That sweep's own figures put about 1.35 µs a row on the loops' capture and
encode steps and about 2 µs more on the shards elsewhere, ~~most of it the page's work on its rows in the scan queue~~
which the plan took to be mostly the page's work on its rows in the scan queue. It was not, as its second step found.

**The seam.** A page's task asks its shard's loop for each tablet's walk and then validates, filters, projects and
encodes the rows the walk handed it, or folds them into an aggregate's partial
([W5](tablet-reader.md#5-fold-filter-project-and-encode-in-the-scan-queue) wrote those functions to take owned bytes
for this reason). Everything the task holds crosses threads, so it can run elsewhere while its walks stay where the
rows are.

Three things were decided with it:

- **What moves.** The page's task, carrying its rows' validation, filter, projection and encoding and an aggregate's
  folds. The walk stays on the shards: its reads, its merge and folds, and its resident partitions' copies on the loop.
  A walk on executors of its own, with files of its own, is planned only if a measurement shows the walk binds.
- **Build, then measure**, as [F139](../../features/io-workers-off-the-shards.md) was: an opt-in,
  `resources.scan_cpus`, naming no cpu by default, so a node's scans stay on its shards unless an operator gives
  them a cpu. Where a scan's cpu lands is measured in process first, and the lab judges it by a rule written before
  the run.
- **On the shards stays a mode of its own**, the user added the same day: a node that names no scan cpu runs its
  scans exactly as before, in each shard's scan queue, which suits a node of few cores or one whose scans are rare
  or wait on nothing. Whatever the lab finds, a scan cpu is never required and the engine's default names none.
- **Two lab legs**, side against side over four rounds, predictions written first: titan alone on M24's exit
  harness, the cell beside a filtered, a projected and a paced scan of resident rows and the scans alone; and the
  cluster on M23's harness, the cell beside whole scans of Big and Keyword.

**What an executor costs**, asked by the user before the plan was approved:

- A cpu thread, never a shard's: a scan cpu a shard holds is refused by name. On M23's layout of the lab the control
  core's other thread is idle, and where none is free an operator lowers `cores`.
- On the Zen1 hosts a free thread shares its core with something, the control thread or a shard, which the lab's
  cell figures include.
- Next to nothing idle: an executor parks on its ring, and its ring memory, a few MiB, comes out of `node_memory`.
- A wake across cores each way a tablet; [X41](answer-hop-priced.md) priced a hop of a page's bytes at about 1.07
  times its cpu.
- A rate cap: one executor's cpu caps a scan's work on its rows, where on the shards it spreads over every shard.
  The lab reads it with the scans alone.

**Its first step** (2026-11-18), its box green, counts a page's parts by their own cpu: its merge and wave readers and
a scan page's task, each across their polls alone, beside F130's loop steps
([F157](../../features/scan-cpu-by-part.md)). **Its second**, the measurement in process on europa, found the task 8 to
11% of a resident scan's cost to its shards' threads and 3 to 5% of an archived one's
([X42](scan-executors-priced.md)). The loop's encode steps held about half of a resident scan's cost and the walk's
merge about a quarter, and neither can leave the shards without the walk. The plan's rule stopped the build there, a
task under a fifth of a scan's cost on every way, and **the user settled Q37 on the measurement the same day**: a
scan's work stays on its shards, no scan executor is built, and the lab's legs are not run
([the record](contract.md#q37-asked-again-scan-work-stays-on-the-shards-2026-11-18)). The steps that would have built
the executors are dropped from the plan, F157 is the figures, X42 the measurement, and Q37's box green. It filed
[O188](../../appendix/optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
and [O189](../../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows),
the encode steps and the merge, under *Found on the way, any time*.

```reef
focus = "scan-executors"
direction = "LR"
page = "whole-plan.md"
```

## Finishing M26

M26 was taken up on 2026-11-18, its plan approved the same day, the user asking for it built and committed with
its performance, security and stability in mind. Everything it waited on is done: M25's scans across a cluster,
and F155's fields records, which a walk of fields alone reads. Three things were decided with the plan:

- **M26 is delivered only once its lab exit is run**, as M24 and M25 were: the cell beside a listing of a bucket
  of inline objects and of one of striped objects on M23's harness, each listing alone, with controls, and the
  reference cell before and after on titan.
- **shoalctl's bucket view is SHQL's `LIST <Bucket> [LIMIT n]`**, run in its query tab as `SCAN` is, a page at a
  time.
- **A cluster answers a listing only once wire 21 is activated**, as wire 18 gated scans and wire 20 aggregates.
  No capability bit is needed: a node of an older build refuses a listing's page by name and keeps its
  connection.

The plan fixed what W9 named in outline ([as planned](bucket-listing.md#as-planned-at-m26s-start-2026-11-18)): a
listing is a scan page of kind 2 naming the bucket's id, never its generated table, with no spec; its fingerprint
is its `ObjectMeta` table's mixed with the listing's layout; its answer carries `ListedObject`s in chunks of a
kind of their own, a page's rows bound counting entries; and a listing reads at `Quorum` unless asked otherwise.

**The frames, F158 and F159 are built** (2026-11-18), their boxes green
([F158](../../features/bucket-listing-on-the-shard.md), [F159](../../features/client-listing.md)). A node answers a
listing's page under the bucket's `scan` grant, its walks reading fields records and its resident rows captured as their
fields, each live entry projected where it lies; `client.bucket::<M>().list()` lists every live object once through the
scan driver, at `Quorum` unless asked. In process a resident listing of 16 KiB objects ran 1.37 times as fast as with its
rows captured whole. **The cluster's rows are in** (2026-11-18), their box green: at `Quorum` a listing beside a
writer lists every put acknowledged before it began and no delete, a cluster below wire 21 refuses one by name, and
a listing through a copy killed under its page lists every object once. **F160 is built** (2026-11-18), its box green
([F160](../../features/shql-list.md)): SHQL's `LIST <Bucket> [LIMIT n]` lists a bucket by name, and shoalctl's query tab
shows it a page at a time as it shows a `SCAN`. **F161 is built** (2026-11-18), its box green
([F161](../../features/bench-listings.md)): `--list-buckets` makes arms of whole listings and the `scan` event lists a
bucket `--event-table` names, each page recorded under its member. **Its reviews are done** (2026-11-18): a fresh
reader of its correctness and one of its security found no defect a client or a peer reaches. Their low findings were
fixed: a listing's chunk lets its entries go before it waits for room, a list arm says it lists, and a scan arm's
table is a table. The rest were filed: [item 431](../../appendix/known-issues.md#431-a-client-holds-no-scanned-row-or-listed-entry-to-the-tablet-or-the-row-it-came-under),
a client that holds no row of a page to where it came from, and
[O190](../../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page),
a recently read row shared whole, measured in process, both under *Found on the way, any time*.

**Its workspace run and the cell before and after are in** (2026-11-18), and with them its review's box. The
workspace passed whole but for two fixture rows under its load, each passing again alone: item 369's second, whose
row now names what it missed, and a cluster's initialization finding no control leader, filed as
[item 432](../../appendix/known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable).
On titan (Zen1, the performance governor) a znver1 `shoal-workload` at `494ad3e7`, the commit before M26, ran
against one at `42b697e5`, over eight rounds each of the same four arms as M25's. Every figure was within on every
arm: the cell's operations were 0.993 times and its read p99 1.003, the read-only twin's operations 0.986, the
ephemeral get's 0.969, and the cluster arm's operations 1.004 and its read p99 0.991
(`shoal-spike-scan/results/m26-ab/8bb6430e/`).

**The exit's rounds are run** (2026-11-18, [the record](m26-exit.md)), after three quick passes that fixed the bench's
default object mixes beside a listing by its event and a listing's preload's concurrency, and sized `Striped` as
`Inline`. Every listing listed every object once, W7's budget held at the medians beside a listing of either bucket,
beside `Inline` by a hair, and the cluster listed 26,463 entries a second of 16 KiB inline objects and 95,020 of
striped ones. Predictions 6 and 7, of a listing's cost a device read, missed: a tablet's fields records lie in ~~about
one merge job's stretch a row~~ about 21 merge jobs' stretches, a few rows of it in each, each followed at once by its
shard's next tablets' (O191's reading of the code, 2026-12-06), filed as
[O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job).
~~They are with the user before M26 is delivered.~~ **M26 is delivered** (2026-11-18), as decided with the user
([the record](m26-exit.md#decided-with-the-user-2026-11-18)): its two misses recorded as they are, and O191 left
open and optional.

The steps are drawn in the order they are built. Only these arrows are needs: the shard's page needs the frames;
the client needs the shard's page; the cluster's rows, SHQL and the bench need the client; the review needs all
of them, and the exit the review.

```reef
focus = "m26steps"
direction = "LR"
page = "whole-plan.md"
```

## Declared order, priced

Taken up on 2026-11-19, its plan approved the same day with the user asking for it built and committed with its
performance, security and stability in mind. [X21](spikes.md#x21-declared-order-priced) prices what
[W8](declared-order.md) prefers for a declared order, an index in each tablet kept at apply and committed with
the archive map, before M27 builds it: what an entry costs a write at apply and at compaction, ordered pages a
second, covering and not, and how skewed placement values fall over 4096 tablets with and without spread. It
settles nothing by itself: [Q40](contract.md#questions-to-answer) is the user's, on its record.

Three things were decided with it:

- **Measured in process and on a cluster**: a cluster of one in process on europa (its Optane and its disk) and
  titan (its 970 EVO and its disk), where an index's cost to a shard is read apart from replication, and a side
  cluster of the lab's three hosts through `shoaladm bench`, the index switched on and off by a unit drop-in,
  for an insert's and a get's p99 through replication.
- **Q40 goes to the user** once the evidence and the rules' outcomes are recorded, as Q37 did on X42.
- **The writes rule gains a saturation clause**: a review of the plan found that the p99 at depth 32 is the
  WAL's fsync, which an index costing a microsecond an apply cannot move, so the rule also holds inserts a
  second at depth 256 within 10% of the same table placed by its whole key, with no loop step past 100 µs
  that table does not have.

**The rules**, written before any run with the predictions (`shoal-spike-scan/results/x21/predictions.md`):

| Rule | Met when | Then |
| --- | --- | --- |
| Writes, W12's declared-order line | An indexed table's insert and get p99 at depth 32 within `max(1.10 ×, + 0.1 ms)` of the same table placed by its whole key, and its inserts a second at depth 256 within 10%, the ranges overlapping, with no loop step past 100 µs the other lacks | Missed: the index's delta or runs are redesigned before M27 |
| Pages | A non-covering page of 100 archived partitions on a disk, laid out day-major, reads under 1,000 partitions a second, unpaced, one page in flight | Covering is the default for an order's fields |
| Skew | The hottest group's load past twice the mean at spread one, Zipf 1.1 over 100,000 values, on the lab's 18 groups and on 50 nodes of 24 shards | A default spread, or a refusal of a declaration without one; the smallest spread that evens it named |

**Its steps**: the simulation is pure and stays in the tree, as X2's did (`shoal-spike order`); the index is a
spike build on a branch never merged, `x21-spike`, as X17's and X19's were: the derive's `place`, `order` and
`cover`, an index of each table's partitions by their encodings kept at apply on the cluster's path, committed
by generation at each compaction job so its runs never hold a write its archives do not, and an ordered page
read one read a partition and planned as a scan's wave is.

```reef
focus = "x21steps"
direction = "LR"
page = "whole-plan.md"
```

**Reported 2026-11-19** ([the record](declared-order-priced.md)): **rule 1 missed, rules 2 and 3 met.** An entry
cost its apply about a microsecond on europa and three on titan and the index 2.7 to 3.8% of a saturated shard's
inserts, but beside the same table placed by its whole key the indexed one missed the writes rule on both hosts,
its commits holding a shard past 100 µs, and an entry's merges cost a write more than its apply; on the side
cluster nothing a client sees moved. A non-covering page on a disk read 299 to 429 partitions a second, a seek
each; at Zipf 1.1 the hottest group carried 3.10 times the mean on the lab and 162 on 50 nodes of 24 shards at
spread one. It filed [O192](../../appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll),
a segment's merge holding its shard for milliseconds a poll with no index anywhere, under *Found on the way, any
time*.

**Q40 was settled with the user** the same day ([the record](contract.md#q40-how-a-declared-order-is-kept-2026-11-19)):

- **The index in each tablet, at apply, redesigned first**: M27's first step merges its runs over a page's bytes
  in place a page a poll, rewrites an entry fewer times and allocates less a delta entry, and is held to
  [W12](performance.md#the-budgets)'s declared-order line on X21's legs before the rest of M27 is built. It is
  drawn as M27's need.
- **An ordered scan answers from its index by default**, its order's and its covered fields; whole rows are its
  opt-in, a seek a partition on a disk.
- **A declaration that names no spread is refused**; a spread of one is a choice it may name.

## M27's first step

Taken up on 2026-11-20, its plan approved with the user the same day: the order index's delta and runs redesigned
and held to [W12](performance.md#the-budgets)'s declared-order line on X21's legs before the rest of M27 is built,
since X21's spike missed it ([the record](declared-order-priced.md#what-it-says-for-the-design)). Three things were
decided with it:

- **The index is the product's, the judging a lab's.** Its storage, the delta, its pages, its runs and their merges,
  is built in the engine to the product's rules, wired to no table until the rest of M27 wires it; a lab branch never
  merged, `m27-index-lab`, puts x21-spike's harness on top of it and points the spike's hooks at it.
- **Every one of X21's legs in process is run again**, on europa and on titan: the writes, the mixes, the entry timed
  and the ordered pages; the side cluster is not, since M27's first step is held to the line in process.
- **A miss goes to the user**, on the index's part or on the placement's alone, before the step is marked done.

Its steps: the rules and predictions written first, the index's storage
([F162](../../features/order-index-storage.md)), and the lab branch and its legs. **F162 was built on 2026-11-20**: a
delta map a generation, slotted pages walked in place, runs merged by tiering, four of a level into one of the next,
and every step yielding within 20 µs of the wall. The QUICK pass of X21's legs found its `BTreeMap` delta's drain
holding a shard 67 to 226 µs at 256 in flight, freed whole, so each map is now a B+ tree whose nodes are pooled: an
apply allocates nothing and a drain frees nothing. Its longest poll over a million entries' commits and merge is 50 µs
on europa and 65 on titan. Its design review found
[item 433](../../appendix/resolved/run-trailer-overflow.md), F76's run trailer read unchecked, fixed in the same
change, and it filed [O193](../../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits),
an order index's runs growing as the log of its commits, under *Found on the way, any time*.

**It was judged on the lab on 2026-11-20 and 2026-11-21** ([the record](m27-index-lab.md)), in three runs of X21's
legs on europa and titan. The first missed the step clause on both hosts. Its long polls were chased to mimalloc's
periodic collection ([O194](../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations))
and its purge ([O195](../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)),
a node's and not the index's, which the lab then set aside on every side, as decided with the user. In the third
run titan held every clause on every arm. Europa held the p99 and the saturation clause on the index's part, `on`
against `off`, as decided with the user once the placement alone had cost it its margin against `placed`, and the
step clause on three arms of four. On `insert100` the index's longest poll was 114 µs against the control's 104.
That miss is recorded, and [O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)
bounds the step's tail before the rest of M27 wires the index, drawn as M27's need. **M27's first step is done.**

**O196 was applied on 2026-11-21** and judged on the lab the same day
([its run](m27-index-lab.md#o196-on-the-lab)): a step plans each unit by what its kind has cost and gives its shard up
before one with no room. In process its polls held 19 µs at the median on both hosts. On the lab the step clause held
on seven arms of eight, europa's `insert100` among them. It missed on europa's `insert256` by 12 µs, where every index
poll past 100 µs is a stall of about 100 µs inside a unit of a few microseconds, met seven times as often as the control
meets one. As decided with the user, O196 is done with that arm and the job cpu's bound, 2% past, recorded as unmet,
and the stalls are [item 434](../../appendix/resolved/memory-wide-stalls.md), traced before M27's exit judges the clause again and drawn as M27's need.
**Item 434 was traced on 2026-11-22** ([its record](m27-index-lab.md#item-434-traced)): the stalls are europa's memory
system's, memory-wide under X21's load, which a control that reads memory meets more often than the index does. No code
changed. M27's exit judges the step clause against both controls, and against them europa's `insert256` held, 122 µs
against 144.

```reef
focus = "m27indexsteps"
direction = "LR"
page = "whole-plan.md"
```

## Finishing M27

M27 was taken up on 2026-11-22, its plan approved the same day, the user asking for it built and committed with its
performance, security and stability in mind. Everything it waited on is done: Q40, its first step's index
([F162](../../features/order-index-storage.md)), O196's planned steps and item 434's trace. Four things were decided
with the plan:

- **Only a persistent unsorted table declares an order.** A sorted partition's last row is not known at apply, since
  a delete of an archived row is a fragment written without its base, and an ephemeral table's index would never be
  committed; both are refused by name where they are declared.
- **An ordered scan reads ascending.** A schema reverses a field with `order = desc`; F162's index reads forward only.
- **The exit is judged as the first step was**: X21's legs in process on europa and titan on a lab branch never
  merged that switches the index off and carries both controls, judged on the index's part with the placement's cost
  against `Placed` recorded, under the allocator's lab settings; and the reference cell beside ordered scans on a side
  cluster, with titan's A/B of the reference cell.
- **The bench's ordered kind, SHQL's ordered `SCAN` and shoalctl's paging of it are M27's too.**

The plan's own calls are on [W8](declared-order.md#as-planned-at-m27s-start-2026-11-22): an ordered page is a scan of
target kind 3 answered in entries of chunk kind 5, sent only on a connection granted capability bit 7, the hello's last
free one, and on a cluster only once wire 22 is activated.

The steps are drawn in the order they are built. Only these arrows are needs: the index at apply needs the
declaration; the index carried and the shard's page need the index at apply; the client needs the page; the bench's
kind and SHQL's need the client; the review needs all of them, and the exit the review.

**The exit was run on 2026-11-22** ([the record](m27-exit.md)): six of its fifteen predictions missed, and it left
items 445, 446 and 448 to 451 open. The user decided the same day that every one of them is fixed, and O197 applied, no
longer optional, before M27 is delivered (O197 applied on 2026-11-23, a step of an ordered page's partitions one walk),
and that the exit is run again on them: `m27-exit-again` needs all seven,
and since 2026-11-23 [Resolved #441](../../appendix/resolved/key-named-beside-its-identity.md) too, whose key names add an encoding and a
comparison to every declared get the exit measures.

**The exit was run again on them on 2026-11-27 and 28** ([the record](m27-exit-again.md)): eight of its sixteen
predictions held, six missed and two held in part.
- *The index* holds W12's line on titan and misses three clauses on europa by a little.
- *The cell* keeps W7's budget beside an ordered read of entries. Beside one of whole rows its read p99 is 1.19 times
  its before.
- *Ordered scans alone* read as fast after a read of whole rows as after a restart, and no device's scans passed their
  share.
- *Whole rows alone after a restart* read 3,513 a second.
- *Found*: items 467 and 468, in [found on the way](#the-work-beside-the-gates).

~~M27 stays in progress until the user decides on [its misses](m27-exit-again.md#before-m27-is-delivered).~~
**Delivered 2026-12-30**, the user having decided on [its misses](m27-exit-again.md#decided-with-the-user-2026-12-30): each recorded
as it is, europa's three to be traced after it as items 553 and 554 and what items 467 and 468 left (498 to 500) fixed
after it, in the filesystem plan, and a run of the cell beside an ordered read at Bulk filed there as optional.

```reef
focus = "m27steps"
direction = "LR"
page = "whole-plan.md"
```

## Latency levels a request names

Proposed by the user on 2026-11-22, after M27's exit, and planned, not built: a request names its latency level,
Critical, Standard or Bulk, in place of a scan's fixed pace, so a scan is slow only where something faster needs what it
would take, and queries are not the highest priority by default ([W43](latency-levels.md)). Critical is a grant;
Standard is the default of queries and Bulk of whole scans. A level is no glommio ring: the rings are submission paths
sorted by the kind of I/O, and none orders a device. Each level is a task queue on a shard's cpu, and a gate by level on
each ~~device and link~~ solid state device, a disk and a link keeping today's pace (X43), where Bulk takes everything idle and is held to a floor while a higher level is there.

[X43](spikes.md#x43-latency-levels-priced) ~~prices~~ priced each mechanism on the lab, against the pace with item 449's cost
learned right ([its record](latency-levels-priced.md), 2026-12-25), and [Q63](contract.md#questions-to-answer) ~~is~~ was settled with the user on its figures ([the record](contract.md#q63-the-latency-levels-a-request-names-2026-12-25), 2026-12-25): three levels, ordered scans Standard and aggregates
Bulk, `critical` by name alone, every WAL sync Standard I/O, a 5 ms hold on every solid state device, a disk at best
effort, and the pace's keys under `levels.bulk`. ~~M40's steps are a sketch Q63 may move;~~ M40's steps carry its
answers; only these arrows are needs: every step reads the wire's level, a device's gate needs item 449 and a
shard's places item 446, and the object store needs a shard's levels and a device's gate.

**M40's review** (2026-12-27) read the whole change, F173 to F181, with seven fresh reviewers, six by area and one for
what a client could reach by naming a level. It found no way to Critical without its grant, and no panic, hang or loss
of membership a client can cause. It fixed items 511 to 536 but 525, and 546, each reproduced on the tree first
([Found by M40's review](plan/review40.md)), and filed items 525, 537 to 545 and 547 in *Found on the way*, with
[Q67](contract.md#questions-to-answer) (filed as Q64): whether Standard on a kind whose default is Bulk, a whole scan, a listing or
an aggregate, needs a grant. ~~Q63 stands meanwhile.~~ Q63 stood meanwhile, until Q67 was settled on 2026-12-29 with the user:
it takes `standard`, a grant of its own ([the record](contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29)).

**M40's exit** (2026-12-27, [the record](m40-exit.md)) met W43's rows 1, 2 and 4 and measured row 3 unmet, a Critical
get's p99 beside Standard saturation 631 µs against a budget of 350. **M40 is delivered** (2026-12-28), as decided
with the user ([the record](m40-exit.md#decided-with-the-user-2026-12-27)): row 3 recorded unmet, O253 and O254 left
optional; F177's quarter of a link kept and X46 filed after it; O255 and item 548 after delivery; and item 549's cause
isolated first (`i549-cause`): a rebuild's own I/O at its unpaced rate, on a volume whose gate sees too few Standard
I/Os to shut, delivered with as filed. Since 2026-12-28 items 548 ([fixed](../../appendix/resolved/empty-pool-scrub-served.md) the same day) and 549 are fixed [before the merge](#before-the-merge), 549's first fix, the drive's gate, delivered and measured as buying nothing measurable ([Resolved #549](../../appendix/resolved/device-gate-by-drive.md)), its cost drawn again as `i549-rest` ~~in "Found on the way"~~, in the filesystem plan since 2026-12-30, and
O253, O254, O255 and X46 are carried to the filesystem plan's scan optimizations.

```reef
focus = "latency-levels"
expand = ["m40steps", "review40"]
direction = "LR"
page = "whole-plan.md"
```

## Before the merge

Drawn on 2026-12-28 with the user, to wrap the scans plan up before the filesystem plan without losing its open work.
What stays is what ScanSupport should not merge without, so scans and its latency levels ship mostly ready for
production: every High and Medium defect of scans and levels, and the small fixes to levels' grants and wire. ~~With
M27's delivery, which waits on the user's decisions on [its exit run again](m27-exit-again.md#before-m27-is-delivered),
it is all the work left in this plan.~~ It is all the work left in this plan since M27 was delivered on 2026-12-30
([the decisions](m27-exit-again.md#decided-with-the-user-2026-12-30)).

- **Rows and types**: [item 506](../../appendix/resolved/tombstones-swept-under-a-read.md) (a delete of an archived row ~~comes back after a restart on XFS~~ held under a read from before its merge, fixed 2026-12-28) and [item 503](../../appendix/resolved/standalone-table-fingerprints.md) (a standalone node ~~never judges~~ judges the row types its archives were written as, fixed 2026-12-28).
- **A cluster**: [item 494](../../appendix/resolved/handback-waits-for-apply.md) (a restarted member ~~handed its leads while it still applies~~ handed its leads only once it has applied, fixed 2026-12-28), [item 502](../../appendix/resolved/map-kept-past-a-full-mailbox.md) (a full mailbox ~~drops a map install~~ loses no map install, fixed 2026-12-28),
  [item 548](../../appendix/resolved/empty-pool-scrub-served.md) (an empty pool's scrub ~~is never served~~ served at once, fixed 2026-12-28) and [item 549](../../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times) (a rebuild halves the gets beside it), whose fix
  is tried first as a gate kept by the drive under a volume.
- **Levels**: [Q67](contract.md#q67-a-level-above-a-kinds-default-takes-its-grant-2026-12-29) and [item 537](../../appendix/resolved/standard-scans-granted.md) (Standard on a kind whose default is Bulk, Q67 settled 2026-12-29 as a grant of its own, `standard`, ~~which item 537 builds~~ built 2026-12-29),
  [item 538](../../appendix/resolved/critical-judged-by-table.md) (Critical ~~judged once, at the handshake~~ judged by what a message names where its shard drains it, fixed 2026-12-29, finding [item 551](../../appendix/known-issues.md#551-nothing-caps-the-connections-a-principal-holds-nor-how-fast-it-opens-them): nothing caps a principal's connections), [item 540](../../appendix/resolved/grants-refused-below-their-wire.md) (a held-out `critical` ~~dropped in silence~~ refused whole, with `scan` below 18, fixed 2026-12-29),
  [item 541](../../appendix/resolved/root-media-unread.md) (a root of unknown media ~~gated as solid state~~ read through its mount, or warned of, fixed 2026-12-29, finding [item 552](../../appendix/known-issues.md#552-an-object-device-whose-media-the-probe-cannot-read-is-served-as-solid-state-whatever-its-class-says): an object device's guess overrules its class), [item 547](../../appendix/known-issues.md#547-a-critical-write-on-a-standalone-node-is-answered-after-every-message-its-loop-had-queued) (a standalone Critical write answered last)
  and [item 509](../../appendix/resolved/level-byte-past-the-three-levels.md) (a byte past the three levels ~~read as a level~~ read as none, fixed 2026-12-29).

```reef
focus = "scans-finish"
direction = "LR"
page = "whole-plan.md"
```

**Carried to the filesystem plan** on 2026-12-28, each node whole with its criteria, comments and history, in three
groups that wait on that plan's M32 and M39:

| Group there | What it holds |
| --- | --- |
| *Scan fixes, after the filesystem* | By levels: items 525, 539, 542, 543 and 545, and item 549's cost beside a rebuild (`i549-rest`, since 2026-12-30). On Zen1: items 495, 498, 499 and 500. On europa: items 553 and 554, filed at M27's delivery (2026-12-30). Found at the wrap-up: items 551 and 552 (since 2026-12-30). In a cluster: items 497, 508 and 510, and a scrub follow read through the leader. Accounting: items 505 and 544. Tests: item 432's cause, items 501 and 507, and the lone-row walk's overlay |
| *Scan optimizations, after the filesystem* (optional) | By levels: O242 to O245, O253 and O254, O259 (filed here as O256, since 2026-12-30), and the cell beside an ordered read at Bulk, filed at M27's delivery. Devices: O171, O250 to O252, O255 and X46. Walks: O235 to O237, O241 and O247 to O249. Memory: O238 to O240 and O246 |
| *Later scan features* | X22 and M28, the ordered listing; a scan coordinated by a node; YCSB's workload E and a node's scan figures a device at a time, the old *Optional, any time* |

A plan's needs stay inside it, so the arrows that crossed were dropped and each recorded in its node's details, every
one to finished work here: what O171, O238, O240, O243, O252, O253, X46, X22, M28, item 432's cause and the scrub
follow needed or helped, and item 549's help to O252. *After M25* holds nothing since its scan coordinated by a node
went.

**The last open nodes followed on 2026-12-30**, with the user, so the filesystem's work can start: item 549's cost
beside a rebuild (`i549-rest`), items 551 and 552, and O256, renumbered O259 since the filesystem plan held O256
already, the scans plan's O256 removed by the user the same day. A plan note that linked `i549-rest` went to the project.
Nothing is left open in this plan.

## The work beside the gates

None of this is needed by a gate. ~~Every piece of it is planned~~ Every piece of it but the optional
boxes and what was found on the way is planned, decided with the user on 2026-10-31: each sits after the gate whose work it builds on and where it can first be measured, or
feeds the gate that lands it ([the milestones page](milestones.md#beside-the-gates) says why each sits
where it does). The gates are the ones above, ~~drawn left to right~~ their steps closed here and the groups
beside them open. Since 2026-12-28 what was open here is [before the merge](#before-the-merge) or carried to the
filesystem plan, so these groups hold what was done, and what follows records when each piece was found and how it
closed.

```reef
root = "scans-plan"
expand = ["after23", "after23opt", "after24", "after25", "scans-found"]
page = "whole-plan.md"
```

Whole partitions in answers feeds M24, since it changes what an answer carries ~~and lands with it~~; a
listing's fields kept apart feeds M26 for the same reason, decided by X19 before buckets hold much: **required**
since X19 reported (2026-11-07), a listing at the default threshold having read 58 times its entries' fields, and
**done** (2026-11-17, [F155](../../features/listing-fields-apart.md)).
X19's decisions put three more boxes before M24, each required: **large sorted partitions written as records of
bounded size**, so a page verifies and folds a bounded record at a time, which cures
[item 373](../../appendix/resolved/whole-record-holds.md),
found by X19, **done** (2026-11-07, [F133](../../features/bounded-records.md)), its two boxes green: a merge
writes a sorted partition past 1 MiB as a base and pieces, a page folds a record a step, and a get reads the
pieces in place, the user's choice; **O162**, a walked record handed out from its read buffer, never copied, **done**
(2026-11-07, [F134](../../features/walked-records-uncopied.md)), its box green: every walk reads its archives into
heap buffers its page carries across threads, a record whole hands out where its read put it, and a page draws its
reads alone and copy room only for the pieces a fold over fragments makes; and **a scan budget of at
least the largest row a node admits**, so any row fits alone and waits its turn, never refused for size
([the milestones page](milestones.md#m24-scans-on-one-node) lists them), **done** (2026-11-08,
[F135](../../features/scan-budget-floor.md)), its box green: every node keeps a scan budget of at least its
request body bound and a row's slack, about 64 MiB at the defaults, the user's choice of the floor's
measure and of once the row, and the scan budget serves its waiting draws in turn, its head waiting past a
draw's quarter second for its room.
**Whole partitions in answers is done** (2026-11-06, [F132](../../features/whole-partitions-in-answers.md)),
its scope the user's: the body below the frames. The engine's partitions archive as `shoal-proto`'s
layouts, `PARTITION_LAYOUT` names them, the shard writes a page's partitions behind Q36's chunk heads with
nothing copied, and the client's reader refuses a whole page by name unless every chunk of it holds. What
is left of it is M24's, which carries the body: `.partitions()`, the request's body kind and its refusals,
and `UnknownLayout`. Two items were found on the way and wait beside the rest: 367, the partitions micro
bench, which ~~does not compile~~ compiles again since [Resolved #367](../../appendix/resolved/partitions-bench-build.md), and 368, an archived B-tree's count that rkyv's check ~~never compares~~ never compared with its
entries, which F132's reader guarded and a row's own map field did not, until rkyv 0.8.18's check held it
([Resolved #368](../../appendix/resolved/archived-map-counts.md)).

**Found on the way, worked through** (2026-11-05 and 06). The user asked for every open box of *Found on
the way, any time* to be done, as they stood on 2026-11-05: items 349, 352, 358, 360, 361, 362 (the access
check's) and 204 (the stream budget's), and O140, O156, O157 and O158. Each is green, fixed with its
reproduction or measured on the lab and decided by what the measurement said, the user deciding O140's
second half, which became O159 and is green too. Items 363 and 364 and O159 to O161 were found on the way
and are drawn here by rule 10: 364 is fixed, O159 applied, O161 measured and not taken, ~~and item 363 and
O160 wait as their own work, neither blocking a gate~~ 363 fixed since 2026-11-28
([Resolved #363](../../appendix/resolved/lost-archive-repaired.md)), and O160 waits as its own work,
blocking no gate.

**After M23, optional, worked through** (2026-11-08 and 09). The user asked for every open box of *After
M23, optional* to be worked: O145, O150, O151, O152, O153, O154 and O155, O144 being moot already. Each was
built, then measured on the lab, A B B A, against its parent (O153 against a build with every candidate
figure stubbed out, O151's modes against buffered), a result only where the two sides' ranges are
disjoint, and kept by what the measurement said. Each box is green. O150 is applied: a merge reads no
archived copy an insert replaces whole. O145 is applied as [F137](../../features/encode-steps-together.md),
small planned partitions several to an encode step. O154 is applied as
[F136](../../features/capture-allocates-nothing.md): a warmed capture allocates nothing, kept as work removed,
since its long captures' fall was not disjoint round by round. O155 is applied as a floor of four scan reads
a device. O151 is built as the opt-in [F138](../../features/wal-segments-written-ahead.md), WAL
segments written ahead and one flush a device: a shared flush doubled the cell's inserts, and it and the
`direct` mode both lost the mixed bench's write tail, so `buffered` stays the default. O152 and O153 were
measured and not taken: O152's change is reverted, and O153's two cheap fixes stand. Nothing new was found
on the way.

O149 and O147 follow M23, as the user decided on 2026-10-31. A larger segment is the larger merge block
this diagram drew until then. M23's exit found that consolidation is not needed after an hour's churn
([Q62](contract.md#questions-to-answer)). It also found that 40 MiB segments keep four times a tablet's
records together a read, so what remains is what a larger segment costs a node's foreground, memory
and start. W12's rate is read again at the segments O149 sets, since a cheaper mebibyte buys the same
share more bytes than more device time would. **O149 is applied** (2026-11-09), both its boxes green:
`replication.segment_bytes` defaults to 40 MiB, measured on the lab side against side on the cell alone and
with a node restarted under it, round 14's mixed bench, and the cell beside a scan of `Big`. No figure the
user's rule named was disjointly worse, nothing was evicted at either size, and a restarted node caught up
in five seconds at both. A scan of `Big` read 37.5 partitions a device read against 9.8, and W12's rate,
read again in those rounds, is 26.7 MiB a second of a Zen1 host's 970 EVO against 13.9 at the share's
75 ms ([the record](../../appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer),
[W12](performance.md)). Its run found
[item 379](../../appendix/resolved/bench-catch-up-on-the-victim.md),
drawn under *Found on the way*: a bench's kill event ~~times~~ timed its node's catch-up on a member that
stayed up (fixed since, with item 209), so O149 timed its restarts on the node itself. **O147 is measured** (2026-11-10), its box green. It is
built as [F139](../../features/io-workers-off-the-shards.md), `resources.io_worker_cpus`, and was measured on
the lab, `own` against `control` and `spare`. Off their cpus a Zen1 node's shards were runnable but waiting a
tenth as long, and the cell lost a quarter of its inserts, so by the user's rule **`own` stays the default**
and F139 is an opt-in. Planning it found
[O170](../../appendix/optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu),
every shard's blocking thread on the first shard's cpu, built with it as part of the opt-in. Its run found
[O171](../../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues),
the cause of the loss: five shards' syncs sent from two cpus go through two of the drive's per-cpu queues.
It is drawn after O147, optional and the user's to decide. O144 and O145 are optimizations of the rebuilt walk that
the exit did not take up: optional, after it. O144 is moot since
[F134](../../features/walked-records-uncopied.md) (2026-11-07): a page holds its bytes once because what it
hands out is its reads' own buffers, so no copy is left to let them go for, and its box is green. O145 is
applied (2026-11-08) and its box is green: a planned page's small partitions are encoded several to a step
([F137](../../features/encode-steps-together.md)), and a scan of `Keyword` beside the cell took 0.72
encode steps a resident partition against 1.33, its rate, its cpu and the drivers' figures unmoved. O150 and O151 were found by item 351's run (2026-11-01),
in the cell's own write path: a merge reads the archived row an insert replaces whole, and a node's
WAL syncs are bound by its 970 EVO's flushes once the drive is loaded. Both are optional, after M23,
which reads the cell as it is. O150 is applied (2026-11-08) and its box is green: a merge reads a
partition's archived copy only when its first intent needs it, and the cell overwriting archived rows
read 0.97 device reads an insert on the Zen1 hosts before and 0.03 after, its rate and tails unmoved. O151 was built as the opt-in
[F138](../../features/wal-segments-written-ahead.md) once a probe met the user's rule (2026-11-08), and
measured (2026-11-09), and its box is green: a shared flush doubled the cell's inserts, and it and the
`direct` mode both lost the mixed bench's write tail, so `buffered` stays the default. O152 was found while F130 was built (2026-11-01): a step's own cpu
read only past its bound halves what the count costs a step, and leaves every shorter step's own
cpu unread, which item 350's attribution read. Optional, after M23. It was measured on the lab
(2026-11-08) and not taken, and its box is green: built with a sample of one step in eight, it left a
scan of `Keyword` 0.13 reads a partition, about 32 µs of the cluster's cpu a second, which no figure
could show, for an estimate where the figure was exact, so every step's stop reads its cpu again.
[O153](../../appendix/optimizations.md#o153-always-on-measuring-logic-behind-a-feature-flag-measured)
was filed at the user's request while item 353's counts were planned (2026-11-01): whether every
figure a node keeps always on, F130's clock and item 353's fault counts among them, each about a
microsecond an operation, is worth compiling out of a product build behind one feature, measured
first. Optional, after M23. It was measured on the lab (2026-11-09) and not taken, and its box is green:
a build with every candidate figure stubbed out moved nothing the cell or a scan of `Big` read past its
noise, so every figure stays in every build, two of them made cheaper on the way.
[O154](../../appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop) was filed
when item 353's fix closed (2026-11-02): the view a capture takes still allocates a few times on its
shard's loop, its delta's copy, its run cursors and their merge, and the allocator's events inside
them hold the long `Big` captures left, about one in 900 on the Zen1 hosts. Optional, after M23,
decided with the user. It is applied (2026-11-08) as [F136](../../features/capture-allocates-nothing.md)
and its box is green: a warmed capture allocates nothing, and the Zen1 hosts' long `Big` captures fell from
21 in 36,428 to 1 in 35,992 over six rounds a side, not disjoint round by round, the cell and the scan
unmoved. ~~Item 353 was found by item 350's
run (2026-11-01): light steps past 100 µs on their own cpu, which on the lab's kernels holds the
interrupts their cpu takes.~~ Item 353, found by item 350's run, is M23's since 2026-11-01 and is drawn
under [Finishing M23](#finishing-m23). [Item 355](../../appendix/resolved/scan-pages-served-in-turn.md)
was found by item 350's confirmation run (2026-11-01): a scan's tablet beside the cell shed for a
minute and given up, ~~every page slot held by pages waiting on their pace. Whether it is M23's is the
user's to decide.~~ its pages starved at their device's pace for eleven seconds at a time, which their
waiter gave up. It is fixed before the rounds again (2026-11-03): a device's pages take and read in
turn, and a page given up is let go; four rounds of the cell beside a scan of `Keyword` met no page
given up and no tablet given up, a page's p99 falling from 4.6 to 13.2 s to 1.5 to 2.1. [Item 357](../../appendix/resolved/preload-sheds-waited-out.md) was found by item 353's
fix's view run (2026-11-02): a preload's inserts shed past its eight sends, which failed the run. It is
fixed (2026-11-02): a preload waits out a shed for a minute, and every node counts its write sheds by
cause, which four preloads of the rounds on the lab found none of. [Item 358](../../appendix/resolved/control-answers-waited-for.md)
was found by item 355's workspace run (2026-11-03): a fixture cluster's first initialization found no
control leader for fifteen seconds under load, both its voters reachable, the second time since
Resolved #337. It is fixed (2026-11-05), and its box is green: the control group threw away every append answer
later than its 50 ms heartbeat interval, Resolved #190's defect, which only the data groups' links had been given a
floor for ([Resolved #358](../../appendix/resolved/control-answers-waited-for.md)).
[Item 359](../../appendix/resolved/the-cells-own-climb.md)
was found by the exit's rounds again (2026-11-03): a whole scan of `Big` lifts the cell's read p99 1.14
times. The scan did not get dearer; the cell reads faster without it since `fd756814`. Item 359 is drawn
here until the user decides whether it is M23's. It was attributed in part on 2026-11-04, by a run of
the Big capture alone and a replay of the scan's reads by fio:
- **It is not the drive's queue.** fio put a scan's reads on the Zen1 970 EVOs and left the cell's
  reads as fast as a control.
- **The slow reads are the Zen1 members' gets that reach their disk**, which carry a loaded 970 EVO's
  read tail.
- **The cell's read p99 climbs as far over the same seconds of an arm with nothing beside it.** So
  whether the 1.14 is the scan's is not yet shown.

The twin, the same day, showed it is not. The scan arm, run with its scan paced to a seventy-fifth of
the default share, read 1.11 times [1.06, 1.21] against the default's 1.14 [1.05, 1.15]. The scan's
reads of the Zen1 drives were cut eightfold, and the cell's reads did not notice. The 1.14 is the
cell's own climb at that point of the capture. Item 359 is resolved as not the scan's
([Resolved #359](../../appendix/resolved/the-cells-own-climb.md)), decided with the user, and its box is green.
[O155](../../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold)
was found by its first run: two scan reads a device collapse a scan's rate ninefold, where O146
measured four at two thirds of sixteen's. It is optional, after M23, since sixteen is the default and
nobody runs two. It was attributed and applied (2026-11-08), and its box is green: a device's share charges
each of few reads its whole latency, so a device's scan reads are never fewer than four. On the lab
(2026-11-09) a scan at two reads named, raised to four, read 1.45 times as fast alone and 1.91 times beside
the cell, the cell unmoved.
[O156](../../appendix/optimizations.md#o156-an-integer-sort-key-priced-beside-a-padded-string) was
found by W1's optional row of sort keys of any `Ord` type, built on 2026-11-05 as
[Resolved #42, #207](../../appendix/resolved/sort-keys-of-any-type.md) and
[F131](../../features/time-types.md): the bench's and TMDB's sorted tables keep the padded string keys
they were written with, and ~~what an integer key would save is unmeasured~~. It is optional, any time,
since no gate is judged on a sorted table's keys. It is measured (2026-11-06), a pair of workloads
differing in the key alone run on titan: an integer key saves a fifth of a resident get of named keys, a
tenth of a range or a page and a ninth of a partition's load from its archive. Moving the bench's or
TMDB's key is a baseline decision left to its owner, and the box is green.
[Item 360](../../appendix/resolved/lab-exit-rows.md)
was found by that change's workspace run (2026-11-05): W7's acceptance table names M23's lab exit as a
test, `a_scan_beside_the_reference_cell_holds_its_budget`, which no function is, so F122's check fails
since M23 was marked delivered. ~~How a lab exit belongs in an acceptance table is the user's to decide.~~
The user decided on 2026-11-05: the check learns rows marked `**Lab exit**`, each held to the page that
records its run rather than to a function. It is fixed the same day, and its box is green
([Resolved #360](../../appendix/resolved/lab-exit-rows.md)).
[Item 338](../../appendix/resolved/resident-floor-reserve.md) was found by X16's first quick pass
(2026-10-29): a node of 1 GiB held about 1.5 GB no figure named, so every shard evicted two fifths of its
rows at every check and the cell's reads stayed on disk. It is fixed (2026-11-05): a check past the
node's memory by more than eviction could free finds it past its floor, counts it and warns, and each
shard keeps a reserve of an eighth of its budget rather than evicting at every check; a node whose floor
at ready leaves its rows nothing is refused at its start. Its box is green.
[Item 340](../../appendix/resolved/orphan-archives-swept.md) was found while item 339 was fixed
(2026-10-30): an archive file no map names is never deleted, as a crash between an archive pass's settle
and its unlink leaves one. It is fixed (2026-11-05): a start sweeps every table's archive directory
after the rehome and before any shard opens a table, and removes only a file no map on disk names, its
log replayed and its index read. Its box is green.
[Item 361](../../appendix/known-issues.md#361-an-archive-the-counters-name-and-the-disk-lost-fails-every-archive-pass-of-its-shard)
was found by reading that fix's archive pass: an archive whose file is gone while the map's counters name
it fails every pass of its shard at its open. It waits on no gate. It is fixed (2026-11-05): a pass skips a
lost archive, counted and warned of once, and goes on, and its box is green
([Resolved #361](../../appendix/resolved/lost-archive-skipped.md)).
Item 363 was found by that fix: a cluster copy that lost an archive keeps refusing its records and is
never repaired from its peers. It waits on no gate. It is fixed (2026-11-28): a read, a pass, a merge or a
cut that meets the lost file quarantines the copy `Unreadable`, and a scrub's digest counts the lost
records, resident ones too, so its group's leader repairs it with no operator, and its box is green
([Resolved #363](../../appendix/resolved/lost-archive-repaired.md)).
Item 469 was found by its leader's row: a shard that leads several groups quarantined at once repairs them
30 s apart, every proposal after the first refused at a stale version. It waits on no gate. It is fixed
(2026-12-11): a shard asks for one group's repair at a time and reads each answer, and an ask refused stale
is asked again once its map has moved past it, and its box is green
([Resolved #469](../../appendix/resolved/stalled-copies-asked-in-turn.md)).
[Item 370](../../appendix/resolved/scan-partition-past-its-budget.md) and
[item 371](../../appendix/resolved/scan-page-over-dead-partitions.md) were found by reading the walk while
[X19](spikes.md#x19-the-edges) was planned (2026-11-07): a partition past half the scan budget, which a
page holds twice, was shed on every ask and never refused by name, and a page over partitions every row
of which was deleted drew for each until it was shed and never moved its cursor, so either scan never
finished. The user chose to fix both inside X19, and both are fixed the same day: a page's draw is judged
by what it would hold, a partition past the budget refused by its key, and every key a page covers moves
it, dead bytes counting toward its bound. Their boxes are green.
[O162](../../appendix/optimizations.md#o162-a-walked-archived-partition-is-copied-while-its-runs-buffer-holds-it)
was found by item 370's fix: a walked archived partition is copied while its run's buffer holds it, so a
page holds it twice. It ~~is optional, any time, and X19's huge partition prices it~~ is required before M24
since X19 (2026-11-07), and has left this subgraph for its place before M24. It is done (2026-11-07,
[F134](../../features/walked-records-uncopied.md)), and its box is green.
[O163](../../appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused)
was found by X19's huge partition: a partition the budget cannot hold is read, or encoded up to the budget,
before it is refused. It is optional, and M24's split and floor leave nothing to refuse for size~~.~~ but a
resident or overlaid row past half the budget, item 377, since the floor ([F135](../../features/scan-budget-floor.md))
holds a row once. It is done for those (2026-11-28): one is refused after its first encode step, by what that
piece projects its page will hold, and an overlay's before its archive is read; ~~item 377 is still open~~ item 377
is resolved since (2026-12-04), so the projection counts the parts once and refuses only what the budget could
never hold.
[Item 372](../../appendix/resolved/encode-cost-relearned.md) was found by X19's own run: one slow first encode
step could hold a table's steps at a row or two for its shard's life, since a step of fewer than eight rows
taught its cost nothing. It is fixed the same day, and its box is green.
[Item 374](../../appendix/resolved/scan-draws-held-and-waited.md) was found by X19's listing on its side
cluster: pages each read a large partition and waited for room for its copy, so eight streams over 16 MiB
objects listed one in two minutes, their reads thrown away. It is fixed the same day, a wave drawing its
partitions' copies with their reads, and its box is green.
[O164](../../appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones),
[O165](../../appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call),
[O166](../../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record) and
[O167](../../appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)
were found building [F133](../../features/bounded-records.md) (2026-11-07): a partition past 128 records has its
records grown to fit an index page's count, a get's load still validates every piece in one call, a snapshot cut
and an export fold a partition in pieces, and a merge that rewrites a large partition rewrites every piece. Each is
optional, any time, and none is before M24. O164 is applied (2026-11-29): a slot past its count packs its pieces in
runs, so a partition is cut within the bound up to 945 records, a cluster's once wire 23 is activated. O165 is
applied (2026-11-29): the loader checks a get's pieces in its own task, a sleep between two, and the loop only makes
each an archive. Building it found
[O201](../../appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call):
a get that merges a partition's pieces under its resident rows deserializes every piece in one call. ~~It is optional,
any time.~~ It is acted on (2026-12-12), and its runs found
[O227](../../appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call) and
[O229](../../appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop): a write into a partition held in place in pieces deserializes it in
one call, and an eviction drops a loaded partition's tree in one; both are applied (2026-12-23). Their change fixed
[item 504](../../appendix/resolved/apply-reads-left-unlisted.md) (a partition an apply read for a write that wrote
nothing stayed off its eviction list), and their runs found
[item 505](../../appendix/known-issues.md#505-a-write-that-deserializes-a-held-copy-where-it-stands-leaves-the-copy-counted-at-its-held-bytes)
(a write that deserializes a held copy where it stands leaves it counted at its held bytes) and
[O246](../../appendix/optimizations.md#o246-a-get-beside-an-evicted-trees-freeing-waits-out-several-of-its-pieces)
(a get beside an evicted tree's freeing waits out several of its pieces), any time. Their workspace run found
[item 506](../../appendix/resolved/tombstones-swept-under-a-read.md)
(a delete of an archived row of a partition in pieces comes back after a restart on XFS), from before them. O166 is applied (2026-11-29): a snapshot, a backup and an export carry a partition in pieces as its records,
file format 4, a cluster's once wire 24 is activated, and the install writes them as they came. O167 is applied
(2026-11-29): a merge rewrites only the pieces its batch and its fragments land in, found by the pieces' first keys,
and an archive pass moves only the pieces in the archives it empties.
[Item 376](../../appendix/resolved/dead-archived-bytes-counted.md) was found by a review of O162's design
(2026-11-07): since F133 a dead archived partition's bytes counted toward no bound of its page, so a page over
dead partitions read past every one of them to its range's end, ended only by its budget. It is fixed in F134's
change, and its box is green.
[O168](../../appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)
was found by F134's lab run (2026-11-08): a partition a merge left with a fragment over its base is folded into
pieces of the page's own, holding every record until the last piece, so it still costs its page twice its bytes,
and one of 17 MiB was refused on a four-shard node. It is optional, and M24's split bounds what a page of a
sorted partition holds. It is applied (2026-11-29): the fold reads its base a record at a time and gives each
record's room back once it has read past it, so such a page draws its bytes and one record's room, 1.015 times
a 64 MiB partition's where it drew 1.999, and E2's 17 MiB partition is served on a four-shard node. An overlay's fold
~~keeps its draws, which stay item 377's~~ draws the same way since item 377's fix.
[O169](../../appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight)
was found by the same run: a paced walk that hands every row out is 2% slower on F134. Its reads spend longer in
flight, and the device-time pace charges that time. ~~Fresh heap pages faulted in for each read are the first
suspect. It is optional, and is to be attributed first.~~ Attributed and not taken (2026-11-30): it was fresh
pages F134's shards pinned as they issued its reads, and no build since pays it, in process or over the wire, so
no pool of read buffers is built.
Item 375 was found by F133's timing: a page of a 64 MiB partition in bounded records still delays a get on its shard past
a millisecond about once a page, at most 2.7 ms, unchanged by a smaller bound. ~~It is to be attributed first; M24's
split and O162 each cut the fresh memory a page holds, the first suspect. O162, built as F134, halved that
memory, and the tail stayed as it was (2026-11-08). It waits on no gate.~~ Attributed (2026-11-29,
[Resolved #375](../../appendix/resolved/page-hold-was-a-shared-cpu.md)): each such get was the shard waiting for its
cpu, cpu 16 on europa, behind another process's thread, and with the shard on a core of its own none passed 1 ms.
It found [item 471](../../appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page),
a page's merge polls past 100 µs, and [item 472](../../appendix/resolved/timings-placed-off-pinned-cores.md),
a `taskset` that places no shard. ~~Neither waits on a gate.~~ Item 471 waits on no gate. Item 472 is resolved
(2026-12-12): each in-process timing places its shards off every pinned core and says where they ran.
[Item 377](../../appendix/resolved/resident-row-held-once.md)
and [item 378](../../appendix/resolved/update-row-bound.md)
were found building [F135](../../features/scan-budget-floor.md) (2026-11-08). The floor holds a row once, the user's
choice, so a resident or overlaid row, which its page ~~holds~~ held about twice, ~~is still~~ was refused past half
the budget, a row past 32 MiB at the defaults. It is fixed (2026-12-04): a row past a step's bytes is never copied
by a fold, handed out where it lies, and every other part and record is let go as the fold passes it, and its box
is green. It found [item 481](../../appendix/resolved/fragment-row-held-once.md): a lone row in a fragment ~~is still~~ was
folded, so held twice until a merge writes it into the base. ~~It waits on no gate.~~ It is fixed (2026-12-15): such a
fragment is handed out where it lies, a page whose fold room could never fit its budget draws the least, and its box
is green. And a node ~~floors~~ floored its budget by its own request body bound, so a row an update grew past it, or one
written through a peer of a larger frame, ~~can still be~~ could be refused. ~~Neither is~~ Item 378 ~~is~~ was not named before a
gate. It is fixed (2026-12-04): every update is held to its node's row bound at apply, the same on every copy once
wire 25 is activated, every peer link refuses a peer naming another frame, and a cluster node floors at its frame, and
its box is green.
[Item 364](../../appendix/resolved/dropped-client-connects-quietly.md)
was found in O156's runs on titan (2026-11-05): a client dropped while its pool was opening a connection
logged an ERROR at the hand-off to its stopped proxy, in every bench run. It is fixed (2026-11-06): the
hand-off is outside `connect_to`'s logged span and refuses a dropped client's connection quietly, and its
box is green.
[Item 352](../../appendix/resolved/core-probes-off-the-loop.md), found while item 351 was planned, is fixed
(2026-11-05): a shard probed its groups' cores on its loop after every applied batch, 660 times in six seconds
of writes in the fixture; a probe is now the tick's, at most once a second, on a task of its own, and its box is
green.
[O157](../../appendix/optimizations.md#o157-a-nodes-heap-on-transparent-huge-pages) was found by its run
on europa's loopback cluster: mimalloc madvises its arenas for huge pages, about a quarter of a gibibyte
of every node's floor. It is optional, any time, and wants a before and after on the lab first. It is
measured and not taken (2026-11-06): without huge pages a node holds half as much at ready and a tenth less
loaded, and the cell's tails lose at 6 GiB and at 1 GiB, so every node keeps them; offering them to a
small node's deployment is on the todos. Its box is green.
[O158](../../appendix/optimizations.md#o158-what-openraft-holds-of-every-nodes-floor) was found by the
same run's heap profile: openraft allocates every group's engine queue to 4,096 commands, #191's shape
again, and its runtime stats about 40 MiB a node, about 0.2 GiB of a node's heap. Optional, any time. It is applied
(2026-11-05) through forks of openraft and base2histogram the workspace patches in, and measured on the
lab: a side cluster node's resident set at ready fell from 1.13 to 1.19 GiB to 283 to 289 MiB, and once
loaded from 2.2 GiB to 1.38 to 1.43, the cell's foreground unmoved. Its box is green.
[O140](../../appendix/optimizations.md#o140-a-resident-reads-p99-beside-the-cells-inserts-is-six-times-scylladbs-on-the-same-hosts),
filed from X20, is measured (2026-11-06): the cell's read p99 beside its inserts was item 352's and the
longest holds behind its p999 O159's, and with both fixed it reads at 0.77 ms where ScyllaDB's cell, its
writes synced as Shoal's are, reads at 3.11. Its box is green.
[O159](../../appendix/optimizations.md#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds)
was found by O140's attribution (2026-11-05): with item 352 fixed, the longest things holding a Zen1
shard's loop beside the cell's inserts were a compacted segment's checkpoint write, 16 ms, and its
evictable marking, 4 ms, about every six seconds. The user decided to fix both, and they are built
(2026-11-06): the write's capture and encoding are its task's, a group a step, and the marking takes 256
partitions a step from the second inbox. On the lab both holds became steps of a quarter of a millisecond
at most, and its box is green.
[O160](../../appendix/optimizations.md#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds)
was found by its A/B: what holds a Zen1 shard's loop longest after it is the loop's tick, 0.4 ms ten times
a second, and a sealed segment, 0.5 ms. It is optional, any time, and wants a measurement first.
[O161](../../appendix/optimizations.md#o161-a-wal-batch-is-made-durable-by-a-flush-where-a-fua-write-would-do)
was found by O140's ScyllaDB run with each write synced (2026-11-06): its commit log's writes were made
durable by FUA writes and its inserts answered at 2.5 ms, where Shoal's WAL flushes each batch. Optional,
any time, a drive's FUA measured first. Measured the same day and not taken: on titan's 970 EVO a FUA write
costs twice a write and a flush, so the WAL keeps its flush. Its box is green.

The work found on the way waits on no gate. ~~Its two defects to reproduce are recorded on
[W1's page](prerequisites.md#found-on-the-way) and are filed once a test shows them; the rest are on
[Known Issues](../../appendix/known-issues.md) and [Optimizations](../../appendix/optimizations.md).~~
Its two defects to reproduce, recorded on [W1's page](prerequisites.md#found-on-the-way), were each
shown by a test on 2026-11-05: a bundle that does not validate ended its node, filed and fixed as
[item 362](../../appendix/resolved/unreadable-bundle-ends-its-connection.md), and the stream budget is
[item 204](../../appendix/resolved/stream-budget-a-nodes.md),
filed before W1 was written and fixed the same day: one bucket a node. The rest are on [Known Issues](../../appendix/known-issues.md) and
[Optimizations](../../appendix/optimizations.md).

## The whole plan

Every piece of work above in one diagram, from the contract to ~~the ordered listing~~ M27 and the work before the
merge, the ordered listing carried to the filesystem plan on 2026-12-28: W1's rows,
including the optional ones its own page lists, every spike, every question a gate is closed by, each
gate, M23's steps and its exit, M24's steps and its exit, [W42](scan-speed.md#the-order)'s levers, the work beside the gates,
the steps the *After M24* box is built in, M25's steps and its exit, and everything found on the way. W1's optional counters of walks are F123, M23's first step, and its
optional sort keys of any `Ord` type are Resolved #42, #207 and F131 (2026-11-05). ~~It reads
top to bottom. A column with a title is a set of boxes with no order among them, and an arrow to its
title reaches every box in it.~~ It reads top to bottom, its groups closed until ▸ opens one, and an arrow
to a group reaches every box in it. `f` draws it full screen, and [the whole plan, full width](whole-plan.md)
draws it beside the book's sidebar.

```reef
root = "scans-plan"
height = "80vh"
page = "whole-plan.md"
```

M23's steps are drawn by what each needed, not by the order they were committed in: F123's counters
needed nothing of the others, and the pace in device time needed the reads in runs it paces. A gate's
questions are its "closed before it" on [the milestones page](milestones.md#the-gates); ~~X21 and X22
close Q40 and Q41~~ X21 closed Q40 with the user (2026-11-19) and X22, carried to the filesystem plan with M28 on 2026-12-28, closes Q41 there, and ~~Q37 is asked again with scan work on executors of its own~~ X42 asked Q37 again and settled it on the shards (2026-11-18). ~~The parts' diagrams
above stay beside this one and say the same thing; a change to a box is made on both.~~ The parts' diagrams
above are views of the same nodes as this one, so they cannot say different things. M25's three reviews are
groups of their own here, as M25's diagram drew them, where this diagram once drew their items in a line.

## Keeping it current

**Whoever finishes a piece of work turns its box green in the same change**, ~~with a ✅ at the start of
its label and `:::done` after it, as the object storage part's boxes were turned
([its page](../../object-storage/whats-left-todo.md#keeping-it-current))~~ by setting `status: done` on its
node under `plan/`. A piece of work that is added,
split or dropped is added, split or dropped ~~here too~~ as a node there, with `needs` for what it requires,
a `docs` link to the page that says what it is, and since 2026-11-18 a `description` of its own whose `why` says
what is wrong or missing without it and whose `what` says what is true once it is done, which every node carries
and a finished one keeps true to what was built; an optional one ~~says *(optional)* in its
title~~ is `optional: true`, with `helps` for what it feeds. **Every defect and optimization found on the way
is drawn here in the same change that files it**, a node in the group where it belongs, and a gate built in
steps is drawn down to them, as M23 is. ~~**Every box is on [the whole plan](#the-whole-plan) as well**, and
changed there in the same change.~~ A node is written once, and every view that shows its group draws it.
`mdbook-reef check docs` holds every id, arrow and link before a change is committed. The conventions are
`CLAUDE.md`'s, under *Planning Docs*, and the reef skill's.

## Related

[W1](prerequisites.md) for the rows the gates begin with; [Spikes](spikes.md) for what has to report
first; [Milestones](milestones.md) for what each gate delivers; [W13](contract.md) for the questions and
the record.
