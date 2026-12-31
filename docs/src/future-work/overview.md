# Future Work

**Nothing in this part is built.** It holds plans for features Shoal does not have yet, a subchapter
each, written before any of their code so that the design, its costs and the order of its work can be
argued with while they are still cheap to change. [Direction](../direction/overview.md) is the other
forward-looking part of the book, and it records directions; this part records plans, each with the
gates that would deliver it.

## The plans

| Feature | Pages | Status |
| --- | --- | --- |
| [Scans](scans/overview.md), and listing a bucket's objects | W1–W13; spikes X16–X22; milestones M22–M28 | Planned on 2026-10-25; its contract agreed on 2026-10-29. Built: the bench's scan kind and event (F115), the admission class (F116), the scan class (F117), the scan budget (F118), the scan pacing (F119), one operation a record read (F120), merges written in key order (F121). Spikes: X16 measured, X20 read and run. M22 delivered (F122) on 2026-10-30 |
| [Block volumes](volumes/overview.md), a host's block device on a writer lane | W14–W27; spikes X23–X30; milestones M29–M34 | Planned on 2026-10-26. Nothing built, no spike run, no gate set |
| [A network filesystem](filesystem/overview.md), mounted through FUSE | W28–W41; spikes X31–X36; milestones M35–M39 | Planned on 2026-10-26, after block volumes, whose lane its files' bytes travel. Nothing built, no spike run, no gate set |

```mermaid
flowchart LR
    classDef done fill:#2e7d32,stroke:#1b5e20,color:#ffffff
    F41["✅ F41 Read<br>consistency levels"]:::done
    F73["✅ F73 More than one<br>frame for one query"]:::done
    F74["✅ F74 Client routing<br>by topology"]:::done
    F75["✅ F75 Cancel on<br>the client wire"]:::done
    F80["✅ F80 The object wire<br>and buckets' handle"]:::done
    F87["✅ F87 The walk of<br>one tablet's rows"]:::done
    Scans["Scans<br>W1 to W13"]
    Listing["Listing a bucket's<br>objects, W9"]
    F41 --> Scans
    F73 --> Scans
    F74 --> Scans
    F75 --> Scans
    F87 --> Scans
    Scans --> Listing
    F80 --> Listing
```

Scans stand on what is built: the walk of one tablet's rows is a scan's engine on a tablet, the read
levels are what a page is served at, the route table is what a client's driver reads, streams carry a
long answer and `Cancel` stops one; a listing adds the object wire's buckets.

```mermaid
flowchart LR
    classDef done fill:#2e7d32,stroke:#1b5e20,color:#ffffff
    F85["✅ F85 Devices<br>and pools"]:::done
    F86["✅ F86 Replicated pools<br>and the object lane"]:::done
    F88["✅ F88 Recovery<br>and moves"]:::done
    F89["✅ F89 Scrub<br>and repair"]:::done
    F92["✅ F92 Reclamation and<br>a device's life"]:::done
    F68["✅ F68 Conditional<br>writes"]:::done
    F79["✅ F79 Buckets<br>in a schema"]:::done
    Volumes["Block volumes<br>W14 to W27"]
    Files["A network filesystem<br>W28 to W41"]
    F85 --> Volumes
    F86 --> Volumes
    F88 --> Volumes
    F89 --> Volumes
    F92 --> Volumes
    Volumes --> Files
    F68 --> Files
    F79 --> Files
```

Block volumes stand on the object store's devices, placement, lane handoff, recovery, scrub and
reclamation, and add a write path with no commit a write: one writer numbers its writes and sends each
to its stripe's holders. A network filesystem writes its files' bytes on that lane under a write lease,
keeps its namespace in generated tables as a bucket keeps its metadata, conditions its changes as F68's
writes are conditioned, and adds a command of several writes in one tablet. Only two of its gates wait on
the volumes' work: M36 on one row of theirs and M38 on their M32 ([below](#between-the-plans)).

## Between the plans

The diagrams above draw each plan on what is built; these draw the plans on each other, gate by gate, as
each plan's own What's left to do draws its work ([scans](scans/whats-left-todo.md),
[volumes](volumes/whats-left-todo.md), [the filesystem](filesystem/whats-left-todo.md)). An arrow points from
a piece of work to what requires it, a box with a dashed border is optional work, and the full list of what
each gate waits on is on its plan's milestones page.

**Block volumes and the filesystem.** Two of the filesystem's gates wait on the volumes' work, and nothing of
the volumes' waits on the filesystem's:

```mermaid
flowchart TB
    classDef done fill:#2e7d32,stroke:#1b5e20,color:#ffffff
    subgraph vol["Block volumes"]
        VBind["✅ A W14 row: bindings and<br>a pool's write policy"]:::done
        VX24["X24 One 4 KiB write,<br>three ways"]
        V29["M29 The harness"]
        V30["M30 The lane<br>on one node"]
        V31["M31 Across nodes"]
        V32["M32 Placement<br>under a writer"]
        V33["M33 The host<br>block device"]
        V34["M34 Snapshots<br>and clones"]
    end
    subgraph fs["A network filesystem"]
        F35["M35 The engine's<br>capabilities"]
        F36["M36 The namespace<br>on one node"]
        F37["M37 Across groups"]
        FX35["X35 A call-back,<br>priced"]
        F38["M38 File data<br>on the lane"]
        F39["M39 The FUSE mount"]
    end
    V29 --> V30 --> V31 --> V32 --> V33 --> V34
    VBind --> V30
    F35 --> F36 --> F37 --> F38 --> F39
    VBind --> F36
    V32 --> F38
    VX24 --> FX35
    FX35 ----> F38
```

- **M36 needs one row of the volumes'**, bindings and a pool's write policy, since a tree binds an attached
  pool ([W31](filesystem/namespace.md#the-declaration)). ~~It lands at the volumes' M30, or at M36 should that
  come first.~~ ✅ Built ahead of both gates by [F198](../features/pool-write-policy.md) on 2026-12-30.
- **M38 waits on the volumes' M32**, since a file's bytes travel the lane, which M32 makes safe under moves,
  rebuilds and scrubs. The volumes' other four rows the filesystem shares, the client lane, the lane queue,
  the node ceiling and the bench's block kinds, land by their M31, so they need no arrow of their own
  ([W28](filesystem/prerequisites.md#required-shared-with-block-volumes)).
- **X35 reuses the volumes' X24 spike build**, a holder and a writer of the lane's shape.
- **Nothing of the volumes' waits on the filesystem's.** Client registrations, server pushes and the
  one-tablet command would help them and are optional there ([W14](volumes/prerequisites.md#optional)).

So the filesystem's M35 to M37 can run beside the volumes' gates, and the volumes' M33 and M34 beside the
filesystem's M38 and M39. Volumes come first by the decision of 2026-10-26
([the filesystem's overview](filesystem/overview.md#decisions-taken-on-2026-10-26)), since a file's bytes
travel their lane.

**Scans and the other two.** No gate of either plan waits on a gate of the scans', and no gate of the scans'
waits on theirs. Two pieces of optional work wait on scans:

```mermaid
flowchart LR
    classDef done fill:#2e7d32,stroke:#1b5e20,color:#ffffff
    classDef optional stroke-dasharray: 5 5
    S23["Scans' M23 The walk<br>rebuilt for load"]
    S25["Scans' M25 Scans<br>across a cluster"]
    Checks["The filesystem's: a tree's<br>checks as scans (optional)"]:::optional
    List["The volumes': listing<br>a set's volumes (optional)"]:::optional
    S23 --> Checks
    S25 --> List
```

Until the scans' M25 a volume is attached by its name ([W16](volumes/volumes-and-rows.md#the-clients-handle)),
and until their M23 a tree's checks walk its tablets as [F87](../features/tablet-walk.md)'s walk does today
([W28](filesystem/prerequisites.md#optional)).

**Where the plans meet without an arrow.** Three places, each settled once, by whichever plan is built first:

- **A partition's placement.** The filesystem's supplied hashes
  ([W31](filesystem/namespace.md#keys-that-place-themselves), at M35) and the scans' declared order
  ([W8](scans/declared-order.md#where-a-partition-lives), at M27) are one lever: a partition's `u64` made of
  tablet bits and something else, never gxhash of its whole key. Their layouts differ, W31 keeping eight bits
  below the tablet for splits down to 2^20 tablets and W8 a fixed twelve. A partition's key is persisted, so
  the layout is settled before the first of the two lands, and the second reuses it.
- **A table shard's queues.** The scans' class ([W7](scans/isolation.md#cpu), at M23) and the namespace queue
  ([W37](filesystem/isolation.md#the-namespace-queue), at M36) each add a queue to every table shard at a
  100 µs goal. Neither needs the other; the second built sets its shares beside the first's.
- **Grants.** The scans add a `scan` privilege, the volumes a `volumes:` entry and the filesystem a `trees:`
  entry, each grantable behind a wire version of its own, numbered in the order they land. Whether `all`
  includes what each adds is one question: the scans' [Q39](scans/contract.md#questions-to-answer) at M25,
  and [Q60](filesystem/contract.md#questions-to-answer) before the volumes' M31 and the filesystem's M37.

**Keeping it current.** A box drawn here is turned green in the same change that turns its plan's own, and an
arrow that a plan adds, moves or drops between plans is added, moved or dropped here too.

## How a plan here is written

Each plan keeps the shape the object storage part's plan took, and the rules `CLAUDE.md` gives every
planning doc:

- **An overview** with what is asked for, numbered as requirements; the decisions taken with the user,
  dated; a vocabulary checked against the book's; the constraint every page inherits; the chapter; and
  its dependency graph.
- **A page of prerequisites first**, each labelled required or optional by one stated rule, with why.
  Nothing required is skipped to reach a gate sooner.
- **Design pages lettered `W`**, each with the sections Context, What exists today, The design,
  Alternatives rejected, What it costs, What it breaks, Invariants to uphold, Prerequisites, How it
  would be measured, Acceptance tests and Related. Where a question is open the page names a preferred
  direction and the question carries its gate.
- **A contract and its questions**: numbered properties, each beside the violation that breaks it and
  the tests that own it; questions, each with the gate it blocks and the evidence that settles it; and
  the decision record.
- **Spikes**, each saying in advance what result would change the design; **milestones**, each with
  what it waits on, what lands first, what it delivers and what proves it; and **a page that draws all
  of it** as mermaid, done boxes green, optional ones dashed.

A statement about Shoal cites a file and a line read on the day it was written; a statement about
another system cites where it was read, or says it was recalled.

## Numbering

`W` pages are numbered once across this part and never reused: Scans has W1 to W13, W42 and W43, ~~and the next plan
begins at W14~~ Block volumes W14 to W27 and A network filesystem W28 to W41, and the next plan begins at
~~W42~~ ~~W43~~ W44, Scans having taken W42 on 2026-10-29 and W43 on 2026-11-22. Everything else continues the book's own sequences, so a number names one thing in this book:
requirements from R19, contract properties from P20, questions from Q33, spikes from X16 and milestones
from M22 were Scans'; from R27, P27, Q43, X23 and M29 Block volumes'; from R34, P36, Q53, X31 and M35 A
network filesystem's; Scans then took Q62 and X37, X38 on 2026-11-14, X39 to X41 on 2026-11-15, X42 on 2026-11-18, and Q63, X43 and M40
on 2026-11-22, and X44 on 2026-11-27; the `shoalctl` plan, drawn in reef, Q64, Q65 and X45 on 2026-12-22; the
filesystem plan, drawn in reef, Q66, and M41 on 2026-12-28; Scans ~~Q64 again on 2026-12-27, in M40's review, so two questions bear that
number~~ Q67 on 2026-12-27, in M40's review (filed as Q64 and renumbered on 2026-12-28), and X46 the same day; and the
next are R42, P45, ~~Q62, X37~~ ~~Q63~~ ~~Q64~~ ~~Q65~~ ~~Q66~~ ~~Q67~~ Q68, ~~X38~~ ~~X39~~ ~~X42~~ ~~X44~~ ~~X45~~ ~~X46~~ X47 and ~~M40~~ ~~M41~~ M42. `F`, `O` and item numbers
are the book's own, and ShoalCtlImprovements' F172 to F181, O242 to O245 and items 496 to 502 and 507 to 515 became
F188 to F197, O260, O256 to O258 and items 555 to 570 as it was put onto ScanSupport, as FileSystemSupport, on
2026-12-30; the next ~~are F198, O261 and item 571~~ ~~are F199, O262 and item 576~~ are F199, O262 and item 577, since F198
(2026-12-30), items 571 to 575 (2026-12-30), O261 (X24's finding, 2026-12-31) and item 576 (X25's, 2026-12-31) were taken
in the filesystem plan. When a plan's work ships, `F` pages say
what was built and what it cost, and the `W` pages stay the design record, as the object storage part's
`S` pages did.

## When a plan leaves this part

Once a plan's first gate is set, its subchapter may move to a part of its own, as Object Storage has
one; its pages keep their numbers wherever they go. A plan dropped is struck through here with its
reason, never deleted.

## Related

[Object Storage](../object-storage/overview.md), the worked example of a plan and its delivery;
[What's left to do](../object-storage/whats-left-todo.md) there, the diagram this part's diagrams
follow; [Direction](../direction/overview.md); [TODOs and Unbuilt Work](../appendix/todos.md), where
work not yet planned is filed.
