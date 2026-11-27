---
id: "m25steps"
title: "M25's steps and its exit"
group: "scans-plan"
needs: ["Q38", "Q39", "I387"]
docs: ["../whats-left-todo.md#finishing-m25", "../milestones.md#m25-scans-across-a-cluster", "../m25-exit.md"]
nodes:
  - id: "m25-amend"
    title: "The plan's amendments to Q38, drawn"
    status: done
    docs: ["../contract.md#amended-at-m25s-plan-2026-11-15"]
    description:
      why: "Q38's record had a copy behind a floor refuse with its applied index, which no frame carries, and a review of M25's plan found six more rules that could not be built as written."
      what: "Seven amendments stand beside Q38's record, among them a refusal without its index and a page judged against the floor held at its ask, and they are what M25 built."
  - id: "I403"
    title: "Item 403: a write dropped part way leaves a frame's rest to the next"
    status: done
    needs: ["m25-amend"]
    docs: ["../../../appendix/resolved/torn-client-write.md"]
    description:
      why: "A client's write dropped part way through a frame left its connection in the pool with half a frame sent, and the node read the next frame written there as that frame's rest."
      what: "A write that stops part way tears its connection: it writes nothing more, its pool never hands it out again, and the answers owed on it fail as a lost connection's do."
  - id: "F151"
    title: "F151 The scans' wire version and grant"
    status: done
    needs: ["I403"]
    docs: ["../../../features/scan-wire-version.md"]
    description:
      why: "A cluster node granted no connection scans and committed no `scan` in a grant, since a member built before scans cannot read the privilege's name, and nothing said when a cluster could."
      what: "Scans ride wire version 18: once a cluster activates it, its nodes grant a connection scans at its accept and commit `scan` in grants; below it a page is refused by name."
  - id: "I404"
    title: "Item 404: a bootstrap's grants commit scan before activation"
    status: done
    needs: ["F151"]
    docs: ["../../../appendix/resolved/seeded-scan-grants.md"]
    description:
      why: "A bootstrap committed the grants a node's `auth` section seeded as written, so `scan` entered a cluster's first state below every activation, where a member built before scans cannot read it."
      what: "A bootstrap's seeded grants are held to the scans' wire version as any grant is, `scan` taken out and warned of, and `shoaladm`'s bootstrap grants it again once it has activated 18."
  - id: "F152"
    title: "F152 A cluster node's page: voters, floors, barriers"
    status: done
    needs: ["I404"]
    docs: ["../../../features/cluster-scan-pages.md"]
    description:
      why: "A cluster's copies may be learners, installing, quarantined or behind, and a node had no rule for which copy a client's page may read or how far along its group's log."
      what: "A cluster node reads a client's page from voters' copies alone, each group at or past its floor and at `Quorum` past a barrier, waiting off the loop, its answer naming each group's boundary."
  - id: "I393"
    title: "Item 393: a get at One on a learner's shard is served from its copy"
    status: done
    needs: ["F152"]
    docs: ["../../../appendix/resolved/learner-copy-get.md"]
    description:
      why: "A get at `One` that reached the shard of a move's destination before the move was published was answered from the learner's copy, which may be far behind or rebuilt empty."
      what: "A read whose copy here its map marks a move's learner is refused before anything waits, `Unavailable` to a client and `StaleTopology` to a peer, F152's voter rule held for a get."
  - id: "m25-deal"
    title: "The lanes dealt and taken, shared with the bench"
    status: done
    needs: ["I393"]
    docs: ["../../../features/cluster-scan-driver.md", "../copies-two-ways.md#what-it-says-for-the-design"]
    description:
      why: "X38's rule for dealing a scan's tablets to members' lanes and taking from the others' lived in the bench's driver alone, and the client's driver over a cluster needed the same rule."
      what: "The dealing and taking are one pure rule in `shoal-proto`, seeded by its caller, that the bench's driver and the client's both deal by; leaders first is a third choice beside followers and voters."
  - id: "F153a"
    title: "F153 The client knows its cluster"
    status: done
    needs: ["review152"]
    docs: ["../../../features/cluster-scan-driver.md"]
    description:
      why: "M24's driver read a standalone node and knew no cluster: it named its cluster nil and kept no floor, and a client pinned to its endpoints holds only some of a cluster's copies."
      what: "A scan starts from its client's first pushed map, telling a standalone node from a cluster, refuses a pinned client by name, holds a resumed token to its cluster and resolves its level once."
  - id: "F153b"
    title: "F153 The driver over a cluster"
    status: done
    needs: ["F153a"]
    docs: ["../../../features/cluster-scan-driver.md"]
    description:
      why: "A client had no way to read a cluster's table whole: nothing dealt its tablets over the members' copies, kept a group's floor, or sent a refused tablet to another copy."
      what: "A client's scan of a cluster deals every tablet once to a voter copy's lane, keeps a floor a group, drops any page read below it, and asks another copy whenever one refuses."
  - id: "I401"
    title: "Item 401: with no authentication, one slow reader sheds every client's scans"
    status: done
    needs: ["F153b"]
    docs: ["../../../appendix/resolved/anonymous-scan-share.md"]
    description:
      why: "On a node that authenticates nobody every connection was one principal, so a slow reader's unwritten answers took that principal's half of the scan budget and every other client's pages were shed."
      what: "On such a node what a connection's pages hold of the scan budget and of a shard's waiting places is counted by the connection, so a slow reader holds its own share alone."
  - id: "I402"
    title: "Item 402: a client sending no cancels gives a page's place back early"
    status: done
    needs: ["I401"]
    docs: ["../../../appendix/resolved/uncancelled-page-place.md"]
    description:
      why: "A client sending no cancels gave an abandoned page's place back at once while its node still owed the page, so the next page placed on that connection was shed for its bound."
      what: "Such a client leaves an abandoned page's slot to its connection's reader, which gives the place back as the answer arrives or the connection ends, as the node gives back its own."
  - id: "m25-fail"
    title: "A kill, a move, a restart, held to the oracle"
    status: done
    needs: ["review153"]
    docs: ["../../../features/cluster-scan-driver.md#tests"]
    description:
      why: "Only synthetic routes had tested the driver: nothing showed a client's scan of a real cluster reads every row once through a kill, a move, a lagging copy, a learner or a restart."
      what: "Fixture rows scan a cluster through a copy killed under a page, a move, a copy behind its floor, a learner and a resume on a fresh client, every history held to M22's oracle."
  - id: "F154"
    title: "F154 The bench on client pages"
    status: done
    needs: ["m25-fail"]
    docs: ["../../../features/bench-client-scans.md"]
    description:
      why: "`shoaladm bench` scanned a table by every member's admin walk, which answers a page with its keys alone, while M25's exit had to measure a client's scan beside the reference cell."
      what: "The bench scans through a client's pages by default, a spec from before reading back as the walk, and records each page under the member that answered it and whether it led."
  - id: "m25-close"
    title: "The workspace run, a review, the cell before and after"
    status: done
    needs: ["review25"]
    docs: ["../whats-left-todo.md#finishing-m25"]
    description:
      why: "M25's whole change was not yet run as one workspace, read for security by fresh reviewers, or measured on the reference cell, which it touches at a connection's accept and a get's learner check."
      what: "The workspace passed whole, the security review's eight defects are fixed, and on titan the reference cell and the cluster overhead arm were within on every figure against the commit before M25."
  - id: "m25-exit"
    title: "The exit's rounds on the lab"
    status: done
    needs: ["m25-close"]
    docs: ["../m25-exit.md"]
    description:
      why: "Nobody knew whether the cell keeps W7's budget beside a client's whole scan of a cluster, whether that scan reads every row once, or whether reading followers or leaders costs the cell more."
      what: "The cell held W7's budget beside a whole scan of either table, every scan handed out every row once, followers and leaders cost the cell the same, and the run found item 423."
  - id: "I423"
    title: "Item 423: a client on its node's host paced as the network's link"
    status: done
    needs: ["m25-exit"]
    docs: ["../../../appendix/resolved/own-host-scans-unpaced.md"]
    description:
      why: "A client on a node's own host that reached it at the host's network address, as a cluster's routed client does, was paced as the network's link though its bytes rode loopback."
      what: "A connection is judged by both its ends: one whose peer is an address of the node's own host rides loopback and is paced on nothing."
  - id: "m25-again"
    title: "The rounds again on item 423's fix"
    status: done
    needs: ["I423"]
    docs: ["../m25-exit.md#the-rounds-again-on-item-423s-fix"]
    description:
      why: "Item 423's fix changed how much of a scan europa's node answers, so the exit's verdicts on the budget and on every row read once were read again on it before M25's delivery."
      what: "On the fix europa's node paced nothing, the cell held W7 as before, every scan read its rows once and `Big` alone read faster; M25 was delivered on it."
---
# M25's steps and its exit

M25's steps in the order they were built, its exit on the lab and the rounds again, drawn on [Finishing M25](../whats-left-todo.md#finishing-m25).
