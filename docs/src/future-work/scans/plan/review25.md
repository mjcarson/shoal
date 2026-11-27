---
id: "review25"
title: "Found by M25's security review"
group: "m25steps"
needs: ["F154"]
docs: ["../whats-left-todo.md#finishing-m25"]
nodes:
  - id: "I412"
    title: "Item 412: a page left to a connection that ended kept its slot"
    status: done
    docs: ["../../../appendix/resolved/left-page-slot-forgotten.md"]
    description:
      why: "A client sending no cancels left an abandoned page's slot to its connection's reader; when the connection ended first, as a killed node ends it, the slot and its socket stayed for good."
      what: "A connection that ends forgets every page slot left to it, as it forgets a stream bundle's, so repeated failovers no longer grow a client's open files."
  - id: "I413"
    title: "Item 413: a stopped reader read too late"
    status: done
    docs: ["../../../appendix/resolved/stopped-reader-checked-before-return.md"]
    description:
      why: "A page's ask read whether its connection's reader had stopped only after its pool's return had cleared the mark, so a page written there waited out its whole wait."
      what: "The mark is read before the connection goes back to its pool, and a page written to a connection whose reader has stopped is forgotten at once, its slot and place with it."
  - id: "I414"
    title: "Item 414: a scan took another cluster's map"
    status: done
    docs: ["../../../appendix/resolved/cluster-scan-held-to-its-cluster.md"]
    description:
      why: "A cluster's scan took any newer map its client was pushed, another cluster's on the same hosts and ports too, and counted a member's copy as often as a frame named it."
      what: "A newer map of another cluster ends the scan `WrongCluster` by name, and a member holds one copy of a tablet however often a frame names it."
  - id: "I415"
    title: "Item 415: an answer judged by the groups it named"
    status: done
    docs: ["../../../appendix/resolved/cluster-scan-answers-judged-whole.md"]
    description:
      why: "A page that asked no groups was taken whole whatever groups its answer named, so a group read below its floor could go unjudged, and one member's older build ended the whole scan."
      what: "Such a page names every group of the tablets it read or is dropped, and a member that answers `WireVersion` is routed around, its tablets asked of another copy."
  - id: "I417"
    title: "Item 417: a floor nothing committed held a waiting place"
    status: done
    docs: ["../../../appendix/resolved/floor-wait-held-to-what-is-heard.md"]
    description:
      why: "A floor no copy had committed held a page's waiting place for 250 ms, so a few such pages asked again and again could shed every other page there that had to wait."
      what: "A floor past everything a copy has heard of, its last log entry or its leader's reported commit, is waited for at most 50 ms, and one far past that is refused at once."
  - id: "I418"
    title: "Item 418: a page's barriers uncapped"
    status: done
    docs: ["../../../appendix/resolved/page-barriers-capped.md"]
    description:
      why: "A `Quorum` page may name 255 groups and took every barrier it named no floor for at once, so one small frame could ask 255 rounds of their leaders, again and again."
      what: "A page takes at most 64 barriers, the tablets a client's driver asks of a page, and a group past them is refused for now and asked again."
  - id: "I419"
    title: "Item 419: a failed activation lost the scan grants"
    status: done
    docs: ["../../../appendix/resolved/scan-regrant-on-activate.md"]
    description:
      why: "`shoaladm`'s bootstrap granted `scan` again only after activating the scans' wire version, so an activation or a grant that failed left the inventory's `scan` grants missing, with nothing to make them later."
      what: "`upgrade --activate` makes the inventory's `scan` grants whole once the scans' wire version is active, mending a bootstrap that failed part way and granting a cluster bootstrapped below 18 at its activation."
  - id: "I420"
    title: "Item 420: every connection swept every holder"
    status: done
    docs: ["../../../appendix/resolved/holders-swept-in-batches.md"]
    description:
      why: "Since item 401 each connection of a node that authenticates nobody is a holder of its own, and each new one swept every holder's count under a lock every shard shares."
      what: "The map of holds is swept only once it has doubled since its last sweep, at least 64 counts, so a walk of every count is paid once for as many counts made."
---
# Found by M25's security review

What M25's security review found, each fixed before the workspace run.
