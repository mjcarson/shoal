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
  - id: "I403"
    title: "Item 403: a write dropped part way leaves a frame's rest to the next"
    status: done
    needs: ["m25-amend"]
    docs: ["../../../appendix/resolved/torn-client-write.md"]
  - id: "F151"
    title: "F151 The scans' wire version and grant"
    status: done
    needs: ["I403"]
    docs: ["../../../features/scan-wire-version.md"]
  - id: "I404"
    title: "Item 404: a bootstrap's grants commit scan before activation"
    status: done
    needs: ["F151"]
    docs: ["../../../appendix/resolved/seeded-scan-grants.md"]
  - id: "F152"
    title: "F152 A cluster node's page: voters, floors, barriers"
    status: done
    needs: ["I404"]
    docs: ["../../../features/cluster-scan-pages.md"]
  - id: "I393"
    title: "Item 393: a get at One on a learner's shard is served from its copy"
    status: done
    needs: ["F152"]
    docs: ["../../../appendix/resolved/learner-copy-get.md"]
  - id: "m25-deal"
    title: "The lanes dealt and taken, shared with the bench"
    status: done
    needs: ["I393"]
    docs: ["../../../features/cluster-scan-driver.md", "../copies-two-ways.md#what-it-says-for-the-design"]
  - id: "F153a"
    title: "F153 The client knows its cluster"
    status: done
    needs: ["review152"]
    docs: ["../../../features/cluster-scan-driver.md"]
  - id: "F153b"
    title: "F153 The driver over a cluster"
    status: done
    needs: ["F153a"]
    docs: ["../../../features/cluster-scan-driver.md"]
  - id: "I401"
    title: "Item 401: with no authentication, one slow reader sheds every client's scans"
    status: done
    needs: ["F153b"]
    docs: ["../../../appendix/resolved/anonymous-scan-share.md"]
  - id: "I402"
    title: "Item 402: a client sending no cancels gives a page's place back early"
    status: done
    needs: ["I401"]
    docs: ["../../../appendix/resolved/uncancelled-page-place.md"]
  - id: "m25-fail"
    title: "A kill, a move, a restart, held to the oracle"
    status: done
    needs: ["review153"]
    docs: ["../../../features/cluster-scan-driver.md#tests"]
  - id: "F154"
    title: "F154 The bench on client pages"
    status: done
    needs: ["m25-fail"]
    docs: ["../../../features/bench-client-scans.md"]
  - id: "m25-close"
    title: "The workspace run, a review, the cell before and after"
    status: done
    needs: ["review25"]
    docs: ["../whats-left-todo.md#finishing-m25"]
  - id: "m25-exit"
    title: "The exit's rounds on the lab"
    status: done
    needs: ["m25-close"]
    docs: ["../m25-exit.md"]
  - id: "I423"
    title: "Item 423: a client on its node's host paced as the network's link"
    status: done
    needs: ["m25-exit"]
    docs: ["../../../appendix/resolved/own-host-scans-unpaced.md"]
  - id: "m25-again"
    title: "The rounds again on item 423's fix"
    status: done
    needs: ["I423"]
    docs: ["../m25-exit.md#the-rounds-again-on-item-423s-fix"]
---
# M25's steps and its exit

M25's steps in the order they were built, its exit on the lab and the rounds again, drawn on [Finishing M25](../whats-left-todo.md#finishing-m25).
