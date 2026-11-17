---
id: "m24steps"
title: "M24's steps and its exit"
group: "scans-plan"
needs: ["M23", "Q35", "Q36", "Q39", "F132", "X19", "I373", "O162", "F135"]
docs: ["../whats-left-todo.md#finishing-m24", "../milestones.md#m24-scans-on-one-node", "../m24-exit.md"]
nodes:
  - id: "F140"
    title: "F140 The scan frames, the token, the grant's name"
    status: done
    docs: ["../../../features/scan-frames.md"]
  - id: "F141"
    title: "F141 A page over a shard's tablets, and its bounds"
    status: done
    needs: ["F140"]
    docs: ["../../../features/scan-pages-over-tablets.md"]
  - id: "F142"
    title: "F142 A sorted partition split across pages"
    status: done
    needs: ["F141"]
    docs: ["../../../features/split-partitions.md"]
  - id: "F143"
    title: "F143 The answer in rows, a scan struct a table"
    status: done
    needs: ["F142"]
    docs: ["../../../features/scan-rows.md"]
  - id: "F144"
    title: "F144 The page on the wire: refusals, cancel, the draw"
    status: done
    needs: ["F143"]
    docs: ["../../../features/scan-pages-on-the-wire.md"]
  - id: "F145"
    title: "F145 The client's driver: streams, tokens, split"
    status: done
    needs: ["F144"]
    docs: ["../../../features/scan-driver.md"]
  - id: "F146"
    title: "F146 SHQL's SCAN, shoalctl, the bench, the example"
    status: done
    needs: ["F145"]
    docs: ["../../../features/shql-scan.md"]
  - id: "m24-run"
    title: "The workspace run, the counts, a security review"
    status: done
    needs: ["F146"]
    docs: ["../whats-left-todo.md#finishing-m24"]
  - id: "m24-ab"
    title: "The reference cell before and after, on a Zen1 host"
    status: done
    needs: ["m24-run"]
    docs: ["../../../features/scan-pages-on-the-wire.md#the-reference-cell-before-and-after-m24"]
  - id: "m24-exit"
    title: "The exit's rounds on the lab"
    status: done
    needs: ["m24-ab"]
    docs: ["../m24-exit.md"]
  - id: "I390"
    title: "Item 390: a resident scan fills its client's link"
    status: done
    needs: ["m24-exit"]
    docs: ["../../../appendix/resolved/resident-scan-fills-the-link.md"]
  - id: "F147"
    title: "F147 A scan's answers paced by its link"
    status: done
    needs: ["I390"]
    docs: ["../../../features/scan-link-pace.md"]
  - id: "m24-sweep"
    title: "The share's sweep on the lab"
    status: done
    needs: ["F147"]
    docs: ["../link-pace.md#the-sweep"]
  - id: "I391"
    title: "Item 391: beside a paced scan, reads wait in the host, inserts on the node"
    status: done
    needs: ["m24-sweep", "I392"]
    docs: ["../../../appendix/resolved/paced-scan-reads-and-inserts.md"]
  - id: "I392"
    title: "Item 392: a scan's walk reads the map from the device, unpaced, uncounted"
    status: done
    docs: ["../../../appendix/resolved/scan-map-reads-paced-and-read-ahead.md"]
  - id: "m24-confirm"
    title: "The confirmation: the exit's resident half again, beside its twin"
    status: done
    needs: ["I391"]
    docs: ["../link-pace.md#the-confirmation"]
---
# M24's steps and its exit

M24's steps, its exit on the lab and what the exit found, drawn on [Finishing M24](../whats-left-todo.md#finishing-m24).
