---
id: "after25"
title: "After M25"
group: "scans-plan"
needs: ["M25"]
docs: ["../milestones.md#beside-the-gates"]
nodes:
  - id: "coordinated-scan"
    title: "A scan coordinated by a node, for thin clients"
    docs: ["../milestones.md#beside-the-gates"]
    description:
      why: "Only a client that links the Rust driver can scan, so a client in another language, or a gateway that should not know the topology, cannot (Q42)."
      what: "A client that is not Rust, or a gateway that should not know the topology, can read a table whole through a node that drives the scan for it."
      details: "W6 left it open: a coordinator forwards pages between nodes, which peers cannot stream, holds a scan's state in a node's memory, and puts a hop between every page and its client."
---
# After M25

The work placed after M25, once scans run across a cluster.
