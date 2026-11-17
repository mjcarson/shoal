---
id: "after23opt"
title: "After M23, optional"
group: "scans-plan"
helps: ["M23"]
docs: ["../milestones.md#beside-the-gates", "../whats-left-todo.md#the-work-beside-the-gates"]
nodes:
  - id: "O144"
    title: "O144 A page's reads let go as they fold, moot"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o144-a-scan-page-holds-its-reads-beside-the-partitions-folded-from-them"]
  - id: "O145"
    title: "O145 Partitions together in a step"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o145-a-planned-partitions-encode-step-is-a-message-through-its-loop-each"]
  - id: "O150"
    title: "O150 No merge read of a row an insert replaces"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole"]
  - id: "O151"
    title: "O151 WAL syncs bound by a loaded 970 EVO, opt-in"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o151-a-zen1-nodes-wal-syncs-are-bound-by-its-970-evos-flushes-once-the-drive-is-loaded"]
  - id: "O152"
    title: "O152 A step's own cpu read only past its bound, not taken"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o152-a-steps-own-cpu-read-only-past-its-bound"]
  - id: "O153"
    title: "O153 Measuring logic behind a feature, not taken"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o153-always-on-measuring-logic-behind-a-feature-flag-measured"]
  - id: "O154"
    title: "O154 A capture's view allocates nothing on the loop"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop"]
  - id: "O155"
    title: "O155 Two scan reads a device collapse a scan, a floor"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold"]
---
# After M23, optional

The optional work after M23, each measured and taken or not; none of it gates anything.
