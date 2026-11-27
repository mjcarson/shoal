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
    description:
      why: "A scan page held each run's read buffer until its merge passed the run's last record, so it held about twice its byte bound beside the partitions it built from them."
      what: "Moot since F134: a page hands out its reads' own buffers, so it holds its bytes once and no copy is left to let a buffer go for."
  - id: "O145"
    title: "O145 Partitions together in a step"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o145-a-planned-partitions-encode-step-is-a-message-through-its-loop-each"]
    description:
      why: "A planned page encoded each resident partition in a step of its own, a message through its loop each, so a page of a thousand small partitions made a thousand round trips."
      what: "Applied as F137: a partition's encode step takes the small partitions after it, each whole or left; a `Keyword` scan took fewer steps a resident partition and nothing else moved past its noise."
  - id: "O150"
    title: "O150 No merge read of a row an insert replaces"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole"]
    description:
      why: "A merge read the archived record of every partition among its intents, even one a plain insert replaces whole, so overwriting archived rows cost a Zen1 drive about a read an insert."
      what: "A merge reads an unsorted partition's archived record only when the first intent it folds needs it, so overwriting archived rows reads about one record a thousand inserts."
  - id: "O151"
    title: "O151 WAL syncs bound by a loaded 970 EVO, opt-in"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o151-a-zen1-nodes-wal-syncs-are-bound-by-its-970-evos-flushes-once-the-drive-is-loaded"]
    description:
      why: "Each shard's writer syncs its own WAL, so a loaded 970 EVO completes five flushes where one would cover the same writes, and a Zen1 node's inserts are bound by them."
      what: "Measured, not taken as the default: F138's `direct` and `shared` WAL modes are an opt-in; `shared` won the cell alone and lost the mixed bench, so `buffered` stays."
  - id: "O152"
    title: "O152 A step's own cpu read only past its bound, not taken"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o152-a-steps-own-cpu-read-only-past-its-bound"]
    description:
      why: "F130 reads a thread's cpu clock at every step's start and stop, a system call each, though only a step past 100 µs by the wall needs its own cpu judged."
      what: "Measured, not taken: reading the stop's cpu only past the bound saved too little for any figure to show and made a short step's cpu an estimate, so it was reverted."
  - id: "O153"
    title: "O153 Measuring logic behind a feature, not taken"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o153-always-on-measuring-logic-behind-a-feature-flag-measured"]
    description:
      why: "Every always-on figure adds a small cost to a hot path, and whether their sum was worth compiling out of a product build behind a feature was unknown."
      what: "Measured, not taken: a build with every candidate figure stubbed out moved nothing past its noise, so every figure stays in every build; two cheap fixes were kept."
  - id: "O154"
    title: "O154 A capture's view allocates nothing on the loop"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop"]
    description:
      why: "After item 353's fix a capture's view still allocated on its shard's loop, and the allocator's slow paths held some long `Big` captures past 100 µs on the Zen1 hosts."
      what: "Applied as F136: a warmed capture's step asks the allocator for nothing, its buffers kept by its thread; long `Big` captures became rarer, kept as work removed with no figure lost."
  - id: "O155"
    title: "O155 Two scan reads a device collapse a scan, a floor"
    status: done
    optional: true
    docs: ["../../../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold"]
    description:
      why: "At two scan reads a device a scan of `Big` read about a ninth of its rate at sixteen, since the share charged each of so few reads its whole latency."
      what: "`scans.device_reads` is never under four, a lower setting raised at a node's start with one warning; at that floor a scan of `Big` read faster alone and beside the cell, the cell unmoved."
---
# After M23, optional

The optional work after M23, each measured and taken or not; none of it gates anything.
