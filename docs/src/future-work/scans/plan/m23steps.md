---
id: "m23steps"
title: "M23's steps and its exit"
group: "scans-plan"
needs: ["M22", "w1", "X17", "X17b", "X18", "Q62"]
docs: ["../whats-left-todo.md#finishing-m23", "../milestones.md#m23-the-walk-rebuilt-for-load", "../m23-exit.md"]
nodes:
  - id: "F123"
    title: "F123 A node's walk and scan counters"
    status: done
    docs: ["../../../features/walk-and-scan-counters.md"]
  - id: "F124"
    title: "F124 A scan's page planned on the loop"
    status: done
    docs: ["../../../features/scan-page-planned.md"]
  - id: "F125"
    title: "F125 Archive reads in runs, in flight"
    status: done
    needs: ["F124"]
    docs: ["../../../features/page-reads-in-runs.md"]
  - id: "F126"
    title: "F126 Encodes in steps"
    status: done
    needs: ["F124"]
    docs: ["../../../features/encodes-in-steps.md"]
  - id: "F127"
    title: "F127 Folds in steps, the check at the end"
    status: done
    needs: ["F125", "F126"]
    docs: ["../../../features/folds-in-steps.md"]
  - id: "F128"
    title: "F128 The pace in device time"
    status: done
    needs: ["F125"]
    docs: ["../../../features/device-time-pace.md"]
  - id: "F129"
    title: "F129 The drivers on the rebuilt walk"
    status: done
    needs: ["F127"]
    docs: ["../../../features/drivers-on-the-rebuilt-walk.md"]
  - id: "m23-counted"
    title: "The workspace run and the counts"
    status: done
    needs: ["F123", "F128", "F129"]
    docs: ["../whats-left-todo.md#finishing-m23", "../milestones.md#m23-the-walk-rebuilt-for-load"]
  - id: "m23-quick"
    title: "The exit's quick passes"
    status: done
    needs: ["m23-counted"]
    docs: ["../m23-exit.md#what-was-found-on-the-way"]
  - id: "I346"
    title: "Item 346: paced reads go to their device together"
    status: done
    needs: ["m23-quick"]
    docs: ["../../../appendix/resolved/paced-reads-alone.md"]
  - id: "I347"
    title: "Item 347: encode steps bounded by rows"
    status: done
    needs: ["m23-quick"]
    docs: ["../../../appendix/resolved/encode-steps-by-rows.md"]
  - id: "O146"
    title: "O146 Sixteen scan reads a device"
    status: done
    needs: ["m23-quick"]
    docs: ["../../../appendix/optimizations.md#o146-four-scan-reads-a-device-held-a-scan-alone-to-two-thirds-of-its-rate"]
  - id: "O148"
    title: "O148 A shed stream's wait doubled"
    status: done
    needs: ["m23-quick"]
    docs: ["../../../appendix/optimizations.md#o148-a-scan-driver-asked-a-shed-page-again-every-2-ms-beside-pages-paced-for-tens"]
  - id: "m23-rounds"
    title: "The exit's rounds on the lab"
    status: done
    needs: ["I346", "I347", "O146", "O148"]
    docs: ["../m23-exit.md"]
  - id: "m23-decided"
    title: "Its open clauses decided with the user"
    status: done
    needs: ["m23-rounds"]
    docs: ["../m23-exit.md#decided-with-the-user-2026-10-31"]
  - id: "F130"
    title: "F130 A loop's steps counted by kind, their own cpu beside"
    status: done
    needs: ["m23-decided"]
    docs: ["../../../features/loop-steps-by-kind.md"]
  - id: "I350"
    title: "Item 350: steps of large resident partitions"
    status: done
    needs: ["F130"]
    docs: ["../../../appendix/resolved/encode-copy-deadline.md"]
  - id: "I353"
    title: "Item 353: light steps past 100 µs, attributed"
    status: done
    needs: ["I350"]
    docs: ["../../../appendix/resolved/capture-allocations.md"]
  - id: "I353-fix"
    title: "Item 353's fix: a capture timed by its parts, bounded"
    status: done
    needs: ["I353"]
    docs: ["../../../appendix/resolved/capture-allocations.md#the-fix"]
  - id: "m23-cell"
    title: "A cell whose feed does not wrap inside an arm"
    status: done
    needs: ["m23-decided"]
    docs: ["../m23-exit.md#the-cell-for-the-rounds-again"]
  - id: "I351"
    title: "Item 351: steady inserts fall 75 s into an arm"
    status: done
    needs: ["m23-cell"]
    docs: ["../../../appendix/resolved/the-cells-fall-is-the-drives.md"]
  - id: "m23-again"
    title: "The exit's rounds again, a control beside them"
    status: done
    needs: ["I353-fix", "I351"]
    docs: ["../m23-exit.md#the-rounds-again"]
  - id: "m23-clauses"
    title: "Their read and step clauses decided with the user"
    status: done
    needs: ["m23-again"]
    docs: ["../m23-exit.md#decided-with-the-user-2026-11-04"]
---
# M23's steps and its exit

M23's seven steps, its exit on the lab and what the exit found, drawn on [Finishing M23](../whats-left-todo.md#finishing-m23).
