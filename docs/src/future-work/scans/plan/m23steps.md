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
    description:
      why: "A node said nothing of its walks: only a spike build counted a page's reads and steps, so M23's later steps could not be measured through the product."
      what: "Every shard counts its walk pages, a driver's and a scan's apart: sheds, why each page ended, its reads, rows and steps, and the longest step, summed into its node's figures."
  - id: "F124"
    title: "F124 A scan's page planned on the loop"
    status: done
    docs: ["../../../features/scan-page-planned.md"]
    description:
      why: "A walk's page took its resident partitions in one step on its shard's loop, serializing each before its loop took another message; X16 saw a capture hold a loop up to 6.5 ms."
      what: "A scan's page is planned on the loop, copying nothing, and each planned partition is encoded later in a step of the loop's second inbox over a fresh lookup of its key."
  - id: "F125"
    title: "F125 Archive reads in runs, in flight"
    status: done
    needs: ["F124"]
    docs: ["../../../features/page-reads-in-runs.md"]
    description:
      why: "A walk's page read each archived partition as its merge reached it, one record a device read, the merge waiting out the device's latency each time."
      what: "A scan's page reads its archives in waves ahead of its merge, several reads in flight, and a tablet's records that lie together read as one run."
  - id: "F126"
    title: "F126 Encodes in steps"
    status: done
    needs: ["F124"]
    docs: ["../../../features/encodes-in-steps.md"]
    description:
      why: "Each encode step took a whole planned partition, so a large sorted partition's encode still held its loop as long as a capture had, 5.8 ms on `Keyword` in X17."
      what: "An encode step takes at most 64 KiB of a partition and a row, a large sorted partition a piece a step, and an archived one's bytes shared, not copied."
  - id: "F127"
    title: "F127 Folds in steps, the check at the end"
    status: done
    needs: ["F125", "F126"]
    docs: ["../../../features/folds-in-steps.md"]
    description:
      why: "A page folded a large partition's encoded pieces back together in one unit of the scan queue, which shares its loop's executor, so the stall F126 cut came back."
      what: "A partition that needs a fold is folded a step at a time, handed out in pieces of at most 64 KiB, and a page's copy is checked before its reads' outcome."
  - id: "F128"
    title: "F128 The pace in device time"
    status: done
    needs: ["F125"]
    docs: ["../../../features/device-time-pace.md"]
    description:
      why: "F119 paced a scan's reads in bytes, though a byte is a different share of each device's time; X18 found its default too high beside the cell on a 970 EVO."
      what: "A device's scans take 75 ms of its busy time a second, at a cost a byte learned from their own reads, under the byte ceiling and a bound on reads in flight."
  - id: "F129"
    title: "F129 The drivers on the rebuilt walk"
    status: done
    needs: ["F127"]
    docs: ["../../../features/drivers-on-the-rebuilt-walk.md"]
    description:
      why: "The object store's drivers still captured every resident partition whole on the loop and read archives a record at a time, so recovery gained nothing of the rebuilt walk."
      what: "A driver's or operator's page is planned and read on the rebuilt walk, keeping its own admission, unpaced and unbudgeted, its encode steps taken in order with the loop's messages."
  - id: "m23-counted"
    title: "The workspace run and the counts"
    status: done
    needs: ["F123", "F128", "F129"]
    docs: ["../whats-left-todo.md#finishing-m23", "../milestones.md#m23-the-walk-rebuilt-for-load"]
    description:
      why: "M23's seven steps had each passed their own tests, but whether the workspace passed whole with all of them in, and what its counts became, was not known before the exit."
      what: "The workspace ran whole at `a9c90028` on 2026-10-31: 2,938 tests passed, none failed and twenty were ignored, the figure the test coverage page records."
  - id: "m23-quick"
    title: "The exit's quick passes"
    status: done
    needs: ["m23-counted"]
    docs: ["../m23-exit.md#what-was-found-on-the-way"]
    description:
      why: "The exit's figures depended on the scan path behaving under the lab's load as built, which no test in process showed, so short passes had to come before the rounds."
      what: "Two quick passes on a tenth of `Big` found four things the exit's figures hung on, items 346 and 347, O146 and O148, each fixed before the rounds."
  - id: "I346"
    title: "Item 346: paced reads go to their device together"
    status: done
    needs: ["m23-quick"]
    docs: ["../../../appendix/resolved/paced-reads-alone.md"]
    description:
      why: "A wave's scan reads were paced one at a time, so none overlapped once the share bound, and the device's cost a byte was learned as one read's whole latency."
      what: "A wave's reads are paced a group at a time and go out together, so they overlap on the device and its busy time counts them once."
  - id: "I347"
    title: "Item 347: encode steps bounded by rows"
    status: done
    needs: ["m23-quick"]
    docs: ["../../../appendix/resolved/encode-steps-by-rows.md"]
    description:
      why: "An encode step was bounded by bytes alone, but a step's time goes by its rows, and 64 KiB of `Keyword`'s small rows held a Zen1 host's loop up to 477 µs."
      what: "A step is bounded by rows as well as bytes: each shard learns what a row of each table costs its encode steps, and a step takes the rows 50 µs holds."
  - id: "O146"
    title: "O146 Sixteen scan reads a device"
    status: done
    needs: ["m23-quick"]
    docs: ["../../../appendix/optimizations.md#o146-four-scan-reads-a-device-held-a-scan-alone-to-two-thirds-of-its-rate"]
    description:
      why: "Once item 346 grouped a page's paced reads, a group overlapped only as far as its device's four scan reads in flight, holding a scan alone to two thirds of its rate."
      what: "A device holds sixteen scan reads in flight unless set, a page's sixteen runs, and a scan alone read 12 to 13 MiB a second of a 970 EVO where four read 8.5."
  - id: "O148"
    title: "O148 A shed stream's wait doubled"
    status: done
    needs: ["m23-quick"]
    docs: ["../../../appendix/optimizations.md#o148-a-scan-driver-asked-a-shed-page-again-every-2-ms-beside-pages-paced-for-tens"]
    description:
      why: "The bench's scan driver asked a shed page again every 2 ms, a wait set for pages of a millisecond, so beside pages paced for tens it asked about 2,000 times a second."
      what: "A stream shed twice in a row waits 2 ms, each shed after doubling it up to 64 ms until a page is answered, and sheds fell to about two a page."
  - id: "m23-rounds"
    title: "The exit's rounds on the lab"
    status: done
    needs: ["I346", "I347", "O146", "O148"]
    docs: ["../m23-exit.md"]
    description:
      why: "Whether the rebuilt walk keeps the cell within W7's budget beside a whole scan, and meets W12's rate and cost, could be judged only on the lab at every default."
      what: "Eight rounds held the read clause, no eviction pass, ten partitions a device read and the drivers' figures, and left the insert, step, cost and share clauses to the user."
  - id: "m23-decided"
    title: "Its open clauses decided with the user"
    status: done
    needs: ["m23-rounds"]
    docs: ["../m23-exit.md#decided-with-the-user-2026-10-31"]
    description:
      why: "The rounds left four clauses open: an insert miss the cell's own wrap confused, steps past 100 µs of two kinds, which cpu a partition W12 means, and what the share buys."
      what: "Rounds again with a cell that never wraps judge the insert clause; item 350 is M23's, O147 after it; W12's cost is above the idle node; the share stays at 75 ms."
  - id: "F130"
    title: "F130 A loop's steps counted by kind, their own cpu beside"
    status: done
    needs: ["m23-decided"]
    docs: ["../../../features/loop-steps-by-kind.md"]
    description:
      why: "F123's counters counted a page's capture and an encode step alike, by the wall alone, so item 350's long steps could not be told apart by kind or by their own work."
      what: "Every step a walk page holds its loop for is counted by kind, a capture apart from an encode step, its thread's own cpu beside its wall and what it copied."
  - id: "I350"
    title: "Item 350: steps of large resident partitions"
    status: done
    needs: ["F130"]
    docs: ["../../../appendix/resolved/encode-copy-deadline.md"]
    description:
      why: "Encode steps of `Keyword`'s large resident partitions held their loops past 100 µs, since item 347's row bound was learned from whole partitions' steps, which cost under half as much a row."
      what: "A piece's copy ends once it has held its loop 25 µs, the clock read every fourth row, and a partition is taken whole and uncopied only within 64 rows."
  - id: "I353"
    title: "Item 353: light steps past 100 µs, attributed"
    status: done
    needs: ["I350"]
    docs: ["../../../appendix/resolved/capture-allocations.md"]
    description:
      why: "Light scan steps, a row's encode or a capture of ten keys, passed 100 µs on their own cpu, perhaps the kernel charging a cpu's interrupts to the thread they interrupt."
      what: "Six rounds read each long step's faults and switches beside its cpu's interrupts, the NIC moved off the shards: the steps were their own work, `Big`'s captures past their keys."
  - id: "I353-fix"
    title: "Item 353's fix: a capture timed by its parts, bounded"
    status: done
    needs: ["I353"]
    docs: ["../../../appendix/resolved/capture-allocations.md#the-fix"]
    description:
      why: "A long capture's time lay somewhere past its keys, and nothing said which part held it, its plan, its archive's view or its rest, nor what inside them did."
      what: "A capture is timed by its parts, which named the allocator: every node purges at 100 ms rather than mimalloc's 10, and a capture's step allocates each collection once, at its size."
  - id: "m23-cell"
    title: "A cell whose feed does not wrap inside an arm"
    status: done
    needs: ["m23-decided"]
    docs: ["../m23-exit.md#the-cell-for-the-rounds-again"]
    description:
      why: "The cell's 300,000 rows ran out about 85 s into a long arm and its inserts wrapped into overwrites, so W7's insert clause could not be read over the whole arm."
      what: "A cell of 1,100,000 rows never wraps inside an arm, at 6 GiB a node to keep the rows it inserts; its check round found the inserts still fell about 75 s in."
  - id: "I351"
    title: "Item 351: steady inserts fall 75 s into an arm"
    status: done
    needs: ["m23-cell"]
    docs: ["../../../appendix/resolved/the-cells-fall-is-the-drives.md"]
    description:
      why: "About 75 s into every arm the cell's inserts fell to three fifths of their rate, scan or no scan, so its windows straddled a change no scan made."
      what: "It is the lab's 970 EVOs, whose flush goes from 0.82 to 2.83 ms after about 75 s of synced writes, so the rounds again warm every cell arm 100 s first."
  - id: "m23-again"
    title: "The exit's rounds again, a control beside them"
    status: done
    needs: ["I353-fix", "I351"]
    docs: ["../m23-exit.md#the-rounds-again"]
    description:
      why: "The insert and step clauses could be read only on rounds with every fix in, a cell that never wraps, arms warmed past the drives' change and a control beside them."
      what: "Eight rounds and four controls held the insert clause, 1.04 and 1.00, missed the read clause beside `Big` at 1.14, item 359, and left the step clause's named remainders."
  - id: "m23-clauses"
    title: "Their read and step clauses decided with the user"
    status: done
    needs: ["m23-again"]
    docs: ["../m23-exit.md#decided-with-the-user-2026-11-04"]
    description:
      why: "The rounds again left the read clause beside `Big` at 1.14 and the step clause missed on remainders already placed after M23, and whether M23 closed was the user's to say."
      what: "Item 359's twin showed the 1.14 is the cell's own climb, so the read clause is held against it, the step clause met with its remainders apart, and M23 closed."
---
# M23's steps and its exit

M23's seven steps, its exit on the lab and what the exit found, drawn on [Finishing M23](../whats-left-todo.md#finishing-m23).
