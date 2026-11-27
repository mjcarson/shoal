---
id: "review24"
title: "Found by the exit's review"
group: "after24"
needs: ["after24-handoff"]
docs: ["../whats-left-todo.md#finishing-after-m24"]
nodes:
  - id: "I394"
    title: "Item 394: a paused scan held every other scan's search for a place"
    status: done
    docs: ["../../../appendix/resolved/scan-place-search-on-its-own.md"]
    description:
      why: "A page's search for a place held its client's one lock across an await, polled only while its caller read rows, so a paused scan stalled every other scan of the client."
      what: "A page's whole front is a task of its own, its search, slot, cancel's guard and write, so it finishes whoever polls its scan and gives its lock back at once."
  - id: "I395"
    title: "Item 395: a saved position's skip was quadratic on the loop"
    status: done
    docs: ["../../../appendix/resolved/saved-position-bounded.md"]
    description:
      why: "Two crafted pages of one row could make a saved position skip its buckets one at a time, a search costing the square of the skip, holding a shard's loop for seconds."
      what: "A position holds at most 1,024 buckets of at least 64 keys, and a page past its sorted keys goes straight to its start's bucket, doing no more than a bucket's work."
  - id: "I396"
    title: "Item 396: a principal's burst passed its share of the budget"
    status: done
    docs: ["../../../appendix/resolved/principal-share-reserved-at-admission.md"]
    description:
      why: "A principal was held to its share of the scan budget only by answers already built, so a burst of pages admitted before the first answer could take the whole budget."
      what: "A page reserves what it will first draw against its principal at admission, by one compare and swap that refuses it past the share, held until its answer's own count is made."
  - id: "I397"
    title: "Item 397: another frame or a trickle escaped the stall bound"
    status: done
    docs: ["../../../appendix/resolved/every-frame-held-to-the-stall-bound.md"]
    description:
      why: "A connection owing scans' answers escaped item 380's stall bound by blocking its writer on another kind of frame, or by taking a few bytes now and then to reset it."
      what: "Every frame of a connection granted scans is watched, and one that takes less than 64 KiB in a window of `scans.stall_after` is ended, however often it took a little."
  - id: "I398"
    title: "Item 398: saved positions cost more than their bound said"
    status: done
    docs: ["../../../appendix/resolved/saved-position-costs.md"]
    description:
      why: "Saved positions copied every key of a range however large, left their buckets uncounted, and were dropped only by their own table's next page, so one table's could keep others' out."
      what: "One store a shard's thread keeps at most 32 positions, the oldest dropped first whatever its table, their buckets counted, and no range copied past what a position may hold."
  - id: "I399"
    title: "Item 399: a body past its reservation grew to a power of two"
    status: done
    docs: ["../../../appendix/resolved/scan-body-grows-to-its-length.md"]
    description:
      why: "A client grew a page's body past its reservation by powers of two, so a 66 MiB body ended in 128 MiB, and a node could make a client hold about 8 GiB."
      what: "A body's assembly keeps the length its opener declared and doubles its room as frames need it, never past that length."
  - id: "I400"
    title: "Item 400: a reused channel handed on its last query's failure"
    status: done
    docs: ["../../../appendix/resolved/reused-channel-drained.md"]
    description:
      why: "A response channel pair went back to the queue undrained, so a connection that died after a query's answer left a `ConnectionLost` the next query read as its own."
      what: "A pair taken from the queue is drained before it is used, so whatever its last query was sent after it stopped reading goes with it."
---
# Found by the exit's review

What the *After M24* box's review found, each fixed before it closed.
