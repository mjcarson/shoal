---
id: "after24"
title: "After M24, its steps and its exit"
group: "scans-plan"
needs: ["M24"]
docs: ["../whats-left-todo.md#finishing-after-m24", "../milestones.md#beside-the-gates"]
nodes:
  - id: "I388"
    title: "Item 388: a client allocated a body before its answer was held to its page"
    status: done
    docs: ["../../../appendix/resolved/scan-body-held-to-its-page.md"]
    description:
      why: "A client's reader allocated a page's body from its declared length before holding the answer to its page, so a node could make a client reserve gigabytes for pages that asked a megabyte."
      what: "A page's slot carries its page's body bound, which the reader holds a declared body to before it allocates a byte; another kind's body under a page's id is dropped unassembled."
  - id: "I386"
    title: "Item 386: a scan asked more pages of a connection than its node serves"
    status: done
    needs: ["I388"]
    docs: ["../../../appendix/resolved/scan-pages-held-to-the-bound.md"]
    description:
      why: "A client's scan wrote its pages on whichever pooled connection was idle, so most went on one, past its node's eight a connection, and about a page was shed for each one answered."
      what: "A client holds its scan pages to its node's eight a connection, a page taking a place before it is written, and a scan's pages ride connections of their own."
  - id: "I387"
    title: "Item 387: a page that refused a tablet answered a key its client refuses"
    status: done
    needs: ["I386"]
    docs: ["../../../appendix/resolved/reached-never-in-a-refused-tablet.md"]
    description:
      why: "A page that refused one of its tablets where it stood answered how far it got with a key in that tablet, which its own client refused as malformed, hiding the refusal's own code."
      what: "A page's progress goes no further than the last of its tablets it did not refuse, and a node holds its answer to its page as its client will before sending it."
  - id: "I389"
    title: "Item 389: a page in rows shed at a chunk was refused whole"
    status: done
    needs: ["I387"]
    docs: ["../../../appendix/resolved/rows-page-shed-answers-what-it-covered.md"]
    description:
      why: "A page in rows whose chunk found no room in the scan budget was refused whole with every key it covered, and asked again from its start when the budget was shortest."
      what: "A body marks where it holds each partition whole, and a shed cuts it back to the last mark, the page ending short there and refused only if it covered nothing."
  - id: "F148"
    title: "F148 A scan's share a principal"
    status: done
    needs: ["I389"]
    docs: ["../../../features/scan-shares.md"]
    description:
      why: "A shard's scan class and a node's scan budget knew nobody who asked, so one tenant's scan could fill every shard's class and one tenant's unread answers hold the whole budget."
      what: "A shard shares its scan class fairly among principals that contend for it, a lone tenant keeping it all, and one principal's unwritten answers hold at most half the node's scan budget."
  - id: "I380"
    title: "Item 380: a client that never reads holds its scans' draws"
    status: done
    needs: ["F148"]
    docs: ["../../../appendix/resolved/unread-scan-answers-bounded.md"]
    description:
      why: "A client that asked pages and read none of their answers held their draws on the scan budget as long as its connections lived, and every other scan's page was shed meanwhile."
      what: "A connection owes at most eight pages, is ended once its client takes nothing for `scans.stall_after`, its draws let go, and a principal's unwritten answers hold at most half the budget."
  - id: "F149"
    title: "F149 A helper stepping through keys a caller names"
    status: done
    needs: ["I380"]
    docs: ["../../../features/key-steps.md"]
    description:
      why: "A caller with a long list of keys could ask a get a key, a round trip each, or one get of them all, answered only once every shard had answered it."
      what: "`client.step_keys` cuts a caller's keys into gets of 64, four in flight, and hands each key back in the caller's order with its own rows, a refused step ending it by name."
  - id: "X39"
    title: "X39 The next cursor sent ahead, priced"
    status: done
    needs: ["F149"]
    docs: ["../cursor-sent-ahead.md"]
    description:
      why: "Nobody knew whether a stream asking its next page once its last page's head arrives reads a scan faster, or lets one stream a shard read as fast as two; W4 left it unpriced."
      what: "At the lab's link and devices a stream's gap between pages is small: one stream a shard with the ahead matched two without it, while the cell beside it read slower at the p99."
  - id: "after24-cursor"
    title: "The next cursor sent ahead of a page's rows, not taken"
    status: done
    needs: ["X39"]
    docs: ["../cursor-sent-ahead.md#what-it-says-for-the-design"]
    description:
      why: "The client carried the next cursor sent ahead behind a setting, and whether it stays on by default waited on X39's rule, written before its run."
      what: "Measured, not taken: its client half is reverted, since at two streams a shard it bought nothing and cost the cell's reads, and one stream a shard without it is filed as O182."
  - id: "X40"
    title: "X40 Saved positions between pages, priced"
    status: done
    needs: ["after24-cursor"]
    docs: ["../saved-positions-priced.md"]
    description:
      why: "A planned page found its keys by looking at every resident key of its tablet, every page again, and nobody knew what that costs a tablet many pages deep."
      what: "At a lab-sized node's deepest tablets, a page's pass over its tablet's keys held its loop up to 840 µs, 55% of its time on its shard, past the rule's bounds, so F150 was built."
  - id: "F150"
    title: "F150 Saved positions between pages"
    status: done
    needs: ["X40"]
    docs: ["../../../features/saved-positions.md"]
    description:
      why: "A tablet's keys are a hash map in no order, so every page of a deep tablet looked at all of them to find its smallest, most of the page's time on its shard."
      what: "A page that passes over its tablet saves its range's keys under the tablet's stamp, and later pages take their keys from them a bucket at a time; a key added moves the stamp."
  - id: "X41"
    title: "X41 A scan answer's hop between shards, priced"
    status: done
    needs: ["F150"]
    docs: ["../answer-hop-priced.md"]
    description:
      why: "A scan's connection lands on whichever shard accepted it, so a page read on one shard is written by another, and W6 left moving the connection to its reading executor to be measured first."
      what: "An answer written after a hop cost about 1.06 times the cpu of one written where it was filled, far below the rule's bounds, so the lab's spike build was never made."
  - id: "after24-handoff"
    title: "A scan connection handed to its slot, not taken"
    status: done
    needs: ["X41"]
    docs: ["../answer-hop-priced.md#what-it-says-for-the-design"]
    description:
      why: "Handing a scan's connection to the executor that reads its pages would spare each answer a hop between shards, but needs a stream's release and adoption and a reserved byte of a client's hello."
      what: "Measured, not taken: a hop costs a page a wake, about 0.07% of a Zen1 core at the default link share, so the hand-off is not built."
  - id: "after24-close"
    title: "The workspace run, a review, the cell before and after"
    status: done
    needs: ["review24"]
    docs: ["../whats-left-todo.md#finishing-after-m24"]
    description:
      why: "The *After M24* box's changes, items 380 and 386 among them in a connection's write relay, had not been run as one workspace, read by fresh reviewers, or measured on the reference cell."
      what: "The seven defects its review found, items 394 to 400, are fixed, each workspace run's one failure was followed to its cause, and the cell on titan was within on every figure."
---
# After M24, its steps and its exit

The *After M24* box, taken up on 2026-11-15 and drawn on [Finishing After M24](../whats-left-todo.md#finishing-after-m24).
