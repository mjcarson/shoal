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
    description:
      why: "Nothing in the protocol could carry a client's page of a scan, say how far one got, or name a privilege for it; the admin walk was an administrator's alone."
      what: "`ScanPage` and `ScanAnswer` are bytes both ends agree on, with the resume token, three refusal codes, a capability bit, and `scan` a privilege `read` never implies."
  - id: "F141"
    title: "F141 A page over a shard's tablets, and its bounds"
    status: done
    needs: ["F140"]
    docs: ["../../../features/scan-pages-over-tablets.md"]
    description:
      why: "A scan asked each of a table's 4,096 tablets for a page of its own, a round trip a tablet whether it held a thousand rows or none."
      what: "A page names the tablets left, and the executor hosting the lowest reads its own in order until its rows, answer bytes, work or deadline; an empty tablet costs a count."
  - id: "F142"
    title: "F142 A sorted partition split across pages"
    status: done
    needs: ["F141"]
    docs: ["../../../features/split-partitions.md"]
    description:
      why: "A sorted partition larger than a page went out whole all the same, so a table with one partition of a gibibyte had no page that could carry it."
      what: "A page hands such a partition out part way, its answer saying how far it got, and the next page goes on from that row; none is refused for its size."
  - id: "F143"
    title: "F143 The answer in rows, a scan struct a table"
    status: done
    needs: ["F142"]
    docs: ["../../../features/scan-rows.md"]
    description:
      why: "A scan's page handed out whole partitions, every field of every row, and nothing could ask it for only the rows a filter matches or the fields a projection names."
      what: "A page is answered in rows unless it asks for partitions, each row held to the scan's filter and built as its projection on the shard; the derives generate `MovieScan`."
  - id: "F144"
    title: "F144 The page on the wire: refusals, cancel, the draw"
    status: done
    needs: ["F143"]
    docs: ["../../../features/scan-pages-on-the-wire.md"]
    description:
      why: "The scan frames were bytes nothing sent, and a page was read only by a caller in its own process; a connection could ask for nothing but the admin walk."
      what: "A standalone node judges a `ScanPage`, refuses by name what it will not serve and answers from the page's own buffers, holding its draw until written; a `Cancel` stops it."
  - id: "F145"
    title: "F145 The client's driver: streams, tokens, split"
    status: done
    needs: ["F144"]
    docs: ["../../../features/scan-driver.md"]
    description:
      why: "A standalone node answered a scan's page on the wire, and nothing asked one but a test's raw socket."
      what: "`client.scan` reads a table whole: streams learned from the pages' `HostedElsewhere` refusals, no row handed on until its page is whole and validated, a resume token, and `split(n)`."
  - id: "F146"
    title: "F146 SHQL's SCAN, shoalctl, the bench, the example"
    status: done
    needs: ["F145"]
    docs: ["../../../features/shql-scan.md"]
    description:
      why: "SHQL had only `SELECT`, which requires a partition key, so shoalctl could not show a table and the bench read a table whole only as an administrator, through the admin walk."
      what: "`SCAN <table> [WHERE ...] [LIMIT n]` runs on the client's driver with its row type erased; shoalctl pages through it, the bench scans as a client and the example reads rows back."
  - id: "m24-run"
    title: "The workspace run, the counts, a security review"
    status: done
    needs: ["F146"]
    docs: ["../whats-left-todo.md#finishing-m24"]
    description:
      why: "M24's seven steps, some 12,400 lines of Rust, had not been run together, nor read for what a client, a node and a token can do to each other."
      what: "The workspace passed its 3,200 tests once two stale expectations were corrected, and two readers found no way round the `scan` privilege but four defects, items 382 to 385, each fixed."
  - id: "m24-ab"
    title: "The reference cell before and after, on a Zen1 host"
    status: done
    needs: ["m24-run"]
    docs: ["../../../features/scan-pages-on-the-wire.md#the-reference-cell-before-and-after-m24"]
    description:
      why: "M24 added work to a node's query path, and the lab's rule asks what such a change costs the reference cell, before and after, on a Zen1 host."
      what: "Eight rounds on titan found M24 costs the cell nothing they can see, every figure within, and a read alone nothing past the rounds' noise; a cost under about 2% they cannot say."
  - id: "m24-exit"
    title: "The exit's rounds on the lab"
    status: done
    needs: ["m24-ab"]
    docs: ["../m24-exit.md"]
    description:
      why: "Whether the reference cell keeps W7's budget when a client's scan shares its client and link, and what a scan's rows cost the node, the client and the wire, were unknown."
      what: "Eight rounds held the budget beside scans of archived rows, any body, but a resident scan filled the 1 GbE link and raised the cell's read p99 3.5 times: item 390."
  - id: "I390"
    title: "Item 390: a resident scan fills its client's link"
    status: done
    needs: ["m24-exit"]
    docs: ["../../../appendix/resolved/resident-scan-fills-the-link.md"]
    description:
      why: "A scan of resident rows is read from memory and nothing paced it out, so it filled titan's gigabit and every other answer leaving the node waited in the NIC's queue."
      what: "Resolved as the link's part by F147, the node pacing a scan's answers to a share of the link they leave by; what the node itself added became item 391."
  - id: "F147"
    title: "F147 A scan's answers paced by its link"
    status: done
    needs: ["I390"]
    docs: ["../../../features/scan-link-pace.md"]
    description:
      why: "A resident scan's answers went as fast as the link carried them, since only archived reads were paced by their device, and the cell beside it lost W7's budget."
      what: "A node reads its interfaces' speeds at its start and paces every connection writing a scan's answer to its part of `scans.link_share`, 25% unless set; loopback is never paced."
  - id: "m24-sweep"
    title: "The share's sweep on the lab"
    status: done
    needs: ["F147"]
    docs: ["../link-pace.md#the-sweep"]
    description:
      why: "The pace needed a default share, and the exit could not tell the link's part of the cell's miss from the node's: no arm held a resident scan under the link's rate."
      what: "Four rounds showed the pace binds where set and takes off what the link added, but no share held the budget; the default is 25%, chosen with the user, the rest item 391."
  - id: "I391"
    title: "Item 391: beside a paced scan, reads wait in the host, inserts on the node"
    status: done
    needs: ["m24-sweep", "I392"]
    docs: ["../../../appendix/resolved/paced-scan-reads-and-inserts.md"]
    description:
      why: "At the default share a resident scan still raised the cell's read p99 2.07 times and its insert p99 1.16, and no share held the budget, so M24 stayed open."
      what: "The read part is titan's network path, any steady flow's, so it is judged against a twin with no Shoal in it; the insert part was item 392's map reads, cured there."
  - id: "I392"
    title: "Item 392: a scan's walk reads the map from the device, unpaced, uncounted"
    status: done
    docs: ["../../../appendix/resolved/scan-map-reads-paced-and-read-ahead.md"]
    description:
      why: "A scan's walk read its table's archive map from the device on every page, resident rows too, unpaced and uncounted, beside the intent logs' fdatasyncs."
      what: "A walk's cursors read the map sixteen pages ahead into a scans' cache of its own, each page once a walk, and every read is drawn from its page's budget, paced and counted."
  - id: "m24-confirm"
    title: "The confirmation: the exit's resident half again, beside its twin"
    status: done
    needs: ["I391"]
    docs: ["../link-pace.md#the-confirmation"]
    description:
      why: "M24 stayed open until its exit's resident half, run again on item 392's fix at the default share, held beside a twin flow with no Shoal in it."
      what: "Eight rounds held the insert clause beside every resident scan, its reads overlapped the twin's and the archived half held, so item 391 was resolved and M24 delivered."
---
# M24's steps and its exit

M24's steps, its exit on the lab and what the exit found, drawn on [Finishing M24](../whats-left-todo.md#finishing-m24).
