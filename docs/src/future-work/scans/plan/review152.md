---
id: "review152"
title: "Found by F152's review"
group: "m25steps"
needs: ["m25-deal"]
docs: ["../whats-left-todo.md#finishing-m25"]
nodes:
  - id: "I405"
    title: "Item 405: one principal's waits took every waiting place of a shard"
    status: done
    docs: ["../../../appendix/resolved/scan-waits-shared.md"]
    description:
      why: "One principal's pages waiting on their floors could take every waiting place of a cluster's shard, shedding every other page that had to wait, and a cancelled page kept its place to its deadline."
      what: "A principal holds at most half a shard's waiting places, and a page's waits end the moment it is gone, its waiting place given back at once."
  - id: "I406"
    title: "Item 406: a barrier's apply waited its page's whole deadline"
    status: done
    docs: ["../../../appendix/resolved/scan-barrier-apply-bounded.md"]
    description:
      why: "A `Quorum` page whose copy could not apply through its barrier waited to the page's deadline, up to 30 s, holding a waiting place, though a floor's wait stops at 250 ms."
      what: "A scan's page waits on a group by a wait of its own: the barrier within its deadline, then its copy's apply at most 250 ms, a copy far short refused at once."
  - id: "I407"
    title: "Item 407: a waited page lost its boundary, figures and deadline"
    status: done
    docs: ["../../../appendix/resolved/scan-wait-path.md"]
    description:
      why: "A cluster's page that waited lost what its wait came to: its tablets read only to their need, a tablet moved to another group unseen, its figures dropped and its deadline started again."
      what: "A tablet is read at or past its group's boundary, one moved to another group is refused, every refusal and give-up while waiting is counted, and a deadline counts from the page's first admission."
---
# Found by F152's review

What F152's review found, each fixed before the driver was built.
