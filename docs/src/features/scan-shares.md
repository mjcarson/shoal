# F148. A scan's share a principal

## Context

A shard reads a few pages of its clients' scans at once, its scan class (`scans.pages_in_flight`, two unless
set, at each latency level since [F178](latency-levels-places-and-budget.md), each level shared out by a `FairShare` of
its own), and sheds the rest `Shedding` ([F116](scan-admission.md)); the node's scan budget holds every page's
buffers while it reads and every answer's until its last frame is written ([F118](scan-budget.md),
[F144](scan-pages-on-the-wire.md)). Neither knew who asked. [W7](../future-work/scans/isolation.md#admission)
left the gap in one line: "A count a principal, so one tenant's scans cannot take every shard's class, is a
later addition that changes no frame", and placed it after M24, once a client scans one node.

Two things showed what the gap costs:

- **~~One client's scan fills a shard's class by default.~~** A scan asked two pages an executor and a shard admits
  two (since [O182](../future-work/scans/one-stream-a-shard.md) a scan asks one unless it names more, half the
  class), so a second tenant's scan is shed at every shard ~~for as long as the first runs~~, its streams backing off
  up to a quarter second and asking again. *Measured since* (2026-11-15, the *After M24* exit): two tenants asking
  two pages at once each took turns at a class of two without the share, each as likely to ask first when a place
  freed, the second 91% to 99% of the way through the table when the first ended. What one takes is in proportion to
  the pages it asks at once: beside a tenant asking eight, a tenant asking one was 6% to 71% of the way through when
  the other ended, and with the share 62% to 100%, 35% to 100% on a loaded host.
- **One tenant's connections that read nothing can hold the whole scan budget**
  ([item 380](../appendix/resolved/unread-scan-answers-bounded.md)): every page they ask is read and its answer
  holds its draw until written, so every other tenant's pages are shed for the budget until they go.

Decided with the user on 2026-11-15, with the *After M24* box: **a count a principal is a fair share when
contended**, so a lone tenant keeps the whole class, and **one principal's answered and unwritten pages may
hold at most half the node's scan budget**. A node that authenticates nobody has one principal, ~~and that principal
holds its share~~ though since [Resolved #401](../appendix/resolved/anonymous-scan-share.md) what its connections' pages
hold is counted by connection.

## What it does

- **A principal is who a connection authenticated as** (`ScanPrincipal`, `server/scan_shares.rs`): a principal by
  name, one anonymous principal for every connection of a node that authenticates nobody, and the node itself
  for a page it asks in process. Every shard knows every connection's principal from its start, so a page's
  host reads it there; the page carries it to its host in its call (`ScanCall::principal`).
- **A shard's scan class is shared fairly when principals contend** (`FairShare`, kept by each shard's `Walks`).
  Since [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) a page that finds the class full waits in the shard's queue for a place, ~~four a place~~ as many as the queue drains in a client's least shed wait, four to 32 a place ([O220](../appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)), and a freed place
  goes to the queued page whose principal holds the fewest places, the one waiting longest first (`FairShare::next`).
  A page that finds a place free with nothing queued takes it. A principal's place is given back as its page ends,
  where the class's is. ~~A page that finds the class full is shed as before, and its principal is counted as waiting
  there for half a second (`FAIR_SHARE_WAIT`). A page that finds a free place takes it unless another principal waits
  there holding no more places than its own, the one waiting longest first, in which case it gives the place way: shed
  `Shedding` by name, *holds its share of this shard's scan class while another principal waits for a place*, and
  counted as waiting itself.~~ That held the place free until the waiting principal asked again.
- **And among one principal's scans, by the same rule a level down**, since [Resolved #446](../appendix/resolved/scans-served-in-turn.md). A scan is known by
  the identity every page of it carries (`ScanCall::scan`, the page's `scan`), and `FairShare` counts the places each
  scan holds beside the principals. Since [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard), among a principal's queued pages the freed place goes to the one whose
  scan holds the fewest places, the one waiting longest first, so the scan whose page just ended, asking again at once,
  waits behind the scans queued beside it. ~~Once the principal's share lets a page take a free place, its scan still gives
  the place way to another scan of the same principal waiting there with no more places than its own, the one shed
  longest ago first: shed `Shedding` by name, *this shard's scan class gives its free place to another of principal X's
  scans, which waited for it longer*. Since [Resolved #463](../appendix/resolved/scan-turn-after-asking-again.md) a scan
  held a turn only once it had asked again since it was first shed.~~ Before #446, the scan whose page just ended asked
  again at once and took back every place it freed, and the scans shed beside it waited out their patience.
- **The queue's door is fair too** (`FairShare::door`, O198). A page that finds the queue full displaces the queued page
  ranked last, by its principal's places held and queued, then its scan's, then how long it waited, where it ranks ahead
  of that page, which is shed by name, *this shard's scan queue gave the page's place in it to a page that waited
  longer, or whose principal or scan holds fewer places*. Otherwise the arriving page is shed, *this shard is reading 2
  scan pages and holds 8 more waiting for a place*, and its scan counted as waiting for half a second
  (`FAIR_SHARE_WAIT`), so that when it asks again it is ranked by when it first waited. A lone principal may fill the
  queue; another's pages take their share of it back.
- **One principal's unwritten answers hold at most half the scan budget** (`PrincipalHolds`, the node's, and
  `HeldBytes`, an answer's). Each answer's draws are counted against its principal by a guard its body holds
  beside them, from its answer until its last frame is written or it is dropped. A page whose principal holds
  half the budget or more is shed by name at its coordinator before it draws, *its scan answers waiting to be
  written hold its share of this node's scan budget already*. A connection takes its principal's count once, so a
  page takes no lock. Since [Resolved #396](../appendix/resolved/principal-share-reserved-at-admission.md) a page
  reserves what it will first draw against its principal as it is admitted, by one compare and swap that refuses it
  past the share, so pages being read count as answers waiting to be written do and a burst cannot pass the share.
- **The figures say which**: `ScanPageFigures::shed_share` and `shed_held` count the pages shed for each, beside
  `shed`, which counts every shed page as before. Since [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard), `queued` counts the pages that waited in a shard's queue,
  `placed_ahead` those of them placed ahead of a page queued before them (the share and the turn at work),
  `queue_displaced` those displaced at its door and `queued_us` their wait. ~~Since Resolved #446 `shed_turn` counted those
  shed for another of their principal's scans' turn~~, which none is since O198; `shed_share` counts only the waiting
  bound of [F152](cluster-scan-pages.md) now.

## Design choices

- **A share when contended, never a fixed count.** A fixed count a principal would hold a lone tenant to part of
  every shard's class: half, at the default, which halves a scan nobody else wants the class for. A share asked
  only while another principal waits costs a lone tenant nothing.
- **Yield to a waiter holding no more, the longest waiting first.** A principal whose page ends asks again within
  a round trip, where a shed one waits up to a quarter second before it asks again; a freed place left to whoever
  asked first would go back to its holder almost every time, and a third tenant on a class of two would never
  get in. Giving way to the one waiting with fewer, ties to the one waiting longest, makes the tenants take turns.
  ~~Almost every time~~: measured at the exit, a freed place went to whichever principal asked first, which beside
  another asking as many pages at once is either about as often; the share is what holds a principal asking more
  pages at once to its half.
- **Half a second's wait.** Past the longest a client waits before it asks a shed page again and a round trip, so
  a principal still asking is still counted as waiting, and one that stopped is forgotten within half a second;
  ~~a place may idle that long for a principal that went away~~. Since O198 it applies only to a scan shed for a full
  queue, whose next page it ranks at the door; no place is held for anyone who is not queued.
- **The budget's half, counted by what answers hold, not by pages.** What starves another tenant is the budget,
  and an answer holds what its page drew; a count of pages would let a principal of large pages hold more than
  one of small ones. Half leaves every other principal the other half; it binds a lone tenant only when its
  unwritten answers pass half the budget, which a reading client's do not (a stream has one answer in flight).
- **Checked at the coordinator, before the draw.** A page shed there holds nothing; one shed after it drew would
  have taken budget to be refused.
- **One anonymous principal for an unauthenticated node.** Nothing tells its connections' tenants apart, and a
  count a connection would let one tenant take every place by opening more connections.

## Alternatives rejected

- **A fixed count a principal, off unless set.** An operator would have to know to set it, and every node not set
  would keep the gap.
- **A fixed count a principal by default**, half a node's class: simple, and it halves a lone tenant's scan at
  default settings.
- **A count a connection.** A tenant opens connections; a connection is already held to eight pages
  ([item 386](../appendix/resolved/scan-pages-held-to-the-bound.md), item 380), which bounds what one connection
  queues, not what one tenant takes.
- **Weighted shares, a principal's weight in its grants.** It needs a field in the grants every node reads, which
  older builds refuse, and nothing yet asks for unequal tenants.
- ~~**A queue of waiting pages, served in turn.** The node holds nothing between pages, and a client asks a shed
  page again; holding pages in a queue would hold their draws and their connections' places while they wait.
  Looked at again for item 446, whose other direction it was, and filed as O198, not taken.~~ **Taken as [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)**
  (2026-12-10), once sixteen scans at once on one shard read about one page in a thousand of what two did: a queued
  page gives its first draw back while it waits, so it holds only its connection's place, which it held anyway.

## Limitations

- ~~**On a node that authenticates nobody, one slow reader sheds every client's scans** for up to the stall bound, since
  every connection is the one anonymous principal ([item 401](../appendix/known-issues.md#401-on-a-node-that-authenticates-nobody-one-slow-reader-sheds-every-clients-scans)).~~
  Since [Resolved #401](../appendix/resolved/anonymous-scan-share.md) **such a node counts what each connection's pages
  hold of the budget, and of a shard's waiting places, by the connection**: one slow reader holds its own share. Many
  slow connections there may still hold the whole budget between them until the stall bound ends them.
- **An operator's walk of the scan class is attributed to nobody.** An admin walk asked as a scan's page (the
  bench's cluster driver) takes a place in its shard's class and carries no principal past its connection's
  start; it neither yields nor is yielded to. It is an admin's.
- ~~**A place may idle up to half a second** for a principal that was shed and then stopped asking, or a scan that asked
  again since it was shed and then stopped. And since Resolved #446 a place freed while one principal's scans outnumber a
  shard's places idles until the scan it is held for asks again, up to its shed wait of a quarter second at each
  handoff.~~ Since [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) **no place is held for a page that is not queued.** A place is held while a page taken from the
  queue draws its first draw again off the loop, which the scan budget may make wait.
- **A page is ranked only once it waits**, so a class whose pages end while nothing is queued passes to whichever page
  asks first, and a page asking again after its own page ended is queued behind those already waiting. ~~A principal is
  waiting only once it was shed, and a scan too, so a class whose pages end together can pass to the principal that asks
  first, whole, and back again.~~ Beside a tenant asking eight pages at once, one asking one takes a place every third
  handoff in the queue's model (334 of 1,000), since its page asks again only after its freed place went to a queued page.
- **An operator's walk of the scan class is never queued**: an admin walk asked as a scan's page is shed when the class
  is full, as before, and takes a free place even while pages wait in the queue.
- **A split scan's parts are one principal's**, sharing its share, as they should; each part is a scan of its own, so
  since Resolved #446 they take turns with each other and the principal's other scans.
- **No weights.** Every principal's share is equal.
- **A cluster answers no client's scan before M25**, so a share across a cluster's nodes is M25's: each node shares
  its own, which is what a page reaches.
- **No view shows the figures yet.** `shed_share`, `shed_held` and `stalled` are in a node's `ScanPageFigures`
  beside F144's, which shoaladm's stats view does not read either: it reads a cluster's members, which answer no
  client's scan before M25, and ~~a standalone node answers no stats remotely~~ a standalone node answers its own only since [F182](standalone-stats.md). They are read in process today, and
  the stats view takes the client page figures with M25.

## Invariants to uphold

- **A principal's place in a shard's class is taken where the page's place is and given back where the page's is**,
  on every way out: `handle_scanned` gives it back, and a page whose task never started gives it back as it is
  refused.
- **A place is never held free while a page waits in the queue** ([O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)): a shard takes a place only for a page that
  finds one free and nothing queued, or for the page `FairShare::next` ranks first, and gives every freed place to the
  queue before its loop waits again. ~~A principal yields only to one that waits, shed at that shard within
  `FAIR_SHARE_WAIT`; a principal nobody contends with is never shed for its share.~~
- **A scan's place is taken and given back with its principal's, and its turn is judged after its principal's share**
  ([Resolved #446](../appendix/resolved/scans-served-in-turn.md)): among queued pages, the principal holding the fewest
  places is served first, and within it the scan holding the fewest. ~~A scan yields only to one of its principal's
  scans that waits and that asked again since it was first shed (Resolved #463).~~ **Every shed for a full queue, and
  every page displaced from it, goes through `FairShare::shed`**, so the scan's next page is ranked by when it first
  waited.
- **The place queue is bounded by the client's least shed wait, one constant both peers read**
  ([O220](../appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)): a shard holds as many pages as its queue drains in `SCAN_SHED_WAIT_LEAST`, four to 32 a
  place, and the client asks a shed page again no sooner. Lengthen one and the other moves with it; a client asking
  sooner than it only asks again sooner. The drain is measured only between placements that left pages waiting, and
  only where a page is placed from the queue, so a page that never queues does no new work.
- **What an answer holds is counted against its principal by a guard its body holds** (`HeldBytes` in
  `AnswerHolds`), never by a pair of calls, so an answer dropped unwritten gives its bytes back too.
- **The held share is judged before a page draws**, at its coordinator, ~~by what answers hold~~ by what answers and
  the pages being read hold, each page's draw reserved against its principal as it is admitted (Resolved #396).

## Performance

A scan's page takes a hash lookup of its connection's principal and an atomic load at its coordinator, and a
hash lookup and an insert at its host's admission; its answer an atomic add and, when written, a subtract. A get
and a write take nothing of it. Two principals' scans of one shard side by side, one asking eight pages at once and
the other one, each hand out every row, ~~the first's pages shed for its share 24 to 76 times in a scan of about sixty
pages each~~ since [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) the second's pages placed ahead of the first's queued ones, which
`two_principals_share_a_shards_scan_class` counts (`placed_ahead`); what it costs a scan's rate beside another
tenant's is the share it gives up, by design. What the queue gives one principal's scans past a shard's places is
measured on O198's entry, and what its bound by drain gives past four a place on [O220](../appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)'s.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_principals_unwritten_answers_hold_at_most_its_share_of_the_budget` (`shoal/tests/scan_frames.rs`) | One principal's unread answers run the scan budget dry, and its next page is shed for the budget, not its share |
| `two_principals_share_a_shards_scan_class` (`shoal/tests/scans.rs`) | A principal asking eight pages at once beside one asking one is never held to its share: since O198 no page of the one asking one is placed ahead of the other's queued before it (`placed_ahead`); a lone one is still never held for it |
| `a_lone_principal_takes_every_place` (`shoal-core`'s `server::scan_shares`) | A lone principal is held back, or its queued pages are not placed in the order they came |
| `a_freed_place_goes_to_the_principal_holding_fewest` (`server::scan_shares`) | A freed place goes to the page queued first while another principal holding none waits (since O198, in place of `a_holder_gives_way_to_a_principal_waiting_with_fewer`) |
| `three_principals_on_a_class_of_two_take_turns` (`server::scan_shares`) | A third principal on a class of two starves, in the queue's model since O198 |
| `the_door_takes_back_a_principals_share_and_a_scans_turn` (`server::scan_shares`) | A principal holding nothing is shed at a queue another fills (since O198, in place of `a_principal_that_stops_asking_waits_no_more`) |
| `a_principals_held_bytes_are_counted_until_its_answers_go` (`server::scan_shares`) | A principal's count drifts from what its answers hold, or a principal nothing holds is never forgotten |
| `a_page_past_four_a_place_waits_while_the_queue_drains_fast` (`shoal/tests/scans.rs`) | A queue that drains faster than a client's least shed wait still sheds its fifth page a place (O220) |
| `a_place_queue_holds_what_it_drains_in_a_shed_wait` (`shoal-core`'s `server::shard::walk`) | The queue's bound leaves four a place before anything is measured, or passes 32 a place, or holds other than a shed wait's drain (O220) |
| `a_place_queues_drain_moves_an_eighth_and_counts_no_idle_time` (`server::shard::walk`) | The drain counts an emptied queue's idle time, or moves other than an eighth an interval (O220) |

Since [Resolved #446](../appendix/resolved/scans-served-in-turn.md) the rows above name a scan, one a principal, and the scans' turns are that page's rows.
Since [O198](../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) the model rows judge the queue's `next` and `door` in place of `admit`, which is gone.

## Related

- [W7](../future-work/scans/isolation.md#admission), whose later addition this is.
- [F116](scan-admission.md), the scan class, and [F118](scan-budget.md), the budget, which this shares out.
- [Resolved #380](../appendix/resolved/unread-scan-answers-bounded.md), whose larger half this is.
- [Resolved #386](../appendix/resolved/scan-pages-held-to-the-bound.md), a connection's own bound.
- [Resolved #446](../appendix/resolved/scans-served-in-turn.md), the same rule among one principal's scans.
- [Resolved #463](../appendix/resolved/scan-turn-after-asking-again.md), which holds a scan's turn to one that asked again.
- [The *After M24* box](../future-work/scans/whats-left-todo.md#finishing-after-m24).
