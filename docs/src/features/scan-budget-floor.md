# F135. A scan budget of at least the largest row

A node's scan budget was eight mebibytes a shard unless named, so a node of one shard refused any row
past eight mebibytes by name, though it admitted rows to its request body bound of 64 MiB. A row
cannot be split across pages, so a scan of its table ended there. A page whose row did fit the budget
alone, but not beside the pages already reading, polled for a quarter second and was shed. Nothing
ordered the draws waiting, so smaller pages could take its room on every ask until its walk gave it up.

Now every node keeps a scan budget of at least the largest row it admits, and the scan budget serves
its waiting draws in the order they came, by their latency level first since
[F178](latency-levels-places-and-budget.md). Any row a node admits fits a page alone, and the page waits
its turn for the room.

## Context

[X19](../future-work/scans/the-edges.md#what-it-says-for-the-design)'s decisions, taken with the user on
2026-11-07, require before M24 that **no row is refused for size**. A walked record is handed out
where its read put it, built as [F134](walked-records-uncopied.md). Every node keeps a scan budget
of at least the largest row it admits, so any row fits alone and a page waits its turn for room. That
is this box on [the scans plan](../future-work/scans/whats-left-todo.md#the-work-beside-the-gates). X19
left the floor's exact size to be settled before M24.

**Nothing bounded a row.** A client's row arrives in a bundle no longer than the body its server
assembles, `networking.request_body_bound()`: `max_request_body_bytes`, or `max_frame_bytes` (64 MiB
by default) where it names none. An inline object's row holds at most its pool's threshold, which a
start already holds to that bound (`check_objects`), and never past 16 MiB (`MAX_INLINE_THRESHOLD`).
A row grown by updates is bounded by nothing.

**A draw had no turn.** `Budget::draw` polled every millisecond for `DRAW_WAIT` (250 ms) and was then
shed. A shed scan page is asked again. A driver's walk asks a shed page again 100 times, 20 ms apart,
before it gives the page up
([Resolved #345](../appendix/resolved/backfill-shed-page.md)). A large row's page needs the whole
budget's room at once. Pages taking a megabyte each kept taking it first, as a device's scan takes did
before [item 355](../appendix/resolved/scan-pages-served-in-turn.md).
[Item 374](../appendix/resolved/scan-draws-held-and-waited.md)'s Still open named a budget whose waiters
are served in turn as what would end the round trips.

**Decided with the user (2026-11-08):**

1. The floor is derived from what the node admits, its request body bound and the largest inline
   threshold of its pools. ~~Nothing is added to the write path.~~ Since
   2026-12-04 an update is held to that bound at its apply, decided with the user for item 378
   ([Resolved #378](../appendix/resolved/update-row-bound.md)).
2. The floor holds the row once, with its slack, as X19 wrote. ~~A resident or overlaid row, which a page
   holds about twice, is refused past half the budget until those paths stop copying
   (item 377).~~ Those paths stopped copying a row past a step's bytes on 2026-12-04, so every row is held
   once ([Resolved #377](../appendix/resolved/resident-row-held-once.md)).
3. The scan budget's waiting draws are served in turn. The object store's budget is unchanged.

## What it does

### The floor

- **`Conf::largest_row`** (`shoal-core/src/server/conf.rs`) is the larger of ~~the request body bound~~ the
  node's row bound (`Conf::row_bound`: a standalone node's request body bound, a cluster node's frame, since
  [Resolved #378](../appendix/resolved/update-row-bound.md)) and every inline threshold the node's own pools name.
- **`Conf::scan_floor`** is that row and `ROW_SLACK` (64 KiB), saturating. The slack is the room a page
  needs beside a lone row's bytes:
  - the record's header and its partition's own fields;
  - an inline object's entry fields, a path of at most 1 KiB and attributes of at most 16 KiB;
  - the read rounded out to its device's blocks at both ends;
  - a run's gap.
- **`Resources::settle_scan_memory(shards, enabled, floor)`** settles the budget at a node's start,
  before anything is carved out of `node_memory`:
  - unnamed, it is eight mebibytes a shard, or the floor where that is more;
  - named under the floor, it is raised to it and said once at `WARN`, naming both and the settings
    that set the floor;
  - named at or past the floor, it is kept;
  - with `scans.enabled: false` it is none, and there is no floor.
- **A start whose reservations leave the rows nothing is refused by name, as it always was**, and where
  the floor set the budget the refusal says so: "at least the 67174400 the largest row this node admits
  needs, set by networking.max_frame_bytes and networking.max_request_body_bytes". So does the refusal
  at ready of a node whose resident floor fills its memory ([item 338](../appendix/resolved/resident-floor-reserve.md)).

At the defaults a node keeps about 64 MiB:

| Shards | Before | Now |
| --- | --- | --- |
| 1 | 8 MiB | 64.06 MiB |
| 2 | 16 MiB | 64.06 MiB |
| 4 | 32 MiB | 64.06 MiB |
| 8 | 64 MiB | 64.06 MiB |
| 16 | 128 MiB | 128 MiB |

### Waiters in turn

- **`Turns`** (`shoal-core/src/server/turns.rs`) is [item 355](../appendix/resolved/scan-pages-served-in-turn.md)'s
  queue of a device's waiting takes, moved out of `scans.rs` to be shared. A waiter takes a ticket and a
  place, and its `Turn` leaves the queue on every way out. It now counts its places in an atomic, so
  whether anyone waits is one load and no lock (`Turns::is_empty`).
- **`Budget::in_turn`** makes a budget that serves its waiting draws in turn. The scan budget is made
  so (`ScanResources::new`). `Budget::new` makes one without turns, as the object store's is, and it
  draws exactly as before.
- **On a budget in turn** (by level since [F178](latency-levels-places-and-budget.md), whose `LeveledTurns`
  replaced `Turns` here: a draw's level first, then the order it came, a lower level's head passed over for
  10 ms served next; `Turns` still orders a device's takes):
  - `try_draw` is refused while any draw waits~~, so a draw that does not wait never overtakes one that
    does~~ at its level or above, or a forced draw waits, so a draw that does not wait never overtakes one of
    its level or a higher one (F178);
  - `draw_until(bytes, wait, given_up)` takes the room at once while nobody waits and it fits, and
    otherwise takes a place in the queue;
  - the head alone (the draw served next since F178) draws, every millisecond, until it fits, its caller gives
    it up, or `TURN_WAIT` (10 s) has passed since it began to wait;
  - a draw behind the head is shed once its own `wait`, the quarter second every draw had, has passed;
  - a draw past the whole budget is shed at once, as it always was.
- **`waited()`** counts the draws served after waiting their turn, beside `shed()`, and `waiting()`
  says how many wait now.
- **A scan page's draws stop waiting when its page is given up.** `PageDraws` carries the page's
  `PageWatch` (`PageDraws::watched`), and its draws pass `is_abandoned` as their `given_up`. So does
  an admin walk's admission draw. A page's waiter gives it up after eleven seconds without progress
  (item 355). The loop's own draws, an in-process page's admission and a capture's excess, still only
  try. Refused while a draw waits, they are shed `Shedding` and asked again.

## Design choices

- **The floor is what the node admits, not a new bound.** A client's write arrives in a bundle no
  longer than its request body bound, so no row a client ~~writes~~ inserts is larger. Deriving the floor puts
  nothing on the ~~write path~~ insert's path, and an operator lowers it with the settings that already bound a bundle.
  An update, which grows a row a bundle at a time, is held to the same bound at its apply since
  [Resolved #378](../appendix/resolved/update-row-bound.md).
- **The inline thresholds are read too**, though a start holds each to the body bound already, so the
  floor stands if that check ever moves.
- **A named budget under the floor is raised, not refused.** The rule is "at least the largest row";
  a node that refused to start on it would break every config that named a small budget. The warning
  names the settings that set the floor.
- **The row once, with a constant slack.** One row and 64 KiB is what a page holding one archived row
  needs since F134. Twice the row would hold a resident or overlaid row too, at twice the memory; the
  user chose once.
- **Only the head waits past a draw's bound.** A draw behind the head may hold permits: a page's later
  draws hold its earlier ones. If every waiter waited for its turn, the head could wait for room held
  by a draw queued behind it. Shed at their own bound, the draws behind give their room back with their
  pages, and every page in flight ends in bounded time, a paced one short once it waited a second for
  its device. So the head is always served within its bound.
- **`TURN_WAIT` is ten seconds**, under the eleven a page's waiter waits without progress before it
  gives the page up. A page whose caller gives nothing up is shed by name before it would be given up.
- **Item 355's queue, shared.** The budget's waiters are served the way a device's takes and places
  are, by the same type, so a fix to one is a fix to all three.
- **The fast path is one atomic load.** A scan draws a few times a page, and an encode step's draw is
  one of them. Without anyone waiting, a draw costs what it did and one load; a budget without turns
  costs a branch.

## Alternatives rejected

- **A new `max_row_bytes`, enforced at every write.** It would bound a row grown by updates, which this
  floor does not. But it puts a size check on every write's path, and in a cluster it needs an update's
  refusal decided at apply, the same on every copy. The user chose to derive the floor. **Taken in part since**
  (2026-12-04, with the user, [Resolved #378](../appendix/resolved/update-row-bound.md)): no new setting, but every
  update is held at its apply to the node's row bound, which the floor is derived from, the same on every copy.
- **A floor of twice the row.** No path would refuse a row for size, but at the defaults the budget
  would be 128 MiB on every node of fewer than sixteen shards. The resident and overlaid paths' copies
  are the thing to remove instead, and were removed ([Resolved #377](../appendix/resolved/resident-row-held-once.md)).
- **The inline thresholds alone**, at most 16 MiB. A table row past the budget would still be refused,
  so the rule would hold for objects only.
- **Refusing a named budget under the floor at the start.** See the design choices.
- **Every waiter waiting its turn as long as the head.** It can deadlock, as above.
- **A page keeping its ticket across its asks**, so a shed page came back to its place. A page has no
  identity across asks, and the head's long wait already serves the large row: the pages behind it are
  the ones shed.
- **Letting a lone row draw past the budget once the budget is empty.** It breaks the budget's first
  invariant, nothing grows past a budget, and the rows would be evicted for it.
- **Turns on the object store's budget too.** That would change how every put and get is admitted, and
  nothing has shown its draws starving.
- **Holding the floor to a page's admission bound, `SCAN_MAX_BYTES`, as well.** At any frame of 4 MiB or
  more the floor is past it already. Below that, the small budgets the in-process tests name would be
  raised past the edges they test.

## Limitations

- ~~**A resident or overlaid row past half the budget is still refused** `ResponseTooLarge`, since its page
  holds it about twice: an encode's parts beside its fold's pieces, or an overlay's archive beside it
  (item 377).~~ Since [Resolved #377](../appendix/resolved/resident-row-held-once.md) (2026-12-04) a row past a step's bytes is never copied by a
  fold, handed out where its step wrote it or its read put it, and every other part and record is let go as
  the fold passes it, so a resident or overlaid row is held once and fits a page alone. Since
  [O163](../appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused)
  ~~it~~ a partition past the whole budget is refused after one encode step, an overlay's before its
  archive is read. ~~So is a partition with fragments over it, past half~~: since
  [O168](../appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)
  a partition with fragments over it is held about once, its bytes and one record's room. ~~At the defaults
  that is a row past 32 MiB.~~ ~~A lone row in a fragment is still held twice until a merge writes it into the
  base (item 481).~~ A lone row in a fragment is handed out where it lies too, and a page whose fold room could
  never fit its budget draws the least, every fragment of a step or more left out
  ([Resolved #481](../appendix/resolved/fragment-row-held-once.md), 2026-12-15). Only a record bound past half the
  budget could ever have refused it: at the defaults a fragment is at most 1 MiB.
- ~~**A row larger than the node's own bound can still be refused by a scan.** An update can grow a row
  past the body bound, and a row can be written through a peer whose frame is larger than this node's,
  since each node floors its budget by its own settings (item 378).~~ Since
  [Resolved #378](../appendix/resolved/update-row-bound.md) (2026-12-04) an update that would grow its row past its
  node's row bound is refused `RowTooLarge`, the same on every copy once wire 25 is activated, and every peer link
  refuses a peer naming another frame, so every row a node holds fits its floor. A cluster below wire 25 still takes
  such an update.
- **A sorted partition of many rows past the budget is still refused** until M24 splits it across pages.
  The floor is a row's.
- **The floor costs memory on a node of fewer than eight shards**, carved out of `node_memory` as the
  budget always was. A node that admits bodies of gigabytes keeps a budget of gigabytes, and with
  `node_memory` set a floor that leaves its rows nothing refuses its start by name. Without
  `node_memory` nothing is carved, and the budget is only a bound.
- **The operator's number is not always what runs.** A named budget under the floor is raised, and said
  once at the start.
- **Only the head is served in order.** A draw behind it is shed at its quarter second as before, and its
  page, asked again, queues at the back.
- **A page waiting at the head holds its admission and its slot** in its shard's `pages_in_flight`, up to
  `TURN_WAIT`.
- **The slack is a constant.** A device whose direct I/O alignment were past about 20 KiB a block would
  need more.
- **The floor reads the node's own pools.** A cluster's committed pool policy is read after the start
  settles the budget. A start holds each pool's threshold to its own bound, so this matters only if a
  committed threshold is larger than a joining node's bound.
- **No figure in a node's stats says how often a draw waited.** `waited()` and `waiting()` are read in
  process.

## Invariants to uphold

- **A node answering scans keeps a scan budget of at least `Conf::scan_floor`.** `settle_scan_memory` is
  where it is settled, before anything reads the budget; nothing else sets `scan_memory` on a start.
- **A budget in turn never lets a draw overtake one waiting** ~~`try_draw` is refused while any draw
  waits~~ at its level or above, nor a forced one: since [F178](latency-levels-places-and-budget.md) `try_draw` is
  refused while a draw at its level or above waits, or a forced draw waits, and only the draw served next takes room.
- **Only the head waits past its draw's bound**, and nothing is queued ahead of the head. Since F178 the head is the
  draw served next, which a higher level's waiter may displace unless it was forced. A draw behind
  it that holds permits gives them back within its bound, so the head never waits on a draw behind it.
- **A place is left on every way out** (`Turn`'s drop). A waiter that gave up, or whose future was
  dropped, holds nobody back.
- **Every waiting draw of a scan's page asks its page's give-up** (`PageWatch::is_abandoned`), so a page
  nobody waits for holds no place.
- **No draw waits on a shard's loop.** The loop only tries; `draw_until` is awaited off it.
- **A draw past the whole budget never waits**, and `PageDraws` judges a page's need against the whole
  budget before it draws. The head waits only for room that can come.
- **`TURN_WAIT` stays under `ADMIN_TIMEOUT`** (11 s), so a page is shed by name before its waiter gives
  it up.
- **The object store's budget has no turns** (`Budget::new`) until its draws are shown to need them.

## Performance

**On a query's path: nothing.** The foreground never draws from the scan budget, and drivers' pages
do not either ([F129](drivers-on-the-rebuilt-walk.md)). A scan's draw gains one atomic load while
nobody waits, and the object store's a branch. No lab run was taken, since nothing a node's foreground
does changed.

**What the floor costs** is the rows' budget on a node with `node_memory` set and fewer than eight
shards: the table above, less what its default was. A node of four shards at 4 GiB gives its rows
32.06 MiB less, under 1% of it.

**In process** (`cargo test`, europa, debug builds), each row run against the tree before first:

- A row of 12 MiB, archived on a node of one shard at the default budget, is handed out. Before, it was
  refused: `partition 20bfea6723380d78 needs a scan's page to hold 12583424 bytes, past the whole scan
  budget of 8388608; raise resources.scan_memory`.
- A page of a 3 MiB partition under a 4 MiB budget, asked while a page of 1.42 MiB holds its read,
  waits its turn and is handed its partition once the first page is dropped. A small page asked behind
  it is shed at once and never reads. Before, the large page was shed after its quarter second: `the scan
  budget is spent: 2157056 bytes found no room in their wait`. The small page was admitted beside the
  first and read, ahead of it.
- Item 374's row, two pages of partitions the budget holds one at a time, keeps its invariant: the second
  page holds no read while it waits. It now waits its turn and is served, where it was shed.

## Tests

| Test | Where | Breaks if |
| --- | --- | --- |
| `a_row_past_a_one_shard_nodes_default_budget_is_handed_out` | `shoal/tests/scan_edges.rs` | A node of one shard settles its default budget under the largest row it admits, and refuses an archived 12 MiB row by name |
| `a_large_partitions_page_waits_its_turn` | `shoal/tests/scan_edges.rs` | A page that fits the budget alone is shed at a draw's bound while another page holds the room, or a page asked after it takes the room first |
| `a_page_holds_no_read_while_it_waits_for_its_copy` | `shoal/tests/scan_edges.rs` | Item 374's invariant, restated: a page waiting for room holds a read, or is shed rather than served once the room is given back |
| `a_scans_buffers_are_drawn_from_its_budget_and_shed_past_it` | `shoal/tests/scan_admission.rs` | W7's row, restated: the next page is shed at its bound rather than waiting its turn, a page behind it is not shed by name, or no draw is counted as served after waiting |
| `a_scan_budget_is_at_least_the_largest_row_a_node_admits` | `shoal-core/src/server/conf.rs` | The floor is not the body bound or an inline threshold past it and the slack; a default or a named budget under it is not raised; one past it is not kept; or scans off keeps a budget |
| `a_scan_floor_past_node_memory_is_refused_by_name` | `shoal-core/src/server/conf.rs` | A floor that leaves the rows nothing is not refused, or its refusal at the start or at ready does not name the settings that set it |
| `a_budgets_waiters_are_served_in_turn` | `shoal-core/src/server/budget.rs` | A head is shed at its draw's bound, a draw that does not wait overtakes it, a draw behind it waits past its own bound, or a head given up keeps waiting or its place |
| `a_budget_out_of_turn_is_unchanged` | `shoal-core/src/server/budget.rs` | A budget made by `Budget::new`, the object store's, gains turns |
| `turns_are_served_in_the_order_they_came` | `shoal-core/src/server/turns.rs` | The shared queue serves out of order, a place given up holds the queue, or its count is wrong |

Every small-budget row of `scan_edges.rs` and `scan_admission.rs` names a frame small enough that the
floor stays under its budget, which is how they keep testing the edges they were written for.

## Related

[F118](scan-budget.md), the budget this floors; [F134](walked-records-uncopied.md), which made a row cost
a page its bytes once; [X19](../future-work/scans/the-edges.md), which decided both;
[item 355](../appendix/resolved/scan-pages-served-in-turn.md), whose queue this shares;
[item 374](../appendix/resolved/scan-draws-held-and-waited.md) and
[item 370](../appendix/resolved/scan-partition-past-its-budget.md), whose Still open this closes in part;
[items 377](../appendix/resolved/resident-row-held-once.md), resolved since,
and [378](../appendix/resolved/update-row-bound.md),
filed on the way and resolved since; [F10](framing-and-protocol-evolution.md) and [F73](bodies-across-frames.md), whose
frame and body bounds set the floor.
