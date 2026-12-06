# 431. A client held no scanned row or listed entry to the tablet or the row it came under

## Symptom

A client's reader held a page's body to its answer's head and to what a put or a row could be. It checked that:

- every chunk validated;
- its groups' keys ascended and were never past the page's `reached`;
- since M26, every listed entry's path was one a put admits.

It never held a group's key to the tablets the page **asked**, nor a listed entry's path to the row it came under. A
node that answered one tablet, whether broken or hostile, could hand out:

- **rows of a tablet the page never asked, or one its own answer refused.** A page that asked tablets 3 and 7, its
  answer reaching into 7, handed out a row of tablet 5 below `reached`. A scan of a cluster asks tablet 5 of another
  member, so that row was handed out twice.
- **rows before its tablet's cursor**, which an earlier page of the same scan had handed out already.
- **a listed entry under a row its path does not key**: an object the node made up, or one whose row another member
  holds, which a listing of a cluster then lists twice.

A node can already answer a row's fields with any value it likes, so this widened nothing a client trusts a node for. It
was a check of a page's shape the reader could make and did not.

## Cause

`RowsPage::read_as` (`shoal-proto/src/shared/protocol/scan/rows.rs`) and `PartitionPage::read`
(`shoal-proto/src/shared/protocol/scan.rs`) took a `PageExpect`, which carries what the answer's head says of its body,
and nothing of the page that asked it. `ScanAnswer::check_against` held the answer's one key, `reached`, to an asked and
unrefused tablet at or past its cursor. The body's own keys were held to `reached` alone, and between two asked tablets
that leaves every tablet in between.

A listing's entry check, `ArchivedListedObject::check`, was handed the entry alone. An entry lives in the `ObjectMeta`
row keyed by its path's hash, and a page names that row by its route key,
`ObjectOps::route_key(path_key(path))`. The check never had the row's key to hold the path to.

The listing half was held back by a test fault. `colliding_paths_are_each_listed` lists two paths of one row, and a
64-bit hash does not collide on demand, so the test armed `faults::force_path_key` on the node. That fault puts every
path under a prefix in a row no path of it hashes to, exactly what the hold refuses.

## Evidence

**Reproduced** on the unfixed tree (`fa5f1a49`), each half by a test.

The reader's, a unit test against the unfixed API. A page asking tablets 3 and 7, whose answer `check_against` passes,
read a body with a row of tablet 5 between them:

```text
test shared::protocol::scan::rows::tests::repro_431_a_row_of_a_tablet_not_asked_is_handed_out ... FAILED
thread '...repro_431_a_row_of_a_tablet_not_asked_is_handed_out' panicked at shoal-proto/src/shared/protocol/scan/rows.rs:543:9:
a row of a tablet the page never asked was handed out: ["a", "stray", "b"]
```

The listing's, end to end through a node. `an_entry_under_a_row_its_path_does_not_key_is_refused` keys `invented/x`
under a row its path never routes to, which is what `force_path_key` makes the node do, and asserts the listing is
refused:

```text
test an_entry_under_a_row_its_path_does_not_key_is_refused ... FAILED
thread 'an_entry_under_a_row_its_path_does_not_key_is_refused' (205195) panicked at shoal/tests/listings.rs:436:18:
a listing handed out an entry under a row its path does not key: Ok(["invented/x", "apart"])
```

The item was found by M26's security review (2026-11-18), and filed as established by reading the source.

## The fix

**A page's keys are held to what the page asked.** `PageExpect` carries a `PageKeys`
(`shoal-proto/src/shared/protocol/scan.rs`): the page's tablets, its answer's refusals and the page's cursors, all
borrowed, and the client builds it with `PageKeys::of(page, answer)`. `PageKeys::hold(key, keyed)` refuses, by name:

- a key whose tablet the page did not ask;
- a key in a tablet its answer refused;
- on a keyed page, a key before its tablet's cursor, or at a cursor that ended its partition. A cursor with a position
  cut its partition, and the next page goes on inside it, so that cursor's own key reads. This is the server's own rule:
  `read_tablet` walks after `cursor.key`, and resumes inside that key's partition only when the cursor has a position.

`RowsPage::read_as` holds every group's key, and `PartitionPage::read` every partition's. So every body a client reads
is held: rows, partitions, a listing's entries, an ordered page's entries and its whole rows, and SHQL's. An ordered
page's cursor is a position in its order index, not a key, so its keys are held to its tablets alone.

**A listed entry is held to its row.** `read_as` hands each row's check its group's key.
`ArchivedListedObject::check_under(key, route_key)` refuses an entry unless `route_key(path_key(path))` is that key,
after the checks a put's bounds make. That ordering means a path past its bound is never hashed.
`ListingPage::read` takes the bucket's route key, which `ObjectOps::router` gives as a function (the generated
`ObjectQueries::route_key`). The client's listing reader, `PageReader::Listing`, carries it beside its reader, as an
aggregate's carries its `kind_of`.

**Two paths that truly collide.** The listing's colliding-paths test needed a fault the client could not honour. It now
lists two paths whose keys collide, found once by a search, with no fault armed:

```text
collide/22d356801e60df65 and collide/5345c5fb411b3ed4 share the key 0x91a64640eadbdd18
```

The search is `shoal-proto`'s ignored `find_two_colliding_paths`: Pollard's rho with distinguished points over
`path_key("collide/{x:016x}")`, about 2^32 hashes, 2.4 s on 30 of europa's threads in release. The test asserts the two
keys are equal before anything else, so a change to the hash fails it by name. `force_path_key` stays for the
reproduction above and for `objects.rs`'s `colliding_paths_are_told_apart`, which needs three paths of one key and
never lists.

**What a refusal does.** A page holding such a key is refused whole with `PartitionBody(Malformed)`, by the key's reason
and the chunk's offset. Nothing of the page is handed out, and the scan ends by name, resumable from its token, as any
malformed page's is.

**What it costs.** Only the client does more, and no node does. Each group costs a tablet bit, a binary search of the
refusals and one of the cursors, beside bytecheck's validation of the same chunk. A listed entry costs a hash of its
path and one of its key. No A/B was taken, since nothing on a node's query path changed.

## Alternatives rejected

- **A fault the client could be told of**, a forced key read by the client's `path_key` too. It would put a test's hook
  in the wire crate's path every listing reads. A real collision costs one search, and tests what a client meets.
- **An `Option` hold in `PageExpect`**, none meaning unchecked. A reader built without one would check nothing and say
  nothing. Every caller names `PageKeys`, and a test of a body alone names `PageKeys::ANY`.
- **A pass in the client after the read.** The client's readers deserialize into the caller's rows and keep no keys, so
  the pass would need a copy of each reader. The rule would also live apart from the rest of the body's.
- **Holding a key to its tablet alone**, as the item's fix direction said. A row before its tablet's cursor is the same
  fault, a row handed out twice, and the cursors are in hand.

## Invariants to uphold

- **Every body a client reads is held to its page's `PageKeys`**: the page's tablets, the answer's refusals and, for a
  keyed page, its cursors. Only a test of a body alone, or a node reading back what it wrote, names `PageKeys::ANY`.
- **A cursor's key reads again only when the cursor cut its partition.** If the walk ever resumes at a cursor's key
  without a position, this hold refuses its first row. Change both together.
- **A listed entry is held to its row by the bucket's own route key**, `ObjectOps::router`. Never use a hash the client
  makes up.
- **`colliding_paths_are_each_listed` lists a real collision.** If `PATH_KEY_SEED` or gxhash moves, which
  `path_keys_are_frozen` guards, find a pair again with `find_two_colliding_paths`.

## Still open

Nothing of this item. A node is still trusted for every row's fields and an entry's values within its row, which no
reader can check without the row itself.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal-proto` `protocol::scan::rows::tests::a_page_holding_a_key_outside_what_it_asked_hands_out_none` | A row of an unasked or refused tablet, before its cursor or at an uncut cursor's key, is handed out; or a cut cursor's own key is refused; or an ordered page's rows are held to a cursor |
| `shoal-proto` `protocol::scan::tests::a_page_of_partitions_holding_a_key_outside_what_it_asked_hands_out_none` | The same, for a page answered in partitions |
| `shoal-proto` `protocol::scan::ordered::tests::an_ordered_page_holding_an_entry_outside_what_it_asked_hands_out_nothing` | An ordered page's entries are handed out when its page asked another tablet or its answer refused its own |
| `shoal-proto` `protocol::scan::listing::tests::an_entry_under_a_row_its_path_does_not_key_hands_out_none` | An entry under another path's row, or under a row placed by another route key, is handed out |
| `shoal` `listings::an_entry_under_a_row_its_path_does_not_key_is_refused` | A node that keys a path wrongly has its listing hand the entry out (the reproduction) |
| `shoal` `listings::colliding_paths_are_each_listed` | Two paths that truly share a key are not both listed, a deleted one is listed, or the pair no longer collides |
| `shoal` `listings.rs`'s `list_raw`, `scan_rows.rs`'s and `rows_page_sheds.rs`'s raw pages | A real node's pages, read under the page that asked them, are refused |
| `shoal-proto` `objects::tests::find_two_colliding_paths` (ignored) | Run by hand: no pair found, or the pair it prints does not collide |

## Related

- [F143](../../features/scan-rows.md), a scan's rows and their reader.
- [F132](../../features/whole-partitions-in-answers.md), a page in partitions and its reader, whose limitation this
  removed.
- [F140](../../features/scan-frames.md), the page and its answer, and `check_against`, which held `reached` alone.
- [F158](../../features/bucket-listing-on-the-shard.md) and [F159](../../features/client-listing.md), a listing on the
  shard and its client.
- [F142](../../features/split-partitions.md), the cut partition a cursor's position goes on inside.
- [W9](../../future-work/scans/bucket-listing.md), whose `colliding_paths_are_each_listed` this keeps.
