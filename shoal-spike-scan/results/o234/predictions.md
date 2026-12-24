# O234's A/B: a string filter's lookup skips a row by its length

Written 2026-12-24, before either side ran in release, with the candidate planned but not yet built.

## What is being tested

[O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)
was found by [O207](../o207/README.md#in-place-a-lookup-costs-more-than-in-isolation)'s A/B (2026-12-14). A title's
lookup cost a resident scan's row 29 to 42 ns, against the 10 ns
`what_a_lookup_costs` (`shoal-proto/src/shared/filters.rs`) measured over archived
titles lying side by side.

**The tree today (side A).**

- **A lookup hashes every row's title.** Past `String`'s cut-over of 4 values, a filter field's
  [`Lookup`](code:shoal-proto/src/shared/filters.rs::Lookup) hashes the row's title and probes for it.
- **A resident row's title is an allocation of its own.** Hashing it reads its bytes, a load that depends on the row's
  own and lands on another cache line.
- **The line search compares lengths first.** `&row.title == value` reads the title's bytes only for a value of the
  row's own length, so a row of a length no value has costs it a length compare a value.
- **The likely cause, argued and not yet measured.** O207's figures fit it: at 30 titles the line search read the bytes
  of the 100,000 rows of eleven bytes and none of the 90,000 of ten, and costing the lookup's read of every row's
  bytes against that puts it at about 33 ns, inside the 29 to 42 measured.

Side A is the commit with the harness and no change to any path.

**The candidate (side B).**

- **A lookup knows its values' lengths.** `Lookup` keeps a mask of its values' lengths, a bit a length under 63 and
  the top bit for every length past it.
- **A row of a length no value has is passed over.** `holds` and `holds_archived` test the row's length against the
  mask before they hash it, for strings alone ([`LookedUp::BY_LENGTH`](code:shoal-proto/src/shared/filters.rs::LookedUp::BY_LENGTH)); an integer's check compiles away.
- **The cut-over measured again, over resident rows.**
  `what_a_resident_lookup_costs` (`shoal-proto/src/shared/filters.rs`, ignored)
  times a line search and a lookup over 200,000 boxed rows whose titles lie apart from them, read in a scattered
  order, by values of the rows' length and of a length they lack. `String`'s `LISTED_MOST` is set from it, with
  the mask, before side B is committed.

## The decision rule

Set with the user, in the plan they approved, before either side ran. Both sides are built as one codegen unit and
run on mimalloc, four rounds a side, A B B A B A A B, each round's figure the median of its three runs. The candidate
is applied only if all three hold:

1. **No string filter costs a row more looked up than searched.** On side B, by 5, 10 and 20 titles, of the rows'
   lengths and of lengths they lack, the items cost the shard no more cpu a page than the line items: their ranges
   overlap, or the items' lies below. This is O234's acceptance criterion.
2. **Faster where it should be.** By 10 and 20 titles of lengths the rows lack, side B's items cost the shard less cpu
   a page than side A's, the ranges disjoint.
3. **Slower nowhere.** No way of either harness, [`what_a_title_lookup_costs`](code:shoal/tests/scan_cpu.rs::what_a_title_lookup_costs) or [`what_a_spec_costs`](code:shoal/tests/scan_cpu.rs::what_a_spec_costs), is slower on
   side B than on side A beyond its ranges, by its shard's cpu or its wall time.

Otherwise the result goes to the user before anything is applied. If clause 1 fails only by titles of the rows'
lengths, the likely next step is a cut-over by the most values of any one length rather than by their count, which is
the user's call.

## In process

**The harnesses.**

- [`what_a_title_lookup_costs`](code:shoal/tests/scan_cpu.rs::what_a_title_lookup_costs) (`shoal/tests/scan_cpu.rs`,
  ignored), on one shard.
  - **Two tables of the same rows.** 200,000 unsorted items of 64 B bodies, each a partition of its own, and the same
    rows again as line items, whose title is a [`LineTitle`](code:shoal/tests/scan_cpu.rs::LineTitle), an alias of
    `String` the derive never looks up. So a line item's filter of titles is searched in a line however many it
    names.
  - **The titles.** Every filter names the three titles O207's filters of titles alone name (`item 7`, `item 107`,
    `item 207`), which every way keeps, then titles no row holds: of the rows' lengths, eleven bytes past the last
    item and ten no item takes, in turn; or of a length they lack, twelve bytes.
  - **The ways.** Each table scanned whole in rows at a page's default bounds by 3, 5, 10, 20 and 30 titles of each
    shape. By 3 titles both tables search in a line, so the two are held to costing alike there.
  - **The order.** The ways take turns run by run, three runs a way. Each run is one JSON line: its wall time, its
    pages, the rows it kept and the shard thread's cpu.
- [`what_a_spec_costs`](code:shoal/tests/scan_cpu.rs::what_a_spec_costs), O176's and O207's ways as they were, on a
  node of its own after it: its titles alone at 3, 30, 300 and 3,000, its 10,000 kinds and its gets.

**The rows' titles.** `item 0` to `item 199999`: 100,000 of eleven bytes, 90,000 of ten, 9,000 of nine, 900 of eight,
90 of seven and 10 of six. A filtered scan is 8 pages of 25,000 rows.

**Where.**

- europa, release, one codegen unit, mimalloc.
- The shard on cpu 8, the client on 12 to 14.
- Storage on the Optane (`/optane/o234`), wiped before each test.
- The tmdb node stopped for the rounds and started again after; reef.service untouched.

## What each way is expected to do

These are predictions from reading the code and from O207's figures, not measurements.

**Side A, items against line items.**

1. **By 3 titles, both shapes: alike, the ranges overlapping.** Both tables search in a line.
2. **Of lengths the rows lack, by 5 to 30 titles: the items 0.5 to 1.0 ms a page more, disjoint.** The line items
   compare lengths alone for all but the 910 rows of six and eight bytes; the items read every row's title and hash
   it, 20 to 40 ns a row over 25,000 rows.
3. **Of the rows' lengths: the items 0 to 0.2 ms a page more by 5, about alike by 10, lower by 20 and 30.** Both read the
   title of nearly every row; the line items then compare it with the values of its length, about half of the absent
   ones, where the items hash it once.

**Side B against side A.**

4. **The items, of lengths the rows lack, by 5 to 30 titles: 0.94 to 0.97 times, disjoint.** The mask passes over all
   but the 910 rows of the held titles' lengths, so the 0.5 to 1.0 ms a page of item 2 goes.
5. **The items, of the rows' lengths: within side A's ranges.** The mask lets through the 190,000 rows of ten and eleven
   bytes, at a load and a test a row.
6. **The line items, and both tables by 3 titles: within side A's ranges,** or lower by the 1 to 2% a one-codegen-unit
   build has moved every way in O207's and O233's A/Bs.
7. **[`what_a_spec_costs`](code:shoal/tests/scan_cpu.rs::what_a_spec_costs)'s titles alone by 30, 300 and 3,000: about 0.97 times, disjoint.** Their values are of six,
   eight and eleven bytes, so the mask passes over the 99,000 rows of seven, nine and ten: about 0.4 ms a page.
8. **Its gets by 3,000 titles: 0.92 to 1.0 times.** A get's items 0 to 9,999 have titles of six to nine bytes, and the
   mask passes over the 9,090 of seven and nine.
9. **Its other ways, the 3 titles, the kinds, O176's five and the gets by 3 titles: within side A's ranges.** Their
   titles are searched in a line or checked for one row in a hundred, and an integer has no mask.

**Clause 1 on side B.**

10. **Of lengths the rows lack: the items at or below the line items at every count.** A mask's test a row against a
    length compare a value.
11. **Of the rows' lengths, by 10 and 20: the items at or below the line items.** By 5 the items may cost up to 0.15 ms
    a page more, a hash where the line items compare one value's bytes, unless the resident arm puts the cut-over at
    5 or past it, when both tables search and the clause holds by construction.
12. **The same rows kept, 3 a way, and the same pages, on both sides.**
