# F160. `LIST` in SHQL, and shoalctl's bucket view

`LIST <Bucket> [LIMIT n]` lists a bucket's live objects by name:

```sql
LIST Posters LIMIT 100
```

Each object comes back as a row of five values: `path`, `size`, `etag`, `modified_ms` and `content_type`. In
shoalctl's query tab ~~a `LIST` is shown a page at a time, as a `SCAN` is~~ a `LIST` with a `LIMIT` is shown a page at a
time, as a `SCAN` is, and since 2026-12-23 one with none opens the bucket as
[a tree of its paths](../operations/shoalctl.md#browsing-a-bucket).

## Context

[W10](../future-work/scans/api.md#shql-and-shoalctl) gave shoalctl a bucket view that lists a bucket a page at a time,
as its `SCAN` view pages a table. At M26's plan the user chose to make it SHQL's: a statement shoalctl's query tab
runs, which a caller of the client can send as text too, rather than a tab of its own. shoalctl is generic over a
schema's client and knows a bucket by its name, which [F159](client-listing.md)'s `Shoal::listing` takes as an id.

## What it does

**The statement.** `ParsedList::new` (`shoal-proto/src/shared/queries/parser.rs`) reads `LIST`, a bucket's name, an
optional `LIMIT` and an optional `;`, and refuses anything else where it starts. A `WHERE` is refused as trailing
input, since a listing takes no filter. `is_list` tells a `LIST` by its first keyword, as `is_scan` tells a `SCAN`.

**Binding.** `ShqlList::parse::<S>` binds the name to one of the schema's buckets through `QuerySupport::bucket_ids()`,
so no derive changed. A name the schema does not declare is refused `Unknown bucket`, its span the name's; a table's
name is no bucket's.

**Asking.** `Shoal::list_shql(list)` and `Shoal::list_text(statement)` start a listing through F159's driver. Each page
is read by `read_listing_text`, which holds it to `ListingPage`'s rules first and then draws each entry as
`ShqlList::row` does. A `LIMIT` is the driver's, applied where a scan's limit is.

**shoalctl.** The query tab's submit sees a `LIST` before a `SCAN`. Given no `LIMIT` it runs `run_browse`, which reads the
whole bucket for its tree through F159's listing itself. Given one it opens a scan view headed by
`ShqlList::HEADERS` and runs `run_list`, which shares the scan's paging loop (`show_pages`): one page, then the next
each time the view scrolls to the end, the listing dropped and its pages cancelled when the tab runs another query or
closes.

## Design choices

- **A statement of its own.** `SELECT` keeps its mandatory key and `SCAN` its table, and a bucket is neither. So
  `LIST` names a bucket and nothing a table has, as `SCAN` names a table and never a key.
- **Bound by the schema's bucket names**, through a method every schema already has, so the parser and the binder
  stay in `shoal-proto` and the derive is unchanged.
- **The modified time as milliseconds**, the figure an entry carries. `shoal-proto` formats no times without its
  `chrono` feature, and a column of milliseconds sorts as the time does.

## Alternatives rejected

- **A bucket tab in shoalctl with a picker.** It would list nothing a caller of the client could ask as text, and
  would be a second view of a scan's pages.
- **`SELECT * FROM Posters`.** A bucket is not a table, and SHQL never names a generated table.

## Limitations

- **No prefix, delimiter or order**, which are [M28](../future-work/scans/milestones.md#m28-the-ordered-listing)'s.
- ~~shoalctl's paging of it was not driven by hand.~~ It was on 2026-12-23, to a `LIMIT` of 2,500, on a standalone node and a
  cluster of three.
- ~~**No completion of `LIST` or of a bucket's name**: shoalctl completes `SELECT` alone, and no more `SCAN` than `LIST`.~~ Both are completed
  [since 2026-12-25](../operations/shoalctl.md#autocompletion).
- **The level is a listing's default**, `Quorum`. No SHQL clause names another.

## Invariants to uphold

- **A `LIST` names a bucket the schema declares**, by its marker's name, or is refused at its bucket's span.
- **A `LIST` row is `ShqlList::HEADERS`' five values, in that order**, drawn by `ShqlList::row` alone.
- **A `LIST` is never a `SCAN`**: each is told by its own first keyword.

## Performance

Nothing new: a `LIST` is F159's listing, its entries drawn as text on the client.

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `a_list_names_its_bucket_and_limit` (`shoal-proto` parser tests) | `LIST` does not parse, takes a clause it has none of, or points an error elsewhere |
| `shql_list_lists_a_bucket_as_text` (`shoal/tests/listings.rs`) | A listing by SHQL hands out other values than a stat's, passes its limit, or lists a bucket the schema lacks or a table |

## Related

[F159](client-listing.md), the listing it asks; [F146](shql-scan.md), SHQL's `SCAN` and shoalctl's scan view;
[SHQL](../api/shql.md); [shoalctl](../operations/shoalctl.md).
