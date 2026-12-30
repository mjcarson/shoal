# SHQL

SHQL — Shoal Query Language — is a small SQL-like parser for ~~read queries~~ reads and, since
[F188](../features/shql-writes.md), [writes of one row](#writes), built with
[winnow] in `shoal-core/src/shared/queries/parser.rs`. It exists mainly to give
[shoalctl](../operations/shoalctl.md) a way to accept typed queries from a human.

It is not a general query language, and the gap between what it looks like and what it does is
wide enough to be worth stating up front.

For the user-facing version of this page — what to type into the query bar and what the errors
mean — see [shoalctl](../operations/shoalctl.md#writing-queries).

## Grammar

A `SELECT`'s. The writes' is [below](#writes), and so is [`SHOW`'s](#show). `SCAN` and `LIST` are under
[What it does not support](#what-it-does-not-support).

```
query      := ws "SELECT" ws1 ( projection | aggregates ) ws1 "FROM" ws1 identifier where [ws limit] [ws ";"] ws eof
projection := "*" | identifier
aggregates := aggregate { ws "," ws aggregate }        (and then no limit)
aggregate  := "COUNT" ws "(" ws "*" ws ")" | ( "SUM" | "MIN" | "MAX" | "AVG" ) ws "(" ws identifier ws ")"
where      := ws1 "WHERE" ws1 condition { ws "AND" ws1 condition }
condition  := comparison { ws "OR" ws1 comparison }
comparison := identifier ws ( "=" ws value
                            | "IN" ws "(" ws value { ws "," ws value } ws ")"
                            | "IS" ws1 [ "NOT" ws1 ] "NULL"        (a SCAN's alone)
                            | range_op ws value )
range_op   := ">=" | "<=" | ">" | "<"
limit      := "LIMIT" ws1 digits
value      := string | float | nonfinite | integer | boolean | null | list | map
list       := "[" ws [ value { ws "," ws value } ] ws "]"
map        := "{" ws [ string ws ":" ws value { ws "," ws string ws ":" ws value } ] ws "}"
string     := "'" { any character except "'" | "''" } "'"
float      := ["-"|"+"] digits ( "." digits [exponent] | exponent )
exponent   := ("e"|"E") ["-"|"+"] digits
nonfinite  := ["-"|"+"] ( "inf" | "infinity" ) | "nan"        (case-insensitive)
integer    := ["-"|"+"] digits        (what an i128 or a u128 holds)
boolean    := "true" | "false"        (case-insensitive)
null       := "null"                  (case-insensitive)
identifier := xid_start { xid_continue }
```

Keywords are case-insensitive (`winnow::ascii::Caseless`). The trailing
semicolon is optional (`ParsedSelect::new`). Identifiers are **not** case-insensitive — the name
after `FROM` is matched against the table's Rust struct name. A table a bucket generated,
`PostersObjectMeta` or `PostersStripeMeta`, is refused by name rather than as unknown, saying it is
the bucket's and reached through it alone, and completion never offers one
([F79](../features/bucket-schema.md)).

A string literal writes a quote inside it twice, as SQL does: `'it''s'` is the value `it's`,
and `''''` is a single quote ([Resolved #27](../appendix/resolved/shql-quote-escape.md)). A
backslash is an ordinary character.

An integer is any an `i128` or a `u128` holds since [F183](../features/shql-wide-integers.md). One past what its field holds is refused naming the field's type, and
one past every type as `it is larger than any integer type holds`.

A float may be `inf`, `-inf` or `NaN` since [F184](../features/shql-nonfinite-floats.md), and a field that is no float refuses each naming its type. **A `NaN` equals nothing**, itself
included, so `WHERE score = NaN` matches no row ~~and an `IF` on one never holds~~. An `IF` is met by a field that holds any `NaN`, since
[F185](../features/conditions-on-a-nan.md).

A list is `[1, 2]` and a map `{'k': 1}`, nested 32 deep at most, in a read's `WHERE` as in a write since [F186](../features/typed-grid-values.md). A struct is a map of its
fields, a variant that holds something a map of its name, `{'Rated': 5}`, and a map's keys are quoted whatever their type: `{'7': 'Tram'}`.

Identifiers follow the same rules Rust does, which is to say
[UAX #31](https://www.unicode.org/reports/tr31/): an `XID_Start` character or an underscore,
followed by `XID_Continue` characters (`is_ident_start`/`is_ident_continue`, `parser.rs`). Table
and field names in a query *are* Rust identifiers, so anything you can name a struct or a field
can be typed in a query.

```sql
SELECT * FROM Movie WHERE id = 12345;
SELECT * FROM Movie WHERE id = 12345 AND title = 'Inception'
SELECT * FROM Movie WHERE id IN (12345, 12346)
SELECT * FROM Movie WHERE id = 12345 OR id = 12346
select * from Movie where id = 12345 limit 10
SELECT * FROM MovieByKeyword WHERE keyword = 'alien' AND title > 'Gravity' LIMIT 20
SELECT * FROM Movie WHERE id = 12345 AND title = 'Ocean''s Eleven'
```

## Projections

The slot before `FROM` takes either a star or the name of a projection:

```sql
SELECT * FROM Movie WHERE id = 550
SELECT MovieSummary FROM Movie WHERE id = 550
```

A star asks for whole rows, which is what every query asked for before
[F2](../features/projections.md). A name asks for one of the projections that table declared, and
the rows come back as that type — so a client retrieves them with `response.access::<MovieSummary>()`
rather than `response.access::<Movie>()`.

A projection is a **named type**, not a column list. `SELECT title, year FROM Movie` is a parse
error, because the response is an archive of a concrete type and an arbitrary set of columns has no
type to be. Which projections a table has is decided where the database is declared, not in the
query ([Derive Macros](derive-macros.md#projections)).

The name is carried out of stage 1 as written, with its offsets, and checked in stage 2 — a
projection is a per-table question and the parser knows no schema. A name no table declared, or one
belonging to a different table, is a binding error naming the ones that would have worked:

```
'ReviewSource' is not a projection of Movie. Its projections are: ["MovieSummary"]
```

A `SCAN` names one the same way, `SCAN MovieSummary FROM Movie WHERE watched = true`, since [F197](../features/shql-scan-projection.md).

## Range operators

A **sort key** — and only a sort key — can be bounded rather than matched, with `<`, `<=`, `>`,
or `>=`:

```sql
SELECT * FROM MovieByKeyword WHERE keyword = 'alien' AND title > 'Gravity' LIMIT 20
SELECT * FROM MovieByKeyword WHERE keyword = 'alien' AND title >= 'G' AND title < 'H'
```

This is the one place `AND` may name a field twice. The two conditions bound opposite ends and
are folded into a single clause while the `WHERE` clause is read, so everything downstream still
sees one clause per field. Naming the same end twice is refused:

```
'title' is given two lower bounds by AND. A range has one lower bound, so write the tighter of
the two
```

as is mixing the two ways of constraining a field (`title = 'x' AND title < 'z'`), and joining a
range with `OR`, which would be a union of ranges with no access path to read it.

**Ranges bind on a sort key alone.** A range on a partition key or a filter parses and is then
refused during binding, naming the field:

```
'keyword' is a partition key and cannot be given a range. A partition is located by its exact
key, so name the ones to read with = or IN
```

A partition is located by hashing its key, so there is no ordering to bound. A filter is a
membership test evaluated per row, so a bound on one has nothing to mean.

**An exclusive lower bound is a cursor.** Take the sort key of the last row of a page, feed it
back as `>`, and ask for the same limit again — that is the next page, and it costs a seek plus
its own rows rather than every row before it. That is what range predicates are for; see
[F1](../features/sort-key-ranges.md).

## Composite partition keys

A table with several `#[shoal(partition)]` fields is read by naming every one of them, each with `=` or `IN`, in any
order ([Resolved #41](../appendix/resolved/shql-composite-partition-key.md)):

```sql
SELECT * FROM MovieRelease WHERE year = 1999 AND month = 3 AND id = 603
SELECT * FROM MovieRelease WHERE year = 1999 AND month IN (3, 4) AND id = 603
```

**`AND` across the fields of a key builds the key** rather than filtering what one named. Sets are crossed: the second
query reads two partitions, and `IN` lists of three and four values on two fields read twelve. Their rows come back in the
order the fields are declared, the last field's values changing first and each list in the order it was written.

A key named in part is refused, naming the fields it lacks, since a partition is found by the hash of its whole key:

```
'month' is part of the composite partition key (year, month, id), which a query names by every one of its fields. A
partition is located by its whole key: name 'month' too
```

So is a range on any of them, and more than `PARTITION_KEY_PRODUCT_LIMIT` (10,000) keys, counted before one is built.

## `AND`, `OR`, and `IN`

One rule decides which connective is legal where: **`OR` and `IN` choose between values for a
single field, and `AND` joins conditions on different fields.**

```sql
-- allowed
SELECT * FROM MovieByKeyword WHERE keyword IN ('giant worm', 'alien')
SELECT * FROM MovieByKeyword WHERE keyword = 'giant worm' OR keyword = 'alien'
SELECT * FROM Movie WHERE id = 550 AND title IN ('Alien', 'Aliens')

-- rejected
SELECT * FROM MovieByKeyword WHERE keyword = 'giant worm' AND keyword = 'alien'
SELECT * FROM Movie WHERE id = 550 OR title = 'Alien'
```

`IN` is the primary spelling; `OR` between two conditions on the same field folds into exactly
the same clause, so `id = 1 OR id = 2` and `id IN (1, 2)` are indistinguishable after parsing.
Duplicated values are dropped, so `IN (1, 2, 1)` names two partitions rather than three.

**Why `AND` cannot repeat a field with values.** Two conditions naming values on one field ask
for the rows satisfying both. For a partition key that means the rows present in *every* one of
those partitions, and a get answers by reading each named partition and returning their union —
so the query would have quietly returned the rows in *any* of them. The parser refuses it and
names the `IN` list that was meant:

```
'keyword' is constrained twice by AND. Several values for one field are a union in shoal, not
an intersection, so write it as keyword IN ('giant worm', 'alien')
```

A real intersection is unbuilt work; see
[TODOs](../appendix/todos.md#intersection-across-partitions-a-real-and-on-one-field). The one
exception to the rule is two *range* conditions on a sort key, which bound opposite ends of one
range rather than asking for two things at once — see [Range operators](#range-operators) above.

**Why `OR` cannot cross fields.** `keyword = 'a' OR title = 'Alien'` asks for every row whose
title is `Alien` in *any* partition, and the only access path in shoal is by partition key —
there is no scan to answer that side with. Rather than accept some cross-field `OR`s and reject
others, all of them are rejected. What a full boolean `OR` would take is written up in
[TODOs](../appendix/todos.md#full-boolean-or).

**Several filter values.** `IN` on a filterable field means the same thing it does on a
partition key: a row matches if its value is any of the listed ones. Filters on *different*
fields must all match, so `title IN ('Alien', 'Aliens') AND watched = true` is a disjunction
inside a conjunction.

## A latency level: `AT`

Since [F173](../features/latency-levels-on-the-wire.md) any statement may open with the latency level it is asked at:

```sql
AT CRITICAL SELECT * FROM Movie WHERE id = 550
at bulk SCAN Movie WHERE year = 1982
AT STANDARD LIST Posters LIMIT 20
```

`AT` and the level are case-insensitive, and the level is `CRITICAL`, `STANDARD` or `BULK`. With no `AT`, a statement takes
its kind's default: Standard for a `SELECT` and an ordered `SCAN`, Bulk for a whole `SCAN`, an aggregate and a `LIST`.
`parser::latency_prefix` splits the prefix off and hands back the rest as a slice of the query; an `AT` naming anything
else is refused by name at that word (*AT names a latency level, CRITICAL, STANDARD or BULK, and "SOON" is none*), and so
is a level with no statement after it. The statement's own parser never sees the prefix, and `parser::within` moves a
refusal of the rest to its place in the whole query. The client's text entry points (`scan_text`, `aggregate_text`,
`list_text`, `ordered_text`) and shoalctl's query bar take it; a caller that parses a `SELECT` itself splits the prefix
with `latency_prefix` and sends the rest through `client.at(level)`. A level is judged where the request is admitted:
`AT CRITICAL` needs the `critical` privilege on what the statement names, and `AT STANDARD` on a whole scan, an aggregate
or a `LIST` needs `standard` or `critical` there, since each one's default is Bulk
([Resolved #537](../appendix/resolved/standard-scans-granted.md)).
## Writes

Since [F188](../features/shql-writes.md) a row is inserted, updated or deleted by a statement. Here a `Movie` has an
`id`, a `title`, a list of `genres` and an optional `overview` it may be updated in:

```sql
INSERT INTO Movie (id, title, genres) VALUES (550, 'Fight Club', ['Drama', 'Thriller'])
UPDATE Movie SET overview = 'It''s about soap' WHERE id = 550
DELETE FROM MovieByKeyword WHERE keyword = 'alien' AND order = 'a'
INSERT INTO Movie (id, title, genres) VALUES (551, 'Alien', []) IF NOT EXISTS
DELETE FROM Movie WHERE id = 551 IF title = 'Alien'
```

```
insert  := "INSERT" "INTO" table "(" field {"," field} ")" "VALUES" "(" literal {"," literal} ")" [absent]
update  := "UPDATE" table "SET" field "=" literal {"," field "=" literal} "WHERE" key [held]
delete  := "DELETE" "FROM" table "WHERE" key [held]
key     := field "=" literal {"AND" field "=" literal}
absent  := "IF" "NOT" "EXISTS"
held    := "IF" field "=" literal {"AND" field "=" literal}
literal := value
```

- **An `INSERT` names every field that is not optional**, and replaces a row with the same key unless it ends with
  `IF NOT EXISTS`.
- **`SET` names update fields alone**, and a `WHERE` the whole key with `=`: every partition field, and a sorted
  table's sort fields. A field of another role, and a key lacking one, are refused by name.
- ~~**Lists and maps are literals in a write alone**~~, nested 32 deep at most. A read's `WHERE` takes them since [F186](../features/typed-grid-values.md).
- **They are parsed by `QuerySupport::parse_write`**, never by `parse`, which still takes a `SELECT` alone. The
  statement (`ParsedWrite`) is bound by the generated `bind_write`, and one can be built with no text.
- ~~**There is no `IF`.**~~ **An `IF` holds a write to its row** since [F189](../features/shql-conditions.md). An
  update's or a delete's names ~~filter fields alone~~ any field that is not of the key, each with `=`, and a row that is
  missing or holds another value refuses the write. A cluster takes one of filter fields alone from wire 7, and one that
  names any other field from wire 32 ([F190](../features/conditions-on-any-field.md)). One that names a `NaN` in any field
  it takes from wire 39 ([F185](../features/conditions-on-a-nan.md)).

## `SHOW`

Since [F193](../features/hot-partitions.md) (2026-12-25) a table's largest partitions, and those its queries name most, are asked for by a
statement of their own:

```
show    := "SHOW" ws1 ( "LARGEST" ws1 of | "BUSIEST" ws1 of [ws1 "OVER" ws1 time] ) [ws limit] [ws ";"]
of      := "PARTITIONS" ws1 "OF" ws1 identifier
time    := digits ( "ms" | "s" | "m" )
```

```sql
SHOW LARGEST PARTITIONS OF Movie
SHOW BUSIEST PARTITIONS OF MovieByKeyword OVER 30s LIMIT 5
```

`LIMIT` is 20 unless written, from 1 to 1,000, and `OVER` 10s, from 1s to 60s. One out of bounds is refused where it is written. A row is
the table's partition fields, then `bytes`, or `queries`, `reads`, `writes` and `per_second`. The fields are null for a partition that holds no row.

It is parsed by `ParsedShow::new`, bound by `ShqlShow::parse` and asked by `show_shql`, whose answer [`ShqlShow::row`](code:shoal-proto/src/shared/queries/show.rs::ShqlShow::row)
draws. It takes no `WHERE`: `SCAN` counts what a filter keeps.

## What it does not support

- ~~**Only `SELECT *`.** No projection — the literal `*` is required.~~ A projection is now a
  **named type**: `SELECT *` asks for whole rows and `SELECT MovieSummary` asks for one of the
  projections that table declared ([F2](../features/projections.md)). There is still no column
  list — `SELECT title, year` does not parse, because the rows come back as an archive of a
  concrete type and an arbitrary set of columns has no type to be.
- **`=`, `IN`, and the range operators `<`, `<=`, `>`, `>=`.** No `!=`, `LIKE`, or `BETWEEN`.
  `BETWEEN` is sugar over `>= AND <=` and its inner `AND` collides with the one that joins
  clauses, so it was deliberately left out ([TODOs](../appendix/todos.md)).
- **A range binds on a sort key only,** and a range over a *prefix* of a composite sort key is
  not expressible at all. See [Range operators](#range-operators).
- **No parentheses,** other than the ones wrapping an `IN` list. There is no grouping and so no
  precedence to reason about: a connective's meaning is decided entirely by whether its two
  sides name the same field.
- **`OR` only joins conditions on the same field,** cannot join a range at all, and **`AND`
  cannot constrain one field twice** unless the two conditions bound opposite ends of one range.
  See [`AND`, `OR`, and `IN`](#and-or-and-in) above.
- ~~**Composite partition keys are not reachable.** A table with several `#[shoal(partition)]`
  fields has a tuple `PartitionKey`, and no SHQL literal can produce one.~~ Each field is named by a clause of its
  own since [Resolved #41](../appendix/resolved/shql-composite-partition-key.md), [below](#composite-partition-keys).
  There is still no tuple literal, so a list of whole keys that is not every pairing of its fields' values takes a query a key.
- **No `ORDER BY`~~, `GROUP BY`~~ or `JOIN`~~, or aggregates~~.** Since [F156](../features/shard-aggregates.md) a
  `SCAN` names aggregates: `SCAN COUNT(*), SUM(f), MIN(f), MAX(f), AVG(f) FROM <table> [WHERE <filter fields>]`,
  each page counting and folding its rows where they are, every field one marked `#[shoal(aggregate)]`, with no
  `LIMIT`. ~~There is still no grouping, no `COUNT(field)` and no `DISTINCT`.~~ Since [F191](../features/grouped-aggregates.md)
  they take `GROUP BY <field>[, <field>]..` after the `WHERE`, and `COUNT(a, b)`, `COUNT(DISTINCT f)` and `APPROX_COUNT_DISTINCT(f)`
  beside the rest, of any field whose type fits and with no attribute. ~~`GROUP BY` takes one field~~ `GROUP BY` takes up to six
  fields, each named once, since [F194](../features/group-by-several-fields.md), and `COUNT(a, b)` counts
  each field by itself, with the rows that have no value for it beside it. There is no `HAVING`~~, and no `SELECT` aggregates~~.
  Since [F195](../features/partition-totals.md) a `SELECT` takes `COUNT(*)`, `SUM`, `MIN`, `MAX` and `AVG` too, over the rows its `WHERE`
  selects, and answers one total: `SELECT COUNT(*) FROM Credit WHERE person = 'x'`. It is bound by `QuerySupport::parse_total` and asked by
  `total_shql` or `total_text`, never `parse`. It refuses `LIMIT`, `GROUP BY` and any other count by name.
- **`IS NULL` and `IS NOT NULL` are a `SCAN`'s alone.** Since [F196](../features/null-tests.md) its `WHERE` tests any optional field for a value, filter field
  or not, for rows, aggregates and groups: `SCAN COUNT(*) FROM Visit WHERE country IS NOT NULL AND took IS NOT NULL`. A field that always has a value
  is refused by name, and so is a test in a `SELECT`. A cluster answers one from wire 38.
- ~~**No `INSERT`, `UPDATE`, or `DELETE`.** Writes must be built as typed queries.~~ Each is a statement since
  [F188](../features/shql-writes.md), [above](#writes). A write names one row, and may end with a
  condition ([F189](../features/shql-conditions.md)).
- ~~**No escape syntax in string literals.** A value containing a single quote cannot be
  expressed at all.~~ A quote inside a literal is written twice, as SQL writes it: `'it''s'` is
  `it's` ([Resolved #27](../appendix/resolved/shql-quote-escape.md)). There is still no backslash
  escape, so a backslash is an ordinary character.
- ~~**No exponent form for floats, and**~~ **Digits are required on both sides of a float's point.** A float may have an
  exponent since 2026-12-25, with a point or without one: `1e9`, `2.5e-3`. `.5` and `5.` are refused on the number itself,
  saying the form a float takes and offering `0.5` and `5.0`
  ([Resolved #29](../appendix/resolved/shql-float-exponent.md)). `1e9` is a float however whole it is, so an integer field
  refuses it by its type.
- **The `WHERE` clause is mandatory.** `ParsedSelect::new` checks for the keyword before
  parsing and reports its absence directly:

  ```rust
  if !starts_with_keyword(parsable.trim_start(), "WHERE") {
      return Err(ShqlParseError::at_position(
          "A WHERE clause is required, and it must constrain a partition key",
          query.len() - parsable.len(),
          query,
      ));
  }
  ```

  `ParsedSelect::new`, `parser.rs`

  `SELECT * FROM Movie;` does not parse. Since the only access path is by partition key, a
  full scan is not expressible ~~anyway~~ as a `SELECT`. ~~A scan is planned as a statement of its
  own~~ Since [F146](../features/shql-scan.md) a scan is a statement of its own,
  `SCAN [<projection> FROM] <table> [WHERE <filter fields>] [LIMIT n]`, its projection since [F197](../features/shql-scan-projection.md), parsed by `ParsedScan::new` and bound by
  `QuerySupport::parse_scan`, which leaves `SELECT`'s mandatory key as it is: `SCAN` refuses a key,
  and `parse` refuses a `SCAN`. A `SCAN` of aggregates is known by the parenthesis after its first name
  (`ParsedAggregate`), bound to the table's fields by the generated binder (`ShqlAggregate::bind`) and asked
  by `aggregate_shql` or `aggregate_text`, never `scan_shql` ([F156](../features/shard-aggregates.md)). One with a
  `GROUP BY`, or a count of anything but rows, is asked by `groups_shql` or `groups_text`, and each refuses the other's
  by name ([F191](../features/grouped-aggregates.md)).
  Since [F160](../features/shql-list.md) a bucket is listed by a statement of its own too,
  `LIST <bucket> [LIMIT n]`, parsed by `ParsedList::new` and bound to a bucket the schema declares by
  `ShqlList::parse`, each object a row of `path`, `size`, `etag`, `modified_ms` and `content_type`, asked by
  `list_shql` or `list_text`.
  Since [F169](../features/shql-ordered-scan.md) a table that declares an order is read in that order by an
  ordered `SCAN`, its placement value named by `UNDER`:

  ```
  ordered := "SCAN" ws1 identifier ws1 "UNDER" ws1 pairs [ws1 "FROM" ws1 pairs] [ws1 "TO" ws1 pairs]
             [ws1 "ROWS"] [ws limit] [ws ";"]
  pairs   := identifier ws "=" ws value { ws "," ws identifier ws "=" ws value }
  ```

  ```sql
  SCAN Reading UNDER sensor = 7 FROM day = 100 TO day = 200 LIMIT 50
  SCAN Doc UNDER tenant = 'acme' FROM name = 'a', revision = 3 ROWS
  ```

  `UNDER` names every placement field once and `FROM` (inclusive) and `TO` (exclusive) every order field where
  either is written, each with `=`; a field of another role, one left out, or a value its field cannot hold is
  refused by name, and so is a table that declares no order (`ShoalUnsortedTable::shql_ordered`). Parsed into
  `ParsedScan::ordered`, bound by `QuerySupport::parse_ordered`, and asked by `ordered_shql` or `ordered_text`, it
  answers each entry's placement, order and covered fields, or with `ROWS` each row's. It takes no `WHERE` and no
  aggregate.

## The two-stage pipeline

```
  "SELECT * FROM Movie WHERE id = 5 AND title = 'x' LIMIT 10"
                  │
                  │ ParsedSelect::new       — syntax only
                  ▼
  ParsedSelect { table_name: "Movie", projection: None, conditions: [...], limit: Some(10) }
                  │
                  │ generated parse arms    — per table, from structs/client.rs
                  ▼
        ┌─────────┴──────────┐
        │ validate + type check each condition against the schema
        │ bind the projection this query named, if it named one
        │ pull out the partition keys, then the row selection
        │ Movie::shql_build_filters   — filter conditions → MovieFilter
        ▼
  MovieGet { partition_keys, sort_select, filters, limit } ──▶  DbQueryKinds::Movie(...)
```

### Stage 1: parse

`ParsedSelect::new` (`parser.rs`) is table-agnostic. It produces field names and
[`Literal`](code:shoal-proto/src/shared/queries/parser/literal.rs::Literal)s, tracking each value's byte offsets for error reporting:

```rust
pub struct WhereValue {
    pub value: Literal,
    pub start: usize,
    pub end: usize,
}

pub struct WhereClause {
    pub field: String,
    pub field_start: usize,
    pub field_end: usize,
    pub constraint: WhereConstraint,
}

pub enum WhereConstraint {
    /// `=`, `IN`, or an `OR` of the same field
    Values(Vec<WhereValue>),
    /// `<`, `<=`, `>`, or `>=`
    Range(WhereRange),
}

pub struct WhereRange {
    pub lower: Option<WhereBound>,
    pub upper: Option<WhereBound>,
}

pub struct WhereBound {
    pub value: WhereValue,
    pub inclusive: bool,
}

pub struct ParsedProjection {
    pub name: String,
    pub start: usize,
    pub end: usize,
}
```

A star produces `projection: None` and a name produces `Some(ParsedProjection)`. The offsets are
carried for the same reason a `WhereValue`'s are: whether a name is a projection its table declared
is a stage 2 question, and the error it raises has to point at the name it was given.

A `Values` clause holds every value its field may take, so `IN` and `OR` produce one shape and a
plain `=` is just the case where there is one of them. Folding happens during parsing:
comparisons joined by `OR` are merged into the clause for the field they name, and two *range*
comparisons on one field are merged into a clause bounded at both ends. Everything else naming a
field twice is refused. Downstream code can therefore assume **one clause per field**, which is
what makes the binding stage a lookup rather than a search.

The two arms are different questions answered by different access paths, which is why the
constraint is an enum rather than an operator tag beside the values: every consumer has to say
which of them it can take, so a range reaching a partition key or a filter is a place that
refuses rather than a case that falls through. `WhereClause::values()` walks the literals of
either arm, since type checking and error rendering care about the literals and not about what
they mean.

~~`serde_json::Value` is the intermediate type because validation is done by round-tripping
through serde, below.~~ `Literal` is SHQL's own type since [F183](../features/shql-wide-integers.md), since a JSON number stops at 64 bits. It is still read
through serde, below.

The parser is scannerless — there is no separate lexer, and whitespace is handled explicitly per
rule. `ParsedSelect::new` threads `&mut &str` by hand rather than composing one top-level
combinator, so it can compute byte offsets as `original.len() - input.len()`.

### Stage 2: bind to a table

The `QuerySupport::parse` impl is generated per database
(`shoal-derive/src/structs/client.rs`), matching `table_name` against each table's struct name
and then doing three things.

**Type check.** Each condition's field must exist and its value must deserialize into the
field's declared type:

```rust
let validator = <#inner_type as TableSchemaSupport>::get_field_validator(&condition.field)
    .ok_or_else(|| ShqlParseError::new(
        format!("No validator for field '{}'", condition.field),
        condition.field_start, condition.field_end, query,
    ))?;
for found in &condition.values {
    validator(&found.value).map_err(|err| {
        ShqlParseError::new(
            format!("Type mismatch for field '{}': {}", condition.field, err),
            found.start, found.end, query,
        )
    })?;
}
```

The check runs per value, so one bad literal in an `IN` list is underlined on its own rather
than taking the whole list with it.

Validators are generated closures over `Literal::read::<T>`:

```rust
pub fn make_validator<T: serde::de::DeserializeOwned + 'static>() -> TypeValidator {
    |value: &Literal| {
        value
            .read::<T>()
            .map(|_| any::type_name::<T>().to_string())
            .map_err(|e| format!("Cannot deserialize to {}: {}", any::type_name::<T>(), e))
    }
}
```

`make_validator`, `parser.rs`

**This is why SHQL requires `serde`.** A table field whose type is not `DeserializeOwned`
cannot be type-checked, and the generated `TableSchemaSupport` impl will not compile. rkyv
alone is not enough for a table you intend to query with SHQL.

Note the validator deserializes and throws the result away — it proves the value *could* be
that type, then the real conversion happens separately in the generated parse arm.

**Pull out the keys.** Conditions are bucketed by the `FieldRole` the schema assigns each field
(`shoal-derive/src/traits/table_schema.rs`). The two table kinds differ:

Both kinds now work the same way: there is at most one partition condition, and every value it
names becomes a partition to read, in written order. A query with none errors with
`Missing partition key in WHERE clause`, and one that bounds its partition key rather than naming
it is refused, since a partition is located by hashing its exact key.

Sorted tables additionally read the sort condition into a `SortSelect`, which is the whole of how
a query narrows the rows it wants out of every partition it reads:

| Sort condition | `SortSelect` |
| --- | --- |
| none written | `All` — every row of each partition |
| `= 'x'`, `IN ('x', 'y')` | `Keys([..])` — those rows and no others |
| `> 'x'`, `>= 'a' AND < 'm'` | `Range(..)` — the rows between the bounds |

`All` is the only arm that means every row. It is not the same as `Keys([])`, which is a set with
nothing in it and selects nothing — a distinction that did not exist when a get carried a bare
`sort_keys: Vec<Sort>` and an empty one meant "unnarrowed". See
[F1](../features/sort-key-ranges.md#invariants-to-uphold).

Unsorted gets used to carry a single scalar partition key, so `WHERE id = 1 AND id = 2` bound
`id = 1` and dropped the second value without a word. `UnsortedGet` now carries a `Vec<u64>`
like `SortedGet` does, and both split across shards the same way.

A field marked neither partition, sort, nor filter has no `FieldRole`, so no condition may name it.
It is refused by what it was declared to do: `'data' is an update field of Movie, which this WHERE
cannot name`. Only a name that is no field of the table is `Unknown field`. Both list the fields the
statement may name and no others: keys and filters for a `SELECT`, filters alone for a `SCAN`'s values. A `SCAN`'s null test names any optional
field, and `NullTests::bind` takes it out before a role is looked at ([F196](../features/null-tests.md)).
~~It was called unknown while the list held every field, itself among them~~
([Resolved #28](../appendix/resolved/unknown-field-names-a-valid-one.md)).

**Build the filters.** Conditions naming a filterable field are converted into the table's
generated `*Filter` struct by `shql_build_filters`, an inherent function emitted alongside the
filter struct itself (`shoal-derive/src/structs/filter.rs`):

```rust
get_query.filters = <#inner_type>::shql_build_filters(&parsed.conditions, query)?;
```

`shoal-derive/src/structs/client.rs`, in both the unsorted and the sorted parse arm

It returns `None` when no condition named a filterable field, so a key-only query leaves
`filters` unset. It lives on the row type rather than on `TableSchemaSupport` because the
filter struct's type comes from `ShoalTableSupport::Filters`, which that trait cannot name.

## Error reporting

```rust
ShqlParseError::new(message, value_start, value_end, query)
```

Positions are carried from parse through binding so errors can point at the offending literal
rather than at the whole query — the reason `WhereClause` tracks offsets at all. Rendering lives
in `shoal-core/src/client/errors.rs`, and it slices the span with `get` rather than indexing, so
a span that lands mid-character falls back to showing the whole input instead of panicking.

`Display` is for a terminal that has only one line to give. A caller that can do better should
read `message`, `start` and `end` off the struct instead — they are public, and `Display` folds
them together across two lines, which is the wrong shape for a UI that wants to mark the query
in place. That is what shoalctl does with them
([item 48](../appendix/resolved/query-error-display.md)).

## What actually happens to `LIMIT`

It parses. It type-checks. It is stored on `ParsedSelect.limit`, copied into the generated
`*Get` struct, serialized, sent over the wire, and delivered to the table — which honours it.

The limit is counted against the rows a get has accumulated, so it spans every partition the get
names and survives a get that has to park on a disk read and resume
([Query Execution](../tables/query-execution.md#what-a-get-actually-filters-on)).

Across shards it is still global: each shard applies the limit to its own share, and the shard
that split the query merges the shares, puts their rows back into the order the query named its
partitions in, and trims their union before replying. This was not always
true — see [`limit` was ignored by persistent sorted tables](../appendix/resolved/sorted-limit.md).

Because the order is now defined, so is *which* rows a limit keeps: the first ones, in the order
below. A get whose first partition has to be read from disk waits for it rather than answering
out of a partition that was quicker — see
[Row order](../appendix/resolved/partition-order.md).

## Row order

The rows a get answers with are a function of the query alone:

1. Partitions come back in the order the query named them, which for `IN` is the order the
   values were written.
2. Within a partition, a sorted table's rows come back in sort-key order. An unsorted partition
   holds one row.

```sql
SELECT * FROM MovieByKeyword WHERE keyword IN ('giant worm', 'alien') LIMIT 3
```

reads the `giant worm` partition first and answers with its first three titles; reversing the
list answers out of `alien` instead. Running either query again returns the same rows in the
same order, which is what makes paging over several partitions possible without pulling the
whole result back and sorting it client side.

This is not a global `ORDER BY`. Titles are not interleaved across the two keywords — every
`giant worm` row comes before every `alien` one. Sorting the union by sort key would mean every
named partition had to be read even under a small limit, which is a trade this has not made.

`LIMIT 0` is honoured literally: nothing is scanned, nothing is read, and the response is an empty
get. Note that an empty get is not distinguishable from a get that found nothing, so a `LIMIT 0`
surfaces through `send_one` as a failed query.

For unsorted tables the point is nearly moot: a partition holds one row, so `LIMIT 0` is the only
limit an unsorted get can reach.

Sort-key conditions are collected onto `SortedGet::sort_select`, which either names the rows to
return or bounds them. `WHERE keyword = 'alien' AND title = 'Aliens'` answers with that row alone,
`title IN ('Alien', 'Aliens')` with those two, and `title > 'Gravity'` with everything after that
title. Rows come back in sort-key order whichever of the three it is — however the `IN` list was
written, and however the bounds were ordered — and a query that names no sort key still returns the
whole partition. Selecting rows used to be parsed and thrown away
([item 8](../appendix/resolved/sort-keys.md)); bounding them was added by
[F1](../features/sort-key-ranges.md).

Because the order within a partition is defined, an exclusive lower bound is a cursor: the sort key
of the last row of a page names where the next page starts. Across partitions that pages each of
them in turn rather than globally, since rows are grouped by partition rather than interleaved.

~~A table with several `#[shoal(sort)]` fields cannot be narrowed this way at all — neither named
nor bounded — for the same reason a composite partition key could not be named: no SHQL literal is a
tuple (item 42).~~ A table with several `#[shoal(sort)]` fields is named by a point or a set of
points on **every** one of them, in any order, and its key is built in the order the fields are
declared ([Resolved #42](../appendix/resolved/sort-keys-of-any-type.md)): `WHERE movie = 1 AND
year = 1999 AND critic = 'ebert'` answers with that row, and `year IN (1999, 2001) AND critic IN
('a', 'b')` with every pairing of them that a row has. The table's derive does it
(`Row::shql_build_sort_select`), since only it knows the key's fields and their types. Three
things are refused by name before anything is sent:

- **A key named in part.** `year = 1999` alone is a range over every critic, a *prefix*, which
  SHQL cannot write yet. Name every field, or none to read the whole partition.
- **A range on any field of it**, for the same reason.
- **More pairings than `SORT_KEY_PRODUCT_LIMIT` (10,000).** The sets multiply, so the count is
  checked before a key is built, and the error says how many values each field named.

The typed API can range over a tuple `Sort`, since a tuple is `Ord`; what neither can do is bound
a *prefix* of one.

A sort key need not be a string ([Resolved #207](../appendix/resolved/sort-keys-of-any-type.md)):
an integer is named by an integer literal (`at > 2 AND at <= 100`, a negative one too), a `Uuid`
by its string, an `Option` key's absence by `null`, a newtype by its inner value, and a time of
`shoal::time` by the string chrono prints, an RFC 3339 instant with any offset read as UTC
([F131](../features/time-types.md)). Every literal is read through the field's serde type, which
is what checks it.

Filter conditions, by contrast, now do reach the server — they are applied through
`ShoalTableSupport::is_filtered_archived_by` like filters on any typed query, a field naming many
values looked up rather than searched
([O207](../appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)).

## The fix a refusal carries

Since 2026-12-25 a refusal that implies exactly one rewrite of the query carries it as data beside its message: `ShqlParseError.fix` is a
[`ShqlFix`](code:shoal-proto/src/client/errors.rs::ShqlFix), the span to replace and what to put there, and `ShqlFix::apply` gives the query as it would be, or nothing where
the span is not of that text. The message is unchanged.

| Refusal | The fix |
| --- | --- |
| `Missing partition key in WHERE clause`, or no `WHERE` at all | `SELECT * FROM T` becomes `SCAN T`, `SELECT P FROM T` becomes `SCAN P FROM T`, and the rest stays as typed |
| `'P' is a projection of T, not a table`, of a `SCAN P` | `SCAN P FROM T` |
| `'x' is constrained twice by AND` | `x IN (..)` where the field was first named, each value once |
| An unknown table, bucket, projection or field | The nearest name that place may hold |
| A float with no digits on one side of its point | The float with a `0` there: `0.5` for `.5`, `5.0` for `5.` |

A `SCAN` is offered only if the schema's own binder takes the rewritten text, so no rule of what a scan may name is written twice. ~~It is offered only for `SELECT *`, since a
`SCAN` returns whole rows.~~ One of a projection is offered the `SCAN` of that projection since [F197](../features/shql-scan-projection.md). A name is offered only where one candidate is strictly nearest and at most a third of its length away. shoalctl draws the fix and
[`Tab` applies it](../operations/shoalctl.md#the-fix-an-error-offers).

## Design notes

**Two stages so the parser stays table-agnostic.** Syntax is parsed once, without generics;
binding and type checking are generated per table. The parser knows nothing about schemas and
the schema code knows nothing about syntax.

**~~`serde_json::Value`~~ `Literal` as the bridge** (since [F183](../features/shql-wide-integers.md)). Literals need a dynamic representation between the two
stages, and going through serde means type validation is free for any `DeserializeOwned`
type — no per-type parsing code. The cost is a `serde` dependency on every queryable table ~~and
a `Value` clone per validation~~. A literal is read
where it is, and in the words serde_json would refuse it by.

**Positions tracked from the start.** Carrying byte offsets through both stages means a type
error can underline the literal, which is the difference between a usable REPL and a
frustrating one. It took a while for anything to collect on that: shoalctl threw the span away
until [item 48](../appendix/resolved/query-error-display.md), and now draws it red and
underlined under the character it names, [as it is typed](../operations/shoalctl.md#a-mistake-marked-as-it-is-typed) since 2026-12-24.
~~Not every error pays out yet — three of them, an unknown table, a missing partition key and an unknown keyword, still
report a span covering the whole query, which cannot be underlined.~~ Since 2026-12-25 an unknown table is blamed on its name, a
missing partition key on the `WHERE` clause that has to name it, and a `SELECT` that does not parse on the word it stopped at
([Resolved #49](../appendix/resolved/coarse-parse-error-spans.md)).

**Nothing is consumed silently.** `ParsedSelect::new` rejects leftover input rather than
stopping where it happens to run out of grammar, and the connective loop matches through `opt` so
a failed match restores the input. Without the second part the first is useless: winnow's tuple
parser does not backtrack on failure, so a dangling `AND` was being consumed by the failed match
and then never noticed.

**A spelling that cannot lie.** Where a query could be written in a way that reads as one thing
and behaves as another, the parser rejects it and says what to write instead. That is why
`keyword = 'a' AND keyword = 'b'` is an error rather than a synonym for `IN`: it would have kept
working, and kept meaning the opposite of what it says.

## Completion

A third, optional stage answers a different question: given a query and a cursor, what could be
typed next? `shoal-proto/src/shared/queries/parser/complete.rs` holds it.

`analyze(query, cursor)` walks the text behind the cursor with a forgiving scanner — the real
parser is no help here since it fails outright on the half-written text a query box is full of —
and reports an `Expecting` describing where in the grammar the cursor sits, the word being typed,
and the table named after `FROM` if one has been. It knows nothing about any schema and is always
compiled in.

`suggest::<Client>(query, cursor)` turns that into a ranked `Vec<Suggestion>` by asking the
client's `QuerySupport` impl for the tables and fields it knows about, fuzzy matching them
against the word under the cursor with [`nucleo-matcher`][nucleo] — the same matcher helix uses.
It is behind the `shql-complete` feature so a server build doesn't pay for it.

Value suggestions and the type names shown beside each field come free from the validators stage
2 already builds: `make_validator` hands back the field's type name whenever a value
deserializes, so feeding a validator one literal of each shape reveals both what the field
accepts and what type it is. No extra code is generated for it.

The projection slot offers the star and every projection in the database. The table is not known
yet at that point in the query — it comes after `FROM` — so all of them are offered and binding is
what rejects one belonging to another table. `QuerySupport::projection_names` is what the menu
reads, and it pairs each projection with the table it projects so the menu can say so. After `SCAN` they follow the tables, and once one is
named only the table that has it is offered, as the binder says ([F197](../features/shql-scan-projection.md)).

The operator slot is the one place the menu consults a field's role: `=` and `IN` are offered for
every field, and `<`, `<=`, `>`, `>=` only for a sort key. Binding refuses a range anywhere else,
so offering one there would walk a user straight into an error the menu could see coming. In a `SCAN`, `IS` is offered for an optional field alone, and `=`
and `IN` for a filter field alone ([F196](../features/null-tests.md)).

A `SHOW` is completed by `parser/complete/show.rs`, and has no schema hint, as it names no field.

Where a query starts the menu offers `AT` beside `SELECT`, and after `AT` the three levels; past a level, the query is
analysed as though it began there (`Expecting::Level`, [F173](../features/latency-levels-on-the-wire.md)).
A `SCAN`, its aggregates, an ordered scan and a `LIST` are completed too, since 2026-12-25. `parser/complete/scan.rs` walks them: each position is an
[`ExpectingScan`](code:shoal-proto/src/shared/queries/parser/complete/scan.rs::ExpectingScan), and a `WHERE`'s operators and values are the read's own arms.
An aggregate is written before its table, so its table is looked for past the cursor. What the schema's roles do not say (which fields can be a key, which
tables an aggregate fits) is asked of `QuerySupport::parse_scan` with a short statement, so **a clause added to the grammar needs a position there** and
nothing in the derive. `shoalctl/tests/completion_statements.rs` types whole statements a token at a time and holds each next token to be among those offered.

`Completions::whole` says the query runs as it stands. The suggestions are all still there, and it is for the caller to keep a menu shut over them.

`shoalctl` renders the result; see [its docs](../operations/shoalctl.md#autocompletion).

`schema_hint::<Client>(query)`, behind the same feature since 2026-12-24, answers for the statement whole rather than for the cursor: the table it
names, the fields it may name, and what it would be refused for leaving out. It reads the same coarse tokens, since a statement being typed almost never
parses, so **a clause added to the grammar has to be added to `parser/hint.rs` too**. `shoalctl/tests/schema_hint.rs` holds what it says is needed to
what the binder refuses. `shoalctl` draws it [under the query](../operations/shoalctl.md#what-a-query-may-say).

`paint::<Client>(query, cursor)`, behind the same feature since 2026-12-25, says what each part of the statement is: a keyword, a value, punctuation, a name, a
field with the roles that statement names it by, or a word where a field is expected that the table has none of
([`Paint`](code:shoal-proto/src/shared/queries/parser/paint.rs::Paint)). It walks the statement by completion's own steps
([`Walk`](code:shoal-proto/src/shared/queries/parser/complete.rs::Walk)), so **a clause that has its positions there is told apart here too**, and only its words
need adding, to `KEYWORDS` in `parser/paint.rs`. `shoalctl` colours [the query box](../operations/shoalctl.md#the-query-in-colour) by it.

## Testing

Stage 1 is covered by `shoal-core/src/shared/queries/parser/tests.rs` — the grammar, each
literal form, keyword case-insensitivity, byte-offset tracking, `IN` lists and their error
cases, `OR` folding, each range operator and the folding and refusals around it, and every other
error path including the overflow and trailing-input cases. The module docs on `parser.rs` carry
doctests, so the documented grammar is compiler-verified.

The row order a query promises is covered end to end against a running server in
`shoal/tests/persistent_sorted_table.rs` and `shoal/tests/persistent_unsorted_table.rs`, since
it only holds once the shard collecting a split query's shares puts them back in order. The
stability tests run the same query many times over, because the order they replaced depended on
which shard happened to answer first and so could pass a single run by luck.

Stage 2 is covered by `shoal/tests/shql.rs`, which defines a real sorted and unsorted table via
the derive macros and asserts on the bound query. It needs no server, so it runs in
milliseconds. The same file covers `suggest` against that schema.

Completion's grammar-position scanner has its own tests in
`shoal-core/src/shared/queries/parser/complete/tests.rs`, and the menu that renders it is covered
by `shoalctl/tests/completion.rs`.

## Limitations

- Equality, `IN`, and the range operators only; reads only. A query selects whole rows with `*`
  or one named projection, never a column list ([F2](../features/projections.md#limitations)).
- A `WHERE` clause is mandatory and must constrain a partition key.
- `OR` only joins conditions on the same field and cannot join a range, and no field may be
  constrained twice by `AND` unless the two bound opposite ends of one range. There is no
  intersection across partitions and no full boolean `OR`
  ([TODOs](../appendix/todos.md#intersection-across-partitions-a-real-and-on-one-field)).
- A range binds on a sort key alone, applies to the whole `Sort` value rather than a prefix of a
  composite one, and does not reduce the I/O of a cold partition
  ([F1](../features/sort-key-ranges.md#limitations)).
- A projection has to be a type the table declared. A name no table declared, or one belonging to
  another table, is a binding error rather than a query
  ([F2](../features/projections.md#what-it-does)).
- ~~Composite partition keys cannot be expressed, since no literal can produce a tuple.~~ A composite
  partition key is named by points on every field, at most 10,000 keys a query
  ([Resolved #41](../appendix/resolved/shql-composite-partition-key.md)).
- ~~String literals have no escape syntax, so they cannot contain a single quote.~~ A quote is
  written twice inside a literal, so a row whose partition key holds an apostrophe is reachable
  ([Resolved #27](../appendix/resolved/shql-quote-escape.md)).
- Floats need digits on both sides of the point ~~and have no exponent form, and `1e9` fails with
  a misleading trailing-input error~~. An exponent is read since
  [Resolved #29](../appendix/resolved/shql-float-exponent.md), and never printed.
- There is no `ORDER BY`. Rows come back in the order the query named its partitions, and in
  sort-key order within each of them, which is what `LIMIT` takes the first of. Sorting across
  partitions is up to the caller.
- A sort-key condition can bound rows as well as name them, but only on the whole `Sort` value
  and only with `<`, `<=`, `>`, `>=` — there is no `BETWEEN` and no bound over a *prefix* of a
  composite sort key ([F1](../features/sort-key-ranges.md#limitations)).
- ~~Composite sort keys cannot be expressed, for the same reason composite partition keys cannot
  (#42).~~ A composite sort key is named by points on every field
  ([Resolved #42](../appendix/resolved/sort-keys-of-any-type.md)), but not in part and not by a
  range. ~~Composite *partition* keys still cannot be named.~~ So is a composite partition key
  ([Resolved #41](../appendix/resolved/shql-composite-partition-key.md)).
- ~~"Unknown field" can name a field that appears in the list of valid fields~~
  ([Resolved #28](../appendix/resolved/unknown-field-names-a-valid-one.md)).
- Requires `serde::DeserializeOwned` on every field type.

[winnow]: https://docs.rs/winnow/
[nucleo]: https://docs.rs/nucleo-matcher/
