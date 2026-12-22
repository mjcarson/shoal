# 28. SHQL "Unknown field" named the field it listed as valid

## Symptom

A field marked neither `partition`, `sort` nor `filter`, such as one only an update may set, cannot be named in a
`WHERE`. A `SELECT` that named one was refused, rightly, by a message that contradicted itself:

```text
Unknown field 'data'. Valid fields are: ["id", "title", "watched", "data"]
```

A `SCAN` said the field was no filter field, and then to `SELECT` by it, which is refused as well.

## Cause

`field_names()` is generated from every field, and `get_field_role`'s arms only from those a where clause may name
(`shoal-derive/src/traits/table_schema.rs`). The binder took a field with no `FieldRole` as unknown and listed
`field_names()` beside it. Nothing at run time knew that a field was an update's or an aggregate's, so no message could
have said so.

## Evidence

**Reproduced** on the tree before the fix (604ff44c), by the two tests in `shql.rs` below, written first:

```text
---- an_update_field_in_a_where_is_refused_by_its_role stdout ----
unexpected message: Unknown field 'data'. Valid fields are: ["id", "title", "watched", "data"]

---- an_update_field_in_a_scan_is_refused_by_its_role stdout ----
unexpected message: SHQL parse error at positions 17-21: 'data' is not a filter field of Movie: a SCAN reads its table
whole and names filter fields only. To read by a key, SELECT
```

## The fix

- **A table describes its columns.** The derive emits `TableSchemaSupport::columns()`, and `#[shoal::db]` emits
  `QuerySupport::table_columns(table)`: each column's name, every role it was declared with, its type's name and
  whether it is optional ([The derive macros](../../api/derive-macros.md#tableschemasupport)).
- **One function writes the refusal**, `parser::refused_field`, for a `SELECT` and a `SCAN` alike. A field of the table
  is refused by its roles, and only a name that is no field is unknown:

```text
'data' is an update field of Movie, which this WHERE cannot name. Valid fields are: ["id", "title", "watched"]
Unknown field 'nope'. Valid fields are: ["id", "title", "watched"]
```

- **The fields listed are those the statement may name**: a key's and a filter's for a `SELECT`, and a filter's alone
  for a `SCAN`, whose refusal says `not a filter field, and this WHERE names no other`. A key named in a `SCAN` is still
  told to `SELECT`.

## Alternatives rejected

- **`Update` and `Aggregate` variants of `FieldRole`.** The binder and completion read a `FieldRole` as leave to name
  the field, so each would have had to refuse the new ones, and a field has one `FieldRole` where it may have several
  roles.
- **A `queryable_field_names()` beside `field_names()`**, as the item suggested. It mends the list and still cannot say
  what the field is for.

## Invariants to uphold

- **`FieldRole` is only what a where clause binds a field as.** What a column is for is `ColumnRole`'s.
- **A refusal lists only what its statement may name.**
- **Nothing in `columns()` reaches the schema fingerprint**, so describing a column better never parts two builds.

## Still open

Nothing of this item.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_update_field_in_a_where_is_refused_by_its_role` (`shoal/tests/shql.rs`) | An update field in a `SELECT` is called unknown, and listed as valid |
| `an_update_field_in_a_scan_is_refused_by_its_role` (`shoal/tests/shql.rs`) | An update field in a `SCAN` is told to `SELECT`, and an unknown one is listed keys a `SCAN` cannot name |
| `shql_scan_names_filters_and_refuses_a_key` (`shoal/tests/scans.rs`) | It fails if a `SCAN`'s refusal stops saying the field is no filter field, as this fix's first wording did |
| `a_where_refuses_an_update_field_by_its_role` (`shoal-client-check/tests/client_half.rs`) | An update field, an aggregate field and one with no role are each called unknown, in a build with no engine |

## Related

- [SHQL](../../api/shql.md#stage-2-bind-to-a-table), where a field is bound.
- [Query error display](query-error-display.md), which draws the refusal under the query.
