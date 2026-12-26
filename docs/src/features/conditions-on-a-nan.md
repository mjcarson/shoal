# F185. A conditional write held to a `NaN`

A write whose `IF` names a `NaN` lands while the field still holds one, and is refused once it does not.

```sql
UPDATE Gauge SET high = 9.5 WHERE id = 1 IF high = NaN
DELETE FROM Gauge WHERE id = 1 IF low = 0.5 AND readings = [1.5, NaN]
```

## Context

[F174](conditions-on-any-field.md) judges a condition by each field's own `==`, under which a `NaN` never equals itself. So a write held to one was refused
`RowMismatch` whatever its row held. Since [F184](shql-nonfinite-floats.md) shoalctl left such a field out of its `IF`, and a change another client had made to
it was written over or deleted unseen.

It was filed as shoalctl's `condition-holds-nan`, which left two things to decide: what a `NaN` inside an option, a list or a struct does, and whether
`NaN`s of different bits are the same. Both are answered below.

## What it does

- **`if_holds` takes a `NaN`**, and a row holds it if it has any `NaN` in its place. Every other value is judged as it was, resident or on disk.
- **A `NaN` counts wherever the field holds a float**: in an `Option`, a `Box`, a list, an array, a map's values or a tuple of up to four, at any depth.
- **The kind of condition is picked for the caller.** Values with no `NaN` make a [`Holds`](code:shoal-proto/src/shared/queries/condition.rs::WriteCondition), as before.
  Values with one make a `HoldsSame`.
- **A cluster takes one from wire 35** (`NAN_HELD_WIRE_VERSION`). Below it the node asked refuses the write before proposing it: `a write held to a NaN needs wire
  version 35 activated`. A standalone node always takes it. Every other condition keeps the wire it had.
- **SHQL's `IF` on a filter field held to a `NaN` binds to `if_holds`**, since a filter passes no row by a `NaN`. One of filter fields with none still binds to `if_matches`.
- **shoalctl holds an edit and a delete to a `NaN` it shows**, as to any other value.

A schema's own type that holds a float says when two of its values are the same by implementing
[`HeldField`](code:shoal-proto/src/shared/queries/held.rs::HeldField). Without that it is compared by its `==`:

```rust
impl shoal::shared::queries::HeldField for Position {
    fn is_same(&self, other: &Self) -> bool {
        self.lat.is_same(&other.lat) && self.lon.is_same(&other.lon)
    }
}
```

## Design choices

- **A kind of condition of its own, not a new meaning for `Holds`.** Conditions are in logs, and are judged again at replay and by a copy that catches up. Had
  `Holds` changed its answer, a write refused at apply would have landed at replay, and two builds would have judged one entry apart.
- **Every `NaN` is the same**, whatever its sign and bits, as in a [group's keys](grouped-aggregates.md). Neither SHQL nor shoalctl's grid shows which it is.
  `0.0` and `-0.0` are equal, as they were.
- **The compiler finds which types judge themselves**, by the probe the groups use. The derive sees only how a type is spelled, so an alias of `f64` would be missed.
- **Below the wire shoalctl's write is refused and kept, not sent held to less.** This is the choice made for wire 28, for the same reason.

## Alternatives rejected

- **Comparing the archived bytes.** A `HashMap` archives in the order it iterates, which differs between copies, so two replicas could judge one entry apart.
- **Asking whether the field `IS NAN`.** It says nothing of a list with a `NaN` in it, and every client would have to split its values in two.
- **Making `WHERE x = NaN` and `if_matches` match.** A filter is every read's, and what it answers would change with no wire to gate it.

## Limitations

- **Inside a schema's own type a `NaN` is still never held to**, unless the type implements `HeldField`. Such a write is refused `RowMismatch` as before.
- **In shoalctl that is stricter than F184 was** for a type that shows a `NaN` as a bare word, takes one from SHQL and does not implement it: the field is now named
  in the `IF`, so an edit or a delete of its row is always refused. Implementing it is the way out.
- **On a cluster below wire 35 shoalctl neither edits nor deletes a row whose `IF` would name a `NaN`**, where F184 left the field out.
- **A build before this cannot read the new kind**, so it refuses the bundle that holds one and not the write by name.

## Invariants to uphold

- **What a logged condition answers never changes.** `is_held` stays `==`. A new judgement is a new `WriteCondition`, boxed, appended, with its own arm in `wire`.
- **`is_same` of a type is in every cluster's log too**, so the impls in `held.rs`, and a schema's own, are held to the same rule.
- **`is_held_same` and `is_held_same_archived` judge every row alike.**
- **Two values that are equal are the same.** `names_nan` finds a `NaN` by a value that is the same as itself and not equal to itself.

## Performance

**Unmeasured, and no speed is claimed.** A write held to no `NaN` is judged by the code it was. Its client looks through the values it names for a `NaN` once.

## Tests

On the tree before this, both tests in `conditional_writes.rs` failed, `Some(RowMismatch)` where the write should have landed. The workspace was compiled and its
test run was not made, for lack of disk on the machine this was built on. What was run is on [Flaky tests](../appendix/flaky-tests.md).

The cluster test is of one node, since the three-node fixture's schema holds no float. That every node refuses below a wire, and every copy judges alike past it, is
`held_write_refused_below_wire_28`'s, whose gate this shares.

| Test | What breaks if it is reverted |
|---|---|
| `a_write_held_to_a_nan_follows_the_row` (`shoal/tests/conditional_writes.rs`) | A write held to a `NaN` is refused by a row that holds one, or lands on one that does not, in either kind of table, resident or on disk |
| `a_write_held_to_a_nan_is_replayed_as_it_was_answered` (same) | A restart replays another answer than was given, or a `Holds` that is in a log already is judged anew |
| `a_nan_is_the_same_as_any_other`, `a_nan_is_the_same_inside_what_holds_it`, `a_probe_asks_the_type_or_its_equality` (`shoal-proto` `held.rs`) | `NaN`s of other bits part, a container hides one, or a schema's own type stops compiling |
| `an_older_build_refuses_a_condition_on_a_nan` (`shoal-core` `partitions.rs`) | A build before this reads the new kind as another |
| `unsorted_compaction_folds_only_the_conditions_that_held` and its sorted twin (same) | A fold judges the new kind as `Holds` |
| `a_filterless_tables_conditions_archive_to_frozen_bytes` (same) | The new kind moves the bytes of an earlier one |
| `an_if_on_a_nan_binds_to_the_kind_that_holds_one` (`shoal-client-check/tests/nonfinite_floats.rs`) | An `IF` on a `NaN` binds to a filter, or one without needs a later wire than it did |
| `a_write_is_held_to_a_nan` (`shoalctl` `edits.rs`) | shoalctl leaves the field out of its `IF` |
| `a_row_whose_nan_was_changed_since_is_not_deleted` (`examples/tmdb_dataset/tests/shoalctl_nonfinite_floats.rs`) | A row whose `NaN` another client changed is deleted from the grid |
| `a_write_held_to_a_nan_is_refused_below_wire_35` (same) | A cluster proposes a condition some member cannot read |

## Related

- [F174](conditions-on-any-field.md), the condition this extends, and [F68](conditional-writes.md), the first
- [F184](shql-nonfinite-floats.md), the literal
- [Rolling compatibility](rolling-compatibility.md), the wire versions
