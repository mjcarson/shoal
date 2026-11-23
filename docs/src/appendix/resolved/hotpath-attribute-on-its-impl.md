# 452. The `hotpath` build had not compiled since F165: its attribute had moved onto a constant

## Symptom

`cargo rustc -p shoal-core --lib --features hotpath`, the runbook's check that the engine's futures keep their room
under the compiler's query depth ([Resolved #229](hotpath-build.md)), stopped compiling. So did every build that
enables `hotpath`: `shoal-workload --features hotpath`, the bench's profile builds, and `shoal-bench`'s `hotpath`
check. Nothing else noticed, since no default build turns the feature on.

```text
error: custom attribute panicked
   --> shoal-core/src/server/tables/storage/fs.rs:140:33
    |
140 | #[cfg_attr(feature = "hotpath", hotpath::measure_all)]
    |                                 ^^^^^^^^^^^^^^^^^^^^
    |
    = help: message: measure_all can only be applied to modules or impl blocks

error[E0425]: cannot find value `ORDER_REBUILD_TABLETS` in this scope
   --> shoal-core/src/server/tables/storage/fs.rs:356:37
```

## Cause

[F165](../../features/order-index-carried.md) (f28f1f32) added `ORDER_REBUILD_TABLETS`, the tablets an order
index makes again at once, in `fs.rs` **between `#[cfg_attr(feature = "hotpath", hotpath::measure_all)]` and the
`impl` block it measures**. An outer attribute applies to the next item, so with the feature on it was applied to the
constant. `measure_all` refuses anything but a module or an impl block, and the constant was then missing from the
build.

## Evidence

**Reproduced by the runbook's own check** (2026-11-23), run while item 448 was fixed: both errors above, at HEAD's
`fs.rs`, under `-Z crate-attr='recursion_limit="112"'` and without it. `git log -L` names f28f1f32 as the change that
put the constant there.

## The fix

The constant moved above the attribute. A comment on the attribute says why nothing goes between it and its `impl`
block.

**Measured after it**, together with item 448's change in the same tree
([Resolved #448](order-index-merges-a-level-at-once.md)), by compiling under lowered limits:

| Crate, `hotpath` | Deepest chain |
| --- | --- |
| `shoal-core` | at most 96 |
| `shoal-bench`, the bench schema | 105 to 112 |

Both are within the runbook's 112. The bench schema stood at 97 to 104 after Resolved #229, so M27's chains (F164 to
F169) have put about two futures on its deepest one since. Item 448's hold awaited a merge inside every commit, which
took it past 112, so that merge is boxed.

## Alternatives rejected

- **A test that builds the `hotpath` feature.** Resolved #229 rejected it for the compile time it adds to a test
  binary, and the runbook line is the mechanism this repository has. What this item shows is that the line has to be
  run when the engine changes, which it was not between F165 and M27's exit.
- **Moving the attribute inside the impl block**, as an inner `#![...]`, which no item could come between. A proc
  macro's inner attribute is unstable (`custom_inner_attributes`), so an outer attribute is the only form
  `measure_all` takes on this toolchain.

## Invariants to uphold

- **An outer attribute stays directly above its item.** A constant, a type or a function put between
  `#[cfg_attr(feature = "hotpath", hotpath::measure_all)]` and its `impl` takes the attribute, and only a build with
  the feature on fails.
- **The runbook's `hotpath` lines are run after any change to the engine's storage or its futures**, as
  [Resolved #229](hotpath-build.md#invariants-to-uphold) asks.

## Still open

Nothing of this item. Nothing runs the `hotpath` lines on its own; a workspace run builds no feature it does not
need.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `cargo rustc -p shoal-core --lib --features hotpath --profile=check -- -Z crate-attr='recursion_limit="112"'` (the runbook) | `measure_all` panics on the constant, and the constant is missing |
| `cargo rustc -p shoal-bench --lib --features hotpath --profile=check -- -Z crate-attr='recursion_limit="112"'` (the runbook) | The same, through the engine it builds |

## Related

- [Resolved #229](hotpath-build.md), the `hotpath` build's depth and the runbook lines that hold it.
- [Resolved #231](compactor-loop-profiled.md), the other time an attribute of `hotpath` went astray.
- [F165](../../features/order-index-carried.md), which added the constant.
- [Resolved #448](order-index-merges-a-level-at-once.md), whose run of the runbook found it.
