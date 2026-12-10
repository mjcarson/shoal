# 460. shoaladm's metadata test asked for a target directory named `target`

## Symptom

`cargo_metadata_is_read` (`shoaladm/src/project.rs`) checks that `Project::locate` reads shoaladm's own crate through
`cargo metadata`. It failed in every workspace run in `/optane/shoal-target` from 2026-11-26 on, and alone there:

```text
thread 'project::tests::cargo_metadata_is_read' (2633105) panicked at shoaladm/src/project.rs:724:9:
"/optane/shoal-target"
```

It passed in the repository's `target/`. Every workspace run's row in [flaky-tests.md](../flaky-tests.md) since
#457's lists it among its failures, as item 460's.

## Cause

**The test asserted a name the directory need not have.** It asked that the `target_directory` cargo reports end in a
directory named `target`:

```rust
assert!(project.target_directory.ends_with("target"), "{:?}", project.target_directory);
```

Cargo builds in the directory `CARGO_TARGET_DIR` names where it is set. The workspace runs set it to
`/optane/shoal-target`, and `cargo metadata` reported exactly that.

`locate` is right to take cargo's word. shoaladm builds a schema's programs under that directory
(`wrapper_dir_for`, `shoaladm/src/build.rs`), so it has to be the one cargo uses, whatever its name. The defect is
the test's alone.

## Evidence

**Established by reproducing it** on the unfixed tree, `618b9959`, in `/optane/shoal-target`:

```text
$ CARGO_TARGET_DIR=/optane/shoal-target CARGO_INCREMENTAL=0 reef test -p shoaladm --lib project::tests::cargo_metadata_is_read
test project::tests::cargo_metadata_is_read ... FAILED
thread 'project::tests::cargo_metadata_is_read' (2633105) panicked at shoaladm/src/project.rs:724:9:
"/optane/shoal-target"
```

Before that it had failed in every workspace run there from 2026-11-26 to 2026-12-10, and passed in the repository's
`target/`.

## The fix

**The test expects exactly the directory cargo was given.**

- `locate` canonicalizes the directory it is given and runs `cargo metadata` there (`current_dir`). So the test
  takes its expectation from the canonical path of `CARGO_MANIFEST_DIR`.
- **Where `CARGO_TARGET_DIR` is set**, it expects that directory.
  - Cargo takes a relative value from the directory it runs in, which is the crate's own here.
  - `Path::join` with an absolute value returns that value, so one arm covers both.
- **Where it is not set**, it expects `target` under the workspace root.
- It compares the two with `assert_eq!`.

No shoaladm or engine code changed. In the workspace run in `/optane/shoal-target` before the commit
([flaky-tests.md](../flaky-tests.md)'s I460 row), the test passed. It was the first run there to pass it since
2026-11-26, and none of the four failures in that run was item 460.

The test binary reads `CARGO_TARGET_DIR` when it runs, not when it is built. So
the cases beyond the first two were run on one binary with no rebuild, all at the fixed tree:

| `CARGO_TARGET_DIR` | Result |
| --- | --- |
| `/optane/shoal-target`, through `reef test` | passes |
| unset, in the repository's `target/`, through `reef test` | passes, with shoaladm's other six `project` tests |
| `relative/i460` (taken as `shoaladm/relative/i460`) | passes |
| `/nonexistent/i460` | passes |
| unset, with `CARGO_BUILD_TARGET_DIR=/nonexistent/target` | **fails**, as it should |

The last row is the check that the test still catches a wrong directory. Cargo reports `/nonexistent/target`, which
the old assertion would have passed because it ends in `target`. The test expects the workspace's `target`:

```text
thread 'project::tests::cargo_metadata_is_read' (2633664) panicked at shoaladm/src/project.rs:733:9:
assertion `left == right` failed
  left: "/nonexistent/target"
 right: "/home/mcarson/projects/claude/shoal/target"
```

## Alternatives rejected

- **The test binary's own path.** The test could ask that `std::env::current_exe()` sit under the directory cargo
  reports, which holds wherever the target directory came from. But any ancestor of the binary passes that check,
  `/` among them, so it judges less than an exact comparison does.
- **Reading cargo's whole precedence**: `CARGO_TARGET_DIR`, then `CARGO_BUILD_TARGET_DIR`, then `build.target-dir`
  in every config file up to the home directory's. That re-implements cargo inside a test, for settings neither this
  repository's `.cargo/config.toml` nor the user's sets.
- **Asking cargo for the directory in the test.** That runs the same `cargo metadata` `locate` runs, and judges
  nothing.

## Invariants to uphold

- **`locate` takes the target directory from cargo, never from a name.** A schema's programs are built under it,
  and a target directory may be named anything.
- **The test's expectation follows only `CARGO_TARGET_DIR`.** A target directory set some other way fails it, as
  the last row above shows.

## Still open

- **A target directory set any other way still fails the test**: by `CARGO_BUILD_TARGET_DIR`, or by
  `build.target-dir` in a config file. Neither is set on europa or in this repository. If one is ever set, the test
  needs that case too.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `cargo_metadata_is_read` (`shoaladm/src/project.rs`) | It fails under any `CARGO_TARGET_DIR` not named `target`, `/optane/shoal-target` among them. It also passes when cargo reports a wrong directory that happens to end in `target`. |

## Related

- [shoaladm](../../features/shoaladm.md), whose `locate` reads the project.
- [flaky-tests.md](../flaky-tests.md), whose workspace-run rows from #457's on list this test's failure.
