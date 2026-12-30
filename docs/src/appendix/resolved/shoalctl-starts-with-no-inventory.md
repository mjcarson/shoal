# 555. shoalctl did not start where nothing named an inventory

## Symptom

On a machine whose project and config name no [inventory](../../operations/shoaladm.md), a schema's UI exited at once, `--addr` given
or not:

```text
Error: cannot install provided ErrorHook, a hook has already been installed
```

A machine with a default inventory started, which is how it went unseen.

## Cause

`cli::run` looks for a deployed cluster before it connects. With none to find, `config::inventory` answers an eyre error, which is
turned into `None` and dropped. Building the first eyre error fixes eyre's default hook in place for the life of the process.
`shoalctl::run` then called `color_eyre::install()?`, which was refused, and the UI returned that as its own error.

## Evidence

**Reproduced** on `jove` (2026-12-24) with the TMDB loader's `tui --addr` in a terminal, against a standalone node, its home empty: the
message above. The row below fails with the same message with the fix taken out. The cause is read from the source.

With no `--addr` and no node on the default address, the same command says the connection was refused, since it fails before the hook.

## The fix

[`report_errors`](code:shoalctl/src/lib.rs::report_errors) installs the hook, and takes one already installed as no failure.
`cli::run` calls it first, before anything can build an error, so errors keep color-eyre's context. `shoalctl::run` still calls it,
for a program that opens the UI with a client of its own.

## Alternatives rejected

- **Not looking for an inventory when `--addr` names a node.** The default address would still have failed, and a session on `--addr`
  loses nothing by the look.
- **Only ignoring the failure.** The UI would start, and report every later error by eyre's default, with no context.

## Invariants to uphold

- **`cli::run` calls `report_errors` before anything else.** Whatever builds an error ahead of it costs every later one its context.

## Tests

| Test | Where | What fails if the fix is reverted |
| --- | --- | --- |
| `the_ui_opens_where_nothing_names_an_inventory` | `examples/tmdb_dataset/tests/shoalctl_scripts.rs` | The UI, opened in a pty on a node by its address, exits with the message above |
| `the_ui_opens_on_the_default_address` | `examples/tmdb_dataset/tests/shoalctl_scripts.rs` | The same with nothing named. It needs port 12000, and skips itself where that is taken |
| `a_hook_in_place_stops_nothing` | `shoalctl/src/lib.rs` | A hook that is already installed is an error again |

## Related

- [shoalctl](../../operations/shoalctl.md#running-it)
