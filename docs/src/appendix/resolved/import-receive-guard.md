# 564. The guard against raced receives failed on an import's tokio channel

## Symptom

`no_bare_kanal_receive_is_raced` failed on every run since shoalctl [imports rows](../../operations/shoalctl.md#importing-rows). Nothing was
lost by what it named. But a guard that is always red says nothing of a kanal receive raced after it.

## Cause

An import's file is read on a thread of its own, which sends its bundles over a `tokio::sync::mpsc` channel. `imports::run` waited for the next
one as an arm of its `select!`, by a bare `.recv()`.

A tokio receive that is dropped takes nothing from its channel, where [a kanal one can lose a value](kanal-receive-races.md) it was handed.
The guard reads source text and goes by the name `.recv()`, so it cannot tell the two apart. The import's change was tested by crate, without
`shoal-channel`'s, so it was not seen as it went in.

## Evidence

**Reproduced**, on `jove` (2026-12-25), on the tree before the fix:

```text
race a shoal_channel::KeptReceiver's `next` instead:
shoalctl/src/imports.rs:949: `select!` races a bare `.recv()`
shoalctl/src/imports.rs:971: a `.recv()` future is kept rather than awaited
```

Those two lines are one receive, found by both of the guard's shapes, and all it named.

## The fix

The import waits through [`next_read`](code:shoalctl/src/imports.rs::next_read), which awaits the receive where it is made. Its parameter is a
`tokio::sync::mpsc::Receiver`, so a channel changed to kanal's does not compile. `shoaladm`'s stats tab waits for its own tokio channels the same
way ([`recv_or_wait`](code:shoaladm/src/cluster/stats/tui.rs::recv_or_wait)). The guard is unchanged, and so is what an import does.

## Alternatives rejected

- **Teach the guard which receivers are tokio's.** It reads text and not types, so it would go by a variable's name, and a kanal receiver of
  the same name would pass with it.
- **An allow-list, or a comment that lets a line pass.** [Resolved #152](kanal-receive-races.md#alternatives-rejected) moved every site so that the guard would
  need none, and nothing checks that a line let past is still tokio's.
- **A `KeptReceiver`.** It is kanal's, and keeps a receive that a tokio channel does not need kept.

## Invariants to uphold

- **`next_read` takes tokio's receiver by its type.** Made generic over a receiver, it would let a kanal one through unseen.
- **A race of a tokio receive goes through such a function**, or the guard is red again.

## Still open

The guard does not look inside a function that a race calls, so one that awaits a bare kanal receive is raced unseen. That was so before this.
shoalctl's tests do it: six of their files put a timeout around `App::step`, which can lose the event that comes just then.

## Tests

| Test | Where | What fails if the fix is reverted |
| --- | --- | --- |
| `no_bare_kanal_receive_is_raced` | `shoal-channel/tests/no_raced_receives.rs` | It names the import's `select!` and its arm |
| `the_scan_finds_each_shape` | `shoal-channel/tests/no_raced_receives.rs` | Nothing: it holds the guard to every shape it found before |

## Related

- [Resolved #152](kanal-receive-races.md), the receives that lost what they were handed, and the guard
- [Importing rows](../../operations/shoalctl.md#importing-rows)
