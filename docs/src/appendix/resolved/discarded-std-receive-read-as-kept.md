# 550. A std receive discarded in a test was read by the kanal guard as a kept kanal receive

## Symptom

`shoal-channel`'s `no_bare_kanal_receive_is_raced` failed every time from `2eccc7e6` ([Resolved #502](map-kept-past-a-full-mailbox.md))
on, alone and in a workspace run:

```text
thread 'no_bare_kanal_receive_is_raced' (1212527) panicked at shoal-channel/tests/no_raced_receives.rs:177:5:
race a shoal_channel::KeptReceiver's `next` instead:
shoal-core/src/server/objects/lane/tests.rs:410: a `.recv()` future is kept rather than awaited
```

No kanal receive was raced or kept. The guard failed on a test's line, and a real race written anywhere after it would
have been reported beside a failure every run already showed.

## Cause

Item 502's reproduction, `a_map_installed_while_an_executors_mailbox_is_full_is_the_one_it_dials_by`, holds an object
executor's thread with a job that blocks on a `std::sync::mpsc` receive until the test releases it, so nothing drains
the executor's mailbox while the test fills it. The line was `let _ = release_rx.recv();`.

The guard reads text, not types ([Resolved #152](kanal-receive-races.md)). It takes any `.recv()` followed by `)`,
`;`, `,`, `.fuse()`, `=>` or `.boxed` as a receive's future kept rather than awaited where it is made, the only
reason to keep one. A std receive is a blocking call that returns a `Result`, but `let _ = rx.recv();` is the same text
as a kanal receive's future made and dropped.

Item 502's change was checked by `shoal-core`'s lib suite, and the guard is an integration test of `shoal-channel`, so
nothing that change ran read it. The workspace run before it, I494's, ran before item 502's test existed, and I503's
was the first after it.

## Evidence

**Established by reproducing it**, at `3825a925` ([Resolved #503](standalone-table-fingerprints.md)'s commit, the line
unchanged since `2eccc7e6`): `reef test -p shoal-channel --test no_raced_receives` failed as above, with
`the_scan_finds_each_shape` passing. It was first seen in I503's workspace run (2026-12-28, 4,088 tests, three failed;
[flaky tests](../flaky-tests.md#runs), run I503).

## The fix

The line is written `release_rx.recv().ok();`, with a comment saying why. `.ok()` is not among the guard's kept shapes,
and the test does what it did: the job waits until the test sends its release or drops its sender, and discards
which. `objects/executor.rs` already blocks on a std receive in a shape the guard passes (`opened_rx.recv().is_ok()`).
The guard is unchanged.

## Alternatives rejected

- **Teaching the scan to pass `let _ = rx.recv();`.** A kanal receive's future made and dropped is written the same
  way, and the scan cannot tell a std receiver from a kanal one without types.
- **Exempting test files, or listing allowed lines.** #152's rule holds "anywhere, tests included", and a list of lines
  moves with every edit.
- **A kanal channel the job awaits.** The job blocks its executor's thread on purpose. An await would yield the thread,
  and the executor would drain the mailbox the test must keep full.

## Invariants to uphold

- **A thread blocked on a std receive is written so the guard passes**: `rx.recv().expect(..)`, `.ok()` or
  `.is_ok()`, never `let _ = rx.recv();` nor passed as an argument (`drop(rx.recv())`).
- **A change that writes a `.recv()` anywhere runs the guard**, `cargo test -p shoal-channel --test no_raced_receives`
  (a third of a second), since no other crate's suite reads it.

## Still open

- The guard stays textual, so a false positive is written around where it appears. A check on types would tell a std
  receiver from a kanal one; none is filed, since this is the first false positive the book records since #152 wrote the guard.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal-channel`: `no_bare_kanal_receive_is_raced` | Fails on `objects/lane/tests.rs`'s line again, as above |
| `a_map_installed_while_an_executors_mailbox_is_full_is_the_one_it_dials_by` (`objects/lane/tests.rs`) | Not the fix's: it holds that the job still blocks its executor until released, so the map is installed while the mailbox is full |

## Related

- [Resolved #152](kanal-receive-races.md), the guard and the rule it holds.
- [Resolved #502](map-kept-past-a-full-mailbox.md), whose test the line is.
- [Resolved #503](standalone-table-fingerprints.md), whose workspace run found it.
