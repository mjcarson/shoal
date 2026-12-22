# 24. A bad query could leave the terminal in raw mode

Item 24 was fixed in two halves. The first is a query that does not parse, below. ~~The remaining shoalctl
warnings — dead `TabState::next`/`prev`, and `submit_query` spawning a task only to immediately await it — stay in
Known Issues.~~ `next` and `prev` are the tab actions since 2026-12-22, and the rest is
[the second half](#the-second-half-a-query-held-the-ui-for-its-round-trip), fixed the same day.

## Symptom

Typing a query that did not parse killed shoalctl and left the terminal unusable: no echo, no
line discipline, requiring a blind `reset`.

## Cause

The parse-error branch of `Tab::submit_query` carried an unconditional `panic!` where an error
should have been rendered, followed by an unreachable `return`.

The panic itself would have been survivable. What made it hostile is that shoalctl puts the
terminal into raw mode on startup and restores it with `ratatui::restore()` on the way out — and
a panic unwinds straight past that call. The user is left in a terminal that no longer echoes,
for a typo.

## The fix

The error is recorded on the tab ~~and rendered~~:

```rust
let query = match S::parse(&self.query) {
    Ok(q) => q,
    Err(e) => {
        // show the parse error in the UI and leave the query for the user to fix
        self.error = Some(format!("Parse error: {}", e));
        return;
    }
};
```

`shoalctl/src/components/tab.rs:237-244`

**"And rendered" was not true.** Nothing read `Tab::error` — the field was written here, written
again for server errors, and never drawn anywhere. Pressing enter on a bad query stopped
panicking and started doing nothing at all, which is what this page should have said. That was
filed as item 48 and is now [fixed](query-error-display.md): the error carries its span rather
than a formatted string, an `Error` box under the query shows the message, and the part of the
query the parser blamed is drawn red and underlined.

Leaving the query text in the input rather than clearing it matters as much as not panicking: a
parse error is usually a typo, and retyping the whole query to fix one character is its own
kind of hostile.

## The second half: a query held the UI for its round trip

### What was wrong

`Tab::submit_query` spawned a `SELECT` and awaited its join handle on the next line, so the UI drew nothing and
took no key until the node answered. That `.await` ended in `.unwrap()`, so a panic in the query's task was
raised again on the UI's own.

Three more parts of the same defect were found by reading for it:

- **`ratatui::init`'s panic hook is process-wide.** It restores the terminal on a panic in *any* thread. Catching
  the task's panic alone would have left the UI drawing on a terminal out of raw mode and off its alternate
  screen, under the panic's report.
- **A followed operation was read on the loop.** `App::handle_cluster_frame` awaited `follow_once`, a round trip
  each second for as long as a cluster tab followed one.
- **A panic in a scan's, a listing's or an operation's task was lost**, and the tab said `scanning ...` for good.
  So did one whose scan was replaced, before its first page, by a query that did not parse.

### Evidence

**Reproduced.** Against a listener that holds a query for a second, before the fix:

```
entering a query held the loop for 1.003134522s
```

With `guard_terminal` made to do nothing, the panic test fails on *the terminal was restored under the UI*.

By hand (2026-12-22), against a `tmdb_node` stopped with `SIGSTOP`: a query was entered and ` AND` typed after it,
the menu opening, while the pane said `reading Movie...`. The answer came once the node was let go on. With a
panic put in the query's task the tab said `shoalctl panicked: by hand` and went on taking keys, and on quitting the
shell was in its usual mode with the panic's report printed.

### The fix

- **A query runs on its own task and posts its answer.** `Tab::start_query` starts it and returns, and the answer
  is an `AppEvent::QueryResult`. The rows before it stay up until then, titled with what is being read, as a scan's do.
- **The loop cannot await a node.** `App::handle_event` and everything else the loop handles an event with are plain
  `fn`s. A followed record is read on a task and posted as `AppEvent::Followed`, one read at a time.
- **An answer names its query.** It carries the query's own flag, so one to a query since replaced is dropped.
- **Every task is started by `tasks::spawn`**, which catches a panic and hands it back as what to show.
- **The hook is kept to the UI's own task.** `tasks::guard_terminal` wraps the one in place. A panic elsewhere has its
  report kept, and printed once the terminal is restored. One in the UI also stops the mouse capture, which ratatui's
  hook knows nothing of.

`cargo build -p shoalctl` warned nine times in `shoaladm` and `shoal-derive`, which are fixed too. Cargo still
notes that the published `rkyv` and `bytecheck` hold code a later compiler will refuse, which nothing here can change.

### Alternatives rejected

- **Dropping the `.await` alone.** The panic would then have been lost, and the terminal still restored under the UI.
- **Leaving out ratatui's hook.** A panic in the UI itself would again leave the terminal in raw mode.
- **A task that watches another's join handle.** Stopping the watcher would not stop the query, which cancelling one
  will need.

## Invariants to uphold

- **Nothing the event loop calls is `async`** but the wait for the next event. Whatever needs a node goes through
  `tasks::spawn` and posts an event.
- **No bare `tokio::spawn` for a tab's work.** Its panic would be kept for the end, and the tab would wait for good.
- **`guard_terminal` comes after `ratatui::init`**, since it wraps the hook that installs, and the UI runs inside
  `tasks::on_ui`, since that is how its panics are told from the rest.
- **An answer is checked with `Tab::runs`** before it is shown.

- **Nothing on shoalctl's input path may panic.** Raw mode is restored by a normal return, and
  a panic skips it. Any new code between "read a key" and "render a frame" has to handle its
  own errors, including the ones it thinks are impossible.
- **User input errors are UI state, not control flow.** Parse failures belong in `self.error`,
  where the renderer can show them; they are not exceptional. Which requires a renderer that
  reads the field — see [item 48](query-error-display.md), where writing it was mistaken for
  showing it for as long as this page went unchallenged.

## Still open

- A running query has no elapsed time and no key that cancels it. Running another, or closing its tab, stops it
  being waited for, though its round trip still ends by itself.
- ~~A panic in the client's own tasks is reported only when the UI exits, until shoalctl has a log.~~ It is an `ERROR`
  in the [log](../../operations/shoalctl.md#the-log) at once since 2026-12-22
  ([item 69's second half](benchmark-tracing.md#the-second-half-shoalctl-logged-nothing)), and is still printed at the exit.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `query_task.rs`: `a_held_query_leaves_the_loop_drawing_and_taking_keys` | the loop stops for as long as a node holds a query |
| `query_task.rs`: `an_answer_to_a_query_since_replaced_is_dropped` | an earlier query's answer is shown as the later one's |
| `query_task.rs`: `a_query_that_does_not_parse_ends_the_wait_before_it` | the tab waits for good for a query it stopped |
| `query_task.rs`: `a_followed_operation_is_read_off_the_loop` | the loop stops each second an operation is followed |
| `task_panic.rs`: `a_panic_in_a_querys_task_is_its_tabs_error_and_leaves_the_terminal_be` | the terminal is restored under a running UI, or the panic is lost |
| `task_panic.rs`: `a_panic_on_the_uis_own_task_restores_the_terminal` | the UI's own panic leaves the terminal in raw mode |

## Related

- [48. A query that does not parse was answered with silence](query-error-display.md)
- [shoalctl](../../operations/shoalctl.md)
- [SHQL](../../api/shql.md)
