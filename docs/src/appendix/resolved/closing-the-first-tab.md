# 556. Closing the first of two tabs ended shoalctl, and the first of more skipped one

## Symptom

With two tabs open and the first shown, closing it panicked in a debug build. With three, closing the first showed the
third.

## Cause

`TabState::close_active_tab` (`shoalctl/src/components/tab.rs`) removed the tab and then moved the active index: up one if
it was below the last, else down one. Removing a tab already moves the next one into its index, so going up one skipped it.
The first of two leaves one tab, whose index 0 is not below the last, so the index went to `0 - 1`. A release build wraps
instead, and is left with no active tab.

## Evidence

**Reproduced** on the tree before the fix (0c239c9d), by the two tests below, written first:

```text
---- closing_the_first_tab_shows_the_next stdout ----
assertion `left == right` failed
  left: Some("three")
 right: Some("two")

---- closing_the_first_of_two_tabs_shows_the_other stdout ----
thread 'closing_the_first_of_two_tabs_shows_the_other' (310525) panicked at shoalctl/src/components/tab.rs:1360:13:
attempt to subtract with overflow
```

What a release build does was read from the source, not run. The defect was found reading the tab code for the
[keymap](../../operations/shoalctl.md#keys), whose `g n` and `g p` make an earlier tab a key away where it took a click.

## The fix

The index is kept, and held to the last tab there is. So the tab after the closed one is shown, or the one before it where
it was the last.

## Alternatives rejected

- **Choosing the tab before removing the closed one.** It needs the same two cases, and the index changed again after.

## Invariants to uphold

- **`TabState::active` names a tab whenever there is one.** `get_active` answers nothing otherwise, and every key would be
  pressed at no tab.

## Still open

Nothing of this item.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `closing_the_first_tab_shows_the_next` (`shoalctl/tests/keymap.rs`) | Closing the first of three shows the third |
| `closing_the_first_of_two_tabs_shows_the_other` (`shoalctl/tests/keymap.rs`) | Closing the first of two panics |

## Related

- [shoalctl's keys](../../operations/shoalctl.md#keys).
- [Query error display](query-error-display.md), another defect of the same UI.
