# F187. Tabs named by what they query

A query tab in shoalctl is named after the table or bucket it last ran a query against, or by you. An animal beside the name tells two tabs of one table apart.

```text
┌Tabs──────────────────────────────────────────────────────┐
│ 🐟 Movie   🐢 my tab   🐙 Movie (held)   🦀 New query   +  │
└──────────────────────────────────────────────────────────┘
```

## Context

The first tab was labelled with a shrug and every later one "New Tab", whatever was run in them. With several open, nothing said which held which query: not the tab bar, nor a
pane's title, nor a [notice](../operations/shoalctl.md#notices) of work that ended out of sight. Only a tab opened from the sidebar or a saved query had a name, and it kept that name
whatever was run in it next.

## What it does

- **Running a query names its tab** after its table or bucket ([`Statement::of`](code:shoalctl/src/components/tab/statement.rs::Statement::of)). An `EXPLAIN` and a `WATCH` go by the
  statement they hold. A `SET` and a `SOURCE` are of no table and leave the name alone, as does a query that is refused or only previewed.
- **`Space ,` or a double click on a tab names it** ([`RenamePrompt`](code:shoalctl/src/components/tab/rename_prompt.rs::RenamePrompt)). A name you gave stays through every later query.
  An empty one goes back to the default, which the prompt names.
- **A saved query's name counts as one you gave.**
- **A tab that has run nothing is `New query`**, and a held copy is `<name> (held)` until a query is run in it.
- **Each query tab has an emoji**, an ocean animal while one is free, then another animal or plant. No two open tabs share one until all 46 are out. `tab_emoji: false` in the
  [settings](../operations/shoalctl.md#settings) turns them off, for one cluster or all.
- **Both come back with `shoalctl resume`.** A session kept before this is still read, its shrug and "New Tab" become a default name.

## Design choices

- **The name is set where a run begins**, in `Tab::begin_run`, the one place every kind of run passes.
- **A name is its parts** ([`TabName`](code:shoalctl/src/components/tab/name.rs::TabName)): the one given, the default and the emoji. The default goes on following the queries under a given
  name, so clearing that name shows the table last run.
- **A saved query's name stays** (the user's, 2026-12-26). It is what that query was called by whoever saved it.
- **`Space ,` in both presets, and a double click** (the user's, 2026-12-26).
- **An emoji is one code point, two cells wide, from Unicode 12 or before**, with no joiner or variation selector. Terminals disagree on the width of the others, and a tab
  whose drawn width is not its counted one takes clicks meant for its neighbour.
- **Sessions keep their version.** The new keys are optional, so an older shoalctl reads a new file and this one reads an old file.

## Alternatives rejected

- **Naming a tab as its query is typed.** The name would flicker through each table the text passes, and name a tab after a query that was never run.
- **A number in place of the emoji.** Tabs have places already, which notices give, and a place moves as a tab before it closes.
- **Always the first free emoji.** Closing a tab and opening another would give the new one the old one's animal.
- **A new version of the session file.** An older shoalctl would pass over every session written since.

## Limitations

- **Two tabs of one table differ by their emoji alone** until one is named. With `tab_emoji: false` they do not differ.
- **A terminal whose font has no emoji** draws boxes. The setting is for it.
- **A cluster, log, stats or running tab has no emoji**, since its name already says what it is. It can be renamed.
- **An older session does not say which names were given.** One that is not its query's table or bucket is taken as given.

## Invariants to uphold

- **A tab's label is drawn and measured from one string**, `TabName::shown`. The mouse finds a tab by its width in cells, never by its characters.
- **What names a tab's default is `begin_run`** what opens a statement in it (`App::open_statement`) or what resumes it (`Tab::resume_name`). Nothing else calls `TabName::call`.
- **A tab resumed is given no emoji a later tab of its session is to have back.** `App::take_up` hands those to `TabState::resume`. Without it a replacement picked at random took a
  later tab's now and then.
- **An emoji added to `OCEAN` or `OTHERS` is one code point and two cells**, held to it by `an_emoji_is_two_cells_wide`.
- **A key added to `KeptTab` is `#[serde(default)]`**, or every session kept before it is lost.

## Performance

Nothing here is on a node's path. It is a parse of the statement a run already parsed and a string per run, and no speed is claimed.

## Tests

The tests are of names and prompts that did not exist before. The workspace was compiled and its test run was not made, for lack of disk. What was run is on
[Flaky tests](../appendix/flaky-tests.md).

| Test | What breaks if it is reverted |
|---|---|
| `a_tab_that_ran_nothing_is_a_new_query` (`shoalctl/tests/tab_names.rs`) | A tab is labelled with a shrug or "New Tab" |
| `a_statement_is_of_its_table_or_bucket` (same) | A kind of statement names no tab, or a wrong one |
| `a_query_names_its_tab_once_it_runs` (same) | A run leaves its tab's name, or a refused query changes it |
| `a_name_given_stays_until_it_is_cleared` (same) | A query replaces a given name, or clearing one leaves no default |
| `a_saved_querys_name_is_one_given` (same) | A saved query's name is lost at the next run |
| `a_held_copy_is_named_after_its_tab` (same) | A copy does not say what it is a copy of |
| `an_emoji_is_two_cells_wide` (same) | An emoji a terminal may draw at another width is in the lists |
| `no_two_tabs_share_an_emoji` (same) | Two tabs share one while another is free, or the ocean's do not go first |
| `an_emoji_is_a_querys_and_can_be_turned_off` (same) | A log tab has one, or the setting does nothing |
| `a_click_opens_the_tab_it_is_on` (same) | A click beside an emoji opens the tab next to it |
| `a_double_click_names_the_tab` (same) | Only the key renames |
| `a_tabs_name_and_emoji_come_back` (`resume.rs`) | A resumed tab loses its name or which kind it was, or has its emoji taken by one resumed before it |
| `a_session_kept_before_names_is_still_read` (same) | Sessions kept before this are passed over, or come back with a shrug |
| `a_clusters_tabs_have_an_emoji_unless_it_says_not` (`settings.rs`) | `tab_emoji` is refused, or not taken for one cluster |

## Related

- [Tab names](../operations/shoalctl.md#tab-names), how to use them
- [Results side by side](../operations/shoalctl.md#results-side-by-side), whose panes are titled by them
- [Resuming a session](../operations/shoalctl.md#resuming-a-session), which brings them back
