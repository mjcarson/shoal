# Fixing a bug, adding a feature, planning docs in full

Moved verbatim from CLAUDE.md on 2026-11-30 (from 0b94f94d), which now keeps only what every session needs.
Paths are from the repository's root. CLAUDE.md keeps every step in short; this is the full text.

## Fixing a Bug

**Every bug fix updates the docs in `docs/src/`, in the same change as the code.** The reasoning
behind a fix is worth more than the fix, and a page that still describes the broken behaviour is
worse than no page. This is not optional and does not need to be asked for.

1. **Find the item.** Open `docs/src/appendix/known-issues.md` and locate the defect. Keep its
   number — numbers are shared between the known and resolved pages and are **never reused**, so a
   number appears on exactly one of them. A defect that is not filed yet gets the next free number.
2. **Reproduce before fixing.** Write the test first, run it against the unfixed tree, and keep the
   actual failure output. That output goes into the **Evidence** section, which always states
   whether the defect was established by reading the source or by reproducing it. A test written
   after the fix and assumed to cover it is not evidence.
3. **Fix it**, then move the item:
   - delete it from `known-issues.md` — or, if only part of it was fixed, leave the open remainder
     there and say so on both pages, as items 9, 20, and 24 do;
   - add a row to `docs/src/appendix/resolved-issues.md`;
   - write `docs/src/appendix/resolved/<slug>.md`.
4. **The resolved page always uses the same sections**, in this order: **Symptom, Cause, Evidence,
   The fix, Alternatives rejected, Invariants to uphold, Still open, Tests, Related.** Two of these
   carry most of the value. *Alternatives rejected* — a fix is only understandable next to what it
   is not. *Invariants to uphold* — this is the section someone reads before changing that code
   again, so state what the fix depends on, not what it does. The *Tests* table names what breaks
   if the fix is reverted, one row per test.
5. **Register the page** in `docs/src/SUMMARY.md`, in item-number order.
6. **Sweep the rest of the docs for anything the fix just made false.** `grep -rn "<feature>"
   docs/src` and read every hit. The pages that go stale most often are
   `tables/query-execution.md` (its Limitations list), `tables/table-types.md`,
   `tables/partitions.md`, `api/shql.md`, `api/derive-macros.md`, `appendix/glossary.md`,
   `appendix/todos.md`, `appendix/optimizations.md`, and `appendix/test-coverage.md`. Check the
   "Still open" sections of other resolved pages too — a follow-up one of them called for may be
   what you just did.
7. **File what you found on the way.** New defects go to `known-issues.md` at the next free number;
   performance findings go to `optimizations.md` as a new `O` number; work that is a missing
   feature rather than a defect goes to `todos.md`. An optimization you deliberately did not take
   is recorded, not dropped.
8. **Re-run and re-count.** `cargo check --workspace --all-targets` and `cargo test --workspace`,
   then update the baseline counts in the headers of `known-issues.md` and `test-coverage.md`, and
   the per-binary counts in `test-coverage.md`. Every test that failed and passed when run again
   goes on `docs/src/appendix/flaky-tests.md` with its message, in the same change.

Code style for the fix itself follows the rest of the repo: a docstring on every function, struct,
enum, and method, and an inline comment for each step inside them.

## Adding a Feature

**Every feature updates the docs in `docs/src/`, in the same change as the code.** A bug fix earns
a page when it had a wrong mental model behind it; a feature earns one when it introduces a model
that was not there before, because the next person to touch that code will reason from the model
rather than from the diff. This is not optional and does not need to be asked for.

1. **Find what it was filed as.** Most features are already described in
   `docs/src/appendix/todos.md`, often with a design sketch. Read it first — it is usually right
   about the hard part, and where it is wrong that is worth saying on the page you write.
2. **Take the next free `F` number.** They are shared across
   `docs/src/features/delivered-features.md` and never reused, the same rule issue and `O` numbers
   follow.
3. **Build it**, then write `docs/src/features/<slug>.md`. **The page always uses the same
   sections**, in this order: **Context, What it does, Design choices, Alternatives rejected,
   Limitations, Invariants to uphold, Performance, Tests, Related.** Three of these carry most of
   the value. *Alternatives rejected* — a design is only understandable next to what it is not.
   *Limitations* — the gap between what a feature looks like and what it does, written down rather
   than discovered. *Invariants to uphold* — what the feature depends on, not what it does. The
   *Tests* table names what breaks if the feature is reverted, one row per test.
4. **Add a row to `delivered-features.md`** and register the page in `docs/src/SUMMARY.md`, in
   `F` number order.
5. **Sweep the rest of the docs for anything the feature just made false.** `grep -rn "<feature>"
   docs/src` and read every hit. A feature makes *more* pages stale than a fix does, because it
   changes what the system can do rather than what it does correctly. The pages that go stale most
   often are `api/shql.md`, `api/derive-macros.md`, `tables/query-execution.md`,
   `tables/table-types.md`, `tables/partitions.md`, `appendix/glossary.md`, `introduction.md`, and
   `operations/shoalctl.md`. Check the "Still open" sections of the `resolved/` pages and the
   entries in `optimizations.md` too — a feature often closes one.
6. **Say so where the old claim was.** A rule the feature changed is struck through and kept with
   what replaced it, not deleted: `resolved/sort-keys.md` and `optimizations.md` both do this. A
   reader who learned the old rule needs to find out it moved.
7. **File what you found on the way**, the same way a fix does: `known-issues.md`,
   `optimizations.md`, `todos.md`. A piece of the feature you deliberately did not build is
   recorded in `todos.md` with the reason, not dropped.
8. **Re-run and re-count.** `cargo check --workspace --all-targets` and `cargo test --workspace`,
   then update the baseline counts in the headers of `known-issues.md` and `test-coverage.md`, and
   the per-binary counts in `test-coverage.md`. Every test that failed and passed when run again
   goes on `docs/src/appendix/flaky-tests.md` with its message, in the same change.

Code style is the same as for a fix.

## Planning Docs

**Every planning doc draws the order of its work** ~~as a mermaid diagram~~, in the same change that
writes the plan. A plan is a chapter or page that lays out work not yet done: prerequisites,
spikes, milestones. It ends with a page that draws all of it, so a reader can see what can start
now, what waits on what, and what is already done, without reading every page.
[What's left to do](docs/src/object-storage/whats-left-todo.md) is the worked example. **That page
ends with one diagram of the whole feature** (rule 11), however many diagrams of its parts come
before it.

**Since 2026-11-16 the scans plan is drawn in reef**, and a plan moved to reef follows *Plans in reef*
below; the plans not yet moved (object storage, volumes, filesystem) keep mermaid and *Plans still in
mermaid*. A plan moves whole, never box by box: `mdbook-reef import <its What's left to do> --out
<its dir>/plan --root <plan id>` begins it, and the scans plan's move is the example.

### Plans in reef

The `reef` skill (`.claude/skills/reef/`) has every key; these are the book's rules on top of it.
[Scans' What's left to do](docs/src/future-work/scans/whats-left-todo.md) is the worked example, its
nodes under `docs/src/future-work/scans/plan/`.

1. **Every piece of work is a node**: prerequisites, spikes, lab work, the questions each gate is
   closed by, the gates, each gate's steps and exit, the work beside the gates. A node is an entry
   in its group's `nodes:` list; a group is a file of its own under the plan's `plan/` with `group:`
   (a gate's steps, the work after a gate, a review's findings). Split work where only part of it
   waits on something.
2. **Ids are the book's numbers**, unique across every plan in the book: `F125`, `O146`, `X17`,
   `M23`, `Q38`, `I346` for item 346; work with no number gets a kebab id naming its gate
   (`m24-exit`). A title opens with its number (`F147 A scan's answers paced by its link`,
   `Item 350: ...`).
3. **`needs` lists only what directly requires it.** Naming a group needs all of it; never name a
   node's own group, nor an arrow a longer path implies. An order of building that is not a need is
   not an arrow.
4. **Mark what is done**: `status: done` on the node in the change that finishes the work, never on a
   group (a group's status, progress and "ready" are derived), and never delete a finished node.
   `in-progress` while it is built, `blocked` with the reason in its body.
5. **Mark what is optional**: `optional: true`, and `helps` (a dashed arrow) for what it feeds, the
   reason on the page that lists it. Optional work that feeds nothing goes in an "Optional, any
   time" group.
6. **Every node links its page** (`docs`, relative to its file): its feature page, its resolved page
   or its `known-issues.md` or `optimizations.md` entry, its spike's record, its milestone's or
   question's heading; work with no page of its own links the plan's section that says what it is.
   Groups too, the root group the chapter's overview and its What's left to do.
7. **A larger feature is drawn down to its steps**, a group of its steps, its exit and what is left
   before it closes. A decision that adds, moves or drops work changes the nodes in the same change
   that records it.
8. **Every bug and optimization found on the way is a node**, in the change that files it on
   `known-issues.md` or `optimizations.md`, in the group it blocks or builds on, or in "Found on the
   way, any time" when no gate waits on it; a defect plain, an unscheduled optimization optional.
   One that belongs to another plan's work is that plan's node. When it is fixed or applied it is
   `status: done`; it is never taken off.
9. **Each part of a What's left to do page is a view**: a ```` ```reef ```` fence with `focus =
   "<group>"`, or `root` with `expand`. The page ends with the whole plan, `root = "<plan id>"`, in a
   section of its own before *Keeping it current*, and SUMMARY.md registers a full-width page under
   it (`layout = "page"`) that every view names as its `page`. A view draws and never defines: a box
   is written once.
10. **Acceptance and figures as the skill says**: new work gets `acceptance` before its code, and
    measured figures go in `performance`, never invented.
11. **Check it.** `mdbook-reef check docs` after every plan edit and before committing: it fails on
    an unknown id, a cycle, a duplicate, and a doc link to a missing file or heading. `mdbook build
    docs` needs `mdbook-reef` on the PATH (`cargo install --path ../reef/crates/mdbook-reef`, or
    `PATH=../reef/target/debug:$PATH`). Look at a changed view rendered with `mdbook serve docs`, in
    the navy and the light theme.

### Plans still in mermaid

1. **Draw every piece of work, spikes included.** That means prerequisites, the lab or hardware
   a step needs fitted, each spike, the decisions or gates, and the milestones. Split a spike
   where only part of it waits on something, as X6's XFS leg and X12's rotational half are split.
2. **An arrow points from a piece of work to what requires it.** Work with no arrow between it is
   parallel and sits on one level. Draw an arrow only where no longer path already implies it,
   and say on the page where the full list of requirements lives.
3. **Keep the levels honest.** Mermaid's layout pulls a box with no inputs down beside the first
   thing it feeds, which reads as "later". Hold a box that can start now on the first level with
   the link's length: `X2 ---> Gate` spans two levels, and each extra dash is one more.
4. **Mark what is done.** A done box is green with a ✅ at the start of its label:
   `classDef done fill:#2e7d32,stroke:#1b5e20,color:#ffffff` and
   `F69["✅ F69 Operation kinds"]:::done`. **Whoever finishes a piece of work turns its box green
   in the same change that finishes it**, the way a finished row on a prerequisites page gets
   its ✅ and its old text struck through.
5. **Mark what is optional.** An optional box says `(optional)` in its title and has a dashed
   border: `classDef optional stroke-dasharray: 5 5` and `:::optional`. Its arrows are dashed too
   (`-.->`), meaning *helps* rather than *requires*. Whether something is required or optional
   follows the same rule as prerequisites, and the reason is written on the page that lists it.
   Optional work that feeds nothing goes in a subgraph of its own, "Optional, any time".
6. **Keep it readable at book width.** A level wider than about six boxes does not fit a top to
   bottom diagram. Draw that part left to right (`flowchart LR`), or split the page into two
   diagrams at a gate both share, rather than let one shrink. Keep labels short and wrap them
   with `<br>`.
7. **Never put `#` in a label.** Mermaid reads `#…;` as an entity: write "Item 202", not "#202".
8. **Look at it rendered.** Run `mdbook build docs` and open the page in a browser. mdbook-mermaid
   renders the fences there (`docs/mermaid.min.js`), so it is the only place a fence that does
   not parse, or a layout that does not read, shows. Check the navy and the light theme; the
   done colour is chosen to read in both.
9. **A larger feature is drawn down to its steps.** A milestone or a feature built in several
   steps draws its steps, its exit and whatever is left before it closes, in the order they are
   done, on its plan's diagram page, as [Finishing M23](docs/src/future-work/scans/whats-left-todo.md#finishing-m23)
   ~~draws~~ drew M23's before the scans plan moved to reef. A step finished turns green as rule 4 says; a decision that adds, moves or drops
   work moves its box in the same change that records the decision.
10. **Every bug and optimization found on the way goes on that diagram**, and on the whole one, in
    the same change that files it on `known-issues.md` or `optimizations.md`, with its number (`Item 350: ...`,
    `O147 ...`), never `#`, by rule 7. It goes where it belongs: before the step or gate it blocks,
    after the gate it builds on or is scheduled after, or, when no gate waits on it and none is
    named, in a subgraph of its own, "Found on the way, any time". A defect is a plain box, since
    it is to be fixed; an optimization nobody has scheduled is optional, by rule 5. One that belongs
    to another plan's work goes on that plan's diagram. When it is fixed or applied its box turns
    green; it is never taken off.
11. **The whole feature in one diagram, at the end of its What's left to do page**, in a section of
    its own before *Keeping it current*, as [The whole plan](docs/src/future-work/scans/whats-left-todo.md#the-whole-plan)
    ~~is~~ was before the scans plan moved to reef. Every piece of work in the feature is on it, done or not: prerequisites, optional rows,
    spikes, the questions each gate is closed by, the gates, each gate's steps and exit, the work
    beside the gates, and everything found on the way. Every box of the page's other diagrams, and
    of any diagram elsewhere in the plan, is on it too, and a change to a box is made on both in the
    same change. It grows down, never sideways, so rule 6's split does not apply to it: draw it
    `flowchart TB`, and hold boxes with no order among them in a titled subgraph with
    `direction LR`, which mermaid stacks as one column. A subgraph keeps its own direction only
    while no box inside it links outside it, so link to the subgraph's id, not to its boxes.

