# reef reference

## A node's keys

A node is the YAML `get` prints: a `# version:` line, then the keys a book's frontmatter takes.

```yaml
# version: 3                   # the version it was read at; leave it out for a new node
id: F125                       # unique across the plan; the only required key
kind: feature                  # what kind of work it is, numbered from the id: Feature 125; see below
title: Archive reads in runs   # default: its kind's name, the body's first heading, then the id
status: in-progress            # todo | in-progress | done | blocked   (default: todo)
optional: true                 # drawn dashed
group: m23steps                # the group this belongs to (alias: parent)
needs: [F124, w1]              # solid arrows from each; a group means all of it (aliases: after, requires)
helps: [O171]                  # dashed arrows: helps, does not gate
docs: [design/page-reads.md#design-choices]   # from the repo's root, where the plan's pages lie (aliases: doc, links)
collapsed: false               # on a group: start open (groups start collapsed)
description:                   # why it is needed and what finishing it will do; see below
  why: A scan's archive reads wait on each other, one page at a time.
  what: A page's archive reads go out together, in disk order.
decisions:                     # the sidebar's design choices (alias: design; default: from the docs)
  - Runs cut in disk order, issued in the merge's order.
acceptance: [...]              # see below (alias: criteria)
performance: {...}             # see below (alias: perf)
nodes:                         # a new group's members, each put as a node of its own; same keys, plus body
  - id: I346
    kind: issue                # Issue 346, named by its title
    title: Paced reads go to their device together
    status: done
    needs: [F125]
    body: Markdown for the sidebar.
```

- A node with members (nodes naming it in `group:`, or a group put with `nodes:`) is a group.
  Its status, progress (`7/9`) and readiness are derived; do not set `status` on it.
- A node's body is the markdown `reef node get <ID> --md` prints after its frontmatter. A put
  of YAML keeps it, and a put of that file writes it. Its links lead from the repo's root, and
  `node:<ID>` links a node.
- A node's markdown, its body and description among it, draws one of its attachments as
  `![alt](attach:<name>)`: a PNG or JPEG drawn inline, or an asciinema cast played in place. A
  name the node has no attachment of is a problem, so attach it first. A page can't name one.
- Quote YAML strings that contain `:`, `#`, or start with a symbol.
- Unknown keys (e.g. `tags:`) are ignored.

## kind

```yaml
kind: feature                  # its number from the id's digits (F125: Feature 125), its name from the title
kind: { issue: 346, name: Paced reads go out together }   # either given; a name with no `title` is the title
kind: refactor                 # an unnumbered kind takes no number or name
```

| Kind | For | Numbered |
|------|-----|----------|
| `feature` | Something the plan delivers: a capability its users or callers get | yes |
| `issue` (`bug`, `fix`) | A bug or known issue, found and then fixed | yes |
| `optimization` | Making something faster or cheaper without changing what it does | yes |
| `spike` | An investigation that answers what the plan can't decide without it | yes |
| `question` | A question the plan decides | yes |
| `milestone` | A body of work delivered together, most often a group | yes |
| `refactor` | Changing how the code is laid out, not what it does | no |
| `docs` (`doc`) | Writing or fixing documentation | no |
| `chore` | Upkeep: builds, dependencies, tooling | no |
| `generic` | Work that names no kind, the default: leave `kind` out | no |

- **A numbered node's title is its name alone** (`Archive reads in runs`), since its kind carries
  the number. Its name is its title with a leading id dropped (`F125 Archive reads` names it
  `Archive reads`). An unnumbered or generic node keeps its title as the plan writes it.
- **The number is the id's first run of digits** (C138: 138, X4: 4). An id with none, such as a
  plan's root, writes its own: `kind: { milestone: 1 }`. A `kind` whose number and name are
  these defaults is written back in its short form.
- **Checked as any key is.** A kind reef can't read, a numbered kind with no number to take, and
  two nodes of one kind with the same number are each a problem. A feature and an issue may share
  a number.
- **Text lists print the tag before the name:** `reef next`, `reef queue ls` and the canvas's
  search list `Feature 125 Archive reads in runs`, and search finds a node by its tag.
- Any kind may go on a group, a milestone's most often.

## description

```yaml
description:
  why: A caller with a long key list waits for every shard before it sees any row.   # the problem or gap
  what: Callers step through named keys as pipelined gets, each key back in order.   # the outcome once done
  details: |                     # optional, markdown, shown below them
    Longer background, scope, what is left out.
description: Some text.          # a plain string is `details` alone
```

- Every node that is not a group needs a `why` and a `what`, written or taken from its first doc
  that has them: `why` from a section (or `| **Impact** |`-style table row) named Why, Context,
  Motivation, Problem, Symptom, Question, The question or Impact; `what` from What it does, What, Summary,
  Overview or The fix. A section's first paragraph or list is taken, a list as its items' bold
  leads. Never from a doc's opening paragraph. Write both anyway.
- One or two plain sentences each. `why`: what is slow, wrong, missing or unknown without the
  work. `what`: what is true or possible once it is done, not how.
- The only keys are `why`, `what` and `details`. Inline: `description: { why: ..., what: ... }`.

## acceptance

```yaml
acceptance:
  - unit: An empty key list answers at once          # <kind>: <text>, the short form
  - integration: { text: A dropped client's scan ends, test: "tests/scan.rs::dropped_client" }
  - feature: Saved positions survive a restart
    status: met                                       # todo | met | unmet (default: todo)
  - kind: performance                                 # the long form
    text: Shared syncs carry at least 6,000 inserts a second
    metric: inserts                                   # a metric's key or name: its chart is drawn here
    node: O151                                        # whose metric (default: this node's)
    at-least: 6000                                    # or at-most; checked against the metric's after median
  - perf: { text: Every metric's change, chart: change }   # a whole chart: change | pair
  - feature: A cast plays beside its criterion
    evidence: [sidebar.png, run.cast]                 # the node's attachments that show it met
```

- Kinds: `unit` (`unit-test`), `integration` (`integration-test`, `e2e`), `performance`
  (`perf`, `bench`), `feature` (`feature-support`, `support`). Text is markdown.
- `metric` matches a metric's `key`, or its `name`, in that node's `performance`, and that
  metric must have figures; until it does, write the criterion as text only.
- `metric`, `chart`, `node`, `at-least`, `at-most` are only for `performance`. A target needs a
  `metric`; `metric` and `chart` don't go together.
- Met or not: `status` if given; otherwise a performance criterion with a target is met when
  its metric's `after` median (every `after` point, for a sweep) is within it.
- `evidence` names attachments of the node, one or a list: screenshots (`.png`, `.jpg`) and
  asciinema casts (`.cast`), at most 8 MiB each, which the sidebar draws under the criterion.
- `accept` sets one by its number, from 1 in this order, with its `test`, and its `attach`
  attaches files and names them in its `evidence`.

## performance

```yaml
performance:
  labels: [Buffered, Shared]          # names for the two sides (default: Before, After)
  note: Medians of eight rounds.      # markdown under the table
  metrics:
    - name: rw50, inserts a second
      key: inserts                    # the same metric on other nodes, for a group's trend (default: name)
      better: higher                  # higher | lower (default: lower)
      before: [3523, 3476, 3547]      # a number, or [median, lo, hi] in that order
      after: [6837, 6783, 6915]
    - name: insert p99, ms
      unit: ms
      before: 17.2
      after: 10.2
    - name: decode by row size        # a sweep: [x, before, after]; either value may be null
      unit: µs
      x: row size (KiB)
      points: [[1, 1.2, 0.5], [64, 31, 2.4], [1024, 480, 19]]
```

Checked: every metric has figures, ranges are `[median, lo, hi]` in order, no `before` of zero.

## A view

A ```reef fence in a node's body or a plan page draws part of the plan.

````markdown
```reef
root = "scans"          # this group's members (default: the whole plan)
focus = "m23"           # or: this group open, its outside neighbours faded around it
direction = "LR"        # TB (default) or LR
expand = ["m23steps"]   # groups open at first; or "all" / "none"
height = "80vh"
page = "plan.md"        # a "Full page" button linking to that page
layout = "page"         # fill the page; at most one per page, no height
```
````

## A register

A fence naming a kind lists the plan's nodes of that kind, its done ones then its open ones,
each by its number, its name, its status and its what (done) or its why (open): a feature's
under Delivered and Planned, an issue's under Resolved and Open. It takes no view's key.

````markdown
```reef
register = "feature"    # any kind: feature, issue, optimization, spike, question, …
```
````

A plan's book ends with a Registers part, a chapter for each kind its nodes have at
`registers/<kind>.md`, which a plan page at that path replaces. `reef export` writes them,
listed last in its summary.

## A note's keys

A note is one fact a session or a user wants the next to know, kept with the plan, its project
or the user: a file, its keys as frontmatter after the `# version:` line `get` prints, and its
body after them.

```markdown
---
# version: 2                   # the version it was read at; leave it out for a new note
# scope: project               # a wider note's scope, which a put without `--scope` keeps
# stale: central/reef-service/src/schema.rs changed since 3398854   # a path changed since written
name: rustfmt-scope            # kebab-case, unique in its scope; `note:rustfmt-scope` links it
type: gotcha                   # gotcha | recipe | finding | decision | reference | feedback
description: Never cargo fmt in either workspace   # one line, which a listing shows
links:                         # what it bears on, each checked but a repo path
- node:C167                    # a node
- note:clippy-baseline         # another note
- design/knowledge.md#notes    # a page, a `.md` path with an optional heading
- central/reef-service/src/schema.rs   # a file of the repo: never a problem, but judged stale
- code:crates/reef/src/note.rs::stamp   # an item of code it describes, `?body` to watch its body (C187)
promote: true                  # promoted to the project when its plan merges (default: false)
written:                       # kept by reef: each put stamps it from its checkout; never write it
  commit: 33988542355d50b9e47c99d4d98c9a00cb0d525c
  paths:
    central/reef-service/src/schema.rs: 8f0c1e5b0d0c2b6a4f3c2d1e0f9a8b7c6d5e4f3a
---
Format each touched file through stdin, never the workspace.
```

- A link to a node, note, page or heading the plan lacks is a problem, and so is an unknown
  type or a description of more than a line. A page or heading a note links can't be taken out.
- A node's or a page's markdown links a note as `[the scope](note:rustfmt-scope)`, and a note
  so linked can't be taken out.
- **A `code:` link ties a note, or a page's section, to an item:** `code:<file>::<name>`, such
  as `Rust::items`, `<Rust as Grammar>::items`, `Edited::Promoted` or `S::field`, `?body` to
  watch its body too, `%20` for a space in markdown. A put resolves each in your worktree as it
  is and stamps its fingerprints, and one that names no item is refused, naming the closest. In
  a page, a tie belongs to the nearest heading above it; `reef link ls` lists what is stamped.
  `reef link suggest` offers the ties a text's backticked names ask for, and
  `reef link accept` writes one.
- **A tie is flagged** once what it watches of its item, its signature or with `?body` its
  every token, differs at the newest commit ingested on the plan's branch: `changed`, `gone`,
  or `moved to <link>` where the item is found elsewhere. A body, comment or format change
  never flags a signature tie, nor a sibling a variant's or field's. Nothing is judged until the
  stamp's commit is ingested, nor while its writer's own edits are uncommitted. It shows beside
  a note's stale paths, at the end of a tie's line in `reef link ls`, on search hits and in
  `check`, never refusing a write. `reef note confirm`, or `reef link confirm <path>[#anchor]`
  for a page's or a repo doc's section, stamps it again if it still holds.
- **A note may be stale** once a repo path it links changed or went after it was written. Its
  writer's put stamped `written` with the commit and each path as their worktree had it,
  uncommitted edits included. Once the plan's commit has that commit in its history, a path
  holding anything else is flagged: in `ls` (`(stale: <path> changed)`), `get`'s `# stale:`
  lines, search hits, next_task's notes, the session's index, the app, and `check`, which lists
  each as a problem but never refuses a write over one. Read the note, then `reef note confirm
  <name>` (the tool's `confirm`) if it still holds, or put it again as it now should read.
  Either stamps it anew. A note linking no repo path keeps no stamp and is never stale.
- **Three scopes** (`--scope`, or the tools' `scope`): `plan`, the default, which goes with the
  plan; `project`, which every plan of the project reads and outlives each; and `mine`, the
  user's alone under every plan of every project, which no one else reads. A plan reads all
  three, the nearest of each name hiding the others. A plan's text may link a project's note,
  so one any plan links can't be taken out, but never a user's own. A wider note's `note:` links
  must name another of its scope, and its other links aren't judged.
- `reef export` writes each of the plan's own notes to `notes/<name>.md`, and each project's
  note its text links, marked `# scope: project`. `reef import` reads them back, leaving out a
  project's note still as the project keeps it. The app and mdbook-reef draw each note as a page
  of the plan's book, under a Notes part, which a `note:` link opens.
- **Promotion.** A plan's branch change onto its project's own branch is a merge.
  - **What goes at once:** each note marked `promote: true`, and each page flagged with
    `reef page put --promote`. Each is copied to the project if it is new there, or a fork the
    project hasn't changed since.
  - **What is listed:** the plan's other notes and pages, its done features and its issues, for
    `reef promote <ITEM>` or `--leave` to decide an item at a time.
  - **Register entries:** a promoted feature or issue becomes a project register entry, which
    outlives the plan.
  - **Forks:** a project's note or page `get` printed, put back with `--scope plan`, is the plan's
    fork of it, flagged to promote.
  - **By hand:** `reef note promote <name>` promotes a note at any time.

## Tools

Claude Code names reef's MCP tools `mcp__reef__<name>`. Each but next_task takes a `plan` where
the project has several, the plan's name alone (`central`, not `reef/central`), and says what
its command prints. In a session whose pane's loop is held to one plan, a bare id is that
plan's, so `plan` can be left out, and so it can in a checkout whose branch one plan follows. A write that is stale or adds a problem is a tool error
carrying the message, and writes nothing.

| Tool | Reads or writes | Takes | Its command |
|------|-----------------|-------|-------------|
| `mcp__reef__next` | reads | `plan` | `reef next` |
| `mcp__reef__next_task` | writes | nothing: the pane's loop names the plans | `reef take` |
| `mcp__reef__get` | reads | `id` | `reef node get <ID>` |
| `mcp__reef__history` | reads | `id`; `older`, the cursor a page ends naming, for the 200 before it | `reef node log <ID>` |
| `mcp__reef__check` | reads | `plan` | `reef check` |
| `mcp__reef__put` | writes | `yaml` | `reef node put <FILE>` |
| `mcp__reef__status` | writes | `id`, `status` | `reef status <ID> <STATUS>` |
| `mcp__reef__accept` | writes | `id`, `criterion`, `status`, `test`; `attach`, files from the repo's root shown as its evidence | `reef accept <ID> <N> met --test <TEST> --attach <FILE>` |
| `mcp__reef__attach` | writes | `id`, `file`, the path from the repo's root; `name` | `reef attachment put <ID> <FILE>` |
| `mcp__reef__notes` | reads | nothing for every note the plan reads, or `type`; `name` for one; `name` and `log` for its history, `older`; `scope` for one scope's alone | `reef note ls`, `reef note get <NAME>`, `reef note log <NAME>` |
| `mcp__reef__note` | writes | `text`, the note's file or YAML, `remove`, a note's name, or `confirm`, a note's name that still holds; `scope`: `plan`, `project` or `mine` | `reef note put <FILE>`, `reef note rm <NAME>`, `reef note confirm <NAME>` |
| `mcp__reef__search` | reads | `query`; `all_plans` for every plan's; `scope`, `kind`, `status` and `type` to leave hits out; `limit`, 1 to 100 | `reef search <WORDS>` |
| `mcp__reef__grep` | reads | `pattern`; `ignore_case`, `fixed_strings`, `word_regexp` and `context`, ripgrep's `-i`, `-F`, `-w` and `-C`; `all_plans`, `scope`, `kind`, `status` and `type` as search takes them; `limit`, 1 to 1000 matching lines | `reef grep <PATTERN>` |
| `mcp__reef__comments` | reads | `id`, else the plan's; `all` for resolved ones too | `reef comment ls` |
| `mcp__reef__reply` | writes, as Claude | `thread`, `body` | `reef comment reply <N> <TEXT>` |
| `mcp__reef__resolve` | writes, as Claude | `thread`, `reply` | `reef comment resolve <N> --reply <TEXT>` |

## Commands

Each picks the working directory's project, else `--project`, and its only plan, else the one
the checkout picks (the plan that follows its branch, else the plan of the node its worktree is
on), else `--plan`.

```sh
reef project show                    # the project the working directory belongs to
reef plan ls                         # its plans, each at its revision, and the branch each follows
reef plan ls --long                  # each summed up too: active or idle, done today, who works on what
reef plan branch central --merged    # move a plan to the branch its branch was merged into, promoting
                                     # what it flagged if that is the project's own
reef promote ls                      # what the plan's merge left to promote or leave
reef promote note:rustfmt-scope      # promote a note, page (its path) or `node:<ID>` to the project
reef promote design/app.md --leave   # leave a listed item in the plan
reef note promote rustfmt-scope      # promote one note by hand, at any time
reef register ls                     # the features and issues the project's plans promoted
reef next                            # ready work, the queue's first, then what the rest waits on
reef next --all                      # the same across every plan, whichever the checkout picks
reef node get C38                    # a node's YAML, after its `# version:` line
reef node get C38 --md               # as a node file: frontmatter, version inside, then its body
reef node put c38.yml                # put YAML, or a node file to write its body too
reef node move C38 C39 --to side     # move nodes, a subtree of needs or a group, to another plan
reef status C38 in-progress          # todo | in-progress | done | blocked
reef accept C38                      # its criteria, numbered from 1
reef accept C38 2 met --test tests/skill.rs::writes_twice   # met | unmet | todo
reef accept C38 3 met --attach shots/c38.png   # attached, and named in the criterion's evidence
reef attachment put C38 run.cast     # attach a screenshot or cast; `![alt](attach:run.cast)` draws it
reef attachment ls C38               # a node's attachments, each with its kind and size
reef attachment get C38 run.cast -o run.cast   # an attachment's bytes, to a file
reef attachment rm C38 run.cast      # remove one its node's text and evidence no longer name
reef check                           # the plan's problems, exit 1 on any
reef take C38 --here                 # record the node's start in this checkout, and mark it in progress
reef work                            # the node this worktree is on, and what it started from
reef page ls                         # the pages the plan sees, each at its version: its own, the project's marked
reef page ls --scope project         # only one scope's: plan or project
reef page get design/feed-loop.md    # a page's markdown, after its `<!-- version: N -->` line
reef page put design/feed-loop.md feed-loop.md   # put it back, keeping that line
reef page put design/knowledge.md knowledge.md --scope project   # kept for every plan of the project
reef page put design/app.md app.md --promote   # flagged to promote when the plan merges
reef page rm design/knowledge.md --scope project  # taken out, unless a plan links it
reef note ls                         # every note the plan reads under its type: its own, the project's, yours
reef note ls --type gotcha           # only one type's
reef note ls --scope project         # only one scope's: plan, project or mine
reef note get rustfmt-scope          # a note as a file, its `# version:` line first
reef note put scope.md               # put a note, new or got, keeping that line
reef note put scope.md --scope project   # kept for every plan of the project
reef note put way.md --scope mine    # kept for you alone, under every plan
reef note import ~/.claude/projects/<repo>/memory           # list Claude Code's memories as notes
reef note import ~/.claude/projects/<repo>/memory --apply   # put them, as one batch
reef note confirm schema-pins        # a stale note still holds: stamp it at this checkout's commit
reef note rm rustfmt-scope           # take out a note no node's, page's or note's text links
reef note log rustfmt-scope          # who changed a note, and how
reef search how the index is kept current   # the plan's knowledge, its project's and yours, ranked
reef search rustfmt --type gotcha    # only notes of one type
reef search scan --kind issue --status todo   # only nodes of one kind, at one status
reef search index --all-plans        # every plan's, each hit naming its plan
reef search rows --scope project --limit 5   # one scope's alone, the best five
reef search flush --in docs          # only page sections and their design choices (nodes, docs, notes, decisions)
reef grep -F 'schema.rs'             # every line naming it exactly, as `note:schema-pins:3:…`
reef grep -i -w etxtbsy -C 2         # whole words, any case, two lines either side
reef grep 'C1[0-9]{2}' --type gotcha # a regex, over notes of one type
reef queue ls                        # the user's order, and what next makes of each entry
reef start                           # start this pane's loop on the queue, typed as `! reef start`
reef take                            # the loop's next node, started here, as next_task takes it
reef take C38                        # work C38 next, typed as `! reef take C38`
reef stop                            # stop this pane's loop, letting go of its node
reef attach                          # show this session in the app, typed as `! reef attach`
reef detach                          # stop showing it, typed as `! reef detach`
reef comment ls                      # the plan's open comment threads, each comment with who wrote it
reef comment ls --node C38 --all     # one node's threads, resolved ones too
reef comment reply 12 Why?           # reply in thread 12, leaving it open
reef comment resolve 12 --reply Done # resolve thread 12 by hand, after a reply
reef export plan --replace           # write the plan back over the book it was exported to
reef skill                           # rewrite this skill from the installed reef
reef claude install                  # set the repo up for the loop: MCP entry, hooks and skill
```
