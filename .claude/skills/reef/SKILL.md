---
name: reef
description: Keep this repo's plan, held by central reef, in step with the work, through reef's MCP tools and CLI. Use when planning work, before starting or after finishing a feature, milestone, spike, fix or optimization, when running benchmarks whose results belong in the plan, when a decision adds, moves or drops work, or when the user names a node by its id.
---

# reef: keeping the plan in step with the work

central reef keeps this repo's plan: a graph of nodes, each a piece of work, served by
`reef-serve` and reached through the `reef` CLI and its MCP tools. **The service is the source
of truth.** Every node is YAML with the keys a book's frontmatter takes, and nothing in the repo
is edited to change it. Every write is checked against the whole plan. Update the plan in the
**same change** as the work it describes, never as a follow-up. **Run the tests with
`reef test [ARGS]`, not `cargo test [ARGS]`,** so central reef follows each run (section 3).

The full key reference is in [reference.md](reference.md). Read it before writing
`description`, `acceptance` or `performance`, or a fence.

## 1. Find the plan

- **The working directory picks the project**: the registered project whose repo holds it, its
  main repo's in a linked worktree, or the one registered by the git URL its remotes name.
  `reef project show` names it, and `reef plan ls` lists its plans and the branch each
  follows. Where it has several, the checkout picks one: the plan the session's loop is held
  to, else the one that follows the checkout's branch, else the plan of the node its worktree is
  on. Name another by its name alone: `plan` on a tool, `--plan` on a command.
- **A project registered by its URL reads docs at the commit last fetched**, so a link to a doc
  that isn't pushed and fetched yet is refused. Ask the user to push it, then run
  `reef project fetch`; pushing is theirs to do.
- **Tools first, the CLI where there are none.** Claude Code serves reef's tools as
  `mcp__reef__*` when the repo's `.mcp.json` runs `reef mcp`. Plan mode blocks Bash, but it
  runs `mcp__reef__next`, `mcp__reef__get`, `mcp__reef__history`, `mcp__reef__check`,
  `mcp__reef__comments`, `mcp__reef__notes`, `mcp__reef__search` and `mcp__reef__grep` without a prompt, since they only read. The others write, so they wait until the plan is approved. Each tool's text is
  what its command prints.
- **With no `mcp__reef__*` tools, the repo isn't set up for them.** `reef claude install`, run
  from the repo's root, writes the MCP entry, Claude Code's and git's hooks and this skill. It
  writes hooks that run on every commit and every turn, so it is the user's to run: suggest it,
  and work through the CLI meanwhile.

  | To | Tool | Command |
  |----|------|---------|
  | Find work | `mcp__reef__next` | `reef next` |
  | Take the loop's next node | `mcp__reef__next_task` | `reef take` |
  | Work a group's member here | | `reef join <ID>` |
  | Let go of a group's member | | `reef loop release <ID>` |
  | Show this session in the app | | `! reef attach`, then `! reef detach` |
  | Read a node's YAML | `mcp__reef__get` | `reef node get <ID>` |
  | Read its body too | | `reef node get <ID> --md` |
  | See who changed it, and how | `mcp__reef__history` | `reef node log <ID>` |
  | Check the plan | `mcp__reef__check` | `reef check` |
  | Put a node | `mcp__reef__put` | `reef node put <FILE>` |
  | Set its status | `mcp__reef__status` | `reef status <ID> <STATUS>` |
  | Set a criterion | `mcp__reef__accept` | `reef accept <ID> <N> met --test <TEST>` |
  | Show it met, by a screenshot or cast | `mcp__reef__accept` with `attach` | `reef accept <ID> <N> met --attach <FILE>` |
  | Attach one to a node's text | `mcp__reef__attach` | `reef attachment put <ID> <FILE>` |
  | List a node's criteria | | `reef accept <ID>` |
  | Start its code here | | `reef take <ID> --here` |
  | Run its tests, followed by central | | `reef test [ARGS]` |
  | Fetch a remote project's docs | | `reef project fetch` |
  | Read or change a page | | `reef page ls`, `reef page get <PATH>`, `reef page put <PATH> <FILE> [--scope project]` |
  | Read the plan's notes, its project's and yours | `mcp__reef__notes` | `reef note ls`, `reef note get <NAME>` |
  | Put or remove a note | `mcp__reef__note` | `reef note put <FILE> [--scope project\|mine]`, `reef note rm <NAME>` |
  | Say a stale note still holds | `mcp__reef__note` with `confirm` | `reef note confirm <NAME>` |
  | Say a flagged section still holds | | `reef link confirm <PATH>[#ANCHOR]` |
  | List the sections tied to code this node changed | | `reef link changed` |
  | Offer the ties its new text's names ask for | | `reef link suggest [PLACE]` |
  | Accept one offered | | `reef link accept <PLACE> <NAME> <LINK>` |
  | Search what the project knows | `mcp__reef__search` | `reef search <WORDS> [--all-plans]` |
  | Find an exact name, path or error in it | `mcp__reef__grep` | `reef grep <PATTERN> [-i] [-F] [-w] [-C N]` |
  | Find code by what it does, or a part of its name | `mcp__reef__search` with `in: code` | `reef search <WORDS> --in code` |
  | See the user's order | | `reef queue ls` |
  | List open comments | `mcp__reef__comments` | `reef comment ls` |
  | Reply to a comment | `mcp__reef__reply` | `reef comment reply <N> <TEXT>` |
  | Resolve one with no change | `mcp__reef__resolve` | `reef comment resolve <N> --reply <TEXT>` |

- **If nothing answers**, the service isn't running. reef's error says where it looked: tell
  the user, rather than starting one.
- **If reef asks you to sign in**, the service requires it and this `reef` has no token for it:
  ask the user to run `! reef login`. Never ask for a password, nor pass one on a command line.
- **Take work from `next`**: the user's queue first, then ready work in plan order, then each
  piece of work that waits and the needs it waits on.
- **In a terminal loop, take work from `next_task`.** Once the user types `! reef start` in the
  session, reef starts the pane's loop, attaches the session to central reef, and feeds the
  session one node at a time from the user's queue, from the plan the checkout picks where the
  project has several. `! reef take <ID>` has it work that one node next. Neither is yours to
  run: they are the user's.
  1. **Call `mcp__reef__next_task` before plan mode,** since it writes. It takes the queue's next
     ready node, records its start in this checkout, marks it `in-progress`, and returns it
     whole, with its open comment threads, the notes that bear on it and those its title and why
     find, and the queue's entries it passed over and why. A loop
     takes only the user's queue, never ready work no one queued. Called again before the node
     is done, it returns the same node. With nothing queued to take, it says what everything
     waits on: tell the user, and stop.
     - **A done node with comments that want an answer comes back first,** as a round of them:
       next_task takes it again, starts it again here and marks it `in-progress`, and returns
       its threads and the steps that finish the round. Plan the round as a node, and put those
       steps in the plan: the fix is committed as a `git commit --fixup` of the node's commit,
       its `Reef-Resolves` trailer naming each thread it answers, and squashed in with the
       `git rebase --autosquash` next_task names, unless a remote holds that commit already.
     - **Reply in each thread the fix answers before the commit that names it,** with
       `mcp__reef__reply`: what changed and where, and the answer to any question it asks. The
       trailer resolves the thread but writes nothing in it, and git's output says which thread
       it resolved with no reply since the user's last comment: reply there then.
     - **Answer a thread that needs no change** with `mcp__reef__resolve`, saying how, or ask
       its writer with `mcp__reef__reply`, which leaves it waiting on them. Both write as
       Claude, so a thread whose last word is yours never calls for another round.
  2. **Plan it in plan mode:** read its docs and needs in plan mode, and the notes next_task
     listed that matter (`mcp__reef__notes` with `name`), and search what else the project knows
     about it (`mcp__reef__search`) before planning. reef's hooks put the
     session in plan mode as next_task hands a node out; if it isn't, enter it (EnterPlanMode).
     Until its plan goes up for approval, reef refuses the node's writes outside plan mode, Bash
     and edits included, saying so. End the plan with the steps next_task gives for finishing
     it, the commit among them: approving the plan may clear the context, leaving the plan
     alone.
     - **Unless next_task says to work it in auto mode.** A user who prefers auto mode
       (`reef preference set mode auto`, for everything or for a project or a plan) has each
       node they take worked with no plan: reef's hooks put the session in auto mode instead,
       and hold nothing back. Read its docs and needs, ask what you need to, and do it, finishing
       with next_task's steps. Never enter plan mode for such a node, unless the user asks.
  3. **Ask what the plan needs answered** (AskUserQuestion), and exit plan mode (ExitPlanMode) for
     the user's approval. A node worked in auto mode has no plan to approve.
  4. **Implement it, and finish it** as section 5 says: its status, its criteria, the commit.
  5. **End the turn once it is committed, with no background task left running,** rather than
     taking the next node in the same context. A background shell or monitor still running
     keeps Claude Code busy, so reef can't clear the session: stop each with TaskStop first, or
     wait for it. If one runs as the node's turn ends, Stop holds the turn open once, naming
     each, so they can be stopped. The Stop hook (`reef hook stop`) then names the next node,
     or a round of a done node's comments, or says the loop is paused or nothing queued is
     ready. In a zellij or tmux pane, reef itself types `/clear` and asks for the next node once
     Claude is idle and the input box is empty. With nothing queued, it waits outside Claude,
     typing nothing, until a node is queued, then does the same. Elsewhere, the user types
     `/clear` and `next`. After a paused node's end, or once reef stepped aside, which `reef
     loop ls` says the reason for, the user's `! reef start` moves on the same way. Either way,
     the next node starts in a fresh context, with next_task again. When a
     `! reef start` or `! reef take` says reef asks for a node, answer it in a line and leave
     the node to the turn reef types.
- **A loop started wider than one node works a group** (`! reef start --width 2`):
  - **In the loop's own session,** next_task takes the group. Work only its first node, in this
    checkout. Each other node of the group, a *member*, gets a session of its own in its own
    worktree. In zellij or tmux reef opens a pane for each, running `claude -w <ID>`. Elsewhere
    the user runs that, or `! reef join <ID>` in a Claude session already open.
  - **In a member's session,** call next_task as above: it returns that member's node, started
    in its worktree already. After a `! reef join`, first enter the worktree it names with
    EnterWorktree (its `path`), then call next_task. Work and commit in that worktree only.
  - **Once a node is done and the rest of its group isn't,** Stop says what the group waits on:
    end the turn. A member's session can be closed then. The Stop that finds the whole group
    done clears the loop's own pane, whichever session it ran in.
  - **A member that never gets a session, or is blocked, keeps its group waiting.** Letting go of
    it is the user's call: say so, and that `reef loop release <ID>` lets go of it, so the group
    ends without it and any loop may take it again.
  - **After the group's clear, next_task may ask for each member's branch to be merged**
    (`git merge reef/<ID>`). Merge each into the loop's checkout, resolving any conflict as the
    repo's own instructions say, then call next_task again for the next group.
- **Search what is known before planning,** and before reading page by page: a past session
  may have found the trap you are about to walk into. `search` ranks the plan's nodes, page
  sections, design choices, session decisions and notes, its project's and yours, by BM25 fused
  with meaning, so a question worded unlike its answer still finds it, each hit led by the link
  `get`, a page or `notes` opens. `all_plans` reaches every plan's. For an exact name, path or
  error text, which search's stemmed words can't find, `grep` matches the same line by line as
  ripgrep does, each line led by its link.
- **Before starting work, read its node** by id with `get`. Read its `needs`, its group, and
  its `docs` page (`reef page get <PATH>`, or the repo's file at that path): they say what the
  work is gated on and how it was meant to be done.

## 2. Before starting: draw the work

If the work has no node, add one.

- **How:** put its YAML. YAML with no `# version:` line is a new node. To change a node, put
  back what `get` printed, edited, keeping its `# version:` line. A put over a version since
  changed is refused as stale: get it again and redo the edit. A put that adds a problem writes
  nothing and gives check's messages: fix them and put again. With the CLI, write the YAML to a
  scratch file outside the repo, never into it.
- **Where:** a node of its own naming its group in `group:`. A new group can be put with its
  members inline in its `nodes:`, each of which goes in as a node of its own. Don't make up a
  design page just to have something to link: with no page, leave out `docs`.
- **Which group:** adding work to a group whose members are all done reopens it, and everything
  that needs that group waits again. Do that only when the work really gates what comes after;
  otherwise put it in the open group that comes next, or a new group.
- **`id`:** unique across the whole plan. Follow its existing scheme (look at sibling ids, e.g.
  `C38`, `X4`, `M8`).
- **`kind`:** what kind of work it is. `feature`, `issue`, `optimization`, `spike`, `question` and
  `milestone` are numbered from the id's digits; `refactor`, `docs` and `chore` are not. Leave it
  out for work that is none of them. [reference.md](reference.md) says what each is for.
- **`title`:** short. A numbered node's title is its name alone (`The skill for central reef`),
  since its kind carries the number. Any other keeps the id prefix the plan uses (a refactor's
  `C55 The canvas in native Dioxus`).
- **`needs`:** only what directly gates it. Skip an arrow a longer path already implies.
  Naming a group means all of it. Never name the node's own group.
- **`helps` and `optional: true`:** for work that helps but does not gate.
- **`docs`:** a page's path from the repo's root, such as `design/feed-loop.md#the-skill`.
  The plan's own pages lie over its project's, which every plan reads (`--scope project`), and
  both over the repo's files at their paths (`reef page ls` lists the two). Add a
  `#heading` anchor only if the page holds more than this work, and only one that exists. The
  sidebar shows that section, and takes the design choices from its "Design choices" section,
  or write `decisions`.
- **Screenshots and casts:** a node's text draws one of its attachments as
  `![alt](attach:<name>)`: a PNG or JPEG inline, an asciinema cast played in place. Attach it
  first (`mcp__reef__attach`), since a name the node lacks is a problem. Use one to show what a
  behavior looks like now, beside the why.
- **Links:** in a body or a page, `node:<ID>` (`node:M6#rows` for a heading of its body) links a
  node, rather than a path to a file.
- **`description`:** always write `why` and `what`, even when the node links a doc. Check
  refuses work that has neither written nor found in its doc, and a doc's opening paragraph
  rarely says either plainly. One or two plain sentences each, about 30 words at most:
  - `why`: the problem or gap. What is slow, wrong, missing or unknown without this work, or for
    a spike, what the plan can't decide until it is answered.
  - `what`: what will be true or possible once it is done. The outcome, not the steps.
  - Name the specific thing (the shard's loop, a scan's page), never "improves performance".
  - `details` holds anything longer. Write only what is known: no invented figures.
- **`acceptance`:** write the criteria now, before the code: how will it be known to be done?
  One per line, each `unit`, `integration`, `performance` or `feature`. Add `test:` with the
  test's path once the test exists.
- **Performance targets before there are figures:** check requires a criterion's `metric` to
  be a metric in `performance` that has figures. So until the work is measured, write the target
  as text only, naming the metric's key: `perf: "A repeated scan answers in at most 2 ms (repeat-scan-ms)"`.
  Add `metric:` and `at-most:`/`at-least:` in the change that records the figures (step 4).
- **`status`:** leave it `todo` (the default) while the work is only planned.
- **A node's body** is the markdown after a node file's frontmatter, which YAML alone keeps.
  To change it, `reef node get <ID> --md` prints the node as a file, its `# version:` line
  inside the frontmatter, and `reef node put <FILE>` of that file writes the body too.

## 3. While working

- **When the code starts,** run `reef take <ID> --here` in the checkout where it happens. It
  records the node's start, so its changes are captured as its own, and marks it
  `in-progress`. Always pass `--here`: without it, `reef take` in a session starts a loop. Where
  that can't run, set `in-progress` with `status`. A node `next_task` took is started already.
- **Run the tests with `reef test [ARGS]`, never `cargo test [ARGS]`.** It runs `cargo test`
  with the same arguments, `--` and libtest's after it included, its output and exit code
  cargo's, and tells central reef how far they have got on the node this checkout is on.
  `reef claude install` allows it, so it asks nothing where `cargo test` would. Where nothing
  answers, it says so once and the tests run as they would have. A plan names it for the tests
  it runs, since the session that does the plan may have only the plan to go on. Where the
  project runs its tests with cargo-nextest, `reef test --nextest [ARGS]` runs
  `cargo nextest run [ARGS]` the same way.
- A decision that adds, moves or drops work changes the plan when the decision is made: add the
  node, change its `needs`, or ask the user to remove it.
- Split a node when only part of it waits on something.
- New work found along the way (a bug, a follow-up) gets its own node, not a note in a body.
- A node that belongs in another plan of the project, such as a general fix taken up on another
  branch, moves with `reef node move <ID>... --to <plan>`, its work and comments with it. Needs
  stay within a plan, so name the whole subtree of needs, or its group, to move it at once.
- Use status `blocked` when it is stuck, and say on what in its `details`.

## 4. When benchmarks are run

Record the figures in the node's `performance` key, by a put: `before` and `after` for each
metric, as a number or `[median, lo, hi]`, with `better: higher|lower`. Give the same `key` to
the same metric on other nodes so a group can draw its trend. A sweep uses
`points: [[x, before, after], ...]`. Say how they were measured in `note` (what, how many
rounds, on what), and name the two sides with `labels` when "Before"/"After" says too little.
Never invent figures: only write what was measured. Then turn any text-only performance
criterion into one with `metric` (the metric's `key`, or its `name`) and its
`at-most`/`at-least` target, so whether it is met is derived.

## 5. When finishing

In the same change that finishes the work:

- `status` `done` on the node. Never set a status on a group: a group is done when its members
  are, and "ready" is derived from `needs`.
- A commit that answers a comment thread names it in a `Reef-Resolves: <N>` trailer, which
  resolves the thread once the commit is captured. Reply in the thread first, with
  `mcp__reef__reply`, saying what changed and where and answering any question it asks, since
  the trailer writes nothing in it. That goes for a thread left on a node while it is worked as
  much as for a round's.
- **Sections tied to code the node changed are brought in step before the commit.**
  `reef link changed` lists each note, page section and repo doc section whose `code:` tie
  watches an item the node's diff changed, and that wasn't edited or confirmed since: edit each
  that no longer holds, and confirm each that does with the command it names. A change to a
  fn's body or a comment alone lists none, unless a tie watches the body. In a loop, Stop holds
  the node's turn once, naming any left; what is still left after that stays flagged for people.
- Each acceptance criterion gets `met` or `unmet` with `accept`, numbered from 1 in the order
  its `acceptance` lists them, and the test that checks it. Leave a performance criterion with
  a `metric` and `at-least`/`at-most` alone: its status is derived from the `after` figure.
- A criterion a screenshot or a cast shows met, such as one a browser check took or a cast of
  the command run, takes it as evidence: `accept`'s `attach`, by the file's path from the repo's
  root, attaches it and names it in the criterion's `evidence`, which its sidebar shows.
- If the result moved later work (it unblocked, dropped or added something), update those nodes.
- If what was built differs from what was planned, update `description.what` to say what it does.
- What the work taught goes where section 6 says, before the commit: project knowledge as a
  note, `promote: true` where it outlives the plan, and per-machine facts in Claude's memory.
- If the repo keeps an export of the plan as a book, its own instructions say how to write it.

## 6. Keeping what was learned

reef holds what every session and user of the project shares, and Claude Code's memory what
holds on one machine. A session starts with the index of the notes its plan reads, a line each,
and next_task hands each node the notes that bear on it, so a note put now reaches the next
session that needs it.

- **Project knowledge is a note in reef.** Whatever any session in any checkout would want: a
  trap and its way round (`gotcha`), how to run or check something (`recipe`), what trying
  something found (`finding`), a choice made outside any page (`decision`), a pointer to an
  outside resource (`reference`), how the user wants work done (`feedback`). Put it with
  `mcp__reef__note` (`reef note put <FILE>`), its keys as [reference.md](reference.md) says:
  one fact, a one-line `description`, and a body saying why it holds and how to apply it.
- **Link what it bears on.** next_task hands a note to each node it links (`node:<ID>`), whose
  docs it links (a page, with or without a heading), or whose text names a repo path it links.
  So link the node it was learned on, and the pages, files or directories it is about.
- **Tie it to the code it describes** with a `code:<file>::<item>` link, in a note's `links:` or
  a page section's text, so a change to that item can be told from it; a put stamps each and
  refuses one that names no item, naming the closest ([reference.md](reference.md)).
- **Accept the ties your new text asks for.** Once a node's notes and doc edits are written,
  `reef link suggest` offers a tie for each name in backticks among them that resolves to
  exactly one item, or to several of which the node changed one, each with the
  `reef link accept` that writes the link and stamps it. Accept those whose section describes
  the item, and leave the rest: an offer left alone is forgotten. `reef link suggest <PLACE>`
  reads one page, doc, section or `note:<NAME>` whole.
- **`promote: true` marks what outlives the plan.** A note so marked goes to the project when
  the plan's branch merges, for every plan after it. Leave it out of what only this plan's work
  needs. The user's own ways, across every project, are kept as theirs with `scope: mine`.
- **Search first.** Before putting a note, search for one that says it already
  (`mcp__reef__search`), and update that one, read with `mcp__reef__notes` and put back with its
  `# version:` line, rather than add a twin. A note found wrong is put right or taken out.
- **A note marked stale may no longer hold.** A repo path it links changed or went since it was
  written, or the code a `code:` tie names changed, went or moved, as its `stale` mark or
  `# stale:` lines say. Check what it says against the path or the item before relying on it,
  then confirm it (`mcp__reef__note` with `confirm`) if it holds, or put it right, which stamps
  it anew either way. A tie whose item moved names its new place: link that instead.
- **A section flagged in `reef link ls` or `check`** ties code that changed since it was stamped.
  Read it against the item, then `reef link confirm <path>#<anchor>` if it holds, or edit the
  section, which stamps it again.
- **Per-machine facts stay in Claude's memory.** What holds only on this machine, such as its
  paths, ports, tunnels, disk, the binaries installed on it or where its credentials live,
  belongs in Claude Code's auto-memory, not in reef, where other machines would read it as true.
- **Memories already kept are brought in.** `reef note import <DIR>` lists what a folder of
  Claude Code's memories would put as notes, and `--apply` puts them as one batch. Bring in the
  project knowledge, then take those files out of the memory folder and its `MEMORY.md`, so only
  per-machine facts stay there.
- **Work found is a node, never a note.** A note says what is so; a bug or a follow-up gets a
  node of its own (section 3).

## 7. Always check

Every write is checked against the whole plan, and one that would add a problem is refused. Run
`check` after a round of edits anyway, and fix every problem it lists before you finish: unknown
ids, cycles, a node that needs its own group, duplicate ids, doc links to missing files or
headings, work with no `why` or `what`, and malformed `description`, `acceptance` or
`performance`.

## Don't

- Don't edit a book `reef export` wrote, by hand: the next export writes over it.
- Don't remove a node. There is no tool for it, and `reef node rm` is the user's to run.
- Don't strike or delete a finished node: mark it done, so the plan shows what was done.
- Don't draw the plan as a mermaid flowchart; add nodes, and a ```reef fence in a body or page.
