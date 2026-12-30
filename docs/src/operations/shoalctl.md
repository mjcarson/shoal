# shoalctl

`shoalctl` is a terminal UI for querying a Shoal database, built on [ratatui]. Since
[F63](../features/shoaladm.md) it is one installed binary: run in the project that defines a
`#[shoal::db]` struct, it builds the UI for that schema, installs it under `~/.local/shoal/bin`
and opens it, with no subcommand to type. Deploying and operating a cluster is
[shoaladm](shoaladm.md)'s job, which used to be this program's `cluster` commands.

~~Because Shoal's schema is a compile-time construct, **shoalctl cannot be a standalone binary** —
it is a library you compile against your schema.~~ The schema is still a compile-time
construct, and the UI is still built against it; the difference is who builds it.

## Running it

```bash
cd my-database          # a project with `#[shoal::db] pub struct MyDb`
shoalctl                # builds my-database-MyDb-ctl once, then opens it
shoalctl -i lab.yml     # a deployed cluster, connected to as its admin
shoalctl --addr 10.0.0.1:12000   # a node, connected to as nobody
shoalctl --addr 10.0.0.1:12000 --user admin --ca ca.pem   # logged in to over TLS, its password asked for
shoalctl --read-only    # any of them, with every write refused
shoalctl --theme nord   # any of them, in one of its themes
shoalctl resume         # the tabs an earlier session had, picked from a list, with none of them run
shoalctl -e 'SCAN COUNT(*) FROM Movie'   # no UI: the answer on stdout
shoalctl -f nightly.shql                 # a file of statements, or stdin for `-`
```

With nothing named it opens the inventory the operator is working with - `inventory.yml` in
the project, else `default_inventory` in `~/.config/shoal/config.yaml`
([shoaladm](shoaladm.md#the-config)) - and `127.0.0.1:12000` when there is none, which is what
every program built against `shoalctl::run` did before it had a command line. Run from a
directory that is not a project it opens the UI a previous build installed for the cluster the
inventory names, and says so.

## Logging in to an address

An inventory says how its cluster is logged in to. Since 2026-12-24 a node named by `--addr` can be logged in to as well, by the UI and by
[a script](#running-a-script), in every program that opens the UI:

| Argument | What it does |
| --- | --- |
| `--user <NAME>` | Logs in as this user. Without it the session is nobody's |
| `--ca <PEM>` | Connects over TLS, trusting the certificates this file's authority signed. Without it nothing is encrypted |
| `--server-name <NAME>` | The name the certificate is for, where that is not the address. Only with `--ca` |

- **Each goes with `--addr` alone.** Beside an inventory, or with neither, it is refused by name.
- **There is no flag for a password**, since a flag shows in the process list. It is read from `SHOAL_PASSWORD`, and asked for on the terminal
  where that is not set or is empty ([`password`](code:shoalctl/src/password.rs::password)). Nothing typed is shown, and `Ctrl-c` gives up.
- **The question is on stderr and its answer comes from the terminal**, so `-f -` can read a script from a pipe and `-e` can write to
  one while a password is typed. With no terminal and no variable the login is refused, naming the variable.
- **A connection that is refused says what would let it**: `it asks for a login: name a user with --user`, or that it was hung up on, as a
  node that serves TLS does, and to name its authority with `--ca`. The process exits 1.

```bash
SHOAL_PASSWORD="$(pass show shoal/admin)" shoalctl --addr 10.0.0.1:12000 --user admin -e 'SCAN COUNT(*) FROM Movie'
```

## What the session is connected to

Since 2026-12-24 the right end of the status bar says so, in every tab ([`Link`](code:shoalctl/src/link.rs::Link)):

```text
 NORMAL                                      10.0.0.1:12000 as admin  TLS  wire 29  schema c1c9ea6e
 NORMAL                          10.0.0.1:12000 lost 4s ago, redialling: connection refused
 NORMAL                                                         10.0.0.1:12000 back after 4s
```

- **It is what the handshake settled**, not what was asked for: `as nobody` where the node asked for no login, whichever user was named, and
  `no TLS` where nothing is encrypted. A node in no cluster says `standalone` where another says its wire.
- **A narrow terminal drops the schema, then the wire.** [A selection's summary](#a-selected-columns-summary) goes before it while the
  connection is up. A lost one keeps its room.
- **A lost connection is said within a second, with no query running**, and dialled again each second until the node answers. The next
  query is answered with nothing restarted. That it is back is said for ten seconds.
- **Nothing is sent again.** A query that was running as the node went fails, and is yours to run again.
- **A refusal only a person can mend is dialled every 30 s**: a login, a certificate or a schema the node does not take.
- **It is told by the connections closing.** A host that loses its power, or a cable, closes none, so that is said only once the
  connection gives up on it. A server that exits inside a process that lives on leaves its connections open too
  ([item 62](../appendix/known-issues.md#62-a-server-that-has-exited-leaves-its-client-connections-open)).

## Running a script

Since 2026-12-24 `-e` and `-f` run statements with no UI, for a shell script, cron or CI
([`script::run`](code:shoalctl/src/script.rs::run)). Every program that opens the UI takes them, the TMDB loader's `tui` too:

```bash
shoalctl -e 'SELECT * FROM Movie WHERE id = 603' > matrix.csv
shoalctl -e 'SCAN Movie LIMIT 10; SCAN COUNT(*) FROM Movie'
generate | shoalctl --format ndjson -f - | jq .title
```

| Argument | What it does |
| --- | --- |
| `-e`, `--execute <STATEMENTS>` | Runs these, a `;` between each. It may be given more than once |
| `-f`, `--file <FILE>` | Runs a file's, or stdin's for `-`. Not with `-e` |
| `--format <FORMAT>` | `table`, `csv`, `json` or `ndjson`. If not given, a table to a terminal and CSV to anything else |
| `--skip-bad-rows` | An [`IMPORT`](#importing-rows) sends the rows it can read, rather than refusing the file. It holds in the UI too |

- **Every statement is parsed before any is sent**, and before a node is connected to. A mistyped word on the last line refuses the file,
  naming that line, with nothing written.
- **It stops at the first statement that fails**, and what ran before that stays done: a file is no transaction. The process exits 1 (2 for
  arguments that make no sense), having said where, why and which:

  ```text
  nightly.shql:5: the insert was refused, RowExists: a row exists where none was expected
      INSERT INTO Movie (id, title, ..
  ```

  A `SELECT` that finds no row is no failure. An `UPDATE` or a `DELETE` of a row that is not there is one, as in the UI.
- **stdout has results alone.** What each write did, `inserted one row into Movie`, and every failure are on stderr.
- **Results follow one another**, each with its own line of names in CSV and its own array in JSON. One that fails part way has its rows so
  far, and a JSON array left open. Values are written as [an export's](#exporting-rows) are.
- **A scan of any length is written as it is read.** A table's columns are as wide as its first 1,000 rows need, and a wider value after
  those pushes out its own line. If what reads stdout goes away, as `head` does, the script stops, sends nothing more, and exits 1 without a word.
- **A write is sent with no preview**, since naming it is what a second `Enter` is. A [read-only session](#a-session-that-may-not-write)
  refuses a script that holds any write, before any of it is sent.
- **`--` begins a comment** that runs to the end of its line, outside a string. That is a script's alone: [SHQL](../api/shql.md) has none.
- **A [`WATCH`](#watching-a-query) is refused**, since a script runs each statement once.

- **A [`SET`](#how-a-session-reads) holds for what is after it.** The config's settings hold from the start.
- **An [`IMPORT`](#importing-rows) is a statement here too.** Its file is read with the script, so one that cannot be imported refuses the
  script before anything is sent. One of whose rows a node refused any fails, once every row was tried.

`SOURCE <file>` runs such a file [in the UI](#running-a-file-in-the-ui).

## Compiling it for your schema by hand

A program with commands of its own, or one built by something other than `shoalctl`, writes the
per-schema entry point itself: one line, no runtime dependency of its own.

```rust
// no `use shoal::tables::…` and no `use shoal::storage::…` — see below
#[shoal::db(client)]
pub struct Tmdb {
    pub movies: PersistentUnsortedTable<Movie, FileSystem>,
    pub movies_by_keyword: PersistentSortedTable<MoviesByKeyword, FileSystem>,
}

fn main() -> shoalctl::Result<()> {
    shoalctl::cli::main_blocking::<TmdbClient>()
}
```

`shoalctl::run(Arc<Shoal<S>>)` is still there for a program that builds its own client - with
a pool of another size, say, which the command line does not take - and `shoalctl::cli::run::<S>(&project, TuiArgs)`
for one that takes the UI as a subcommand beside others, as the TMDB dataset loader does with
its `tui` ([F54](../features/tmdb-dataset-deployment.md)).

```toml
[dependencies]
shoal = { version = "0.1.0", default-features = false, features = ["shql-complete"] }
shoalctl = { version = "0.1.0" }
rkyv = "0.8"
deepsize2 = "0.1"
```

**shoalctl links no storage engine.** It has no shard, no partitions and no storage, and until
[F15](../features/client-server-split.md) it compiled all three anyway — a terminal UI that pulled
in glommio, and therefore io_uring, and therefore Linux. `cargo tree -p shoalctl` now contains
neither glommio nor io_uring, and its manifest has no `shoal-core` line. It depends on
`shoaladm` for the cluster tab's model, for connecting to a deployed cluster as its admin, and
for building itself from a project; that crate links no engine either.

That is what `#[shoal::db(client)]` and `default-features = false` are doing above. The schema is
otherwise identical to a server's, with one asymmetry: **the table and storage types are named in
field position only and must never be imported.** The macro reads `PersistentUnsortedTable` and
`FileSystem` for their names and discards them, because it does not emit the struct — so they
never reach type resolution, while a `use` of either would fail against a `shoal` built without
its `server` feature.

`shoalctl/examples/tmdbctl.rs` is the worked example; run it with:

```bash
cargo run --example tmdbctl --release
```

~~The schema definition must be *duplicated* from wherever your server defines it — `tmdbctl.rs`
restates the entire `Movie` and `MoviesByKeyword` definitions that `shoal/examples/tmdb.rs`
already contains.~~ Since [F51](../features/cluster-deployment.md) `tmdbctl.rs` and its server
half `shoal/examples/tmdb_node.rs` `include!` one tables file, `shoalctl/examples/tmdb/tables.rs`,
and each writes only its own `#[shoal::db]` struct - the one line that differs between the
halves. Two copies can still drift wherever a schema is written twice; the hello refuses a
client whose schema fingerprint differs from the server's, so a drift is a refused connection
rather than responses that fail validation. `shoal/examples/tmdb.rs` is a tour with a smaller
movie and is not this schema. A program `shoalctl` builds from a project has no second copy at
all: the node and the UI are built from the one struct.

## Entry point

```rust
pub async fn run<S>(shoal: Arc<Shoal<S>>) -> color_eyre::Result<()>
```

`shoalctl/src/lib.rs`

`run` installs `color_eyre`, initialises the terminal, asks it [which images it draws](#images), enables mouse capture, runs
the app, and restores the terminal on the way out. The question comes before anything else reads the terminal's input, since
its answers arrive there. The restore happens before the error
is propagated, so a failure does not leave the terminal in raw mode.

The `where` clause is 20 lines of rkyv bounds, repeated verbatim on
`run_app` and on `cli::main` — a good illustration of the ergonomic cost of
the generic-over-schema approach.

## The cluster commands

~~`cluster` deploys a cluster of the program's schema from an inventory, over keyless ssh with
passwordless sudo on every host ([F51](../features/cluster-deployment.md)).~~ Since
[F63](../features/shoaladm.md) every one of them is [shoaladm](shoaladm.md)'s, without the
`cluster` prefix: `shoaladm deploy`, `shoaladm bootstrap`, `shoaladm upgrade` and the rest.
The cluster tab below is still here, and is the same model those commands wait on.

## Architecture

```
   crossterm EventStream            background query tasks
            │                                │
            │ AppEvent::Terminal             │ AppEvent::QueryResult
            └────────────┬───────────────────┘
                         ▼
                  kanal channel
                         │
                         ▼
                    App::start          ── the event loop
                         │
              ┌──────────┴──────────┐
              ▼                     ▼
         handle_event          render(frame)
                                     │
                    ┌────────────┬───┴────────┬────────────────┐
                    ▼            ▼            ▼                ▼
                tab bar      query bar    error box    ratatui-hypertile panes
                          └── completion                ├── a tab per pane
                                 menu                       │      └── content
                                                            └── the schema's sidebar
```

The tab bar, query bar, error box, and status bar are fixed chrome laid out by `App::render`;
hypertile only tiles the content panes. The query bar is *not* one of those panes — it is sized
to its query, one row of text until the query has a second line or is long enough to wrap, and hypertile splits
proportionally rather than to content. It sits directly under the tab bar so the completion menu
has room to drop down under the cursor. The error box sits under the query bar and is sized to
its message, which is **zero rows** whenever there is no error, so the layout on the ordinary
path is exactly what it would be without it.

```rust
pub enum AppEvent<S: QuerySupport> {
    Terminal(Event),
    Tick,
    QueryResult { tab_id: Uuid, alive: Arc<AtomicBool>, table: String, result: QueryResult<S> },
    ScanPage { tab_id: Uuid, alive: Arc<AtomicBool>, rows: Result<Vec<Vec<String>>, String>, done: bool },
    BucketPage { tab_id: Uuid, alive: Arc<AtomicBool>, objects: Result<Vec<ListedObject>, String>, state: ListingState },
    Previewed { tab_id: Uuid, sent: Uuid, outcome: Result<Previewed, String> },
    Drawn { tab_id: Uuid, sent: Uuid, outcome: Result<images::Drawn, String> },
    Gathered { tab_id: Uuid, sent: Uuid, outcome: Result<uploads::Gathered, String> },
    Transferred { id: Uuid, outcome: Result<(), String> },
    ClusterFrame { tab_id: Uuid, model: Result<cluster::ClusterModel, String> },
    Stats { tab_id: Uuid, answer: Result<StatsModel, String> },
    Followed { tab_id: Uuid, op: Uuid, record: Result<FollowedRecord, String> },
    EditOutcome { tab_id: Uuid, round: Uuid, row: u64, outcome: EditOutcome },
    InsertOutcome { tab_id: Uuid, sent: Uuid, outcome: EditOutcome },
    DeleteOutcome { tab_id: Uuid, round: Uuid, row: u64, outcome: Result<(), String> },
    AdminOutcome { tab_id: Uuid, outcome: Result<Vec<String>, String>, follow: Option<(Uuid, cluster::Follow)> },
    ScriptRead { tab_id: Uuid, alive: Arc<AtomicBool>, read: Result<Sourced, String> },
    ScriptEnded { tab_id: Uuid, alive: Arc<AtomicBool>, ended: Result<(), String> },
    SessionsRead { sent: Uuid, read: Result<resume::Read, String> },
    SessionClaimed { claimed: Result<resume::Claimed, String> },
    TypingPaused { tab_id: Uuid },
}
```

`shoalctl/src/lib.rs`

Terminal input, query results and the cluster tab's frames and outcomes arrive on one channel, so the UI never blocks on a query.
Queries run as background tokio tasks and post results back tagged with the tab's `Uuid`, and with the query's own
flag, so an answer to a query the tab has since replaced is dropped. While one runs, the rows before it stay up under
~~`Results (reading Movie...)`~~ `Results (reading Movie... ⠙ 3.2s)`. `Tick` is sent only while something runs, to
[draw that time again](#what-a-tab-is-running) or the progress of a [download](#downloading-objects), an [upload](#uploading-objects), a [delete of objects](#deleting-objects) or an [export](#exporting-rows), while [the log](#the-log) is on screen, whose lines come with no event, until kitty has [painted an image](#images), or while a [notice](#notices) is up. `TypingPaused` is sent
once after the keys of a query box stop, to [judge what was typed](#a-mistake-marked-as-it-is-typed). A panic in a task is shown as its tab's error, and its report is [logged](#the-log), and printed once the UI exits
(`shoalctl/src/tasks.rs`).

Panes are managed by `ratatui-hypertile`, ~~giving a tiling layout with multiple independent
query tabs~~. There was one content pane until 2026-12-24, and there are [any number](#results-side-by-side) since. The layout is the window's
and not a tab's: each content pane shows one tab, a tab is in one pane at most, and the active tab is the focused pane's.

## Settings

The UI's own settings are the `shoalctl` section of the config file it shares with
[shoaladm](shoaladm.md#the-config), `~/.config/shoal/config.yaml`. The file, the section and everything in it are optional:

```yaml
default_inventory: /home/me/my-database/inventory.yml
shoalctl:
  keys:
    preset: vim                    # or plain
    bindings:
      grid:
        select_row: [x, V]         # in place of every key the preset gives this action here
      normal:
        quit: []                   # no key at all
  inventories:
    prod:                          # the cluster's name, as its inventory gives it
      keys: {preset: plain}
      read_only: true              # every write refused
      level: quorum                # how its statements are read until a SET says otherwise
      deadline: 30s
    lab:
      accent: yellow               # what a session that can write is marked in
      log_level: debug             # how much of what the client does is logged
      tab_emoji: false             # no animal beside a tab's name
      history: 0                   # none of the queries run kept on disk, and no session
  theme: gruvbox-dark              # what every cluster is drawn in, one of those built in or of your own
  sessions: {keep: 20, max_age: 30d}   # the newest 20 to resume, none older than a month
```

| Setting | What it is |
| --- | --- |
| `keys.preset` | The [keys](#keys) to start from, `vim` if absent |
| `keys.bindings` | A context, an action in it, and the keys that action has there |
| `read_only` | Whether every write is [refused](#a-session-that-may-not-write), `false` if absent |
| `accent` | The colour a session that can write is marked in: a name such as `yellow`, `#rrggbb`, or an index of the terminal's 256. The [theme](#themes)'s own if absent, magenta in `dark`, and drawn nowhere in a read-only session |
| `theme` | The [theme](#themes) the UI is drawn in, `dark` if absent: one that is built in, or [one of your own](#a-theme-of-your-own). `--theme` is over it |
| `log_level` | How much is [logged](#the-log): `off`, `error`, `warn`, `info`, `debug` or `trace`. `info` if absent |
| `tab_emoji` | Whether a query tab has an [emoji](#tab-names) beside its name, `true` if absent |
| `clipboard_limit` | The most bytes the terminal is sent to [copy a selection](#copying-to-the-clipboard), 100,000 if absent. `0` copies nothing |
| `history` | How many of the [queries run](#the-query-history) are kept, the oldest let go of first. 10,000 if absent, and `0` keeps none on disk, nor any session |
| `sessions.keep`, `sessions.max_age` | How many [sessions](#resuming-a-session) are kept, 100 if absent and none for `0`, and for how long after one changed last: `36h`, `30d`, or as long as there is room if absent. An entry of `inventories` may give either alone |
| `level`, `page`, `copies`, `deadline`, `node` | [How a session reads](#how-a-session-reads) until a `SET` says otherwise, each with the values its `SET` takes; but for `page`, `default` lifts the section's for one cluster. A `node` that is no member stops shoalctl, naming those that are |
| `inventories` | Any of the settings above, for one cluster |

**A binding goes from the action to its keys.** The contexts are named [below](#keys), and the actions in `actions!` in
`shoalctl/src/keymap.rs`. A key given to one action is taken from the preset's other. Two of your own on one key, or one that
begins the other, are refused.

**An entry of `inventories` is laid over the section, action by action.** Above, `prod` starts from the plain preset and
still selects a row with `x` and `V`. An entry is found by the `name` in the cluster's inventory file, so it holds
wherever that file is. **A name that is no cluster's matches nothing, and is not reported**: the config cannot know every
inventory. `--addr` names no cluster, so a UI opened with it, or with nothing naming a cluster, has the section's own
settings.

**The whole section is checked before anything is connected to**, the entries of other clusters too. An unknown key or a
value that means nothing stops the UI, naming it and the file:

```text
Error: /home/me/.config/shoal/config.yaml has a setting shoalctl cannot take

Caused by:
    shoalctl: unknown field `kyes`, expected `keys` or `inventories` at line 1 column 12
```

`shoaladm` carries the section without reading it, so a mistake there stops no command of its own. `shoalctl::run` reads
no config either: a program with a client of its own passes [`Settings`](code:shoalctl/src/settings.rs::Settings), the log it started
with [`log::start`](code:shoalctl/src/log.rs::start), the [`History`](code:shoalctl/src/history.rs::History) it opened, the
[`Files`](code:shoalctl/src/saved.rs::Files) of [its saved queries](#saved-queries) and the
[`Sessions`](code:shoalctl/src/resume.rs::Sessions) [before it](#resuming-a-session) to `shoalctl::run_with`, with
the [`Session`](code:shoalctl/src/session.rs::Session) that [`Session::open`](code:shoalctl/src/session.rs::Session::open) made of its client.

What the UI keeps between runs is under `~/.local/state/shoal` (`$XDG_STATE_HOME/shoal` when that is set).
~~Nothing is written there yet, and the directory is not made until something is.~~ Since 2026-12-22 its [log](#the-log) is, and
since 2026-12-23 [the queries run](#the-query-history) and [those you saved](#saved-queries), and since 2026-12-24
[the sessions](#resuming-a-session).

## Themes

Since 2026-12-24 the UI is drawn in one of ten themes ([`Builtin`](code:shoalctl/src/theme/builtin.rs::Builtin)), or in [one of your own](#a-theme-of-your-own):

| Theme | What it is |
| --- | --- |
| `dark` | The default, and the colours the UI always had: the terminal's own sixteen and a few greys, on the terminal's own background |
| `light` | Dark on white |
| `high-contrast` | White on black, every colour of text at 7 to 1 or more |
| `catppuccin-mocha`, `catppuccin-latte` | [Catppuccin](https://github.com/catppuccin/palette)'s, dark and light |
| `gruvbox-dark`, `gruvbox-light` | [Gruvbox](https://github.com/morhetz/gruvbox)'s |
| `nord`, `dracula`, `one-dark` | [Nord](https://github.com/nordtheme/nord)'s, [Dracula](https://github.com/dracula/dracula-theme)'s and Atom's One Dark |

- **Three ways to choose one, the later over the earlier**: `theme` in the [settings](#settings), for every cluster or for one;
  `--theme <NAME>`; and `Space a`. A name that is no theme's stops shoalctl before it connects, naming ~~the ten~~ those there are, your own among them.
- **`Space a` lists them, and each is drawn as the cursor comes to it**, over every pane. Typing searches the list. `Enter` keeps the theme for
  this session, and anything else that closes the list puts back the one there was. Nothing is written to the config.
- **Every theme but `dark` paints its own background**, so a light one is light on a dark terminal. [The stats tab](#the-stats-tab), which
  `shoaladm` draws in the terminal's sixteen, is drawn in the theme's own sixteen.
- **A palette's colour too faint to read on its background is moved towards the text until it can be.** Text is at 4.5 to 1 on what is behind
  it and everything else at 3 to 1, held by a test. `dark` is held to its text alone, since its colours are the terminal's.
- **[`accent`](#settings) is over every theme**, so a cluster marked in red is red in all of them.

**A theme is drawn in as many colours as the terminal has** ([`Depth`](code:shoalctl/src/theme/depth.rs::Depth)), told by the environment:

| The environment | Drawn in |
| --- | --- |
| `NO_COLOR` set to anything but nothing | No colour. The cursor, a chosen entry and a badge are bold and reversed, a selection is reversed, and the border with the keys is bold |
| `COLORTERM` with `truecolor` or `24bit`, or a `TERM` that ends in `-direct` | The theme's own |
| `256color` in either | The nearest of the 240 a user does not redefine |
| anything else | The nearest of the sixteen, but that text is never one colour with what is behind it, nor a chosen entry red |

With sixteen colours most palettes come near one another, and `dark` is the one made for them.

What only a colour tells apart, such as the parts of a JSON object's preview, is not told apart under `NO_COLOR`, and an [image](#images) in half
blocks is refused, being nothing else.

### A theme of your own

Since 2026-12-24 a file in `~/.config/shoal/themes/` (`$XDG_CONFIG_HOME/shoal/themes/` when that is set) is a theme of its name, chosen as any other is
([`Themes`](code:shoalctl/src/theme/own.rs::Themes)). It names a built-in theme to start from and the roles it changes, and every other role is as that theme has it.
`prod.yaml`:

```yaml
extends: nord            # a built-in theme, dark if absent
roles:
  border: "#bf616a"      # "#rrggbb", in quotes
  header: yellow         # one of the terminal's sixteen, by name
  bar: 208               # or one of its 256, by index
```

With `theme: prod` in the entry of `inventories` for a cluster, that cluster alone is drawn in it.

- **A save is drawn within a second**, in every tab, with nothing pressed. The files are looked at twice a second, and read only when one changed.
- **A mistake costs its own role alone.** A role or a colour that is misspelt leaves that role as the theme extended has it, and the rest of the file is taken.
- **Every mistake is shown.** A [notice](#notices) says what is wrong with the theme in use, and stays until the file is right or you put it away. `Space j` opens the list,
  which has a line for each mistake under the theme the cursor is on, up to four. [The log](#the-log) has them all.
- **A file with nothing to draw is drawn as it was last**, or in `dark` if it was never right: one that is no YAML, extends no built-in theme, is empty or is gone.
  It stops no start. Only a name with no file does.
- **A colour that begins with `#` is written in quotes**, since YAML reads the rest of the line after a bare one as a comment.
- **A built-in theme's name is not yours to take.** `nord.yaml` is listed with that said, and `nord` is the built-in one. A theme extends a built-in one alone, not another file.
- **Your colours are drawn as you wrote them**, brought to the terminal's depth but not moved to be read, as a built-in palette's are. `accent` is over a `writes` of yours.
- Files end in `.yaml` or `.yml`. One whose name begins with a dot is left alone.

| Roles | What they colour |
| --- | --- |
| `background`, `text`, `muted` | What is behind everything, what is read, and what is said beside it: a hint, a type, a count |
| `focus`, `border` | The border of what has the keys, and of what has not |
| `overlay`, `overlay_border` | Behind the keys that could come next and the completions, and the border of those keys and of a menu |
| `header`, `null` | The name of a column or a field, and a value there is none of |
| `cursor`, `on_cursor` | Behind the cell, row or entry the cursor is on, and the text there |
| `selection`, `on_selection` | Behind a selected cell, and a null or a hint on one |
| `chosen`, `match`, `keys` | Behind the chosen entry of an open list, the letters that matched, and a key that could come next |
| `error`, `warning`, `success` | What failed, what is to be looked at, and what went as it was to |
| `typed` | A value being typed, and the border of a box that asks for one |
| `normal_mode`, `insert_mode`, `on_badge` | Behind each mode's name, and the text of it and of the tab that is shown |
| `active_tab`, `other_tab`, `new_tab` | Behind the name of the tab that is shown, of each other, and the button that opens one |
| `setting`, `transfer`, `writes` | What a `SET` left, the transfers that run, and what marks a session that can write |
| `changed`, `trail`, `differs` | A cell a watched query changed, the bars of what it was, and a cell not in the result compared with |
| `staged`, `refused` | An edit that has not landed, and one that was refused |
| `marked`, `directory`, `characters` | A marked object, a directory of a bucket, and the characters beside an object's bytes |
| `bar` | The bars of a histogram |
| `json_key`, `json_text`, `json_number`, `json_literal` | The parts of a JSON object's preview |
| `partition_key`, `sort_key`, `filter` | ~~Nothing yet~~ A field by its role, [in the query](#the-query-in-colour) and in [the line under it](#what-a-query-may-say) |
| `keyword`, `value`, `punctuation` | The words of SHQL in a query, its literals, and its operators, brackets and separators |
| `unknown` | A word in a query where a field is to be named, that the table has no field of |

## Tab names

Since 2026-12-26 a query tab is named after the table or bucket it last ran a query against ([F187](../features/tab-names.md)). One that ran nothing is `New query`.

- **`Space ,` or a double click on a tab names it yourself**, whatever kind of tab it is. That name stays through every later query. Keeping an empty one goes back
  to the default, which the prompt names.
- **A [saved query](#saved-queries)'s name counts as one you gave**, so the tab it opens keeps it until you change it.
- **A query that is refused, or a write that is only previewed, renames nothing**, nor does a `SET` or a `SOURCE`.
- **The animal tells tabs of one table apart.** No two open tabs share one while another is free. [`tab_emoji: false`](#settings) turns them off.

While a tab is named:

| Key | Action |
| --- | --- |
| `Enter` | Keep the name |
| `Esc` / `Ctrl-c` | Leave the name as it was |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete in it, as in the query box |

## What a tab is running

Since 2026-12-22 a tab waiting for an answer, an aggregate's total or a scan's page says so in the title of its results,
with a spinner and how long it has waited. Its label in the tab bar has the spinner too, so a tab left running in the
background is seen. What ends there [raises a notice](#notices):

```text
┌Results (scanning MovieByKeyword... ⠹ 2.2s)───────────
```

**`Ctrl-c` cancels it**, from the query box, the results or insert mode ([`Tab::cancel`](code:shoalctl/src/components/tab.rs::Tab::cancel)). An open
completion menu takes the first `Ctrl-c` to close. It never quits, and ~~does nothing in a tab that runs nothing~~ in a tab that
runs nothing it cancels the latest [download](#downloading-objects) or [export](#exporting-rows), or does nothing if there is none.

- **The node stops too.** The task that waits is ended where it is ([`ScanView::stop`](code:shoalctl/src/components/tab.rs::ScanView::stop)), which drops its query or its scan, and
  the client sends a `Cancel` for each query and page still owed ([F75](../features/client-cancel.md)). Closing the tab
  and running another query in it do the same. Before this they were noticed only between a scan's pages, so a `SELECT`, an
  aggregate or a page in flight ran to its end.
- **What it handed out stays.** A cancelled scan keeps its rows, under `Results (the scan was cancelled after 1.2s)`. Rows
  of the query before are said to be stale, ~~and a cancelled aggregate shows no total~~ and a cancelled aggregate keeps [the total it
  had got to](#an-aggregates-running-total), said to be partial, since 2026-12-23. One cancelled before its first page shows none.
- **A scan waiting for you is not running.** One whose next page has not been asked for shows no spinner, and the time is of
  the page being waited for, not of the whole scan. `Ctrl-c` still ends it.
- **An object being read is cancelled first**, ~~and the listing of its bucket by the next `Ctrl-c`~~ then the latest
  [download](#downloading-objects), [upload](#uploading-objects) or [delete](#deleting-objects), then the listing of its bucket, a `Ctrl-c` each
  ([Previewing an object](#previewing-an-object)).
- **A [watched query](#watching-a-query) is stopped by it too**, between two runs or during one, its rows left up.
- **An export is cancelled before the scan it is of**, if that scan is only waiting for you. A page being waited for is
  cancelled first.
- **A cluster tab's operation is not cancelled.** It is a write, and a cancel never stops a write.
- **Nor is an `INSERT`, `UPDATE` or `DELETE`.** `Ctrl-c` stops waiting for it and says it may still be applied. A write
  already entered is sent even if its tab is closed, and until it answers `Enter` is refused. The same goes for
  [edits being sent](#editing-a-cell), which are kept, and for [a row being inserted and rows being
  deleted](#inserting-and-deleting-rows), whose form and rows are.

The time is drawn again every 100 ms while any tab runs something, and an idle UI draws nothing.

## Notices

Since 2026-12-24 work that ends in a tab no pane shows raises a notice in the bottom right corner, naming the tab by its place and its [name](#tab-names)
([`Notices`](code:shoalctl/src/notices.rs::Notices)):

```text
┌ 1 · 🐟 Movie ────────────────────────────────────────┐
│✓ SCAN COUNT(*) FROM Movie                            │
│  150,000 rows in 192ms                               │
└──────────────────────────────────────────────────────┘
┌ 2 · 🐢 Movie ────────────────────────────────────────┐
│… SCAN Movie                                          │
│  1,000 rows so far, more to read                     │
└──────────────────────────────────── space j opens it ┘
```

| Mark | Colour | What it says |
| --- | --- | --- |
| `✓` | Green | It ran to its end |
| `…` | Yellow | It stopped before its end and waits for you: a `SCAN` or a `LIST` whose first rows are in, with more to read |
| `✗` | Red | It failed, and the first line of why |

- **`Space j`, or a click on a notice, goes to its tab.** The key goes to the newest, then to the one before it. A cell half typed that
  cannot be staged keeps the keys, and the notice stays up.
- **It fades after 8 s, and the tab keeps its mark** and colour in the tab bar until it is shown. `Space j` with no notice up goes to the tab marked last.
- **Showing the tab by any way puts both away.** A tab shown in any pane raises none, whichever pane has the keys.
- **Every end counts, however short the work was**: a query, a write, a round of edits or of deletes, a download, an upload, an export, a delete of objects and a
  cluster operation. An operation that is followed ends once its record is done, and has failed if that says so.
- **What you stopped raises none**, and neither do the later runs of a [watched query](#watching-a-query): its first answer is its end.
- **A tab has one notice**, the newest, and the newest three are drawn. A small screen draws none, and the marks still show.
- **A transfer whose tab was closed raises one too**, with `(closed)` after the tab's name. Opening it only puts it away.
- **Files gathered for an upload raise none**, since they stop at a preview before anything is sent.
- **What is wrong with [your theme's file](#a-theme-of-your-own) raises one that does not fade**, and that opens the list of the themes. While it is up, a sixel or iTerm2
  [image](#images) is not drawn, as under any notice.

## The log

Since 2026-12-22 what the client has to say, a dead connection or a refused frame among it, goes in
`~/.local/state/shoal/shoalctl.log` (`$XDG_STATE_HOME/shoal/shoalctl.log` when that is set). It was said to nobody before
([item 69](../appendix/resolved/benchmark-tracing.md#the-second-half-shoalctl-logged-nothing)), and a node that died looked like
a query that hung. `Space l` opens the latest of it in a tab:

```text
┌Log (/home/me/.local/state/shoal/shoalctl.log)─────────────────────────────────────────────────────
│2026-12-22T19:05:23.378586Z ERROR shoal_client::client: msg="a connection to the server stopped be
```

- **The newest line is last**, and the tab follows it. Scrolled up, it stays on the lines it shows and its title says how
  many are newer; scrolled back to the end, it follows again. The keys and the wheel that scroll text scroll it.
- **It has no query box**, and there is one log tab: `Space l` anywhere goes to it.
- **It shows this session's latest 5,000 lines.** The file has every session's, each line under the id of its process.
- **The file is put aside at 8 MiB**, as `shoalctl.log.1`, in place of the one put aside before it. It is readable by you
  alone, since an error can quote a query.
- **`log_level` is the client's and the UI's.** The crates they use are logged only where they warn. `debug` adds each
  retry, refused endpoint and cancel. An event is under the spans it happened in, and no span is exported.
- **Logging never holds up the UI, nor stops it opening.** The file is written on a thread of its own. Where it cannot be
  written, the tab says why in its title and shows the lines all the same.
- **A program that installed a `tracing` subscriber of its own keeps it**, and the tab says so: a process has one.

A panic in a task is logged as it happens, as well as printed once the UI exits. `shoalctl/src/log.rs`

## Editing a query

Since 2026-12-23 the query box holds a query of several lines, moves and deletes by word, undoes an edit, and hands the query to the
user's own editor:

- **`Ctrl-g` opens the query in an editor**, `$VISUAL`, or else `$EDITOR`, or else `vi`
  ([`Editor`](code:shoalctl/src/editor.rs::Editor)). It is run by a shell, so `code --wait` works, and one that does not wait hands the query
  back unchanged. What it saves is put in the box as it exits, with the menu closed, and **is never run**: `Enter` is still the user's
  to press. An editor that fails, as `:cq` has vim do, leaves the query as it was and says so under it.
- **The query is in a file only its user can read**, in the temporary directory, for as long as the editor runs.
- **shoalctl draws nothing while the editor runs.** What its tabs run goes on, and is shown after. A `Ctrl-c` there is the editor's alone.
- **`Alt-Enter` or `Ctrl-j` starts a line, and `Enter` runs the query** wherever the cursor is. `Shift-Enter` is not bound, since most
  terminals send it as `Enter`. SHQL reads a line break as it does a space. The box grows to ten rows, then scrolls with the cursor.
- **`Up` and `Down` move between lines first**, and are [the history's](#the-query-history) from the first and the last. An open menu
  takes them before either, so close it with `Esc` to move. `Home` and `End` go to the ends of the line.
- **A paste keeps its line breaks**, and runs nothing.
- **A word is letters, digits and `_`**, and what is between two is moved over, or deleted, with the word past it.
- **`Ctrl-z` undoes and `Ctrl-y` does it again**, up to 200 steps for each tab
  ([`Undo`](code:shoalctl/src/components/tab/undo.rs::Undo)). A word typed is one step. So is a paste, a suggestion taken, what an editor left,
  clearing the box, and any run of steps through the history. Either forgets a previewed write, as any edit does.

A cluster tab's line is one operation: it takes no line break and opens no editor. The other places text is typed, such as a cell or a
search, have none of these keys.

**What reads the terminal is stopped before the editor starts** ([`App::hand_over`](code:shoalctl/src/app.rs::App::hand_over)): it reads
on a thread of its own, which would take the editor's keys. It was driven by hand on jove on 2026-12-23 in tmux, with vim, nano, no
editor named and a script that was interrupted. It has not been driven outside tmux, nor with an editor that opens a window of its own.

## The query history

Since 2026-12-23 every query run is kept, for each inventory, with when it ran and how it ended
([`History`](code:shoalctl/src/history.rs::History)). `Up` in an empty query box puts the last one in it, and `Ctrl-r` searches them:

```text
┌ History (1 found) ───────────────────────────────────────────────────────────┐
│search: scnfilmdune                                                           │
│SCAN Film WHERE title = 'Dune 7'                      just now  1+ rows       │
│ran just now, stopped after 0.1s, 1 row                                       │
└──────────────────────────────────────────────────────────────────────────────┘
```

- **What is kept is what was run from the query box**, whether it was typed or [the sidebar](#the-schemas-sidebar) or
  [a cell](#from-a-value-to-a-query) wrote it there. A statement that did not parse is not, nor is a write that was only previewed or
  that a read-only session refused. A cluster tab's operations are not, nor is a write made in the grid or the form, which has no text.
- **`Up` and `Down` are the history's when the box is empty, holds a query of it that was not edited, or has no menu open.** While a
  query is typed under an open menu they are the menu's, as before. In a query of several lines they [move between them](#editing-a-query) first. `Down` past the newest puts back what the box held. Queries that
  read the same are stepped over as one.
- **`Ctrl-r` matches as the completion menu does**: the letters in order and not together, a lowercase one in either case, the best
  match first and then the newest. No character is an operator, so a quote finds a quote. Each query is listed once, as it ran last.
  `Enter` puts the one under the cursor in the query box and never runs it. `Esc` leaves the box as it was.
- **A query is listed with its rows**, or with `failed`, `stopped`, or `not known` for a write that was no longer waited for and
  for one whose session was killed. `40+ rows` is a scan that was left or cancelled before its end. The last line has the time it
  took, which leaves out the time a scan waited for you, and why a failed one failed. A total's rows are those it counts.
- **An inventory's is found by its cluster's name**, as [its settings](#settings) are, in
  `~/.local/state/shoal/history/clusters/<name>.jsonl`. A node named by `--addr`, or by nothing, has its address's, under
  `history/addresses/`.
- **The file holds the values your writes held**, so it is readable by you alone. `history: 0` keeps nothing on disk for a
  cluster, and the session's own queries are still stepped through and searched.
- **The newest 10,000 are kept**, or as many as `history` says. The file is shortened as it is opened, so a long session may leave
  it longer until the next.
- **Two sessions of one cluster share its file and lose none of each other's queries.** Each sees the other's once it is
  opened again.
- **Keeping it never holds up the UI.** The file is written on a thread of its own, and one that cannot be read or written is
  said in the search's title and in [the log](#the-log). `shoalctl::run`, which reads no config, keeps none past its exit.

A key of a search over 10,000 queries took at most 3.3 ms, and opening their file 5.1 ms, in a release build on jove, one run each
(`the_time_a_search_takes` in `shoalctl/tests/history.rs`).

## Saved queries

Since 2026-12-23 a query is saved under a name, to your own list or to the project's, and run from there
([`Files`](code:shoalctl/src/saved.rs::Files)). `Ctrl-s` in the query box saves what it holds, and `Ctrl-o` lists every one, as
`Space g` does outside the box:

```text
┌ Saved queries (3 found) ─────────────────────────────────────────────────────┐
│search:                                                                       │
│first five   SCAN Movie LIMIT 5                                        project│
│by director  SCAN Movie WHERE director = 'Villeneuve'          broken  project│
│drop one     DELETE FROM Movie WHERE id = 1                            project│
│broken, and will not run: Unknown field 'director'. Valid fields are: ["title…│
└──────────────────────────────────────────────────────────────────────────────┘
```

- **`Enter` runs the one under the cursor**, in the tab that is open if nothing would be lost there and else in a new one, which has
  the query's name. **A write is only previewed**, and takes a second `Enter`, as one typed does; a read-only session refuses it.
  `Tab` puts the query in the box and runs nothing.
- **One the schema can no longer be asked is `broken`**, with why on the last line, and `Enter` does not run it. It is judged by the
  parse that the query box makes ([`Statement`](code:shoalctl/src/components/tab/statement.rs::Statement)), so what is broken is what the
  box would refuse. `Tab` still puts it in the box, to be mended.
- **The search is [the history's](#the-query-history)**, over the name and the query together.
- **Your own are kept for each inventory**, as the history is, in `~/.local/state/shoal/queries/clusters/<name>.yml`, or under
  `queries/addresses/` for a node named by its address. You alone may read them.
- **The project's are in `queries.yml`, beside `inventory.yml`**: in the directory `--project` names, or else the current one. It is
  one file for every cluster of the project, to be committed. `Tab` in the prompt switches to it. A directory with no `queries.yml`,
  `inventory.yml` or `Cargo.toml` is not taken for a project, so nothing is saved there.
- **Each entry is `name: query`**, and the file may be written by hand:

  ```yaml
  # what we look at first
  dune: SCAN Movie WHERE title = 'Dune'
  ```

  Saving and deleting change that entry's lines alone, so comments and the order stay. A file laid out otherwise, as `{a: ..}` on one
  line, is read, but is not changed: shoalctl says to edit it by hand. A name is one line of at most 120 bytes.
- **What is lost is asked about first.** A name that is taken shows the query it has, and a second `Enter` replaces it. `Ctrl-d`
  deletes on its second press. Neither touches an entry that somebody changed since you were shown it.
- **A query that does not parse is not saved**, and the box says why. A read-only session may save, since nothing is sent to the
  cluster.
- **The files are read each time the list is opened**, so what a `git pull` brought is there. They are read and written off the UI's
  loop. One that cannot be read is said in the list's title, and the other's queries are still listed.
- `shoalctl::run`, which reads no config, has no saved queries.

## Resuming a session

Since 2026-12-24 the tabs a session has are kept, and opened again by `shoalctl resume` ([`Sessions`](code:shoalctl/src/resume.rs::Sessions)).
**None of their queries is run by it.** shoalctl by itself still starts with one empty tab.

```bash
shoalctl resume               # pick one from a list, the one changed last first
shoalctl resume 343c2ce3      # that one, by its id or the start of it
shoalctl -i lab.yml resume    # another cluster's; the flags may follow `resume` too
```

```text
┌ Sessions (2 found) ───────────────────────────────────────────────────────────────────────────┐
│search:                                                                                        │
│SELECT * FROM Movie WHERE id = 603  · 4 tabs in 2 panes: Movie, MovieByKeyword            5m ago│
│SCAN COUNT(*) FROM Movie  · the monthly count                                     open     2d ago│
│4 tabs in 2 panes: Movie, MovieByKeyword, created 3h ago, id 343c2ce3                          │
│enter resumes it, running nothing, ctrl-e says what it is for, ctrl-d deletes it, esc goes on w…│
└───────────────────────────────────────────────────────────────────────────────────────────────┘
```

- **A session is named by the query that was open last**, and described by its tabs until you say what it is for with `Ctrl-e`. An
  empty description goes back to the one its tabs make. The search is over both.
- **What comes back** is each tab with its [name and its emoji](#tab-names), its query, the cursor in it and [how its rows were shown](#a-row-shown-whole), the order
  of the tabs, [the panes](#results-side-by-side) and [the sidebar](#the-schemas-sidebar) with their sizes. A tab says it was not run, and
  `Enter` in its query box runs it. A cluster tab, [the log](#the-log) and [the stats tab](#the-stats-tab) open again and read what they
  show, as they do when they are opened by hand.
- **What does not** is every row, a staged edit, [an undo](#editing-a-query), [a watch](#watching-a-query)'s runs, a pairing of two panes,
  and what a `SET` changed. A held copy comes back as the statement its rows answered.
- **It is written half a second after it changes, and as shoalctl exits**, on a thread of its own, so one that is killed or loses its
  terminal is kept too. A session in which nothing was typed is not kept. Exiting prints the command that resumes it.
- **One shoalctl has a session at a time.** One that is open elsewhere is marked `open`, and resuming it opens a copy, which has an id of its
  own once it changes. It is neither deleted nor described from elsewhere.
- **`Space u` lists them in a running UI.** Where nothing was typed yet, the one chosen is gone on with. Anywhere else its tabs are added
  after those open, whose panes, rows, edits and running queries stay as they are.
- **The newest 100 are kept for each inventory**, or as [`sessions`](#settings) says, in
  `~/.local/state/shoal/sessions/clusters/<name>.d/<id>.json`, or under `sessions/addresses/` for a node named by its address. Room is made
  as a new one is first written, and one that is open is never let go of. The files hold the values your queries held, so you alone may
  read them, and `history: 0` keeps none.
- **One that cannot be read is passed over** and said in [the log](#the-log), as is one a later shoalctl wrote.
- `resume` is refused with `-e` and `-f`, which open no UI, and an id that names no session, or several, is said before anything is
  connected to. `shoalctl::run`, which reads no config, keeps none.

## The palette

Since 2026-12-24 `Ctrl-k` opens a palette of everything there is to do or to open: every action with its keys, every table and
bucket, and [the saved queries](#saved-queries). Type some of the letters of one, in order, and `Enter` does or opens what is under
the cursor. `Space ?` opens it too, outside the query box:

```text
┌ Actions, tables and saved queries (2 found) ─────────────────────────────────┐
│find: exprow                                                                  │
│Export the rows, or the bucket's listing, to a file                E (grid)   │
│Close the explanation, or the chart on its own                     esc (stats)│
│enter does it, going to what is shown (`export`)                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

- **An action is done as its key would do it, where that key works**
  ([`Reach`](code:shoalctl/src/components/tab/palette.rs::Reach)). One that works where the palette was opened is just done. From the query
  box, the sidebar or insert mode, one of what is shown under it leaves that first, and one of the query box goes to the box first. The
  context of its keys is named beside them where it is not where you are, and the last line says where it goes, and the name that a
  [config](#settings) binds it by.
- **One that nothing here can be done to is listed last, faint**, and `Enter` leaves it be: the last line names the
  [contexts](#keys) it is of. While a cell, a row or a path is typed that is most of them, so none that would lose what is typed is done.
- **A table is scanned and a bucket browsed**, by the statements [the sidebar](#the-schemas-sidebar) opens them with
  ([`Sidebar::openings`](code:shoalctl/src/components/sidebar.rs::Sidebar::openings)), in the tab that is open if nothing would be lost there
  and else in a new one.
- **A saved query is found by its name alone**, since the letters of a long query are in nearly anything. It is run as its own list runs
  it: one that writes is only previewed, and one that no longer parses is not run. The files are read each time the palette is opened,
  and queries that come late never move the cursor off what it is on.
- An action whose every key there is another's, as `i` over rows edits a cell, is listed with the context its keys work in, and can
  still be done.

## How a session reads

`SET` chooses how the statements after it are read. It is shoalctl's own and never reaches a node:

| Statement | Values | What it holds for |
| --- | --- | --- |
| `SET LEVEL` | `ONE`, `QUORUM` | `SELECT`, `SCAN` and `LIST` |
| `SET PAGE` | 1 to 10,000 rows | A scan's pages, and an ordered scan's page of the view |
| `SET COPIES` | `FOLLOWERS`, `LEADERS`, `ANY` | Which copies a scan reads first |
| `SET DEADLINE` | `500ms`, `5s`, `2m` | A `SELECT` or a write in all, and each page of a scan |
| `SET NODE` | A member's address or id, or `ANY` | `SELECT`, writes, edits, scripts and imports |

`DEFAULT` puts any of them back, and `SET` alone shows all five. The status bar says what is set in every tab. A `SET` leaves the rows below
it, and a scan that is running, as they are. It lasts until shoalctl exits; the [config](#settings) says what a session begins with.

- **A deadline is each page's, never the whole scan's.** A scan runs as long as its pages come. A page still out at the deadline is cancelled
  there and then, and ends the scan. The time you take to scroll is no part of it.
- **A `SELECT` is given up on at its deadline and cancelled.** A write is told its deadline and still waited for, since one given up on may land
  all the same.
- **`SET NODE` sends everything to one member**, which forwards what it holds no copy for. It holds once that member is connected to, and what is
  sent before then goes as it did. A name that is no member's is refused with those that are.
- **A scan is refused while a node is set**, since it reads every member's copies. `SET NODE ANY` lifts it.
- **In a script a `SET` holds for the rest of that script**, a `SOURCE`d one's too, and never changes the session.
- **What it does not reach:** previewing and transferring objects, the sidebar's figures and the cluster tab. An import takes the node and not
  the deadline, having retries of its own, and the read back after an edit stays at `ONE`, held after its write.

## A session that may not write

Since 2026-12-22 a session is read-only when `--read-only` is given, or when its [settings](#settings) say `read_only: true`
for its cluster or for every one. Any other can write. An entry's `read_only: false` lifts the section's for that cluster,
but **no argument lifts what the config says**: the file is changed instead.

**A session that can write is marked.** Its mode badge, the rule over the status bar and the border of the results are in
its accent, magenta unless `accent` names another or the [theme](#themes) has one of its own. A read-only one is marked in none, and its status bar
says `READ-ONLY`.

**A read-only session refuses a write before it is previewed**, with nothing sent, and names the setting to change:

```text
this session is read-only, so the operation was not sent: `read_only` is set in /home/me/.config/shoal/config.yaml: shoalctl: inventories: prod
```

What the UI writes ~~today is a cluster tab's operations~~ is a cluster tab's operations and, since
[F188](../features/shql-writes.md), the query box's [`INSERT`, `UPDATE` and `DELETE`](#writing-rows), a [cell's
edits](#editing-a-cell), whose cells do not open in a read-only session, and [a row's insert and
deletes](#inserting-and-deleting-rows), whose form does not open in one either, and the [upload](#uploading-objects) and
[delete](#deleting-objects) of a bucket's objects, and a [script](#running-a-script) that holds any write, refused whole, and an [import](#importing-rows). Every operation that is previewed is refused, `backup` and
`repair <table> verify` among them. `status`, `grants`, `pools`, `devices`, `buckets` and `help` still answer.

**Every write is previewed on the first `Enter` and sent on the second.** One edited since is another write, and is
previewed in its turn. Every write goes through [`guard::enter`](code:shoalctl/src/guard.rs::enter), which holds both rules, but one that
`-e` or `-f` names, which has no `Enter` and is held to the first alone.
This guards against a mistake, and is no access control: what a principal may write is the cluster's
[grants](../features/authorization.md).

## Keys

Everything the UI does is an action with a name and a description ([`Action`](code:shoalctl/src/keymap.rs::actions)), and a
keymap ([`Keymap`](code:shoalctl/src/keymap.rs::Keymap)) binds keys to actions in each context. `shoalctl/src/keymap.rs` is
the only file that names a key.

**The context is where the key is pressed**, and several may hold at once, the innermost asked first:

- in the query box: `history` while it is empty or holds [a query run before](#the-query-history), `completion` while its menu is open, `preview` while an operation waits to be sent, then `query_box`;
- while the queries run are searched: `history_search` alone;
- while [the saved queries](#saved-queries) are listed: `saved` alone, and while one is given its name: `save_query` alone;
- while [the sessions](#resuming-a-session) are listed: `sessions` alone, and while one is said what it is for: `describe_session` alone;
- while [the themes](#themes) are listed: `themes` alone;
- while [a tab is named](#tab-names): `rename_tab` alone;
- while [the palette](#the-palette) is open: `palette` alone;
- while [every key is listed](#the-keys-that-work-where-the-cursor-is): `keys` alone, over any of these;
- while [the menu of a cell](#the-menu-of-a-cell) is open: `menu` alone;
- while a cell is edited: `cell_edit`;
- while a row to insert is filled in, outside the query box: `form`;
- while the path of a [download](#downloading-objects) is typed: `download`, of an [upload](#uploading-objects): `upload`, and of an [export](#exporting-rows): `export`;
- while the files of an upload are previewed: `upload_preview`, then `normal`;
- while the objects of a [delete](#deleting-objects) are previewed: `delete_preview`, then `normal`;
- while the edits, the deletes or the insert of a tab's rows are previewed: `edit_preview`, then `normal`;
- in [the schema's sidebar](#the-schemas-sidebar): `sidebar` alone, since every character is typed into its filter;
- in insert mode, outside the query box: `insert`;
- anywhere else: `grid` where the tab shows rows, `bucket` where it shows [a bucket's tree](#browsing-a-bucket), `cluster_tab` where it shows a cluster, `stats` where it shows [the cluster's figures](#the-stats-tab), `running` where it lists [what the cluster is running](#what-the-cluster-is-running) and `stop_preview` while a stop is previewed there, then `normal`;
- `sequence`, while a binding of more than one key waits for its next.

**A binding may take more than one key**, such as `Space q` or `g n`. Once its first is pressed, a window lists the keys that
could come next and what each does, drawn from the keymap~~, with the completion menu's under them~~. It waits as long as it
has to. `Esc` gives up on it, and a key that finishes no binding is dropped and does nothing.

### The keys that work where the cursor is

Since 2026-12-24 three things say which keys work, and each is drawn from the keymap, so a key you rebind is said as you bound it:

```text
─ i edit · v select · y copy · m menu · r whole row · s sort · space q query · ? keys ──────────────
 NORMAL                                                  127.0.0.1:12000 as admin  TLS  wire 29
```

- **The rule over the status bar names the few that matter where the cursor is** ([`Context::hints`](code:shoalctl/src/keymap.rs::Context::hints),
  [`App::hints`](code:shoalctl/src/app.rs::App::hints)). They are the innermost context's: the query box's, its open completion menu's, a preview's,
  the rows', a bucket's, the sidebar's, a list's that is open. A key another context takes there is not named, nor one that would do nothing, such as
  `i` on a cell that is locked or in a session that is read-only. In a narrow terminal whole hints are left out from the end, the one that lists
  every key last.
- **`Space`, or any key that begins a longer binding, lists every action a next key comes to**, and no other. ~~The completion menu's
  keys were under them, and did nothing there.~~ Where a line each is taller than the terminal they are in columns, a long description cut. Where
  there is still no room, the last line says how many are left out: they were cut off unsaid before.
- **`?` lists every key of every context**, those of where the cursor is first ([`KeyList`](code:shoalctl/src/components/tab/key_list.rs::KeyList)).
  A key that does nothing from there is muted. Typing searches what an action does, its name in the [config](#settings), its keys and its context.

**`F1` opens that list too, and does where `?` is typed as text**: in the query box, the sidebar, a form, a path, and over any list that is open, which is
as it was once this is closed. Some terminals keep `F1` for a help of their own. Bind `show_keys` to another key there, or choose it from [the palette](#the-palette).
In [the stats tab](#the-stats-tab) `?` explains the figures, as it does in `shoaladm stats`, and `F1` lists the keys.

While every key is listed:

| Key | Action |
| --- | --- |
| `Down` / `Ctrl-n`, `Up` / `Ctrl-p`, the wheel | Scroll |
| `PageDown` / `PageUp` | Scroll a screen |
| `Esc` / `Ctrl-c` / `F1`, a click | Close it |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete in what is searched for, as in the query box |

### The presets

There are two presets, and **vim is the one a UI starts with**. ~~`shoalctl` reads no keys from its config yet, so only a
program that builds its own [`App`] can choose the other or change a key.~~ Since 2026-12-22 the config's
[settings](#settings) choose the preset and change its keys; a program that builds its own [`App`](code:shoalctl/src/app.rs::App) gives it
the keys with `App::with_keymap`.

Outside the query box:

| Vim | Plain | Action |
| --- | --- | --- |
| `h` `j` `k` `l` / arrows | arrows | Move the cursor over an answer's cells, or scroll text ([below](#the-grid)) |
| `g n` / `g p` | `Ctrl-PageDown` / `Ctrl-PageUp` | Next or previous tab, wrapping around. `g n` and `g p` are Helix's |
| `n` / `+` / `=` | `Ctrl-t` | Open a new tab |
| `-` | `Ctrl-w` | Close the tab, and shoalctl with its last |
| `i` | `Insert` | Enter insert mode, where no key does anything yet but `Esc`. ~~Anywhere outside the query box~~ Where no rows are shown: over rows, `i` [edits a cell](#editing-a-cell) |
| `o` | `Ctrl-n` | [Fill in a new row](#inserting-and-deleting-rows) |
| `[` / `]` | `[` / `]` | Shrink or grow the focused content pane by 5%, once [the sidebar](#the-schemas-sidebar) or [another pane](#results-side-by-side) is beside it |
| `Ctrl-w v` / `Ctrl-w s` | `Space \|` / `Space -` | [Hold a copy of these rows](#results-side-by-side) in a pane beside this one, or under it |
| `Ctrl-w w` / `Ctrl-w W` | `F6` / `Shift-F6` | Go to the next pane, or the previous |
| `Ctrl-w q` | `Space k` | Close the pane, its tab kept |
| `Tab` | `Tab` | Go to [the schema's sidebar](#the-schemas-sidebar), showing it if it is hidden |
| `Ctrl-c` | `Ctrl-c` | Cancel [what the tab is running](#what-a-tab-is-running), in insert mode too |
| `q` | `Ctrl-q` | Quit, once any [upload](#uploading-objects) has cleaned up. Again, quit at once |
| `Space q` | `Space q` | Focus the query box |
| `Space w` | `Space w` | Clear the query box |
| `Space t` | `Space t` | Open a new tab |
| `Space p` | `Space p` | Close the tab |
| `Space ,` | `Space ,` | [Name the tab](#tab-names) |
| `Space c` | `Space c` | Open a cluster tab ([below](#the-cluster-tab)) |
| `Space l` | `Space l` | Go to [the log](#the-log), opening its tab if there is none |
| `Space L` | `Space L` | Move the tab's latency level on: each kind's default, critical, standard, bulk ([F173](../features/latency-levels-on-the-wire.md)) |
| `Space s` | `Space S` | Go to [the cluster's figures](#the-stats-tab), opening their tab if there is none. In plain, `Space s` sorts a bucket or [an answer's rows](#sorting-the-rows-loaded) |
| `Space o` | `Space O` | Go to [what the cluster is running](#what-the-cluster-is-running), opening its tab if there is none. In plain, `Space o` selects a column |
| `Space g` | `Space g` | List [the saved queries](#saved-queries) |
| `Space u` | `Space u` | List [the sessions kept](#resuming-a-session), to resume one |
| `Space a` | `Space a` | List [the themes](#themes), each drawn as the cursor comes to it |
| `Ctrl-k` / `Space ?` | `Ctrl-k` / `Space ?` | Open [the palette](#the-palette): any action, table, bucket or saved query. `Ctrl-k` opens it in the query box, the sidebar and whatever else is typed in too |
| `?` / `F1` | `?` / `F1` | List [every key](#the-keys-that-work-where-the-cursor-is). `F1` does in the query box and whatever else is typed in too |
| `Space j` | `Space j` | Go to the tab where work ended last, out of sight ([Notices](#notices)) |
| `Space b` | `Space b` | Show [the schema's sidebar](#the-schemas-sidebar) and go to it, or hide it |

~~`Space l`~~ `Space L` moves the level since ShoalCtlImprovements was put onto ScanSupport (2026-12-30), as `Space l` goes
to the log. The status bar shows the tab's level (`latency: default`, critical in red, bulk in grey). Every query the tab runs is
asked at it, a `SELECT` through `client.at(..)` and a scan, listing or ordered scan by its builder's `.latency(..)`; a
query's own `AT <level>` ([SHQL](../api/shql.md#a-latency-level-at)) wins over the tab's. Critical is refused by name
unless the principal holds `critical` on what the query names, and Standard on a scan or a listing unless it holds
`standard` or `critical` there ([Resolved #537](../appendix/resolved/standard-scans-granted.md)).

Over an answer's rows, these move the cursor further than a cell, or show a row whole:

| Vim | Plain | Action |
| --- | --- | --- |
| `Ctrl-f` / `PageDown` | `PageDown` | Down a screen |
| `Ctrl-b` / `PageUp` | `PageUp` | Up a screen |
| `r` / `R` | `Space i` / `Space x` | [Show the row whole](#a-row-shown-whole) beside the rows, or every row so |
| `H` | `Space h` | [Draw the column's values as a histogram](#a-columns-histogram) beside the rows |
| `t` | `Space n` | [Show where the row is held and the pages came from](#what-a-query-cost-and-where-it-went) beside the rows |
| `y` | `Space y` | [Copy](#copying-to-the-clipboard) what is selected, or the cell, to the clipboard as TSV |
| `s` | `Space s` | [Sort the rows loaded](#sorting-the-rows-loaded) by the cursor's column, then reverse them, then put them back |
| `D` | `Space =` | [Mark what differs](#results-side-by-side) from the pane left last, or stop |
| `T` | `Space T` | [Scroll together](#results-side-by-side) with the pane left last, or stop |
| `}` / `{` | `F7` / `Shift-F7` | Go to [the next difference](#results-side-by-side), or the one before |
| `W` | `Space W` | [Run these rows' query again every 2s](#watching-a-query), or stop |
| `m` | `Space m` | [List what can be done to the cell](#the-menu-of-a-cell) |
| `J` / `K` | `Alt-Down` / `Alt-Up` | Scroll what those show by half a screen |
| `E` | `Ctrl-e` | [Export the rows](#exporting-rows) to a file, or a bucket's listing over its tree |
| `G` / `g e` | `Ctrl-End` | To the last row held, asking a running scan for [its next page](#paging-a-scan) and going on to the end of that |
| `g g` | `Ctrl-Home` | To the first row held |

And these select. Vim's are Helix's ([`Grid::select`](code:shoalctl/src/components/tab/grid.rs::Grid::select)):

| Vim | Plain | Action |
| --- | --- | --- |
| `v` | `Space v` | Enter or leave select mode, where moving grows a block of cells |
| `x` | `Space r` | Select the row; again, the next row with it |
| `X` | `Space R` | Widen the selection to whole rows |
| `C` | `Space o` | Select the column; again, the next column with it. Helix selects no columns, so this is the nearest it has, its copy of a selection down the lines |
| `%` | `Ctrl-a` | Select every row held |
| `;` | `Space d` | Drop the selection to the cursor |
| `Alt-;` | `Space e` | Swap the end of the selection that moves |
| `Esc` | `Esc` | Leave select mode and drop the selection, or with none go back to [the cells alone](#a-row-shown-whole), then clear the [exports](#exporting-rows) that ended |

What is selected is [summed](#a-selected-columns-summary) in the status bar, and `y` (`Space y`) [copies it](#copying-to-the-clipboard) to the clipboard.

Over a bucket's tree the keys are [its own](#browsing-a-bucket), and so are those of [the stats tab](#the-stats-tab), [a download's path](#downloading-objects), [an export's](#exporting-rows)
and of [the schema's sidebar](#the-schemas-sidebar).

And these ask [the query a value implies](#from-a-value-to-a-query), in a tab of its own:

| Vim | Plain | Action |
| --- | --- | --- |
| `f f` | `Space f f` | Scan for the rows with this value of a filter field, or with none of any field where the cell is empty |
| `f c` | `Space f c` | Count the rows with this value of a filter field, those with none where the cell is empty, or those of this partition |
| `f h` | `Space f h` | Count the table's rows by this field's values, as [a histogram](#a-columns-histogram) |
| `f p` | `Space f p` | Read the partition with this key |
| `f n` | `Space f n` | Read the partition's rows after this one |
| `f o` | `Space f o` | Read on from this row in its table's declared order |

And these [edit](#editing-a-cell), [copy and delete](#inserting-and-deleting-rows):

| Vim | Plain | Action |
| --- | --- | --- |
| `i` / `Enter` | `Enter` / `F2` | Edit the cell under the cursor |
| `u` | `Ctrl-z` | Undo the last staged edit |
| `w` | `Ctrl-s` | Preview the staged edits; then `Enter` sends them, and `Esc` goes back to the rows |
| `O` | `Ctrl-d` | Fill in a new row from the one under the cursor |
| `d` | `Delete` | Preview deleting the selected rows; then `Enter` sends the deletes, and `Esc` goes back to the rows |

While a cell is edited, in both presets:

| Key | Action |
| --- | --- |
| `Enter` | Stage the value typed |
| `Esc` / `Ctrl-c` | Drop it |
| `Ctrl-n` | Stage no value, `null` |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

While a row is filled in, in both presets:

| Key | Action |
| --- | --- |
| `Tab` / `Down` | Next field |
| `Shift-Tab` / `Up` | Previous field |
| `Enter` | Preview the `INSERT`; then `Enter` sends it, and `Esc` goes back to the form |
| `Ctrl-n` | Give the field no value, `null` |
| `Ctrl-r` | Let the insert replace a row that has the key, or refuse to again |
| `Esc` / `Ctrl-c` | Drop the row, the second time in a row if anything was typed. While the insert is being sent, `Ctrl-c` stops waiting for it |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

In the query box, in both presets:

| Key | Action |
| --- | --- |
| `Enter` | Run the query, or preview a write or a cluster tab's operation, then send it |
| `Alt-Enter` / `Ctrl-j` | [Start a new line](#editing-a-query) |
| `Ctrl-g` | [Edit the query in your own editor](#editing-a-query) |
| `Left` / `Right` | Move in the query |
| `Home` / `End` | To the start or the end of the line |
| `Ctrl-Left` / `Alt-Left` / `Alt-b` | To the start of the word before |
| `Ctrl-Right` / `Alt-Right` / `Alt-f` | To the end of the word after |
| `Backspace` / `Delete` | Delete the character before or at the cursor |
| `Ctrl-w` / `Alt-Backspace` / `Ctrl-Backspace` | Delete back to the start of a word |
| `Alt-d` / `Alt-Delete` / `Ctrl-Delete` | Delete to the end of a word |
| `Ctrl-z` / `Ctrl-y` | Undo the last edit, or do it again |
| `Ctrl-Space` | Open the completion menu even with nothing typed |
| `Tab` | Put [the fix an error offers](#the-fix-an-error-offers) in the query. It does nothing where none is offered |
| `Up` / `Down` | The line above or below, then the [query run](#the-query-history) before or after, unless a query is being typed under an open menu |
| `Ctrl-r` | [Search the queries run](#the-query-history) |
| `Ctrl-o` | List [the saved queries](#saved-queries) |
| `Ctrl-s` | [Save the query](#saved-queries) under a name |
| `Ctrl-k` | Open [the palette](#the-palette) |
| `Ctrl-c` | Cancel [what the tab is running](#what-a-tab-is-running) |
| `Esc` | Forget a previewed write or operation, or else leave the query box |

And while the completion menu is open:

| Key | Action |
| --- | --- |
| `Tab` / `Down` / `Ctrl-n` | Next suggestion |
| `Shift-Tab` / `Up` / `Ctrl-p` | Previous suggestion |
| `Enter` | Accept the selected suggestion |
| `Esc` / `Ctrl-c` | Close the menu |

Over an empty box `Up` is [the history's](#the-query-history), and so is `Down` once a query of it is shown.

While the queries run are searched:

| Key | Action |
| --- | --- |
| `Down` / `Ctrl-n` / `Ctrl-r` | Next query found |
| `Up` / `Ctrl-p` | Previous query found |
| `Enter` | Put it in the query box, to be read and run from there |
| `Esc` / `Ctrl-c` | Close the search |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

While the saved queries are listed:

| Key | Action |
| --- | --- |
| `Down` / `Ctrl-n` | Next query found |
| `Up` / `Ctrl-p` | Previous query found |
| `Enter` | Run it, or preview it if it is a write |
| `Tab` | Put it in the query box |
| `Ctrl-d` | Delete it, the second time in a row |
| `Esc` / `Ctrl-c` | Close the list |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

While the sessions are listed:

| Key | Action |
| --- | --- |
| `Down` / `Ctrl-n` | Next session found |
| `Up` / `Ctrl-p` | Previous session found |
| `Enter` | Resume it, running nothing; while its description is typed, keep that |
| `Ctrl-e` | Say what it is for |
| `Ctrl-d` | Delete it, the second time in a row |
| `Esc` / `Ctrl-c` | Close the list; while a description is typed, leave the one there was |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

While the themes are listed:

| Key | Action |
| --- | --- |
| `Down` / `Ctrl-n` | Next theme found, drawn at once |
| `Up` / `Ctrl-p` | Previous theme found, drawn at once |
| `Enter` | Keep it for this session, unless its file has nothing to draw |
| `Esc` / `Ctrl-c` | Close the list, and go back to the theme there was |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

While the palette is open:

| Key | Action |
| --- | --- |
| `Down` / `Ctrl-n` | Next found |
| `Up` / `Ctrl-p` | Previous found |
| `Enter` | Do the action, or open the table, the bucket or the saved query |
| `Esc` / `Ctrl-c` | Close it |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

While the menu of a cell is open:

| Key | Action |
| --- | --- |
| `Down` / `Ctrl-n` / `j` | Next action |
| `Up` / `Ctrl-p` / `k` | Previous action |
| `Enter` | Do it |
| `Esc` / `Ctrl-c` | Close the menu |

While a query is given its name:

| Key | Action |
| --- | --- |
| `Enter` | Save it, the second time in a row if the name is taken |
| `Tab` | Switch between your own queries and the project's |
| `Esc` / `Ctrl-c` | Save nothing |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

~~The query box has to be out of focus for any of the results' keys: click the results to leave it.~~ Since 2026-12-22 `Esc`
leaves it too, once the menu is closed. Since then a letter pressed with `Ctrl` or `Alt` is no longer taken as the letter
alone: ~~`Ctrl-j` types no `j`, and moves nothing~~ ~~`Ctrl-k` types no `k`, and moves nothing~~ `Ctrl-l` types no `l`, and moves nothing. `Ctrl-j` starts
a line, and `Ctrl-k` opens [the palette](#the-palette).

`Enter` only submits the query when the menu is closed, so how a query gets run depends on where
it ends. `SELECT * FROM Movie WHERE id = 550` ends on a value that could be anything, which puts
nothing on offer, so the first `Enter` submits. ~~Type a trailing space and the menu comes back
with `AND`/`OR`/`LIMIT`/`;` — there, `Esc` then `Enter` runs it, or accept `;` and press `Enter`,
since a terminated query has nothing left to suggest.~~ Since 2026-12-25 a trailing space keeps the menu shut too, since [the
statement runs as it stands](#autocompletion): `Enter` runs it, and `Ctrl-Space` offers `AND`, `OR`, `LIMIT` and `;`.

~~Mouse clicks are captured and routed to panes (`app.rs:472`).~~ The mouse does what the next section says.

## The mouse

A click focuses the query box or a pane, picks a tab, and goes to a line of [the sidebar](#the-schemas-sidebar), and the wheel scrolls
what is under it. Since 2026-12-24 an answer's rows take it too ([`Grid::hit`](code:shoalctl/src/components/tab/grid.rs::Grid::hit)):

| Mouse | Over an answer's rows |
| --- | --- |
| Click a cell | Go to it. In select mode the selection grows to it, as a move's does |
| Click a row's number | Go to the row, in the column the cursor was in |
| Double click a cell | [Edit it](#editing-a-cell) |
| Right click a cell | Go to it and open [its menu](#the-menu-of-a-cell) |
| Click a column's name | [Sort the rows loaded](#sorting-the-rows-loaded) by it |
| Drag the line right of a column's name | Make the column wider or narrower |

- **With [several panes](#results-side-by-side) a click goes to the pane it is in**, then does there what it does. The wheel scrolls the pane
  under it and leaves the keys where they are.
- **It works on [rows a field a line](#a-row-shown-whole) and on the row shown whole beside the cells too**, where a click goes to the
  field. A histogram and a route have no cell to go to.
- **A click asks a scan for no page**, since it goes only to what is on the screen.
- **Clicking away from a cell being edited stages it**, as `Enter` does. If its field cannot hold what was typed, the cell stays open
  and says why, and the click does nothing else.
- **Two clicks are a double click where the second is at the place of the first within 0.4 s**, with nothing pressed between them. It is
  told by the place and not the cell, since the first may scroll a cut column into view under the pointer.
- **A column you drag keeps its width**, whatever values come after, from 3 up to what the pane has room for. That is past the 40 a
  column is given by itself. A new query's columns start over.
- **A double click on a tab [names it](#tab-names)**, since 2026-12-26.
- **A click on a [notice](#notices) goes to its tab**, unless a menu or an open list is over it.
- **What is drawn over the rows takes the click**: a preview, a form, an export's path, or an open list, which a click outside the box closes.

### The menu of a cell

A right click on a cell, or `m` (`Space m` in the plain preset), lists what can be done to it, each with the key that does it
without the menu ([`Tab::menu_actions`](code:shoalctl/src/components/tab.rs::Tab::menu_actions)). A click on one does it, and one anywhere else
only closes the menu.

**It lists only what fits**: [an edit](#editing-a-cell) for an update field, each [query a value implies](#from-a-value-to-a-query) for the
fields whose role it goes by, and a copy or a delete of a row that has its key. [A session that may not write](#a-session-that-may-not-write)
is offered no write. A key pressed without the menu still says why it cannot be done. It is
also where a selection is [copied](#copying-to-the-clipboard) as CSV, JSON or `INSERT`s, which have no keys.

A right click drops the selection to its cell. The key keeps it, so deleting from the menu it opens is of every row selected.

### Sorting the rows loaded

A click on a column's name sorts the rows by it, the least first. Another reverses them, and a third puts them back as they came. `s`
does the same to the cursor's column. The column is marked `▲` or `▼`, and the line under the rows says whose order it is
([`Sorted`](code:shoalctl/src/components/tab/sort.rs::Sorted)):

```text
#  │ id │ title  │ score ▼
3  │  7 │ Ronin  │     9
1  │  1 │ Heat   │   8.2
2  │  4 │ Alien  │ NULL
the rows loaded sorted here by score, descending · 3 rows so far, more as you move down
```

- **It is of the rows loaded, and not of the table.** It reads nothing. The least of a table is [an aggregate's](#an-aggregates-running-total)
  to find, and a table is read in an order only by its declared one.
- **A scan's next page is sorted in among the rows there are.** The cursor stays on its row, and that on its line of the screen where
  there are rows enough. A block or whole rows selected are dropped, and that is said, if other rows came between them.
- **Numbers sort by value, whole ones exactly**, and strings by their characters, capitals first. No value is last either way. Rows with the
  same value stay in the order they came in.
- **An edit, a delete and an answer still to come stay with their row**, since a row keeps its number and only its place changes. The number
  drawn beside a row is still its own, the one the menu's title and a refused write name it by. A row whose sorted value was changed goes where the new one is.
- **An [export](#exporting-rows) of the rows shown is in the order shown.** One that runs its query again is in the query's own order, and its
  prompt says so.
- Sorting 10,000 rows, the most a scan's grid keeps, took 0.8 ms, and a million of a `SELECT`'s 0.10 s by a number and 0.25 s by a string,
  one run each (a release build on jove, 2026-12-24). The UI waits for it.

## The cluster tab

Since [F50](../features/cluster-operations.md), `Space c` opens a tab that shows the cluster the
connection reached and takes the operations an operator runs on it (`shoaladm/src/cluster/`).
It polls six admin reads a second - `Members`, `Readiness`, `Replication`, `Plans`, `Backups`,
`Recoveries` - and draws one model from them. Since [F52](../features/cluster-stats.md) a node
whose `Members` frame lists `stats` in `admin_reads` is asked for a seventh, `Stats`; when the
node reached is not the control leader, ~~the tab dials the leader's advertised client address
as nobody (a read needs no principal) and asks there~~ the leader is asked over the connections the
tab's own client keeps to each node, signed in as it is
([Resolved #562](../appendix/resolved/cluster-tab-leader-signed-in.md)), and the tab draws every member's figures and the
open plans' pace under the model. Since [F64](../features/stats-tui.md) those figures name each
member by the hostname it reports, or by its id when it reports none; the tab has no deployment
record to name it by. A node from before F52 is never sent it, since it would close
the connection on a kind it cannot decode. Since [F82](../features/root-capacity.md) the `free`
column is a member's tightest storage root, and a `roots` section under the members lists each
root a member reports: its path, what is written there, the device it is on, its size, its free
bytes and the share used, which counts the filesystem's reserved blocks as used. Two roots on one
device show the same figures. Since [F83](../features/rack-and-zone-domains.md) a `rack` and a
`zone` column follow `host`, and `racks N` and `zones N` follow `hosts N` in the header, each only
once a member names that level, counted as the planner counts them. The example names neither:

```text
cluster 8e26… via daa5… at version 31
leader daa5…  voters 3  learners 0  up 3  hosts 1  tombstones 0
3 of 3 copies; writes admitted
wire activated 5  members speak 5..=5
this node: 6 groups, leading 2, lag 0 entries, installing 0, quarantined 0

member                               host         role    health   phase      inc    grace       free       held wire  client
daa5325b-…                           europa       voter   up       member       4        -    120.3GiB     1.2MiB    5  127.0.0.1:57715
…

roots                                path                         uses                       device         size       free  used
daa5325b-…                           /optane/shoal-tmdb           primary,latency            259:2      260.6GiB   246.5GiB    5%
daa5325b-…                           /hdd/shoal-tmdb              throughput                 8:1          5.5TiB     5.4TiB    1%
…
open plans
  875c6a8b-… remove Running 1/2 moved - blocked: tablet 0: every up member holds the set
```

The third line is the figure to read first: copies against the factor, who is missing, what is
under-replicated, and whether a default write is admitted right now.

The query bar is a command line on this tab. It takes `initialize <node> [<node>...]` (the
placement, once, in the order typed - [runbook 1](runbooks.md#1-bootstrap)), `decommission
<node>`, `remove <node> [replacement]`, `maintenance <node> on|off`, `rebalance`, `repair <table> [verify|repair]`,
`backup [table] <dir>`, `restore <dir>`, `restore-retry <op>`, `activate <wire>`, `status <op>`, `reload-tls`,
`grant <principal> <table|*> <read|write|read,write>`, `revoke <principal> <table|*> <privileges>`,
`grants` ([F77](../features/authorization.md)) and `help`. The first `Enter` on a mutation draws a
**preview** under the model - the identity it
touches as the model knows it, what will move, and the boundary that cannot be undone - and the
second `Enter` on the same line sends it against the version the model was built at; `Esc`
forgets it. A [read-only session](#a-session-that-may-not-write) refuses a mutation instead of previewing it. `status <op>` and `grants` are sent at once; `grants` draws a line a principal and
table. An applied operation is followed by its record at the
poll's cadence, its steps or groups drawn under the model until it is done. A mutation needs
the connection to have authenticated as a principal `cluster.admins` names; otherwise the
server refuses it and the refusal is shown where a query error would be. What each operation
does and refuses is the [runbooks](runbooks.md). Since [F88](../features/recovery-and-moves.md#operations)
it also takes `fail-device <device>`, which fails one of a pool's devices so its placement groups
move off it, and `pools` draws each pool's recovery under its readiness. Since
[F89](../features/scrub-and-repair.md#operations) it takes `scrub <pool> [light|deep]`, which
scrubs a pool's placement groups now, deep unless light is asked for, and is followed until ~~no
group of the pool is pending~~ every stripe group the map places is counted once and none is pending,
a member that does not lead the control group naming the leader to read through instead
([Resolved #491](../appendix/resolved/scrub-served-by-every-group.md)), and a pool with no group placed, such as one no
bucket is bound to, served at once and named `nothing placed` ([Resolved #548](../appendix/resolved/empty-pool-scrub-served.md)); `pools` draws a scrub line under the recovery line, and the devices
section names a device's checksum failures and chunks set aside. Since
[F90](../features/erasure-coded-pools.md#what-an-operator-sees) `pools` names each pool's
redundancy after its class, `2+1` or `3 replicas`, and the scrub line ends with the stripes whose parity a
deep pass checked and how many of them disagreed with their data.

Since [F93](../features/operations-and-the-real-cluster.md#the-tools) it takes `extend-schema`,
which commits an append of tables or buckets once every member runs a build that holds it
([runbook 7](runbooks.md#7-rolling-upgrade)); `resolve-stripe <bucket> <path> <stripe>
accept|lost <sequence>`, which settles a stripe refused `Behind` against the row sequence the
refusal named; and `scrub <pool> [light|deep] [bucket <name> | device <id> | slice <id> <index>]`,
which narrows a scrub to its target. Two reads are sent at once: `buckets [bucket]`, each bucket's
objects and bytes and its operations by kind with their bytes in and out, refusals and latency,
and `devices`, a line a device of each member with its health and its slices. A new kind is sent
only to a node whose `Members` frame lists it in `admin_mutations`. The model draws a `pools`
section, a line a pool from `pool_status` - its readiness and what it is short of, its devices
serving, its free bytes, its moves and the placement groups still to move, its stale positions,
and when its light and deep scrubs last finished - and ends the wire line with the schema the cluster committed.

## The stats tab

Since 2026-12-24, `Space s` (plain `Space S`) opens a tab that draws what
[`shoaladm stats`](../features/stats-tui.md#a-full-screen-view-and---basic) draws: the [home tab](../features/query-figures-home-tab.md),
a screen for each group of metrics, a chart on its own and the page that explains them. The screens are `shoaladm`'s own code
([`Screen`](code:shoaladm/src/cluster/stats/screen.rs::Screen) and [`render`](code:shoaladm/src/cluster/stats/view.rs::render)), so a
figure is drawn the same in both, inside this tab's border. There is one such tab: the key goes back to it if it is open. It has no query box.

**It is read only while it is shown**, every two seconds, as `shoaladm stats` is. Behind another tab it asks nothing, and shown
again it asks at once. Whether it is shown is what the last frame drew, so every way of leaving a tab counts. The read is of the
control leader over the connections the session has, signed in as it is, wherever `SET NODE` pins its queries. One that failed is said
over the last figures, and one unanswered for ten seconds is said to be and waited for, with no other sent.

**It is titled** by the inventory's name for the cluster, and by the address where `--addr` opened it. A member with no hostname is
called what the inventory called it, or by its id where there is none.

**Its keys are `shoaladm stats`' own** in both presets but for `F1`, while the tab has the keys. They are the keymap's `stats` context, so
[settings](#settings) change them, and the foot and the help page name them as they are bound:

| Key | Action |
| --- | --- |
| `Tab` / `Shift-Tab` | The next or previous screen. In any other tab `Tab` goes to [the sidebar](#the-schemas-sidebar), which `Space b` still does here |
| `1` to `9` | A screen by its number, home first |
| arrows / `h` `j` `k` `l` | Select a chart, or with one on its own show the previous or next |
| `Space f` | The selected chart on its own, and every one again |
| `[` `-` / `]` `+` `=` | A shorter or a longer window: 1, 5, 15 or 30 minutes |
| `p` | Freeze the picture, or let it move |
| `?` ~~/ `F1`~~ | Explain the view and every figure. `F1` [lists every key](#the-keys-that-work-where-the-cursor-is) here since 2026-12-24, as it does in every tab |
| `PageUp` / `PageDown`, `Home` / `End`, the wheel | Scroll that page. The wheel selects a chart where it is closed |
| `Esc` | Close that page, or the chart on its own |

So `-` closes no tab here, as it does elsewhere in vim: `Space p` does.

## What the cluster is running

Since 2026-12-25, `Space o` (plain `Space O`) opens a tab that lists what every member is running for its clients
([F192](../features/running-operations.md)): the scans, listings, ordered scans and aggregates, and the reads split over several
shards that still wait for a share. The longest running is first. There is one such tab, and it has no query box.

```text
┌Running (2)──────────────────────────────────────────────────────────────────────────────────────────────────────┐
│kind  on     for    running  now              progress                read                          members      │
│scan  Movie  alice   1m 30s  reading 3 pages  1,376 of 4,096 tablets  4 pages, 4,000 rows, 2.0 MiB  titan, europa│
│read  Movie  bob       2.1s  waiting          1 of 3 shares                                         hyperion     │
└─────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘
```

- **now** says how many pages a scan is having read, or how long it has waited for its reader. shoalctl's own scans wait so between
  [pages](#paging-a-scan), and are listed for a minute after the last.
- **progress** is the tablets a scan has finished of those it has asked for, or the shares a read has of those it is owed.
- **An admin sees everyone's**, and any other user their own. Where nobody logs in, everyone sees everything, for `anyone`.

| Vim | Plain | Action |
| --- | --- | --- |
| `j` / `k`, arrows | arrows | Move over the list. The cursor stays on its operation as the rows move |
| `Ctrl-f` / `Ctrl-b`, `PageDown` / `PageUp` | `PageDown` / `PageUp` | Move by a page |
| `g g` / `G` | `Ctrl-Home` / `Ctrl-End` | Go to the first or the last |
| `d` | `Delete` | Preview stopping the operation under the cursor |
| `Enter` / `Esc` | `Enter` / `Esc` | Stop the one previewed, or forget it |

**A stop is previewed first**, as every write is, and [a session that may not write](#a-session-that-may-not-write) previews none. What
is stopped is what was previewed, whatever the list says by then. Its client is told: a scan's or a read's tab shows `Stopped`, and who
stopped it. A scan cannot be gone on with for ten minutes, by its checkpoint either. A write is not listed and cannot be stopped.

**It is read only while it is shown**, every two seconds, from every member wherever `SET NODE` pins the queries. What a list is missing is
said under it: a member that did not answer, a shard that did not, and how many operations were left out. A stop that did not reach
a member says which, since the scan may go on there. A cluster below wire 34 is not asked, and the tab says what to activate.

## Autocompletion

The query box completes table names, projection names, field names, keywords, and boolean and null
literals. All of it comes from the client's own schema — `QuerySupport::table_names`,
`projection_names`, `table_fields`, and `table_field_validator`, all generated by `#[db]` — so
nothing is asked of the server and the suggestions cannot drift from what the query parser will
accept.

The menu is modelled on helix's: the best match is preselected, moving through it wraps, and it
closes the moment nothing matches. It is drawn on the row below the cursor, flipping above only
when there is no room. Matching is fuzzy and smart-cased, so `mov` finds `Movie` and `mvk` finds
`MovieByKeyword` while the canonical name is what gets typed in. The rest of the selected
suggestion is also shown dimmed after the cursor.

Unlike helix there is no trigger length: the menu opens wherever the grammar knows what could
come next, including with nothing typed at all. A brand new query box already shows `SELECT`, with `SCAN`, `LIST`, `SHOW`, `INSERT`, `UPDATE` and `DELETE` under it.
That works because every position that allows something *unbounded* — the count after `LIMIT`,
the value of a numeric field, the body of a string — offers nothing, so an empty list ~~is the
only gate the menu needs~~ keeps it shut.

**A statement that runs as it stands keeps the menu shut too, so `Enter` runs it** (since 2026-12-25, for every statement, `SELECT` included). An open menu
takes `Enter`, and after `SCAN Movie ` there is always a `WHERE` to offer. `Ctrl-Space` opens the menu there all the same, and so does the first letter of
another clause. A `SELECT` that still lacks its key does not run, so `AND` is offered as before. [`Completions::whole`](code:shoal-proto/src/shared/queries/parser/complete.rs::Completions)
says which it is, from the parser and the binder themselves.

What is offered depends on where the cursor sits in the grammar:

| Position | Suggestions |
| --- | --- |
| Start of a query | `SELECT`, `SCAN`, `LIST`, `SHOW`, `INSERT`, `UPDATE` and `DELETE`, and nothing once it is a [`SET`](#how-a-session-reads); after `SELECT`, `*` and every projection in the database, then `FROM` |
| After `FROM` | Every table in the schema |
| After a table | `WHERE`, then its fields |
| After `WHERE`, `AND`, or `OR` | The table's fields, partition keys first, annotated with role and type |
| After a field | `=`, `IN` |
| After `=` | `true`/`false` for a bool, `null` for a nullable field, an opening quote for a string |
| After `IN` | `(` |
| Inside an `IN` list | The same values as after `=`, then `,` or `)` |
| After a condition | `AND`, `OR`, `LIMIT`, `;` |
| After `LIMIT` or inside a value | Nothing — a number or a string can be anything |
| In an `INSERT`'s list of fields | Every column not yet named, those it needs first |
| After `SET` | The table's update fields not yet named, and nothing else |
| In a write's `WHERE` | The key's fields not yet named, and `AND` only while one is left |
| After a whole write | `IF`, and `AND` after a condition, once a letter of it is typed or by `Ctrl-Space`, so `Enter` runs the statement |
| In a write's `IF` | `NOT EXISTS` in an `INSERT`, and otherwise the table's filter fields not yet named |
| At a list or map field's value, ~~in a write~~ | `[` or `{` |
| After `SCAN` | Every table, then every projection, then `COUNT(`, `SUM(`, `MIN(`, `MAX(`, `AVG(` and `APPROX_COUNT_DISTINCT(` |
| Inside `SUM(`, `MIN(`, `MAX(` or `AVG(` | The aggregate fields of the table a `FROM` further on names, and until one does every table's, each saying whose it is |
| Inside `COUNT(` | `*`, `DISTINCT` and every field; after `DISTINCT`, and inside `APPROX_COUNT_DISTINCT(`, the fields that can be a key |
| Inside a `SELECT`'s aggregate | `*` for `COUNT(`, and the aggregate fields for the rest; then a `WHERE` as any `SELECT`'s, and no `LIMIT` |
| After a `SCAN`'s `WHERE` | The filter fields and every optional field; then `=` and `IN` for a filter field, and `IS NULL` and `IS NOT NULL` for an optional one |
| After an aggregate | `FROM`, or `,` and another; then the tables the binder takes those aggregates of, or every table where it takes none |
| After a `SCAN`'s projection | `FROM`, then the table it is of, then `WHERE` and `LIMIT` ([F197](../features/shql-scan-projection.md)) |
| After a `SCAN`'s table | `WHERE`, `LIMIT`, and `UNDER` where the table declares an order; after an aggregate's, `WHERE` and `GROUP BY` |
| In a `SCAN`'s `WHERE` | The filter fields not yet named, and only the same one after `OR` |
| After `GROUP BY` | The fields that can be a key; after one, `,` and another not yet named, up to six |
| After `UNDER` | The table's placement fields not yet named, then `FROM`, `TO`, `ROWS` and `LIMIT` |
| After `FROM` and `TO` of an ordered scan | Its order fields not yet named |
| After `LIST` | The schema's buckets and no table, then `LIMIT` |
| After `SHOW` | `LARGEST` and `BUSIEST`, then `PARTITIONS`, `OF` and every table; after the table `LIMIT`, and `OVER` for the busiest |

Which fields can be a key, and which tables an aggregate fits, is asked of the binder with a short statement of its own, so the menu cannot drift from it. What
follows `EXPLAIN`, `WATCH` or `SOURCE` is not completed.

Only fields that can appear in a `WHERE` clause are offered. A field marked `#[shoal(update)]`
and nothing else has no role, so the parser rejects it — and the menu never suggests it.

### What a query may say

Since 2026-12-24 the query box's bottom rule names the statement's table, what the statement still needs, and the fields it may name by role with
their types:

```text
┌ Query ──────────────────────────────────────────────────────────────────────┐
│SELECT * FROM Movie WHERE title = 'Heat'                                     │
└ Movie · needs id · partition id u64 · filter title String ──────────────────┘
```

It follows the query as it is typed and asks the server nothing: it is [`schema_hint`](code:shoal-proto/src/shared/queries/parser/hint.rs::schema_hint)'s,
from the client's own schema. It takes no row, so nothing moves as it comes and goes. An open completion menu covers the part of it that is under the menu, which
is why what is needed comes first.

| Statement | What it needs | The fields named |
| --- | --- | --- |
| `SELECT` | Every partition field, and the rest of a composite sort key once part of it is named | Partition, sort and filter fields |
| `SCAN` | Nothing | Filter fields, aggregate fields where it asks for aggregates, and after `is` the other fields that may be [tested for a value](../features/null-tests.md) |
| `SCAN .. UNDER` | Every placement field, and the rest of the order's once a bound names part of them | Placement and order fields |
| `INSERT` | Every column that is not optional | Every column, those it cannot do without first |
| `UPDATE` | A field to `SET`, and the whole key | The key's, those `SET` may set, then the others its `IF` may name, after `if` |
| `DELETE` | The whole key | The key's, then those its `IF` may name |

- **A field is needed until it has a value**, not only a name. A partition key given a range is still needed, since a partition is found by its exact key.
- **Each field is named once**, under all its roles that matter in the statement, and muted once the query names it. `?` after a type says it may be null.
- Fields that do not fit are left out from the end, and `+3` says three were. Past three needs the rest are counted the same way.
- An `EXPLAIN` or a `WATCH` is hinted by the statement it is of. A `LIST`, a `SHOW`, a `SOURCE`, a `SET`, an import and an operation in the cluster tab have no hint.
- **A `SCAN` of rows names its table's projections before its fields**, as `Film · as FilmTitle · filter title String`, until it names one or goes on to a clause
  ([F197](../features/shql-scan-projection.md)). A narrow box leaves out the fields first.
- `GROUP BY` and `COUNT(<field>)` take fields of any role, or of none, that the line does not name.

### The query in colour

Since 2026-12-25 each word of a query is drawn as what it is, and each field in its role's colour, so a `WHERE` that names no partition key looks it:

| Part | Theme role | In `dark` |
| --- | --- | --- |
| A word of SHQL, or an aggregate's name | `keyword` | Magenta |
| A string, a number, `true`, `false` or `null` | `value` | Light blue |
| An operator, a bracket, a separator, `*` | `punctuation` | Dark grey |
| A field of the partition key, or one that places a declared order | `partition_key` | Yellow |
| A field of the sort key, or one that orders a declared order | `sort_key` | Cyan |
| A filter field | `filter` | Green |
| A word where a field is expected that the table has no field of | `unknown` | Red |
| A table, a projection, a bucket, and a field of no such role | `text` | White |

What a word is is [`paint`](code:shoal-proto/src/shared/queries/parser/paint.rs::paint)'s to say, by where [completion](#autocompletion)'s walk of the
grammar has got to, from the client's own schema and with nothing sent. [`painted`](code:shoalctl/src/components/tab/highlight.rs::painted) gives each its role of the [theme](#themes).

- **A field has the role that statement names it by**, as in the line under the query. `SCAN Movie WHERE id = 1` draws `id` as plain text, since a scan finds no row by its key.
- **A field half typed is plain** while the cursor is at its end and it begins a field's name, and unknown once the cursor leaves it.
- A word is what its place makes it, so a field named `count` is a field.
- Past a mistake the grammar says nothing, so only keywords, values and the table's own fields are told apart there. No field is unknown of a table there is none of.
- What [an error](#how-an-error-is-shown) or [a mistake](#a-mistake-marked-as-it-is-typed) points at is red and underlined over its colour.
- The statement of an `EXPLAIN` or a `WATCH` is coloured too. Of a `SET`, a `SOURCE` and an `IMPORT` only the first word is, and nothing of the cluster tab's line.
- With no colour to draw in, keywords are bold.

## Writing queries

Queries are typed as [SHQL](../api/shql.md), so the UI inherits its limits: whole rows or one
named projection and never a column list ([F2](../features/projections.md)), a
mandatory `WHERE`, and no `ORDER BY`. Fields are matched with `=` or `IN`; a **sort key** can also
be bounded with `<`, `<=`, `>`, or `>=`.

Assume a schema with these two tables:

```rust
#[derive(ShoalUnsortedTable)]
#[shoal_table(db = "Tmdb")]
pub struct Movie {
    #[shoal(partition)]
    pub id: u64,
    #[shoal(filter)]
    pub title: String,
    #[shoal(filter)]
    pub watched: bool,
    #[shoal(update)]
    pub overview: String,
}

#[derive(ShoalSortedTable)]
#[shoal_table(db = "Tmdb")]
pub struct MovieByKeyword {
    #[shoal(partition)]
    pub keyword: String,
    #[shoal(sort)]
    pub title: String,
}

#[db]
pub struct Tmdb {
    pub movies: PersistentUnsortedTable<Movie, FileSystem>,
    pub movies_by_keyword: PersistentSortedTable<MovieByKeyword, FileSystem>,
}
```

Then these all work:

```sql
SELECT * FROM Movie WHERE id = 550
SELECT * FROM Movie WHERE id = 550 AND title = 'Fight Club'
SELECT * FROM Movie WHERE id = 550 AND watched = true LIMIT 10;
SELECT * FROM Movie WHERE id IN (550, 551)
SELECT * FROM Movie WHERE id = 550 OR id = 551
select * from Movie where id = 550
SELECT * FROM MovieByKeyword WHERE keyword = 'alien'
SELECT * FROM MovieByKeyword WHERE keyword = 'alien' AND title > 'Gravity' LIMIT 20
SELECT * FROM MovieByKeyword WHERE keyword = 'alien' AND title >= 'G' AND title < 'H'
```

### Writing rows

Since [F188](../features/shql-writes.md) the query box writes a row too:

```sql
INSERT INTO MovieByKeyword (keyword, title) VALUES ('alien', 'Alien')
UPDATE Movie SET overview = 'In space' WHERE id = 348
DELETE FROM MovieByKeyword WHERE keyword = 'alien' AND title = 'Alien'
INSERT INTO MovieByKeyword (keyword, title) VALUES ('alien', 'Alien') IF NOT EXISTS
UPDATE Movie SET overview = 'In space' WHERE id = 348 IF title = 'Alien'
```

The first `Enter` checks the statement against the schema and previews it, and the second sends it. An `INSERT`'s preview
says that a row with the same key is replaced, or refuses it where the statement ends with `IF NOT EXISTS`. `Esc` or any edit forgets the preview, and the rows it covered come back.
Once answered, the results say what was done, such as `inserted one row into MovieByKeyword`; the row itself is not read
back, as one [edited in its cell](#editing-a-cell) or [inserted from a form](#inserting-and-deleting-rows) is. A [read-only session](#a-session-that-may-not-write) refuses all three.

`SET` names `#[shoal(update)]` fields alone, and a write's `WHERE` the row's whole key with `=`. A list is written
`['a', 'b']` and a map `{'k': 1}`.

**An `IF` holds a write to the row it was meant for** ([F189](../features/shql-conditions.md)). An update's or a delete's
names any field that is not of the key, each with `=`, joined by `AND`. A write whose condition does not hold changes nothing and
is told by what was found: `RowExists`, `RowMissing` or `RowMismatch`. A cluster takes conditions on filter fields
from wire 7, on any other from wire 32 ([F190](../features/conditions-on-any-field.md)) and on a `NaN` from wire 39
([F185](../features/conditions-on-a-nan.md)), and one below any of these refuses them by that number.

### Editing a cell

Since 2026-12-23 a value is edited where it is shown. Put the cursor on it and press `i`, type, and press `Enter`: the
edit is **staged**, drawn in yellow, and nothing is sent. Stage as many as you like, then `w` previews the `UPDATE`s they
make, one a row, and `Enter` sends them:

```text
--- preview: Enter submits, Esc forgets ---

2 rows are updated, each on its own: some may land where others are refused
refused if a field its IF names has changed; any other field is left as it is

UPDATE Film SET overview = 'a car chase', score = 9 WHERE id = 2 IF title = 'Ronin' AND overview = 'overview 2' AND score = 7

UPDATE Film SET score = 8 WHERE id = 1 IF title = 'Heat' AND score = 7
```

- **What you type is the value, with no quotes.** In a field that takes any text, `550` and `null` are those characters.
  Anywhere else it is read as a SHQL literal, or as a time or a variant by its text. `Ctrl-n` is how a field is given no value.
- **It is checked on every key.** While it is no value of its field, the cell is red, the line under the rows names the type
  it takes, and `Enter` stages nothing.
- **Only an `#[shoal(update)]` field can be edited.** Any other cell is locked and says what it is, such as `'id' is
  locked: it is a partition field of Film`. So is a row whose whole key the answer does not show, a total, and a bucket's
  listing.
- **An update is held to the row that was shown** by an `IF` of each filter field the answer has, and of the value
  each edited field was shown holding. A row where one of them has changed is refused `RowMismatch`, and one deleted
  `RowMissing`, so **a value somebody else set since is never written over unseen**. A field you did not edit is not held,
  nor changed. An edited field whose shown value cannot be read back is left out of the `IF`, and the preview names it. One shown as a `NaN` is
  held to it since [F185](../features/conditions-on-a-nan.md), as a filter field is.
- **A cluster takes these from wire 32**, and one whose `IF` names a `NaN` from wire 39. One below it refuses the update by that number and the edit stays staged:
  activate the wire (`shoaladm upgrade --activate`) and press `w` again.
- **They are not a transaction.** Each row's is sent and answered on its own, eight at once. A row that lands is read back
  and shown as the node now has it. One that does not keeps its edits, in red, with the reason on the line under the
  rows while the cursor is on it; `w` tries it again.
- **The read back is at `One`, with the update's [session token](../features/read-consistency.md)**, so it shows the write whichever copy answers.
- **While edits are staged the query box runs nothing**, since an answer would take the place of their rows. Send them or undo them first.
  Closing the tab or quitting drops them without asking.

A row's key and filter fields are read back out of the text the grid shows
([`read_typed`](code:shoal-proto/src/shared/queries/parser/debug.rs::read_typed)). A row with one that cannot be read, ~~such as a struct,~~ is refused by the field's
name rather than guessed at. A struct, a variant with data and a map keyed by numbers are read since [F186](../features/typed-grid-values.md), which shows each as SHQL takes it, and so is
nearly every other type. An integer past 64 bits is read since [F183](../features/shql-wide-integers.md), and `inf`, `-inf` and `NaN` in a float's field since
[F184](../features/shql-nonfinite-floats.md). A time is shown, and read, as `2026-11-05T09:30:00Z`; before this it was shown as its seconds
and nanoseconds. `shoalctl/src/components/tab/edits.rs`

### Inserting and deleting rows

Since 2026-12-23 a row is inserted from a form. `o` opens a blank one, and `O` one filled in from the row under the cursor.
Each field has a line, with its type and its roles, and is typed and checked as [a cell](#editing-a-cell) is. `Enter`
previews the `INSERT`, and a second `Enter` sends it:

```text
┌Insert into Film, a copy of row 2────────────────────────────────────────────────
│IF NOT EXISTS: refused if a row already has this key (Ctrl-r to replace it instead)
│id        u64     partition  2
│title     String  filter     Ronin
│overview  String  update     a car chase
│score     u32     update     7
│tagline   String  update     left out
│id takes u64
```

- **It asks for every field that is not optional.** `Enter` with one missing, or with text that is no value of its field,
  previews nothing: it goes to the first such field and says what it takes. An optional field left alone is left out of the
  statement. In a field that takes any text, `Backspace` with nothing typed gives it empty text, drawn `''`.
- **It is `IF NOT EXISTS`, blank or a copy**, so a copy whose key was not changed is refused `RowExists`. `Ctrl-r` drops that,
  and the insert then replaces a row that has the key. The form and the preview both say which.
- **A copy never drops a value unsaid.** A field the answer does not show, or whose text cannot be read back, asks for a value
  even if it is optional.
- **It is of the table whose rows are shown.** Where none are, it is of the table the query box names, or of the schema's only
  one. Rows still up from an earlier query, titled `Results (stale)`, count as shown: name another table from a new tab. A
  bucket's own tables have no form.
- **The row takes the place of the rows shown** once it lands, read back at `One` with the insert's session token. One that is
  refused leaves the form as it was filled in, with the reason under its fields.
- **While it is open the query box runs nothing**, and it does not open while edits are staged, since the row would take
  their place.

`d` deletes the rows of a selection, or the one under the cursor. It previews one `DELETE` a row, by the row's whole key, and
`Enter` sends them, eight at once:

```text
2 rows are deleted, each on its own: some may land where others are refused
refused if any field of its row has changed since it was shown

DELETE FROM Film WHERE id = 1 IF title = 'Heat' AND overview = 'overview 1' AND score = 7 AND tagline = null

DELETE FROM Film WHERE id = 2 IF title = 'Ronin' AND overview = 'overview 2' AND score = 7 AND tagline = null
```

- **A delete is held to the whole row that was shown**, by an `IF` of ~~each filter field~~ every field the answer has that is not of
  the key, since 2026-12-25. A row changed in any of them since is refused `RowMismatch` and stays, so **no change is deleted
  unseen**. A field the answer does not show, or whose value cannot be read back, is left out of the `IF`, and the preview names it. One that is a `NaN` is held to since
  [F185](../features/conditions-on-a-nan.md).
  A key or filter field that cannot be read still refuses the row.
- **A cluster takes these from wire 32**, or 39 where the `IF` names a `NaN`, as it does an edit. One below it refuses the delete by that number and the row stays:
  activate the wire, or type a `DELETE` that names filter fields alone.
- **A deleted row stays where it was, struck through**, until the next query. It cannot be edited, its staged edits go with
  it, and it can be copied, which is how it is put back.
- **One that is not deleted turns red**, with the reason on the line under the rows while the cursor is on it.
- **Whole columns are not rows.** `d` over a selection of columns is refused, since it covers every row held.

`shoalctl/src/components/tab/form.rs`, `shoalctl/src/components/tab/deletes.rs`

### Running a file in the UI

`SOURCE nightly.shql` in the query box runs a [file of statements](#running-a-script) since 2026-12-24. The path is all there is after the
word, `~` for the home directory, or is quoted as a string is. It is shoalctl's own statement and never reaches a node.

- **A file that only reads runs at the first `Enter`.** One that writes is previewed, every statement with its line, and is sent by the
  second. **What was previewed is what is sent**, whatever the file holds by then.
- **What comes of it is a transcript**: each statement after a `>`, then its rows as a table or what the write did. It is text, so it
  has no cursor, no paging and no export, and it keeps the latest 10,000 lines
  ([`Transcript`](code:shoalctl/src/script.rs::Transcript)). It follows its end until it is scrolled up.
- **It stops at the first statement that fails**, which the error box names by its line.
- **`Ctrl-c` stops it** in the middle of a read, or once the write it is at is answered. Nothing after that is sent.
- **A script holds no `SOURCE`**, so none can run itself. It may hold an [`IMPORT`](#importing-rows), whose preview says what the file has.

It is one query of the [history](#the-query-history), and may be [saved](#saved-queries) under a name.

### Five rules that catch people out

The line under the query says [what it still needs](#what-a-query-may-say) before it is run.

**The name after `FROM` is the Rust struct name.** It is `Movie`, not the `movies` field on the
schema struct and not a snake_cased table name. Keywords are case-insensitive but this
identifier is not, so `from movie` fails while `from Movie` works.

**`WHERE` is mandatory and must constrain a partition key** in a `SELECT`. Every get starts by
locating a partition, so ~~there is no way to express a full scan~~ a `SELECT` cannot express a full
scan; `SCAN Movie` does, as a statement of its own ([F146](../features/shql-scan.md)), and `SCAN MovieSummary FROM Movie` is sent that projection's
fields alone ([F197](../features/shql-scan-projection.md)), shown a page
at a time: ~~move the cursor down past the last row, or scroll to it, for the next page~~ the next page is asked for as the
cursor or the view comes [within a screen of the last row](#paging-a-scan), since 2026-12-23. The tab keeps the latest
10,000 rows, the line under them saying how many earlier ones it let go, and an [export](#exporting-rows) writes them all
([O177](../appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)),
and any view scrolls to its last line however long it is ([item 480](../appendix/resolved/long-views-scroll-to-their-end.md)). `SELECT * FROM Movie` and
`SELECT * FROM Movie WHERE title = 'Fight Club'` are both errors — the second parses fine and
then fails to bind because `title` is a filter, not the partition key. `SCAN COUNT(*), AVG(vote_average)
FROM Movie` counts and averages where the rows are and draws the total as one row under its headings
([F156](../features/shard-aggregates.md)), [as it runs](#an-aggregates-running-total) since 2026-12-23. ~~`LIST Posters` lists a bucket's live objects the same way, a page at a
time~~ `LIST Posters` [browses a bucket](#browsing-a-bucket) as a tree since 2026-12-23, and `LIST Posters LIMIT 100` lists its live objects the
same way as a scan, a page at a time, each its path, size, ETag, modified time and content type ([F160](../features/shql-list.md)). `SCAN Reading
UNDER sensor = 7 FROM day = 100` reads a declared order's placement value in its order the same way, 200 entries a
page, or whole rows with `ROWS` ([F169](../features/shql-ordered-scan.md)).

**Strings use single quotes, and a quote inside one is written twice.** `'Fight Club'` is a
string; `"Fight Club"` is not. ~~There is no escape syntax, so a value containing a single quote
cannot be written at all.~~ `'Ocean''s Eleven'` is the value `Ocean's Eleven`, as in SQL
([Resolved #27](../appendix/resolved/shql-quote-escape.md)).

**`OR` and `IN` choose values, `AND` joins fields.** To read two partitions at once write
`id IN (550, 551)`, or `id = 550 OR id = 551` — they mean the same thing. `AND` is for conditions
on *different* fields, and naming one field twice with it is an error, because two values for one
field are a union in shoal rather than an intersection and the query would have meant the
opposite of what it says. Rows come back partition by partition in the order you listed them, so
`LIMIT 2` on `IN ('a', 'b')` gives you the first two rows of `'a'`.

**Only a sort key can be bounded, and it is how you page.** `<`, `<=`, `>`, and `>=` work on a
`#[shoal(sort)]` field and nowhere else — a partition is found by hashing its exact key, and a
filter is a per-row membership test, so a bound on either is refused with an error naming the
field. Bounding one field from both ends is the one time `AND` may name a field twice.

To walk a large partition, take the title of the last row you were given and ask again with it as
an exclusive lower bound:

```sql
SELECT * FROM MovieByKeyword WHERE keyword = 'alien' AND title > 'Gravity' LIMIT 20
```

That is a seek plus twenty rows however far in you are, rather than a read of everything before
it. The completion menu only offers the range operators when the field under the cursor is a sort
key, so it will tell you which fields can be paged.

### What the errors mean

| Message | Cause |
| --- | --- |
| `Expected SELECT <projection> FROM <table>` | The query does not begin `SELECT <projection> FROM <identifier>`. The word it stopped at is underlined: a misspelt keyword, or the comma of a list of columns |
| `A WHERE clause is required, and it must constrain a partition key` | No `WHERE` clause at all |
| `Expected an operator after field 'x'` | Something other than `=`, `IN`, `IS NULL`, `IS NOT NULL`, `<`, `<=`, `>`, or `>=` was used — `!=`, `LIKE`, and `BETWEEN` all land here |
| `'x' is constrained twice by AND` | One field was given two values with `AND`; the message names the `IN` list to write instead |
| `'x' is given two lower bounds by AND` | One field was bounded twice at the same end; write the tighter of the two |
| `'x' is constrained by both a value and a range` | A field was both matched and bounded, which are two different questions |
| `'x' cannot be OR'd with 'y'` | `OR` was used between two different fields, which shoal cannot answer without a full scan |
| `'x' cannot be OR'd with a range` | `OR` was used to join a bounded condition; a union of ranges has no access path |
| `'x' is a partition key and cannot be given a range` | A partition is located by hashing its exact key, so there is no ordering to bound |
| `'x' is a filter and cannot be given a range` | A filter is a membership test per row; only a sort key can be bounded |
| `IN needs at least one value for field 'x'` | An empty `IN ()` list |
| `Trailing comma in the IN list for field 'x'` | A comma with no value after it |
| `Expected ',' or ')' in the IN list for field 'x'` | The list was never closed |
| `Expected a value for field 'x'` | The literal is malformed — an unterminated string~~, or a number too large for its type~~ |
| `it is larger than any integer type holds` | An integer past a `u128`, or below an `i128` ([F183](../features/shql-wide-integers.md)) |
| `Unexpected trailing input` | Something follows the query, including a dangling `AND` or `OR` |
| `Unknown table 'x'` | No table in the schema has that struct name |
| `Unknown field 'x'` | The table has no field by that name |
| `'x' is an update field of T, which this WHERE cannot name` | The field is marked neither partition, sort, nor filter, so it is refused by the roles it has |
| `Type mismatch for field 'x'` | The literal cannot deserialize into the field's declared type, such as an integer past what it holds |
| `Missing partition key in WHERE clause` | The query parsed but constrains no partition key |
| `'x' is a filter field of T, and SET names update fields alone` | A `SET` named a field that is not marked `#[shoal(update)]`; the message lists those that are |
| `A write names one row of T by its whole key, and this WHERE lacks 'x'` | An `UPDATE` or a `DELETE` named part of the key |
| `T has no update field, so no UPDATE can change its rows` | `INSERT` the whole row instead |
| `no row of T has this key, so the update did nothing` | The write was sent and answered, and found no row |
| `'x' is a partition field of T, which the WHERE names, and IF names any other field` | A condition named a field of the key; the message lists those it may name |
| `a write held to a field that is not a filter needs wire version 32 activated ..` | The cluster is below the wire such a condition needs; activate it, or name filter fields alone |
| `the insert was refused, RowExists: ..` | An `IF NOT EXISTS`, and a row has the key |
| `the delete was refused, RowMismatch: ..` | The row holds other values than the `IF` names; read it again |
| `the update was refused, RowMissing: ..` | The write has an `IF`, and no row has the key |
| `the update was refused, RowMismatch: ..` | The row holds other values than the `IF` names; read it again |

### How an error is shown

A query that does not parse leaves the query in the box and puts a red `Error` box under it
holding the message. The box is only there while the error is — the first edit to the query
clears both it and the mark on the query, since an error describes the query it was parsed from
and a query that has changed is no longer that one. Moving the cursor is not an edit and does
not clear it.

Where the parser named a part of the query, that part is drawn **red and underlined** where it
was typed:

```
┌ Query ───────────────────────────────┐
│SELECT * FROM Movie WHERE bogus = 1   │
│                          ‾‾‾‾‾       │  ← bogus is red and underlined
└──────────────────────────────────────┘
┌ Error ───────────────────────────────┐
│Unknown field 'bogus'. Valid fields    │
│are: ["id", "title", "watched"]        │
└──────────────────────────────────────┘
```

The mark is a terminal *style* on the cells the query already occupies, not characters drawn
among it, so a query with an error on it is the same characters in the same columns as one
without. That is deliberate and load-bearing: the query box holds a string you are about to press
enter on, and a decoration made of characters is one careless edit away from becoming part of it.

Some errors are not underlined, and instead say `- at position N` in the message. That happens
when a mark would be misleading rather than merely absent: when the span covers the whole query,
~~which is what `Unknown table`, `Missing partition key in WHERE clause` and a failed `SELECT` all
report~~ as a composite key named by more keys than one query may name does. Since 2026-12-25 an unknown table is underlined at its name, a missing
partition key under the `WHERE` clause, and a failed `SELECT` at the word it stopped at ([Resolved #49](../appendix/resolved/coarse-parse-error-spans.md));
when it is empty, as `A WHERE clause is required` is; or when the text it names contains
characters that occupy no column of their own, which would put the underline somewhere other than
under the text.

~~Errors are checked on enter, not while you type — a query halfway through being typed is almost
always invalid, and a warning that is on by default is not a warning.~~ Since 2026-12-24 a mistake that typing on cannot put
right is [marked as it is typed](#a-mistake-marked-as-it-is-typed). Everything else is still said on enter, and only enter opens this box.

Rows from an earlier query are left in the results pane, since the query you are fixing is
usually the one that produced them, but the pane is retitled `Results (stale)` for as long as the
error is up so they stop claiming to answer what is in the box.

Server errors use the same box with no mark on the query, since there is nothing in the query to
point at.

Where the error implies one rewrite of the query, the box's last row offers it, and [`Tab` puts it in the query](#the-fix-an-error-offers).

See [item 48](../appendix/resolved/query-error-display.md) for why the display is shaped this
way.

### A mistake marked as it is typed

Since 2026-12-24 a query is judged 150 ms after the last key, and its first mistake is underlined and named in the query box's bottom rule before
it is run:

```text
┌ Query ──────────────────────────────────────────────────────────────────────┐
│SELECT * FROM Flim WHERE id = 1                                              │  ← Flim is red and underlined
└ Unknown table 'Flim' ─ tab: Film ───────────────────────────────────────────┘
```

It takes the place of [what the query may say](#what-a-query-may-say), so nothing on the screen moves, and a message too long for the rule is cut, before [the fix it offers](#the-fix-an-error-offers) is.
`Enter` still shows it whole in the `Error` box. The query is parsed and bound by what `Enter` runs by, from the client's own schema, and **nothing is
sent**.

**Only what typing on cannot put right is marked**: a table, a field or a value that is wrong, and not what the text lacks so far.

| Held back | For example |
| --- | --- |
| What only a later word would say | `SELECT * FROM Movie`, with no `WHERE` yet |
| A string, a sign, a number or a clause still open at the end | `WHERE title = 'He`, `score = 2.`, `score = 1e-`, `LIMIT`, `IF NOT` |
| The word at the cursor, while it may be the start of a keyword or of a name of the schema | `FROM Mov`. It is marked once the cursor leaves it |
| One field of a key while another is still needed | `WHERE cinema = 1`, of a key of two |
| A partition key not named yet, wherever the cursor is | `WHERE title = 'a'`, of a table keyed by `id`. The hint names it as needed, and `Enter` underlines the clause ([Resolved #49](../appendix/resolved/coarse-parse-error-spans.md)) |
| What is blamed on the whole statement | `EXPLAIN SCAN Movie`, which no part is to blame for |

- **An unknown table comes first**, whatever else the statement lacks, so `SELECT * FROM Flim` is marked before its `WHERE` is typed.
- **The first edit takes the mark away**, and the query is judged again after the next pause. Moving the cursor keeps it until then.
- A query typed faster than the pause is parsed once, after its last key. A tab has one timer out at a time, and never one a key.
- A pasted query, one recalled, and one edited in `$EDITOR` are judged alike. The cluster tab's line never is.
- A mistake is no error of the tab: its rows are not called stale, and a [watch](#watching-a-query) goes on.

`shoalctl/src/components/tab/diagnosis.rs`

### The fix an error offers

Since 2026-12-25 an error that implies exactly one rewrite of the query offers it, and `Tab` puts it in the query box:

```text
┌ Query ──────────────────────────────────────────────────────────────────────┐
│SELECT * FROM Movie WHERE title = 'Alien' LIMIT 5                            │
└ Movie · needs id · partition id u64 · filter title String ──────────────────┘
┌ Error ──────────────────────────────────────────────────────────────────────┐
│Missing partition key in WHERE clause                                        │
│tab: SCAN Movie WHERE title = 'Alien' LIMIT 5                                │
└─────────────────────────────────────────────────────────────────────────────┘
```

A mistake marked as it is typed offers its own in the bottom rule: `Unknown table 'Flim' ─ tab: Film`.

| What is wrong | What is offered |
| --- | --- |
| A `SELECT` with no partition key, or no `WHERE` | The `SCAN` of its filters, of the same projection if it names one, its `LIMIT` kept |
| A `SCAN` of a projection with no `FROM` | Its `FROM` and the table it is of |
| A field given twice by `AND` | The `IN` list of its values, each once, where the field was first named |
| A table, bucket, projection or field that is no name of the schema | The nearest name the clause may use |
| A float with no digits on one side of its point | The float with a `0` there, `0.5` for `.5` |

- **Nothing is run.** The query is there to read, `Enter` runs it, and `Ctrl-z` takes the fix back as one edit. The cursor stays where it was in the text.
- **A `SCAN` is offered only where the binder takes it**: none for a query that names a sort key, a range or part of a key, none under `EXPLAIN`, which takes no
  `SCAN`~~, and none for a `SELECT` of a projection, since a `SCAN` reads whole rows~~. A `SELECT` of a projection is offered one since [F197](../features/shql-scan-projection.md).
- **A name is offered only where one is nearest**, at most a third of its letters away, two swapped counting as one. A field that is real, and of a role the clause does
  not take, is not misspelt and is offered nothing.
- **A fix is of the query it was offered for** and is never put in another: the first edit takes it away with its error.
- **While the completion menu is open `Tab` is the menu's**, and the offer reads `fix:` and names no key. Close the menu with `Esc`. The key is `apply_fix` of `query_box` in
  [the settings](#settings), and the offer names the one you bound.
- The status bar does not list the key, since the offer names it.

The fix is data the refusal carries, a span and its replacement ([`ShqlFix`](code:shoal-proto/src/client/errors.rs::ShqlFix)), so any client can apply it
([SHQL](../api/shql.md#the-fix-a-refusal-carries)). shoalctl works none out from a message.

`shoalctl/src/components/tab/error.rs`, `shoal-proto/src/shared/queries/parser/fix.rs`

## Rendering results

Responses are formatted through generated code rather than by shoalctl itself:

```rust
fn format_response(archived: &<Self::ResponseKinds as Archive>::Archived)
    -> Option<(Vec<&'static str>, Vec<Vec<String>>)>;
```

`shoal-core/src/shared/traits.rs:193-195`

The generated impl matches the response variant, pulls `TableRowFormat::headers()` and
`row_values()` for the archived row type, and returns strings
(`shoal-derive/src/structs/client.rs:85-108`). Note it formats **archived** rows — shoalctl
renders query results without ever deserializing them.

~~`format_ascii_table` (`app.rs:33`) then lays those out with `unicode-width` for correct column
alignment on wide characters.~~ The rows are drawn in a grid of cells since 2026-12-22.

### The grid

An answer's rows, whether a `SELECT`'s, a `SCAN`'s, an aggregate's, a `SHOW`'s or a limited `LIST`'s, are cells under a
cursor ([`Grid`](code:shoalctl/src/components/tab/grid.rs::Grid), `shoalctl/src/components/tab/grid.rs`). Text, which is a cluster tab's frames and an
answer with no rows in it, is still scrolled by its lines.

```text
# │  id │ title        │ tagline │ score
1 │ 550 │ Fight "Club" │ NULL    │   8.4
2 │   7 │ None         │ None    │ NULL
2 rows
```

- **The line under the rows of a `SELECT` says what they cost** beside how many there are, since 2026-12-24
  ([below](#what-a-query-cost-and-where-it-went)).
- **Only what is on screen is formatted.** The rows are held as the values they came as, and a frame
  formats the rows and columns it shows, however many are held.
- **The header and the row numbers stay in view** as the cursor moves down and right. The columns move a
  whole one at a time.
- **A string is drawn without its quotes, and a number against the right of its column.** An absent value
  is a dimmed `NULL`, which a string reading `NULL` or `None` is told from by its colour. A control character is
  drawn as its picture (`␊`).
- **A column is at most 40 wide** ([`COLUMN_CAP`](code:shoalctl/src/components/tab/grid.rs::COLUMN_CAP)), and a wider value is cut with an ellipsis. The whole
  value is still held, ~~and nothing shows it yet~~ and [a key shows the row whole](#a-row-shown-whole) since 2026-12-23.
- **A row knows its key**: the values of its partition and sort fields, or an object's path. A
  projection that leaves one out has no key, and neither has an aggregate or a [`SHOW`](#a-tables-largest-and-busiest-partitions).
- **An edit is drawn over its cell**, yellow while it is staged and red once refused, and the line under the rows counts them
  beside the rows ([Editing a cell](#editing-a-cell)). The values the rows arrived as are kept under them.
- **A row that was deleted is struck through**, and one whose delete was refused is red ([Inserting and deleting
  rows](#inserting-and-deleting-rows)).
- **A click goes to a cell, and a column's name sorts by it** since 2026-12-24 ([The mouse](#the-mouse)).
- **A scan's next page is asked for once**, however often the cursor is sent past the last row before it
  comes. The rows of the query before stay up, the title saying what is being read, until its first page.

### Exporting rows

Since 2026-12-24 `E` (`Ctrl-e` in the plain preset) over an answer's rows or a bucket's tree writes them to a file, as CSV, JSON or
newline-delimited JSON ([`Transfers::export`](code:shoalctl/src/exports.rs::Transfers::export)). It asks where to, and lists what is
running or has ended under the rows:

```text
┌Export Movie to───────────────────────────────────────────────────────────────────┐
│./Movie.ndjson                                                                    │
│run again to its end: SCAN Movie                                                  │
│a file there is refused, ctrl-r replaces it                                       │
│enter exports, tab changes the format, esc closes                                 │
└──────────────────────────────────────────────────────────────────────────────────┘
┌Transfers (ctrl-c cancels the latest)─────────────────────────────────────────────┐
│⠸ ./Movie.ndjson  35,000 rows, 17.2 MiB, 34% read, 26,676 rows/s                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

While the path is typed, in both presets:

| Key | Action |
| --- | --- |
| `Enter` | Export |
| `Tab` | The next format, changing the path's extension |
| `Ctrl-r` | Replace a file that is there, or refuse to again |
| `Esc` / `Ctrl-c` | Close it, and export nothing |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

**The path's extension is the format**: `.csv`, `.json`, and `.ndjson` or `.jsonl`. Any other is refused.

- **A scan is run again to its end**, so the 10,000 rows its grid keeps do not cut it. So are a `LIST` and an ordered `SCAN`, each held
  to its own `LIMIT`. It is the statement that was run, whatever the query box holds by now.
- **An answer that came whole is written as it is shown for ten minutes**, and run again after
  ([`FRESH`](code:shoalctl/src/components/tab.rs::FRESH)), in the order it is [sorted in](#sorting-the-rows-loaded) if it is: a `SELECT`'s rows and an aggregate's finished total. The prompt says which. Rows deleted
  since are left out, and staged edits are not in the file. A `SELECT` that finds no row when it is run again writes no file.
- **Over a bucket's tree it is the whole bucket's listing**, a row an object, whichever directory is shown.
- **It is never held whole.** A page is written before the next is asked for. 100,000 rows held at most 0.9 MB at once, as 10,000 did, in a
  test whose node is in the same process.
- **A file is at its path only once every row is in it.** Until then it is a `.shoalctl-*.part` beside it, which a cancel, a refusal
  and quitting remove. A file that is there is refused before anything is read, unless `Ctrl-r` said to replace it.
- **It outlives its tab and its query**, and the status bar counts those running, in every tab. `Esc` over the rows clears those that
  ended.
- **It is a read**, so a [session that may not write](#a-session-that-may-not-write) can do it, with the `scan` grant for a scan.

What a value is written as ([`RowWriter`](code:shoalctl/src/exports.rs::RowWriter)):

| Value | CSV | JSON and NDJSON |
| --- | --- | --- |
| A string | Itself, quoted if it has a comma, a quote or a line's end, its quotes doubled | A string |
| A number or a bool | Its text | The same, an integer in full however large |
| No value | Nothing between the commas | `null` |
| An empty string | `""` | `""` |
| A list, a set or a map | Its JSON, quoted as a string is | An array or an object |
| A struct, or a variant that holds something, since [F186](../features/typed-grid-values.md) | Its JSON, quoted as a string is | An object |
| Anything that cannot be read back | Its debug text | A string of its debug text |

CSV begins with a line of the columns' names. JSON is one array with a row a line, and NDJSON a row a line. A name that comes twice has ` (2)` after it
the second time.

A hundred thousand movies, 49.2 MiB as NDJSON, took 3.6 s (jove, 2026-12-24, two runs by hand, the node and the UI in one debug build).

An [`IMPORT`](#importing-rows) reads any of the three back.

### Copying to the clipboard

Since 2026-12-24 `y` (`Space y` in the plain preset) copies what is selected, or the cell under the cursor, to your clipboard as TSV. [The menu of a cell](#the-menu-of-a-cell)
and [the palette](#the-palette) copy it as CSV, JSON or `INSERT`s too. Those three have no key until you [bind one](#settings), as
`copy_csv`, `copy_json` and `copy_inserts` of `grid` ([`Tab::copied`](code:shoalctl/src/components/tab.rs::Tab::copied)):

| Copied as | What it is |
| --- | --- |
| TSV | The values alone, a tab between two and a line a row. No value is nothing at all. One with a tab, a line's end or a quote at its start is quoted, as a spreadsheet reads it. **One cell alone is its bare text** |
| CSV, JSON | What [an export](#exporting-rows) of the same columns writes, CSV's line of names with it |
| `INSERT`s | The whole of each row selected, whichever of its columns are, a statement a row. **Each replaces a row that has its key** |

It is sent by OSC 52, a sequence the terminal takes and puts in the clipboard of the machine it runs on
([`Clipboard::copy`](code:shoalctl/src/clipboard.rs::Clipboard::copy)). So it reaches yours over ssh, and through a multiplexer.

- **A copy is whole or is not made.** A terminal drops a sequence longer than it takes, or cuts it, and says neither. So one past 100,000 bytes, about
  75 KB of text, is refused, and what is said names its size, the limit and the key that exports to a file. `clipboard_limit` in [the
  settings](#settings) moves the limit, for a terminal that takes more.
- **tmux needs `set-clipboard on`.** Its default, `external`, drops what a program copies without a word, so shoalctl asks tmux at each copy and refuses
  one it would drop, naming the command that turns it on. zellij passes copies on as it comes.
- **Rows are copied in the order they are drawn**, [sorted here](#sorting-the-rows-loaded) or not. As in an export, one deleted since is left out, and
  edits staged are not in it, which is said.
- **`INSERT`s need every field of the table.** A projection's rows, a total, or a value SHQL has no literal for is refused by name. A session that
  may not write can copy them, since it writes nothing.

Copied by hand on 2026-12-24 (jove) in tmux 3.6 and in zellij 0.45.1 inside it: 74,000 bytes of text came through each whole. The rows of three movies, deleted and then
written again from their copied `INSERT`s, were the same rows. No terminal's own clipboard was read, only tmux's buffer.

### Importing rows

Since 2026-12-24 `IMPORT` inserts the rows of a file, in the query box, in `-e` and `-f`, and in a file that is
[`SOURCE`d](#running-a-file-in-the-ui) ([`imports::run`](code:shoalctl/src/imports.rs::run)). It is shoalctl's own statement and never
reaches a node:

```text
IMPORT ./movies.csv INTO Movie
IMPORT '/data/it''s new.ndjson' INTO Movie IF NOT EXISTS
```

A row takes the place of the one with its key, as an `INSERT` does. With `IF NOT EXISTS` it is refused instead. The path is quoted as a
string is, or is all there is up to the last `INTO`. **Its extension is the format**: `.csv`, `.json` holding one array of objects, and
`.ndjson` or `.jsonl`. A CSV file's first line names its columns, in any order, and each JSON object names its own.

**The whole file is read before any of it is sent.** These refuse it, naming the line:

- a column that is no field of the table or comes twice, and a field left out that is not optional;
- CSV or JSON that is broken, or text that is not UTF-8;
- **a row whose value is not one of its field's type.** The first three are named and the rest counted. With `--skip-bad-rows` the other
  rows are sent, and these go to the refused file. It lifts nothing else on this list.

In the query box the first `Enter` reads the file and previews what it holds, and the second sends it. A file that has changed since, by its length or
when it was written, is refused.

What a CSV value is read as:

| Value | Read as |
| --- | --- |
| Nothing between the commas | No value for an optional field, and an empty string for a string that is not |
| `""` | An empty string |
| Anything, for a string | Its text as it is, `1917` and `[Rec]` too |
| Anything, for any other type | JSON, such as a number, `true` or a list, or else a string, as a date or a UUID is written |

An integer keeps every digit, in CSV and JSON and inside a list or a map, up to what a `u128` holds ([F183](../features/shql-wide-integers.md)).
An infinity or a `NaN` is the text `inf`, `-inf` or `NaN` in either format, as an export writes it, and is read as the float in a field that takes a float and no text
([F184](../features/shql-nonfinite-floats.md)).

**Rows are sent in bundles of 100**, one ending at 1 MiB of the file too. ~~32 are in flight~~ Since 2026-12-25 how many rows are in flight follows
what the cluster takes ([`Pace`](code:shoalctl/src/imports/pace.rs::Pace)):

- **It starts at 800**, and doubles for as long as that lands at least a tenth more rows a second. At most 64 MiB of the file is in flight.
- **Once two rounds in a row are no faster** it goes back to the rows it had when it was fastest and keeps them for eight rounds. Then it tries a fifth fewer,
  which it keeps if that is as fast, and a quarter more if it is not. A round is as many rows as may be in flight, and 25 ms at least. One in which something else held the rows back, such as the reading of the file, is
  not judged, nor is the first after a change.
- **Under 3,200 rows it grows without being judged**, unless a node shed some. That is what every import had in flight before, and on disks, where a round of a
  hundred rows takes as long as one of three thousand, chance would shrink it.
- **It doubles only while a round takes under a second, and grows no more past two and a half**, since a row waits for about a round and a write is
  given five seconds. Past that half as many are tried, and kept only if as many rows land: a cluster on disks takes long over a write however few
  it is given.
- **It halves when a write is shed or is not done in its time**, once for all that were sent before it halved. It then doubles
  until it is half of what was too much, so that a cluster which stalls is soon given as many again, and grows by a quarter from there. Rows
  that are sent again go first and are held to it as new ones are. A lost
  connection or a group with no leader says nothing of the load, and changes nothing.

The title says how many rows are done, of how many, and how many a second. As an import ends, [the log](#the-log) is told, at `info`, how many rows were shed and
the most that were in flight. Two rows of one key are never in flight together, so the later in the file is the one that stays.
(One key spelled two ways is found where only case and punctuation differ. A time written in two offsets is not.)

What becomes of a row that does not land:

| Its answer | What is done |
| --- | --- |
| It was refused, as by `IF NOT EXISTS`, or is too large | It goes to the refused file, and the import goes on |
| The node did not run it: it was shedding, had no leader or no quorum | It is sent again, for up to 30 s, what it waits for other rows not counted |
| Nobody knows: the connection was lost, or the write timed out | It is sent again where rows replace, which is safe. With `IF NOT EXISTS` a second try could be refused for the first's row, so it goes to the refused file as one that *may have been inserted*, and the import stops |
| Anything else, such as no [grant](../features/authorization.md) | It goes to the refused file, and the import stops |

**The refused file is beside the source**, `movies.refused.csv` for `movies.csv`, or `movies.refused-2.csv` if that is there. It has the source's
format and columns and one more, `refusal`, with the line each row was on and why. `IMPORT` passes over that column, so the file is put right and imported
as it is. It is written as rows are refused, so an import that stops leaves it. (In a table with a field named `refusal` the column is `refusal (2)`.)

**An import that stops says where**: how many rows landed, and the line of the first that was not sent. `Ctrl-c` stops one once the
bundles in flight are answered.

**It was measured against 32 bundles in flight** on side clusters of titan, hyperion and europa (2026-12-25, six rounds a side,
[the report](../../../shoalctl/results/import-pace/README.md)):

| Storage and rows | 32 bundles, rows a second | Following the cluster | |
| --- | --- | --- | --- |
| NVMe, narrow | 59,079 (55,735 to 64,356) | 64,919 (59,557 to 74,234) | 1.10 times, ranges overlapping |
| NVMe, 1.7 KB | 24,364 (23,620 to 25,248) | 25,020 (24,251 to 27,630) | 1.03 times, ranges overlapping |
| Hard disks, narrow | 7,421 (6,184 to 8,453) | 38,047 (23,015 to 49,464) | **5.1 times, ranges disjoint** |

100,000 rows of 1.7 KB on hard disks stopped early in five imports of six with 32 bundles and four of six without, since the cluster itself
[takes nothing for half a minute at times](../appendix/known-issues.md#568-a-cluster-whose-logs-are-on-disks-can-take-no-write-for-half-a-minute-under-sustained-wide-writes). No write
was shed in any run, so whether fewer are is not shown.

A hundred thousand keyword rows took 3.0 s to be checked and imported, 0.4 s of it the check (jove, 2026-12-24, the median of three runs,
the node and shoalctl both debug builds), with the 32 bundles in flight it had then. With 8 it took as long.

### A row shown whole

Since 2026-12-23 a row can be read without scrolling sideways, each field on lines of its own with its whole value, as psql's `\x` and
MariaDB's `\G` do it ([`RowsAs`](code:shoalctl/src/components/tab/detail.rs::RowsAs)):

| Vim | Plain | Action |
| --- | --- | --- |
| `r` | `Space i` | Show the row under the cursor beside the rows, or put it away |
| `R` | `Space x` | Show every row so, in place of the cells, or go back to them |
| `J` / `K` | `Alt-Down` / `Alt-Up` | Scroll either by half a screen |
| `Esc` | `Esc` | Drop the selection, or with none go back to the cells |

```text
┌Row 1───────────────────────────────────────────────┐
│id        550                         u64  partition│
│title     Fight "Club"        String  filter, update│
│overview  A clerk who cannot sleep            String│
│          meets a man who sells soap.               │
│genres    ["Drama", "Thriller"]          Vec<String>│
│6 lines                                             │
└────────────────────────────────────────────────────┘
```

- **The pane follows the cursor.** It is on the right half of results 100 columns wide or more, and on the lower half of any narrower. Another
  row is read from its start, and moving to a column brings its field into view. The wheel scrolls it while it is over it.
- **Each field says its type and its roles**, a `?` after a type that may hold no value. A projection's fields are its table's. An aggregate's total
  and a listing are no table's, so theirs say nothing.
- **A value is all there**, however long. Text keeps its own line ends and is folded after a word. A string that is a JSON object or list is laid out a
  value a line in colour. A list or a map is on one line if that has room, else an item a line, and so is a
  struct since [F186](../features/typed-grid-values.md). What cannot be read back is drawn as it arrived.
- **In the expanded rows up and down go over the fields**, then into the next row, and left and right go to the same field of the row before or
  after. They start at the cursor's row. A selection, an edit, a copy and a delete are of the same cells and rows as in the grid.
- **What is typed, staged or deleted is seen in both**, as it is in the cells. A value is typed in the expanded rows where it is, on one
  line, and in its cell while the pane is up.
- **A tab keeps the way it shows rows** from one query to the next, and a new tab starts with the cells. The pane, the expanded rows and
  [the histogram](#a-columns-histogram) are one choice, so one at most is up, and so is [the route](#what-a-query-cost-and-where-it-went)
  since 2026-12-24.
- **Only the rows on screen are laid out**, and a scan's [next page](#paging-a-scan) is asked for as it is from the cells: by a move or a scroll
  down to within a screen of the last row.

### Results side by side

Since 2026-12-24 results are shown in several panes, so a result before a change is beside the one after it. Run a query, split the pane, run
it again, then compare ([`Matched`](code:shoalctl/src/components/tab/compare.rs::Matched)):

```text
┌Film · Results──────────────────┐┌Film (held) · Results───────────┐
│  # │ id │ title      │ score   ││  # │ id │ title      │ score   │
│  1 │  1 │ Heat       │   8.2   ││  1 │  1 │ Heat       │   8.2   │
│≠ 2 │  4 │ Alien      │   8.5   ││≠ 2 │  4 │ Alien      │   8.4   │
│                                ││+ 3 │  5 │ Brazil     │   7.9   │
│+ 3 │  7 │ Ronin      │   7.3   ││                                │
│compared with Film (held): 1 only here, 1 only there, 1 differs · 3 rows
```

- **A split holds a copy of the rows as they are**, in a tab of its own named after the first and `(held)`, and the keys stay where they were
  ([`Tab::held_copy`](code:shoalctl/src/components/tab.rs::Tab::held_copy)). It has no edit staged in the first, and a scan goes on in the first alone:
  the copy's line says that there was more to read. A query run in it makes it a tab like any other. With no rows to hold, the new pane has an empty tab.
- **There may be any number of panes**, each split again either way until a half would have under 24 columns or 7 lines. Moving to the next tab goes past
  those that other panes show, and opening one of them goes to its pane. A tab closed takes its pane with it, and a pane closed keeps its tab.
- **`D` compares with the pane left last**, which after a split is the copy, and **`T` only scrolls the two together**. The same key again stops it, and so
  does either tab leaving its pane. A third pane may be gone to meanwhile.
- **Rows are matched by their keys**: every partition and sort field of a row, the path of an object, the value of a group. Both are drawn in the order
  of the pane with the keys, a sort there too, and **a row only one has is an empty line in the other**.
- **Each mark is a character and not only a colour**: `+` for a row the other does not have, `≠` for one with a value that differs, whose cell is magenta, and
  `?` for one the other may have. **`+` is only said where the other result is whole.** A scan with more to read, or that let its earliest rows go, may
  have the row, so it is `?` until the scan ends.
- **Values are compared as they arrived**, by the names of their columns. An edit staged is no difference until it is sent and read again. A column only one of
  them has is named under the rows.
- **`}` goes to the next difference and `{` to the one before** (plain `F7` and `Shift-F7`), since 2026-12-25
  ([`Grid::go_to_difference`](code:shoalctl/src/components/tab/grid.rs::Grid::go_to_difference)): a line a press, marked `+` or `≠` in either pane, and never
  a `?`. The cursor stays in its column if that value differs, and else goes to the first that does. **A row only the other pane has is gone to as the empty
  line it is here**, which is said under the rows, and the other pane's cursor is on the row. A move up or down from there is to the row over or under it.
  Past the last one the cursor stays, that is said, and both scans are asked for their next page.
- **Two results with no key in common are not compared**, and it is said why: rows of two tables, or a projection without its whole key. `T` goes line by line
  with those.
- **A move near the end asks both scans for their next page**, and a page's arrival asks for none, as [ever](#paging-a-scan).
- Rows [a field a line](#a-row-shown-whole) have the marks, and no empty lines, since a row's height is its own.

Matching 10,000 rows with 10,000, which each page of a scan compared does again, took about 11 ms of a frame (an unoptimized build on jove, one run,
2026-12-24). The UI waits for it.

### Watching a query

`WATCH 5s <SELECT, SCAN, LIST or SHOW>` runs a query, then again every 5 seconds, and marks what changed since 2026-12-24
([`Watch`](code:shoalctl/src/components/tab/watching.rs::Watch)). It is shoalctl's own statement and never reaches a node. The interval is written as a
deadline is, `500ms`, `5s` or `2m`, is 2s if left out, and is 100ms at least. **`W` (plain `Space W`) watches the query the rows shown answer, every 2s**, and
stops a watch:

```text
┌Results (watching every 1s · run 9)───────────────────
│  # │ keyword │ order │ title         │   id
│* 1 │ alien   │ b     │ ALIENS (1986) │  679
│+ 2 │ alien   │ c     │ Alien 3       │ 8077
│1 row gone · 2 rows · 172 B · 1.9ms
```

- **What changed is marked for three runs**: a value that changed is bold green, with `*` by its row's number, and a new row has a `+`. The rows gone are
  counted under the rest ([`Changes`](code:shoalctl/src/components/tab/watching.rs::Changes)). While two panes are [compared](#results-side-by-side), that comparison's marks are drawn instead.
- **Rows are matched by their keys**, as a comparison's are, and the cursor stays on its row wherever the next run has it, in a sorted grid too. An answer
  without its whole key is matched by whole rows, so a row that changed is one gone and one new.
- **A run never overlaps the one before it.** The next is waited for only once a run has ended, and begins at the next whole interval since that one began. So a
  run of 7 s watched every 5 s begins every 10. One that has been out for a second, or for the interval where that is shorter, is said to be in the title.
- **A run is shown whole.** The rows before stay up until all of the next are in.
- **A `SCAN` of rows and a `LIST` with no `LIMIT` get one of 1,000.** One that is written is kept, whatever it is, and every row to it is read and held in memory
  at each run. An aggregate reads its table to the end each time. **Where a run met its limit, a row the next does not have is not said to be gone**, and one
  it did not have is marked `?`, not `+`, since it may have been past the limit.
- **No run replaces rows that something is being done to**: with an edit staged or being sent, a cell or a row being typed, a write previewed or cells
  selected, the title says `held while edits are staged`, or whichever it is, and no run is sent. One that was out already is dropped.
- **A later run that fails is said under the rows**, which stay up, and the next is tried, so a watch goes on over a node that restarts. A first run that fails
  ends the watch. A `SELECT` that finds no row is no failure here: its row can be waited for.
- **It goes on in a tab that is not shown**, whose label has a `↻`. It ends with the key, `Ctrl-c`, anything else run in its tab, or its tab closing.
- **The history has one entry a watch**, ended by its first answer, and an export or a held copy is of the query and not of the watch.

An aggregate's past totals are drawn under it, a line a column
([`Trail`](code:shoalctl/src/components/tab/trail.rs::Trail)):

```text
│* 1 │       29
│COUNT(*) ▁▁▁▂▃▄▄▆▆█ least 20 · greatest 29 · +2
```

The line is drawn from the least to the greatest of the last 512 runs, with the newest last, and what a whole number changed by since the run before is said after
them. A run that failed leaves a gap. A total [by group](#a-count-by-group) has the marks and no such line.

### Paging a scan

A `SCAN`, a `LIST` with a `LIMIT` and an ordered `SCAN` are read a page at a time, as far as they are looked at. Since 2026-12-23:

- **The next page is asked for as the cursor or the view moves down to within a screen of the last row held.** Moving up asks for
  nothing, and neither does a page coming in, so a tab left alone never reads its table to the end.
- **`G` goes to the last row and on.** It asks for the next page, and the cursor goes to the new last row once that comes. Any
  other key over the rows, or a scroll, leaves the cursor where it was put.

Under the rows, a line says how many there are and whether more will come, and a second how far the scan has got
([`Progress`](code:shoalctl/src/components/tab/progress.rs::Progress)):

```text
472 rows so far, more as you move down
7% · 472 rows · 5 pages · 164.2 KiB · 31,545 rows/s · 14ms · 3 nodes
```

- **The percent is of the 4,096 tablets read to their end.** They hold about as many keys each, so it is close to the share of the
  rows, and not exactly it. An ordered scan has none, since it reads its tablets side by side.
- **The rows a second are the nodes' and the network's, not yours.** They are the rows the pages handed out over the time any page was being
  read: two read at once are counted once, and the time you took between pages not at all. That time is drawn after them. Where there is no
  room for the whole line, the rate is left out first.
- **The bytes are those of the pages' bodies**, since 2026-12-24, as the client counts a scan's. An aggregate's pages have none, what they came
  to being in their heads, so its line says none.
- **Each node is named by the address clients reach it at**, with the pages that came from it: `this node` for a standalone one. Those there is
  no room for are counted.
- **An ordered scan's pages are its tablets' own**, often more rows each than the 200 the grid takes at a time, so it counts fewer pages than were asked for.
- **Pages that hand out no row are counted too.** A filter that matches little reads many, and until its first row the title says how
  many were read.

The line above it says why a scan ended: `everything was read`, `its LIMIT was reached`, `then cancelled`, or `then refused:` and the
refusal's name, whose whole text is by the query box. A page of a cluster holds the tablets one shard leads, so its pages are smaller than a standalone
node's: 10,000 small rows were 66 pages on three nodes of two shards each and 11 on one of two.

### An aggregate's running total

A `SCAN COUNT(*)`, or a `SUM`, `MIN`, `MAX` or `AVG`, reads its table to the end by itself. ~~Its total was drawn once, when it ended, so a
long count looked like a hang.~~ Since 2026-12-23 the total is drawn again at each page folded into it
([`run_total`](code:shoalctl/src/components/tab.rs::run_total)):

```text
┌Results (reading the table... ⠼ 2.4s)───────────────────────────────
│# │ COUNT(*) │       AVG(minutes)
│1 │   852105 │ 119.47839996244595
│running total
│56% · 852,105 rows · 13 pages · 342,509 rows/s · 2.4s · this node ×13
```

- **A key writes a count**: [`Ctrl-t`](#the-schemas-sidebar) on a table in the sidebar, and [`f c`](#from-a-value-to-a-query) on a filter value.
  `f c` on a partition key writes a `SELECT`, whose total is one answer and is drawn once.
- **The line under the total says how much it is of**: `running total` until the table is read, then `final total`. It is
  `partial total, cancelled` after `Ctrl-c`, and `partial total, refused:` with the refusal's name if a page was refused, the total got to left up.
- **The line below is [a scan's](#paging-a-scan)**~~, with how long pages have been read for as well~~, whose time every scan has since 2026-12-24. Its rows are those counted, so with a
  `WHERE` they are the rows it kept, and its rows a second are of those too.
- **A running `MIN`, `MAX` or `AVG` is of the pages read so far**, and may still move either way it can. Only a final one answers the statement.
- **Nothing has to be pressed.** Moving over the total asks for nothing, and the title's time is of the whole count.
- **A terminal that draws slowly does not slow the count.** The newest total waits for the UI in one place
  ([`FoldedSlot`](code:shoalctl/src/components/tab.rs::FoldedSlot)), so a UI that is behind draws that one next and skips those it missed, and
  `Ctrl-c` never waits behind a queue of them.

The figures above are of one shard of a debug build on jove, over 1,500,000 small rows. They show the display and measure nothing.

### A count by group

A `SCAN` with a `GROUP BY` ([F191](../features/grouped-aggregates.md)) draws a group a row, its value first and the largest group at
the top, and reads its table to the end by itself as any aggregate does
([`run_groups`](code:shoalctl/src/components/tab.rs::run_groups)):

```text
┌Results (reading the table... ⠴ 0.5s)────────────────
│# │ status   │ COUNT(*) │         AVG(score)
│1 │ NULL     │    18570 │ 4.9731663974151745
│2 │ Released │    18317 │  4.980608178195146
│3 │ Rumored  │     6003 │  5.034649341995666
│4 │ NULL     │     4793 │  4.426246609639057
│running total, 4 groups
│11% · 47,683 rows · 1 page · 112,148 rows/s · 0.4s · this node ×1
```

The first row's status is the text `NULL`, and the last's is no value, drawn faint. It was driven by hand on jove on 2026-12-23, over 400,000
rows on a standalone node of a debug build: by a field of four values, by one with a value a row, cancelled, and with both
distinct counts. The figures measure nothing.

- **While it runs the 1,000 largest groups so far are drawn**, and the line under them says how many there are: `running total, the
  largest 1,000 of 45,466 groups`. Every group is drawn once the total is final, however many there are.
- **It is drawn at most ten times a second**, and less often as its groups grow, since finding the largest goes over them all.
- **The cursor stays on its row's number**, not on its group: a group may move up as its count grows.
- **The rows of no value are a group too**, drawn `NULL` as a null is. A text that reads `NULL` is drawn as text.
- **`Ctrl-c` keeps the groups drawn last**, said to be partial, and so does a page that is refused.
- **By several fields** ([F194](../features/group-by-several-fields.md)) a row has a column for each, in the order the statement names
  them, and a group is told from another by them all, in [results side by side](#results-side-by-side) and a watch.
- **`COUNT(a, b)`, `COUNT(DISTINCT f)` and `APPROX_COUNT_DISTINCT(f)`** with no `GROUP BY` draw one row, as a total does. An estimate is
  drawn `~1234`.
- **A field with a value a row takes this terminal's memory for every one**, since the client holds every group. ~~No key writes a
  `GROUP BY` yet.~~ [`f h`](#from-a-value-to-a-query) writes one.

### A table's largest and busiest partitions

Since 2026-12-25 two statements say which partitions make a node fuller or busier than the rest ([F193](../features/hot-partitions.md)):

```text
┌ Query ───────────────────────────────────────────────────────┐
│SHOW BUSIEST PARTITIONS OF MovieRelease OVER 5s LIMIT 3       │
└──────────────────────────────────────────────────────────────┘
┌Results───────────────────────────────────────────────────────┐
│# │ year │ month │  id │ queries │ reads │ writes │ per_second│
│1 │ 2007 │     6 │  77 │     462 │   356 │    106 │       92.4│
│2 │ 2000 │    11 │  70 │       4 │     4 │      0 │        0.8│
│3 │ 2003 │     2 │ 193 │       4 │     4 │      0 │        0.8│
│3 rows, its LIMIT was reached                                 │
└──────────────────────────────────────────────────────────────┘
```

- **`SHOW LARGEST PARTITIONS OF <table>`** ranks them by the bytes of one copy. No row is read but those that name the partitions shown.
- **`SHOW BUSIEST PARTITIONS OF <table> OVER 10s`** counts the queries that name each from when it is run, so it answers once that time is up. Nothing
  from before is known, and scans are not counted.
- 20 are shown unless a `LIMIT` says otherwise, 1,000 at most.
- **`f p` opens the partition under the cursor** as [its `SELECT`](#from-a-value-to-a-query). The rows are sorted, copied and exported as any others are, and
  written by [a script](#running-a-script). They are no rows of the table, so none can be edited or deleted here.
- **What is missing is said under the rows**, and on stderr by a script: a member or a shard that did not answer, tablets there was no time for, how many more
  queries a partition may have had, and the partitions whose key is `NULL` as they hold no row, by their identities.
- A pass over the partitions has 60 seconds, or the session's [deadline](#how-a-session-reads).
- **It asks every member**, so a session pinned to one by `SET NODE` is refused. It needs `scan` on the table, and a cluster at wire 35.
- [Watched](#watching-a-query), its rows are matched whole, since their figures are no key: one whose figures moved is a new row.
- `Ctrl-c` stops waiting. The nodes go on until the time is up, and count for four at once at most.

### A selected column's summary

Since 2026-12-23 a selection of more than the cell under the cursor is summed in the status bar, as a spreadsheet sums one
([`Summary`](code:shoalctl/src/components/tab/summary.rs::Summary)). `C` selects a column, and `v`, `x` and `%` [the rest](#keys):

```text
 NORMAL   score, all 1,000 rows loaded, more to read · sum 4071.7 · mean 5.0706102 · least 0.1 · greatest 9.9 · 803 values · 197 nulls · 80 distinct
 NORMAL   title, all 2,000 rows loaded, more to read · 2,000 values · 0 nulls · 2,000 distinct · least film 0 · greatest film 9995
```

- **It is of the rows loaded, and says so.** It reads nothing: `more to read` is a running scan's, and `not all read` one's that was
  cancelled or refused. Rows [a long scan let go](#paging-a-scan) are in no figure and are counted as `let go`. A total of the whole
  table is [an aggregate's](#an-aggregates-running-total).
- **A selection over several columns is summed by the one the cursor is in**, which is named. Moving across a block reads each in turn.
- **The figures go by the column's type.** A number has a sum, a mean, a least and a greatest, a string a least and a greatest,
  and anything else, such as a time, an enum or a list, only its counts. A null is in none but its own count.
- **A sum of whole numbers is exact.** One of floats is drawn to 12 digits and a mean to 8. A NaN makes a sum NaN and is neither end,
  as in [a scan's aggregate](../features/shard-aggregates.md).
- **It is of the values as they were read.** An edit counts once it is applied, and a deleted row no longer does.
- **On a narrow terminal the last figures are left out whole**, an ellipsis in their place. Which rows it is of is never one of them.
- **A frame costs nothing for it** while the selection and its rows are as they were
  ([`Grid::summary`](code:shoalctl/src/components/tab/grid.rs::Grid::summary)). Folding a column of 10,000 rows, the most a scan's grid keeps, took
  0.42 to 0.64 ms by its type (the median of 201, a release build on jove, 2026-12-23).

### What a query cost and where it went

Since 2026-12-24 every answer says what it cost, measured where the client received it:

| What ran | What is said of it |
| --- | --- |
| A `SELECT` | `3 rows · 1.0 KiB · 2.2ms` under its rows: the answer's bytes on the wire, and how long it was waited for |
| A write from the query box | `inserted one row into Movie`, then the same two |
| A `SCAN`, a total, a `LIST` | [The scan's line](#paging-a-scan): its rows, pages, bytes and rate, and how long pages were being read for |
| A bucket's tree | The same line at the foot of the tree, of the listing's pages |

`t` (`Space n`) opens a pane beside the rows that says where the row under the cursor is held, and follows the cursor
([`Routed`](code:shoalctl/src/components/tab/route.rs::Routed)). Under that are the pages the rows came in. `t` or `Esc` puts it away, and
`J` and `K` scroll it.

```text
┌Route────────────────────────────────────────────────────────────────────┐
│SELECT * FROM Movie WHERE id = 3926                                      │
│would be sent to 127.0.0.1:23000, which holds a copy, as a read at ONE   │
│needs                                                                    │
│                                                                         │
│tablet 1229 of 4,096 · group ec4a8174c1fa228e                            │
│  127.0.0.1:23020 · slot 0 · leader                                      │
│  127.0.0.1:23000 · slot 0                                               │
│                                                                         │
│by the client's topology 12, nothing was sent                            │
│                                                                         │
│pages by member                                                          │
│  127.0.0.1:23010                                                        │
│    1 page · 91 rows · 31.6 KiB · 64 tablets · 6.7ms · slowest 6.7ms     │
│  127.0.0.1:23020                                                        │
│    2 pages · 202 rows · 70.2 KiB · 128 tablets · 14ms · slowest 7.7ms   │
│  127.0.0.1:23000                                                        │
│    2 pages · 179 rows · 62.4 KiB · 128 tablets · 13ms · slowest 7.7ms   │
│                                                                         │
│every page, the newest first                                             │
│  #5 7.0ms · 97 rows · 33.8 KiB · 127.0.0.1:23020 · tablets 7 to 196     │
│  #4 6.0ms · 82 rows · 28.8 KiB · 127.0.0.1:23000 · tablets 1040 to 1229 │
```

It was driven by hand on jove on 2026-12-24, over 6,000 movies on three nodes of a debug build on one machine, placed at a factor of two. The
figures measure nothing. A page's tablets are the first and the last it read any of, with others between them that it did not.

`EXPLAIN <SELECT or write>` says the same of a query before it is sent, in the query box and in [a script](#running-a-script). It is
shoalctl's own statement, as `SET` is.

- **It says where a query would be sent, never which node answered.** An answer names no node, and the topology may have changed since.
- **Nothing is sent for either.** The route is the client's own ([`Shoal::route_of`](code:shoal-client/src/client.rs::Shoal::route_of)), so
  looking moves no turn: where members take reads in turn, it names the one the next read goes to. So a read-only session may `EXPLAIN` a write.
- **It follows the session.** `SET LEVEL QUORUM` sends a read to the leader, and `SET NODE` sends everything to the member it names.
- **A leader is the one the weights prefer**, or the one a write was told of, which it says.
- **The latest 1,000 pages are kept**, and each member's totals are of every page. A page's time is from when it was sent to when its whole
  answer was in, and a member's leaves out what two of its pages overlap.
- **`EXPLAIN` of a `SCAN` or a `LIST` is refused by name**, since they read tablets of every member, and so is one of a `SET` or a `SOURCE`.
- **On a standalone node** a key has its tablet and no members.

### A column's histogram

Since 2026-12-23 `H` (`Space h`) draws how often each value of the cursor's column is held, in a pane beside the rows
([`Histogram`](code:shoalctl/src/components/tab/histogram.rs::Histogram)). It follows the cursor to another column, and `H` or `Esc` puts it away.

```text
┌Histogram of runtime───────────────────────────────┐
│60 – 69   ████▋                             25 2.5%│
│70 – 79   ████████▌                         46 4.6%│
│80 – 89   █████████████▌                    73 7.3%│
│90 – 99   █████████████████████▍          115 11.5%│
│100 – 109 ██████████████████████████▋     143 14.3%│
│110 – 119 ██████████████████████████████  161 16.1%│
│120 – 129 █████████████████████████████▎  157 15.7%│
│130 – 139 █████████████████████▉          118 11.8%│
│140 – 149 ██████████████▉                   80 8.0%│
│150 – 159 ██████████▌                       57 5.7%│
│160 – 169 ████▎                             23 2.3%│
│170 – 179 ▎                                  2 0.2%│
│                                                   │
│runtime, all 1,000 rows loaded, more to read       │
└───────────────────────────────────────────────────┘
```

- **Numbers are put in at most 20 buckets**, of the narrowest width that is 1, 2 or 5 times a power of ten. A whole number's
  bucket is drawn by its first and last (`90 – 99`), or as the number alone where each has its own. A float's ends short of the
  next (`0.5 to <1.0`). A bucket nothing is in is drawn too. A NaN and an infinity have bars of their own.
- **Anything else is drawn by its 20 most common values**, ties by their text, and the others are counted on one line.
- **Every row is counted once.** The nulls and the other values have a count and a share but no bar, so the bars are measured by the
  longest among themselves. A bar of any row at all is a mark.
- **It is of the rows loaded, and says so** as [a summary](#a-selected-columns-summary) does: every row held, or those of a selection of
  more than the cell under the cursor. An edit counts once it is applied, and a deleted row no longer does.
- **A whole table's is that of its groups.** `f h` runs `SCAN COUNT(*) FROM t GROUP BY f` and draws it so, and `H` draws any
  [count by group](#a-count-by-group), whichever column the cursor is in. A count by several fields is drawn by the one the
  cursor is in, its rows summed over the others, or by the first from a figure's column. Each group weighs what its `COUNT(*)` says, and a statement
  without one is asked to name it. While it runs the smallest groups past 1,000 are counted together as not drawn yet.
- **A frame costs nothing for it** while the rows, the selection and the column are as they were
  ([`Grid::histogram`](code:shoalctl/src/components/tab/grid.rs::Grid::histogram)). Folding a column of 10,000 rows took
  0.20 to 0.65 ms by its type (the median of 201, a release build on jove, 2026-12-23).

### The schema's sidebar

Since 2026-12-23 `Space b` shows every table and bucket of the schema beside the results
([`Sidebar`](code:shoalctl/src/components/sidebar.rs::Sidebar)). It is hidden until then.

```text
┌Schema────────────────────────────┐
│filter: keyw                      │
│▸ MovieByKeyword   48.1k  11.2 MiB│
│▾ Movie             1.2M   3.4 GiB│
│   keywords              Vec<Strin│
│48,102 partitions, 11.2 MiB       │
│read 3s ago                       │
│ctrl-t counts                     │
│enter opens, right more, esc out  │
└──────────────────────────────────┘
```

| Key | Action |
| --- | --- |
| Any character, or a paste | Filter by it |
| `Up` / `Down` | Move to the previous or next line |
| `Right` / `Left` | Show or hide what the table holds |
| `Enter` | Open what is under the cursor |
| `Ctrl-t` | Count the rows of the table under the cursor |
| `Backspace` | Delete the filter's last character |
| `Esc` | Clear the filter, or with none leave the sidebar |
| `Tab` | Leave the sidebar, its filter kept |
| `Ctrl-c` | Cancel [what the tab is running](#what-a-tab-is-running) |

The keys are the same in both presets. A click goes to a line, and the wheel moves the cursor.

- **It asks the server nothing for the schema.** It lists what the client was built with, so it cannot disagree with what a query is
  bound to. The two tables [a bucket generates](../features/bucket-schema.md) are not listed, since no query reaches them.
- **A table holds** a line for each column, with its type (`?` after it if it is optional) and every role it was declared
  with, then its projections, then its [declared order](../features/declared-order.md) if it has one. A line too wide for the
  sidebar has its type and roles in the foot.
- **Opening writes the statement into the query box and runs it**: `SCAN <table>` for a table or a column of it,
  `SCAN <projection> FROM <table>` for a projection since [F197](../features/shql-scan-projection.md), and `LIST <bucket>` for a bucket, which opens [its tree](#browsing-a-bucket).
- **`Ctrl-t` counts a table's rows** from any line of it, by the statement `SCAN COUNT(*) FROM <table>`, opened and run the same way
  ([`Sidebar::count_under_cursor`](code:shoalctl/src/components/sidebar.rs::Sidebar::count_under_cursor)). The total [moves as it
  runs](#an-aggregates-running-total). A bucket has no such statement, so its line's foot does not name the key.
- **A declared order's scan is written and not run**, since it needs a value for each field that places a partition:
  `SCAN Reading UNDER sensor = `, the cursor where the first goes.
- **It opens in a tab of its own**, named after the table or the bucket, unless nothing was typed or run in the active one yet.
  So no rows, staged edits or running query are lost to it. ~~The tab keeps that name whatever is run in it next.~~ Since 2026-12-26 the next query run in it [names it](#tab-names).
- **The filter looks in the names** of tables, buckets, columns and projections, in any case. What is found by its own name
  comes first, and a table found by a name under it shows only the lines found, unless it was unfolded.

#### What each table and bucket holds

Since 2026-12-23 each table's line has its partitions and bytes at its right, and each bucket's its objects and bytes, from the
cluster's own figures and with no scan ([`Read::of`](code:shoalctl/src/figures.rs::Read::of)). The foot has them whole for the
line under the cursor, and under that when they were read.

- **They are the `Stats` read's** ([F52](../features/cluster-stats.md)), summed over the members. Each member's *led* figures are
  summed, so a partition is counted once and not once a replica.
- **They are read every 5 s, and only while the sidebar is shown.** A read is one admin request, or two where the node reached does
  not lead: only the control leader holds every member's figures.
- **A partition is not a row.** A sorted table holds many rows a partition. `SCAN COUNT(*) FROM <table>` counts rows.
- **They trail what was written.** A partition is counted once its table's archives hold it, so not until its writes are
  compacted, and an object at its bucket's next reclamation pass.
- **A member that cannot be read leaves the last figures of every member**, faint, and the foot says `stale`, how old they are and
  why. A sum without that member would make a table look smaller than it is. With no read of every member yet, the foot says
  `partial` over the sum of those that can be read. A member that stays down keeps the figures as they were.
- **A zero is never drawn**, since a table just written says it as an empty one does. The line has its name alone, and the foot
  `nothing counted yet`, or the statement that opens it where no member spoke of it.
- ~~**A standalone node has none**, since it answers no admin read, and the foot says so.~~ **A standalone node has them too**, since
  [F182](../features/standalone-stats.md) (2026-12-26). One built before that refuses the read, and the foot says so.
- **A sidebar too narrow** for both drops the bytes, then the count, and never any of a name.

### From a value to a query

The cell under the cursor can be asked what it implies, with no key or `WHERE` typed
([`Drill`](code:shoalctl/src/components/tab/drill.rs::Drill)). `f` (`Space f` in the plain preset) waits for a second key, and
the overlay lists the queries that this cell can be asked. For a row of `Credit`, partitioned by `person` and sorted by `title`:

| Key | On | What it runs |
| --- | --- | --- |
| `f f` | a filter field | `SCAN Credit WHERE job = 'Director'` |
| `f c` | a filter field | `SCAN COUNT(*) FROM Credit WHERE job = 'Director'` |
| `f f` | an empty cell of any optional field | `SCAN Credit WHERE character IS NULL` |
| `f c` | an empty cell of any optional field | `SCAN COUNT(*) FROM Credit WHERE character IS NULL` |
| `f c` | the partition key | `SELECT COUNT(*) FROM Credit WHERE person = 'Peter O''Toole'` |
| `f h` | any field that [can be grouped by](../features/grouped-aggregates.md) | `SCAN COUNT(*) FROM Credit GROUP BY job` |
| `f h` | several columns selected | `SCAN COUNT(*) FROM Credit GROUP BY title, job` |
| `f p` | the partition key | `SELECT * FROM Credit WHERE person = 'Peter O''Toole'` |
| `f n` | the sort key | `SELECT * FROM Credit WHERE person = 'Peter O''Toole' AND title > 'Movie 016' LIMIT 4` |
| `f o` | a field that places or orders a [declared order](../features/declared-order.md) | `SCAN Rating UNDER movie = 1 FROM day = 5` |

- **It runs in a tab of its own**, named after the table, with the statement in its query box to be read, changed and run
  again. The tab it was asked from keeps its rows, its staged edits and its scan.
- **`f c` has the nodes count.** Only the total comes back, [drawn as it runs](#an-aggregates-running-total), and the statement can be
  edited into a `SUM` or any other aggregate. How many of the rows already loaded have a value is
  [a selected column's summary](#a-selected-columns-summary). A partition's rows cannot be counted so yet, since aggregates
  [fold scans alone](../appendix/todos.md#a-partitions-totals-folded-on-its-shard).
- **An empty cell asks for no value** ([F196](../features/null-tests.md)), `IS NULL`, and its field need be no filter. `NOT` typed into the statement asks for the rows
  with one.
- **`f c` on a partition field counts its partition** ([F195](../features/partition-totals.md)), every field of its key named as `f p` names them, on the
  shard that holds it. It does so where the field is a filter too.
- **`f h` names no value**, so it is asked of a field whatever its role and whatever the cell holds. Its tab opens with
  [the histogram](#a-columns-histogram) up beside the groups, over the whole table: a `WHERE` of the statement the row came from
  is not carried over. A list, a map or an enum of the schema's own is refused by name.
- **`f h` over a selection of several columns groups by them all**, left to right, up to six. A selection of whole rows picks no column, so
  it groups by the cursor's.
- **`f n` reads as many rows as the statement its row came from**: the `LIMIT` that ran, whatever the query box has said since,
  and none where there was none, which reads the rest of the partition.
- **A partition key of several fields is named whole** by `f p` and `f n`, from any of its fields, with the row's own values:
  `SELECT * FROM MovieRelease WHERE year = 1999 AND month = 3 AND id = 603`. SHQL could name none until
  [Resolved #41](../appendix/resolved/shql-composite-partition-key.md) (2026-12-23).
- **`f o` starts at the row itself**, since `FROM` includes it, and hands out the order's entries: its placement, order and
  covered fields. `ROWS` added to the statement reads whole rows.
- **The value is the one the row was shown with**, not one staged over it.
- **A cell that holds a `NaN` is not searched for**, since it equals nothing and the statement would find no row. An infinity is ([F184](../features/shql-nonfinite-floats.md)).
- **What does not fit is not listed**, and pressed anyway it says why on the line under the rows and opens nothing. That is a
  field of another role, a field the query needs that the answer does not show, and what SHQL has no words for: ~~a partition
  key of several fields,~~ ~~a list or a map in a `WHERE`~~ ([F186](../features/typed-grid-values.md)) and the rows past a sort key of several.

### Browsing a bucket

Since 2026-12-23 a `LIST` with no `LIMIT` opens its bucket as a tree of its objects' paths, split on `/`, in place of
rows ([`Browser`](code:shoalctl/src/components/tab/browser.rs::Browser)). A `LIST` with a `LIMIT` is still rows, paged as the cursor moves.

```text
Posters/genre-3/shelf-1/  100 objects, 106.7 KiB
name                    objects      size ▼  modified (UTC)       created (UTC)        content type
film-05713.png                      2.0 KiB  2026-12-23 03:02:36  2026-12-23 03:02:36  image/png
film-01413.png                      2.0 KiB  2026-12-23 03:02:35  2026-12-23 03:02:35  image/png
genre-3/shelf-1/film-05713.png
```

| Vim | Plain | Action |
| --- | --- | --- |
| `j` / `k` / `Down` / `Up` | `Down` / `Up` | Move to the next or previous entry |
| `Enter` / `l` / `Right` | `Enter` / `Right` | Open the directory under the cursor, or [preview the object](#previewing-an-object) |
| `h` / `Left` / `Backspace` | `Left` / `Backspace` | Go up to the directory this is in, the cursor back on the one left |
| `s` | `Space s` | Sort by the next column |
| `S` | `Space r` | Reverse the sort |
| `m` | `Space m` | Read more of a paused listing |
| `J` / `K` / `PageDown` / `PageUp` | `PageDown` / `PageUp` | Scroll the object that is open by half its pane, or swap [an image](#images) for its metadata and back |
| `f` | `Space f` | Read 64 KiB further into it |
| `Esc` | `Esc` | Close it, or with none open clear the downloads, uploads and deletes that ended |
| `x` | `Space x` | Mark what is under the cursor to [download](#downloading-objects) or [delete](#deleting-objects), or unmark it, and move down |
| `X` | `Space X` | Drop every mark |
| `D` | `Ctrl-d` | Download what is marked, or else what is under the cursor |
| `U` | `Ctrl-u` | [Upload](#uploading-objects) a file or a directory to the directory shown |
| `d` | `Delete` | Preview [deleting](#deleting-objects) what is marked, or else what is under the cursor |

- **One directory is shown at a time.** The first line says where it is, and how many objects are under it at any depth
  and their bytes. The last is the whole path under the cursor.
- **A directory counts everything under it**, and its modified time is the latest of theirs. It has no created time or
  type, so sorted by either, directories are by name. Directories come before objects whichever way the sort goes.
- **It says `incomplete` until it is not.** A listing has no order or prefix, so the whole bucket is read to know what one
  directory holds. The tree can be walked meanwhile, its counts being of what has been read. A listing cancelled or
  refused part way keeps its tree and still says so.
- **It pauses each 1,000,000 objects** ([`BUCKET_PAUSE`](code:shoalctl/src/components/tab/browser.rs::BUCKET_PAUSE)), since every object read is held in memory, until the key it
  names reads the next million.
- **The cursor stays on its entry** as more are read before it, and as the sort changes.
- **A directory whose last object is [deleted](#deleting-objects) leaves the tree**, and comes back if another lands in it.
- **Every path is itself.** `a//b`, `/a`, `a/` and `a` are four objects: an empty name is drawn `(no name)`, and the last line
  has the path as it is.

A million made-up objects took 87 MiB in 1,000 directories and 53 MiB in one. Taking in 10,000 more held up the UI for
4 ms at most in the first and 100 ms in the second, whose million entries are all on show and sorted again each time
(jove, 2026-12-23, one run of a throwaway test at `opt-level` 1, with no node).

`cargo run -p tmdb-dataset --example bucket_browser` opens the UI on a node of its own with 10,000 objects in 100 directories, and
~~three~~ five in `samples/` to preview, two of them images. Its node has a device, so a file of any length can be uploaded.

### Previewing an object

Since 2026-12-23 opening an object in the tree shows what `stat` answers of it and its first 64 KiB
([`Preview`](code:shoalctl/src/components/tab/preview.rs::Preview)), beside the tree, or under it where the results are less than 100 columns wide:

```text
┌samples/film.json───────────────────────────────────────┐
│size           93 B (93 bytes)                          │
│created        2026-12-23 03:27:20 UTC                  │
│modified       2026-12-23 03:27:20 UTC                  │
│crc64/nvme     2326b2e1d5d37aa4                         │
│etag           01a2a0f06b398cc312aa2fa2f1031ecd-1       │
│content type   application/json                         │
│encoding       identity                                 │
│cache control  max-age=3600                             │
│metadata       source = tmdb                            │
│metadata       reviewed = 2026-12-23                    │
│tag            genre = crime                            │
│                                                        │
│{                                                       │
│  "title": "Heat",                                      │
│  "year": 1995,                                         │
│  "score": 7.90,                                        │
│  "cast": [                                             │
│    "Al Pacino",                                        │
│    "Robert De Niro"                                    │
│  ],                                                    │
│  "sequel": null                                        │
│}                                                       │
│JSON, all of it                                         │
└────────────────────────────────────────────────────────┘
```

- **Nothing is read but by a key.** Opening an object that is not [an image](#images) asks for its `stat` and one range of 64 KiB at most
  ([`PREVIEW_BOUND`](code:shoalctl/src/components/tab/preview.rs::PREVIEW_BOUND)), whatever its size, and the key the last line names reads as much again from where that ended. Moving the
  cursor reads nothing: the object stays until another is opened or it is closed. Opened again, it is read again.
- **Its bytes say what they are, and its content type only what to try.** Bytes that are not UTF-8, or hold a control
  character no text has, are hex: 16 a row with their offsets and characters, or 8 in a narrow pane. Text is JSON if it
  parses as JSON and either its content type says JSON or it begins with `{` or `[`. A JSON or a character the bound
  cuts is still told as what it is.
- **JSON is laid out a value a line and coloured**, its numbers, repeated keys and order as they were stored. Other text is
  drawn as it is, uncoloured. Control characters are drawn as pictures (`␛`), so an object can't drive the terminal.
- **What is shown is of one version.** An object that changed since it was opened is read again from its start when it is
  read further, and the last line says so.
- **A refusal is shown by its name in the object's place**, such as `NotFound`, and the tree stays usable. Reading takes the
  `read` grant on the bucket, and listing it `scan`.
- **`Ctrl-c` stops the read**, and closing the object does too.

### Downloading objects

Since 2026-12-23 `D` (`Ctrl-d` in the plain preset) over a bucket's tree downloads objects to files
([`Transfers::download`](code:shoalctl/src/downloads.rs::Transfers::download)). It asks where to, under the tree, and what is running or has ended is listed there after:

```text
┌Download 102 objects, 111.4 KiB, to───────────────────────────────────────────────┐
│./picked                                                                          │
│a file there is skipped if it is the same and refused if not, ctrl-r replaces it  │
│enter downloads, esc closes                                                       │
└──────────────────────────────────────────────────────────────────────────────────┘
┌Transfers (ctrl-c cancels the latest)─────────────────────────────────────────────┐
│⠇ ./all  2634 of 10000 objects, 2.7 MiB of 10.4 MiB, 3.4 MiB/s, 2.0s left         │
└──────────────────────────────────────────────────────────────────────────────────┘
```

While the path is typed, in both presets:

| Key | Action |
| --- | --- |
| `Enter` | Download |
| `Ctrl-r` | Replace files that differ, or refuse to again |
| `Esc` / `Ctrl-c` | Close it, and download nothing |
| `Left` / `Right` / `Home` / `End` / `Backspace` / `Delete` | Move and delete, as in the query box |

- **What is marked is downloaded, or else what is under the cursor.** A mark is on an object or a directory, and stays as you go
  to other directories. The tree's first line says how many objects are marked and their bytes, one under a marked
  directory counted once. Starting the download drops the marks.
- **One object goes to the path itself**, or into it where it is a directory or ends in `/`. A directory's objects go under the
  path by what follows the directory's own, and marked ones by what follows the deepest directory that holds them all.
- **Only the path's last directory is made if it is missing**, so a path mistyped higher up is told. `~/` is your home.
- ~~**A tree still being read downloads what was read of it**, and the prompt says so.~~ **A directory is downloaded whole, though
  the tree was not read whole** (since 2026-12-23). The bucket is listed again for it, a page at a time as the files are written
  ([`source`](code:shoalctl/src/source.rs::source)), and the panel counts the objects `found so far`. The prompt says so. An
  object marked by itself needs no listing.
- **A file that is there and the same is skipped**: its length, then its CRC-64/NVME, are the object's. So a download run
  again ~~reads~~ writes only what is missing. A node knows no checksum of an object too long for its row (16 KiB unless its pool
  says otherwise), so one of those is read to compare it. A file that differs is refused, unless `Ctrl-r` said to replace it.
- **A file is under its own name only once it is whole and ~~its checksum is~~ its bytes are the object's**, each range held to its
  checksum and to one version of the object, and all of it to the object's checksum where its node knows that
  ([Resolved #560](../appendix/resolved/an-object-with-no-checksum.md)). Until then it is a
  `.shoalctl-*.part` beside it. A cancel, a failure and quitting remove that, and leave the files already done.
- **An object that changes while it is read is read again**, three times at most. One whose bytes do not match is refused.
- **Nothing is written outside the path.** An object whose path has an empty part, a `.` or a `..` is refused by name
  (`a//b`, `/a`, `a/`, `../a`), and so is one that would go through a link under the path. The rest are downloaded.
- **One that is refused does not stop the others.** The first few are named under the download, and each is in
  [the log](#the-log). A full disk ends the whole download.
- **An object is never held whole.** It is read at most 4 MiB at a time ([`RANGE`](code:shoalctl/src/downloads.rs::RANGE)), and 8 objects at once
  ([`AT_ONCE`](code:shoalctl/src/downloads.rs::AT_ONCE)), over all downloads together.
- **A download outlives its tab and its query.** The status bar counts those running, in every tab. Quitting ends them.
- **It is a read**, so a [session that may not write](#a-session-that-may-not-write) can do it, with the `read` grant on the bucket.

A thousand posters, 1.0 MiB in all, took 0.3 s, and 0.1 s to be found there already (jove, 2026-12-23, one run by hand, the node
and the UI in one debug build).

### Uploading objects

Since 2026-12-23 `U` (`Ctrl-u` in the plain preset) over a bucket's tree uploads a file or a directory to the directory shown
([`Transfers::upload`](code:shoalctl/src/uploads.rs::Transfers::upload)). It asks for the path, then previews what it found, and sends that on the next `Enter`:

```text
┌Upload (1 to 2 of 2)──────────────────────────────────────────────────────────────┐
│--- preview: enter uploads, esc forgets ---                                       │
│2 files, 29 B, to Posters/                                                        │
│2 in the tree already: replaced if they differ, ctrl-r refuses them               │
│if another writer puts to one of these paths too, both land and the later is kept │
│                                                                                  │
│      16 B  there already  stills/deep/two.json                                   │
│      13 B  there already  stills/one.txt                                         │
└──────────────────────────────────────────────────────────────────────────────────┘
```

| Key | Action |
| --- | --- |
| `Enter` | Preview the files, and then upload them |
| `Ctrl-r` | Replace objects that differ, or refuse to again |
| `Esc` / `Ctrl-c` | Close it, and upload nothing |

**A file dropped on the terminal uploads too.** A terminal pastes a dropped file's path, and a paste over the tree previews
it: one path or several, quoted or escaped as a shell would, or as `file://` URLs. If one of them names nothing, none is
uploaded. A paste where text is typed, such as the query box, is typed there ~~with its line breaks as spaces~~, and never runs anything. Its line breaks are spaces, but for the query box, which
[keeps them](#editing-a-query) since 2026-12-23.

- **A directory keeps its name and its paths** under the directory shown. Links in it, and what is no file, are left out and counted.
- **A path too long for a bucket refuses the whole upload** before anything is sent, and so does a name that is not UTF-8.
- **What is sent is what was previewed.** A file whose length or time changed since is refused.
- **An object that is there and the same is skipped, and one that differs is refused** unless `Ctrl-r` said to replace it. The
  preview marks those the tree has read, and each path is asked for again just before it is sent. An object too long for its row is read to compare it.
- **A file of up to 16 MiB is put whole. A larger one is put as its first 16 MiB and appended as much at a time**
  ([`CHUNK`](code:shoalctl/src/uploads.rs::CHUNK)), each answered before the next is read, so one chunk of a file is held. 8 files are sent at once
  ([`AT_ONCE`](code:shoalctl/src/uploads.rs::AT_ONCE)), over all uploads together.
- **The content type is guessed from the name**, and is `application/octet-stream` where it says nothing.
- **A cancel, a failure and quitting delete an object written in part.** What was being sent may still land, so it is waited for
  first. Objects already whole stay. An object that could not be deleted is named, in the panel or once the UI has exited.
- **Another writer's object is never deleted.** If one is put at the path part way, the upload of that file stops and says so. One
  chunk may have been appended to the other's object by then, since an append names only a path, and the upload says that too.
- **One that is refused does not stop the others.** A bucket that takes no write ends the whole upload.
- **An upload outlives its tab**, and what lands is in every tree that shows the bucket, with no listing read again.
- **It is a write**, so a [session that may not write](#a-session-that-may-not-write) refuses it before a path is typed. It takes the bucket's `write`
  and `read` grants.

A gigabyte took 2.3 s, and the UI's process held 18 MB more at its most (jove, 2026-12-23, one run of a test, the node in a process of its own on
the same disk, both debug builds).

### Deleting objects

Since 2026-12-23 `d` (`Delete` in the plain preset) over a bucket's tree deletes what is marked, or else what is under the cursor
([`Transfers::delete`](code:shoalctl/src/deletes.rs::Transfers::delete)). It previews every path with its bytes, and deletes them on
the next `Enter`:

```text
┌Delete (1 to 3 of 3)──────────────────────────────────────────────────────────────┐
│--- preview: enter deletes, esc forgets ---                                       │
│3 objects, 9 B, of Posters/in/                                                    │
│whatever is at a path by then is deleted, and nothing brings it back              │
│                                                                                  │
│       3 B  in/a                                                                  │
│       3 B  in/b                                                                  │
│       3 B  in/c                                                                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

| Key | Action |
| --- | --- |
| `Enter` | Delete them |
| `Esc` / `Ctrl-c` | Close it, and delete nothing |
| `j` / `k` / `Down` / `Up` | Scroll over the paths (`Down` / `Up` in the plain preset) |

- **A delete names a path and not an object.** One that another writer put there since the bucket was listed is deleted too. It is
  not looked at first, which would take twice the round trips and still leave a gap.
- **A directory is deleted whole, though the tree was not read whole.** The preview has the paths read so far, and says in yellow
  that everything under the directory goes. The bucket is then listed again for the rest, a page at a time, so objects the
  preview never named are deleted, and so are any put there meanwhile that the listing comes to.
- **An object that is gone already is no failure.** It is counted `gone already`, apart from those deleted.
- **The trees let go of each as it is answered**, with no listing read again, and of a directory with its last object. An object
  that was open beside the tree is closed.
- **64 are deleted at once** ([`AT_ONCE`](code:shoalctl/src/deletes.rs::AT_ONCE)), over all deletes together.
- **`Ctrl-c` begins no more, and waits for those that were sent.** What was deleted by then stays deleted. Quitting ends a delete
  without waiting, so those that were sent may still be deleted.
- **One that is refused does not stop the others**, and stays in the tree. A bucket that takes no write ends the whole delete, and
  so does a listing that is refused.
- **`freed` is what the deleted objects held.** Their node gives back an object's space later, as it reclaims it.
- **It is a write**, so a [session that may not write](#a-session-that-may-not-write) refuses it before it is previewed. It takes
  the bucket's `write` grant, and `scan` where the bucket has to be listed for the rest.

4,381 posters, 4.6 MiB in all, took 0.6 s (jove, 2026-12-23, one run by hand, the node and the UI in one debug build).

### Images

Since 2026-12-23 a PNG or a JPEG is drawn in the object's pane, scaled to fit it and never enlarged. It has the whole pane:
`J` swaps it for what `stat` says of it, and `K` swaps back. The last line says what it is, such as
`PNG, 640 by 360 pixels, 5.9 KiB, J shows what is said of it`. What is an image is told by its first bytes, never by its
content type.

**It is drawn in what the terminal can be trusted with** ([`Images::detect`](code:shoalctl/src/images.rs::Images::detect)). Some terminals
say they have a protocol they cannot draw, so the terminal is asked its name too:

| Terminal | Drawn with |
| --- | --- |
| anything inside zellij | half blocks |
| kitty, Ghostty | kitty's protocol |
| WezTerm, iTerm2 | iTerm2's |
| Konsole | half blocks |
| any other, or one that gives no name | sixel if it says it has it, else half blocks |

Half blocks are two pixels a character, coarse, and need only 24-bit colour. Under `NO_COLOR` they are refused by name and the object is
shown as hex, since they are nothing else ([Themes](#themes)). A terminal with a protocol still draws the image.

- **An image is read whole**, since a part of one can't be drawn: its first 64 KiB, then the rest with no key pressed.
- **One larger than 16 MiB ([`IMAGE_BOUND`](code:shoalctl/src/images.rs::IMAGE_BOUND)) or of more than 128 million pixels
  ([`PIXEL_BOUND`](code:shoalctl/src/images.rs::PIXEL_BOUND)) is refused by name**, on the last line, over the hex of its first
  64 KiB. The rest of it is never read, and none of it is decoded.
- **One that can't be decoded is shown as hex**, and the last line says why.
- **It is decoded off the UI's thread, one at a time**, since the largest takes 512 MB for a moment. A resize decodes it again:
  only its stored bytes and what was drawn are kept.
- **A terminal that does not answer delays the start by 2 s**, and gets half blocks. An answer that comes later still is thrown
  away, never taken as keys.
- **In sixel and iTerm2's protocol an image is hidden while a menu or the list of keys is open**, since the terminal would keep
  their text over it.

Drawn on 2026-12-23 in kitty, foot (sixel), WezTerm, and kitty inside zellij, each judged by screenshots.

## Known rough edges

The parse-error branch in `Tab::submit_query` used to carry an unconditional `panic!` with an
unreachable `return` after it, so any typo crashed the TUI and — because the terminal restore in
`run` is bypassed by a panic — could leave the terminal in raw mode. It then recorded the error
and returned, which stopped the crash and showed the user nothing, because nothing read the field
it recorded into. Both halves are now fixed ([24](../appendix/resolved/shoalctl-panic.md),
[48](../appendix/resolved/query-error-display.md)); it records a `QueryError` that keeps the
parser's span, and the error box and the query box between them draw it:

```rust
Err(e) => {
    // show the parse error in the UI and leave the query for the user to fix, with
    // the span kept apart from the message so the query box can underline it
    self.error = Some(QueryError::parse(&e));
    return;
}
```

`shoalctl/src/components/tab.rs`

~~The coarsest spans, an unknown table's, a missing partition key's and an unknown keyword's, still cover the whole query and so cannot be underlined.~~
Each names its own part since 2026-12-25 ([Resolved #49](../appendix/resolved/coarse-parse-error-spans.md)). A `WHERE` clause written over several lines is named by its position and not underlined,
and the query box does not scroll to bring an underlined span that wrapped off screen back into
view.

~~`TabState::next` and `TabState::prev` are dead code (`components/tab.rs`).~~ They are the next and previous tab actions
since 2026-12-22 ([keys](#keys)).

~~`Tab::submit_query` still `tokio::spawn`s the query and then immediately `.await`s the join
handle, so the spawn buys nothing and the UI blocks for the round trip.~~ A query runs on a task of its own since
2026-12-22 ([24](../appendix/resolved/shoalctl-panic.md#the-second-half-a-query-held-the-ui-for-its-round-trip)).

Insert mode does nothing: ~~result rows cannot be edited yet, in any session,~~ a cell is [edited](#editing-a-cell) with a key
of its own since 2026-12-23, and the query bar is edited by focusing it.

There are two doctests — the crate-level example (`lib.rs`), which is compile-only (`no_run`),
and `layout_query`'s, which is not. The crate's real coverage is `shoalctl/tests/completion.rs`,
~~34~~ ~~35~~ 38 tests, `editor.rs`, 10, `grid.rs`, 13, `detail.rs`, 13, and `scan_view.rs`, ~~2~~ ~~7~~ 8, that drive a tab the way the key handler does and
render into a `TestBackend`, and `keymap.rs`, ~~12~~ ~~13~~ ~~14~~ 15, and `guard.rs`, ~~5~~ ~~8~~ 9, that send a whole `App` a terminal's events, and `query_task.rs`, 4, `cancel.rs`, ~~6~~ 8, and `task_panic.rs`, 2, that run its
event loop, `edits.rs`, 11, `rows.rs`, 14, `buckets.rs`, 8, `sidebar.rs`, 9, `figures.rs`, 6, `stats.rs`, 5, `palette.rs`, 10, `hints.rs`, 10, `schema_hint.rs`, 8, `highlight.rs`, 9, `diagnosis.rs`, 10, `summary.rs`, 7, `histogram.rs`, 7, `drill.rs`, 15, `mouse.rs`, 22, one of them a measurement run by hand, `panes.rs`, 12, one of them too, `watch.rs`, 15, `notices.rs`, 14, `resume.rs`, 12, `theme.rs`, 27, `history.rs`, 13, one of them a measurement run by hand, `preview.rs`, ~~8~~ 17, `exports.rs`, 8, `exports_memory.rs`, 1, `script.rs`, 9, `imports.rs`, 11, `session.rs`, 10, `route.rs`, 7, and `log.rs`, 7. None of them needs a server
or a real terminal ([Test Coverage](../appendix/test-coverage.md)).

## Design notes

~~**A library, not a binary.** The schema is a type, so a generic binary is impossible without
runtime reflection. Making shoalctl a library and asking users to write a ten-line `main` is
the honest consequence.~~ **A library, and a binary that builds against it.** The schema is
still a type; since [F63](../features/shoaladm.md) the binary finds it in the project, builds
the one-line program against it and runs that, so nobody writes the `main`.

**One channel for input and results.** Merging terminal events and query completions into a
single stream keeps the event loop a simple `select`-free `recv` and guarantees the UI stays
responsive while a query is in flight.

**Formatting lives in generated code.** `TableRowFormat` is derived per table, so shoalctl
needs no knowledge of any schema and no reflection — and it renders straight from archived
rows.

## Limitations

- ~~The UI does not start where nothing names an inventory, `--addr` or not.~~ It does since
  [Resolved #555](../appendix/resolved/shoalctl-starts-with-no-inventory.md).
- [A deadline](#how-a-session-reads) is no part of finding the cluster's map as a scan starts, up to 5 s. A page asks its node for half of the deadline,
  so one too short for a page's queue refuses scans that would have run. Nothing completes a `SET`.
- [A route](#what-a-query-cost-and-where-it-went) is the client's guess and not a trace: it names no node that answered a `SELECT`, no hop between
  nodes and no time spent on one. A script's output, a form's insert and an edit say no time or bytes. Nothing completes the statement
  after `EXPLAIN`, and a tree has no pane of its listing's pages.
- [A watch](#watching-a-query) asks for its whole answer each time, since no node tells a client what changed. An unordered `SCAN` held to a limit reads the same
  rows each run only while the tablets before it stay as they are. A bucket is watched as rows and not as its tree.
- [A notice](#notices) is drawn in the terminal alone: it rings no bell and sends no desktop notification. How long it is up cannot be set.
- [A script](#running-a-script) has no variables and no transaction, and sends one statement at a time. A `SELECT` of a projection that finds
  no row writes no line of names in CSV, since the client is not told a projection's columns until a row comes.
- ~~The schema must be written into the shoalctl binary as well as the server's.~~ The UI is
  built against the schema, by `shoalctl` itself from the project since [F63](../features/shoaladm.md).
  ~~No drift detection~~ - the hello refuses a mismatched fingerprint, and a UI built from the
  project is built from the same struct as the node.
- ~~Read-only: SHQL parses no writes, so shoalctl cannot insert, update, or delete.~~ The query box
  [writes a row](#writing-rows) since [F188](../features/shql-writes.md), held to its row by an `IF` since [F189](../features/shql-conditions.md), with no read back, ~~and a cell is still not
  edited in place~~ and a cell is [edited in place](#editing-a-cell) since 2026-12-23, as rows are [inserted from a form and
  deleted from the grid](#inserting-and-deleting-rows).
- ~~Every query must name a partition key, so there is no way to browse a table.~~ A `SELECT` must
  name a partition key; `SCAN [<projection> FROM] <table> [WHERE <filter fields and null tests>] [LIMIT n]` browses a table a page at a
  time since [F146](../features/shql-scan.md), on a standalone node. ~~Its paging has not been driven
  by hand yet.~~ Its paging was driven by hand on one on 2026-12-22, 6,000 rows to their last. ~~An aggregate's `SCAN` is folded whole before its total is drawn, with no running total
  ([F156](../features/shard-aggregates.md)).~~ An aggregate's `SCAN` draws [its total as it runs](#an-aggregates-running-total) since
  2026-12-23. ~~`LIST <bucket> [LIMIT n]` browses a bucket the same way since
  [F160](../features/shql-list.md)~~ `LIST <bucket> LIMIT n` pages through a bucket the same way since [F160](../features/shql-list.md), ~~its paging not
  driven by hand~~ paged by hand to its limit on 2026-12-23, and `LIST <bucket>` opens [its tree](#browsing-a-bucket) since 2026-12-23, driven by hand on a standalone node over 10,000
  objects. ~~No `SCAN` or `LIST` is completed, though [the sidebar](#the-schemas-sidebar) writes both.~~ [Both are completed](#autocompletion) since 2026-12-25. An object is [previewed](#previewing-an-object) since the same day: one stored
  compressed is drawn as hex, not decompressed, text in no language but JSON is coloured, ~~images are not drawn,~~ and the
  wheel scrolls the tree and never the object. An
  ordered `SCAN <table> UNDER ..` pages a declared order's placement value the same way since
  [F169](../features/shql-ordered-scan.md), 200 entries or rows a page, ~~uncompleted and undriven by hand too~~. All three were paged by hand
  to their ends on 2026-12-23, on a standalone node and on a cluster of three on one machine (jove), whose `openraft` was the published one, without Shoal's patches.
- [The stats tab](#the-stats-tab)'s charts have a gap for the time it was hidden, since nothing was read. Shown beside
  [the sidebar](#the-schemas-sidebar), each reads the figures for itself. A chart's right edge moves as an answer comes, every two seconds,
  where `shoaladm stats` moves it every second. What it has read is gone once it is closed.
- ~~[Panes](#results-side-by-side) are not kept once the UI is closed~~ [Panes](#results-side-by-side) are kept with [their session](#resuming-a-session)
  since 2026-12-24~~, and no key goes to the next difference~~, and [a key goes to the next difference](#results-side-by-side) since 2026-12-25. The
  cursor's own keys go over the rows of the pane they are in, so a run of rows only the other has is gone past by a page, the wheel, those keys, or from the
  other pane. A page that comes in while the cursor is on an empty line puts it back on the row over that. Two stacked panes of unequal height
  may be some lines apart, so that the cursor's line is on the screen in both.
- [A session](#resuming-a-session) keeps no rows, no staged edit and nothing a `SET` changed. Its tabs are not resumed one at a time. What exiting
  prints names `shoalctl`, also from a program that has the UI as a command of its own.
- [The mouse](#the-mouse) drags no selection, and a column's name has no menu. [A bucket's tree](#browsing-a-bucket) takes only the wheel. While
  the mouse is captured, the terminal selects text only with its own key held, often `Shift`.
- [A copy](#copying-to-the-clipboard) is said once it is sent, since no terminal answers whether it took it. One with OSC 52 turned off drops it, and so does a tmux
  this program is not itself inside, such as one you ssh out of, without `set-clipboard on`. A bucket's tree copies nothing.
- [A sort](#sorting-the-rows-loaded) is by one column, and a new query's rows start unsorted. A time, an enum and a list are sorted as their
  text is.
- [A selection's summary](#a-selected-columns-summary) has no least or greatest of a time or an enum, whose text need not sort as
  it does.
- [A histogram](#a-columns-histogram) puts only numbers in buckets: a time is drawn by its most common values, as a string is. Its bars
  are linear, with no logarithmic scale for a column whose values are mostly in one bucket.
- [An export](#exporting-rows) of a scan is no snapshot: a row written while it runs may be in it or not. A count by group is held whole
  while it is folded, as it is on the screen. An ordered scan's has no percent. ~~Nothing reads such a file back in.~~ An [import](#importing-rows) does.
- [An import](#importing-rows) is no transaction: what landed stays, whatever ends it. Its pace is fixed, and does not follow the cluster's load. It
  reads a file twice, so it takes none from stdin. It writes a bucket's tables no more than an `INSERT` does. Closing its tab stops it.
- [A download](#downloading-objects) is one task, so its checksums take one core at most. Its files are not synced to disk
  before it says they are done, and a shoalctl that is killed leaves its `.part` files. An object's content type, metadata and
  times are not kept with its file.
- [An upload](#uploading-objects) of more than 16 MiB can be read half written until it ends. Replacing with one destroys the old object
  at its first chunk, so a cancel or a failure then leaves nothing at the path. A shoalctl that is killed, or quit twice, leaves
  what it had written. Two uploads racing to one path are not kept apart, there being no conditional put. Nothing but the content type is set.
- [Images](#images) are PNG and JPEG alone. iTerm2 and Windows Terminal are untried. Inside tmux, asking the terminal what it
  draws turns `allow-passthrough` on for the pane, and it stays on after. Keys typed while the terminal is being asked, at most
  4 s, are lost.
- ~~Dead `next`/`prev` methods.~~ ~~The query round trip blocks the UI despite being spawned.~~ Neither since 2026-12-22.
- ~~A running query cannot be cancelled by a key, and does not say how long it has run.~~ Neither since 2026-12-22
  ([above](#what-a-tab-is-running)).
- ~~No connection retry or reconnect if the server goes away.~~ It is [dialled again](#what-the-session-is-connected-to) since
  2026-12-24. A cluster tab whose poll fails keeps drawing its last model and says the poll failed.
- The cluster tab shows the node the connection reached: `Replication` is that node's own
  groups, and a `Members` from a follower is as current as its log, and carries that node's own
  capacity and no other member's ([Resolved #232](../appendix/resolved/former-leader-capacity.md)),
  so the `free` column and the roots section are the leader's only when the leader is reached. The `Stats` lines are the
  leader's since [F52](../features/cluster-stats.md), read over a second connection; when the
  leader's advertised address cannot be reached from where shoalctl runs, they are the reached
  node's own and say so.
- ~~Effectively untested — the crate itself has one compile-only doctest, though the SHQL parsing
  it depends on is now covered in `shoal-core` and `shoal/tests/shql.rs`.~~ The completion
  menu has its own tests, and since [F50](../features/cluster-operations.md) the cluster tab's
  model, parses, previews and follow-ups do; the drawing has none.

[ratatui]: https://ratatui.rs/
