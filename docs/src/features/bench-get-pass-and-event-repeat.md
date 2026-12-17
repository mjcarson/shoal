# F171. A get pass through each member, and a repeated scan event

## Context

The bench could not put a listing of recently read rows beside the reference cell, which
[O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)
left to be judged on the lab
([its todo](../appendix/todos.md#a-listing-of-recently-read-rows-beside-the-cell)). Three things stood in the way:

- **No way to read every object once.** An object mix draws its objects at random from those its own preload put,
  and its preload puts them again, so a bucket's rows were never left read since a restart.
- **A default get warms the wrong copy.** A get at the default level goes to its group's leader, and that node alone
  is left holding the row; a listing's pages are dealt to followers first (`ScanCopies::Rotated`). The rows a get
  left resident were not the rows a listing read.
- **A listing of resident rows is short.** A whole listing of 262,144 rows from memory takes a second or two, and
  W7's budget reads the cell's p99 over the listing's own seconds: too few reads for a p99. M26's listings, read from
  their devices, held 25,000 to 55,000 of the cell's reads.

## What it does

- **`--get-buckets <Bucket,...>`** (a spec's `get_buckets`) gets every object each named bucket describes, once
  through each member at `One`, after every preload and before the arm that follows it is measured. It makes no arm
  of its own and puts nothing.
  - **Every copy.** Each member is asked through a client pinned to it (`Routing::Endpoints`), one member after
    another. A read at `One` takes no barrier and is answered from the member's own copy, so the pass leaves every
    copy of every row on every member resident as its archive's bytes (`MaybeLoaded::Accessible`).
  - **Every described object.** It reads every index the description names, `0..objects`, at the description's own
    sizes, and compares each answer with its bytes made again (`ObjectDriver::get_described`, over the read back's
    `check_all`). An object never put is counted missing, so a capture that put a tenth of a bucket still runs.
  - **The record.** The capture keeps each pass (`Capture::get_passes`): the arm it came before, the buckets, the
    gets in flight, and each member's gets, missing, mismatched, failed and seconds (`MemberGets`), and a line a
    member is said: `got {gets} objects of {buckets} through {member} at One in {secs}s: {missing} not found,
    {mismatched} other bytes, failed {codes}`.
  - **When.** Once after each preload: on the bench's own cluster again after every reset, and once in a capture
    of an attached cluster.
- **`--event-repeat <N>`** (a spec's `event_repeat`, 1 unless named) runs the `scan` event's whole scan or listing N
  times back to back.
  - **One window.** One `requested` mark before the first and one `done` mark after the last, so the bench's cut,
    which takes the first `done`, spans every scan. Each scan before the last is counted whole in the second it
    ended, and the last beside its `done` mark, as one scan always was.
  - **The note.** At N = 1 the `done` note is what it was. Past one it leads with the total, `{N} whole scans:
    {pages} pages, {partitions} partitions in {total}s, each {first}s, {second}s, …`, which `ab-report.py` reads as
    the event's time.
  - **The end.** A scan refused for good fails the event, as one did. One the timeout cut short leaves it unfinished,
    and no later scan is asked.
- **The refusals.** A got bucket's name may not be empty or hold `/`, and must be a schema's bucket that the dataset
  describes. `--event-repeat 0`, and a repeat with no `scan` event, are refused.

## Design choices

- **Through each member, at `One`.** Every copy is read, so a listing reads rows read since a restart whichever
  copies its pages are dealt. Leaders alone (a default get and `--scan-copies leaders`) would leave each member's
  lane, which takes others' tablets once its own run out, reading archived follower copies.
- **Pinned clients of their own.** The bench's admin clients route by topology, so a read at `One` through one goes
  to whichever member its router finds first until it learns its home. `Cluster::pinned_members` makes one client a
  member that never leaves it, and a member that does not answer is an error, since its copies would go unread.
- **The read back's path, at a level.** `check_all` and `check` take the level and the endpoints they read through.
  The read back passes the store's default and every endpoint, as it did, so nothing it judges moves.
- **Counted, never refused.** A pass that finds an object missing or failed records it. The capture says what the
  members held, and a harness judges it.
- **The repeat inside the event.** The event's two marks are what every report cuts by, so N scans under those two
  marks need no report to learn a new mark. A repeat count of one changes nothing: the spec leaves it out, and the
  marks, notes and seconds are byte for byte what they were.

## Alternatives rejected

- **A random get mix long enough to cover the bucket.** It would need about n·Hₙ gets, 3.4 million for 262,144
  objects, still read some twice, and its preload puts the bucket again first.
- **A get pass outside the bench**, a lab program reading the bucket between the restart and the capture. It would
  need the description's paths and bytes again, and its facts would not be in the capture.
- **A longer listing instead of a repeated one**, a bigger bucket. Every copy resident already takes 4 GiB a node at
  262,144 objects of 16 KiB.
- **A mark a scan.** Every report cuts at one `requested` and one `done`; a mark a scan would cut the window after
  the first.

## Limitations

- **Described sizes only.** The pass reads each object at the size its description gives it, which is what a
  listing's preload puts. An object arm's objects at another size are not read.
- **A striped object is not read from one copy alone.** Its entry is read at `One` from the member, but its stripes
  are read at `Quorum` through their leaders. The pass is a residency pass for objects held inline.
- **Residency is bounded by memory.** A member keeps what its budget allows; a pass over more than it holds is
  evicted as it goes, least recently used first. 262,144 objects of 16 KiB, every copy, count about 4 GiB of rows a
  node, past what a 6 GiB node of M26's side cluster gives its rows, so o190-beside-the-cell runs its nodes at
  10 GiB.
- **The scan event needs a deployment**, as it always did, so the repeat is tested through the event's own entry,
  not a whole `bench run` against a node in process.
- **Each member is read in turn**, so a pass takes the members' times added up.

## Invariants to uphold

- **A spec naming neither digests as before**: `get_buckets` is left out when empty, `event_repeat` when one, and a
  spec file without `event_repeat` reads it as one, through the struct's default and never a field's, which would
  read zero.
- **The pass puts nothing**, and takes the default object mixes away as a listing does, since a mix's puts would
  change what it read.
- **Every client of the pass is pinned to its member.**
- **A repeated event leaves one `requested` and one `done` mark.**

## Performance

No query path is touched. What a pass costs the cluster is a get of every copy, outside every window, before the
arm's warmup: on M26's side cluster 262,144 objects of 16 KiB through each of three members.

On the lab (2026-12-17, o190-beside-the-cell, [the record](../../../shoal-spike-scan/results/o190/README.md)), every
pass of 262,144 objects of 16 KiB found every object on every member: europa answered its own in 3.6 to 6.3 s, and
titan and hyperion theirs in 37.4 to 39.6 s, about 113 MB/s across their 1 GbE links to the driver on europa. Every
member then read every entry of the listings after it from memory. A whole listing of the resident rows took about a
second beside the cell, so fifty back to back (`--event-repeat 50`) made a window of 50 to 85 s.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_spec_naming_no_get_pass_or_repeat_keeps_its_digest` (`shoal-loadgen`, `spec.rs`) | A spec naming neither writes `get_buckets` or `event_repeat` and moves its digest; a spec file without the repeat reads it as zero; a get pass leaves the default object mixes in; a repeat of zero, a repeat with no scan event, or a got bucket named `a/b` is accepted |
| `the_get_buckets_flag_names_buckets_got_before_the_arms` (`shoaladm`, `args.rs`) | `--get-buckets` reaches no spec, chooses the workloads, or accepts a name with a slash |
| `the_event_repeat_flag_repeats_the_scan_event` (`shoaladm`, `args.rs`) | `--event-repeat` reaches no spec, defaults to other than one, or accepts zero or a repeat beside no scan event |
| `a_get_pass_gets_every_described_object_through_each_endpoint` (`shoal-loadgen`, `objects.rs`) | A pass asks fewer than every described index through each endpoint, at another level than `One`, puts an object, or reads a bucket it does not name |
| `a_get_pass_run_gets_every_described_object_and_puts_none` (`bench-dataset`, `tests/objects.rs`) | A whole `bench run` with `--get-buckets` keeps no pass, reads other than all 400 described through the node, or puts what it reads |
| `a_get_pass_leaves_every_listed_row_resident` (`bench-dataset`, `tests/objects.rs`) | After two restarts, the listing after the pass reads rows from their archives: 14,364 of 14,400 entries without the pass, none with it |
| `a_repeated_scan_event_lists_twice_inside_one_during_window` (`bench-dataset`, `tests/scans.rs`) | A scan event repeated twice leaves more than one `done` mark, or its cut window holds other than two whole listings of 400; once, its note changes |

## Related

- [O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page),
  whose lab check needed it, and [its todo](../appendix/todos.md#a-listing-of-recently-read-rows-beside-the-cell).
- [F161](bench-listings.md), the listings it reads ahead of; [F115](bench-scans.md), the scan event it repeats.
- [F95](bench-object-read-levels.md), the read levels an object arm reads at, and the read back's default.
- [F66](dataset-benchmarks.md), the bench it extends.
- [M26's exit](../future-work/scans/m26-exit.md), whose harness it runs on.
