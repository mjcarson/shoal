# F128. A scan's pace in its device's time

## Context

[F119](scan-pacing.md) paced a scan's archived reads in bytes: a ceiling of 100 MiB a second a
device, and a trickle of 2 MiB a second while any shard had a foreground read in flight on it. X18
measured that pace beside the reference cell and found the default too high: on the 970 EVO only 32
MiB a second held the cell's insert p99
([X18](../future-work/scans/table-reads-paced.md#what-it-says-for-the-design)). A byte is a different
share of each device's time: a mebibyte is 0.65 ms of the Optane, 2.3 ms of a 970 EVO and about
125 ms of a disk. The idle check saw too little to engage beside a warm foreground, and two runs in
flight a page moved the read tail less than sixteen. And a paced page's waits for credit doubled its
cost a partition ([O143](../appendix/optimizations.md#o143-a-paced-scan-pages-waits-for-credit-double-its-cost-a-partition)),
and a page its device held back could pass its answer's deadline
([the todo M23 owned](../appendix/todos.md#a-paced-scan-page-that-ends-short-at-a-time-bound)).
M23's plan decided, with the user on 2026-10-31, on four things: a ceiling in device time (a share
of each device's busy time a second, learned from the scan's own reads), the byte ceiling kept as its
bound, a device-wide bound on a scan's reads in flight, and a default share near 75 ms a second
([the plan](../future-work/scans/milestones.md#m23-the-walk-rebuilt-for-load)). This is M23's sixth
step.

## What it does

**A share of each device's busy time.** Every device's pace (`TablePace`) holds the busy time a
second that its node's scans may take of it together, a device being the drive under its volumes since
[Resolved #549](../appendix/resolved/device-gate-by-drive.md), so two volumes of one drive share one share and learn
one cost a byte (~~`scans.device_time`~~ `levels.bulk.device_time` since
[F175](latency-levels-at-a-device.md), 75 ms unless set; on a solid state device Bulk's floor while its gate is shut). It
holds a tenth of that at once. A scan's read takes its device time from the share before it is
issued, at what a byte of the device costs. Since F175 only a Bulk read takes it: a rotational device's always, a
solid state device's only while its gate is shut, and a Standard or Critical read never. Since
[F179](latency-levels-in-the-object-store.md) the object store's Bulk pieces take from the same share while their
device is shut to Bulk, one piece at its floor a slice, each taking the time the device's last floor piece took and settling
it by its own once answered. On the lab's devices that is about 32 MiB a second of a
970 EVO, 115 MiB of the Optane (which ~~the byte ceiling holds to 100~~ ~~a solid state device's byte ceiling of 256
MiB leaves to its share since [O208](../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device),
where 100 held it~~ no byte ceiling holds since F175, a solid state device having none) and under one of a disk.

**What a byte costs is learned from the scans' own reads.** A device is busy for its scans while any
scan read is in flight on it. Reads in flight together are counted once, as a device counts its own
busy time. Each window of a mebibyte or more the scans read sets what a byte cost (`TablePace::cost`):
the first window sets it outright, and every later window moves it a quarter of the way toward its
own figure. That figure is counted at most four times the cost it moves (`LEARN_RISE`), so one window
raises the cost at most 1.75 times and can lower it a quarter of the way. ~~Until the first window is
read, the byte ceiling alone paces.~~ Until the first window is read, a rotational device's byte ceiling alone paces,
and since F175 a solid state device's shut gate holds Bulk to its depth alone.

**A read that may be waking its device teaches nothing ~~ever~~ unless its wake answered awake** ([Resolved #467](../appendix/resolved/scan-cost-taught-by-device-wakes.md),
[#488](../appendix/resolved/scan-cost-unlearned-past-a-wake.md)).
~~Every scan read taught its device what a byte costs.~~ A drive that sleeps when left idle takes a disk seek's time
to answer its next read: titan's 970 EVO about 14 ms after 300 ms idle, against about 100 µs awake. So a scan read
placed on a device that is no rotational disk (`TablePace::with_wakes`), after its scans left it idle `WAKE_GAP`
(50 ms) or longer with no foreground read in flight on it, is taken for one that may be waking it, and so is every
read placed before that one ends. Such a read is charged, placed and counted busy as any read is, but ~~the window
learns time only while a read not waking the device is in flight, and bytes only from such reads~~ the window learns
from it only once its wake is judged awake: the read that opened the wake took no more than `AWAKE_RISE` (twice) what
its bytes were learned to cost. Then the wake's time and every one of its reads teach as awake reads do; otherwise, and
always while no cost is learned, none of it does (`TablePace::place`, `end_place`). A share that binds spaces its
reads past the gap, so before #488 a cost learned too high took every read that would have unlearned it for a wake. A
rotational disk's every read teaches, after any idle. A node's figures count the reads taken for wakes and those that
taught (`ScanFigures::wake_reads`, `wake_reads_taught`).

**A bound on a device's scan reads in flight.** Every scan read holds a place among its device's
(~~`scans.device_reads`~~ `levels.bulk.depth` since F175, ~~four~~ sixteen unless set since [O146](../appendix/optimizations.md#o146-four-scan-reads-a-device-held-a-scan-alone-to-two-thirds-of-its-rate)) from before it is issued until its last byte is read
(`TablePace::read`, the `ScanRead` guard). That covers the reader's runs and chains, the merge's
reads alone, and a fold's archive read. Since [O155](../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold) the bound is never under four
(`SCAN_DEVICE_READS_FLOOR`): a number named under it is raised to four at the node's start, and the
node says so once (~~`Scans::settle_device_reads`~~ `BulkLevel::settle_depth` since F175). A read with no room looks again every quarter of a
millisecond. ~~A run's place covers its archive's open and release too.~~ Since
[item 346](../appendix/resolved/paced-reads-alone.md) a run's place covers its read alone.

**A wave's reads paced a group at a time** ([item 346](../appendix/resolved/paced-reads-alone.md)).
A page's reader takes the device time and bytes of as many of its next reads as its device holds in
flight, within what one take holds (`group_of`), and then issues them together, so they overlap on
the device and their busy time counts once. ~~Each read took its own device time before it was
issued.~~ Paced alone, once the share bound each read waited for its own credit and went out alone,
so the busy time counted every read's whole latency, and a 970 EVO's mebibyte was learned at 18.4 ms
where X18 measured 2.3.

**A read taken in as few asks as its buckets allow.** A read's take (`PagePace::take`) is three
things, taken all or none: its device time from the share, its bytes from the ceiling, and, while a
foreground read is in flight, its bytes from the trickle too. Since F175 that is a Bulk read's take on a rotational
device. On a solid state device a Bulk read takes nothing while the gate is open, and its device time alone while it
is shut (`TablePace::take_gated`); a Standard or Critical read takes nothing (`PagePace::take` returns at once). It
is taken in chunks every bucket holds whole. The chunk and its time are sized from one reading of the cost (`TablePace::next_chunk`),
again at every ask, and most reads take one chunk. Each chunk waits exactly until it is due. Two
cases ask again sooner:

- A trickle that a foreground read holds is asked again a millisecond later, since the read may end
  sooner.
- A chunk sized while the device was idle, and taken once a foreground read began, is refused with
  nothing taken and sized again for the trickle.

F119's loop of 64 KiB credits, and its millisecond floor on every wait, are gone.

**A page its device holds back ends short.** The pace slows a page, and nothing used to bound how
long a page took. A shard waiting on a page's answer gives up on it at 11 s (`Timeout`), but the
page reads on, and its scan asks for the same page again. On a disk the default share gives a
node's scans about 0.6 MiB a second, so ten pages of a mebibyte in flight on one node take about
seventeen seconds each: every one would be given up on and read again for nothing. So since this
step:

- **A wave holds at most what its device gives its scans in a second** (`TablePace::second_bytes`):
  the ceiling, the trickle while a foreground read is in flight, and the share at what a byte has
  shown it costs; since F175 a solid state device's share alone while its gate is shut, and no bound while it is
  open. A wave holds at least one partition.
- **A page that has waited a second for its device** (`PACED_BOUND`, the merge's waits and its
  readers' together) **and ~~holds a partition~~ has covered a key ends short** at the last ~~partition it
  handed out~~ key it covered, handed out or found to hold no live row
  ([Resolved #371](../appendix/resolved/scan-page-over-dead-partitions.md)). It
  checks before it plans another wave, reads a partition alone, or encodes a planned one, once every
  read its last wave paid for is handed out (`PageReads::holds_reads`), and its next page goes on
  from there.
- **The shard waiting on a page gives up only once the page has gone a whole deadline without
  progress** (`answered_while_moving`, `WalkCall::progress`). A chunk taken, a partition handed out
  and an encode step each count as progress.

The byte ceiling and the trickle are F119's, unchanged, and the share never lifts either. The
ceiling bounds the scans whatever a byte is learned to cost, and the trickle bounds them while a
foreground read is in flight. Since F175 both are a rotational device's alone (`levels.bulk.disk`): on a solid state
device the share is a Bulk read's only bound, and only while the gate is shut. A node's scan figures carry its scans' busy time on their devices
(`ScanFigures::busy_us`), so a capture can show the share a scan took. Since
[O155](../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold)'s figures
(2026-11-08) it says beside it what a byte costs its dearest device (`cost_ps`), and how many scan reads
waited for a place among their device's reads in flight and how many pages' takes waited for it, each
with how long (`read_waits`, `read_wait_us`, `take_waits`, `take_wait_us`), so a capture can read where a
scan's pace held it. Since [Resolved #488](../appendix/resolved/scan-cost-unlearned-past-a-wake.md) it counts
the reads its devices took for wakes and those of them whose wake answered awake and taught (`wake_reads`,
`wake_reads_taught`), every device's summed. ~~An inventory's `scans:` passes
both new settings through to every node's file as written~~ Since F175 both settings are `levels.bulk`'s, and an
inventory's `levels:` passes them through to every node's file as written
([the shoaladm page](../operations/shoaladm.md#scan-settings)).

## Design choices

- **The share learned, never set a device at a time.** What a byte costs depends on the device, its
  filesystem, and the runs and depth a scan reads it at. Learned from the scan's own reads, the cost
  is what those reads cost on that device, and an operator names one time a second for every device.
- **Busy time as a device counts it.** A device is busy while any read is in flight on it, however
  many there are, so reads in flight together spend the share once. A page's runs in flight make the
  most of it.
- **A window of a mebibyte, its rise bounded.** A device's time a read is mostly its latency for a
  small read, and is stretched by whatever else the device or the scan's executor is doing, so one
  read says little of what a byte costs. A window of many reads says what they cost together. The
  bound on a window's rise keeps one window slowed by a stall elsewhere from throttling the scan for
  minutes, while the cost still climbs against a device that stays slower.
- **The byte ceiling stays the bound.** A cost learned on a cold device, or beside a foreground that
  slowed every read, can be wrong either way, and the ceiling bounds the scans whatever the cost
  says. Since [O208](../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device)
  its default is by what the kernel says of the device's disk, ~~256 MiB a solid state one and 100 MiB a rotational
  one~~ since F175 100 MiB a rotational one and none for a solid state one, never by the cost a byte, which a wrong
  cost would lift with the share.
- **A group a take, never a read alone.** A read paced alone goes out alone once the share binds,
  so the share would be spent on one read's latency after another, the most a device can be shown
  to cost a byte. A group of the reads the device holds in flight spends it as the device spends its
  time. A group stays within one take, so on a disk, one take of which holds about a read, a group
  is a read ([item 346](../appendix/resolved/paced-reads-alone.md)).
- ~~**Four reads in flight a device.** X18's depth supplement found that fewer of a scan's reads in
  flight moved the read tail less. At 75 ms a second the scans keep a read in flight only part of the
  time, so the bound clips their bursts.~~ **Sixteen reads in flight a device**, a page's sixteen runs
  ([O146](../appendix/optimizations.md#o146-four-scan-reads-a-device-held-a-scan-alone-to-two-thirds-of-its-rate)). Once its reads went out a group at a time, a group
  could only overlap as far as the bound, and at four a 970 EVO's share bought a scan alone two
  thirds of what sixteen does. It is also the most scan reads a foreground read can find queued
  ahead of it.
- **Chunks within every burst, never owed.** The first form of this step took a read whole past a
  bucket's burst and owed the rest to the reads after it. Beside a foreground read it read past the
  trickle's bound, which F119's row caught. A chunk each bucket holds whole keeps every bucket's
  bound, and so does sizing it again at every ask.
- **Exact waits.** A wait is what the take is short of, divided by the bucket's rate, so a paced read
  wakes once it is due rather than polling.
- **A wave cut to a second of its device, never a read cut to the pace.** A run smaller than its
  gaps allow costs a disk more a byte, since its latency is spread over fewer bytes. So a pace that
  cut reads would learn a higher cost, cut them smaller again, and end with a scan of single
  records. A wave bounds how far ahead a page reads, never how a run is cut, and a second of the
  share is 75 ms of the device's time, many reads' latency, so the runs a wave holds stay whole.
- **A page ends short between waves.** A wave's reads are paced and issued ahead of the merge, so
  ending a page inside one would throw away reads already paid for. Every partition of a wave is
  handed out before the page ends for its device, a partition read alone or encoded between them
  included.
- **The bound counts the page's waits for its device, not its time.** A page held by a test, or by
  its loop's work under load, hands out what it always did. Only the pace ends a page short.
- **A deadline from the page's last progress.** A page its device holds back is slow by design. A
  deadline counted from the ask gives such a page up while it reads on, and its scan asks for it
  again. A page that stopped is still given up on at 11 s.

## Alternatives rejected

- **A byte ceiling of 32 MiB a second** (the plan's second choice). It is X18's figure for one kind
  of device: 75 ms a second of a 970 EVO, 21 ms of the Optane, and more than a disk's whole time.
- **A byte ceiling for each class of device, set by the operator**: an operator would have to know
  what each device costs a byte, at the runs a scan reads. ~~Still rejected~~ Since
  [O208](../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device) the
  ceiling's default follows what the kernel says of the disk, measured beside the cell on the lab, and the operator
  sets nothing; ~~a ceiling named in `scans.ceiling` is still every device's~~ since
  [F175](latency-levels-at-a-device.md) only a rotational device has a ceiling, `levels.bulk.disk.ceiling`.
- **The device's own busy time from `/proc/diskstats`**: it counts every reader, the WAL's flushes
  and every get, so a scan would be charged for its foreground's time. It also needs a path to name
  a block device.
- **A cost from each read's latency alone**: reads in flight together overlap, and summing their
  latencies counts the device's time more than once.
- **A window closed by time, as this step's first form had it**: one small read slowed by a stall
  set every byte's cost. A read of 4 KiB in flight 60 ms makes a mebibyte cost 15 s, so the scan's
  next mebibyte would wait over three minutes for its share.
- **Whole reads owed past a burst**, described above.
- **Reads cut to what the pace gives a page**: the rising cost described above.
- **The share divided among a device's pages in flight**: at ten pages it is 7.5 ms a second each,
  less than one disk read's latency, which cuts reads to single records the same way.
- **A longer deadline for a scan's page**: a page that stopped would hold its scan as long, and the
  bench gives a tablet up once it has gone a minute without an answer.
- **The share never holding a scan below its trickle**: a disk's scans would read 2 MiB a second,
  250 ms of its time, past the share the plan chose.
- **One pacer a device handing out credit**, O143's other candidate: a task for each device, when
  exact waits already ask once a chunk.

## Limitations

- ~~**The share binds on an idle device too**~~ **The share binds on an idle rotational device too**: a scan alone takes
  75 ms a second of a device nothing else uses. M27's exit
  measured it, an ordered read of whole rows alone keeping the 970 EVOs busy 73 and 80 ms a second
  ([M27's exit](../future-work/scans/m27-exit.md)). [W43](../future-work/scans/latency-levels.md) ~~proposes~~ proposed a request's
  latency level in its place, the share a floor at the lowest level while a higher one uses the device; ~~not built~~
  built as [F175](latency-levels-at-a-device.md): a solid state device's share binds only while its gate is shut, and
  an ordered page, Standard by default, is never held by it.
- ~~**A cost is learned from a read's own records' span** and never from an ordered page's index reads
  (item 449).~~ A read is charged and teaches the whole blocks it touches, each at least 4 KiB, and an ordered page's
  index reads hold places and teach too, since [Resolved #449](../appendix/resolved/scan-cost-taught-by-device-bytes.md). **A cost a byte
  still overcharges large reads after small ones**: a read's cost is mostly its fixed latency, which one cost a byte
  spreads over a page.
- **A cost learned beside a busy foreground is higher**, so the scan slows there, which is what the
  share is for. A device kept busy can hold a scan below its trickle, as a disk's share always does
  (0.6 MiB a second at 75 ms). A scan still never stops while its device answers. **A flush counts too**: a read
  queued behind a WAL's flush is in flight for the whole flush, and beside one WAL writer flushing back to back a
  copy of the pace learned about 156,000 ps a byte on a 970 EVO against 3,200 with none, and read 0.5 MiB a second
  ([X43](../future-work/scans/latency-levels-priced.md#leg-2-a-device-the-gate-by-hold-and-depth),
  [O250](../appendix/optimizations.md#o250-a-devices-learned-scan-cost-counts-the-flushes-its-reads-wait-behind)).
- **A scan alone is held to its share too**, since F175 on a rotational device alone: a Bulk scan alone on a solid
  state device finds its gate open and reads up to its depth paced by nothing. The idle check cannot tell a node with no foreground
  from one whose foreground is warm, where X18 found the cell's tails came from. So on a 970 EVO a
  scan alone reads about 32 MiB a second, where F119's reached the 100 MiB ceiling, and W12's rate
  budget is judged against the share's rate
  ([W12](../future-work/scans/performance.md#the-budgets)).
- **A scan read is busy until its last byte is read and verified**, so the cost counts the read's
  checksums and the wait for its task to be run again too. It is a little high on a busy node.
- **The cost is of the scan's own reads**, at their run sizes: a scan of scattered records costs more
  a byte than one of runs, and its share buys it fewer bytes. Since
  [Resolved #392](../appendix/resolved/scan-map-reads-paced-and-read-ahead.md) those include its
  reads of its archive map's runs, 64 KiB each, which a resident scan's cost is learned from alone.
- **A scan's rate falls about as its reads in flight do** ([O155](../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold)). The device is busy for its
  scans while any one of their reads is in flight, so with few in flight the share charges each read
  nearly its whole latency. On the Zen1 hosts' 970 EVOs, a scan of `Big` alone took 17.5 ms of busy
  time a MiB at two reads and 5.1 at sixteen, and read a third as many partitions a second. Beside the
  cell it took 152 to 289 ms a MiB at two and 13.2 to 13.7 at sixteen, and read a fifth. Sixteen is the
  default, and four the floor: two named and raised to four read 1.45 times as fast alone and 1.91 times
  beside the cell (Performance).
- **A wave is a second of its device's pace, so a cost a byte high enough thins its runs.** At two
  reads beside the cell, a cost a byte ten to twenty times sixteen's left a wave a few hundred KiB of
  a device ten pages share. The scan's reads fell from 10.5 KiB to 3.8 to 5.7, and half to two thirds of its
  pages ended short. That was seen only under the floor. A larger wave was not taken: a page ends short
  only between waves, so a page held back would hold a larger wave's reads for longer.
- **A read waiting for room looks again every quarter of a millisecond**, ~~whichever read looks first
  taking a place that frees~~ in turn among the reads that wait since [Resolved #355](../appendix/resolved/scan-pages-served-in-turn.md), the head of the queue
  alone looking.
- ~~**A page's take waits until its chunk is due and asks again**, whichever page asks first after a
  refill taking the bucket.~~ Since [Resolved #355](../appendix/resolved/scan-pages-served-in-turn.md) a device's pages take in turn: the head of its queue
  alone asks, and keeps its turn through its own waits. A bucket grants a take only once it holds all
  of it, so a page asking a whole burst among pages taking a credit at a time waited until they
  stopped, and on the lab such pages went eleven seconds without progress and were given up, one to
  eight a capture of `Keyword` beside the cell.
- **A page answers only once its first wave is read.** A page its device holds back past its bound
  still waits for that wave. On a disk at the default share, with ten pages in flight on one node,
  that is about ten seconds, each wave 75 ms of the disk's time. The bench gives a tablet up once it
  has gone a minute without an answer, so a disk holds about sixty pages in flight before that.
- **The idle check is F119's**: it counts foreground reads in flight only, and sees neither flushes
  nor writes. Since F175 that is a rotational device's trickle alone: a solid state device's gate counts a WAL's
  batches and syncs, an intent log's writes and syncs, a merge and an order index's commit and merge as Standard I/O.
- ~~**Not yet judged on the lab.**~~ **Judged at M23's exit** (2026-10-31,
  [its record](../future-work/scans/m23-exit.md)): beside a whole scan of `Big` the cell's read p99
  rose 7%, inside W7's budget, so the plan's third choice is not needed for it. The insert clause by
  W7's ratio is open, the cell's own workload changing inside an arm this long. **The share buys a
  970 EVO about 20 MiB a second alone, not 32**: a MiB cost a scan alone 3.81 ms of the device's time
  at sixteen reads in flight, where X18's 2.3 ms was a scan at 200 MiB a second.
- **Two hooks are only for tests.** `ReadVerb::Evictions` reads a shard's eviction passes, and
  `faults::override_node_memory` moves a running node's memory, for the resident-eviction row below.

## Invariants to uphold

- ~~**Before a scan read is issued, it takes its device time from its share and its bytes from the
  ceiling, and from the trickle as well while a foreground read is in flight.**~~ Since F175: **before a Bulk read of
  a rotational device is issued, it takes its device time from its share and its bytes from the ceiling, and from the
  trickle as well while a Standard or Critical read is in flight; a Bulk read of a solid state device takes its device
  time alone, and only while the gate is shut; a Standard or Critical read takes nothing.**
- **No take holds more than a bucket's burst**, so no single read passes a bucket's bound. A chunk
  and its time are sized from one reading of the cost, again at every ask.
- **Only a window of a mebibyte or more moves the cost, and one window raises it at most 1.75 times.**
- ~~**No read that may be waking a solid state device teaches it**~~ **No read of a wake a solid state device answered
  slower than twice its learned cost teaches it**, nor any while no cost is learned: not its time, not its bytes; it is
  still charged, placed and counted busy. A rotational disk's every read teaches
  ([Resolved #467](../appendix/resolved/scan-cost-taught-by-device-wakes.md),
  [#488](../appendix/resolved/scan-cost-unlearned-past-a-wake.md)).
- **At most ~~`scans.device_reads`~~ `levels.bulk.depth` scan reads are in flight on a device**, and the device is busy for
  the scans while any one is.
- **A node's scans are never held to fewer than four reads in flight a device**
  (`SCAN_DEVICE_READS_FLOOR`, [O155](../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold)): a number named under it is raised before any shard
  starts, never served, and said once at the node's start.
- **A paced read is never issued alone while the reads after it fit the same take and its device
  holds them in flight** ([item 346](../appendix/resolved/paced-reads-alone.md)).
- **A wave holds at least one partition, and at most a second of its device once it holds one.**
- **A page ends short for its device only once every read a wave paid for is handed out, and only
  once it holds a partition**, so no paced read is thrown away and every page makes progress.
- **A page's waiter gives it up only after a whole deadline without progress**, and every chunk
  taken, partition handed out and encode step counts as progress.
- **A device serves its scans' waiting takes and their reads waiting for a place in the order they
  came**, the head alone asking and keeping its turn through its own waits, and a waiter's place
  left on every way out ([Resolved #355](../appendix/resolved/scan-pages-served-in-turn.md)).
- **A page its waiter gave up takes and reads nothing more**: its waits end, its reader issues
  nothing more, its merge ends at its next step, and it is counted as given up, never as answered or
  refused ([Resolved #355](../appendix/resolved/scan-pages-served-in-turn.md)).
- **A read holds its place from before it is issued until its last byte is read**, on every way out.
- **The byte ceiling bounds the share whatever a byte is learned to cost**, a rotational device's since F175.

## Performance

Measured in process. Two reads in flight together for 2 ms, a mebibyte between them, learn a cost of
2 ms a mebibyte, not 3. A share of 10 ms a second then holds the scans to five mebibytes a second. A
mebibyte that the ceiling holds is taken in one ask, where F119's credits asked sixteen times. A page
on a device that gives its scans 64 KiB a second ends short at thirty two partitions in about a
second, where it would have read all sixty four in three. ~~The lab figures, beside the reference cell,
come at M23's exit.~~ At M23's exit (2026-10-31): a scan of `Big` alone read 19.8 MiB a second of each Zen1 host's 970
EVO, its share binding at 3.81 ms a MiB, 3.47 after an hour's churn and 1.95 at 40 MiB segments;
europa's Optane read 19 MiB a second at 0.82 ms, its share not binding; beside the cell, 5.2 MiB a
second of a 970 EVO at 11.1 ms a MiB, the device's own writes stretching every read the share counts.

[O155](../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold)'s attribution (2026-11-08, `shoal-spike-scan/results/o155/report.md`) ran `Big`'s
capture at two, four, eight and sixteen reads a device, two rounds each. The partitions a second, the
cluster's, of the scan alone and beside the cell:

| Reads a device | 2 | 4 | 8 | 16 |
| --- | --- | --- | --- | --- |
| `Big` alone, partitions a second | 8,774 to 8,907 | 14,040 to 22,350 | 29,350 to 33,030 | 26,280 to 27,990 |
| A 970 EVO's busy ms a MiB, alone | 17.2 to 17.6 | 10.8 to 10.9 | 6.95 to 7.04 | 5.08 to 5.18 |
| Beside the cell, partitions a second | 2,103 to 2,571 | 4,452 to 5,140 | 6,995 to 7,519 | 12,770 to 12,990 |
| A 970 EVO's busy ms a MiB, beside the cell | 152 to 289 | 49.5 to 55.6 | 22.4 to 28.5 | 13.2 to 13.7 |
| The scan's KiB a read, beside the cell | 3.79 to 5.73 | 10.5 to 10.6 | 10.5 | 10.5 |
| Its pages ended short, beside the cell | 49% to 70% | 0.5% to 1.9% | 0.8% to 1.4% | 0.9% to 1.4% |
| The cell's read p99 ms during the scan | 3.66 to 3.92 | 3.48 to 3.61 | 3.35 to 3.45 | 3.64 to 3.73 |

The floor's A/B (2026-11-09, `shoal-spike-scan/results/o155/ab/`) named two reads a device on every node, A6's
build against A8's, which raises two to four, two rounds a side. `Big` alone read 8,979 to 8,988 partitions a
second before and 12,160 to 13,860 after, at 0.67 times the nodes' cpu a partition. Beside the cell it read
2,084 to 2,371 before and 4,207 to 4,318 after, its reads 3.9 to 5.0 KiB before and 10.5 to 10.6 after. Each of
those is disjoint. The cell's inserts a second and read p99 beside the scan moved 1.01 and 0.99 times, inside
their noise.

## Tests

| Test | Proves |
| --- | --- |
| `a_scans_device_time_is_learned_from_its_reads` (`shoal-core/src/server/scans.rs`) | A device's cost a byte is its scans' busy time over their bytes, reads in flight together counted once, and the share then bounds their bytes a second |
| `a_slow_window_or_a_lone_read_moves_a_devices_cost_little` (same) | A small read alone, however slow, sets no cost; a window three seconds a mebibyte raises it 1.75 times; a fast one lowers it a quarter of the way. Without either rule it fails |
| `a_chunk_sized_idle_is_sized_again_once_its_device_is_busy` (same) | A chunk sized for an idle device and taken once a foreground read began is refused with nothing taken, sized again for the trickle, and its bytes given back to the ceiling. Without the refusal it reads past the trickle |
| `a_page_its_device_holds_back_ends_short_at_its_bound` (`shoal-core/src/server/tables/walk/reads.rs`) | On a device that gives its scans 64 KiB a second, a page plans waves of sixteen records. It ends short at thirty two once paced past its bound, inside three seconds, where its bounds allow all sixty four. With the bound or the wave's limit taken out it reads all sixty four |
| `a_waiter_gives_up_only_on_a_page_that_stopped` (`shoal-core/src/server/shard/walk.rs`) | A page that moves every 20 ms is waited for past four deadlines of 50 ms and answered; one that never moves is given up on at its first. Waiting on the deadline alone, the first is given up on |
| `a_large_take_is_never_starved_by_smaller_ones` (`shoal-core/src/server/scans.rs`, [Resolved #355](../appendix/resolved/scan-pages-served-in-turn.md)) | A page asking a whole burst among two taking a credit at a time back to back waits until they stop, 1.09 s, where in turn it waits 0.11 s |
| `a_read_waits_its_turn_for_a_slot` (the same file) | A read waiting for a device's one place waits until a reader that ends a read and begins another without yielding stops, 495 ms, where in turn it takes the next place |
| `an_abandoned_page_reads_nothing_and_frees_its_slot` (`shoal/tests/scan_admission.rs`) | A scan page given up by its waiter holds its slot and reads on with nobody to answer, and the shard sheds every scan page behind it |
| `a_device_holds_at_most_its_scan_reads_in_flight` (`shoal-core/src/server/scans.rs`) | No more than the bound of scan reads is in flight on a device, and one ending makes room |
| `a_paced_pages_reads_go_to_their_device_together` (`shoal-core/src/server/tables/walk/reads.rs`) | [Item 346](../appendix/resolved/paced-reads-alone.md)'s row: a page its share holds back from its first read sends its eight reads as two groups of four in flight together. Paced one at a time, the most ever in flight is one |
| `a_paced_read_asks_its_device_once_a_wait` (same) | O143's waits cut: a read its buckets hold asks once, and a waiting one asks again only once it is due |
| `a_page_waits_for_its_trickle_while_a_read_is_in_flight`, `a_devices_pace_is_shared_by_its_shards` (same) | F119's rows on the chunked take: the trickle bounds a busy device's reads, and a read past its burst is taken a chunk at a time |
| ~~`a_scans_share_of_a_device_is_read_as_a_time_and_refused_where_it_reads_nothing`~~ `a_bulk_floor_of_a_device_is_read_as_a_time_and_refused_where_it_reads_nothing` since [F175](latency-levels-at-a-device.md) (`shoal-core/src/server/conf.rs`) | The defaults, and a share read as a duration. A share of nothing, a share of more than a second a second, and no read in flight are each refused by name |
| ~~`a_scans_reads_on_a_device_are_raised_to_their_floor`~~ `a_bulk_depth_on_a_device_is_raised_to_its_floor` since F175 (same, O155) | One to three reads in flight a device settle at four, four and more as named, none is still refused by the check, and a node that answers no scan keeps what it names. Without the floor, two stays two |
| `a_scan_reads_only_in_idle_time_or_its_trickle` (`shoal/tests/scan_admission.rs`) | F119's row: beside a foreground read held in flight, a whole scan reads on its trickle alone, no faster than it |
| `a_scans_buffers_are_drawn_from_its_budget_and_shed_past_it` (same) | F118's row, kept |
| `a_scan_never_causes_a_resident_eviction` (`shoal/tests/scan_encodes.rs`) | W7's row: with the node's memory set 24 MiB above the process, a full scan of a 48 MiB archived table begins no eviction pass by the process's memory. With the memory set below the process, it counts them |

## Related

- [X18](../future-work/scans/table-reads-paced.md), which measured what a byte of each device costs
  and found the default too high
- [F119, a scan's reads paced by idle time](scan-pacing.md), whose ceiling and trickle bound this
- [O143](../appendix/optimizations.md#o143-a-paced-scan-pages-waits-for-credit-double-its-cost-a-partition),
  whose waits this cuts
- [W7's device pace](../future-work/scans/isolation.md#device) and
  [Q34](../future-work/scans/contract.md#questions-to-answer)
- [F175](latency-levels-at-a-device.md), which makes this share Bulk's floor while a solid state device's gate is
  shut, and [F179](latency-levels-in-the-object-store.md), whose object store's Bulk pieces take from it too
