# Known Issues

A severity-ranked index of open defects on the `ZeroCopyResponses` branch. Each entry names
the symptom, the cause, and a `file:line`.

**How these were established.** Almost everything here comes from reading the source. Entries
that were later confirmed by reproduction say so on their resolved page, and item 14 was the last
one on this page to carry that note before it moved
([Resolved #14](resolved/empty-rotated-logs.md#evidence)). Item 75 is the exception and says so in
its own **Evidence** note: it was found by reading a committed capture artifact against the page
generated from it, which is a third way of finding a defect that this list had no instance of until
`f22-row-size` was taken. Item 76 was found the same way and is now
[resolved](resolved/stage-join.md), where its note records the run that reproduced it.

**Line numbers drift, and they had.** Every citation on this page was re-resolved against the tree
in August 2026 ([Review](review-2026-08.md)) and most of them had moved — item 16's whole table by
a hundred lines or more. They are correct as of that sweep and will rot again; the symbol name
beside each one is what a reader should grep for, and the line is a shortcut. That review also
found that two entries had been quietly overtaken by the code — item 17 is now mostly fixed, and
item 25 is fully [resolved](resolved/claude-md-drift.md).

Reading is enough to find a defect and not always enough to characterise it. Item 13 was filed
from a reading that called its panic reachable; trying to reproduce it showed the panic was
latent and that the line's live cost was a different one
([Resolved #13](resolved/eviction-log-underflow.md#evidence)). An entry here is a claim about the
source, not yet a claim about a running server.

Performance findings are catalogued separately in [Optimizations](optimizations.md), and what the
test suite does and does not reach is in [Test Coverage](test-coverage.md).

Defects that have been fixed move to [Resolved Issues](resolved-issues.md), one page each,
carrying the reasoning and the invariants the fix depends on. Item numbers are shared between
the two pages and never reused, so a number appears on exactly one of them — which is why this
list starts at ~~15~~ ~~16~~ 19 and skips 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 36, 38, 39, 43, 44, 45, 46, 48, 49, 51, 56, 57, 58, 61, 67, 68, 74,
76, 78, 79, 80, 82, 83, 84, 85, 86, 88, 89, 90, 92, 93, 94, 95, 97, 98, 99, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 114, 115, 116, 120, 121, 122, 123 and 124, and
why ~~item 91~~ ~~item 97~~ ~~item 100~~ ~~item 103~~ ~~item 107~~ ~~item 109~~ ~~item 110~~ ~~item 112~~ ~~item 113~~ ~~item 119~~ ~~item 124~~ ~~item 125~~ ~~item 119 is the newest entry here again~~ ~~and the newest number~~ ~~with 114 the newest number, on the resolved page~~ ~~and the newest number~~ ~~with 121 the newest number, on the resolved page~~ ~~with 124 the newest number, on the resolved page~~ ~~and the newest number~~ ~~with 125 the newest number, on the resolved page~~ ~~with 126 the newest number, on the resolved page~~ ~~with 127 the newest number, on the resolved page~~ ~~item 129 is the newest entry and the newest number~~ ~~item 131 is the newest entry and the newest number~~ ~~item 132 is the newest entry and the newest number~~ ~~item 180 is the newest entry, with 182 the newest number, on the resolved page,~~ ~~item 142 is the newest open entry, with 187 the newest number, on the resolved page,~~ ~~item 196 is the newest entry and the newest number, with 191, 192, 194 and 195 filed and fixed in one change on the resolved page,~~ ~~item 142 is the newest open entry, with 197 the newest number, on the resolved page beside 193 and 196 (all three from round 16 of the cluster testing, 197 filed and fixed in one change),~~ ~~item 198 is the newest entry and the newest number (filed by [F66](../features/dataset-benchmarks.md), which found it),~~ ~~item 198 is the newest entry, with 200 the newest number, on the resolved page beside 199 (both filed and fixed in one change, from a user's `shoaladm bench` run whose ops/s by kind chart stayed empty),~~ ~~item 198 is the newest entry, with 201 the newest number, on the resolved page beside 199 and 200 (all three filed and fixed in one change each, from a user's `shoaladm bench` runs)~~ ~~item 206 is the newest entry and the newest number~~ ~~item 207 is the newest number, filed by [Resolved #92, #198](resolved/composite-partition-key.md) beside item 42 that it belongs with~~ ~~item 209 is the newest number~~ ~~item 211 is the newest number~~ ~~item 212 is the newest number~~ ~~item 213 is the newest number~~ ~~item 218 is the newest number~~ ~~item 219 is the newest number~~ ~~item 222 is the newest number~~ ~~item 223 is the newest number~~ ~~item 224 is the newest number~~ ~~item 225 is the newest number~~ ~~item 226 is the newest number~~ ~~item 227 is the newest number~~ ~~item 229 is the newest number~~ ~~item 230 is the newest number~~ ~~item 231 is the newest number, on the resolved page:~~ ~~item 236 is the newest number~~ ~~item 237 is the newest number~~ ~~item 238 is the newest number~~ ~~item 240 is the newest number, on the resolved page with 239~~ ~~item 248 is the newest number, filed by~~ ~~item 249 is the newest number, filed by~~ ~~item 250 is the newest number, filed by~~ ~~item 253 is the newest number, on the resolved page:~~ ~~item 254 is the newest number, filed by~~ ~~item 259 is the newest number, on the resolved page with 258:~~ ~~item 272 is the newest number:~~ ~~item 273 is the newest number, on the resolved page with 260:~~ ~~item 275 is the newest number:~~ ~~item 277 is the newest number, on the resolved page with 276:~~ ~~item 279 is the newest number:~~ ~~item 280 is the newest number:~~ ~~item 282 is the newest number:~~ ~~item 325 is the newest number:~~ ~~item 326 is the newest number:~~ ~~327 is the newest number, on the resolved page:~~ ~~328 is the newest number, on the resolved page:~~ ~~329 is the newest number:~~ ~~330 is the newest number, on the resolved page:~~ ~~331 is the newest number, on the resolved page:~~ ~~333 is the newest number:~~ ~~336 is the newest number:~~ ~~337 is the newest number, on the resolved page:~~ ~~338 is the newest number:~~ ~~340 is the newest number, filed while item 339 was fixed:~~ ~~342 is the newest number, on the resolved page:~~ ~~343 is the newest number, on the resolved page:~~ ~~344 is the newest number, on the resolved page:~~ ~~345 is the newest number, on the resolved page:~~ ~~350 is the newest number, open beside 348 and 349,~~ ~~351 is the newest number, filed by the cell for M23's rounds again from its check round and the exit's captures (a cell's steady inserts fall to three fifths of their rate about 75 s into an arm), open beside 348, 349 and 350,~~ ~~352 is the newest number, filed while item 351 was planned (a shard asks every group's core whether it runs after every batch it applies), open beside 348, 349 and 350, those three filed by [M23's exit](../future-work/scans/m23-exit.md) (a scan's steps of large resident partitions hold their loop past 100 µs, and from its drivers rounds, a failed device's left slice waits out the readers' grace and a driver's shed page is logged at ERROR);~~ ~~354 is the newest number,~~ 355 is the newest number, filed by item 350's confirmation run (a scan's tablet beside the cell shed for a minute and given up, every page slot held by paced pages), open; 354, on the resolved page: a move row's premise failed by chance, twelve objects all placed on one device, met by item 350's workspace run and filed and fixed in one change ([Resolved #354](resolved/move-row-premise-by-chance.md)); 353, open, ~~M23's to attribute, decided with the user,~~ attributed on the lab as the light steps' own work and not the interrupts their cpu takes (2026-11-02), filed by item 350's attribution run (light scan steps pass 100 µs on their own cpu, which a kernel without irq time accounting does not tell from interrupts), beside 352, filed while item 351 was planned (a shard asks every group's core whether it runs after every batch it applies), and 348 and 349, filed by [M23's exit](../future-work/scans/m23-exit.md)'s drivers rounds (a failed device's left slice waits out the readers' grace, and a driver's shed page is logged at ERROR); 350, on the resolved page: a scan's steps of large resident partitions held their loop past 100 µs, found by M23's exit, named by a lab run of F130's counts as encode steps whose rows a cost learned from cheaper steps let run three to five times too long, and fixed by a deadline on a piece's copy ([Resolved #350](resolved/encode-copy-deadline.md)); 351, on the resolved page: a cell's steady inserts fell about 75 s into an arm, found by the cell for M23's rounds again and resolved the same day as the lab's 970 EVOs, whose flush triples after about 75 s of synced writes, a fault of the measurement ([Resolved #351](resolved/the-cells-fall-is-the-drives.md)); ~~347 is the newest number, on the resolved page:~~ 347, on the resolved page: an encode step of small rows held its loop past 100 µs, and 346 beside it, a paced scan's reads reached their device one at a time, both found and fixed at M23's lab exit ([Resolved #346](resolved/paced-reads-alone.md), [Resolved #347](resolved/encode-steps-by-rows.md)); 345, on the resolved page: a backfill gave its pass up on a shed page, found and fixed while M23's seventh step moved the drivers onto the rebuilt walk ([Resolved #345](resolved/backfill-shed-page.md)); 344, on the resolved page: an inventory edited in the wizard lost its object timings, found and fixed while an inventory's scan settings were carried through the wizard ([Resolved #344](resolved/wizard-keeps-object-timings.md)); 343, on the resolved page: a get failed on a partition an archive pass only moved under it, found while F120 was planned and never here, since it was fixed in the change after F120's ([Resolved #343](resolved/moved-partition-read-again.md)); 342, on the resolved page: a removed archive was kept open again by a read that opened it while it was removed ([Resolved #342](resolved/removed-archive-cached-again.md)); 341, on the resolved page: a scrub's canonical cut read an archive a pass removed meanwhile with no checksum ([Resolved #341](resolved/held-handle-reads-verified.md)), both found and fixed while F120 was built; 340, filed while item 339 was fixed: an archive file the map no longer knows is never deleted; 339, on the resolved page: an archive written since the map's last commit was unknown after a restart, found while F120's design was reviewed ([Resolved #339](resolved/archives-known-after-restart.md)); 338, on the resolved page: a node whose resident set at rest was past its node memory evicted its rows at every check and never got under it, filed by [X16](../future-work/scans/walk-beside-the-foreground.md#what-was-found-on-the-way)'s first quick pass ([Resolved #338](resolved/resident-floor-reserve.md)); 337, on the resolved page: a cluster's first initialization was asked once, and a control election under it failed the start, from the third workspace run after the confirmation loops ([Resolved #337](resolved/initialization-rides-out-an-election.md)); 336, on the resolved page: a restore's group failed for good when a second drive judged it non-empty by the first drive's install, from the second workspace run after the confirmation loops, fixed under wire 17 ([Resolved #336](resolved/restore-drives-fenced.md)); 335, on the resolved page: the scrub cursor row compared one copy's cursor with another's, the test's own ([Resolved #335](resolved/scrub-cursor-row-reads-one-copy.md)); 334, on the resolved page: the control core row excluded the control core a plan made alone named, item 328's fallout ([Resolved #334](resolved/control-core-row-takes-its-own-allocation.md)); 333, on the resolved page: a device removed as lost was still asked as a holder, and the moves off it crawled, found planning item 250's fix and fixed beside it ([Resolved #333](resolved/removed-device-serves-nothing.md)), with 250's first half ([Resolved #250, the rest](resolved/empty-groups-move-without-a-slot.md)); 332, on the resolved page: `truncated_bytes_never_return` raced its writer with a 400 ms sleep, the test's own ([Resolved #332](resolved/truncation-row-waits-for-its-writer.md)); 331, on the resolved page: a plan's move that lost every try to the topology version was failed, found in the flaky-test plan's evidence loop and filed and fixed in one change ([Resolved #331](resolved/plan-move-lost-to-the-version.md)); 330, on the resolved page: a light scrub that could not ask a chunk's owner for now moved past its placement group, filed and fixed in one change ([Resolved #330](resolved/scrub-refused-for-now.md)); 329: a group of two voters elected no leader for a minute under load, filed from the flaky-test plan's confirmation; 328, on the resolved page: the fixture's clusters started beside each other were all given the same cores, filed and fixed in one change ([Resolved #328](resolved/clusters-beside-each-other.md)); 327, on the resolved page: a group's restore finished by a drive that never installed it reported nothing restored, item 142's most frequent row, filed and fixed in one change ([Resolved #327](resolved/restore-figures-kept.md)); 326: every get one node coordinated on the lab's disk leg stopped on a read of its own disk, with nothing logged, filed from F101's third run; 325, on the resolved page: a node just rolled onto a build answered a query of a table not yet committed `StaleTopology`, an Outcome failure of W4's workspace run filed at once; ~~item 324 is the newest number,~~ 324, on the resolved page: a repair or a backup was forgotten unfinished once 64 newer ones were kept, found reading the control state while fixing 323, and fixed in the same window at the user's word ([Resolved #324](resolved/unfinished-records-kept.md)); 323, on the resolved page: a backup's group queued behind a move or a repair of its set was never released, found reading the backup's lifecycle for item 322 and filed and fixed in one change ([Resolved #323](resolved/queued-backups-released.md)); ~~item 322 is the newest number:~~ 322, on the resolved page: a group's backup fails for good on a transient refusal, filed from item 315's loop, its archives' retry fixed ([Resolved #322, in part](resolved/archive-refusals-retried.md)) ~~and the rest open~~ and the rest fixed: a record of every group's outcome beside the files, which a restore refuses a backup without, and a table group tried again ([Resolved #322, the rest](resolved/backup-outcome-record.md)); ~~item 321 is the newest number,~~ 321, on the resolved page: `a_cancel_cuts_a_stream_being_written` found a cancelled stream written to its end, which was the row's own race, its client reading past its cancel at memory speed ([Resolved #321](resolved/cancel-row-waits-for-its-cancel.md)); ~~item 320 is the newest number,~~ 320, on the resolved page: the lab's flush counter (`stores-ab-flushes.py`) read one NVMe by name, which europa's reboot gave its other drive, filed and fixed in one change, every whole NVMe now reported by its name ([Resolved #320](resolved/flush-script-device-names.md)); ~~item 319 is the newest number,~~ 319, on the resolved page: a node whose peer refused its connections logged two WARN lines at every redial of every link, about nine a second a link, found in europa's journal, which a node left running with its peers gone filled on 2026-10-24; reproduced by a test and fixed, a run of failed dials warned of once and then every ten seconds, and a dial that never connected no longer logged as a link that went down ([Resolved #319](resolved/redial-warnings.md)); 318, on the resolved page: a query parked on a partition its paged archive map could not rule out, which the read finds does not exist, logged a WARN that the partition could not be read, 63,874 times on the comparison's loop leg, where nothing failed; reproduced by a test and fixed, a release with no error logged at DEBUG ([Resolved #318](resolved/absent-partition-release.md)); ~~item 317 is the newest number:~~ 317, on the resolved page since a test reproduced it and the client kept a connection's write half while it owes answers ([Resolved #317](resolved/owed-connection-kept.md)): a client's pooled connection past its pool's lifetime is closed with answers owed on it, so each connection costs an operation a retry every half hour, found reading the client and bb8 for how 316's get failed; 316: a get's request on an object lane went unanswered and its coordinator waited with no bound until its run ended, found in the fourth SSD capture of the comparison's second run by F108's figures, and again on its disk leg, where it was answered a minute or more late while the next arm's gets crossed the same links; ~~item 315 is the newest number:~~ 315: a restore done under load left an object it backed up unreadable to a strong get, and `a_restore_judges_each_table_by_its_own_identity` checks its groups' outcomes but not its archives', found by window three's workspace run; 314: `copies_on_disks_are_read_by_queue` found node zero's disk serving all sixteen reads it should have spread, found by the same run; ~~item 313 is the newest number, on the resolved page:~~ 313, on the resolved page: a slice's apply and its chain walked a chunk's records by calling themselves once for each, so a chain a disk's batched applies left a few hundred deep overflowed the object executor's stack and ended the node; found by F110's object suite on disks, reproduced on one slice, and filed and fixed in one change ([Resolved #313](resolved/record-chains-without-recursion.md)); ~~item 312 is the newest number:~~ 312: eight small writers on one stripe are answered `Busy` on disks about half the time, found by F109's rotational pass and as often at the commit before it; ~~item 311 is the newest number:~~ 311: a whole chunk's stream whose sender stops leaves its task waiting and its file held, found reading the object lane for item 305's silent waits; 310, on the resolved page: no peer lane and no client connection probed its peer, so one whose peer vanished while it owed nothing was never noticed, filed and fixed with keepalive at both ends ([Resolved #310](resolved/peer-connections-keepalive.md)); ~~item 309 is the newest number,~~ 309, on the resolved page: a connection's reader waited with no bound for a piped put's task to take its bytes, so one put whose task took none stopped every operation on its pooled connection, found reading item 305's server half and filed and fixed in one change ([Resolved #309](resolved/a-full-feed-leaves-its-connection-read.md)); ~~item 308 is the newest number,~~ 308, on the resolved page: a client's object attempt waited with no bound for its frames to be written and its answer, its retry budget running only between attempts, found reading item 305's client half and filed and fixed in one change ([Resolved #308](resolved/an-object-attempt-gives-up.md)); ~~item 307 is the newest number,~~ 307, on the resolved page: a served object lane whose writer stopped at an answer it could not frame or write went on reading, its answers dropped and its asker's requests waiting with no bound, found reading item 305's put path and filed and fixed in one change ([Resolved #307](resolved/a-lane-whose-writer-stops-ends.md)); ~~item 306 is the newest number,~~ 306, on the resolved page: an unattended upgrade's needrestart restarted a lab run mid-capture, its bench killed with no trap, and the run started again discarded the store volumes under the cluster that bench left and wrote an empty capture over a finished one; filed and fixed in one change ([Resolved #306](resolved/lab-run-restarted-over-its-cluster.md)); ~~item 305 is the newest number:~~ 305: a capture's 1 MiB puts across hosts stalled whole on item 304's first fix, and its check could not read 10 objects, nothing logged; not reproduced; ~~item 304 is the newest number: since F106 a strong table read across hosts beside gets that fill a link has a tail of about 110 ms where it was about 17, bisected on the lab to the glommio fork's vectored write, its cause not yet established;~~ ~~item 304 is the newest number, on the resolved page:~~ 304, on the resolved page: since F106's vectored write a frame is one segment, and one a full link dropped waited out the kernel's 200 ms loss probe, so a table's strong reads across hosts beside gets filling a link had a tail of about 110 ms where it was about 17; bisected on the lab, its cause tried there and fixed by a minimum RTO on the replication and control lanes and on a client's connection until it carries an object ([Resolved #304](resolved/lone-frame-loss-probe.md)); ~~item 303 is the newest number:~~ 303, on the resolved page: a dropped client's pool went on dialling its server and logged each attempt at ERROR, seen in the logs of lab 2's table path rounds and in F85's committed ones, reproduced through a counting forwarder and fixed in wave three ([Resolved #303](resolved/dropped-client-dials-nothing.md)); ~~item 302 is the newest number:~~ 302: `lease_reads_send_no_round_and_see_every_acknowledged_write` counts the groups' heartbeats against its bound on rounds, failed under load in F102's and F107's runs and filed at its second; ~~item 301 is the newest number, on the resolved page:~~ 301, on the resolved page: the bench's settle for Shoal was a ten second sleep, so the reclamation of a put arm's thousands of stripes ran through the arm after it, found in [F103](../features/plaintext-peer-lanes.md)'s run on the lab beside what O120's had seen and fixed before the next ([Resolved #301](resolved/a-settle-waits-for-reclamation.md)); ~~item 300 is the newest number:~~ 300: the inventory wizard builds an edited inventory's `object_timings` empty, found by reading the form while [F103](../features/plaintext-peer-lanes.md) carried its key through it; ~~item 299 is the newest number, on the resolved page:~~ 299, on the resolved page: the object executors' gate handed back a rebuild's, a move's and a scrub's request without its class, so recovery's reads used [F102](../features/read-unit-cache.md)'s cache and a scrub's listing ignored its device's ceiling; found by reading the served path while planning O104, filed and fixed in one change ([Resolved #299](resolved/a-gate-keeps-a-requests-class.md)); ~~item 297 is the newest number:~~ ~~item 298 is the newest number:~~ 298: F102's workspace run filed it, a row's filler writes shed by its group's queue under load, at the second run they were; F98's workspace run filed 296, a restore's table group left at `Installing` under load with its bucket archives waiting behind it, and 297, a restore that fails a group on a verifying scrub's transient, which [Tests That Fail Under Load](flaky-tests.md) records beside the rows that met them; ~~item 295 is the newest number:~~ 284 to 295 were filed when [Tests That Fail Under Load](flaky-tests.md) was begun, from its record of every fixture row that failed in a loaded run and passed when run again since 2026-10-11: five assert what the system answered or holds (284 to 286, 288 and 289), and seven are a deadline, a setup step or the fixture's own race (287 and 290 to 295); ~~item 283 is the newest number, on the resolved page:~~ 283, on the resolved page: [F96](../features/chunk-file-classes.md#on-the-lab)'s disk leg found a holder's decide discarding a committed small write that later writes were staged over, so a disk whose applies lagged behind its folds left its positions stuck and its stripes unreadable, filed and fixed in one change ([Resolved #283](resolved/chained-records-decided-together.md)); 282: [F96](../features/chunk-file-classes.md)'s workspace run and its reruns found `an_erasure_coded_move_decodes_what_its_old_holder_lost` missing its deadline under load, and passing alone; 281: the same runs found a placement group's move given up when its arrival's node is called down for a moment under load, which `an_operator_fails_a_device_and_its_groups_move_off_it` counts and which F95's run had met too; 280: F95's workspace run found `removed_device_id_is_never_accepted_again` counting a put's holders before a slow one is rebuilt, which failed it once alone; 279: shoal-bench's runner half stopped building without the engine before F94 found it; 278: F94's lab tries found an inventory whose pool the engine refuses deployed all the same, its nodes restarting until the bench gave up; 277 is on the resolved page with 276: [F94](../features/bench-object-endpoints.md) found an object preload given as a count putting half of each description's objects, and a put past a description's last object putting an earlier one again with no run saying so, and filed and fixed both in one change ([Resolved #276, 277](resolved/object-preload-and-wrap.md)); 274 and 275 are two fixture rows that failed twice under the workspace run of the fixes before them and passed alone; 273 is on the resolved page with 260: reproducing 260 found a merge tried again run after its table's later segments, which wrote its older rows over theirs, filed and fixed with it ([Resolved #260, 273](resolved/checkpoint-in-segment-order.md)), and 261 and 262 are on the resolved page too ([Resolved #261](resolved/archive-driven-once.md), [Resolved #262](resolved/behind-asked-of-holders-first.md)), as are 272 and the first half of 264, whose second half is here ([Resolved #264, in part](resolved/archive-record-length-bound.md), [Resolved #272](resolved/archive-step-comments.md)), 265 and 266 ([Resolved #265](resolved/accept-counts-empty-chunks.md), [Resolved #266](resolved/narrowed-scrub-widens.md)), 267 and 268 together ([Resolved #267, 268](resolved/upgrade-keeps-the-file.md)), 269 ([Resolved #269](resolved/put-stale-on-every-exit.md)), 263 ([Resolved #263](resolved/archives-dealt-again.md)), 271 ([Resolved #271](resolved/lineage-judged-where-it-overlaps.md)), and 270 ([Resolved #270](resolved/no-committed-schema-refused.md)); 260 to 272 were filed by a code review of the branch from [F87](../features/tablet-walk.md) to [F93](../features/operations-and-the-real-cluster.md), each read again against the source by a second pass before it was filed, with [O117](optimizations.md#o117-an-archive-restore-reads-each-archive-two-or-three-times-and-copies-each-object-on-every-try) beside them, and 260 is a gap in 258's own fix that is older than it; 259 is on the resolved page with 258: [F93](../features/operations-and-the-real-cluster.md)'s acceptance rows found an idle table's checkpoint standing still while another table on its shard was written, so a backup of it never cut ([Resolved #258](resolved/idle-group-checkpoint.md)), and `force_recover` panicking on a control log applied to its end ([Resolved #259](resolved/force-recover-applied-log.md)), each filed and fixed in one change; 255, 256 and 257 are on the resolved page too, built by F93 as Q31 decided ([Resolved #255](resolved/restore-judged-by-table.md), [Resolved #256](resolved/stripe-ahead-of-its-row.md), [Resolved #257](resolved/restore-waits-for-stream-budget.md)); ~~item 257 is the newest number, filed with 255 and 256 by~~ 257 was filed with 255 and 256 by [Q31](../object-storage/contract.md#q31-a-schema-change-a-backup-a-restore-and-force_recover-2026-10-17)'s lab run, which reproduced the collision Q31 names before it was decided: a restore's install refused by its receiver's stream budget fails its group, which a retry by hand finishes; 256, a row older than its chunks answered as a retryable failure and never refused by name; and 255, a restore refusing a backup cut under another schema id, so that the path every page names for a schema change is refused; 254 was filed by [Resolved #253](resolved/put-left-on-moved-holder.md)'s lab work: a capture names the project's commit beside a node program the inventory names prebuilt; 253, on the resolved page: [F92](../features/reclamation-and-device-lifecycle.md)'s lab drain found a put through a stale placement leaving its chunk on a holder its group had moved off, so a drained device never emptied, filed and fixed in one change, and its late pieces, any late writer's and a refused put's in three more, one of them a sweep of every slice for stray groups ([Resolved #253](resolved/put-left-on-moved-holder.md)); ~~item 252 is the newest number, filed by~~ 252 was filed by [F92](../features/reclamation-and-device-lifecycle.md)'s rotational run: two of F91's refusal tests cannot pass under `SHOAL_TEST_ROTATIONAL=1`, whose harness gives every device a journal; ~~item 251 is the newest number, on the resolved page:~~ 251, on the resolved page: [F91](../features/rotational-devices.md) found a change of a slice's journal size zeroing its records at the next start, while it gave a journal a place of its own, and filed and fixed it in one change ([Resolved #251](resolved/journal-resized-over-records.md)); 250 was filed by [F90](../features/erasure-coded-pools.md#on-the-lab)'s lab: a placement group that never held a stripe keeps placing on a failed device, which at 2+1 refuses a put; 249 was filed by [F90](../features/erasure-coded-pools.md#tests)'s stress of its own test, eight standalone nodes at once on one host: an object executor's apply queue stopped being run, as it does at the commit before F90, since [resolved](resolved/an-executor-parked-with-work.md) in the glommio fork; 248 was filed by [F89](../features/scrub-and-repair.md#on-the-lab)'s lab figures: `shoaladm bench` left an empty device directory it had made on one host after a run; ~~item 247 is the newest number, filed by~~ 247 was filed by [F88](../features/recovery-and-moves.md#on-the-lab)'s lab figures: a failed device's pool gathered stale positions faster than it rebuilt them, until the one device left on that host filled, since nothing is reclaimed before M20; ~~item 246 is the newest number, on the resolved page:~~ 246, on the resolved page: the same run found a shard that never read a moved placement group placing by its pool's pin, so every shard's first put to each moved group left its arrival stale ([Resolved #246](resolved/moved-group-taken-at-base.md)); ~~item 245 is the newest number, on the resolved page:~~ 245, also on the resolved page: the same run found the control log's rewrite after a purge holding the log borrowed while a replication stream read it, which panicked the control thread of a node once moves took its log past five thousand entries ([Resolved #245](resolved/control-log-rewrite-borrow.md)); ~~item 244 is the newest number, filed by~~ 244 was filed by [F88](../features/recovery-and-moves.md)'s lab run: a load that saturates a 1 GbE link delays the control lane's reports, and the leader calls serving members silent; 243, on the resolved page, was found by the same run and filed and fixed in one change: a failed device's moves gave themselves up on a map that lagged their admission, and loaded the control group with slot commits and refusals ([Resolved #243](resolved/move-slots-on-the-map.md)); ~~item 242 is the newest number, on the resolved page:~~ 242, on the resolved page too: F88's lab run found a stream's task spawned with the open-stream map still borrowed, which glommio polls before `spawn_local` returns, so a first piece to a failed slice ended its node's object executor; filed and fixed in one change ([Resolved #242](resolved/stream-spawned-under-borrow.md)) (F88's acceptance tests filed none: the defects they found were in its own code, fixed before it was committed, and recorded on its page); ~~item 241 is the newest number, filed by~~ 241 was filed by [F87](../features/tablet-walk.md), whose walk merges what the scrub's cut and the digest do not: a sorted partition written before it was read is digested without its archived rows, reproduced by an ignored test; 240 is on the resolved page with 239: F86's patch leg found writes in place under contention stuck, because a record kept only the one label it was laid over and could not be applied once a fold moved its chunk ([Resolved #239](resolved/record-bases.md)), and a write whose row moved answered `NotReady` rather than trying again ([Resolved #240](resolved/moved-row-not-ready.md)), each filed and fixed in one change; 238, also on the resolved page, is that a put that outran 1 GbE was refused by remote holders that were keeping up, because the object lane refused a request at its bound at once, found by F86's three-node bench leg and filed and fixed in one change ([Resolved #238](resolved/object-lane-backpressure.md)); 237, on the resolved page too, is that a put past the threshold that reached a node before its object executors started was refused `TooLarge`, which a client never retries, found by [F86](../features/replicated-pools.md)'s one-node bench leg after F86 was committed and filed and fixed in one change ([Resolved #237](resolved/object-store-starts-after-the-shards.md)); 236, also on the resolved page ([F86](../features/replicated-pools.md)'s acceptance tests filed none: the defects they found were in its own code, fixed before it was committed, and recorded on its page), is that a replication link replaced after an address change could have its late answer complete the new link's RPC of the same id, found by [F84](../features/replication-lane-handoff.md) reading the map it rekeyed and filed and fixed in one change ([Resolved #236](resolved/replaced-link-answers.md)); 235 was filed by F84 too, by reading the acceptor it hands lanes from: the client acceptor drops the TLS session its comment says it keeps for the connection's life; ~~item 234 is the newest number, filed by~~ 234 was filed by [F83](../features/rack-and-zone-domains.md)'s workspace run: a plan's move can spend its stale-version retries under churn, and `automatic_removal_and_rejoin_preserve_fencing` counts the step that failed though the plan recovered; ~~item 233 is the newest number, filed by~~ 233 was filed by [F82](../features/root-capacity.md) while it made the reserve check judge every root: a snapshot install holds its stream twice, as its partial and in the archives, and the check counts it once; 232, on the resolved page, is a former control leader answering capacity it no longer heard, found by F82's roots section and filed and fixed in one change ([Resolved #232](resolved/former-leader-capacity.md)); 231, on the resolved page: the compactor's job loop had lost its `#[hotpath::skip]` in a rewrite, so a profile reported its lifetime as work; found by [Resolved #229](resolved/hotpath-build.md)'s test and filed and fixed in one change ([Resolved #231](resolved/compactor-loop-profiled.md)); 230, on the resolved page too, is that an object operation held its pooled connection until its answer came back, found by [F80](../features/object-wire.md)'s baseline and filed and fixed in one change ([Resolved #230](resolved/object-connection-held.md)); 229, ~~open~~ on the resolved page too, is that the `hotpath` build of the engine did not compile, found by [F80](../features/object-wire.md) running the runbook's feature lines and older than buckets: F76's paged index put a run's write under the archive map's commit, and the compactor's futures went past the compiler's query depth once `hotpath` wrapped each method in one more ([Resolved #229](resolved/hotpath-build.md)); 228, on the resolved page, is that a row holding a `u128` behind a pointer, as an object's entries hold its id, could end its shard at a restart, because the intent log and the archives laid records back to back and rkyv validates a `u128` at a sixteen byte boundary; found by [F80](../features/object-wire.md)'s acceptance test and filed and fixed in one change ([Resolved #228](resolved/aligned-records.md)); 227, also on the resolved page, is that the `stage-profile` build of the engine had not compiled since F75, found by [F79](../features/bucket-schema.md) running the runbook's feature-gated lines and fixed with a test that holds the durability phases it fills ([Resolved #227](resolved/stage-profile-build.md)); 226 is `compare` refusing two captures of one benchmark because each node's memory moved by kilobytes with a kernel update, found by [F78](../features/object-harness.md)'s lab check; 225 is a full load stalled after every row was acknowledged, met once by [F77](../features/authorization.md)'s lab work and not reproduced; 224 is a strong read under load refused because its leader's heartbeat round found no quorum, measured by F74's lab A/B on both of its sides; 223, on the resolved page: F74's lab A/B found a routed client's strong reads following a leader hint after its lead had moved back, filed and fixed in one change ([Resolved #223](resolved/leader-hints-lapse.md)); 222 was filed with 221 by [F74](../features/client-routing.md), which found both by reading the server for what client routing relies on: a strong exists takes no barrier, and a second forward of a bundle on one peer connection is counted without its bytes; 220, on the resolved page, was found and fixed by F74 too: a client never retried a query refused as routed by a stale map ([Resolved #220](resolved/stale-topology-retried.md)); 219 was filed when the contract was agreed: the tablet model's saved schedules drifted from what their builder writes; 218, on the resolved page, is a fault in the lab's before-and-after procedure, which ran a node with its client on a shard's other thread and no buffers registered, found by [X9](../object-storage/table-latency.md) and filed and fixed in one change ([Resolved #218](resolved/lab-core-layout.md)); 214, 215 and 216 were filed by [X3](../object-storage/bytes-through-groups.md) and 217 by [X8](../object-storage/small-writes.md), ~~all four open~~ the first three open, and 217 [resolved](resolved/owed-connection-kept.md) with 317, one defect filed twice; 213 is a defect in X11's spike harness, found while planning X13 and filed and fixed in one change ([Resolved #213](resolved/x11-setup-fifo.md)); 212, ~~open~~ on the resolved page, was filed by [X2](../object-storage/placement-simulation.md#the-logarithm), which found it choosing placement's logarithm, and resolved by [F85](../features/devices-and-pools.md), which built that logarithm ([Resolved #212](resolved/lead-score-logarithm.md)); 211 was filed by [Resolved #210](resolved/bench-preload-frame.md), whose reproduction found it, with 210 on the resolved page (209 was filed with 208 by [Resolved #202](resolved/append-batch-bytes.md), 208 in the place 202 left and 209 from its lab check; 207 was filed by [Resolved #92, #198](resolved/composite-partition-key.md) beside item 42 that it belongs with, and the two were resolved together as [Resolved #42, #207](resolved/sort-keys-of-any-type.md)) (202 to 206 were filed by the [object storage plan](../object-storage/prerequisites.md): four found by reading the code it would be built on, and the last by checking its own links; 199, 200 and 201 stay on the resolved page, and 92 and 198, one defect filed twice, joined them in one change as [Resolved #92, #198](resolved/composite-partition-key.md), 46 and 202 joined them as [Resolved #46](resolved/unmarked-directory-refused.md) and [Resolved #202](resolved/append-batch-bytes.md), and 93, which the plan listed beside them as optional, joined them as [Resolved #93](resolved/archived-partition-hash.md)), and why 16 and 112 are on the resolved page beside them, and why 17, 30, 33, 43, 78, 79, 80, 82,
83, 84, 85, 86, 88, 89, 90, 94, 95, 97, 98, 99, 100, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112, 115, 116, 120, 121, 122, 123, 124, 125, 126, 127 and 128 are on the resolved page, with 27, 32 and 36 beside them. **126 never appeared here**:
it was filed and fixed in one change, from a user's run of `tmdb_dataset` on a host without
`/opt/shoal` ([Resolved #126](resolved/storage-directory-unusable.md)). **127 never appeared here**
either: it was filed and fixed in one change, from a user's bootstrap of a wizard-built inventory
([Resolved #127](resolved/wizard-loopback-address.md)). **128 never appeared here** either:
it was found by the same user's TMDB load against the lab, reproduced by a fixture test, and
fixed in the change that filed [item 129](resolved/overload-sheds.md)
beside it ([Resolved #128](resolved/hop-deadline-margin.md)). **120 and 121 never appeared here**:
they were found by reading the code around item 30 - the unsorted table's version of its arm
charging the shard twice, and the duplicate read that let either arm be reached - reproduced by
a harness that builds a shard's tables without a shard, and fixed with it
([Resolved #30, 120, 121](resolved/resident-copy-collision.md)). **115 and 116 never appeared here**:
they were the two fixture tests F52's whole-workspace run failed and each passed alone -
a crash between the retry sidecar and the checkpoint file forgetting every identity below
the checkpoint, reproduced by a crash point between the two
([Resolved #115](resolved/retry-sidecar-crash-window.md)), and a test reading the newest map
version once while the detector committed another
([Resolved #116](resolved/map-version-test-snapshot.md)) - and were fixed in the change that
filed them. **114 never appeared here**: it was found by
[F51](../features/cluster-deployment.md)'s deployment test - the cluster tab's model counted
no voters in any cluster - reproduced against a real node and by a unit test, and fixed in the
same change ([Resolved #114](resolved/cluster-tab-voter-count.md)). **111 never
appeared here**: it was found by [F47](../features/local-rehome.md)'s crash matrix - a read
landing while an archive closed panicked the executor - reproduced against the map alone and
fixed in the same change ([Resolved #111](resolved/archive-removal-borrow.md)). **108 never
appeared here**: it was found by [F45](../features/replica-migration.md)'s first smoke run and
fixed in the same change ([Resolved #108](resolved/cluster-arm-overrides-dropped.md)). **99 moved at M8**
([Resolved #99](resolved/durable-log-reversion.md)): it was filed at M6, left for M8 by M7 on
purpose, and reproduced before it was fixed. **101 never appeared here
either**: it was found by an M6 test and fixed in the same change
([Resolved #101](resolved/short-lived-member-detection.md)), reproduced first. **104 and 105
never appeared here either**: both were found by reading the code for M7, reproduced by a
fixture test each, and fixed before the milestone's own work began
([Resolved #104](resolved/segments-recompacted-after-restart.md),
[Resolved #105](resolved/volatile-groups-never-purged.md)). **33 moved at M5**
([Resolved #33](resolved/gather-expiry.md)): it was the oldest open hang, and it was reproduced
before it was fixed. **94 never appeared here either**: it
was found and fixed while [F38](../features/inter-node-transport.md) made a peer link a client,
and was the first half of item 32 ([Resolved #94](resolved/disconnected-client-cleanup.md)), whose
second half is now [resolved](resolved/client-gone-broadcast.md) too. **38, 58 and 88 moved together**
([Resolved #38, 58, 88](resolved/pool-readiness.md)): three symptoms of one cause, the pool
returning before its shards had bound. **91 was found by fixing them** — the honest `exit` that
closed 58 surfaced a compactor that had been dying silently for as long as one test had existed. **79, 82, 83, 84, 85 and 86 never appeared here at all**: each was
found and fixed in the same change ([Resolved #79](resolved/micro-only-capture-current.md),
[Resolved #82](resolved/one-line-per-capture.md),
[Resolved #83](resolved/default-metric-half-the-corpus-cannot-answer.md),
[Resolved #84](resolved/identical-facts-one-line.md),
[Resolved #85](resolved/chart-framed-for-the-last-selection.md),
[Resolved #86](resolved/hover-label-reads-in-decades.md)), which is allowed and is
worth noting because it makes the numbering look like six entries went missing. Item 80 is the other way round —
it was filed here rather than fixed, because the fix turned on a question about the storage layer
that reading `block_on_load` alone could not answer, and stayed here until somebody answered it
([Resolved #80](resolved/never-flushed-partitions.md)). **370 and 371 never appeared here either**: both were read from the code
while [X19](../future-work/scans/spikes.md#x19-the-edges) was planned, reproduced, and fixed in the change that
filed them ([Resolved #370](resolved/scan-partition-past-its-budget.md), [Resolved #371](resolved/scan-page-over-dead-partitions.md)). Nor did **372** or **374**, found by X19's own runs and fixed in the changes that
filed them ([Resolved #372](resolved/encode-cost-relearned.md), [Resolved #374](resolved/scan-draws-held-and-waited.md)).
**373** did, filed open from X19's measurement and cured by its first decision, built as F133
([Resolved #373](resolved/whole-record-holds.md)). The exceptions are items 20, ~~24,~~ ~~32,~~ 54, 73, ~~250~~, 264 and 286, which were only
partly fixed: the open remainder is here and the rest is there. Items 9, 15, 16, 32, 51 and 250 were each one such
exception until their last part was fixed, and are now on the resolved page alone - 16 in four
parts, the last of which ([Resolved #16](resolved/hot-path-panics.md)) also found that the item's
write path claim was wrong and filed what it should have said as item 122, since
[resolved](resolved/intent-log-failure.md) with 123 and 124 beside it; item 25 was one
in the other direction — it had one row left open, that row was fixed, and the whole item
[moved](resolved/claude-md-drift.md).

**Baseline as of writing:** `cargo check --workspace --all-targets` passes with warnings;
`cargo test --workspace` passes — ~~**1,238 tests**~~ ~~**1,289 tests**~~ ~~**1,320 tests**~~ ~~**1,342 tests**~~ ~~**1,361 tests**~~ ~~**1,382 tests**~~ ~~**1,398 tests**~~ ~~**1,414 tests**~~ ~~**1,432 tests**~~ ~~**1,449 tests**~~ ~~**1,467 tests**~~ ~~**1,475 tests**~~ ~~**1,484 tests**~~ ~~**1,492 tests**~~ ~~**1,529 tests**~~ ~~**1,541 tests**~~ ~~**1,543 tests**~~ ~~**1,549 tests**~~ ~~**1,555 tests**~~ ~~**1,564 tests**~~ ~~**1,576 tests**~~ ~~**1,587 tests**~~ ~~**1,589 tests**~~ ~~**1,605 tests**~~ ~~**1,608 tests**~~ ~~**1,611 tests**~~ ~~**1,614 tests**~~ ~~**1,619 tests**~~ ~~**1,629 tests**~~ ~~**1,633 tests**~~ ~~**1,634 tests**~~ ~~**1,635 tests**~~ ~~**1,636 tests**~~ ~~**1,637 tests**~~ ~~**1,639 tests**~~ ~~**1,640 tests**~~ ~~**1,641 tests**~~ ~~**1,642 tests**~~ ~~**1,644 tests**~~ ~~**1,647 tests**~~ ~~**1,651 tests**~~ ~~**1,653 tests**~~ ~~**1,654 tests**~~ ~~**1,655 tests**~~ ~~**1,656 tests**~~ ~~**1,661 tests**~~ ~~**1,663 tests**~~ ~~**1,674 tests**~~ ~~**1,685 tests**~~ ~~**1,691 tests**~~ ~~**1,715 tests**~~ ~~**1,725 tests**~~ ~~**1,726 tests**~~ ~~**1,728 tests**~~ ~~**1,782 tests**~~ ~~**1,785 tests**~~ ~~**1,790 tests** since [F65](../features/query-figures-home-tab.md), eleven ignored~~ ~~**1,892 tests** since [F67](../features/bench-run-wizard.md)~~ ~~**1,894 tests** since [Resolved #201](resolved/attached-read-order.md)~~ ~~**1,911 tests** since [F68](../features/conditional-writes.md)~~ ~~**1,921 tests** since [Resolved #92, #198](resolved/composite-partition-key.md)~~ ~~**1,930 tests** since [Resolved #46](resolved/unmarked-directory-refused.md)~~ ~~**1,934 tests** since [Resolved #202](resolved/append-batch-bytes.md)~~ ~~**1,942 tests** since [F69](../features/driver-operation-kinds.md)~~ ~~**1,947 tests** since [F70](../features/storage-faults.md)~~ ~~**1,949 tests** since [Resolved #210](resolved/bench-preload-frame.md)~~ ~~**1,962 tests** since [F71](../features/bench-device-memory.md) and [F72](../features/bench-paced-stream.md)~~ ~~**2,021 tests** since [F73](../features/bodies-across-frames.md), with twenty that the X10 and X11 spikes had added uncounted,~~ ~~**2,022 tests** since [Resolved #213](resolved/x11-setup-fifo.md),~~ ~~**2,029 tests** since [X13](../object-storage/benchmark-shape.md),~~ ~~**2,062 tests** since [X1](../object-storage/stripe-model.md),~~ ~~**2,081 tests** since [X3](../object-storage/bytes-through-groups.md),~~ ~~**2,114 tests** since [X8](../object-storage/small-writes.md), unchanged by [X9](../object-storage/table-latency.md),~~ ~~**2,126 tests** since [X12](../object-storage/recovery-scrub-rates.md),~~ ~~**2,138 tests** since [the contract was agreed](../object-storage/contract.md#before-m11-the-contract-agreed-and-q27s-path-modelled-2026-10-09),~~ ~~**2,161 tests** since [F74](../features/client-routing.md)~~ ~~**2,163 tests** since [Resolved #223](resolved/leader-hints-lapse.md)~~ ~~**2,200 tests** since [F75](../features/client-cancel.md)~~ ~~**2,213 tests** since [F76](../features/paged-archive-map.md)~~ ~~**2,232 tests** since [F77](../features/authorization.md)~~ ~~**2,245 tests** since [F78](../features/object-harness.md), with [Resolved #93](resolved/archived-partition-hash.md)'s two doctests~~ ~~**2,265 tests** since [F79](../features/bucket-schema.md)~~ ~~**2,266 tests** since [F79's lab figures](../features/bucket-schema.md#performance)~~ ~~**2,308 tests** since [F80](../features/object-wire.md)~~ ~~**2,309 tests** since [Resolved #230](resolved/object-connection-held.md)~~ ~~**2,318 tests** since [F81](../features/failure-domains.md)~~ ~~**2,326 tests** since [F82](../features/root-capacity.md)~~ ~~**2,331 tests** since [F83](../features/rack-and-zone-domains.md)~~ ~~**2,341 tests** since [F84](../features/replication-lane-handoff.md)~~ ~~**2,421 tests** since [F85](../features/devices-and-pools.md)~~ ~~**2,465 tests** since [F86](../features/replicated-pools.md)~~ ~~**2,466 tests** since [Resolved #237](resolved/object-store-starts-after-the-shards.md)~~ ~~**2,467 tests** since F86's bench read its pool devices~~ ~~**2,468 tests** since [Resolved #238](resolved/object-lane-backpressure.md)~~ ~~**2,471 tests** since [Resolved #239](resolved/record-bases.md)~~ ~~**2,495 tests** since [F87](../features/tablet-walk.md)~~ ~~**2,529 tests** since [F88](../features/recovery-and-moves.md)~~ ~~**2,530 tests** since [Resolved #242](resolved/stream-spawned-under-borrow.md)~~ ~~**2,531 tests** since [Resolved #245](resolved/control-log-rewrite-borrow.md)~~ ~~**2,549 tests** since [F89](../features/scrub-and-repair.md)~~ ~~**2,577 tests** since [F90](../features/erasure-coded-pools.md)~~ ~~**2,594 tests** since [F91](../features/rotational-devices.md)~~ ~~**2,615 tests** since [F92](../features/reclamation-and-device-lifecycle.md)~~ ~~**2,617 tests** since [Resolved #253](resolved/put-left-on-moved-holder.md)~~ ~~**2,619 tests** since [Resolved #253](resolved/put-left-on-moved-holder.md)'s sweep~~ ~~**2,620 tests** since [Resolved #253](resolved/put-left-on-moved-holder.md)'s refused put~~ ~~**2,651 tests** since [F93](../features/operations-and-the-real-cluster.md)~~ ~~**2,669 tests** since [Resolved #260 to #273](resolved-issues.md)~~ ~~**2,699 tests** since [F94](../features/bench-object-endpoints.md)~~ ~~**2,701 tests** since [F95](../features/bench-object-read-levels.md)~~ ~~**2,713 tests** since [F96](../features/chunk-file-classes.md), 2,712 counted by a workspace run and one added after it~~ ~~**2,714 tests** since [F97](../features/disk-reads-by-queue.md), counted by a workspace run~~ ~~**2,718 tests** since [F99](../features/strong-read-rounds.md)~~ ~~**2,720 tests** since [Resolved #283](resolved/chained-records-decided-together.md)~~ ~~**2,722 tests** since [F100](../features/lease-reads.md)~~ ~~**2,725 tests** since [F101](../features/disk-read-margin.md), counted from its diff and each binary's `--list`,~~ ~~**2,726 tests** since [F98](../features/commit-delay-bounded-by-the-sync.md), counted by its workspace run,~~ ~~**2,733 tests** since [F102](../features/read-unit-cache.md), counted by its workspace run,~~ ~~**2,744 tests** since [F104](../features/memory-in-a-capture.md), counted by its workspace run, which counted Resolved #299's and F103's too,~~ ~~**2,759 tests** since [F107](../features/cache-default-share.md), counted by its workspace run, which counted F105's, F106's and Resolved #301's too,~~ ~~**2,762 tests** since [Resolved #304](resolved/lone-frame-loss-probe.md), counted by its workspace run,~~ ~~**2,763 tests** since Resolved #304 was scoped to the lanes of rounds, counted from its diff after its workspace run,~~ ~~**2,764 tests** since Resolved #304's client connections hold its floor until they carry an object, counted from its diff after its workspace run,~~ ~~**2,798 tests** since wave three's window of the store comparison's optimizations (Resolved #303, F108, Resolved #307 to #310, F109, F110, Resolved #313, F111 and F112), counted by its workspace run and matching their diffs,~~ ~~**2,802 tests** since F113 and the store comparison's renderer, counted by their workspace run and matching their diffs,~~ ~~**2,803 tests** since Resolved #318, counted from its diff after F113's workspace run,~~ ~~**2,804 tests** since Resolved #319, counted from its diff after F113's workspace run,~~ ~~**2,805 tests** since Resolved #317, counted from its diff after F113's workspace run,~~ ~~**2,806 tests** since Resolved #316's bound, counted from its diff after F113's workspace run,~~ ~~**2,808 tests** since Resolved #315, counted from its diff after F113's workspace run,~~ ~~**2,809 tests** since Resolved #314, counted from its diff after item 315's workspace run, which counted 2,808,~~ ~~**2,811 tests** since Resolved #322 in part, counted from its diff after item 315's workspace run, which counted 2,808,~~ ~~**2,825 tests** since Resolved #324, counted by the found items' workspace run with `shoal-core`'s lib suite run again whole,~~ ~~**2,828 tests** since Resolved #297 and #327, counted from their diff after the found items' workspace run,~~ ~~**2,829 tests** since Resolved #281, counted from its diff after the found items' workspace run,~~ ~~**2,830 tests** since Resolved #325, counted from its diff after the found items' workspace run,~~ ~~**2,831 tests** since Resolved #291, counted from its diff after the found items' workspace run,~~ ~~**2,833 tests** since Resolved #312, counted from its diff after the found items' workspace run,~~ ~~**2,834 tests** since Resolved #284, counted from its diff after the found items' workspace run,~~ ~~**2,835 tests** since Resolved #289, counted from its diff after the found items' workspace run,~~ ~~**2,838 tests** since Resolved #328, counted from its diff after the found items' workspace run,~~ ~~**2,840 tests** since item 142's hold, counted from its diff after the found items' workspace run,~~ ~~**2,841 tests** since Resolved #330, counted from its diff after the found items' workspace run,~~ ~~**2,842 tests** since Resolved #331, counted from its diff after the found items' workspace run,~~ ~~**2,847 tests** since Resolved #250's rest and #333, counted from their diff after the found items' workspace run,~~ ~~**2,850 tests** since Resolved #336, counted from its diff after workspace run two, which counted 2,847,~~ ~~**2,852 tests** since Resolved #337, counted from its diff after workspace run three, which counted 2,850,~~ ~~**2,885 tests** since F115 to F119 and X16's crate, counted by the workspace run at `cf1e4bb8`, 2,885 passed and none failed,~~ ~~**2,903 tests** since O139, F120 to F122 and items 339 to 344, counted by the workspace run at `30ae68c8`, 2,903 passed and none failed,~~ ~~**2,934 tests** since F123 to F129 and item 345, counted by the workspace run at `f8409b27`, 2,933 passed and one failed, a fixture row whose wait the counting change fixed,~~ ~~**2,937 tests** since items 346 and 347, which add three, counted by their test attributes against the workspace run at `f8409b27`,~~ ~~**2,938 tests** since items 346 and 347 and O148, which add four, counted by their test attributes against the workspace run at `f8409b27`, which counted 2,934, 2,933 passed and one failed, a fixture row whose wait the counting change fixed,~~ ~~**2,940 tests** since the cell for M23's rounds again, which adds two in `x16-data`, counted by their test attributes against M23's exit's workspace run at `a9c90028`, which counted 2,938 and passed them all,~~ ~~**2,943 tests** since F130, which adds three, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), which counted 2,943 and passed them all,~~ ~~**2,946 tests** since item 350, which adds three, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), which counted 2,946, 2,945 passed and one failed, a fixture row whose premise failed by chance and was changed in the same change (item 354),~~ ~~**2,952 tests** since item 353's counts, which add six, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), which counted 2,952, 2,950 passed and two failed, fixture rows whose clusters' setup did not finish under its load, each passing alone,~~ ~~**2,955 tests** since item 353's fix's counts, which add three, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), every one passing,~~ ~~**2,957 tests** since item 353's purge delay and its view's parts, which add two, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), every one passing,~~ ~~**2,959 tests** since item 353's capture allocating once, which adds two, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), every one passing,~~ ~~**2,967 tests** since [Resolved #357](resolved/preload-sheds-waited-out.md), which adds eight, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), every one passing,~~ ~~**2,970 tests** since [Resolved #355](resolved/scan-pages-served-in-turn.md), which adds three, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-03), 2,969 passing and one fixture row's setup failing under its load and passing alone (item 358),~~ ~~**3,014 tests** since [Resolved #42, #207](resolved/sort-keys-of-any-type.md) and [F131](../features/time-types.md), which add forty-four, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), 3,013 passing and one failing that fails the same way at HEAD, `scan_acceptance_tables_name_real_tests_and_valid_gates` ([item 360](resolved/lab-exit-rows.md)), no fixture row failing under its load,~~ ~~**3,017 tests** since [Resolved #241](resolved/sorted-overlay-digested-whole.md), which adds three (its two rows in `tablet_walk.rs`, one of them the reproduction it un-ignores, and one `shoal-core` unit test), counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), 3,016 passing and one failing that fails the same way at HEAD, `scan_acceptance_tables_name_real_tests_and_valid_gates` ([item 360](resolved/lab-exit-rows.md)), no fixture row failing under its load~~ ~~**3,026 tests** since [Resolved #338](resolved/resident-floor-reserve.md), which adds nine (the three rows of `resident_floor.rs`, four `memory` unit tests and one each in `conf` and `stats`), counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), 3,025 passing and one failing that fails the same way at HEAD, `scan_acceptance_tables_name_real_tests_and_valid_gates` ([item 360](resolved/lab-exit-rows.md)), no fixture row failing under its load,~~ ~~**3,037 tests** since [Resolved #340](resolved/orphan-archives-swept.md), which adds eleven (the row of `orphan_archives.rs` and ten `sweep` unit tests), counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), 3,036 passing and one failing that fails the same way at HEAD, `scan_acceptance_tables_name_real_tests_and_valid_gates` ([item 360](resolved/lab-exit-rows.md)), no fixture row failing under its load,~~ ~~**3,038 tests** since [Resolved #360](resolved/lab-exit-rows.md), which adds one (`a_lab_exit_row_is_held_to_its_record` in `acceptance_tables.rs`), counted from its diff after Resolved #340's workspace run, which counted 3,037; the one test that run failed passes on it,~~ ~~**3,040 tests** since [Resolved #349](resolved/shed-pages-logged-quietly.md), which adds two (`shed_page_logs.rs` and a `shard::walk` unit test), counted from its diff after Resolved #340's workspace run,~~ ~~**3,042 tests** since [Resolved #361](resolved/lost-archive-skipped.md), which adds two (`missing_archive_pass.rs` and an `fs::map` unit test), counted from its diff after Resolved #340's workspace run,~~ ~~**3,044 tests** since [Resolved #362](resolved/unreadable-bundle-ends-its-connection.md), which adds two (one in `framing.rs` and a fixture row), counted from its diff after Resolved #340's workspace run,~~ ~~**3,045 tests** since [Resolved #204](resolved/stream-budget-a-nodes.md), which adds one fixture row and replaces a `network.rs` test, counted from its diff after Resolved #340's workspace run,~~ ~~**3,047 tests** since [Resolved #358](resolved/control-answers-waited-for.md), which adds two fixture rows, counted from its diff after Resolved #340's workspace run,~~ ~~**3,048 tests** since [Resolved #352](resolved/core-probes-off-the-loop.md), which adds a fixture row, counted from its diff after Resolved #340's workspace run,~~ ~~**3,049 tests** since [O158](optimizations.md#o158-what-openraft-holds-of-every-nodes-floor), which adds a `replication::machine` unit test, counted from its diff after Resolved #340's workspace run,~~ ~~**3,053 tests** since [O156](optimizations.md#o156-an-integer-sort-key-priced-beside-a-padded-string)'s workloads, which add four `shoal-bench` unit tests, counted from their diff after Resolved #340's workspace run,~~ ~~**3,059 tests** since [Resolved #364](resolved/dropped-client-connects-quietly.md), [O159](optimizations.md#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds) and O156's evicted arms and driver, which add six, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-06, ws10), 3,058 passing and one failing under its load on its own claim of fairness, changed in the same change ([Tests That Fail Under Load](flaky-tests.md#left-the-page))~~ ~~**3,076 tests** since [F132](../features/whole-partitions-in-answers.md), which adds seventeen and one ignored, counted by a workspace run (the same command, 2026-11-06, ws11), 3,072 passing and four failing under its load, each passing again at three threads, one an Outcome failure filed as [369](#369-an_empty_group_moves_off_a_failed_device_without_a_slot-found-a-position-missed-among-its-puts-after-the-moves-under-load) ([Tests That Fail Under Load](flaky-tests.md#runs))~~ ~~**3,079 tests** since [Resolved #370](resolved/scan-partition-past-its-budget.md) and [#371](resolved/scan-page-over-dead-partitions.md), which add three, counted by a workspace run (the same command, 2026-11-07, ws12), every one passing,~~ ~~**3,081 tests** since [Resolved #372](resolved/encode-cost-relearned.md) and [#374](resolved/scan-draws-held-and-waited.md), which add two (a `shoal-core` unit test and a row in `scan_edges.rs`), counted by a workspace run (the same command, 2026-11-07, ws13, after X19), every one passing,~~ ~~**3,094 tests** since [F133](../features/bounded-records.md) and [Resolved #373](resolved/whole-record-holds.md), which add thirteen and one ignored (seven `shoal-core` unit tests and the new `bounded_records.rs`, six and the ignored timing), counted by a workspace run (the same command, 2026-11-07, ws14) at 3,090, every one passing, and four from their diff after it,~~ ~~**3,100 tests** since [F134](../features/walked-records-uncopied.md) and [Resolved #376](resolved/dead-archived-bytes-counted.md), which add six (three `shoal-core` unit tests and three in `scan_edges.rs`), counted by a workspace run (the same command, 2026-11-08, ws15), every one passing but one fixture row under load that passed again at three threads and alone,~~ ~~**3,107 tests** since [F135](../features/scan-budget-floor.md), which adds seven (five `shoal-core` unit tests and two in `scan_edges.rs`), counted by a workspace run (the same command, 2026-11-08, ws16), every one passing,~~ ~~**3,121 tests** since the scans plan's *After M23, optional* box, which adds fourteen (ten `shoal-core` unit tests, one `shoal-proto` unit test, one fixture row and two in `scan_encodes.rs`), counted by a workspace run (the same command, 2026-11-08, ws17), every one passing,~~ ~~**3,130 tests** since O155's floor and F138, which add nine (eight `shoal-core` unit tests and one fixture row), counted by a workspace run (the same command, 2026-11-08, ws18), every one passing,~~ ~~**3,128 tests** since O152 was measured and reverted, which takes two away (a `shoal-core` and a `shoal-proto` unit test), counted by a workspace run (the same command, 2026-11-09, ws19), every one passing,~~ ~~**3,129 tests** since O149's default of 40 MiB segments, which adds one (a `shoal-core` unit test), counted by a workspace run (the same command, 2026-11-09, ws20), every one passing once the configuration page wrote the segment as the default it is,~~ ~~**3,141 tests** since F139's io_uring worker cpus, which add twelve (seven `shoal-core` unit tests, `shoal`'s new `io_workers.rs` of three, one in `shoaladm` and one in `shoal-bench`'s `deploy_render.rs`), counted by a workspace run (the same command, 2026-11-10, ws21), every one passing,~~ ~~**3,203 tests**~~ ~~**3,210 tests**~~ ~~**3,224 tests**~~ ~~**3,225 tests**~~ ~~**3,235 tests**~~ ~~**3,243 tests**~~ ~~**3,244 tests**~~ ~~**3,246 tests**~~ ~~**3,248 tests**~~ ~~**3,250 tests**~~ ~~**3,251 tests**~~ ~~**3,253 tests**~~ ~~**3,256 tests**~~ ~~**3,263 tests**~~ ~~**3,271 tests**~~ ~~**3,277 tests**~~ ~~**3,284 tests**~~ ~~**3,285 tests**~~ ~~**3,290 tests**~~ ~~**3,295 tests**~~ ~~**3,296 tests**~~ ~~**3,299 tests**~~ ~~**3,301 tests**~~ ~~**3,318 tests**~~ ~~**3,320 tests**~~ ~~**3,328 tests**~~ ~~**3,333 tests**~~ ~~**3,336 tests**~~ ~~**3,343 tests**~~ ~~**3,345 tests**~~ ~~**3,362 tests**~~ ~~**3,397 tests**~~ ~~**3,400 tests**~~ ~~**3,426 tests**~~ ~~**3,427 tests**~~ ~~**3,456 tests**~~ ~~**3,460 tests**~~ ~~**3,528 tests**~~ ~~**3,530 tests**~~ ~~**3,532 tests**~~ ~~**3,538 tests**~~ ~~**3,539 tests**~~ ~~**3,542 tests**~~ ~~**3,550 tests**~~ ~~**3,558 tests**~~ ~~**3,561 tests**~~ ~~**3,566 tests**~~ ~~**3,570 tests**~~ ~~**3,572 tests**~~ ~~**3,574 tests**~~ ~~**3,578 tests**~~ ~~**3,580 tests**~~ ~~**3,583 tests**~~ ~~**3,587 tests**~~ ~~**3,592 tests**~~ ~~**3,593 tests**~~ ~~**3,597 tests**~~ ~~**3,601 tests**~~ ~~**3,603 tests**~~ ~~**3,615 tests**~~ ~~**3,620 tests**~~ ~~**3,632 tests**~~ ~~**3,634 tests**~~ ~~**3,641 tests**~~ ~~**3,647 tests**~~ ~~**3,648 tests**~~ ~~**3,650 tests**~~ ~~**3,654 tests**~~ ~~**3,659 tests**~~ ~~**3,662 tests**~~ ~~**3,665 tests**~~ ~~**3,739 tests**~~ ~~**3,741 tests**~~ ~~**3,745 tests**~~ ~~**3,757 tests**~~ ~~**3,758 tests**~~ ~~**3,759 tests**~~ ~~**3,769 tests**~~ ~~**3,773 tests**~~ ~~**3,776 tests**~~ ~~**3,777 tests**~~ ~~**3,778 tests**~~ ~~**3,780 tests**~~ ~~**3,784 tests**~~ ~~**3,785 tests**~~ ~~**3,789 tests**~~ ~~**3,796 tests**~~ ~~**3,797 tests**~~ ~~**3,799 tests**~~ ~~**3,803 tests**~~ ~~**3,805 tests**~~ ~~**3,810 tests**~~ ~~**3,812 tests**~~ ~~**3,821 tests**~~ ~~**3,824 tests**~~ ~~**3,826 tests**~~ ~~**3,830 tests**~~ ~~**3,837 tests**~~ ~~**3,838 tests**~~ ~~**3,840 tests**~~ ~~**3,843 tests**~~ ~~**3,848 tests**~~ ~~**3,853 tests**~~ ~~**3,855 tests**~~ ~~**3,862 tests**~~ ~~**3,864 tests**~~ ~~**3,873 tests**~~ ~~**3,874 tests**~~ ~~**3,885 tests**~~ ~~**3,886 tests**~~ ~~**3,887 tests**~~ ~~**3,890 tests**~~ ~~**3,894 tests**~~ ~~**3,897 tests**~~ ~~**3,902 tests**~~ ~~**3,906 tests**~~ ~~**3,909 tests**~~ ~~**3,911 tests**~~ ~~**3,915 tests**~~ ~~**3,918 tests**~~ ~~**3,930 tests**~~ ~~**3,933 tests**~~ ~~**3,938 tests**~~ ~~**3,946 tests**~~ ~~**3,950 tests**~~ ~~**3,951 tests**~~ ~~**3,953 tests**~~ ~~**3,955 tests**~~ ~~**3,956 tests**~~ ~~**3,980 tests**~~ ~~**3,993 tests**~~ ~~**4,001 tests**~~ ~~**4,003 tests**~~ ~~**4,008 tests**~~ ~~**4,018 tests**~~ ~~**4,027 tests**~~ ~~**4,038 tests**~~ ~~**4,039 tests**~~ ~~**4,071 tests**~~ ~~**4,074 tests**~~ ~~**4,077 tests**~~ ~~**4,080 tests**~~ ~~**4,082 tests**~~ ~~**4,088 tests**~~ ~~**4,090 tests**~~ ~~**4,091 tests**~~ ~~**4,096 tests**~~ ~~**4,098 tests**~~ ~~**4,105 tests**~~ ~~**4,109 tests**~~ ~~**4,117 tests**~~ ~~**5,023 tests**~~ **5,034 tests** since [F198](../features/pool-write-policy.md) (2026-12-30), a pool's write policy and bindings beyond buckets, eleven more: five in `shoal-proto`'s unit tests (`pools`), two in `shoal-core`'s (`control::types`, `meta`), three in `objects.rs` and one in `cluster_fixture.rs`, counted by its workspace run (2026-12-30, F198, europa's tmdb node held 07:10:13 to 08:04:25: 5,032 passed, 73 ignored, and 2 failed: `object_acceptance_tables_name_real_tests_and_valid_gates`, on F198's own rows in S4's acceptance table, moved out in the same change and passing after, and `learner_never_counts_before_configuration_commit` under its load, passing alone three times in three and filed as [item 571](known-issues.md#571-a-write-answered-unknown-under-a-held-move-never-read-back-once-healed-in-one-workspace-run)); 5,023 since base-merge (2026-12-30), ShoalCtlImprovements' commits squashed into eleven, renumbered and put onto ScanSupport as FileSystemSupport ([rolling compatibility](../features/rolling-compatibility.md#clusters-activated-before-the-branches-met)): ScanSupport's 4,117 and ShoalCtlImprovements' last, 4,766, less the 3,864 both held at `86a58ca8`, and one more in `shoal-proto`'s unit tests (`every_wire_version_gates_one_thing`), which make 5,020, three short of what its workspace run counted, a difference not traced (ShoalCtlImprovements' last counts were taken from its diffs, not by a run), counted by its workspace run (2026-12-30, base-merge, europa's tmdb node held: 4,996 passed, 73 ignored, and 27 failed: 26 of `shoalctl`'s, whose status bar the merge gave the tab's latency level and whose overlay its `Space L`, fixed in the same change, and `a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver`, passing alone after three times in three ([Tests That Fail Under Load](flaky-tests.md#single-failures))); 4,117 tests since [Resolved #537](resolved/standard-scans-granted.md), Standard on a whole scan, a listing or an aggregate granted by `standard`: two more in `shoal-proto`'s unit tests in `grants` (`all_never_includes_standard`, `a_level_above_its_kinds_default_takes_its_grant`) and one doctest (`Privileges::needed_for`'s), one in `shoal-core`'s in `server::control::types` (`a_standard_grant_is_refused_at_apply_below_its_wire_version`), and one each in `scans.rs` (`a_standard_scan_needs_its_grant`), `listings.rs` (`a_standard_listing_needs_its_grant`), `levels.rs` (`an_ungranted_standard_scan_page_waits_at_bulk`) and `cluster_fixture.rs` (`standard_is_grantable_only_after_activation`), counted by its workspace run (2026-12-29, I537, europa's tmdb node running: 4,116 passed and `bulk_pages_waiting_on_floors_never_shed_a_standard_page` failed, its principal naming Standard on a whole scan without `standard`, which the fix refuses; granted it, the row passed alone); 4,109 tests since [Resolved #547](resolved/log-io-held-by-a-burst.md), a write's log I/O polled within the loop's budget: one more in `shoal-core`'s unit tests (`conf::tests::a_loop_poll_budget_is_read_and_zero_refused`), one more in `levels.rs` (`a_writes_answer_is_not_held_behind_the_burst_it_came_before`) and its `a_critical_writes_answer_is_not_held_behind_the_standard_queue` no longer ignored, counted by its workspace run (2026-12-29, I547: 4,107 passed, and `an_overloaded_group_sheds_rather_than_timing_out` failed on the fix's own timing, failing alone three times in three and passing at `loop_poll_budget: null`, which it runs at since), and one more in `cluster_fixture.rs` added after it (`an_overloaded_group_answers_every_write_by_name_at_the_loops_budget`, the same flood at the default budget); 4,105 tests since [Resolved #541](resolved/root-media-unread.md), a root's media read through its mount or warned of: four more in `shoal-core`'s unit tests, in `devices::probe` (`a_path_is_under_its_longest_mount`, `an_anonymous_volumes_drive_is_its_mount_sources`), `scans` (`a_root_whose_media_the_probe_cannot_read_is_warned_of`) and `devices::claim` (`a_device_whose_media_is_guessed_is_warned_so`), and three in `shoaladm`'s, in `deploy::inventory` (`a_roots_media_comes_with_its_directory`), `deploy::render` (`a_roots_media_is_rendered`) and `wizard::form` (`the_wizard_keeps_a_roots_media`), counted by its workspace run (2026-12-29, I541: 4,104 passed and item 501's row failed, passing alone after three times in three); 4,098 tests since [Resolved #540](resolved/grants-refused-below-their-wire.md), a grant naming a privilege its wire holds out refused whole: one more in `shoal-proto`'s unit tests in `grants` (`a_grant_naming_a_privilege_its_wire_holds_out_is_refused_whole`) and one doctest (`Privileges::committed_at`'s), counted by its workspace run (2026-12-29, I540: 4,097 passed and item 501's row failed, failing alone after three times in three); 4,096 tests since [Resolved #538](resolved/critical-judged-by-table.md), Critical judged by what a message names: three more in `levels.rs` (`a_critical_get_of_a_table_without_its_grant_waits_as_standard`, `a_critical_grant_made_after_the_hello_is_seen_at_the_next_message`, `a_revoke_ends_a_critical_connection_at_its_next_frame`), one in `framing.rs` (`a_critical_connection_carries_critical_bundles_alone`) and one in `shoal-core`'s unit tests in `authorize` (`critical_reach_counts_the_declared_tables_alone`), counted by its workspace run (2026-12-29, I538: 4,095 passed and item 501's row failed, failing alone after once in three); 4,091 tests since [Resolved #509](resolved/level-byte-past-the-three-levels.md), a level byte past the three levels read as none: one more in `shoal-proto`'s unit tests in `levels` (`every_byte_past_the_three_levels_reads_as_none`), counted from its diff and run with its binary (2026-12-29: `shoal-proto`'s lib suite 525 passed and 3 ignored); 4,090 tests since [Resolved #506](resolved/tombstones-swept-under-a-read.md), a delete merged under a read in flight: two more in `piece_merges.rs` (`a_delete_merged_into_pieces_holds_across_a_restart`, `a_read_looked_up_before_a_merge_lands_under_the_deletes_it_merged`), counted by its workspace run (2026-12-28, I506 in [flaky tests](flaky-tests.md#runs): 4,089 passed, one failed, 68 ignored; the one is item 501's row, failing alone two times in three as before the change, and O227's row, item 506's, passed on the Optane's XFS); 4,088 tests since [Resolved #503](resolved/standalone-table-fingerprints.md), a standalone node judges the row types its archives were written as: six more, four in `shoal-core`'s unit tests in `server::meta` (`a_fresh_record_takes_every_served_table`, `a_changed_table_is_refused_by_name_and_the_record_kept`, `an_appended_table_is_added_and_a_dropped_one_kept`, `a_marker_with_no_record_reads_as_none_and_adopts`) and two in `storage_meta.rs` (`a_changed_row_is_refused_and_its_writer_starts_again`, `an_appended_table_starts_and_is_recorded`), counted by its workspace run (2026-12-28, I503 in [flaky tests](flaky-tests.md#runs): 4,085 passed, three failed, 68 ignored; the three are item 497's row, passing alone after three times in three, item 506's, which fails every time on the Optane's XFS, and `no_bare_kanal_receive_is_raced`, which item 502's test fails at HEAD, filed and fixed as [item 550](resolved/discarded-std-receive-read-as-kept.md)); 4,082 tests since [Resolved #502](resolved/map-kept-past-a-full-mailbox.md), a map install kept past a full mailbox: two more in `shoal-core`'s unit tests in `server::objects::lane` (`a_map_installed_while_an_executors_mailbox_is_full_is_the_one_it_dials_by`, `the_newest_map_keeps_only_a_map_as_new_or_newer`), counted from its diff and run with its binary (2026-12-28: `shoal-core`'s lib suite 1,037 passed, none failed, 3 ignored); 4,080 tests since [Resolved #494](resolved/handback-waits-for-apply.md), a lead handed back only to a member that has applied: three more, two in `shoal-core`'s unit tests in `server::shard::groups` (`a_copy_still_applying_may_not_lead`, `an_unanswered_may_lead_keeps_the_lead`) and one in `cluster_fixture.rs` (`a_lead_is_handed_back_only_once_its_member_has_applied`), counted by its workspace run (2026-12-28, I494: 4,079 passed and one failed, 68 ignored), whose one failure was item 506's row on the Optane's XFS, failing alone after it ([flaky tests](flaky-tests.md)); 4,077 tests since [Resolved #549](resolved/device-gate-by-drive.md), a solid state device's gate kept by the drive under its volume: three more in `shoal-core`'s unit tests, two in `server::scans` (`two_volumes_of_one_drive_share_its_gate`, `roots_on_volumes_of_one_drive_name_one_media`) and one in `server::devices::probe` (`a_volumes_drive_is_the_whole_disk_under_it`), counted by its workspace run (2026-12-28, I549: 4,072 passed and five failed, 68 ignored). Three of the failures were its own: two rows of `ordered_pages.rs` and one of `tablet_walk.rs` looked a root's pace up by its filesystem's device, which on the Optane's XFS is a partition of its drive; looked up by the drive, as the node keys them, they pass on btrfs and on the Optane. The other two were item 506's row on the Optane's XFS and `an_object_attempt_that_makes_no_progress_gives_up`, which passed alone ([flaky tests](flaky-tests.md)); 4,074 since [Resolved #548](resolved/empty-pool-scrub-served.md), a scrub of a pool with nothing placed served at once: three more, one each in `shoal-proto`'s unit tests (`scrub`'s `a_scrub_of_a_pool_with_nothing_placed_is_served_at_once`), `shoaladm`'s (`cluster::actions`'s `a_scrub_of_a_pool_with_nothing_placed_is_followed_as_served`) and `cluster_fixture.rs` (`a_scrub_of_a_pool_with_nothing_placed_is_served_at_once`), counted from its diff after `cargo check --workspace --all-targets` and run with their binaries (2026-12-28), with no workspace run, as decided with the user; 4,071 since [M40's review](resolved/cancel-bounded-at-arrival.md) ([Resolved #511 to #536 and #546](resolved-issues.md)): thirty-two more and one ignored, eighteen in `shoal-core`'s unit tests (one, `server::cancel`'s, added after the run with the forward's fix), one in `shoal-proto`'s, two in `shoaladm`'s and eleven in `shoal`'s integration binaries, counted by its workspace run (2026-12-27, m40-review: 4,067 passed and three failed, item 506's row on the Optane's XFS, item 501's row, and F75's `a_cancel_follows_a_forward_to_the_node_that_holds_it`, which the review's first fix broke and its second mended, passing alone after; 68 ignored); 4,039 since [F181](../features/latency-levels-latency-ring.md), a Critical read's completion on the latency ring: one more, in `shoal-core`'s unit tests, counted by its workspace run (2026-12-27, F181: 4,037 passed and two failed, item 506's row on the Optane's XFS and `certificate_rotation_binds_identity`, a setup write refused while its group elected, passing alone after; 67 ignored); 4,038 since [F180](../features/bench-latency-levels.md), the bench's levels and a node's figures by level: eleven more, three in `shoal-core`'s unit tests, one in `shoal-proto`'s, four in `shoal-loadgen`'s, one in `shoaladm`'s and two in `bench-dataset`'s `stats.rs`, counted by its workspace run (2026-12-26, F180: 4,036 passed and two failed, item 506's row on the Optane's XFS and `an_encode_step_ends_once_its_rows_have_held_the_loop`, an encode step past 100 µs on its own cpu under the load, passing alone after five times in five; 67 ignored); 4,027 since [F179](../features/latency-levels-in-the-object-store.md), the object store's executors by level: nine more, four in `shoal-core`'s unit tests, one in `shoal-proto`'s and four in `device_store.rs`, counted by its workspace run (2026-12-26, F179: 4,025 passed and two failed, item 497's row, passing alone after five times in five, and item 506's on the Optane's XFS; 67 ignored); 4,018 since [F178](../features/latency-levels-places-and-budget.md), a shard's scan places and its scan budget by level: ten more, eight in `shoal-core`'s unit tests, one in `scans.rs` and a doc test in `shoal-proto`'s `levels`, counted by its workspace run (2026-12-26, F178: 4,017 passed and one failed, item 506's on the Optane's XFS; 67 ignored); 4,008 since [F177](../features/latency-levels-at-a-link.md), a link's levels: five more, two in `shoal-proto`'s unit tests, two in `shoal-core`'s and one in `scan_link_pace.rs`, counted by its workspace run (2026-12-26, F177: 4,006 passed and two failed, item 501's row, failing alone after five times in nine, and item 506's on the Optane's XFS; 67 ignored); 4,003 since [F176](../features/latency-levels-io-priority.md), each SQE's I/O priority by level: two more in `shoal-core`'s unit tests, counted by its workspace run (2026-12-26, F176: 4,001 passed and two failed, a scan's killed-copy row on its twins' arrangement, passing alone after, and item 506's on the Optane's XFS; 67 ignored); 4,001 since [F175](../features/latency-levels-at-a-device.md), a device's gate by level: eight more, six in `shoal-core`'s unit tests and two in `scan_admission.rs`, counted by its workspace run (2026-12-26, F175: 3,999 passed and two failed, an ordered page's pacing row on an expectation F175 made stale, corrected, and item 506's on the Optane's XFS; 67 ignored); 3,993 since [F174](../features/latency-levels-in-the-shard.md), a shard's loop and its tasks by level: thirteen more and one ignored, nine in `shoal-core`'s unit tests, one in `shoal-proto`'s and three and one ignored in the new `levels.rs`, counted by its workspace run (2026-12-26, M40: 3,989 passed and four failed, item 501's row passing alone after two times in three, item 506's on the Optane's XFS, and two completion expectations F173 made stale, corrected; 67 ignored), which also counted F173's twenty-four; 3,980 since [F173](../features/latency-levels-on-the-wire.md), a request's latency level on the wire and in the client: twenty-four more, sixteen in `shoal-proto` (twelve unit tests, two in `protocol::tests`, one each in `protocol::peer::tests`, `protocol::scan::frame_tests`, `protocol::object`, `queries::parser::tests` and `parser::complete::tests`, two in `grants` and three in the new `levels`, and four doctests, `Privileges::held_below`'s, `Privileges::admits`'s, `parser::latency_prefix`'s and `LatencyLevel`'s), one in `shoal-core`'s unit tests (`control::types`'s `a_critical_grant_is_refused_at_apply_below_its_wire_version`), two in `shoal-client`'s (`client::scans`), one each in `authorization.rs`, `scans.rs` and `listings.rs`, and two in `cluster_fixture.rs` (`critical_is_grantable_only_after_activation`, and `a_node_before_levels_runs_a_named_one_at_its_default`, which runs against a build before levels only when `SHOAL_PREVIOUS_TEST_BINARY` names one), and one more ignored, `At`'s doc example. Counted from its diff and run with its binaries (2026-12-25, at `22eb36f6` with the change uncommitted): `shoal-proto` whole, `shoal-client`'s unit tests, the control row, the three integration rows, and the fixture's two rows beside `rolling_upgrade_from_previous_binary` against a build at `22eb36f6`, every one passing. No whole workspace run counted it: one in `/optane/shoal-target`, europa's tmdb node stopped, passed all 500 tests of the 32 binaries it reached, `cluster_fixture.rs` among them (344 passed, 2 ignored, 659 s), and was stopped when another session's lab unit started on europa, and a second stopped itself a minute in for the same reason; 3,956 since [O234](optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation), a string filter's lookup passing over a row of a length none of its values has: one more in `shoal-proto`'s unit tests, `filters`'s `a_lookup_knows_its_values_lengths`, and two more ignored, `filters`'s `what_a_resident_lookup_costs` and `scan_cpu`'s `what_a_title_lookup_costs`, counted by its workspace run (2026-12-24, O234, at `df25f986` with its docs uncommitted, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 52 min with its build): 3,954 passing and two failing, 65 ignored. One is `a_routed_clients_strong_reads_follow_a_lead_moved_back`, *no routed write hopped, so the client was told of no leader to keep*, its second run, passing alone three times in three after and filed as item 507; the other is O227's `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`, item 506's, which fails every time on the Optane's XFS; 3,955 since [O233](optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition), a parked get sharing its filter and keeping its lookup: two more in `shoal-core`'s unit tests and one more ignored, `scan_cpu`'s `what_a_parked_get_costs`, counted by its workspace run (2026-12-24, O233, at `085e402d` with its docs uncommitted, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 51 min with its build): 3,953 passing and two failing, 63 ignored. One is item 501's `a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired`, passing alone three times in three after; the other is O227's `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`, item 506's, which fails every time on the Optane's XFS; 3,953 since [O231](optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow), a count's walk folding each partition it counts as a running count: two more in `shoal-core`'s unit tests, counted by its workspace run (2026-12-24, O231, at `9f83a701` with its docs uncommitted, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 52 min with its build): 3,952 passing and one failing, 62 ignored, O227's `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`, item 506's, which fails every time on the Optane's XFS; 3,951 since [Resolved #492](resolved/replayed-deletes-left-resident.md), a sorted partition its marking's sweep leaves with no row dropped at the marking: one more, `scan_aggregates`'s `a_sorted_partition_whose_deletes_a_start_replayed_is_evicted`, counted by its workspace run (2026-12-24, I492, at `d2902e63` with its change uncommitted, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 52 min with its build): 3,949 passing and two failing, 62 ignored. One is `migration_resumes_after_each_phase_failure`, *node 0 did not answer "DIGEST Note" within 30s* in its control leader's rounds, passing alone three times in three after; the other is O227's `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`, [item 506](#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs)'s, which fails every time on the Optane's XFS ([Tests That Fail Under Load](flaky-tests.md#runs)); 3,950 since [O230](optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps), a page in rows' chunk roots kept by their shard's thread: four more in `shoal-core`'s unit tests, three in `tables::walk::kept_roots` (`a_root_dropped_on_another_thread_goes_home`, `a_home_keeps_roots_within_its_bounds`, `a_root_takes_the_smallest_kept_room_that_holds_it`) and one in `tables::walk::rows` (`a_chunk_of_rows_held_out_of_line_is_written_into_kept_room_and_never_grown`), `a_warmed_chunk_allocates_only_its_root` renamed `a_warmed_chunk_allocates_nothing`, counted by its workspace run (2026-12-24, O230, at `10289338` with its docs uncommitted, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 52 min with its build): 3,948 passing and two failing, 62 ignored. One is item 501's row, `a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired` (*left: 1, right: 0* at `cluster_fixture.rs:25788`), passing alone three times in three after; the other is O227's `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`, [item 506](known-issues.md#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs)'s, which fails every time on the Optane's XFS ([Tests That Fail Under Load](flaky-tests.md#runs)); 3,946 since [F172](../features/scrub-shortfall.md), a scrub's figures saying what its passes passed over: eight more, three in `shoal-proto`'s unit tests (`a_scrubs_steps_count_what_they_passed_over` and `a_step_that_counts_is_a_tag_of_its_own` in `placement_state`, `figures_count_groups_judged_short_and_passes_that_did_not_count` in `scrub`), two in `shoal-core`'s (`the_sidecar_carries_each_groups_scrub_shortfall` in `wal`, `a_snapshot_carries_the_scrub_shortfall_in_a_section_of_its_own` in `replication::snapshot`), one in `shoaladm`'s (`a_scrub_served_short_of_a_holder_is_followed_as_served_and_says_so` in `cluster::actions`) and two in `cluster_fixture.rs` (`a_scrub_served_short_of_a_holder_says_so_until_a_pass_reaches_it`, `a_scrub_pass_before_wire_29_does_not_count_what_it_passed_over`), counted by its workspace run (2026-12-23, F172, on its tree over `74a675f7`, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 52 min with its build): 3,945 passing and one failing, 62 ignored. The failure is again O227's `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy` (`piece_merges.rs:467`), [item 506](#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs)'s, which fails every time on the Optane's XFS. 3,938 tests since [Resolved #491](resolved/scrub-served-by-every-group.md), a scrub served only once every stripe group the map places is counted once: five more, three in `shoal-proto`'s unit tests (`a_scrub_is_served_only_once_every_placed_group_is_counted_once`, `group_tallies_add_up_wrapping` and `taking_cursors_keeps_the_counters` in `scrub`), one in `shoal-core`'s (`a_buckets_stripe_table_is_the_one_it_generated` in `control::types`) and one in `cluster_fixture.rs` (`a_scrubs_end_is_not_read_from_one_members_groups`), counted by its workspace run (2026-12-23, I491, on its tree over `5faee52d`, in `/optane/shoal-target`, europa's tmdb node running, 186 binaries, 52 min with its build): 3,937 passing and one failing, 62 ignored. The failure is again O227's `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy` (`piece_merges.rs:467`), [item 506](#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs)'s, which fails every time on the Optane's XFS. 3,933 tests since [O228](optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each), a get of a partition in pieces under a fragment decoded and folded by its loader a record a step: three more, one in `shoal-core`'s unit tests (`fragments_folded_one_at_a_time_count_what_a_fold_does` in `tables::partitions`) and two in `piece_merges.rs`, counted by its workspace run (2026-12-23, O228, at `edd38261`, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 51 min with its build): 3,932 passing and one failing, 62 ignored. The failure is O227's `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`, [item 506](#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs)'s, which fails every time on the Optane's XFS. 3,930 since [O227](optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call) and [O229](optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop), a write into a partition held in place decoded by its loader a piece a step and an evicted loaded partition's tree freed a piece a poll: twelve more, three in `shoal-core`'s unit tests (`a_queued_tree_is_freed_a_piece_a_poll` and `a_tree_is_freed_where_it_is_unless_freeing_is_on` in `server::memory`, `a_held_archive_checked_again_is_the_same_archive` in `tables::partitions`), one in `shoal-proto`'s (`a_freed_tree_is_counted_apart_from_evictions` in `protocol::stats`), seven in `piece_merges.rs` and one in `row_bound.rs` ([Resolved #504](resolved/apply-reads-left-unlisted.md)), counted by their workspace run (2026-12-23, O227, at `92da16c4`, in `/optane/shoal-target`, europa's tmdb node stopped, 194 results, 51 min with its build): 3,928 passing and two failing, 62 ignored. One failure is item 501's row, already on [the flaky tests page](flaky-tests.md). The other is O227's own `writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`, filed at once as [item 506](#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs): a delete lost across a restart on the Optane's XFS, from before O227. 3,918 since [O226](optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release), a narrowing of a query's names found by a search: three more in `shoal-proto`'s unit tests, `narrowing_reads_only_the_names_of_the_identities_kept`, `narrowing_keeps_what_a_scan_of_every_name_kept` and `a_gallop_finds_where_a_prefix_ends` in `shared::key_names`, counted by its workspace run (2026-12-23, O226, at its commit `c12896de`, in `/optane/shoal-target`, europa's tmdb node stopped, 194 results, 49 min with its build): 3,916 passing and two failing, 62 ignored, each failure a row already on [the flaky tests page](flaky-tests.md) (items 497 and 501); 3,915 since [O225](optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step), a walk's record its checksum verified read with no validation: three more in `shoal-core`'s unit tests, `a_part_within_another_gives_it_back` in `server::step_clock` (a long poll's validation a part of its own, at `fc1fb7fc`), `a_verified_record_is_read_unvalidated` in `tables::partitions` and `a_format_2_shared_read_is_verified` in `tables::storage::fs`, and one in `piece_merges.rs`, `a_pass_holds_a_record_from_before_checksums_to_its_type`, counted by its workspace run (2026-12-22, O225, at its commit `4f3ef30f`, in `/optane/shoal-target`, europa's tmdb node stopped, 194 results, 49 min with its build): 3,915 passing and none failing, 62 ignored; 3,911 since [O223](optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll), a step between a client page's cut and its look: one more in `shoal-core`'s unit tests, `a_step_between_parts_reads_its_clock` in `server::steps`, and one in `scan_encodes.rs`, `a_pages_cut_and_its_look_take_two_polls`, counted by its workspace run (2026-12-22, O223, at its commit `accb3f7a`, in `/optane/shoal-target`, europa's tmdb node stopped, 186 results, 49 min with its build): 3,911 passing and none failing, 62 ignored; 3,909 since [O224](optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short), a scan's poll ended by its own budget: three more in `shoal-core`'s unit tests, `a_scan_step_ends_its_poll_by_its_budget` and `a_run_of_offers_ends_its_poll_by_its_budget` in `server::steps` and `a_scans_poll_budget_reads_as_a_duration_or_none` in `server::conf`, counted by its workspace run (2026-12-22, O224, on the lever's tree, committed unchanged as `22e9d4c6`, in `/optane/shoal-target`, europa's tmdb node stopped, 194 results, 49 min with its build): 3,909 passing and none failing, 62 ignored; 3,906 since [O222](optimizations.md#o222-one-step-of-each-hand-off-holds-a-zen1-shards-loop-past-a-quarter-of-a-millisecond), a hand-off's frame lists kept by their shard's thread: four more in `shoal-core`'s unit tests, `a_lists_pushes_reach_a_region_first_only_once` and `a_hand_offs_list_comes_from_its_threads_room` in `server::shard::handoff`, and `a_frame_list_is_kept_by_its_thread_within_its_bounds` and `a_handed_list_goes_back_once_every_holder_let_go` in `server::wal::kept`, counted by its workspace run (2026-12-21, O222, at the lever's commit `6bc2a096`, in `/optane/shoal-target`, europa's tmdb node stopped, 186 results, 49 min with its build): 3,906 passing and none failing, 62 ignored; 3,902 since [Resolved #489](resolved/full-control-channel-read-as-sent.md), a shard's control requests judged by `Ok(true)`: five more in `shoal-core`'s unit tests, `kanal_drops_a_send_to_a_full_channel`, `a_proposal_the_full_control_channel_refused_is_answered_busy` and `every_control_request_is_offered` in `server::control::plane`, `a_report_the_full_control_channel_refused_is_sent_on_the_next_round` in `server::shard::groups` and `a_busy_control_thread_answers_an_admin_call_shedding` in `server::shard`, counted by its workspace run (2026-12-21, I489, at the fix's commit `b1e00d2f`, in `/optane/shoal-target`, europa's tmdb node stopped, 186 results, 49 min with its build): 3,901 passing and one failing, `shoal-channel`'s `no_bare_kanal_receive_is_raced`, which read the new proposal test's blocking `answer.recv()` handed to `matches!` as a receive kept rather than awaited: the change's own, its test reading the answer with `try_recv` since, after which the scan and the five passed; 62 ignored; 3,897 since [Resolved #488](resolved/scan-cost-unlearned-past-a-wake.md), a wake judged by its time: three more, `a_cost_learned_too_high_is_unlearned_by_reads_the_pace_spaces_apart`, `a_wake_answered_slower_than_its_cost_teaches_nothing` and `a_wake_answered_awake_teaches_the_reads_beside_it` in `shoal-core`'s `scans`, counted by its workspace run (2026-12-21, I488, at the fix's commit `28aff692`, in `/optane/shoal-target`, europa's tmdb node stopped, 186 results, 49 min with its build): 3,896 passing and one failing, `a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired`'s *left: 1, right: 0*, the old leader's own count of copies quarantined after the map lifted its quarantine, filed at once as [item 501](#501-a-leader-that-lost-an-archive-still-counts-a-copy-quarantined-just-after-the-map-lifts-its-quarantine-under-the-workspaces-load) and passing alone after three times in three ([Tests That Fail Under Load](flaky-tests.md#single-failures)); 62 ignored; 3,894 since [Resolved #487](resolved/ordered-index-steps-held-to-their-time.md), an ordered read's index steps held to their time: four more, `a_range_held_to_its_time_stops_past_its_fewest_keys_and_resumes` and `a_page_read_into_a_full_cache_makes_no_buffer` in `shoal-core`'s `order_index`, `a_full_chunks_root_is_a_quarter_of_a_steps` in its `tables::walk::ordered` and `an_index_steps_range_stops_at_its_time` in `ordered_steps.rs`, counted by its workspace run (2026-12-20, I487, at the fix's commit `8919b4d0`, in `/optane/shoal-target`, europa's tmdb node stopped, 194 results, 51 min with its build): 3,893 passing and one failing, `an_aggregate_survives_a_copy_killed_under_a_page`'s *the aggregate ended before any page of it reached node one*, passing alone after three times in three ([Tests That Fail Under Load](flaky-tests.md#single-failures)); 62 ignored; 3,890 since [Resolved #486](resolved/ordered-range-merged-over-its-maps.md), an ordered range's copy merged over its maps: three more, `a_ranges_copy_over_many_maps_is_held_to_what_it_can_answer` and `a_range_over_many_maps_answers_the_newest_of_each_key` in `shoal-core`'s `order_index` and `a_maps_bounds_are_its_least_and_greatest_held_in_place_or_not` in its `order_index::delta`, counted by its workspace run (2026-12-20, I486, at the fix's commit `975a0d90`, before its lone map's path, which adds no test, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 48 min with its build): 3,889 passing and one failing, [item 497](#497-a-listing-or-scan-of-a-cluster-below-its-wire-version-waits-out-its-patience-before-it-is-refused-and-under-load-ends-timeout)'s row, its second failure, passing alone after (62.4 s); 62 ignored; 3,887 since [Resolved #485](resolved/merge-quarantine-waited-by-its-count.md) and [#496](resolved/unreadable-copy-installed-whatever-its-digest.md), a merge's unreadable copy installed whatever its digest: one more, `a_copy_held_unreadable_is_installed_whatever_its_digest` in `shoal-core`'s `shard::repair`, counted by three workspace runs back to back (2026-12-20, I485a to I485c, at this change's code, in `/optane/shoal-target`, europa's tmdb node stopped, 186 binaries, 43 to 48 min each with its build): the first 3,886 passing and one failing, [item 497](#497-a-listing-or-scan-of-a-cluster-below-its-wire-version-waits-out-its-patience-before-it-is-refused-and-under-load-ends-timeout)'s row, the other two every one passing; 62 ignored; 3,886 since [O221](optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry)'s retries to a cut member sent with no entries: one more, `a_cut_member_is_sent_no_entries_until_it_answers` in `cluster_fixture.rs`, the workspace run of 2026-12-20 at this change's code, in `/optane/shoal-target`, europa's tmdb node running, 186 binaries, every one passing, 49 min with its build; 62 ignored; 3,885 since [O220](optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)'s place queue bound by how fast it drains: three more, two in `shoal-core`'s `shard::walk` and one in `scans.rs`, with the eight of [O219](optimizations.md#o219-a-threads-purge-spends-from-a-budget) and [O215](optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard) this line had not followed, which [test-coverage.md](test-coverage.md) counts (the workspace run of 2026-12-20 at `b88f5411`'s code, in `/optane/shoal-target`, 186 binaries, every one passing, 48 min with its build; 62 ignored); 3,874 since [O214](optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)'s last settle polls attributed, a merge's filter zeroed in steps: one more in `shoal-core`'s unit tests, `a_filter_zeroed_in_steps_is_the_filter_made_whole` in `fs::index::bloom` (the workspace run of 2026-12-18 at `1e649f69`'s code, in `/optane/shoal-target`, 185 binaries, every one passing, 48 min with its build; 62 ignored); 3,873 since [O214](optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll), a map commit's delta and footer taken out in steps: nine more in `shoal-core`'s unit tests, `a_paged_run_opens_to_the_run_its_writer_built`, `a_whole_run_is_the_bytes_it_always_was`, `a_paged_runs_flipped_block_is_refused` and `a_paged_section_past_its_footer_is_refused` in `fs::index::run`, `a_map_of_whole_and_paged_runs_answers_every_key` and `a_stage_in_steps_loses_no_change_and_hides_none` in `fs::index`, `a_map_pages_its_footers_only_once_its_gate_allows` in `fs::map`, `a_filter_is_put_back_from_its_parts` in `fs::index::bloom` and `a_polls_longest_item_names_the_steps_it_ran_between` in `faults` (the workspace run of 2026-12-18 after O214's record, at `86e4f413`, in `/optane/shoal-target`, 185 binaries, 3,872 passing and one failing under its load, [item 490](resolved/move-held-at-its-third-phase.md)'s row at its later assertion, passing alone after three times in three, 49 min with its build; 62 ignored); 3,864 since [O213](../future-work/scans/deal-in-runs.md), a cluster scan's tablets dealt to lanes in runs: two more, `every_tablet_is_dealt_once_in_runs_along_its_members_next` in `shoal-proto`'s `scan_lanes` and `a_members_lane_holds_runs_of_its_slots_tablets_in_key_order` in `shoal-client`'s `scans::cluster` (the workspace run of 2026-12-17 after O213's harness commit, at `9a6c71d7`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,862 since [F171](../features/bench-get-pass-and-event-repeat.md), the bench's get pass through each member and its repeated scan event: seven more, `a_spec_naming_no_get_pass_or_repeat_keeps_its_digest` in `shoal-loadgen`'s `spec` and `a_get_pass_gets_every_described_object_through_each_endpoint` in its `objects`, `the_get_buckets_flag_names_buckets_got_before_the_arms` and `the_event_repeat_flag_repeats_the_scan_event` in `shoaladm`'s `bench::args`, and in `bench-dataset` `a_get_pass_run_gets_every_described_object_and_puts_none` and `a_get_pass_leaves_every_listed_row_resident` in `objects.rs` and `a_repeated_scan_event_lists_twice_inside_one_during_window` in `scans.rs` (the workspace run of 2026-12-17 after o190-beside-the-cell's commits, at `15039229`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,855 since [O212](optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice), a page's polls counted by their wall: two more, `a_polls_wall_counts_what_its_thread_slept` in `shoal-core`'s `step_clock` and `a_pages_polls_are_counted_by_their_wall_unless_asked` in `scan_encodes.rs` (the workspace run of 2026-12-17 at its commit, `4f88c389`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,853 since [Resolved #483](resolved/upgrade-judged-against-the-others.md), an upgrade's wait judging a restarted node against the other members: four more, `a_node_with_no_lag_of_its_own_behind_the_others_is_not_caught_up` and `the_wait_moves_on_after_two_polls_in_a_row_at_none` in `shoaladm`'s `deploy::upgrade`, and `a_judge_reads_the_node_against_the_poll_before` and `a_node_whose_groups_live_on_it_alone_is_judged_with_no_other_read` in its `cluster::catchup` (the workspace run of 2026-12-17 after its commits, at `279a82f4`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,849 since [Resolved #482](resolved/updates-judged-in-turn.md), two standalone updates of one row judged in turn: one more, `updates_of_one_row_in_flight_together_are_judged_in_turn` in `row_bound.rs` (the workspace run of 2026-12-17 at its commit, `fb02977b`, in `/optane/shoal-target`, 185 binaries, every one passing but the fixture's `permanent_quorum_loss_requires_explicit_recovery`, which passed alone after three times in three ([Tests That Fail Under Load](flaky-tests.md)), its binaries' own time 43 min; 62 ignored); 3,848 since [Resolved #481](resolved/fragment-row-held-once.md), a lone row in a fragment handed out where it lies and a fold's room that falls back past the budget: five more, `a_fold_room_falls_back_to_its_least_only_past_the_budget` and `a_fold_room_keeps_a_fragment_it_hands_out` in `shoal-core`'s `tables::walk`, `a_lone_row_in_a_fragment_past_half_the_budget_is_served` and `a_fragment_of_many_rows_past_the_budget_is_refused_by_name` in `scan_edges.rs` and `a_lone_row_in_a_fragment_is_served_on_split_pages` in `scan_pages.rs` (the workspace run of 2026-12-15 at its commit, `6becf285`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,843 since [O210](optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive), a sorted partition started whole where the archive map rules its key out: three more, `fresh_sorted_partitions_walk_from_memory_once_merged` and its scan twin in `shoal`'s `tablet_walk.rs` and `a_partition_written_fresh_is_never_looked_up` in `disk_lookups.rs` (the workspace run of 2026-12-15 at O210's record commit, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 42 min; 62 ignored); 3,840 since [O209](optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets), a cluster stream's batch taken nearest in key order: two more, `a_streams_page_takes_its_lanes_tablets_nearest_in_key` and `a_stream_left_with_nothing_of_its_own_takes_from_the_back_of_another_lane` in `shoal-client`'s `scans::cluster` (the workspace run of 2026-12-15 at O209's record commit, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 42 min; 62 ignored); 3,838 since [O208](optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device), a device's scan byte ceiling by what the kernel says of its disk: one more, `a_devices_ceiling_follows_what_the_kernel_says_of_it` in `shoal-core`'s `scans` (the workspace run of 2026-12-14 at O208's commit, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 42 min; 62 ignored); 3,837 since [O207](optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row), a filter of many values looked up: seven more, two in `shoal-proto`'s `filters`, three in `filter_lookups.rs` (new) and one in `conditional_writes.rs`, and O206's one in `shoal-core`'s `tables::walk::body`, counted by the workspace run of 2026-12-14 before O207's commit, its tree the commit's, in `/optane/shoal-target`, every one passing (62 ignored); 3,830 since [O205](optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions), a capture step encoding its small tablets' planned partitions: four more, two in `scan_pages.rs` and two in `shoal-core`'s `tables::walk`, counted by the workspace run of 2026-12-14 after its commit (`4c19c07c`), every one passing; 3,826 since [O204](optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer), a count's walk sized by its work: two more, `a_counts_walk_is_sized_by_its_work` in `scan_aggregates.rs` and `a_counts_walk_is_sized_by_its_work_and_draws_its_answer` in `shoal-core`'s `shard::scan` (2026-12-14, in `/optane/shoal-target`, every one passing; 61 ignored); 3,824 since [Resolved #479, #493](resolved/aggregate-pages-read-on-to-their-work.md), an aggregate's page read on past a walk full of its answer bound to its work and a filtered page cut inside a partition labelled by the bound that sized its walk: three more, `an_aggregates_page_reads_on_past_its_answer_bound` and `an_aggregate_reads_on_inside_a_partition_it_cut` in `scan_aggregates.rs` and `a_filtered_page_cut_inside_a_partition_ends_by_its_bound` in `scan_rows.rs` (the workspace run of 2026-12-14 before its commit, `54e87946` with its change, in `/optane/shoal-target`, every one passing, in 48 min; 61 ignored); 3,821 since [O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot), a sorted partition's live rows kept in its index slot: nine more, `a_page_keeps_its_chains_rows_in_wide_slots` in `index/page.rs`, `a_map_counts_rows_only_once_its_gate_allows`, `a_logged_counted_chain_is_pinned`, `an_older_reader_stops_at_a_counted_intent` and `a_counted_chain_is_replayed_gathered_and_saved_with_its_rows` in `fs/map.rs`, `an_archived_sorted_partition_counted_from_its_entry_is_never_read` in `walk/reads.rs`, `a_cluster_counts_rows_only_once_its_wire_is_activated` in `bounded_records.rs`, `a_pass_counts_a_chain_it_folds` in `piece_merges.rs` and `a_count_of_archived_sorted_rows_reads_no_record` in `scan_aggregates.rs` (the workspace run of 2026-12-13 before its commit, `4fe0ac2c` with its change, in `/optane/shoal-target`, every one passing, in 47 min; `shoal-core`'s unit tests 911 after); 3,812 since [Resolved #478](resolved/cluster-requires-authentication.md), a cluster member that requires no authentication refused by name where the cluster requires it: two more, `a_member_requiring_no_authentication_is_refused_by_name` in `cluster_fixture.rs` and `a_member_requiring_no_authentication_is_refused_where_the_cluster_requires_it` in `control/types.rs` (the workspace run of 2026-12-13 before its commit, `afaeefd5` with its change, in `/optane/shoal-target`, every one passing, in 46 min; `shoal-core`'s unit tests 905 after); 3,810 since [O202](optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps), an encode step's copies from room its shard keeps: five more, `a_warmed_step_copies_into_kept_room` in `tables/walk.rs`, `a_copy_is_kept_by_its_thread_within_its_bounds`, `a_copys_class_holds_it_with_a_quarter_to_spare` and `a_value_serialized_into_kept_room_is_its_to_bytes` in `tables/walk/serializer.rs`, and `a_step_copys_record_hands_its_bytes_out_whole` in `tables/partitions.rs` (the workspace run of 2026-12-13 before its commit, `a91797d6` with its change, in `/optane/shoal-target`, every one passing, in 47 min, 3,809 there, the step's allocation test then renamed rather than kept beside the new one; `shoal-core`'s unit tests 904 after); 3,805 since [Resolved #475](resolved/restarted-member-judged-by-its-last-run.md), a restarted member judged by its own run: two more, `a_restarted_member_is_not_called_down_for_its_last_runs_silence` in `cluster_fixture.rs` and `a_newer_run_is_not_judged_by_an_older_runs_silence` in `control/detector.rs` (the workspace run of 2026-12-13 before its commit, `11bd6887` with its change, in `/optane/shoal-target`, I475, every one passing, in 47 min); 3,803 since [O201](optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call), a get's merge of a partition in pieces decoded in the loader's task: four more, the new binary `piece_merges.rs` (2) and two in `tables/partitions.rs` (the workspace run of 2026-12-13 at `58e0d2a6` in `/optane/shoal-target`, O201, every one passing); 3,799 unchanged by [Resolved #473](resolved/floor-read-back-bound.md), whose row judges a read-back past the floor by the eviction list it leaves (the workspace run of 2026-12-12 before its commit, `8cb6ec87` with its change, in `/optane/shoal-target`, I473, every one passing, item 473's row among them, in 46 min); 3,799 since [Resolved #472](resolved/timings-placed-off-pinned-cores.md), every in-process timing placed off pinned cores: two more, the new binary `timing_placement.rs` (the workspace run of 2026-12-12 at `a99a4338` in `/optane/shoal-target`, I472, 3,798 passing and one failing: item 473's row, on [Tests That Fail Under Load](flaky-tests.md)); 3,797 since [item 471](#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)'s attribution, a page's long polls recorded by their parts: one more in `scan_encodes.rs` (the workspace run of 2026-12-12 at `9c73943a` in `/optane/shoal-target`, I471, 3,795 passing and two failing: item 473's row and item 490's, its second run, on [Tests That Fail Under Load](flaky-tests.md)); 3,796 since [O200](optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step), a sealed segment's hand-off found in steps: seven more, six in `shoal-core` and one in `cluster_fixture.rs` (the workspace run of 2026-12-12 at `77e4834c` in `/optane/shoal-target`, O200, 3,793 passing and three failing: item 473's row, item 475's, failing alone before O200 too, and item 490's, filed from it, on [Tests That Fail Under Load](flaky-tests.md)); 3,789 since [O199](optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop), four more, three in `shoal-core` and one in `cluster_fixture.rs` (the workspace run of 2026-12-12 at `c866ad9d` in `/optane/shoal-target`, O199, 3,788 passing and item 473's row failing, on [Tests That Fail Under Load](flaky-tests.md)); 3,785 since [Resolved #469](resolved/stalled-copies-asked-in-turn.md), one more in `cluster_fixture.rs` (the workspace run of 2026-12-12 before its commit in `/optane/shoal-target`, I469, 3,784 passing and item 473's row failing, on [Tests That Fail Under Load](flaky-tests.md)); 3,784 since [Resolved #468](resolved/ordered-index-steps-by-their-cost.md), an ordered page's index steps sized by their cost: four more, three in `shoal-core`, `a_ranges_merge_positions_each_page_once` and `an_index_steps_key_cost_is_learned_a_quarter_at_a_time` in `order_index` and `a_step_teaches_a_keys_cost_over_all_its_holds` in `shard::scan`, and one in `ordered_steps.rs`, `an_index_steps_entries_follow_what_a_key_has_cost` (the workspace run of 2026-12-11 at `43f82639` in `/optane/shoal-target`, I468, 3,783 passing and item 473's row failing, on [Tests That Fail Under Load](flaky-tests.md)); 3,780 since [Resolved #467](resolved/scan-cost-taught-by-device-wakes.md), a device's wakes no longer teaching its scan cost: two more in `shoal-core`'s `scans.rs`, `a_read_that_wakes_its_device_teaches_it_nothing` and `a_wake_holds_the_reads_placed_during_it_and_no_more` (the workspace run of 2026-12-11 at its commit in `/optane/shoal-target`, I467, 3,778 passing and two failing, item 473's and `scan_encodes`' `a_step_is_counted_by_its_kind_with_its_own_cpu`, on [Tests That Fail Under Load](flaky-tests.md)); 3,778 since [Resolved #464](resolved/cut-member-holds-forced-purge.md)'s row, and as many since [Resolved #465](resolved/polled-reads-through-device-mapper.md), whose test is in the glommio fork (the workspace run of 2026-12-11 before its commit in `/optane/shoal-target`, 3,777 passing and one failing, item 473's, on [Tests That Fail Under Load](flaky-tests.md)), and as many since [Resolved #466](resolved/setup-writes-asked-again.md), which asks three rows' setup writes again and adds no test (three workspace runs of 2026-12-11 before its commit in `/optane/shoal-target`, I466a to I466c, item 466's rows passing in each; item 473's failing in each and item 485's in the third, on [Tests That Fail Under Load](flaky-tests.md)). #464's row was one more in `shoal-core`'s `replication::network`, `a_failing_members_appends_are_tried_every_heartbeat_while_forced` (counted from the workspace run of 2026-12-10 before its commit in `/optane/shoal-target`, 3,777 passing and one failing, item 473's, on [Tests That Fail Under Load](flaky-tests.md)); 3,777 since [Resolved #459](resolved/unreported-member-never-judged.md)'s row: one more in `cluster_fixture.rs`, `a_member_that_never_reported_is_called_down` (counted from the workspace run of 2026-12-10 before its commit in `/optane/shoal-target`, 3,774 passing and three failing, each on [Tests That Fail Under Load](flaky-tests.md)); 3,776 since [O198](optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)'s place queue: one fewer `shoal-core` unit test, `server::scan_shares`'s eight model rows of `admit` become seven of the queue's, and three more in `scans.rs`, the queue's rows (counted from the workspace run of 2026-12-10 at `92bf6b5e` in `/optane/shoal-target`, 3,773 passing and three failing, each on [Tests That Fail Under Load](flaky-tests.md)); ~~**3,774 tests**~~ since [O194](optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)'s allocator setting: one more `shoaladm` unit test, `deploy::unit`'s `every_unit_collects_its_allocators_heap_at_its_ceiling` (counted from the workspace run of 2026-12-09 at `c0f9742c` in `/optane/shoal-target`, 3,769 passing and five failing, each on [Tests That Fail Under Load](flaky-tests.md)); 3,773 since [O193](optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)'s merge rule and [Resolved #484](resolved/order-index-page-reads-counted.md): four more `shoal-core` unit tests, `order_index`'s `an_indexs_range_reads_are_counted_in_its_figures` (item 484), `a_stretch_above_the_oldest_run_is_taken_into_it` and `a_merge_into_the_oldest_under_a_commit_strands_nothing`, and `merge`'s `a_bounded_index_holds_its_runs_by_its_oldest`, beside `order_runs.rs`'s ignored `what_an_index_of_many_commits_costs` (counted from the workspace run of 2026-12-08 at `7d6a2cd3` in `/optane/shoal-target`, 3,767 passing and six failing, each on [Tests That Fail Under Load](flaky-tests.md)); 3,769 since [Resolved #453](resolved/key-named-for-every-table.md)'s names: ten more, `key_collisions.rs`'s four (its pair's search ignored), three `cluster_fixture.rs` rows (`an_undeclared_tables_copies_refuse_a_colliding_key_at_apply`, `below_wire_26_writes_log_plain_and_reads_hold_to_names`, `a_forward_crosses_only_between_named_builds`), and three unit tests, `shoal-client`'s `a_colliding_key_starts_a_step_of_its_own`, `shoal-proto`'s `every_time_type_is_an_ordered_key_as_its_parts` and `shoal-core`'s `a_named_inserts_row_is_read_as_a_plain_ones` (counted from the workspace run of 2026-12-08 in `/optane/shoal-target`, 3,764 passing and five failing, each on [Tests That Fail Under Load](flaky-tests.md)); 3,759 since [Resolved #428](resolved/slim-scan-figures.md)'s `bench slim --drop-scans`: one more `shoaladm` unit test, `slim_drops_scan_figures_when_asked` (counted by adding it, since nothing outside `shoaladm`'s slim changed and no workspace run was taken); 3,758 since [O192](optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)'s merge queue: one more `shoal` integration test, `merge_holds.rs`'s `a_merge_ends_its_polls_at_its_goal`, beside its ignored `what_a_merge_holds` (counted from the workspace run of 2026-12-07 in `/optane/shoal-target`, three binaries of which aborted at their executor's end and were counted from their reruns); 3,757 since [O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)'s reading on: seven more `shoal-core` unit tests (`a_permit_split_keeps_the_budgets_use` in `budget`, and in `tables::walk::reads` a wave reading on only through its runs' tails, a kept record taken only where its view names it, a refused record read on never kept, a wave with no room reading its own runs alone, a walk ending at its bounds leaving its kept records, and kept records' permits covering exactly their bytes), one more `shoal-proto` (`what_pages_read_on_and_kept_is_their_shards_summed`), three more in `listings.rs` beside its ignored measurement `what_a_scattered_listing_reads`, and one more in `scan_aggregates.rs` (`tablets_taken_ahead_take_what_their_page_kept`), counted by its workspace run of 2026-12-06 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, four failing, items 459's, 460's, 466's and 477's, as [flaky-tests.md](flaky-tests.md) records; before it **3,745** since [item 432](known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable)'s instruments, every start refused for want of a control leader carrying every node's control metrics: three more `shoal-core` unit tests in `control::elections` (a standing changes with its term and never its log, answer times keep the slowest and count the late, and an answer past its asker's budget is late) and one more fixture row (`an_initialization_without_a_leader_names_every_nodes_control_metrics`), counted by its workspace run of 2026-12-06 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, five failing, items 459's, 460's and 466's, as [flaky-tests.md](flaky-tests.md) records; before it **3,741** since [O190](optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page), a listing's recently read row captured as its fields: one more `buckets.rs` test (an archived row's fields are its loaded row's) and one more in `listings.rs` (a row each read since two restarts is listed as its fields), counted by its workspace run of 2026-12-06 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, two failing, item 460's and item 464's, as [flaky-tests.md](flaky-tests.md) records; before it **3,739** since [Resolved #431](resolved/scanned-keys-held-to-their-page.md), every key a client's reader hands out held to what its page asked and every listed entry to its row: four more `shoal-proto` unit tests (a page of rows, of partitions and an ordered page each holding a key outside what it asked, and an entry under a row its path does not key) with the search `find_two_colliding_paths` ignored, and one more in `listings.rs` (a node keying a path wrongly has its listing refused), counted by its workspace run of 2026-12-05 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, which failed three known rows of items 460, 464 and 466 ([the run](flaky-tests.md)); ~~**3,734 tests**~~ since [Resolved #422](resolved/admin-refusal-names-no-admins.md), every admin refusal naming who asked and never the admins: one more `shoal-core` unit test in `authorize` (the refusal `not_an_admin` builds), the three fixture rows it changed asserting on their refusals; ~~**3,733 tests**~~ since [Resolved #416](resolved/member-lookups-retried.md), a member whose address failed to resolve once tried again after a backoff and every lookup of a member's address bounded: four more `shoal-client` unit tests in `routing` (a failed build tried again after its backoff, a lookup that never answers given up, a home whose name failed resolved again, and the backoff's doubling to its cap); ~~**3,729 tests**~~ since [O189](optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows), a scan page's merge moving and allocating less a partition, and its map's view stepped with no await while its page is held: four more, `shoal-proto`'s unit binary one (a part's polls and own cpu counted apart) and `shoal-core`'s three (a partition's fit to its page judged by reference, a held answer taken as its step would take it, and a view stepped with no await handing out what the awaited one does), and one ignored measurement in `scan_cpu.rs` (`what_a_merge_costs`); ~~**3,725 tests**~~ since [Resolved #209, #379](resolved/bench-catch-up-on-the-victim.md), a bench's restarted node judged on itself against the other members' copies: eight more `shoaladm` unit tests, seven in `cluster::catchup` and one in `deploy::ops`; ~~**3,717 tests**~~ since [Resolved #378](resolved/update-row-bound.md), an update held to its node's row bound and a cluster's members to one frame: eight more, `shoal-proto`'s unit binary one (a row's measure at least its archive and the same whatever its hash map's order), `shoal-core`'s two (an update held to its bound by the row it leaves, a peer naming another frame refused at either end), `row_bound.rs` three and one ignored measurement (a standalone update past the bound refused and its row served after a restart, a conditional one, and a cluster's only past wire 25), and `cluster_fixture.rs` two (refused on every copy of three, and a member naming another frame keeping no link), counted by its workspace run of 2026-12-04 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, which failed eight: three defects of the change, fixed before its follow-up commit, and the five known rows of items 458, 459, 460 and 466 ([the run](flaky-tests.md)); 3,709 since [Resolved #377](resolved/resident-row-held-once.md), a resident or overlaid row past a step's bytes handed out where it lies and every part let go as its fold passes it: eight more, two `shoal-core` unit tests (a row past a piece's bytes taken alone, and a fold's room giving each part back and keeping what it hands out), four rows of `scan_edges.rs` (a resident, an overlaid and an unsorted row past half the budget served, and a resident partition past half it) and one ignored measurement, and a row each of `scan_pages.rs` and `bounded_records.rs`, counted by its workspace run of 2026-12-04 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail, none of them I377's: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart`, failing alone after; item 464's `retention_and_recovery_memory_are_bounded`, passing alone after; and item 466's two snapshot rows, passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,701 tests**~~ since [O188](optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond), an encode step's partitions written into buffers reserved at their size and a loaded unsorted row held to a filtered or projected page's spec on the loop: eight more, five `shoal-core` unit tests (a step's serializer writing `to_bytes`'s bytes and allocating once a value, a step allocating once a row, and a sorted piece written where its rows lie being its copy's bytes and ending at its deadline) and `scan_loop_spec.rs`'s three, counted by its workspace run of 2026-12-04 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Four fail, none of them O188's: item 460, which fails on any target directory not named `target`; item 459's two rows, `maintenance_suspends_automatic_removal` passing alone after and `removal_grace_survives_control_leader_restart` failing alone after; and item 466's `snapshot_install_is_atomic_at_every_crash_point`, passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,693 tests**~~ since [O187](optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages), a cluster scan's stream asking as many tablets as its pages read: three more `shoal-client` unit tests in `scans::cluster` (a page's ask counting the tablets it took from another member's lane, a faster member reading the tail rather than waiting on whole batches, and a stream asking twice the tablets its last page read into), counted by its workspace run of 2026-12-03 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Three fail, none of them O187's: item 460, which fails on any target directory not named `target`; item 459's `maintenance_suspends_automatic_removal` and item 466's `snapshot_install_is_atomic_at_every_crash_point`, each passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,690 tests**~~ since [O177](optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page), a chunk of rows and a row read in partitions copied once and shoalctl's scan view kept to 10,000 rows, with [Resolved #480](resolved/long-views-scroll-to-their-end.md): six more, two `shoal-core` unit tests in `tables::walk::rows` (a chunk's root an owned answer's bytes, and a warmed chunk's one allocation), `scan_copies`'s allocations a row in partitions against rows, a binary of its own for its counting allocator, and three `shoalctl` integration tests in `scan_view`, a new binary (a view past 65,535 lines scrolled to its end, a scan's view drawn as before, a long scroll drawing each row once), counted by its workspace run of 2026-12-03 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail, none of them O177's: item 460, which fails on any target directory not named `target`; item 459's `maintenance_suspends_automatic_removal`, failing alone after, as item 459 says it does with its storage on the Optane; and item 459's `removal_grace_survives_control_leader_restart`, item 466's `snapshot_install_is_atomic_at_every_crash_point` and item 458's `a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is`, each passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,684 tests**~~ since [O176](optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet), a scan's spec read once a page and sent uncopied: five more, `scan_rows`'s, `scan_aggregates`'s and `ordered_pages`'s count of the specs a page reads, and two `shoal-proto` unit tests in `protocol::scan::frame_tests`, a page's spec its frame's last part and a slice of the body a node read, counted by its workspace run of 2026-12-03 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Three fail, none of them O176's: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart` and item 458's `a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is`, each passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,679 tests**~~ since [O175](optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part), a body's range with no allocation a partition, cut into frames in linear time: three more, `shoal-core` unit tests, `tables::walk::body`'s two (a range's allocations, and its bytes and draw) and `objects::range`'s cursor, counted by its workspace run of 2026-12-03 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Three fail, none of them O175's: item 460, which fails on any target directory not named `target`; item 459's `maintenance_suspends_automatic_removal` and item 466's `snapshot_duplicates_and_resume_are_safe`, each passing alone after ([flaky tests](flaky-tests.md)); ~~**3,676 tests**~~ since [O174](optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything), a page's small tablets captured several to a step: seven more, `scan_pages`'s three and `scan_frames`'s one, and three `shoal-core` unit tests, `shard::walk`'s check of a capture taken ahead, `tables::walk`'s warmed run and `tables::walk::reads`'s lowered page, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Four fail, none of them O174's: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart`, failing alone after; item 458's rotation row, passing alone after; and `an_ended_pages_resident_deque_is_kept_within_its_bounds`, which read the one kept deque pool O174 split in two, its test rewritten for both and passing ([flaky tests](flaky-tests.md)); ~~**3,669 tests**~~ since [O173](optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it), each record a page reads validated once: four more, `scan_pages`'s two and two `shoal-core` unit tests in `tables::partitions`, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Four fail, none walking a scan's page: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart`, failing alone after; item 458's rotation row, passing alone after; and `a_move_asked_again_rebuilds_its_learner_from_nothing`, passing alone after ([flaky tests](flaky-tests.md)); 3,665 since [O186](optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions), an aggregate's walk past `WALK_MAX_LIMIT`: three more, `scan_aggregates`'s one, new, and two `shoal-core` unit tests, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail, none walking an aggregate's page: item 460, which fails on any target directory not named `target`; item 459's two rows, each failing alone after; item 458's rotation row, passing alone after; and item 466's `snapshot_install_is_atomic_at_every_crash_point`, passing alone after ([flaky tests](flaky-tests.md)); 3,662 since [O185](optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows), a count of an unsorted table's archived partitions from their index entries: three more, `scan_aggregates`'s one, new, and `walk::reads`'s two, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail, none reading a count: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart` and item 466's `snapshot_duplicates_and_resume_are_safe`, each failing alone after; item 464's `retention_and_recovery_memory_are_bounded`, failing alone once after and passing once; and item 466's `snapshot_install_is_atomic_at_every_crash_point`, passing alone after ([flaky tests](flaky-tests.md)); 3,659 since [O184](optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy), a count's resident partitions counted at their capture: five more, `scan_aggregates`'s two, new, and `walk::reads`'s three, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Two fail: item 460, which fails on any target directory not named `target`; and `snapshot_install_is_atomic_at_every_crash_point`, item 466's, passing alone after ([flaky tests](flaky-tests.md)); 3,654 since [O183](optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs), a page in rows shed at a chunk keeping every partition that ended inside its chunks: four more, `rows_page_sheds`'s two and `walk::rows`'s two, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Six fail: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart` and item 464's row, each failing alone after on the Optane; item 466's two rows, each failing alone once after and passing alone twice there; and `a_move_asked_again_rebuilds_its_learner_from_nothing`, passing alone after ([flaky tests](flaky-tests.md)); 3,650 since [Resolved #421](resolved/users-require-authentication.md), users named without requiring authentication refusing the start: two more, `authorization`'s `users_without_authentication_required_refuse_the_start` and `conf`'s `users_without_required_are_refused`, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail: item 460, which fails on any target directory not named `target`; item 459's two rows, `maintenance_suspends_automatic_removal` failing alone after on the Optane and `removal_grace_survives_control_leader_restart` passing alone after there; item 464's row, failing alone after on the Optane; and `snapshot_install_is_atomic_at_every_crash_point`, item 466's, passing alone after ([flaky tests](flaky-tests.md)); 3,648 since [Resolved #457](resolved/test-disk-that-names-no-cache.md), a test's disk that names no write cache: one more, the probe's `an_override_can_say_the_kernel_names_no_cache`, counted by its workspace run of 2026-12-01 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Four fail: item 460, failing alone on the Optane; item 459's `removal_grace_survives_control_leader_restart`, failing alone after there; and item 464's row and item 466's `snapshot_duplicates_and_resume_are_safe`, the two passing alone after ([flaky tests](flaky-tests.md)); 3,647 since [Resolved #456](resolved/apply-batch-held-to-its-bound.md), a disk's batch of applies issued in parts and held to its bound: two more, a `device_store` row and a `shoal-core` unit test, counted by its workspace run of 2026-12-01 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Seven fail: items 457 and 460, failing alone on the Optane; item 458's row; and item 464's row, item 466's two and `a_move_asked_again_rebuilds_its_learner_from_nothing`, the four passing alone after ([flaky tests](flaky-tests.md)); 3,645 since [O182](optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard), a client's scan asking one page at a time of each executor by default: one more, counted by its workspace run of 2026-12-01 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Six fail: items 456, 457 and 460, failing alone on the Optane; item 458's row, failing alone after; and item 459's and item 464's rows, each passing alone after ([flaky tests](flaky-tests.md)); 3,644 since [O181](optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss), a scan's walk reading its map ahead only through its own request's tablets: three more, counted by its workspace run of 2026-11-30 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, six failing: items 456, 457 and 460 alone on the Optane, item 464's row alone after, and item 459's and item 466's rows passing alone after ([flaky tests](flaky-tests.md)); 3,641 since [O172](optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page), a page cut inside a partition under an overlay reading a window of its archive and only the fragments that meet it: seven more, counted by its workspace run of 2026-11-30 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Three are in `shoal-core`'s unit binary (`tables::walk::split_tests`, two, and `storage::fs::map::fragment_span_tests`) and four in `scan_pages.rs`, two of them [item 476](resolved/overlay-judged-with-its-archive.md)'s. Seven fail: items 456, 457 and 460 and both of item 459's rows, each failing alone after on the Optane; and `snapshot_install_is_atomic_at_every_crash_point`, item 466's, and `a_scan_at_one_never_shows_an_uncommitted_write`, filed as item 477, each passing alone after ([flaky tests](flaky-tests.md)); 3,634 since [O168](optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made), a fold over fragments giving each record back as it passes it: two more, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped. One is in `shoal-core`'s unit binary (`tables::walk::draws_tests::a_fold_room_gives_each_record_back_as_it_passes_it`) and one in `scan_edges.rs` (`a_partition_with_a_fragment_over_it_is_held_about_once`), beside a new ignored measurement there. Six fail, each failing alone after on the Optane: items 456, 457 and 460; item 473's `a_node_past_its_floor_holds_its_rows_to_a_reserve`; item 459's other row, `removal_grace_survives_control_leader_restart`; and item 464's `retention_and_recovery_memory_are_bounded` ([flaky tests](flaky-tests.md)); 3,632 since [O167](optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole), a merge rewriting only the pieces its batch lands in: twelve more, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped. Six are in `shoal-core`'s unit binary (four in `storage::fs::pieces::tests`, `partitions::tests::a_batch_applied_piece_by_piece_leaves_what_it_leaves_whole` and `partitions::tests::a_records_first_key_and_a_cut_at_keys_agree_with_its_rows`) and six in `bounded_records.rs`, beside a new path of `page_holds.rs`'s ignored timing. Seven fail: items 456, 457, 458 and 460, alone on the Optane as before; item 473's `a_node_past_its_floor_holds_its_rows_to_a_reserve`, as in O166's run; `removal_grace_survives_control_leader_restart`, item 459's other row, failing alone after on the Optane; and `snapshot_duplicates_and_resume_are_safe`, item 466's, failing alone after in 2 of 5 ([flaky tests](flaky-tests.md)); 3,620 since [O166](optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record), a snapshot carrying a partition in pieces as its records: five more, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped. Two are in `shoal-core`'s unit binary (`replication::snapshot::tests::a_version_4_file_reads_a_partitions_pieces_together`, `partitions::tests::a_partitions_pieces_are_judged_by_their_order`) and three in `bounded_records.rs`, beside a new path of `page_holds.rs`'s ignored timing. Nine fail: items 456, 457 and 460, alone on the Optane as before; item 464's `retention_and_recovery_memory_are_bounded` and item 473's `a_node_past_its_floor_holds_its_rows_to_a_reserve`, as in O165's run; item 459's `maintenance_suspends_automatic_removal`; `a_move_asked_again_rebuilds_its_learner_from_nothing`, its second, a setup write refused `NotLeader`, item 466's kind; `a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired`, a wait run out; and `a_scrub_refused_for_now_judges_its_group_again`, an outcome, filed as item 475. The last four passed alone after ([flaky tests](flaky-tests.md)); 3,615 since [O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call), a get's pieces checked in the loader's task: twelve more, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped. Three are O165's, one in `shoal-core`'s unit binary (`partitions::tests::a_checked_record_becomes_an_archive_only_of_its_own_type`), one in `bounded_records.rs` and one in a new binary, `piece_checks.rs`; nine are [O164](optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)'s and [Resolved #474](resolved/pieces-folded-in-one-pass.md)'s, which neither counted: seven in `shoal-core`'s unit binary and two in `bounded_records.rs`. Seven fail: items 456, 457 and 460, alone on the Optane as before; item 459's `removal_grace_survives_control_leader_restart` and item 464's `retention_and_recovery_memory_are_bounded`, each failing alone after in some runs; item 473's `a_node_past_its_floor_holds_its_rows_to_a_reserve`, failing alone after on O165's tree and the tree before it; and `queries_before_the_proof_are_refused` (`auth.rs`), the test's own race, passing alone after ([flaky tests](flaky-tests.md)); 3,603 since [Resolved #375](resolved/page-hold-was-a-shared-cpu.md), a page's polls off its loop counted by the wall: two more, one in `shoal-proto`'s unit binary (`stats::tests::a_pages_long_polls_are_counted_by_the_wall`) and one in `scan_encodes.rs`, and the ignored timing moved from `bounded_records.rs` to a new binary, `page_holds.rs`, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped, where five fail: items 456, 457 and 460, alone on the Optane as before, item 459's `removal_grace_survives_control_leader_restart`, failing alone after, and `a_node_past_its_floor_holds_its_rows_to_a_reserve`, passing alone after and filed as [item 473](#473-rows-read-back-past-a-nodes-floor-under-the-workspaces-load-are-evicted-past-the-rows-bound); 3,601 since [O163](optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused), a partition its scan budget cannot hold refused after its first encode step: four more, one in `shoal-core`'s unit binary (`tables::walk::draws_tests`) and three in `scan_edges.rs` beside its ignored timing, counted by its workspace run of 2026-11-28 in `/optane/shoal-target`, europa's tmdb node stopped, where six fail: items 456, 457, 458 and 460, alone on the Optane as before, and both of item 466's snapshot rows, passing alone together after in 37.4 s; 3,597 since [Resolved #368, #470](resolved/archived-map-counts.md), every archived map's count held by rkyv 0.8.18's own check: four more, two in `shoal-proto`'s unit binary (`shared::traits`) and two in a new binary, `shoal/tests/archived_maps.rs`, counted by its workspace run of 2026-11-28 in `/optane/shoal-target`, europa's tmdb node stopped, where six fail: items 456, 457 and 460 and both of item 459's rows, alone on the Optane as before, and `snapshot_install_is_atomic_at_every_crash_point`, item 466's, passing alone after in 36.7 s; 3,593 since [Resolved #366](resolved/wire-comments-and-answer-head.md), both object frames' heads pinned by their bytes: one more, in `shoal-proto`'s unit binary (`protocol::object`), run with its crate on 2026-11-28, with every feature on as a workspace run builds it (483), with no workspace run taken, as decided with the user; 3,592 since [Resolved #365](resolved/projection-without-its-partition-key.md), a projection that leaves its table's partition key out: five more, two in `persistent_unsorted_table.rs` and three in `persistent_sorted_table.rs`, run on their own on 2026-11-28 beside every binary whose schema holds a projection, with no workspace run taken, as decided with the user; 3,587 since [Resolved #363](resolved/lost-archive-repaired.md), a copy that lost an archive repaired from its peers: four more, two in `shoal-core`'s `storage::fs::tests` and two in `cluster_fixture.rs`, three of them counted by the workspace run of 2026-11-28 in `/optane/shoal-target` at six threads (3,582 passing, 4 failing, 42 ignored), whose failures are items 456, 457 and 460 and `removal_grace_survives_control_leader_restart`, filed with item 459, and the fourth, `a_cut_never_takes_an_archive_a_pass_removed_for_a_loss`, written after the run's build and run on its own; 3,583 since [F170](../features/bench-offered-rate.md), a table arm offered at a rate: three more, one in `shoal-loadgen`'s `spec`, one in `shoaladm`'s `bench::args` and a **new** `bench-dataset` binary, `offered_rate.rs`, counted by the workspace run of 2026-11-27 in `/optane/shoal-target` at six threads (3,575 passing, 8 failing, 42 ignored), whose failures are items 456, 457, 458 and 460, `removal_grace_survives_control_leader_restart`, filed with item 459, the two rows of [item 466](resolved/setup-writes-asked-again.md) and `unexplained_chunk_is_found_and_reclaimed`, the last three passing alone after ([flaky tests](flaky-tests.md)); 3,580 since [Resolved #463](resolved/scan-turn-after-asking-again.md), a shed scan's turn held only once it asks again: two more, one in `shoal-core`'s `server::scan_shares` and one in `scans.rs`, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,576 passing, 4 failing, 42 ignored), whose failures are items 456, 457 and 460 and `removal_grace_survives_control_leader_restart`, filed with item 459 ([flaky tests](flaky-tests.md)); 3,578 since [Resolved #462](resolved/ordered-range-copy-held-to-its-answer.md), an ordered range's copy held to what it can answer: four more in `shoal-core`, three in `order_index` and one in `tables::walk::ordered`, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,571 passing, 7 failing, 42 ignored), whose failures are items 456, 457, 460, 463 and 464, `removal_grace_survives_control_leader_restart`, filed with item 459, and `snapshot_install_is_atomic_at_every_crash_point`, which passed alone ([flaky tests](flaky-tests.md)); 3,574 since [Resolved #461](resolved/ordered-entries-handed-out-in-place.md), an ordered page's entries handed out in place: two more in `shoal-core`, in `shard::scan` and `tables::walk::ordered`, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,567 passing, 7 failing, 42 ignored), whose failures are items 456, 457, 458, 460 and 463, `removal_grace_survives_control_leader_restart`, filed with item 459, and `snapshot_duplicates_and_resume_are_safe`, which passed alone ([flaky tests](flaky-tests.md)); 3,572 since [Resolved #455](resolved/ordered-chunks-placed-apart.md), an ordered page's chunks placed in steps of their own: one more in `shoal-core`'s `tables::walk::ordered` and one in `ordered_steps.rs`, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,568 passing, 4 failing, 42 ignored), whose failures are items 456, 457 and 460 and `removal_grace_survives_control_leader_restart`, which failed there and passed alone and is filed with item 459; 3,570 since [Resolved #446](resolved/scans-served-in-turn.md), one principal's scans served in turn: three more in `shoal-core`'s `server::scan_shares`, and `scans_past_a_shards_places_are_served_in_turn` in `ordered_pages.rs` no longer ignored, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,565 passing, 5 failing, 42 ignored), whose five failures fail there alone and pass alone in the repository's `target/` on btrfs (items 456 to 460); 3,566 since [Resolved #450](resolved/ordered-index-steps-counted.md), an ordered page of entries counted with its index's steps: two more in `shoal-proto`'s `protocol::stats`, one in `shoal-core`'s `step_clock` and two in a new binary `ordered_steps.rs` beside its ignored timing, counted by ws32 (2026-11-23: 3,566 passing, none failing, 43 ignored); 3,561 since [Resolved #451](resolved/ordered-pages-recorded-by-tablet.md), a client's pages recorded with no time and an ordered read's under the members that answered them: one more in `bench-dataset`'s `stats.rs`, one in `ordered_scans.rs` and one in `shoal-loadgen`'s `window`; 3,558 since [O197](optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone), a walk a step for an ordered page of whole rows: two more in `ordered_pages.rs` and its ignored timing, one in a new binary `ordered_page_sheds.rs`, two in `tables::walk`, one in `tables::walk::reads`, one in `fs::index` and one in `shard::walk`; 3,550 since [Resolved #441](resolved/key-named-beside-its-identity.md), four more in `shared::key_names`, one in `tables::partitions` and one in each of `ordered_index.rs`, `declared_order.rs` and `fingerprint.rs`, counted by ws31 (2026-11-23); 3,542 since [Resolved #449](resolved/scan-cost-taught-by-device-bytes.md), two more in `ordered_pages.rs` and one in `tables::walk`; 3,539 since [Resolved #445](resolved/scan-map-reads-paced-by-their-device.md), one more in `tablet_walk.rs`; 3,538 since [Resolved #448](resolved/order-index-merges-a-level-at-once.md), six more in `fs::order_index`, and [Resolved #452](resolved/hotpath-attribute-on-its-impl.md), which the runbook's `hotpath` lines hold; 3,532, unchanged by item 449, [450](resolved/ordered-index-steps-counted.md) and [451](resolved/ordered-pages-recorded-by-tablet.md), filed from its side cluster's rounds, since M27's exit found [Resolved #447](resolved/order-index-merges-strand-no-run.md), two more in `fs::order_index`, and filed [item 446](resolved/scans-served-in-turn.md), its reproduction ignored in `ordered_pages.rs` beside a diagnostic, and item 448; 3,530 since it found [Resolved #443](resolved/ordered-index-paced-by-its-own-device.md) and [#444](resolved/ordered-page-ends-short-when-paced.md), two more in `ordered_pages.rs` and item 445 filed, counted as the run below and the four added after it; 3,528 since M27 ([F163](../features/declared-order.md) to [F169](../features/shql-ordered-scan.md)) and its review ([Resolved #436](resolved/order-index-follows-its-merges.md) to #440 and #442, item 441 filed, since [resolved](resolved/key-named-beside-its-identity.md)), counted by the workspace run of 2026-11-22 (ws30: 3,524 passed, three failing under load and passing alone, 39 ignored) but one added after it; 3,460 since [O196](optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it), an order index's step planned by its units, four more in `shoal-core`'s unit tests, counted by the workspace run of 2026-11-21 (3,459 passed, one failing under load and alone one run in three, the row's own arrangement and changed since, 34 ignored); 3,456 since [F162](../features/order-index-storage.md), the order index's storage (M27's first step), and [Resolved #433](resolved/run-trailer-overflow.md), found by its design review, twenty-nine more: twenty-two in `shoal-core`'s unit tests, and seven in `shoal-spike`'s, X21's simulation, which no workspace run had counted since it landed, counted by the workspace run of 2026-11-21 (3,456 passed, none failed, 34 ignored, the new ones F162's timing and X21's whole simulation run twice); 3,427 since M26's exit's quick pass, one more in `shoal-loadgen`'s unit tests; 3,426 since M26's listing ([F158](../features/bucket-listing-on-the-shard.md) to [F161](../features/bench-listings.md)), twenty-six more, counted by the workspace run of 2026-11-18 (3,424 passed, two failing under load and passing again alone, 32 ignored, the new ones F158's measurement and a listing's doc example); 3,400 since [F157](../features/scan-cpu-by-part.md), a scan's cpu by its part, three more, counted by the workspace run of 2026-11-18 (3,400 passed, none failed, 30 ignored, the new one X42's measurement); 3,397 since [F156](../features/shard-aggregates.md), aggregates pushed to the shards, and [Resolved #429](resolved/sub-walks-to-the-pages-bound.md) and [#430](resolved/empty-answers-hold-their-place.md), found while building it, thirty-five more: fifteen in `shoal-proto`'s unit tests, five and one ignored in the new `scan_aggregates.rs`, five in `scan_frames.rs`, three in the fixture, two each in `scan_rows.rs` and `scans.rs`, one in `fingerprint.rs` and two doctests in `shoal`, counted by the workspace run of 2026-11-17 (3,397 passed, none failed, 29 ignored, the other new one `Shoal::aggregate`'s example); 3,362 since [F155](../features/listing-fields-apart.md) and [Resolved #424](resolved/inline-put-retry-after-replace.md) to [#426](resolved/reclaim-without-a-store.md), seventeen more, counted by the workspace run of 2026-11-17 (3,362 passed, none failed, 27 ignored); 3,345 since [Resolved #423](resolved/own-host-scans-unpaced.md), found by M25's lab exit, two more, counted by the workspace run of 2026-11-16 (3,345 passed, none failed, 26 ignored); 3,343 since M25's security review ([Resolved #412](resolved/left-page-slot-forgotten.md) to [#420](resolved/holders-swept-in-batches.md)) and its rebalance row, seven more, counted from their diff and run with their binaries; 3,336 since [F154](../features/bench-client-scans.md), three more, counted from their diff and run with their binaries; 3,333 since M25's failure rows, five more, counted from their diff and run with their binary; 3,328 since [Resolved #408](resolved/cluster-scan-spin.md) to [#411](resolved/cluster-scan-facts-and-streams.md), eight more, counted from their diff and run with their binary; 3,320 since [Resolved #401](resolved/anonymous-scan-share.md) and [#402](resolved/uncancelled-page-place.md), two more, counted from their diff and run with their binaries; 3,318 since [F153](../features/cluster-scan-driver.md), seventeen more, counted from their diff and run with their binaries; 3,301 since [Resolved #405](resolved/scan-waits-shared.md) to [#407](resolved/scan-wait-path.md), two more, counted from their diff and run with their binary; 3,299 since M25's lanes shared, three more, counted from their diff and run with their binary; 3,296 since [Resolved #393](resolved/learner-copy-get.md), one more in `cluster_fixture.rs`, counted from its diff and run with its binary; 3,295 since [F152](../features/cluster-scan-pages.md), five more, counted from their diff and run with their binaries; 3,290 since [F151](../features/scan-wire-version.md) and [Resolved #404](resolved/seeded-scan-grants.md), five more, counted from their diff and run with their binaries; 3,285 since [Resolved #403](resolved/torn-client-write.md), one more in `shoal-client`'s `client::cancel`, counted from its diff and run with its binary; 3,284 since the After M24 exit's review (Resolved #394 to #400), seven more, counted from its diff and by the exit's workspace runs on `168a1d75` and `742b404b`, whose one failure each was item 394's first fix and then a row's own premise; 3,277 since [F150](../features/saved-positions.md), six more, counted from its diff; 3,271 since [F149](../features/key-steps.md), eight more, counted from its diff; 3,263 since [F148](../features/scan-shares.md) and item 380's last part, seven more, counted from its diff; 3,256 since item 380's second part, three more in `scan_frames.rs`, counted from its diff and run with its binary; 3,253 since item 380's first part, two more in `scan_frames.rs`, counted from its diff and run with its binary; 3,251 since [Resolved #389](resolved/rows-page-shed-answers-what-it-covered.md), one more in `scans.rs`, counted from its diff and run with its binary; 3,250 since [Resolved #387](resolved/reached-never-in-a-refused-tablet.md), one more in `scans.rs` and one in `shoal-core`'s `server::shard::scan`, counted from its diff and run with its binaries; 3,248 since [Resolved #388](resolved/scan-body-held-to-its-page.md)'s rest, one more in `scans.rs` and one in `shoal-client`'s `client`, counted from its diff and run with its binaries; 3,246 since [Resolved #386](resolved/scan-pages-held-to-the-bound.md), two more in `scans.rs`, counted from its diff and run with its binary; 3,244 since [Resolved #388](resolved/scan-body-held-to-its-page.md), one more in `scans.rs`, counted from its diff and run with its binary; 3,243 since [X38](../future-work/scans/copies-two-ways.md)'s driver, eight more, six in `shoal-loadgen`'s `scans`, one in its `spec` and one in `shoaladm`'s `bench::args`, counted from their diff and run with their crates; 3,235 since [Resolved #392](resolved/scan-map-reads-paced-and-read-ahead.md), ten more, six in `shoal-core`'s `index`, two in its `tables::walk::reads`, one in `shoal-proto`'s `stats` and one in `tablet_walk.rs`, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, ws24, 2026-11-14) of 3,235, 3,234 passing and one fixture row failing under its load, its crash point not reached in 60 s, and passing alone three times ([Tests That Fail Under Load](flaky-tests.md#single-failures)); 3,225 since item 391's diagnostic, its row of `ReadVerb::Queries` counted from its diff; 3,224 since [F147](../features/scan-link-pace.md), item 390's cure, fourteen more, counted by a workspace run (the same command, 2026-11-13, ws23) that passed every one; 3,210 since M24's lab exit, whose node and driver add seven in `shoal-spike-scan`, counted from their diff and run with their crate; 3,203 since M24's exit: F140 to F146 add fifty-nine, counted by a workspace run (the same command, 2026-11-12, ws22) of 3,200, 3,198 passing and two `shoaladm` unit tests failing on a stale expectation (`read, write` is no longer every privilege since F140; corrected), and the exit's review adds three, a row each for Resolved #383, #384 and #385, ~~twelve~~ ~~thirteen~~ ~~fourteen~~ ~~fifteen~~ ~~sixteen~~ ~~seventeen~~ ~~eighteen~~ ~~nineteen~~ ~~twenty~~ ~~nineteen~~ ~~twenty~~ ~~twenty-one~~ twenty-three ignored (F66 took it to 1,873 without moving this line), plus ~~13~~ ~~14~~ 15
more behind `--features stage-profile`, ~~7 behind `--features x9`~~ 3 behind `--features object-load` (X9's seven went with its code in F85) 1 behind `--features hotpath` ([Resolved #229](resolved/hotpath-build.md)), ~~1~~ 2 behind `--features loop-profile` (O140, O160) and ~~11~~ 12 behind `--features s3` ([F94](../features/bench-object-endpoints.md), [F95](../features/bench-object-read-levels.md)) that a default run does not reach ([Test Coverage](test-coverage.md)) -
with the fixture binary run at `--test-threads 6`, since at the default thirty-two nineteen of
its ~~fifty-four~~ ~~sixty-four~~ ~~seventy-one~~ ~~eighty~~ ~~eighty-nine~~ ~~ninety-two~~ ~~ninety-five~~ ninety-seven fail under the load (item 100) and every one of them passes at six;
two of `persistent_unsorted_table.rs` fail about one run in five of that binary (item 107).
[F53](../features/inventory-wizard.md) added 16 and took it to 1,605: thirteen `shoalctl` unit
tests, a new binary `shoaladm/tests/wizard.rs` (2), and one in `deploy_render.rs`. The workspace
run at six threads with `--no-fail-fast` passed every test.
[Resolved #127](resolved/wizard-loopback-address.md) added 3 `shoalctl` unit tests and took it to
1,608, and [F54](../features/tmdb-dataset-deployment.md) 2 in the new `tmdb-dataset` crate and an ignored doctest,
to 1,611. [Resolved #128](resolved/hop-deadline-margin.md) added 3 (a fixture test, a `shoal-core`
unit test, a `tmdb-dataset` unit test) and took it to 1,614. Its workspace run failed eight
fixture tests: two passed alone, and six could not bind ~~port 12000~~ ports 12001 and 12002
because a deployed lab node held them on the same host ([Test Coverage](test-coverage.md)), since
[resolved](resolved/fixture-default-peer-ports.md) as item 134. The
[distributed cluster testing](../cluster-testing/overview.md) chapter's fixes (items 60, 130, 131,
133 to 157, O61, O62, O63, O65 to O68) and its driver added 37 and took it to 1,656 ([Test Coverage](test-coverage.md)). [Resolved #158](resolved/runtime-waker-lists.md) added 5 `shoal-core` unit tests and took it to 1,661, every one passing at six threads. [Resolved #159](resolved/map-ahead-of-archive.md) added 2 and took it to 1,663. Its run at six threads failed two fixture tests from item 142's list, each of which passed alone three times. Items 160 to 168 and [F56](../features/cluster-rebuild.md) added 11 and took it to 1,674 ([Test Coverage](test-coverage.md)). Items 169 to 178 added 10 and took it to 1,685. #176, #179 and O74 added 6 and took it to 1,691. The distributed cluster testing chapter's round 11 (#129, #142's assertion, #143, #156, #181, #182, O57, O74, O76 and [F57](../features/cluster-reconfigure.md)) added 10 and took it to 1,701. Its workspace run at six threads passed every one. Rounds 12 to 14 took it to 1,728 ([Test Coverage](test-coverage.md)). Round 15 (F61, #191, #192, #194, #195, O81 to O83) added 14 and took it to 1,742; its workspace run at six threads on the final code passed every one. [Resolved #92, #198](resolved/composite-partition-key.md) added 10 and took it to 1,921. Its workspace run at six threads, with the build held to four jobs because europa's btrfs root stalled its linkers at full parallelism, passed 1,920: `single_node_data_has_a_verified_cluster_migration_path` failed with *267 against 400*, the #142 deadline, and passed alone three times. [Resolved #46](resolved/unmarked-directory-refused.md) added 9 and took it to 1,930. [Resolved #202](resolved/append-batch-bytes.md) added 4 and took it to 1,934. [F69](../features/driver-operation-kinds.md) added 8 and took it to 1,942. [F70](../features/storage-faults.md) added 5 and one ignored and took it to 1,947. Its workspace run at six threads passed 1,945; the two fixture failures, `single_node_data_has_a_verified_cluster_migration_path` at the #142 deadline and `node_transfer_budgets_bound_concurrent_sources`, each passed alone, and another run swapped the second for `leads_follow_the_members_lead_weights`, which passed alone too.
[Resolved #27](resolved/shql-quote-escape.md), [#32](resolved/client-gone-broadcast.md),
[#36](resolved/staged-tail-deadline.md) and [#125](resolved/retry-unknown-outcome.md) added 11
and took it to 1,587. There are two new binaries, `retry_outcome.rs` (3) and `staged_flush.rs`
(1), plus one test in each of `shql.rs` and `client_disconnect.rs`, four in `shoal-proto` and
one in `shoal-client`. The workspace run at six threads with `--no-fail-fast` failed two fixture
tests, and each passed when run alone: `a_dead_primary_fails_writes_only_until_its_election`
(item 100's shape) and `local_rehome_recovers_after_each_crash_point`, which no earlier run had
recorded failing under load.
[Resolved #122](resolved/intent-log-failure.md), [#123](resolved/parked-get-key.md) and
[#124](resolved/unsorted-update-generation.md) added 12 and took it to 1,576: one new binary,
`intent_log_failure.rs` (4), five in `resident_reads.rs`, and three `shoal-core` unit tests. They
filed item 125. The workspace run at six threads with
`--no-fail-fast` passed every test. An earlier fail-fast run failed
`a_dead_primary_fails_writes_only_until_its_election` (item 100's shape).
[Resolved #16](resolved/hot-path-panics.md) added 9 and took it to 1,564: one new binary,
`hot_path_failures.rs` (5, on the `table_backlog.rs` harness), and four unit tests in
`shoal-core`; one `shoal-proto` test moved its probe of an unclaimed code from 13, which
`StorageWrite` now claims, to 14. It filed items 122, 123 and 124. Under the workspace run at six
threads three fixture tests failed and each passed alone:
`a_dead_primary_fails_writes_only_until_its_election`,
`lost_response_retry_returns_original_result` and
`scheduled_scrub_quarantines_without_an_operator` (item 100's shape).
[The remainder of item 15](resolved/backlog-bounds.md) added 6 and took it to 1,555, one new
binary, `table_backlog.rs`, and one test in `backpressure.rs`, and filed nothing. Under the
workspace run at six threads three fixture tests failed across two runs and each passed alone:
`backup_restore_verifies_history_in_new_cluster` (item 117), `down_retains_placement_during_grace`
(item 119) and `migration_resumes_after_each_phase_failure` (item 100).
[Resolved #30, 120, 121](resolved/resident-copy-collision.md) added 6 and took it to 1,549,
one new binary, `resident_reads.rs`, and filed nothing: the two defects it found beside item 30
were fixed with it. Under the workspace run at six threads two fixture tests failed and passed
alone (item 100).
[Resolved #115](resolved/retry-sidecar-crash-window.md) and [Resolved #116](resolved/map-version-test-snapshot.md)
added 2 and took it to 1,543, filing items 117, 118 and 119: one fixture test each that
failed under load in their runs and passed alone.
[F50](../features/cluster-operations.md) added 8 and took it to 1,492, filing nothing and
resolving nothing here: the two defects it met - the control leader dialling a moved member at
the address it was admitted with rather than the one it committed, and a winning clone's
shorter log stopping the leader's control thread on a debug assertion once the leader did
reach it - were found by the M3 fencing row and its own address row and designed out before
the page was written, and are recorded on the F page. Its gate table names items 100, 102,
106, 107, 109 and 110 as open and not gates. Under the workspace run at six threads three
fixture tests failed, two of them item 100's, and under the fixture suite on its own two did
(item 100).
[F49](../features/backup-and-recovery.md) added 9 and took it to 1,484, filing nothing and
resolving nothing: the three defects it met - a recovered survivor's state diverging from a
joiner's replay of the same log, two plans planned in one pass picking the same destination
for one set, and a move re-adding a member a recovery had rewritten out of a group - were
found by its own fixture test and designed out before the page was written, and are recorded
on the F page. Under the workspace run at six threads one of F46's fixture tests failed and
passed alone, and under the fixture suite on its own four did (item 100).
[F48](../features/rolling-compatibility.md) added 8 and took it to 1,475, filing nothing and
resolving nothing: the one defect it met - a control state persisted by an older build
dropping a field the newer one judged by - was found by the run against a real previous
binary and designed out before the page was written, and is recorded on the F page rather
than here. Under the workspace run at six threads one of F46's fixture tests failed and
passed alone, and under the fixture suite on its own one of F47's did the same (item 100).
[F47](../features/local-rehome.md) added 18 and took it to 1,467, resolving item 111 on the
way - found by its crash matrix, reproduced first - and filing nothing new: what it left undone
is on the todos page, and item 43 now says what the rehome does not cover.
[F46](../features/capacity-rebalancing.md) added 17 and took it to 1,449, filing item 110 on the
way; this line did not say so until F47, which is the staleness the paragraph below warns of.
[F45](../features/replica-migration.md) added 18 and took it to 1,432, resolving item 108 on
the way and filing 109.
[F44](../features/repair.md) added 16 and took it to 1,414, resolving item 99 before its own
work began and filing nothing new: what it left undone is on the todos page.
[F43](../features/node-recovery.md) added 16 and took it to 1,398, resolving items 104 and 105
before its own work began and filing 106 and 107 on the way.
[F42](../features/primary-failover.md) added 21 and took it to 1,382, resolving item 101 and
filing 102 and 103 on the way.
[F37](../features/node-identity-control-plane.md) took the total to 1,265 and did not update this
line; [F38](../features/inter-node-transport.md) added 24 more and did;
[F39](../features/membership.md) added 31 and took it to 1,320;
[F40](../features/replication.md) added 22 and took it to 1,342, filing items 99 and 100 on
the way - the second of which is why the fixture suite is run at `--test-threads 6`.
[F36](../features/cluster-harness.md) added 40 — 28 of them in the new `shoal-model` crate, 4 in
the new `cluster_fixture.rs` binary whose two ignored functions are the children it re-executes
the binary as, and the rest over the pool's readiness handle, the frozen ports, the cluster record
and the distributed chapter's acceptance tables — and closed items 17, 38, 58 and 88 while
filing 91.
~~1,045~~ ~~1,084~~ ~~1,164~~ ~~1,187~~ ~~1,198~~ — this figure had gone stale by two features while the sentences below
it kept naming what each added, which is what a running total is supposed to prevent, and it then
went stale by four more in exactly the same way. It is re-derived from a run
rather than incremented, and [Test Coverage](test-coverage.md) is the page that carries the
per-binary breakdown. It had gone stale by a **whole feature** again this time:
[F34](../features/benchmark-tracing.md) added 20 and moved the figure on the coverage page and not
on this one, so 1,164 was two changes behind rather than one.
[Resolved #89](resolved/fragmented-query-traces.md) and
[Resolved #90](resolved/divergent-layer-filters.md) added the other 3 — a new
`tracing_topology.rs` integration binary carrying 1, which fails against the tree before the fix
and reports the three separate traces one query produced, and 2 `shoal-core` unit tests.
[F35](../features/wire-trace-context.md) added 11, and one of them is the first test here whose
existence depends on a feature **another crate** turns on: `trace_propagation.rs` is gated on
`otel`, which `cargo test -p shoal` does not enable and a `--workspace` run does, through
`shoal-bench`. So this figure counts it and a per-package run would not
([Test Coverage](test-coverage.md) says which is which).
[Resolved #76](resolved/stage-join.md) added 6, and moved the count in both directions at once: 2
in a default run and 4 behind the feature, including the first test anywhere that starts a server
under `stage-profile` and reads what it wrote. That is the test the stage layer never had, and its
absence is why three of four reports in `f22-row-size` were empty.
[F22](../features/row-size-benchmarks.md) added 21, two of which reproduce items 73 and 74 and fails against
the tree before its fix. [F23](../features/self-sizing-staging-buffer.md) added 7, one of which
reproduces [O34](optimizations.md) and fails against the tree before its fix — the first entry from
the optimizations page ever reproduced by a test rather than argued from source and sized by a
capture. [F25](../features/read-buffers-are-filled-not-zeroed.md) and
[Resolved #80](resolved/never-flushed-partitions.md) added 1, which fails against the tree before
the fix and is the first test anywhere that counts what the engine asked storage rather than what
it answered a client.
[Resolved #79](resolved/micro-only-capture-current.md) added 8, two of which fail against the tree
before the fix. [F26](../features/archive-routed-requests.md) added 5, four of which were confirmed
by breaking the code under them rather than by being written after it.
**Unchanged by the `f22-row-size` capture**, which added no tests and moved no count, and which is
where item [75](#75-a-control-that-was-measured-at-every-width-is-not-drawn-and-the-caption-says-it-is)
and [item 76](resolved/stage-join.md) came from — both read out of the committed artifact rather
than out of the source, which is the reverse of how everything above them was found and the reason
neither was caught earlier.
**Unchanged by `f23-staging-buffer` too**, which is where
[item 77](#77-a-macro-only-capture-can-never-reach-the-pages-it-was-taken-for) came from — found by
rendering the pages with that capture committed and noticing that none of them drew it. A third way
of finding a defect, after reading the source and reading an artifact: running the tool that
consumes one.
**Unchanged by the `F20-conf` capture** before it, which added no tests and moved no count: a capture is
evidence rather than a test, and what it produced was a reproduction for
[item 71](#71-throughput_sensitive-is-configured-documented-and-mostly-unused), a second and worse
reproduction for [item 58](resolved/pool-readiness.md), since resolved, and
[item 72](#72-an-arm-with-no-writes-is-reported-as-an-arm-that-ran-once) filed from reading the
renderer against the page it had just produced.
That is up from 986 with [F20](../features/configuration-sweeps.md) and
[F21](../features/benchmark-groups.md), which added 29 between them, all in `shoal-bench`. Before
that it was up from 967 with [F19](../features/chart-legends.md), which added 16 `shoal-bench` unit
tests over the shared chart legend, the data-derived axis ticks and the encryption charts in
nanoseconds, 2 integration tests over the legend's geometry, and 1 doctest. That is up from 896
with [F17](../features/workload-grid.md) and [F18](../features/results-pages.md), which added 71.
That is up from 876 with [F16](../features/client-builder.md), which added 12 `shoal-client` unit
tests over the builder and the endpoint order, a new `pool.rs` integration binary carrying 6, and 2
doctests. That is up from 868 with [F15](../features/client-server-split.md), which also
re-attributed 177
of them: `shoal-core` went from 323 unit tests to 146 as the protocol and the client became crates
of their own, and none were lost. That is up from 490, 301 and 25 with
[F14](../features/encryption-in-transit.md) — one new integration binary (`tls.rs`) carrying 8
tests, 17 unit tests over the TLS configuration and the kernel key material, 5 over the config
section, and 4 new doctests. The 8 in `tls.rs` and one of the 17 need the `tls` kernel module and
skip loudly without it, the same way the `stage-profile` tests sit outside a default run. No new
defect was filed while building it; item 64 was filed just before it, while correcting
[D4](../direction/encryption.md). Before that it was 482, 301 and 24 with
[F13](../features/transport-workloads.md) — 8 unit tests in `shoal-bench` over the eight transport
workloads and one doctest over `seed_batch`, with the `shoal-core` count unmoved because no engine
code changed. No new defect was filed while writing it. Item 64 was filed later, while correcting
[D4](../direction/encryption.md), and changes no count — it is a documentation defect and no test
was added or could be. Before that it was 473, 272 and 21 with
[F12](../features/authentication.md) — one new integration binary (`auth.rs`) carrying 9 tests, 17
unit tests over the mechanism and its credential store, 8 over the auth frame codec and the
handshake's new fields, 4 over the config section, and 3 new doctests. Item 63 was filed while
writing it, from reading the source. Before that it was 470, 258 and 21 with
[F11](../features/error-channel.md) — one new integration binary (`errors.rs`) carrying 3 tests,
7 unit tests over the error codec, 3 over the response payload, and 4 over the client's read path
and its dead connection sweep. Four existing integration tests changed what they assert rather than
being added to, which is the signal that the behaviour they pinned is the behaviour that moved.
Item 62 was filed while writing it, from reproducing it, and its reproduction is not committed —
the test that found it asserted behaviour F11 does not provide.
Before that it was 456, 231 and 21 with
[F10](../features/framing-and-protocol-evolution.md) — three new integration binaries
(`framing.rs`, `handshake.rs`, `fingerprint.rs`) carrying 14 tests between them, 23 unit tests over
the frame codec and the fingerprint, 2 over the client's read path, and 2 over the frame bound's
config default.
Before that it was re-run and re-counted binary by binary in August 2026, unchanged — items 59 and
60 are filed from reading and neither added a test.
That is up from 454, 229 and 21 with
[Resolved #57](resolved/missing-archive.md) — one integration test per persistent table over a
read whose archive is not on disk, and two unit tests over `get_archive` and how the failure it
now reports is classified. Before that it was up from 452, 225 and 21 with
[Resolved #16, 51](resolved/partition-load-failure.md) — two integration tests over a partition
read that fails and four unit tests over how a read failure is classified. Before that it was up
from 410, 219 and 21 with
[F9](../features/ephemeral-tables.md), and before that from 359, 219 and 16 with
[F8](../features/purpose-built-workloads.md), whose count moved in **both** directions — it
deleted a comparison engine along with its tests and moved others between crates, which that page
accounts for line by line. Before that it was up from 172, 215 and 11 with the stamp and
offset tests added by [F6](../features/stage-breakdown.md). Before that it was up from 168, 194 and 11 with the config and cpu selection tests
added by [items 18 and 50](resolved/excluded-cores-typo.md) and the baseline versioning and
throughput tests added by [F3](../features/performance-harness.md). Before those it was up
from 14 and 32 with the addition of SHQL coverage
([SHQL](../api/shql.md#testing)), the restart and eviction tests added with items 4 and 5, the
limit and cross-shard coverage added with item 7, the row-order and `IN`/`OR` coverage added
with items 26 and 39, the sort-key selection coverage added with item 8, the range coverage
added with [F1](../features/sort-key-ranges.md), the multi-log recovery and recovery
counting coverage added with items 31 and 9, the tablet map and storage marker coverage
added with items 11 and 12, the eviction accounting coverage added with item 13, the empty
rotated log coverage added with item 14, the compaction tail loss and marker format coverage
added with items 44 and 45, and the query error display coverage added with
[item 48](resolved/query-error-display.md). The counts before item 48 were 157, 194 and 11;
before F2 were 136, 183 and 11; before items 44 and 45
were 136, 178 and 11; before
item 14 were 135, 178 and 11;
before item 13 were 135, 177 and 11; before items 11 and 12 were 133, 168 and 10; before
items 9 and 31 were 132, 159 and 10; before F1 they were 115, 129, and 8, and before item 8
were 105 and 116. [Resolved #126](resolved/storage-directory-unusable.md) added 2, both
`shoal-core` unit tests in `meta.rs`.

---

## High — data loss and silent failure

~~*Nothing is currently filed at this severity.*~~ ~~Item 124 is, filed at the end of this page
with the entries that came after the triage order.~~ ~~*Nothing is currently filed at this
severity* again:~~ ~~Items 260 and 261 are, below, both filed by a code review of F87 to F93.~~ ~~Item
261 is, below, filed by a code review of F87 to F93 with 260, which is
[resolved](resolved/checkpoint-in-segment-order.md).~~ ~~*Nothing is filed at this severity* again:~~ Item 285 is, below, filed when
[Tests That Fail Under Load](flaky-tests.md) was begun: a fixture row twice found every chunk of a
put not yet committed gone after reclamation passes, which loses an object if the put then
committed, and which reading is right is not established. Items 260 and 261, filed by a code
review of F87 to F93, are resolved
([260, 273](resolved/checkpoint-in-segment-order.md), [261](resolved/archive-driven-once.md)).
Item 124, the one before them, is [resolved](resolved/unsorted-update-generation.md).
Items 9 and 31 were the two before it and are both [resolved](resolved-issues.md). ~~Item 441, below 285, was filed by M27's review
(2026-11-22): a key refused as a collision is answered as the key it collided with.~~ Item 441, filed by M27's review
(2026-11-22), is [resolved](resolved/key-named-beside-its-identity.md): a declared table's queries name their keys beside
their identities. ~~Item 453, below 285, is its twin on every other table, filed with that fix (2026-11-23): a key whose
whole 64-bit hash another key's has shares its partition, and nothing refuses it.~~ Item 453, its twin on every other
table, filed with that fix (2026-11-23), is [resolved](resolved/key-named-for-every-table.md) (2026-12-08): every table's
queries name their keys, and a sorted partition is its first key's.

~~One thread they shared is still worth pulling.~~ Both were about what happens when a copy read
from disk meets a copy already in memory: item 31's `scan` overwrote the in-memory copy, and
item 30 was the `Occupied` arm of the sorted table's `load_partition` throwing the disk copy
away without a word. Item 31 answered the question for recovery by removing the collision
entirely — nothing loads after a replay. **Item 30 closed the thread**, together with the two
defects found by reading its code: the unsorted table's arm replaced the resident copy and
charged the shard for both (item 120), and the collision was only reachable because a get did
not wait on a replicated apply's read already in flight (item 121). All three were reproduced
and fixed in one change ([Resolved #30, 120, 121](resolved/resident-copy-collision.md)). Both
tables now keep the resident copy, charge nothing, and log at `ERROR` if the two copies
disagree, and a partition has at most one read outstanding.

### 285. `discard_requires_a_committed_fact` finds a held put's chunks gone under load

`shoal/tests/cluster_fixture.rs` (`discard_requires_a_committed_fact`, *a put in flight lost a
chunk*, 27261); a put given up (`given_up` and `abandon`, `shoal-core/src/server/shard/objects/put.rs:597-640`)
and the reclaimer (`shard/objects/reclaim.rs`)

**High if it is what it looks like: a reclamation removed every chunk of a put not yet committed.**
The row holds a put before its commit (`HOLD_STAGER 8000`), waits until its three chunks are placed,
asks six reclamation passes 800 ms apart, and asserts all three are still held. Twice under load
none was (`left: 0, right: 3`). [F92](../features/reclamation-and-device-lifecycle.md)'s rule is that
nothing is removed but on the committed fact that frees it, and a put that then committed would
name chunks no device holds. The row's next assertion, that the held put was not refused, would
tell, but a run stops at the first.

There is a reading in which nothing is wrong. A put whose chunks were written but which failed
before its hold, as a stage answered late under load would fail it, is given up (`given_up`): its
id is retired, its chunks are reclaimed as they should be, and its client is told to put it again
under a new identity. The row's wait for three holders sees the chunks placed either way. A hold
that lapses during the passes is not such a reading: a commit after it makes the object current,
and one that fails answers the client without retiring the id.

**Established by running it**: in F97's workspace run and in the run of 2026-10-21, both at six
threads, each passing at three threads after ([Tests That Fail Under Load](flaky-tests.md)). Which reading is right is not.

**Fix direction:** have the row report the held put's answer and each pass's removals before it
asserts. A removal of the held put's chunks while its try is still registered is the defect; a try
given up before its hold is the load's.

**The row reports before it judges since 2026-10-27**: the held put's chunks counted after each
pass, the put's answer, and every node's reclaimer figures, when a chunk is gone.

---

### 566. A get of several partitions can lose one that could not be read

`shoal-core/src/server/tables/persistent/sorted.rs` and `unsorted.rs`, `handle` and `get`; `tables/persistent.rs`, `apply_failure`

**High: rows are missing from an answer that says nothing failed.** A get that names several partitions waits on a read of each that is not
resident. When one read fails and another is still in flight, the get is released with the failure, finds the failed partition `Absent`
(`skip_disk`), fills its slot with no rows and goes on waiting. `handle` had already taken the failure from the query's metadata, and
`apply_failure` puts one only on an answer, so with none it is dropped. The last read's release then answers every other partition's rows,
as a success. Its comment says the failure "travels on", and nothing carries it. If the failed read is the last to end, the get is refused
`ArchiveMissing` as it should be.

**Reproduced** on 2026-12-25, while building [F195](../features/partition-totals.md), on a sorted table of one shard with the archive of one partition
moved away. A get of it and four others, of a row each, answered four rows and no error with it named first, and an error with it named last:

```text
get [0, 20, 21, 22, 23]: error false rows Some(Some(4))
get [20, 21, 22, 23, 0]: error true rows None
```

The unsorted table's get has the same shape **by reading alone**. So does a second fault, in `exists`: it answers at once on a hit, or a read that
could not be asked for, while other partitions of it are parked, and each of those is released later with nothing to say it was answered.

**Fix direction:** keep the failure beside the rows in the get's pending state and answer it once nothing is waited for, as a total's `PendingTotal`
does. `partition_totals.rs` `one_unreadable_partition_of_several_fails_the_total` has the setup a test needs. `exists` should hold its answer the same way.

## Medium — robustness

### 208. A write that fits a client frame can make a log entry no peer frame carries

A write is bounded by the client's frame, and the entry it becomes is bounded by nothing. The
server reads a request against `networking.max_frame_bytes` (64 MiB by default), proposes the
row as a `Command`, and the group's leader replicates that command inside an append framed
against the peer link's bound, which is the same setting. The command carries the row's archived
bytes behind its own heads (`COMMAND_HEAD_LEN`, `shoal-proto/src/shared/protocol/peer/replicate.rs`),
and the append carries the entry behind a log id, a length and the request's heads. So a row
that fills a client frame to within a few hundred bytes becomes an entry that no append can
frame, even alone. Nothing checks it at the proposal (`shoal-core/src/server/shard/groups.rs`,
`replication/admission.rs`). By reading, the leader appends it to its own log and can send it
to no follower, so it never reaches a quorum: the write is answered unknown at its timeout, and
every entry after it in that group waits behind it in every member's batch, so the group commits
nothing more for as long as that leader leads. A new leader never held the entry, and would
truncate it from the old one's log when it returns as a follower.

Since [Resolved #202](resolved/append-batch-bytes.md) a batch always carries one entry, so such
an entry is sent alone and refused alone; before it, it was refused inside a batch of three
hundred. Either way a member owed it is never fed past it.

**Established by reading the source**, while fixing item 202. It has not been reproduced. The
reproduction is a fixture test: a cluster at a 4 MiB frame, one write of a row a few bytes under
4 MiB, and the members' applied indexes.

**Fix direction:** refuse a write whose command would not fit an append at the proposal, by name,
before it is committed: the bound is the peer frame less the append's heads, known when the
group is built. A write refused that way is one the client could split, which is the same answer
a frame too large already gets.

**Since [F73](../features/bodies-across-frames.md)** a bundle longer than a client frame can be
streamed to a server that assembles it, which would put a row past a peer frame within reach of one
send. A cluster node therefore refuses `networking.max_request_body_bytes` above its
`max_frame_bytes` by name at start, so the reach of this item is unchanged: a row a few bytes under
the frame, as before.

### 211. A bundle refused at its send loses its queries from the bench's record

A query the driver failed to send is meant to be sent again or recorded as failed, and a whole
bundle refused at its send is neither. `flush` (`shoal-loadgen/src/driver.rs`) moves the
worker's `buffer` into the bundle it sends, and empties `staged` only once the send succeeds.
When the send fails, the worker's error path pairs what is still staged with what is still
buffered, `staged.drain(..).zip(buffer.drain(..))`, to queue each query again or record it
failed. The buffer is already empty, so the pairing yields nothing, and every query of the
refused bundle is dropped: not ok, not failed, not retried. The consequences:

- An insert dropped this way was never acknowledged, so the verify pass does not count it lost.
- A preload that drops rows reports itself complete with fewer rows than the file holds.
- An arm after such a preload counts the missing keys as misses, and the run finishes with no
  error.

**Reproduced** while fixing item 210. On the tree before that fix, a preload bundle of sixty-four
rows refused with `PayloadTooLarge` left a preload of 36 rows out of 100, with nothing in the
capture's errors ([Resolved #210](resolved/bench-preload-frame.md#evidence)). Item 210 stops the
bench choosing such a bundle, but not this loss. `send` writes to the connection itself
(`ShoalQueryStream::send`, `shoal-client/src/client.rs`), so a connection that breaks while a
bundle is written takes the same path, as in a `kill` or `stop` arm. By reading, that bundle's
queries are dropped the same way, which makes an event arm's failure counts low. That half has
not been reproduced.

**Fix direction:** take each staged query from its own copy (`Staged::copy`, kept whenever
retries are allowed) rather than from the buffer, and record an insert with no copy as failed.
Record a refusal that sending again cannot cure, such as `PayloadTooLarge`, as failed rather
than retried: a query that was never sent keeps its attempt count, so it would be retried for
ever.

### 214. A bench feed keeps 4,096 rows ahead whatever their size

A table's insert feed parses rows ahead of the workers and holds up to `FEED_AHEAD` of them,
4,096 (`shoal-loadgen/src/feed.rs`), counted in rows and bounded by nothing else. A dataset of
rows of 1 MiB therefore holds up to 4 GiB in the driver's process before a worker has taken one,
and one of 4 MiB rows 16 GiB. On the lab the driver shares europa with a node of 8 GiB, so a
`shoaladm bench run` of wide rows can take the host's memory from its own cluster, or be killed
by the kernel before its first arm. The preload streams through the same feed.

A second bound beside it judges a run by the file's text rather than by its rows. The frame
check and the preload's bundle are sized by the file's mean row in bytes of text
(`TableScan::mean_row_bytes`, with `FRAME_HEADROOM` of four, `shoaladm/src/bench/orchestrate.rs`).
That is conservative for any honest encoding of bytes, which is larger as text than as a row,
and wrong for a row whose deserializer expands a short description into its bytes: the check
passes, the preload goes back to bundles of sixty-four, and the refused rows are lost as
[item 211](#211-a-bundle-refused-at-its-send-loses-its-queries-from-the-benchs-record) says.

**Established by reading the source**, while choosing how to drive
[X3](../object-storage/spikes.md#x3-bytes-through-the-tablet-groups), whose rows are 64 KiB to
4 MiB. X3 did not use the bench for this and other reasons
([X3's record](../object-storage/bytes-through-groups.md#the-harness)), so neither half has been
reproduced.

**Fix direction:** bound the feed in bytes as well as rows, by the parsed row's own size, which
`DeepSizeOf` gives every table's row; and size the frame check and the preload's bundle by the
largest row the scan parsed, measured the same way, rather than by the file's text.

### 215. A replication lane busy with wide rows is judged silent, and refuses forwarded writes

A write sent to a member that does not lead its group is hopped to the leader over the
replication lane (`ShardPeer::propose`, `shoal-core/src/server/replication/network.rs`), and the
hop is refused at once, `NotLeader`, when the lane "has answered nothing" for the hop's silence
bound. A hop already sent is given up on the same way, `OutcomeUnknown`. The bound is
`HOP_SILENCE`, raised to three heartbeats of the failover base, 1.5 s at the default, and silence
is the time since a request outstanding on the link was last answered (`silent_for`). Both came
from [Resolved #143](resolved/silent-partition-hops.md), where a peer that answered nothing was
cut off. A lane carrying wide rows over a full 1 GbE link is not cut off and still answers
nothing for that long. It refuses writes the leader would have taken.

**Reproduced by [X3](../object-storage/bytes-through-groups.md)** on the lab's three hosts at a
factor of three, with rows written by six streams spread over every member, about 64 MiB in
flight, the busiest link at 90 to 93% of 1 GbE. Every refusal but 23 shed at admission named the
lane's silence:
`NotLeader` with "… has answered nothing on the replication lane for 1.545s; the write was not
sent" or "the lease of … lapsed: no quorum acknowledged it within 5s", and `OutcomeUnknown` with
"the peer has answered nothing on the replication lane for 1.50s; the request was sent and may yet
land". By size, over four rounds:

| Rows | Preload sent again | Puts and overwrites refused | Small writes beside them refused |
| --- | --- | --- | --- |
| 64 KiB | none | none | none |
| 256 KiB | 21,246 to 25,467 times a round, 98,304 rows | 7,867: 5,409 `OutcomeUnknown`, 2,435 `NotLeader`, 23 `Shedding` | 75 |
| 1 MiB | 2,571 to 4,133 times, 24,576 rows | 1,207 | 13 |
| 4 MiB | 5 to 67 times, 6,144 rows | 19 | 1 |

A refusal that had in fact landed was sent again and stored twice: at 1 MiB the WAL writer wrote
1.11 to 1.17 bytes for each byte the preload stored, against 1.00 at the sizes that met no
refusal. Before the preload was made to send a row again until it was written, one round's
preload at 256 KiB gave up on 3,471 rows after eight tries each. The same rows on three nodes
over loopback, at 165 to 290 MiB/s and with nothing between them but loopback, were refused
nothing in any round. Which queue a hop's answer waited in, and why 256 KiB most, are **not
established**. By reading, an answer comes back on a link that also carries that peer's appends
to this node, and for the bytes in flight the appends of 256 KiB rows are the most entries of any
size that met a refusal.

**Fix direction:** judge a lane silent by what it received, not by what it answered. A link
that has received bytes on the replication lane within the bound is not cut off, which is the
only case #143's refusal is for. And keep a forwarded write's answer from queueing behind a
peer's appends, the way the client wire keeps small answers apart
([F73](../features/bodies-across-frames.md)).

**In part since [Resolved #284](resolved/a-burst-starves-its-replication.md)** (2026-10-27): a member's
requests unanswered past the hop silence count as its silence only while the member sends nothing for
as long, by member, so a leader whose appends reach a follower is waited on. That is the first half
of the direction above. The lab case has not been run since, and this item stays open until it is.

### 216. Writes faster than a node's merges hold it past its memory budget

A node's budget (`node_memory`, divided among its shards since
[Resolved #149](resolved/node-memory-budget.md)) is kept by eviction, and eviction takes only
partitions on the shard's LRU. A partition holding a write no archive has yet is not evictable
(`shoal-core/src/server/tables/persistent/unsorted.rs`, where every write takes its partition off
the LRU) until the merge of the segment the write was logged in marks it evictable again
(`mark_evictable`). So the rows a node holds are its budget plus every row written since its
merges last caught up, and nothing bounds the second term but the merge rate. A node written to
faster than it merges grows past its budget for as long as the writes go on, and back under it
once its merges catch up.

**Reproduced by [X3](../object-storage/bytes-through-groups.md)** on europa: one node at a
factor of one with a budget of 6 GiB, written rows of 256 KiB to 4 MiB at 560 to 970 MiB/s. Its
resident set reached 23.0 GiB in one 40 s put arm at 256 KiB, with 22.1 GiB of rows held as the
shards count them. A put or overwrite arm, or a preload, went past the budget in thirteen of its
sixteen cells, at 7.3 to 23.0 GiB. Its gets and mixtures, which write half as fast or not at all,
kept to the budget, and so did every arm of every other leg, since none wrote faster than its
nodes merged:
three nodes on the same host at a factor of three each took about 220 MiB/s, and the lab's 1 GbE
held its nodes to about 60. The settle after each arm brought the node back under its budget.
On a host with less memory than europa's 43 GiB, such a node would meet the kernel's OOM killer
before its budget.

**Fix direction:** hold a write's admission, not only a read's partitions, to the budget. A
shard over its budget with nothing evictable is behind its merges, and can refuse or slow writes
until they catch up, the way a group's `pending_bytes` bounds what is proposed and not yet
answered.

### 369. `an_empty_group_moves_off_a_failed_device_without_a_slot` found a position missed among its puts after the moves, under load

`shoal/tests/cluster_fixture.rs` (`an_empty_group_moves_off_a_failed_device_without_a_slot`, *16 puts after the
moves left 1 positions missed*, 29216)

**Medium until its cause is known: a put after the moves left a position missed.** Item 250's row fails node
two's first device with every node's move drivers held from admission, waits until every placement group has
moved off it, then puts sixteen objects of 1 MiB through node zero and asserts two things: no put placed a chunk
on the failed device, and node zero's pool counted no more positions stale or rebuilt after the puts than before
them. In ws11 the first held and the second did not: one position more.

**Established by running it** (2026-11-06): once, in [F132](../features/whole-partitions-in-answers.md)'s
workspace run at six threads (ws11 on [Tests That Fail Under Load](flaky-tests.md)), and passing alone at three
threads after. Not established: which position, on which device, and why. A put commits once `k + f` holders
have staged and marks a slow holder's position missed ([F86](../features/replicated-pools.md)), so a holder
slow under load would raise the count with no defect; a put placing on a group the moves had not settled would
raise it too, and the counter cannot tell the two apart.

**A second time** (2026-11-18): the same message in M26's workspace run at six threads (ws28), one position more,
passing alone at three threads after. Neither run kept what tells a holder slow under load from a put placed on a
group the moves had not settled, so since that run the row reads every leading copy's placement groups whose missed
record names a stripe, as its puts end and again at its count, and a failure prints them beside the failed device's
id: each with its positions, so the missed position's device is named.

**What the next failure must keep:** the child logs of this row (`SHOAL_CHILD_LOG_TESTS`), and the row's report of
the positions its puts missed, which it prints since ws28; ~~the row prints the count alone today~~. `an_operator_fails_a_device_and_its_groups_move_off_it`, whose last check is the same count after 24 puts
through every node, would want the same report.

### 471. A page's merge polls hold their shard past 100 µs about forty times a 64 MiB page

`PendingWalk::finish` (`shoal-core/src/server/tables/walk.rs`) and a scan page's task
(`shoal-core/src/server/shard/scan.rs`), counted by `WalkClassFigures::polls`
([Resolved #375](resolved/page-hold-was-a-shared-cpu.md)); ~~unattributed~~ attributed by their parts, and a get
waits for them (2026-12-12), its fixes filed as [O223](optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll),
[O224](optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short),
[O225](optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)
and, since O223's runs, [O244](optimizations.md#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run),
and since O225's, [O245](optimizations.md#o245-a-zen1-client-pages-cut-alone-holds-its-merge-past-100-µs-a-few-times-a-run)

**Low, against [W7](../future-work/scans/isolation.md#the-budget)'s step clause.** A page's merge, its wave
readers and a scan page's task run on their shard's thread in its scan or medium queue. Since Resolved #375
each of their polls is counted by the wall. Beside back-to-back pages of one archived 64 MiB partition in
records of 1 MiB, on europa, one shard in release, ten runs of each path:

| Path | Merge polls past 100 µs | Task polls past 100 µs | Reader polls past 100 µs | Longest poll |
| --- | --- | --- | --- | --- |
| The admin walk, a page of the whole partition | 500 to 505 in 12 pages | none | 0 to 2 | 140 to 199 µs |
| A client's scan, pages of 1,000 rows | 477 to 504 in 528 pages | 251 to 408 in 528 pages | none | 147 to 221 µs |

None passed 1 ms, and the loop's own steps were at most 14 µs. W7 allows no step of a scan longer than
100 µs, and these polls hold the same thread.

**Established by measuring it** (2026-11-29, `page_holds::what_a_large_partitions_page_holds_its_shard_for`).
~~Not established: what in a poll takes the time, and whether a get waits for it. The scan queue's tasks
yield through glommio's `yield_if_needed`, which gives the thread up only once the queue's 100 µs slice
ends or another queue has work. So a poll may run past 100 µs only while nothing else waits, which costs a
get nothing, or it may run 150 µs of work between two yields, which a get arriving inside it waits for.~~
Beside a client's scan on a core of its own, a resident get's p99 was 52 to 57 µs against 44 to 45 µs alone,
and its longest 618 to 780 µs against 145 to 456 µs. That rise is within W7's read clause, and is the size
such waits would have.

**Attributed by measuring it** (2026-12-12, at `014168d0`). While a test records them
(`faults::record_long_polls`), each merge or task poll past 100 µs is kept with its wall split into the parts
its work ran (`step_clock::enter_poll_part`), its start on the monotonic clock, and the kernel's faults and
switches inside it. `page_holds` sets each beside the get in flight across its end. Six runs on europa,
governor powersave, the shard on cpu 8 alone, four on mimalloc at a purge delay of 100 ms and two on the
system's allocator, which made no difference. Every figure is in
`../shoal-benchmarks/shoal-spike-scan/results/i471/`, its predictions written first:

| Path, polls past 100 µs | A run's | Held most by | Mean wall, by part | With a get in flight across their end | Those gets, p50 | Every other get, p50 |
| --- | --- | --- | --- | --- | --- | --- |
| A walk page's merge | 503 to 504 in 12 pages | `look`, every one | 116 to 122 µs, all of it the look | 461 to 462 of them | 258 to 271 µs | 25 µs |
| A client page's merge | 432 to 480 in 516 pages | `fit`, all but 1 to 10 | 104 to 106 µs: fit 59 to 60, look 45 to 47 | all but 2 | 150 to 159 µs, the two kinds together | 25 µs |
| A client page's task | 10 to 61 in 516 pages | `chunk`, every one | 103 to 107 µs: chunk 76 to 83, rows 14 to 17, count 6 to 8 | all but 0 to 2 | | |

Each poll's own cpu was within a microsecond of its wall, with no involuntary switch but one in six runs, so
the work was the poll's own. What holds them:

- **A walk page's merge poll is ~~one record's look~~ two records' looks** (corrected by O224's runs,
  2026-12-22). `fold_piece` validates a whole record of 1 MiB and counts its live rows in one call (the table's
  fold), and its step (`Steps::take`) checks for a preemption only after it. ~~The scan queue's preempt timer,
  100 µs from the last io poll, has always fired by then, so every poll is exactly one look and every look past
  100 µs is a long poll. About 100 µs of a look is the validation: a task's count of a 1,000-row piece's live
  rows is 6 to 8 µs.~~ A look takes about 58 µs on europa, so the scan queue's preempt timer, 100 µs from the
  last io poll, fires inside a poll's second look: 42 long polls a page of 85 records, here and in O224's runs.
  Under O224's budget a poll ends after its first look, and the longest was 82 to 102 µs.
- **A client page's merge poll is its cut and its look.** A page of 1,000 rows ends inside a record: its fit
  and split find where (`walk_edge`), then the merge looks at the piece it hands out, with no step between
  until O223 put one there (2026-12-22).
- **A client page's task poll is a chunk.** A chunk's draw, serialize and place, after the rows gathered for
  it. The task's long polls were 251 to 408 in 528 pages when this was filed, and are 10 to 61 now.
- **A get waits for them, and cannot cut one short.** A get's socket readiness is a `PollAdd` on glommio's
  main ring (`glommio/src/net/stream.rs`, `sys/uring.rs`'s `ring_for_source`), never its latency ring, and
  `yield_if_needed` yields only at a latency-ring event: in practice the preempt timer, armed at each io poll
  at the shortest goal of the queues then active, 100 µs while the scan queue is. It never sees whether
  another queue has work. A get in flight across a long poll's end had waited for 104 to 120 µs of it at the
  median, nearly all of it. They were 0.1 to 0.2% of the gets beside, so the p99 stayed within W7's read
  clause. Beside a walk page each such get was in flight across the ends of about two long polls (461
  polls to 240 gets) and took 258 to 271 µs~~: why is not established. A get passes through several queues,
  its connection's, the loop's and a partition read's, and the scan queue seems to run a poll between two of
  them~~. Why is established by reading glommio's scheduler (2026-12-22,
  [O242](optimizations.md#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll)): a queue woken at an io poll is given the busy queue's
  vruntime plus one, so a get reaped at the poll after its arrival waits for one more whole scan poll.

**Fix direction**, each filed with what it costs, decided with the user to be taken up apart (2026-12-12):

- a poll that ends by its own clock, since a get cannot end it
  ([O224](optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)): a
  preempt request in the glommio fork, made by a scan step once its shard's last io poll is some 40 to 50 µs
  past. **Applied** (2026-12-22) as `scans.poll_budget`, 40 µs: in `page_holds` on europa a walk page's long
  merge polls fell from 1,300 a run to none, and a client page's long polls with a get across their end from
  675 to 837 a run to 168 to 579, the rest its cut and look together, while every get's p99 beside client
  pages rose from 70 µs to 87 to 98, inside W7's read clause. On the lab
  (twelve rounds, 2026-12-22) every member's long scan polls fell, a Zen1 member's task polls past 100 µs scanning
  alone by seven eighths, and neither a full scan's rate nor the cell's read p99 beside it moved. What is left is
  the bullets below: ~~a client page's cut and look in one poll~~ since O223 a chunk alone past 100 µs once or
  twice a run, a Zen1 look not measured, and a get that still waits for two polls, now shorter ones
- a step between a page's cut and its look, and before a chunk's serialize
  ([O223](optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll)), which
  ~~shorten nothing until O224 ends a poll at one~~ are what is left of the client path's long polls since O224.
  **Applied** (2026-12-22) as a step between the cut and the look alone (`Steps::between`): in `page_holds` on
  europa, eight runs alternating a build before it and one with it, a client page's merge polls past 100 µs fell
  from 302 a run to none, and its long polls with a get across their end from 223 to 1 or 2, every one a chunk
  alone, while every get's p99 beside client pages rose from 87.5 to 94.5 µs, inside W7's read clause. No step
  went before a chunk, since the row loop's step falls on the row that fills one
  ([the record](../../../shoal-spike-scan/results/o223/README.md));
- a chunk's draw, serialize and place under 100 µs ([O244](optimizations.md#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run)): one or two a run pass it alone on europa,
  97 to 129 µs of a poll, each with about a chunk root's pages faulted in, not attributed;
- ~~a record's look under 100 µs~~ **done**: a record's look under 100 µs
  ([O225](optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)): a smaller record bound, or
  no validation of a record its reader verified by checksum, a decision of its own, ~~and~~ not needed on europa since
  O224 ends a poll at one look, ~~and not measured on a Zen1 host~~ but on titan a look takes about 221 µs, nine tenths
  of it validation, so every record a page reads holds a poll past 100 µs; the user chose (2026-12-22) to skip a
  verified record's validation on the scan path ([the record](../../../shoal-spike-scan/results/o225/README.md)).
  Applied (`4f3ef30f`): on titan's walk at 40 µs no merge poll passes 100 µs in four runs, against 2,436 a run, and
  a get beside the pages waits 163 µs at p99 against 491. Titan's client pages still hold 1 to 4 merge polls a run
  past 100 µs, each a page's cut alone
  ([O245](optimizations.md#o245-a-zen1-client-pages-cut-alone-holds-its-merge-past-100-µs-a-few-times-a-run));
- a get's queue placed ahead of a busy one when it wakes ([O242](optimizations.md#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll)), so it waits for the rest of
  one scan poll rather than another poll after it: every queue's turn on every shard, a decision of its own.

### 498. Softirqs on a Zen1 shard's cpu hold an ordered read's index step past 100 µs on its own cpu

titan's and hyperion's interrupt routing (`/proc/irq/default_smp_affinity`, each device's `smp_affinity`, RPS);
`shoal-core/src/server/step_clock.rs` (`StepClock`, which reads a step's cpu from `CLOCK_THREAD_CPUTIME_ID`)

**Low: what [Resolved #487](resolved/ordered-index-steps-held-to-their-time.md) left of item 487, the host's and not
the step's.** The lab kernels count interrupt and softirq time as the cpu of the thread they interrupt, and titan and
hyperion take their network's interrupts on every cpu (`default_smp_affinity` `ff`, irqbalance inactive). In M27's
side cluster's quick attribution round (2026-12-20, `i487-lab` at `4ecc9346`), 28 of the 73 index holds on titan and
hyperion past W12's 100 µs on their own cpu had a net-rx, net-tx or timer softirq of 20 to 150 µs inside them, without
which each was under it, and 4 more had the step clock's own `clock_gettime` of its thread's cpu lengthened to 44 to
85 µs by one. A step held to 50 µs is past 100 µs with a softirq of 50 µs inside it. At #487's fix, in one quick round of the lab branch rebased onto it (2026-12-21, `i487-lab-fix`), softirqs held 93 of the 211 holds past 100 µs on titan and hyperion (12 and 81), and the step clock's `clock_gettime` 8 more, about half; [item 499](#499-an-ordered-reads-index-holds-on-a-zen1-host-still-spend-100-µs-of-their-own-on-m27s-side-cluster) is the rest.

**Established by measuring it** ([the record](../../../shoal-spike-scan/results/i487/README.md)): each hold joined by
`holds.py` to a bpftrace record of every softirq past 20 µs on its cpu.

**Not the step's to bound.** A timer softirq runs the TCP timers of the sockets last processed on its cpu, the shard's
own among them, and a net-rx softirq lands where the NIC's queue interrupt or RPS sends it. Steering the devices'
interrupts and RPS off the shard cpus is the hosts' change, the user's call, and whether W12 should judge a step by its
own cpu less the interrupts its cpu took is a decision of its own.

**Fix direction:** decide with the user: steer titan's and hyperion's NIC interrupts and RPS to the cpus no shard
holds and measure again, or judge W12 by a step's time less its interrupts.

### 499. An ordered read's index holds on a Zen1 host still spend 100 µs of their own on M27's side cluster

`shoal-core/src/server/tables/storage/fs/order_index/mod.rs` (`OrderIndex::page`, `finish_range`, `TIMED_EVERY`);
`shoal-core/src/server/shard/scan.rs` (`read_ordered`, a chunk's place, the pace); `shoal-core/src/server/tables/walk/ordered.rs`

**Low: what [Resolved #487](resolved/ordered-index-steps-held-to-their-time.md) left of item 487 that is the
engine's.** At #487's fix M27's exit side cluster still counted 170 of 2,984,621 index steps on titan and hyperion
past W12's 100 µs on their own cpu in four rounds (2026-12-21), where 162 of 2,354,694 were before it. One quick round
of the lab branch rebased onto the fix (`i487-lab-fix`) split 211 holds past 100 µs on the Zen1 hosts: about half
softirqs (item 498), and the rest the hold's own work:

- **A page read into a cache not yet full**, after a restart, still makes its 4,112-byte page, with 1 to 5 faults and
  sometimes a `madvise` inside: 25 holds, fills of 110 to 214 µs. #487 writes a read over the page a full cache lets
  go of; a cache filling has none to let go.
- **A merge at 0.45 to 10 µs a key**, many times the 340 ns a key the steps average: 38, 14 of them resumed after a
  page read. A range reads its clock every sixteenth key, so a merge this slow runs up to 16 keys past its time.
- **A fill that read no page**, its runs' cached pages looked over in 74 to 114 µs: 19.
- **A chunk's serialize** of its 21,664-byte root after a restart: 10. **The pace**, the hand-out and the step's rest:
  18.

**Established by measuring it** ([the record](../../../shoal-spike-scan/results/i487/README.md)), each hold's parts on
its wall clock joined to a bpftrace record of the softirqs on its cpu. Not established: the trace records no softirq
under 20 µs, so a merge or fill held by several shorter ones counts as the hold's own, and why a key costs so much more
in these holds than its mean (a cache made cold by the cell's work between polls is the likeliest).

**Fix direction:** first a trace at 5 µs over the merges and fills alone, to tell interrupts from the hold's own work;
then a cache whose pages are made once, at its start, so no read allocates; a clock read every fourth key once a range
has resumed after a read; a chunk's root serialized into room the shard keeps (~~open~~ a scan in rows' chunk roots since
[O230](optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps), `KeptRoot`; an ordered page's are not, filed as
[O247](optimizations.md#o247-a-scans-pages-in-partitions-ordered-pages-and-listings-still-free-their-buffers-on-the-connections-shard)).

### 500. A wake's opening scan read is judged by its own bytes alone, though the reads placed beside it share its device

`shoal-core/src/server/scans.rs` (`TablePace::end_place`, `AWAKE_RISE`)

**Low: what [Resolved #488](resolved/scan-cost-unlearned-past-a-wake.md) left.** #488 judges a wake by the read that
opened it: the device was awake if that read took no more than twice what its own bytes were learned to cost. But
every read placed before the opener ends is in flight beside it on the same device, and a drive serves them in any
order, so an opener answered after its siblings has waited for their bytes as well, and its wake is judged asleep
though the device was awake. Its reads then teach nothing, as before #488. A device whose reads answer in microseconds
is never judged awake at all: an opener's time is its completion's, placement to end, which on europa's Optane (1 ns a
byte, 33 µs for 32 KiB) is more than twice its bytes' cost.

On M27's side cluster at #488's fix (four rounds, 2026-12-21) 36 to 51% of the reads titan and hyperion took for
wakes during a round's read of whole rows were taught, and none of europa's 1.1 to 1.7 a second. Each device's cost
still relearned within the read's first 100 s, and the read made 807 rows a second [672, 841].

**Established by reading the source**: the verdict is `took <= time_at(bytes, cost) * AWAKE_RISE` with the opener's
bytes alone. Not established: how many of the wakes the lab set aside were awake.

**Fix direction:** judge the opener against every byte placed in its wake before it ended, as the window's busy time
is judged, with a floor of a read's least time on the device; a unit test with an opener ending after its beside reads.

### 495. A listing of recently read rows holds a capture step past 1 ms on its own cpu a few times an arm since O190

`shoal-core/src/server/shard/scan.rs` (a scan page's capture step, timed by `StepClock` as `captures`, its parts by
`CaptureClock`: the view's `Rest`, and the step's `Rest`); `shoal-core/src/server/tables/persistent/unsorted.rs`
(`walk_row`, O190's capture of an `Accessible` row as its fields)

**Low, against [W7](../future-work/scans/isolation.md#the-budget)'s step clause.** On the lab, o190-beside-the-cell's
four rounds (2026-12-17, M26's side cluster at 10 GiB a node, the cell beside 50 listings of `Inline` back to back,
every copy of every row got after the restart; [the record](../../../shoal-spike-scan/results/o190/README.md)): with
a recently read row captured as its fields (O190, side B), four of the twelve member-arms had a capture step held
0.56 to 2.78 ms on its own cpu, three of those steps past 1 ms (two on europa in one arm, the longer 2.13 ms; one on
titan, 2.78 ms). With the row shared whole as before O190 (side A, `faults::capture_resident_whole` armed), the
longest capture step of all twelve member-arms was 148 µs on its own cpu. Each of the four counted 49 to 167 keys and
no rows, with no page fault and no switch (`captures.longest`): three were held by their view's rest, the call to the
table's storage, the view made around its scan and what the capture dropped as its plan ended, and one, titan's, by
the step's rest, its table's dispatch and the page made.

**Established by measuring it**, four rounds a side, ABBA by round, one build with the side switched by the node's
environment. Three steps in four arms against none in four is few, so whether O190 brought them or the rounds drew
them is not settled either.

**Not established: what held them.** The captures keep only each member's longest step whole. By reading, mimalloc's
purge fits: it holds a poll for 1 to 2.5 ms as a run of `madvise(MADV_DONTNEED)` calls back to back, each a system
call counted as the thread's own cpu, landing inside whatever step frees past its delay (reef's note
`allocator-bursts-are-runs-of-calls`, [O230](optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps)).
Side B's encode steps allocate and free each row's fields on the loop, about 13 million an arm, where side A's
allocate nothing for a row.

**Fix direction:** attribute first: `o180-alloc.bt`'s madvise trace, or `o180-steps.bt`'s per-step split, on the Zen1
hosts beside `o190-lab.sh`'s side B for a quick round. If it is the purge, a fields capture's buffers kept in the
room the shard keeps between steps (as [O202](optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps)
did for an encode step's copies) would keep them out of the loop's steps.

### 501. A leader that lost an archive still counts a copy quarantined just after the map lifts its quarantine, under the workspace's load

`shoal/tests/cluster_fixture.rs` (`a_leader_that_lost_an_archive_hands_its_lead_on_and_is_repaired`, `wait_member_quarantined`)

**Low, possibly the row's own: an assertion of what a node holds.** In I488's workspace run (2026-12-21, at
`28aff692`, in `/optane/shoal-target`, europa's tmdb node stopped) the row failed at `cluster_fixture.rs:25619` with
*left: 1, right: 0*: once node zero's committed map named none of the old leader's copies quarantined
(`wait_member_quarantined(.., false, ..)`), the old leader's own `GROUPS` still counted one copy quarantined now
(`quarantined: 1`; over its life `integrity.archives_missing` 1 and `integrity.quarantined` 4, and 4 snapshots
installed onto it). It passed alone after, three times in three (5.9 s each).

**Not established.** By its source the row reads two views: the wait reads node zero's committed member record, the
assertion the old leader's own shards, which take the lift when the map carrying it reaches them, so under load the
second can lag the first. A second quarantine, set by an archive pass after the first was lifted while the row's
compactions went on, would read the same.

**Seen again, and alone.** I490's three workspace runs (2026-12-21, on its diff over `ead7b589`, in
`/optane/shoal-target`, europa's tmdb node stopped) failed it in two, I490a and I490c, at `cluster_fixture.rs:25788`
(the row moved, unchanged), each view the same: `quarantined: 1`, a Note copy `Unreadable` on the old leader, which
no longer led that group, `integrity.quarantined` 4, and 4 and 3 snapshots installed onto it. Run alone after I490c,
at the same tree with europa's tmdb node running, it failed two times in three (5.1 s each) and passed once (6.0 s), so a
loop of the row alone should reproduce it. The row starts no move, so I490's hold, which only a move's driver reaches
(`MoveContext::commit`), is not on its path (`driving_moves` 0 in both views). O226's workspace run (2026-12-23, at
`c12896de`) failed it the same way, `quarantined: 1` on the old leader, and alone after, europa's tmdb node running, it
failed two times in three (5.2 s each) and passed once (6.0 s). O227's (2026-12-23) and O230's (2026-12-24, at `10289338`)
failed it the same way at `cluster_fixture.rs:25788`; alone after O230's, europa's tmdb node running, it passed three
times in three (6.0, 5.4 and 5.6 s), so a loop of it alone does not always reproduce it. O233's (2026-12-24, at
`085e402d`) failed it the same way at `cluster_fixture.rs:25788` (`integrity.quarantined` 4, 4 snapshots installed
onto the old leader); alone after it, europa's tmdb node running, it passed three times in three (5.4, 6.0 and 6.0 s).
M40's (2026-12-26, F174's diff over `d9fc9184`) failed it the same way at `cluster_fixture.rs:25950`; alone after it,
europa's tmdb node running, it passed, failed the same way (5.11 s) and passed. F177's (2026-12-26, its diff over
`b4450411`) failed it the same way at `cluster_fixture.rs:25950`, with no scan run in it; alone after it, europa's tmdb
node running, it failed five times in nine, and at `b4450411` itself, built apart, three times in nine. M40's review's
(2026-12-27, its diff over `ae94661a`) failed it the same way at `cluster_fixture.rs:25950`; alone after it, europa's
tmdb node running, it passed three times in three (6.00, 6.01 and 5.91 s). I506's (2026-12-28) and I538's (2026-12-29)
failed it the same way at `cluster_fixture.rs:26212`; alone after I538's, from `/optane/shoal-target`, it failed once
(5.19 s) and passed twice (5.47 and 6.05 s). I540's (2026-12-29) failed it the same way at `cluster_fixture.rs:26241`
(the row moved, unchanged); alone after it, from `/optane/shoal-target`, it failed three times in three (5.12, 5.12
and 5.11 s). I541's (2026-12-29, europa's tmdb node running) failed it the same way at `cluster_fixture.rs:26241`;
alone after it, from `/optane/shoal-target`, it passed three times in three (6.00, 5.73 and 6.00 s). Every failure
alone ends at 5.1 to 5.2 s and every pass at 5.5 to 6.0 s, so a failing run is one that asserts sooner.

**Fix direction:** have the row wait, within its bound, for the old leader's own `quarantined` to read 0, and its
`integrity.quarantined` to stop rising, before it asserts, as item 485's row learned to; if it fails so, log the copy
still quarantined, its reason and the map version that set it.

### 554. A declared table's index step on europa passes W12's step clause by 9 µs in two rounds of eight

`shoal-core/src/server/tables/storage/fs/order_index/` (a commit's pages, `mod.rs`; a merge's, `merge.rs`) and
`shoal-core/src/server/tables/storage/fs/compactor.rs` (a merge's following of its partitions in the index); the lab
branch's long-poll log, [M27's exit again](../future-work/scans/m27-exit-again.md#the-step-clause)

**Low, established by measuring it.** Found by M27's exit run again (2026-11-27 and 28), and filed at M27's delivery
(2026-12-30), when the user decided its miss is recorded and traced after it. On europa's `insert100` arm of X21's
writes leg, in process, eight rounds, a declared table's longest index poll was 141 µs, where W12's step clause allows
the longer of the two controls' longest stretches, 131 µs (the ALU control's 105, the memory control's 131). It passed
its bound in two rounds of eight, each against its own round's control too: round 5's longest poll 115 µs against 112,
round 8's 141 against 115. 18 of 244,011 index polls passed 100 µs. The first run held this arm by 37 µs, its longest
113 µs; every other arm on both hosts held, titan's `insert256` only by one round's ALU stretch.

By the phase of each long poll's longest stretch: 11 unmarked, 5 a commit's pages written, 2 a merge's pages written.
"Unmarked" is where a merge's following of its partitions runs, since it marks no phase of its own, among whatever else
of a commit set's polls began before its first mark.

Not established: which work the unmarked polls are, since the following marks no phase; and whether europa's
memory-wide stalls ([Resolved #434](resolved/memory-wide-stalls.md)), which the memory control is there to meet, are
inside them.

**Fix direction:** give the following a phase of its own on the lab branch, run europa's `insert100` again on today's
tree with both controls, and attribute each poll past the clause from the long-poll log; then bound the part that
holds it, as [O196](optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)
bounded a step's tail, or record it as europa's with the user.

### 553. A declared table's update p99 and its inserts at depth 256 on europa miss W12's line by a little

`shoal-core/src/server/tables/storage/fs/order_index/` (an entry's work at apply, and a commit's); X21's writes legs,
[M27's exit again](../future-work/scans/m27-exit-again.md#the-p99-and-saturation-clauses-on-the-indexs-part)

**Low, established by measuring it.** Found by M27's exit run again (2026-11-27 and 28), and filed at M27's delivery
(2026-12-30), when the user decided its misses are recorded and traced after it. On europa, in process on X21's writes
legs, a declared table with its index (`on`) against the same table without it (`off`):

- **`update100`'s p99** was 1,124 µs [1,102, 1,195] against `off`'s 1,062 [1,050, 1,089], 1.059: within W12's bound
  of 1,168 at the median, but the ranges disjoint by 13 µs, which the clause counts as missed. The first run's 1.038
  held.
- **`insert256`'s inserts a second** were 106,682 [102,140, 109,934] against `off`'s 119,274 [114,331, 123,964],
  0.894: past the clause's 10%, the ranges disjoint. The first run's 0.907 held.

Titan held both, at 0.996 and 0.999. Between the runs both declared sides slowed on europa where
[Resolved #441](resolved/key-named-beside-its-identity.md)'s key names fall: `off`'s `update100` p99 rose from 1,002
to 1,062 µs and its job cpu a write from 454 to 605 ns. An entry's index work at apply was 1,143 ns, the first run's
1,197.

Not established: whether the index's part grew or the run moved, which two runs cannot say.

**Fix direction:** run europa's writes legs again on today's tree beside `off` and `placed`, an entry's work at apply
timed, in enough rounds to tell the run's drift from the index's part; if the index's part is past the line, profile
`update100`'s and depth 256's job cpu a write `on` against `off` and take what it names, else record the miss as
europa's with the user.

### 552. An object device whose media the probe cannot read is served as solid state whatever its class says

`shoal-core/src/server/devices/mod.rs` (`DeviceState::rotational`, the probe's word alone), and every reader of it:
`claim.rs`'s disk rules, `objects/executor.rs`'s split of a disk's slices, the recovery ceiling and the object store's pace

**Low, established by reading the source.** Found while fixing item 541 (2026-12-29). A device's `rotational()` is the
probe's `Facts::rotational`, and a device on a filesystem whose mount names no block device, a ZFS dataset as ZFS is
accepted with a warning, has no disk's word on it: `rotational` is false and `media_guessed` true. Such a device of
class `hdd`, in a pool whose `media` is `rotational`, is then served as solid state:

- **none of a disk's rules hold it** (`rotational_rules` returns at once): XFS alone, one slice, a journal on an SSD;
- **its slices share executors with solid state slices**, where F91 puts every disk's slice on an executor of its own;
- **its recovery ceiling is an SSD's** (`DeviceSpec::recovery_rate(false)`);
- **its pace is gated**, since the object store hands `Paces::of_media` the claim's word, `Some(false)`.

Since [Resolved #541](resolved/root-media-unread.md) the claim warns of it truly (*the kernel names no media for this
device, … so it is served as solid state; its class says hdd, which it keeps*), and a pool's readiness warns that its
devices' kernels disagree. Nothing else does.

**Fix direction:** where the probe guessed, take the device's media from what the operator wrote, its pool's `media`
or its class, as a root's named media decides a table's pace; or refuse such a device unless its configuration names
its media.

### 551. Nothing caps the connections a principal holds, nor how fast it opens them

`shoal-core/src/server/shard.rs` (the client listener's acceptor, `ServerMsg::NewClient` and `ClientGone`)

**Low, established by reading the source.** Found while fixing item 538 (2026-12-29).

- **What a connection costs.** Every connection a client opens costs its node an accept, a TLS handshake and a SCRAM
  exchange on the shard that accepts it, and two broadcasts to every shard: `NewClient` as it opens and `ClientGone`
  as it ends. Nothing caps how many connections one principal holds, nor how many it opens a second, so a client that
  opens and drops connections in a loop spends every shard's loop on them.
- **The unauthenticated half is item 63**: a peer that fails its proof is not limited either. This is the half a
  principal that authenticates drives.
- **What item 538 adds.** A revoke of a principal's last `critical` closes each of its Critical connections at its
  next frame, which its client replaces once
  ([Resolved #538](resolved/critical-judged-by-table.md)). The connection that replaces it is judged at its hello and
  carries no watch, so a revoke closes each Critical connection once and no more.

**Fix direction:** a bound on the connections a principal holds on a node and on those it opens a second, judged
after the proof at the acceptor and refused by name past it, beside item 63's bound before the proof.

### 549. A failed device's rebuild beside light gets halves their rate and raises their p99 four times

`shoal-core/src/server/objects/executor.rs` (a Bulk piece at its device's gate, [F179](../features/latency-levels-in-the-object-store.md));
the device's gate and its hold ([F175](../features/latency-levels-at-a-device.md), `levels.bulk.hold` and `depth`)

**Medium, established by a lab run, ~~its cause not isolated~~ its cause isolated on 2026-12-27: the rebuild's own I/O
at its unpaced rate** (`i549-cause`, below). Its first fix, a device's gate kept by its drive, was delivered on
2026-12-28 as [Resolved #549](resolved/device-gate-by-drive.md) and changed nothing measurable in it (below), so the cost
stays here whole. Found by [M40's exit](../future-work/scans/m40-exit.md#row-4-a-rebuild-and-a-scrub-at-saturation)
(2026-12-27), on the tmdb schema's side cluster at the exit's build, `get100` of 1 MiB objects, two rounds. With a
pool device failed, the gets beside its moves fell from 242 a second to 130 at 2 in flight, their p99 from 21.3 ms to
86.9 [76.5, 97.3]; at 16 in flight, saturation, from 413 a second to 355, their p99 from 159 ms to 224 [185, 263],
past W7's budget, both disjoint. A deep scrub of the same pool cost them nothing measurable: 0.97 of their rate and
a p99 1.10 times before at 2 in flight, 1.00 and 1.00 at 16. [M23's exit](../future-work/scans/m23-exit.md#the-drivers-1),
before M40, measured a device failure under `rw50` at 2 in flight, a different workload, its get p99 32.5 ms during
against 29.0 with no event.

**Two causes fit, by reading the figures.** The gets fell the second the device failed (267 a second to 109 within
4 s), and the bench's window ends before the moves settle, so neither is ruled out:

- **The rebuild's I/O at an open gate.** During the failure at 2 in flight titan's gate was open for 0.98 of its 8,220
  Bulk takes, hyperion's for 0.44 and europa's for 0.16; at 16 titan's for 0.97. A Zen1 member's 970 EVO that takes
  a 1 MiB Standard read every 10 to 20 ms is past the 5 ms hold between most of them, so a Standard read can arrive
  behind `depth`, 16, Bulk I/Os. A rebuild's I/Os include its writes and syncs, which on a 970 EVO are what the
  foreground waits for ([X12](../object-storage/recovery-scrub-rates.md#2-a-rebuilds-destination)). A
  scrub's open-gate takes are reads alone.
- **The failed device's own gets**: a get whose copy was on it, answered from another copy after a failure.

**Isolated: the rebuild's own I/O** (2026-12-27, before M40 was delivered as decided with the user,
[the record](../future-work/scans/m40-exit.md#item-549s-cause-isolated), its figures in
[i549-drivers.md](../../../shoal-spike-scan/results/m40/i549-drivers.md)). The drivers' failure arm at 2 in flight, four
rounds a side on the exit's build, the predictions first. At the defaults the gets beside the failure ran at 0.573
[0.515, 0.594] of their rate before it and their p99 at 2.79 [2.59, 3.01] times. With every gate shut by a 1 s hold,
the rebuild at its floor, at 0.832 [0.821, 0.867] and 1.50 [1.33, 1.54] times; with the rebuild's bytes held to 16 MiB a
second by its devices' `recovery_ceiling`, titan's gate open as at the defaults, at 0.803 [0.790, 0.821] and 1.57
[1.45, 1.64] times. Both are disjoint from the defaults on both figures and not from each other, so slowing the rebuild
either way buys back most of the cost, which the failed device's own gets would not. A 50 ms hold left titan's gate
open for 0.977 of its takes, and `depth: 4` moved nothing, titan's Bulk I/Os being writes; both were dropped after the
quick passes.

**Why titan's gate stays open.** A failed device's copies move by host, so the copies on titan's failed pool device
are rewritten to its other pool device, 5.45 GiB to `/xfs2`. A device's gate is kept by its filesystem's
`major:minor` (`probe`), so each of titan's LVM volumes, its root with the tables and its two pool volumes, has a gate
of its own, though all three share its one 970 EVO. `/xfs2` takes few Standard I/Os of its own, so its gate stays open
for 0.986 of the rebuild's takes and its writes go unpaced, up to the solid state recovery ceiling of 256 MiB a second,
~~beside the foreground's reads on the same drive~~ beside the tables' WAL on the same drive, which the fix's A/B found
carries almost none of the gets' reads (below). Before M40 the same rebuild ran on its slice's idle time, which the
same volume's slice also had, so whether M40 changed this cost is not measured: M23's exit ran another workload.

**Fix direction:** ~~isolate first. Run the drivers' failure arm on a side whose gate stays shut between sparse gets
(`levels.bulk.hold: 50ms`) and on one at `depth: 4`, against the defaults, at 2 in flight. If the open gate is the
cause, [O252](optimizations.md#o252-a-solid-state-devices-hold-learned-from-what-an-open-gate-costs-its-standard-reads)'s
learned hold, or a lower depth while a Standard read is recent, is the candidate.~~ Isolated, above. The candidates,
each measured on the same harness against W7's budget and the rebuild's time:
- first, where the gets wait: the failure arm with the failed device's own gets counted apart from the rest, and with
  each source member's reads or link held apart;
- ~~a gate kept by the drive under a volume rather than by the volume, so the tables' and the other volume's Standard
  I/O shut the rebuild's destination's gate;~~ tried as Resolved #549, which bought nothing measurable here;
- a lower solid state recovery ceiling, which at 16 MiB a second held the gets at 0.80 and settled the moves in 302 s
  [298, 309] against 91 s;
- [O252](optimizations.md#o252-a-solid-state-devices-hold-learned-from-what-an-open-gate-costs-its-standard-reads)'s
  learned hold, less likely to help since the A/B below: the source devices' gates are mostly shut already.

**The drive's gate is delivered and measured** (2026-12-28, [Resolved #549](resolved/device-gate-by-drive.md),
[the report](../../../shoal-spike-scan/results/m40/i549-fix-drivers.md)): every volume of one drive shares one pace, so
the tables' Standard I/O on titan's `/` shuts the rebuild's gate on `/xfs2`. On this harness, four rounds a side at 2
and 16 in flight, it changed nothing measurable in the gets. At 2 in flight they ran at 0.575 [0.516, 0.622] of their
rate before the failure against 0.579 [0.495, 0.585] with a pace a volume, their p99 3.94 [2.98, 4.86] times against
3.53 [3.17, 5.76]; at 16, 0.882 against 0.855 and 1.54 against 1.96. Every pair overlaps, and all are past W7's budget of
1.10 times. The moves at 16 settled about 14 s later (117 s against 103, disjoint). Titan's gate was shut for 0.028 of
the rebuild's takes against 0.013: its drive carries almost none of the gets' reads, which go to europa's and hyperion's
copies, and its Standard I/O is the tables' WAL, much of it the moves' own commits, which run in turn with each move's
Bulk writes. **So where the gets wait beside a rebuild is not established**: the rebuild's source reads on europa and
hyperion, whose gates were already shut for 0.6 to 0.96 of its takes; a link; or the failed device's own gets. Its node
is `i549-rest`, in the filesystem plan's *Scan fixes, after the filesystem* since 2026-12-30.

A floor alone is too slow: with every gate shut the moves were unfinished at 400 s, titan's Bulk I/Os about a third of
what the rebuild did at the defaults. What is left beside a slowed rebuild, the gets at 0.80 to 0.83 of before and
their p99 1.5 times, is still past W7's budget, and the failed device's own gets and the slowed rebuild are not told
apart in it.

### 545. A forwarded bundle's answer waits at System on its origin shard, whatever level its client named

`ServerMsg::placement` (`shoal-core/src/server/messages.rs`), which places every `ServerMsg::Peer` at System

**Low, established by reading the source.** Found by M40's review (2026-12-27); [F174](../features/latency-levels-in-the-shard.md)
lists it as a limitation, and this gives it a number. A client with `read` that sends Bulk gets of keys led elsewhere
has their answers land on its origin shard as peer link frames, at System, ahead of every Critical request and in the
same queue as raft's traffic. It is no worse for raft than before M40, but no client's message is meant to be System.

**Fix direction:** carry a forward's level on its answer, as the forward's preamble carries it out, and place the answer
at it.

### 544. shoal-bench renders an object arm and its twins at each level as one point

`split_id` (`shoal-bench/src/render/stores/capture.rs`), which keys an object arm by its first three id segments

**Low, established by reading the source.** Found by M40's review (2026-12-27). [F180](../features/bench-latency-levels.md)
puts an arm's level in its id after its size and streams (`get100/s4k/c4/at-critical/none`), so the arm at no level
and its `at-critical` and `at-bulk` twins share their first three segments and collapse into one point when a store's
page is rendered. shoal-bench is being retired ([todos](todos.md#retiring-shoal-bench)).

**Fix direction:** key an object arm by every segment but its event's, or drop the store pages with shoal-bench.

### 543. With scans off, the object store's I/O never reaches the level figures

`own_paces` (`shoal-core/src/server/objects/mod.rs`), against the level figures' read of `ScanResources.paces` alone
(`shoal-core/src/server/shard/walk.rs`)

**Low, established by reading the source.** Found by M40's review (2026-12-27). With `scans.enabled: false` the object
store makes paces of its own for its devices, and F180's figures read only the scans' paces. So an object-only node's
`device_ios` and gate takes read zero, though their comment says they count the object store's I/O since
[F179](../features/latency-levels-in-the-object-store.md).

**Fix direction:** read the object store's own paces beside the scans', each device once.

### 542. A principal's unwritten scan answers are bounded across every level together

`shoal-core/src/server/shard/scan.rs` (the unwritten-answer share of a principal), against `scan_shares.rs`'s module
doc, which says everything it lists holds within a level

**Low, established by reading the source, and older than M40.** Found by M40's review (2026-12-27). F148 bounds the
answers a principal has drawn and not yet written at half the scan budget. F178 made a principal's places and waits
each level's own, and the doc says so of everything above it, but this share is still one. A principal's Bulk export,
whose answers F177 holds in the budget longer, can reach it, and that principal's next Standard or Critical page is shed
*hold its share of this node's scan budget already*.

**Fix direction:** keep the share by level as the places are, or correct the doc to say the allowance is shared.

### 539. The log's I/O priority sits below a Critical read's

`shoal-core/src/server/level_queues.rs` (each level's I/O priority), against
[contract.md](../future-work/scans/contract.md)'s *System above every level*

**Low, established by reading the source.** Found by M40's review (2026-12-27). A Critical read carries best effort 0
([F176](../features/latency-levels-io-priority.md)), and the log's direct writes the default, best effort 4 at nice 0;
its syncs carry none. On a scheduler that reads the level within a class, as BFQ does, Critical takes twice the log's
weight. It is a weighting, not a starvation, so no member loses its place, but System's log is not above Critical.

**Fix direction:** a decision first: give the log's writes best effort 0 as well, or say on F176 that the order holds in
the shard and not at the device.


### 525. A floor's turns are taken by polling, so a rebuild's piece has no bound on its wait

`shoal-core/src/server/objects/executor.rs` (a gated piece's `try_floor` and `take_floor`, slept between 1 and 5 ms),
`shoal-core/src/server/devices/mod.rs` (`try_floor`)

**Medium, plausible: the mechanism is established by reading the source, and was not reproduced.** Found by M40's
review (2026-12-27). Every Bulk piece waiting on a slice, a rebuild's, a move's, a scrub's or a client's, polls the
slice's floor permit and its device's share every one to five milliseconds, and whichever poll lands first after a
release wins: nothing is served in turn. With N client Bulk requests waiting on a slice (up to 256 a lane, and local
ones), a rebuild's piece wins about one turn in N + 1 and its worst case has no bound; at N = 200 and about 37 turns a
second, about one piece in six would wait past ten seconds. [F179](../features/latency-levels-in-the-object-store.md)'s
*a Bulk piece never starves on a slice* holds on average only. N waiters also wake about a thousand times a second each.
`a_rebuild_finishes_under_standard_load_at_saturation` loads its slice with Standard work only, so it never meets this.

**Fix direction:** serve a slice's floor turns in turn, a queue of tickets each woken when its turn comes. A row: the
rebuild row with 128 Bulk reads always waiting on its slice finishes within its bound.

### 510. A member already removing is expired again by its next down episode, a second `Expiry` plan recorded

`shoal-core/src/server/control/types.rs` (`ControlCommand::SetHealth`'s apply, which opens a grace at every down
episode, and `apply_grace_elapsed`, which records the plan); `shoal-core/src/server/control/plane.rs`
(`accrue_graces`, which passes over a `Removed` member and not a `Removing` one)

**Low, established by the cluster's log and then by reading the source.** europa's tmdb member (`aa3926a6`) has been
`removing` since item 508's hold on 2026-12-26, under the blocked `Expiry` plan `63471a83`.
[F181](../features/latency-levels-latency-ring.md)'s workspace run held its node again on 2026-12-27, from 00:28:33 to
01:20:49. At 00:58:37 hyperion, the control leader, logged *a down member's grace has elapsed; removing it* for it
(`elapsed_ms=1800480 grace_ms=1800000`). `status` now lists a second blocked `Expiry` plan for the same member,
`ab0e9306`, which it did not list after the same session's 15-minute hold that night.

By the source:

- A `SetHealth` to `Down` gives the member a fresh `GraceState` whatever its phase, `expired: false` and
  `plan: None`. That drops the grace that recorded why it was removing and under which plan, though the comment beside
  it says a removing member keeps its grace as that record.
- `accrue_graces` counts every down member but a `Removed` one, so it counts the new grace out.
- `apply_grace_elapsed` checks the grace's episode and its `suspended` and `expired` flags, not the member's phase.
  So it records another `PlanKind::Expiry` for a member already removing.

Each down episode past the grace adds a plan. Two plans then name the same member's copies, and once a member that can
take them joins, both may try to move them. Whether the planner tolerates that was not tried. M40's review's workspace
run held the node again, 04:57:01 to 05:44:30 the same day, and `status` after lists a third blocked `Expiry` plan for
the member, `63c77ca2`. [Resolved #549](resolved/device-gate-by-drive.md)'s run held all three hosts' nodes together on
2026-12-28 and added none. [Resolved #494](resolved/handback-waits-for-apply.md)'s held europa's alone, 19:02:39 to
19:50:29 the same day: at 19:32:45 titan, the control leader, logged the grace elapsed again
(`elapsed_ms=1800448`), and `status` after lists a fourth blocked `Expiry` plan for the member, `dadb5395`.
base-merge's run held europa's alone again, 04:01:47 to 04:55:53 on 2026-12-30: at 04:31:52 titan, the control leader,
logged the grace elapsed (`elapsed_ms=1800113`), and `status` after lists a fifth, `4be4e165`.
[F198](../features/pool-write-policy.md)'s run held europa's alone, 07:10:13 to 08:04:25 the same day, its build done before
the hold: at 07:40:17 titan, the control leader, logged the grace elapsed (`elapsed_ms=1800430`), and `status` after lists
a sixth, `f9d07704`.

**Fix direction:** never open or expire a grace for a member already `Removing`. `SetHealth` should keep the grace it
had, as it does on `Up`, and `accrue_graces` and `apply_grace_elapsed` should pass over a removing member. A fixture
row: a member expired, brought up, then down past its grace again, holds one `Expiry` plan. ~~The tmdb cluster's second
plan is the user's to clear, with item 508's.~~ The tmdb cluster's six plans went with its rebuild on 2026-12-30 (item
508).

### 508. A lab hold of a cluster's node past its grace removes the member for good

`shoal-tmdb` on europa, titan and hyperion; the hold in CLAUDE.md's *Before and after on the lab*, and in every lab
script that stops `shoal-tmdb` (sixty files name it); `cluster.auto_remove_after`
(`shoal-core/src/server/conf/cluster.rs`, 30 minutes unless set)

**Medium, established by the cluster's log.** [F174](../features/latency-levels-in-the-shard.md)'s measurement held
europa's tmdb node from 23:56:13 on 2026-12-25 to about 01:03 on 2026-12-26, through its timing and its workspace run,
as the procedure asks. At 00:26:19 titan, the control leader, logged *a down member's grace has elapsed; removing it*
for europa (`aa3926a6`, `elapsed_ms=1800396 grace_ms=1800000`) and recorded an `Expiry` plan. The plan is blocked:
at a factor of three on three hosts no further member can take europa's copies. europa came back up as a voter in the
phase `removing`. The cluster still holds 3 of 3 copies, counts 90 sets under-replicated and admits writes. A
`Removing` member is never brought back ([runbook 3](../operations/runbooks.md#3-replace-a-dead-node)).

**Why it was not seen before.** The cluster was bootstrapped again on 2026-12-25 with the default grace, and that day's
holds on titan and hyperion were each under 25 minutes. Neither the procedure nor the scripts name the grace, and a
capture's hold is often two hours.

**Fix direction:** have every hold suspend its member's grace once the member is called down (`Maintenance { node,
suspend: true }`, [runbook 5](../operations/runbooks.md#5-automatic-removal-and-maintenance)) and resume it after.
Alternatively, give the tmdb cluster an `auto_remove_after` longer than the longest hold, or none. Either way, the
procedure should say which. Restoring europa's member is the user's call: `shoaladm rebuild` of it refuses while a plan
is open, which leaves the cluster destroyed and bootstrapped again. F181's workspace run held europa's node past its
grace again (2026-12-27), and the member, already removing, was expired a second time under a second plan
([item 510](#510-a-member-already-removing-is-expired-again-by-its-next-down-episode-a-second-expiry-plan-recorded)).

**The tmdb cluster bootstrapped again (2026-12-30).** At the user's word it was destroyed and bootstrapped again at
`9aa77721`, since a removing member blocks every upgrade
([item 572](#572-shoaladm-upgrade-refuses-a-cluster-that-serves-every-copy-while-a-member-is-removing)) and no rebuild
runs under an open plan; the whole csv was loaded again and verified, 0 missing and 0 different. Its inventory sets
`auto_remove_after: 720h` now, decided with the user, so no lab hold of one of its hosts expires a member again: at
three hosts an expiry can only strand one
([item 573](#573-a-grace-past-its-end-records-an-expiry-plan-no-member-can-carry-out-and-strands-the-member)). The
procedure and the scripts still name no grace, and a side cluster at the default is as exposed as before, so this item
stays open. Undoing a removal is planned as the filesystem plan's `undo-removal`.

### 507. A routed client's lead-moved-back row finds no write hopped when the balancer settles every lead first, under the workspace's load

`shoal/tests/cluster_fixture.rs` (`a_routed_clients_strong_reads_follow_a_lead_moved_back`, `hops_total`)

**Low, the row's own premise by its source.** In O234's workspace run (2026-12-24, at `df25f986` with its docs
uncommitted, in `/optane/shoal-target`, europa's tmdb node stopped) the row failed at `cluster_fixture.rs:27763` with
*no routed write hopped, so the client was told of no leader to keep*, as it did once before, in ws15 (2026-11-08, at
`cluster_fixture.rs:25508`). Alone after O234's, europa's tmdb node stopped, it passed three times in three (20.4, 20.4
and 25.6 s). It is filed at its second run as [Tests That Fail Under Load](flaky-tests.md#how-a-failure-is-recorded)
asks of a Fixture failure.

**What the assertion holds.** The row starts three nodes at lead weights of 4:1:1, waits for its voters and its
leaders (`settle_leaders`), and sends 300 routed writes. A routed client sends a write to its group's preferred leader,
and the write hops only where the group is led by another node. So the row's premise is that some lead still sits at
its placement primary when its writes go, the balancer handing each lead to its preferred leader only after. Nothing
holds the balancer, and under load the row's setup can outlast it; then every write goes straight to its leader and
none hops, which is the routing doing right.

**Not established.** Neither run kept the leads as the first write went. A hop answered but not counted, since the row
sums every node's hop counters before and after its writes, would read the same.

**Fix direction:** have the row make its premise rather than race for it: read `leads_at_preferred` before its
writes, and if every lead is there already, move one group's lead off its preferred leader (`ELECT <group> off` on
it, as the row at `cluster_fixture.rs:16856` does) before the writes, then on again. If it still fails so, log each
group's leader and preferred leader at the first write.

### 505. A write that deserializes a held copy where it stands leaves the copy counted at its held bytes

`shoal-core/src/server/tables/persistent/sorted.rs` (`insert`, `delete`, `update` and their applies, each
`MaybeLoaded::Accessible` arm that calls `deserialize_resident`)

**Medium before O227, low since: a shard's count of its rows drifts from what it holds, and it evicts by the count.** A
sorted partition held in place is counted at its held bytes (`MaybeLoaded::size`, the archive's length). A write that
deserializes it where it stands replaces it with its loaded rows but moves the shard's counter only by the row it
writes, so the partition stays counted at its held bytes while it holds its rows. Its eviction then takes its loaded
size off the counter (`partition.size()`). For page_holds' 64 MiB partitions the loaded rows are larger than the
held bytes, so every such partition evicted took more off the counter than was put on it, the counter fell to the
floor of its saturating subtraction, and the shard stopped evicting: in O227's `insert` arm on the tree before it
(`8afc7fd8`) the shard's budget evicted 8 partitions where O227's build evicted 120, and all four 64 MiB partitions
stayed loaded past a 192 MiB budget. A partition whose rows were smaller than its held bytes would drift the other way
and evict too much. Since [O227](optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call)
a copy held in more than one record is decoded by the loader and lands at its loaded size, the held bytes given back
(`size - held_len`), so only a copy held in one record, and a write a failed decode released (`skip_disk`), still
take the arm.

**Seen running it** (2026-12-23, found by O227's page_holds rounds: `insert` beside `overlay` on the same build,
`shoal-spike-scan/results/o227/README.md`) **and established by reading it**: the three arms' `occupied.insert` and
`*maybe_loaded = MaybeLoaded::Loaded` take no account of the held length. Not reproduced by a test of its own.

**Fix direction:** in each arm, add `partition.size()` and take the held copy's `len()` off the counter where the
loaded rows replace it, as O227's landing does; a test reads the shard's counted rows (`ReadVerb::Evictions` or the
table's `memory_usage`) before and after an insert into a copy held in one record, and after its eviction.
  Again on 2026-12-25, in F194's run of the fixture and then 6 of 6 alone, one of them by `Ok`.

### 432. A fixture cluster's initialization under load finds no control leader for fifteen seconds, both voters reachable

`shoal/tests/cluster_fixture.rs`, the fixture's start (`the initialization was not applied`); the control group
(`shoal-core/src/server/control/`)

**Low until its cause is known: a cluster of three under load elected no control leader for fifteen seconds.** A
fixture cluster's first node asks its initialization and, since [Resolved #337](resolved/initialization-rides-out-an-election.md),
asks it again under the same operation while it is answered `NotLeader`, for 15 s inside its 30 s wait for a reply. In
M26's workspace run at six threads (ws28) `a_scrub_refused_for_now_judges_its_group_again` failed before its first
step:

```text
the initialization was not applied: NotLeader: no control leader could be reached; the cluster may lack a quorum. the
voters are [NodeId(0eedd7bc-…), NodeId(f0ce7960-…)] and this node reaches [NodeId(c62cf601-…), NodeId(f0ce7960-…),
NodeId(0eedd7bc-…)]
```

Two voters, both reachable from the asking node, and neither led within fifteen seconds. It passed alone at three
threads after. It is the same message as ws11's two (`an_erasure_coded_write_is_atomic_at_every_crash_point` and
`a_move_waits_out_an_arrival_down_for_a_moment`), both after [Resolved #358](resolved/control-answers-waited-for.md)
held a control append's answer for a second; before it, F129r's and ws9's were that defect's. So three runs of three
rows since the last fix of the kind; and since, ws30's `a_restore_judges_each_table_by_its_own_identity` and
ws31's `an_aggregate_survives_a_copy_killed_under_a_page`, each passing again alone, so five runs of five rows. A real bootstrap asks for 60 s ([Resolved #337](resolved/initialization-rides-out-an-election.md)),
so no deployment is known to have met it, but a control group of two voters that elects no leader for fifteen seconds
with both reachable is not what its design promises: an election timeout is about a second.

**Established by running it**, five times in five runs under load, never alone. Not established: whether the voters
campaigned and split their votes, refused each other's terms, or never campaigned, or whether the asking node's
`NotLeader` came from a stale view while a leader stood.

**Every run that met it ran its fixture directories on europa's btrfs root, with europa's tmdb node running beside
it**: four of the sixteen workspace runs from ws9 to ws31 (ws11, ws28, ws30 and ws31), all before 2026-11-26, when
workspace runs moved to `/optane/shoal-target` (XFS) with the tmdb node stopped; none of the thirty-six since. At one
run in four, thirty-six clean runs would come about once in thirty thousand. Read, not established: which of the two
matters, or something else that changed with them. A vote is answered only once it is durable, a write and two syncs (`write_atomic`), and openraft waits for a
vote's answer 150 ms, its lowest election timeout, which [Resolved #358](resolved/control-answers-waited-for.md) left as
it was because nothing then put a vote past it.

**What every failure now keeps** (2026-12-06, at `f8acc2b5`):

- the refusal says how its proposal's search ended: its group named no leader within 3 s, no member left to ask could
  be reached, its hints ran out, or its 10 s deadline passed while its own group, a forwarded member or an election
  held it (`NoLeaderEnd`); and the child lists each try's length and end, which tells two ten second tries from many
  short ones;
- the start's failure carries every node's control metrics, printed whole on stderr as well (`CONTROL_METRICS`,
  `ShoalPool::control_metrics()`, `control/elections.rs`): its standing now, its last 64 changes of standing (term,
  vote, role, leader, voters, joint) with their times, how it answered its peers' appends, votes and pre-votes against
  the budget each carried and how they answered its own, and how long each vote took to make durable;
- a start past 2 s keeps the same in the file `SHOAL_FIXTURE_STARTS` names, one JSON line a start, so a loop counts
  the near misses of the rounds that pass;
- `an_initialization_without_a_leader_names_every_nodes_control_metrics` holds the fixture to it.

**Looped, not met** (2026-12-06, at `f8acc2b5`; the scripts and `report.py` in `shoal-spike-scan/results/i432/`,
every start's record in `../shoal-benchmarks` at that path):

| Run | What | Rows | Starts | Slowest start | Asked again |
| --- | --- | --- | --- | --- | --- |
| I432l | the five rows beside the seven heaviest at six threads, ten rounds, on btrfs `target/`, the tmdb node stopped, the five rows' children logged at INFO | 120 passed | 150, median 110 ms, p99 759 ms | 803 ms | 45 starts on `StaleVersion` alone, none on `NotLeader` |
| I432s | the whole fixture once at six threads on btrfs, the tmdb node running as in the runs that met it, no child logs | 328 passed, item 477's row failed ([Resolved #477](resolved/scan-row-waits-every-copy.md)) | 330, median 115 ms, p99 654 ms | 654 ms but for the two rows that cut every control lane on purpose | none on `NotLeader` but those two |

No start in either came within a second of its 2 s mark, so what met it is not met on europa now, and its cause waits on
its next failure, which now explains itself (the plan's `i432-cause`).

**Fix direction:** read the next failure's metrics. Votes answered late on a voter (`answered: vote … late`) or saved
late (`vote saves … late`) while its candidates stood term after term would give a vote's wait a floor, or its save a
cheaper path, as appends were given at Resolved #358. A leader that stood throughout with its `matched` behind and its
quorum acknowledgement old is #358's path again. No member standing at all is elections that never fired. Keep the
row's child logs if a loop meets it (`SHOAL_CHILD_LOG_TESTS`, at INFO).

### 427. A cluster node with no object store that leads `ObjectMeta` groups never reclaims their striped objects

Every shard reclaims in the bucket `ObjectMeta` groups it leads (`reclaim_targets`,
`shoal-core/src/server/shard/placement.rs`), and a striped object's retirement is reclaimed by sealing its holders and
removing its chunks through the node's object store (`Reclaimer::reclaim_round`,
`shoal-core/src/server/shard/objects/reclaim.rs`). Nothing ties leading an `ObjectMeta` group to having a store: no conf
rule needs `resources.object_cpus` on a node of a cluster whose pools have devices, and a group's preferred leader is
chosen by weight alone. So a node that names no object cpu can lead the group a striped object's entry lives in. Since
[Resolved #426](resolved/reclaim-without-a-store.md) its reclaimer forgets what needs no store, inline objects' ids and
deleted entries, and leaves every striped object's retirement and every floor in its groups waiting, counted pending
and said at WARN once a pass, until a leader with a store takes the group over. Until then those chunks and stripe rows
are kept: space is held, and nothing is read wrong. Before #426 nothing at all was reclaimed on such a node.

**Established by reading the source**, while fixing item 426. Not reproduced.

**Fix direction:** either prefer, for a bucket's `ObjectMeta` groups, a leader that names an object cpu, which the
preferred-leader rule could weigh as it weighs a member's `lead_weight`; or have a storeless leader hand a retirement's
chunk work to a member with a store, as a forward. Refusing the configuration would refuse a node that serves tables
only beside nodes that serve objects.

### 497. A listing or scan of a cluster below its wire version waits out its patience before it is refused, and under load ends `Timeout`

`shoal-client/src/client/scans/cluster.rs`, `ClusterScan::refused` and `failed` (the `WireVersion` arm and its
`suspend`); `shoal/tests/cluster_fixture.rs`, `a_cluster_answers_no_listing_before_its_activation`

**Low: the refusal is right and named, but it takes the scan's whole patience, and under load another timer names it
`Timeout`.** A cluster that has not activated a wire version refuses every page that needs it `WireVersion`, on every
member. The cluster driver takes a `WireVersion` answer as a member on an older build, as part way through a rolling
upgrade ([Resolved #415](resolved/cluster-scan-answers-judged-whole.md)): it asks the page's tablets of another copy,
and suspends the member. A suspended member is asked nothing more, so its copies of the scan's *other* tablets are
never asked and never counted as refused. #415's rule, that a tablet every copy refused `WireVersion` ends the scan at
once, then never holds, and the scan ends only once its refusals reach its patience, 60 s.

- **Established by timing it alone** (2026-12-20, `ac42f4bf` with item 485's change): the row's first listing, below
  wire 21, was answered at 61.2 s of the row, every other step under a second, with *a page of this scan failed: …
  WireVersion … this cluster lists no bucket until its listings' wire version, 21, is activated*. Three runs alone
  passed, 61.35 to 61.50 s each.
- **Under load the other 60 s timer wins.** A page that moves nothing is also held to the scan's patience since its
  last progress, and in I485a, the first of item 485's workspace runs at six threads in `/optane/shoal-target`, it
  fired first, and again in I486's workspace run (2026-12-20, `975a0d90`), with the same message, passing alone
  after in 62.44 s, and in O226's (2026-12-23, `c12896de`), passing alone after three times in three (61.44 to
  61.47 s), and in [F179](../features/latency-levels-in-the-object-store.md)'s (2026-12-26, its diff over `e809d41a`),
  passing alone after five times in five (61.26 to 61.48 s), and in [Resolved #503](resolved/standalone-table-fingerprints.md)'s
  (2026-12-28, its diff over `2eccc7e6`), passing alone after three times in three (61.45 to 61.50 s):

```text
thread 'a_cluster_answers_no_listing_before_its_activation' (3756116) panicked at shoal/tests/cluster_fixture.rs:40199:5:
a listing of a cluster below its listings' wire version was answered Some(Err(Server { query_id: Some(01a29222-6721-7f83-a49e-e00b65255359), index: None, code: Timeout, msg: "no page of this scan moved it on for 60s" }))
```

- **Established by reading the source**: the multi-tablet case. #415's unit test,
  `a_member_on_an_older_wire_is_routed_around`, deals one tablet, so every copy of it is asked.

**Fix direction:** a `WireVersion` answer is a member's, not a tablet's, so count a member suspended for it as having
refused every tablet it holds, and end the scan once every copy of any tablet has, as #415 meant; then hold the row's
listing below the version to a few seconds, not the patience.

### 221. A strong exists takes no read barrier, and is never refused as stale or steered off an installing copy

`shoal-core/src/server/shard/reads.rs`, `await_read_barrier`; `shoal-core/src/server/shard/migrate.rs`,
`stale_tablet`; `shoal-core/src/server/shard/snapshots.rs`, `installing_group`

A read at `Quorum` waits for a barrier from each of its groups' leaders and then for its replica
to apply through it ([F41](../features/read-consistency.md)). The groups are found from the
query's partitions, `query.partition_keys()`, and that method names only a get's: it is "the
order the rows merge in", and every other kind - an exists included - names none
(`shoal-proto/src/shared/queries/{sorted,unsorted}.rs`). So an exists asked at `Quorum` collects
no group, waits on no barrier, and is answered from whatever its replica has applied: a strong
read served as a read at `One`. The same empty list is what `stale_tablet` checks for a tablet no
group here serves and `installing_group` checks for a copy installing a snapshot, so an exists on
a retired copy is answered from the files the cluster no longer counts rather than refused
`StaleTopology`, and one on an installing copy is answered from it rather than steered elsewhere.

**Established by reading the source**, while [F74](../features/client-routing.md) gave every query
kind `route_keys`, which names an exists's partitions and a write's as well as a get's. Not
reproduced.

**What it costs:** an exists at `Quorum` can say no for a row a committed write put there, on a
follower that has not applied it; and on a retired or installing copy, at any level.

**Fix direction:** use `route_keys()` in those three places, where the question is which tablets
a query touches rather than in which order its rows merge. Write the test first: a `Quorum`
exists through a follower must count a barrier in the fixture's `GATHERS`, and one through a node
whose copy retired must be refused `StaleTopology`.

### 225. A load that had every row acknowledged never finished

`examples/tmdb_dataset/src/load.rs`, `worker`, the drain after `queries_tx.close()`; the client's
query stream end (`shoal-client`)

**Medium: a client stalled for good against a cluster that was serving.** On the lab, a full TMDB
load started about half a minute after the `tmdb` cluster restarted, while titan handed group leads
back, had every one of its 3,382,336 rows acknowledged within 55 seconds - its progress counts
only rows answered `Ok`, and its five ten-second figures sum to the dataset - then printed `0
rows/s` for ten minutes and never reached its read-back. The process was alive and idle on 33
threads; no node logged a warning or an error after the hand-back's, every member was up, and the
same load run again at once finished in 37 seconds. Three `NotLeader` retries were sampled during
it, for one group titan led.

~~**Observed once, at `b2e0039`, and not reproduced.**~~ ~~**Observed twice**~~ ~~**Observed three times**~~ **Observed four times**: at `b2e0039`, and at
`37abceb` on 2026-10-11, when [F80](../features/object-wire.md) redeployed the tmdb cluster. That
load also started within a minute of a bootstrap, while the leads were handed to their preferred
leaders. It wrote nearly every row (Movie held 1,157,912 partitions, the cluster's insert rate fell
to zero) and then printed `0 rows/s` for ten minutes until it was interrupted; run again at once,
it finished in 42.7 s. No client trace was taken, so the second sighting places it no better than
the first. The third was at [F82](../features/root-capacity.md#performance)'s tree on 2026-10-12, a
load started about two minutes after a bootstrap, with elections in its first seconds. Its five
ten-second figures sum to the dataset (3,382,350 rows, against 3,382,336, to their rounding), and
then it printed `0 rows/s` for ten minutes. Before it was stopped, its threads and sockets were
read: 32 runtime threads parked, and 42 connections, all to titan and hyperion, each having
exchanged only its hello (213 bytes out, at most 1,619 in), with nothing queued in either
direction and none left to europa. So no connection owed it an answer: **what it waited on was in
the client's own process.** Run again at once, it finished in 38.0 s. The fourth was at [F88](../features/recovery-and-moves.md)'s commit
`f108d6a` on 2026-10-14, a load started about a minute after the tmdb cluster was bootstrapped
fresh: it read 1,100,000 movies in 35 seconds, the cluster's insert rate fell to a trickle and then
to nothing with Movie at 1,158,883 partitions of the csv's 1,187,693 ids, and it printed `0 rows/s`
for two and a half minutes until it was stopped. No retry of any kind was sampled, no node logged a
warning, and its 66 connections had nothing queued either way. Run again at once, it finished in
33.3 s. After the first, two more loads started fifteen seconds after a
restart, through more churn - elections, `OutcomeUnknown` and `Shedding` retries - finished, as had
seven smaller loads that evening. A worker leaves its loop once nothing is in flight or waiting to
retry and its jobs are drained, then closes its query stream and reads to the stream's end; with
every row answered the drain is the likely place it waited, but **where it stopped is not
established**: nothing was captured from the client before it was killed. Reading finds nothing of
[F77](../features/authorization.md), whose lab work met it, on this path: the load ran as the
admin, whose bundles skip the authorization check.

**Fix direction:** reproduce with the client's tracing at `DEBUG`, and give the loader's drain a
deadline that names what it is still owed, so a stall says where it is rather than printing zeros.

### 233. A snapshot install holds its stream twice, and the reserve check counts it once

`shoal-core/src/server/shard/snapshots.rs`, `begin_snapshot` and `cleanup_install`;
`shoal-proto/src/shared/capacity.rs`, `RootCapacity::need`

**Medium: a disk the reserve check judged roomy can fill during an install.** A stream is assembled
into a partial file under the node's primary root, and a persistent table's install copies every
record of it into the table's archives (`CompactionJob::Install`). The partial is removed by
`cleanup_install`, and only once a checkpoint that carries the install has landed
(`checkpoint_carried_installs`). So until then a node holds the stream's bytes twice: once as the
partial and once in the archives. Where the primary and the archive root are one filesystem, which
is every node with one root, the install needs about twice the stream above the reserve. The
receiver asks for it once (`need`: the stream plus the reserve, on each root), and so does the
planner. A stream that fits once and not twice is accepted, and the second copy eats into the
reserve the check was meant to keep. A node whose archives are on a root of their own needs the
stream once on each, which is what [F82](../features/root-capacity.md)'s check asks.

**Established by reading the source**, while F82 made the check judge every root. No test fills a
disk to the margin.

**Fix direction:** count a move's bytes once for every use it lands under on the same device. Group
a node's roots by `device`, and charge a device the stream for the primary and again for a
throughput root on it. Or remove the partial once the compactor's install job is written, if the
checkpoint can be shown not to need it. Either changes what the planner blocks on every one-root
node, so it wants the lab's figures for how near the reserve a real move runs.

### 244. A load that saturates a 1 GbE link delays the control lane's reports, and members fall silent

`shoal-core/src/server/control/detector.rs`, the phi-accrual detector the control leader runs over
each member's status reports; `peer::link`, every lane of a peer over the same link

**Medium: a member taken for down while it serves.** On the lab, `shoaladm bench`'s object arms at
eight 1 MiB operations in flight keep the 1 GbE links between the hosts near their rate, and the
control leader called members silent through every kind of arm on 2026-10-14: hyperion 13 times in
one minute of the steady arm, when no device had failed and nothing moved, and 12 to 14 times in a
minute of the device arms (`journalctl -u shoal-f88three-bench | grep "fell silent"`, at `f108d6a`
and `4d9161f`). Each verdict was committed and cleared within a second or so. A member called down
is not placed on, so a placement group's move onto one of its devices is given up and tried again
([Resolved #243](resolved/move-slots-on-the-map.md#still-open)), and its groups' leads may be
handed elsewhere. The control lane's frames share the link with object bytes, and a status report
queued behind a link's worth of chunks arrives late, which the detector reads as silence.

**Established by reading the logs against the arms' timing**; not reproduced in the fixture, whose
nodes share one host's loopback.

**At two in flight it is rarer, and still costs moves.** F88's figures were taken at two 1 MiB
operations in flight, about 20 MiB/s each way, at `3bb30b7` on 2026-10-15
([F88](../features/recovery-and-moves.md#on-the-lab)). No member was called silent in a steady
arm. In the three runs of a device's failure there were seven verdicts, all while the moves ran:
three in the first, two of them both other members at once four seconds after the event (phi 8.7
and 12.2), a leader's own lag, which the fix direction's last clause is for; one in the second; and
titan three times in the third, twice in its first fifteen seconds. titan was where every moving
group was arriving, and the 24 moves onto it then in flight were given up and begun again. The
additions, whose event restarts titan, had two or three verdicts a run.

**Fix direction:** keep the control lane's reports ahead of object bytes - a priority the kernel
honours (`SO_PRIORITY` with a qdisc that uses it), or object lanes paced below the link - and judge
silence against the leader's own lag, so a leader whose loop or link fell behind does not condemn
every member at once.

### 247. A failed device's pool gathered stale positions after its moves settled

`shoal-core/src/server/shard/objects/recover.rs`, the rebuild task; `put.rs`, a put's straggler
wait; the background gate in `devices/mod.rs`; a device's free space

**Medium: stripes left a copy short for as long as the load lasts.** In one run of
`shoaladm bench`'s `device_fail` arm on a copy of the lab's three nodes, `rw50` at 1 MiB, two in
flight, at `422c58a`, titan's `/xfs` was failed and its placement groups moved off; the moves
settled with 915 positions stale, and the stale count then rose while the rebuilds all but stopped
(`pools`, every fifteen seconds):

```text
01:46:43 target 6  moves 0  behind 0  stale 915   rebuilt 997  switched 2715
01:47:59 target 6  moves 0  behind 0  stale 1016  rebuilt 1028 switched 2715
01:49:14 target 6  moves 0  behind 0  stale 1254  rebuilt 1043 switched 2715
```

The arm then waited for no stale position, and was stopped; the bench's rule became a pool's
moves settling ([F88](../features/recovery-and-moves.md#operations)).

**Its last device filled.** The pool's usable space, which `pools` prints on the same line, fell
from 107 GiB when titan's `/xfs` failed to 5.5 MiB at 01:49:14, the poll at which the stale count
jumped to 1,254. Every titan position was then on titan's `/xfs2`, a 40 GiB volume made for F88's
figures. Nothing is reclaimed before M20, and every 1 MiB put writes a whole 4 MiB chunk
([O107](optimizations.md#o107-a-stripe-shorter-than-its-chunk-costs-its-device-the-whole-chunk)),
so under `rw50` the device filled ten minutes after the failure. A full device refuses a stage, so
every put marks titan's position missed and nothing can be rebuilt onto it, for as long as the load
goes on. A run at eight in flight at `3bb30b7` met the same sooner: titan's `/xfs2` ran 97 to 99%
busy from the failure, the pool's usable space fell from 106 GiB to 10.4 GiB in five minutes, the
device stopped writing at 03:18:56, and from 03:19:02 no position was rebuilt while the stale
count rose from 1,244 to 2,212 ([F88](../features/recovery-and-moves.md#eight-in-flight)). F88's
figures at two in flight ended each failure within five minutes, before the device filled, with 0,
1 and 1 stale, and a failure under a light foreground, 256 MiB objects read one at a time, with none.

**What a full device does not explain.** In the run at `422c58a` the rebuilds slowed before the
device was full: from about 3.5 a second to under one from 01:43, with the pool's usable space
still 65 GiB, while the stale count rose from 721 to 1,087. Two candidates: puts marking titan's
position missed whenever its one device is slower than the straggler wait
([O112](optimizations.md#o112-a-put-under-load-marks-its-slow-holder-missed-and-hands-recovery-a-rebuild)),
and the rebuilds onto that device starved of idle time by the gate; titan's `/xfs2` was 69% busy
over that run. The rebuild task logs a failed rebuild at DEBUG only, and the run was at INFO.

**Established by reading the poll and the device counters** against the arms' timing: the full
device is established, and the slowing before it is not explained. Not reproduced in the fixture.

Since [F90](../features/erasure-coded-pools.md#on-the-lab), a third candidate: a placement group that
never held a stripe places at its pool's pin, on the failed device, and every put into it counts that
position missed, which nothing can rebuild while the device is failed
([item 250](resolved/empty-groups-move-without-a-slot.md)). ✅ Since that fix such a group moves off
the failed device at once, with no slot, so a put after its pass places elsewhere.

**Since [F92](../features/reclamation-and-device-lifecycle.md)** the slices a move leaves are released
and a replaced or deleted object's chunks reclaimed past their grace, which is the capacity this run's
device ran out of; the arm has not been run again since, so whether the stale count still rises, and
the slowing before the device filled, are open.

**Fix direction:** the full device is capacity, which M20's reclamation (✅ F92) and a chunk no longer than
its stripe (O107) give back; a planner by bytes and reserve
([todos](todos.md#what-f88-left-for-later)) would at least say that a failure domain left with one
small device cannot hold its share. For the rest, the recovery task's outcomes counted in `pools`
(done, put off for idle time, refused for space), so a run that climbs says which.

### 264. A corrupt length in an archive record kills shard zero's blocking thread, and its restore hangs

`shoal-core/src/server/objects/archive.rs`, `read_record` (528, the allocation at 542), `verify`
(555) and `ArchiveReader::open`

**Medium: one flipped bit in a backup hangs every archive restore on its node, where it should refuse
the file.** `read_record` bounds a record's entry by `MAX_ENTRY_BYTES` and allocates its object
straight from the record's 64-bit length (`vec![0u8; usize::try_from(length).unwrap_or(usize::MAX)]`),
compared with nothing. `verify` checks the file's length against its manifest first, so a truncated
file is refused by name, but the trailer and the manifest's checksum are read only after every
record, so a length corrupted in a file of the right size reaches the allocation:

- past `isize::MAX` it panics with a capacity overflow on shard zero's blocking pool, which has one
  thread (glommio's pool builder shrinks it to one) and catches nothing. The answer to `open` never
  comes, `driving_archives` stays taken, and no other archive on the node is driven. The dead thread
  held the pool's last receiver, so shard zero's next blocking call, any `spawn_blocking` or
  glommio's rename, remove, mkdir and truncate, panics on `failed to enqueue blocking operation`
  (read from the glommio fork, not reproduced);
- too large to map but under that, it aborts the node in the allocator;
- smaller, the read or its CRC fails and the file is refused, as it should be.

A valid archive holds each object whole in memory, in `verify` and again in `next`, outside the
assembly budget a client's put is held to (`ObjectsBase::task` holds none).

**Established by reading the source**, twice. Not reproduced.

**Fix direction:** ~~`read_record` is handed the bytes left before the trailer and refuses a length past
them before it allocates; a test flips a bit of a length.~~ Reading an object in pieces drawn from
the assembly budget answers the memory half, and is part of
[O117](optimizations.md#o117-an-archive-restore-reads-each-archive-two-or-three-times-and-copies-each-object-on-every-try).

**Its first half is fixed** ([Resolved #264, in part](resolved/archive-record-length-bound.md)):
every length a record names is judged against the bytes left before the trailer before anything is
allocated for it, and a corrupt one is the archive refused by name. **The second half stays open**:
a valid archive's objects are each held whole in memory, outside the assembly budget.

### 286. `an_erasure_coded_write_is_atomic_at_every_crash_point` finds a write with a member killed not acknowledged under load

`shoal/tests/cluster_fixture.rs` (`atomic_at_every_crash_point`, *the write was not acknowledged by
the two members left*, 25316)

**Medium: a write to a 3+3 pool with one node of three killed was not acknowledged.** The row's last
two rounds hold the coordinator's stager for 1.5 s, kill node one and then node two half a second
in, and assert the write is acknowledged by the members left, whose four positions are `k + f`.
Twice under load the round that killed node two was not. The atomicity the row is named for was not
reached, since it fails before the reads, and its replicated twin,
`stripe_write_is_atomic_at_every_crash_point`, has not failed this way in the record.

**Established by running it**: in F97's workspace run at six threads, and in the rotational run of
2026-10-22 (`SHOAL_TEST_ROTATIONAL=1`, the runbook's filter, at six threads), which passed at two
threads after ([Tests That Fail Under Load](flaky-tests.md)). Whether the write was refused, or answered after its 30 s, is not:
`write_at_through` reads both as not acknowledged.

**Fix direction:** keep the write's answer rather than a boolean, and print it when the assertion
fails. A refusal names its reason; an answer later than 30 s on a loaded host is the row's own
deadline.

**The row keeps the write's answer since 2026-10-27** (`write_at_answer`), and prints it when the
write is not acknowledged: a refusal names its reason, and 30 s is the row's own bound.

**Its other shape is fixed, and was the row's own** ([Resolved #286, in part](resolved/crash-row-arms-a-staged-holder.md)):
*stage_synced: none of nodes [1] died*, in F109's, F111's and `w10`'s runs, was a node armed to crash
at a stage its write never sent it. Node one's devices held only the object's two never-stored data
positions, one run in fifteen. The unacknowledged write stays open here.

### 288. `a_stalled_leader_hands_its_lead_on_first` found a write refused by a stalled leader's dead core

`shoal/tests/cluster_fixture.rs` (`a_stalled_leader_hands_its_lead_on_first`, 22392); the parked
batch's hold ([Resolved #167](resolved/stalled-leader-handoff.md))

**Medium: a write reached a stalled leader's stopped core, the refusal #167 ended, once under load.**
The row corrupts a leader's own record so that its apply stalls, writes the group's other keys forty
times through a follower, and asserts none is refused by a dead core. Since #167 a stalled leader's
parked batch is held by a task until another member leads, or for 3 s, and the lead goes to the
voter furthest along. In F95's workspace run one of the forty was refused `Unavailable` (*the shard
loop dropped an apply batch*), in the 4.2 s the forty took.

**Established by running it**, once, in F95's workspace run at six threads, which passed alone after
([Tests That Fail Under Load](flaky-tests.md)). Whether the batch was let go by a new leader or by the 3 s is not.

**Fix direction:** keep child logs for its next failure; the node's log says which let the batch go.
If it was the 3 s, an election under load outlasts the hold, and a write in between meets the dead
core as it did before #167.

**The refusal says which since 2026-10-27**: a stalled copy's batch is let go with its reason
(`ParkedApply::let_go`), which the stopped core's refusals carry: *its lead did not move within 3s*,
or *after its lead moved on*. The row prints the first such refusal, so its next failure says which
let the batch go, as the child logs would have.

### 296. A restore's table group stays at `Installing` under load, and its bucket archives wait behind it

`shoal-core/src/server/shard/restore.rs` (`drive_restores`, 883, which drives one group a shard at a
time; `drive_group_restore`, 299); `shoal/tests/cluster_fixture.rs`
(`a_restore_judges_each_table_by_its_own_identity`, 30803,
`objects_survive_a_backup_and_restore_by_archive`, 30907, and
`a_restore_never_puts_over_a_clients_write`, 31720)

**Medium: a restore never finishes under load, one of its groups making no progress.** ~~Both~~ The three
rows back up a table and a bucket and restore them into a cluster, the bucket's archives put again once
the table's groups are restored ([F93](../features/operations-and-the-real-cluster.md)). ~~Twice~~ Four
times under load the restore had not finished at the row's deadline, and the record it printed was the
same ~~both times~~ each time: every one of the bucket's three archives `Pending` with nothing put, two of the table's three
groups `Done`, and the third at `Installing` with no attempt counted. In F97's run that group still
named a driver. In F98's it named none, which is what a driver that lost the lead leaves when it
hands the group back (`drive_group_restore`). A group handed back is driven again by the shard that
leads it, at its next tick, unless that shard is driving another restore already: `driving_restores`
holds one at a time. So either no member led the group for the row's whole wait, or the one that did
was busy with another drive. [Item 142](#142-two-fixture-tests-fail-intermittently-on-an-idle-host)'s restore stall was a group left at its
first phase the same way, one path of which [Resolved #183](resolved/restore-driver-uncommitted-done.md)
closed.

**Established by running it**: in F97's workspace run and in F98's, each at six threads and each
passing at three threads after ([Tests That Fail Under Load](flaky-tests.md)). In the workspace run
of [Resolved #304](resolved/lone-frame-loss-probe.md) as kept (2026-10-24) two rows failed it so,
`objects_survive_a_backup_and_restore_by_archive` and `a_restore_judges_each_table_by_its_own_identity`,
each group at `Installing` naming no driver, and both passed at three threads after. Which of the two
it was is not.

**Fix direction:** keep child logs for its next failure, whose *driving a group's restore* and *left
for its new leader* events say which shard held the group and when; and have the rows print each
group's leader beside the record when they give up.

**The rows say who led each group not done since 2026-10-27**: when a backup or restore wait gives
up, each live node's view of every group not done (its shard, the leader it names, whether it
leads, whether its copy installs, its applied index) follows the record.

### 305. A capture's 1 MiB puts across hosts stalled whole, and its check could not read 10 objects

`shoaladm bench` on the lab's SSD leg at 2+1. The node's put path, where is not known

**Medium: a cluster that took no put for minutes, and said nothing.** It happened in
`w2-ssd-ec21-fix`'s third capture (2026-10-23). That build (67da9e45) is item 304's fix as first built,
a minimum RTO of 5 ms on every connection, with F107's cache by default. Its first six arms ran as the
others' did, and then:
- **The 1 MiB puts at one in flight** completed 7 in their first second, and none after, through the
  measured window and its drain.
- **The 1 MiB puts at sixteen in flight** completed about 230 in their first four seconds, and none
  after, through 276 seconds of drain.
- **The run's check** read 236 of 246 acknowledged objects back, none of them lost or wrong. 10 failed
  `ConnectionLost`.
- **No node logged anything at WARN** until the cluster was torn down, when every peer link dropped.

The same arms in the build's other capture, in F107's capture beside it and in lab 2's six captures on
F104's to F106's builds ran as before.

**Established by the lab's capture** (`shoal-spike/results/stores-ab/w2-ssd-ec21-fix/`, its third
capture's two put runs left out by the report as measuring nothing). Not reproduced in the next
eight captures of the same arms in the same order (2026-10-23): that build's twice, F107's four
times and the scoped fix's twice (`w2-ssd-ec21-stall`, `w2-ssd-ec21-scoped`), every run measured
and every check reading 2,048 objects back. Nor in four more on 2026-10-24, F107's twice and the
fix as kept twice (`w2-ssd-ec21-client`). Nor in nine more of the fix as kept that day, under three
settings of the hosts' TCP: O131's diagnosis and its follow-up (`w3-ssd-ec21-o131`,
`w3-ssd-ec21-o131e`), whose arms include the same 1 MiB puts at one and at sixteen in flight.

**Not reproduced on its own build either (lab 3b, 2026-10-25).** That build, 67da9e45, ran with
[F108](../features/object-work-in-flight.md) laid on it so its work in flight could be read
(`a64c8ef6`, never merged). It took six captures in a row of lab 3b's SSD arms (`w3-ssd-ec21-i305`),
puts and gets of 64 KiB and 1 MiB at one and sixteen in flight, with every host's sockets and TCP
counters sampled each two seconds beside them (`stores-sample.sh`).
- Every one of its 96 runs measured, and every check read 2,048 objects back.
- No run's lanes refused a request, no budget shed a draw, no shard refused a task and no put was
  given up. The most any run held was 27 object tasks and 23 requests waiting.

Nor in lab 3b's 31 captures after them, 746 runs of F109 to F112 on the SSDs and on loopback, every
one measured and read back whole. Nor in lab 3c's four (2026-10-25, `w3-ssd-ec21-f113`), 64 runs of
F111 and F113 on the SSDs, every one measured and read back whole: no lane refused a request, no
budget shed a draw, no shard refused a task and no put was given up, and the most any run held was
24 object tasks and 24 requests waiting. Nor in the SSD leg of the comparison's second run
(2026-10-25 and 26, c0cb6f9a): 416 runs, every check reading its objects back and every run measured
but one, whose 1 MiB get waited on an object lane for an answer until the run ended. F108's figures
say where that one waited, and it is filed as
[item 316](#316-a-gets-request-on-an-object-lane-went-unanswered-and-its-coordinator-waited-with-no-bound)
in case it is not this item. Nor in the disk leg (2026-10-26): 416 runs, every check reading its
objects back and every run measured but one, the same arm's get, which waited the same way and is
item 316 again.

**Not an upgrade's restart.** The capture ran from 21:13 to 21:23 UTC, hours from any host's
unattended upgrade, which each host runs between 06:05 and 06:45. No upgrade has restarted a lab or
store unit except the one [item 306](resolved/lab-run-restarted-over-its-cluster.md) filed.

**Fix direction:** reproduce it, with the comparison's arms in their order, on the builds around it:
item 304's first fix, its scoped fix and F107's. Then read a node's object executors' budgets, its
lanes' queues and its stages in flight while it stalls. Since
[F108](../features/object-work-in-flight.md) a node's figures carry them, a capture keeps them
(`stores-ab-report.py --objects`, its unmeasured runs included), and the refusals that end such a
wait log a WARN.

**Its silent waits, bounded.** Reading the put path for this item found four places a put or a read
waited with no bound and nothing logged, each fixed under its own number: a served lane whose writer
stopped ([Resolved #307](resolved/a-lane-whose-writer-stops-ends.md)), a client's attempt
([#308](resolved/an-object-attempt-gives-up.md)), one put's full feed stopping its connection's reader
([#309](resolved/a-full-feed-leaves-its-connection-read.md)), and connections that never probed a
vanished peer ([#310](resolved/peer-connections-keepalive.md)). Each fits this stall, and none is shown
to be its cause. Item 311, a stream task left waiting, is filed beside them.

### 316. A get's request on an object lane went unanswered, and its coordinator waited with no bound

`shoaladm bench` on the lab's SSD and disk legs at 2+1, on c0cb6f9a. ~~Where the request was lost is
not known: the asking link (`objects/lane.rs`, `Lanes::send` and `on_event`), the holder's served
lane, or between them~~ The request or its answer was held above TCP, at one end of its lane, until
the next traffic on that lane. Which end is not known, nor whether the kernel's TLS layer or the
program held it

**Medium: a get that waited ~~until its run ended, with nothing logged~~ ten seconds for an answer
that did not come, until its read was refused and went to another holder**
([Resolved #316, in part](resolved/unanswered-read-bound.md)). It happened ~~once, in the
fourth SSD capture of the comparison's second run (`shoal-ec21-drift`, 2026-10-26):~~ twice, in the
same arm on two legs of the comparison's second run, each time late in a 2+1 capture:
- **On the SSD leg** (`shoal-ec21-drift`, 2026-10-26), a 1 MiB get at one in flight, started at
  02:42:19.7 UTC in the third of `get100/s1m/c1`'s four runs, was never answered. Nothing else
  completed for the rest of the run, 25 measured seconds and a 10 second drain, so the run measured
  407 gets where its others measured about 2,400. The client gave it up with `ConnectionLost`
  ("early eof") once its 30 s retry budget was spent, its server having closed the connection, most
  likely as
  [Resolved #317](resolved/owed-connection-kept.md) describes.
- **On the disk leg** (`shoal-ec21`, 2026-10-26), in the same arm's fourth run, a get started at
  08:10:42 UTC and nothing completed after it, so the run measured 445 gets where its others measured
  about 1,800. It ended `Timeout` 60 s later, at the bound
  [item 308](resolved/an-object-attempt-gives-up.md) gave an attempt that makes no progress, its
  retry budget spent by then.
- **Each node's work in flight says where it waited**, the same both times. The capture keeps it
  every two seconds since [F108](../features/object-work-in-flight.md). From then until the run
  ended, europa ran one object task with one request waiting on one of its object links, while no
  node sent or served a request and no served lane on titan or hyperion owed an answer. A link holds
  a request's place until an answer arrives under its id or the link drops, and a served lane counts
  a request owed from its reading until its answer is written or dropped. So the holder ~~never read
  the request, dropped it unanswered, or answered it under an id the link did not hold~~ had not read
  the request, or had written its answer and europa had not read it.
- **On the disk leg it was answered late, not lost.** Europa still held the request's place and its
  task at the start of the next arm, the same gets at sixteen in flight, and had given both back by
  the start of the arm after it, 38 s later, with no line logged by any node between. A request's
  place is given back only by its answer, by its link dropping, or with the link itself when its
  executor stops or its holder's address changes. So its answer came a minute or more late, while
  the next arm's gets went over the same links, and that arm ran as its other runs did, 123 gets a
  second. On the SSD leg the next arm made 133 a second, none slower than 492 ms. 15 s into it
  (02:43:10.99), hyperion's object link to europa timed out and europa's to hyperion was reset, which
  would have given the request back too. Lanes do that about ten times a capture in the arms that
  fill a link.
- **Nothing was held in TCP.** Every peer lane, dialled or accepted, aborts a connection whose data
  goes unacknowledged for 5 s (`unacked_timeout`). On the disk leg no lane or link dropped from the
  run's start to the next arm's end, so neither the request nor its answer sat unacknowledged. Each
  was either never handed to TCP, or delivered and acknowledged. What waited was above TCP, at one
  end:
  - a frame in the asking link's queue that its writer was not woken for;
  - a record the kernel's TLS layer did not send;
  - bytes that arrived, but whose reader (the kernel's TLS layer or the executor) was not woken.

  The next frame on the same connection moves any of them.
- **Nothing was logged** but the SSD leg's drop.
- ~~**Only since europa's kernel moved, so far.**~~ **In this arm, only since europa's kernel moved.**
  Every capture since 2026-10-21 ran this arm 255 times
  with europa on 7.0.0-34, and none failed. Europa has run 7.0.0-38 since 2026-10-25, and two of the
  24 runs across hosts since then are these. The kernel is not the only difference: those earlier
  captures ran ten arms or fewer, where the comparison cycles through 26. Two in 24 cannot tell the
  two causes apart. The loop leg's eight runs of the arm, every node on europa's 7.0.0-38 and no
  link between them, all finished, and none of its 224 runs stalled. The run below added 192 more
  of the arm with europa on 7.0.0-38 (2026-10-27), and none stalled: two of 216 on that kernel.
- **But stalls of the same look ran on 7.0.0-34 too** (found 2026-10-27). ~~In F101's draws
  (`f101-hdd-rep3-draws-m4-14`, 2026-10-21, build 16d63291, every host on 7.0.0-34), all sixteen
  gets in flight of `get100/s64k/c16`'s first run stopped together 30 s in, on copies on disks. Its
  drain stayed idle for 320 s, and the run ended with `ConnectionLost` sixteen times
  (`target/lab/f96/chain-f101-again.log`). That was before F108 could say where it waited, and all
  sixteen at once is another shape than one read.~~ The stall in F101's draws, all sixteen gets in
  flight at once on copies on disks, is not this item. F101's third run met that shape again, and
  F108's figures put it on the coordinator's own disk, with no lane in it. It is
  [item 326](#326-every-get-one-node-coordinated-stopped-held-on-a-read-of-its-own-disk-and-nothing-was-logged).
  [Item 305](#305-a-captures-1-mib-puts-across-hosts-stalled-whole-and-its-check-could-not-read-10-objects)'s
  stall was on 7.0.0-34. What it and this item's two share: each crossed hosts, every peer lane
  ran under kernel TLS, and none was on the loop leg.

**Established by the lab's captures** (`shoal-ec21-drift` on the SSD leg and `shoal-ec21` on the
disk leg, slimmed into `shoal-spike/results/stores/`), their F108 figures and the three nodes'
journals. ~~It is the only one of the 288 runs above the inline threshold in the comparison's four
SSD captures~~ They are the only two of the 576 runs above the inline threshold in the comparison's
eight SSD and disk captures with a request waiting through two samples while no lane moved, and none
of lab 3b's and 3c's 906 such runs had one.

**Related to item 305**, a stall nobody heard about on another build. This may be its class, seen
now that F108 counts what waits.

**Fix direction:** ~~read the three places a request can be lost on a link that goes on working: a
frame the asking link was handed and never wrote, a request a served lane read and dropped
unanswered (every chunk request is answered once), and an answer under an id its link holds no
request for, which `on_event` drops without a word.~~ find the end that held it. Run the arm, and
read every node's sockets the moment a run stalls: both ends of each lane (`ss`'s queues and
counters), and the asking link's queue and the frames it wrote. Run it again with plaintext lanes
([F103](../features/plaintext-peer-lanes.md)), which leave the kernel's TLS layer out. ~~Then bound a
coordinator's wait on a holder's answer, as item 308 bounded a client's attempt, so a held request
is refused by name and the read goes to another copy or decodes.~~

**Its bound is fixed** ([Resolved #316, in part](resolved/unanswered-read-bound.md)): a reader's read
over an object lane is refused by name once its answer has not come within
`cluster.transport.object_read_timeout`, ten seconds, and goes to another holder or decodes. The
refusal reads the asking end's half of what the fix direction asks for, at the moment it happens: at
WARN, whether the link wrote the read, the answers the link read since, and its socket's queues each
way, and since 2026-10-27 whether the kernel had anything for the link to read (`readable`, a
zero-timeout `poll`), which under kernel TLS sees a record its layer holds where the queue count does
not. A late answer is logged ~~at INFO~~ at WARN with how late it was, since the lab's nodes log at
WARN. **Which end held it, and why, stays open.** The holder's end is read by nothing in the node;
its served lane's figures said it owed nothing. The next lab run is planned
([below](#the-run-that-reads-both-ends)).

#### The run that reads both ends

The arm alone on the SSD leg at 2+1, `get100/s1m/c1` with 24 runs a capture, eight captures
alternating plaintext peer lanes ([F103](../features/plaintext-peer-lanes.md)) with the default of
kernel TLS: 96 runs a side, about 2.3 hours, the user's choice of 2026-10-27. Beside it a watcher
fires on three idle seconds in a capture's log and snapshots every host's sockets (`ss -tinpmoe`,
with their `tcp-ulp-tls` state), `/proc/net/tls_stat`, the node's threads and its F108 figures,
three times a second apart, inside the ten seconds before the bound refuses the read. A refusal's
`written`, `readable`, `unread` and `last_received_ms` against `waited_ms` name the end at the
asker; the two ends' sockets of the lane, matched by port, say where the bytes were; and the sides
say whether kernel TLS takes part. If neither side stalls, the comparison's 26 arms come next.

**It ran on 2026-10-27** (`i316-ssd-ec21`, `ca06b540`, slimmed under
`shoal-spike/results/stores-ab/i316-ssd-ec21/`), and **neither side stalled.**
- 192 runs, 96 a side, and none had an idle second. The watcher never fired.
- Every capture read its 1,024 objects back.
- Gets a second were 80.0 [74.5–84.1] over kernel TLS and 85.9 [77.3–91.6] over plaintext lanes,
  1.07 and within. The p99 was 20.1 and 19.9 ms.

So the arm alone did not make it in 192 tries, where the comparison met it twice in 24, and this
run neither shows nor clears kernel TLS. The comparison's 26 arms, which cycle the lanes through
puts, patches and gets of every size, would be the next run, which is the user's call. The disk leg's stall in
F101's third run, which ran beside this one, is
[item 326](#326-every-get-one-node-coordinated-stopped-held-on-a-read-of-its-own-disk-and-nothing-was-logged).

### 132. `ephemeral_sorted_table` aborted once in glibc's thread-cache teardown

One workspace run aborted this test binary with SIGABRT after its first test passed. glibc
printed `tcache_thread_shutdown(): unaligned tcache chunk detected`. That message means a heap
chunk on a thread's cache list was corrupted before the thread exited: something wrote past an
allocation or freed one twice. The other fourteen tests in the binary never reported.

**Established by running it, once.** The run was `cargo test --workspace --no-fail-fast --
--test-threads 6` for [F55](../features/cluster-upgrade.md), a change that touches no engine
code. Run alone straight after, the binary passed all fifteen tests. The cause is not known.
The suspects are the code that is `unsafe` about a heap it does not own: the zero-copy archived
responses, and the `Send` wrappers this page lists under **Unsafe `Send` invariant**. The next
step is running the binary in a loop under ASan (`RUSTFLAGS=-Zsanitizer=address` on nightly)
until it aborts, then reading the report's first frame.

**A candidate cause was found and fixed, and is not shown to be this.**
[Resolved #133](resolved/read-plan-rc-across-shards.md) was a shared `Rc` in every split query's
metadata, raced on by two shard threads: heap corruption from exactly the `unsafe` `Send` this
entry suspected. A standalone server splits gets across shards too. But this binary, run under
ASan (`-Zsanitizer=address -Zsanitizer-recover=address`) on the unfixed tree, passed all fifteen
tests and reported no use-after-free, only gxhash reading past the end of a 13-byte key, which it
does on purpose within a page. So this stays open until it recurs on a tree with #133 fixed, or
never does.

**Looped under ASan in round 12, 169 runs, no abort.** The binary built with
`-Zsanitizer=address -Zsanitizer-recover=address` on `030b57a` (the tree with
[Resolved #152](resolved/kanal-receive-races.md)) ran all fifteen tests 169 times at six threads
on europa, beside lab loads (`target/lab/r12/132/loop.sh`). Every run reported exactly one error,
at one address: gxhash's `get_partial_unsafe` reading past a short key. Nothing else, and no
`tcache` abort. It has not recurred in any suite run since it was filed either, so it stays filed
with that as its record.

### 142. Two fixture tests fail intermittently on an idle host

`lost_response_retry_returns_original_result` stops at `group …'s checkpoint never reached 5:
[(0, Some(0))]`: node zero, killed and restarted, catches up (its digest matches) but reports
checkpoint 0 for the group for the whole 60 second wait, through repeated `ROTATE` and `COMPACT`
verbs. `migration_resumes_after_each_phase_failure` fails less often.

**Established by running it**, on the development host with nothing else running, at the commit
that fixed items 139 to 141 and applied O62:

| Test | Current tree | `5c49888` (before 139–141, O62) |
| --- | --- | --- |
| `lost_response_retry_returns_original_result` | 4 of 17 runs failed | 0 of 6 |
| `migration_resumes_after_each_phase_failure` | 2 of 8 runs failed | 0 of 3 |

Restoring the old fixed map fold on the current tree gave 8 of 8 passes, but the next 8 runs with
O62 on passed too, and the lost-response test had also failed once in an earlier loaded run from
before these changes. With logs on (`SHOAL_CHILD_LOG`), 6 of 6 runs passed. The samples are too
small to say whether the changes made the failure more likely, and nothing found links them. What
decides a restarted member's checkpoint is that a sealed WAL segment is handed to the compactor
only once every group on the shard has applied past it. A group on node zero that has not applied
past a segment would hold every other group's checkpoint on that shard. Filed with its rates so
that the next change to that path, or the next run, can say more.

**Round 15** ([#142 in round 15](../cluster-testing/correctness.md#142-in-round-15)): the whole
workspace at six threads passed 1,740 of 1,740, and the loop of the six heaviest tests found two
shapes in 66 runs. One was [#195](resolved/scheduled-scrub-starved.md), a node's scheduled scrubs
starved by version churn, fixed; 60 runs on the fix passed. The other, once:
`migration_resumes_after_each_phase_failure` with one group's move left at `Configured` for 240 s
after its driver was killed at that phase, its `activate` never answered. Its logs were not kept;
the loop now keeps them.

**Round 16** ([#142 in round 16](../cluster-testing/correctness.md#142-in-round-16)): the whole
workspace at six threads passed 1,745 of 1,745, and the loop ran again with every failing round's
logs kept (`target/lab/r16/142/loop-keep.sh`). Its first round caught the stuck move round 15
saw once, with its logs: **[Resolved #197](resolved/retired-driver-holds-slot.md)**. A move's
source that won the election a killed driver left resumed at `reconfiguring`, skipped the
hand-off that keeps a source from driving its own removal, and reconfigured itself out; the
published map then retired its copy under the running driver, whose lead check read the
shut-down handle's frozen metrics, so it polled a dead group for the migration timeout holding
the shard's one driver slot - and the next move the shard led, at `Retiring` after *its* driver
was killed, was never driven. Fixed, with a fixture test that fails on the unfixed tree. One
panic in the round was not this item and is not to be filed here:
`a_restarted_volatile_leader_elects_nobody_missing_its_commits` hit openraft's
`log_state_reader.rs:25` assertion once, on the first run of the fixture's failover tests on
[F62](../features/failover-window.md), because the amnesiac grace had halved with the lease;
the grace is four bases again and the test passed four of four after it. The workspace run on
the round's last code passed 1,744 of 1,746, with two deadlines under load that passed alone
twice each and are this item's: `single_node_data_has_a_verified_cluster_migration_path` judged
its restore before the records landed (*the groups restored other records than the export holds:
0 against 400*), and `unplaced_member_forwards_every_query` read a node's readiness before the
placement was initialized (*initialized: false* with every member up). Six rounds of the loop on
#197's fix passed 36 of 36. The first recurred in the workspace run for
[F65](../features/query-figures-home-tab.md), at the same line with *267 against 400*, and
passed alone in 8.8 s. That is its third failure in a full run, so it belongs in the loop's
list.

The suite run for [Resolved #144](resolved/post-heal-elections.md) at six threads failed
`lost_response_retry_returns_original_result` again, and also `scheduled_scrub_quarantines_without_an_operator`,
which had not failed before. Both passed alone afterwards: two and six runs out of two and six.
The run for [O67](optimizations.md#o67-ten-thousand-retained-entries-is-seconds-of-a-busy-group)
failed the lost-response test again, with `local_rehome_recovers_after_each_crash_point` and
`returning_node_catches_up_by_log_or_snapshot` (which sets its own retention, so the new default
does not reach it). All three passed alone straight after. What the loaded failures share is a
deadline the suite's load outruns, which is what this item is now tracking.
The run for [#146](resolved/apply-wait-on-a-lagging-copy.md) failed
`returning_node_catches_up_by_log_or_snapshot` a second time, and this one was the test's own
race, now fixed: *"the senders counted 6 transfers and node two installed 7"*. A receiver counts
an install when it lands, and its sender counts the transfer only when the end's answer reaches
it, so a read of both in between finds one more install than transfers. The test now waits up
to ten seconds for the senders' count.
The run for [#159](resolved/map-ahead-of-archive.md) failed
`scheduled_scrub_quarantines_without_an_operator` and `local_rehome_recovers_after_each_crash_point`
again, and both passed alone, three runs each.
The first suite run after [#155](resolved/restore-retries-unreachable.md) failed its new test,
`a_restore_rides_out_an_unreachable_member`, which passes alone (ten of ten, four at the time and
six more after the disk-full rerun on the lab) and passed in the next full suite run. That run's log kept only the summary line, so the failure's message was not
captured. The test waits out a 25 s isolation with a 20 s phase deadline and a 5 s retry pause, and
the margins are what a loaded host erodes.
While proving [#170](resolved/uncached-log-reads.md), `migration_resumes_after_each_phase_failure`
was run eight times on its own on the fixed tree: 2 of 8 failed. One failure was the test's
`"no member of the target is up to take the lead"`, and one was openraft's own debug assertion in
the test process's node, `Some(log_id) <= committed` at `log_state_reader.rs:25`: a member was
handed a log id at an index it had already committed, under a different leader. Because #170
changed how a leader reads its log, the same loop was run on `0296da8`, the tree before it. The
assertion fired there on the first run, and 2 of the 3 runs taken failed. So it predates #170,
and it is the first time this item has a message from inside openraft rather than a deadline.
The assertion is the one [Resolved #109](resolved/volatile-majority-loss.md) met for a volatile
log. Whether this test's durable groups can reach it the same way is not established.
The `shoal-core` change for [#148](resolved/stale-intent-log-tail.md) was followed by one failure
in the first four runs of `shoal/tests/persistent_unsorted_table.rs` at six threads, whose name the
run did not keep, and none in the next nine.
The seven full runs of the suite for items 160 to 168 at six threads gave these, each run with
nothing else on the host:
- `local_rehome_recovers_after_each_crash_point` and `migration_resumes_after_each_phase_failure`
  failed once each (the rehome test on *"No such file or directory"* from a child). Both passed
  alone. The rehome test then failed one of five runs alone, on *"node two never died at
  before_finalize"*, the first failure of it alone on record.
- `a_restore_rides_out_an_unreachable_member` failed once, with one group handed back at
  `Pending` for want of the isolated member and not driven again within 300 s. It passed alone,
  and in the next two full runs.
- `lost_response_retry_returns_original_result` failed once, on its usual checkpoint.

Two failures in those runs were not this item and were fixed: `mixed_versions_exchange_real_cluster_operations`
raced its activation against a member report (on [Resolved #155](resolved/restore-retry.md)), and
`an_unreadable_partition_stalls_one_copy_and_repairs_it` did not retry a write the stalled copy
refused retriably.
The full run for [Resolved #176](resolved/unreadable-voter-log.md) at six threads passed 127 of 130:
`local_rehome_recovers_after_each_crash_point` (*"No such file or directory"* from a child again),
`scheduled_scrub_quarantines_without_an_operator` (its quarantine never committed in time), and
`a_move_asked_again_rebuilds_its_learner_from_nothing`, which is the test's own race and not this
item: its first move ended `Moved` before the test cut the spare's links, so the failure it waits
for never came. All three passed alone straight after.

**The openraft assertion is resolved** ([Resolved #142](resolved/volatile-amnesiac-vote.md)), and
it was not a timing. It was an acknowledged write lost. The group was the ephemeral table's, and
the leader the test restarts at the `reconfiguring` phase came back with its memory log gone. It
then granted its vote to a follower that had missed the last committed entry, and the follower
that kept it asserted when the new leader's entries reached it. The deadlines above remain open:
the checkpoint wait, the rehome's missing file, the scrub's quarantine and the restore's
isolation. After the fix, `down_retains_placement_during_grace` also failed once in a loaded run
of the fixture binary and passed three times of three alone.
[Resolved #152](resolved/kanal-receive-races.md) found that the compactor could lose a job it was
handed when its wait for the next job lost a race against a retry's timer. A lost merge holds its
WAL segment, and a held segment holds every group's checkpoint on its shard, which is the shape of
the lost-response test's *"checkpoint never reached 5"*. Whether it was the cause is not
established; round 12's suite runs record the rate on the fixed tree.
The first full run of round 12 (`05e9e15`, 1,715 tests at six threads) failed only
`a_restore_rides_out_an_unreachable_member`, its second failure on record, and in the same shape
as the first: one group left at `Pending` with no driver and no attempts, never driven again
within 300 s, while the other two were `Done`. It passed alone straight after, and ten runs of it
alone with twenty busy loops on the host all passed (`target/lab/r12/restore-loop.sh`). The record
says something the deadline alone does not: the only path that leaves a group at its starting
phase with no driver is a driver that lost its lead handing the group back for the new leader
(`drive_group_restore`), and every shard polls for a group it leads at every tick. So either no
member led the group for five minutes, or its leader's shard believed it was already driving a
restore (`driving_restores` is one at a time per shard, and cleared only by `RestoreDone`). The
next failure should be caught with `SHOAL_CHILD_LOG` to tell which.
Round 13 found a third way, and it is the one the record fits: the leader's shard believed the group
was **done**. A driver whose first progress commit failed also failed the group, and it reported
`Done` to its loop whether or not that `Failed` commit landed. When neither landed, the record
stayed at `Pending`, with no driver and no attempts, and the loop never drove the group again.
That is fixed as [Resolved #183](resolved/restore-driver-uncommitted-done.md), established by
reading the source. The stall itself was not caught: a loop of the test beside five other heavy
fixture tests at six threads, with child logs (`target/lab/r13/142/loop.sh`), passed it in every
round on the unfixed tree. It stays filed here until it is either caught or has gone a round of
suite runs without recurring.
Two of the rehome test's failures on record here, *"node two never died at before_finalize"* and
*"No such file or directory"* from a child, were one defect, found in round 13 with child logs and
fixed as [Resolved #186](resolved/marker-lost-update.md). The control thread rewrote the storage
marker while the pool rehomed the files, and a finished rehome's executor count was lost. They
are no longer deadlines. The lost-response test's *"checkpoint never reached 5"*, this item's
first and most frequent shape, was not a deadline either: a WAL segment recovered at a restart was
never sealed when a rotation reached the node before an entry did, and the sweep, which stops at
the first unsealed segment, handed nothing to a compactor again. It is fixed as
[Resolved #187](resolved/recovered-segment-never-sealed.md), caught with child logs in round 13.
What is left here are deadlines under the suite's load (a write not committed or a leader not
elected in time, the scrub's quarantine) and the restore stall, which has not recurred.
Round 14 found that most of those deadlines were a defect too. The six heavy tests run together
at six threads (`target/lab/r14/142/loop.sh`) failed 11 of 42 over seven rounds, five of the six
tests at least once, and the rehome test with its setup writes retrying for 30 s still failed on a
lease that lapsed for the whole 30 s. The leader's followers had handled every append; the leader
had thrown each answer away because it came later than openraft's budget of one heartbeat
interval, 100 ms at the fixture's base. That is [Resolved #190](resolved/append-answer-thrown-away.md):
an append now waits at least the election timeout. On the fix the same loop passed 30 of 30 over
five rounds. Two fixture changes went with it and are kept: a start waits up to 20 s for every
placed group's first leader (`Cluster::settle_leaders`), and the rehome, scrub, returning-node and
migration tests' setup writes retry, as does the lost-response test's acceptance of a commit that
outlasted its one second deadline (`OutcomeUnknown` beside `Timeout`). What is left here is the
restore stall, which has not recurred since #183, and whatever the next full suite run finds.
That run found a new shape: `leads_follow_the_members_lead_weights`, whose node weighted four
led 3 of 6 groups at the test's 120 s deadline. It passed alone four of four and failed two of
three beside the five heavy tests, and one of three with #190's floor taken out, so it is the
load and not the floor. ~~Under that load a node's links are judged impaired, and the balancer
moves no lead while they are ([#182](resolved/slow-link-leadership.md)).~~ It was neither (2026-10-28):
the row judged a draw. At 4:1:1 F58's rule names the node weighted four for each group with
probability two thirds, from identities every run mints afresh, so it is named for three or fewer
of six groups in a third of runs and four or fewer of nine in 14.5%, whatever the load. The
workspace run after [F64](../features/stats-tui.md) failed it once more the same way, with the
heavy node leading 2 of 6, and it passed alone in 21 s.

The workspace run after [X3](../object-storage/bytes-through-groups.md), at six threads, failed two
of 2,081, both of which passed alone. `single_node_data_has_a_verified_cluster_migration_path`
restored 267 of 400 records, the figure X1's run met. And
`a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver`, [#197](resolved/retired-driver-holds-slot.md)'s
test, found node two leading the group where it asserts the source won the election the killed
driver left: the test pauses node two so that the source's vote request is answered first when it
resumes, and under the suite's load node two's own campaign got there first. The first of these
is the deadline this item is about; the second is the test arranging an election by timing, and
it passed alone in 12 s.

The workspace run after [X8](../object-storage/small-writes.md), at six threads, failed one of
2,114: `single_node_data_has_a_verified_cluster_migration_path` again, restoring 150 of 400
records, and it passed alone in 8 s. The run after [X9](../object-storage/table-latency.md) failed
the same test the same way, 133 of 400, and it passed alone in 8 s.

Since 2026-10-22 every failure under load is recorded on
[Tests That Fail Under Load](flaky-tests.md), and ~~four~~ ~~three~~ ~~two~~ none of its rows are this
item's now:
~~`single_node_data_has_a_verified_cluster_migration_path`, which failed in fifteen runs from
2026-10-11 to 2026-10-21 with 0 to 267 of 400 records restored when it read them,~~
~~`leads_follow_the_members_lead_weights`~~, ~~`unplaced_member_forwards_every_query`~~ and
~~`a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver`~~. The lead weights row's child
logs in the flaky-test plan's loop had every group led by the voter the rule names, at [3, 1, 5], and
it judges each group's leader against the rule since 2026-10-28.
`unplaced_member_forwards_every_query` read readiness before its node's shards held a map, and reads
it once they do ([Resolved #280, #287, #290](resolved/fixture-reads-too-soon.md)). The page's first table is
what this item's deadlines turned out to be. **The migration row was never a deadline**
(2026-10-27): its records were a restore's report of a group finished by a drive that never
installed it, which says nothing was restored
([Resolved #327](resolved/restore-figures-kept.md)).

---

**`a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver` arranges its election since
2026-10-27**: it timed a pause so the move's source would win, and under load the paused member's
own timer won three times. A fixture verb now keeps that member from standing
([142, in part](resolved/an-election-arranged-not-timed.md)). ~~The item's other rows stay here, each on
[Tests That Fail Under Load](flaky-tests.md).~~ Its last, the lead weights row, left that page on
2026-10-28. What is left of this item is the restore stall, which has not recurred since #183.

### 311. A whole chunk's stream whose sender stops leaves its task waiting and its file held

`shoal-core/src/server/objects/serve.rs` (`Streams::take`, `Streams::write`, the `open` map)

**Medium: a leak, not a stall.** A whole chunk sent as pieces is one stream on its holder:
- the first piece starts a task, and its sender stays in the executor's `open` map, keyed by the
  slice, the connection it came on and the stream's nonce;
- the task writes each piece as it arrives, and ends at the last piece, at a failure, or when its
  sender is dropped;
- the sender is dropped only at the last piece or when a send to a task already gone fails.

So a stream whose asker stops sending never ends:
- a put given up between pieces, or an asker whose lane went down mid-stream, leaves its sender in
  the map and its task waiting on its next piece (`pieces.next()`);
- the task holds its `WholeWriter` meanwhile, a fresh chunk file of its class being written, or one
  taken from the slice's free pool;
- nothing drops a dead lane's streams, since a served lane's end leaves the `open` map as it was.

Every such stream holds a file and its descriptor until the node stops, and its chunk's class
loses a pooled file each time. It answers no request and holds no request's room, so it stalls
nothing.

**Established by reading the source**, while reading the object lane for
[item 305](#305-a-captures-1-mib-puts-across-hosts-stalled-whole-and-its-check-could-not-read-10-objects)'s
silent waits ([Resolved #307](resolved/a-lane-whose-writer-stops-ends.md) to
[#310](resolved/peer-connections-keepalive.md)). Not reproduced, and not counted anywhere: a node's
figures show no open streams ([F108](../features/object-work-in-flight.md)).

**Fix direction:** a served lane that ends drops every open stream of its connection, so each task
aborts its writer and gives its file back; and a stream with no piece for the lanes' stall bound is
given up the same way, for the streams of this node's own puts, whose origin is zero and never ends.
A test sends a stream's first piece and stops, then reads the slice's free pool back whole once
the lane is gone.

---

### 326. Every get one node coordinated stopped, held on a read of its own disk, and nothing was logged

`shoaladm bench` on the lab's disk leg at three copies, in F101's third run (`f101-hdd-rep3-i314`,
2026-10-27, `ca06b540`). The path is a coordinator's read of its own copy (`shard/objects/read.rs`,
through `ObjectStore` to the object executor that owns the slice), which no bound covers.

**Medium: every object get through one node stopped, unbounded and silent, for a minute or more.**
- **Where.** In the eighth of sixteen captures (`f101-hdd-rep3-i314-local-8`), the side with no
  margin, so every coordinator reads its own copy first. 64 KiB gets at sixteen in flight stopped
  together 28 seconds into the arm's second run, at 05:53:29 UTC. The arm after it, 1 MiB gets at
  one in flight, answered nothing in its whole run: its first get stopped at once.
- **Each node's work in flight says where they waited.** These are F108's figures, kept every two
  seconds.
  - From the stop on, titan ran sixteen object tasks, and seventeen once the next arm's get joined
    them.
  - Titan had one foreground request in flight on its slices and 256 KiB drawn from its object
    budget.
  - Titan had no request waiting on an object lane and owed none.
  - europa and hyperion had nothing in flight.

  So every get titan coordinated waited on titan's own copy, on its disk. At sixteen in flight each
  worker's next get through titan stopped within a second of the first.
- **Nothing was logged.** No node wrote a line from the capture's first run until its teardown.
  [Item 316](#316-a-gets-request-on-an-object-lane-went-unanswered-and-its-coordinator-waited-with-no-bound)'s
  bound refuses only a read over an object lane. A read of a node's own slice that never answers is
  waited on for as long as its task lives.
- **It let go a run later.** Titan still held the tasks, the request and the draw when the 1 MiB
  run's drain ended, about 05:55:20. It held none of them at the next arm's first sample, three
  seconds later, and nothing was logged between.
- **The arm had stopped the same way before**, in F101's draws (`f101-hdd-rep3-draws-m4-14`,
  2026-10-21, build 16d63291, every host on 7.0.0-34, a margin of four). All sixteen gets in
  flight of `get100/s64k/c16`'s first run stopped together 30 s in, on copies on disks. Its drain
  stayed idle for 320 s, and the run ended with `ConnectionLost` sixteen times
  (`target/lab/f96/chain-f101-again.log`). That was before F108 could say where it waited.
- **It is not item 316's shape.** There one read waited at its asking link, on a lane. Here no lane
  took part.

**Established by the lab's captures** and the three nodes' journals: once in the 128 runs of F101's
third run, and once in the 128 of its second. The slimmed captures are under
`shoal-spike/results/stores-ab/f101-hdd-rep3-i314/`. The full ones, with their F108 figures every
two seconds, are under `target/lab/stores/captures/hdd/`. Where the request stopped is not.

**Related to [Resolved #249](resolved/an-executor-parked-with-work.md).** ~~Its hangs in the
object lane's tests look the same on one host: a read on an object executor drew its budget and never
came back, its executor asleep. This may be that item's cause on a deployment, where no executor
shares a cpu.~~ That item's cause is found and fixed in the glommio fork: an executor that found a
preemption due before its queues ran went to sleep with their tasks queued. A deployed executor's
thread held past its 100 µs preempt timer meets it too. It does not explain this stall alone: an
executor asleep with work wakes at its next event, and this stall outlasted the next arm's first
get. Whether that get reached the executor is not known. The next disk leg, on a build with the
fix, says whether it comes again.

**Fix direction:**
- Catch it with the threads' states. Run the disk leg's 64 KiB gets at sixteen in flight beside a
  watcher that, on three idle seconds, reads every node's object executors' threads (`wchan`) and
  their F108 figures, and has the node log the stuck request's slice, chunk and await point.
- Bound a read of a node's own slice as item 316 bounded a lane's. It would be refused by name past
  `object_read_timeout`, with the slice's state logged, and sent to another copy.

### 329. A group of two voters elected no leader for a minute under load

`shoal-core/src/server/shard/groups.rs` (`start_group`, its head start; the shard's rule for standing);
`shoal/tests/cluster_fixture.rs` (`node_transfer_budgets_bound_concurrent_sources`, its setup)

**Medium if it is what it looks like: every write to a group's tablets refused for a minute.** The
row starts five nodes at a factor of two, so every group has two voters and needs both to elect,
and writes twenty batches of notes through node zero, each sent again until it lands. In the
confirmation loop's fifth round (`w6`, 2026-10-27) every try of one batch for a minute was refused
the same way, seventeen of them, and the row gave up:

```text
a note in the batch was refused: Server { …, code: NotLeader, msg: "group f3bef91496354dc5 elected no leader within the deadline" }
```

A fresh group is initialized by its placement primary, and its other voter stands after a head
start of four election timeouts, so a group whose two copies run and talk elects in seconds. A
minute without one is a copy that never started, never stands, or cannot reach the other: what
[item 142](#142-two-fixture-tests-fail-intermittently-on-an-idle-host)'s restore stalls and the
held copy of [its move resume row](resolved/an-election-arranged-not-timed.md) each turned out to be
in part. Which, here, is not known.

**Established by running it**, once, under item 328's fix. The row passed in the four rounds before
it and in every round of the loops before the fix.

**Fix direction:** read what the row now prints. Since 2026-10-27, each refused batch names its
group, and the row prints every node's view of it: whether each voter hosts a copy, whether the copy
is up, whom it names the leader, its log, and whether its shard stands for elections
(`ShardReplication::stands`).

**Seen again, with the views** (`w7`'s third round). Group `93faef223175298d` was held by nodes two
and three, its two voters. Each copy had **no membership** (`voters: []`), an empty log, no leader,
and its vote at term one. Node two's shard did not stand; node three's did. openraft counts a copy
initialized once its vote leaves term zero (`RaftState::is_initialized`), and refuses to initialize
it after that. So neither copy can ever be initialized, and with no membership neither can stand: the
group has no way to a leader. The head start's `initialize` and the primary's are each refused, and
were logged at DEBUG as *a group was initialized already*; since 2026-10-27 at INFO, as *a group's
initialize was refused* with the refusal. What moved both votes to term one with no
membership entry anywhere is not known: a vote is saved at once, and a log entry with the next batch's
sync. The next failure's child logs say, since the loop keeps them for this row alone
(`SHOAL_CHILD_LOG_TESTS`).

### 348. A failed device's left slice waits out the readers' grace, and a move that needs it waits with it

`shoal-core/src/server/shard/objects/moves.rs`, `release_due`

**Medium: a device failure's recovery held five minutes for no reader.** A slice a placement group
left, by a switch or an abort, is released once `object_timings.reclaim_grace` has passed since its
driver first saw it, 300 s by default: the grace a reader of a replaced or deleted object is given.
`release_due` waits for a slice on a node that is down and skips that wait for a slice that is gone,
whose device failed, was retired or left the map, but either way it then waits out the grace. A
slice that serves nothing has no reader to wait for. Meanwhile a group whose next move would place
it on a slice it still names as left does not begin: X1's rule, so nothing it holds there is taken
for what a copy put there. So a move given up while a device fails, its slot gone with the pool map
it was begun under, can leave a group behind its target until the grace ends.

**Measured on the lab** by [M23's exit](../future-work/scans/m23-exit.md)'s drivers rounds
(2026-10-31), `rw50` of 1 MiB objects beside an operator's `fail-device`, two rounds a side: three of
the four device failures settled 305 to 306 s after they were asked, the moves off the device
begun and switched in their first seconds and every `ReleaseDone` committed together at the grace's
end, and one settled in 26 s; 18 to 41 moves were given up in each, most as *its slot is gone*. The
same holds on the commit before M23 and at its exit, so it is not M23's. Not reproduced in a test.

**Fix direction:** release a slice whose device serves nothing without the readers' grace, under
the seal a release already takes; and count such a group apart from the moves still running, so an
operator can tell a group held behind a release from one still copying.

### 300. The inventory wizard drops an inventory's `object_timings` when it edits one

`shoaladm/src/wizard/form.rs` (the inventory it builds, `object_timings: BTreeMap::new()`)

**Low: an inventory edited in the wizard and saved loses its `object_timings`.** The form keeps every
key of an inventory it edits that it has no field for, as it was: the removal grace,
`wal_commit_delay`, the `replication` block, and since [F103](../features/plaintext-peer-lanes.md)
`plaintext_lanes`. It builds `object_timings` empty instead. So the file it saves loses the
deployment's reclamation timings ([F92](../features/reclamation-and-device-lifecycle.md)) and its read
margin on disks ([F101](../features/disk-read-margin.md)), and a later `reconfigure` renders every
node at the engine's defaults.

**Established by reading the source**, while F103 carried its key through the same form
(2026-10-22). Not reproduced.

**Fix direction:** keep it as the form keeps `replication`: a field filled from the inventory it
edits and written back, with a test that an inventory round-trips through the form whole.

### 282. `an_erasure_coded_move_decodes_what_its_old_holder_lost` misses its deadline under load

`shoal/tests/cluster_fixture.rs` (`an_erasure_coded_move_decodes_what_its_old_holder_lost`)

**Low: a fixture row fails under the workspace's load and passes alone.** The row puts eight objects
of one 2+1 stripe each, loses node two's first device, fails it by an operator's order, and gives
every move ten minutes to decode the lost positions onto node two's second device. On 2026-10-20 it
failed twice under load: in F96's workspace run at six threads, before the loss, with *node two's
first device held nothing to move*; and in a rerun of that run's eight failures at three threads,
with *node two's second device holds 0 of the 3 positions its first held, 16 moves in flight* at
the deadline. It passed alone in 128 s, and beside two other rows of moves at three threads.

**Established by running it**, at F96's tree, without the cause. The failing runs kept no child
logs. The passing run beside the other two rows did: its moves waited their turn on the arrival
device (*has another move arriving on it*, a move a device at a time) and their groups' leaders
failed to confirm under load. None of F96's refusals is in them: no units past a file, no piece
refused, no `NoSpace`. F95's workspace run, at the commit before F96, passed the row; one pass is
not enough to clear F96, nor are two failures enough to blame it.

**The first message is a separate question**: whether eight objects' positions on node two can all
miss its first device by placement alone, about one run in 256 if each lands on either device
evenly, or whether the row read the device before the puts' chunks were in place.
[Resolved #354](resolved/move-row-premise-by-chance.md) (2026-11-01) shows placement alone can: each
group's copy on node two lands on either of two devices of one weight by a draw of its own, and
`move_serves_reads_and_writes_throughout` met the same premise failing with twelve objects. The fix
there, putting until the first device holds a chunk in place, fits this row too.

**Fix direction:** run the row under the workspace's load at the commit before F96 and at F96 with
`SHOAL_CHILD_LOG`, a few times each, before anything else; give its deadline a figure from those
runs; and have it put until node two's first device holds a position, rather than assert that it
does.

### 279. shoal-bench's runner half no longer builds without the engine

`shoal-bench/src/fingerprint.rs` (181), `shoal-bench/src/run.rs` (122)

**Low: the half that judges a change does not build on its own.** `cargo check -p shoal-bench
--no-default-features` is the runner without `shoal`, which `compare`, `status` and `render` are
meant to need nothing more than, so a change can be judged while `shoal-core` will not compile
([bench runner](../features/bench-runner.md)). It fails with two errors: `fingerprint.rs` hashes a
file with `shoal::gxhash::gxhash64`, and `run.rs` names
`crate::workloads::harness::cluster::RemoteSpec`, both outside `#[cfg(feature = "workloads")]`. A
default build, which every workspace check is, compiles both, so nothing noticed.

**Established by running it**, at `c9620746`, by F94 while it added a renderer to that half.

**Fix direction:** gate both under `workloads`, with the fingerprint's hash taken from a crate the
runner already has, and add `cargo check -p shoal-bench --no-default-features` to the checks
CLAUDE.md lists, so it is run.

### 278. An inventory whose pool the engine refuses deploys, and every node restarts on it until a client gives up

`shoaladm/src/deploy/inventory.rs`, `Inventory::validate` (622), and the check it does not call,
`PoolSpec::check` in `shoal-proto/src/shared/pools.rs` (667, the refusal at 814)

**Low: a pool a node refuses is found by its nodes, not by the inventory.** An erasure coded pool
that names `small_writes`, as a copy of `tmdb_cluster.yaml` with its redundancy changed does, is
refused by every node at its start (`it names small writes, which an erasure coded pool does not
take`). shoaladm judges an inventory's shape, roots and devices before it deploys, and not its
pools, so a deploy or a bench installs the nodes, systemd restarts each every few seconds, and
`bench run` fails minutes later with `could not connect` and no word of why: the reason is in each
unit's journal.

**Established by running it**, by [F94](../features/bench-object-endpoints.md)'s first try of its
loop leg on the lab (2026-10-18): thirty-four restarts of each node before the bench gave up.

**Fix direction:** `Inventory::validate` checks each pool with the engine's own `PoolSpec::check`,
which shoaladm reaches through `shoal`'s client half, so an inventory is refused by name before any
host is touched.

### 275. `a_put_refused_by_a_moved_group_leaves_nothing_where_it_moved_from` outruns its wait for two drains' releases under load

`shoal/tests/cluster_fixture.rs`, the wait for both drained devices to empty (26817)

**Low: a test times out on a busy host, for a reason not established.** Two devices are drained at
once and the test waits up to 900 s for their releases to empty both. Under the workspace run of
2026-10-17, and again beside eight other fixture rows at three threads, they had not; alone it
passed in 296 s, and earlier that day beside two other drain rows at three threads in 412 s. Whether
the releases were slow under the load or one was stuck was not told apart.

**Established by running it**, failing twice and passing twice, for the workspace run of
[Resolved #260 to #273](resolved-issues.md). It failed again in F94's, F96's and 2026-10-21's workspace runs.
`a_put_through_a_stale_placement_leaves_nothing_on_a_drained_device` waits the same way, 300 s for
one drained device, and failed the same way (*the drained device emptied by its releases never
came*) in the sweep's run of [Resolved #253](resolved/put-left-on-moved-holder.md) and in the
rotational run of 2026-10-22, passing at three and at two threads after ([Tests That Fail Under Load](flaky-tests.md)).

**Fix direction:** when the wait gives up, report what each drained device still holds and which
groups still name it left, so a stuck release is told from a slow one; then lengthen the wait or
file the release.

**The rows say what each drained device still holds since 2026-10-27** (`wait_drained_empty`): its
chunks, the first few named, and every node's reclaimer figures, when the wait gives up.

### 254. A capture names the project's commit beside a node program the inventory names prebuilt

`shoaladm/src/bench/` (the capture's provenance), `tmdb_cluster.yaml` and every copy of it

**Low: a capture can describe a node it did not run.** An inventory that names `server:` hands
`shoaladm bench run` a program it installs as it is, and the capture records the project's commit,
the worktree it ran from, as `project.commit` beside the program's `program_sha256`. Nothing in the
capture says the program was built at another commit. The lab's inventories all name
`target/deploy/release/tmdb-dataset-node`, so a bench run from a worktree moved to a new commit
measures whatever that file was last built from.

**Established by running it** for [Resolved #253](resolved/put-left-on-moved-holder.md): a capture
labelled for `5c2b935` recorded `project.commit` `5c2b9352e632` and `program_sha256` `eab42571…`, the
`1edbcdb` build of 17:36 that day, and none of its nodes carried `5c2b935`'s sweep.

**Fix direction:** the capture records the program's modification time and a commit the program
names itself, built in by `shoaladm build`, and `bench run` refuses, or says by name, a prebuilt
program older than the project's commit.

### 252. F91's journal test cannot pass under `SHOAL_TEST_ROTATIONAL=1`

`shoal/tests/devices.rs`, `rotational_device_needs_a_journal_device`; `shoal/tests/utils.rs`,
`for_this_run`

**Low: the runbook's rotational line fails by its own harness.** CLAUDE.md runs
`SHOAL_TEST_ROTATIONAL=1 cargo test -p shoal --test devices --test device_store --test objects`, the
M14 to M18 device suites again with every device a disk. Under it `for_this_run` gives every device a
test names a journal beside it, so the test that starts a disk with no journal to see it refused
starts it as a disk with a journal:

```text
thread 'rotational_device_needs_a_journal_device' panicked at shoal/tests/devices.rs:214:13:
a start that breaks a disk's rule was not refused ("names no journal")
```

~~Two of F91's refusal tests~~ Since [Resolved #457](resolved/test-disk-that-names-no-cache.md) this
is one test. `rotational_device_with_its_cache_on_is_refused` failed the same way at its case of a
kernel that names no cache, because the run's stand-in disk wrote through wherever the override named
no cache. A test can now say the kernel names none, and the stand-in keeps that word. That test
passes under the variable.

**Established by running it** for [F92](../features/reclamation-and-device-lifecycle.md), which
touches neither file; both pass in a default run. `device_store` and `objects` pass whole under the
variable, as do F92's six fixture rows. It was run again for item 457 on 2026-12-01, when the journal
test still failed and the cache test passed.

**Fix direction:** the journal test already arranges its own disk facts and journals. It should not
take the run's rewrite, so it skips under the variable and says so, as a multi-slice test does.

### 19. `memory` has no serde default

`shoal-core/src/server/conf.rs:30-32` — the only field in `Resources` without a default. A
`resources:` block omitting `memory` fails to deserialize. Omitting the whole block yields
`memory: 0`, so eviction runs continuously.

### 21. Constant and comment mismatches

(`MIN_ARCHIVE_COMPACTABLE` and its two use sites said 100 MiB of a value that is 10 MiB, and were
corrected with [O74](optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench);
`default_intent_log_size` had the same mismatch and was corrected before it.)

Also `RemoteTracing::Grpc` exports over HTTP (`trace.rs:33-37`, `.with_http()`), and
`FileSystemThroughputWriterConf::write_behind` — a count of buffers, defaulting to 4 — is
deserialized with `deserialize_byte_size` (`.../fs/conf.rs:154-156`). Its latency-sensitive twin
one struct up is *not* (`:68-69`), so the two writers disagree about what the same field name
means.

### 22. Size accounting inconsistencies

- `UnsortedPartition::new` sets `size = row.deep_size_of() + 17`
  (`.../tables/partitions.rs:228`); `UnsortedPartition::update` sets
  `size = self.deep_size_of()` (`:313`). Different bases for the same field.
- `SortedPartition` tombstones subtract the row's bytes but the tombstone still occupies a
  `BTreeMap` slot, so delete-heavy partitions under-report.
- Sorted partition sizes are maintained by delta and never recomputed, so they drift.
- Recovery adds a partition to the counter in *archive bytes* and eviction takes it off in
  *deep size*. `FileSystem::load_scanned` (`.../storage/fs.rs:242`) does
  `*memory_usage.borrow_mut() += archive.len()`, which matches `MaybeLoaded::size()` while the
  entry is `Accessible`. Replay then converts it to `MaybeLoaded::Loaded`
  (`.../persistent/sorted.rs:336`, `.../persistent/unsorted.rs`) adding only the update's `diff`,
  so `size()` starts answering
  `partition.size()` — a `deep_size_of` — against an amount that was the archive extent's length.
  `evict` subtracts the new base. The residual per partition is `read.len() - partition.size()`,
  either sign. This is the most concrete candidate for the `drift` that
  [item 13](resolved/eviction-log-underflow.md) now reports, because it is the one place two
  different size *bases* meet on the same counter rather than two different arithmetic paths.
  Note [item 31](resolved/multi-log-recovery.md) shrank this considerably without meaning to —
  the old `scan` re-added `read.len()` once per update intent, so a partition with *N* updates
  was counted *N* times.

The fix for the first bullet is the one filed as
[O4](optimizations.md#o4-deep_size_of-is-a-recursive-walk-called-on-every-mutation), ranked **B2**
there. The mismatched bases exist *because* the size is re-derived at each call site instead of
being owned by one, so carrying a row's measured size alongside it settles this item and removes a
recursive walk from every mutation with the same edit. That is why O4 outranks the other write-path
entries despite the profile saying the write path is waiting on the device — it is bought for a
correctness fix, and the cost removal is change left over.

### 23. Client stream and pool rough edges

- `ShoalResultStream::skip(0)` panics: `skip -= 1` precedes the zero check
  (`shoal-core/src/client.rs:1001-1008`).
- `is_valid` / `has_broken` use `peer_addr()`, which does not probe the peer (still marked TODO).
  [F11](../features/error-channel.md) narrowed this rather than closing it: both now also refuse a
  connection whose *read half* has stopped, which is the case they were silently passing. A peer
  that is gone but whose socket has not been reset still looks healthy, and that needs a `Ping`.
  **[F16](../features/client-builder.md) narrowed it again from the other side** — a client now
  has other endpoints to fall back to when one stops answering — without closing it either, since
  detecting that it stopped is still what is missing.
- `Shoal::send` archives the bundle before `track_response` may regenerate its id
  (`shoal-core/src/client.rs:209-215`).
- Two large commented-out blocks remain (`shoal-core/src/client.rs:549-603`, `:1048-1114`).
- `suceeded` / `QuerySuceededOpts` are misspelled in the public API.

**Fix direction:** the health-check half is [D6](../direction/connection-pool.md#health-checks-that-work),
which needs [D2](../direction/framing.md#message-types)'s `Ping` — a discriminant the wire format
has and nothing is behind. The rest are local edits and need nothing.

### 40. `UnsortedExists` still names a single partition

`UnsortedGet` now carries `partition_keys: Vec<u64>` (`shared/queries/unsorted.rs:131`) and splits
across shards like its sorted counterpart ([26, 39](resolved/partition-order.md)), but
`UnsortedExists` (`:194-196`) was left with a scalar `partition_key`, and `split_by_shard` routes
an exists with a single `find_shard` (`:56`) where a get gets `group_by_shard` (`:50`).
`SortedExists` has taken a `Vec` all along, so the two table kinds now disagree about what an
exists can ask.

Nothing is wrong today: SHQL emits no exists queries, so the only way to reach one is the typed
API, where the single-partition shape is what the generated `*Exists` offers anyway. It is a
consistency gap that will bite whoever adds `EXISTS` to the query language, since the sorted
spelling will accept an `IN` list and the unsorted one will not.

**Fix direction:** the same change `UnsortedGet` took — a `Vec<u64>`, `for_partitions`, and
`group_by_shard` in `split_by_shard` — plus a `PendingGet`-shaped wait in the table so an exists
spanning partitions can park on more than one read.

### 35. A `RefCell` borrow is held across three awaits in the compactor

```rust
if let Some(entry) = self.map.to_archive.borrow().get(partition) {
    let handle = self.map.get_archive(&entry.archive).await?;
    let read = handle.read_at(entry.offset, entry.size).await?;
    let archived = <T as RkyvSupport>::access(&read)?;
    handle.close().await?;
```

`.../fs/compactor.rs:232-241`

`shoal-core` is edition 2021, where the temporary `Ref` produced by `.borrow()` lives to the end
of the `if let` statement. So the shared borrow on `to_archive` is held across all three awaits,
during which other tasks on the same executor run.

It does not panic today, because the only `borrow_mut` callers — `set_partition` and
`remove_partition` (`.../fs/map.rs:442-459`) — are the compactor itself, which is not running
while it is parked here. It is listed because that is a property of who happens to call what, not
of anything enforced, and because the fix is already sitting next to it:
`ArchiveMap::find_partition` (`.../fs/map.rs:514-520`) exists to copy the entry out, `ArchiveEntry`
is `Copy`, and the loader path already uses it.

Worth reading against the edition too: this becomes correct for free under edition 2024's
temporary scoping, which means an edition bump would silently change the failure mode rather than
the code. **The workspace is already mixed** — `shoal-bench` and `shoalctl` are edition 2024 while
`shoal`, `shoal-core` and `shoal-derive` are 2021 — so the bump is a per-crate decision that has
already been made three times without this being considered.

### 47. A torn tail on the active log is counted as data loss

`FileSystem::read_intent_log` (`.../storage/fs.rs:202-206`) counts a `truncated` reader
against `RecoveryStats::truncated_logs`, and it does so for the active log on the same terms as
for an inactive one:

```rust
// a reader that stopped on a bad tail dropped everything after it
if reader.truncated {
    stats.truncated_logs += 1;
}
```

`RecoveryStats::is_clean` treats any non-zero `truncated_logs` as loss
([Recovery](../storage/recovery.md#what-recovery-discards)), so `Shard::report_recovery` emits
`WARN Recovery discarded data` — after an ordinary crash, where nothing was lost.

A torn tail on the active log is what a crash *looks like*. Writes are acknowledged only after
they are durable — that is [items 1-3](resolved/durability.md), and `ack_survives_sigkill`
(`shoal/tests/persistent_sorted_table.rs`) is the end-to-end proof — so the half-written entry at
the end of the log belongs to a write no client was ever told about. Dropping it is the design
working.

This matters by the recovery page's own argument. `updates_after_delete` is kept out of
`is_clean` because "an update that lands on a row a delete already tombstoned is correctly
dropped, and counting it as loss would make the numbers that do mean loss useless"
([storage.rs](../storage/recovery.md#what-recovery-discards)). Counting benign torn tails is the
same mistake in the opposite direction: every unclean shutdown produces a `WARN` that claims
data was discarded, so the warning that means real corruption is buried in warnings that mean a
process was killed. [Item 44](resolved/compaction-tail-loss.md) draws this same distinction
correctly on the compaction side.

**Fix direction:** the reader already knows where it stopped. A tail whose remainder is padding
or zeros is the benign shape; damage with non-zero bytes after it is a corrupt record with data
behind it. `IntentLogReader` can scan the remainder once on the way out and set two different
flags. Failing that, the cheaper split is positional — count damage in the *active* log
separately from damage in an inactive one, since an inactive log has been fully written and
rotated, so damage in it is never benign. Either way `is_clean` should ignore the benign counter,
the way it already ignores `updates_after_delete`.

### 235. The client acceptor drops the TLS session its comment says it keeps for the connection's life

`shoal-core/src/server/shard.rs`, `client_acceptor`; `shoal-core/src/server/peer/listener.rs`,
`peer_acceptor`

**Low: nothing reads the session today.** After the TLS handshake the keys are in the kernel, and
rustls' `Established` keeps the `KernelConnection` that would handle a key update or a
`NewSessionTicket` the peer sends. The client acceptor binds it as `_tls` with the comment "the
established session is bound rather than dropped so that rustls' record of it outlives the socket,
which is where a key update would be handled". But the binding is inside the `async` block run
under the handshake's deadline, so the session is dropped when the handshake ends, not when the
connection does. The peer listener keeps only `established.peer` and drops the rest at once.
Shoal sends no key update ([F14](../features/encryption-in-transit.md#limitations)), and a
connection whose peer sent one would fail its next read, with or without the record.

**Established by reading the source**, while building [F84](../features/replication-lane-handoff.md),
which hands a replication lane between executors and would have had to carry the session with it
had either acceptor kept one. X11's spike carried it, since its server held it for the
connection's life.

**Fix direction:** decide whether a key update is ever to be handled. If so, hold the session for
the connection's life in both acceptors, and carry it in `HandedLane` beside the descriptor. If
not, drop the binding and correct the comment, so nothing claims a record that is not kept.

### 248. `shoaladm bench` left an empty device directory it had made

`shoaladm/src/bench/hosts.rs`, `make_devices_script` and `remove_made_dir_script`; the run's
teardown in `orchestrate.rs`

**Low: an empty directory where a device was.** After [F89](../features/scrub-and-repair.md#on-the-lab)'s
rate leg, two runs of `get100` at 256 MiB with a deep scrub on a copy of the lab's three nodes at
`bd239b0`, titan held `/xfs/shoal-tmdb-pool-bench`, an empty directory owned by the node's user and
last changed sixteen seconds before the leg ended. The bench had made it (`sudo -n mkdir`) and
records a directory it made, to `rmdir` once empty on every way out; europa's and hyperion's, and
titan's `/xfs2` one, were gone. An empty directory is claimed as a new device, so a later run is not
refused by it, but it is a host change the bench did not undo, and a run that finds it there no
longer counts it as made and leaves it for good.

**Established by observing it once**, on the host, after the run; it was removed by hand. Not
reproduced, and the cause is not established. One candidate: the made directory's `rmdir` ran while
the node still held files in it, before the cluster's teardown emptied it, and its failure is
silenced (`2>/dev/null || true`).

**Fix direction:** undo a made device directory only after the run's cluster is torn down, and say
so when the `rmdir` fails rather than silencing it.

---

## Unsafe `Send` invariant

Not a bug, but the most dangerous thing in the codebase to change without knowing. **It was a
bug once:** [Resolved #133](resolved/read-plan-rc-across-shards.md) was an `Rc` inside
`QueryMetadata`, which crosses shards on every split get and which this section did not name.
Anything a query carries between shards must be `Send` on its own, and
`what_a_query_carries_between_shards_is_send` checks `ReadPlan` and `QueryMetadata`, and since
[F84](../features/replication-lane-handoff.md) `HandedLane`, the replication lane one executor
hands another.

```rust
/// # Safety
///
/// The Partition variant should not be sent across threads ever.
unsafe impl<D: ShoalDatabase> Send for ServerMsg<D> where ... {}
```

`shoal-core/src/server/messages.rs:248-257`, and similarly for `Comms`
(`shoal-core/src/server/comms.rs:16-23`).

`ServerMsg::Partition` carries a glommio `ReadResult`, which is not `Send`. The whole enum
asserts `Send` anyway so it can travel kanal channels. The invariant — a `Partition` message
may only ever be sent on its own shard's channel — is upheld solely by `FsLoader` being
constructed with a clone of its own shard's sender and no other
(`.../fs/loader.rs:256-271`).

Give a loader, compactor, or any task a sender belonging to a different shard, and `Partition`
messages become cross-thread: undefined behaviour, no compiler error, and probably no test
failure. Any change touching loader construction should be read against this.

**There is now a second place that has to hold, and it is not the constructor.** `FsLoader` keeps
a `senders: Vec<AsyncSender<ServerMsg<D>>>` reuse pool: `spawn_task` pops a sender for the read
task to report on and falls back to cloning `self.shard_local_tx` (`.../fs/loader.rs:292-295`),
and a finished task hands its sender back into the pool (`:370-372`, `:386`). So the invariant is
no longer "the loader holds one sender it cloned at construction" but "**every** sender that ever
enters that pool is a clone of this shard's". It holds today because the only two things that put
one there are the fallback clone and a task that was handed one from the same pool. A future
change that seeds the pool from anywhere else — a shared pool across loaders, most obviously —
breaks the invariant without touching the constructor this section used to point at.

The related `messages.rs:223` panic is the same invariant seen from the other side: cloning a
`Gathered` message is refused because a broadcast would be the way one reached a shard it was not
addressed to.

---

## Suggested triage order

1. **Item 38** — not a production defect, but the test suite is what every other fix on this page
   is judged by, and right now **five** of its binaries can silently serve each other's traffic.
   Worth doing before the fixes below rather than after them. It said "two" until the
   [August 2026 review](review-2026-08.md) re-measured, which is the argument for doing it rather
   than tracking it: every new test binary that starts a server joins the collision by default.
2. ~~**Items 124 and 122**~~ — ~~item 16, the hot-path panics~~ [resolved](resolved/hot-path-panics.md),
   and these are what fixing it found. Both are resolved too:
   [124](resolved/unsorted-update-generation.md) and [122](resolved/intent-log-failure.md). 124 was a stale read after an eviction nobody would think
   to look for; 122 was the storage failure item 16 was always said to be about, which ended the
   shard rather than panicking it. This entry used to read "items 11 and 16"; item 11, the
   empty-ring window a client could hit during startup, is [resolved](resolved/tablet-ring.md) and
   was made unbuildable rather than checked.
3. **Item 22** — the size accounting the whole memory limit rests on, now with *four* different
   bases for the same field. It moved up this list because the two things that used to sit in
   front of it are done: [item 6](resolved/memory-accounting.md) fixed the path that destroyed the
   counter outright, and [item 13](resolved/eviction-log-underflow.md) turned the eviction log into
   something that reports drift instead of breaking on it. That `drift` field is the instrument for
   this one, and it now has a first hypothesis to test rather than a whole page to reason about:
   recovery adds a partition in archive bytes and eviction takes it off in deep size, which
   predicts drift proportional to how many partitions a shard's recovery loaded and none on a
   shard that started clean.
4. **Item 47** — cheap, and it is making the recovery counters harder to trust the longer it sits.
   Every unclean shutdown currently reports discarded data, so the warning that means real
   corruption is buried under warnings that mean a process was killed.
5. ~~**Items 27 and 42**~~ ~~**Item 42** — data that SHQL cannot reach at all: ~~a partition key
   containing a quote, and~~ a composite sort key.~~ Both are resolved. Item 27, the quote, is
   [resolved](resolved/shql-quote-escape.md): a literal doubles it, as SQL does. Item 42 was
   already the sharper of the two now that [item 8](resolved/sort-keys.md) is fixed, since a
   sort key is a thing you can query with, and is [resolved](resolved/sort-keys-of-any-type.md)
   with item 207, which kept a composite sort key from compiling at all: SHQL names one by a
   point on every field.
6. ~~**Items 32 and 33**~~ — two leaks with one shape: state keyed by something that goes away and is
   never told. Both are resolved: [33](resolved/gather-expiry.md) at M5, and
   [32](resolved/client-gone-broadcast.md) by sending the `ClientGone` broadcast the peer lanes
   already sent ([Resolved #94](resolved/disconnected-client-cleanup.md)) for ordinary clients
   too. The cost it was waiting on is one message per shard per disconnect, the same as
   `NewClient` per connect; the capture of a connection-churn workload is still owed.
7. ~~**Items 43 and 46** — the two remaining holes in the storage marker. Worth doing together,
   since both are changes to what `StorageMeta::claim` looks at before it writes.~~ Both are
   resolved: [43](resolved/marker-every-root.md), and
   [46](resolved/unmarked-directory-refused.md) by a claim that judges every root before it
   writes to any.

### 52. A resident hit in `exists` answers a query a blocked clone will answer again

`PersistentSortedTable::exists` (`.../persistent/sorted.rs:684-760`) walks the partition keys an
exists named. A key whose partition has to be read from disk pushes a clone of the whole query
into `self.blocked` — through `block_on_load`, which is where the clone is parked — and moves on
(`:711-725`):

```rust
if check_disk {
    // build a query for just this blocked partition
    let blocked_exists = SortedQuery::Exists(exists_query.to_blocked(*partition_key));
    // park this exists if this partition has to be read from disk first
    if self.block_on_load(*partition_key, &meta, blocked_exists).await {
        // remember that we are still waiting on this partition
        blocked.push(*partition_key);
        continue;
    }
}
```

A *later* key in the same loop that is resident and does hold a matching row returns straight
away (`:733-741`):

```rust
if partition.exists(exists_query, &mut seek) {
    return Some((meta.client, meta.id, meta.stamps, response));
}
```

That early return never reaches the `self.pending_exists.insert` at the bottom of the loop
(`:749`), and it does not remove the clone from `self.blocked`. When the partition finishes
loading the clone is replayed and answers the same `(id, index)` a second time. The client is owed
exactly one response per query, and an unordered stream will surface both.

The refactor that introduced `block_on_load` moved the parking out of this function and did not
change the shape of the defect: the clone is parked by the callee and the early return is still
the caller's.

Only reachable when one exists names partitions on the same shard where at least one is
evicted and a *later* one is resident and matching — the order matters, since a resident hit
before the blocked key would have returned before the clone was ever parked.
`PersistentUnsortedTable::exists` has no such path: it names one partition and has one exit.

**Established by reading the source**, while building [F6](../features/stage-breakdown.md).
The stage report counts these as `join.duplicates` rather than folding them into a bucket, so
a run that hits this says so — but nothing yet reproduces it.


### 53. `hotpath`'s `percent_total` is meaningless for a concurrent scope

`docs/perf/runs/*.hotpath.json`, every capture

`hotpath` reports a `percent_total` per scope, and it is not a percentage of anything a reader
would take it for. It is not normalised across scopes that ran at the same time on different
shards, so twelve shards each spending most of a run inside a scope sum to far more than the run
did. The committed `B1-performance.hotpath.json` reports:

```
shoal_core::server::tables::storage::fs::stream::write_helper   percent_total: 1253041
shoal_core::server::shard::handle_query                         percent_total: 6245
```

Those are 12,530% and 62%, of a run that was 100% of itself.

The field is parsed and kept (`shoal-bench/src/model/hotpath.rs:35`) and never plotted or
tabulated, which is the right treatment. The trap is that it looks exactly like the
number anybody would reach for first. `total` — nanoseconds summed across every shard that entered
the scope — is the field to rank by, and it needs saying that it is a sum across shards rather
than a share of the wall clock, which is why the chart's axis on
[Benchmark Results](../performance/overview.md) says so.

**Established by reading the committed artifacts**, while building
[F7](../features/bench-runner.md). `shoal-bench` never plots or tabulates the field, and
`render::chart::hotpath_scopes::tests::the_unnormalised_percentage_is_never_drawn`
(`shoal-bench/src/render/chart/hotpath_scopes.rs:149-186`) pins that by feeding a scope a
`percent_total` of 12,530 and asserting the number never reaches the chart.
Fixing it properly is upstream in `hotpath`, or means dividing by the shard count that actually
touched each scope — which the profile does not record.

### 54. A schema still declares `rkyv` and `deepsize2` itself

`shoal-proto/src/shared/traits/sorted.rs:10`, `unsorted.rs:10` and `traits.rs`, the `DeepSizeOf`
supertrait bound; and every schema's own `#[derive(Archive, Serialize, Deserialize)]`

**Mostly fixed — see [Resolved #54](resolved/macro-emits-three-crates.md) for the part that is
done and why.** The macros no longer name any crate by path: they emit `::shoal::` and the facade
re-exports what they reach for, and [F15](../features/client-server-split.md) took glommio out of
a client's dependency graph rather than re-exporting it. `glommio`, `uuid` and `kanal` are gone
from the manifests that carried them under a comment saying they should not have been there.

What remains is not a macro path and could not be fixed by re-pointing one. A schema writes

```rust
use deepsize2::DeepSizeOf;
use rkyv::{Archive, Deserialize, Serialize};

#[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, DeepSizeOf)]
```

by hand, and both derives expand to absolute paths into their own crates, so both have to be
declared. `deepsize2` is there because `ShoalTableSupport` is bound on `DeepSizeOf` — the server
sizes a row to charge it against the memory budget — and that bound is visible to a client that
will never evict anything.

The original filing said the generated code "names `glommio`, `uuid` and `deepsize2` by path".
That was wrong about `deepsize2`, which no macro has ever emitted; the third name should have been
`kanal`. Corrected on the resolved page rather than here.

**Established by reproducing it**, while building [F8](../features/purpose-built-workloads.md).

**Fix direction:** two options, both filed in [TODOs](todos.md). Emit the `DeepSizeOf` impl from
`#[derive(ShoalSortedTable)]` by summing the row's fields, which removes the derive from the
schema author's hands but hand-rolls an accounting impl the eviction budget depends on being
right; or take the bound off the client-visible traits and put it where the server needs it.
`rkyv` is harder and may not be worth closing: a schema's types are rkyv types, and saying so is
arguably honest rather than leaky. `shoal::rkyv` and `shoal::deepsize2` exist as escape hatches
meanwhile.

### 55. A get that found nothing is reported as a query that failed

`shoal-core/src/client.rs:313`, `Shoal::send_one`

`send_one` calls `suceeded` (`:816`) on the response and turns a get that matched no rows into
`Err(QueryDidNotSucceed)`. "The row is not there" and "the query did not work" are different
answers, and a caller that wants the first has no way to ask for it through `send_one` — it has to
drop to `send` and drain the stream itself, or use `exists`, which only answers a yes-or-no.

This is a usability defect rather than a correctness one, and it bites in a specific way: any code
that probes with a get treats an empty table as a broken server. The F8 readiness probe did exactly
that and timed out for thirty seconds against a server that was answering every query correctly,
until it was changed to use `exists`.

**Established by reproducing it**, while building F8. `QuerySuceededOpts` already exists as the
knob that decides what counts as success, so the fix is plausibly to let `send_one` take one rather
than always using the default.

**Unblocked, not closed, by [F11](../features/error-channel.md).** "Found nothing" and "failed" are
now different answers on the wire, and `suceeded` reports the second as `Errors::Server` whatever
the options say. What is left is the first half: letting `send_one` say that an empty get is
acceptable. It no longer has to, to tell the two apart — a caller can ask `response.error()`
directly — but it is still the ergonomic gap this item was filed for.

shoalctl's query box shows it: a `SELECT` that finds no row, neither watched nor in a script, puts `QueryDidNotSucceed` in the `Error` box (seen by
hand, 2026-12-24).

### 59. A shard that cannot free anything keeps trying, on every message, in silence

```rust
// check if we need to evict any data
if *self.memory_usage.borrow() > self.conf.resources.memory {
    // try to evict our least recently used data
    self.evict_data().await?;
}
```

`shard.rs:984-988`, and `Shard::evict_data` at `:847-882`

The trigger is a level, not an edge: it is re-tested at the bottom of **every** iteration of the
shard loop. `evict_data` answers it by draining the LRU until it has found 40% of current usage
worth of victims, or until the LRU runs out:

```rust
// we have no more rows we could evict even if we wanted too
None => break,
```

`shard.rs:872-873`

When the LRU is empty that arm is taken immediately, the function allocates a
`HashMap::with_capacity(10)` (`:852`), evicts nothing, and returns `Ok(())`. The condition above
it is still true, so it runs again on the next message, and on every message after that, for as
long as the process is over its limit. Nothing is logged: the `None` arm is the only exit and it
says nothing, and the eviction event ([Resolved #13](resolved/eviction-log-underflow.md)) is
emitted per *pass that dropped something*.

So a shard that is over its memory limit and has nothing it is allowed to drop looks, from
outside, exactly like a shard that is under it.

**This is reachable rather than theoretical, and [F9](../features/ephemeral-tables.md) is what
makes it so.** An ephemeral partition never enters the LRU, because `NoStorage` never sends a
`MarkEvictable` — which is the invariant ephemeral data being safe rests on, and is correct. But
ephemeral rows *are* counted in `memory_usage`. A database whose ephemeral tables alone exceed
`resources.memory` therefore sits permanently in this state. The ephemeral page says memory is not
bounded and that bounding it is the caller's problem
([Limitations](../features/ephemeral-tables.md#limitations)); what it does not say is that
exceeding it is silent and costs a pass per message.

The cost of the pass itself is small — a `RefCell` borrow, a comparison, one allocation and an
empty pop. It is filed here rather than in [Optimizations](optimizations.md) because the defect is
the silence, not the work.

**Established by reading the source**, during the [August 2026 review](review-2026-08.md).
Nothing reproduces it, and the cheapest reproduction is an ephemeral table and a small
`resources.memory` — which `ephemeral_sorted_table.rs`'s "memory pressure evicts none of it" test
already sets up, and asserts the data survives rather than what the shard did to keep it.

**Fix direction:** distinguish "nothing needed freeing" from "nothing could be freed". The `None`
arm knows which it is — `need` is still non-zero — so it can emit one `WARN` naming the shortfall.
Rate-limiting it is the whole difficulty: at one per message it is worse than silence. The honest
shape is probably a latch, warning on entry to the state and again on leaving it. Note this should
*not* be fixed by making the trigger an edge — a level trigger is what lets a shard recover when a
partition becomes evictable later.

### 60. A result stream that is not drained to the end leaks its slot in the client

**The client half is [resolved](resolved/stream-connection-accounting.md)**: both stream types
remove their slot on `Drop`, and a frame for a slot whose reader is gone is dropped and the slot
removed rather than ending the connection's read loop (item 130). ~~What is left open is the server
half below - nothing tells the server to stop producing answers for a stream the client dropped -
and the channel pair a dropped stream does not return to the reuse queue.~~ **The server half was
delivered by [F75](../features/client-cancel.md)**: a stream dropped with answers owed cancels them,
and the server stops writing them and runs none of its reads it has not started. What is left open is the
channel pair a dropped stream does not return to the reuse queue, a missed reuse and not a leak.
The rest of this entry is the state before those fixes.

`ShoalResultStream::next` releases the client-side state for a query only when the response it
just returned was the last one:

```rust
if end {
    // remove this stream id from our channel map
    self.channel_map.pin().remove(&self.id);
    // take the ends of our channel
    if let (Some(tx), Some(rx)) = (self.response_tx.take(), self.response_rx.take()) {
        self.channel_queue_tx.send((tx, rx)).await?;
    }
}
```

`shoal-core/src/client.rs:1032-1039`, and the same block in `ShoalUnorderedResultStream::next`
at `:1231-1238`

Neither stream type implements `Drop`. `Shoal` does (`:467`) and it does not walk `channel_map`.
So there are three ways to end a stream without reaching that block:

| How | What is left behind |
| --- | --- |
| Drop the stream before its last response | One `channel_map` entry, and a channel pair that never returns to `channel_queue` |
| ~~`next()` returns `Err` — a failed `access`, a closed proxy~~ | ~~The same~~ — fixed by [F11](../features/error-channel.md): both `next()`s now run the release block on the `Err` path as well as the `end` path |
| `skip()` past the end, or any early `return` in the caller | The same |

The `channel_map` entry is what the proxy looks a response up in (`:536`), so the leak is not only
memory: every response the server later sends for that query id is delivered into a channel with
no reader, which is unbounded. And `channel_queue` is a reuse pool, so a leaked pair is a channel
the next query has to allocate instead of reusing (`:188-191`).

**This is the client-side twin of [item 32](resolved/client-gone-broadcast.md)**, since resolved,
— state keyed by something that goes away, with nothing told about it — and it has the same
consequence, which is that an ordinary well-behaved caller leaks. It is bounded differently,
though: the server's leak is per connection and this one is per query.

`send_one` and `exists` are safe today, and it is worth saying why, because it is not obvious. Each
sends a single-query bundle, so the one response it reads back *is* the end of the stream and the
block above runs. Change either of them to read one response out of a multi-query bundle and they
stop being safe.

**Established by reading the source**, during the [August 2026 review](review-2026-08.md). It has
never been observed, and it could not have been: the streaming APIs have
[no test at all](test-coverage.md#the-streaming-client-apis), and every integration test goes
through `send_one`, `exists`, or a fully drained `send`.

**Fix direction:** a `Drop` impl on both stream types doing what the `end` arm does. The obstacle
is that returning the channel pair to `channel_queue` is an `async` send, which `Drop` cannot
await — so either the queue gains a synchronous `try_send` for this path, or `Drop` removes the
map entry only and lets the pair be dropped. Removing the map entry is the half that matters;
losing a pooled channel is a missed reuse, not a leak.

**`Drop` alone fixes the client and leaves the server wrong**, which is worth knowing before taking
the easy half ([D6](../direction/connection-pool.md#drop-on-both-stream-types)). Once the entry is
gone, the responses the server is still producing arrive at a proxy that cannot find a channel for
them, ~~which today returns `Errors::ProtocolError` and kills the read task for that connection~~ —
[F11](../features/error-channel.md) made that a `WARN` and a `continue`, precisely because killing a
connection over one caller's leak takes every other query on it down too. So the easy half is no
longer actively harmful, and it is still half. The pair that is actually correct is `Drop` plus a `Cancel` message telling
the server to stop, and `Cancel` is a message type the wire format ~~**has a discriminant for and no
wiring behind** since [F10](../features/framing-and-protocol-evolution.md) — so this is no longer
blocked on a flag day, only on the send and the handler~~ wires since
[F75](../features/client-cancel.md), which is that pair
([D2](../direction/framing.md#message-types)).

### 62. A server that has exited leaves its client connections open

`ShoalPool::exit` (`shoal-core/src/server.rs:104-117`) sets `should_shutdown` and joins the shard
threads. The listener goes with them — a connection attempt to the port is refused afterwards — but
the sockets of connections that were already **established** are not closed. A client holding one
sees no `FIN`, so its read loop stays parked in `read_exact` forever and any query written to that
connection waits for a response no thread is left to produce.

The per-connection tasks `client_acceptor` spawns hold the `TcpStream`s, and nothing drains or
cancels them before the executor goes away. When the server runs in the same process as the client —
which every integration test does — there is no process exit to have the kernel clean up after it
either.

**Established by reproducing it**, while building [F11](../features/error-channel.md). A test that
started a server, called `pool.exit()`, and then sent one query never got an answer; instrumenting
`TcpProxy::start` showed the read loop had not returned for any of the pool's ten connections, so
the client-side sweep F11 added had nothing to fire on. Connecting to the port after `exit()`
returns `ECONNREFUSED`, which is what separates "the listener closed" from "the connections closed".

This is the server-side twin of the gap F11 closed on the client. F11 made a connection that
*ends* tell the queries it owed; this is a connection that never ends.

**Fix direction:** two halves, and the first is small. `client_acceptor`'s per-connection tasks
should be held rather than detached, and cancelled on shutdown, so the sockets are dropped before
the executor is — which turns this into an ordinary EOF that the client already handles.
The second half is that a client cannot rely on the peer being well behaved about it, so it wants a
deadline: a `Ping`/`Pong` health check ([item 23](#23-client-stream-and-pool-rough-edges),
`MessageType::Ping` is reserved and unwired) or a per-query timeout
([TODOs](todos.md)). Neither is the error channel — F11 gave a failure somewhere to go and cannot
invent a failure nobody detected.

### 63. Nothing limits how often a peer may guess a password

`server_auth` (`shoal-core/src/server/shard.rs`) runs an exchange for anything that reaches the
port and completes a handshake, and there is no counter anywhere — not per source address, not per
username, not per shard. A peer can open a connection, guess, be refused, and open another one, as
fast as it can complete three round trips.

The asymmetry is what makes it worth filing rather than shrugging at. Each guess costs the
**server** one PBKDF2-HMAC-SHA-256 at the credential's iteration count — on the order of a
millisecond of CPU on a shard that is single-threaded and is also serving queries — while costing
the client a `format!`, because a client that intends to fail does not have to derive anything. A
peer that sends a syntactically valid proof of the wrong 32 bytes gets the server to do all of the
work and does none of it.

That makes this two defects wearing one number. It is a **credential** exposure, and it is more
immediately a **denial of service** one: a few hundred connections a second is a shard spending
its time on PBKDF2 rather than on the table it owns, without ever authenticating.

**Established by reading the source**, while building
[F12](../features/authentication.md). Not reproduced, and the reproduction is the interesting part:
what a working `connect` workload ([O30](optimizations.md)) would have to show is how many refused
exchanges per second it takes for a resident get's p99 to move.

**Fix direction:** the cheap half is a per-connection cap of one exchange — a peer that fails is
already closed, so what this really bounds is reconnection, which belongs with a per-source-address
rate limit and does not exist. The half that removes the asymmetry is to do the derivation
**after** cheap validation and to bound concurrent in-flight exchanges per shard, so that a flood
queues rather than compounds. Note the decoy path ([F12](../features/authentication.md)) constrains
the shape of any fix: whatever is added must cost the same for a user that exists and one that does
not, or it becomes the enumeration oracle the decoy exists to prevent.

### 64. Fifteen pages cite the client at a path it left when the crates were split

**Filed as four `direction/` pages and it is fifteen pages across four chapters** — see the widened
scope at the end of this item.

Every page in the direction chapter that argues from the zero-copy response path quotes the same
three lines and cites them as `shoal-core/src/client.rs:524-527`, `TcpProxy::start`. The read is now
at `client.rs:1063-1066` and lives in `TcpProxy::read_frame`, because
[F10](../features/framing-and-protocol-evolution.md) split frame decoding out of the relay loop. The
quoted code is also one refactor stale — it reads `len` where the tree reads `frame.rest_len`.

| Page | What it cites |
| --- | --- |
| `direction/transport.md` | `client.rs:524-527` — inside D1's argument that QUIC's crypto ends the zero-copy read |
| `direction/overview.md` | `client.rs:524-527` — inside "the constraint every page inherits", which every other page refers back to |
| `direction/authentication.md` | `conf.rs:132-138` for `Networking`, which is now `conf.rs:138-157` and has a third field |
| `api/client.md` | the same read, in the `ShoalResponse` section |

`direction/encryption.md` carried the same citation and is corrected, which is how this was found.
The other four are left as they are rather than fixed in passing, because a sweep that fixes one
stale citation and not the fifteen others on the same pages is the drift this item is about.

**Established by reading the source**, while correcting [D4](../direction/encryption.md).

**Fix direction:** the same treatment this page already gives itself — a
re-resolution pass over every `file:line` in `docs/src/direction/` and `docs/src/api/`, with the
symbol name kept beside each one so the next drift is greppable. ~~The August 2026 review did this
for the appendix and did not cover the direction chapter, which had just been written and was
correct at the time.~~

**Both halves of that sentence are now wrong, and the item is larger than it was filed as.**

*The appendix is no longer clean.* [F15](../features/client-server-split.md) moved the client into
its own crate after the review, so the citations did not drift by lines — the file they name stopped
existing. `shoal-core/src/client.rs` is cited **26 times across 15 pages**, and two of them are on
[Optimizations](optimizations.md), the page whose whole function is to say where a cost lives.
Those two, and six more that drifted the ordinary way, are corrected; the remaining pages are not.

*And the line this item quotes is itself stale twice over.* It says the read "is now at
`client.rs:1063-1066`". That was true of `shoal-core/src/client.rs` when this was written and there
is no such file; the read is at `shoal-client/src/client.rs:1489-1492`, and it has since acquired a
third defect worth naming —
~~[O37](optimizations.md#o37-the-client-zeroes-a-response-buffer-and-immediately-overwrites-it), the
`resize(len, 0)` that memsets a buffer the next line overwrites~~ — since
[done](../features/read-buffers-are-filled-not-zeroed.md), so that quoted read is now stale a third
time and in a third way: the lines it names hold a different call. **An item about stale citations
went stale**, twice, which is the strongest possible argument for the fix direction it proposes.

The scope is therefore `docs/src/direction/`, `docs/src/api/`, `docs/src/architecture/` and the
remainder of the appendix — and the pass is worth doing as one sweep with the symbol names added,
rather than as fifteen incidental corrections, for the reason this item already gives.

### 66. The release profile nothing has been reading

`shoalctl/Cargo.toml:28-30`, and the absence of a `[profile.release]` in `Cargo.toml`

`shoalctl` sets `codegen-units = 1` and `lto = true`. Cargo reads `[profile.*]` only from the
workspace root, so both lines have been ignored for as long as they have existed — cargo says so
on every build:

```
warning: profiles for the non root package will be ignored, specify profiles at the workspace root:
package:   /home/mcarson/projects/shoal/shoalctl/Cargo.toml
workspace: /home/mcarson/projects/shoal/Cargo.toml
```

There is no `[profile.release]` at the root either, so **every release build in this workspace —
the server, `shoal-workload`, and every benchmark capture ever taken — uses the default profile:
`lto = false`, `codegen-units = 16`.** This is the same class of trap the root manifest already
records about a `[build]` table being silently ignored there (`Cargo.toml:23-25`).

It is not only a missed optimization. Without LTO, rustc will not inline across a crate boundary
unless a function is generic, `const`, or carries `#[inline]` — which is why splitting the crate
in [F15](../features/client-server-split.md) had to add thirty `#[inline]` attributes, and why
doing so turned out to *improve* the header codec by up to 80%: those calls had always been
cross-crate from the benches and the client, and had never been inlinable.

**Established by reproducing it** — cargo emits the warning above on every command run in this
workspace.

**Fix direction:** decide what the release profile should be and put it at the root. Note that
adding one changes the codegen of every binary and therefore invalidates every stored capture, so
it needs its own before-and-after and a note on
[Performance Baseline](../performance/baseline.md). Whether `lto = "thin"` would let
the thirty `#[inline]` attributes be dropped again is the interesting half of the question.

**What it costs an A/B, measured** (2026-12-03,
[O176](optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet)'s in process). Two
builds a change apart under the default 16 codegen units inline differently in code the change never touches. O176's
side B spent 1.020 times side A's shard cpu on a way where it does less work, the miss in the loop's capture and
encode steps. Built with one codegen unit a side, it went away (1.000 times). ~~Whether A/B builds fix one codegen unit
until the profile is decided is in [the todos](todos.md#an-in-process-ab-built-with-one-codegen-unit).~~ Since
2026-12-14, as decided with the user, every A/B, in process and on the lab, builds both sides as one codegen unit
until the profile is decided
([Before and after in process](../performance/benchmarking.md#one-codegen-unit-a-side)). O203, O204 and O205 found
the same at both builds, and O203 that one unit moves such a miss rather than ending it.

### 69. ~~`shoalctl` and~~ the tests still install no tracing subscriber

**Mostly resolved.** [F34](../features/benchmark-tracing.md) put a subscriber on `shoal-workload`,
so a benchmark capture honors the `tracing:` section of its config and the engine's spans can be
seen — [the resolved page](resolved/benchmark-tracing.md) has the whole of it. What is written
there and not here is closed. ~~Three~~ Two things are not, since shoalctl keeps a log (2026-12-22).

~~`shoalctl/src/main.rs`, and~~ every test in the workspace

~~**`shoalctl` installs nothing**, so an operator using it to talk to a server gets no structured
output from the client half — including the `event!(Level::ERROR, ...)` calls that report a dead
connection or a refused frame. The fix is the one `shoal-workload` took: call `trace::setup_with`
in `main` and hold the guard. It has not been done because nothing has needed it yet, which is a
reason to file it rather than a reason it is fine.~~ It logs to a file, and to a tab of the UI
([the second half](resolved/benchmark-tracing.md#the-second-half-shoalctl-logged-nothing)). `setup_with` was not the way: it is the
engine's, which shoalctl does not link, and it writes to the terminal the UI draws on.

**No test can observe any event the server emits**, and this one cannot be fixed the same way.
`setup` installs a **global** subscriber, so the first test to call it decides what every other
test in that binary sees — which is why `shoal/tests/disk_lookups.rs` installs its own local one
rather than reaching for `setup`. The recovery summary has no automated coverage for exactly this
reason ([Test Coverage](test-coverage.md)). Closing it needs a **non-global** path out of
`trace.rs` — something returning a `Subscriber` for a caller to scope with
`tracing::subscriber::with_default` — and F34 did not build one.

**Whether a library should install a global subscriber at all is still unmade.** F34 sidestepped it
by putting the install on the binary, which is right for the benchmark and says nothing about a
program embedding `ShoalPool::start` and expecting the config it handed over to be honored. That
program today gets silence unless it calls `setup` itself, and nothing tells it so.

**Fix direction:** ~~the `shoalctl` half is three lines and is unblocked.~~ The test half wants
`trace::subscriber(conf, &TraceOptions) -> impl Subscriber` alongside `setup_with`, with `setup_with`
built on it — then a test scopes one for its own duration and the global install stays the binary's
decision.

### 70. An axis writes more digits than its ticks have room for, and twice labels two at the same number

`shoal-bench/src/render/chart/sweep.rs`, the `y_label_formatter` passed to `themed_mesh!`

`chart-grid-latency` draws `900.00 µs`, `1.00 ms` and `1.00 ms` as three consecutive y ticks, and
`chart-row-size-latency` does the same at several places on its axis. Two gridlines carrying the
same label is a reader counting decades wrong: the chart says the two lines are at the same value
and they are not.

The cause is rounding, not placement. plotters chooses key points on a logarithmic axis at ratios
that are not round numbers, and `fmt::duration_ns` writes two decimal places in each band, so
1,000,000 ns and 1,004,000 ns both come out `1.00 ms`. Nothing detects the collision because the
formatter sees one value at a time and has no memory of the previous tick.

[F19](../features/chart-legends.md) fixed this for the **x** axis of every sweep, by ticking at the
values the workloads were measured at instead of at a spacing plotters chose — there are never many
of those and they are exact. The y axis has no such list: it is a continuum of measured costs, and
picking ticks for it means choosing them rather than reusing them.

**The same formatter crowds an axis it does not duplicate.** `chart-hotpath-scopes` ticks at
`0.00 ns`, `50.000 s`, `100.000 s` … `450.000 s`, spaced 38 user units apart. `150.000 s` is nine
characters at a 9.68 unit font, so two adjacent labels want about 44 units between their centres
and have 38. Nothing here is wrong, only unreadable, and the cause is the same one: a formatter
that writes a fixed number of digits per band, chosen without reference to how much room the axis
gave it. Three decimals in the seconds band exist so that a 1.802 s measurement in a *table* keeps
its precision; on an axis whose ticks are round multiples of fifty they are three characters of
nothing. This half is older than item 70's other half and predates
[F19](../features/chart-legends.md) — `hotpath_scopes.rs` is untouched by it.

**Established by reading the generated pages.** `sed -n '/chart-grid-latency/,/<\/svg>/p'
docs/src/performance/grid.md | grep -E '^[0-9.]+ (ns|µs|ms|s)$' | uniq -d` prints `1.00 ms`. The
crowding is read off the tick anchors in `docs/src/performance/attribution.md`, which are `x="..."`
attributes 38 apart on the `y="348"` row.

**Fix direction:** give the value axis a key-point list of its own — round numbers of the unit the
range lands in, one per half decade — rather than deduplicating labels after the fact. Dropping the
duplicate leaves an unlabelled bold gridline, which is a smaller lie than the current one but is
still a chart that has a gridline it will not name. `sweep::Scale` already takes a tick list, so
the mechanism exists; what it needs is a generator for it.

Everything that has been fixed, and why it was fixed the way it was, is in
[Resolved Issues](resolved-issues.md). The SHQL parser has gained test coverage at both stages
([SHQL](../api/shql.md#testing)) — items 26–29 were found while writing it.

### 71. `throughput_sensitive` is configured, documented and mostly unused

`shoal-core/src/server/tables/storage/fs/map.rs:415` and `:433`, `ArchiveMap::get_active_writer`

`FileSystemThroughputWriterConf` carries a `buffer_size` and a `write_behind`, both defaulted, both
documented in [Configuration](../getting-started/configuration.md) as the settings for "the lower
latency but high throughput sensitive io". Exactly one writer reads them:

```rust
// map.rs:403 - ArchiveMap::new_writer, the map's own intent log
let writer = DmaStreamWriterBuilder::new(file)
    .with_buffer_size(self.conf.throughput_sensitive.buffer_size)
    .with_write_behind(self.conf.throughput_sensitive.write_behind)
    .build();
```

The writers for the archives themselves do not:

```rust
// map.rs:415 - the cached-handle branch
return Ok(DmaStreamWriterBuilder::new(file.dup()?).build());
// map.rs:433 - the freshly-opened branch
Ok(DmaStreamWriterBuilder::new(file).build())
```

Both build with glommio's defaults. `map.rs:224`, the temporary file a map snapshot is staged
through, does the same. So the section named for throughput governs the intent log of the archive
*map* — a small, latency-shaped write — and not the bulk data path it appears to name. A deployment
that raises `throughput_sensitive.buffer_size` to tune bulk ingest changes nothing about how the
archives are written.

There is a second, smaller wart in the same struct. `FileSystemThroughputWriterConf::write_behind`
is a **count** and carries `deserialize_with = "utils::deserialize_byte_size"`
(`fs/conf.rs:154-156`), so `write_behind: "4Ki"` parses to 4096 in-flight writes. The matching field
on the latency writer has no such annotation. This is already noted in
[Configuration](../getting-started/configuration.md) and is filed here so it is fixed alongside the
line above rather than separately.

**Established by reading the source, and since reproduced by measurement.**
[F20](../features/configuration-sweeps.md) swept both settings for exactly this reason —
`macro/conf/storage/throughput_buffer/*` and `macro/conf/storage/throughput_write_behind/*` — and
the `F20-conf` capture of 2026-08-22 came back flat: **1.01× between the fastest and slowest arm of
each**, across a four-fold sweep of the buffer size (32Ki through 1Mi) and a sixteen-fold sweep of
the queue depth (1 through 16). Both fail the *Real?* gate — their arms' observed run intervals
overlap — so there is no evidence either setting changes anything at all on this path. The argument
from reading `map.rs` predicted a flat sweep and the sweep is flat, which is as close as a sweep
gets to reproducing a wiring defect.
[Configuration and what each setting is worth](../performance/configuration.md) says so on the page
rather than leaving a reader to conclude the device does not care.

**Fix direction:** thread `&self.conf` into both branches of `get_active_writer` the way
`new_writer` already does. The cached-handle branch is the awkward one — it builds a writer from a
`dup()`ed handle it did not open, so the configuration has to reach it from `self` rather than from
the call site, which it can. Decide separately whether the staging writer at `:224` should be
configured or should stay on glommio's defaults deliberately; it writes a whole map in one pass and
is not obviously the same kind of write. Then re-run `--group conf/storage` against `F20-conf` as
the before, and the two sweeps should stop being flat — which is also the test that the fix did
anything. That is nineteen minutes of machine time, not an afternoon.

### 72. An arm with no writes is reported as an arm that ran once

`shoal-bench/src/render/tables.rs:483-493`, `interval`

The *write p50 across runs* column of
[Configuration](../performance/configuration.md#every-arm) reads `one run` for every `r100` arm of
the shard and memory sweeps. All eleven of them ran five times — `F20-conf` records
`runs: 5` and five wall clocks for each. They have no *writes*, because `r100` is a pure read share.

```rust
// tables.rs:486 - `interval`
match arm.capture.stat_interval_ns(op, metric) {
    Some((low, high)) => format!(...),
    None => "one run".to_string(),
}
```

`stat_interval_ns` (`model/macro_layer.rs:351`) returns `None` for two unrelated reasons: fewer than
two runs, and `run.ops.get(op)?` failing because the arm never performed that operation. The caller
collapses both into the sentence that describes only the first. The neighbouring `write p50` and
`write p99` columns get this right and print `–`, so one row says the arm has no writes twice and
then says it ran once.

It is a wrong sentence rather than a wrong number, which is why it is filed here rather than
mattering to a verdict — but it is a statement about provenance on a page whose whole argument is
that a difference counts only when the intervals are disjoint, and a reader checking whether an arm
was measured enough times is told it was not.

**Fix direction:** distinguish the two `None`s. The narrow version is for `interval` to ask whether
the op exists before asking for its spread, and return `–` when it does not. The version that stops
this recurring is for `stat_interval_ns` to return something with three cases rather than an
`Option`, since every caller that formats it has the same choice to make and two of the three
call sites (`tables.rs:59`, `:492`) already make it independently.

### 73. The hotpath layer's artifact is shared between the workloads that write it

`shoal-bench/src/run/plan.rs:461-482`, `build_plan`

**Half of this is fixed.** The stage layer had the same defect and is
[resolved](resolved/stage-artifact-overwrite.md) under this number; what stays here is the hotpath
half, which the fix deliberately did not take.

The hotpath phase loops over the workloads that opted into attribution and directs every one of
their profiles to the same file:

```rust
// plan.rs:466 - the hotpath phase
for id in instrumented_for(inputs, Layer::Hotpath) {
    steps.extend(wipe_steps(inputs));
    steps.push(Step::Command(workload(
        inputs,
        id,
        vec![/* ... */],
        Stdout::LastLine(artifact(inputs, Layer::Hotpath)),
    )));
}
```

A second profiled workload would overwrite the first, and the artifact that resulted would be
indistinguishable from a correct one — right schema, plausible scopes, and silently describing one
workload where it claims to describe the capture.

Nothing reaches it today: `PROFILED_WORKLOADS` holds one workload, and it stopped being the list the
stage layer reads, so growing the stage layer no longer grows this one. That is why this is filed
rather than fixed — it is latent in exactly the way the stage half was, and the moment somebody adds
a second hotpath workload it is live.

**Fix direction:** the same three pieces the stage half took, and
[Resolved #73](resolved/stage-artifact-overwrite.md#the-fix) has them written down. A scratch path
per workload; a `HotpathProfiles` artifact keyed by workload, with the current single-profile shape
accepted as version 1 so the committed captures keep rendering; and `collect::hotpath` folding the
scratch files rather than only checking one. The awkward part is that a hotpath profile arrives as
the last line of stdout rather than as a file the run writes, so `Stdout::LastLine` has to take a
per-workload path and the collector has to parse each one.

### 75. A control that was measured at every width is not drawn, and the caption says it is

`shoal-bench/src/render/chart/micro_scaling.rs`, the width series selection

[Micro benchmarks](../performance/micro.md#how-the-cost-grows-with-the-width-of-one-row) opens its
width chart by naming its own control:

> A **flat** line is a fixed per-call cost - the header decode is here as exactly that control,
> since eight bytes is eight bytes at every width.

It is not here. `chart-micro-scaling-width` draws eight series and its `aria-label` says so
(`Cost of 8 operations against row width`), while [F22](../features/row-size-benchmarks.md) swept
**ten** `wire_codec/width/*` groups. The two it drops are `request/decode/header` — the control the
caption points at — and `request/decode/access_unchecked`. The growth table underneath the chart has
the same eight rows and the same two omissions.

The measurement itself is fine, which is what makes this a documentation defect rather than a
benchmark one. From `f22-row-size.micro.json`, `request/decode/header` runs 0.7071 ns at 64 B and
0.7088 ns at 64 KiB — a quarter of a percent across a thousand-fold change in row width, which is
exactly the flat control the axis needs to be read against. A reader who trusts the caption
concludes the axis has been validated against a control they can see; a reader who counts the series
finds it has not.

**Evidence: established from the committed artifact**, not from reading the source — the ten swept
identifiers are in `f22-row-size.micro.json` and eight of them are on the page. That is the reverse
of how most entries here were found, and it is why it survived review: nothing compares the number
of series a chart draws against the number its data contains.

**Fix direction:** two choices, and they are not equivalent. Drawing all ten makes the caption true
and costs a reader two more curves on a chart that already has eight — which is the palette's cap
([F19](../features/chart-legends.md)), so ten would need a decision about colour rather than a
selection change. Naming the control in the table but not on the chart is cheaper and keeps the
chart at eight, but then the caption has to say where the control is. The third option is the one to
avoid: quietly deleting the sentence, which loses the fact that the axis *has* a control and that it
holds. This is also the second instance of what [F18](../features/results-pages.md) filed as a
limitation — nothing checks that a page's prose still describes what it draws — after the four
caption drift found by grep in `0851a22`.

### 77. A macro-only capture can never reach the pages it was taken for

`shoal-bench/src/render/page.rs`, `Page::current_for`

**The selection this item was filed against is gone.**
[Resolved #79](resolved/micro-only-capture-current.md) found the same conflation from the other
side — a *micro*-only capture becoming current and emptying the seven macro pages — and resolved the
current capture **per layer**, so a macro-only capture can now become the macro pages' source.
**That is half of what this item asks for and not the half it is about.** What is left is the part
that matters: a page has no way to say *these rows in particular have been re-measured since*, so a
correction that is committed, comparable and newer is still invisible to the reader looking at the
figure it corrects.

The selection it was filed against was this, one label shared by every page:

```rust
// which capture the current numbers come from: the caller's choice, or the most recent one
// that produced a micro layer
let current = match &args.current {
    Some(label) => label.clone(),
    None => timeline
        .iter()
        .rev()
        .find(|snapshot| snapshot.micro.is_some())
        .map(|snapshot| snapshot.label.clone())
        .unwrap_or_default(),
};
```

**A capture taken with `--group` or `--layer macro` has no micro layer**, so it can never be
`current`, however new it is and however exactly it covers the arms a page draws. That is most of
what [F21](../features/benchmark-groups.md) exists to make cheap: `list --groups` prints twelve
sets and prices them precisely so a narrow question does not cost two hours, and
[CLAUDE.md](../../../CLAUDE.md) tells a reader to use a group rather than a prefix. A capture taken
that way lands in `docs/perf/runs/`, appears on the freshness table, appears on
[Every workload](../performance/all-workloads.md) — and is not what any other page reports.

~~**The live instance**, which is how this was found.~~ **Overtaken, and not by a fix.**
`f24-routing` is a full capture taken after F23, so the configuration page now reports these arms
at 22,486/s from a capture that describes the current writer, and the figures below no longer
appear anywhere. The instance is kept because the *mechanism* it describes is untouched: it took a
two hour capture of every layer to dislodge a stale number that a ninety second one had already
corrected, which is exactly the cost this item is about.
[Configuration and what each setting is worth](../performance/configuration.md) reports the
`latency_buffer` sweep at `4Ki @ 64 KiB` as **18,537/s** and calls `256Ki` the best rung at 1.22×.
Those come from `f22-row-size`, whose macro layer the same site marks **stale, four commits**,
because [F23](../features/self-sizing-staging-buffer.md) changed the writer underneath it.
`f23-staging-buffer` measured those exact fifteen identifiers at the current commit on a clean
tree and says **22,619/s** and 1.010× of spread. Both numbers are committed, one is drawn, and it
is the one that describes code that no longer exists.

**Not a wrong number, and that is what makes it bad.** The page is internally consistent, its
provenance line is accurate, and the badge on the overview page does say the capture is stale. The
defect is that the page has no way to say *these rows in particular have been re-measured since*,
so the correction is available, committed, and invisible to the reader who needs it.

**Evidence: established by rendering.** `render` was run on a clean tree at `c46310b` with
`f23-staging-buffer` committed; the fifteen new rows appear on `all-workloads.md` and every other
page is unchanged apart from its provenance line and the staleness badges. Then traced to the
`find(|snapshot| snapshot.micro.is_some())` above.

**Fix direction:** the choice conflates two questions — which capture is the *reference* for the
micro layer's comparisons, and which capture most recently measured *this arm*. The first genuinely
wants a full capture. ~~The second is per-arm and has an answer here.~~ The second turned out to be
**two** questions rather than one: which capture measured this *layer*, which
[Resolved #79](resolved/micro-only-capture-current.md) answered, and which capture measured this
*arm*, which is what is still open. Drawing each arm from the newest
capture that measured it would mix captures within a page, which is exactly what
[Baseline](../performance/baseline.md) forbids and should stay forbidden — so the cheaper fix is to
keep one `current` and have a page *say* when a newer capture covers arms it is drawing, the way the
freshness table says a layer is stale. A row that could be labelled "re-measured in
`f23-staging-buffer`" would have made this visible without joining two machines' numbers into one
table. Filed as work rather than fixed here, in [TODOs](todos.md).


### 81. A stage flag saying a query waited on disk is defined, never set and never read

`StageFlags::loaded_from_disk` (`shoal-core/src/server/stage_profile.rs:110`) is documented as
"whether this query had to wait on a partition being read from disk", and the setter for it is
generated beside every other flag's:

```rust
set_loaded_from_disk(bool) => loaded_from_disk
```

`stage_profile.rs:423`

**Nothing calls it.** A repository-wide search for the name finds the field, its `Default`, the
generated setter, and one integration test whose name happens to contain the words. No query
anywhere sets it, so every stage record ever written says `false` — including the records of
queries that did park on a disk read, which is exactly the population the flag exists to separate.
Nothing reads it either: no report in `shoal-bench` joins on it, so the wrong answer has never
been printed.

That is what makes this worth filing rather than deleting. The stage layer's job is to say where a
query spent its time, and *whether it waited on IO* is the single largest fork in that answer — a
report that pooled parked and unparked gets would put the boundary between two distributions
wherever the mixture happened to fall, which is the same mistake `StageOp` exists to avoid
([Resolved #76](resolved/stage-join.md) is what happens when a stage layer is trusted without
being read back).

**Evidence: established by reading the source**, and by the search above rather than by running
anything — a flag that is never set produces no failure to reproduce.

**Fix direction:** `block_on_load` returning `true` is the moment a query becomes one that waited,
and `PersistentTable::load_partition` releasing it is the moment it stops. The flag belongs on the
`QueryMetadata` that is parked in `blocked` and carried into the replay, which already survives
that round trip — `skip_disk` and `failed` are set on exactly that path
([Resolved #16, 51](resolved/partition-load-failure.md)). Setting it is small; the part worth
doing carefully is the report, which has to treat the two populations as two rather than
subtracting one from the other. Found while fixing
[Resolved #80](resolved/never-flushed-partitions.md), which is about the other side of the same
call.

### 87. A collector that rejects every span is indistinguishable from one that accepts them

`opentelemetry-otlp` 0.28, `OtlpHttpClient::export`
(`~/.cargo/registry/.../opentelemetry-otlp-0.28.0/src/exporter/http/trace.rs:53-71`)

The OTLP/HTTP response body is an `ExportTraceServiceResponse`, whose `partial_success` field
carries `rejected_spans` and an `error_message`. A collector uses it to say *I took the request and
threw the contents away* — the wrong tenant, a resource limit, a malformed attribute. The exporter
never reads it:

```rust
let response = client.send_bytes(request).await.map_err(...)?;

if !response.status().is_success() {
    return Err(OTelSdkError::InternalFailure(error));
}

Ok(())
```

The status is checked and the body is dropped on the floor. So a collector answering `200` with
`partial_success { rejected_spans: 412 }` produces exactly the same result inside Shoal as one that
stored all 412 — `Ok(())`, no `BatchSpanProcessor.ExportError`, nothing at any log level.

**Established by reproduction**, while diagnosing spans that were not appearing in Grafana. A proxy
placed between the example and the collector captured the real answer:

```
sent=178434B tenant='Shoal' -> 200 body=b'\n\x00'
```

`\n\x00` is field 1, length zero: an empty `partial_success`, meaning nothing was rejected. That
run was healthy, and the point is that **the unhealthy case would have looked identical from
inside Shoal** — which is why the failure was chased through Shoal for as long as it was when it
was never there. The 412 is the exact span count of one `cargo run --example tmdb`, counted by
decoding the protobuf the exporter sent.

**Fix direction:** wrapping `SpanExporter` to decode the response is not possible from outside the
crate — `OtlpHttpClient::export` discards the body before returning, so there is nothing left for a
wrapper to inspect. The options are upstream, or a hand-rolled exporter over `opentelemetry-proto`
0.28 (already in the graph, as a dependency of `opentelemetry-otlp`), which would be the third
implementation of an OTLP client in this tree's dependency closure and is hard to justify for one
field. The cheap and honest thing, done in
[Observability](../operations/observability.md#tracing), is to write down that confirming delivery
means asking the collector rather than reading Shoal's logs.

### 91. A compaction that fails after writing ends the compactor

`shoal-core/src/server/tables/storage/fs/compactor.rs`, `FileSystemCompactor::start`,
`JobFailure::Fatal`

~~Every job is `?`. A compaction that fails - an archive it cannot open, a read that comes back
short - returns the error out of the loop, and the compactor task ends.~~ A job that fails
**before it writes** is tried again with a backoff since
[Resolved #91, 107](resolved/compaction-retry.md), which is where every failure seen so far
was. The remainder is the harder half that page names: a job that fails **after** its first
write - a partially written archive, a map entry not yet re-pointed - still ends the compactor
with the error, the next rotation's send into the closed channel ends the shard, and a client
with a query in flight to that shard waits forever ([item 62](#62-a-server-that-has-exited-leaves-its-client-connections-open)).

~~**Established by reading the source.** No failure after the write has been reproduced; the
fault the tests inject is met at the load, before it.~~ **Reproduced** (2026-10-03) by
[F70](../features/storage-faults.md)'s full disk, armed in process over a standalone node's
storage with a 64 MiB budget while 64 KiB rows were written. The compactor's archive write met
`ENOSPC` first and ended the compactor; a rotation's send into the closed channel then logged
`KanalSend(ReceiveClosed)` and ended the shard, and the next write through it had no answer in
thirty seconds:

```text
ERROR shoal_core::server::tables::storage::fs::compactor: error=Fatal(IO(Custom { kind: StorageFull, error: "No space left on device (os error 28), op: Writing path: Some(\".../Blob/archives/…\")" }))
WARN  shoal_core::server::tables::storage::fs: msg="the compactor was gone before shutdown reached it"
ERROR shoal_core::server: error=KanalSend(ReceiveClosed)
```

On a real 64 MiB device the same writes met `ENOSPC` at the intent log first, which refuses the
write by name (`OutcomeUnknown`); which file meets a full disk first is timing. Not fixed by F70,
which built the fault.

**Fix direction:** the "old complete or new complete" rule
[C7](../distributed/failover.md#snapshots-and-atomic-installation) sets for snapshot
installation, applied to the archive write and the map's re-pointing, after which a failed
write can be retried by discarding the incomplete new; and a rotation that finds its compactor
gone should say so rather than end the shard.

### 117. A restore under the fixture suite's load finds its target table not yet empty

`single_node_data_has_a_verified_cluster_migration_path` fails under the fixture suite at six
threads, about one run in two here, and passes alone. A group's restore comes to:

```text
{"Failed":{"reason":"2a02ce9f-…/0 holds 117 rows of the group's tablets; a restore is into
an empty table, and this one is not"}}
```

The emptiness check is the `Loading` phase's scrub in `server/shard/restore.rs`. The table was
new, and the only rows that could be in it are the restore's own. **Suspected, from reading the
source and not reproduced:** the step is driven again after a leader change. The group commits
`Loading`, loads rows, and loses its leader before committing past `Loading`. The next leader
resumes at `Loading` and scrubs rows the first attempt put there. The scrub needs to tell those
rows apart from rows that were there before the restore, for example by the restore's own
boundary. It must not skip the check on a resume, because the check is what refuses a
non-empty target.

**Established by running it**: the run for [Resolved #15](resolved/shard-mesh-admission.md)
failed it first, and the loaded fixture runs for
[Resolved #115](resolved/retry-sidecar-crash-window.md) failed it once in two.

### 119. `down_retains_placement_during_grace` kills a member before the third voter is promoted

The test starts three nodes and kills one without waiting for three voters
(`cluster.wait_voters(0, 3)`, which the M3 tests call). Under the workspace run at six threads
the third node was still a **learner** when the kill landed. The control group then had two
voters, one of them dead, and could not commit the verdict. The detector's own read had the
dead member at `phi` 300 after thirty misses, while `MEMBERS` kept it `up`:

```text
the dead member was never called down: {… "learners":["c21edec1-…"], …}
detector: {… "3c3efa4a-…":{"misses":30, …}, … "phi":300.0, "since_last_ms":30175.8, …}
```

The detector and the commit are right. The test's schedule is wrong: it asserts a verdict that
needs a control quorum, and its kill can land before that quorum exists. The fix is to wait for
three voters before killing. **Established by running it**: it failed once in the
whole-workspace run for [Resolved #115](resolved/retry-sidecar-crash-window.md) and passed
alone at once.

### 203. `pending_bytes` bounds a group, and the configuration's own comments call it a shard's

**Low: a comment that states the wrong scope, with a consequence for sizing a node.**
`cluster.replication.pending_bytes` is checked for one group at a time. `propose_write`
(`shoal-core/src/server/shard/groups.rs:2073`) compares the proposing group's own count with
the setting:

```rust
if group.pending_bytes + bytes > cluster.replication.pending_bytes {
```

The book says so: "proposed and unanswered bytes one shard holds per group"
([Configuration](../getting-started/configuration.md)), "Bounds are per group and definite"
([F40](../features/replication.md)). The configuration struct says otherwise, twice, in the
comments a reader of the code meets first (`shoal-core/src/server/conf/cluster.rs:471`,
`:564`): its default is "The default bound on bytes proposed and not yet answered, per shard",
and the field is "The most bytes a shard holds proposed and unanswered before it sheds a
write".

The consequence is the reason to file it and not only to correct two comments. What a shard may
hold proposed and unanswered is the setting times the groups it hosts, and nothing sums or caps
that: the sum is computed for a status report (`groups.rs:3307`) and compared with nothing. At
the default of 64 MiB, a shard hosting a dozen groups may hold 768 MiB of proposals, which is
not what somebody sizing `node_memory` from the comment would expect. Every table adds groups,
and a bucket would add two tables' worth ([S2](../object-storage/buckets.md#what-it-costs)).

**Established by reading the source**, while planning object storage.

**Fix direction:** correct the two comments, and decide whether a shard needs a bound of its own
over the sum. If it does, it is one more comparison in `propose_write`.

### 205. A map whose only change is the control leader is published, and dropped by every shard

**Low: a stale name, as far as it was traced.** `ControlPlane::publish`
(`shoal-core/src/server/control/plane.rs:1300-1304`) rebuilds the tablet map from the applied
state and pushes it when its version or its leader has moved, and says why in a comment:

```rust
// the leader is not part of the version, so a leader change alone still goes out
let moved = map.version != self.map.version || map.leader != self.map.leader;
```

Every shard then refuses it. `Shard::install_map` (`shoal-core/src/server/shard.rs:1876`)
returns as soon as `MapCell::install` declines, and `MapCell::install`
(`shoal-core/src/server/map.rs:1237-1244`) ignores "one at or below the installed version":

```rust
if map.version <= inner.version && inner.version != 0 {
    return false;
}
```

A map with the installed version and a new leader is at the installed version. So a change of
control leader that commits nothing else reaches no shard's map, and since `push_topology` is
the last thing `install_map` does (`shard.rs:1924`), no subscribed client is pushed it either.
Each goes on naming the old leader until something else moves the version: a member's health,
a plan's step, a table's policy.

[C4](../distributed/tablet-map.md#how-a-map-reaches-a-shard-and-a-client)'s diagram shows both
halves, "version or leader moved" on the control thread and "only a newer version" on the
shard, without remarking that the second undoes the first whenever only the leader moved.

In most leader changes something else does move the version, since the old leader is usually
called down. The case that leaves the name stale is an election that unseats a leader which
stays up.

What reads the stale name was not traced. `TabletMap::frame` copies `leader` into the frame a
client is pushed, and `shoaladm` holds a leader in its model of a cluster, which `upgrade`
uses to restart the leader last. Whether that model's leader comes from a pushed frame or
from an admin read was not established, and that is what decides how much this matters.

**Established by reading the source**, while planning object storage, whose pool map would be
pushed the same way ([S5](../object-storage/placement.md#the-pool-map)). It has not been
reproduced. The reproduction is a fixture test that moves the control leadership between two
members that both stay up, and reads `TOPOLOGY` from a shard of a third.

**Fix direction:** let a shard take a map of the installed version whose leader differs,
replacing the cell and pushing the topology, and skipping the rebuild of rings and groups
that nothing but a version change needs. The alternative, moving the version on a leader
change, makes every control election a new map version for every shard and client to install.

### 206. Forty-two links point at headings that are no longer there

**Low: documentation drift.** A link to a heading is spelled from the heading's text, and a
heading changes when its item is resolved, renamed or rewritten. `mdbook build` checks that a
linked page exists and does not check the anchor, so such a link goes on building and drops
its reader at the top of the page, or at the top of a page the item has left.

Forty-two do, on twenty-eight pages. Fifteen targets account for all of them:

| Target that no longer exists | Links | What became of it |
| --- | --- | --- |
| `optimizations.md#o2-every-returned-row-is-copied-at-least-twice` | 16 | The heading gained "the resident half is done" and then "done", and its id with them |
| `known-issues.md#54-shoaldb-needs-three-crates-the-caller-has-never-heard-of` | 5 | Resolved as [macro-emits-three-crates](resolved/macro-emits-three-crates.md); the number's open remainder has another heading |
| `known-issues.md#16-panics-on-the-hot-path` | 3 | [Resolved](resolved/hot-path-panics.md) |
| `known-issues.md#180-a-first-write-queued-past-a-groups-identity-memory-is-refused-identityexpired` | 3 | On the [resolved page](resolved-issues.md) |
| `known-issues.md#17-leftover-debug-printlns`, `#20-orphaned-source-files`, `#58-a-shard-that-dies-is-not-reported-to-whoever-started-the-pool` | 2 each | On the resolved page |
| `known-issues.md#130-…` and `#131-…`, from one page | 2 | [Resolved](resolved/stream-connection-accounting.md) |
| `known-issues.md#38-…`, `#80-…`, `#99-…`, `#193-…` | 1 each | On the resolved page |
| `tables/row-size.md#what-it-settled--five-of-six-ran` | 1 | The heading now says six of six |
| `operations/shoalctl.md#compiling-it-for-your-schema` | 1 | The heading gained "by hand" |
| `direction/connection-pool.md#benchmark` | 1 | No heading of that name remains |

The pages that hold them are under `appendix/` (seventeen links), `features/` (ten), `tables/`
(six), `direction/` (four), `cluster-testing/` (two), and one each under `api/`,
`architecture/` and `distributed/`.

**Established by running a check**: the book was built, the ids on every built page were
collected, and every relative link in `docs/src` was resolved against them. The check was a
throwaway script written to verify the links of the
[Object Storage](../object-storage/overview.md) part, where every link resolves; it was not
kept. Seven more dangling links stood on the pages that change touched, and were retargeted
there.

**Fix direction:** retarget the forty-two, which is mechanical since each item's resolved
page is named in its row of [Resolved Issues](resolved-issues.md). Then keep them from coming
back: a test beside `shoal-bench/tests/acceptance_tables.rs` that resolves every link against
the ids `mdbook` would give each heading, or a link checker run where the book is built. The
rule that a number moves to the resolved page is what breaks these links, so it will go on
breaking them.

### 219. The tablet model's saved schedules are not what its regeneration writes

`shoal-model/examples/regenerate_schedules.rs`, `shoal-model/schedules/*.json`

**Low: drift in a test's inputs, not a wrong answer.** `cargo run -p shoal-model --example
regenerate_schedules` is what CLAUDE.md says to run after a model change, and run on today's tree it
rewrites seven of the tablet model's eight saved schedules: each gains the `strong_read` weight
[F41](../features/read-consistency.md) added to the generator's parameters, and the generated ones
come out as other runs, since a weight more changes every draw. The files committed are older than
the weight. Nothing fails: the tests only load the files and replay them, and each still replays to
the violation it records (`protocol_model.rs`). But the files are not what their builder makes,
which the stripe model's tests hold their own schedules to and the tablet model's do not.

**Established by running it**, while the contract was agreed on 2026-10-09
([the record](../object-storage/contract.md#before-m11-the-contract-agreed-and-q27s-path-modelled-2026-10-09)),
on a tree that changed nothing in the tablet model; the rewritten files were put back.

**Fix direction:** regenerate them and commit the result, checking that each still records the
violation it is saved for, and add the stripe model's test that a file is byte for byte what its
builder makes, so the next weight added cannot drift past it. A new weight that should leave old
schedules as they were is given a serde default and skipped when at it, as the stripe model's are.

### 222. A second forward of one bundle on a peer connection adds its entries and not its bytes

`shoal-core/src/server/peer/listener.rs`, `Inflight`

**Low: a figure undercounted, not a wrong answer.** A node serving forwards counts what each peer
connection has in flight, by bundle (`Inflight.bundles`), to bound it. A second `Forward` frame of
a bundle already in flight on the same connection adds its entries to the bundle's count and not
its bytes, so the bound reads the connection lighter than it is. Before
[F74](../features/client-routing.md) a node forwarded a bundle at most once to a peer; a client
routing by topology sends one bundle as several runs, and a node whose map is stale for a moment
can forward two of them to the same peer.

**Established by reading the source** while checking that nothing on the server keys state by
bundle alone, which the runs depend on. Not reproduced.

**Fix direction:** key the in-flight record by the bundle and the frame, or sum both counts when
a bundle is seen again.


### 224. A strong read on a healthy cluster under load is refused because the leader's heartbeat round found no quorum

`shoal-core/src/server/shard/reads.rs`, `read_barrier`

**Medium: a read refused that a healthy cluster should serve.** A read at `Quorum` asks its
group's leader for a barrier: openraft's `get_read_linearizer(ReadPolicy::ReadIndex)`, which
confirms the leader's term with a heartbeat round to its voters. When the round comes back short
the read is refused `QuorumUnavailable` - "could not confirm its leader: not enough for a quorum"
on the leader's own shard, "the leader of group … could not confirm its term" through a hop. On the
lab, with all three members up, the round came back acknowledged by the leader alone
(`got: {…/5}`) in bursts through an arm: retriable, but a bench with no retries counts each as a
failure, and a caller with a budget pays a round trip for it.

**Measured on the lab** by [F74](../features/client-routing.md)'s `Quorum` pass, `read100` through
the bench's three clients on europa, titan and hyperion at a factor of three, performance governor:
3 of the 16 runs at a bundle of 64 (256 queries in flight a client) met it, on both sides of the A/B, so
not from routing - 235 of 533,126 reads routed at `f7f6edd`, 260 of 555,408 through the endpoints
and 1,969 of 548,973 routed at `084f615`, the last in nine bursts over the arm's 25 seconds. No run
at a bundle of 1 or 16 met it. Not reproduced in a test; why the followers' acknowledgements were
late, and whether openraft's round waits as long as a heartbeat interval or less, are **not
established**.

**Fix direction:** read the round's own timeout in openraft and size it against the heartbeat
interval the groups run at; failing that, retry a short round once on the leader before refusing,
since a refusal costs the client a round trip and a retry costs the leader one heartbeat.

### 567. A cluster scan's lanes can differ by a few tablets more than a run

`shoal-proto/src/shared/scan_lanes.rs`, `deal_runs`; `shoal-client/src/client/scans/cluster/tests.rs`, `a_members_lane_holds_runs_of_its_slots_tablets_in_key_order`

**Low: a scan is dealt slightly unevenly, about once in ninety, and a test is red when it is.** `deal_runs` says its lanes "stay within a run of each other however
unevenly the members may be dealt to", and its test holds every lane to within 64 tablets of the least. A run stops growing once its member is
64 ahead of the member dealt the fewest. The tablet that starts a run is held to nothing: it goes to the least dealt of the members *it may go to*.
Where the least dealt of all leads what is left, which followers are preferred for, the others take those starts one at a time past the bound.
Every tablet is still dealt once, so no row is missed or read twice.

**Reproduced** on 2026-12-25 on jove, in [F196](../features/null-tests.md)'s run and then alone in 4 of 360 runs. One such scan's lanes were 1,322, 1,387 and
1,387 tablets, 65 apart, and another's least and most were 1,320 and 1,388. A scan's id is random and seeds its deal, so it does not repeat.
The cause is **by reading**. F196 changed nothing of the deal, which is as [O213](optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records) left it.

**Fix direction:** hold the start to the bound too, by a copy that is not preferred where every preferred one is a run ahead; or say in the doc and the test what the
deal does promise. Seed the test's scans, so that a failure repeats.


### 568. A cluster whose logs are on disks can take no write for half a minute under sustained wide writes

`shoal-core/src/server/wal/`, `shoal-core/src/server/tables/storage/`; not established which

**Medium: a client's writes time out for longer than it goes on trying, whatever its pace.** A cluster of three with all its storage on one hard disk a
node takes 50,000 to 60,000 rows of about 1.7 KB in eight to ten seconds. Then groups commit nothing for 5 to 30 s and more, even with a
hundred rows in flight. Writes are answered `OutcomeUnknown` or `NotLeader`, leases lapse, and groups elect.

**Reproduced** on 2026-12-25 on titan, hyperion and europa, by [the lab runs of an import's pace](../../../shoalctl/results/import-pace/README.md). Of twelve
imports of 100,000 such rows, nine were given up after a row was tried for 30 s, five of the six that kept 32 bundles in flight and four of the six
that followed the cluster. While it lasts, one or two of the three disks are 89 to 100% busy at 1 to 3 MB a second, each write taking 240 to 940 ms, where the import
that met no stall wrote 26 MB a second. 300,000 narrow rows (6 to 43 s) never brought it about.

**The cause is not known.** Those figures are a disk that seeks for nearly all of its time, and a shard's log, its archives and its
compactions share it here.

**Fix direction:** find which files are written during a stall (`biosnoop` or the nodes' own storage figures), then keep what is not the log off its
disk or paced behind it. Until then, [the log belongs on an SSD](../future-work/scans/host-settings-priced.md).

### 569. A bootstrap over slow disks can be refused for a version that moved under it

`shoaladm/src/deploy/ops.rs`, `initialize` and `riding_elections`

**Low: `bootstrap` ends with an error and a cluster half made, and works when it is run again from nothing.** It says *initialize was refused: stale version: the request
was written against topology version 9 and the cluster is at 10*. `initialize` reads the topology's version and then sends its request against it. A
change committed between the two makes it stale, and `riding_elections` asks again only after `NotLeader`.

**Reproduced** on 2026-12-25: five bootstraps of [a side cluster with its storage on disks](../../../shoalctl/results/import-pace/README.md), and none of the same cluster on NVMe. The
cause is **by reading**.

**Fix direction:** ask again after `StaleVersion` too, as the closure already reads the version anew for each try. The operation's id is kept, so a request that did land
is answered as repeated.

### 570. An import into a node that loses its room has a bundle or two more turned away than its test allows

`shoalctl/src/imports/pace.rs`; `shoalctl/tests/imports.rs`, `rows_are_sent_again_as_fast_as_they_are_taken`

**Low: a test is red about once in twelve runs, and no row is lost or sent twice.** The test's node comes to have room for two bundles while 3,200 rows are in flight. It
holds the bundles turned away from then on to two in five of those sent. A failure is 97 to 101 of 241 to 245, where 96 to 98 are allowed, and each of those runs had
landed every row by then.

**Reproduced** on 2026-12-26 on jove, in [F184](../features/shql-nonfinite-floats.md)'s run and then alone, the two builds in turn: 4 of 60 runs at `9a240a9e`, the commit before F184,
and 6 of 60 with it. So it is older than F184, and whether the pace or the test's bound is at fault is **not established**.

**Fix direction:** print the window and its cuts over a failing run (each is a DEBUG event). If they are as the pace means them to be, give the bound the bundles that were in flight
as the room went.

### 571. A write answered unknown under a held move never read back once healed, in one workspace run

`shoal/tests/cluster_fixture.rs`, `learner_never_counts_before_configuration_commit`

**Low until shown otherwise: a test red once, and what it asserts may be more than the engine promises.** The row holds a
move before its configuration, makes the old quorum short by one (node one paused, node two's lanes to the leader cut),
writes a note through the leader and takes its answer unknown, then lets the driver write the joint configuration, heals,
and waits 30 s for the note to read `held`, through the leader and then through the move's destination. In
[F198](../features/pool-write-policy.md)'s workspace run (2026-12-30, at six threads, europa's tmdb node held) the wait
ended *NotReady("note 9100 through 127.0.0.1:37859 is Some(\"base-9100\"), not Some(\"held\")")*: the write answered
unknown was never read back. It passed alone three times in three after (6.5 to 7.0 s). Its earlier failures, a move's
phase read once ([Resolved #490](resolved/move-held-at-its-third-phase.md)), were another assertion's.

**Established by reading, not reproduced.** An unknown answer promises neither outcome. The entry is on the leader and on
the caught-up learner alone. Healed, node one, resumed from its pause, and node two, its lanes back, both lack it and hold
the old configuration, and node two, cut from the leader for seconds, holds no lease from it: if node one stands before
the leader's next append commits the entry, node two's vote elects it and the leader's suffix, the write and the joint
configuration, is truncated. The run kept no child logs, and the message does not say which of the two waits failed (the
port is node zero's or node three's), so whether the lead moved is **not established**. Had it not, the write was lost
under a leader that kept its lead, which would be a defect of the commit after a held configuration.

**What the next failure must keep:** which wait failed (the address names the node), the group's leader and term before
the cut and after the heal, and whether node zero's log still holds the entry: the row in a loop beside the heaviest rows,
with `SHOAL_CHILD_LOG` and `SHOAL_CHILD_LOG_TESTS` naming it alone.

**Fix direction:** if the lead moved, the row asserts more than Raft promises: heal node two's lanes before node one
resumes, so the leader's newer log wins every vote, or wait for either outcome, the note `held` or the base with the entry
gone. If it did not move, the lost commit is the engine's to fix.

### 572. `shoaladm upgrade` refuses a cluster that serves every copy while a member is removing

`shoaladm/src/deploy/upgrade.rs` (`judge_health`); the tmdb cluster on 2026-12-30

**Medium, established by reading the source against the tmdb cluster's `status`.** On 2026-12-30 the tmdb cluster ran
`69ab94c3`'s build at wire 29, its three members up and every set's three copies held, with europa `removing` since
[item 508](#508-a-lab-hold-of-a-clusters-node-past-its-grace-removes-the-member-for-good)'s hold and six blocked
`Expiry` plans ([item 510](#510-a-member-already-removing-is-expired-again-by-its-next-down-episode-a-second-expiry-plan-recorded)).
To roll the build at `9aa77721` onto it, `upgrade` first judges it by `judge_health`, which refuses unless every
recorded node is an up member in the phase `member`, no set is counted under its factor, and no plan is unfinished. All
three failed: europa was `removing`, `status` counted 90 sets under-replicated beside *3 of 3 copies*, and six plans
were open, none moving anything. `--force` only restarts a node already on the build, and passes the gate by no means.
So the cluster could take no build, a fix for its own state included, and it was destroyed and bootstrapped again the
same day.

The gate's reason is that a restart on top of a down node, a short set or a moving plan can cost a quorum. None of
those held: each set had three copies up, so a restart of one node left two, a majority, and a blocked plan moves
nothing.

**Fix direction:** judge what a restart costs rather than how the record reads. Refuse while a set would be left
without a majority of its copies up with the node restarted, while default writes are not admitted, or while a plan
has a move in flight; let through a removing member whose copies are up and caught up, and a plan that is blocked with
no move in flight. Two unit rows in `upgrade.rs`: the tmdb cluster's model as it stood passes, and a set with a copy
down or a plan with a move in flight is still refused by name. The gate is shoaladm's, so a build carrying the fix
upgrades a cluster of any older build, which is what lets every later fix reach a cluster stuck like this one.

### 573. A grace past its end records an `Expiry` plan no member can carry out, and strands the member

`shoal-core/src/server/control/plane.rs` (`accrue_graces`), `shoal-core/src/server/control/types.rs`
(`apply_grace_elapsed`)

**Medium, established by the tmdb cluster's log (item 508) and by reading the source.** At a factor of three on three
hosts, with `failure_domain: host`, no member can take a removed member's copies: every set already holds all three.
Yet when a down member's grace ends, `accrue_graces` proposes the expiry, and `apply_grace_elapsed` records an
`Expiry` plan and puts the member in `removing` whatever the plan can do. The plan is blocked from its first step
(*every up member holds the set; a further member is needed*), and the member, up again minutes later, stays
`removing`, which nothing reverses ([runbook 4](../operations/runbooks.md#4-decommission): there is no cancel). The
expiry bought nothing, since no set could gain a copy, and cost the member for good: europa was stranded so from
2026-12-26 to the cluster's rebuild on 2026-12-30. Ceph's down-out timer, by comparison, marks an OSD it took out back
in when the OSD boots.

**Fix direction:** before proposing an expiry, ask the placement whether any set the member holds could be given a
copy on another member; where none could, record the grace expired with no plan, log why at WARN, and leave the member
a member, so it comes back as one. A fixture row: three nodes at a factor of three, one held past a short grace and
brought back, holds no plan and no set under its factor; with a fourth node the expiry is recorded as before. Undoing a
removal already recorded is planned apart, as the filesystem plan's `undo-removal`
([todos](todos.md), *Cancelling a `Decommission`, or undoing a removal*).

### 574. An inventory cannot say a cluster never removes a down member

`shoaladm/src/deploy/inventory.rs` (`Inventory::auto_remove_after`), `shoaladm/src/deploy/render.rs`

**Low, established by reading the source.** `cluster.auto_remove_after` takes `null` for never
([runbook 3](../operations/runbooks.md#3-replace-a-dead-node)), and an absent key is the engine's thirty minutes. An
inventory's `auto_remove_after` is an `Option<String>` left out when it is none, so an explicit `null` reads as
absent, the rendered `shoal.yml` leaves the key out, and a deployed cluster always gets a grace. The tmdb cluster,
bootstrapped again on 2026-12-30, takes `720h` in its place, decided with the user: at three hosts an expiry can only
strand a member (item 573).

**Fix direction:** take `auto_remove_after: never` in an inventory and render `auto_remove_after: null`; a unit row in
`render.rs` beside the `2m` one, and the wizard's field offering it.

### 575. The tmdb load took 2.8 times as long at `9aa77721` as at `69ab94c3`

`examples/tmdb_dataset/src/load.rs` (`tmdb-dataset-loader load`); the tmdb cluster's bootstraps of 2026-12-25 and 2026-12-30

**Unknown until measured: one load on each build, nothing held alike.** The whole csv's 3,382,336 rows were written in
82.1 s (41,212 rows a second) on the tmdb cluster bootstrapped at `69ab94c3` on 2026-12-25, wire 29, and in 226.5 s
(14,934 rows a second) on the one bootstrapped at `9aa77721` on 2026-12-30, wire 39, after
[item 508](#508-a-lab-hold-of-a-clusters-node-past-its-grace-removes-the-member-for-good)'s hold had stranded the first.
Both were loaded from europa onto europa, titan and hyperion after their bootstrap, with the same inventory but for the
second's `auto_remove_after: 720h`. The second was slow throughout, 13,500 to 18,000 rows a second over its last 40 s, not
only while leads settled, and it retried fewer queries: 98, every one `NotLeader`, against 4,065 (2,508 unknown, 544 shed,
1,013 not leader). Both read back the 10,073 movies they sampled, and the second's `verify` found none missing or
different.

What else differed was not recorded: europa's `/` was at 94% on 2026-12-30, and neither run noted what else its hosts
ran. The same rows once loaded in 42.7 s, at `37abceb`
([F80](../features/object-wire.md#the-tmdb-cluster-with-its-bucket-bound-d8)), so 82 s may already have been slower than
the cluster once was.

**Measure direction:** an A/B of the load ([before and after on the lab](../performance/benchmarking.md#before-and-after-on-the-lab)),
each side's nodes and loader built at its commit with znver1, on a side cluster of the same three hosts with the tmdb node
stopped and the `performance` governor, each side bootstrapped afresh and loaded at least three times, the sides
alternating. If the sides' intervals are disjoint, a `git bisect` of `69ab94c3..9aa77721` by the same load names the
commit, and what it names is fixed here or filed as an O number. If they overlap, the 2026-12-30 load was its hosts', and
this item goes to the resolved page with the figures.

### 576. A relative storage path fails a node's start with EBADF

`shoal-core/src/server/tables/storage/fs/conf.rs` (`FileSystemTableConf::setup_paths`), `shoal-core/src/server/wal/mod.rs`
(`sync_dir`), `shoal-core/src/server/objects/store/mod.rs`; glommio's `Directory::open` and `OpenOptions::dma_open`

**Low, established by running it.** glommio opens a directory and a DMA file by `openat` with a directory descriptor of
`-1` (`../glommio/glommio/src/io/directory.rs`, `Directory::open`; `open_options.rs`, `dma_open`), not `AT_FDCWD`, so
a relative path is refused `EBADF` and only an absolute one opens; and nothing in shoal-core makes `shoal.yml`'s paths
absolute. A standalone `tmdb-dataset-node serve` (its znver1 build of 2026-12-30) given `latency_sensitive.path: "data"`
and `throughput_sensitive.path: "data"`, the directory made first, claimed the root through std, writing
`data/shoal-meta.json`, then failed its shard: `ShardFailed { shard: 0, error: "GlommioIO { source: Os { code: 9, kind:
Uncategorized, message: \"Bad file descriptor\" }, op: \"Opening directory\", path: Some(\"data\"), fd: None }" }`. The same
conf with the root absolute served. shoaladm renders absolute roots, so a deployed node never meets it; a `shoal.yml`
written by hand does, with an error that names neither the path being relative nor the fix. Found on 2026-12-31 by the
filesystem plan's X25, whose spike holder (`shoal-spike-lane`'s `x24-holder`, on the same glommio calls) panicked on a
relative `--dir` and now makes it absolute.

**Fix direction:** make every path a `Conf` names absolute when it is loaded (`std::path::absolute`, from the working
directory), the storage roots, the devices and their journals among them, or refuse a relative one by name. A unit row:
a conf with a relative root loads with it absolute; and a row that starts a standalone `ShoalPool` from a relative root.

### 226. `compare` refuses two captures whose nodes' memory differs by kilobytes

`shoal-loadgen/src/compare.rs`, `facts`

**Low: a comparison refused that should be made, with a waiver to make it.** `compare` refuses
two captures that differ in a fact that changes a capture's numbers, and the `nodes` fact is each
node's cpu, cores, governor and `memory_bytes`, compared as text, so to the byte. A host's
`memory_bytes` is its MemTotal, which moves by kilobytes when the kernel does: what the kernel
reserves for itself changes with its version. Two captures of the same benchmark on the same three
hosts either side of a kernel update are therefore refused, though no node has another amount of
memory in any sense a benchmark can see. The `driver` fact leaves memory out, so the driver's host
is not held to it, and the two facts disagree about what makes a machine the same.

**Established by running it**, by [F78](../features/object-harness.md#performance)'s lab check on
2026-10-11: F69's capture from 2026-10-03 and one of the tree at `a8206c2` were refused on `nodes`
alone, europa's MemTotal 16 KiB less (47,002,193,920 bytes, then 47,002,177,536, across 7.0.0-31
to 7.0.0-34) and titan's 8 KiB more; spec, schema, inventory and dataset were the same, and with
`--allow nodes` every arm joined.

**Fix direction:** compare memory at a granularity that names a machine, not a boot - whole GiB,
or within a percent - in `facts`, and print the exact figures beside it as now; the `driver` fact
could then carry memory too. A waiver stays the way to compare across a real change of memory.
