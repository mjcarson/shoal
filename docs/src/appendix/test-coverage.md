# Test Coverage

What the test suite reaches, what it does not, and the one place where it ~~is~~ was unsound.

**Established by running it.** `cargo check --workspace --all-targets` passes with warnings and
`cargo test --workspace` passes: ~~**1,187 tests**~~ ~~**1,198 tests**~~ ~~**1,238 tests**~~
~~**1,265 tests**~~ ~~**1,289 tests**~~ ~~**1,320 tests**~~ ~~**1,342 tests**~~ ~~**1,361 tests**~~ ~~**1,382 tests**~~ ~~**1,398 tests**~~ ~~**1,414 tests**~~ ~~**1,432 tests**~~ ~~**1,449 tests**~~ ~~**1,467 tests**~~ ~~**1,475 tests**~~ ~~**1,484 tests**~~ ~~**1,492 tests**~~ ~~**1,493 tests**~~ ~~**1,494 tests**~~ ~~**1,495 tests**~~ ~~**1,496 tests**~~ ~~**1,497 tests**~~ ~~**1,499 tests**~~ ~~**1,502 tests**~~ ~~**1,503 tests**~~ ~~**1,504 tests**~~ ~~**1,506 tests**~~ ~~**1,507 tests**~~ ~~**1,509 tests**~~ ~~**1,529 tests**~~ ~~**1,541 tests**~~ ~~**1,543 tests**~~ ~~**1,549 tests**~~ ~~**1,555 tests**~~ ~~**1,564 tests**~~ ~~**1,576 tests**~~ ~~**1,587 tests**~~ ~~**1,589 tests**~~ ~~**1,605 tests**~~ ~~**1,608 tests**~~ ~~**1,611 tests**~~ ~~**1,614 tests**~~ ~~**1,619 tests**~~ ~~**1,629 tests**~~ ~~**1,633 tests**~~ ~~**1,634 tests**~~ ~~**1,635 tests**~~ ~~**1,636 tests**~~ ~~**1,637 tests**~~ ~~**1,639 tests**~~ ~~**1,640 tests**~~ ~~**1,641 tests**~~ ~~**1,642 tests**~~ ~~**1,644 tests**~~ ~~**1,647 tests**~~ ~~**1,651 tests**~~ ~~**1,653 tests**~~ ~~**1,654 tests**~~ ~~**1,655 tests**~~ ~~**1,656 tests**~~ ~~**1,661 tests**~~ ~~**1,663 tests**~~ ~~**1,674 tests**~~ ~~**1,685 tests**~~ ~~**1,691 tests**~~ ~~**1,701 tests**~~ ~~**1,715 tests**~~ ~~**1,725 tests**~~ ~~**1,726 tests**~~ ~~**1,728 tests**~~ ~~**1,742 tests**~~ ~~**1,745 tests**~~ ~~**1,746 tests**~~ ~~**1,771 tests**~~ ~~**1,782 tests**~~ ~~**1,785 tests**~~ ~~**1,790 tests**~~ ~~**1,873 tests**~~ ~~**1,892 tests**~~ ~~**1,894 tests**~~ ~~**1,911 tests**~~ ~~**1,921 tests**~~ ~~**1,930 tests**~~ ~~**1,934 tests**~~ ~~**1,942 tests**~~ ~~**1,947 tests**~~ ~~**1,949 tests**~~ ~~**1,962 tests**~~ ~~**2,021 tests**~~ ~~**2,022 tests**~~ ~~**2,029 tests**~~ ~~**2,062 tests**~~ ~~**2,081 tests**~~ ~~**2,114 tests**~~ ~~**2,126 tests**~~ ~~**2,138 tests**~~ ~~**2,161 tests** since [F74](../features/client-routing.md)~~ ~~**2,163 tests** since [Resolved #223](resolved/leader-hints-lapse.md)~~ ~~**2,199 tests** since [F75](../features/client-cancel.md)~~ ~~**2,200 tests** since F75's clean path (`c694c2b`)~~ ~~**2,213 tests** since [F76](../features/paged-archive-map.md)~~ ~~**2,232 tests** since [F77](../features/authorization.md)~~ ~~**2,245 tests** since [F78](../features/object-harness.md), with [Resolved #93](resolved/archived-partition-hash.md)'s two doctests~~ ~~**2,265 tests** since [F79](../features/bucket-schema.md)~~ ~~**2,266 tests** since [F79's lab figures](../features/bucket-schema.md#performance)~~ ~~**2,308 tests** since [F80](../features/object-wire.md)~~ ~~**2,309 tests** since [Resolved #230](resolved/object-connection-held.md)~~ ~~**2,318 tests** since [F81](../features/failure-domains.md)~~ ~~**2,326 tests** since [F82](../features/root-capacity.md)~~ ~~**2,331 tests** since [F83](../features/rack-and-zone-domains.md)~~ ~~**2,341 tests** since [F84](../features/replication-lane-handoff.md)~~ ~~**2,421 tests** since [F85](../features/devices-and-pools.md)~~ ~~**2,465 tests** since [F86](../features/replicated-pools.md)~~ ~~**2,495 tests** since [F87](../features/tablet-walk.md)~~ ~~**2,529 tests** since [F88](../features/recovery-and-moves.md)~~ ~~**2,530 tests** since [Resolved #242](resolved/stream-spawned-under-borrow.md)~~ ~~**2,531 tests** since [Resolved #245](resolved/control-log-rewrite-borrow.md)~~ ~~**2,549 tests** since [F89](../features/scrub-and-repair.md)~~ ~~**2,577 tests** since [F90](../features/erasure-coded-pools.md)~~ ~~**2,594 tests** since [F91](../features/rotational-devices.md)~~ ~~**2,615 tests** since [F92](../features/reclamation-and-device-lifecycle.md)~~ ~~**2,617 tests** since [Resolved #253](resolved/put-left-on-moved-holder.md)~~ ~~**2,619 tests** since [Resolved #253](resolved/put-left-on-moved-holder.md)'s sweep~~ ~~**2,620 tests** since [Resolved #253](resolved/put-left-on-moved-holder.md)'s refused put~~ ~~**2,651 tests** since [F93](../features/operations-and-the-real-cluster.md)~~ ~~**2,669 tests** since [Resolved #260 to #273](resolved-issues.md)~~ ~~**2,699 tests** since [F94](../features/bench-object-endpoints.md)~~ ~~**2,701 tests** since [F95](../features/bench-object-read-levels.md)~~ ~~**2,713 tests** since [F96](../features/chunk-file-classes.md)~~ ~~**2,714 tests** since [F97](../features/disk-reads-by-queue.md)~~ ~~**2,718 tests** since [F99](../features/strong-read-rounds.md)~~ ~~**2,720 tests** since [Resolved #283](resolved/chained-records-decided-together.md)~~ ~~**2,722 tests** since [F100](../features/lease-reads.md)~~ ~~**2,725 tests** since [F101](../features/disk-read-margin.md)~~ ~~**2,726 tests** since [F98](../features/commit-delay-bounded-by-the-sync.md)~~ ~~**2,733 tests** since [F102](../features/read-unit-cache.md)~~ ~~**2,744 tests** since [F104](../features/memory-in-a-capture.md),~~ ~~**2,759 tests** since [F107](../features/cache-default-share.md),~~ ~~**2,802 tests** since [F113](../features/slow-start-after-idle.md) and the store comparison's renderer,~~ ~~**2,803 tests** since [Resolved #318](resolved/absent-partition-release.md),~~ ~~**2,804 tests** since [Resolved #319](resolved/redial-warnings.md),~~ ~~**2,805 tests** since [Resolved #317](resolved/owed-connection-kept.md),~~ ~~**2,806 tests** since [Resolved #316](resolved/unanswered-read-bound.md)'s bound,~~ ~~**2,808 tests** since [Resolved #315](resolved/archive-coverage.md),~~ ~~**2,809 tests** since [Resolved #314](resolved/local-reads-counted-at-choice.md),~~ ~~**2,811 tests** since [Resolved #322](resolved/archive-refusals-retried.md) in part,~~ ~~**2,825 tests** since [Resolved #324](resolved/unfinished-records-kept.md), counted by the found items' workspace run, the counts between them (2,762 to 2,798) in the notes below, which this line had not followed,~~ ~~**2,828 tests** since [Resolved #297](resolved/restore-rides-out-a-moment.md) and [#327](resolved/restore-figures-kept.md), counted from their diff after the found items' workspace run,~~ ~~**2,829 tests** since [Resolved #281](resolved/move-waits-for-its-arrival.md), counted from its diff after the found items' workspace run,~~ ~~**2,830 tests** since [Resolved #325](resolved/uncommitted-from-the-first-map.md), counted from its diff after the found items' workspace run,~~ ~~**2,831 tests** since [Resolved #291](resolved/write-apply-wait-judged.md), counted from its diff after the found items' workspace run,~~ ~~**2,833 tests** since [Resolved #312](resolved/write-rounds-bounded-by-time.md), counted from its diff after the found items' workspace run,~~ ~~**2,834 tests** since [Resolved #284](resolved/a-burst-starves-its-replication.md), counted from its diff after the found items' workspace run,~~ ~~**2,835 tests** since [Resolved #289](resolved/a-raced-hop-is-unknown-by-name.md), counted from its diff after the found items' workspace run,~~ ~~**2,838 tests** since [Resolved #328](resolved/clusters-beside-each-other.md), counted from its diff after the found items' workspace run,~~ ~~**2,840 tests** since [item 142's hold](resolved/an-election-arranged-not-timed.md), counted from its diff after the found items' workspace run,~~ ~~**2,841 tests** since [Resolved #330](resolved/scrub-refused-for-now.md), counted from its diff after the found items' workspace run,~~ ~~**2,842 tests** since [Resolved #331](resolved/plan-move-lost-to-the-version.md), counted from its diff after the found items' workspace run,~~ ~~**2,847 tests** since [Resolved #250, the rest](resolved/empty-groups-move-without-a-slot.md) and [#333](resolved/removed-device-serves-nothing.md), counted from their diff after the found items' workspace run,~~ ~~**2,850 tests** since [Resolved #336](resolved/restore-drives-fenced.md), counted from its diff after workspace run two, which counted 2,847,~~ ~~**2,852 tests** since [Resolved #337](resolved/initialization-rides-out-an-election.md), counted from its diff after workspace run three, which counted 2,850,~~ ~~**2,885 tests** since [F115](../features/bench-scans.md) to [F119](../features/scan-pacing.md) and X16's crate, counted by the workspace run at `cf1e4bb8`, 2,885 passed and none failed,~~ ~~**2,903 tests** since [O139](optimizations.md#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered), [F120](../features/one-operation-a-record-read.md) to [F122](../features/scan-oracle.md) and items 339 to 344, counted by the workspace run at `30ae68c8`, 2,903 passed and none failed,~~ ~~**2,934 tests** since [F123](../features/walk-and-scan-counters.md) to [F129](../features/drivers-on-the-rebuilt-walk.md) and item 345, counted by the workspace run at `f8409b27`, 2,933 passed and one failed, a fixture row whose wait the counting change fixed,~~ ~~**2,937 tests** since [items 346](resolved/paced-reads-alone.md) and [347](resolved/encode-steps-by-rows.md), three more counted by their test attributes against the workspace run at `f8409b27`,~~ ~~**2,938 tests** since [items 346](resolved/paced-reads-alone.md) and [347](resolved/encode-steps-by-rows.md) and [O148](optimizations.md#o148-a-scan-driver-asked-a-shed-page-again-every-2-ms-beside-pages-paced-for-tens), four more counted by their test attributes against the workspace run at `f8409b27`, which counted 2,934, 2,933 passed and one failed, a fixture row whose wait the counting change fixed,~~ ~~**2,940 tests** since [the cell for M23's rounds again](../future-work/scans/m23-exit.md#the-cell-for-the-rounds-again), two more in `x16-data` counted by their test attributes against M23's exit's workspace run at `a9c90028`, which counted 2,938 and passed them all,~~ ~~**2,943 tests** since [F130](../features/loop-steps-by-kind.md), three more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), which counted 2,943 and passed them all, none failing even once,~~ ~~**2,946 tests** since [Resolved #350](resolved/encode-copy-deadline.md), three more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), which counted 2,946, 2,945 passed and one failed, a fixture row whose premise failed by chance, fixed in the same change ([Resolved #354](resolved/move-row-premise-by-chance.md)),~~ ~~**2,952 tests** since [item 353](resolved/capture-allocations.md)'s counts, six more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), which counted 2,952, 2,950 passed and two failed, two fixture rows whose clusters' setup did not finish under the run's load, each passing alone ([Tests That Fail Under Load](flaky-tests.md), ws7),~~ ~~**2,955 tests** since item 353's fix's counts, three more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), which counted 2,955 and every one passed,~~ ~~**2,957 tests** since item 353's purge delay and its view's parts, two more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), which counted 2,957 and every one passed,~~ ~~**2,959 tests** since item 353's capture allocating once, two more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), which counted 2,959 and every one passed,~~ ~~**2,967 tests** since [Resolved #357](resolved/preload-sheds-waited-out.md), eight more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), which counted 2,967 and every one passed,~~ ~~**2,970 tests** since [Resolved #355](resolved/scan-pages-served-in-turn.md), three more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-03), which counted 2,970, 2,969 passed and one failed, a fixture row's setup that passed alone ([item 358](resolved/control-answers-waited-for.md)),~~ ~~**3,014 tests** since [Resolved #42, #207](resolved/sort-keys-of-any-type.md) and [F131](../features/time-types.md), forty-four more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), which counted 3,014, 3,013 passed and one failed, `scan_acceptance_tables_name_real_tests_and_valid_gates`, which fails the same way at HEAD since M23 was marked delivered ([item 360](resolved/lab-exit-rows.md)), no fixture row failing under its load,~~ ~~**3,017 tests** since [Resolved #241](resolved/sorted-overlay-digested-whole.md), three more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), which counted 3,017, 3,016 passed and one failed, `scan_acceptance_tables_name_real_tests_and_valid_gates`~~ ~~**3,026 tests** since [Resolved #338](resolved/resident-floor-reserve.md), nine more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), which counted 3,026, 3,025 passed and one failed, `scan_acceptance_tables_name_real_tests_and_valid_gates`, which fails the same way at HEAD ([item 360](resolved/lab-exit-rows.md)), no fixture row failing under its load,~~ ~~**3,037 tests** since [Resolved #340](resolved/orphan-archives-swept.md), eleven more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), which counted 3,037, 3,036 passed and one failed, `scan_acceptance_tables_name_real_tests_and_valid_gates`, which fails the same way at HEAD ([item 360](resolved/lab-exit-rows.md)), no fixture row failing under its load,~~ ~~**3,038 tests** since [Resolved #360](resolved/lab-exit-rows.md), one more, counted from its diff after Resolved #340's workspace run, which counted 3,037; `scan_acceptance_tables_name_real_tests_and_valid_gates`, the one test it failed, passes on it,~~ ~~**3,040 tests** since [Resolved #349](resolved/shed-pages-logged-quietly.md), two more, counted from its diff after Resolved #340's workspace run,~~ ~~**3,042 tests** since [Resolved #361](resolved/lost-archive-skipped.md), two more, counted from its diff after Resolved #340's workspace run,~~ ~~**3,044 tests** since [Resolved #362](resolved/unreadable-bundle-ends-its-connection.md), two more, counted from its diff after Resolved #340's workspace run,~~ ~~**3,045 tests** since [Resolved #204](resolved/stream-budget-a-nodes.md), one more, counted from its diff after Resolved #340's workspace run,~~ ~~**3,047 tests** since [Resolved #358](resolved/control-answers-waited-for.md), two more, counted from its diff after Resolved #340's workspace run,~~ ~~**3,048 tests** since [Resolved #352](resolved/core-probes-off-the-loop.md), one more, counted from its diff after Resolved #340's workspace run,~~ ~~**3,049 tests** since [O158](optimizations.md#o158-what-openraft-holds-of-every-nodes-floor), one more, counted from its diff after Resolved #340's workspace run,~~ ~~**3,053 tests** since [O156](optimizations.md#o156-an-integer-sort-key-priced-beside-a-padded-string)'s workloads, four more, counted from their diff after Resolved #340's workspace run,~~ ~~**3,059 tests** since [Resolved #364](resolved/dropped-client-connects-quietly.md), [O159](optimizations.md#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds) and O156's evicted arms, six more, counted by a workspace run (ws10, 2026-11-06)~~ ~~**3,076 tests** since [F132](../features/whole-partitions-in-answers.md), seventeen more, counted by a workspace run (ws11, 2026-11-06)~~ ~~**3,079 tests** since [Resolved #370](resolved/scan-partition-past-its-budget.md) and [#371](resolved/scan-page-over-dead-partitions.md), three more, counted by a workspace run (ws12, 2026-11-07, every one passing)~~ ~~**3,081 tests** since [Resolved #372](resolved/encode-cost-relearned.md) and [#374](resolved/scan-draws-held-and-waited.md), two more, counted by a workspace run (ws13, 2026-11-07, after X19, every one passing),~~ ~~**3,094 tests** since [F133](../features/bounded-records.md) and [Resolved #373](resolved/whole-record-holds.md), thirteen more and one ignored, counted by a workspace run (ws14, 2026-11-07) at 3,090, every one passing, and four from their diff after it,~~ ~~**3,100 tests** since [F134](../features/walked-records-uncopied.md) and [Resolved #376](resolved/dead-archived-bytes-counted.md), six more, counted by a workspace run (ws15, 2026-11-08), every one passing but one fixture row under load that passed again at three threads and alone ([Tests That Fail Under Load](flaky-tests.md)),~~ ~~**3,107 tests** since [F135](../features/scan-budget-floor.md), seven more, counted by a workspace run (ws16, 2026-11-08), every one passing,~~ ~~**3,121 tests** since the scans plan's *After M23, optional* box (O150, F136, F137, O152, O153, O155's figures), fourteen more, counted by a workspace run (ws17, 2026-11-08), every one passing,~~ ~~**3,130 tests** since O155's floor and [F138](../features/wal-segments-written-ahead.md), nine more, counted by a workspace run (ws18, 2026-11-08), every one passing,~~ ~~**3,128 tests** since [O152](optimizations.md#o152-a-steps-own-cpu-read-only-past-its-bound) was measured and reverted, two fewer, counted by a workspace run (ws19, 2026-11-09), every one passing,~~ ~~**3,129 tests** since [O149](optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)'s default of 40 MiB segments, one more, counted by a workspace run (ws20, 2026-11-09), every one passing,~~ ~~**3,141 tests** since [F139](../features/io-workers-off-the-shards.md)'s io_uring worker cpus, twelve more, counted by a workspace run (ws21, 2026-11-10), every one passing,~~ ~~**3,203 tests**~~ ~~**3,210 tests**~~ ~~**3,224 tests**~~ ~~**3,225 tests**~~ ~~**3,235 tests**~~ ~~**3,243 tests**~~ ~~**3,244 tests**~~ ~~**3,246 tests**~~ ~~**3,248 tests**~~ ~~**3,250 tests**~~ ~~**3,251 tests**~~ ~~**3,253 tests**~~ ~~**3,256 tests**~~ ~~**3,263 tests**~~ ~~**3,271 tests**~~ ~~**3,277 tests**~~ ~~**3,284 tests**~~ ~~**3,285 tests**~~ ~~**3,290 tests**~~ ~~**3,295 tests**~~ ~~**3,296 tests**~~ ~~**3,299 tests**~~ ~~**3,301 tests**~~ ~~**3,318 tests**~~ ~~**3,320 tests**~~ ~~**3,328 tests**~~ ~~**3,333 tests**~~ ~~**3,336 tests**~~ ~~**3,343 tests**~~ ~~**3,345 tests**~~ ~~**3,362 tests**~~ ~~**3,397 tests**~~ ~~**3,400 tests**~~ ~~**3,426 tests**~~ ~~**3,427 tests**~~ ~~**3,456 tests**~~ ~~**3,460 tests**~~ ~~**3,528 tests**~~ ~~**3,530 tests**~~ ~~**3,532 tests**~~ ~~**3,538 tests**~~ ~~**3,539 tests**~~ ~~**3,542 tests**~~ ~~**3,550 tests**~~ ~~**3,558 tests**~~ ~~**3,561 tests**~~ ~~**3,566 tests**~~ ~~**3,570 tests**~~ ~~**3,572 tests**~~ ~~**3,574 tests**~~ ~~**3,578 tests**~~ ~~**3,580 tests**~~ ~~**3,583 tests**~~ ~~**3,587 tests**~~ ~~**3,592 tests**~~ ~~**3,593 tests**~~ ~~**3,597 tests**~~ ~~**3,601 tests**~~ ~~**3,603 tests**~~ ~~**3,615 tests**~~ ~~**3,620 tests**~~ ~~**3,632 tests**~~ ~~**3,634 tests**~~ ~~**3,641 tests**~~ ~~**3,647 tests**~~ ~~**3,648 tests**~~ ~~**3,650 tests**~~ ~~**3,654 tests**~~ ~~**3,659 tests**~~ ~~**3,662 tests**~~ ~~**3,665 tests**~~ ~~**3,739 tests**~~ ~~**3,741 tests**~~ ~~**3,745 tests**~~ ~~**3,757 tests**~~ ~~**3,758 tests**~~ ~~**3,759 tests**~~ ~~**3,769 tests**~~ ~~**3,773 tests**~~ ~~**3,776 tests**~~ ~~**3,777 tests**~~ ~~**3,778 tests**~~ ~~**3,780 tests**~~ ~~**3,784 tests**~~ ~~**3,785 tests**~~ ~~**3,789 tests**~~ ~~**3,796 tests**~~ ~~**3,797 tests**~~ ~~**3,799 tests**~~ ~~**3,803 tests**~~ ~~**3,805 tests**~~ ~~**3,810 tests**~~ ~~**3,812 tests**~~ ~~**3,821 tests**~~ ~~**3,824 tests**~~ ~~**3,826 tests**~~ ~~**3,830 tests**~~ ~~**3,837 tests**~~ ~~**3,838 tests**~~ ~~**3,840 tests**~~ ~~**3,843 tests**~~ ~~**3,848 tests**~~ ~~**3,853 tests**~~ ~~**3,855 tests**~~ ~~**3,862 tests**~~ ~~**4,372 tests**~~ ~~**4,384 tests**~~ ~~**4,399 tests**~~ ~~**4,420 tests**~~ ~~**4,437 tests**~~ **4,497 tests** since shoalctl has [themes to choose from](../operations/shoalctl.md#themes) (2026-12-24), sixteen more: twelve `shoalctl` unit tests, three in its `theme.rs` and one in `settings.rs`. **Counted by adding them to the last count**: `shoalctl`'s tests and `tmdb-dataset`'s were run and the workspace's were not; ~~**4,481 tests**~~ since shoalctl takes every colour from [a theme of roles](../operations/shoalctl.md) (2026-12-24), twenty-five more: twenty-one in its new `theme.rs` and four `shoalctl` unit tests. **Counted by adding them to the last count**: `shoalctl`'s tests and `tmdb-dataset`'s were run and the workspace's were not; ~~**4,456 tests**~~ since shoalctl [resumes a session](../operations/shoalctl.md#resuming-a-session) (2026-12-24), nineteen more: twelve in its new `resume.rs`, one in `settings.rs` and six `shoalctl` unit tests. **Counted by adding them to the last count**: `shoalctl`'s tests and `tmdb-dataset`'s were run and the workspace's were not; since shoalctl [says what ended in a tab not shown](../operations/shoalctl.md#notices) (2026-12-24), seventeen more: fourteen in its new `notices.rs`, two `shoalctl` unit tests and one `shoaladm` one. **Counted by adding them to the last count**: `shoalctl`'s tests, `shoaladm`'s and `tmdb-dataset`'s were run and the workspace's were not; since shoalctl [watches a query](../operations/shoalctl.md#watching-a-query) (2026-12-24), twenty-one more: fifteen in its new `watch.rs`, one in its `scan_pages.rs` and five `shoalctl` unit tests. **Counted by adding them to the last count**: `shoalctl`'s tests and `tmdb-dataset`'s were run and the workspace's were not; since shoalctl [results side by side](../operations/shoalctl.md#results-side-by-side) (2026-12-24), fifteen more: eleven in its new `panes.rs` and four `shoalctl` unit tests. **Counted by adding them to the last count**: `shoalctl`'s tests and `tmdb-dataset`'s were run and the workspace's were not; since shoalctl [copies to the clipboard](../operations/shoalctl.md#copying-to-the-clipboard) (2026-12-24), twelve more: eight in its new `clipboard.rs`, one in its `settings.rs` and three `shoalctl` unit tests. **Counted by its workspace run**, doctests among them, where 4,380 passed and four failed, none from this change: [item 508](known-issues.md#508-a-page-of-a-scan-can-be-judged-below-a-floor-its-scan-did-not-hold-yet), [item 490](known-issues.md#490-a-write-with-a-moves-old-quorum-short-by-one-is-answered-ok-under-the-workspaces-load), [item 509](known-issues.md#509-the-guard-against-raced-receives-fails-on-an-imports-tokio-channel) and `holders_sit_beside_their_nodes`, which looks up the host titan, 65 ignored; ~~**4,372 tests**~~ since shoalctl takes [the mouse over an answer's rows](../operations/shoalctl.md#the-mouse) (2026-12-24), twenty-four more: twenty-one in its new `mouse.rs` and three `shoalctl` unit tests. **Counted by its workspace run**, doctests among them, where 4,370 passed and two failed, none from this change: [item 509](known-issues.md#509-the-guard-against-raced-receives-fails-on-an-imports-tokio-channel) and `holders_sit_beside_their_nodes`, which looks up the host titan; ~~**4,348 tests**~~ since shoalctl has [a palette](../operations/shoalctl.md#the-palette) of every action, table and saved query (2026-12-24), ten more, all in its new `palette.rs`. **Counted by its workspace run**, doctests among them, where 4,345 passed and three failed, none from this change: [item 509](known-issues.md#509-the-guard-against-raced-receives-fails-on-an-imports-tokio-channel), [item 508](known-issues.md#508-a-page-of-a-scan-can-be-judged-below-a-floor-its-scan-did-not-hold-yet) and `holders_sit_beside_their_nodes`, which looks up the host titan; ~~**4,338 tests**~~ since shoalctl draws [the cluster's figures as a tab](../operations/shoalctl.md#the-stats-tab) (2026-12-24), seven more: five in its new `stats.rs` and two `shoaladm` unit tests. **Counted by its workspace run**, doctests among them, where 4,336 passed and two failed ([item 509](known-issues.md#509-the-guard-against-raced-receives-fails-on-an-imports-tokio-channel) and one that looks up the lab's `titan`), 64 ignored. The counts from the diff since the last such run came to 4,336; ~~**4,329 tests**~~ since shoalctl has [a login and a connection that comes back](../operations/shoalctl.md#what-the-session-is-connected-to) (2026-12-24), fifteen more: seven `shoalctl` unit tests, three in its new `connection.rs`, one `shoal-client` unit test, one each in `shoal`'s `auth.rs` and `pool.rs`, and two in `tmdb-dataset`'s new `shoalctl_connection.rs`, counted from the diff and those binaries' own runs, not by a workspace run; ~~**4,314 tests**~~ since [Resolved #496](resolved/shoalctl-starts-with-no-inventory.md) (2026-12-24), three more: two in `tmdb-dataset`'s `shoalctl_scripts.rs` and one `shoalctl` unit test, counted from the diff and those crates' own runs, not by a workspace run; ~~**4,311 tests**~~ since shoalctl [says what a query cost and where it went](../operations/shoalctl.md#what-a-query-cost-and-where-it-went) (2026-12-24), fifteen more: seven in its new `route.rs`, three `shoalctl` unit tests, four `shoal-client` unit tests and one in `cluster_fixture.rs`, counted from the diff and by running each, not by a workspace run; ~~**4,296 tests**~~ since shoalctl [sets how a session reads](../operations/shoalctl.md#how-a-session-reads) (2026-12-24), fifteen more: ten in its new `session.rs`, two `shoalctl` unit tests, two in its `settings.rs` and one in `cluster_fixture.rs`, counted from the diff and by running each, not by a workspace run; ~~**4,281 tests**~~ since shoalctl [imports rows](../operations/shoalctl.md#importing-rows) (2026-12-24), fourteen more: four `shoalctl` unit tests, eight in its new `imports.rs` and two in `tmdb-dataset`'s new `shoalctl_imports.rs`, counted from the diff and those crates' own runs, not by a workspace run; ~~**4,267 tests**~~ since shoalctl [runs scripts](../operations/shoalctl.md#running-a-script) (2026-12-24), twenty-one more: eleven `shoalctl` unit tests, nine in its new `script.rs` and one in `tmdb-dataset`'s new `shoalctl_scripts.rs`, counted from the diff and those crates' own runs, not by a workspace run; ~~**4,246 tests**~~ since shoalctl [exports rows](../operations/shoalctl.md#exporting-rows) to files (2026-12-24), nineteen more: seven `shoalctl` unit tests, eight in its new `exports.rs`, one in its new `exports_memory.rs`, one in `keymap.rs` and two in `tmdb-dataset`'s new `shoalctl_exports.rs`, counted from the diff and those crates' own runs, not by a workspace run; ~~**4,227 tests**~~ since shoalctl [edits a query](../operations/shoalctl.md#editing-a-query) (2026-12-23), thirteen more: ten in its new `editor.rs`, two in `completion.rs` and one `shoalctl` unit test, counted from the diff and that crate's own run, not by a workspace run; ~~**4,214 tests**~~ since shoalctl [saves queries](../operations/shoalctl.md#saved-queries) (2026-12-23), fourteen more: ten in its new `saved.rs` and four `shoalctl` unit tests, counted from the diff and that crate's own run, not by a workspace run; ~~**4,200 tests**~~ since shoalctl [keeps the queries run](../operations/shoalctl.md#the-query-history) (2026-12-23), fifteen more and one ignored: twelve in its new `history.rs`, one in `settings.rs` and two `shoalctl` unit tests, counted from the diff and not by a workspace run; ~~**4,185 tests**~~ since shoalctl's [histogram of a column](../operations/shoalctl.md#a-columns-histogram) (2026-12-23), eight more: seven in its new `histogram.rs` and one in `drill.rs`, counted from the diff and not by a workspace run; ~~**4,177 tests**~~ since [F175](../features/grouped-aggregates.md), counts by group (2026-12-23), twenty-seven more: fourteen `shoal-proto` unit tests, one `shoal-core` unit test, seven in the new `scan_groups.rs`, one in the fixture, three in `shoalctl`'s `scan_pages.rs` and `grid.rs` and one doctest, counted from the diff and those crates' own runs, not by a workspace run; ~~**4,150 tests**~~ since shoalctl [counts from a table or a value](../operations/shoalctl.md#from-a-value-to-a-query) (2026-12-23), two more, one each in its `drill.rs` and its `sidebar.rs`, counted from the diff and that crate's own run, not by a workspace run; ~~**4,148 tests**~~ since shoalctl's sidebar says [what each table and bucket holds](../operations/shoalctl.md#what-each-table-and-bucket-holds) (2026-12-23), ten more, counted from the diff and not by a workspace run; ~~**4,138 tests**~~ since shoalctl [sums a selected column](../operations/shoalctl.md#a-selected-columns-summary) (2026-12-23), seven more, in its new `summary.rs`, counted from the diff and that crate's own run, not by a workspace run; ~~**4,131 tests**~~ since shoalctl [draws an aggregate's total as it runs](../operations/shoalctl.md#an-aggregates-running-total) (2026-12-23), five more: four in its `scan_pages.rs` and one in its `scan_view.rs`, counted from the diff and that crate's own run, not by a workspace run; ~~**4,126 tests**~~ since [Resolved #41](resolved/shql-composite-partition-key.md), a composite partition key named in SHQL (2026-12-23), three more: one each in `client_half.rs`, `composite_partition_keys.rs` and shoalctl's `drill.rs`, counted from the diff and those binaries' own runs, not by a workspace run; ~~**4,123 tests**~~ since shoalctl [asks a cell the query it implies](../operations/shoalctl.md#from-a-value-to-a-query) (2026-12-23), eight more, in its new `drill.rs`, counted from the diff and that crate's own run, not by a workspace run; ~~**4,115 tests**~~ since shoalctl [shows a row whole](../operations/shoalctl.md#a-row-shown-whole) (2026-12-23), fifteen more: thirteen in its new `detail.rs` and two unit tests in its `laid.rs`, counted from the diff and that crate's own run, not by a workspace run; ~~**4,100 tests**~~ since shoalctl [pages a scan as its end nears](../operations/shoalctl.md#paging-a-scan) (2026-12-23), ten more: three `shoalctl` unit tests in its new `progress.rs`, five in its `scan_view.rs`, and one each in `scan_pages.rs` and `keymap.rs`, counted from the diff and that crate's own run, not by a workspace run; ~~**4,090 tests**~~ since shoal-client [times a scan's page as it comes](resolved/a-pages-answer-timed-when-read.md) (2026-12-23), one more, in `shoalctl`'s new `scan_pages.rs`, counted from the diff and that binary's own run, not by a workspace run; ~~**4,089 tests**~~ since shoalctl [shows the schema in a sidebar](../operations/shoalctl.md#the-schemas-sidebar) (2026-12-23), ten more: nine in its new `sidebar.rs` and one in `tmdb-dataset`'s new `shoalctl_sidebar.rs`, counted from the diff and those crates' own runs, not by a workspace run; ~~**4,079 tests**~~ since shoalctl [deletes objects](../operations/shoalctl.md#deleting-objects) (2026-12-23), fourteen more: nine in its new `deletes.rs`, four `shoalctl` unit tests and one in `tmdb-dataset`'s new `shoalctl_deletes.rs`, counted from the diff and those crates' own runs, not by a workspace run; ~~**4,065 tests**~~ since shoalctl [uploads files](../operations/shoalctl.md#uploading-objects) (2026-12-23), nineteen more: fifteen in its new `uploads.rs`, three `shoalctl` unit tests and one in `tmdb-dataset`'s new `shoalctl_uploads.rs`, counted from the diff and those crates' own runs, not by a workspace run; ~~**4,046 tests**~~ since shoalctl [downloads objects](../operations/shoalctl.md#downloading-objects) (2026-12-23), eleven more: ten in `shoalctl`'s new `downloads.rs` and one in
`tmdb-dataset`'s new `shoalctl_downloads.rs`. **Counted from the diff and those crates' own runs, not by a workspace run**, for the reason the grid's was. ~~**4,035 tests**~~ since shoalctl [draws images](../operations/shoalctl.md#images) (2026-12-23), eighteen more: nine `shoalctl` unit tests and nine in
its `preview.rs`. **Counted from the diff and that crate's own run, not by a workspace run**, for the reason the grid's was. ~~**4,017 tests**~~ since shoalctl [previews an object](../operations/shoalctl.md#previewing-an-object) (2026-12-23), thirteen more: eight in `shoalctl`'s new `preview.rs`, four `shoalctl` unit tests and one in
`tmdb-dataset`'s new `shoalctl_preview.rs`. **Counted from the diff and those crates' own runs, not by a workspace run**, for the
reason the grid's was. ~~**4,004 tests**~~ since shoalctl [browses a bucket](../operations/shoalctl.md#browsing-a-bucket) (2026-12-23), nine more: eight in `shoalctl`'s new `buckets.rs` and one in `tmdb-dataset`'s new `shoalctl_buckets.rs`. **Counted from the diff and those
crates' own runs, not by a workspace run**. ~~**3,995 tests**~~ since [F174](../features/conditions-on-any-field.md), a condition on any field (2026-12-23), nine more: two `shoal-core` unit tests, three in `conditional_writes.rs`, one in `cluster_fixture.rs`, one in `shoalctl`'s `edits.rs` and two in `shoalctl_edits.rs`. **Counted from the diff and by running each, not by a workspace run**. ~~**3,986 tests**~~ since shoalctl [inserts and deletes rows](../operations/shoalctl.md#inserting-and-deleting-rows) (2026-12-23),
fifteen more: fourteen in its new `rows.rs` and one in `tmdb-dataset`'s `shoalctl_edits.rs`. **Counted from the diff and those
crates' own runs, not by a workspace run**, for the reason the grid's was. ~~**3,971 tests**~~ since shoalctl [edits a cell](../operations/shoalctl.md#editing-a-cell) (2026-12-23), seventeen more: two `shoal-proto` unit
tests, two `shoalctl` unit tests, eleven in its new `edits.rs` and two in `tmdb-dataset`'s new `shoalctl_edits.rs`. **Counted from
the diff and those crates' own runs, not by a workspace run**, for the reason the grid's was. ~~**3,954 tests**~~ since [F173](../features/shql-conditions.md), SHQL's conditions (2026-12-22),
seven more: one `shoal-proto` unit test, two in `client_half.rs`, one `shoalctl` unit test, one each in its `completion.rs` and
`guard.rs`, and one in `shoalctl_writes.rs`. **Counted from the diff and those crates' own runs, not by a workspace run**, for the
reason the grid's was. ~~**3,947 tests**~~ since [F172](../features/shql-writes.md), SHQL's writes (2026-12-22),
twenty-one more: eight `shoal-proto` unit tests, six in `client_half.rs`, six in `shoalctl`'s `guard.rs`, `cancel.rs` and
`completion.rs`, and one in `tmdb-dataset`'s new `shoalctl_writes.rs`. **Counted from the diff and those crates' own runs, not by
a workspace run**, for the reason the grid's was. ~~**3,926 tests**~~ since shoalctl [logs the client's events](../operations/shoalctl.md#the-log) (2026-12-22), eight more: seven in its
new `log.rs` and one in `settings.rs`. **Counted from the diff and `shoalctl`'s own run, not by a workspace run**, for the
reason the grid's was. ~~**3,918 tests**~~ since shoalctl [cancels what a tab runs](../operations/shoalctl.md#what-a-tab-is-running) (2026-12-22), seven more: six in its
new `cancel.rs` and one `shoalctl` unit test. **Counted from the diff and `shoalctl`'s own run, not by a workspace run**, for the
reason the grid's was. ~~**3,911 tests**~~ since [Resolved #24](resolved/shoalctl-panic.md)'s second half (2026-12-22), six more:
four in `shoalctl`'s new `query_task.rs` and two in its new `task_panic.rs`. **Counted from the diff and `shoalctl`'s own run, not by a
workspace run**, for the reason the grid's was. ~~**3,905 tests**~~ since shoalctl's
[guard on writes](../operations/shoalctl.md#a-session-that-may-not-write) (2026-12-22), seven more: five in its new `guard.rs`, one in
`settings.rs` and one `shoalctl` unit test. **Counted from the diff, not by a workspace run**, for the reason the grid's
was. ~~**3,898 tests**~~ since shoalctl's [settings](../operations/shoalctl.md#settings) (2026-12-22), seven more: three in its new `settings.rs`, one in `keymap.rs` and three `shoaladm` unit tests in `config`. **Counted from the diff, not by a workspace run**, for the reason the grid's was. ~~**3,891 tests**~~ since shoalctl's [keymap](../operations/shoalctl.md#keys) and [Resolved #497](resolved/closing-the-first-tab.md) (2026-12-22), twelve more, all in its new `keymap.rs`. **Counted from the diff and `shoalctl`'s own run, not by a workspace run**, for the reason the grid's was. ~~**3,879 tests**~~ since [Resolved #28](resolved/unknown-field-names-a-valid-one.md) and every column's roles and type at run time (2026-12-22), five more: three in `client_half.rs` and two in `shql.rs`. **Counted from the diff, not by a workspace run**, for the reason the grid's was. ~~**3,874 tests**~~ since shoalctl's [grid of cells](../operations/shoalctl.md#the-grid) (2026-12-22), ten more: eleven in its new `grid.rs`, and one fewer in `scan_view.rs`. **Counted from the diff and `shoalctl`'s own run, not by a workspace run**: the machine it was built on lacks the `openraft` and `base2histogram` forks. ~~**3,864 tests**~~ since [O213](../future-work/scans/deal-in-runs.md), a cluster scan's tablets dealt to lanes in runs: two more, `every_tablet_is_dealt_once_in_runs_along_its_members_next` in `shoal-proto`'s `scan_lanes` and `a_members_lane_holds_runs_of_its_slots_tablets_in_key_order` in `shoal-client`'s `scans::cluster` (the workspace run of 2026-12-17 after O213's harness commit, at `9a6c71d7`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,862 since [F171](../features/bench-get-pass-and-event-repeat.md), the bench's get pass through each member and its repeated scan event: seven more, `a_spec_naming_no_get_pass_or_repeat_keeps_its_digest` in `shoal-loadgen`'s `spec` and `a_get_pass_gets_every_described_object_through_each_endpoint` in its `objects`, `the_get_buckets_flag_names_buckets_got_before_the_arms` and `the_event_repeat_flag_repeats_the_scan_event` in `shoaladm`'s `bench::args`, and in `bench-dataset` `a_get_pass_run_gets_every_described_object_and_puts_none` and `a_get_pass_leaves_every_listed_row_resident` in `objects.rs` and `a_repeated_scan_event_lists_twice_inside_one_during_window` in `scans.rs` (the workspace run of 2026-12-17 after o190-beside-the-cell's commits, at `15039229`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,855 since [O212](optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice), a page's polls counted by their wall: two more, `a_polls_wall_counts_what_its_thread_slept` in `shoal-core`'s `step_clock` and `a_pages_polls_are_counted_by_their_wall_unless_asked` in `scan_encodes.rs` (the workspace run of 2026-12-17 at its commit, `4f88c389`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,853 since [Resolved #483](resolved/upgrade-judged-against-the-others.md), an upgrade's wait judging a restarted node against the other members: four more, `a_node_with_no_lag_of_its_own_behind_the_others_is_not_caught_up` and `the_wait_moves_on_after_two_polls_in_a_row_at_none` in `shoaladm`'s `deploy::upgrade`, and `a_judge_reads_the_node_against_the_poll_before` and `a_node_whose_groups_live_on_it_alone_is_judged_with_no_other_read` in its `cluster::catchup` (the workspace run of 2026-12-17 after its commits, at `279a82f4`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,849 since [Resolved #482](resolved/updates-judged-in-turn.md), two standalone updates of one row judged in turn: one more, `updates_of_one_row_in_flight_together_are_judged_in_turn` in `row_bound.rs` (the workspace run of 2026-12-17 at its commit, `fb02977b`, in `/optane/shoal-target`, 185 binaries, every one passing but the fixture's `permanent_quorum_loss_requires_explicit_recovery`, which passed alone after three times in three ([Tests That Fail Under Load](flaky-tests.md)), its binaries' own time 43 min; 62 ignored); 3,848 since [Resolved #481](resolved/fragment-row-held-once.md), a lone row in a fragment handed out where it lies and a fold's room that falls back past the budget: five more, `a_fold_room_falls_back_to_its_least_only_past_the_budget` and `a_fold_room_keeps_a_fragment_it_hands_out` in `shoal-core`'s `tables::walk`, `a_lone_row_in_a_fragment_past_half_the_budget_is_served` and `a_fragment_of_many_rows_past_the_budget_is_refused_by_name` in `scan_edges.rs` and `a_lone_row_in_a_fragment_is_served_on_split_pages` in `scan_pages.rs` (the workspace run of 2026-12-15 at its commit, `6becf285`, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 43 min; 62 ignored); 3,843 since [O210](optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive), a sorted partition started whole where the archive map rules its key out: three more, `fresh_sorted_partitions_walk_from_memory_once_merged` and its scan twin in `shoal`'s `tablet_walk.rs` and `a_partition_written_fresh_is_never_looked_up` in `disk_lookups.rs` (the workspace run of 2026-12-15 at O210's record commit, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 42 min; 62 ignored); 3,840 since [O209](optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets), a cluster stream's batch taken nearest in key order: two more, `a_streams_page_takes_its_lanes_tablets_nearest_in_key` and `a_stream_left_with_nothing_of_its_own_takes_from_the_back_of_another_lane` in `shoal-client`'s `scans::cluster` (the workspace run of 2026-12-15 at O209's record commit, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 42 min; 62 ignored); 3,838 since [O208](optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device), a device's scan byte ceiling by what the kernel says of its disk: one more, `a_devices_ceiling_follows_what_the_kernel_says_of_it` in `shoal-core`'s `scans` (the workspace run of 2026-12-14 at O208's commit, in `/optane/shoal-target`, 185 binaries, every one passing, its binaries' own time 42 min; 62 ignored); 3,837 since [O207](optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row), a filter of many values looked up: seven more, O207's six, `a_lookup_holds_what_a_line_search_holds` and `a_lookup_is_built_only_past_its_cut_over` in `shoal-proto`'s `filters`, `filter_lookups.rs`'s three (a new binary) and `a_condition_of_thousands_of_values_judges_its_row` in `conditional_writes.rs`, and [O206](optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part)'s `a_bodys_small_roots_are_laid_and_their_copies_kept` in `shoal-core`'s `tables::walk::body`, not counted with it (the workspace run of 2026-12-14 before O207's commit, its tree the commit's, in `/optane/shoal-target`, every one passing, its binaries' own time 42 min; 62 ignored, `what_a_lookup_costs` the one more); 3,830 since [O205](optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions), a capture step encoding its small tablets' planned partitions: four more, `small_resident_tablets_are_encoded_in_their_capture_step` and `a_capture_steps_encodes_give_their_draws_back` in `scan_pages.rs`, and `a_capture_steps_encodes_take_each_partition_whole_or_leave_it` and `a_warmed_run_of_encoded_tablets_takes_kept_deques` in `shoal-core`'s `tables::walk` (the workspace run of 2026-12-14 after its commit, `4c19c07c`, in `/optane/shoal-target`, every one passing, its binaries' own time 42 min; 61 ignored); 3,826 since [O204](optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer), a count's walk sized by its work: two more, `a_counts_walk_is_sized_by_its_work` in `scan_aggregates.rs` and `a_counts_walk_is_sized_by_its_work_and_draws_its_answer` in `shoal-core`'s `shard::scan` (the workspace run of 2026-12-14 after its commit, `5fad1501` with its measurement's harness, in `/optane/shoal-target`, every one passing, its binaries' own time 42 min; 61 ignored); 3,824 since [Resolved #479, #493](resolved/aggregate-pages-read-on-to-their-work.md), an aggregate's page read on past a walk full of its answer bound to its work and a filtered page cut inside a partition labelled by the bound that sized its walk: three more, `an_aggregates_page_reads_on_past_its_answer_bound` and `an_aggregate_reads_on_inside_a_partition_it_cut` in `scan_aggregates.rs` and `a_filtered_page_cut_inside_a_partition_ends_by_its_bound` in `scan_rows.rs` (the workspace run of 2026-12-14 before its commit, `54e87946` with its change, in `/optane/shoal-target`, every one passing, in 48 min; 61 ignored); 3,821 since [O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot), a sorted partition's live rows kept in its index slot: nine more, `a_page_keeps_its_chains_rows_in_wide_slots` in `index/page.rs`, `a_map_counts_rows_only_once_its_gate_allows`, `a_logged_counted_chain_is_pinned`, `an_older_reader_stops_at_a_counted_intent` and `a_counted_chain_is_replayed_gathered_and_saved_with_its_rows` in `fs/map.rs`, `an_archived_sorted_partition_counted_from_its_entry_is_never_read` in `walk/reads.rs`, `a_cluster_counts_rows_only_once_its_wire_is_activated` in `bounded_records.rs`, `a_pass_counts_a_chain_it_folds` in `piece_merges.rs` and `a_count_of_archived_sorted_rows_reads_no_record` in `scan_aggregates.rs` (the workspace run of 2026-12-13 before its commit, `4fe0ac2c` with its change, in `/optane/shoal-target`, every one passing, in 47 min; `shoal-core`'s unit tests 911 after); 3,812 since [Resolved #478](resolved/cluster-requires-authentication.md), a cluster member that requires no authentication refused by name where the cluster requires it: two more, `a_member_requiring_no_authentication_is_refused_by_name` in `cluster_fixture.rs` and `a_member_requiring_no_authentication_is_refused_where_the_cluster_requires_it` in `control/types.rs` (the workspace run of 2026-12-13 before its commit, `afaeefd5` with its change, in `/optane/shoal-target`, every one passing, in 46 min; `shoal-core`'s unit tests 905 after); 3,810 since [O202](optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps), an encode step's copies from room its shard keeps: five more, `a_warmed_step_copies_into_kept_room` in `tables/walk.rs`, `a_copy_is_kept_by_its_thread_within_its_bounds`, `a_copys_class_holds_it_with_a_quarter_to_spare` and `a_value_serialized_into_kept_room_is_its_to_bytes` in `tables/walk/serializer.rs`, and `a_step_copys_record_hands_its_bytes_out_whole` in `tables/partitions.rs` (the workspace run of 2026-12-13 before its commit, `a91797d6` with its change, in `/optane/shoal-target`, every one passing, in 47 min, 3,809 there, the step's allocation test then renamed rather than kept beside the new one; `shoal-core`'s unit tests 904 after); 3,805 since [Resolved #475](resolved/restarted-member-judged-by-its-last-run.md), a restarted member judged by its own run: two more, `a_restarted_member_is_not_called_down_for_its_last_runs_silence` in `cluster_fixture.rs` and `a_newer_run_is_not_judged_by_an_older_runs_silence` in `control/detector.rs` (the workspace run of 2026-12-13 before its commit, `11bd6887` with its change, in `/optane/shoal-target`, I475, every one passing, in 47 min); 3,803 since [O201](optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call), a get's merge of a partition in pieces decoded in the loader's task: four more, the new binary `piece_merges.rs` (2) and two in `tables/partitions.rs` (the workspace run of 2026-12-13 at `58e0d2a6` in `/optane/shoal-target`, O201, every one passing); 3,799 unchanged by [Resolved #473](resolved/floor-read-back-bound.md), whose row judges a read-back past the floor by the eviction list it leaves (the workspace run of 2026-12-12 before its commit, `8cb6ec87` with its change, in `/optane/shoal-target`, I473, every one passing, item 473's row among them, in 46 min); 3,799 since [Resolved #472](resolved/timings-placed-off-pinned-cores.md), every in-process timing placed off pinned cores: two more, the new binary `timing_placement.rs` (the workspace run of 2026-12-12 at `a99a4338` in `/optane/shoal-target`, I472, 3,798 passing and one failing: item 473's row, on [Tests That Fail Under Load](flaky-tests.md)); 3,797 since [item 471](known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)'s attribution, a page's long polls recorded by their parts: one more in `scan_encodes.rs`, `a_long_polls_parts_are_recorded` (the workspace run of 2026-12-12 at `9c73943a` in `/optane/shoal-target`, I471, 3,795 passing and two failing: item 473's row and item 490's, its second run, on [Tests That Fail Under Load](flaky-tests.md)); 3,796 since [O200](optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step), a sealed segment's hand-off found in steps: seven more, six in `shoal-core`, `a_segments_frames_found_in_steps_are_those_found_whole` and `a_segments_walk_stops_at_its_last_entry` in `wal` and four in `shard::handoff`, and one in `cluster_fixture.rs`, `a_segment_handed_in_steps_reaches_its_compactors_whole` (the workspace run of 2026-12-12 at `77e4834c` in `/optane/shoal-target`, O200, 3,793 passing and three failing: item 473's row, item 475's, failing alone before O200 too, and item 490's, filed from it, on [Tests That Fail Under Load](flaky-tests.md)); 3,789 since [O199](optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop), a tick's replication report built in place and in steps: four more, three in `shoal-core`, `a_groups_usage_summed_in_place_equals_the_copys` and `a_maps_usage_version_moves_with_every_change_and_is_its_own` in `fs::map` and `the_delta_heap_kept_by_every_change_equals_a_pass` in `fs::index`, and one in `cluster_fixture.rs`, `a_replication_view_holds_each_shards_own_groups` (the workspace run of 2026-12-12 at `c866ad9d` in `/optane/shoal-target`, O199, 3,788 passing and item 473's row failing, on [Tests That Fail Under Load](flaky-tests.md)); 3,785 since [Resolved #469](resolved/stalled-copies-asked-in-turn.md), a leader asking for its stalled copies' repairs in turn: one more in `cluster_fixture.rs`, `stalled_copies_of_two_groups_one_node_leads_are_repaired_together` (the workspace run of 2026-12-12 before its commit in `/optane/shoal-target`, I469, 3,784 passing and item 473's row failing, on [Tests That Fail Under Load](flaky-tests.md)); 3,784 since [Resolved #468](resolved/ordered-index-steps-by-their-cost.md), an ordered page's index steps sized by their cost: four more, three in `shoal-core`, `a_ranges_merge_positions_each_page_once` and `an_index_steps_key_cost_is_learned_a_quarter_at_a_time` in `order_index` and `a_step_teaches_a_keys_cost_over_all_its_holds` in `shard::scan`, and one in `ordered_steps.rs`, `an_index_steps_entries_follow_what_a_key_has_cost` (the workspace run of 2026-12-11 at `43f82639` in `/optane/shoal-target`, I468, 3,783 passing and item 473's row failing, on [Tests That Fail Under Load](flaky-tests.md)); 3,780 since [Resolved #467](resolved/scan-cost-taught-by-device-wakes.md), a device's wakes no longer teaching its scan cost: two more in `shoal-core`'s `scans.rs`, `a_read_that_wakes_its_device_teaches_it_nothing` and `a_wake_holds_the_reads_placed_during_it_and_no_more` (the workspace run of 2026-12-11 at its commit in `/optane/shoal-target`, I467, 3,778 passing and two failing, item 473's and `scan_encodes`' `a_step_is_counted_by_its_kind_with_its_own_cpu`, on [Tests That Fail Under Load](flaky-tests.md)); 3,778 since [Resolved #464](resolved/cut-member-holds-forced-purge.md)'s row, and as many since [Resolved #465](resolved/polled-reads-through-device-mapper.md), whose test is in the glommio fork (the workspace run of 2026-12-11 before its commit in `/optane/shoal-target`, 3,777 passing and one failing, item 473's, on [Tests That Fail Under Load](flaky-tests.md)), and as many since [Resolved #466](resolved/setup-writes-asked-again.md), which asks three rows' setup writes again and adds no test (three workspace runs of 2026-12-11 before its commit in `/optane/shoal-target`, I466a to I466c, item 466's rows passing in each; item 473's failing in each and item 485's in the third, on [Tests That Fail Under Load](flaky-tests.md)). #464's row was one more in `shoal-core`'s `replication::network`, `a_failing_members_appends_are_tried_every_heartbeat_while_forced` (counted from the workspace run of 2026-12-10 before its commit in `/optane/shoal-target`, 3,777 passing and one failing, item 473's, on [Tests That Fail Under Load](flaky-tests.md)); 3,777 since [Resolved #459](resolved/unreported-member-never-judged.md)'s row: one more in `cluster_fixture.rs`, `a_member_that_never_reported_is_called_down` (counted from the workspace run of 2026-12-10 before its commit in `/optane/shoal-target`, 3,774 passing and three failing, each on [Tests That Fail Under Load](flaky-tests.md)); 3,776 since [O198](optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)'s place queue: one fewer `shoal-core` unit test, `server::scan_shares`'s eight model rows of `admit` become seven of the queue's, and three more in `scans.rs`, the queue's rows (counted from the workspace run of 2026-12-10 at `92bf6b5e` in `/optane/shoal-target`, 3,773 passing and three failing, each on [Tests That Fail Under Load](flaky-tests.md)); ~~**3,774 tests**~~ since [O194](optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)'s allocator setting: one more `shoaladm` unit test, `deploy::unit`'s `every_unit_collects_its_allocators_heap_at_its_ceiling` (counted from the workspace run of 2026-12-09 at `c0f9742c` in `/optane/shoal-target`, 3,769 passing and five failing, each on [Tests That Fail Under Load](flaky-tests.md)); 3,773 since [O193](optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)'s merge rule and [Resolved #484](resolved/order-index-page-reads-counted.md): four more `shoal-core` unit tests, `order_index`'s `an_indexs_range_reads_are_counted_in_its_figures` (item 484), `a_stretch_above_the_oldest_run_is_taken_into_it` and `a_merge_into_the_oldest_under_a_commit_strands_nothing`, and `merge`'s `a_bounded_index_holds_its_runs_by_its_oldest`, beside `order_runs.rs`'s ignored `what_an_index_of_many_commits_costs` (counted from the workspace run of 2026-12-08 at `7d6a2cd3` in `/optane/shoal-target`, 3,767 passing and six failing, each on [Tests That Fail Under Load](flaky-tests.md)); 3,769 since [Resolved #453](resolved/key-named-for-every-table.md)'s names: ten more, `key_collisions.rs`'s four (its pair's search ignored), three `cluster_fixture.rs` rows (`an_undeclared_tables_copies_refuse_a_colliding_key_at_apply`, `below_wire_26_writes_log_plain_and_reads_hold_to_names`, `a_forward_crosses_only_between_named_builds`), and three unit tests, `shoal-client`'s `a_colliding_key_starts_a_step_of_its_own`, `shoal-proto`'s `every_time_type_is_an_ordered_key_as_its_parts` and `shoal-core`'s `a_named_inserts_row_is_read_as_a_plain_ones` (counted from the workspace run of 2026-12-08 in `/optane/shoal-target`, 3,764 passing and five failing, each on [Tests That Fail Under Load](flaky-tests.md)); 3,759 since [Resolved #428](resolved/slim-scan-figures.md)'s `bench slim --drop-scans`: one more `shoaladm` unit test, `bench::store`'s `slim_drops_scan_figures_when_asked` (counted by adding it to the run before, since nothing outside `shoaladm`'s slim changed and no workspace run was taken); 3,758 since [O192](optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)'s merge queue: one more `shoal` integration test, `merge_holds.rs`'s `a_merge_ends_its_polls_at_its_goal`, beside its ignored `what_a_merge_holds` (counted from the workspace run of 2026-12-07 in `/optane/shoal-target`, three binaries of which aborted at their executor's end and were counted from their reruns); 3,757 since [O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)'s reading on: seven more `shoal-core` unit tests (`a_permit_split_keeps_the_budgets_use` in `budget`, and in `tables::walk::reads` a wave reading on only through its runs' tails, a kept record taken only where its view names it, a refused record read on never kept, a wave with no room reading its own runs alone, a walk ending at its bounds leaving its kept records, and kept records' permits covering exactly their bytes), one more `shoal-proto` (`what_pages_read_on_and_kept_is_their_shards_summed`), three more in `listings.rs` beside its ignored measurement `what_a_scattered_listing_reads`, and one more in `scan_aggregates.rs` (`tablets_taken_ahead_take_what_their_page_kept`), counted by its workspace run of 2026-12-06 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, four failing, items 459's, 460's, 466's and 477's, as [flaky-tests.md](flaky-tests.md) records; before it **3,745** since [item 432](known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable)'s instruments, every start refused for want of a control leader carrying every node's control metrics: three more `shoal-core` unit tests in `control::elections` (a standing changes with its term and never its log, answer times keep the slowest and count the late, and an answer past its asker's budget is late) and one more fixture row (`an_initialization_without_a_leader_names_every_nodes_control_metrics`), counted by its workspace run of 2026-12-06 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, five failing, items 459's, 460's and 466's, as [flaky-tests.md](flaky-tests.md) records; before it **3,741** since [O190](optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page), a listing's recently read row captured as its fields: one more `buckets.rs` test (an archived row's fields are its loaded row's) and one more in `listings.rs` (a row each read since two restarts is listed as its fields), counted by its workspace run of 2026-12-06 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, two failing, item 460's and item 464's, as [flaky-tests.md](flaky-tests.md) records; before it **3,739** since [Resolved #431](resolved/scanned-keys-held-to-their-page.md), every key a client's reader hands out held to what its page asked and every listed entry to its row: four more `shoal-proto` unit tests (a page of rows, of partitions and an ordered page each holding a key outside what it asked, and an entry under a row its path does not key) with the search `find_two_colliding_paths` ignored, and one more in `listings.rs` (a node keying a path wrongly has its listing refused), counted by its workspace run of 2026-12-05 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, which failed three known rows of items 460, 464 and 466 ([the run](flaky-tests.md)); ~~**3,734 tests**~~ since [Resolved #422](resolved/admin-refusal-names-no-admins.md), every admin refusal naming who asked and never the admins: one more `shoal-core` unit test in `authorize` (the refusal `not_an_admin` builds), the three fixture rows it changed asserting on their refusals; ~~**3,733 tests**~~ since [Resolved #416](resolved/member-lookups-retried.md), a member whose address failed to resolve once tried again after a backoff and every lookup of a member's address bounded: four more `shoal-client` unit tests in `routing` (a failed build tried again after its backoff, a lookup that never answers given up, a home whose name failed resolved again, and the backoff's doubling to its cap), counted by its workspace run in `/optane/shoal-target` before its commit (2026-12-05, 3,730 passing and 3 failing, every failure on [Flaky tests](flaky-tests.md)'s I416 row); ~~**3,729 tests**~~ since [O189](optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows), a scan page's merge moving and allocating less a partition, and its map's view stepped with no await while its page is held: four more, `shoal-proto`'s unit binary one (a part's polls and own cpu counted apart) and `shoal-core`'s three (a partition's fit to its page judged by reference, a held answer taken as its step would take it, and a view stepped with no await handing out what the awaited one does), and one ignored measurement in `scan_cpu.rs` (`what_a_merge_costs`), counted by its workspace run in `/optane/shoal-target` at `8b59b73d` (2026-12-05, 3,725 passing and 4 failing, every failure on [Flaky tests](flaky-tests.md)'s O189 row); ~~**3,725 tests**~~ since [Resolved #209, #379](resolved/bench-catch-up-on-the-victim.md), a bench's restarted node judged on itself against the other members' copies: eight more `shoaladm` unit tests, seven in `cluster::catchup` (behind by the gap to the others' commit, caught up once it applied it, the survivors' lag of none beside the node 50,000 behind, a group missing or starting or not up unjudged, an installing copy behind, a group no other copy answered unjudged, and one on the node alone judged by its own commit) and one in `deploy::ops` (the admin login never printing its password), counted by its workspace run in `/optane/shoal-target` (2026-12-05, 3,718 passing and 7 failing, every failure on [Flaky tests](flaky-tests.md)'s I379 row); ~~**3,717 tests**~~ since [Resolved #378](resolved/update-row-bound.md), an update held to its node's row bound and a cluster's members to one frame: eight more, `shoal-proto`'s unit binary one (a row's measure at least its archive and the same whatever its hash map's order), `shoal-core`'s two (an update held to its bound by the row it leaves, a peer naming another frame refused at either end), `row_bound.rs` three and one ignored measurement (a standalone update past the bound refused and its row served after a restart, a conditional one, and a cluster's only past wire 25), and `cluster_fixture.rs` two (refused on every copy of three, and a member naming another frame keeping no link), counted by its workspace run of 2026-12-04 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped, which failed eight: three defects of the change, fixed before its follow-up commit, and the five known rows of items 458, 459, 460 and 466 ([the run](flaky-tests.md)); 3,709 since [Resolved #377](resolved/resident-row-held-once.md), a resident or overlaid row past a step's bytes handed out where it lies and every part let go as its fold passes it: eight more, two `shoal-core` unit tests (a row past a piece's bytes taken alone, and a fold's room giving each part back and keeping what it hands out), four rows of `scan_edges.rs` (a resident, an overlaid and an unsorted row past half the budget served, and a resident partition past half it) and one ignored measurement, and a row each of `scan_pages.rs` and `bounded_records.rs`, counted by its workspace run of 2026-12-04 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail, none of them I377's: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart`, failing alone after; item 464's `retention_and_recovery_memory_are_bounded`, passing alone after; and item 466's two snapshot rows, passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,701 tests**~~ since [O188](optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond), an encode step's partitions written into buffers reserved at their size and a loaded unsorted row held to a filtered or projected page's spec on the loop: eight more, five `shoal-core` unit tests (a step's serializer writing `to_bytes`'s bytes and allocating once a value, a step allocating once a row, and a sorted piece written where its rows lie being its copy's bytes and ending at its deadline) and `scan_loop_spec.rs`'s three, counted by its workspace run of 2026-12-04 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Four fail, none of them O188's: item 460, which fails on any target directory not named `target`; item 459's two rows, `maintenance_suspends_automatic_removal` passing alone after and `removal_grace_survives_control_leader_restart` failing alone after; and item 466's `snapshot_install_is_atomic_at_every_crash_point`, passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,693 tests**~~ since [O187](optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages), a cluster scan's stream asking as many tablets as its pages read: three more `shoal-client` unit tests in `scans::cluster` (a page's ask counting the tablets it took from another member's lane, a faster member reading the tail rather than waiting on whole batches, and a stream asking twice the tablets its last page read into), counted by its workspace run of 2026-12-03 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Three fail, none of them O187's: item 460, which fails on any target directory not named `target`; item 459's `maintenance_suspends_automatic_removal` and item 466's `snapshot_install_is_atomic_at_every_crash_point`, each passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,690 tests**~~ since [O177](optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page), a chunk of rows and a row read in partitions copied once and shoalctl's scan view kept to 10,000 rows, with [Resolved #480](resolved/long-views-scroll-to-their-end.md): six more, two `shoal-core` unit tests in `tables::walk::rows` (a chunk's root an owned answer's bytes, and a warmed chunk's one allocation), `scan_copies`'s allocations a row in partitions against rows, a binary of its own for its counting allocator, and three `shoalctl` integration tests in `scan_view`, a new binary (a view past 65,535 lines scrolled to its end, a scan's view drawn as before, a long scroll drawing each row once), counted by its workspace run of 2026-12-03 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail, none of them O177's: item 460, which fails on any target directory not named `target`; item 459's `maintenance_suspends_automatic_removal`, failing alone after, as item 459 says it does with its storage on the Optane; and item 459's `removal_grace_survives_control_leader_restart`, item 466's `snapshot_install_is_atomic_at_every_crash_point` and item 458's `a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is`, each passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,684 tests**~~ since [O176](optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet), a scan's spec read once a page and sent uncopied: five more, `scan_rows`'s, `scan_aggregates`'s and `ordered_pages`'s count of the specs a page reads, and two `shoal-proto` unit tests in `protocol::scan::frame_tests`, a page's spec its frame's last part and a slice of the body a node read, counted by its workspace run of 2026-12-03 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Three fail, none of them O176's: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart` and item 458's `a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is`, each passing alone after ([flaky tests](flaky-tests.md)); since ~~**3,679 tests**~~ since [O175](optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part), a body's range with no allocation a partition, cut into frames in linear time: three more, `shoal-core` unit tests, `tables::walk::body`'s two (a range's allocations, and its bytes and draw) and `objects::range`'s cursor, counted by its workspace run of 2026-12-03 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Three fail, none of them O175's: item 460, which fails on any target directory not named `target`; item 459's `maintenance_suspends_automatic_removal` and item 466's `snapshot_duplicates_and_resume_are_safe`, each passing alone after ([flaky tests](flaky-tests.md)); ~~**3,676 tests**~~ since [O174](optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything), a page's small tablets captured several to a step: seven more, `scan_pages`'s three and `scan_frames`'s one, and three `shoal-core` unit tests, `shard::walk`'s check of a capture taken ahead, `tables::walk`'s warmed run and `tables::walk::reads`'s lowered page, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Four fail, none of them O174's: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart`, failing alone after; item 458's rotation row, passing alone after; and `an_ended_pages_resident_deque_is_kept_within_its_bounds`, which read the one kept deque pool O174 split in two, its test rewritten for both and passing ([flaky tests](flaky-tests.md)); ~~**3,669 tests**~~ since [O173](optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it), each record a page reads validated once: four more, `scan_pages`'s two and two `shoal-core` unit tests in `tables::partitions`, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Four fail, none walking a scan's page: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart`, failing alone after; item 458's rotation row, passing alone after; and `a_move_asked_again_rebuilds_its_learner_from_nothing`, passing alone after ([flaky tests](flaky-tests.md)); 3,665 since [O186](optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions), an aggregate's walk past `WALK_MAX_LIMIT`: three more, `scan_aggregates`'s one, new, and two `shoal-core` unit tests, `tables::walk`'s capture and `shard::walk`'s limit, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail, none walking an aggregate's page: item 460, which fails on any target directory not named `target`; item 459's two rows, each failing alone after; item 458's `a_rotation_whose_fdatasync_fails_fails_the_log_where_it_is`, passing alone after; and item 466's `snapshot_install_is_atomic_at_every_crash_point`, passing alone after ([flaky tests](flaky-tests.md)); 3,662 since [O185](optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows), a count of an unsorted table's archived partitions from their index entries: three more, `scan_aggregates`'s one, new, and `walk::reads`'s two, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Five fail, none reading a count: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart` and item 466's `snapshot_duplicates_and_resume_are_safe`, each failing alone after; item 464's `retention_and_recovery_memory_are_bounded`, failing alone once after and passing once; and item 466's `snapshot_install_is_atomic_at_every_crash_point`, passing alone after ([flaky tests](flaky-tests.md)); 3,659 since [O184](optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy), a count's resident partitions counted at their capture: five more, `scan_aggregates`'s two, new, and `walk::reads`'s three, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Two fail: item 460, which fails on any target directory not named `target`; and `snapshot_install_is_atomic_at_every_crash_point`, item 466's, passing alone after ([flaky tests](flaky-tests.md)); 3,654 since [O183](optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs), a page in rows shed at a chunk keeping every partition that ended inside its chunks: four more, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. They are `rows_page_sheds`'s two, new, and `walk::rows`'s two. Six fail: item 460, which fails on any target directory not named `target`; item 459's `removal_grace_survives_control_leader_restart` and item 464's row, each failing alone after on the Optane; item 466's two rows, each failing alone once after and passing alone twice there; and `a_move_asked_again_rebuilds_its_learner_from_nothing`, passing alone after ([flaky tests](flaky-tests.md)); 3,650 since [Resolved #421](resolved/users-require-authentication.md), users named without requiring authentication refusing the start: two more, counted by its workspace run of 2026-12-02 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. They are `authorization`'s `users_without_authentication_required_refuse_the_start` and `conf`'s `users_without_required_are_refused`. Five fail: item 460, which fails on any target directory not named `target`; item 459's two rows, `maintenance_suspends_automatic_removal` failing alone after on the Optane and `removal_grace_survives_control_leader_restart` passing alone after there; item 464's row, failing alone after on the Optane; and `snapshot_install_is_atomic_at_every_crash_point`, item 466's, passing alone after ([flaky tests](flaky-tests.md)); 3,648 since [Resolved #457](resolved/test-disk-that-names-no-cache.md), a test's disk that names no write cache: one more, counted by its workspace run of 2026-12-01 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. It is the probe's `an_override_can_say_the_kernel_names_no_cache`. Four fail: item 460, failing alone on the Optane; item 459's row, failing alone after there; and item 464's row and item 466's `snapshot_duplicates_and_resume_are_safe`, the two passing alone after ([flaky tests](flaky-tests.md)); 3,647 since [Resolved #456](resolved/apply-batch-held-to-its-bound.md), a disk's batch of applies issued in parts and held to its bound: two more, counted by its workspace run of 2026-12-01 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. They are `device_store.rs`'s `a_disks_batch_after_cheap_applies_holds_its_bound` and the `applier` unit tests, one replaced by two. Seven fail: items 457 and 460, failing alone on the Optane; item 458's row; and item 464's row, item 466's two and `a_move_asked_again_rebuilds_its_learner_from_nothing`, the four passing alone after ([flaky tests](flaky-tests.md)); 3,645 since [O182](optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard), a client's scan asking one page at a time of each executor by default: one more, counted by its workspace run of 2026-12-01 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. It is `scans.rs`'s `a_scan_asks_one_page_at_a_time_of_each_executor_by_default`. Six fail: items 456, 457 and 460, failing alone on the Optane; item 458's row, failing alone after; and item 459's and item 464's rows, each passing alone after ([flaky tests](flaky-tests.md)); 3,644 since [O181](optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss), a scan's walk reading its map ahead only through its own request's tablets: three more, counted by its workspace run of 2026-11-30 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. One is in `shoal-core`'s unit binary (`storage::fs::index::tests::a_walks_read_ahead_reads_only_its_own_tablets_pages`) and two in `tablet_walk.rs`. Six fail: items 456, 457 and 460, failing alone on the Optane; item 464's row, failing alone after; and item 459's and item 466's rows, each passing alone after ([flaky tests](flaky-tests.md)); 3,641 since [O172](optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page), a page cut inside a partition under an overlay reading a window of its archive and only the fragments that meet it: seven more, counted by its workspace run of 2026-11-30 in `/optane/shoal-target` with `--no-fail-fast`, europa's tmdb node stopped. Three are in `shoal-core`'s unit binary (`tables::walk::split_tests`, two, and `storage::fs::map::fragment_span_tests`) and four in `scan_pages.rs`, two of them [item 476](resolved/overlay-judged-with-its-archive.md)'s. Seven fail: items 456, 457 and 460 and both of item 459's rows, each failing alone after on the Optane; and `snapshot_install_is_atomic_at_every_crash_point`, item 466's, and `a_scan_at_one_never_shows_an_uncommitted_write`, filed as item 477, each passing alone after ([flaky tests](flaky-tests.md)); 3,634 since [O168](optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made), a fold over fragments giving each record back as it passes it: two more, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped. One is in `shoal-core`'s unit binary (`tables::walk::draws_tests::a_fold_room_gives_each_record_back_as_it_passes_it`) and one in `scan_edges.rs` (`a_partition_with_a_fragment_over_it_is_held_about_once`), beside a new ignored measurement there. Six fail, each failing alone after on the Optane: items 456, 457 and 460; item 473's `a_node_past_its_floor_holds_its_rows_to_a_reserve`; item 459's other row, `removal_grace_survives_control_leader_restart`; and item 464's `retention_and_recovery_memory_are_bounded` ([flaky tests](flaky-tests.md)); 3,632 since [O167](optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole), a merge rewriting only the pieces its batch lands in: twelve more, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped. Six are in `shoal-core`'s unit binary (four in `storage::fs::pieces::tests`, `partitions::tests::a_batch_applied_piece_by_piece_leaves_what_it_leaves_whole` and `partitions::tests::a_records_first_key_and_a_cut_at_keys_agree_with_its_rows`) and six in `bounded_records.rs`, beside a new path of `page_holds.rs`'s ignored timing. Seven fail: items 456, 457, 458 and 460, alone on the Optane as before; item 473's `a_node_past_its_floor_holds_its_rows_to_a_reserve`, as in O166's run; `removal_grace_survives_control_leader_restart`, item 459's other row, failing alone after on the Optane; and `snapshot_duplicates_and_resume_are_safe`, item 466's, failing alone after in 2 of 5 ([flaky tests](flaky-tests.md)); 3,620 since [O166](optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record), a snapshot carrying a partition in pieces as its records: five more, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped. Two are in `shoal-core`'s unit binary (`replication::snapshot::tests::a_version_4_file_reads_a_partitions_pieces_together`, `partitions::tests::a_partitions_pieces_are_judged_by_their_order`) and three in `bounded_records.rs`, beside a new path of `page_holds.rs`'s ignored timing. Nine fail: items 456, 457 and 460, alone on the Optane as before; item 464's `retention_and_recovery_memory_are_bounded` and item 473's `a_node_past_its_floor_holds_its_rows_to_a_reserve`, as in O165's run; item 459's `maintenance_suspends_automatic_removal`; `a_move_asked_again_rebuilds_its_learner_from_nothing`, its second, a setup write refused `NotLeader`, item 466's kind; `a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired`, a wait run out; and `a_scrub_refused_for_now_judges_its_group_again`, an outcome, filed as item 475. The last four passed alone after ([flaky tests](flaky-tests.md)); 3,615 since [O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call), a get's pieces checked in the loader's task: twelve more, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped. Three are O165's, one in `shoal-core`'s unit binary (`partitions::tests::a_checked_record_becomes_an_archive_only_of_its_own_type`), one in `bounded_records.rs` and one in a new binary, `piece_checks.rs`; nine are [O164](optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)'s and [Resolved #474](resolved/pieces-folded-in-one-pass.md)'s, which neither counted: seven in `shoal-core`'s unit binary and two in `bounded_records.rs`. Seven fail: items 456, 457 and 460, alone on the Optane as before; item 459's `removal_grace_survives_control_leader_restart` and item 464's `retention_and_recovery_memory_are_bounded`, each failing alone after in some runs; item 473's `a_node_past_its_floor_holds_its_rows_to_a_reserve`, failing alone after on O165's tree and the tree before it; and `queries_before_the_proof_are_refused` (`auth.rs`), the test's own race, passing alone after ([flaky tests](flaky-tests.md)); 3,603 since [Resolved #375](resolved/page-hold-was-a-shared-cpu.md), a page's polls off its loop counted by the wall: two more, one in `shoal-proto`'s unit binary (`stats::tests::a_pages_long_polls_are_counted_by_the_wall`) and one in `scan_encodes.rs`, with the ignored timing moved from `bounded_records.rs` to a new binary, `page_holds.rs`, counted by its workspace run of 2026-11-29 in `/optane/shoal-target`, europa's tmdb node stopped, where five fail: items 456, 457 and 460, alone on the Optane as before, item 459's `removal_grace_survives_control_leader_restart`, failing alone after, and `a_node_past_its_floor_holds_its_rows_to_a_reserve`, passing alone after and filed as [item 473](known-issues.md#473-rows-read-back-past-a-nodes-floor-under-the-workspaces-load-are-evicted-past-the-rows-bound); 3,601 since [O163](optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused), a partition its scan budget cannot hold refused after its first encode step: four more, one in `shoal-core`'s unit binary (`tables::walk::draws_tests`) and three in `scan_edges.rs` beside its ignored timing, counted by its workspace run of 2026-11-28 in `/optane/shoal-target`, europa's tmdb node stopped, where six fail: items 456, 457, 458 and 460, alone on the Optane as before, and both of item 466's snapshot rows, passing alone together after in 37.4 s; 3,597 since [Resolved #368, #470](resolved/archived-map-counts.md), every archived map's count held by rkyv 0.8.18's own check: four more, two in `shoal-proto`'s unit binary (`shared::traits`) and two in a new binary, `shoal/tests/archived_maps.rs`, counted by its workspace run of 2026-11-28 in `/optane/shoal-target`, europa's tmdb node stopped, where six fail: items 456, 457 and 460 and both of item 459's rows, alone on the Optane as before, and `snapshot_install_is_atomic_at_every_crash_point`, item 466's, passing alone after in 36.7 s; 3,593 since [Resolved #366](resolved/wire-comments-and-answer-head.md), both object frames' heads pinned by their bytes: one more, in `shoal-proto`'s unit binary (`protocol::object`), run with its crate on 2026-11-28, with every feature on as a workspace run builds it (483), with no workspace run taken, as decided with the user; 3,592 since [Resolved #365](resolved/projection-without-its-partition-key.md), a projection that leaves its table's partition key out: five more, two in `persistent_unsorted_table.rs` and three in `persistent_sorted_table.rs`, run on their own on 2026-11-28 beside every binary whose schema holds a projection, with no workspace run taken, as decided with the user; 3,587 since [Resolved #363](resolved/lost-archive-repaired.md), a copy that lost an archive repaired from its peers: four more, two in `shoal-core`'s `storage::fs::tests` and two in `cluster_fixture.rs`, three of them counted by the workspace run of 2026-11-28 in `/optane/shoal-target` at six threads (3,582 passing, 4 failing, 42 ignored), whose failures are items 456, 457 and 460 and `removal_grace_survives_control_leader_restart`, filed with item 459, and the fourth, `a_cut_never_takes_an_archive_a_pass_removed_for_a_loss`, written after the run's build and run on its own; 3,583 since [F170](../features/bench-offered-rate.md), a table arm offered at a rate: three more, one in `shoal-loadgen`'s `spec`, one in `shoaladm`'s `bench::args` and a **new** `bench-dataset` binary, `offered_rate.rs`, counted by the workspace run of 2026-11-27 in `/optane/shoal-target` at six threads (3,575 passing, 8 failing, 42 ignored), whose failures are items 456, 457, 458 and 460, `removal_grace_survives_control_leader_restart`, filed with item 459, the two rows of [item 466](resolved/setup-writes-asked-again.md) and `unexplained_chunk_is_found_and_reclaimed`, the last three passing alone after ([flaky tests](flaky-tests.md)); 3,580 since [Resolved #463](resolved/scan-turn-after-asking-again.md), a shed scan's turn held only once it asks again: two more, one in `shoal-core`'s `server::scan_shares` and one in `scans.rs`, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,576 passing, 4 failing, 42 ignored), whose failures are items 456, 457 and 460 and `removal_grace_survives_control_leader_restart`, filed with item 459 ([flaky tests](flaky-tests.md)); 3,578 since [Resolved #462](resolved/ordered-range-copy-held-to-its-answer.md), an ordered range's copy held to what it can answer: four more in `shoal-core`, three in `order_index` and one in `tables::walk::ordered`, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,571 passing, 7 failing, 42 ignored), whose failures are items 456, 457, 460, 463 and 464, `removal_grace_survives_control_leader_restart`, filed with item 459, and `snapshot_install_is_atomic_at_every_crash_point`, which passed alone ([flaky tests](flaky-tests.md)); 3,574 since [Resolved #461](resolved/ordered-entries-handed-out-in-place.md), an ordered page's entries handed out in place: two more in `shoal-core`, in `shard::scan` and `tables::walk::ordered`, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,567 passing, 7 failing, 42 ignored), whose failures are items 456, 457, 458, 460 and 463, `removal_grace_survives_control_leader_restart`, filed with item 459, and `snapshot_duplicates_and_resume_are_safe`, which passed alone ([flaky tests](flaky-tests.md)); 3,572 since [Resolved #455](resolved/ordered-chunks-placed-apart.md), an ordered page's chunks placed in steps of their own: one more in `shoal-core`'s `tables::walk::ordered` and one in `ordered_steps.rs`, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,568 passing, 4 failing, 42 ignored), whose failures are items 456, 457 and 460 and `removal_grace_survives_control_leader_restart`, which failed there and passed alone and is filed with item 459; 3,570 since [Resolved #446](resolved/scans-served-in-turn.md), one principal's scans served in turn: three more in `shoal-core`'s `server::scan_shares`, and `scans_past_a_shards_places_are_served_in_turn` in `ordered_pages.rs` no longer ignored, counted by the workspace run of 2026-11-26 in `/optane/shoal-target` at six threads (3,565 passing, 5 failing, 42 ignored), whose five failures fail there alone and pass alone in the repository's `target/` on btrfs (items 456 to 460); 3,566 since [Resolved #450](resolved/ordered-index-steps-counted.md), an ordered page of entries counted with its index's steps: two more in `shoal-proto`'s `protocol::stats`, one in `shoal-core`'s `step_clock` and two in a new binary `ordered_steps.rs` beside its ignored timing, counted by ws32 (2026-11-23: 3,566 passing, none failing, 43 ignored); 3,561 since [Resolved #451](resolved/ordered-pages-recorded-by-tablet.md), a client's pages recorded with no time and an ordered read's under the members that answered them: one more in `bench-dataset`'s `stats.rs`, one in `ordered_scans.rs` and one in `shoal-loadgen`'s `window`; 3,558 since [O197](optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone), a walk a step for an ordered page of whole rows: two more in `ordered_pages.rs` and its ignored timing, one in a new binary `ordered_page_sheds.rs`, two in `tables::walk`, one in `tables::walk::reads`, one in `fs::index` and one in `shard::walk`; 3,550 since [Resolved #441](resolved/key-named-beside-its-identity.md), four more in `shared::key_names`, one in `tables::partitions` and one in each of `ordered_index.rs`, `declared_order.rs` and `fingerprint.rs`, counted by ws31 (2026-11-23); 3,542 since [Resolved #449](resolved/scan-cost-taught-by-device-bytes.md), two more in `ordered_pages.rs` and one in `tables::walk`; 3,539 since [Resolved #445](resolved/scan-map-reads-paced-by-their-device.md), one more in `tablet_walk.rs`; 3,538 since [Resolved #448](resolved/order-index-merges-a-level-at-once.md), six more in `fs::order_index`, with [Resolved #452](resolved/hotpath-attribute-on-its-impl.md) beside it, held by the runbook's `hotpath` lines; 3,532 since M27's exit found [Resolved #447](resolved/order-index-merges-strand-no-run.md), two more in `fs::order_index`, and item 446, whose reproduction is ignored in `ordered_pages.rs` beside a diagnostic; 3,530 since it found [Resolved #443](resolved/ordered-index-paced-by-its-own-device.md) and [#444](resolved/ordered-page-ends-short-when-paced.md), two more in `ordered_pages.rs`, counted as the run below and the four added after it; 3,528 since M27, ordered scans by declared order ([F163](../features/declared-order.md) to [F169](../features/shql-ordered-scan.md)), and its review ([Resolved #436](resolved/order-index-follows-its-merges.md) to [#440](resolved/ordered-scan-review-edges.md) and [#442](resolved/ordered-spread-shares-its-pages.md)), sixty-eight more, the most in `shoal`'s integration binaries, four of them new (`declared_order.rs`, `ordered_index.rs`, `ordered_pages.rs` and `ordered_scans.rs`), and in `shoal-proto`'s unit tests, counted by the workspace run of 2026-11-22 (ws30: 3,524 passed, three failing under load and passing alone at three threads ([Tests That Fail Under Load](flaky-tests.md#runs)), 39 ignored) but one, M27's exit's schema's in `shoal-spike-scan`, added after it; 3,460 since [O196](optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it), an order index's step planned by its units, four more in `shoal-core`'s unit tests: a unit's learned cost and the room left in its step, and over an index a unit its step has no room for waiting for the next and its units' costs learned within the step, counted by the workspace run of 2026-11-21 (3,459 passed, one failing under load and alone one run in three, `a_listing_survives_a_copy_killed_under_a_page`, the row's own arrangement and changed since ([Tests That Fail Under Load](flaky-tests.md#left-the-page)), 34 ignored); 3,456 since [F162](../features/order-index-storage.md), the order index's storage (M27's first step), and [Resolved #433](resolved/run-trailer-overflow.md), found by its design review, twenty-nine more: twenty-one and one ignored in `shoal-core`'s unit tests for F162 and one for #433, and seven and one ignored in `shoal-spike`'s, X21's simulation (`order::`), which no workspace run had counted since it landed, counted by the workspace run of 2026-11-21 (3,456 passed, none failed, 34 ignored); 3,427 since M26's exit's quick pass, which found the bench's default object mixes putting into a bucket its scan event listed, one more in `shoal-loadgen`'s unit tests; 3,426 since M26's listing ([F158](../features/bucket-listing-on-the-shard.md) to [F161](../features/bench-listings.md)), twenty-six more: ten in `shoal-proto`'s unit tests, one in `shoal-loadgen`'s, twelve in `shoal`'s integration tests (`listings.rs` new with nine, three in `cluster_fixture.rs`), two in `bench-dataset`'s and one in `client_half.rs`, counted by its workspace run (2026-11-18, ws28); 3,400 since [F157](../features/scan-cpu-by-part.md), a scan's cpu by its part, which priced scan work on executors of its own as [X42](../future-work/scans/scan-executors-priced.md) and settled Q37 on the shards, three more: one in `shoal-core`'s unit tests and one in `shoal-proto`'s, one in `scans.rs`, and the new `scan_cpu.rs`'s one ignored measurement, counted by the workspace run of 2026-11-18 (3,400 passed, none failed, 30 ignored); 3,397 since [F156](../features/shard-aggregates.md), aggregates pushed to the shards, and [Resolved #429](resolved/sub-walks-to-the-pages-bound.md) and [#430](resolved/empty-answers-hold-their-place.md), found while building it, thirty-five more: fifteen in `shoal-proto`'s unit tests, five and one ignored in the new `scan_aggregates.rs`, five in `scan_frames.rs`, three in the fixture, two each in `scan_rows.rs` and `scans.rs`, one in `fingerprint.rs` and two doctests in `shoal`, counted by the workspace run of 2026-11-17 (3,397 passed, none failed, 29 ignored, the other new one `Shoal::aggregate`'s example); 3,362 since [F155](../features/listing-fields-apart.md), a listing's fields kept apart, and [Resolved #424](resolved/inline-put-retry-after-replace.md) to [#426](resolved/reclaim-without-a-store.md), found while mapping its inline bytes, seventeen more: three in `objects.rs`, four and one ignored in the new `fields_records.rs`, one in `buckets.rs`, one in the fixture, seven in `shoal-core`'s unit tests and one in `shoal-proto`'s, counted by the workspace run of 2026-11-17 (3,362 passed, none failed, 27 ignored); 3,345 since [Resolved #423](resolved/own-host-scans-unpaced.md), found by M25's lab exit, two more: one in `shoal-core`'s unit tests and one in `scan_link_pace.rs`, counted by the workspace run of 2026-11-16 (3,345 passed, none failed, 26 ignored); 3,343 since M25's security review ([Resolved #412](resolved/left-page-slot-forgotten.md) to [#420](resolved/holders-swept-in-batches.md)) and its rebalance row, seven more: four in `shoal-client`'s unit tests, one in `shoal-core`'s, one in `scans.rs` and one in `cluster_fixture.rs`, counted from their diff and run with their binaries; 3,336 since [F154](../features/bench-client-scans.md), three more, one each in `shoal-loadgen`, `shoaladm` and `bench-dataset`, counted from their diff and run with their binaries; 3,333 since M25's failure rows, five more in `cluster_fixture.rs`, counted from their diff and run with their binary; 3,328 since [Resolved #408](resolved/cluster-scan-spin.md) to [#411](resolved/cluster-scan-facts-and-streams.md), eight more in `shoal-client`'s unit tests, counted from their diff and run with their binary; 3,320 since [Resolved #401](resolved/anonymous-scan-share.md) and [#402](resolved/uncancelled-page-place.md), two more, one in `scan_frames.rs` and one in `scans.rs`, counted from their diff and run with their binaries; 3,318 since [F153](../features/cluster-scan-driver.md), seventeen more: twelve in `shoal-client`'s unit tests and five in `cluster_fixture.rs`, counted from their diff and run with their binaries; 3,301 since [Resolved #405](resolved/scan-waits-shared.md) to [#407](resolved/scan-wait-path.md), two more in `cluster_fixture.rs`, counted from their diff and run with their binary; 3,299 since M25's lanes shared, three more in `shoal-proto`'s `shared::scan_lanes`, counted from their diff and run with their binary; 3,296 since [Resolved #393](resolved/learner-copy-get.md), one more in `cluster_fixture.rs`, counted from its diff and run with its binary; 3,295 since [F152](../features/cluster-scan-pages.md), five more: four rows in `cluster_fixture.rs` and one in `shoal-core`'s `shard::walk`, counted from their diff and run with their binaries; 3,290 since [F151](../features/scan-wire-version.md) and [Resolved #404](resolved/seeded-scan-grants.md), five more: two rows in `cluster_fixture.rs`, one each in `shoal-core`'s `control::types` and `shoal-proto`'s `shared::grants` and a doctest of `Grants::held_out`, counted from their diff and run with their binaries; 3,285 since [Resolved #403](resolved/torn-client-write.md), one more in `shoal-client`'s `client::cancel`, counted from its diff and run with its binary; 3,284 since the After M24 exit's review, Resolved #394 to #400: one more in `scans.rs`, three in `scan_frames.rs`, two in the client's lib and one in `server::tables::saved`, counted from its diff and by the exit's workspace runs on `168a1d75` and `742b404b` (ws25 and ws26 in [Tests That Fail Under Load](flaky-tests.md#runs)), 3,283 passing and one failing in each: item 386's row on [item 394](resolved/scan-place-search-on-its-own.md)'s first fix, and then F148's row on its own premise, changed; 3,277 since [F150](../features/saved-positions.md), four unit tests of a saved position in `server::tables::saved` and two in `scan_depth.rs`, counted from its diff; 3,271 since [F149](../features/key-steps.md), five in `key_steps.rs`, two unit tests in `client::steps` and one in `client_half.rs`, counted from its diff; 3,263 since [F148](../features/scan-shares.md) and item 380's last part, five unit tests of the fair share and the held count in `server::scan_shares` and one more each in `scan_frames.rs` and `scans.rs`, counted from its diff; 3,256 since item 380's second part, three more in `scan_frames.rs`, counted from its diff and run with its binary; 3,253 since item 380's first part, two more in `scan_frames.rs`, counted from its diff and run with its binary; 3,251 since [Resolved #389](resolved/rows-page-shed-answers-what-it-covered.md), one more in `scans.rs`, counted from its diff and run with its binary; 3,250 since [Resolved #387](resolved/reached-never-in-a-refused-tablet.md), one more in `scans.rs` and one in `shoal-core`'s `server::shard::scan`, counted from its diff and run with its binaries; 3,248 since [Resolved #388](resolved/scan-body-held-to-its-page.md)'s rest, one more in `scans.rs` and one in `shoal-client`'s `client`, counted from its diff and run with its binaries; 3,246 since [Resolved #386](resolved/scan-pages-held-to-the-bound.md), two more in `scans.rs`, counted from its diff and run with its binary; 3,244 since [Resolved #388](resolved/scan-body-held-to-its-page.md), one more in `scans.rs`, counted from its diff and run with its binary; 3,243 since [X38](../future-work/scans/copies-two-ways.md)'s driver, eight more, six in `shoal-loadgen`'s `scans`, one in its `spec` and one in `shoaladm`'s `bench::args`, counted from their diff and run with their crates; 3,235 since [Resolved #392](resolved/scan-map-reads-paced-and-read-ahead.md), ten more, six in `shoal-core`'s `index`, two in its `tables::walk::reads`, one in `shoal-proto`'s `stats` and one in `tablet_walk.rs`, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, ws24, 2026-11-14) of 3,235, 3,234 passing and one fixture row failing under its load, its crash point not reached in 60 s, and passing alone three times ([Tests That Fail Under Load](flaky-tests.md#single-failures)); 3,225 since item 391's diagnostic, one more, `ReadVerb::Queries`'s row in `scan_link_pace.rs`, counted from its diff and run with its binary; 3,224 since [F147](../features/scan-link-pace.md), item 390's cure, fourteen more, counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, ws23, 2026-11-13), which counted 3,224 and passed every one, none failing even once; 3,210 since [M24's lab exit](../future-work/scans/m24-exit.md), whose node and driver add seven in `shoal-spike-scan`, six unit tests of its captures and a row that runs the two programs against each other, counted from their diff and run with their crate; 3,203 since M24's exit ([Finishing M24](../future-work/scans/whats-left-todo.md#finishing-m24)): [F140](../features/scan-frames.md) to [F146](../features/shql-scan.md) add fifty-nine, counted by a workspace run (ws22, 2026-11-12) of 3,200, 3,198 passing and two failing, both `shoaladm` unit tests that still expected `read, write` to be every privilege after F140 gave `all` the `scan` privilege (`a_grant_parses_previews_and_renders`, `users_and_grants_are_read_and_their_names_held_to_plain`: stale expectations, corrected to `READ_WRITE`, no defect of the engine's and no failure under load), and the exit's review adds three, a row each for [Resolved #383](resolved/stalled-page-answered.md), [#384](resolved/scan-patience-counts-its-own-wait.md) and [#385](resolved/position-search-bounded.md), counted from their diff and run with their binaries, ~~thirteen~~ ~~fourteen~~ ~~fifteen~~ ~~sixteen~~ ~~seventeen~~ ~~eighteen~~ ~~nineteen~~ ~~twenty~~ ~~nineteen~~ ~~twenty~~ ~~twenty-one~~ twenty-three ignored, plus ~~**13**~~ ~~**14**~~ **15** behind
`--features stage-profile` (~~which has not compiled since F75, item 227~~ which compiles again since [Resolved #227](resolved/stage-profile-build.md)), ~~**7** behind `--features x9`~~ **3** behind `--features object-load` (X9's seven went with its code in F85) **1** behind `--features hotpath` (which compiles again since [Resolved #229](resolved/hotpath-build.md)), ~~**1**~~ **2** behind `--features loop-profile` (`shoal-core`'s attribution build, O140, and O160's fixture row) and ~~**11**~~ **12** behind `--features s3` ([F94](../features/bench-object-endpoints.md), [F95](../features/bench-object-read-levels.md)) that a default run does not reach - ~~and one of those fourteen,
`stage_join.rs`, had not *compiled* since [F36](../features/cluster-harness.md) added two fields
to `RunRequest`~~ and one of those fourteen, `stage_join.rs`, ran only on a host with
`/opt/shoal` until [Resolved #97](resolved/stage-join-storage.md) gave it a scratch copy of the
committed configuration. The feature-gated binaries are built by the runbook line below, since
nothing else builds them:

```bash
# both feature-gated binaries compile, and the server-starting test behind each feature runs
cargo check -p shoal-bench --features stage-profile,hotpath --all-targets
cargo test -p shoal-bench --features stage-profile --test stage_join
cargo test -p shoal-bench --features hotpath --test hotpath_profile
# and the futures keep four of room under the compiler's query depth with hotpath on (item 229)
cargo rustc -p shoal-core --lib --features hotpath --profile=check -- -Z crate-attr='recursion_limit="112"'
cargo rustc -p shoal-bench --lib --features hotpath --profile=check -- -Z crate-attr='recursion_limit="112"'
# and the device store's load beside a server, which a default build never compiles (F85, which
# removed X9's `x9` feature and its seven tests with it)
cargo test -p shoal-bench --features object-load --lib object_load
cargo test -p shoal-bench --features object-load --test object_load_report
# and the bench's S3 endpoint and its command, behind a feature no schema's admin program turns on (F94)
cargo test -p shoal-loadgen --features s3
cargo test -p shoaladm --features s3 --lib bench::
# and the micro layer's partition benches, behind `required-features = ["bench"]`, which no workspace run
# builds (Resolved #367): not tests, so they move no count, but every arm runs once under `--test`
cargo check -p shoal --benches --features bench
cargo bench -p shoal --features bench --bench partitions -- --test
# and the loop profile's attribution build (O140): its marks, and a tick's and a sealed segment's parts
# counted on a cluster node (O160)
cargo test -p shoal-core --lib --features loop-profile loop_profile
cargo test -p shoal --features loop-profile --test cluster_fixture -- --test-threads 6 a_ticks_and_a_sealed
```

**Every failure under load is recorded on [Tests That Fail Under Load](flaky-tests.md)** since
2026-10-22, with its message, its kind and its item, and the record there reaches back to F79's run.
A run's note below names its failures; the page is where they are counted. A fixture row that fails
under load and passes alone is never put down to the load before its cause is shown: most of item
142's deadlines were defects, one of them an acknowledged write lost.

**[Resolved #260 to #273](resolved-issues.md)**, the fixes of a code review of F87 to F93, add 18,
which takes the count to **2,669**, counted by a workspace run at six threads with
`--no-fail-fast` and matching the 2,651 before them and their diffs: 2,660 passed, nine fixture rows
failed and nineteen were ignored. Seven of the nine passed when they were run again at three
threads: `a_first_write_queued_past_the_memory_is_refused_retriably`,
`a_routed_client_follows_the_leader_it_is_told_of`, `an_overloaded_group_sheds_rather_than_timing_out`,
`device_faults_do_what_they_say`, `object_writes_survive_control_quorum_loss`,
`an_operator_fails_a_device_and_its_groups_move_off_it` and `removed_device_id_is_never_accepted_again`.
The other two failed again there and passed alone, and are filed:
`pool_admin_is_authorized_versioned_and_idempotent` (item 274) and
`a_put_refused_by_a_moved_group_leaves_nothing_where_it_moved_from` (item 275). Each fix's line
below is counted from its diff and each binary's `--list`.

**[F98](../features/commit-delay-bounded-by-the-sync.md)** adds 1, which takes the count to **2,726**, counted by a workspace run at six threads
with `--no-fail-fast` on 2026-10-22: 2,716 passed, ten failed and twenty were ignored. The new test
is a commit delay waiting no longer than the batch took, in `shoal-core`'s `wal`; O61's grouping test
keeps its name, on a device the test holds 4 ms a sync. The run counted F101's default too, which
moved no count. The ten were fixture rows, each recorded on
[Tests That Fail Under Load](flaky-tests.md): eight passed run again at three threads, and
`pool_admin_is_authorized_versioned_and_idempotent` (item 274) and
`single_node_data_has_a_verified_cluster_migration_path` (item 142) failed again there and passed
alone. Two restores' failures were new and are filed: [item 296](known-issues.md#296-a-restores-table-group-stays-at-installing-under-load-and-its-bucket-archives-wait-behind-it) and
[item 297](resolved/restore-rides-out-a-moment.md), since resolved.

**[F102](../features/read-unit-cache.md)** adds 7, which takes the count to **2,733**, counted by a workspace run at six
threads with `--no-fail-fast` on 2026-10-22: 2,727 passed, six failed and twenty were ignored. The
new tests are the cache's three in `shoal-core`'s `objects::store::cache`, two of the slice's (a read
of units read before answered without the device, and every change to a chunk dropping its units),
~~a cache that is none unless named in `conf`~~ a cache carved out of node memory in `conf` (none unless named until [F107](../features/cache-default-share.md) made it an eighth), and a repeated get answered from its holders' caches in
`cluster_fixture`; shoaladm's render test is extended. The six were fixture rows, each recorded on
[Tests That Fail Under Load](flaky-tests.md): five passed run again at three threads, and
`removed_device_id_is_never_accepted_again` (item 280) failed there again, as it does alone.
`a_first_write_queued_past_the_memory_is_refused_retriably`'s setup failed for the second time and
is filed as [item 298](resolved/fixture-setup-under-load.md).
`SHOAL_TEST_OBJECT_CACHE=64MiB` ran the object suites again with every node keeping a cache: the
standalone suites all passed, and 70 of 74 fixture rows. Three failed only under load, and
`copies_on_disks_are_read_by_queue` needs its reads to reach its disks, so it keeps no cache since.

**[Resolved #337](resolved/initialization-rides-out-an-election.md)** adds 2, which takes the count to **2,852**, counted from its
diff and by listing each binary's tests: an initialization riding out a moment with no control leader, in `cluster_fixture.rs`,
and a deploy step riding out a control election, in `shoaladm`'s `deploy::ops`. Workspace run three at `72b297d5` counted
2,850 before it: 2,849 passed, and its one failure is the row this fixes the setup of.

**The scans plan's first box** adds 33, which takes the count to **2,885**, counted by a workspace run at `cf1e4bb8`
(`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2,885 passed, none failed, twenty ignored) and by every
test attribute at it against `9a5102fe`: [F115](../features/bench-scans.md)'s scan kind and event, an arm's id in
`shoal-loadgen`'s `spec`, the scan window by member in its `window`, the event cut at its marks in `shoaladm`, and the scan kind
end to end in `bench-dataset`'s new `scans.rs` (4); [F116](../features/scan-admission.md)'s admission class, the class on the
wire in `shoal-proto`'s `admin`, a page's bytes and a driver's class in `shard::walk`, and three rows of the new
`scan_admission.rs` (6); [F117](../features/scan-class.md)'s scan class, two in `steps`, one in `shard::idle`, five scan twins in
`tablet_walk.rs` and the capture's boundary in `cluster_fixture.rs` (9), and a fourth row of `scan_admission.rs` (1);
[F118](../features/scan-budget.md)'s budget, two in `budget`, one in `conf`, one in `tables::walk` and a row of
`scan_admission.rs` (5); [F119](../features/scan-pacing.md)'s pacing, three in `scans`, one in `conf`, the ceiling's burst in
`devices` and a row of `scan_admission.rs` (6); and X16's crate, `shoal-spike-scan` (2). The fixture's 283 rows ran in 1,009 s
at six threads with none failing, and no test failed and passed again.

**The scans plan's next steps** add 18, which takes the count to **2,903**, counted by a workspace run at `30ae68c8`
(`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2,903 passed, none failed, twenty ignored):
[O139](optimizations.md#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered)'s queue in `shoal-loadgen`'s `scans` (3) and a shed scan
end to end in `bench-dataset`'s `scans.rs` (1); [Resolved #339](resolved/archives-known-after-restart.md) in `map` (1);
[F120](../features/one-operation-a-record-read.md)'s shared handle with [Resolved #341](resolved/held-handle-reads-verified.md)
and [#342](resolved/removed-archive-cached-again.md) in `fs::tests` (3); [Resolved #343](resolved/moved-partition-read-again.md)'s
reads by key in `fs::tests` (3); [F121](../features/merges-in-key-order.md)'s key order in `paged_archive_map.rs` (1); an
inventory's scan settings in `shoaladm`'s `deploy::render` and `shoal-bench`'s `deploy_render.rs` (2); and
[F122](../features/scan-oracle.md)'s oracle in `shoal-model`'s `scan` (2), a scan beside writes in `cluster_fixture.rs` (1) and
the scans plan's tables in `acceptance_tables.rs` (1). [Resolved #344](resolved/wizard-keeps-object-timings.md) widened a row
and added none. The fixture's 284 rows ran in 1,018 s at six threads with none failing, and no test failed and passed again.

**M23's first seven steps** add 31, which takes the count to **2,934**, counted by a workspace run at `f8409b27` (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2,933 passed, one failed, twenty ignored) and by every test attribute at it against `30ae68c8`: [F123](../features/walk-and-scan-counters.md)'s counters, a node's walk figures in `control::stats`, a sample's in `shoal-loadgen`'s `results`, a node's scan figures in `shoal-proto`'s `stats` and a fixture row (4); [F124](../features/scan-page-planned.md)'s plan in `tablet_walk.rs` (1); [F125](../features/page-reads-in-runs.md)'s reads in runs in `tables::walk::reads` (4); [F126](../features/encodes-in-steps.md)'s encode steps in the new `scan_encodes.rs` (3); [F127](../features/folds-in-steps.md)'s folds in `scan_encodes.rs` (2) and the install under a page in `cluster_fixture.rs` (1); [F128](../features/device-time-pace.md)'s pace, five in `scans`, one in `conf`, the page's bound in `tables::walk::reads`, the waiter in `shard::walk` and the resident row in `scan_encodes.rs` (9); and [F129](../features/drivers-on-the-rebuilt-walk.md)'s drivers, the rebuilt walk's row and five captured twins in `tablet_walk.rs` and [Resolved #345](resolved/backfill-shed-page.md)'s shed retry in `shard::walk` (7). The one failure was `an_install_under_a_page_refuses_it`, whose row waited for node two's first install of any group and let its page go before the page's own group had begun one; it waits for that group since, and passed three times alone ([Tests That Fail Under Load](flaky-tests.md), ws5). The fixture's 286 rows ran in 937 s at six threads.

**[Resolved #346](resolved/paced-reads-alone.md)** and **[#347](resolved/encode-steps-by-rows.md)** add 3, which take the count
to **2,937**, counted by their test attributes against `f8409b27`'s run: a paced page's reads in groups in
`tables::walk::reads` (1), a table's encode steps sized by what its rows cost in `shard::walk` (1), and an
encode step taking the rows its time holds in `scan_encodes.rs` (1). The library's suite, `scan_encodes.rs`,
`tablet_walk.rs` and `scan_admission.rs` passed whole beside them; ~~M23's exit runs the workspace again~~ M23's exit ran the workspace again (2026-10-31, at `a9c90028`): 2,938 passed, none failed and twenty ignored, at `-j 8` and six test threads in 34 minutes.

**[O148](optimizations.md#o148-a-scan-driver-asked-a-shed-page-again-every-2-ms-beside-pages-paced-for-tens)** adds 1, which takes the count to **2,938**: a shed stream's wait doubling to its
most in `shoal-loadgen`'s `scans`. [O146](optimizations.md#o146-four-scan-reads-a-device-held-a-scan-alone-to-two-thirds-of-its-rate)
moved a default and its row's assertion, and added none.

**[F130](../features/loop-steps-by-kind.md)** (2026-11-01) adds 3, which takes the count to **2,943**, counted by
a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), 2,943 passed, twenty ignored, none failed: a step counted by its kind, wall and own cpu in
`shoal-proto`'s unit binary (`a_step_is_counted_by_its_kind_wall_and_own_cpu`), a thread's own cpu leaving out its sleep in
`shoal-core`'s (`a_threads_own_cpu_leaves_out_its_sleep`), and a page's steps counted by kind, spun and slept, in
`scan_encodes.rs` (`a_step_is_counted_by_its_kind_with_its_own_cpu`). Four rows check the kinds too and keep their names:
`a_nodes_walk_pages_are_counted_by_class`, `a_nodes_walk_figures_are_its_shards`, `a_samples_walk_figures_round_trip` and
`every_metric_reaches_the_view`.

**[Resolved #350](resolved/encode-copy-deadline.md)** (2026-11-01) adds 3, which takes the count to **2,946**, counted by
a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), 2,945 passed, twenty ignored and one
failed: an encode step ending once its copy has held the loop, in `scan_encodes.rs`
(`an_encode_step_ends_once_its_rows_have_held_the_loop`), and a piece ending at its deadline and counted as its copies,
in `shoal-core`'s `partitions` (`a_piece_ends_at_its_deadline_on_every_fourth_row`, `a_pieces_size_is_its_rows_recount`).
The one that failed, `move_serves_reads_and_writes_throughout`, passed alone; its premise failed by chance, and
[Resolved #354](resolved/move-row-premise-by-chance.md) changes the row in the same change and adds none.

**[Item 353](resolved/capture-allocations.md)'s counts** (2026-11-01) add 6, which take the count to **2,952**, counted by
a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-01), 2,950 passed, twenty ignored and two
failed: a long step's kernel events counted, in `shoal-proto`'s unit binary (`a_long_steps_kernel_events_are_counted`); a step's
page faults counted past its bound, a pinned thread naming its cpu and a node's scan steps kept by shard, in `shoal-core`'s
(`a_steps_page_faults_are_counted_past_its_bound`, `a_pinned_thread_names_its_cpu`, `a_nodes_scan_steps_are_kept_by_shard`);
steps that fault fresh memory counted by kind, in `scan_encodes.rs` (`a_long_steps_faults_are_counted_by_kind`); and a
sample's scan steps by shard, in `shoal-loadgen`'s `results` (`a_samples_shard_steps_round_trip`).
`a_step_is_counted_by_its_kind_with_its_own_cpu` checks its slept steps' switches too and keeps its name. The two that
failed, `a_narrowed_scrub_moves_no_groups_schedule` and `certificate_rotation_binds_identity`, are Setup failures, a
learner never promoted and a setup write refused during an election, and passed alone ([Tests That Fail Under Load](flaky-tests.md), ws7).

**[Item 353](resolved/capture-allocations.md)'s fix's counts** (2026-11-02), a capture timed by its parts, add 3, which take the count to **2,955**,
counted by a workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), 2,955 passed, twenty
ignored and none failed: a capture's parts counted by the part that held it, in `shoal-proto`'s unit binary
(`a_captures_parts_are_counted_by_the_part_that_held_it`); a capture's parts timed where they end, in `shoal-core`'s
(`a_captures_parts_are_timed_where_they_end`); and a capture of each class timed by its parts, each part stretched in turn, in
`scan_encodes.rs` (`a_capture_is_timed_by_its_parts`).

**[Item 353](resolved/capture-allocations.md)'s purge delay and its view's parts** (2026-11-02) add 2, which take the count to **2,957**, counted by a
workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), 2,957 passed, twenty ignored and
none failed: every node's unit running its allocator at a purge delay of 100 ms, in `shoaladm`'s unit binary
(`every_unit_runs_its_allocator_at_a_longer_purge_delay`), and the archive map's scan counting and timing what its view took, in
`shoal-core`'s (`a_scan_counts_and_times_what_its_view_took`). `a_captures_parts_are_counted_by_the_part_that_held_it`,
`a_captures_parts_are_timed_where_they_end` and `a_capture_is_timed_by_its_parts` check the view's parts too and keep their names.

**[Item 353](resolved/capture-allocations.md)'s capture allocating once** (2026-11-02) adds 2, which take the count to **2,959**, counted by a workspace
run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), 2,959 passed, twenty ignored and none
failed, both in `shoal-core`'s unit binary, whose allocator since counts each thread's allocations (`server/alloc_count.rs`):
a capture's keys and plan allocating alike whatever its keys (`a_capture_allocates_alike_whatever_its_keys`) and a scan's
start whatever its runs and delta entries (`a_scans_start_allocates_alike_whatever_its_runs_and_entries`). Both failed
against the tree before the fix, 1, 5 and 3 allocations and 6 and 15.

**[Resolved #357](resolved/preload-sheds-waited-out.md)** (2026-11-02) adds 8, which takes the count to **2,967**, counted by a workspace run
(`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-02), 2,967 passed, twenty ignored and none
failed: a preload waiting out a node that sheds a table's writes for three seconds, in a **new** `bench-dataset` binary,
`preload_sheds.rs` (`a_preload_waits_out_a_shed_longer_than_its_retries`); a shed sent again within its patience and a
sample's write sheds, in `shoal-loadgen`'s `driver` and `results` (`a_shed_is_sent_again_within_its_patience`,
`a_samples_write_sheds_round_trip`); write sheds counted by cause, in `shoal-proto`'s `stats`
(`write_sheds_are_counted_by_cause`); a run of sheds warned of once a cause, a shard's count its own thread's and a node's
its shards', in `shoal-core`'s `sheds` and `control::stats` (`a_shed_run_is_warned_of_once_then_every_interval`,
`a_shards_count_is_its_own_threads`, `a_nodes_write_sheds_are_its_shards`); and a failed preload's line naming each
member's sheds, in `shoaladm`'s `bench::orchestrate` (`a_preloads_sheds_name_each_member_and_cause`).
`an_overloaded_group_sheds_rather_than_timing_out` reads its leader's gate sheds too, and `windows_add_and_summarize` its
retries by code, and both keep their names.

**[Resolved #355](resolved/scan-pages-served-in-turn.md)** (2026-11-03) adds 3, which takes the count to **2,970**, counted by a workspace run
(`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-03), 2,969 passed, twenty ignored and one
failed: a page asking a whole burst served in its turn and a read waiting its turn for a place, in `shoal-core`'s `scans`
(`a_large_take_is_never_starved_by_smaller_ones`, `a_read_waits_its_turn_for_a_slot`), and a page its waiter gave up
reading nothing and freeing its slot, in `scan_admission.rs` (`an_abandoned_page_reads_nothing_and_frees_its_slot`).
`a_waiter_gives_up_only_on_a_page_that_stopped` and `scan_pages_add_and_summarize_by_member` check the given-up page
and the longest unanswered time too and keep their names. The one that failed, `barrier_read_observes_prior_quorum_write`,
was its cluster's setup, no control leader in 15 s with both voters reachable, the second since Resolved #337; it passed
alone and is filed as [item 358](resolved/control-answers-waited-for.md)
([Tests That Fail Under Load](flaky-tests.md), ws9).

**[Resolved #241](resolved/sorted-overlay-digested-whole.md)** (2026-11-05) adds 3, which takes the count to **3,017**, counted by a workspace run
(`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), 3,016 passed, nineteen ignored and one
failed, `scan_acceptance_tables_name_real_tests_and_valid_gates`, which fails the same way at HEAD
([item 360](resolved/lab-exit-rows.md)), and no
fixture row failing under its load: the scrub's canonical cut of a persistent sorted table held to one digest of the same rows
held as overlays, merged by a read and archived, in `tablet_walk.rs` (`a_partly_read_sorted_partition_is_cut_whole`, through
`ReplicationVerb::Cut` on a standalone node); item 241's reproduction, no longer ignored and held the same way
(`a_partly_read_sorted_partition_is_digested_whole`); and an overlay whose archive held no record hashed alone, in
`shoal-core`'s `replication::digest` (`an_overlay_without_an_archived_record_is_hashed_alone`). Both rows of `tablet_walk.rs`
failed against the tree before the fix, counting 180 of 260 rows. The fixture's table scrub, repair and migration rows, which
run the unsorted cut through its new hasher, passed at six threads before the workspace run.

**[Resolved #338](resolved/resident-floor-reserve.md)** (2026-11-05) adds 9, which takes the count to **3,026**, counted by a workspace run
(`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), 3,025 passed, nineteen ignored and one
failed, `scan_acceptance_tables_name_real_tests_and_valid_gates`, which fails the same way at HEAD
([item 360](resolved/lab-exit-rows.md)), and no
fixture row failing under its load: a node past its floor holding its evictable rows to a reserve, a node its rows can bring under
still evicting them, and a node whose floor fills its memory refused at ready, in a binary of their own, `resident_floor.rs` (3,
the first and the last failed against the tree before the fix: 7 passes evicting 9,721 of 10,000 partitions, and a node that
started); the judgement, the board and the eviction list's sum in `shoal-core`'s `memory` (4); the start's check in `conf` (1);
and the floor's figures in `shoal-proto`'s `stats` (1). The stats view's every-metric row now reads `evicted, floor` and `floor
checks` too.

**[Resolved #340](resolved/orphan-archives-swept.md)** (2026-11-05) adds 11, which takes the count to **3,037**, counted by a
workspace run (`cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`, 2026-11-05), 3,036 passed, nineteen ignored and
one failed, `scan_acceptance_tables_name_real_tests_and_valid_gates`, which fails the same way at HEAD
([item 360](resolved/lab-exit-rows.md)), and no
fixture row failing under its load: the real archive pass stopped where a crash between its settle and its unlinks would, and
the archive it left removed by the next start's sweep, counted, every row reading back, in a binary of its own,
`orphan_archives.rs` (1, which failed against the tree before the sweep: the archive still on disk after a start); and the
sweep in `shoal-core`'s `sweep` (10: what it removes and keeps across shards, the item's own committed delete, a delete
still in the log, an archive only the log names, #339's leftover kept and known again and then removed once dead, the index
keeping what the counters miss, the tables it leaves alone, a map's names, and a node's tables over several executors; the
leftover's row failed against the tree without the open's `know_counted`).

**[Resolved #360](resolved/lab-exit-rows.md)** (2026-11-05) adds 1, which takes the count to **3,038**, counted from its
diff after Resolved #340's workspace run, which counted 3,037: a lab exit's row held to the page that records its run, in
`acceptance_tables.rs` (`a_lab_exit_row_is_held_to_its_record`). `scan_acceptance_tables_name_real_tests_and_valid_gates`, the
one test that run failed, passes on it.

**[Resolved #349](resolved/shed-pages-logged-quietly.md)** (2026-11-05) adds 2, which takes the count to **3,040**, counted
from its diff after Resolved #340's workspace run: a driver's walk whose every page is shed logging no error and one warning,
in a binary of its own, `shed_page_logs.rs` (1, which failed against the tree before the fix: six pages shed, six errors), and a
walk's refusal never given a level above WARN in `shoal-core`'s `shard::walk` (1).

**[Resolved #361](resolved/lost-archive-skipped.md)** (2026-11-05) adds 2, which takes the count to **3,042**, counted
from its diff after Resolved #340's workspace run: an archive pass that meets an archive whose file is gone skipping it and
deleting the dead archives it chose, the lost row read as missing and read again once its file is back, in a binary of its
own, `missing_archive_pass.rs` (1, which failed against the tree before the fix: the dead archive still on disk 30 s after a
start); and replay leaving a lost archive unnamed while its entries stand, in `shoal-core`'s `fs::map` (1, which failed
against the map before the fix). `orphan_archives.rs`, `paged_archive_map.rs`, both persistent table suites and
`shoal-core`'s `storage::fs` passed beside it.

**[Resolved #362](resolved/unreadable-bundle-ends-its-connection.md)** (2026-11-05) adds 2, which takes the count to
**3,044**, counted from its diff after Resolved #340's workspace run: a `Queries` frame that does not validate refused by name
and its connection ended while the server serves on, in `framing.rs` (1, which failed against the tree before the fix: no
answer in 20 s and its shard failed on the validation); and a forward no node can read refused to its client by name with
every node alive, in `cluster_fixture.rs` (1, which failed against the tree without the forward's half: its node's link went
down). `errors.rs`, `streamed_bodies.rs`, `cancel.rs`, `client_disconnect.rs`, `hot_path_failures.rs` and the fixture's
forward, hop and fan-out rows passed beside it.

**[Resolved #204](resolved/stream-budget-a-nodes.md)** (2026-11-05) adds 1, which takes the count to **3,045**, counted
from its diff after Resolved #340's workspace run: a node of four shards feeding a member left behind from several shards at
once, each survivor's bytes held to one budget, in `cluster_fixture.rs` (1, which failed against the tree before the fix: a
survivor sent 690,839 bytes from three shards in 0.3 s against one budget's 402,634). `network.rs`'s budget test is replaced,
not added: `a_nodes_stream_budget_is_one_for_every_shard`, four threads sharing one budget, for `a_rate_limiter_paces_a_stream`.
The fixture's budget, restore-budget and snapshot rows passed beside it.

**[Resolved #358](resolved/control-answers-waited-for.md)** (2026-11-05) adds 2, which takes the count to **3,047**,
counted from its diff after Resolved #340's workspace run: a control group whose every answer is held 100 ms still
committing a cluster's initialization, and a ping answered at once behind a forwarded proposal held 4 s, both in
`cluster_fixture.rs` (2, each of which failed against the tree before the fix: item 358's own text, and a ping of
3,803,341 µs). The fixture's control, voter, join and isolation rows, 28 of them, and `shoal-core`'s `control` suites passed
beside it.

**[Resolved #352](resolved/core-probes-off-the-loop.md)** (2026-11-05) adds 1, which takes the count to **3,048**, counted
from its diff after Resolved #340's workspace run: a shard probing its groups' cores at most once a second under six
seconds of writes, in `cluster_fixture.rs` (1, which failed against the tree with the count and without the fix: 660 probes
holding the loop 883,949 µs). The fixture's volatile, floor and fed-copy rows passed beside it.

**[O158](optimizations.md#o158-what-openraft-holds-of-every-nodes-floor)** (2026-11-05) adds 1, which takes the count to **3,049**,
counted from its diff after Resolved #340's workspace run: a group's retry table growing to its bound and forgetting only past
it, in `shoal-core`'s `replication::machine` (1). openraft's own test of its queues' release is the fork's, outside the
workspace's count. The WAL's and the control store's openraft suites and 27 fixture rows of snapshots, failover, leaders and
retries passed on the forks.

**[O156](optimizations.md#o156-an-integer-sort-key-priced-beside-a-padded-string)** (2026-11-05) adds 4, which takes the count to
**3,053**, counted from its diff after Resolved #340's workspace run: the twelve sort key arms minted once, each pair
holding one difference, every read inside its partition, and a resident row's bytes by its key, in `shoal-bench`'s
`workloads::sort_key` (4). `workload_ids` and `render::family`'s registry tests cover the twelve new ids.

**[Resolved #364](resolved/dropped-client-connects-quietly.md), [O159](optimizations.md#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds) and O156's evicted arms** (2026-11-06) add 6, which takes the count to **3,059**, counted by a
workspace run (ws10, `cargo test --workspace -j 8 --no-fail-fast -- --test-threads 6`), 3,058 passing and one failing under
its load on its own claim, `a_nodes_stream_budget_is_one_for_every_shard`, changed in the same change: a client dropped while
its pool connects logging no ERROR, in a binary of its own, `dropped_client_logs.rs` (1, which failed against the client
before the fix: four ERRORs); a compacted segment past a step marked whole, in `resident_floor.rs` (1, which fails with one
step a marking: ten markings of 9,621 partitions in ten steps); a sidecar encoded a group at a time byte for byte the sidecar
encoded whole and one walk of a retry table taking what two took, in `shoal-core`'s `wal::tests` (2); every evicted sort
key read of a partition of its own and every table the schema declares counted by the driver, in `shoal-bench` (2). And one
behind `--features loop-profile`: a mark counting the time since the last against its kind, in `shoal-core`'s
`loop_profile`. **[O160](optimizations.md#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds)**
(2026-11-28) adds a second behind it, which moves no default count: a tick's fifteen parts counted as often as the tick and
a sealed segment's sweep's six as often as its message, every sweep between messages under names of its own, on a cluster
node of one, in `cluster_fixture.rs` (`a_ticks_and_a_sealed_segments_parts_are_counted`, which failed against the tree
before it: no `message:Tick` counted).

**[The cell for M23's rounds again](../future-work/scans/m23-exit.md#the-cell-for-the-rounds-again)** (2026-11-01) adds 2, which takes the count to **2,940**: `x16-data`'s first tests, `only_the_tables_named_are_written` and `a_write_never_truncates_a_linked_file`, a new unit binary of `shoal-spike-scan`'s. `cargo test -p shoal-spike-scan` passed all four of the crate's.

**[Resolved #336](resolved/restore-drives-fenced.md)** adds 3, which takes the count to **2,850**, counted from its diff and by
listing each binary's tests: a restore riding out a drive behind its record, in `cluster_fixture.rs`, a restore's drives
fenced once wire 17 is activated, in `shoal-core`'s `control::types`, and a drive taken over waiting for a newer lead, in its
`shard::restore`. Six restore rows' restoring clusters activate the newest
wire since, and no test changed name. Workspace runs one and two at `90e0136c` and `9ac5120d` each counted 2,847 before it.

**[Resolved #250, the rest](resolved/empty-groups-move-without-a-slot.md)** and **[Resolved #333](resolved/removed-device-serves-nothing.md)**
add 5, which takes the count to **2,847**, counted from their diff and by listing each binary's tests: four rows in
`cluster_fixture.rs`, an empty group's move with no slot at r3 and 2+1, a put held across one and a removed device's slices
released, and a removed device serving nothing in `shoal-proto`. The model gained a saved schedule and no test.

**[Resolved #331](resolved/plan-move-lost-to-the-version.md)** adds 1, which takes the count to **2,842**, counted from its diff and by
listing each binary's tests: a plan's move that loses every try staying pending, in `cluster_fixture.rs`. Two rows changed and
were not added: `leads_follow_the_members_lead_weights` judges each group's leader against F58's rule, and
`automatic_removal_and_rejoin_preserve_fencing` asserts every step moved again.

**[Resolved #330](resolved/scrub-refused-for-now.md)** adds 1, which takes the count to **2,841**, counted from its diff and by
listing each binary's tests: a scrub refused for now judging its group again, in `cluster_fixture.rs`.

**[Item 142's hold](resolved/an-election-arranged-not-timed.md)** adds 2, which takes the count to **2,840**, counted from its diff and by
listing each binary's tests: a held copy staying held when its links come back, in `cluster_fixture.rs`, and the hold's table, in
`shoal-core`'s `faults`.

**[Resolved #328](resolved/clusters-beside-each-other.md)** adds 3, which takes the count to **2,838**, counted from its diff and by
listing each binary's tests: two clusters live at once sharing no core unrecorded, clusters beside each other taking the
cores held least, and a cluster's lease holding its cores until it drops, all in `cluster_fixture.rs`.

**[Resolved #289](resolved/a-raced-hop-is-unknown-by-name.md)** adds 1, which takes the count to **2,835**, counted from its diff and by
listing each binary's tests: a hop written before its leader died answered unknown by name, in `cluster_fixture.rs`.

**[Resolved #284](resolved/a-burst-starves-its-replication.md)** adds 1, which takes the count to **2,834**, counted from its diff and by
listing each binary's tests: a burst on a leader leaving its hops answered, in `cluster_fixture.rs`.

**[Resolved #312](resolved/write-rounds-bounded-by-time.md)** adds 2, which takes the count to **2,833**, counted from its diff and by
listing each binary's tests: a write that loses a hundred commits done once it wins, in `objects.rs`, and a losing write's
pacing, in `shard::objects::write`. `objects.rs` listed 37 before it, one more than its row below said.

**[Resolved #291](resolved/write-apply-wait-judged.md)** adds 1, which takes the count to **2,831**, counted from its diff and by
listing each binary's tests: a write's wait for its coordinator's copy counted by bucket and by how it ended, in
`replication::report`. [Resolved #302](resolved/lease-read-rounds-counted.md) before it extended a test and added none.

**[Resolved #325](resolved/uncommitted-from-the-first-map.md)** adds 1, which takes the count to **2,830**, counted from its diff and by
listing each binary's tests: a map naming the tables a build appends until they are committed, in `map`.

**[Resolved #281](resolved/move-waits-for-its-arrival.md)** adds 1, which takes the count to **2,829**, counted from its diff and by listing
each binary's tests: a move waiting out an arrival down for a moment, in `cluster_fixture.rs`.

**[Resolved #297](resolved/restore-rides-out-a-moment.md) and [#327](resolved/restore-figures-kept.md)**, the flaky-test plan's first fixes, add 3, which take the count to **2,828**, counted from their diff and by
listing each binary's tests: two rows in `cluster_fixture.rs`, a restore resumed at `Verifying` and one riding out
what passes in a moment, and a restore's installed file kept, in `control::types`.

**The found items' window** - [F114](../features/early-cancel-cut.md), [Resolved #323](resolved/queued-backups-released.md),
[the rest of #322](resolved/backup-outcome-record.md), [Resolved #324](resolved/unfinished-records-kept.md) and item 316's readable
socket - adds 14, which takes the count to **2,825**, counted by its workspace run (W4 on
[Tests That Fail Under Load](flaky-tests.md#runs)): 2,242 counted and eighteen ignored at `122340c1`, every binary
but `shoal-core`'s lib suite, whose run hung on a lane test ([item 249](resolved/an-executor-parked-with-work.md), since fixed in
the glommio fork) and was killed, and that suite run again
whole after Resolved #324, 583 and two ignored. Two are in `cancel.rs`, four in `cluster_fixture.rs`,
and eight in `shoal-core`: two in `shard::outbox`, two in `control::types`, three in `control::backup`
and one in `peer`.

**[Resolved #322](resolved/archive-refusals-retried.md)**, in part, adds 2, which takes the count to **2,811**, counted from its diff and by
listing each binary's tests: a refusal for now marked so, in `shard::objects::archive`, and a backup riding out
a refused archive read, in `cluster_fixture.rs`.

**[Resolved #314](resolved/local-reads-counted-at-choice.md)** adds 1, which takes the count to **2,809**, counted from its diff and by
listing each binary's tests: a local read counted in its disk's queue from its choice, in `objects::lane`.

**Item 315's batch**, Resolved #318, #319, #320 and #317, Resolved #316's bound and Resolved #315, counted
**2,808** by a workspace run at six threads with `--no-fail-fast` on 2026-10-26, matching their diffs: 2,801
passed, seven failed and twenty were ignored. The seven were fixture rows, each recorded on
[Tests That Fail Under Load](flaky-tests.md): five passed again at three threads, and
`pool_admin_is_authorized_versioned_and_idempotent` and `single_node_data_has_a_verified_cluster_migration_path`
failed again there and passed alone. `copies_on_disks_are_read_by_queue`'s failure said what node zero's queue
was, which found [item 314](resolved/local-reads-counted-at-choice.md)'s cause.

**[Resolved #315](resolved/archive-coverage.md)** adds 2, which takes the count to **2,808**, counted from its diff and by
listing each binary's tests: a bucket's archives judged whole, in `control::backup`, and a restore refusing a
bucket missing an archive, in `cluster_fixture.rs`.

**[Resolved #316](resolved/unanswered-read-bound.md)**, its bound, adds 1, which takes the count to **2,806**, counted from its diff and by
listing each binary's tests: a read across the lane whose answer does not come refused at its bound, in
`objects::lane`.

**[Resolved #317](resolved/owed-connection-kept.md)** adds 1, which takes the count to **2,805**, counted from its diff and by
listing each binary's tests: a get on a connection past its pool's lifetime, held on its node, answered whole,
in `objects.rs`. `a_cancel_cuts_a_stream_being_written` failed once beside it and is filed as
[item 321](resolved/cancel-row-waits-for-its-cancel.md), since found to be the row's own race.

**[Resolved #319](resolved/redial-warnings.md)** adds 1, which takes the count to **2,804**, counted from its diff and by
listing each binary's tests: a link whose peer refuses every dial warning of it once, in `server::peer`.

**[Resolved #318](resolved/absent-partition-release.md)** adds 1, which takes the count to **2,803**, counted from its diff and by
listing each binary's tests: a query released by a partition no archive holds logging no warning, in a test
binary of its own, `absent_partition_logs.rs`, since its subscriber is process wide.

**[F113](../features/slow-start-after-idle.md)** and the store comparison's renderer add 4, which take the count to
**2,802**, counted by a workspace run at six threads with `--no-fail-fast` on 2026-10-26 and matching their
diffs: 2,796 passed, six failed and twenty were ignored. The new tests are F113's two in shoaladm's `deploy`
(slow start after idle off unless named, and each host's own value carried in its unit's file and put back by the
last unit's removal), and two of `render::stores`: Shoal's first run kept as the record and never judged, and a
run left out of its arm's interval saying so in its cell. The six were fixture rows, each recorded on
[Tests That Fail Under Load](flaky-tests.md), and every one passed run again at three threads. One was an
Outcome failure of a new kind for its row: `a_restore_never_puts_over_a_clients_write` found a restore
that counted every archive put again, none failed, and an object only the backup held not there, which is
[item 315](resolved/archive-coverage.md)'s
in a second row. `copies_on_disks_are_read_by_queue` failed as it did in W3 ([item 314](resolved/local-reads-counted-at-choice.md)).

**Wave three's window**: [Resolved #303](resolved/dropped-client-dials-nothing.md),
[F108](../features/object-work-in-flight.md), [Resolved #307](resolved/a-lane-whose-writer-stops-ends.md) to
[#310](resolved/peer-connections-keepalive.md), [F109](../features/reads-from-stripe-buffers.md),
[F110](../features/store-checks-in-place.md), [Resolved #313](resolved/record-chains-without-recursion.md),
[F111](../features/lane-buffers.md) and [F112](../features/object-congestion.md) add 34, which take the
count to **2,798**, counted by a workspace run at six threads with `--no-fail-fast` on 2026-10-25 and
matching their diffs: 2,792 passed, six failed and twenty were ignored. The new tests:
- **Resolved #303:** a dropped client dialling nothing, counted through a forwarder, in `pool`.
- **F108:** two of `objects::inflight`, a document from a build before it read as no work in
  `shoal-proto`'s stats, a sample's object work round-tripped in `shoal-loadgen`, and the work in
  flight read while held in the fixture.
- **Resolved #307 to #310:** a lane whose answers cannot be written ending, in the lane's tests; an
  attempt that makes no progress giving up, and a put whose task takes nothing leaving its
  connection read, in `objects`; keepalive set on a socket in `shoal-proto`, at both ends of a
  client's connection in `objects`, and on every lane and client connection in the fixture.
- **F109:** a hole's checksum from its length in `shoal-proto`, three of `objects::range`, and a
  read whose bytes do not hold its checksum refused by the client.
- **F110:** a local read's bytes holding their draw until dropped, in the lane's tests. The glommio
  fork's four are its own.
- **Resolved #313:** a long chain of records applied in order, in the slice's tests.
- **F111:** two of the lane's (answers ready together in one write within a byte bound, a whole
  chunk across the lane as its own store writes it), a hit as slices of the units held in the
  cache, and two of `request_body`'s arena.
- **F112:** two of `shoal-proto`'s sockets, the lane that takes it in `peer`, both keys in `conf`, a
  client's connection at both ends in `objects`, both lane ends in the fixture, three of shoaladm's
  deployment and a rendered key read back in `deploy_render`.

The six were fixture rows, each recorded on [Tests That Fail Under Load](flaky-tests.md), and every
one passed run again at three threads. Two were Outcome failures and are filed at once:
`copies_on_disks_are_read_by_queue`'s reads all served by node zero's disk, a first failure
([item 314](resolved/local-reads-counted-at-choice.md)), and a restore done whose first object a strong get could not find, beside the
row's item 296 ([item 315](resolved/archive-coverage.md)). The per-binary rows below re-measured `objects.rs` at 32 and
`cluster_fixture.rs` at 256 before the window by `--list`, Resolved #304's tests having been added
without those rows being moved.

**[Resolved #304](resolved/lone-frame-loss-probe.md)**, with a client's connection holding its floor
until it carries an object, adds 1 more, which takes the count to **2,764**, counted from its diff
and by listing each binary's tests: that connection read through this process's own descriptors in
`objects`. A workspace run at six threads with `--no-fail-fast` on 2026-10-24 counted the same: 2,756
passed, eight failed and twenty were ignored. The eight were fixture rows, each recorded on
[Tests That Fail Under Load](flaky-tests.md): six passed run again at three threads,
`pool_admin_is_authorized_versioned_and_idempotent` (item 274) failed there again and passed alone, and
`removed_device_id_is_never_accepted_again` failed there and alone, five times in six
([item 280](resolved/fixture-reads-too-soon.md)).
`a_restore_judges_each_table_by_its_own_identity` met [item 296](known-issues.md#296-a-restores-table-group-stays-at-installing-under-load-and-its-bucket-archives-wait-behind-it) for the first time.

**[Resolved #304](resolved/lone-frame-loss-probe.md)**, scoped to the lanes of rounds, adds 1 more, which
takes the count to **2,763**, counted from its diff and by listing each binary's tests: the lanes that
take the minimum in `peer`, and the fixture row renamed for what it now reads.

**[Resolved #304](resolved/lone-frame-loss-probe.md)** adds 3, which takes the count to **2,762**, counted
by a workspace run at six threads with `--no-fail-fast` on 2026-10-23: 2,754 passed, eight failed and
twenty were ignored. The new tests: the minimum RTO set on a socket and read back in `peer`, its two
settings' default and bounds in `conf`, and every connection of every fixture node read by `ss` at
the minimum in `cluster_fixture` (since scoped, `lanes_of_rounds_retransmit_on_the_minimum_rto`). The eight were fixture rows, each recorded on
[Tests That Fail Under Load](flaky-tests.md): six passed run again at three threads, and
`pool_admin_is_authorized_versioned_and_idempotent` (item 274) and `leads_follow_the_members_lead_weights`
failed there again and passed alone. `lost_seeds_do_not_rebootstrap_existing_directory` kept its
message for the first time, which puts it on the row's comparison of each member's free bytes
([item 295](resolved/fixture-setup-under-load.md)).

**[F105](../features/store-reads-in-place.md), [F106](../features/lane-copies.md),
[F107](../features/cache-default-share.md) and [Resolved #301](resolved/a-settle-waits-for-reclamation.md)**
add 15, which take the count to **2,759**, counted by a workspace run at six threads with
`--no-fail-fast` on 2026-10-23: 2,751 passed, eight failed and twenty were ignored. The new tests:
- **F105:** three of the slice's, a span answered where the device put it, a run of two pieces and a
  held span's draw; F91's span test renamed for every device.
- **F106:** two of `shoal-proto`'s chunk frames and one more for the stage half, the codec's body read
  unzeroed, two of the lane's (a read kept in its frame, a peer that reads no answers), and a 2+1
  object across lanes under kTLS in the fixture. The glommio fork's four are its own.
- **F107:** the default in `conf`, a lowered bound in `cache`, the caches giving units back in the
  lane's tests, and a yield counted in `shoal-proto`'s stats.
- **Resolved #301:** the loader's steady chunk bytes in `tmdb-dataset`.

The eight were fixture rows, each recorded on [Tests That Fail Under Load](flaky-tests.md): seven passed
run again at three threads, and `pool_admin_is_authorized_versioned_and_idempotent` (item 274) failed
there again and passed alone. The lease row's bound failed for the second time and is filed as
[item 302](resolved/lease-read-rounds-counted.md), since resolved.

**[Resolved #299](resolved/a-gate-keeps-a-requests-class.md), [F103](../features/plaintext-peer-lanes.md) and [F104](../features/memory-in-a-capture.md)** add 11, which take the count to
**2,744**, counted by a workspace run at six threads with `--no-fail-fast` on 2026-10-23: 2,736
passed, eight failed and twenty were ignored. The new tests:
- **Resolved #299:** two of the lane's, a rebuild's read and a scrub's listing kept in their class
  through the executor's dispatch and the lane's.
- **F103:** four of shoaladm's deployment (the inventory's key, the record's judge, the render and the
  unit file) and a rendered plaintext node in `deploy_render`.
- **F104:** one each in `shoal-proto`'s stats, `shoal-core`'s node figures, `shoal-loadgen`'s spec and
  shoaladm's bench arguments. The stats view's test of every metric is extended.

The eight were fixture rows, each recorded on [Tests That Fail Under Load](flaky-tests.md): six passed
run again at three threads, and `device_faults_do_what_they_say` (item 290) and
`pool_admin_is_authorized_versioned_and_idempotent` (item 274) failed there again and passed alone.

**[F101](../features/disk-read-margin.md)** adds 3, which takes the count to **2,725**, counted from its diff and by each binary's
`--list`: the order a margin gives a read's holders, in `shoal-core`'s `shard::objects::read`; the
setting ~~unset unless named~~ four unless named, since the user made it the default, in `shoal-core`'s `conf`; and copies on disks read locally without a
margin, in `cluster_fixture.rs`, beside F97's row, which now reads under a margin of four, each of
its sixteen reads through a client of its own. A workspace run at six threads with `--no-fail-fast` on 2026-10-21 counted it, with F99's,
item 283's and F100's: 2,718 passed, seven failed and twenty were ignored. The seven were fixture
rows. Six passed run again at three threads, among them `discard_requires_a_committed_fact`, a
decide's row that item 283's change could have reached, and the seventh,
`pool_admin_is_authorized_versioned_and_idempotent`, failed again there and passed alone, as
[item 274](resolved/pool-admin-repeat-window.md) does: a refit committing in its window, since read by its entries.

**[F100](../features/lease-reads.md)** adds 2, which takes the count to **2,722**, counted from its diff and by each binary's
`--list`: lease reads sending no round and seeing every acknowledged write, and an isolated old
primary refusing a lease read, both in `cluster_fixture.rs`. Three tests it extends keep their
names: the replication block's defaults, a node file's rendered keys and the deploy render.
~~The workspace run is owed, with F99's and item 283's.~~ F101's workspace run counted it.

**[Resolved #283](resolved/chained-records-decided-together.md)** adds 2, which takes the count to **2,720**, counted from its diff and by each
binary's `--list`: a record a later one stands on never offered to its row alone, in `shoal-core`'s
`objects::store::slice`, and a holder behind its folds keeping every record its chain needs, in
`cluster_fixture.rs`. ~~The workspace run is owed, with F99's.~~ F101's workspace run counted it.

**[F99](../features/strong-read-rounds.md)** adds 4, which takes the count to **2,718**, counted from
its diff and by each binary's `--list`: a round's waits counted by bucket and folded in
`shoal-core`'s `replication::report`, two in `shoaladm`'s `bench::rounds` (a report read for its
rounds, and what each member gained over a run), and a strong read's round counted by its parts
in `cluster_fixture.rs`. ~~The workspace run is owed.~~ F101's workspace run counted it. The lab's before and after and the disk
and loop legs that follow it run from europa, which a workspace run cannot share, so it is
taken in the next window between them.

**[F97](../features/disk-reads-by-queue.md)** adds 1, which takes the count to **2,714**, counted by a workspace run at six threads
with `--no-fail-fast` on 2026-10-20: 2,707 passed, seven failed and twenty were ignored. The seven
were fixture rows, and F97 reorders reads only on pools of disks, which none of them uses. Six
passed run again at three threads; the seventh, `removed_device_id_is_never_accepted_again`, is
[item 280](resolved/fixture-reads-too-soon.md).
F96's run and this one failed different rows but that one, each passing the other's.

**[F96](../features/chunk-file-classes.md)** adds 12 to a default run and one ignored test, which
takes the count to **2,713**. A workspace run at six threads with `--no-fail-fast` on 2026-10-20
counted 2,712 before the last of them: 2,704 passed, eight failed and nineteen were ignored. The
eight were fixture rows, and seven passed run again at three threads. Two of the seven are filed:
`removed_device_id_is_never_accepted_again` is
[item 280](resolved/fixture-reads-too-soon.md),
and `an_operator_fails_a_device_and_its_groups_move_off_it`, which failed again beside two other
rows of moves and failed the same way in F95's run, is
[item 281](resolved/move-waits-for-its-arrival.md).
The eighth, `an_erasure_coded_move_decodes_what_its_old_holder_lost`, failed again at three
threads and passed alone and beside two other rows of moves; it is
[item 282](known-issues.md#282-an_erasure_coded_move_decodes_what_its_old_holder_lost-misses-its-deadline-under-load),
its cause not established. The twelfth test, `objects::lane::tests::a_cluster_node_sizes_files_by_class_only_past_wire_16`,
came with a fix of the wire gate made after that run and passed with the core's object tests; the
ignored one, `shared_flush_covers_short_chunks_and_their_growth`, passed beside its sibling under
`sudo` on XFS and ext4. The rows below are counted from each binary's results and `--list`.

**[F95](../features/bench-object-read-levels.md)** adds 2 to a default run and 1 behind the `s3`
feature, which takes the count to **2,701**, counted by a workspace run at six threads with
`--no-fail-fast` on 2026-10-20: 2,692 passed, nine failed and nineteen were ignored. The nine were
fixture rows, and F95 touches no engine code. Run again alone, eight of them passed.
`removed_device_id_is_never_accepted_again` failed once more alone, a put through a node just
started again leaving two holders of three, and then passed twice; it is
[item 280](resolved/fixture-reads-too-soon.md).
The rows below are counted from each binary's results and `--list`.

**[F94](../features/bench-object-endpoints.md)** adds 30 to a default run and 11 behind its `s3` feature, which takes the count to
**2,699**, counted by a workspace run at six threads with `--no-fail-fast` on 2026-10-19: 2,687
passed, twelve failed and nineteen were ignored. Ten of the eleven fixture rows that failed passed
when they were run again at three threads, item 275's among them; the eleventh,
`single_node_data_has_a_verified_cluster_migration_path`, failed there with item 142's *0 against
400* and passed alone. The twelfth, `trace_propagation.rs`'s `one_query_spans_the_client_and_the_server`,
found no `Shoal::send_stamped` span under the run's load and passed alone. `cargo test -p
shoal-loadgen --features s3` passed 86 and `cargo test -p shoaladm --features s3` 176, three
ignored. The rows below are counted from each binary's results and `--list`, and the `shoal`
integration row, which F94 did not touch, is counted again from them.

**[Resolved #270](resolved/no-committed-schema-refused.md)** adds 1 `shoal-core` unit test in
`control::types`: a start on a log with no committed schema refused.

**[Resolved #271](resolved/lineage-judged-where-it-overlaps.md)** adds 1 `shoal-proto` unit test
in `lineage`: a bare id and a cut lineage judged where they overlap.

**[Resolved #263](resolved/archives-dealt-again.md)** adds 1 `shoal-core` unit test in
`control::types`: an archive dealt to a member that left, dealt again.

**[Resolved #267, 268](resolved/upgrade-keeps-the-file.md)** adds 2 `shoaladm` unit tests in
`deploy::upgrade`: a swap of the program and its file, and an upgrade and its rollback, each run
locally under a `sudo` that runs what it is given.

**[Resolved #266](resolved/narrowed-scrub-widens.md)** adds 3: two in `cluster_fixture.rs`, a whole
request never narrowed by a later one and a narrowed pass that moves no schedule, and the request
rule in `shoal-proto`'s `scrub`.

**[Resolved #265](resolved/accept-counts-empty-chunks.md)** adds 2 `shoal-core` unit tests in
`shard::objects::resolve`: an accept that counts a short stripe's empty chunks, and a stripe number
past the multiply.

**[Resolved #264, in part](resolved/archive-record-length-bound.md)** adds 1 `shoal-core` unit
test in `objects::archive`: a corrupt record length refused before it is allocated.

**[Resolved #262](resolved/behind-asked-of-holders-first.md)** adds 1 in `cluster_fixture.rs`: racing
writers on one stripe whose reads again fail, none refused `Behind`, on the fixture's new
`FAIL_ROW_REREADS`.

**[Resolved #261](resolved/archive-driven-once.md)** adds 2: a restore that never puts over a
client's write in `cluster_fixture.rs`, and an archive driven once its map is behind in
`shoal-core`'s `shard::restore`.

**[Resolved #260, 273](resolved/checkpoint-in-segment-order.md)** adds 4, counted from its diff
and by each binary's `--list`: three in `cluster_fixture.rs`, a crash beside an unmerged segment, a
cut in its window and a merge tried again, each on the fixture's new `HOLD_MERGES` or
`FAIL_MERGES`, and a held merge's order in `shoal-core`'s `compactor`. The workspace run is owed
by the fixes after it, which take it once at their end.

**[F93](../features/operations-and-the-real-cluster.md)** adds 31, which takes the count to
**2,651**, counted from the change's diff (31 test functions added, none removed) rather than by a
workspace run, which was still running when it was committed:
- **`shoal`** (13). Nine in `cluster_fixture.rs`, S14's five rows, the activation by an append, the
  narrowed scrub, the restore under a stream budget (item 257) and an idle table's backup (item
  258); and four in `fingerprint.rs`, an appended schema's lineage, fingerprints and bundles.
- **`shoal-core`** (7). The schema judge's two (`control::schema`), `ExtendSchema`'s apply
  (`control::types`), the control store's recovery of a log applied to its end (item 259), the
  archive's frame (`objects::archive`) and its objects (`shard::objects::archive`), and a peer judged
  by its lineage (`peer::tests`).
- **`shoal-proto`** (4). The lineage judge's two, a hello's lineage, and `Label::ahead_of`.
- **`shoaladm`** (7). The cluster model's extension, three actions, the wizard's Storage page, the
  project's buckets, and an upgrade carrying a node's pools and bindings.

That run, at six threads (`--no-fail-fast`), counted **2,650** with nineteen ignored, the upgrade's
test added after it began, and failed fifteen. **Five were F93's own, and deterministic**: frozen
values the change moved and did not move with it - the client half's schema id and fingerprint
(`the_client_halfs_ids_are_frozen`), the generated rows' layout at version 4
(`generated_rows_archive_to_frozen_bytes`), the error codes' list without `UncommittedTable` and the
unknown code's example that 57 now claims - and `a_restore_refuses_gaps_overlaps_and_a_foreign_table`,
which still refused a backup of no table file, as F93 allows beside archives. Each is moved in the
change after F93's. **Ten were fixture rows under the suite's load**, and every one passed when the
ten were run again at three threads but `single_node_data_has_a_verified_cluster_migration_path`,
item 142's deadline, which passed alone, as it has before: `a_routed_client_follows_the_leader_it_is_told_of`,
`a_write_through_a_lagging_copy_is_answered_within_two_heartbeats`,
`an_overloaded_group_sheds_rather_than_timing_out`, `uncommitted_suffix_never_enters_checkpoint`,
F92's `a_put_refused_by_a_moved_group_leaves_nothing_where_it_moved_from` and
`unexplained_chunk_is_found_and_reclaimed`, and three of F93's: `a_narrowed_scrub_scrubs_only_its_target`
and `rows_older_than_chunks_are_refused_by_name` gave a scrub pass 120 s, which a loaded host
outruns, and now give it 300 s, and `pool_admin_is_authorized_versioned_and_idempotent` measured a
repeat's log while a reweight's refit was still committing, and now measures once the log settles.

**[Resolved #253](resolved/put-left-on-moved-holder.md)'s refused put** adds one fixture row, which
takes the count to **2,620**, counted from the fixture binary's listing (230 with its two ignored
children) on the run before it rather than by another workspace run.

**[Resolved #253](resolved/put-left-on-moved-holder.md)'s sweep**, at six threads (`--no-fail-fast`),
counted **2,619** with nineteen ignored: the 2,617 before it, and its fixture row and `device_store`
test. It failed seven fixture rows, every one under the suite's load: six passed when the seven were
run again together, `a_put_through_a_stale_placement_leaves_nothing_on_a_drained_device`,
`removed_device_id_is_never_accepted_again` and `drained_device_leaves_only_when_its_chunks_are_elsewhere`
among them, and `single_node_data_has_a_verified_cluster_migration_path` failed again beside them and
passed alone, as it has before.

**[F92](../features/reclamation-and-device-lifecycle.md)'s run**, at six threads (`--no-fail-fast`),
counted **2,614** with nineteen ignored: the 2,594 F91 left and 20 F92 adds, and one render test
written after it takes it to **2,615**, and [Resolved #253](resolved/put-left-on-moved-holder.md)'s
fixture row and its `device_store` test, found by F92's lab drain, to **2,617**. The twenty-one: six fixture rows, two `device_store` and two
`objects` tests, one conformance test, two `stripe_model` tests, four `shoal-proto` unit tests over
the pool map's drain, removal, reweight and tombstones, two `shoal-core` unit tests over the device
commands and the drain threshold, one `shoal-model` unit test over the policy's reclamation settings, and `shoaladm`'s render of an
inventory's object timings. It failed eight. Three were this change's, fixed after it: the frozen
object row moved to 376 bytes, the client half's ids moved with the stripe row's owner, and the
acceptance tables refused a milestone cell with a link in it. A fourth,
`ack_requires_k_plus_f_current`, lost a device on a live node and restarted the node to bring it back,
which F92's permanent retirement no longer does; it brings back its stopped node instead. The other
four passed when run again alone: `an_overloaded_group_sheds_rather_than_timing_out`,
`lost_seeds_do_not_rebootstrap_existing_directory`, `single_node_data_has_a_verified_cluster_migration_path`
and `unplaced_member_forwards_every_query`.

**[F91](../features/rotational-devices.md)'s run**, at six threads (`--no-fail-fast`), counted
**2,594** with nineteen ignored: the 2,577 F90 left and the 17 F91 adds. It failed five, all fixture
tests that passed when run again together alone: `a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver`,
`backup_restore_verifies_history_in_new_cluster`, `canonical_digest_ignores_archive_layout_at_same_boundary`,
`lost_seeds_do_not_rebootstrap_existing_directory` and `scrub_resumes_from_its_cursor`. Every M14
to M18 device test also ran a second time with every device a disk (`SHOAL_TEST_ROTATIONAL=1`), which
adds no test to the count: `devices`, `device_store` and `objects` whole, and the 59 fixture rows the
runbook's filter names, of which four failed once. Two were rows that cut a device into two slices,
which now cut a disk into one there and say so (`every_device_reports_its_free_bytes`,
`slices_of_one_device_share_its_failure`). The other two, `device_faults_do_what_they_say` (a WAL's
torn write, no device in it) and `an_operator_fails_a_device_and_its_groups_move_off_it` (one that
F90's run also failed under load), passed when run again alone. F91's own tests, by binary:
- **`shoal-proto`** (2). One in `pools`, a rotational pool's chunk and tolerance refused and its
  exposure accepted; and one in `pool_placement`, devices sharing a journal one failure domain.
- **`shoal-core`** (7). Three in `claim`: a moved journal refused while its device holds chunks, a
  lost one claimed fresh and said, a replaced device's journal removed; three in `slice`: a whole
  stage beside its journal flushing its device, a disk's read one span, and a journal resized only
  once it holds nothing ([Resolved #251](resolved/journal-resized-over-records.md)); and one in
  `applier`, ~~a batch the size its bound holds~~ a part of a batch the size what is left of its
  bound holds, with a second beside it since [Resolved #456](resolved/apply-batch-held-to-its-bound.md),
  a batch of parts held to its bound at any cost of an apply.
- **`shoal`** (7). Two in `devices.rs`, a disk's cache and its journal refused by name; two in
  `device_store.rs`, applies batched within their bound and a disk's executor apart from an SSD's;
  one in `objects.rs`, a rotational pool of one loss refused; and two in `cluster_fixture.rs`, a
  stage acknowledged from its journal device and a lost journal scrubbed at once.
- **`shoaladm`** (1). The cache-off script's `hdparm`, rescan, check and udev rule.

**[F90](../features/erasure-coded-pools.md)'s run**, at six threads (`--no-fail-fast`), counted
**2,577** with nineteen ignored: the 2,549 F89 left and the 28 F90 adds. It ran on a host whose root
filesystem was full until a third of the way in (176 GB of incremental build cache was removed
during it), and failed eight. Seven were fixture tests of tables and recovery that each passed
alone: `a_write_through_a_lagging_copy_is_answered_within_two_heartbeats`,
`an_archive_compaction_leaves_a_corrupt_record_and_quarantines_it`, `an_installing_copy_is_refused_a_walk`,
`an_overloaded_group_sheds_rather_than_timing_out`, `an_operator_fails_a_device_and_its_groups_move_off_it`,
`installing_tablet_never_serves_partial_state` and `single_node_data_has_a_verified_cluster_migration_path`,
three of them a cluster that formed no control quorum before its deadline. The eighth was F90's own
`partial_overwrite_equals_a_fresh_encode`, whose parity chunk was left stale: chasing it under a
stress found a race in the parity stage, fixed before the commit, and [item 249](resolved/an-executor-parked-with-work.md),
older than F90 and since fixed in the glommio fork, and the test's node now waits out a slow holder
([F90](../features/erasure-coded-pools.md#tests)). F90's own tests, by binary:
- **`shoal-proto`** (3). Two in `objects`, a chunk's share of a stripe's length and a range split at
  its chunks; and one in `scrub`, the parity sample rotating.
- **`shoal-core`** (11). Six in `codec`: every loss pattern, the frozen digests, XOR at one parity,
  folds against a fresh encode, summaries and copies refused; four in `erasure`: no mixed labels,
  a whole stripe encoded once, the partial method by remote reads, and an empty chunk held and
  filled whole; and one in `chunk`, a header's stripe length.
- **`shoal`** (14). Six in `objects.rs`, S8's standalone rows; one in `device_store.rs`, a parity
  stage's fold and its refusal; and seven in `cluster_fixture.rs`, S8's, S9's and S11's rows across
  nodes, a rebuild and a move by decode, and every crash point of a delta write.

**[F89](../features/scrub-and-repair.md)'s run**, at six threads (`--no-fail-fast`), counted
**2,549** with nineteen ignored: the 2,531 Resolved #245 left and the 18 F89 adds. It failed two
fixture tests under the suite's load, each passing alone, as earlier runs recorded for both:
`single_node_data_has_a_verified_cluster_migration_path` at item 142's deadline, 267 of 400 records
restored, and `canonical_digest_ignores_archive_layout_at_same_boundary`. Two tests pinned what F89
moved on purpose and were taken again before it: `unit_checksum_binds_bytes_to_their_place`, whose
chunk a failing read now sets aside, and `pools_are_read_and_drawn`, whose third line is now the
pool's scrubs. F89's own tests, by binary:
- **`shoal-proto`** (10). Eight in `scrub`: a span, a window, a pool's policy, a pass due by its
  schedule, an operator's request, the stagger, the figures, a kind; one in `placement_state`, the
  scrub cursor moved only forward and from where it was read; and one in `chunk`, a verification and
  its verdicts.
- **`shoal`** (7). Three in `device_store.rs`, S11's in-process rows: a scrub's idle time, its byte
  budget and no laundering; and four in `cluster_fixture.rs`, the flipped bit found by a read and a
  deep scrub, a corrupt chunk never a source, stale never counted corrupt, and a pass resumed from
  its cursor.
- **`shoaladm`** (1). `scrub` parsed and followed until no group is pending.

**[F88](../features/recovery-and-moves.md)'s run**, at six threads (`--no-fail-fast`), counted
**2,527** with nineteen ignored, and two pool map tests written while it ran take it to **2,529**:
the 2,495 F87 left and the 34 F88 adds. It failed four. Three pinned what F88 moved on purpose and
were taken again: `the_client_halfs_ids_are_frozen`, whose schema's stripe row gained three fields;
`shoal-spike-rows`' `rows_archive_to_their_stated_shapes`, a stripe row of 240 bytes where it had
192; and `pools_are_read_and_drawn`, whose second line is now the pool's recovery. The fourth,
`move_serves_reads_and_writes_throughout`, found about two thousand placement groups' moves slower
than its three minutes beside the suite's other clusters; it passed alone in two, and its deadline
and its sibling's are ten minutes now. F88's own tests, by binary:
- **`shoal-proto`** (14). `placement_state`'s nine: the record derived, bounded and made whole,
  a move's commands under their epoch, the state at a boundary, the commands' bytes; one in
  `pool_placement`, positions kept through a set change; two in `poolmap`, a device retired and
  coming back, a target and admission; one in `chunk`, a listing and the background flag; and
  `the_missed_record_follows_the_model` in `stripe_model_conformance.rs`.
- **`shoal-core`** (6). A device's ceiling; two in the slice's tests, an older whole chunk refused
  and a placement group listed in pages; the snapshot trailer's format 3; and two in `wal/tests.rs`,
  an excluded frame never compacted and the sidecar's placement state as of its checkpoint.
- **`shoal`** (10). Nine in `cluster_fixture.rs`, S10's six recovery rows, S5's two and an
  operator's failed device; and `rebuild_waits_for_the_slices_idle_time` in `device_store.rs`.
- **`shoal-model`** (2). Every placement rule broken by its setting, and the safe policy's moves
  and rebuilds preserving acknowledged bytes.
- **`shoaladm`** (1) and **`shoal-loadgen`** (1). The device events' reads of the cluster, and an
  object arm's events.

**[F87](../features/tablet-walk.md)'s run**, at six threads (`--no-fail-fast`), counted
**2,495** with nineteen ignored: the 2,471 F86's fixes left and the 24 F87 adds, one of them
ignored, item 241's reproduction. It failed two fixture tests under the suite's load, each passing
alone twice, as F86's run recorded for both: `canonical_digest_ignores_archive_layout_at_same_boundary`,
whose write's peer missed its deadline before any digest was compared, and
`leads_follow_the_members_lead_weights`. F87's own tests, by binary:
- **`shoal-proto`** (4). A tablet's range against `tablet_of`, a placement group's range against
  `pg_of`, and the `walk` admin kind a read whose bounds decode when left out.
- **`shoal-core`** (7). `resident.rs`'s five, a table's resident partitions held by tablet, which
  replace the whole map's shrink test, and three in `storage/fs/tests.rs`: a range scan of the
  archive map, its view as it stood, and a record read where it moved.
- **`shoal`** (12, and one ignored). A new binary, `tablet_walk.rs` (7, and item 241's reproduction
  ignored), every table kind of a standalone node walked; one in `objects.rs`, a bucket's stripe
  rows walked by placement group; and four in `cluster_fixture.rs`, copies alike, a floor, an
  install and an admin.
- **`tmdb-dataset`** (1). The loader's page check.

**[F86](../features/replicated-pools.md)'s run**, at six threads (`--no-fail-fast`), counted
**2,464** with eighteen ignored, and one `shoaladm` test written after it takes it to 2,465, and
[Resolved #237](resolved/object-store-starts-after-the-shards.md)'s reproduction to 2,466, and
the bench's pool devices to 2,467, and [Resolved #238](resolved/object-lane-backpressure.md)'s
reproduction to 2,468, and [Resolved #239](resolved/record-bases.md)'s three to 2,471; every row
below is that run's count, but for those five. It failed seven, none of them F86's own:
- three fixture tests under the suite's load, `canonical_digest_ignores_archive_layout_at_same_boundary`,
  `leads_follow_the_members_lead_weights` and `single_node_data_has_a_verified_cluster_migration_path`,
  each passing alone, as each has before; an earlier fixture run had failed
  `node_transfer_budgets_bound_concurrent_sources` and the last of those the same way;
- `deploy_render`'s group test, whose device sat inside its remote directory, which F85's check
  refuses: the test now keeps its remote directory beside its roots and device;
- three spike unit tests (`shoal-spike-bytes` and `shoal-spike-small`) whose loopback inventories run
  three control threads on cpu 0, as X3 and X8 measured them, which F86's first rule for nodes that
  share a machine refused. The rule now lets nodes share a control core and refuses a shard or an
  object cpu on any of another's cpus.

F86's own tests, by binary:
- **`shoal-proto`.** `stripes`'s twelve (labels and their marks, tags and commit identities frozen,
  every next-row function, holes, floors and ranges), the object lane's frames (3), an object lane's
  hello naming its slice, and a pin taken once; and a new integration binary,
  `stripe_model_conformance.rs`, which holds a stripe row's next states to X1's model over every
  saved schedule and generated ones.
- **`shoal-core`.** The object lane between two stores in process; the crash points named; the
  slice's whole chunk in pieces, a stage, a fold and a read taking the first label made, a record left
  undecided, and the previous state served and kept only when asked; a metadata client's id apart
  from a connection's.
- **`shoal`.** Eight in `objects.rs`, S3's, S4's consumers and S12's rows on a standalone node with
  the striped round trip and small writes, and twenty in `cluster_fixture.rs`: M15's acceptance rows
  (S7's nine, S9's four, S13's, S4's refusal, S5's, S18's two and S3's metadata cost) and a striped
  round trip across nodes. The fixture's clusters serve a second schema when their pools bind its
  bucket.
- **`shoaladm`.** Nodes that share a machine: their shard cpus as the engine picks them, judged by a
  machine's topology, a shared control core allowed and overlap refused by name, the loopback
  inventory read, units and directories apart; and `pools` saying where a pool is pinned.

**[F85](../features/devices-and-pools.md) added 80**, 2,341 → 2,421 with eighteen ignored, and
moved X9's seven feature-gated tests to `object-load`'s three. The workspace run at six threads
(`--no-fail-fast`) counted 2,417, all passing but `canonical_digest_ignores_archive_layout_at_same_boundary`,
which met the peer deadline under the suite's load and passed alone in 20 s; four unit tests were
written after the run (the object cpus' refusals, the object budget, the wire 8 gate and the
inventory's devices) and pass. Two rows below had fallen behind, `shoal-proto` by 2 and `shoal-core`
by 5, and are counted from the run:
- **`shoal-proto`, 22.** `rendezvous.rs`'s five (the table frozen, held to published values and to
  within one of libm's at every entry, `neglog2` against the logarithm, the draw and score frozen);
  `pool_placement`'s eleven, S5's four acceptance rows among them; `poolmap.rs`'s three; `devices.rs`'s
  two; and [Resolved #212](resolved/lead-score-logarithm.md)'s `the_lead_score_takes_no_logarithm_from_libm`,
  which failed on the tree before the fix.
- **`shoal-core`, 18.** The claim's four, the probe's two, the budget's, the chunk's two, the record's
  two and the slice's four on one executor; then `object_cpus_are_refused_by_name`,
  `the_object_budget_comes_out_of_node_memory` and `device_commands_wait_for_wire_8_and_apply_in_order`.
- **`shoal`, 17.** The new `devices.rs` (3, S4's claim rows), `device_store.rs` (6, S6's and S13's
  in-process rows) and `shared_flush.rs` (1, ignored: the `dm-log-writes` evidence, root only); six
  in `cluster_fixture.rs` (S4's report and failure rows, S6's two crash rows on a standalone child,
  S13's device loss and S14's readiness); and `buckets.rs`'s `stripe_key_is_the_stripe_rows_partition_key`.
- **`shoaladm`, 5.** The bench copy moving every device (S15), the bench's device scripts, `status`'s
  device lines, the `pools` action, and the inventory's devices held clear of every root.
- **`shoal-loadgen`, 1.** `compare_refuses_another_pool_shape` (S15).
- **Behind `object-load`, 3.** The plan and the percentiles in `object_load.rs`, and
  `object_load_report.rs`, the reference cell beside the store's load with its measured window.
`deploy_render.rs`'s group test now renders a device and an object cpu and claims them.
The fixture's `torn_apply_is_written_again_from_the_journal` arms its tear on the slice's chunks:
armed on the whole device it was crossed now and then by the pool's background refill, and the
apply went through untorn.

**[F84](../features/replication-lane-handoff.md) added 10**, 2,331 → 2,341 with seventeen ignored,
[Resolved #236](resolved/replaced-link-answers.md)'s reproduction among them:
- **`shoal-proto`, 2.** `a_hello_names_the_slot_its_frames_are_for` and
  `a_hello_from_before_the_slot_names_none`: the slot as itself plus one in the hello's two bytes
  that were reserved, and zero as none, moving no other field. `a_peer_hello_and_its_ack_round_trip`
  now carries a slot.
- **`shoal-core`, 5.** The peer tests' `the_listener_hands_a_replication_lane_to_its_slots_host`,
  `a_hello_names_its_slot_to_the_acceptor` and `a_lane_given_up_after_its_hello_loses_no_frame`,
  the last over two executors and the real handshake. The replication network's
  `an_answer_completes_the_rpc_on_its_own_slots_link` and item 236's
  `a_late_answer_from_a_replaced_link_completes_nothing`, which failed on the tree before the fix.
  `what_a_query_carries_between_shards_is_send` asserts `HandedLane` too.
- **`shoal`, 3.** The fixture's `replication_lanes_are_read_on_the_executor_hosting_their_slot`,
  `replication_lanes_are_handed_over_under_ktls` and
  `a_restarted_nodes_lanes_are_redialled_and_handed_again`. With the handoff switched off, all
  three failed: on the first, node zero had read 512 replication requests for another executor's
  slot against 174 for its own.

The glommio fork's `tcp_stream_into_raw_fd_moves_to_another_executor` is the fork's, outside this
count. The workspace run at six threads, with `--no-fail-fast`, failed two fixture tests that each
failed this way before and passed alone: `single_node_data_has_a_verified_cluster_migration_path`,
267 of 400 records restored under load, as in [F65](../features/query-figures-home-tab.md)'s run
(item 117's loop), which passed alone three times, and `device_faults_do_what_they_say`, node two
not yet ended by its torn write, which passed alone twice. It also failed the acceptance-table
check once, on a row this change first put in the transport chapter's table with a milestone that
chapter does not have; the row went into the chapter's invariants instead, and the check passes.

**[F83](../features/rack-and-zone-domains.md) added 5**, 2,326 → 2,331 with seventeen ignored:
- **`shoal-proto`, 1.** `domains.rs`'s `a_level_left_out_is_the_nearest_named_below`: a level left
  out read as the nearest one below it named, tagged with its level, and a record naming nothing
  standing nowhere. The three F81 tests in that file gained a rack and a zone, and a `row:` where
  they refused a `rack:`; `pools.rs`'s documented shape reads `rack` and `zone`.
- **`shoal-core`, 2.** The planner's `the_planner_spreads_sets_over_racks_and_zones` and
  promotion's `promotion_spreads_the_voters_over_racks_and_zones`. F81's two, given hosts as the
  record's map, pass with their expectations unchanged, and the `cluster:` block's test reads a
  rack and a zone.
- **`shoal`, 1.** The fixture's `a_drain_and_a_voter_seat_spread_over_racks`, run first with the
  planner's and promotion's levels above the host switched off, when node one's three sets split
  two to one between the spare in a voter's rack and the spare in a rack of its own.
  `a_member_reports_its_failure_domain` now names a rack and a zone and restarts a node into
  another rack.
- **`shoaladm`, 1.** `racks_and_zones_resolve_over_the_group_and_nest`: a rack and a zone resolved
  node, then group, then left out, and a host in two places or a rack in two zones refused naming
  both nodes.

Four existing tests now hold the feature too: the renderer's file names a rack and a zone only
when given, the wizard's round trip carries them, the cluster model draws their columns and counts
only once a member names one, and `deploy_render`'s group split reaches the engine's
`cluster.failure_domains` with both. The workspace run at six threads, with `--no-fail-fast`,
passed 2,330 of 2,331. It failed `automatic_removal_and_rejoin_preserve_fencing` once: its expiry
plan completed, but one step's move had spent its stale-version retries and been planned again,
and the test asserts no step failed. It passed alone three times, and is filed as
[item 234](resolved/fixture-order-under-load.md).

**[F82](../features/root-capacity.md) added 8**, 2,318 → 2,326 with seventeen ignored, one of them
[Resolved #232](resolved/former-leader-capacity.md)'s, found and fixed in the same change:
- **`shoal-proto`, 3.** `capacity.rs`: a root's documented shape read and a bare one defaulted, a
  use a later build names read as unknown and a report from before F82 standing for everything,
  and a move judged on every root by its uses.
- **`shoal-core`, 2.** `conf.rs`: every root listed with its uses, and an install judged on its own
  table's roots or, for a volatile table, the primary's; `control/capacity.rs`: every root measured
  on its own, a full disk under one moving no other's figure. The planner's unit test gained four
  cases, by a root's path and uses.
- **`shoal`, 3.** The fixture's `every_root_reports_its_free_bytes` and
  `a_full_archive_root_refuses_a_stream_and_blocks_a_drain_by_name`, each on a `split_roots()`
  cluster, and `a_former_control_leader_answers_no_capacity_it_no_longer_hears` for item 232. The
  second was run with each half of F82 reverted. With the receiver judging the primary alone, the
  spare installed a stream onto its full archive root. With the planner given each member's first
  root alone, the drain planned two moves onto it and never blocked. The third failed against the
  tree without its fix, the former leader answering a member's figure from before it lost the lead.

Two existing tests hold the feature too. The planner's `the_planner_drains_balances_and_blocks`
judges every root, and the cluster model's `the_cluster_model_reads_the_admin_frames` reads and
draws each member's roots, and none from a frame before F82. `free_bytes_reads_the_filesystem_and_the_override`
now takes a lock it shares with the new capacity test, since the override is process-wide.
The workspace was run twice at six threads. The first run stopped at the fixture, 162 of 163
passing, `leads_follow_the_members_lead_weights` at its deadline under load (3 of 9 groups); that
test passed alone three times. The second, with `--no-fail-fast`, ran all 2,326: 2,322 passed and
four fixture tests failed under load, each with a failure this page or [item 142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host)
has recorded before:
- `canonical_digest_ignores_archive_layout_at_same_boundary`: a peer that did not answer within the
  deadline;
- `single_node_data_has_a_verified_cluster_migration_path`: 117 records restored against 400;
- `unplaced_member_forwards_every_query`: readiness read before the placement was initialized;
- `node_transfer_budgets_bound_concurrent_sources`: 1,589,450 bytes received in 1.6 s against a
  bound of 1,507,453, before any of its free-bytes steps.

The last two passed alone, the budget test twice and the unplaced member once in two.

**[F81](../features/failure-domains.md) added 9**, 2,309 → 2,318 with seventeen ignored:
- **`shoal-proto`, 3.** `domains.rs`: the documented shape read and a rack refused, a host that
  cannot be one refused, and a host resolved to the named one or the machine's.
- **`shoal-core`, 3.** The `cluster:` block's `failure_domains` parsed and a bad host refused; the
  planner spreading a drain and a rebalance over hosts; voter promotion spreading over hosts, a
  host changed at a restart committed with it.
- **`shoal`, 2.** The fixture's `a_member_reports_its_failure_domain` and
  `a_drain_and_a_voter_seat_spread_over_hosts`, the second run first with the drain's host key
  switched off, when node one's three sets split two to one between the learner beside a voter and
  the one alone on its host.
- **`shoaladm`, 1.** A host resolved node, then group, then name, and a bad one refused.

Four existing tests now hold the feature too: the wizard's round trip carries `failure_domains`,
the renderer's file names each node's host, the cluster model reads the host column, and
`deploy_render`'s group split reaches the engine's `cluster.failure_domains`; the configuration
page's documented block gained `failure_domains: {}`, which
`documented_cluster_defaults_match_policy_bootstrap` holds to the default. The workspace run at six
threads, with `--no-fail-fast`, failed one fixture test on load, as F80's did:
`canonical_digest_ignores_archive_layout_at_same_boundary`, on a peer that did not answer within the
deadline. A run before it failed `single_node_data_has_a_verified_cluster_migration_path` once, a
restore that had applied 267 of an export's 400 records when it was read; it passed in the second
run and four times alone. Both run on one host, where the preference chooses what it chose before.

**[Resolved #229](resolved/hotpath-build.md) added 1 behind `hotpath`**, a default run's 2,309
unchanged: `hotpath_profile.rs`'s `a_grid_arm_profiles_the_compactor`, the first test built with
that feature. It runs a grid arm at smoke scale through the instrumented `shoal-workload` and holds
the profile to the compactor's scopes. For [Resolved #231](resolved/compactor-loop-profiled.md),
filed and fixed in the same change, it also holds the compactor's job loop out of the profile; with
that loop's skip taken out it fails, naming the loop's 81.1 s over a 21.0 s run. The scratch
configuration the two server-starting tests share moved from `stage_join.rs` to
`tests/common/mod.rs`, and `stage_join.rs`'s two pass on it. The runbook's feature line compiles
whole again. Two lines beside it compile `shoal-core` and the bench schema with `hotpath` at a
recursion limit of 112, which fails once a chain of futures comes within four of the compiler's
128.

The workspace run at six threads passed 2,307 of 2,309 with seventeen ignored. It failed two
fixture tests that its predecessors' runs record:
- `single_node_data_has_a_verified_cluster_migration_path` restored 267 of 400 records
  ([item 142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host)'s shape)
  and passed alone;
- `a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver` found node two leading the
  group whose election it arranges by timing. It failed again run beside the first, then passed
  alone four times of four, in 12 s each.

**[Resolved #227](resolved/stage-profile-build.md) added 1 behind `stage-profile`**, the
feature-gated count 14 → 15 and a default run's 2,266 unchanged: `stage_join.rs`'s
`a_sorted_grid_arm_reports_its_durability_stages`, the sorted table's grid arm at smoke scale, the
first test to run `PersistentSortedTable::get_flushed`'s stage loop. The unsorted arm's
`a_grid_arm_joins_its_stage_records` now asserts its writes' durability phases too: with the loop
removed it fails naming `durable_write`, where before it passed on `durable_rotated`. The runbook's
`cargo check -p shoal-bench --features stage-profile,hotpath --all-targets` ~~compiles again~~ compiles
with `stage-profile` alone; with `hotpath` it ~~does not, at this commit or before~~ did not until
[Resolved #229](resolved/hotpath-build.md), and
the `stages.rs` row below had said eight for two changes; it is ten. The feature's run counts 460
`shoal-bench` unit tests against a default run's 447, and two in `stage_join.rs`. The workspace run
at six threads failed one fixture test, `single_node_data_has_a_verified_cluster_migration_path`,
whose restore judged 267 records of 400 (the shape [item 142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host)'s
row records), and a first run stopped at that binary had also failed
`canonical_digest_ignores_archive_layout_at_same_boundary` on a peer deadline, as F77's to F79's
runs did. Both passed alone. Neither runs a line this change touches: a default build does not
compile the loops it fixed.

**[Resolved #230](resolved/object-connection-held.md) added 1**, 2,308 → 2,309:
`objects.rs`'s `object_operations_share_a_connection_while_they_wait`, which puts every answer a
quarter of a second late through a delay line and holds six stats on one connection set apart to
one round trip, not six.

**[F80](../features/object-wire.md) added 42**, 2,266 → 2,308 with seventeen ignored, the new one
the `bucket()` example in `shoal-client`'s docs, which names a schema the doctest does not have.
Three of the 42 are [item 228](resolved/aligned-records.md)'s, resolved in the same change, and two
more of its tests are in a new binary, `aligned_records.rs`:
- **`shoal-proto`, 17.** The checksum (4), the object codec and `judge_op` (6), the pools (5),
  `object_id` and an entry found by its whole path (2).
- **`shoal-core`, 4.** Item 228's three, and a lane's id told from a connection's.
- **`shoal`, 11.** The new `objects.rs` (8: six of the nine acceptance rows, a round trip and a
  restart), the new `aligned_records.rs` (2), and the fixture's
  `pool_policy_is_committed_and_a_joiners_copy_is_ignored`.
- **`bench-dataset`, 4.** The new `objects.rs`: two acceptance rows, a capture, and a paced stream
  beside an object arm.
- **`shoal-loadgen`, 5.** The generator, descriptions and mixes (4), and the object arms' ids.
- **`shoaladm`, 1.** Object mixes named alone choosing the run.

The workspace run at six threads failed three tests. `client_disconnect.rs`'s
`a_client_that_leaves_is_forgotten_by_every_shard` counted every shard's object lane as a
connection, "[10, 10]" for eight. The count now leaves lanes out, and the test passes unchanged.
Two fixture tests failed on load, as F77's to F79's runs did:
- `canonical_digest_ignores_archive_layout_at_same_boundary`, on a peer that did not answer within
  the deadline;
- `repair_is_authorized_versioned_and_resumable_by_id`, on a node whose repair record was still
  scrubbing when it was read.

Both passed alone. The lane test, the args test and the paced test were added after that run, and
pass in their own.

**[F79's lab figures](../features/bucket-schema.md#performance) added 1**, 2,265 → 2,266 with
sixteen ignored: `shoal-spike-rows`' `t3_is_not_taken_without_the_size_leg`, since M12's run of X10
took the rate and rows legs alone and the report had judged the absent size leg as finding no knee.

**[F79](../features/bucket-schema.md) added 20**, 2,245 → 2,265 with sixteen ignored, one more than
F78's count says and none of them F79's: every binary's ignored tests are listed by the run, and they
sum to sixteen. Five are `shoal-proto` unit tests: the generated rows' content archived to frozen
bytes and `path_key` frozen in `objects.rs`, `BucketId` frozen, and the catalog's bucket grants and
its refusal of a generated table or an unknown bucket. Three are `shoal-core`'s: the authorizer's
bucket privileges and its mask on generated tables, the control state's committed bucket grants,
and a bucket's two tables adding their groups and no others in `map.rs`. Six are `shoal`
integration tests: the new `buckets.rs` (S2's `bucket_field_generates_its_two_tables`,
`bucket_declaration_moves_the_fingerprint_and_its_binding_does_not` and
`bucket_ids_are_stable_under_field_order`, the generated rows' sizes, and a start refused by a grant
on a generated table or an unknown bucket) and `fingerprint.rs`'s `schema_ids_are_frozen`, taken
before the macro's refactor. Two are `shoal-client-check`'s, S2's
`client_half_with_a_bucket_links_no_engine` and the client half's frozen ids. Four are doctests: the
three on `shoal::Bucket`, a compiling schema and two `compile_fail` twins, and `Grants::grant_on`.
The fixture at six threads failed one test in the workspace run,
`canonical_digest_ignores_archive_layout_at_same_boundary` (a peer that did not answer within the
deadline, as in F77's and F78's runs), and it passed alone. The runbook's feature-gated lines found
[item 227](resolved/stage-profile-build.md):
the `stage-profile` build of the engine ~~has not compiled~~ had not compiled since F75, since
resolved.

**[F78](../features/object-harness.md) added 11, and [Resolved #93](resolved/archived-partition-hash.md)
2 before it**, 2,232 → 2,245 with fifteen ignored. Item 93's are the two `compile_fail` doctests
on `shoal::traits` that fail if the archived partition hash comes back. F78's, M11's: seven in
`shoal-model`, the six of the new `byte_ledger.rs` (S16's `byte_ledger_judges_the_three_outcomes`
over hand-written histories, ranges refused off a granule's edge, objects judged apart, writes
overlapping in time ordered once, the search's bound, a history judged again from JSON) and the
ledger's CRC-64/NVME held to its check values; two in `cluster_fixture.rs`, the emptied directory
and the flipped bit each against itself, while `device_faults_do_what_they_say` gained both faults
on a node; and two in `acceptance_tables.rs`, S16's `object_acceptance_tables_name_real_tests_and_valid_gates`
and the parser's struck names and whole numbers. The fixture at six threads failed three tests in
the workspace run - `device_faults_do_what_they_say` at the torn step it had before F78 ("node two
ended otherwise than a torn write ends it", its exit code not yet read), `canonical_digest_ignores_archive_layout_at_same_boundary`
(a peer that did not answer within the deadline) and `a_stalled_leader_hands_its_lead_on_first`
(one write reached the stalled leader's dead core in 2.9 seconds) - and all three passed run
together alone.

**[F77](../features/authorization.md) added 19**, 2,213 → 2,232 with fifteen ignored. Seven are
`shoal-proto`'s: five unit tests over the grant catalog (privileges parsed by name, read and write
apart, a catalog read from YAML in both shapes and refusing what it does not know, grants and
revokes changing only what they name, a grant on a table nobody serves refused) and two doctests,
`Privileges::parse` and `Grants::grant`. Three are `shoal-core` unit tests: the authorizer's
compilation, the control state's seeded grants changed by committed operations, and grants read
through the config loader. Six are the new `shoal/tests/authorization.rs` against a standalone
server, and one is the fixture's `grants_hold_on_every_node_and_change_by_committed_operations`.
Two are `shoaladm`'s, the command line's grammar and an inventory's users and grants.
`deploy_render.rs` renders a user and a grant in place, and `auth.rs` and `tls.rs` grant their user
every table through `utils::build_auth_config`, since a principal holds nothing it is not granted.
The fixture at six threads failed three tests in each of two runs - `canonical_digest_ignores_archive_layout_at_same_boundary`
(a peer that did not answer within the deadline), `leads_follow_the_members_lead_weights` (3 of 9
leads at 4:1:1) and `single_node_data_has_a_verified_cluster_migration_path` (250 of 400 restored)
in the first, `device_faults_do_what_they_say`, `node_transfer_budgets_bound_concurrent_sources`
and the migration test again in the second - none of which authenticates, so the check is one
length load for them; each passed alone.

**[F76](../features/paged-archive-map.md) added 13**, 2,200 → 2,213 with fifteen ignored. Ten are
`shoal-core` unit tests over the paged index (`fs/index/`): the filter's lack of false negatives and
an empty filter, a page's round trip and what fits in one, and six over the index itself (the newest
value across the delta and runs, a tablet scan against the whole index filtered, a lookup across a
flush and a merge answering as of its start, an orphan run removed at open, a torn page refused, and
resident bytes bounded at 200,000 partitions). One is `fs/tests.rs`'s map from before paging refused
by name, and `map.rs`'s tests were rewritten for the paged map: O83's slot size test went with the
slot, the fold test became `the_map_is_flushed_by_its_delta_and_its_log`, the archive ordering test
gathers in one pass, and a replay over its own commit is new. Two are the new
`shoal/tests/paged_archive_map.rs`. `utils::build_config` pages every integration test's maps at a
delta of 256 and `build_pressured_config` at sixteen with no cache, so the persistent table,
resident read, backlog, rehome and conditional write suites all read through runs on disk. The
first run of them hung `a_compaction_that_meets_an_unreadable_archive_is_tried_again` in both table
suites: a flush deleted the map's intent log under an archive directory the test made unreadable,
and ended the compactor. A flush keeps the log since ([F76](../features/paged-archive-map.md#design-choices)).
The fixture at six threads failed `device_faults_do_what_they_say` in the first run (node two not
yet ended by its torn write), as before F74, and on the final build
`single_node_data_has_a_verified_cluster_migration_path` (267 restored against the export's 400, the
#142 deadline, as before), `node_transfer_budgets_bound_concurrent_sources` (a group elected no
leader within the write's deadline) and `unplaced_member_forwards_every_query`; each passed alone,
the migration test four times.

**F75's clean path added 1**, 2,199 → 2,200 with fifteen ignored: `a_client_that_reads_every_answer_cancels_nothing` in `cancel.rs`, which holds a client that reads every answer to sending no cancel, after F75's first lab pass found reads at a bundle of one lower on its side ([F75](../features/client-cancel.md#performance)).

**[F75](../features/client-cancel.md) added 36**, 2,163 → 2,199 with fifteen ignored. Seven are
`shoal-proto` unit tests: the cancel frame and a cancel of another shape refused, the capability
bits pinned and the client decoder letting a cancel through, the peer capability optional and the
peer frame's round trip, and figures from before F75 decoding; `Cancelled` joined the pinned
error codes in place. Twelve are `shoal-core` unit tests: seven over the cancel board (the empty
fast path, the attempt bound, attempt zero, a raised bound, expiry, the cap, a connection's scope),
three over `Outbox::cancel`, an abandoned answer's clock, and the cancel rates. Six are
`shoal-client` unit tests over a dropped stream's cancels, the capability, a queued cancel ahead of
the next frame, an acknowledgement never delivered, a query stream's bundles, and the bounded set
of recent cancels. Ten are the new `shoal/tests/cancel.rs`, against held shards over raw sockets
and through the client, and one is the fixture's `a_cancel_follows_a_forward_to_the_node_that_holds_it`.
`intent_log_failure.rs` and `storage.rs`'s flushed-tuple test changed shape in place for the
attempt every flushed answer now carries, and shoaladm's metric tests count the three cancel
metrics. The first workspace run at six threads failed three fixture tests:
`a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver` (an election the source lost) and
`single_node_data_has_a_verified_cluster_migration_path` (a restore that read 267 of 400 records)
passed alone, and `fixture_faults_cover_directed_links_and_reconnects` failed alone too: a write
raced against a timeout on a paused server was cancelled with the dropped future and refused, which
is why a cancel never stops a write. The second run passed every test binary; its `shoal-client`
doctests did not compile, from an import a formatting pass had dropped mid-run, and passed once it
was put back.

**[Resolved #223](resolved/leader-hints-lapse.md) added 2**, 2,161 → 2,163 with fifteen ignored: the
`shoal-client` unit test `a_hint_lapses_back_to_the_preferred_leader`, and the fixture test
`a_routed_clients_strong_reads_follow_a_lead_moved_back`, which failed on the unfixed tree with 106
of 300 routed `Quorum` reads asking a barrier of another node once every lead was at its preferred
leader. `shoal-loadgen`'s `only_a_failure_that_says_to_try_again_is_retried` gained an assertion,
the bench driver retrying `StaleTopology` as the client does. The workspace run at six threads
after it passed 2,162: `node_transfer_budgets_bound_concurrent_sources` failed under the suite's
load with a group that "elected no leader within the deadline", as it has before, and passed alone.

**[F74](../features/client-routing.md) added 23**, 2,138 → 2,161 with fifteen ignored. Seven are
`shoal-proto` unit tests: the placement rule moved there (a key's tablet, distinct copies on the
primary's shard, the lead following the weights, the rendezvous score frozen), the route table
(a frame routed by the rule; holders skipping a configuration's, a quarantine's and a member down),
and a leader hint sized after its token; the frame's round trip and the flag bits were extended in
place. Two are `shoal-core` unit tests: `routes_agree_with_the_map_for_every_table_and_tablet`, 120
seeded maps held to the server's map for every table and tablet, and `tracker_derives_hop_rates`.
Nine are `shoal-client` unit tests: eight over the router (runs that keep their offsets, reads at
`One` sticking to their run, the weighted leader and its fallbacks, a hinted leader followed, a
multi-key get going whole, the client's own endpoint as a bundle's home, suspicion, undialable
addresses) and item 220's `a_stale_topology_refusal_is_tried_again`. One is `shoal-loadgen`'s
`routing_reads_back_as_what_it_measured`. Four are fixture tests: routed writes and strong reads
hopping nothing at a factor of three, a bundle split into runs answering every index in order at a
factor of one, a routed client surviving a killed member, and one following the leader its writes
are told of before the leads settle. The first workspace run at six threads (`--no-fail-fast`), on
the tree before the hints, failed `shoaladm`'s `every_metric_reaches_the_view`, since its figures
carried no hop rates for the three metrics F74 added; they were given rates. The final run passed
2,160: `single_node_data_has_a_verified_cluster_migration_path` failed under the suite's load with
*133 against 400*, the #142 deadline, as it has before, and passed alone. In the first run
`device_faults_do_what_they_say` (node two not yet ended by its torn write) and
`leads_follow_the_members_lead_weights` (4 of 9 groups) had failed the same way, and each passed alone.

**[The contract agreed](../object-storage/contract.md#before-m11-the-contract-agreed-and-q27s-path-modelled-2026-10-09)
added 12**, 2,126 → 2,138 with fifteen ignored, all in `shoal-model` over the stripe model's small
write in its commit ([the small write](../object-storage/stripe-model.md#a-small-write-in-its-commit)).
Eleven are unit tests: the path no deviation and named in a variant only when taken; each of its
seven rules as one might write it deviating in its own name; a policy saved before the path
existed reading as staged; a small write's bytes committed into the row over its labels and a second
merging over them, a staged write taking them out; a clear refused at another sequence or label,
moving the sequence and marking the rest missed; a tombstone taking the bytes; and the holder's
rules, each the repair of a run the search broke or the record of one it rests on: a fold answered
once synced and applied as any record, a fold standing on any label of its chain, a fold onto
another base refused, a record the pending bytes fold from kept, and a read answered from a label
they fold from with the fold telling the holder it is committed. One is `stripe_model.rs`'s
`a_small_write_in_its_commit_folds_and_clears`; M11's two acceptance tests and
`a_commit_compares_only_the_sequence_and_the_generation` run the path too. The workspace run at six threads
(`--no-fail-fast`) passed 2,135. `a_move_asked_again_rebuilds_its_learner_from_nothing`,
`mixed_table_bundle_resolves_each_table_policy` and `unplaced_member_forwards_every_query` failed
under the suite's load, as each has before; the fixture uses only the tablet model's oracle, which
this left as it was. Each passed alone, the last on its second try, and three times more.

**[X12](../object-storage/recovery-scrub-rates.md) added 12**, 2,114 → 2,126 with fifteen ignored,
all `shoal-spike` unit tests over its throwaway device harness (`cargo test -p shoal-spike
device::`). Six are in `stripes.rs`: a 2+1's and a 4+2's summaries encoding to their parity's, and
a changed parity byte seen, with a pair of flips that cancel shown as the summary's blind spot;
the same for a summary folded to one block; every position of a 2+1 and a 4+2 rebuilt byte for
byte on a kept plan; a header round tripped, with its table naming exactly the unit changed; and
the planted faults where the walks expect them. Four are in `paced.rs`: the allowance holding one
piece after a stall and keeping its rate, the gauge waking its waiter only when the last operation
leaves, and seeded Poisson slots. One in `report12.rs` holds the hours a rate means. The workspace
run at six threads (`--no-fail-fast`) passed all 2,126.

**[X9](../object-storage/table-latency.md) added none to a default run**, 2,114 with fifteen ignored
as before, and **7 behind `--features x9`**, which only its harness builds. Six are unit tests in
`shoal-core/src/server/x9.rs`: the plan read from its variables and every malformed one refused by
name; a stripe due once its bytes are earned at the rate; a stripe's steps covering every byte
once, a unit or a piece of one at a time; the parity of a stripe encoded in steps, by unit and by
piece, byte for byte one encode's, and every checksum the unit's own, with CRC-64/NVME's published
check value; a window between two marks holding only what fell between them; and a spread taken by
nearest rank. The seventh is `shoal-bench/tests/x9_report.rs`, which runs the reference cell at a
hundredth of its data beside work on the table shards and on a core of its own and reads both
reports: a runner a shard, six units written a stripe, fourteen offers a stripe, and a measured
window. The workspace run at six threads (`--no-fail-fast`) passed 2,113;
`single_node_data_has_a_verified_cluster_migration_path` (*133 against 400*, item 117) failed under
the suite's load and passed alone in 8 s, as it did for X3 and X8.

**[X8](../object-storage/small-writes.md) added 33**, 2,081 → 2,114 with fifteen ignored, all in the
new `shoal-spike-small` and all over its throwaway harness. Thirty-one are in its library: a write's
bytes the same however they are filled, named by key and write, and SplitMix64's from the first
word; a key's hash its row's, a tablet the top twelve bits, no two workers sharing a key or a slot,
and no two cells a space; a staged commit carrying no bytes, an inline one carrying exactly the
write's, and the rows archiving to their stated shapes; the holder's frames round-tripping and a
bad one refused, and its journal's ring wrapping whole records; a gate holding a writer until a
permit returns, and every completion counted while the window counts only its own; every offset
inside its chunk and the paths named as the records name them; a holder beside its node, a cpu's
sibling read from the kernel's list, and a holder's leaf and the driver's trusting each other;
only physical interfaces summed, a process's cpu read from its stat, a disk's flushes summed, and a
tablet routed to its group's leader; the local nodes never sharing a listener, a core or a root;
an interval read from its rounds and a summary in microseconds; and a side winning only wholly,
the crossover following the last inline win, the three verdicts, and a report rendered and judged
from records. One is in the `x8` driver and one in `x8-holder`, every command and argument named
once; the ignored `print_archived_sizes` prints the rows' archived sizes. The workspace run at six
threads (`--no-fail-fast`) passed 2,113; `single_node_data_has_a_verified_cluster_migration_path`
(*150 against 400*, item 117) failed under the suite's load and passed alone, as it did for X3.

**[X3](../object-storage/bytes-through-groups.md) added 19**, 2,062 → 2,081 with fourteen ignored,
all in the new `shoal-spike-bytes` and all over its throwaway harness. Eighteen are in its library:
a row's bytes the same however they are filled, named by key and write, and SplitMix64's from the
first word; keys falling where they should, a stripe row holding its size, and every kind's name one
the workload accepts; fio's script writing beside the root and its write rate read; the depth's
rule and the memory settings; only physical interfaces summed, a process's cpu read from its stat,
and a device's role its roots'; the local nodes never sharing a listener, a core or a root; an
interval read from its rounds; and T1 judged round by round, T2 needing every host, and the design
moving only if both fire. One is in the `x3` driver, every command named once. The workspace run at
six threads (`--no-fail-fast`) passed 2,079; `single_node_data_has_a_verified_cluster_migration_path`
(*267 against 400*, item 117) and `a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver`
(*node 2 leads*, an election the test arranges by timing) failed under the suite's load and passed
alone, filed under [#142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host).

**[X1](../object-storage/stripe-model.md) added 33**, 2,029 → 2,062 with fourteen ignored, all in
`shoal-model` and all over the stripe model, the one spike's code that is kept. Twenty-six are unit
tests: the layouts' positions and the byte algebra (a change folded twice undoing itself, a decode
over mixed chunks refused); every setting, documented rule and progress question deviating in its
own name, and a policy surviving JSON; a moved row refused, a retry answered as it was, a fence and
a stamp refusing a stale writer, a tombstone moving the sequence where a deleted row set it back,
and a truncate refused at another epoch or size; and the holder's rules, each the repair of a run
the search broke: a stage against another label refused, a stage taken twice once, a replay and a
torn apply writing the same chunk, no label applied below the chunk's, an answer only for its own
position, a discard only on a row past the record's base, a record a named label stands on kept,
a staged copy outliving an apply a fact excludes, and a record whose base is gone replaced by a
stage of its label. Seven are `stripe_model.rs`, M11's two acceptance tests among them
([X1](../object-storage/stripe-model.md#the-schedules)). The workspace run at six threads
(`--no-fail-fast`) passed 2,061; `single_node_data_has_a_verified_cluster_migration_path` failed
under the suite's load (*267 against 400*, item 117) and passed alone.

**[X13](../object-storage/benchmark-shape.md) added 7**, 2,022 → 2,029 with fourteen ignored, all
`shoal-spike` unit tests over its throwaway harness: in `driver/generate.rs`, every generator seeking
near and far, two objects and two seeds giving other bytes and a stamp carrying its object and
offset, every published generator meeting its published reference, and the digest being CRC-64/NVME
by its check value; in `driver/dataset.rs`, a description's sizes repeatable and inside their
distribution, every doubling and the table's weights drawn, and a digest following every field. The
workspace run at six threads (`--no-fail-fast`) passed all 2,029.

**[Resolved #213](resolved/x11-setup-fifo.md) added 1**, 2,021 → 2,022 with fourteen ignored:
`a_small_first_setup_round_trips`, a `shoal-spike` unit test that asks X11's setup frame for small
frames first at every window X11 ran and reads it back as asked. The workspace run at six threads
(`--no-fail-fast`) that counted it also carried X13's harness, and passed all 2,029 with fourteen
ignored.

**[F73](../features/bodies-across-frames.md) added 40, and the spikes before it 20 that no count
had taken in**, 1,962 → 2,021 with fourteen ignored, counted from `cargo test --workspace -- --list`
(2,035 with the ignored, which the listing includes). F73's forty:

- `shoal-proto` unit (15): fourteen in the new `protocol/stream.rs` - a stream kept to its end,
  each fault, a refused stream drained and its id freed, reserved and windowed bytes, the
  splitter, the data preamble and the body bound's byte - and `a_hello_without_streams_reads_as_none`.
- `shoal-core` unit (12): three over `BodyAssembly` in `request_body.rs`, five over the new
  `shard/outbox.rs` (a small answer between a stream's frames, no starvation, one stream an id,
  the interleave, the unstarted count), and four over the stream settings in `conf.rs`.
- `shoal-client` unit (2): `StreamConfig`'s refusals, and a streamed answer assembled between
  other frames, its framing counted and its buffer aligned.
- `shoal` integration (11): the new `streamed_bodies.rs` (9), a stream under kTLS in `tls.rs`, and
  `a_long_answer_is_streamed_through_every_node` in `cluster_fixture.rs`.

The twenty were not F73's. Three are `shoal-spike` unit tests over X11's throwaway frame codec
(`shoal-spike/src/stream/wire.rs`); seventeen are X10's `shoal-spike-rows`, sixteen in its library
and one in its `x10` driver, and its ignored `print_archived_sizes` is the fourteenth ignored test.
Neither spike moved this header when it landed. The fixture binary alone at six threads passed 146
of 148: `leads_follow_the_members_lead_weights` (a balancer's 120 second deadline, *4 of 9 groups*)
and `single_node_data_has_a_verified_cluster_migration_path` (*283 against 400*, the deadline F71's
run also met) both passed alone. The workspace run at six threads (`--no-fail-fast`) then passed
2,019 of 2,021: the migration test again, which passed alone, and `no_bare_kanal_receive_is_raced`,
which X11's spike client had failed since it landed. Its writer raced two tokio `recv()` calls in a
`select!`; tokio's are cancel safe, but the scan judges every raced `.recv()` by its text, which is
the point of it. The writer now polls both queues in one `poll_fn`, in the same order, and the
scan passes.

**[F71](../features/bench-device-memory.md) and [F72](../features/bench-paced-stream.md) added
13**, 1,949 → 1,962 with thirteen ignored, counted from `--list` and from the workspace run.
Seven are `shoaladm` unit tests: six in the new `bench/devices.rs`, covering the script (its
quoting, a real directory resolved on this machine, and the same script under sh, bash, dash and
zsh), a read parsed, two reads made a delta, and two roots on one device counted once; and one in
`bench/args.rs`, a paced stream by flag or spec. The zsh test failed with `command not found:
head` on the first version, which the lab found. Four are `shoal-loadgen` unit tests:
- a paced slot schedule;
- a paced spec read and judged;
- a run's devices, memory and paced stream round tripped;
- the same three compared.

Two are a **new** `bench-dataset` binary, `paced.rs`. One holds a paced stream to its rate,
second by second, beside a closed loop, with its windows its own. The other is a
`shoaladm bench run --addr --paced` capture. `stats.rs` and `bench_run.rs` each gained
assertions: a member's memory sampled, and a run by `--addr` saying it has no devices. The
workspace run at six threads (`--no-fail-fast`) passed 1,960 of 1,962. Both failures are
accounted for:
- `bench_wizard.rs`'s review was failed by this change's own reworded attach refusal, which now
  names what inserts and passes;
- `single_node_data_has_a_verified_cluster_migration_path` failed at the #142 deadline (*267
  against 400*) and passed alone.

**[Resolved #210](resolved/bench-preload-frame.md) added 2**, 1,947 → 1,949 with thirteen ignored,
counted from `--list`. One is `bench_run.rs`'s `wide_rows_preload_in_bundles_a_frame_carries`, a
`shoaladm bench` run of rows of 1.1 MiB through a link that stops once, which preloaded 36 of 100
rows on the tree before the fix; the other is a `shoaladm` unit test of the preload's bundle. The
workspace run at six threads (`--no-fail-fast`) passed 1,948 of 1,949. The one failure was
`leads_follow_the_members_lead_weights` at its deadline (*4 of 9 groups led*, against five
needed), the test F70's run met in the same place, which passed alone twice.

**[F70](../features/storage-faults.md) added 5 and 1 ignored**, 1,942 → 1,947 with thirteen
ignored, counted from `--list`. Four are `shoal-core` unit tests in `server/faults.rs` (a fault
held to its directory, a full disk charging growth, a lost device failing every operation, a
torn write cutting one write once), and one is `cluster_fixture.rs`'s
`device_faults_do_what_they_say`, a full disk, a lost WAL and a torn WAL write each doing to a
node what it says. The ignored one is a **new** binary, `kernel_faults.rs`, which needs
passwordless `sudo` and holds the full disk and the lost device to a real one behind
device-mapper; it passed on europa and titan. The glommio fork's own test of the hook,
`a_hook_fails_and_tears_only_its_directory`, is the fork's and is not counted here. The
workspace run at six threads that closed the object storage prerequisites (`--no-fail-fast`)
passed 1,945 of 1,947. The two failures were fixture tests that pass alone:
`single_node_data_has_a_verified_cluster_migration_path` at the #142 deadline (*250 against
400*), and `node_transfer_budgets_bound_concurrent_sources`, which passed alone three times. A
second run of the fixture failed `leads_follow_the_members_lead_weights` in its place, which
passed alone twice. All were timing under load.

**[F69](../features/driver-operation-kinds.md) added 8**, 1,934 → 1,942 with twelve ignored,
counted from `--list`. Six are `shoal-loadgen` unit tests: two frozen on the tree before F69 and
passing on it (a read and insert workload's arm ids, written form and spec digest, and its
first 256 picks for four workloads), and four over what F69 adds (a supplied kind weighed,
picked, seeded and refused when unknown; kinds and bytes added and summarized; a summary from
before F69 still reading; kinds and bytes compared). Two are a **new** `bench-dataset` binary,
`driver_kinds.rs`: a kind the test supplies run beside reads against a node in process, and the
driver's bytes both ways held equal to a proxy counting every query and answer frame on the
wire. `shoaladm`'s `a_custom_workload_is_added_and_builds` now refuses a kind the schema does
not supply where it refused a name that did not parse.

**[Resolved #202](resolved/append-batch-bytes.md) added 4**, 1,930 → 1,934 with twelve
ignored, counted from `--list`. `a_member_behind_wide_rows_catches_up_by_appends` in
`cluster_fixture.rs` was written first and failed on the unfixed tree, its member at index 2
behind 202; it covers the shared WAL and the memory log in one cluster, behind a frame bound the
fixture can now lower (`ClusterBuilder::max_frame_bytes`). Three are `shoal-core` unit tests in
`wal/tests.rs`: a read for a member cut at its byte bound on both backends, an entry wider than
the bound returned alone, and an entry's frame never lighter than its append. The bound's three
refusals joined `validation_refuses_what_is_not_built` in `conf/cluster.rs`, which is not a new
test.

**[Resolved #46](resolved/unmarked-directory-refused.md) added 9**, 1,921 → 1,930 with twelve
ignored, counted from `--list`. Four are in `storage_meta.rs`, each written first and failing on
the unfixed tree: a directory holding a node's files with its marker deleted, a table root
wiped under an established node, a refused claim that minted an identity into the primary
anyway, and `<node> claim` marking the primary alone. Five are `shoal-core` unit tests: four in
`meta.rs` (files and no marker refused at either root, a fresh ext4 mount or a crashed claim's
leftovers taken as empty, an added root mirrored and a wiped listed one refused, and a claim
stopped before its mirrors finished by the next), and one in `conf.rs` finding nested roots.
`meta.rs`'s two mirror tests were rewritten through `claim_roots`, since `mirror` is gone.

**[Resolved #92, #198](resolved/composite-partition-key.md) added 10**, 1,911 → 1,921 with twelve
ignored, counted from the workspace run at six threads (1,920 passed; the one failure,
`single_node_data_has_a_verified_cluster_migration_path` at *267 against 400*, is the #142
deadline and passed alone three times). The build was held to `-j 4`: at full parallelism the
linkers stalled on europa's btrfs root twice, with over a hundred threads blocked reserving
space and 164 GB free. Every new test but the TMDB one failed to compile on the unfixed tree:

- `composite_partition_keys.rs` (5), a **new** binary: every query kind on a composite key -
  three integers on the unsorted tables, a string and an integer on the sorted ones - for each
  of the four table kinds, and the persistent rows read back from disk after two restarts.
- `partition_keys.rs` (1): `composite_keys_hash_field_by_field`, a row and its key's values held
  to the definition written without the derive; the frozen test gained two composite shapes.
- `dataset_rows.rs` (1): `Stock`, keyed by a warehouse and an item, back in the catalog.
- `shoal-client-check` integration (2): a composite key hashed the same from a row and from its
  values in the client build, and SHQL refusing a composite key (item 41, since [resolved](resolved/shql-composite-partition-key.md)).
- `tmdb-dataset` unit (1): a release date that will not parse files its movie under zero.

**[F68](../features/conditional-writes.md) added 17**, 1,894 → 1,911 with twelve ignored, counted from the
workspace run (1,902 passed and nine failed under a load of 160 from a second build beside it;
every failure was re-run alone and passed, the four that assumed a schema of two tables after
they were made to count three, and the stats ones after they were made to count seven kinds):

- `conditional_writes.rs` (9), a **new** binary: insert if absent, compare and swap by update,
  a replacing insert, a delete and the tombstone it leaves, a row on disk only, a refusal read
  from a bundle, a sorted condition naming one row, a partly read sorted partition, and both
  ephemeral tables.
- `shoal-core` unit (4): both compactions folding only the conditions that held, a partly read
  sorted partition deferring a row it lacks, and a batch with a condition not becoming a
  fragment.
- `cluster_fixture.rs` (4): conditional writes raced in committed order, a refused write's retry
  answered the same, a compaction and restart holding no refused write, and the refusal below wire
  7.

[Resolved #201](resolved/attached-read-order.md) added 2 more, 1,892 → 1,894: an attached run that reads
first allowed once writes are, in `bench::args` and in the wizard's form.

**[F67](../features/bench-run-wizard.md) added 19**, with items
[199](resolved/bench-unfigured-members.md) and [200](resolved/bench-addr-reads-no-figures.md),
1,873 → 1,892 with twelve ignored, counted from `cargo test --workspace -- --list` (1,904 with the
ignored, which the listing includes):

- `shoal-loadgen` unit (2): a spec that says `mixes` and an arm that says `mix` still read.
- `shoaladm` unit (11): every metric reaching the view from a fixture with every figure set (1),
  a sample naming the members without query figures and its warning given once (2, item 199),
  workloads chosen by flag or spec file (1), and the run wizard's form (7).
- `shoaladm` integration (3): the new `bench_wizard.rs`, the wizard drawn on a `TestBackend`.
- `bench-dataset` integration (3): the new `stats.rs` (2: an `--addr` run recording a cluster
  node's answers, item 200's reproduction, and every metric that should move moving on a real
  node), and `bench_run.rs`'s run that names no workload and runs the defaults.

**[F66](../features/dataset-benchmarks.md) added 83 and one ignored**, 1,790 → 1,873 with
twelve ignored, counted from `cargo test --workspace -- --list` (1,885 with the ignored, which the
listing includes):

- `shoal` integration (7): the new `dataset_rows.rs` (6), the dataset traits a table derive
  emits, and `opting_in_to_datasets_moves_no_fingerprint` in `fingerprint.rs`.
- `shoal` doctests (2): `shoal::dataset`, a row that opts in compiling and the same row without
  `serde::Deserialize` refused.
- `shoal-loadgen` unit (49) and doctest (1): a **new** crate.
- `shoaladm` unit (19): the bench's arguments (2), its own cluster's copy (4), the hosts (5),
  provenance (2), the headless lines (1), the heap dumps' script (1), the pane (1), the screen's
  bench tab (1), the view's strip and tab (1), and the profile wrapper (1).
- `bench-dataset` integration (4, and 1 ignored): a **new** example crate. `smoke.rs` (2),
  `bench_run.rs` (2: a run that compares, and one aborted), and `profile_build.rs`, ignored, a
  real profile build.
- `tmdb-dataset-loader` unit (1): `every_command_has_one_name`, the clap check that found the
  `bench` collision.

**[F65](../features/query-figures-home-tab.md) added 5 and one ignored**, 1,785 → 1,790 with
eleven ignored:

- `shoal-proto` (1): `query_figures_name_every_kind_and_stay_small`, each answer kind in its
  own place and a node's full query figures under two kilobytes.
- `shoal-core` (3, and 1 ignored): the meter's buckets and percentiles, its counting and timing
  of answers by frame, and the tracker's rates and decayed percentiles. The ignored one is
  `meter_cost`, a timing run by hand on the bench host.
- `shoaladm` (1): `the_view_draws_the_home_tab`.

Five were extended rather than added:

- `stats_frames_decode_from_older_shapes`, for the new block;
- the fixture's `stats_count_writes_partitions_and_status`, for inserts and gets counted where
  the client connected and a forwarded get counted by its kind;
- `every_metric_and_column_has_help`, for the queries group and the home keys;
- `history_dedupes_skips_stale_and_trims`, for a kind's line;
- `keys_move_the_screen`, for the home tab.

The workspace run at six threads with `--no-fail-fast`, with the lab's europa node stopped:
**1,789 passed, 1 failed, eleven ignored**. The failure was
`single_node_data_has_a_verified_cluster_migration_path` judging its restore before the records
landed (*267 against 400*), the #142 deadline on [Known Issues](known-issues.md). It passed
alone in 8.8 s.

**[F64](../features/stats-tui.md) added 11**, 1,771 → 1,782 with ten ignored. One is in
`shoal-core`: `hostname_matches_the_kernel`, the name a node reports against
`/proc/sys/kernel/hostname`. Ten are `shoaladm` unit tests. In `cluster/stats.rs` (1), members
are named by hostname, then by the deployment's name, then by id, with `name(id)` for a shared
name and the tables widened without changing shape. In `stats/metrics.rs` (2), every metric and
every `--basic` column has help, and the units write values as the tables do. In
`stats/history.rs` (1), a report read twice is one point and a stale member draws none. In
`stats/screen.rs` (2), the keys, and a frozen picture that keeps sampling. In `stats/view.rs`
(2), the view drawn on a test backend with hostnames, chart, table, plan and a help page that
fits its width, and the axis spans and wrapping. In `deploy/ops.rs` (1), the record's names by
node id. In `cli.rs` (1), `--basic`. Two tests were extended rather than added:
`stats_frames_decode_from_older_shapes` for the new field, and the fixture's
`stats_count_writes_partitions_and_status`, whose four members on one host all report its name.
The workspace run at six threads with `--no-fail-fast`: **1,781 passed, 1 failed, ten
ignored**. The failure was `leads_follow_the_members_lead_weights` under the suite's load (its
heavy node led 2 of 6 groups at the deadline), the shape filed under item 142 on
[Known Issues](known-issues.md); it passed alone. **F64's tabbed layout added 3 more**, 1,782 →
1,785, all in `shoaladm`: the screen's key test split in three (the grid and the tabs, space f,
and the help page), the view's drawing test rewritten for a tab of charts, and
`the_grid_fits_its_area` new. It was counted by `cargo test -p shoaladm` and
`cargo check --workspace --all-targets`, since only that crate changed.

**[F63](../features/shoaladm.md) added 25**, 1,746 → 1,771 with ten ignored (the two crates'
entry-point docs carry `ignore` blocks where one crate's did), and moved 53 from `shoalctl` to
the new `shoaladm`: the 51 unit tests of the deploy, wizard and cluster modules and `wizard.rs`'s
2. The 25 are all unit tests in `shoaladm` but one. `project.rs` (6): a database found in `main.rs`, two
refused without `--db`, a client half and a private struct refused, declared modules followed
through both file layouts and an inline module, the library as the fallback, and this crate's
own `cargo metadata` read back. `build.rs` (7): the wrapper manifest's dependencies of every
kind, the tools sourced beside `shoal` and never added twice, the three sources naming the
database, `RUSTFLAGS` with the cpu replaced, the descriptive names, and cargo's own check that a
`main.rs` included by path keeps its modules. `cpu.rs` (5): the two lab parts and their
neighbours by family, Intel by table or level, names judged against the toolchain, another
architecture refused, and the probe's script run on this machine. `config.rs` (4): a missing
file, the resolution order, an installed program, and the bin dir's three sources. `cli.rs` (1):
the project flags global and the inventory optional, in `shoaladm`; and `the_ui_needs_no_subcommand`
in `shoalctl`'s `cli.rs`. `deploy/programs.rs` (1): a built program named by its file, a
project's by its package and database, and no program before `prepare`. `deploy/ops.rs` (1): the
sed a pre-F63 cluster's program name is learned through, run under `sh` against a unit as
`systemctl cat` prints one. `state.rs`'s round trip now reads an old record without `schema` or
`program` and a new one with both, and `unit.rs`'s test takes the program name the deployment
decides. The workspace run at six threads on the final tree, with the lab's europa node stopped,
passed **1,770 of 1,771, ten ignored**: the one failure, `single_node_data_has_a_verified_cluster_migration_path`,
is one of the two [#142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host)
names round 16 filed, and passed alone in 8.4 s. A first run had stopped at `backpressure.rs`'s
`a_query_for_a_shard_that_fell_behind_is_shed`, shed while the suite was still compiling beside
it; it passed alone and in the full run.

**Round 16 of the [distributed cluster testing](../cluster-testing/overview.md) chapter added 3**,
1,743 → 1,746 with eight ignored. In `shoal-core` (1): `a_sorted_row_is_charged_with_its_key_and_node`
([#196](resolved/row-charge-undercount.md)), beside `merging_from_disk_recomputes_size`,
`merging_from_disk_sizes_only_live_rows` and `a_folded_chain_holds_what_a_whole_merge_does`, which
now expect what `recounted()` says, and the unit test of `group_config`, which expects
[F62](../features/failover-window.md)'s timeouts. In `cluster_fixture` (2):
`a_rebuilt_identity_is_dialled_at_its_backoff` ([#193](resolved/rebuild-redial-thrash.md)), on the
new `Cluster::rebuild_identity` and `CONTROL_LINKS`, and
`a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver`
([#197](resolved/retired-driver-holds-slot.md)), on `MOVE_CRASH_AT` and the report's
`driving_moves`; `a_dead_primary_fails_writes_only_until_its_election`
allows two failover bases where it allowed four. The seeded harness of `hot_path_failures.rs`
writes and deletes a sorted row and asserts the shard's counter after the sweep and after
eviction, in every test that opens it. The workspace run at six threads on the round's last code
passed **1,745 of 1,745, eight ignored** before #197's test was added, and **1,744 of 1,746** on the round's last code, the two (`single_node_data_has_a_verified_cluster_migration_path`, `unplaced_member_forwards_every_query`) passing alone twice each and filed under [#142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host)'s deadlines.

**Round 15 of the [distributed cluster testing](../cluster-testing/overview.md) chapter added 14**,
1,728 → 1,742 with eight ignored. In `shoal-core` (13): the fold's three
(`a_folded_chain_holds_what_a_whole_merge_does`, `a_batch_with_an_update_is_not_a_fragment`,
`a_fragment_deletes_a_base_row_by_tombstone`) and the map's three
(`a_chain_replayed_twice_is_the_same_chain`, `a_chain_past_its_archive_keeps_the_chain_before`,
`a_chain_is_counted_gathered_and_saved`) for [F61](../features/fragmented-partitions.md);
`a_partition_slot_is_sixteen_bytes_and_reads_back_whole`
([O83](optimizations.md#o83-the-partition-index-held-forty-eight-bytes-a-partition));
`a_sparse_partition_index_is_shrunk` ([O82](optimizations.md#o82-a-tables-partition-index-kept-the-capacity-of-its-peak));
`a_channel_allocates_what_is_queued_and_gives_a_burst_back` ([#191](resolved/raft-channels-preallocated.md));
`a_forced_build_goes_through_a_hold` ([#192](resolved/forced-build-deferred.md));
`a_partial_nothing_came_for_is_abandoned` ([#194](resolved/abandoned-partial-snapshots.md));
`a_scheduled_verify_scrub_is_judged_against_no_version` ([#195](resolved/scheduled-scrub-starved.md)). In
`persistent_sorted_table` (1): `a_partition_written_as_fragments_reads_back_whole`. `shoalctl`'s
inventory and render tests were extended for `fragment_min_bytes`, `fragment_max_chain`,
`moves_per_node` and `migration_timeout`. The workspace run at six threads on the round's build
before O83 passed **1,740 of 1,740, eight ignored**: the first full run in which
[#142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host) found nothing.
The run on the round's final code (`71af7d8`) passed **1,742 of 1,742, eight ignored**; one more,
`the_entry_index_is_counted_as_it_grows` (#196's reported part), came after it and passed with
the `shoal-core` library's 365, which makes 1,743.

**Round 14 of the [distributed cluster testing](../cluster-testing/overview.md) chapter added 2**,
1,726 → 1,728 with eight ignored, both unit tests in `shoal-core`:
`retention_spares_held_groups_within_the_allowance` ([#188](resolved/forced-purge-outruns-snapshot.md))
and `cut_runs_coalesce_neighbours_and_split_at_the_bounds`
([O78](optimizations.md#o78-a-snapshot-cut-read-one-record-at-a-time-in-key-order)). F60's tests
were added and removed with it ([withdrawn](../features/shared-wal-flush.md)). `shoalctl`'s
inventory tests were extended for `hold_bytes`, `stream_bytes_per_sec` and `segment_bytes`. The
fixture's start now waits up to 20 s for every placed group's first leader, and four tests' setup
writes retry ([#142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host)).
The final run (six threads) passed **1,727 of 1,728, eight ignored**; the failure was
`leads_follow_the_members_lead_weights` under the suite's load, which passed alone four of four
(#142).

**Round 13 of the [distributed cluster testing](../cluster-testing/overview.md) chapter added 11**,
1,715 → 1,726 with eight ignored, all unit tests. In `shoal-core` (8): `a_recovered_segment_is_sealed_by_a_rotation_before_any_append`
([#187](resolved/recovered-segment-never-sealed.md)); the WAL figures' two,
`wal_totals_sum_shards_and_read_resets_whole` and `sync_sizes_fall_in_their_buckets`;
`an_unrecorded_failure_is_not_reported_done` ([#183](resolved/restore-driver-uncommitted-done.md));
`installs_are_counted_per_tablet` and `installing_tablets_are_steered_to_another_holder`
([#184](resolved/installing-copy-reads-elsewhere.md)); `snapshot_holds_lapse_and_lift`
([#185](resolved/snapshot-outrun-by-purge.md)); and `a_topology_observed_during_a_rehome_keeps_its_count`
([#186](resolved/marker-lost-update.md)). In `shoalctl` (3): `ship-backup`'s plan, directory split
and scripts ([F59](../features/backup-shipping.md)). The inventory's `replication:` block extended
existing tests, `deploy_render` among them, and `installing_tablet_never_serves_partial_state` now
expects the read answered by another holder. The final run (`0fef803`, six threads) passed
**1,726 of 1,726, eight ignored**.

**Round 12 of the [distributed cluster testing](../cluster-testing/overview.md) chapter added 14**,
1,701 → 1,715 with eight ignored. Seven are in the new `shoal-channel` crate
([Resolved #152](resolved/kanal-receive-races.md)): four unit tests of the kept receiver (among
them `a_dropped_kanal_receive_loses_a_value_handed_to_it`, which pins kanal's behaviour), its
doctest, and `tests/no_raced_receives.rs` (2), which scans the workspace for a bare kanal receive
raced against anything. Two are in `cluster_fixture.rs`:
`a_first_write_queued_past_the_memory_is_refused_retriably` (#180) and
`leads_follow_the_members_lead_weights` ([F58](../features/weighted-leadership.md)). The rest are
unit tests: `only_a_lone_unapplied_write_is_sent_under_a_new_identity` in `shoal-client` (#180),
the kernel verdict's three in `shoal-core`'s peer tests (#143) and
`leads_follow_the_voters_lead_weights` in `server/map.rs` (F58). The workspace run at six threads:
**1,714 passed, 1 failed, eight ignored**; the failure was
`a_restore_rides_out_an_unreachable_member`, which passed alone (#142).

**Round 11 of the [distributed cluster testing](../cluster-testing/overview.md) chapter added 10**,
1,691 → 1,701 with eight ignored. Seven are in `cluster_fixture.rs`:
`an_overloaded_group_sheds_rather_than_timing_out` (#129),
`a_silent_partitions_first_seconds_hold_no_writes` (#143),
`a_node_under_the_append_reserve_leads_nothing_and_serves` (#156),
`writes_through_a_lagging_copy_are_not_held_for_the_bound` (O76),
`a_moved_set_whose_log_outweighs_it_is_fed_a_snapshot`,
`a_node_with_slow_links_hands_its_leads_on` (#182) and
`a_restarted_volatile_leader_elects_nobody_missing_its_commits` (#142). The rest are unit tests:
the admission gate's in `shoal-core` (#129), the link judgement's in `server/control/links.rs`
(#182), `unacked_timeout_is_set_on_the_socket` (#181), O57's churn test, and `shoalctl`'s for
[F57](../features/cluster-reconfigure.md). The fixture binary's row below is updated; the other per-binary rows
were not re-derived test by test. The workspace run at six threads:
**1,701 passed, 0 failed, eight ignored**.

**#176, #179 and [O74](optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench) added 6**,
1,685 → 1,691 with eight ignored: one in `cluster_fixture.rs` (`a_voter_whose_log_has_a_hole_is_fed_not_fatal`),
four in `shoal-core` (`a_lost_segment_is_a_hole_found_at_open`,
`a_copy_below_its_floor_grants_only_to_a_candidate_past_it`, `an_archive_pass_waits_out_the_interval`,
`a_fully_live_archive_of_short_records_is_not_under_half_live`) and one in
`persistent_unsorted_table.rs` (`an_archive_pass_stopped_inside_an_archive_loses_nothing`), the
first test to run an archive pass that rewrites anything. `rotation_preserves_pending_replication_requirements`
now reads its sparse indexes one at a time, since a read across a gap is refused. The workspace run
at six threads with `--no-fail-fast` passed 1,682, the fixture suite 130 of 130, and failed
`a_compaction_that_meets_an_unreadable_archive_is_tried_again` in `persistent_sorted_table.rs`
([item 152](resolved/kanal-receive-races.md), since resolved),
which passed alone three of three and eighteen of eighteen six at a time.

**Items 169 to 178 added 10, and one ignored**, 1,674 → 1,685 with eight ignored: three in
`cluster_fixture.rs` (`unplaced_member_forwards_every_query`,
`an_idle_cluster_elects_again_after_restarts_with_a_voter_gone`,
`a_move_asked_again_rebuilds_its_learner_from_nothing`) and seven in `shoal-core`
(`a_coordinator_routes_every_tablet_to_its_placed_slot`, `an_unplaced_member_coordinates_every_tablet_remotely`,
`a_set_with_a_failed_group_is_not_published`, `a_lagging_read_returns_every_entry_across_spans_segments_and_the_cache`,
`identity_verdicts_wait_out_the_backoff`, `a_snapshot_cut_is_taken_ahead_of_queued_merges`,
`asking_again_retries_a_plan_its_failures_blocked`), plus the ignored `experiment_uncached_log_read_rate`,
which is run by hand. The workspace run at six threads with `--no-fail-fast` passed 1,675 and failed
`local_rehome_recovers_after_each_crash_point`, which passed alone, and
`migration_resumes_after_each_phase_failure`, which found [#178](resolved/learner-in-progress.md)
and passed six runs of six after its fix. The move-stall and snapshot-cut fixes (#173, #174) are proved
on the lab, not in the fixture, as their pages say.

**Items 160 to 168 and [F56](../features/cluster-rebuild.md) added 11**, 1,663 → 1,674: eight in
`cluster_fixture.rs` (`a_start_that_ends_without_a_shutdown_leaves_no_empty_archive`,
`an_unreadable_partition_stalls_one_copy_and_repairs_it`, `a_stalled_copy_survives_a_restart_and_an_operator_repairs_it`,
`a_restore_with_failed_groups_is_finished_by_a_retry`, `an_archive_compaction_leaves_a_corrupt_record_and_quarantines_it`,
`a_segment_merge_onto_a_corrupt_record_has_its_copy_repaired`, `a_stalled_leader_hands_its_lead_on_first`,
`a_copy_moved_in_after_a_restore_holds_the_restored_rows`), two in `shoal-core`
(`a_late_cut_does_not_answer_for_a_newer_scrub`, `a_restore_retry_drives_only_its_failed_groups`) and one
in `shoalctl` (`a_rebuild_needs_every_other_member_up_and_no_plan`). The workspace run at six threads,
with `--no-fail-fast` and nothing else on the host, passed 1,667 with seven ignored. An earlier run with a
release build and a lab upgrade on the same host failed `a_query_for_a_shard_that_fell_behind_is_shed`,
which passed alone three of three. The tests for #163, #164 and #167 run the paths but do not reproduce the
lab's timing, as their pages say.

**[Resolved #159](resolved/map-ahead-of-archive.md) added 2**, 1,661 → 1,663:
`a_crash_mid_compaction_leaves_every_note_readable` in `cluster_fixture.rs` and
`a_logged_entry_past_its_archive_keeps_the_one_before` in `shoal-core`'s `fs/map.rs`. The workspace
run at six threads gave 1,654 passed, 2 failed and seven ignored. The two failures,
`scheduled_scrub_quarantines_without_an_operator` and `local_rehome_recovers_after_each_crash_point`,
are on [item 142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host)'s list
of loaded failures, and each passed alone three times out of three.

**[Resolved #158](resolved/runtime-waker-lists.md) added 5**, 1,656 → 1,661, all `shoal-core` unit tests: `an_unchanged_watch_keeps_one_waker_per_receiver` and `a_dropped_receiver_leaves_no_waker` in `runtime/watch.rs`, and `a_waiter_is_woken_past_an_abandoned_one`, `an_abandoned_wake_is_handed_on` and `a_waiter_polled_again_keeps_one_waker` in `runtime/mutex.rs`. The workspace run at six threads passed every test, with seven ignored.

**Resolved #156 (partly) added 1**, 1,655 → 1,656: `a_node_whose_wal_cannot_be_written_stops` in `cluster_fixture.rs`.

**Resolved #155 (partly) added 1**, 1,654 → 1,655: `a_restore_rides_out_an_unreachable_member` in `cluster_fixture.rs`.

**Resolved #157 added 1**, 1,653 → 1,654: `a_root_that_cannot_be_removed_is_emptied` in the `shoalctl` unit tests.

**Resolved #153 and #154 added 2**, 1,651 → 1,653: `cleaning_up_an_install_needs_no_install_directory` in the
`shoal-core` unit tests and `a_followed_records_failed_groups_are_read_out` in the `shoalctl` unit tests.

**Resolved #149 to #151 and O68 added 4**, 1,647 → 1,651, all `shoal-core` unit tests:
`a_nodes_resident_memory_is_read_from_statm` (#149), `a_maybe_loaded_partition_is_as_small_as_its_pointer` (#150),
`a_purge_is_durable_only_once_its_marker_is` (#151) and `archives_are_ordered_by_load_and_gathered_one_at_a_time` (O68).
The fixture suite after them: 113 passed, 2 failed (`local_rehome_recovers_after_each_crash_point`,
`lost_response_retry_returns_original_result`), both passing alone.

**Resolved #149 and O61 added 3**, 1,644 → 1,647: `a_nodes_memory_is_shared_among_its_shards` and
`a_commit_delay_groups_appends_into_fewer_syncs` in the `shoal-core` unit tests, and
`a_node_file_names_its_memory_as_the_nodes_budget` in the `shoalctl` unit tests. The workspace run at six threads
after them: **1,639 passed, 1 failed, seven ignored**, the failure item 142's `lost_response_retry_returns_original_result`.

**Resolved #148 added 2**, 1,642 → 1,644: `an_intent_log_synced_but_not_closed_holds_zeros_past_its_end` and
`a_foreign_frame_past_an_intent_logs_end_ends_it` in the `shoal-core` unit tests. The fix's own reproduction,
`partial_flush_writes_zeros_past_the_position`, is in the glommio fork and not counted here.

**Resolved #147 added 1**, 1,641 → 1,642: `a_paused_control_leader_calls_nobody_down` in
`cluster_fixture.rs`.

**Resolved #146 added 1**, 1,640 → 1,641: `a_write_through_a_lagging_copy_is_answered_within_two_heartbeats`
in `cluster_fixture.rs`. The workspace run at six threads after it: **1,633 passed, 1 failed, seven ignored**; the failure was a race in
`returning_node_catches_up_by_log_or_snapshot`'s own counting, fixed in the same change ([item 142](known-issues.md#142-two-fixture-tests-fail-intermittently-on-an-idle-host)).

**Resolved #145 added 1**, 1,639 → 1,640: `a_write_through_an_installing_copy_is_answered_at_commit` in
`cluster_fixture.rs`. The workspace run at six threads after it: **1,633 passed, 0 failed, seven ignored**.

**Resolved #144 added 2**, 1,637 → 1,639: `a_silently_cut_node_rejoins_without_elections` in
`cluster_fixture.rs`, and `pre_vote_is_an_optional_capability` in the `shoal-proto` unit tests.

**O66 added 1**, 1,636 → 1,637: `repeating_openraft_targets_are_quiet_by_default` in the
`shoal-core` unit tests.

**O65 added 1**, 1,635 → 1,636: `a_group_config_keeps_the_timers_its_base_derives` in the
`shoal-core` unit tests.

**Resolved #143 added 1**, 1,634 → 1,635: `a_write_to_a_silently_cut_leader_fails_fast` in
`cluster_fixture.rs`, with the fixture proxy's new `blackhole` state and `Cluster::blackhole`, a
partition by dropped packets where `cut` is one by resets.

**O63 added 1**, 1,633 → 1,634: `a_returning_node_is_handed_back_its_groups` in
`cluster_fixture.rs`. The inventory's new `failover` key is covered inside the existing
`an_inventory_that_cannot_be_a_cluster_is_refused`, the render test in `render.rs` and
`a_rendered_node_claims_starts_and_initializes`, none of them new tests. The fixture suite at six
threads then passed 109 of 110, the one failure `local_rehome_recovers_after_each_crash_point`,
which passed four of four alone (item 100's shape under load).

**Its fixes for items 139 to 141 and O62 added 4 more**, 1,629 → 1,633:
`a_stopped_leader_hands_its_groups_off` in `cluster_fixture.rs` (item 139, with the fixture's new
`EXIT` verb and `Cluster::stop`), `a_long_intent_log_is_read_in_blocks` (item 140) and
`the_intent_log_is_folded_against_the_map_it_rewrites` (O62) in the `shoal-core` unit tests, and
`a_late_answer_for_a_closed_stream_is_dropped` (item 141) in the `shoal-client` unit tests.

**The [distributed cluster testing](../cluster-testing/overview.md) chapter added 10**, and the
total went 1,619 → 1,629:

| Binary | Added | Tests |
| --- | --- | --- |
| `shoal-client` unit tests | 2 | `a_frame_for_a_dropped_stream_does_not_end_the_read_loop`, `a_stream_is_failed_by_every_connection_that_owes_it` (items 130, 131) |
| `shoal/tests/ephemeral_unsorted_table.rs` | 1 | `a_stream_dropped_early_is_not_tracked` (item 60) |
| `shoal-core` unit tests | 2 | `what_a_query_carries_between_shards_is_send` (item 133), `a_leftover_temp_map_does_not_stop_a_save` (item 135) |
| `shoalctl` unit tests | 2 | `a_down_node_named_for_upgrade_is_a_repair` (item 136), `a_node_still_starting_its_shards_has_not_caught_up` (item 137) |
| `tmdb-dataset` unit tests | 2 | `a_mix_names_kinds_and_weights`, `synthetic_movies_are_apart_from_the_dataset` (the driver) |
| `tmdb-dataset` integration | ~~1~~ ~~2~~ ~~4~~ ~~5~~ ~~7~~ ~~8~~ ~~9~~ ~~10~~ ~~11~~ ~~12~~ ~~13~~ ~~15~~ ~~16~~ ~~18~~ ~~20~~ 22 | up 2 with [a login and a connection that comes back](../operations/shoalctl.md#what-the-session-is-connected-to) (2026-12-24), the new `shoalctl_connection.rs`: a node restarted under the UI answering its next query, and a login over TLS by variable and typed at a terminal, with each way it is refused; up 2 with [Resolved #496](resolved/shoalctl-starts-with-no-inventory.md) (2026-12-24), `shoalctl_scripts.rs`: the UI opened in a terminal, on a node by its address and on the default address, where nothing names an inventory; up 2 with [imports](../operations/shoalctl.md#importing-rows) (2026-12-24), `shoalctl_imports.rs`: 100,000 rows imported by the loader's `tui -e` and counted by the node, and an export in each format imported as the rows it was of; up 1 with [scripts](../operations/shoalctl.md#running-a-script) (2026-12-24), `shoalctl_scripts.rs`: 300 movies inserted by the loader's `tui -f`, counted and read back by `-e`, and the same file refused at its first line when it is run again; up 2 with [exports](../operations/shoalctl.md#exporting-rows) (2026-12-24), `shoalctl_exports.rs`: 500 movies in each format, a total and 10,000 paths of a bucket as they were put, and an ordered scan of a schema of its own; up 1 with [the schema's sidebar](../operations/shoalctl.md#the-schemas-sidebar) (2026-12-23), `shoalctl_sidebar.rs`: the TMDB schema listed without its bucket's tables; up 1 with [deletes](../operations/shoalctl.md#deleting-objects) (2026-12-23), `shoalctl_deletes.rs`: a genre downloaded and then deleted whole from a tree paused part way, every other poster left; up 1 with [uploads](../operations/shoalctl.md#uploading-objects) (2026-12-23), `shoalctl_uploads.rs`: a gigabyte uploaded to a node in a process of its own, the UI's holding little more than a chunk, and read back the same; `shoalctl_downloads.rs` also downloads an object on a device ([Resolved #501](resolved/an-object-with-no-checksum.md)); up 1 with [downloads](../operations/shoalctl.md#downloading-objects) (2026-12-23), `shoalctl_downloads.rs`: a genre of a thousand posters and five samples downloaded from a standalone node, each file what was put, and none read again; up 1 with an object's [preview](../operations/shoalctl.md#previewing-an-object) (2026-12-23), `shoalctl_preview.rs`: a JSON, a text and a binary object, and since the same day a JPEG and a PNG, opened on a standalone node, each drawn with all its `stat` answers; up 1 with shoalctl's [bucket browser](../operations/shoalctl.md#browsing-a-bucket) (2026-12-23), `shoalctl_buckets.rs`: 10,000 objects in 100 directories walked by keys on a standalone node, and a paused listing read on to its end; up 2 with [F174](../features/conditions-on-any-field.md), in `shoalctl_edits.rs`: the second edit of one cell refused, and an edit below wire 28 kept; up 1 with shoalctl's [inserts and deletes](../operations/shoalctl.md#inserting-and-deleting-rows) (2026-12-23), in `shoalctl_edits.rs`: a copied row refused `RowExists` until its key is changed, and of three deleted rows the one whose filter field changed refused `RowMismatch`; up 2 with shoalctl's [edits](../operations/shoalctl.md#editing-a-cell) (2026-12-23), `shoalctl_edits.rs`: edited rows keyed by a time read back from a cluster of one, and one whose filter field changed refused `RowMismatch` and kept beside one that lands; up 1 with [F173](../features/shql-conditions.md), a refused condition shown by its kind; `shoalctl_writes.rs`, **new** with [F172](../features/shql-writes.md): each write typed in shoalctl's query box against a standalone node in process and read back by a `SELECT`, a `Movie` with its lists among them |
| `shoal/tests/cluster_fixture.rs` | 1 | `a_stream_older_than_the_retry_window_still_writes` (item 138) |

The whole workspace run at six threads with `--no-fail-fast`, before the last of these was added,
gave **1,620 passed, 1 failed, seven ignored**. The failure was
`lost_response_retry_returns_original_result`, a checkpoint that did not land in time while the
lab was loading the same host, and it passed alone. Two earlier runs that shared europa with lab
load tests failed 15 and 9 fixture tests on handshake and election timeouts, all of which passed
on an idle host: this suite is what a loaded machine makes it.

**[Resolved #128](resolved/hop-deadline-margin.md) added 3**, and the total went 1,611 → 1,614: a
fixture test and a `shoal-core` unit test for the hop's budget, and a `tmdb-dataset` unit test for
the loader's retry. The whole workspace run at six threads with `--no-fail-fast` gave **1,599
passed, 8 failed, seven ignored**, all eight in `cluster_fixture.rs`. Two,
`backup_restore_verifies_history_in_new_cluster` and `local_rehome_recovers_after_each_crash_point`,
passed alone at once (item 100's shape). The other six fail alone too, with `AddrInUse` on
port 12000, because the development host was running a deployed lab node
(`shoal-tmdb.service`) on 12000–12002. The fixture's first fixed ports collide with a real
deployment on the same host, whatever the change.

**[F55](../features/cluster-upgrade.md) added 5**, and the total went 1,614 → 1,619: four
`shoalctl` unit tests over the upgrade's health gate, its order with the leader last, its caught-up
check and its activation target, and one over the `cluster upgrade` command line. The whole
workspace run at six threads with `--no-fail-fast` gave **1,590 passed, 7 failed, seven ignored**,
and one binary aborted:
- the seven failures were all `cluster_fixture`, `AddrInUse` on its first fixed ports, which a
  deployed `shoal-tmdb.service` held on the development host (the collision described above);
- `ephemeral_sorted_table` aborted in glibc's thread-cache teardown after one test and passed all
  fifteen alone. That is filed as [item 132](known-issues.md#132-ephemeral_sorted_table-aborted-once-in-glibcs-thread-cache-teardown).

`deploy_smoke.rs` gained an `upgrade --force` and a plain `upgrade` step but no new test.

**[F54](../features/tmdb-dataset-deployment.md) added 3**, and the total went 1,608 → 1,611: a new binary, the
`tmdb-dataset` crate's unit tests (2), over the loader's arguments and a csv row fanned out into
its keyword rows, and the seventh ignored test, the `ignore` doctest in `shoalctl::cli` showing
how a program flattens `Command`. `shoal/examples/tmdb_dataset.rs`, which it replaced, had no
tests. The whole workspace run at six threads with `--no-fail-fast` gave **1,603 passed, 1
failed, seven ignored**: the failure was `scheduled_scrub_quarantines_without_an_operator`,
item 100's shape, which passed alone at once.

**[Resolved #127](resolved/wizard-loopback-address.md) added 3**, and the total went 1,605 → 1,608: three `shoalctl` unit
tests, over a loopback-only name refused before saving, a source file warned about as the server
program, and the probe's resolution telling loopback from no answer.

**[F53](../features/inventory-wizard.md) added 16**, and the total went 1,589 → 1,605:
- thirteen `shoalctl` unit tests: three over node groups and the refused storage directories,
  one over the rendered split, seven over the wizard's form, one over the probe's script and one
  over the rebased server path
- a new binary, `shoaladm/tests/wizard.rs` (2), drawing the review and loading a saved file
- one test in `shoal-bench`'s `deploy_render.rs`, comparing a group's rendered roots with the
  engine's

The whole workspace run at six threads with `--no-fail-fast` gave **1,599 passed, 0 failed, six
ignored**, the fixture binary included.

**[Resolved #27](resolved/shql-quote-escape.md), [#32](resolved/client-gone-broadcast.md),
[#36](resolved/staged-tail-deadline.md) and [#125](resolved/retry-unknown-outcome.md) added 11**,
and the total went 1,576 → 1,587:
- two new binaries, `retry_outcome.rs` (3, against a scripted server) and `staged_flush.rs` (1)
- one test in `shql.rs` and one in `client_disconnect.rs`
- four `shoal-proto` unit tests over the doubled quote, and one `shoal-client` unit test over
  `outcome_unknown` and `settle`

Every test a fix changes failed against the unfixed tree, and each page's **Evidence** has the
output. `refusals_alone_stay_refusals` passed before the fix, as it was written to.
The whole workspace run at six threads with `--no-fail-fast` gave **1,579 passed, 2 failed, six
ignored**. The two failures were fixture tests, and each passed when run alone:
`a_dead_primary_fails_writes_only_until_its_election`, which is item 100's shape, and
`local_rehome_recovers_after_each_crash_point`, which no earlier run had recorded failing under
load.

**[Resolved #122, #123 and #124](resolved/intent-log-failure.md) added 12**, and the total went
1,564 → 1,576:
- a new binary, `intent_log_failure.rs` (4)
- five tests in `resident_reads.rs`: two for the stale read after an eviction
  ([#124](resolved/unsorted-update-generation.md)), and three for a query reusing a parked one's
  id ([#123](resolved/parked-get-key.md))
- three `shoal-core` unit tests: the parked key in `persistent.rs`, `fail_all` in `storage.rs`,
  and the sticky failure in `stream_tests.rs`

Each integration test that a fix changes failed against the unfixed tree. The #122 tests did so
with the old `check_error()?` and `refresh(..)?` put back. The sorted twin of the #124 test
passed before the fix, as it was written to.
Confirmed by the whole workspace run at six threads with `--no-fail-fast`: **1,570 passed,
0 failed, six ignored**. An earlier fail-fast run of the same tree failed
`a_dead_primary_fails_writes_only_until_its_election`, which is item 100's shape.

**[Resolved #16](resolved/hot-path-panics.md) added 9**, and the total went 1,555 → 1,564: the
new `hot_path_failures.rs` (5), two unit tests in `persistent.rs` and two in `partitions.rs`.
Every one a test could drive failed against the unfixed tree - the two write tests and the two
loader tests panicking the shard, the loader pair aborting the binary, and the `resume`
collision panicking in its unit test. `an_unknown_error_code_reads_as_unknown` changed rather
than grew: its probe of an unclaimed code moved from 13 to 14 when `StorageWrite` took 13.
Confirmed by the whole workspace run at six threads with `--no-fail-fast`: **1,554 passed,
4 failed, six ignored** - the probe above, fixed, and three fixture tests
(`a_dead_primary_fails_writes_only_until_its_election`,
`lost_response_retry_returns_original_result`, `scheduled_scrub_quarantines_without_an_operator`)
that each passed alone at once.

**[The remainder of item 15](resolved/backlog-bounds.md) added 6**, and the total went
1,549 → 1,555: the new `table_backlog.rs`, five tests on the `resident_reads.rs` harness, and one
in `backpressure.rs`. All six failed with their bounds switched off. Confirmed by the whole
workspace run at six threads with `--no-fail-fast`: **1,548 passed, 1 failed, six ignored**. The
failure was `migration_resumes_after_each_phase_failure`, which passed alone; an earlier run had
failed `backup_restore_verifies_history_in_new_cluster` and `down_retains_placement_during_grace`
(items 117 and 119), which also passed alone.

**[Resolved #30, 120, 121](resolved/resident-copy-collision.md) added 6**, and the total went
1,543 → 1,549. They are one new binary, `resident_reads.rs`, the first test that builds a
shard's tables without a shard: a glommio executor, the tables built through
`ShoalDatabase::new` over the storage a real server left behind, every partition archived and
evicted, and `request_load`, `handle` and `load_partition` driven directly. Five of the six
failed against the unfixed tree. Confirmed by the whole workspace run at six threads with
`--no-fail-fast`: **1,541 passed, 2 failed, six ignored**. The two were fixture tests,
`mixed_table_bundle_resolves_each_table_policy` and `lost_response_retry_returns_original_result`,
both of which have failed under load before (below) and each passed alone at once; a fixture
suite run on its own failed `local_rehome_recovers_after_each_crash_point` on a crash it waited
for too long, and it passed alone too - item 100's shape. **The `shoal` integration row below
was re-derived from this run rather than incremented**: it read 315 while its own binaries
summed to 334, and is now 340.

**[Resolved #115](resolved/retry-sidecar-crash-window.md) and [Resolved #116](resolved/map-version-test-snapshot.md)
added 2**, and the total went 1,541 → 1,543. They are the two tests F52's run below failed.
`retry_table_survives_a_crash_between_sidecar_and_checkpoint` is new in `cluster_fixture.rs`:
it crashes a node between a staged retry sidecar and its checkpoint file, and it failed three
runs out of three against the unfixed engine. `a_stopped_checkpoint_write_leaves_a_sidecar_for_the_checkpoint_on_disk`
is a new `shoal-core` unit test over `Retries::recover` at each point a checkpoint write can
stop. `lost_response_retry_returns_original_result` now waits for the checkpoint file itself,
and `map_versions_install_atomically_and_resync` for the version the cluster settles on; both
were changed rather than added. Both passed in two fixture suite runs at six threads and in the
whole-workspace run at six threads with `--no-fail-fast`: **1,536 passed, 1 failed, six
ignored**. The fixture suite runs each failed one other test, and the workspace run a third,
none of them these. Each passed alone and is filed:
`single_node_data_has_a_verified_cluster_migration_path` as [item 117](known-issues.md),
`mixed_versions_exchange_real_cluster_operations` as [item 118](known-issues.md) and
`down_retains_placement_during_grace` as [item 119](known-issues.md).

**[F52](../features/cluster-stats.md) added 12**, and the listed total went 1,529 → 1,541:
three `shoal-proto` unit tests over the stats frames, three `shoal-core` unit tests over the
EWMA, the node tracker and a plan's progress, the two fixture tests that count a cluster's
writes and partitions and follow a rebalance, and four `shoalctl` unit tests over the stats
model, the local view, the `admin_reads` gate and the short figures;
`tablet_bytes_follow_the_map` and `admin_bodies_round_trip` were extended rather than added.
Confirmed by the whole workspace run at six threads with `--no-fail-fast`: **1,533 passed, 2
failed, six ignored**. The two were fixture tests - `map_versions_install_atomically_and_resync`,
whose extra topology version was a member the detector called down under the load, and
`lost_response_retry_returns_original_result`, which the F51 run below failed the same way -
and each passed alone at once.

**[F51](../features/cluster-deployment.md) added 16, [Resolved #114](resolved/cluster-tab-voter-count.md)
among them**, and the listed total went to 1,529: twelve `shoalctl` unit tests over the
deployment library and the voter count, `deploy_render.rs` and the opt-in `deploy_smoke.rs` in
`shoal-bench`, and two `ignore`d doctests, the three-line programs on `server::node` and
`shoalctl::cli`. The 1,509 above was counted before the lists were re-taken, and `--list` now
reads 1,529 against 1,525 from those additions; the four between are not ones this change
added, and are left to the next count to place. Confirmed by the whole workspace run at six
threads with `--no-fail-fast`: **1,520 passed, 3 failed, six ignored**. The three were fixture
tests - `canonical_digest_ignores_archive_layout_at_same_boundary`,
`mixed_table_bundle_resolves_each_table_policy`, `node_transfer_budgets_bound_concurrent_sources`
- and each passed alone at once; a run before it failed two others
(`lost_response_retry_returns_original_result`, `repair_is_authorized_versioned_and_resumable_by_id`)
that passed alone too, which is item 100's shape. The live smoke test passed against
hyperion, titan and europa in 144 seconds.

**[Resolved #112](resolved/certificate-test-leader.md) added none**: the certificate test's
identity-mismatch step restarts the misnamed node rather than node zero, so its rejoin no
longer depends on which member leads; eight runs of eight where it had been about half.

**[Resolved #15](resolved/shard-mesh-admission.md) added 2**, and the total went 1,507 → 1,509:
a `shoal` integration test in the new `backpressure.rs`,
`a_query_for_a_shard_that_fell_behind_is_shed` - two shards, a bound of eight, one shard held
for two seconds, two hundred gets over twenty connections, fifty to eighty of them shed
`Shedding` inside two milliseconds, the rest answered, the held shard answering once released,
a shed query retried to success, the transport view counting them - and a `shoal-core` unit
test in `conf.rs` that the bound defaults to sixty-four thousand and reads when named; the
client's retry test now expects `Shedding` to be tried again. Counted from `--list`, and
confirmed by the whole workspace run at six threads that closes the C15 defects' work:
**1,507 passed, 2 failed, four ignored** of the 1,509 listed. The two: the certificate test
of [item 112](resolved/certificate-test-leader.md), since resolved,
and `single_node_data_has_a_verified_cluster_migration_path`, which failed under the suite's
load on a restore finding a table not yet empty and passed alone at once.

**[Resolved #106](resolved/isolated-member-term-inflation.md) added 1**, and the total went
1,506 → 1,507: a `shoal` integration test in `cluster_fixture.rs`,
`a_member_isolated_on_every_lane_heals_without_dying` - node two isolated on every lane for
twelve seconds under writes, healed, alive, serving, its control term unmoved where it had
climbed by fifty-one. Counted from `--list`; the fixture suite ran whole at six threads twice,
the first run finding that [Resolved #109](resolved/volatile-majority-loss.md)'s markers were
scanned on every rebuild and stalled a fresh bootstrap, and that two wire-version tests waited
on a restarted node's own links, both corrected in the same change.

**[Resolved #109](resolved/volatile-majority-loss.md) added 2**, and the total went
1,504 → 1,506: a `shoal` integration test in `cluster_fixture.rs`,
`two_volatile_voters_lost_at_once_do_not_kill_the_survivor` - twenty ephemeral rows, nodes one
and two killed and restarted at once, every volatile group elected again with the survivor's
copies alive, the rows read back and ten more agreed everywhere - and a `shoal-core` unit
test in `shard/groups.rs` over the grant rule case by case. Counted from `--list`; ten of the
fixture's volatile, repair and restart tests were run beside it, one of them
(`returning_node_catches_up_by_log_or_snapshot`) failing once under three threads on timing
and passing five times after.

**[Resolved #103](resolved/returning-leader.md) added 1**, and the total went 1,503 → 1,504: a
`shoal` integration test in `cluster_fixture.rs`,
`a_leader_restarted_inside_its_lease_stalls_no_hop` - node one killed and restarted inside
its lease at a base of one second, a key it led written through node zero every tenth of a
second, every write answered inside a second and a half, the failures `NotLeader`, and the
group's term one election higher afterwards. Counted from `--list`; ten of the fixture's
election and restart tests were run beside it.

**[Resolved #110](resolved/dead-primary-write-failures.md) added 1**, and the total went
1,502 → 1,503: a `shoal` integration test in `cluster_fixture.rs`,
`a_dead_primary_fails_writes_only_until_its_election` - node one killed at a failover base of
one second, a key it led written through node zero without a retry every quarter second,
thirteen refusals over four seconds every one `NotLeader` and immediate, then served, then a
hundred writes with no failure. The fault window test in `harness/fault.rs` now reads the
errors by code too. Counted from `--list`; the bench tests and the new fixture test were run,
and the kill arm was smoke-run once for the codes. Before this item the whole workspace was
run at six threads after [Resolved #43](resolved/marker-every-root.md): **1,502 passed, four
ignored, none failed**, which is the mid-way count of the C15 defects' work and agrees with the
listing.

**[Resolved #43](resolved/marker-every-root.md) added 3**, and the total went 1,499 → 1,502:
two `shoal-core` unit tests in `meta.rs` - a second root taking the primary's marker, keeping
it across a reclaim and a joiner's adoption, and another node's root or the same node at
another slot count refused without a write - and a `shoal` integration test in
`storage_meta.rs`, a table under its own root marked, restarted and read, with a root another
server claimed refused at start. Counted from `--list`; `shoal-core meta`, `storage_meta.rs`
and the four fixture tests that restart a directory were run.

**[Resolved #91, 107](resolved/compaction-retry.md) added 2**, and the total went
1,497 → 1,499: `a_compaction_that_meets_an_unreadable_archive_is_tried_again` in both
`persistent_unsorted_table.rs` and `persistent_sorted_table.rs` - a partition archived, the
archives made unreadable, the partition written to again and the log rotated behind it, the
archives put back, the rotated logs compacted by the retried job and the exit clean; the sorted
twin reads both rows of the partition, which is the merge. Against the unfixed tree the test
never finishes: the compactor dies, the next rotation ends the shard, and the writes hang.
Counted from `--list`; both table binaries were looped at six threads - fifteen and four runs
with no failure once the fork's `statfs` was on the descriptor (item 113), and the two tests
that filed 107 no longer fail at their exit - and `shoal-core storage` was run.

**[Resolved #100](resolved/clone-fencing-under-load.md) added 1**, and the total went
1,496 → 1,497: a `shoal` integration test in `cluster_fixture.rs`,
`a_clone_that_stands_before_it_observes_is_fenced`, a clone whose first observation is held
back past the control group's election timeout so it stands first, fenced all the same.
Counted from `--list`; the fixture suite ran whole at six threads, ninety-seven of ninety-nine
passing, with `repair_is_authorized_versioned_and_resumable_by_id` passing again at two
threads and `certificate_rotation_binds_identity` failing about half its runs alone on this
host on both trees, filed as [item 112](resolved/certificate-test-leader.md) and since resolved;
`node_transfer_budgets_bound_concurrent_sources` allowed one full bucket for three sources
and passed on the margin until this change moved the timing around it, and its bound now
counts a bucket per source that has streamed. The suite was also run
twice at the default thirty-two threads on this host to reproduce the item as filed, and
61 and 82 of 98 failed on glommio's io_uring probe returning null at executor start, which
is the host's limit on a few hundred rings at once and not a defect; that is the reason the
suite stays at six threads now that the item is resolved.

**[Resolved #102](resolved/fixture-port-block.md) added 1**, and the total went 1,495 → 1,496:
a unit test in the fixture's new `cluster/ports.rs`, run as part of the `cluster_fixture.rs`
binary, that every port the fixture hands out sits below the host's ephemeral floor as
`/proc` reports it and above the benchmark harness's ranges. Counted from `--list`; the fixture
suite ran whole at six threads in five minutes, ninety-five of ninety-eight passing and the
three that failed - a scrub, a quarantine and a restore not done in time under the load, none
of them a bind - passing together at two threads afterwards.

**[Resolved #95](resolved/transport-view-every-shard.md) added 1**, and the total went
1,494 → 1,495: a `shoal` integration test in `pool.rs`, `the_transport_view_names_every_shard`,
a two-shard standalone pool whose transport view names shards zero and one in order with no
link on either. Counted from `--list`; `pool.rs`, `shoal-bench` and the two fixture tests that
read the view were run.

**[Resolved #98](resolved/admin-refusal-kinds.md) added 1**, and the total went 1,493 → 1,494:
a `shoal-core` unit test in `control/types.rs`, `a_refusal_names_its_kind`, driving ten
refusals of nine kinds through the state machine and reading each by kind alone, with a
refusal decoded without a kind reading as `Other`. The count is from
`cargo test --workspace -- --list` less the four ignored, which is how the counts on this page
are kept between the whole-workspace runs the C15 defects are being worked under; the
binaries the change touched were run - `shoal-proto`, `shoal-core control`, `shoalctl`, and
the F39 admin test in the fixture, which now asserts `AlreadyInitialized` by code.

**The distributed chapter's rewrite added 1**, and the total went 1,492 → 1,493: a `shoalctl`
unit test over the cluster tab's new `initialize` verb - its members in the order typed, one
line each in the preview, the factor, the once, and the request carrying them in that order
([C14](../distributed/deploying.md)).

**[F50](../features/cluster-operations.md) added 8**, and the total went 1,484 → 1,492 -
across four commits, the last of which carries the docs, so this is the count of all four
together, and the count of a `--workspace --no-fail-fast` run at `--test-threads 6`. Two are
`shoal` integration tests in `cluster_fixture.rs`, the M10c acceptance tests that
[C11](../distributed/testing.md) names - a certificate bound to its node and rotated across a
live cluster with an authority rotated through a bundle, which needs kTLS and skips by name
without it, and a member restarted at another address observed, reached and served with a
clone at the old address refused. One is a `shoal-proto` unit test: the SAN read off the DER,
both ends of a handshake reporting it, and the holder's reload in `shared/tls/tests.rs`. Two
are `shoalctl` unit tests, the crate's first: the cluster model built from the admin frames
and the actions' parses, previews and follow-ups. Two are `shoal-bench` unit tests: the node
environment record and the remote spec with its command lines. One is a `shoal-bench`
integration test, the remote smoke, which runs when `SHOAL_REMOTE_SMOKE` names a host and
says so otherwise. The whole run was taken once at six threads with three fixture tests
failed and retried at two threads - two of them item 100's load, the third a defect this
page found and fixed, a winning clone's shorter log stopping the leader - and the fixture
suite once more on its own with two failed under the load and passed again at two threads.

**[F49](../features/backup-and-recovery.md) added 9**, and the total went 1,475 → 1,484 -
across four commits, the last of which carries the docs, so this is the count of all four
together, and the count of a `--workspace --no-fail-fast` run at `--test-threads 6`. Three are
`shoal` integration tests in `cluster_fixture.rs`, the M10b acceptance tests that
[C11](../distributed/testing.md) names - a backup of three nodes refused until the activation
and then written and verified per group, restored into a fresh cluster with new identities that
answers a remembered identity its original result, refuses the old cluster's token, a second
restore and an old node; a permanent majority loss the survivor refuses to repair by itself
until `force_recover` is run on its stopped directory, after which it leads alone, serves every
acknowledged key and rebuilds every set on two fresh identities; and a standalone node's data
exported and restored into a cluster of three, judged by digest, with the source as the
rollback. Four are `shoal-core` unit tests: the recovery's rewrite over a control store with an
unapplied tail in `control/store.rs`, the restore's coverage rules in `control/backup.rs`, the
backup file's identity in `replication/snapshot.rs`, and the block in `conf/cluster.rs`. Two
are `shoal-bench` unit tests: the backup arm's placement and the record's cut. The whole run
was taken once at six threads with one of F46's fixture tests failed and retried alone, and
the fixture suite once more on its own with four failed under the load and every one passed
again at two threads (item 100).

**[F48](../features/rolling-compatibility.md) added 8**, and the total went 1,467 → 1,475 -
across four commits, the last of which carries the docs, so this is the count of all four
together, and the count of a `--workspace --no-fail-fast` run at `--test-threads 6`. Three are
`shoal` integration tests in `cluster_fixture.rs`, the M10a acceptance tests that
[C11](../distributed/testing.md) names - a mixed cluster of one binary pinned two ways under
forwards, quorum writes, barrier reads, a snapshot over the older link and an election, with
the activation refused naming the pinned members; a rolling upgrade under writers with a kill
inside the mixed window, the activation committed once every member reports the newest and a
pinned restart refused after it, judged by the oracle; and the opt-in run against a real
previous build of the binary, which says so and passes when none is named. Two are
`shoal-proto` unit tests: the negotiation table with the pin and the capability intersection
in `protocol/peer/tests.rs`, and the header's version range in `protocol/tests.rs`. Three are
`shoal-core` unit tests: the manifest's two codecs and the version 2 file header in
`replication/snapshot.rs`, the activation's every refusal and the healed record in
`control/types.rs`, and the pin's bounds in `conf/cluster.rs`; the peer handshake test and
the marker format test grew cases and count the same. The whole run was taken once at six
threads with one of F46's fixture tests retried alone, and the fixture suite once more on its
own with one of F47's retried alone (item 100).

**[F47](../features/local-rehome.md) added 18**, and the total went 1,449 → 1,467 - across
five commits, the last of which carries the docs, so this is the count of all five together,
and the count of a `--workspace --no-fail-fast` run at `--test-threads 6`. Two are `shoal`
integration tests in `cluster_fixture.rs`, the M9c acceptance tests that
[C11](../distributed/testing.md) names - a node of four slots on two cores killed at each of
the six points a cluster node's rehome can die at, alternating one executor and two, with every
key, the remembered identity, the groups' row counts, the reclaim, the hosting and the member
record held after each and the writers' history accepted by the oracle; and a standalone node
grown from two executors to three per tablet and shrunk to one through a crash after the fold
and another after the copy. Fourteen are `shoal-core` unit tests: the pending rehome and the
slots in `server/meta.rs`, the identity hosting, the deal and the file in `server/hosting.rs`,
the plan's order and the resume in `server/rehome/manifest.rs`, the archives step's partial,
the log step's skip and the refusal of another target in `server/rehome/tests.rs`, the ring
from a hosting and the placement over slots in `server/ring.rs` and `server/map.rs`, the
listener's dispatch in `server/peer/tests.rs`, and item 111's reproduction in
`tables/storage/fs/map.rs`; `storage_meta.rs`'s refusal test became the in-process rehome and
counts the same. Two are `shoal-bench` unit tests: the rehome arm's shape and the record's
round trip. The whole run was taken once at six threads, and the fixture suite once more on its
own, 89 passed. The one finding on the way that is a defect was item 111, reproduced first and
fixed in the same change ([Resolved #111](resolved/archive-removal-borrow.md)).

**[F46](../features/capacity-rebalancing.md) added 17**, and the total went 1,432 → 1,449 - across
seven commits, the last of which carries the docs, so this is the count of all seven together,
and the count of a `--workspace --no-fail-fast` run at `--test-threads 6`. Seven are `shoal`
integration tests in `cluster_fixture.rs`, the M9b acceptance tests that
[C11](../distributed/testing.md) names - a dead member's grace expiring into a removal that
moves its sets, tombstones it, refills its seat and refuses its return from its directory and
from a clone; a removal at three of three blocked naming the missing member and completed by
the fourth identity that joins; the grace's count never lower after a control leader restart;
maintenance holding a deadline; weights 3:1:1:1 settling at 3:2:2:2 in one plan and nothing
after; three streams onto one spare taken one at a time under a byte budget, a drain blocked by
the reserve and released; and a live member drained under writers with zero final errors under
the oracle. Eight are `shoal-core` unit tests: the phase machine and the grace's count in
`control/types.rs`; the planner in `control/planner.rs`; the plan record in `control/plan.rs`;
the free bytes override in `control/capacity.rs`; the rate limiter in `replication/network.rs`;
the tablet bytes in `tables/storage/fs/tests.rs`; and the `rebalance:` block in
`conf/cluster.rs`, with the `migration:` block's new fields and the admin round trip extending
tests that existed. Two are `shoal-bench` unit tests: the four arms on the kill arm's placement
and `rebalance_capture_records_plan_and_windows`, the C10 row. The whole run was taken once at
six threads. The one finding on the way that was filed as a defect
([item 110](resolved/dead-primary-write-failures.md), which turned out to be the lease)
was met by the remove arm's smoke run and confirmed against the tree at F45, not by this run.

**[F45](../features/replica-migration.md) added 18**, and the total went 1,414 → 1,432 - across
nine commits, the last of which carries the docs, so this is the count of all nine together,
and the count of a `--workspace --no-fail-fast` run at `--test-threads 6`. Nine are `shoal`
integration tests in `cluster_fixture.rs`, the M9a acceptance tests that
[C11](../distributed/testing.md) names - a write acknowledged after the zero-lag report on the
destination once the source retired, the eighteen-move crash matrix over the driver, the
destination and the control leader judged by the oracle, a caught-up learner never counting
before the uniform commit, a retired copy refusing by name and reclaimed after its grace, the
other tablets' history kept through a retirement, a restart and a compaction, a stale router's
writes terminating without a duplicate, a configuration outliving the stale placement a driver
died under, a retry identity across a checkpoint and a move, and a repair and a move queued
behind each other. Seven are `shoal-core` unit tests: the map's overlay in `map.rs`; the
record's apply and queueing and the two-way serialization in `control/types.rs`; the phases'
order in `control/migrate.rs`; the `migration:` block and the retry window in
`conf/cluster.rs`; the identity window in `replication/machine.rs`; and the forgotten log in
`wal/tests.rs`. Two are `shoal-bench` unit tests: the migration arm on its placement with a
spare and `migration_capture_records_transfer_and_pauses`, the C10 row. The whole run was
taken once at six threads and passed every fixture test, all eighty; one `shoal-bench` test
failed on a milestone cell this page's sibling had annotated on the C pages' acceptance
tables, which the tables' own test refuses, and the cells were restored. The item the run
found on the way ([item 109](resolved/volatile-majority-loss.md), since resolved)
was met by the crash matrix's first shape, not by this run.

**[F44](../features/repair.md) added 16**, and the total went 1,398 → 1,414 - across seven
commits, the last of which carries the docs, so this is the count of all seven together, and
the count of a `--workspace --no-fail-fast` run at `--test-threads 6`. Seven are `shoal`
integration tests in `cluster_fixture.rs`: the six M8 acceptance tests that
[C11](../distributed/testing.md) names - a corrupt primary repaired from a healthy quorum and a
split preserved as evidence, the canonical digest across three archive layouts with the
quarantine, the frame, the release and a restart, a corrupt follower repaired from a verified
source, the seven-point crash matrix of a repair install, the authorized, versioned and
resumable operation, and the scheduled scrub - and the reproduction of
[item 99](resolved/durable-log-reversion.md), written against the unfixed tree first. Seven are
`shoal-core` unit tests: the format 2 record, the format 1 archive and the torn record in
`fs/tests.rs`; the checkpoint and sidecar checksums in `wal/tests.rs`; the canonical fold in
`replication/digest.rs`; the judge in `shard/repair.rs`; and the `repair:` block in
`conf/cluster.rs`. Two are `shoal-bench` unit tests: the background arm on its placement and
`background_capture_records_scrub_interference`, the C10 row. The whole run was taken once at
six threads and failed one fixture test, the authorization one, on a status read through a
follower that had not applied the record yet - a fixture wait made to tolerate that - and the
fixture binary was then run again alone at six threads and passed all seventy-one.

**[F43](../features/node-recovery.md) added 16**, and the total went 1,382 → 1,398 - across eight
commits, the last of which carries the docs, so this is the count of all eight together, and
the count of a `--workspace` run with the fixture binary run at `--test-threads 6`. Ten are
`shoal` integration tests in `cluster_fixture.rs`: the eight M7 acceptance tests that
[C11](../distributed/testing.md) names - a node left behind the purge point and fed a snapshot
per group, the cut's boundary against an oracle of session tokens, the seven-point crash
matrix, a stream cut and a sender killed mid-way, an installing tablet refusing reads, the
retention budget under a cut follower, the grace and the whole-cluster restart - and the
reproductions of [items 104](resolved/segments-recompacted-after-restart.md) and
[105](resolved/volatile-groups-never-purged.md), each written against the unfixed tree first.
Four are `shoal-core` unit tests: the snapshot file round-tripping and refusing a torn or
foreign one in `replication/snapshot.rs`; the assembler's duplicates and resume in
`replication/install.rs`; and, in `wal/tests.rs`, a frame at or below the checkpoint never
handed again and a group's markers surviving the deletion of their segment. Two are
`shoal-bench` unit tests: the catch-up arms on their placement and
`catchup_capture_records_convergence`, the C10 row. The whole run was taken twice: the first
had `SHOAL_CHILD_LOG` set to an empty string, which logs every child at DEBUG into the test's
working directory, and seven fixture tests failed on timing under that load and passed alone;
the second passed every fixture test and failed two of `persistent_unsorted_table.rs`, which
[item 107](resolved/compaction-retry.md) recorded as flaky on the F42 tree too - and which
turned out to be the compactor dying on the tests' own fault, item 91.

**[F42](../features/primary-failover.md) added 21**, and the total went 1,361 → 1,382 - across six
commits, the last of which carries the docs, so this is the count of all six together, and
the count of a `--workspace` run with the fixture binary run at `--test-threads 6` - at the
default thirty-two nineteen of its fifty-four fail under the load
([item 100](resolved/clone-fencing-under-load.md), since resolved),
every one of which passes at six. Thirteen are the M6 acceptance tests in
`cluster_fixture.rs` that [C11](../distributed/testing.md) names, killing, stalling, isolating
and restarting the nodes the earlier milestones only cut. Three are `shoal-core` unit tests:
`retry_table_survives_the_purge_point` in `wal/tests.rs`, which checkpoints, purges, reopens
and retries; the routing rules in `map.rs`; and the detector's
`a_member_silent_before_its_fifth_report_is_suspected`, the reproduction of
[item 101](resolved/short-lived-member-detection.md). One is a `shoal-client` unit test over
the retry loop against the fake server. Four are `shoal-bench` unit tests: the three in the
new `harness/fault.rs` - the C10 row `fault_capture_preserves_outage_time_series` and its two
edge cases - and the failover arm on its placement. The first smoke run of the arm found two
things in the transport rather than the harness - a hop to a dead leader waiting out a dial's
backoff and answered unknown though never written, and the control plane losing its leader
on every member's return - and the three runs are the evidence on the F page.

**[F41](../features/read-consistency.md) added 19**, and the total went 1,342 → 1,361 - across six
commits, the last of which carries the docs, so this is the count of all six together. Three
are `shoal-proto` unit tests: the read options head, sixteen tokens, the refused shapes, the
response token section and the capability bytes in `protocol/tests.rs`; the read plan on a
forward entry and the widened answer head in `protocol/peer/tests.rs`; and the limit pushdown
proved over four hundred random layouts and arrival orders in `responses.rs`. Five are
`shoal-core` unit tests: 3 in `shard/gather.rs` over expiry, late and duplicate shares, a failed
share completing at once, an empty share covering, and a departed client's gathers; 1 in
`control/types.rs` over the table read policy; 1 in `conf.rs` over `query_deadline`'s default
and parsing - and `validation_refuses_what_is_not_built` grew a refusal of `read_consistency:
All`. Three are `shoal-bench` unit tests: the read arms on their placements, the fan-out keys,
and `read_capture_records_barrier_and_application_wait`, the C10 row. One is a `shoal-model`
integration test, `strong_reads_are_linearizable_and_the_cached_leader_knob_is_not`, over the
model's new strong read and its saved schedule. Seven are `shoal` integration tests: the six
M5 tests in `cluster_fixture.rs` that [C11](../distributed/testing.md) names, and
`gather_expiry.rs`, a **new** binary holding the reproduction of
[item 33](resolved/gather-expiry.md), which was run against the tree with the expiry absent
before it was run against the fix. The first smoke run of the arms found two defects in the
harness rather than the server - a seed sent before every peer held the placement, and cluster
port blocks inside the ephemeral range - and `cluster_ports_are_disjoint_from_the_single_node_range_and_bounded`
now holds every block under 32768.

**[F40](../features/replication.md) added 22**, and the total went 1,320 → 1,342 - across five
commits, the last of which carries the docs, so this is the count of all five together. Seven
are `shoal-core` unit tests: 3 in `wal/tests.rs` - the shared WAL and the memory log under
openraft's storage conformance suite, four forced rotations completing every `IOFlushed` once,
and two groups' streams recovering independently with one's completions held and the tail
dropped - 1 in `wal/tests.rs` over the checkpoint file round-tripping a membership keyed by
shard addresses, 1 in `wal/frame.rs` over every frame kind and a torn tail, 1 in `map.rs` over
the placement rule at three and four nodes and unequal shard counts, and 1 in
`conf/cluster.rs` over the `replication:` block. Three are `shoal-proto` unit tests: the
command envelope and the replicate heads in `protocol/peer/replicate.rs`, and shard addresses
and group ids in `identity.rs`. Three are `shoal-bench` unit tests: the three replication arms
on one placement, `infeasible_rf_policy_is_not_a_throughput_arm`, and
`capacity_capture_records_lag_and_offered_load`, the two C10 rows. Nine are `shoal`
integration tests, the M4 acceptance tests in `cluster_fixture.rs`, which
[C11](../distributed/testing.md) names; three of them drove the design rather than confirmed
it - the isolation test that moved writes to the local replica, the first restart test that
found openraft stopping a leader on a volatile follower's empty log, and the segment test that
found a blank entry handed to a compactor - and the first smoke run of the arms found a write
proposed to a group whose handle was still being built, which became a wait rather than a
test. The fixture suite is run at `--test-threads 6` since
[item 100](resolved/clone-fencing-under-load.md), and still is now that the item is resolved:
at thirty-two threads on this host the children die at glommio's io_uring probe.

**[F39](../features/membership.md) added 31**, and the total went 1,289 → 1,320 - across five
commits, the last of which carries the docs, so this is the count of all five together. Fifteen
are `shoal-core` unit tests: 3 in `control/detector.rs` - phi growing with silence, regular
reports fresh and stale ones ignored, and a seeded member's grace period; 6 net in
`control/types.rs` over `ControlState::apply` - a joiner admitted and observing itself up,
incarnations fenced with the highest winning, health and shard reports moving the version once
per change, an initialization versioned once and remembered, the voter policy as a versioned
operation, and a membership entry reflected in the roles, with the F37 bootstrap test rewritten
for the new state; 3 in `map.rs` - write admission following the policy and the up count, a
joiner unplaced until initialized, and the shard's map cell installing only newer maps; 2 in
`meta.rs` - a format 2 marker upgraded on its first rewrite and a joiner adopting its cluster
once; and 1 in `shard.rs`, that queued topology frames fold to the newest while answers keep
their order. Two are `shoal-proto` unit tests: `table_ids_follow_their_names` in `identity.rs`
and the admin bodies' round trip in `protocol/admin.rs`. Fourteen are `shoal` integration
tests: the thirteen M3 acceptance tests in `cluster_fixture.rs`, which
[C11](../distributed/testing.md) names, and
`table_ids_are_stable_across_a_reorder_and_distinct_by_name` in `fingerprint.rs`, which pins
the fixture schema's two ids as literals. The first smoke run of the cluster arms found the
harness reading its record while the leader was still promoting the joiner; that became a
wait in `initialize`, not a test.

**[F38](../features/inter-node-transport.md) added 24**, and the total went 1,265 → 1,289 - across
six commits, the first five of which added tests and no docs, so this is the first count since.
Eight are `shoal-proto` unit tests: the seven in `protocol/peer/tests.rs` over the hello, the
refusal codes, the forward, the forwarded answer, the control heads and the snapshot frames, and
`a_peer_listener_requires_a_certificate_from_the_cluster_authority` in `tls/tests.rs`. Four are
`shoal-core` unit tests: `peer_rejects_wrong_cluster_identity_and_malformed_payload` - a C2 M2
acceptance row that runs a real loopback handshake - two in `ring.rs` over the placement map, and
`extracting_a_context_is_the_inverse_of_adopting_one` in `trace.rs`. Six are `shoal` integration
tests: the other three C2 rows and `control_lane_answers_a_vote_from_a_placed_peer` in
`cluster_fixture.rs`, `client_disconnect.rs` - a **new** binary holding the one test for
[Resolved #94](resolved/disconnected-client-cleanup.md), which was run against the unfixed line
and failed on its eighteenth round - and `the_schema_id_is_the_fingerprint_without_the_version`
in `fingerprint.rs`. Six are `shoal-bench` unit tests: three over the hop arms in
`cluster_hop.rs` and three over the staging in `harness/cluster.rs`. The fourteenth feature-gated
test is `a_stage_report_splits_each_op_by_hop`, which is what found the origin's record of a
forwarded query saying `other/same`.

**[F37](../features/node-identity-control-plane.md) added 27**, and the total went 1,238 →
1,265. Seventeen are `shoal-core` unit tests: 5 more in `meta.rs` over the format 2 marker —
bootstrap idempotence, both mode changes, `verify_cluster` refusing without a write, the one
field that is rewritten and never backwards, and the exclusive directory lock — with the existing
four rewritten for the new signature and the format 1 refusal; 4 in `conf/cluster.rs` over
`DurationSpec`, the C1 defaults and what `validate` refuses by milestone; 4 in `control/cores.rs`
over the affinity; 1 in `control/types.rs` over `ControlState::apply`; and the two conformance
suites plus the crash test in `control/runtime` and `control/store` — three functions that run
ninety of openraft's own tests between them. Three are `shoal-proto` unit tests over `NodeId` and
`ClusterId`. Six are `shoal` integration tests: the five M1 acceptance tests in
`cluster_fixture.rs`, and `partition_keys.rs`, a **new** binary holding the one golden-key test
for [Resolved #65](resolved/gxhash-pin.md) — which found items 92 and 93 on its first expansion.
Item 92 is [resolved](resolved/composite-partition-key.md); ~~[item 93](known-issues.md) is open~~ item 93 is [resolved](resolved/archived-partition-hash.md) too. One is a `shoal-bench` unit test holding the cluster overhead arm to its
standalone twin. ~~`shoal-spike` has no tests: it is a measurement, not a claim.~~ `shoal-spike` had no
tests then, being a measurement and not a claim; X11 gave it three, over the codec of its throwaway
frames, which a measurement still has to get right.

**[F36](../features/cluster-harness.md) added 40**, and two new crates' worth of them: 24
`shoal-model` unit tests and the 4 in its `protocol_model.rs` — the three M0 acceptance tests
over the protocol model and the builder check behind the stale-report schedule — 4 in a new
`shoal` integration binary, `cluster_fixture.rs`, whose two `#[ignore]`d functions are the
**children** the fixture re-executes the binary as and are what moved the ignored count from two
to four; 2 in `pool.rs` over `ShoalPool::ready` and port zero
([Resolved #38, 58, 88](resolved/pool-readiness.md)); 2 `shoal-bench` unit tests, over the
cluster port allocator and `compare` naming a cluster difference; 2 in `committed_artifacts.rs`
holding every workload to its frozen port and every capture to having no cluster record; 1 in
`explore_index.rs` making the three facts mirrors total; and the 1 in a new
`acceptance_tables.rs`, which parses the distributed chapter's tables and requires every test of a
delivered milestone to exist. The sixth of those groups is the one that found something on its
first run: two F34 fields the explorer had never mirrored.

**[F35](../features/wire-trace-context.md) added 11**: 7 `shoal-proto` unit tests over the trace
context codec and the widened preamble, 2 `shoal-core` unit tests over adopting a peer's parent, 1
doctest on `TraceContext::new` — a doctest worth having rather than an example, because what it
demonstrates is the **refusal**: an id of all zeroes builds no context — and one new integration
binary, `trace_propagation.rs`.

**That binary is the one place in this suite where a feature it does not ask for decides whether it
runs at all**, and it is worth understanding before somebody "fixes" it. It carries
`#![cfg(feature = "otel")]`, because `otel` is what puts a trace context on the wire and a client
built without it is joined to nothing on purpose. So `cargo test -p shoal` compiles it away and
reports 214. `cargo test --workspace` runs it and reports 215 — because `shoal-bench`'s `workloads`
feature enables `shoal/otel`, and cargo unifies features across a workspace build. Neither number
is wrong and the difference is not a flake; it is a **feature reaching this binary from another
crate entirely**. A change to `shoal-bench`'s feature list could silently stop this test running,
and nothing would fail.

**[Resolved #89](resolved/fragmented-query-traces.md) and
[Resolved #90](resolved/divergent-layer-filters.md) added 3**, and the total went 1,184 → 1,187.
One is a new integration binary, `tracing_topology.rs`, and it is the second binary here to assert
on the **shape** of what the engine emitted rather than on an answer it gave — `disk_lookups.rs`
was the first, and for the same reason: both paths return the same rows, so nothing about a
response says which one ran. It was written before the fix and reports what the tree did then, root
by root:

```
one query's spans resolved to 3 separate traces:
  root … (Coordinator::handle_client): Coordinator::handle_client, Shard::handle_query, PersistentTable::block_on_load, Shard::handle_released, Shard::reply
  root … (loader::read_partition): loader::read_partition
  root … (Fsloader::spawn_task): Fsloader::spawn_task
```

It reads `tracing`'s own `Attributes` rather than an exporter's output, so it asserts about the
span tree the registry builds and not about one collector's rendering of it — which also means it
needs no OpenTelemetry dependency in `shoal`'s dev-dependencies.

It carries a **second** assertion for a defect that looks identical and is not: that both spans the
fix opens by hand are **entered** somewhere. `tracing-opentelemetry` timestamps a span when it is
exited, so a span that is only ever held as a parent exports with zero duration — the trace joins
correctly and the root draws as a tick. That was reached while building the fix, and the assertion
was checked the same way the first one was: replacing the relay's `span.enter()` with an empty span
fails it with `Coordinator::route was opened and never entered`.

The other two are `shoal-core` unit tests, and neither could be an integration test.
`one_source_decides_what_every_layer_filters_on` covers a private decision function that was split
out of `filter_directives` **so that it reads no environment** — the alternative is a test that
sets `RUST_LOG`, which every other test in that binary shares.
`a_read_links_every_query_but_the_one_that_asked` needs `on_follows_from`, which is the only place
a span link is visible at all; it scopes its own subscriber with `tracing::subscriber::with_default`
rather than installing a global one, which is the pattern
[item 69](known-issues.md#69-shoalctl-and-the-tests-still-install-no-tracing-subscriber) asks
`trace.rs` for and the first test here to use it.

**[F34](../features/benchmark-tracing.md) added 20** before that, and the total went 1,164 → 1,184. Three of
them are the **first tests this repository has over a binary target** — `shoal-workload`'s `main`
had none, because the only thing in it worth asserting used to be argument parsing. What made it
worth testing is `trace_options`, and specifically that it sets `stderr`: the runner harvests the
hotpath profile from the last line the workload writes to **stdout**, so a log line on that stream
lands inside `<label>.hotpath.json` and is found a capture later, reading as code that was never
called. `a_workload_logs_to_stderr` is that assertion and is the reason the function was split out
of `run` at all. `an_unlabelled_run_still_reports_itself` covers the hotpath phase, which is the one
phase that passes no `--label`.

Two are in `compare::macro_layer` and they come in a pair, which is the point.
`a_traced_capture_does_not_compare_to_an_untraced_one` asserts the warning fires;
`matching_trace_facts_are_not_reported` asserts it does not fire otherwise, because a warning that
appears on every ordinary comparison is one nobody reads by the third time. The third leg is
`two_lifted_v1_captures_still_share_their_workload`, which already existed and gained an assertion:
the whole committed corpus records no tracing facts at all, and reading that silence as *untraced*
would have declared it uncomparable with itself.

Three are over `Meters::install`, and all three are about what is **not** installed: that a configuration naming no sink gets no pipeline — the property that keeps a capture whose numbers will be committed from spending its run failing to reach a default endpoint — and that either sink alone is enough, since metrics without spans is a real configuration and requiring a trace backend would make the cheap half depend on the expensive one.

Two more are in `harness::conf` — that the harness no longer forces `tracing.level` to `Warn`, and
that the level and the sink both reach the artifact — and seven are in `shoal-core`, five over the
new configuration (`sample_ratio`, the metrics sink, its derivation from the trace endpoint, and
both `deny_unknown_fields` refusals) and two over `trace.rs` itself. Of those two,
`a_sample_ratio_selects_a_sampler` is the one worth naming: half of it asserts a configured ratio
is used, and the other half asserts that **no** ratio still means the SDK's default — a default that
quietly started sampling would throw spans away for every deployment that has never heard of the
setting.

**The tracing configuration rework added 9**, and the total went 1,155 → 1,164 — eight unit tests
and one doctest, which is the first doctest this repository has added since `Networking::tls`. Five
are over `RemoteTracing` in `server::conf`, and the one that matters is
`the_deprecated_grpc_spelling_still_loads`: the variant was renamed from `Grpc` to `Otlp` because it
never spoke gRPC, and every config written before the rename — including the one checked into this
repository — uses the old word. The test pins that the old spelling still parses **and** that it
widens into the same settings the new one produces, so the compatibility is a property with a test
rather than a promise in a changelog. `a_misspelled_otlp_key_is_rejected` carries the
`deny_unknown_fields` rule down to the new struct, for the same reason item 18 exists: a typo in a
tenant header would otherwise export to the wrong place in silence.

Three are over `TraceGuard` in `server::trace`, and they are the first tests in this tree over a
`Drop` impl's observable effect. `dropping_the_guard_flushes_queued_spans` asserts the premise
before the conclusion — the exporter is empty while the span sits in a batch queue whose timer is
an hour out, and non-empty after the drop — so it fails if the batching it relies on stops holding
the span, rather than passing vacuously against an exporter that was never going to be empty. They
run against a `RecordingExporter` written in the test module rather than the SDK's own
`InMemorySpanExporter`, because enabling that crate's `testing` feature forces a full lockfile
re-resolution.

**[F33](../features/chart-readout.md) added 12**, and the total went 1,143 → 1,155. One of them is
the evidence on [Resolved 86](resolved/hover-label-reads-in-decades.md#evidence) and it is a
reproduction rather than a reading, which is unusual for a defect in a canvas nobody here can draw:
`egui_plot::default_label_formatter` and `HoverPosition` are both public, so the test calls the exact
function the unfixed tree used, with the position the unfixed tree would have handed it, and keeps
the `\nx = 3.000\ny = 5.615` it returned — an empty series name and a logarithm, where the
measurement is 412,500 queries a second. Six more are over `readout`, which is written as pure
functions with the drawing at the end for exactly this reason. Three are over
`Index::captures_answering` on the fixture and two over the committed corpus, and both corpus tests
carry a **non-vacuity assertion**: one fails if every capture turns out to carry a macro layer, the
other if no selection narrows what any capture answers. Without those two the greying could pass
while saying nothing about anything, which is the failure mode of every test written over a property
of a corpus rather than of a function.

**[F32](../features/chart-line-identity.md) added 14**, and the total went 1,129 → 1,143. Two of them
are the evidence on [Resolved 84](resolved/identical-facts-one-line.md#evidence), written against the
unfixed tree, and they answer a question no test over `Source::series` had asked in three features:
what happens when two selected workloads agree in every fact the curve key holds. The answer was
`left: ["one"]` — the same line [Resolved 82](resolved/one-line-per-capture.md#evidence) opens with,
on a smaller set, which is what makes this item that one's remainder rather than a new kind of
defect. `explore_index::two_workloads_the_facts_cannot_tell_apart_are_two_lines` is the corpus half,
and it asserts the *premise* before it asserts the chart: the two keyed gets record identical
`ScaleFactsLite`, and the day somebody gives one of them a distinguishing fact the test stops being
about anything and says so rather than passing vacuously.

Three are the first tests this repository has over a drawing module's **decisions** rather than its
palette. `plot::stroke_of` is the one place the rule *dash means the capture on a sweep, and the mark
carries both channels on a timeline* is written, so it is tested directly — including
`a_timeline_ignores_the_capture_position`, which pins the half of the rule that is a deliberate
absence. That is as close to the pixels as this machine gets: the interface has never been rendered
here, and F29's note about that is still the honest description.

Two more are in `app.rs`, over `Framing`, and they are the closest thing to a test of
[Resolved 85](resolved/chart-framed-for-the-last-selection.md) that exists. The defect is a stale
zoom on a canvas, which cannot be reproduced without a display, so what is tested is the mechanism
that replaces it: `each_input_that_changes_the_chart_is_a_different_framing` walks every field and
asserts each one moved is a different framing **and** that an unchanged one is not — the second half
matters as much, because a framing that always differs is a chart that discards the reader's zoom
every frame. The resolved page says which half is evidence and which is a substitute for it.

**[F31](../features/metric-availability.md) added 9**, and the total went 1,120 → 1,129. One of
them is the evidence on
[Resolved 83](resolved/default-metric-half-the-corpus-cannot-answer.md#evidence), written against
the unfixed tree, and it is the shape of test this module keeps needing: it asks a question of the
**real corpus** that no fixture could have raised, and the answer was `88 workloads are offered on
a metric they carry no value for`. Twenty-two tests already covered `shoal-top` and none of them
had ever asked whether a measurement carried the metric being read off it — the six F29 tests over
series construction assert that an absent measurement stays absent once it is *drawn*, which is the
same property one step too late. Three more run against the corpus:
`every_offered_metric_has_a_measurement_behind_it` walks every measured workload and every metric
the control would offer for it, `the_presets_pick_arms_that_answer_their_own_metric` covers the
opening chart, which is the one nobody chose and so the one failure a reader cannot attribute to
something they did, and `a_metric_list_narrows_to_what_the_whole_selection_answers` checks the
intersection holds on the corpus and not only on the fixture that models it. The five in
`shoal-top` needed the fixture extended for the first time since F30: it gave every point an
`ops_per_sec` and a single operation called `read`, so the two shapes half the real corpus has —
an arm that counted no queries, and an arm that recorded a different operation — could not be
written down at all.

**[F29](../features/benchmark-explorer.md)'s dark theme added 5**, and the total went 1,115 →
1,120. They are the first tests in this repository that touch a drawing module at all, and they
exist because the amendment they cover is otherwise held by nothing: the explorer's UI has never
been rendered on this machine, so a theme that stopped installing would look exactly like a theme
that installed and was ignored. `the_explorer_opens_dark` is the requirement stated as an
assertion — the stock preference is `System`, and the test checks that first, so it is a change
being observed rather than a default being restated. `both_themes_are_registered` catches one
theme installed over the other's values, which is a switch that appears to do nothing.
`the_two_palettes_have_the_same_arity` guards the property that made two palettes safe rather than
confusing: `theme::series` wraps on the palette's own length, so two lengths would mean a curve
resolving to a *different hue* in each theme — pressing the switch would change identity rather
than shade. Since [F32](../features/chart-line-identity.md) the index into them is the **table**
rather than the curve's position, which makes that test stronger: the first four slots are
`index::TABLE_ORDER`'s and have to mean the same table in either theme. They need only an
`egui::Context::default()`, so they run headless.

**[F30](../features/plot-axis-units.md) added 12**, and the total went 1,103 → 1,115. Ten are unit
tests in `shoal-top`, and three of those ten were written **against the unfixed tree and kept the
output** — they are the evidence on
[Resolved 82](resolved/one-line-per-capture.md#evidence), which is a defect the six tests that
already covered that module could not have caught, because none of them had ever asked how many
series a multi-workload selection produces. Two more are the ones worth having for a different
reason: `row_count_does_not_split_a_width_sweep` guards a trap the fix walked into once — a curve
key holding a fact that *co-varies* with the key axis turns a sweep into a scatter of single points
— and `timing_does_not_split_a_throughput_chart` guards the opposite failure, a refusal that is
correct for a percentile being applied to a rate. The last two are in `explore_index.rs`, against
the **real corpus**, and they are what turns F29's claim that the explorer reproduces the book's
charts *arm for arm* into something checked: each applies a preset, joins its arms against
`arms::grid` filtered exactly as the generated page filters it, and asserts the curves come out one
per table.

**[F29](../features/benchmark-explorer.md) added 19**, and the total went 1,084 → 1,103. Nine are in
a new binary, `explore_index.rs`, and they run against the **real corpus** rather than a fixture,
the way `committed_artifacts.rs` does and for the same reason. Three of those nine are the ones
worth having. `the_four_blocks_are_carried_whole` compares each projected block with the
`&'static str` on `FAMILIES`, because the four mandatory blocks are the one thing on a results page
a chart cannot carry and a truncation on the way across would be a silent downgrade.
`formatters_agree` walks every branch of five functions that exist **twice** — `shoal_top::fmt` is a
copy, because the explorer cannot link a crate that pulls `walkdir` — and is the only thing standing
between the two copies and a fork. `the_explorer_crate_is_wired_the_way_the_lockfile_needs` reads
`Cargo.toml` as text, because `default-features = false` on the `shoal-top` dependency is a manifest
property that nothing else in the suite could notice breaking. Six more are unit tests in
`shoal-top` over series construction, where the whole question is whether an absent measurement
stays absent; three are in `shoal-bench`'s server, over the route table and the content types; one
is a doctest.

**[F28](../features/rearchived-rows.md) added 10**, and the total went 1,074 → 1,084. Four are in
`shoal-proto`: two over the generated mirror, which serialize a row out of its own archive and
compare the bytes with what rkyv writes for the owned row, and two over `RowRef`'s archived variant
— including a reply mixing resident and archived rows, which is what an ordinary get across several
partitions is. Two are counts in `shoal-core` asserting that an archived scan **points at** every
row it returns and that a projected one still builds every row; one more is the unsorted twin. The
last four are integration tests over a partition that is genuinely on disk, sorted and unsorted, in
both cases reading the same rows back resident and archived and requiring the two answers to be
identical. The count tests are the ones that matter: both paths answer the same rows, so nothing
else in the suite would notice a get that quietly went back to materializing them.

**[Resolved #80](resolved/never-flushed-partitions.md) added 1**, and the total went 1,073 → 1,074.
It is one test in a new binary, `disk_lookups.rs`, and it is the first test in the suite that
counts what the engine **asked storage** rather than what it answered a client. It has to: the
defect it reproduces changed nothing about any answer — a partition that had only ever been
written to asked its storage engine about an archive that did not exist, on every single get, and
both the wasteful path and the fixed one return the same rows in the same order. The count comes
from the `PersistentTable::block_on_load` tracing span, which is in the shipping code rather than
added for the test, so what it measures is the lookups the engine actually makes. Six gets over
two never-flushed partitions: six lookups before the fix, two after. **That binary holds one test
and must** — the counter and the subscriber that feeds it are process wide.

**[F27](../features/grouped-responses.md) added 13**, and the total went 1,060 → 1,073. Three sit
in `shoal-proto` over `RowRef` — and the third of those is the reason the other two mean anything:
rkyv `memcpy`s a type it can prove has no padding, and a `Vec<T>` reaches that branch while a
`Vec<RowRef<'_, T>>` cannot, so the byte-identity test compares two different writers rather than
one against itself. That is asserted rather than assumed, because if rkyv ever stopped enabling the
optimization the comparison would pass while proving nothing.

Four more are in `shoal-proto` over the group index — including one that merges four shares in six
different arrival orders and checks the result against the hashing implementation it replaced,
which is kept `#[cfg(test)]` for exactly that. Three are a new `grouped_responses.rs`, archiving
every variant of both generated response enums and comparing the bytes. Two are in `shoal-core`
and state [O2](optimizations.md)'s claim as a **count**: a resident unprojected scan of three rows
copies zero of them, and an archived scan of the same three builds all three. One is an
integration test in `persistent_sorted_table.rs`.

**That last one was a test whose own doc comment recorded that it did not do what it was written to
do**, which is unusual enough to say here. It was meant to compare the two reply paths against each
other, and did not, because the sorted table never reached the borrowing one — see
[Resolved #80](resolved/never-flushed-partitions.md), which has since fixed that, so the test now
does what it was written for. It was kept, with the claim corrected, because what it does check was
still worth checking. It was only known to be vacuous because the path was probed rather than
reasoned about — and the probe is what the lookup count in `disk_lookups.rs` replaced.

**[F26](../features/archive-routed-requests.md) added 5**, and the total went 1,055 → 1,060. It
added a sixth that a default run does not reach, taking the `stage-profile` extras from 12 to 13:
`a_parked_get_does_not_count_its_disk_wait_as_execution`, over the stamp a replayed query used to
overwrite. That one was found by reading the change rather than by a failure, which makes it the
only test here written for a defect that had never been captured — the layer it is about only runs
under a feature flag, so nothing would have reported it. They
are all in one new binary, `archive_routing.rs`, and they are all the same kind of test: the
coordinator now routes a bundle without deserializing it, which splits one function into three,
so each of them checks the three against the one they replaced rather than against a hardcoded
answer. `split_by_shard` is kept in the tree for exactly that reason — it is no longer on the live
path and it is the only definition of correct the new path has. Four of the five were confirmed by
breaking the code under them: dropping the `normalized()` call fails two, and routing a write with
keys to narrow to fails a third.

**[F25](../features/read-buffers-are-filled-not-zeroed.md) and
[Resolved #79](resolved/micro-only-capture-current.md) added 8**, and the total went 1,047 → 1,055.
Five are over reads that no longer zero the buffer they are about to fill, and all five are about
the same risk rather than about the removal: a buffer nothing wrote is uninitialized memory, so
every one of them delivers its bytes *in pieces* or stops halfway. `a_body_read_in_chunks_holds_every_byte_it_was_sent`
and `a_payload_that_arrives_in_pieces_is_read_whole` build their payloads out of bytes that are
never zero, so a tail the read missed is visible rather than plausible.

The other three are over `Page::current_for`, and two of them fail against the tree before the fix.
They are the cheapest kind of test for the most expensive kind of defect: `render` chose one
capture for all eleven pages, so a capture of one layer emptied the pages of the others, and
nothing failed — the pages rendered, said nothing had been measured, and were committed in that
state. Reproduced end to end first with `render --current inline-probe`, which is a real committed
micro-only capture and takes `grid.md` from 59,287 bytes to 3,459.

**[Resolved #78](resolved/sources-manifest-drift.md) and [F24](../features/routing-benchmarks.md) added 2**, and the total went 1,045 → 1,047. The first is
is the cheapest test on this page and it is here as an argument about what tests are for:
`every_source_the_manifest_names_exists` walks the paths in `docs/perf/sources.json` and asserts each
one resolves. Six of the seventeen did not — the client and the wire protocol had moved crates in
[F15](../features/client-server-split.md) and the list had not followed — so the micro layer was not
hashing the protocol module `wire.rs` half exists to measure, and eight captures had been reported as
*unaffected* by changes that affected them. Nothing failed, nothing warned, and the table kept
printing plausible verdicts for four months. **A hand-maintained list with no test is a list that is
wrong and cannot say so**, and the check that catches it is nine lines.

The second is the same lesson arriving twice in one change. `BENCH_TARGETS` is a second
hand-maintained list — the one that makes `shoal-bench` discover a criterion bench at all — and
[F24](../features/routing-benchmarks.md)'s new bench reached `shoal/Cargo.toml` and
`docs/perf/sources.json` and not that. `cargo bench` ran it, `list --refresh` reported the same 527
ids as before, and nothing said a bench target was missing, because a shorter list is a valid list.
`every_bench_target_is_declared_and_exists` asserts every `[[bench]]` in `shoal/Cargo.toml` is named
there and that every source named there is a file, and it fails against the tree before the fix.

**[Resolved #76](resolved/stage-join.md) added 6**, and it is the only change here to move the two
counts in opposite proportions: 2 in a default run and 4 behind the feature. The default two are
over `collect::stages::check`, which judged the stage layer on the artifact's summed join and now
judges each report on its own — one of them rebuilds `f22-row-size`'s shape, where 200,000 joins
from one workload carried three zeros past the threshold, and it passes against the tree before the
fix. Three of the feature-gated four are unit tests over the `StageLog` every driver now gathers
through. The fourth is `stage_join.rs`, a new integration binary and **the first test anywhere that
starts a server under `stage-profile` and reads what it wrote**: it runs one grid arm at smoke scale
and asserts the report has a join in it. The eight tests that existed before it are pure functions
over `build_report` fed fabricated halves, which is why all eight passed while three of the layer's
four reports were empty. The total went 1,043 → 1,045, and the feature-gated count 8 → 12.

**[F23](../features/self-sizing-staging-buffer.md) added 7**, and the total went 1,036 → 1,043. Five
are pure functions over `staging_target`, the rule that decides how wide a staging buffer is: that
it batches eight records, that it never drops below the configured floor, that it stops at the
ceiling, that a record wider than the ceiling still gets a buffer of its own — records are never
split, so that is a correctness property no configuration may override — and that a ceiling pinned
to the floor reproduces the old `max(default_buffer_size, size)` at nine widths either side of it,
which is simultaneously the escape hatch and the definition of what changed. The other two are a new
integration binary, `intent_log_batching.rs`, and they are the reproduction: one bundle of 128 rows
of 8 KiB against a 4096 byte buffer, and the shard's intent log read back off disk. It failed against
the tree before the fix with `128 rows were written in 128 flushes, which is one record per write`.
Its control pins the other direction — a ceiling at the floor gives back exactly one write per
record — so the first test measures the sizing and not something else that happens to batch.

**[F22](../features/row-size-benchmarks.md) added 21**, every one of them a `shoal-bench` unit test,
and the total went 1,015 → 1,036. Four over the grid — that the two width arrays do not overlap,
that the two depth ladders cross at exactly one arm rather than minting it twice, that the width
axis is swept at all three mixtures on all four tables, and that the three arms the stage layer
profiles are three arms that exist. Two over the configuration sweep's width repeats: that a repeat
names a declared knob at a width it does not already run, and that it runs every rung its sweep
does. One that reproduces [item 73](known-issues.md) — two stage runs getting two artifacts. And
one that should have existed already: `the_runners_copy_of_the_profiled_workloads_is_current`
asserts the runner's two lists of profiled workloads match what the workloads say, which two doc
comments claimed a test did before one did. Five more over the stage artifact: that a version 1
bare report still reads and is filed under the only workload that could have written one, that a
report naming its own workload keeps that name, that an artifact of several reads as several and
sums their joins, that the report a page draws when it wants one is chosen deterministically, and
that an artifact from a future version is refused rather than rendered. And three over the
configuration page's reading order, which reproduce and pin
[item 74](resolved/conf-knob-dropped.md): that a knob the order does not name reaches the
recommendation table anyway, that a *section* still takes only its own half, and that a sweep
repeated at another row width sorts beside the sweep it repeats. And four over the stage
collector: that several reports fold into one artifact keyed by the workload each names, that an
unnamed report is refused rather than filed under a guess, that two reports claiming one workload
are refused, and that a file the plan named and no run wrote is an error rather than a shorter
artifact — which is what stops the never-cleared scratch directory leaking a previous capture's
reports into this one's. And one that guards something the identifiers had only been getting
right by luck: `no_two_workloads_share_a_slug` asserts no two of the 374 flatten to the same file
name, which is what names both a workload's scratch results and its storage directory —
`macro/grid/depth/1/512`, new with this feature, is one character from colliding with
`macro/grid/depth/128`.

**The one that carries the feature is `grid::the_width_axis_is_swept_at_every_declared_mixture`.**
The whole point of the `r0` and `r100` sweeps is that a width effect can be attributed to the write
path by subtracting one from the other; a sweep short of a width or short of a table is a pair that
cannot be subtracted, and the arms would still be minted, still run, and still render. Counting per
mixture per table is what catches it.

**[F20](../features/configuration-sweeps.md) and [F21](../features/benchmark-groups.md) added 29**,
every one of them in `shoal-bench`, and the split says what each feature rests on. Twenty-six unit
tests: nine over the configuration sweep, eleven over the group table, three in the registry over
`--group` intersecting rather than replacing, one over seed bundles fitting inside a *narrowed*
frame, and two over parsing a swept value back into the number behind it. Plus three doctests. The
total went 986 → 1,015.

**The one that carries the feature is `conf_sweep::an_arm_moves_one_field`.** Everything on
[Configuration and what each setting is worth](../performance/configuration.md) rests on an arm
differing from the base in exactly one field, because that is what makes the gap between two arms
attributable to a setting; the test counts the moved fields with one term per field, so a field
added to `ConfOverrides` without a term is a visible omission in the diff rather than a check that
silently stops covering it. `every_sweep_covers_the_shipped_default` is the second: it resolves the
committed `shoal.yml` and asserts each sweep contains the value in use, so retuning that file fails
a test instead of leaving the page recommending against a reference that is not on the chart.

**`groups::the_conf_halves_partition_the_sweep` is a counting test that earns its place.** It
asserts every configuration arm is in exactly one of `conf/storage` and `conf/resources` — not
neither, not both — which is what makes two half-captures add up to the whole one, and it is the
kind of thing that goes wrong silently when a prefix is added.

**[F19](../features/chart-legends.md) added 19.** Sixteen unit tests — seven over the shared
legend's layout, four over the sweep's canvas and its data-derived ticks, three over the encryption
charts now being drawn in nanoseconds and covering every depth, and two over the axis byte
formatter — plus two integration tests in `chart_geometry` and one doctest. The total went
967 → 986. **The two integration tests are the ones that matter**, because the fourteen unit tests
draw charts and assert about strings, while `every_series_is_named_once` and
`legend_names_stay_with_their_swatches` assert about *geometry* over the widest legend the renderer
can be asked for — which is the only place the text-width estimate is checked at all. Nothing
measures text here, so nothing else can.

**[F17](../features/workload-grid.md) and [F18](../features/results-pages.md) added 71**, every one
of them in `shoal-bench`. Sixty unit tests net: sixty-three added — the grid's fourteen, the
row-width and key distribution generators' eleven, the two new chart kinds' fourteen, the family and
page registries' nineteen, and the arm selector's five — less the three that replaced six in
`page.rs`, whose section builders moved out to the ten page modules. Two integration tests over the committed corpus, both of which
exist to protect it rather than to test new code — one asserts the four new `ScaleFacts` fields stay
skipped when absent, because if one stops being skipped every existing workload re-serializes with
new nulls and the whole corpus churns on a change that measured nothing. And nine doctests. The
total went 896 → 967.

**The two that matter most are registry tests rather than behaviour tests.**
`family::every_workload_has_a_family` and `pages::every_page_renders_with_nothing_captured` are what
stop a new sweep landing on the site as an unexplained chart, and what stops a clean checkout
failing to build the book. Neither tests what any code computes; both test that a thing was not
forgotten, which is the failure mode the page they replace actually had.

**[F16](../features/client-builder.md) added 20.** Twelve `shoal-client` unit tests over
`PoolConfig`'s defaults, the endpoint resolver and `endpoint_order`; a new `pool.rs` integration
binary carrying six; and two doctests. The total went 876 → 896. **Six of the twelve unit tests
exist because the integration test was not enough** — `an_endpoint_that_is_down_is_tried_past`
passes against a build with the failover loop stubbed out, since `bb8`'s retries and the round
robin counter reach a live endpoint on their own, so what the loop actually buys is pinned over
`endpoint_order` directly. That is the general lesson: an end-to-end test that passes either way is
not a test of the mechanism.

**[F15](../features/client-server-split.md) moved where they live without changing what they
cover.** Splitting `shoal-core` into three crates re-attributed 177 unit tests and added 8. The
total went 868 → 876; nothing was lost, and a reader seeing `shoal-core` drop by more than half
should read this table rather than assume it was.

**Every number below was re-measured**, package by package, rather than incremented. Four of them
were stale — `shoal-core`, both `shoal-bench` rows and the doctests — and one whole row was
missing, which is why the table summed to 1,084 while the header said 1,155. ~~It sums to 1,187
now.~~ ~~It sums to 1,198 now~~ ~~It sums to 1,238 now~~ ~~It sums to 1,289 now~~ ~~It sums to 1,320 now~~ It sums to **1,342** now, against a `--workspace` run — which is
the run the `shoal` integration row is counted from, and the only one that builds
`trace_propagation.rs`.

| Where | Tests | |
| --- | --- | --- |
| `shoal-proto` unit | ~~214~~ ~~218~~ ~~220~~ ~~235~~ ~~242~~ ~~249~~ ~~254~~ ~~259~~ ~~276~~ ~~282~~ ~~283~~ ~~307~~ ~~324~~ ~~328~~ ~~341~~ ~~351~~ ~~354~~ ~~356~~ ~~365~~ ~~366~~ ~~367~~ ~~368~~ ~~372~~ ~~377~~ ~~378~~ ~~379~~ ~~380~~ ~~381~~ ~~383~~ ~~384~~ ~~395~~ ~~405~~ ~~406~~ ~~405~~ ~~422~~ ~~424~~ ~~425~~ ~~426~~ ~~429~~ ~~430~~ ~~445~~ ~~446~~ ~~456,~~ ~~476,~~ ~~480,~~ ~~482,~~ ~~483,~~ ~~485~~ ~~494~~ ~~495, one ignored~~ ~~496, one ignored~~ ~~498, two ignored~~ ~~506, two ignored~~ ~~507, two ignored~~ ~~509~~ 524, up 14 with [F175](../features/grouped-aggregates.md): the groups' fold, order, bytes and sketch (9), their chunk (2), a grouped page's frames (2) and its statements (1), counted by its own run (2026-12-23); two ignored, up 2 with shoalctl's [edits](../operations/shoalctl.md#editing-a-cell) (2026-12-23), an archived time printed as the literal that names it and a literal read on its own; up 1 with [F173](../features/shql-conditions.md), the `IF` of each write in `parser/write/tests.rs`; up 8 with [F172](../features/shql-writes.md), six in `parser/write/tests.rs` and two in completion's; up 2 and one ignored with [O207](optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row) in `filters` (`a_lookup_holds_what_a_line_search_holds`, `a_lookup_is_built_only_past_its_cut_over`, and `what_a_lookup_costs`, the cut-over's measurement, ignored); 496 up 1 with [Resolved #453](resolved/key-named-for-every-table.md) in `time::types` (`every_time_type_is_an_ordered_key_as_its_parts`, a time an `OrderedKey` as its parts); 495 up 1 with [O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job) in `protocol::stats` (`what_pages_read_on_and_kept_is_their_shards_summed`, what pages read on, took kept and let go unused summed across shards and read as none from an older build), counted by its workspace run (2026-12-06); 494, up 4 with [Resolved #431](resolved/scanned-keys-held-to-their-page.md) in `protocol::scan` (a page of rows, of partitions and an ordered page each holding a key outside what it asked, refused whole, and a listed entry under a row its path does not key), and the ignored search `find_two_colliding_paths` in `objects`, counted by its workspace run (2026-12-05); ~~490~~, up 1 with [O189](optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows) in `protocol::stats` (`a_parts_polls_and_cpu_are_counted_apart`, a part's polls and own cpu counted apart and summed across shards), and 1 with [Resolved #378](resolved/update-row-bound.md) this row had not followed, counted by its workspace run (2026-12-05); ~~488~~, up 2 with [O176](optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet) in `protocol::scan::frame_tests` (a page's head and its spec are its frame's bytes, and a node's spec is a slice of the body it read), counted by its workspace run (2026-12-03); ~~486~~, up 1 with [Resolved #375](resolved/page-hold-was-a-shared-cpu.md) in `stats` (a page's polls counted past each bound by the wall, by part, and summed across shards), counted by its workspace run (2026-11-29); 485, up 2 with [Resolved #368, #470](resolved/archived-map-counts.md) in `shared::traits` (an archived B-tree and an archived hash map whose stored count is not what they hold, each refused at validation), counted by its workspace run (2026-11-28); 483, up 1 with [Resolved #366](resolved/wire-comments-and-answer-head.md) in `protocol::object` (an operation's and an answer's head pinned by their bytes), counted with every feature on (2026-11-28, 478 with its crate's defaults); 482, up 2 with [Resolved #450](resolved/ordered-index-steps-counted.md) in `protocol::stats` (an index step counted beside captures and encodes, and an ordered page of entries counted by its end), counted by ws32 (2026-11-23); 480, up 4 with [Resolved #441](resolved/key-named-beside-its-identity.md) in `shared::key_names` (names kept by identity, narrowed with their keys, malformed ones naming nothing, and an undeclared table's naming every row); 476, up 20 with M27 ([F163](../features/declared-order.md) to [F169](../features/shql-ordered-scan.md)) and its review, counted by its workspace run (2026-11-22, ws30); up 10 with M26: a listed entry's archived bytes pinned, a listing's fingerprint mixing in its layout, only a live entry listed and never its bytes, an entry no put could make refused, a listing's page taking no spec, partitions or terms, a page of entries handed out in order, a chunk of entries that does not validate handing out none, every byte of a listing's body flipped never panicking ([F158](../features/bucket-listing-on-the-shard.md), [F159](../features/client-listing.md)), a node's listings summed over its shards, and SHQL's `LIST` naming its bucket and limit ([F160](../features/shql-list.md)), counted by its workspace run (2026-11-18); 446 up 1 with [F157](../features/scan-cpu-by-part.md): a node's merge and task cpu summed over its shards (`a_pages_own_cpu_is_its_shards_summed`), counted by its workspace run (2026-11-18); up 15 with [F156](../features/shard-aggregates.md): the fold, a hostile node's partial and every rule of a term's value in `shared::aggregates` (11), an aggregate's page and answer pinned and malformed in `scan::frame_tests` (2) and SHQL's aggregate list in `parser` (2), counted by its workspace run (2026-11-17); 430, up 1 with [F155](../features/listing-fields-apart.md), an entry's fields every field but its inline bytes, in `shared::objects`; 429, up 3 with M25's lanes shared, X38's dealing and taking, a stream narrowed to what fits, and every tablet dealt once by its choice, in `shared::scan_lanes`; 426 up 1 with [Resolved #404](resolved/seeded-scan-grants.md), a catalog with `scan` held out naming every grant it changed, in `shared::grants`; 425 up 1 with [Resolved #392](resolved/scan-map-reads-paced-and-read-ahead.md) in `stats` (a class's map reads summed over shards, and read as none from a build before them), counted from its diff; 424 counted by ws23 (2026-11-13) | up 2 with [F147](../features/scan-link-pace.md): a socket's pacing rate and unsent bound read back, and a node's link figures from before them reading as none; 422 counted by ws22 (2026-11-12), up 17 with M24: [F140](../features/scan-frames.md)'s frames, token and `scan` privilege in `protocol::scan` and `grants`, [F143](../features/scan-rows.md)'s rows reader and scan spec, and [F146](../features/shql-scan.md)'s `SCAN` in the parser; down 1 with O152's revert, counted by ws19 (2026-11-09), its row going with it; up 1 with O152, counted by ws17 (2026-11-08): a step whose cpu went unread counting nowhere and a sampled one among its samples, in `protocol::stats`; up 9 with [F132](../features/whole-partitions-in-answers.md), and one more ws11 counted that the row had not: two in `partitions`, the layout's golden bytes and a partition judged in one pass, and seven in `protocol::scan`, the chunk head pinned, a page read in order, another layout refused, every check of the reader broken alone, a root nested past its bound, a stored count not its entries, and every byte of a body flipped; up 11 with [Resolved #42, #207](resolved/sort-keys-of-any-type.md) and [F131](../features/time-types.md): six in `traits::sort_key`, each key type held to its archived order and a key built to disagree reported, and five in `time::types`, behind `chrono`, which a workspace run turns on through `shoal-client-check`; up 1 with [Resolved #357](resolved/preload-sheds-waited-out.md) in `stats`, write sheds counted by cause; up 1 with item 353's fix, a capture's parts counted by the part that held it, and 1 with [item 353](resolved/capture-allocations.md)'s counts, a long step's kernel events, which this row did not count; up 1 with [F130](../features/loop-steps-by-kind.md), a step counted by its kind, wall and own cpu; up 1 with [F123](../features/walk-and-scan-counters.md), a node's scan figures its shards' summed; up 1 with [F116](../features/scan-admission.md), a walk's class on the wire, absent a driver's; up 1 with [Resolved #333](resolved/removed-device-serves-nothing.md), a removed device serving nothing though it never failed; 377 up 5 with wave three's window: 1 with [F108](../features/object-work-in-flight.md), a document from a build before it read as no work in `stats`; 1 with [Resolved #310](resolved/peer-connections-keepalive.md), keepalive set on a socket in `sockets`; 1 with [F109](../features/reads-from-stripe-buffers.md), a hole's checksum from its length in `checksum`; and 2 with [F112](../features/object-congestion.md), a congestion control set and read back and a name judged in `sockets`; up 4: 3 with [F106](../features/lane-copies.md), a read's bytes kept where their frame was read, bytes wherever they are and every request's parts its body in `peer::chunk`, and 1 with [F107](../features/cache-default-share.md), a yield counted apart in `protocol::stats`; up 1 with [F104](../features/memory-in-a-capture.md), evictions counted by what began them and a node's figures read without them in `protocol::stats`; up 1 with [F96](../features/chunk-file-classes.md), a chunk's class and a write that outgrows it in `objects`; up 1 with [Resolved #271](resolved/lineage-judged-where-it-overlaps.md), a cut lineage judged where it overlaps; up 1 with [Resolved #266](resolved/narrowed-scrub-widens.md), a narrowed request widened over an unserved one in `scrub`; re-measured at 364 before it by `--list`, F93's four and others having been added without this row being moved; up 2 with [F91](../features/rotational-devices.md), a rotational pool's chunk, tolerance and accepted exposure in `pools`, and devices sharing a journal one failure domain in `pool_placement`; up 3 with [F90](../features/erasure-coded-pools.md), a chunk's share of a stripe and a range split at its chunks in `objects`, and the parity sample in `scrub`; up 10 with [F89](../features/scrub-and-repair.md), the `scrub` module's eight, the scrub cursor in `placement_state` and a verification in `chunk`; up 13 with [F88](../features/recovery-and-moves.md), `placement_state`'s nine, positions kept through a set change, a device retired and a target and admission in `poolmap`, and a listing and the background flag in `chunk`; up 4 with [F87](../features/tablet-walk.md), a tablet's range, a placement group's and the `walk` admin kind's two; up 17 with [F86](../features/replicated-pools.md), `stripes`'s twelve, the object lane's frames, its hello and the pin; up 22 with [F85](../features/devices-and-pools.md), the rendezvous table, placement, the pool map, devices and Resolved #212's test, counted by its run where the row had fallen 2 behind; up 1 with [F83](../features/rack-and-zone-domains.md), a level left out read as the one below it; up 3 with [F82](../features/root-capacity.md), a root's shape, an unknown use and a move judged by its uses, and up 3 with [F81](../features/failure-domains.md), which this row did not count; up 17 with [F80](../features/object-wire.md), the checksum, the object codec, the pools and `object_id`; up 5 with [F79](../features/bucket-schema.md), the generated rows' content and `path_key` frozen, `BucketId` frozen, and the catalog's bucket grants; up 5 with [F77](../features/authorization.md), the grant catalog's rules; up 7 with [F75](../features/client-cancel.md), the cancel frame and its shapes, the capability bits, the client decoder, the peer capability and frame, and figures from before it; up 7 with [F74](../features/client-routing.md), the placement rule, the route table and the leader hint's framing; up 15 with [F73](../features/bodies-across-frames.md), the stream receiver, splitter and preamble in `protocol/stream.rs` and a hello without streams; up 1 with [F65](../features/query-figures-home-tab.md), each answer kind in its own place and the query figures' size; re-measured at 219 before it, one having been added without this row being moved; up 4 with [Resolved #27](resolved/shql-quote-escape.md): a doubled quote in a literal, the raw span across one, a literal ending on one, and the completion tokenizer reading one as part of its literal; up 3 with [F52](../features/cluster-stats.md): the stats frames' deltas, older shapes and totals; up 1 with [F50](../features/cluster-operations.md): the certificate's node and the holder's reload; up 2 with [F48](../features/rolling-compatibility.md): the negotiation and the header range; the protocol, the SHQL parser, SCRAM, the TLS config — moved out of `shoal-core`. Up 3 with [F41](../features/read-consistency.md) over the read options and token sections, the read plan on a forward entry with the widened answer head, and the limit pushdown proof; 3 with [F40](../features/replication.md) over the command envelope, the replicate heads, shard addresses and group ids; 2 with [F39](../features/membership.md) over `TableId` and the admin bodies; 8 with [F38](../features/inter-node-transport.md) over the peer frames and the peer TLS config; 3 with [F37](../features/node-identity-control-plane.md) over `NodeId` and `ClusterId`; 4 with [F28](../features/rearchived-rows.md), over the mirror that writes an archived value back into its own layout and over `RowRef`'s archived variant; and 7 with [F35](../features/wire-trace-context.md), over the trace context codec and the request preamble that carries it — a round trip, the two refusals (an id that names no parent, a version this build does not write), the traced preamble's flag and length accounting, the untraced one being **byte identical** to what it always was, a frame too short for the context it claims, and the flag staying on bit 4 |
| `shoal-core` unit | ~~731~~ ~~736~~ ~~740~~ ~~741~~ ~~742~~ ~~744~~ ~~745~~ ~~750~~ ~~751~~ ~~773~~ ~~777 with three ignored~~ ~~781 with three ignored~~ ~~783 with three ignored~~ ~~789 with three ignored~~ ~~790 with three ignored~~ ~~791 with three ignored~~ ~~796 with three ignored~~ ~~797 with three ignored~~ ~~800 with three ignored~~ ~~801 with three ignored~~ ~~803 with three ignored~~ ~~807 with three ignored~~ ~~810 with three ignored~~ ~~811 with three ignored~~ ~~819 with three ignored~~ ~~821 with three ignored~~ ~~827 with three ignored~~ ~~828 with three ignored~~ ~~832 with three ignored~~ ~~833 with three ignored~~ ~~834 with three ignored~~ ~~835 with three ignored~~ ~~837 with three ignored~~ ~~840 with three ignored~~ ~~842 with three ignored~~ ~~844 with three ignored~~ ~~854 with three ignored~~ ~~859 with three ignored~~ ~~867 with three ignored~~ ~~870 with three ignored~~ ~~877 with three ignored~~ ~~878 with three ignored~~ ~~882 with three ignored~~ ~~881 with three ignored~~ ~~882 with three ignored~~ ~~884 with three ignored~~ ~~887 with three ignored~~ ~~899 with three ignored~~ ~~904 with three ignored~~ ~~905 with three ignored~~ ~~911 with three ignored~~ ~~912 with three ignored~~ ~~914 with three ignored~~~~916 with three ignored~~ ~~918 with three ignored~~ ~~919 with three ignored~~ ~~921 with three ignored~~ 922 with three ignored, up 1 with [F175](../features/grouped-aggregates.md), a grouped walk's size; up 2 with [F174](../features/conditions-on-any-field.md) in `partitions.rs`, a filterless table's frozen bytes and an older build's refusal; up 1 with [O212](optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice) in `step_clock` (`a_polls_wall_counts_what_its_thread_slept`, a poll read by its wall counting the 5 ms its thread blocked in it, and one read by the thread's clock leaving it out); up 2 with [Resolved #481](resolved/fragment-row-held-once.md) in `tables::walk` (`a_fold_room_falls_back_to_its_least_only_past_the_budget`, a fold's room naming its most and its least and drawing the least only past the budget, and `a_fold_room_keeps_a_fragment_it_hands_out`), counted by the workspace run of 2026-12-15 at `6becf285`; 916 with three ignored, up 1 with [O208](optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device) in `scans` (`a_devices_ceiling_follows_what_the_kernel_says_of_it`) and 1 with [O206](optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part) in `tables::walk::body` (`a_bodys_small_roots_are_laid_and_their_copies_kept`), counted by O208's workspace run; 914 up 2 with [O205](optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions) in `tables::walk` (`a_capture_steps_encodes_take_each_partition_whole_or_leave_it`, `a_warmed_run_of_encoded_tablets_takes_kept_deques`); 912 up 1 with [O204](optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) in `shard::scan` (`a_counts_walk_is_sized_by_its_work_and_draws_its_answer`); 911 up 6 with [O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) (one in `index::page`, four in `fs::map`, one in `walk::reads`); 905 up 1 with [Resolved #478](resolved/cluster-requires-authentication.md) in `control::types` (`a_member_requiring_no_authentication_is_refused_where_the_cluster_requires_it`), counted by its workspace run (2026-12-13); 904 up 5 with [O202](optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps) in `walk` (`a_warmed_step_copies_into_kept_room`), `walk::serializer` (`a_copy_is_kept_by_its_thread_within_its_bounds`, `a_copys_class_holds_it_with_a_quarter_to_spare`, `a_value_serialized_into_kept_room_is_its_to_bytes`; `a_value_reserved_at_its_size_allocates_once` renamed `..._once_and_then_never`) and `partitions` (`a_step_copys_record_hands_its_bytes_out_whole`), counted by `reef test -p shoal-core --lib` after its workspace run (2026-12-13); 899 with three ignored, up 6 with [O200](optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step) in `wal` (`a_segments_frames_found_in_steps_are_those_found_whole`, `a_segments_walk_stops_at_its_last_entry`) and `shard::handoff` (its four), counted by its workspace run (2026-12-12; 893 before it, six more than this row last counted); 887 with three ignored, up 3 with [Resolved #468](resolved/ordered-index-steps-by-their-cost.md) in `order_index` (`a_ranges_merge_positions_each_page_once`, `an_index_steps_key_cost_is_learned_a_quarter_at_a_time`) and `shard::scan` (`a_step_teaches_a_keys_cost_over_all_its_holds`), counted by its workspace run (2026-12-11); 884 up 2 with [Resolved #467](resolved/scan-cost-taught-by-device-wakes.md) in `scans` (`a_read_that_wakes_its_device_teaches_it_nothing`, `a_wake_holds_the_reads_placed_during_it_and_no_more`), counted by its workspace run (2026-12-11); 882 up 1 with [Resolved #464](resolved/cut-member-holds-forced-purge.md) in `replication::network` (`a_failing_members_appends_are_tried_every_heartbeat_while_forced`), counted by its workspace run (2026-12-10); 881 down 1 with [O198](optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) in `server::scan_shares`, whose eight model rows of `admit` became seven of the place queue's (`queued_turns` beside them), counted by its workspace run (2026-12-10); 882 up 4 with [O193](optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits) and [Resolved #484](resolved/order-index-page-reads-counted.md) in `tables::storage::fs::order_index` (`an_indexs_range_reads_are_counted_in_its_figures`, `a_stretch_above_the_oldest_run_is_taken_into_it`, `a_merge_into_the_oldest_under_a_commit_strands_nothing` and `merge::tests::a_bounded_index_holds_its_runs_by_its_oldest`); 878 up 1 with [Resolved #453](resolved/key-named-for-every-table.md) in `tables::partitions` (`a_named_inserts_row_is_read_as_a_plain_ones`; `undeclared_queries_and_intents_archive_to_frozen_bytes` renamed `queries_and_intents_archive_to_frozen_bytes`); 877 up 7 with [O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job): `server::budget::tests::a_permit_split_keeps_the_budgets_use`, and in `server::tables::walk::reads::tests` `a_wave_reads_on_only_through_the_tails_of_its_runs`, `a_later_walk_takes_a_kept_record_only_where_its_view_names_it`, `a_refused_record_read_on_is_never_kept`, `a_wave_with_no_room_to_read_on_reads_its_own_runs_alone`, `a_walk_that_ends_at_its_bounds_leaves_its_kept_records_kept` and `kept_records_hold_permits_covering_exactly_their_bytes`, counted by its workspace run (2026-12-06); 870 with three ignored, up 3 with [item 432](known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable)'s control election record (`server::control::elections::tests::a_standing_changes_with_its_term_and_never_with_its_log`, `answer_times_keep_the_slowest_and_count_the_late` and `an_answer_past_its_askers_budget_is_late`), counted by I432's workspace run (2026-12-06); 867 with three ignored, up 1 with [Resolved #422](resolved/admin-refusal-names-no-admins.md) (`server::authorize::tests::an_admin_refusal_names_who_asked_and_no_admin`, the refusal every admin check builds), counted by its workspace run (2026-12-05); ~~866 with three ignored~~, up 3 with [O189](optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows) (`server::tables::walk::fit_tests::a_partitions_fit_is_judged_by_reference`, `fit_tests::a_held_answer_is_taken_as_its_step_would_take_it` and `server::tables::storage::fs::index::tests::a_view_stepped_with_no_await_hands_out_what_the_awaited_one_does`), and 2 with [Resolved #378](resolved/update-row-bound.md) this row had not followed, counted by its workspace run (2026-12-05); ~~861 with three ignored~~, up 2 with [Resolved #377](resolved/resident-row-held-once.md) (`server::tables::partitions::tests::a_row_past_a_pieces_bytes_is_taken_alone`, a row past a piece's bytes taken alone; `server::tables::walk::draws_tests::a_fold_room_gives_each_part_back_and_keeps_what_it_hands_out`, a fold's room over its parts and the rows it hands out where they lie), and `split_tests::parts_clamped_at_a_cut_keep_only_rows_at_or_before_it` holding a part's rows past the cut let go; up 5 with [O188](optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond) (`server::tables::walk::serializer`: a step's serializer writes `to_bytes`'s bytes at any capacity and allocates once a value reserved at its size; `server::tables::walk::batch_tests`: a step allocates once a row; `server::tables::partitions`: a sorted piece written where its rows lie is its copy's bytes, and ends at its deadline counting its rows where they lie), counted by its workspace run (2026-12-04), its deadline row renamed for its rule of four rows; 854 with three ignored, up 2 with [O177](optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page) (`server::tables::walk::rows`: a chunk's root is an owned answer's bytes, and a warmed chunk allocates only its root), counted by its workspace run (2026-12-03); ~~852~~ with three ignored, up 3 with [O175](optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part) (`server::tables::walk::body`: a body's range allocates nothing a partition, and is its bytes and holds its draw; `server::objects::range`: windows in order step over each part once), counted by its workspace run (2026-12-03); ~~849~~ with three ignored, up 3 with [O174](optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything) (`server::shard::walk`: a capture taken ahead answers only the walk it was taken for; `server::tables::walk`: a warmed run of small captures allocates nothing; `server::tables::walk::reads`: a lowered page ends at its lower bound and is never raised), counted by its workspace run (2026-12-02); ~~846~~ with three ignored, up 2 with [O173](optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it) (`server::tables::partitions`: a record validated once read as its type with no validation, and a shared or kept record never validated again), counted by its workspace run (2026-12-02); 844 up 2 with [O186](optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions) (`server::tables::walk`: a capture taking no more resident keys than its most whatever its limit; `server::shard::walk`: only a scan page's walk asking past `WALK_MAX_LIMIT`), counted by its workspace run (2026-12-02); 842 up 2 with [O185](optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows) (`server::tables::walk::reads`: an archived partition counted from its entry never read, and one its entry does not count read), counted by its workspace run (2026-12-02); 840 up 3 with [O184](optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy) (`server::tables::walk::reads`: a counted partition handed out by its rows, one a page goes on inside planned again, and an overlay over an archived record planned again), counted by its workspace run (2026-12-02); 837 with three ignored, up 2 with [O183](optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs) (`server::tables::walk::rows`: a cut inside a chunk, and one its chunk's draws cannot hold), counted by its workspace run (2026-12-02); 835 with three ignored, up 1 with [Resolved #421](resolved/users-require-authentication.md) (`conf`, `users_without_required_are_refused`), counted by its workspace run (2026-12-02); 834 with three ignored, up 1 with [Resolved #457](resolved/test-disk-that-names-no-cache.md) (`devices::probe`, `an_override_can_say_the_kernel_names_no_cache`), counted by its workspace run (2026-12-01); 833 with three ignored, up 1 with [Resolved #456](resolved/apply-batch-held-to-its-bound.md) (`objects::store::applier`, `a_batch_is_what_its_bound_holds` replaced by `a_part_is_what_is_left_of_its_bound` and `a_batch_of_parts_holds_its_bound_at_any_cost`), counted by its workspace run (2026-12-01); 832 with three ignored, up 1 with [O181](optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss) (`storage::fs::index`, a walk's read ahead through its own page's tablets alone, never past the last), counted by its workspace run (2026-11-30); 831 with three ignored, up 3 with [O172](optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page) (`tables::walk::split_tests`, an overlay's parts clamped at a page's cut and a fragment's span meeting a window, and `storage::fs::map::fragment_span_tests`, a map's spans within their bounds), counted by its workspace run (2026-11-30); 828 with three ignored, up 1 with [O168](optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made) (`tables::walk::draws_tests::a_fold_room_gives_each_record_back_as_it_passes_it`: a fold's room drawing a piece only past the room drawn ahead, giving each record of the base back once passed and never more than its reads were counted, the rest at its end); before it, up 6 with [O167](optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole) (`storage::fs::pieces::tests`: every place landing in its piece within its reads, an append reading the logarithm of its pieces, a cut fragment's parts landing where their rows do, pieces no cut wrote refused; `partitions::tests`: a batch applied piece by piece leaving what it leaves whole, a record's first key and a cut at keys agreeing with its rows); 821, up 2 with [O166](optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record) (`replication::snapshot::tests`: a version 4 file read a partition at a time; `partitions::tests`: a sorted partition's pieces judged by their order, an unsorted one never more than one record); 819, up 1 with [O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call) in `partitions::tests` (a checked record made an archive of its own type alone, refused as another's or when it did not validate), and up 7 with [O164](optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones) in `index::page::tests` and `map::tests` and [Resolved #474](resolved/pieces-folded-in-one-pass.md) in `partitions::tests`, which neither counted, all counted by O165's workspace run of 2026-11-29; 811, up 1 with [O163](optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused) in `tables::walk::draws_tests` (a first piece projecting what its page will hold of its partition, and a page refusing a projection past its budget at once), counted by its workspace run of 2026-11-28; 810, up 2 with [Resolved #363](resolved/lost-archive-repaired.md) in `storage::fs::tests` (a cut of a lost archive counting its records as failures, a resident partition's too, and never taking an archive a pass removed for a loss), the first counted by its workspace run of 2026-11-28 (809 passing, three ignored) and the second run alone after; 808 with three ignored, up 1 with [Resolved #463](resolved/scan-turn-after-asking-again.md) in `server::scan_shares` (a scan shed once and gone holding no turn), counted by its workspace run of 2026-11-26; 807, up 4 with [Resolved #462](resolved/ordered-range-copy-held-to-its-answer.md) in `order_index` and `tables::walk::ordered` (a range's copy of each delta map held to what it can answer, a range over a newer map's removals answering the whole range, a warmed range read asking the allocator for nothing, and a shard's next ordered page taking its last page's buffers), counted by its workspace run of 2026-11-26; 803, up 2 with [Resolved #461](resolved/ordered-entries-handed-out-in-place.md) in `shard::scan` and `tables::walk::ordered` (a warmed step's hand-out of 256 entries, and a warmed chunk, asking the allocator for nothing but its root), counted by its workspace run of 2026-11-26; 801, up 1 with [Resolved #455](resolved/ordered-chunks-placed-apart.md) in `tables::walk::ordered` (a chunk's root serialized into the buffer reserved for it), counted by its workspace run of 2026-11-26; 800, up 3 with [Resolved #446](resolved/scans-served-in-turn.md) in `server::scan_shares` (one principal's scans taking turns), counted by the workspace run of 2026-11-26; 797, up 1 with [Resolved #450](resolved/ordered-index-steps-counted.md) in `step_clock` (each poll of a future a step), counted by ws32 (2026-11-23); 796, up 5 with [O197](optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone) in `tables::walk` (named keys kept once at their first place, and their capture asking the allocator for nothing), `tables::walk::reads` (a walk of named keys handed out in their order, its records in runs), `fs::index` (a scan of points reading only their pages) and `shard::walk` (a walk of named keys held to its range); 791 up 1 with [Resolved #441](resolved/key-named-beside-its-identity.md) in `tables::partitions` (an undeclared table's queries and intents archived to the bytes they had before it); 790 up 1 with [Resolved #449](resolved/scan-cost-taught-by-device-bytes.md) in `tables::walk` (a read charged and taught the whole pages its device read); 789 up 6 with [Resolved #448](resolved/order-index-merges-a-level-at-once.md) in `fs::order_index` (one merge a level held to a model of every merge speed, a commit beside a large merge merged with its level, a commit at a full manifest waiting for a merge, one with nothing to merge going on, a merge dropped or failed giving its stretch back, and two levels merging at once on tasks of their own); 783 up 2 with [Resolved #447](resolved/order-index-merges-strand-no-run.md) in `fs::order_index` (commits landing during a merge strand no run, in the rule's model and the index's own); 781 up 4 with M27's order index at apply, carried and checked (F164, F165), counted by its workspace run (2026-11-22, ws30); counted by the workspace run of 2026-11-21, O196 adding four in `fs::order_index` (a unit's learned cost rising at most a doubling and 256 ns a sample and falling an eighth of the gap, held to the step, and a unit fitting only what is left of its step; and in `tests.rs` a unit its step has no room for waiting for the next poll, and an index learning its units' costs within its step); 773 with three ignored, counted by the workspace run of 2026-11-21, F162 adding twenty-one and its ignored timing in `fs::order_index` (a key ordering as its bytes, inline or not, and an entry past its bounds refused by name; a page reading back every entry where it lies, every flipped byte of it refused, held to its bounds under a checksum that passes and holding an entry at them; a manifest read back and what no save wrote refused; a filter with no false negatives across its chunks; the delta agreeing with a `BTreeMap` by lookup and walk and allocating nothing from a full pool; many commits rewriting an entry once a level; and in `tests.rs` a range of the live entries in order wherever they lie, a commit taking only its generations in any order, a failed commit keeping its entries for its retry, a run no manifest names removed at open, a corrupt run refused where it is read, an inline entry allocating nothing beyond its tree's nodes, an entry at its bounds round-tripped, a range stopping at its share and resuming, a commit and a merge giving the shard up a page at a time, and a range answering as of its start under a commit and a merge; the ignored one times a merge of a million entries) and [Resolved #433](resolved/run-trailer-overflow.md) one, a trailer whose footer overflows refused (`a_trailer_whose_footer_overflows_is_refused`); 751 with two ignored, counted by the workspace run of 2026-11-18, F157 adding one, a future's own cpu read across its polls alone (`step_clock::tests::a_futures_own_cpu_leaves_out_its_waits_and_other_tasks`); 750 counted by the workspace run of 2026-11-17, F155 adding seven: a fields record round-tripped by an index page and an old page read as it was in `fs::index::page`, the `Fields` intent pinned, an older reader stopping at it and a fields record replayed, counted, gathered and saved in `fs::map`, and a fields page reading in runs and falling back to its base in `walk::reads`; 745 with two ignored: up 1 with [Resolved #423](resolved/own-host-scans-unpaced.md), a connection from its own host riding loopback, in `link_pace`; 744 up 1 with [Resolved #420](resolved/holders-swept-in-batches.md), holders that come and go swept as the map doubles, in `scan_shares`; 743 up 1 with [F152](../features/cluster-scan-pages.md), a copy a voter by its map and its applied membership, in `shard::walk`; 742 up 1 with [F151](../features/scan-wire-version.md), a grant of `scan` refused at apply below its wire version, in `control::types`; 741 up 1 with [Resolved #395](resolved/saved-position-bounded.md), a far start on a deep tablet found at once, in `server::tables::saved`; 740 up 4 with [F150](../features/saved-positions.md), a saved position's order, its later starts, what it serves and its bound, in `server::tables::saved`; 736 up 5 with [F148](../features/scan-shares.md), the fair share and the held count in `server::scan_shares`; 731 by the lib binary's own listing (2026-11-15): up 1 with [Resolved #387](resolved/reached-never-in-a-refused-tablet.md), a page's progress never landing in a tablet it refused, in `server::shard::scan`, and 18 this row had not followed since ws22; ~~462~~ ~~465~~ ~~470~~ ~~471~~ ~~473~~ ~~480~~ ~~486~~ ~~487~~ ~~488~~ ~~499~~ ~~506~~ ~~518~~ ~~519~~ ~~520~~ ~~522~~ ~~523~~ ~~524~~ ~~531~~ ~~532~~ ~~533~~ ~~535~~ ~~536~~ ~~542~~ ~~545~~ ~~554~~ ~~556~~ ~~557~~ ~~572~~ ~~573~~ ~~574~~ ~~575~~ ~~576~~ ~~577~~ ~~585~~ ~~586~~ ~~587~~ ~~588~~ ~~589~~ ~~590~~ ~~592~~ ~~606~~ ~~613~~ ~~627~~ ~~629~~ ~~630~~ ~~630, two ignored, counted by item 350's workspace run,~~ ~~640, two ignored, counted by item 357's workspace run,~~ ~~642, two ignored, counted by item 355's workspace run,~~ ~~670, two ignored, counted by ws13 (2026-11-07),~~ 712, two ignored, counted by ws22 (2026-11-12), which this row had not followed since ws13, 670 then, up 1 with [Resolved #372](resolved/encode-cost-relearned.md) in `server::shard::walk`, a table's steps taught again when their cost holds them few, and 26 this row had not followed since Resolved #241's run; ~~643, two ignored, counted by [Resolved #241](resolved/sorted-overlay-digested-whole.md)'s workspace run,~~ up 1 with it in `replication::digest`, an overlay whose archive held no record hashed alone; 642 counted by item 355's workspace run, up 2 with [Resolved #355](resolved/scan-pages-served-in-turn.md) in `scans`, a burst and a read each served in turn; up 3 with [Resolved #357](resolved/preload-sheds-waited-out.md) in `sheds` (2), a run of sheds warned of once a cause and a shard's count its own thread's, and in `control::stats` (1), a node's write sheds its shards', with 7 this row had not followed since item 350's run; up 2 with [Resolved #350](resolved/encode-copy-deadline.md) in `partitions`, a piece ending at its deadline and counted as its copies, where the row had counted 2 ahead at F130; up 1 with [F130](../features/loop-steps-by-kind.md), a thread's own cpu leaving out its sleep; up 2 with [Resolved #346](resolved/paced-reads-alone.md) in `tables::walk::reads` and [#347](resolved/encode-steps-by-rows.md) in `shard::walk`; 627 up 14 with M23's first seven steps: [F123](../features/walk-and-scan-counters.md)'s node walk figures in `control::stats`, [F125](../features/page-reads-in-runs.md)'s four in `tables::walk::reads`, [F128](../features/device-time-pace.md)'s five in `scans`, one in `conf`, the page's bound in `tables::walk::reads` and the waiter in `shard::walk`, and [Resolved #345](resolved/backfill-shed-page.md)'s shed retry in `shard::walk`; 613 up 7 with the scans plan's next steps: [Resolved #339](resolved/archives-known-after-restart.md) in `map` (1), [F120](../features/one-operation-a-record-read.md) with [Resolved #341](resolved/held-handle-reads-verified.md) and [#342](resolved/removed-archive-cached-again.md) in `fs::tests` (3), and [Resolved #343](resolved/moved-partition-read-again.md) in `fs::tests` (3); 606 up 14 with the scans plan's first box: [F116](../features/scan-admission.md)'s page bytes and a driver's class in `shard::walk` (2), [F117](../features/scan-class.md)'s steps and second inbox (3), [F118](../features/scan-budget.md)'s budget, its carve and a page's draws (4), and [F119](../features/scan-pacing.md)'s pace, its settings and the ceiling's burst (5); 592 up 2 with [Resolved #336](resolved/restore-drives-fenced.md) in `control::types` and `shard::restore`; 590 up 1 with [item 142's hold](resolved/an-election-arranged-not-timed.md) in `faults`; 589 up 1 with [Resolved #312](resolved/write-rounds-bounded-by-time.md) in `shard::objects::write`; 588 up 1 with [Resolved #291](resolved/write-apply-wait-judged.md) in `replication::report`; 587 up 1 with [Resolved #325](resolved/uncommitted-from-the-first-map.md) in `map`; 586 up 1 with [Resolved #327](resolved/restore-figures-kept.md) in `control::types`; 585 up 8 with the found items' window: two in `shard::outbox` ([F114](../features/early-cancel-cut.md)), one each in `control::types` ([Resolved #323](resolved/queued-backups-released.md), [Resolved #324](resolved/unfinished-records-kept.md)), three in `control::backup` ([Resolved #322](resolved/backup-outcome-record.md)) and one in `peer` (item 316's readable socket); up 1 with [Resolved #322](resolved/archive-refusals-retried.md) in `shard::objects::archive`; up 1 with [Resolved #314](resolved/local-reads-counted-at-choice.md) in `objects::lane`; up 1 with [Resolved #315](resolved/archive-coverage.md) in `control::backup`; up 1 with [Resolved #316](resolved/unanswered-read-bound.md)'s bound in `objects::lane`; up 1 with [Resolved #319](resolved/redial-warnings.md) in `server::peer`; up 15 with wave three's window: 2 with [F108](../features/object-work-in-flight.md) in `objects::inflight`; 1 with [Resolved #307](resolved/a-lane-whose-writer-stops-ends.md), 1 with [F110](../features/store-checks-in-place.md) and 2 with [F111](../features/lane-buffers.md) in `objects::lane`; 3 with [F109](../features/reads-from-stripe-buffers.md) in `objects::range`; 1 with [Resolved #313](resolved/record-chains-without-recursion.md) in `objects::store::slice`; 1 with F111 in `objects::store::cache` and 2 in `request_body`; and 2 with [F112](../features/object-congestion.md), the lane that takes it in `peer` and both keys in `conf`; up 3 with [Resolved #304](resolved/lone-frame-loss-probe.md): the minimum RTO set on a socket and read back, and the lanes that take it, in `peer`, and its setting's default and bounds in `conf`; up 9: 3 with [F105](../features/store-reads-in-place.md) in `objects::store::slice` (a span where the device put it, a run of pieces, a held span's draw), 3 with [F106](../features/lane-copies.md) (a body read unzeroed in `peer::codec`, a read kept in its frame and a peer that reads no answers in `objects::lane`), and 3 with [F107](../features/cache-default-share.md) (the default in `conf`, a lowered bound in `objects::store::cache`, the caches giving units back in `objects::lane`); up 1 with [F104](../features/memory-in-a-capture.md), a node's evictions summed over its shards and its cache's figures counted once in `control::stats`; up 2 with [Resolved #299](resolved/a-gate-keeps-a-requests-class.md), a rebuild's read and a scrub's listing kept in their class through both dispatches in `objects::lane`; up 6 with [F102](../features/read-unit-cache.md), the cache of read units' three in `cache`, two of the slice's and the setting's in `conf`; up 1 with [F98](../features/commit-delay-bounded-by-the-sync.md), a commit delay waiting no longer than its batch took in `wal`; up 2 with [F101](../features/disk-read-margin.md), the order a read margin gives and the margin ~~unset~~ four unless named; up 1 with [Resolved #283](resolved/chained-records-decided-together.md), a record a later one stands on never offered to its row alone in `objects::store::slice`; up 1 with [F99](../features/strong-read-rounds.md), a round's waits counted by bucket and folded in `replication::report`; up 7 with [F96](../features/chunk-file-classes.md): five in `objects::store::slice` (a short chunk's file of its class, a chunk never extended in place, a reclaimed class file counted out by its length, a fresh whole leaving no temporary and the pool keeping its target, a start after each step of a fresh whole), a write past a class rewriting an erasure coded stripe whole, and the lane's wire 16 gate; up 1 with [Resolved #270](resolved/no-committed-schema-refused.md), a start with no committed schema refused in `control::types`; up 1 with [Resolved #263](resolved/archives-dealt-again.md), an archive dealt again in `control::types`; up 2 with [Resolved #265](resolved/accept-counts-empty-chunks.md), an accept's count and a stripe's bound in `shard::objects::resolve`; up 1 with [Resolved #264, in part](resolved/archive-record-length-bound.md), a corrupt record length refused in `objects::archive`; up 1 with [Resolved #261](resolved/archive-driven-once.md), an archive driven once its map is behind in `shard::restore`; up 1 with [Resolved #260, 273](resolved/checkpoint-in-segment-order.md), a held merge's order in `compactor`; re-measured at 517 before it by `--list`, F93's seven and four others having been added without this row being moved; up 7 with [F91](../features/rotational-devices.md), `claim`'s three (a moved journal, a lost one, a replaced device's), `slice`'s three (a whole stage's flush beside its journal, a disk's read one span, a journal resized only once empty) and `applier`'s batch; up 11 with [F90](../features/erasure-coded-pools.md), `codec`'s six, `erasure`'s four and a header's stripe length in `chunk`; up 1 with [Resolved #245](resolved/control-log-rewrite-borrow.md), a purge beside a replication stream's reads; up 1 with [Resolved #242](resolved/stream-spawned-under-borrow.md), a first piece to a failed slice; up 6 with [F88](../features/recovery-and-moves.md), a device's ceiling, an older whole chunk refused and a placement group listed in pages, the snapshot trailer's format 3, and an excluded frame and the sidecar's placement state in `wal/tests.rs`; up 7 with [F87](../features/tablet-walk.md), `resident.rs`'s five in place of the whole map's shrink test and three range scans of the archive map; up 2 with [Resolved #239](resolved/record-bases.md), a record over a further label and its block; up 1 with [Resolved #238](resolved/object-lane-backpressure.md), a full lane holding its sender; 470 counted by [F86](../features/replicated-pools.md)'s run, whose eight are the object lane, the crash points, the slice's five and the metadata client's id; before it 465, two ignored: up 3 with F85's unit tests written after its run, and 15 with [F85](../features/devices-and-pools.md), the claim, the probe, the budget, the chunk, the record and the slice, counted by its run at 462 where the row had fallen 5 behind; before it ~~284~~ ~~288~~ ~~291~~ ~~294~~ ~~315~~ ~~315~~ ~~317~~ ~~324~~ ~~349~~ ~~350~~ ~~352~~ ~~367~~ ~~368~~ ~~372~~ ~~376~~ ~~381~~ ~~384~~ ~~388~~ ~~400~~ ~~402~~ ~~414~~ ~~425~~ ~~428~~ ~~431~~ ~~435~~ ~~440~~ ~~442~~ ~~663~~ ~~669, two ignored~~ ~~677, two ignored~~ ~~680, two ignored~~ ~~685, two ignored~~ ~~695, two ignored~~ ~~703, two ignored~~ ~~703, two ignored~~ ~~710, two ignored~~ ~~720, two ignored~~ 728, two ignored, up 8 with [Resolved #392](resolved/scan-map-reads-paced-and-read-ahead.md) in `index` (a walk reading each index page once, its read ahead bounded, the lookups' cache left as it was, a retired run forgotten, every read admitted by its reader, no read ahead without room) and `tables::walk::reads` (a scan page's map reads drawn, paced and counted, and none read with no room), counted from its diff; 720 counted by ws23 (2026-11-13), up 8 with [F147](../features/scan-link-pace.md) in `server::link_pace` (a link's speed, loopback, an unknown speed, a link's share divided, a connection's pace by its rules, an interface's name, the host's interfaces) and `server::conf` (the share and the speed), and 2 this row had not followed since ws21; 710 counted by ws21 (2026-11-10), up 7 with [F139](../features/io-workers-off-the-shards.md) in `server::io_workers`, the setting's forms, each policy on the lab's layouts, every refusal and the probe; 703 counted by ws20 (2026-11-09), up 1 with [O149](optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer) in `server::conf::cluster`, an unnamed WAL segment fitted to its retention budget; 702 counted by ws19 (2026-11-09), down 1 with O152's revert in `server::step_clock`; 703 counted by ws18 (2026-11-08), up 1 with O155's floor in `server::conf` and 7 with [F138](../features/wal-segments-written-ahead.md): openraft's suite in both direct modes, F60's recovery row, a WAL left unclosed and the refusal off XFS and ext4 in `server::wal`, and the flush group's three in `server::wal::flush`; 695, two ignored | M24's own are [F141](../features/scan-pages-over-tablets.md)'s and [F142](../features/split-partitions.md)'s in `shard::scan`, `shard::walk` and `tables::walk`; up 10 with the scans plan's *After M23, optional* box, counted by ws17 (2026-11-08): an unsorted fold from an insert or a delete needing no archived copy (O150), in `partitions`; a warmed capture and a scan's start allocating nothing, an ended page's deque and an ended scan's delta copy kept within their bounds ([F136](../features/capture-allocates-nothing.md)), in `walk` and `index`; a batch's four rules and a batch its rows ended teaching ([F137](../features/encode-steps-together.md)), in `walk` and `shard::walk`; a step's own cpu read only where judged, sampled or taught (O152), in `step_clock`; and a device counting the reads and takes that waited for it (O155), in `scans`; up 5 with [F135](../features/scan-budget-floor.md), counted by ws16 (2026-11-08): a budget's waiters served in turn and a budget without turns unchanged, in `budget`, the scan budget's floor and its refusal by name, in `conf`, and the shared queue, in `turns`; up 3 with [F134](../features/walked-records-uncopied.md), counted by ws15 (2026-11-08): a run's records handed out from its one buffer and a run its records fill little of copied out, in `walk::reads`, and a record off a boundary copied, in `partitions`; up 7 with [F133](../features/bounded-records.md), 6 of them counted by ws14 (2026-11-07) beside the one of Resolved #372 the row had not followed: a page's chains in pieces and a base's most pieces in `index::page`, a `Chain` intent's pinned bytes and a partition in pieces replayed, counted, gathered and saved in `map`, and cutting, archiving in bounded records, reading in place and the resident form's size in `tables::partitions`; up 6 with [F132](../features/whole-partitions-in-answers.md), as ws11 counted it (2026-11-06): the engine's partitions archiving to their frozen bytes and as the client reads them, in `tables::partitions`, and four of the writer's in `tables::walk::body`; 663 as ws10 counted it (2026-11-06), the items since F83 each adding theirs, the last two [O159](optimizations.md#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds)'s, a sidecar encoded a group at a time and one walk of a retry table; up 2 with [F83](../features/rack-and-zone-domains.md), the planner and promotion over racks and zones; up 2 with [F82](../features/root-capacity.md), every root listed with its uses and every root measured on its own, and up 3 with [F81](../features/failure-domains.md), which this row did not count; up 4 with [F80](../features/object-wire.md): item 228\'s record alignment (3) and a lane\'s id; up 3 with [F79](../features/bucket-schema.md), bucket privileges and the generated tables' mask, committed bucket grants, and a bucket's groups; up 3 with [F77](../features/authorization.md), the authorizer's compilation, the committed grants and grants in the config; up 11 with [F76](../features/paged-archive-map.md), the paged index (10) and a map from before it refused by name, `map.rs`'s tests rewritten in place; up 12 with [F75](../features/client-cancel.md), the cancel board (7), `Outbox::cancel` (3), an abandoned answer's clock and the cancel rates; up 2 with [F74](../features/client-routing.md), the routes held to the map and the hop rates; **406 with `--features x9`**, which adds [X9](../object-storage/table-latency.md)'s six over its object work; up 12 with [F73](../features/bodies-across-frames.md), `BodyAssembly`, the reply `Outbox` and the stream settings; up 4 with [F70](../features/storage-faults.md), the faults held to their directory, growth, every operation and one tear; up 3 with [Resolved #202](resolved/append-batch-bytes.md), the batch bound on both backends in `wal/tests.rs`; up 5 with [Resolved #46](resolved/unmarked-directory-refused.md), four claim tests in `meta.rs` and nested roots in `conf.rs`; up 4 with [F68](../features/conditional-writes.md), the compaction folds and the partition judge of conditional writes; up 3 and 1 ignored with [F65](../features/query-figures-home-tab.md): the meter's buckets and its answers by frame, the tracker's query rates and percentiles, and the ignored `meter_cost` timing; up 1 with [F64](../features/stats-tui.md), the hostname a node reports; 367 counted by the binary's own listing in round 16, which added 1 (the round's paragraph above) to round 15's 13 and #196's WAL index test, none of which had moved this row; 352 measured by round 14's final run, which added 2 (the round's paragraph above); 350 measured by round 13's final run, which added 8 (the round's paragraph above); the 18 between 324 and 342 were added by rounds 11 and 12 without this row being moved; 324 measured by the run for items 169 to 178, which added 7 and the ignored `experiment_uncached_log_read_rate`; 317 measured by the run for items 160 to 168 and [F56](../features/cluster-rebuild.md), which added 2: `a_late_cut_does_not_answer_for_a_newer_scrub` ([#162](resolved/stale-scrub-digest.md)) and `a_restore_retry_drives_only_its_failed_groups` ([#155](resolved/restore-retry.md)); 315 measured by the run for [Resolved #159](resolved/map-ahead-of-archive.md), which added 1; the 315 first written here for [Resolved #158](resolved/runtime-waker-lists.md), which added 5, counted a test from an experiment reverted before it was committed, and was 314; 294 measured by the workspace run for [Resolved #128](resolved/hop-deadline-margin.md), which added 1, `a_hop_leaves_the_leader_less_than_it_waits`; the other two since 291 are [Resolved #126](resolved/storage-directory-unusable.md)'s two `meta` tests, which this row had not counted; up 3 with [Resolved #122, #123](resolved/intent-log-failure.md): the parked key, `fail_all` and the sticky writer failure; up 4 with [Resolved #16](resolved/hot-path-panics.md): a colliding get refused with the parked one kept, a failed partition filling its slot, `restore` undoing `remove`, and the split update matching the whole one; up 1 with [Resolved #115](resolved/retry-sidecar-crash-window.md), a checkpoint write stopped at each of its points; up 3 with [F52](../features/cluster-stats.md): the debiased EWMA, the node tracker's rates and a plan's progress; up 1 with [Resolved #15](resolved/shard-mesh-admission.md), the admission bound's default; up 1 with [Resolved #109](resolved/volatile-majority-loss.md), the empty copy's grant rule; up 2 with [Resolved #43](resolved/marker-every-root.md): a second root mirrored and one refused; up 1 with [Resolved #98](resolved/admin-refusal-kinds.md): every refusal kind read by kind; up 4 with [F49](../features/backup-and-recovery.md): the recovery, the coverage rules, the file's identity and the backup block; up 3 with [F48](../features/rolling-compatibility.md): the manifest codecs, the activation and the pin; up 14 with [F47](../features/local-rehome.md): the pending rehome, the slots, the hosting, the manifest, the three step redos, the two rings over a hosting, the listener's dispatch and item 111's reproduction; up 8 with [F46](../features/capacity-rebalancing.md): the phase machine, the grace's count, the planner, the plan record, the free bytes override, the rate limiter, the tablet bytes and the `rebalance:` block; up 7 with [F45](../features/replica-migration.md): the map's configuration overlay and learner spec, the move record's apply and queueing, the two-way serialization with a repair, the phases' order, the `migration:` block with the retry window, the identity window and eviction watermark, and the forgotten log; up 7 with [F44](../features/repair.md): the archive record, the format 1 archive, the torn record, the checkpoint and sidecar checksums, the canonical fold, the judge and the `repair:` block; up 4 with [F43](../features/node-recovery.md): the snapshot file, the assembler, the checkpoint filter and the marker carry; up 3 with [F42](../features/primary-failover.md): the retry sidecar, the health routing and the detector's fix; the engine: partitions, storage, the shard. Was 323 before the split. Up 5 with [F41](../features/read-consistency.md) — the gather map's expiry, identity and completion rules, the table read policy, and the query deadline; 7 with [F40](../features/replication.md) — the shared WAL under openraft's storage suite, its rotation and its independent streams, the checkpoint file, the frame codec, the placement rule and the `replication:` block; 15 with [F39](../features/membership.md) — the phi-accrual detector, every rule of `ControlState::apply`, the tablet map and the shard's map cell, the format 3 marker, and the topology fold; 4 with [F38](../features/inter-node-transport.md) — the malformed-peer acceptance test, the placement map, the trace context's inverse; 17 with [F37](../features/node-identity-control-plane.md) — the format 2 marker, the `cluster:` block, the control core, the control state, and the three functions that run openraft's runtime suite, its storage suite and a torn append; 5 with [F23](../features/self-sizing-staging-buffer.md), all of them over the staging buffer's sizing rule, and 3 with [F25](../features/read-buffers-are-filled-not-zeroed.md) over `RequestBody` — a body delivered in pieces, a stream that ends early, and an empty one; and 2 with [F28](../features/rearchived-rows.md), which are copy counts over an archived scan and its projected control — one of them replacing the F27 test that asserted the opposite; and 8 with the tracing configuration rework — 5 over `RemoteTracing`, including the one that pins the deprecated `Grpc:` spelling still parsing, and 3 over `TraceGuard`'s flush-on-drop; and 7 with [F34](../features/benchmark-tracing.md) — 5 more over the configuration (`sample_ratio`, the metrics sink and its derivation from the trace endpoint, and both `deny_unknown_fields` refusals) and 2 over `trace.rs`, one asserting that resource attributes reach the exporter and one that an **absent** `sample_ratio` still means every trace; and 2 with [Resolved #89](resolved/fragmented-query-traces.md) and [Resolved #90](resolved/divergent-layer-filters.md) — that one decision names what every layer of the subscriber filters on, and that a partition read links every query it released except the one that asked for it; and 2 with [F35](../features/wire-trace-context.md) over `adopt_remote_parent` — that a span handed a peer's context resolves into the peer's trace, and that an unsampled peer does not have its trace sampled for it on this side |
| `shoal-top` unit | 49 | the explorer's portable index and its drawing decisions ([F29](../features/benchmark-explorer.md)) — **missing from this table until now**, which is most of why it did not sum to the figure above it |
| `shoal-workload` bin | 3 | **new** with [F34](../features/benchmark-tracing.md), and the first tests here over a **binary target**: that the workload's console layer writes to stderr rather than into the hotpath artifact, that every span it emits names the workload, the capture and the scale, and that a run given no `--label` — which is every run of the hotpath phase — still reports itself |
| `shoal-client` unit | ~~21~~ ~~22~~ ~~28~~ ~~37~~ ~~38~~ ~~44~~ ~~45~~ ~~46~~ ~~48~~ ~~50~~ ~~51~~ ~~63~~ ~~71~~ ~~75~~ ~~76~~ ~~79~~ ~~83~~ ~~84~~ ~~86~~ ~~91~~ 92, up 1 with [a login and a connection that comes back](../operations/shoalctl.md#what-the-session-is-connected-to) (2026-12-24) in `client::link`, a connection counted while it is read; 91 up 4 with [a query's cost and route](../operations/shoalctl.md#what-a-query-cost-and-where-it-went) (2026-12-24) in `client::routing`, and one more since 86 was counted; 86 up 2 with [O209](optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets) in `scans::cluster` (`a_streams_page_takes_its_lanes_tablets_nearest_in_key`, `a_stream_left_with_nothing_of_its_own_takes_from_the_back_of_another_lane`), counted by its workspace run (2026-12-15); 84 up 1 with [Resolved #453](resolved/key-named-for-every-table.md) in `client::steps` (`a_colliding_key_starts_a_step_of_its_own`); 83 up 4 with [Resolved #416](resolved/member-lookups-retried.md) in `routing`: a failed build tried again after its backoff, a lookup that never answers given up, a home whose name failed resolved again, and the backoff's doubling to its cap, counted by its workspace run (2026-12-05); 79 counted by [O187](optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages)'s workspace run (2026-12-03), up 3 with it in `scans::cluster`: a page's ask counting the tablets it took from another lane, a faster member reading the tail, a stream asking twice what its last page read into; 76 up 1 with [Resolved #442](resolved/ordered-spread-shares-its-pages.md), a spread's pages sharing one scan's bytes (2026-11-22, ws30) | up 4 with M25's security review, [Resolved #414](resolved/cluster-scan-held-to-its-cluster.md) and [#415](resolved/cluster-scan-answers-judged-whole.md): another cluster's map ending a scan, a copy named twice counted once, an answer leaving out a group it read dropped, and a member on an older wire routed around (`scans::cluster`); up 8 with [Resolved #408](resolved/cluster-scan-spin.md) to [#411](resolved/cluster-scan-facts-and-streams.md), F153's review; up 12 with [F153](../features/cluster-scan-driver.md), the cluster driver's state machine over synthetic routes and answers (`scans::cluster`); up 1 with [Resolved #403](resolved/torn-client-write.md), a write dropped part way tearing its connection, in `client::cancel`; 50 up 2 with the After M24 exit's review, a body grown no further than its length (Resolved #399) and a reused pair drained (#400); 48 up 2 with [F149](../features/key-steps.md), a get's answer divided by its index and refused when it does not describe its rows, in `client::steps`; up 1 with [Resolved #388](resolved/scan-body-held-to-its-page.md)'s rest, a page's body reserved no further than it is answered with in `client::page_reader_tests`; up 1 with [F109](../features/reads-from-stripe-buffers.md), a read whose bytes do not hold its checksum refused in `client::objects`; up 6 with [F75](../features/client-cancel.md), a dropped stream's cancels, the capability, the order ahead of a retry, the acknowledgement never delivered, a query stream's bundles and the recent set; up 1 with [Resolved #223](resolved/leader-hints-lapse.md), a hint's lapse; up 9 with [F74](../features/client-routing.md), the router's eight and item 220's retry; up 2 with [F73](../features/bodies-across-frames.md), `StreamConfig`'s refusals and a streamed answer assembled; re-measured at 26 before it, four having been added without this row being moved; up 1 with [Resolved #125](resolved/retry-unknown-outcome.md), which failures are remembered as unknown and how a refusal after one is reported; up 1 with [F42](../features/primary-failover.md), the retry loop; the client read loop and its error routing, and — new with [F16](../features/client-builder.md) — the builder, the pool defaults and the endpoint order; and — new with [F25](../features/read-buffers-are-filled-not-zeroed.md) — a response payload arriving in pieces and a connection that closes halfway through one |
| `shoal-bench` unit | ~~447~~ ~~459~~ ~~461~~ ~~467~~ 470, counted by M27's workspace run (2026-11-22, ws30) | up 6 with [O156](optimizations.md#o156-an-integer-sort-key-priced-beside-a-padded-string), the twelve sort key arms (5) and the driver counting every table the schema declares; up 2 with the store comparison's second run, in `render/stores.rs`: Shoal's first run kept as the record and never judged, and a run left out saying so; up 12 with [F94](../features/bench-object-endpoints.md): the store comparison's ratio chart (`render/chart/ratio.rs`, 4), its renderer (`render/stores.rs`, 5: every fragment with no captures, deterministic and themed drawing, a store run as context never judged, differing specs refused, the page's includes read), a capture's ids (`stores/capture.rs`, 1) and its verdicts by the interval rule (`stores/verdict.rs`, 2); up 2 with [F50](../features/cluster-operations.md): the node environment record and the remote spec; up 2 with [F49](../features/backup-and-recovery.md): the backup arm on the kill arm's placement and its record cut at its marks; up 2 with [F47](../features/local-rehome.md): the rehome arm restarting at fewer shards and the record's round trip; up 2 with [F46](../features/capacity-rebalancing.md): the four rebalance arms on the kill arm's placement and the plan's record cut at its marks; up 2 with [F45](../features/replica-migration.md): the migration arm on its placement with a spare, and the move's record cut at its marks; up 2 with [F44](../features/repair.md), the background arm and the background record's cut; up 2 with [F43](../features/node-recovery.md), the catch-up arms and the catch-up record's cut; up 4 with [F42](../features/primary-failover.md), the fault record's cut and the failover arm; the harness, the workloads, the charts — **442 with `--features stage-profile`** — up 3 with [F41](../features/read-consistency.md): the read arms on their placements, the fan-out keys, and the read record; 3 with [F40](../features/replication.md): the replication arms on one placement, the infeasible factor refused, and the capacity record; 6 with [F38](../features/inter-node-transport.md) over the hop arms and the cluster staging, 1 with [F37](../features/node-identity-control-plane.md) over the cluster overhead arm, and — new with [F17](../features/workload-grid.md) and [F18](../features/results-pages.md) — the grid, the row-width and key generators, the family and page registries, and the two new chart kinds; and — new with [F19](../features/chart-legends.md) — the shared legend, the data-derived axis ticks, and the encryption charts in nanoseconds; and — new with [F20](../features/configuration-sweeps.md) and [F21](../features/benchmark-groups.md) — the configuration sweep, the group table, and `--group` in the registry; and — new with [F22](../features/row-size-benchmarks.md) — the three width passes, the configuration sweep's width repeats, both runner-side lists of profiled workloads, and the per-workload stage artifact; and — new with [Resolved #76](resolved/stage-join.md) — that the stage layer's collector judges each report rather than their sum; and — new with [Resolved #79](resolved/micro-only-capture-current.md) — that each page resolves the current capture of the layer it draws. and — new with [F34](../features/benchmark-tracing.md) — that the harness no longer forces `tracing.level`, that the level and the sink both reach the artifact, the pair in `compare` that a capture traced differently is named while one traced the same is not, and three over `Meters::install` asserting what it declines to install; and — new with [F36](../features/cluster-harness.md) — that a cluster arm's ports never meet the single-node range or wrap, and that `compare` names a capture with a cluster record against one without rather than comparing them. ~~**428 with `--features stage-profile`**~~ (436 now, see the start of the row), which adds the 9 over the report builder — one of them new with [F26](../features/archive-routed-requests.md), over a parked get's stages — and 3 over the `StageLog` |
| `shoal` integration | ~~**1,044 in 86 binaries, thirty-six ignored**~~ ~~**1,051 in 87 binaries, thirty-seven ignored**~~ ~~**1,051 in 88 binaries, thirty-eight ignored**~~ ~~**1,054 in 88 binaries, thirty-nine ignored**~~ ~~**1,056 in 88 binaries, thirty-nine ignored**~~ ~~**1,060 in 88 binaries, thirty-nine ignored**~~ ~~**1,062 in 89 binaries, thirty-nine ignored**~~ ~~**1,064 in 90 binaries, thirty-nine ignored**~~ ~~**1,065 in 90 binaries, thirty-nine ignored**~~ ~~**1,066 in 90 binaries, thirty-nine ignored**~~ ~~**1,072 in 90 binaries, thirty-nine ignored**~~ ~~**1,073 in 90 binaries, thirty-nine ignored**~~ ~~**1,075 in 90 binaries, thirty-nine ignored**~~ ~~**1,079 in 91 binaries, thirty-nine ignored**~~ ~~**1,082 in 91 binaries, thirty-nine ignored**~~ ~~**1,085 in 91 binaries, thirty-nine ignored**~~ ~~**1,086 in 91 binaries, thirty-nine ignored**~~ ~~**1,087 in 91 binaries, thirty-nine ignored**~~ ~~**1,092 in 91 binaries, thirty-nine ignored**~~ ~~**1,093 in 91 binaries, thirty-nine ignored**~~ ~~**1,101 in 92 binaries, thirty-nine ignored**~~ **1,103 in 92 binaries, thirty-nine ignored**, up 2 with [a login and a connection that comes back](../operations/shoalctl.md#what-the-session-is-connected-to) (2026-12-24), counted from the diff: who the server asked for in `auth.rs`, and a lost link told and dialled again in `pool.rs`; up 8 with [F175](../features/grouped-aggregates.md): the new `scan_groups.rs` (7) and one in the fixture; up 1 with [Resolved #507](resolved/cluster-tab-leader-signed-in.md) (2026-12-23), in the fixture, counted from its own `--list`; 1,092 up 1 with [Resolved #41](resolved/shql-composite-partition-key.md) in `composite_partition_keys.rs`, counted from its own run (2026-12-23); 1,091 up 4 with [F174](../features/conditions-on-any-field.md), three in `conditional_writes.rs` and one in the fixture; up 1 with [O212](optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice): `a_pages_polls_are_counted_by_their_wall_unless_asked` in `scan_encodes.rs`; up 1 with [Resolved #482](resolved/updates-judged-in-turn.md): `updates_of_one_row_in_flight_together_are_judged_in_turn` in `row_bound.rs`; up 3 with [Resolved #481](resolved/fragment-row-held-once.md): `a_lone_row_in_a_fragment_past_half_the_budget_is_served` and `a_fragment_of_many_rows_past_the_budget_is_refused_by_name` in `scan_edges.rs` and `a_lone_row_in_a_fragment_is_served_on_split_pages` in `scan_pages.rs`; up 3 with [O210](optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive), `tablet_walk.rs` (2) and `disk_lookups.rs` (1), counted by its workspace run (2026-12-15); 1,079 up 4 with [O207](optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row), `filter_lookups.rs` (3, new) and `conditional_writes.rs` (1); 1,075 up 2 with [O205](optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions) in `scan_pages.rs`; 1,073 up 1 with [O204](optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) in `scan_aggregates.rs`; 1,072 up 3 with [Resolved #479, #493](resolved/aggregate-pages-read-on-to-their-work.md), two in `scan_aggregates.rs` and one in `scan_rows.rs`, counted from each binary's result line in I479's workspace run (2026-12-14 before its commit, every one passing); 1,069 up 3 with [O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot), one each in `scan_aggregates.rs`, `bounded_records.rs` and `piece_merges.rs`, which its change did not count in this row and I479's run did; 1,066 up 1 with [Resolved #478](resolved/cluster-requires-authentication.md) in `cluster_fixture.rs`, counted from each binary's result line in I478's workspace run (2026-12-13 before its commit, every one passing); 1,065 up 1 with [Resolved #475](resolved/restarted-member-judged-by-its-last-run.md) in `cluster_fixture.rs`, counted from each binary's result line in I475's workspace run (2026-12-13 before its commit, every one passing); 1,064 up 2 with [O201](optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call) in the new `piece_merges.rs`, counted from each binary's result line in O201's workspace run (2026-12-13 at `58e0d2a6`, every one passing); 1,062 up 2 with [Resolved #472](resolved/timings-placed-off-pinned-cores.md) in the new `timing_placement.rs`, counted from each binary's result line in I472's workspace run (2026-12-12 at `a99a4338`, 1,061 passing and one failing, item 473's row); 1,060 up 1 with [item 471](known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)'s attribution in `scan_encodes.rs` (`a_long_polls_parts_are_recorded`), and 3 with the fixture rows of [Resolved #469](resolved/stalled-copies-asked-in-turn.md), [O199](optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop) and [O200](optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step), which their changes did not count in this row, counted from each binary's result line in I471's workspace run (2026-12-12 at `9c73943a`, 1,058 passing and two failing, item 473's row and item 490's); 1,056 up 1 with [Resolved #468](resolved/ordered-index-steps-by-their-cost.md) in `ordered_steps.rs` (`an_index_steps_entries_follow_what_a_key_has_cost`) and 1 with [Resolved #459](resolved/unreported-member-never-judged.md)'s fixture row (`a_member_that_never_reported_is_called_down`), which its change counted in `cluster_fixture.rs`'s row alone, counted from each binary's result line in I468's workspace run (2026-12-11, 1,055 passing and item 473's row failing); 1,054 up 3 with [O198](optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) in `scans.rs` (`a_page_past_its_shards_places_waits_and_starts_as_one_frees`, `a_queued_page_cancelled_holds_no_slot`, `a_page_past_the_queue_is_shed_by_name`) and one ignored in `ordered_pages.rs` (`what_scans_past_a_shards_places_read`); 1,051 in 88, up one ignored with [O193](optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)'s new binary `order_runs.rs`; 1,051 up 7 and one ignored with [Resolved #453](resolved/key-named-for-every-table.md): the new binary `key_collisions.rs` (4, one ignored) and three fixture rows; 1,044 up 1 and one ignored with [O192](optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)'s new binary `merge_holds.rs`, counted from the workspace run of 2026-12-07 in `/optane/shoal-target` and the reruns of the three binaries that aborted in it; before it ~~**1,043 in 85 binaries, thirty-five ignored**~~, counted from each binary's result line in the workspace run of [O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job) (2026-12-06) in `/optane/shoal-target`: `listings.rs` up 3 with it and its ignored measurement, `scan_aggregates.rs` up 1, and `cluster_fixture.rs` up 1 with [item 432](known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable)'s instruments; before it ~~**1,038 in 85 binaries, thirty-four ignored**~~, counted from each binary's result line in the workspace run of [O190](optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page) (2026-12-06) in `/optane/shoal-target`: `buckets.rs` and `listings.rs` up 1 each with O190; before it ~~1,036~~ in the run of [Resolved #431](resolved/scanned-keys-held-to-their-page.md) (2026-12-05): `row_bound.rs` new with Resolved #378 (3, one ignored), two `cluster_fixture.rs` rows of it, the measurement `what_a_merge_costs` in `scan_cpu.rs` with O189 ignored, and a row of `listings.rs` with Resolved #431; ~~**1,030 in 84 binaries, thirty-two ignored**~~, counted from each binary's result line in the workspace run of [Resolved #377](resolved/resident-row-held-once.md) (2026-12-04) in `/optane/shoal-target`: four rows of `scan_edges.rs` and its measurement `what_a_lone_row_draws` ignored, and a row each of `scan_pages.rs` and `bounded_records.rs`, six more; and `archive_routing.rs` (5) and `archived_maps.rs` (2) printing their result lines again, which O188's run did not, so the seven are counted again; ~~**1,017 in 84 binaries, thirty-one ignored**~~, counted from each binary's result line in the workspace run of [O188](optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond) (2026-12-04) in `/optane/shoal-target`, `archive_routing.rs` and `archived_maps.rs` printing none: `scan_loop_spec.rs` new (3), a page's loaded rows held to its spec on the loop, and its measurement `what_an_encode_step_costs` ignored in `scan_cpu.rs`; ~~**1,021 in 83 binaries, thirty ignored**~~, counted by the workspace run of [O177](optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page) (2026-12-03) in `/optane/shoal-target`: `scan_copies.rs` new, a client's allocations a row read in partitions against rows, and its measurement `what_small_copies_cost` ignored in `scan_cpu.rs`; ~~**1,020 in 82 binaries, twenty-nine ignored**~~, counted by the workspace run of [O176](optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet) (2026-12-03) in `/optane/shoal-target`: up 1 each in `scan_rows.rs`, `scan_aggregates.rs` and `ordered_pages.rs`, each page's specs read counted, and its measurement `what_a_spec_costs` ignored in `scan_cpu.rs`; ~~**787 in 59 binaries, eight ignored (2026-11-08)**~~ ~~**790 in 59 binaries, eight ignored (2026-11-08, ws17)**~~ ~~**791 in 59 binaries, eight ignored (2026-11-08, ws18)**~~ ~~**795 in 60 binaries, eight ignored (2026-11-10, ws21)**~~ ~~**826 in 64 binaries, eight ignored**~~ ~~**830 in 65 binaries, eight ignored**~~ ~~**831 in 65 binaries, eight ignored**~~ ~~**832 in 65 binaries, eight ignored**~~ ~~**833 in 65 binaries, eight ignored**~~ ~~**835 in 65 binaries, eight ignored**~~ ~~**836 in 65 binaries, eight ignored**~~ ~~**837 in 65 binaries, eight ignored**~~ ~~**838 in 65 binaries, eight ignored**~~ ~~**840 in 65 binaries, eight ignored**~~ ~~**843 in 65 binaries, eight ignored**~~ ~~**845 in 65 binaries, eight ignored**~~ ~~**850 in 66 binaries, nine ignored**~~ ~~**852 in 67 binaries, ten ignored**~~ ~~**856 in 67 binaries, ten ignored**~~ ~~**890 in 67 binaries, ten ignored**~~ ~~**907 in 69 binaries, twelve ignored**~~ ~~**908 in 70 binaries, thirteen ignored**~~ ~~**952 in 75 binaries, eighteen ignored**~~ ~~**954 in 75 binaries, eighteen ignored**~~ ~~**954 in 75 binaries, twenty ignored**~~ ~~**957 in 75 binaries, twenty ignored**~~ ~~**960 in 75 binaries, twenty ignored**~~ ~~**963 in 76 binaries, twenty-one ignored**~~ ~~**964 in 76 binaries, twenty-one ignored**~~ ~~**966 in 77 binaries, twenty-two ignored**~~ ~~**967 in 77 binaries, twenty-one ignored**~~ ~~**968 in 77 binaries, twenty-one ignored**~~ ~~**969 in 77 binaries, twenty-one ignored**~~ ~~**974 in 77 binaries, twenty-one ignored**~~ ~~**978 in 78 binaries, twenty-one ignored**~~ ~~**981 in 78 binaries, twenty-two ignored**~~ ~~**982 in 79 binaries, twenty-two ignored**~~ ~~**986 in 80 binaries, twenty-two ignored**~~ ~~**992 in 80 binaries, twenty-two ignored**~~ ~~**1,003 in 81 binaries, twenty-four ignored**~~ ~~**1,004 in 81 binaries, twenty-four ignored**~~ ~~**1,007 in 82 binaries, twenty-four ignored**~~ ~~**1,009 in 82 binaries, twenty-four ignored**~~ ~~**1,010 in 82 binaries, twenty-four ignored**~~ ~~**1,011 in 82 binaries, twenty-five ignored**~~ ~~**1,017 in 82 binaries, twenty-eight ignored**~~, counted by the workspace run of [O175](optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part) (2026-12-03) in `/optane/shoal-target`: its measurement `what_a_body_in_partitions_costs` ignored in `scan_cpu.rs`; ~~**1,017 in 82 binaries, twenty-seven ignored**~~, counted by the workspace run of [O174](optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything) (2026-12-02) in `/optane/shoal-target`: up 3 in `scan_pages.rs`, with its measurement `what_a_sparse_scan_costs` ignored there, and up 1 in `scan_frames.rs`; ~~**1,013 in 82 binaries, twenty-six ignored**~~, counted by the workspace run of [O173](optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it) (2026-12-02) in `/optane/shoal-target`: up 2 in `scan_pages.rs`, and its measurement `what_a_cut_partition_costs` ignored there; 1,011 counted by the workspace run of [O186](optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions) (2026-12-02) in `/optane/shoal-target`: up 1 in `scan_aggregates.rs`, and one ignored there more; 1,010 counted by the workspace run of [O185](optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows) (2026-12-02) in `/optane/shoal-target`: up 1 in `scan_aggregates.rs`; 1,009 counted by the workspace run of [O184](optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy) (2026-12-02) in `/optane/shoal-target`: up 2 in `scan_aggregates.rs`; 1,007 counted by the workspace run of [O183](optimizations.md#o183-a-page-in-rows-shed-at-a-chunk-cuts-back-further-than-it-needs) (2026-12-02) in `/optane/shoal-target`: up 2 in `rows_page_sheds.rs`, new with O183, and up 1 in `authorization.rs` with [Resolved #421](resolved/users-require-authentication.md), which its run counted and this row did not; 1,004 counted by the workspace run of [Resolved #456](resolved/apply-batch-held-to-its-bound.md) (2026-12-01) in `/optane/shoal-target`: up 1 in `device_store.rs` (eighteen there); 1,003 counted by the workspace run of [O182](optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard) (2026-12-01) in `/optane/shoal-target`: up 1 in `scans.rs`; ~~1,002 in 81 binaries, twenty-four ignored~~, counted by the workspace run of [O181](optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss) (2026-11-30) in `/optane/shoal-target`: up 2 in `tablet_walk.rs` (twenty-five there); ~~1,000 in 81 binaries, twenty-four ignored~~, counted by the workspace run of [O172](optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page) (2026-11-30) in `/optane/shoal-target`: up 4 in `scan_pages.rs` (seventeen there), two of them [item 476](resolved/overlay-judged-with-its-archive.md)'s, and 4 more, a binary and two ignored this row had not followed since O165, O166 to O169's; 992 counted by the workspace run of [O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call) (2026-11-29) in `/optane/shoal-target`: up 3 in `bounded_records.rs` (nine there), two of them [O164](optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)'s, which it did not count, and `piece_checks.rs` new (one); 982 counted by the workspace run of [Resolved #375](resolved/page-hold-was-a-shared-cpu.md) (2026-11-29) in `/optane/shoal-target`: up 1 in `scan_encodes.rs` (fourteen there), and `page_holds.rs` new (none, one ignored), the timing moved from `bounded_records.rs` (six there, none ignored); 981 counted by the workspace run of [O163](optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused) (2026-11-28) in `/optane/shoal-target`: up 3 and one ignored in `scan_edges.rs` (twelve there, one ignored); 978 counted by the workspace run of [Resolved #368, #470](resolved/archived-map-counts.md) (2026-11-28) in `/optane/shoal-target`: up 2 with the new `archived_maps.rs` (an insert and an answer whose rows' maps miscount their entries, each refused at validation), and two more than 974, which was added to 969 rather than recounted; 974, five in `persistent_unsorted_table.rs` (2) and `persistent_sorted_table.rs` (3) since [Resolved #365](resolved/projection-without-its-partition-key.md), run on their own on 2026-11-28 and added to 969 rather than recounted; 969, `a_principals_new_scans_are_never_held_by_its_scans_that_never_ask_again` in `scans.rs` since [Resolved #463](resolved/scan-turn-after-asking-again.md), counted by its workspace run of 2026-11-26 in `/optane/shoal-target`, where three of them fail (items 456, 457 and `removal_grace_survives_control_leader_restart`, filed with 459); 968, `a_chunks_placement_is_a_step_of_its_own` in `ordered_steps.rs` (three there, and its ignored timing) since [Resolved #455](resolved/ordered-chunks-placed-apart.md), counted by its workspace run of 2026-11-26 in `/optane/shoal-target`, where three of them fail (items 456, 457 and `removal_grace_survives_control_leader_restart`, filed with 459); 967, `scans_past_a_shards_places_are_served_in_turn` in `ordered_pages.rs` no longer ignored (fifteen there, two ignored) since [Resolved #446](resolved/scans-served-in-turn.md), counted by the workspace run of 2026-11-26 in `/optane/shoal-target`, where four of them fail and pass on btrfs (items 456 to 459); 966, the new `ordered_steps.rs` (2, and its ignored timing) since [Resolved #450](resolved/ordered-index-steps-counted.md), counted by ws32 (2026-11-23); 964, one more in `ordered_scans.rs` (six there) since [Resolved #451](resolved/ordered-pages-recorded-by-tablet.md); 963, two more in `ordered_pages.rs` (fourteen there, three ignored) and the new `ordered_page_sheds.rs` (1) since [O197](optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone); 960, one more in each of `ordered_index.rs`, `declared_order.rs` and `fingerprint.rs` since [Resolved #441](resolved/key-named-beside-its-identity.md), counted by ws31; 957, two more in `ordered_pages.rs` since [Resolved #449](resolved/scan-cost-taught-by-device-bytes.md), twelve there and two ignored, and one more in `tablet_walk.rs` since [Resolved #445](resolved/scan-map-reads-paced-by-their-device.md); 954, two ignored more in `ordered_pages.rs` since M27's exit, item 446's reproduction and a diagnostic of ordered scans of whole rows at once, ten there and two ignored; 954 with two more in `ordered_pages.rs` since M27's exit (Resolved #443, #444), ten there; 952 counted by M27's workspace run (2026-11-22, ws30) the same way, with `declared_order.rs` (five), `ordered_index.rs` (seven and three ignored), `ordered_pages.rs` (eight) and `ordered_scans.rs` (five) new, six more in the fixture and one more and one ignored in `persistent_unsorted_table.rs` ([Resolved #435](resolved/replayed-intent-logs-compacted.md)); 920 in 71 binaries, fourteen ignored, counted by M26's workspace run (2026-11-18) the same way, with `listings.rs` new (nine and one ignored, F158's measurement) and three more in the fixture; 908 in 70 binaries counted by F157's workspace run (2026-11-18) the same way, with `scan_cpu.rs` new (one ignored, X42's measurement) and one more in `scans.rs`; 907 in 69 binaries counted by F156's workspace run (2026-11-17) the same way, with `scan_aggregates.rs` new (five and one ignored), five more in `scan_frames.rs`, three in the fixture, two each in `scan_rows.rs` and `scans.rs` and one in `fingerprint.rs`; ~~**889 in 68 binaries, eleven ignored**~~, counted by F155's workspace run (2026-11-17) as every `shoal` integration binary's passed tests summed from its own results line, with `fields_records.rs` new (four and one ignored), one more in `buckets.rs`, one in the fixture and three in `objects.rs`; M25's 890, less these nine, is not what this sum finds for the binaries before them, so it was counted another way, counted by the workspace run of 2026-11-16: up 1 with [Resolved #423](resolved/own-host-scans-unpaced.md) in `scan_link_pace.rs`, a client on its node's own host paced on nothing, and 33 with M25's steps (F151 to F154, their reviews' fixes, the failure rows and the security review's, most in `cluster_fixture.rs` and `scans.rs`), which this row had not followed; 856 up 4 with the After M24 exit's review, a paused scan holding no other's places in `scans.rs` (Resolved #394), a principal's burst held to its share (#396) and a connection blocked on another frame or trickling held to the stall bound (#397) in `scan_frames.rs`; 852 up 2 with [F150](../features/saved-positions.md) in a binary of its own, `scan_depth.rs`, a deep tablet's later pages going on from saved keys and a key added mid scan never missed, and X40's ignored timing; 850 up 5 with [F149](../features/key-steps.md) in a binary of its own, `key_steps.rs`, the keys in their order, a sorted table's partitions, a filter and a projection kept, a refused step and a dropped helper, and its ignored timing; 845 up 2 with [F148](../features/scan-shares.md), a principal's unwritten answers held to half the scan budget in `scan_frames.rs` and two principals sharing a shard's class in `scans.rs`; 843 up 3 with item 380's second part, a stalled client ended at its bound, a connection its node ended holding no draw and a stalled connection standing aside on its link, in `scan_frames.rs`; 840 up 2 with item 380's first part, a connection owing eight pages written or not and a cancel freeing an unwritten page's place, in `scan_frames.rs`; 838 up 1 with [Resolved #389](resolved/rows-page-shed-answers-what-it-covered.md), a page in rows shed at a chunk answering what it covered in `scans.rs`; 837 up 1 with [Resolved #387](resolved/reached-never-in-a-refused-tablet.md), a page that refuses a tablet ending its scan by that refusal in `scans.rs`; 836 up 1 with [Resolved #388](resolved/scan-body-held-to-its-page.md)'s rest, an answer of another kind to a page refused at its opener in `scans.rs`; 835 up 2 with [Resolved #386](resolved/scan-pages-held-to-the-bound.md), a lone scan on six executors shed nothing and a paused scan holding no place, in `scans.rs`; 833 up 1 with [Resolved #388](resolved/scan-body-held-to-its-page.md), a body past its page's bound refused at its head in `scans.rs`; 832 up 1 with [Resolved #392](resolved/scan-map-reads-paced-and-read-ahead.md), a node's walk in small pages reading its map ahead and counting it, in `tablet_walk.rs`; 831 up 1 with item 391's diagnostic, a standalone node's answers and their waits read from its shards in `scan_link_pace.rs`; 830 counted by ws23 (2026-11-13): up 4 with [F147](../features/scan-link-pace.md), the new `scan_link_pace.rs` (3) and a scan's connections of its own in `scans.rs`; 826, 823 counted by ws22 (2026-11-12) and three with its exit's fixes: M24's four new binaries, `scan_pages.rs` (13), `scan_rows.rs` (5), `scan_frames.rs` (9) and `scans.rs` (12), and [F146](../features/shql-scan.md)'s rows in `shql.rs`; before it, up 3 with [F139](../features/io-workers-off-the-shards.md), the new `io_workers.rs` (3), and 1 this row had not followed since ws18 (ws20 ran 792); 791 up 1 with [F138](../features/wal-segments-written-ahead.md) in `cluster_fixture.rs`, every acknowledged write surviving a kill on directly written WALs; 790 up 1 with O150 in `cluster_fixture.rs` and 2 with [F137](../features/encode-steps-together.md) in `scan_encodes.rs`; 787 up 2 with [F135](../features/scan-budget-floor.md) in `scan_edges.rs`, as ws16 counted them; ~~785 in 59 binaries, eight ignored (2026-11-08)~~, up 3 with [F134](../features/walked-records-uncopied.md) and [Resolved #376](resolved/dead-archived-bytes-counted.md) in `scan_edges.rs`, as ws15 counted them; ~~782 in 59 binaries, eight ignored (2026-11-07)~~, up 6 and one ignored with [F133](../features/bounded-records.md), the new `bounded_records.rs`, three of them counted by ws14 and three from their diff after it; ~~776 in 58 binaries, seven ignored, as ws13 counted them (2026-11-07)~~, up 1 with [Resolved #374](resolved/scan-draws-held-and-waited.md) in `scan_edges.rs`, a page holding no read while it waits for its copy; ~~775 in 58 binaries, seven ignored, as ws12 counted them (2026-11-07)~~, up 3 with [Resolved #370](resolved/scan-partition-past-its-budget.md) and [#371](resolved/scan-page-over-dead-partitions.md), the new `scan_edges.rs` (3); ~~772 in 57 binaries, seven ignored, as ws11 counted them (2026-11-06)~~, up 2 with [F132](../features/whole-partitions-in-answers.md), the new `partition_bodies.rs` (2, one ignored); before it ~~315~~ ~~340~~ ~~346~~ ~~351~~ ~~360~~ ~~366~~ ~~373~~ ~~386~~ ~~393~~ ~~404~~ ~~408~~ ~~409~~ ~~420~~ ~~421~~ ~~423~~ ~~430~~ ~~432~~ ~~438~~ ~~449~~ ~~450~~ ~~455~~ ~~456~~ ~~473~~ ~~551~~ ~~552~~ ~~553~~ ~~565~~ ~~575~~ ~~582~~ ~~597~~ ~~604~~ ~~606~~ ~~607~~ ~~633~~ ~~636~~ ~~637~~ ~~638~~ ~~639~~ ~~641~~ ~~642~~ ~~643~~ ~~644~~ ~~645~~ ~~646~~ ~~655~~ ~~656~~ ~~657~~ ~~658~~ ~~671~~ ~~673~~ ~~674~~ ~~701~~ ~~703~~ ~~718~~ ~~719, seven ignored, 49 binaries:~~ ~~717, seven ignored, 49 binaries~~ ~~748, seven ignored, 51 binaries~~ 750, six ignored, 51 binaries, counted by the workspace run of [Resolved #241](resolved/sorted-overlay-digested-whole.md) (2026-11-05): up 2 with it in `tablet_walk.rs`, the cut's row and the digest's reproduction no longer ignored; 748 counted by the workspace run of [Resolved #42, #207](resolved/sort-keys-of-any-type.md) (2026-11-05): up 31 with it and [F131](../features/time-types.md), the new `sort_key_types.rs` (21) and `sort_key_times.rs` (3) and seven in `shql.rs`; 717 counted by item 355's workspace run: up 1 with [Resolved #355](resolved/scan-pages-served-in-turn.md) in `scan_admission.rs`, a page given up reading nothing and freeing its slot, the row's 719 three more than item 357's run counted (716); up 1 with [F130](../features/loop-steps-by-kind.md), a page's steps counted by kind in `scan_encodes.rs`, counted by its workspace run (2026-11-01); 718 counted from the workspace run at `f8409b27`: up 15 with M23's first seven steps, [F123](../features/walk-and-scan-counters.md)'s fixture row, [F124](../features/scan-page-planned.md)'s planned page and [F129](../features/drivers-on-the-rebuilt-walk.md)'s rebuilt walk and its five captured twins in `tablet_walk.rs`, the new `scan_encodes.rs` ([F126](../features/encodes-in-steps.md)'s three, [F127](../features/folds-in-steps.md)'s two and [F128](../features/device-time-pace.md)'s one) and F127's install under a page in the fixture; 703, 48 binaries, at `30ae68c8`: up 2 with the scans plan's next steps, [F121](../features/merges-in-key-order.md) in `paged_archive_map.rs` and [F122](../features/scan-oracle.md) in `cluster_fixture.rs`; 701 counted from the workspace run at `cf1e4bb8`: up 12 with the scans plan's first box, the new `scan_admission.rs` (6), five scan twins in `tablet_walk.rs` and the capture's boundary in `cluster_fixture.rs`, and 15 from rows this one had not followed since 674; 674 up 1 in `cluster_fixture.rs` with [Resolved #281](resolved/move-waits-for-its-arrival.md); 673 up 2 there with [Resolved #297](resolved/restore-rides-out-a-moment.md) and [#327](resolved/restore-figures-kept.md); 671 counted by the found items' workspace run (W4): up 6 with that window, two in `cancel.rs` ([F114](../features/early-cancel-cut.md)) and four in `cluster_fixture.rs` ([Resolved #322](resolved/backup-outcome-record.md)), and 7 more this row had not followed; up 1 with [Resolved #322](resolved/archive-refusals-retried.md) in `cluster_fixture.rs`; up 1 with [Resolved #315](resolved/archive-coverage.md) in `cluster_fixture.rs`; up 1 with [Resolved #317](resolved/owed-connection-kept.md) in `objects.rs`; up 1 with [Resolved #318](resolved/absent-partition-release.md), the new `absent_partition_logs.rs`; up 8 with wave three's window, which this row had not counted and F113's run did: one in `pool.rs`, four in `objects.rs` and three in the fixture; up 2 with [Resolved #304](resolved/lone-frame-loss-probe.md): each node's lanes of rounds read by `ss` at the minimum RTO and its lanes of bytes at the kernel's in the fixture, and a client's connection holding the minimum until it carries an object in `objects.rs`; up 1 with [F106](../features/lane-copies.md), a 2+1 object across lanes under kTLS in the fixture; up 1 with [F102](../features/read-unit-cache.md), a repeated get answered from its holders' caches in the fixture; up 1 with [F101](../features/disk-read-margin.md), copies on disks read locally without a margin in the fixture; up 2 with [F100](../features/lease-reads.md), lease reads sending no round and an isolated old primary refusing one in the fixture; up 1 with [Resolved #283](resolved/chained-records-decided-together.md), a holder behind its folds keeping its chain in the fixture; up 1 with [F99](../features/strong-read-rounds.md), a strong read's round counted by its parts in the fixture; up 1 with [F97](../features/disk-reads-by-queue.md), `copies_on_disks_are_read_by_queue` in `cluster_fixture.rs`; up 3 with [F96](../features/chunk-file-classes.md): two objects grown by appends across their classes in `objects.rs` and the wire 16 row in `cluster_fixture.rs`, and a second ignored test in `shared_flush.rs` over short chunks; re-counted by F94's workspace run from this binary set's results: no test here changed with F94, and the earlier figure had not followed every change before it; up 1 with [Resolved #253](resolved/put-left-on-moved-holder.md)'s refused put in `cluster_fixture.rs`; up 2 with [Resolved #253](resolved/put-left-on-moved-holder.md)'s sweep: one in `device_store.rs` and one in `cluster_fixture.rs`; up 7 with [F91](../features/rotational-devices.md): two in `devices.rs`, two in `device_store.rs`, one in `objects.rs` and two in `cluster_fixture.rs`; up 14 with [F90](../features/erasure-coded-pools.md): six in `objects.rs`, one in `device_store.rs` and seven in `cluster_fixture.rs`, and the row one behind; up 7 with [F89](../features/scrub-and-repair.md): four in `cluster_fixture.rs` and three in `device_store.rs`; up 10 with [F88](../features/recovery-and-moves.md): nine in `cluster_fixture.rs` and one in `device_store.rs`; up 12 and one ignored with [F87](../features/tablet-walk.md): `tablet_walk.rs` (7, and item 241's reproduction ignored), one in `objects.rs` and four in `cluster_fixture.rs`; up 1 with [Resolved #239](resolved/record-bases.md) in `objects.rs`; up 1 with [Resolved #237](resolved/object-store-starts-after-the-shards.md) in `objects.rs`; 551 counted by [F86](../features/replicated-pools.md)'s run, which added 28: eight in `objects.rs` and twenty in the fixture; the rest of the difference is this count finding the row behind | up 17 with [F85](../features/devices-and-pools.md): the new `devices.rs` (3), `device_store.rs` (6) and `shared_flush.rs` (1, ignored), six in the fixture and one in `buckets.rs`; up 1 with [F83](../features/rack-and-zone-domains.md), a drain and a voter seat spread over racks; up 3 with [F82](../features/root-capacity.md), the two root tests and [Resolved #232](resolved/former-leader-capacity.md)'s, and up 2 with [F81](../features/failure-domains.md), which this row did not count; up 1 with [Resolved #230](resolved/object-connection-held.md), an object operation not holding its connection while it waits; up 11 with [F80](../features/object-wire.md): the new `objects.rs` (8) and `aligned_records.rs` (2), and the pool policy fixture test; up 6 with [F79](../features/bucket-schema.md): the new `buckets.rs` (5) and `schema_ids_are_frozen`; up 2 with [F78](../features/object-harness.md): the emptied directory and the flipped bit in `cluster_fixture.rs`, each against itself; up 7 with [F77](../features/authorization.md): the new `authorization.rs` (6) and the committed grants in `cluster_fixture.rs`, 37 binaries; up 2 with [F76](../features/paged-archive-map.md): the new `paged_archive_map.rs`, 36 binaries; up 12 with [F75](../features/client-cancel.md): the new `cancel.rs` (11) and the peer cancel in `cluster_fixture.rs`, 35 binaries; up 1 with [Resolved #223](resolved/leader-hints-lapse.md), strong reads after a lead moved back; up 4 with [F74](../features/client-routing.md), the routed client's four fixture tests; ~~24~~ ~~25~~ ~~26~~ ~~27~~ ~~28~~ ~~30~~ ~~31~~ ~~32~~ ~~33~~ 34 binaries, three ignored — **403 under `cargo test -p shoal`** — up 11 with [F73](../features/bodies-across-frames.md): the new `streamed_bodies.rs` (9), one in `tls.rs` and one in `cluster_fixture.rs`; up 7 with [Resolved #92, #198](resolved/composite-partition-key.md): the new `composite_partition_keys.rs` (5), one in `partition_keys.rs` and one in `dataset_rows.rs`; up 13 with [F68](../features/conditional-writes.md): the new `conditional_writes.rs` (9) and four in `cluster_fixture.rs`; up 7 with [F66](../features/dataset-benchmarks.md): the new `dataset_rows.rs` (6) and one in `fingerprint.rs`; up 6 with [Resolved #27, #32, #36 and #125](resolved/shql-quote-escape.md): the new `retry_outcome.rs` (3) and `staged_flush.rs` (1), one in `shql.rs` and one in `client_disconnect.rs`; up 9 with [Resolved #122, #123, #124](resolved/intent-log-failure.md): the new `intent_log_failure.rs` (4) and five in `resident_reads.rs`; up 5 with [Resolved #16](resolved/hot-path-panics.md): the new `hot_path_failures.rs`; up 6 with [the remainder of item 15](resolved/backlog-bounds.md): the new `table_backlog.rs` and one in `backpressure.rs`; up 6 with [Resolved #30, 120, 121](resolved/resident-copy-collision.md): the new `resident_reads.rs`, and re-derived from the run rather than incremented, having read 315 against the 334 its binaries summed to; up 1 with [Resolved #115](resolved/retry-sidecar-crash-window.md): the sidecar crash test in `cluster_fixture.rs`; up 2 with [F52](../features/cluster-stats.md): the stats tests in `cluster_fixture.rs`; up 2 with [F50](../features/cluster-operations.md): the M10c acceptance tests in `cluster_fixture.rs`; up 3 with [F49](../features/backup-and-recovery.md): the M10b acceptance tests in `cluster_fixture.rs`; up 3 with [F48](../features/rolling-compatibility.md): the M10a acceptance tests in `cluster_fixture.rs`; up 2 with [F47](../features/local-rehome.md): the M9c acceptance tests in `cluster_fixture.rs`; up 9 with [F45](../features/replica-migration.md): the M9a acceptance tests in `cluster_fixture.rs`; up 7 with [F44](../features/repair.md): the six M8 acceptance tests and item 99's reproduction in `cluster_fixture.rs`; up 10 with [F43](../features/node-recovery.md): the M7 acceptance tests and the two reproductions in `cluster_fixture.rs`; up 13 with [F42](../features/primary-failover.md): the M6 acceptance tests in `cluster_fixture.rs`; 7 with [F41](../features/read-consistency.md): the six M5 acceptance tests in `cluster_fixture.rs` and `gather_expiry.rs`, a **new** binary holding item 33's reproduction; 9 with [F40](../features/replication.md): the M4 acceptance tests in `cluster_fixture.rs`; 14 with [F39](../features/membership.md): the thirteen M3 acceptance tests in `cluster_fixture.rs` and the table-id literals in `fingerprint.rs`; 6 with [F38](../features/inter-node-transport.md): four in `cluster_fixture.rs`, one in `fingerprint.rs` and the new `client_disconnect.rs`; the one short of the `--workspace` count is because one of them is `trace_propagation.rs` and it is gated on `otel`, which that invocation does not enable and a `--workspace` run does, through `shoal-bench`. It is **new** with [F35](../features/wire-trace-context.md) and holds exactly one test for the same reason the two below it do. `tracing_topology.rs` is **new** with [Resolved #89](resolved/fragmented-query-traces.md) and holds exactly one test, for the same reason `disk_lookups.rs` does: the subscriber that feeds it is process wide. `disk_lookups.rs` is **new** with [Resolved #80](resolved/never-flushed-partitions.md) and holds exactly one test, because what it asserts is a process-wide count. Up 4 with [F28](../features/rearchived-rows.md), which reads a partition that is genuinely on disk back both ways in both table suites. `grouped_responses.rs` is **new** with [F27](../features/grouped-responses.md) and starts no server, for the same reason `archive_routing.rs` does not: it asserts what the derive generates and what rkyv does with it. `cluster_fixture.rs` is **new** with [F36](../features/cluster-harness.md) and holds the three M0 fixture tests plus two ignored functions that are not tests at all but the children it re-executes the binary as, and up 5 with [F37](../features/node-identity-control-plane.md), the M1 acceptance tests; `partition_keys.rs` is **new** with F37 and holds the one golden-key test of [Resolved #65](resolved/gxhash-pin.md); `pool.rs` is **new** with [F16](../features/client-builder.md) and up 2 with F36, `intent_log_batching.rs` with [F23](../features/self-sizing-staging-buffer.md), and `archive_routing.rs` with [F26](../features/archive-routed-requests.md). All but the last run against a live server; `archive_routing.rs` starts nothing, because `Ring`, the routing traits and rkyv are pure CPU over plain data — the same property `shoal/benches/routing.rs` relies on |
| `shoaladm` unit | ~~75~~ ~~85~~ ~~88~~ ~~89~~ ~~108~~ ~~119~~ ~~121~~ ~~122~~ ~~129~~ ~~131~~ ~~132~~ ~~133~~ ~~134~~ ~~139~~ ~~148~~ ~~149~~ ~~150~~ ~~151~~ ~~152~~ ~~162~~ ~~167~~ ~~169~~ ~~174~~ ~~177~~ ~~179~~ ~~180~~ ~~181~~ ~~182~~ ~~184~~ ~~185~~ ~~186~~ ~~187~~ ~~188~~ ~~196~~ ~~197~~ ~~198~~ ~~202~~ ~~204~~ ~~207~~ ~~209~~ 210 | up 1 with shoalctl's [notices](../operations/shoalctl.md#notices) (2026-12-24): a record that is done says what failed, if anything did; up 2 with shoalctl's [stats tab](../operations/shoalctl.md#the-stats-tab) (2026-12-24): a command doing what its key does, and the view drawn where it is told; up 3 with shoalctl's [settings](../operations/shoalctl.md#settings) in `config` (2026-12-22): the default inventory's line set and no other byte, a layout that cannot be edited left alone, and the state directory; 204, up 2 with [F171](../features/bench-get-pass-and-event-repeat.md) in `bench::args`, `--get-buckets` and `--event-repeat` reaching the spec and their refusals (2026-12-17); 202, up 4 with [Resolved #483](resolved/upgrade-judged-against-the-others.md): two in `deploy::upgrade`, a node at no lag of its own behind the others never caught up and the wait held two polls in a row, and two in `cluster::catchup`, a judge reading the node against the poll before and a node whose groups live on it alone judged with no other read, counted by its workspace run (2026-12-17); 198, up 1 with [O194](optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations) in `deploy::unit`, every unit running its allocator's periodic collection at mimalloc's ceiling, once before its start, alone, plaintext and colocated, beside the purge delay's test, the two sharing one helper; 197, up 1 with [Resolved #428](resolved/slim-scan-figures.md) in `bench::store`, a slim asked dropping every member's scan figures from the nodes' series and keeping the rest; 196, up 8 with [Resolved #209, #379](resolved/bench-catch-up-on-the-victim.md): seven in `cluster::catchup`, a returning node's copies judged against the other members', and one in `deploy::ops`, the admin login carried to a bench's event never printing its password; 188, up 1 with [F170](../features/bench-offered-rate.md) in `bench::args`, `--rate` parsed into a spec's rates and refused when it is not workload=rate; up 1 with [F154](../features/bench-client-scans.md) in `bench::args`, `--scan-path` and its default of client pages; up 1 with [X38](../future-work/scans/copies-two-ways.md) in `bench::args`, `--scan-copies` parsed into a spec; up 1 with [F139](../features/io-workers-off-the-shards.md) in `deploy::machines`, io_uring worker cpus kept off the other nodes of a shared machine; up 1 with [Resolved #357](resolved/preload-sheds-waited-out.md) in `bench::orchestrate`, a failed preload's line naming each member's sheds by cause, with 1 this row had not followed (item 353's purge delay in `deploy`), counted by item 357's workspace run; up 1 with the scans plan's next steps, an inventory's scan settings in a node's file in `deploy::render`; up 1 with [F115](../features/bench-scans.md) in `bench::orchestrate`, a scan event cut at its marks; up 1 with [Resolved #337](resolved/initialization-rides-out-an-election.md) in `deploy::ops`, a deploy step riding out a control election; up 2 with [F113](../features/slow-start-after-idle.md) in `deploy`: slow start after idle off unless named, and the host's own value put back by the last unit's removal; up 3 with [F112](../features/object-congestion.md), the inventory's key, its render and the congestion control a unit loads in `deploy`; up 1 with [F104](../features/memory-in-a-capture.md), a file's own preload by `--preload-file` in `bench/args.rs`; up 4 with [F103](../features/plaintext-peer-lanes.md), the inventory's plaintext lanes, the record's judge, the render and the unit file in `deploy`; up 2 with [F99](../features/strong-read-rounds.md), in `bench/rounds.rs`: a member's report read for its rounds, and what each member gained over a run; one more behind `--features s3` with [F95](../features/bench-object-read-levels.md), in `bench/s3.rs`: a spec at a read level refused by name; up 5 with [F94](../features/bench-object-endpoints.md): three in `bench/devices.rs` (host counters parsed and subtracted, a block device that is a root, processes matched by their argv[0]), a settle timed with its status kept, and `slim` keeping every compared number; four more behind `--features s3`, in `bench/s3.rs`: one spec digest for `s3` and `run`, keys never in a capture, a capture against local servers, and a patch mix and bad names refused by name; up 2 with [Resolved #267, 268](resolved/upgrade-keeps-the-file.md), a swap and an install of the program and its file, run locally; re-measured at 160 before it by `--list`, F93's seven and one other having been added without this row being moved; up 1 with [F91](../features/rotational-devices.md), a disk's write cache turned off by `hdparm` and kept off by a udev rule; up 1 with [F89](../features/scrub-and-repair.md), `scrub` parsed and followed; up 1 with [F88](../features/recovery-and-moves.md), the device events' reads of the cluster; up 1 with F86's lab work, a node's pool devices read beside its roots in a run's device counters; up 9 with [F86](../features/replicated-pools.md), nodes that share a machine (their shards, their topology, a shared control core, overlap refused, the loopback inventory, units and directories) and `pools`' pin; up 5 with [F85](../features/devices-and-pools.md), the bench copy's devices, its device scripts, `status`'s devices, the `pools` action and the inventory's devices; up 1 with [F83](../features/rack-and-zone-domains.md), racks and zones resolved over the group and refused when they do not nest; up 1 with [F81](../features/failure-domains.md), which this row did not count; F82 extended the cluster model's test; up 1 with [F80](../features/object-wire.md), object mixes named alone choosing the run; up 2 with [F77](../features/authorization.md), the `grant`, `revoke` and `grants` lines and an inventory's users and grants; up 7 with [F71](../features/bench-device-memory.md) and [F72](../features/bench-paced-stream.md): the device script, its parse and delta, under every login shell (6), and a paced stream's flags; up 1 with [Resolved #210](resolved/bench-preload-frame.md): the preload's bundle cut to the frame; up 2 with [Resolved #201](resolved/attached-read-order.md): an attached run that reads first allowed once writes are, by flag and in the wizard; up 11 with [F67](../features/bench-run-wizard.md): every metric reaching the view, the unfigured members and their warning (item 199), workloads chosen by flag or spec, and the run wizard's form (7); up 19 with [F66](../features/dataset-benchmarks.md): `shoaladm bench`'s arguments, its own cluster's copy and its disjointness, the hosts' scripts and the wipe guard, provenance, the headless lines, the heap dumps, the pane, the bench tab and the profile wrapper; up 1 with [F65](../features/query-figures-home-tab.md): the home tab drawn, its totals, table and narrow columns; up 3 with F64's tabbed layout: the screen's keys in three tests and the grid's fit; up 10 with [F64](../features/stats-tui.md): the member names, the metric catalog (2), the history, the screen (2), the view (2), the record's names and `--basic`; **new** with [F63](../features/shoaladm.md): the 51 `shoalctl` unit tests below, moved with the deploy, wizard and cluster modules, plus 24: the project scan (6), the wrapper build (7), the cpu mapping (5), the config (4), the programs' names (1), the unit's program read off `ExecStart` (1), and the command line's project flags (1); the upgrade command line's test moved with its module |
| `shoaladm` integration | ~~2~~ 5 | `wizard.rs`, moved from `shoalctl` with the wizard; `bench_wizard.rs` (3), **new** with [F67](../features/bench-run-wizard.md), the run wizard drawn |
| `shoal-loadgen` unit | ~~49~~ ~~51~~ ~~57~~ ~~61~~ ~~62~~ ~~67~~ ~~68~~ ~~69~~ ~~78~~ ~~79~~ ~~80~~ ~~81~~ ~~83~~ ~~86~~ ~~87~~ ~~88~~ ~~91~~ ~~98~~ ~~99~~ ~~100~~ ~~101~~ ~~102~~ ~~103~~ ~~104~~ 106, up 2 with [F171](../features/bench-get-pass-and-event-repeat.md), in `spec` a spec naming neither a get pass nor a repeat keeping its digest, and in `objects` a get pass asking every described index through each endpoint at `One` (2026-12-17); 104 with [F170](../features/bench-offered-rate.md) in `spec`, a spec naming no rate keeping its digest and an offered arm's rate and depth; 103 with [Resolved #451](resolved/ordered-pages-recorded-by-tablet.md) in `window`, a page with no times given none; 102 with [F168](../features/bench-ordered-scans.md), a spec naming no ordered table keeping its digest (2026-11-22, ws30) | up 2 with [F161](../features/bench-listings.md) in `spec`, a spec naming no bucket to list keeping its digest, and a run whose scan event lists a bucket taking no default object mix; up 1 with [F154](../features/bench-client-scans.md) in `spec`, a spec naming no scan path read back as the walk; up 7 with [X38](../future-work/scans/copies-two-ways.md): six in `scans`, the deal over followers and over every copy, a member taking from another's lane, followers before leaders, a shed dealt tablet's lane and the streams' share, and a spec naming no copies keeping its digest in `spec`; up 2 with [Resolved #357](resolved/preload-sheds-waited-out.md), a shed sent again within its patience in `driver` and a sample's write sheds in `results`, with 1 this row had not followed (item 353's `a_samples_shard_steps_round_trip`), counted by item 357's workspace run; up 1 with [O148](optimizations.md#o148-a-scan-driver-asked-a-shed-page-again-every-2-ms-beside-pages-paced-for-tens), a shed stream's wait doubling to its most; up 1 with [F123](../features/walk-and-scan-counters.md), a sample's walk figures round tripped; up 3 with [O139](optimizations.md#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered) in `scans`, the queue's first rows: a tablet put back resuming at its cursor, the queue ending once no walk is held, and a stream waiting for a walk another puts back; up 2 with [F115](../features/bench-scans.md): an arm beside a scan keeping its id, in `spec`, and a scan's pages by member, in `window`; up 1 with [F108](../features/object-work-in-flight.md), a sample's object work round-tripped in `results`; up 1 with [F104](../features/memory-in-a-capture.md), a file naming its own preload over the spec's in `spec`; up 1 with [F95](../features/bench-object-read-levels.md), an arm's gets and stats asked at the driver's level and its read back at the default; the S3 endpoint's round trip behind `--features s3` gained its refusal of a level; up 9 with [F94](../features/bench-object-endpoints.md): five in `objects.rs` (the driver over an endpoint, a miss and a misread, the cleanup, a wrapping put, a patch refused), two in `compare.rs` (a store's capture compared only with `system` waived, and its costs), a description opened without a schema, and the SigV4 date; seven more behind `--features s3`, four of the signer and three of the S3 endpoint; up 1 with [F88](../features/recovery-and-moves.md), an object arm's events; up 1 with [F85](../features/devices-and-pools.md), a capture of another pool shape refused by `compare`; up 5 with [F80](../features/object-wire.md): the generator, descriptions, mixes, a fill that seeks, and the object arms\' ids; up 1 with [F74](../features/client-routing.md), a spec's routing read back as what it measured; up 4 with [F71](../features/bench-device-memory.md) and [F72](../features/bench-paced-stream.md): the paced slots, the paced spec, a run's devices, memory and paced stream round tripped and compared; up 6 with [F69](../features/driver-operation-kinds.md): a table workload's arm ids and picks frozen, a supplied kind picked, kinds and bytes summarized and compared, a summary from before still reading; up 2 with [F67](../features/bench-run-wizard.md): a spec saying `mixes` and an arm saying `mix` still read; **new** with [F66](../features/dataset-benchmarks.md): the dataset folder (3), the readers (4), the feed (7), the spec (6), the key and seed generators copied from `shoal-bench` (12), the picker (3), the windows (2), the event cuts (5), the capture (2), compare (4), and the driver's retry (2) |
| `bench-dataset` integration | ~~4~~ ~~7~~ ~~9~~ ~~10~~ ~~12~~ ~~16~~ ~~17~~ ~~19~~ ~~20~~ ~~20, one ignored~~ ~~21, one ignored~~ ~~22, one ignored~~ ~~24, one ignored~~ ~~26, one ignored~~ ~~27, one ignored~~ ~~28, one ignored~~ 31, one ignored, up 3 with [F171](../features/bench-get-pass-and-event-repeat.md), in `objects.rs` a get pass run getting every described object and putting none and one leaving every listed row resident, and in `scans.rs` a scan event repeated twice inside one window (2026-12-17); 28, one ignored, up 1 with [F170](../features/bench-offered-rate.md), a **new** binary `offered_rate.rs`, an arm offered at a rate sending at it; 27 with [Resolved #451](resolved/ordered-pages-recorded-by-tablet.md) in `stats.rs`, a cluster's ordered read recorded by the pages its tablets read; 26 with [F168](../features/bench-ordered-scans.md), the ordered kind's arms and the event's read of every value, and a run's capture of them (2026-11-22, ws30) | up 2 with [F161](../features/bench-listings.md): a list arm listing a bucket by either path in `scans.rs`, and a run of `--list-buckets` writing a capture in `objects.rs`; up 1 with [F154](../features/bench-client-scans.md) in `stats.rs`, a cluster of one scanned through client pages; up 1 with [F146](../features/shql-scan.md) in `scans.rs`, a table scanned by a client's scan against a standalone node; up 1 with [Resolved #357](resolved/preload-sheds-waited-out.md), the new `preload_sheds.rs`, a preload waiting out a node that sheds a table's writes for three seconds, the row having counted one more than its binaries held, recounted by item 357's workspace run; up 1 with [O139](optimizations.md#o139-a-scan-driver-asks-a-shed-tablet-again-where-another-tablet-would-be-answered), a shed scan moving on and handing out every partition once in `scans.rs`; up 1 with [F115](../features/bench-scans.md), the new `scans.rs`: a scan timed page by page against a node in process, and 1 this row had not followed, counted from the workspace run at `cf1e4bb8`; up 1 with [F95](../features/bench-object-read-levels.md), `objects.rs`'s gets and stats at `One` against a node in process; up 4 with [F80](../features/object-wire.md): `objects.rs`, an object arm round trip, every acknowledged byte read back, a capture, and a paced stream beside an object arm; up 2 with [F72](../features/bench-paced-stream.md): `paced.rs`, a paced stream at its rate beside a closed loop and a run's capture carrying it; up 1 with [Resolved #210](resolved/bench-preload-frame.md): `bench_run.rs`'s wide rows preloaded through a link that stops once; up 2 with [F69](../features/driver-operation-kinds.md): `driver_kinds.rs`, a supplied kind run and the bytes both ways held to a counting proxy; up 3 with [F67](../features/bench-run-wizard.md): `stats.rs` (2), an `--addr` run recording a cluster node's answers (item 200) and every metric that should move moving on a real node, and `bench_run.rs`'s run naming no workload; **new** with [F66](../features/dataset-benchmarks.md): `smoke.rs` (2), the driver against a node in process and a bad dataset refused by name; `bench_run.rs` (2), `shoaladm bench run --addr` whole with compare, and an aborted run; `profile_build.rs`, ignored, a real profile build of the catalog's node |
| `shoalctl` unit | ~~19~~ ~~32~~ ~~35~~ ~~40~~ ~~46~~ ~~51~~ ~~1~~ ~~2~~ ~~3~~ ~~4~~ ~~6~~ ~~10~~ ~~19~~ ~~22~~ ~~26~~ ~~29~~ ~~31~~ ~~34~~ ~~36~~ ~~40~~ ~~41~~ ~~48~~ ~~59~~ ~~63~~ ~~68~~ ~~69~~ ~~76~~ ~~79~~ ~~82~~ ~~86~~ ~~91~~ ~~93~~ ~~99~~ ~~103~~ 115 | up 12 with [the themes](../operations/shoalctl.md#themes) (2026-12-24): four in `theme/builtin.rs`, every theme's roles and their contrast among them; five in `theme/depth.rs`, a terminal's depth read from its environment, the nearest of 256 by brute force, nothing lost at a lesser depth and the modifiers that tell with no colour; one in `theme.rs`, what is drawn in no colour or in the terminal's sixteen brought to the theme; one in `cli.rs`, `--theme`; and one in `images.rs`, half blocks refused with no colour; up 4 with the theme (2026-12-24), in `theme.rs`: no file that draws naming a colour, told by reading the source, what that looks for, each role with a place and a name of its own, and one role changed alone; up 6 with [a session resumed](../operations/shoalctl.md#resuming-a-session) (2026-12-24): five in `resume.rs`, the newest kept and any that is open, a session named by the start of its id, one cut short or of a later version passed over, what a session is called and described by, and a layout that fits no tabs; and one in `cli.rs`, `resume` with the flags on either side of it; up 2 with [notices](../operations/shoalctl.md#notices) (2026-12-24), in `notices.rs`: one fades on its own and dims before it does, and a tab has one at most; up 5 with [a watched query](../operations/shoalctl.md#watching-a-query) (2026-12-24): three in `watching.rs`, a change marked for a few runs, a row past a limit neither new nor gone, and the next run at a whole interval; and two in `trail.rs`, values drawn from the least to the greatest and the newest kept; up 4 with [results side by side](../operations/shoalctl.md#results-side-by-side) (2026-12-24), in `compare.rs`: where a row of one alone goes, a key that is repeated, columns compared by name, and totals matched by group; up 3 with [copies to the clipboard](../operations/shoalctl.md#copying-to-the-clipboard) (2026-12-24), in `clipboard.rs`: a value quoted only where it must be, the limit held to the whole sequence, and a tmux that drops copies named; up 3 with [the mouse](../operations/shoalctl.md#sorting-the-rows-loaded) (2026-12-24), in `components/tab/sort.rs`: numbers sorted by value past what a float tells apart, text by what it says, and no value last; up 7 with [a login and a connection that comes back](../operations/shoalctl.md#what-the-session-is-connected-to) (2026-12-24): three in `link`, two in `password`, the bar's room and the flags; up 1 with [Resolved #496](resolved/shoalctl-starts-with-no-inventory.md) (2026-12-24), an error hook already in place; up 3 with [a query's cost and route](../operations/shoalctl.md#what-a-query-cost-and-where-it-went) (2026-12-24), a short time drawn finer, a member's pages counted by themselves and the earliest let go of; up 2 with [how a session reads](../operations/shoalctl.md#how-a-session-reads); up 4 with [imports](../operations/shoalctl.md#importing-rows) (2026-12-24), in `imports/rows.rs`: CSV read as it is quoted, what is no CSV refused by its line, JSON read an object at a time, and refused rows written in the format they came in; up 11 with [scripts](../operations/shoalctl.md#running-a-script) (2026-12-24): five in `script.rs`, a text split outside its strings and its comments blanked, a failure's two lines and a transcript's latest lines; four in `table.rs`, its columns aligned and no more rows held than are measured; and one each in `statement.rs` and `cli.rs`; up 7 with [exports](../operations/shoalctl.md#exporting-rows) (2026-12-24), `exports.rs`: a value quoted as CSV quotes it and read back by the `csv` crate, a null told from an empty string, each kind of value, an empty set, headings that repeat and no rows; up 1 with [a query's edits](../operations/shoalctl.md#editing-a-query) (2026-12-23), `undo.rs`: the oldest steps let go of; up 4 with [saved queries](../operations/shoalctl.md#saved-queries) (2026-12-23), `saved.rs`: an edit changing its own lines alone, any text read back, a layout refused and what is no query named; up 2 with [the query history](../operations/shoalctl.md#the-query-history) (2026-12-23), `history.rs`: an inventory's name made one file of its own, and its lines read as written; up 3 with [what each table and bucket holds](../operations/shoalctl.md#what-each-table-and-bucket-holds) (2026-12-23), its sums and what a read that lacks a member does; up 2 with [a row shown whole](../operations/shoalctl.md#a-row-shown-whole) (2026-12-23), text folded after its words; up 3 with a scan's [progress](../operations/shoalctl.md#paging-a-scan) (2026-12-23), `progress.rs`: the time its pages took counted once, digits grouped, and nodes left out whole; up 4 with [deletes](../operations/shoalctl.md#deleting-objects) (2026-12-23), three in `browser.rs` and one in `source.rs`: a batch of changes leaving the tree a listing would, an emptied directory leaving it and coming back, a directory of an incomplete tree listed for, and a path told to be under a directory by its whole name; up 3 with [uploads](../operations/shoalctl.md#uploading-objects) (2026-12-23), in `uploads.rs`: a line split as a shell splits it, a `file://` URL read, and a content type told by a name; up 9 with [images](../operations/shoalctl.md#images) (2026-12-23), seven in `images.rs` and two in `keymap.rs`: a protocol chosen by the terminal's name, each format in each protocol, a turned JPEG drawn upright, a bound judged by the first bytes, and a late answer taken out of the keys; up 4 with an object's [preview](../operations/shoalctl.md#previewing-an-object) (2026-12-23): JSON laid out as it was written, a document cut at any byte still told as JSON, one nested as deep as its bytes allow not outgrowing itself, and a content type never overriding the bytes; up 2 with a cell's [edits](../operations/shoalctl.md#editing-a-cell) (2026-12-23), a value read back out of its debug text and what is no value refused; up 1 with [F173](../features/shql-conditions.md), a write that failed saying why; up 1 with how long a tab has run (2026-12-22), drawn to a tenth under a minute and never as sixty of anything; up 1 with `--read-only` (2026-12-22), taken wherever it connects and with no value; since [F63](../features/shoaladm.md) ~~only~~ `the_ui_needs_no_subcommand`; the 51 moved to `shoaladm` above, where the row's history continues: 51 | 51 measured by round 13's final run, which added 3 for [F59](../features/backup-shipping.md); the other 2 since 46 were added before it without this row being moved; 46 measured by the run for items 160 to 168 and F56, which added 1, `a_rebuild_needs_every_other_member_up_and_no_plan`; the other 5 since 40 were added before it without this row being moved. up 5 with [F55](../features/cluster-upgrade.md): the upgrade's health gate, its order, its caught-up check, its activation target and its command line; up 3 with [item 127](resolved/wizard-loopback-address.md): a loopback-only name refused before saving, a source file as the server program, and the probe's resolution; up 13 with [F53](../features/inventory-wizard.md): groups and per-field storage, whole resources from a group, the refused storage directories, the split rendered file, the wizard's round trip, typing, issue placement, group deletion, confirmations and placeholders, the source names, the probe's script and the rebased server path; up 4 with [F52](../features/cluster-stats.md): the stats model, the local view, the `admin_reads` gate and the short figures; up 12 with [F51](../features/cluster-deployment.md): the inventory's defaults, refusals and resolution, the state's privacy, the leaf under a rebuilt authority, the rendered file, the unit, the ssh command lines and output, the readiness wait and the seeds, and [item 114](resolved/cluster-tab-voter-count.md)'s voter count; up 1 with the distributed chapter's rewrite: the `initialize` verb's order, preview and request; new with [F50](../features/cluster-operations.md): the cluster tab's model and its actions |
| `tmdb-dataset` unit | ~~2~~ ~~3~~ ~~4~~ ~~5~~ ~~8~~ 9 | up 1 with [Resolved #301](resolved/a-settle-waits-for-reclamation.md), the loader's chunk bytes held steady; 8 counted by [F87](../features/tablet-walk.md)'s run, up 1 with it, the loader's page check, where the row had fallen 2 behind; up 1 with [Resolved #92, #198](resolved/composite-partition-key.md): a release date that will not parse files its movie under zero; up 1 with [F66](../features/dataset-benchmarks.md): the loader's `every_command_has_one_name`; up 1 with [Resolved #128](resolved/hop-deadline-margin.md) and F54's retry: a transient failure retried after a capped backoff, and the new defaults; new with [F54](../features/tmdb-dataset-deployment.md): a load names one target and a pipeline that flows, and a csv row becomes a movie and its keyword rows in title-then-id order |
| `shoalctl` integration | ~~34~~ ~~36~~ ~~34~~ ~~37~~ ~~47~~ ~~59~~ ~~63~~ ~~69~~ ~~75~~ ~~81~~ ~~89~~ ~~95~~ ~~97~~ ~~108~~ ~~122~~ ~~123~~ ~~131~~ ~~139~~ ~~148~~ ~~158~~ ~~173~~ ~~182~~ ~~191~~ ~~192~~ ~~199~~ ~~212~~ ~~220~~ ~~221~~ ~~226~~ ~~233~~ ~~239~~ ~~241~~ ~~244~~ ~~252~~ ~~265~~ ~~275~~ ~~287~~ ~~297~~ ~~306~~ ~~314~~ ~~333~~ ~~336~~ ~~341~~ ~~351, one more ignored~~ ~~372~~ ~~381, two more ignored~~ ~~392, three more ignored~~ ~~408, three more ignored~~ ~~422, three more ignored~~ ~~435, three more ignored~~ ~~456, three more ignored~~ 460, three more ignored | up 4 with [the themes](../operations/shoalctl.md#themes) (2026-12-24), three in `theme.rs` and one in `settings.rs`; up 21 with the theme (2026-12-24), the new `theme.rs`; up 13 with [a session resumed](../operations/shoalctl.md#resuming-a-session) (2026-12-24), the new `resume.rs`, 12, and one in `settings.rs`; up 14 with [notices](../operations/shoalctl.md#notices) (2026-12-24), the new `notices.rs`; up 16 with [a watched query](../operations/shoalctl.md#watching-a-query) (2026-12-24), the new `watch.rs`, 15, and one in `scan_pages.rs`, a watched count drawing its past; up 11 with [results side by side](../operations/shoalctl.md#results-side-by-side) (2026-12-24), the new `panes.rs`; up 9 with [copies to the clipboard](../operations/shoalctl.md#copying-to-the-clipboard) (2026-12-24), the new `clipboard.rs`, 8, and one in `settings.rs`; up 21 with [the mouse](../operations/shoalctl.md#the-mouse) (2026-12-24), the new `mouse.rs`; up 10 with [the palette](../operations/shoalctl.md#the-palette) (2026-12-24), the new `palette.rs`; up 5 with [the stats tab](../operations/shoalctl.md#the-stats-tab) (2026-12-24), the new `stats.rs`, over a stub node; up 3 with [a login and a connection that comes back](../operations/shoalctl.md#what-the-session-is-connected-to) (2026-12-24), the new `connection.rs`, over a stub node; up 7 with [a query's cost and route](../operations/shoalctl.md#what-a-query-cost-and-where-it-went) (2026-12-24), the new `route.rs`; up 12 with [how a session reads](../operations/shoalctl.md#how-a-session-reads), the new `session.rs` and two in `settings.rs`; up 8 with [imports](../operations/shoalctl.md#importing-rows) (2026-12-24), the new `imports.rs`; up 9 with [scripts](../operations/shoalctl.md#running-a-script) (2026-12-24), the new `script.rs`; up 10 with [exports](../operations/shoalctl.md#exporting-rows) (2026-12-24), the new `exports.rs`, 8, and `exports_memory.rs`, 1, and one in `keymap.rs`; up 12 with [a query's edits](../operations/shoalctl.md#editing-a-query) (2026-12-23), the new `editor.rs`, 10, and two in `completion.rs`; up 10 with [saved queries](../operations/shoalctl.md#saved-queries) (2026-12-23), the new `saved.rs`; up 13 with [the query history](../operations/shoalctl.md#the-query-history) (2026-12-23), the new `history.rs`, 12, and one in `settings.rs`; up 8 with [a column's histogram](../operations/shoalctl.md#a-columns-histogram) (2026-12-23), the new `histogram.rs`, 7, and one in `drill.rs`; up 3 with [F175](../features/grouped-aggregates.md), two in `scan_pages.rs` and one in `grid.rs`; up 2 with [counts from a table or a value](../operations/shoalctl.md#from-a-value-to-a-query) (2026-12-23), one each in `drill.rs` and `sidebar.rs`; up 6 with [what each table and bucket holds](../operations/shoalctl.md#what-each-table-and-bucket-holds) (2026-12-23), the new `figures.rs`; up 7 with [a selected column's summary](../operations/shoalctl.md#a-selected-columns-summary) (2026-12-23), `summary.rs`; up 5 with [an aggregate's running total](../operations/shoalctl.md#an-aggregates-running-total) (2026-12-23), four in `scan_pages.rs` and one in `scan_view.rs`; up 1 with [Resolved #41](resolved/shql-composite-partition-key.md) (2026-12-23), a key of several fields named whole in `drill.rs`; up 8 with [the queries a cell implies](../operations/shoalctl.md#from-a-value-to-a-query) (2026-12-23), `drill.rs`; up 13 with [a row shown whole](../operations/shoalctl.md#a-row-shown-whole) (2026-12-23), `detail.rs`; up 7 with [paging a scan](../operations/shoalctl.md#paging-a-scan) (2026-12-23), five in `scan_view.rs` and one each in `scan_pages.rs` and `keymap.rs`; up 1 with [Resolved #502](resolved/a-pages-answer-timed-when-read.md) (2026-12-23), `scan_pages.rs`; up 9 with [the schema's sidebar](../operations/shoalctl.md#the-schemas-sidebar) (2026-12-23), `sidebar.rs`; up 9 with [deletes](../operations/shoalctl.md#deleting-objects) (2026-12-23), `deletes.rs`; up 15 with [uploads](../operations/shoalctl.md#uploading-objects) (2026-12-23), `uploads.rs`; up 10 with [downloads](../operations/shoalctl.md#downloading-objects) (2026-12-23), `downloads.rs`; up 9 with [images](../operations/shoalctl.md#images) (2026-12-23), in `preview.rs`; up 8 with an object's [preview](../operations/shoalctl.md#previewing-an-object) (2026-12-23), `preview.rs`; up 8 with shoalctl's [bucket browser](../operations/shoalctl.md#browsing-a-bucket) (2026-12-23), `buckets.rs`; up 1 with [F174](../features/conditions-on-any-field.md) in `edits.rs`, a value that cannot be read named as written over; since 2026-12-23 `rows.rs` (14), a [form's insert and a selection's deletes](../operations/shoalctl.md#inserting-and-deleting-rows) over the stub node it shares with `edits.rs` (`tests/films/mod.rs`): what a form asks for, a copy's `IF NOT EXISTS`, what a copy cannot read asked for, a delete a row, a deleted row struck, locked and copied back, and what a cancel leaves; since 2026-12-23 `edits.rs` (11), described in its row below; up 2 with [F173](../features/shql-conditions.md), one each in `completion.rs` and `guard.rs`; up 6 with [F172](../features/shql-writes.md), three in `guard.rs`, two in `cancel.rs` and one in `completion.rs`; the completion menu, driven the way the key handler does; since 2026-12-22 `log.rs` (7), described in its row below, and one more in `settings.rs`; since 2026-12-22 `cancel.rs` (6), described in its row below; since 2026-12-22 `query_task.rs` (4) and `task_panic.rs` (2), described in their rows below; since 2026-12-22 `guard.rs` (5), described in its row below, and one more in `settings.rs`; since 2026-12-22 `settings.rs` (3), described in its row below, and one more in `keymap.rs`; since 2026-12-22 `keymap.rs` (12), described in its row below; since 2026-12-22 `grid.rs` (11), the [grid of cells](../operations/shoalctl.md#the-grid): its paging, what a frame formats, its header and row numbers kept in view, each selection, a row's key, and a get, a scan, an aggregate, a listing and an ordered scan each drawn; and since [O177](optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page) `scan_view.rs` (~~3~~ 2), ~~a scan's view drawn as it was, a long scroll drawing each row once and keeping 10,000,~~ a long scroll keeping 10,000 rows and the reader's place, and [item 480](resolved/long-views-scroll-to-their-end.md)'s view past 65,535 lines scrolled to its end; ~~and since [F53](../features/inventory-wizard.md) `wizard.rs` (2)~~ `wizard.rs` moved to `shoaladm` with [F63](../features/shoaladm.md) |
| `shoal-client-check` integration | ~~7~~ ~~9~~ ~~11~~ ~~12~~ ~~13~~ ~~16~~ ~~17~~ ~~18~~ ~~20~~ ~~23~~ ~~29~~ ~~31~~ 32, up 1 with [Resolved #41](resolved/shql-composite-partition-key.md), a composite partition key named in part refused, and the row that pinned the refusal of every one now reading it; up 2 with [F173](../features/shql-conditions.md), each condition bound to the typed query's bytes and refused by role; up 6 with [F172](../features/shql-writes.md), each write bound to the typed query's bytes and refused by name, with no engine; up 3 with [Resolved #28](resolved/unknown-field-names-a-valid-one.md): a table's columns naming every role and type, a declared order's columns, and a field with no part in a `WHERE` refused by its role, with no engine; up 2 with M27, a declared order and its ordered scan compiled with no engine (F163, F167; 2026-11-22, ws30) | up 1 with [F159](../features/client-listing.md), `a_client_lists_a_bucket`, a bucket's listing and its entries in a build with no engine; up 1 with [F149](../features/key-steps.md), the key helper in a build with no engine; up 3 with M24 in `client_half.rs`: a scan struct and its spec, a page's rows and a scan's driver in a build with no engine ([F143](../features/scan-rows.md), [F145](../features/scan-driver.md)); up 1 with [F132](../features/whole-partitions-in-answers.md): `a_client_reads_its_tables_partitions_without_an_engine`, a sorted and an unsorted row read from their partitions with no engine; up 1 with [Resolved #42, #207](resolved/sort-keys-of-any-type.md): `shql_names_a_composite_sort_key_of_a_time`, a composite key of a `shoal::time` instant and a number named in SHQL in a client-only build; up 2 with [F79](../features/bucket-schema.md): `client_half_with_a_bucket_links_no_engine` and the client half's frozen ids; up 2 with [Resolved #92, #198](resolved/composite-partition-key.md): a composite key hashed the same from a row and from its values, and SHQL refusing one (item 41); **new.** A schema compiling and running against the client alone |
| `shoal-model` unit | ~~24~~ ~~50~~ ~~60~~ ~~62~~ 65 | up 2 with [F122](../features/scan-oracle.md), the scan oracle's two rows in `scan`, and re-measured at 63 before it by the workspace run at `30ae68c8`, one added without this row being moved; up 1 with [F78](../features/object-harness.md), the byte ledger's CRC-64/NVME against its check values, and the row was one behind before it; up 10 when the contract was agreed ([the small write](../object-storage/stripe-model.md#a-small-write-in-its-commit)), the small write's policy, groups and holder, described in its entry above; up 26 with [X1](../object-storage/stripe-model.md), the stripe model's layouts, byte algebra, policy, groups and holder, described in its entry above; **new** with [F36](../features/cluster-harness.md): the reference vectors of the seeded generator; the sequential semantics of the four mutations and an identity applied once; every unsafe knob deviating in exactly its own name; a three-voter election, replication and commit, a conflicting suffix truncated, a heartbeat re-ack that is a watermark, a retry returning the stored result, a crash keeping only stable storage; the safe observer never promoting and the unsafe one promoting the highest report; Raft's figure 8 against the checker's ground truth; the same seed generating the same schedule and a schedule surviving JSON; a padded failure shrinking to its core; and the oracle judging keys apart and refusing too many |
| `shoal-proto` integration | ~~1~~ ~~2~~ 3, counted by M27's workspace run (2026-11-22, ws30) | up 1 with [F88](../features/recovery-and-moves.md): `the_missed_record_follows_the_model`; **new** with [F86](../features/replicated-pools.md): `stripe_model_conformance.rs`, a stripe row's next states, labels, marks and pending bytes held to X1's model at every step of every saved schedule and generated ones |
| `shoal-model` integration | ~~5~~ ~~12~~ ~~13~~ ~~19~~ ~~21~~ ~~22~~ 24 | re-measured by the workspace run at `30ae68c8`: `byte_ledger.rs` 6, `protocol_model.rs` 5 and `stripe_model.rs` 13, two added without this row being moved; up 1 with [F96](../features/chunk-file-classes.md) in `stripe_model.rs`, writes staged whole keeping every acknowledged byte; up 2 with [F88](../features/recovery-and-moves.md) in `stripe_model.rs`, every placement rule broken by its setting and the safe policy's moves and rebuilds; up 6 with [F78](../features/object-harness.md): the new `byte_ledger.rs`, S16's three outcomes over hand-written histories among them; up 1 when the contract was agreed, `a_small_write_in_its_commit_folds_and_clears` in `stripe_model.rs` ([the small write](../object-storage/stripe-model.md#a-small-write-in-its-commit)); up 7 with [X1](../object-storage/stripe-model.md), `stripe_model.rs`: M11's `object_model_preserves_acknowledged_bytes` and `every_unsafe_policy_has_a_saved_schedule`, every S7 schedule saved and rejected by the safe policy, the rules as written breaking and their repairs holding, every saved stripe schedule replaying in canonical form, a failure minimizing to a reproducible core, and a commit comparing only the sequence and the generation; up 1 with [F41](../features/read-consistency.md), the strong read under the safe rule and the cached-leader knob on its saved schedule; **new** with [F36](../features/cluster-harness.md): the three M0 acceptance tests over the protocol model — the contract holding across thirty-two seeded schedules with everything shown to have happened and each unsafe knob caught by its saved schedule, a fresh failure minimizing to a reproducible core with every saved file replaying to what it records, and the oracle's seven histories — plus the builder producing the C7 stale-report schedule at any prefix |
| `shoal-spike` unit | ~~3~~ ~~4~~ ~~11~~ ~~23~~ 30, one ignored | **new** with [X11](../object-storage/streamed-bodies.md): the throwaway frame codec of `stream/wire.rs` - a header round tripped, a header past the bound refused, and the bodies round tripped; [Resolved #213](resolved/x11-setup-fifo.md) added a setup asking for small frames first, read back as asked at every window X11 ran; [X13](../object-storage/benchmark-shape.md) added seven over its generators and the dataset's types; [X12](../object-storage/recovery-scrub-rates.md) added twelve over its device harness: a stripe's summaries encoding to its parity's, unit-long and block-long, and a changed parity byte seen; every position of a 2+1 and a 4+2 rebuilt byte for byte; a header round tripped and a table naming exactly the unit changed; the planted faults where the walks expect them; the allowance holding one piece after a stall and keeping its rate; the gauge waking its waiter on the last to leave; seeded Poisson slots; and the hours a rate means; [X21](../future-work/scans/declared-order-priced.md) added seven and one ignored over its simulation in `order::`, counted first by the workspace run of 2026-11-21: every skew's weights summing to one hottest first, a spread keeping every value's total, a value spaced over every tablet loading them alike, many uniform values loading the groups evenly, writes in time order gaining nothing from a spread, the model's groups the product's owners, and the median and worst read from sorted seeds; the ignored one, the tables the same whatever the threads, runs the whole lab shape's simulation twice |
| `shoal-spike-scan` `m24_exit` | 1 | **new** with [M24's lab exit](../future-work/scans/m24-exit.md): `m24-node` started as the lab starts it, requiring a principal, and `m24-exit` against it: every way an arm scans hands out each row it should once beside a running cell, a scan alone does too, a reader without `scan` is refused by name, and the node wrote its own scan figures |
| `shoal-spike-scan` unit | ~~2~~ ~~4~~ ~~10~~ 11, up 1 with M27's exit's schema, a stream's sequences in order over its spread (`serieslab`), after M27's workspace run, which counted 10 (2026-11-22, ws30) | up 6 with [M24's lab exit](../future-work/scans/m24-exit.md), in `exit`: a way's expected rows and whether it scans, a series cut into its windows at a scan's marks, a median, a scan whole only when its rows and their sum are the load's, and a capture read back; up 2 with [the cell for M23's rounds again](../future-work/scans/m23-exit.md#the-cell-for-the-rounds-again), in `x16-data`: only the tables `--tables` names written, a larger cell beginning with a smaller one's rows, and a table written over a file linked from another folder leaving that file's bytes; **new** with [X16](../future-work/scans/spikes.md#x16-the-walk-beside-the-foreground): a row's bytes its seed's and id's alone, and every table's row read back from a line of json as the bench reads it |
| `shoal-spike-rows` unit | ~~17~~ 18, one ignored | **new** with [X10](../object-storage/stripe-row-costs.md), and counted only from F73: ~~sixteen~~ seventeen in the library (the rows archiving to their stated shapes, keys aimed at one tablet group's tablets, the interfaces summed, the intervals, the three triggers, the keys dealt and settled, and since F79's lab figures T3 not taken without the size leg) and one in the `x10` driver, every command named once; the ignored `print_archived_sizes` prints the rows' archived sizes rather than asserting them |
| `shoal-spike-bytes` unit | 19 | **new** with [X3](../object-storage/bytes-through-groups.md): eighteen in the library (a row's bytes by key and write, the kinds' keys and sizes, fio's script and rate, the depth's rule, the interfaces, cpu and device roles summed, the local nodes kept apart, the intervals and both triggers) and one in the `x3` driver, every command named once |
| `shoal-spike-small` unit | 33, one ignored | **new** with [X8](../object-storage/small-writes.md): thirty-one in the library (a write's bytes, keys and slots kept apart, the commits' shapes, the holder's frames and ring, the gates, the closed loop's counts, offsets, holders placed and trusted, the interfaces, cpu and disk flushes summed, the local nodes kept apart, the intervals, and the crossover and its verdicts) and one each in the `x8` driver and `x8-holder`, every command and argument named once; the ignored `print_archived_sizes` prints the rows' archived sizes |
| `shoal-bench` integration | ~~46~~ ~~47~~ ~~49~~ ~~53~~ ~~54~~ ~~55~~ ~~57~~ ~~58~~ 59 | up 1 with [F139](../features/io-workers-off-the-shards.md), a rendered `io_worker_cpus` read back by the engine's loader in `deploy_render.rs`; up 1 with [Resolved #360](resolved/lab-exit-rows.md), a lab exit's row in `acceptance_tables.rs`; up 2 with the scans plan's next steps: an inventory's scan settings read back by the engine's loader in `deploy_render.rs`, and the scans plan's tables in `acceptance_tables.rs`; up 1 with [F112](../features/object-congestion.md), a rendered congestion control read back by the engine's loader in `deploy_render`; up 1 with [F103](../features/plaintext-peer-lanes.md), a rendered plaintext node claimed, started and initialized without certificates in `deploy_render.rs`; up 4 with [F94](../features/bench-object-endpoints.md): `store_comparison.rs`, **new**: the page includes exactly the fragments, the committed fragments are current, the verdict is loadgen's judge, and the renderer's mirror reads what loadgen writes; up 2 with [F78](../features/object-harness.md): `acceptance_tables.rs` reads the object storage part (S16's row) and holds its parser's struck names and whole numbers; up 1 with [F53](../features/inventory-wizard.md): `deploy_render.rs` renders a group's split roots and compares them with the engine's; up 2 with [F51](../features/cluster-deployment.md): `deploy_render.rs`, which parses a rendered `shoal.yml` as a `Conf`, claims it, starts it and initializes it through its admin - the second test here that starts a server, and the first in a default run - and `deploy_smoke.rs`, opt-in by `SHOAL_DEPLOY_INVENTORY`; up 1 with [F50](../features/cluster-operations.md): the remote smoke, opt-in by `SHOAL_REMOTE_SMOKE`; committed artifacts, chart geometry, CSS sync, the explorer's index, and — new with [F36](../features/cluster-harness.md) — the acceptance tables of the distributed chapter. Up 2 with [F17](../features/workload-grid.md), both guarding the committed corpus against the four fields it added, and 2 more with [F19](../features/chart-legends.md) over the legend's layout. **26 with `--features stage-profile`**, which adds `stage_join.rs` — the only test here that starts a server ([Resolved #76](resolved/stage-join.md)); and one more with `--features x9`, `x9_report.rs`, the reference cell beside [X9](../object-storage/table-latency.md)'s object work on the table shards and on a core of its own; and one more with `--features hotpath`, `hotpath_profile.rs` ([Resolved #229](resolved/hotpath-build.md)), a grid arm through the instrumented `shoal-workload` with its profile held to the compactor's scopes |
| doctests | ~~51~~ ~~54~~ ~~57~~ ~~59~~ ~~63~~ ~~64~~ ~~65~~ ~~67~~ ~~70~~ 71, up 1 with [F175](../features/grouped-aggregates.md), the `groups` module's example; up 3 with M27, the declared order's refusals as compile-fail doctests (F163), counted by its workspace run (2026-11-22, ws30) | up 2 with [F156](../features/shard-aggregates.md): the `aggregates` module's example, a count and an average of a marked field, and a `compile_fail` example of a `String` marked to aggregate, both in `shoal`; `Shoal::aggregate`'s example is ignored, as `Shoal::scan`'s is; up 1 with [Resolved #404](resolved/seeded-scan-grants.md): `Grants::held_out`'s example; up 1 with [Resolved #42, #207](resolved/sort-keys-of-any-type.md): `check_sort_key_order`'s example; up 4 with [F79](../features/bucket-schema.md), the three on `shoal::Bucket` and `Grants::grant_on`; up 2 with [Resolved #93](resolved/archived-partition-hash.md), the `compile_fail` doctests on `shoal::traits`; 57 counted by F77's run, which added 2 (`Privileges::parse`, `Grants::grant`), so the row was one behind before it; up 3 with [F66](../features/dataset-benchmarks.md): `shoal::dataset`'s two and `shoal-loadgen`'s `Seeded::at`; up 9 with [F17](../features/workload-grid.md): the row profile's five, `Seeded::at`, `queries_for`, and the two byte formatters; one with [F19](../features/chart-legends.md) over the third; 3 with [F21](../features/benchmark-groups.md) and [F20](../features/configuration-sweeps.md) over `human_duration`, `numeric` and the page's list formatter; and one with the tracing configuration rework over `OtlpTracing::new`; and 3 with [F34](../features/benchmark-tracing.md) over `OtlpMetrics::new`, `Tracing::metrics_sink` and `TraceOptions::new` |

The 8 added are the 7 in `shoal-client-check` and one in `hotpath_scopes`
(`a_scope_from_any_crate_loses_its_prefix`). The `chart_geometry` count did not move, but
`stacked_labels_have_room` began failing on real data and now passes for a reason rather than by
luck ([items 67, 68](resolved/chart-labels.md)).

Before the split it was **498 integration tests** (one ignored), **323 `shoal-core` unit
tests**, **29 doctests**.

**The encryption sweeps added 15 more** `shoal-bench` unit tests after that — 9 over the forty-eight
sweep arms (that every point is minted once, that a TLS arm differs from its twin in the wire alone,
that each sweep varies one thing, and that the byte budget keeps any one width from dominating a
capture) and 6 over the chart that pairs them, including that a pair whose runs overlapped is not
called a result and that the two sweeps cannot pair with each other. The integration and
`shoal-core` counts did not move: this is measurement, and no engine code changed.

That is up from 490, 301, and 25 with [F14](../features/encryption-in-transit.md) — one new
integration binary over encryption carrying 8 tests, 17 unit tests over what a TLS session is
loaded from and allowed to negotiate and over the key material handed to the kernel, 5 over the
config section, and 4 new doctests (`TlsClientOptions::new`, `Networking::tls`,
`ClientOptions::tls`, and `Shoal::with_options`, the last `no_run` because it needs a server).
5 more workload unit tests landed in `shoal-bench` over the encrypted transport arms.

**Nine of these need the `tls` kernel module and skip loudly without it**, the same way the thirteen
`stage-profile` tests sit outside a default run: the 8 in `tls.rs` and
`a_socket_reports_the_tls_ulp_once_it_is_attached`. That last one is the only assertion anywhere
that can tell a kTLS socket from a plaintext one, which makes it the one that would catch the
feature being quietly replaced by a userspace implementation — every other test in the file passes
either way, and the file says so.

Before that it was 482, 301, and 24 with [F13](../features/transport-workloads.md) — 8 unit tests in
`shoal-bench` over the eight transport workloads, and one doctest over `seed_batch`. The unit tests
are all about the axes rather than the driving: that every mode is minted at both row sizes, that
the two sizes of one mode differ in the row width and in nothing else, that a seed bundle fits in a
frame and is never empty, that the large arm's outstanding responses stay bounded in bytes, and
that only the single-send mode reports a service time. **The `shoal-core` unit count did not move,
because no engine code changed** — this is a measurement feature. The four driving paths are
covered by running them, not by a unit test: there is no way to assert a transport mode works
without a server, and a smoke capture exercises all eight.

Before that it was 473, 272, and 21 with [F12](../features/authentication.md) — one new integration
binary over authentication carrying 9 tests, 17 unit tests over the mechanism and its credential
store, 8 over the auth frame codec and the two handshake fields it added, and 4 over the config
section. The three new doctests are the first movement in that number since
[F10](../features/framing-and-protocol-evolution.md): `Credentials::scram`,
`StoredCredential::from_password` and `Shoal::with_credentials` each carry an example, and the
third is `no_run` because it needs a server. **No existing test changed what it asserts** — four
had to name a new struct field, which is a different thing.

Before that it was 470, 258, and 21 with [F11](../features/error-channel.md) — one new integration
binary over the error channel, 7 unit tests over the error frame codec and its pinned codes, 3 over
the response payload's precedence rules, and 4 over the client's frame dispatch and its dead
connection sweep. Four existing integration tests changed what they assert rather than being added
to: the two per table that used to pin "a read that failed is reported the same way an empty
partition is" now pin the two failure classes arriving as distinct codes. The doctest count did not
move.

Before that it was 456, 231, and 21 with [F10](../features/framing-and-protocol-evolution.md) — three
new integration binaries over the framing, the handshake and the fingerprint, 23 unit tests over
the frame codec and the fingerprint's mixing function, 2 over the client's read path including the
alignment guard, and 2 over the frame bound's config default. The doctest count did not move.

**Re-run and re-counted in August 2026** ([Review](review-2026-08.md)), binary by binary, and every
number on this page was already right: 455 integration tests passing plus the one ignored, 231 unit
tests, and 21 doctests split 10 in `shoal-bench`, 9 in `shoal-core` and 2 in `shoalctl`. That is
worth recording rather than assuming, because it is the one part of this documentation that is
cheap to verify and expensive to trust wrongly — the counts are what every other page's "up from"
chain hangs off. What the same run *did* change is the port table at the bottom of this page, which
described two colliding test binaries and now describes five.

Before that it was up from 454, 229, and 21 with
[Resolved #57](resolved/missing-archive.md) — one integration test per persistent table over a read
whose archive is not on disk, and two unit tests over `get_archive` itself and over how the failure
it now reports is classified. Before that it was up from 452, 225, and 21 with
[Resolved #16, 51](resolved/partition-load-failure.md) — one integration test per persistent table
over a partition read that cannot be done, and four unit tests over how a read failure is
classified. Before that it was up from 410, 219, and 21 with
[F9](../features/ephemeral-tables.md) — two new integration binaries over the ephemeral tables, six
unit tests over the storage engine that makes them ephemeral, and fifteen in `shoal-bench` over the
eight workloads they made possible. Before that it was up from 359, 219, and 16 with
[F8](../features/purpose-built-workloads.md).

**F8's count moved in both directions, which is the only time that has happened.** It added 61
tests to `shoal-bench` and removed 19 from `shoal`, and the removal is not lost coverage:

- `shoal/src/bencher.rs` had **11**. Five of them — the percentile and summary statistics — moved
  to `shoal-bench`'s workload harness with the code they test. The other six covered loading a
  baseline file, refusing one from another schema version, and a throughput figure; all three
  belonged to a comparison engine that F8 **deleted**, because `shoal-bench` has owned comparison
  since [F7](../features/bench-runner.md) and a second one that nobody reads can only disagree with the one
  that counts. Tests for deleted code are not coverage.
- `shoal/src/stages.rs` had **8**, and they were the eight a default run could not reach. They
  moved with the module into `shoal-bench` and are still feature-gated — but the command that runs
  them is now `cargo test -p shoal-bench --features stage-profile` rather than
  `cargo test -p shoal --features stage-profile`, which is the crate a person working on the
  harness already runs. **That is a change of address, not a fix**: a default
  `cargo test --workspace` still does not run them, and still would not notice if they broke. Nor
  were they, on their own, coverage of the layer — all eight passed against a tree where three of
  the four stage reports a capture produced had nothing in them, because all eight fabricate the
  halves they join ([Resolved #76](resolved/stage-join.md), which added the four that do not).

Before F8 it was up from 172, 219, and 11 with the 187 tests and 5 doctests
[F7](../features/bench-runner.md) added — the whole of `shoal-bench`, which is testable in a way
the three bash scripts it replaced were not. Before those it was up from 172, 215, and 11 with the
four stamp and offset tests
[F6](../features/stage-breakdown.md) added — and F6 also added **eight tests that a default run
does not reach**, because the stage report is behind the `stage-profile` feature. They run under
`cargo test -p shoal-bench --features stage-profile` (`-p shoal` until
[F8](../features/purpose-built-workloads.md) moved the module), and nothing in the default
workspace run would notice if they broke. Before those it was up from 172, 213, and 11 with the two tests
[F5](../features/flushed-sweep-gate.md) added to pin the premises its gate rests on — that staging a
response cannot release one, and that submitting a write moves neither watermark. It is up from
172, 199, and 11 with the fourteen archived-partition
tests added by [F4](../features/validated-archives.md) — the first coverage the `Accessible` arm has
ever had, because until F4 gave `MaybeLoaded` a buffer type parameter that variant could not be
constructed outside a running server. It is up from 168, 194, and 11 with the five config and cpu
selection tests added by [items 18 and 50](resolved/excluded-cores-typo.md) and the four
baseline versioning and throughput tests added by
[F3](../features/performance-harness.md). It is up from 157, 194, and 11 with the query error display coverage
added by [item 48](resolved/query-error-display.md) — eleven rendering tests and no unit tests,
because everything the fix does it does on screen. It is up from 136, 183, and 11 with the
projection coverage added by
[F2](../features/projections.md), and from 136, 178, and 11 with the compaction tail loss tests
added by [item 44](resolved/compaction-tail-loss.md) and the marker format test added by
[item 45](resolved/storage-marker-format.md) — both fixes are unit-testable end to end and
neither added an integration test, which is itself the
[observability gap](todos.md#observability) talking: no test can observe an event the server
emits. It is up from 135, 178, and 11 with the empty rotated log test added
by [item 14](resolved/empty-rotated-logs.md), from 135, 177, and 11 with the eviction accounting
test added by [item 13](resolved/eviction-log-underflow.md), from 133, 168, and 10 with the tablet map and
storage marker tests added by [items 11, 12 and 37](resolved/tablet-ring.md), from 132, 159, and 10 with the
multi-log recovery test added by [item 31](resolved/multi-log-recovery.md) and the recovery
counting tests added by [item 9](resolved/orphaned-update-intents.md), from 115, 129, and 8 with
the range coverage added by [F1](../features/sort-key-ranges.md), from 105 and 116 with the
sort-key selection coverage added with [item 8](resolved/sort-keys.md), and from 87, 95, and 6
before the row-order and `IN`/`OR` coverage added with [items 26 and 39](resolved/partition-order.md). The two persistent-table
binaries take about 24 seconds each; everything else finishes in well under a second. That is with
the default parallelism — the sorted binary takes nearly four minutes under `--test-threads=1`,
because its restart and eviction tests each wait out a real server shutdown.

Defects found while writing this page are in [Known Issues](known-issues.md); performance findings
are in [Optimizations](optimizations.md).

---

## What is covered

### Integration — `shoal/tests/`

| Binary | Count | What it reaches |
| --- | --- | --- |
| `persistent_sorted_table.rs` | ~~62~~ ~~63~~ 66, one ignored | up 3 with [Resolved #365](resolved/projection-without-its-partition-key.md), a projection of a sort key alone in its partitions' order and its sort order, out of an archive and through SHQL, run on their own (66 passing, one ignored); up 1 with [F61](../features/fragmented-partitions.md), a partition written as fragments over eight restarts and read back off disk against a model; up 1 with [Resolved #91, 107](resolved/compaction-retry.md), a compaction retried through an unreadable archive and merging what it loads; insert; `exists` true and false; delete; delete after restart; delete surviving restart; delete and update when the partition is not resident; delete and writes surviving eviction; update; update intent replay; multi-log recovery; empty rotated log cleanup; acknowledgement surviving `SIGKILL`; five limit tests; two cross-shard tests; five row-order tests; six sort-key selection tests; two sort-key `exists` tests; six range tests including the archived seek and the memory/disk span; the paging walk; two range `exists` tests; three end-to-end SHQL tests; nine projection tests including the archived scan, the blocked disk read, the cross-partition order, and a projected and an unprojected get in one batch; and the two tests that reach the loader's failure path — a get whose archive cannot be opened ([Resolved #16, 51](resolved/partition-load-failure.md)), and a get whose archive is not on disk at all, which also asserts that the read did not create the archive it could not find ([Resolved #57](resolved/missing-archive.md)) |
| `trace_propagation.rs` | 1 (needs `otel`, which a `--workspace` run supplies) | **new** with [F35](../features/wire-trace-context.md): that one query's spans are **one OpenTelemetry trace** across both processes, and that the server's `Shoal::request` names the client's send as its parent rather than merely sharing a trace id with it — which is what a propagator that carried the trace id and dropped the span id would produce, and reads as one trace with two roots. Unlike `tracing_topology.rs` it asserts on **exported spans** rather than on `tracing`'s `Attributes`, and it has to: `Shoal::request` is still an explicit root as far as the registry is concerned, so the join is only visible in the `SpanContext` the OTLP layer resolves. It was written before the feature and reported `one query's spans were exported as 2 separate traces`, naming what was in each. It drops the client before reading what was exported, because `channel_map` is a `papaya` map and removing an entry defers reclamation — so the span a query was sent in stays open for a while after the query ends |
| `tracing_topology.rs` | 1 | **new** with [Resolved #89](resolved/fragmented-query-traces.md): that every span one query opens on the server resolves to **one** root, and that the root is the socket read rather than the first handler to run. The query is a get after a restart, so the partition really is only on disk and the loader task is really on the query's latency — which is the hop the tree before the fix split into two further traces of its own. It also asserts that both spans the fix opens by hand are **entered**, which is a different defect with the same appearance: `tracing-opentelemetry` timestamps a span on exit, so one that is only ever held as a parent exports with zero duration. It asserts on `tracing`'s `Attributes` rather than on an exporter, so it is about the span tree the registry builds; it holds one test, because the subscriber feeding it is process wide |
| `resident_reads.rs` | 6 | **new** with [Resolved #30, 120, 121](resolved/resident-copy-collision.md): what a partition read does when it lands on a copy already resident, and that a get waits on a replicated apply's read in flight rather than asking for a second. The first binary that builds a shard's tables without a shard: the tables over a seeded directory on a glommio executor, every partition archived and evicted, and a duplicate or divergent read delivered on demand rather than raced for. A body returns its failure instead of panicking, since a panic on an executor thread aborts the binary |
| `disk_lookups.rs` | ~~1~~ 2 | up 1 with [O210](optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive): `a_partition_written_fresh_is_never_looked_up`, the same writes and gets with nothing armed asking storage nothing, while the first test now arms `faults::sorted_partitions_over_disk` and the two run one at a time. **New** with [Resolved #80](resolved/never-flushed-partitions.md): that a sorted partition which was never on disk is asked about **once**, not once per get. Six gets over two never-flushed partitions — one persistent, one ephemeral — must open exactly two `PersistentTable::block_on_load` spans; the tree before the fix opens six. The only test here that asserts on what the engine asked its storage engine rather than on an answer, which it has to be: both paths return the same rows, which is why nothing caught this for as long as it did. It holds one test on purpose, since the counter and the subscriber feeding it are process wide |
| `paged_archive_map.rs` | ~~2~~ 3 | up 1 with [F121](../features/merges-in-key-order.md), a merge's records read back in key order from a single shard's map; **new** with [F76](../features/paged-archive-map.md): 6,000 items and 1,500 buckets under a delta of sixteen, no page cache and constant eviction, restarted so every read goes through runs on disk; every row read back, keys never written absent to a get and an exists, a conditional insert applied for a new key and refused for one only on disk, a removal kept across a restart |
| `objects.rs` | ~~8~~ ~~9~~ ~~17~~ ~~18~~ ~~19~~ ~~26~~ ~~29~~ ~~31~~ ~~36~~ ~~38~~ ~~39~~ ~~40~~ 41 | up 1 with a late retry of a replaced or deleted put refused ([Resolved #424](resolved/inline-put-retry-after-replace.md)), found while mapping inline bytes for a listing's fields; 40 up 1 with a node of no store reclaiming its inline objects ([Resolved #426](resolved/reclaim-without-a-store.md)); 39 up 1 with an inline write's answer saying where its bytes went ([Resolved #425](resolved/inline-write-offset.md)); 38 up 1 with [Resolved #312](resolved/write-rounds-bounded-by-time.md), a write that keeps losing its stripe done once it wins, and re-measured at 37 before it by `--list`, one added since wave three's window without this row being moved; 36 up 4 with wave three's window: [Resolved #308](resolved/an-object-attempt-gives-up.md)'s attempt that makes no progress, [Resolved #309](resolved/a-full-feed-leaves-its-connection-read.md)'s put whose task takes nothing, [Resolved #310](resolved/peer-connections-keepalive.md)'s both ends of a client's connection kept alive, and [F112](../features/object-congestion.md)'s connection taking its congestion control once it carries an object; re-measured at 32 before it by `--list`, [Resolved #304](resolved/lone-frame-loss-probe.md)'s connection holding its floor having been added without this row being moved; up 2 with [F96](../features/chunk-file-classes.md), an object of copies and one of 4+2 grown by appends across their classes; up 2 with [F92](../features/reclamation-and-device-lifecycle.md), a standalone node reclaiming a retired object and a floor, and 1 before them; up 6 with [F90](../features/erasure-coded-pools.md), S8's standalone rows, and 20 before them, the row one behind; up 1 with [Resolved #239 and #240](resolved/record-bases.md), eight writers in place on one stripe, each write sent once; up 1 with [Resolved #237](resolved/object-store-starts-after-the-shards.md), a put before a node's object executors start asked again; up 8 with [F86](../features/replicated-pools.md), a striped object's round trip, small writes in their commits, S3's hole, truncate and replace rows, S4's consumers and S12's window and seek; up 1 with [Resolved #230](resolved/object-connection-held.md), six stats sharing one connection set apart while their answers are late; **new** with [F80](../features/object-wire.md): an inline object put, read whole and in ranges, stated, replaced and deleted; S12's three acceptance rows (the capability, a retried write across frames, a malformed frame), S3's two (colliding paths, an inline object with no device and one past the threshold), S4's unbound bucket, and forty objects through a restart |
| `scan_admission.rs` | ~~6~~ 7 | W7's budget row restated with [F135](../features/scan-budget-floor.md): the next page waits its turn and is served once the room comes back, a page behind it shed by name, under a frame small enough that the floor stays under the row's 1 MiB budget; up 1 with [Resolved #355](resolved/scan-pages-served-in-turn.md), a page given up by its waiter reading nothing and freeing its slot; **new** with [F116](../features/scan-admission.md): a scan's pages held in flight on a standalone node through the admin read a client sends, the next scan page shed by its class's name while a driver's is answered, a node answering no scans refusing a scan's page by name, and a count of none refused at start; with [F117](../features/scan-class.md), eight pages queued in a shard's second inbox all captured with no other message; with [F118](../features/scan-budget.md), a page's buffers drawn from the scan budget and shed past it; with [F119](../features/scan-pacing.md), a scan beside a held get's read reading at its trickle and no faster, and a failed read counted only until it fails. Its own binary, since the holds are process-wide statics, and every test takes one turn (`serial()`) |
| `tablet_walk.rs` | ~~20, one ignored~~ ~~21~~ ~~22~~ ~~23~~ ~~25~~ 27 | up 2 with [O210](optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive): `fresh_sorted_partitions_walk_from_memory_once_merged` and its scan twin, sixty groups and forty after them written fresh, merged, and walked from memory with no archive read; 25 up 2 with [O181](optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss): `a_scans_walk_of_one_tablet_reads_its_map_no_further_than_its_tablet`, a scan's walks of a quarter of the tablets one at a time in a seeded order reading at most two map pages a read, and `a_scan_of_a_few_tablets_reads_its_map_no_further_than_its_last`, a client's scan of three tablets reading no further than its last; `a_walk_reads_its_tables_map_ahead_and_counts_it`'s scan half moved onto a client's scan of every tablet, a driver's half unchanged; 23 up 1 with [Resolved #445](resolved/scan-map-reads-paced-by-their-device.md), `a_scans_map_reads_are_paced_by_the_device_the_map_lies_on`, a scan of a table whose archives are on a second device taking every byte of its map's reads from its maps' device's pace, skipped by name with no second device; 22 up 1 with [Resolved #392](resolved/scan-map-reads-paced-and-read-ahead.md), `a_walk_reads_its_tables_map_ahead_and_counts_it`, a walk of 8,000 partitions in 4,096 pages reading its map four times and counting it, a driver's and a scan's; 21 up 1 with [Resolved #241](resolved/sorted-overlay-digested-whole.md), `a_partly_read_sorted_partition_is_cut_whole`, the scrub's canonical cut of the same rows held to one digest held as overlays, merged by a read and archived, and item 241's reproduction no longer ignored, the digest held the same way; **new** with [F87](../features/tablet-walk.md) (7, and item 241's reproduction ignored): every table kind walked in key order, from its archives and after a restart, resident changes shadowing their archives, pages bounded and resumed from their cursor, and the floor holding while writes run; up 5 with [F117](../features/scan-class.md), each of those as a scan's; up 1 with [F124](../features/scan-page-planned.md), a planned page serializing nothing on the loop; up 6 with [F129](../features/drivers-on-the-rebuilt-walk.md), a driver's walk on the rebuilt engine handing out what a captured one does and the five run captured whole, as a backup's archive walks |
| `partition_bodies.rs` | 2, one ignored | **new** with [F132](../features/whole-partitions-in-answers.md): `walked_partitions_read_on_the_client_as_the_rows_written`, a node in process walked as scans and as drivers, resident, archived and overlaid, every page's partitions written as a body by the engine and read by the client's reader into the rows written; and `the_readers_cost_a_row`, ignored, a timing in release |
| `bounded_records.rs` | ~~6, one ignored~~ ~~6~~ ~~9~~ ~~12~~ ~~18~~ ~~19~~ 20 | its lone-row walk's two overlay cases have walked a resident partition since item 453, found by [Resolved #481](resolved/fragment-row-held-once.md) and filed as the plan's `lone-walk-overlay-since-i453`; up 1 with [O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot): `a_cluster_counts_rows_only_once_its_wire_is_activated`, a cluster of one keeping no partition's live rows below wire 27 and those of every partition it merges whole after, and a piece merge over a chain written before the wire carrying none; and every row since holds each chain it reads off disk to the live rows it keeps (`assert_counts`), past a whole merge, a fragment, a piece merge, a pass, a rehome and a restore past wire 27; up 1 with [Resolved #377](resolved/resident-row-held-once.md): `every_walk_of_a_lone_row_past_a_step_hands_out_what_a_get_reads`, a line past a step's bytes handed out as a piece of its own where it lies, resident, archived, under an overlay and hidden by a newer line, and every walk's lines a get's; up 6 with [O167](optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole) (a merge rewriting only the pieces its batch lands in; a full chain of fragments over pieces rewriting the last piece alone; emptied pieces dropped and a thinned partition rewritten whole; a conditional write judged in its piece on a cluster of one; a partition over several archives cut and digested as whole; a pass moving only the pieces in its archives), and its rehome row's partitions over two archives; up 3 with [O166](optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record) (a backup carrying a partition in pieces and its restore keeping them, a cluster below wire 24 refusing it by name; a backup below the wire folding and its restore cutting again; an export carrying pieces, restored into a cluster); up 2 with [O164](optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones) (a partition past 128 records keeping its bound, and a cluster packing pieces only once wire 23 is activated) and 1 with [O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call) (a piece that verifies its checksum and fails its check refused by name); its ignored timing moved to `page_holds.rs` by [Resolved #375](resolved/page-hold-was-a-shared-cpu.md) (2026-11-29); **new** with [F133](../features/bounded-records.md) and [Resolved #373](resolved/whole-record-holds.md): a partition past the bound written as bounded records and read back in place through restarts, a fragment and an update; an archive pass moving pieces record for record and cutting a whole record; a scan's page folding pieces a record at a time, under a fragment and an overlay; a corrupt piece refused by name; pieces cut and digested as whole; a rehome moving every record; and the ignored timing of the hold, before and after |
| `page_holds.rs` | 0, one ignored | **new** with [Resolved #375](resolved/page-hold-was-a-shared-cpu.md): `what_a_large_partitions_page_holds_its_shard_for`, F133's timing moved from `bounded_records.rs`, a standalone node of one shard beside back-to-back pages of one archived partition through the admin walk or a client's scan, on the system allocator or mimalloc as its run names, its shard placed by `PAGE_HOLD_EXCLUDE_CORES`, every get past 1 ms set beside what the shard's thread did over it, printed rather than judged; since [O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call) a `get` path too, gets of one line of four 64 MiB partitions in turn on a shard whose rows hold one, each loading every piece; since [O166](optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record) a `cut` path, a cluster of one's backups of four 64 MiB partitions in pieces at each wire `PAGE_HOLD_CUT_WIRES` names, folded at 23 and carried at 24; and since [O167](optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole) a `merge` path, a cluster of one's merges of one-line updates to a 64 MiB partition in pieces, each side `PAGE_HOLD_MERGE_SIDES` names rewriting it whole or in pieces |
| `timing_placement.rs` | 2 | **new** with [Resolved #472](resolved/timings-placed-off-pinned-cores.md): `a_timing_keeps_off_a_core_another_process_pins`, a one-shard timing's node placed by `utils::place_timing` keeps off the core of the cpu it would take once a process of the test's own is pinned there, and `utils::report_placement` names nothing else on its core; `a_timing_keeps_off_the_cores_its_client_runs_on`, the same node started from a thread narrowed to three cpus, as a `taskset` narrows a timing's client, keeps off all three cores. Each reads every thread on the host, so they run one at a time |
| `merge_holds.rs` | 1, one ignored | **new** with [O192](optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll), its own binary since it arms process-wide switches: `a_merge_ends_its_polls_at_its_goal`, a cluster of one's merges of 12,000 new partitions in segments of 4 MiB, every compaction job's poll timed by its own cpu (`faults::time_merge_polls`), each poll past 1 ms with the merge's steps held (`faults::hold_merge_yields`, a debug build's longest 33 ms) and none past 2 ms with them (0.84 ms); and `what_a_merge_holds`, ignored, X21's writes leg in the product's tree, a JSON line a run of the inserts' latencies and every merge poll by phase, run by `shoal-spike-scan/results/o192/inproc.sh` |
| `key_collisions.rs` | 4, one ignored | **new** with [Resolved #453](resolved/key-named-for-every-table.md), a real colliding pair of strings found by `a_search_for_two_colliding_names` (ignored, a Pollard-rho search of about 2^32 hashes): `an_undeclared_colliding_key_reaches_no_other_keys_row` and `a_sorted_partition_is_its_first_keys`, the second name refused its insert and reaching none of the first's rows through any query, resident, archived and after a restart; `step_keys_hands_a_colliding_key_only_its_own_rows`; and `undeclared_keys_are_named_as_their_rows_encode_them`, a name written alike from a key's values, its row and its archive for a string, a composite with an `Option` and a time, and every builder naming its keys |
| `order_runs.rs` | 0, one ignored | **new** with [O193](optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits), its own binary since it arms process-wide switches (`faults::hold_lazy_merges`, `faults::set_absorb_ratio`): `what_an_index_of_many_commits_costs`, ignored, a standalone node of two shards whose intent logs rotate at 16 KiB, a declared table loaded until each shard's order index has committed thousands of times, its runs sampled over the load and the first covering ordered page of 256 placement values read cold after a restart, a JSON line a run by shape and side, run by `shoal-spike-scan/results/o193/inproc.sh` |
| `piece_checks.rs` | 1 | **new** with [O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call): a get's load of a partition in pieces, each piece's check stretched by `faults::stretch_piece_checks`, leaves its shard answering a resident get between pieces, its longest wait under half the load's stretched total; a binary of its own, since the fault is process wide |
| `piece_merges.rs` | ~~2~~ 3 | up 1 with [O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot): `a_pass_counts_a_chain_it_folds`, an archive pass folding a fragment written over a record unread (`faults::blind_sorted_inserts`) into one record, its live rows the fold's, and moving the small partitions beside it with theirs; **new** with [O201](optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call): a get's merge of a partition in pieces under a line written over its archive unread (`faults::blind_sorted_inserts`), each piece's decode stretched by `faults::stretch_piece_decodes`, leaves its shard answering a resident get between pieces, its longest wait under half the merge's stretched total, and answers both an archived line and the resident one; and a piece that fails its check on such a merge read is refused to the get by name. A binary of its own, its two tests taking turns, since both faults are process wide |
| `fields_records.rs` | 4, one ignored | **new** with [F155](../features/listing-fields-apart.md): a merge's fields records where a listing reads them together, none beside small objects, and every get and stat reading the whole row; a pass giving records written before fields records theirs while a cut of their tablets reads as it did; a rehome carrying them; and a walk of fields alone handing out every entry a whole walk does from far fewer bytes, its rows never rows to commit. The ignored `what_a_listing_reads_an_entry` prints the bytes an entry each walk reads at 1, 16 and 64 KiB. Its tests take one lock, since `faults::hold_fields_records` is process wide |
| `scan_aggregates.rs` | ~~5, one ignored~~ ~~7, one ignored~~ ~~8, one ignored~~ ~~9, two ignored~~ ~~10, two ignored~~ ~~11, two ignored~~ ~~12, two ignored~~ ~~14, two ignored~~ 15, two ignored | up 1 with [O204](optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer): `a_counts_walk_is_sized_by_its_work`, about 2.1 MiB of sales in one tablet counted in one walk, resident and archived, and every term over them in a walk a mebibyte; 14 up 2 with [Resolved #479](resolved/aggregate-pages-read-on-to-their-work.md): `an_aggregates_page_reads_on_past_its_answer_bound`, about 2.1 MiB of sales in one tablet counted and folded in one page an executor, resident and archived, and `an_aggregate_reads_on_inside_a_partition_it_cut`, a sensor of about 2 MiB folded filtered and not, resident and archived, its page going on inside it from each cut, neither ending a page `AnswerBytes`; up 1 with [O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot): `a_count_of_archived_sorted_rows_reads_no_record`, a count of archived readings, some in pieces, reading no record and coming to a scan's rows, beside new readings and deletes and once they are merged, and O185's row's sorted count reading none since; up 1 with [O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job): `tablets_taken_ahead_take_what_their_page_kept`, a sum over archived sales whose tablets captured ahead of their walks take the records an earlier walk of their page read on, most of its partitions kept records, and a count of archived sales reading nothing on; **new** with [F156](../features/shard-aggregates.md): against a standalone node in process, a count equal to a scan of rows resident, archived after a restart, overlaid by writes since and over a sorted partition split across pages; every term's total equal to the client's own fold of every row, filtered and not, an `Option` field's empty rows left out and a float's NaN skipped by the least and greatest; a scan resumed from its checkpoint with its total kept beside it; a token of other terms refused `WrongSpec`; a count's split parts folding to the whole; and a limit or a body in partitions refused by the client before any page is sent. Since [O184](optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy), a count of resident sales and of small sorted partitions under deletes taking no encode step and coming to the rows a scan hands out, a sorted partition past `COUNT_ROWS` planned and counted once across pages, and after a restart rows read back, new rows over archived partitions and deletes of archived rows counted as a scan hands them out. Since [O185](optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows), a count of archived sales reading no record, before and after its deletes are merged, while a filter's count, a sum and a sorted table's count still read theirs. Since [O186](optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions), a count and a sum over one tablet of 12,000 small partitions, past a walk's 10,000, resident and archived, equal to a scan's rows and the client's own sum. Ignored: `what_an_aggregate_costs_beside_a_scan_of_rows`, a count, a sum and a filtered count timed beside a scan of rows, resident and archived (`SHOAL_AGGREGATE_DIR`), and since O184 a sorted table's count beside its rows, each way's encode steps and captures' own cpu, its shards placed by `SHOAL_AGGREGATE_EXCLUDE_CORES`, and since O185 each way's archive reads and map reads; and since O186 `what_a_count_of_small_partitions_costs`, a rows scan, a count and a sum of 400,000 small partitions packed into four tablets, resident and archived, each way's walks a run and why each ended. Since [O176](optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet) `an_aggregates_page_reads_its_spec_once`: a sum under a filter over sales spread across every tablet of a node of several shards reads its spec once a page, `specs_read` equal to the pages answered |
| `scan_groups.rs` | 7 | **new** with [F175](../features/grouped-aggregates.md): groups and their terms held to the test's own arithmetic resident, archived and filtered, every kind of key, pages past their groups continued, exact and estimated distinct counts, SHQL's rows, a resume and a split, and every refusal by name |
| `listings.rs` | ~~9~~ ~~10~~ ~~11, one ignored~~ 14, two ignored | up 3 with [O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job): a listing of fields records scattered over merge jobs listing every entry once with reading on held and on, in fewer reads with it on; a page's kept records going with it, the scan budget holding nothing once a listing ends whole, in small pages or given up; and a corrupt fields record read on past falling back to its whole record; and `what_a_scattered_listing_reads` ignored, the measurement of O191's in-process A/B; up 1 with [O190](optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page): a row each read since two restarts is listed as its fields, every row resident and under 1 KiB handed an entry, and the bytes test's third leg of rows read; up 1 with [Resolved #431](resolved/scanned-keys-held-to-their-page.md): a node keying a path wrongly has its listing refused, and the colliding paths a real collision of their keys; **new** with [F158](../features/bucket-listing-on-the-shard.md) and [F159](../features/client-listing.md): against a standalone node in process, a raw listing page answered in entries of live objects; every live object listed once by a client, none of its bytes carried, and colliding paths each listed; a listing refused without the bucket's `scan` grant, a generated table still refused by name, a listing resumed from its checkpoint and one of an undeclared bucket refused by name; and SHQL's `LIST` as text ([F160](../features/shql-list.md)). Ignored, `what_a_listing_costs_an_entry`, F158's measurement: entries a second resident as fields and whole, archived, and resident as archive bytes once read, as fields and shared whole, with the loop's step cpu ([O190](optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)) |
| `scan_copies.rs` | 1 | **new** with [O177](optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page), a binary of its own for its counting global allocator: a client reading 5,000 rows of two out of line strings in partitions allocates no more a row than one reading them in rows, and hands out the same rows; 4.01 against 2.01 a row on the tree before, 2.01 both after |
| `scan_loop_spec.rs` | 3 | **new** with [O188](optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond), a binary of its own since one row holds every shard's encode steps: a resident page whose loaded rows are held to its filter and built as its projection on the loop hands out what the same rows archived do, every row read counted; a row the loop drops hides its archived copy, copied nowhere and its archive unread; and a row rewritten after its page planned it is held as its step finds it |
| `scan_rows.rs` | 9 | **new to this table** with [Resolved #493](resolved/aggregate-pages-read-on-to-their-work.md): `a_filtered_page_cut_inside_a_partition_ends_by_its_bound`, a filtered page of a sorted table cut inside a document of 500 lines ending `AnswerBytes`, never `Deadline`. Its other eight are [F143](../features/scan-rows.md)'s pages in rows read by the client's reader, filtered, projected, refused and split across a sorted partition, [item 429](resolved/sub-walks-to-the-pages-bound.md)'s two reads on a tablet, and O176's spec read once a page |
| `scan_cpu.rs` | 0, ~~one~~ ~~two~~ ~~three~~ ~~four~~ ~~five~~ six ignored | **new** with [F157](../features/scan-cpu-by-part.md): `where_a_scans_cpu_lands`, the measurement [X42](../future-work/scans/scan-executors-priced.md) was read from, a standalone node in process with 200,000 rows read four ways resident and archived, each part of its pages by its own cpu a row beside every shard thread's time on its cpu, printed rather than judged; run on europa's Optane in release. Since [O173](optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it) its shards are placed by `SHOAL_SCAN_CPU_EXCLUDE_CORES` and each way prints its validated bytes a row. Since [O175](optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part) `what_a_body_in_partitions_costs` too, ignored: unsorted items one a partition, of a kibibyte and of 64 bytes, each scanned whole through the client in rows and in partitions, resident and archived, the shard thread's cpu a row its connection's writer's included, printed rather than judged. Since [O176](optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet) `what_a_spec_costs` too, ignored: 200,000 64 B items over every tablet of one shard, scanned whole in rows with no filter, one kind, that kind and 300 and 3,000 titles, and as a sum under the largest, the specs its node read and the shard thread's cpu a run, printed rather than judged; since [O207](optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row) also by 3, 30, 300 and 3,000 titles alone, each keeping the same three rows, by 10,000 kinds, and twenty gets of the first 10,000 items by 3 and by 3,000 titles Since [O177](optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page) `what_small_copies_cost` too, ignored: 200,000 one-row partitions of 64 B and of a kibibyte, resident, scanned whole in rows and in partitions at the default page and the largest, the shard thread's cpu and the client's, every other thread, by name (`body_run` reports both since), printed rather than judged Since [O188](optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond) `what_an_encode_step_costs` too, ignored: 200,000 unsorted items of 64 B and of a kibibyte and 200,000 sorted events a hundred a partition, resident, read in rows, filtered, projected and summed, each run's captures and encode steps apart, printed rather than judged; and the binary allocates with the allocator `SHOAL_SCAN_CPU_ALLOCATOR` names, the system's unless `mimalloc`; and since [O189](optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows) `what_a_merge_costs` too, ignored: unsorted items of 64 B and of a kibibyte at 200,000 rows and a kibibyte at 50,000, resident and then archived, read four ways, each run's pages' merges, wave readers and tasks apart with their polls, the shard thread's runs and user and system time, and the run's window on the monotonic clock, printed rather than judged |
| `read_faults.rs` | 0, one ignored | **new** with [O169](optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight): `what_a_paced_walks_reads_fault`, E4's million archived kibibyte partitions in sixteen hot tablets read four ways by nodes in process, each freeing its read buffers somewhere else (an in-process walk dropping its pages on the test's thread, a client's scan keeping no row, one in partitions, one in partitions on a one-shard node), with every thread's faults and the device's scan busy time a MiB beside the pace's waits, and under `SHOAL_READ_FAULTS_TRACE` every fault in `handle_mm_fault` counted by bpftrace, a pin apart from a touch; its binary picks its allocator at its first allocation, as `page_holds.rs`'s does. Printed rather than judged, and run by `shoal-spike-scan/results/o169-lab.sh` |
| `scan_edges.rs` | ~~3~~ ~~4~~ ~~7~~ ~~9~~ ~~12, one ignored~~ ~~13, two ignored~~ ~~17, three ignored~~ 19, three ignored | up 2 with [Resolved #481](resolved/fragment-row-held-once.md): `a_lone_row_in_a_fragment_past_half_the_budget_is_served`, a row past half the budget in a fragment served over an archive and under new rows, its peak held to its bytes and a lone row's room, and `a_fragment_of_many_rows_past_the_budget_is_refused_by_name`, a fragment of many rows still refused by name; `an_overlaid_row_past_half_the_budget_is_served` overlays again, its writes blind, as it had not since item 453; up 4 and one ignored with [Resolved #377](resolved/resident-row-held-once.md): `a_resident_row_past_half_the_budget_is_served`, `an_overlaid_row_past_half_the_budget_is_served`, `an_unsorted_resident_row_past_half_the_budget_is_served` and `a_resident_partition_past_half_the_budget_is_served`, rows past half a scan budget served and each page's peak held to its bytes and a step's or a record's room, and the measurement `what_a_lone_row_draws` ignored; O163's three refusal rows resized past the whole budget; up 1 and one ignored with [O168](optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made): `a_partition_with_a_fragment_over_it_is_held_about_once`, an archived partition of about 3 MiB with a fragment over its base, walked whole as a scan's page under a 5 MiB budget and served, its budget's peak within its bytes and one record's room, where it was refused needing 6,430,640 bytes; and `what_a_fragmented_partition_draws` (ignored), the page's peak draw against its bytes at 4, 16 and 64 MiB with a fragment and without, and X19's E2 case on four shards. Before it, up 3 and one ignored with [O163](optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused): `a_resident_partition_past_the_budget_is_refused_at_its_first_step`, a resident partition past the budget refused after one encode step an ask; `an_overlay_past_the_budget_is_refused_before_its_archive_is_read`, an overlay whose fold could never fit refused with its device's pace untouched; `a_resident_partition_the_budget_holds_is_served_whole`, the first piece's projection refusing nothing that fits; and the ignored `what_a_refusal_past_the_budget_costs`, X19's E2 in process, each refusal timed and the cell beside back-to-back asks, with a `Cell` table added to the schema for it. Up 2 with [F135](../features/scan-budget-floor.md): `a_row_past_a_one_shard_nodes_default_budget_is_handed_out`, a node's scan budget at least the largest row it admits, and `a_large_partitions_page_waits_its_turn`, the scan budget's waiting draws served in turn; item 374's row restated, its second page waiting its turn and served where it was shed, and every row naming a frame small enough that the floor stays under its budget. **New** with [Resolved #370](resolved/scan-partition-past-its-budget.md) and [#371](resolved/scan-page-over-dead-partitions.md), up 1 with [#374](resolved/scan-draws-held-and-waited.md), and up 3 with [F134](../features/walked-records-uncopied.md) and [#376](resolved/dead-archived-bytes-counted.md): `an_archived_partition_past_half_the_budget_is_handed_out_from_its_reads`, its page drawing its bytes once; `two_pages_of_partitions_the_budget_holds_once_each_read_at_once`; and `a_page_over_dead_partitions_ends_at_its_bound_whatever_its_budget`, a dead archived partition counting toward its page's bound under a budget that never ends it. Before them, `a_page_holds_no_read_while_it_waits_for_its_copy`, a page that finds no room for its partition's whole need shed before it reads anything, never holding its read while it waits for room for its copy: `a_partition_no_scan_budget_holds_is_refused_by_name`, a sorted partition past half a 2 MiB scan budget refused `ResponseTooLarge` by its key at once, archived and resident; `a_wave_reads_no_further_ahead_than_its_budget_holds`, two partitions each within the budget read ahead together and both handed out; and `a_page_over_dead_partitions_moves_its_cursor_within_its_draw`, a tablet of partitions every row of which was deleted walked whole in pages ended at their bound, nothing handed out. A standalone node in process, its own binary |
| `row_bound.rs` | ~~3, one ignored~~ 4, one ignored | up 1 with [Resolved #482](resolved/updates-judged-in-turn.md): `updates_of_one_row_in_flight_together_are_judged_in_turn`, sixteen updates of 700 KiB sent together, a head's and a tail's for each of four rows of each kind, every row taking exactly one and the other refused `RowTooLarge`, and every row served by a scan of its archive after a restart; **new** with [Resolved #378](resolved/update-row-bound.md): `an_update_past_the_row_bound_is_refused_by_name`, a standalone node's second update of 700 KiB under a frame of 1 MiB refused `RowTooLarge`, sorted and unsorted, and each row served by a scan of its archive after a restart; `a_conditional_update_past_the_bound_is_refused`, a conditional update whose condition holds refused by the bound; `a_clusters_update_is_bounded_only_past_its_wire`, a cluster of one applying an update past the bound at wire 24 and refusing one past it at 25, applying one that leaves an oversized row no larger, and keeping the refusals across a fold and a start; and `what_an_update_costs`, ignored, the judgment's timing |
| `scan_encodes.rs` | ~~6~~ ~~7~~ ~~8~~ ~~9~~ ~~11~~ ~~13~~ ~~14~~ ~~15~~ 16 | up 1 with [O212](optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice): a page's merge and reader polls held 2 ms off their cpu counted whole as their part's cpu by the wall, and not once a test asks for the thread's clock (`a_pages_polls_are_counted_by_their_wall_unless_asked`); up 1 with [item 471](known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)'s attribution: a page's merge's and a client scan's task's polls past 100 µs recorded by their parts while a test records them, and nothing while none does; up 1 with [Resolved #375](resolved/page-hold-was-a-shared-cpu.md): a page's merge and reader polls held past 100 µs counted in their part, a driver's in its own class; up 2 with [F137](../features/encode-steps-together.md): small planned partitions encoded several to a step, and a large one among them taken alone in pieces; up 1 with item 353's fix, a capture timed by its parts, and 1 with item 353's counts, a long step's faults counted by kind, which this row did not count; **new** with [F126](../features/encodes-in-steps.md): a planned partition encoded a step at a time, an evicted partition read from its archive at or after the boundary, and a swept overlay never bringing a deleted row back; up 2 with [F127](../features/folds-in-steps.md), a folded partition handed out in pieces and nothing a scan reads made resident; up 1 with [F128](../features/device-time-pace.md), no resident eviction pass begun by a scan; up 1 with [Resolved #347](resolved/encode-steps-by-rows.md), an encode step taking the rows its time holds; up 1 with [F130](../features/loop-steps-by-kind.md), a page's steps counted by kind with their own cpu, spun and slept; up 1 with [Resolved #350](resolved/encode-copy-deadline.md), an encode step ending once its copy has held the loop |
| `ordered_steps.rs` | 4, one ignored | **new to this table** with [Resolved #468](resolved/ordered-index-steps-by-their-cost.md), a binary of its own since its rows stretch an index step and a chunk's placement through process-wide faults, taking turns: `an_ordered_page_of_entries_is_counted_with_its_index_steps` and `an_index_steps_hold_is_timed_on_its_own_cpu`, an ordered page of entries' index steps counted in their class and timed on their own cpu ([Resolved #450](resolved/ordered-index-steps-counted.md)); `a_chunks_placement_is_a_step_of_its_own`, a chunk's placement a hold apart from the range read ([Resolved #455](resolved/ordered-chunks-placed-apart.md)); and up 1 with #468, `an_index_steps_entries_follow_what_a_key_has_cost`, a step's entries held to 50 µs at a key's cost fixed by `faults::fix_index_key_cost`, at least 16 and 256 when a key is cheap. Ignored: `what_an_index_step_costs`, the timing of an index step's cost a key and its holds, resident and after a restart, over as many runs as `SHOAL_ORDERED_LOG` makes |
| `resident_floor.rs` | ~~3~~ 4 | up 1 with [O159](optimizations.md#o159-a-compacted-segments-checkpoint-and-its-evictable-marking-hold-a-shards-loop-for-milliseconds), a compacted segment past a step marked whole, which reads a process wide count of the steps; **new** with [Resolved #338](resolved/resident-floor-reserve.md): a node in process moved past its floor (`faults::override_node_memory`, process wide, so a binary of its own) holding its rows to a reserve of an eighth of its budget, evicting nothing more while they stay under it and counting every check; a node its rows can bring under still evicting them as #149 has it; and a node whose floor fills its two mebibytes refused at ready, by name |
| `orphan_archives.rs` | 1 | **new** with [Resolved #340](resolved/orphan-archives-swept.md): the real archive pass stopped after its settle and before its unlinks (`faults::leave_archive_unlinks`, process wide, so a binary of its own), as a crash there leaves it, and the archive it left removed by the next start's sweep, counted on `ShoalPool::swept()`, every row reading back as last written, and a start after it removing nothing |
| `shed_page_logs.rs` | 1 | **new** with [Resolved #349](resolved/shed-pages-logged-quietly.md): a driver's walk over a loop of the test's own that sheds every page, as a shard's admission does, logging no error from the walk's module and one warning when it gives the page up; its subscriber counts events process wide, so a binary of its own |
| `missing_archive_pass.rs` | 1 | **new** with [Resolved #361](resolved/lost-archive-skipped.md): an archive pass meeting an archive whose file is gone skips it and deletes the dead archives it chose, the lost archive's row read `ArchiveMissing` by name and read again once its file is put back; a binary of its own, so the archives it hides are its alone |
| `dropped_client_logs.rs` | 1 | **new** with [Resolved #364](resolved/dropped-client-connects-quietly.md): a client dropped while its pool's replacements are held in their handshakes by a forwarder logs no ERROR for them, the client's ERRORs counted by a subscriber that is process wide, so a binary of its own |
| `aligned_records.rs` | 2 | **new** with [Resolved #228](resolved/aligned-records.md): rows whose `u128`s sit behind a pointer, one bundle a table, replayed from an intent log and loaded from an archive after a compaction |
| `conditional_writes.rs` | ~~9~~ ~~10~~ 13 | up 3 with [F174](../features/conditions-on-any-field.md): an update held to an update field, rows on disk, and a field of any kind;  up 1 with [O207](optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row): `a_condition_of_thousands_of_values_judges_its_row`, a condition of 3,000 versions judging its one row by the line search as one of a few does. **New** with [F68](../features/conditional-writes.md): conditional inserts, updates and deletes on all four table kinds, resident, on disk only and in a partly read sorted partition, refused by reason and across a restart |
| `filter_lookups.rs` | 3 | **new** with [O207](optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row): `a_filter_is_looked_up_only_past_its_cut_over` (a field's set holds a lookup only past its type's cut-over, never for a bool or an alias), `a_scan_of_thousands_of_titles_keeps_what_they_name` (a scan in rows and an aggregate under 3,000 titles and five kinds, and a scan under 3,000 values of an alias searched in a line, resident and archived) and `a_get_of_thousands_of_values_keeps_what_they_name` (sorted and unsorted gets, of one row too, and a sorted exists, resident and archived) |
| `persistent_unsorted_table.rs` | ~~20~~ ~~21~~ 24, one ignored | up 2 with [Resolved #365](resolved/projection-without-its-partition-key.md), a projection of a payload alone answering a get in its partitions' order across shards and out of an archive, run on their own (24 passing, one ignored); up 1 with [Resolved #435](resolved/replayed-intent-logs-compacted.md), a replayed inactive log surviving the next restart, whose child is the ignored one, which this row had missed; up 1 with [O74](optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench), archive passes that stop inside an archive at their budget, until it is emptied, and every row read back; up 1 with [Resolved #91, 107](resolved/compaction-retry.md), a compaction retried through an unreadable archive; insert; delete; update; delete and update when not resident; delete surviving eviction; insert after delete when not resident; zero limit; three multi-partition tests; three projection tests; and the unsorted twins of the unreadable-archive and missing-archive tests, because the two tables park and release blocked queries through different code |
| `ephemeral_sorted_table.rs` | 15 | the sorted read and write paths with no storage engine beneath them ([F9](../features/ephemeral-tables.md)): insert; `exists` true and false; delete; update; a limit; cross-shard row order; named sort-key selection; a range and its bounds; a range `exists`; an end-to-end SHQL range; a projection. Plus the three that are about the table rather than about sorted tables — that nothing is written to the storage directory, that nothing survives a restart, and that memory pressure evicts none of it |
| `ephemeral_unsorted_table.rs` | 12 | the same for the unsorted table, over a schema that also holds a persistent one and declares the ephemeral table **first** — which is what pins that a persistent table declared after an ephemeral one still gets its loader spawned, and therefore can still read a partition off disk |
| `tls.rs` | ~~8~~ 9 | up 1 with [F73](../features/bodies-across-frames.md), a bundle and an answer streamed both ways under the kernel's record layer; encryption against a running server ([F14](../features/encryption-in-transit.md)), every one of which skips without `modprobe tls`: that a query round trips over TLS at all; that a MiB response — about sixty four TLS records — comes back byte for byte and lands at the start of a buffer the client aligned; that SCRAM runs over TLS in that order and that TLS does not authenticate on its own; that a plaintext client is refused by an encrypted server and an encrypted client by a plaintext one; and that a client trusting an unrelated authority is refused, so the certificate is checked rather than merely presented |
| `kernel_faults.rs` | 0, one ignored | **new** with [F70](../features/storage-faults.md): a full disk and a lost device armed in process held to a real device behind device-mapper - the same mebibytes taken before `ENOSPC`, a rewrite let through, and `EIO` to a write, a sync and a direct read. Needs passwordless `sudo`, `losetup`, `dmsetup` and `mkfs.ext4`, and skips by name without them |
| `auth.rs` | 9 | authentication against a running server ([F12](../features/authentication.md)): that the right credentials connect **and can then query**, which is what catches an exchange that left a byte unread on the stream the relays are handed afterwards; that a wrong password and a user that does not exist are refused in the same variant carrying the same sentence; that a client with no credentials is turned away in the `HelloAck` rather than after an exchange; that credentials offered to a server which requires none are ignored rather than used, so adding them to a client cannot break it against every server that has not opted in; and four raw-socket tests — that the ack names the mechanism the server selected and names none when it requires none, that a bundle of queries sent instead of a proof is refused **and the shard keeps serving**, that an auth frame past the 4 KiB auth bound is refused inside the 64 MiB frame bound, and that a refusal is flagged in its header |
| `authorization.rs` | ~~6~~ 7 | **new** with [F77](../features/authorization.md), per-table authorization against a standalone server: a principal reading and writing exactly what it was granted, refused by name otherwise; a principal named nowhere refused everything and `*` granting every table; one bundle judged query by query with its refused write never applied; a server requiring no authentication holding nobody to its grants; a grant on a table nobody serves refusing the start; and a table's position matching `table_names`. And 1 with [Resolved #421](resolved/users-require-authentication.md): users named without requiring authentication refusing the start, where the node started and held a user granted one table to nothing |
| `errors.rs` | 3 | the error channel against a running server ([F11](../features/error-channel.md)): that a response too large for the frame bound a raw socket advertised comes back as an `Error` frame naming the query and both sizes rather than as a closed connection, that the *same* connection answers the next query normally afterwards — which is the whole of [Resolved #61](resolved/response-error-channel.md) — and that a get of a partition that was never written is still not a failure, which is the half of the distinction that did not change |
| `backpressure.rs` | ~~1~~ 2 | **new** with [Resolved #15](resolved/shard-mesh-admission.md): a query for a shard that fell behind is shed at once and by name, the rest answered, the held shard back afterwards, a shed query retried, the transport view counting what was turned away; up 1 with [the remainder](resolved/backlog-bounds.md): a raw connection that reads none of its answers stops being read, well short of the 64 MiB it writes, and every query it sent is answered once it reads |
| `table_backlog.rs` | 5 | **new** with [the remainder of item 15](resolved/backlog-bounds.md), on the `resident_reads.rs` harness - a shard's tables held so nothing sweeps them and no loader runs: a write past `max_pending_writes` is shed and never written in both tables, a read past `max_parked_queries` is shed before it parks or asks for a read in both, and a get that has parked on one partition is never shed at the next. All five failed with the bounds switched off |
| `hot_path_failures.rs` | 5 | **new** with [Resolved #16](resolved/hot-path-panics.md), on the `table_backlog.rs` harness: a write whose commit fails - a table built as a cluster node's, rows put in through `apply` - answered `StorageWrite` with the row still there and unchanged, for a delete, an update and an insert on each table; a read the loader cannot take answered `StorageRead` on each table; and a unicast `ServerMsg` refused a copy for a broadcast |
| `pool.rs` | ~~9~~ 10 | up 1 with [Resolved #303](resolved/dropped-client-dials-nothing.md), a dropped client dialling nothing, counted through a forwarder; up 1 with [Resolved #95](resolved/transport-view-every-shard.md): the transport view naming every shard in order, with no link on any of them; the pool and the builder against a running server ([F16](../features/client-builder.md)), and — new with [F36](../features/cluster-harness.md) — the pool's readiness handle: that a shard which cannot bind a held port is reported by `ready` as `ShardFailed`, naming the shard and the error, where `start` used to return `Ok` and a client reached the holder ([Resolved #58](resolved/pool-readiness.md)); and that a port of zero is resolved to one real port before any shard binds, reported by `ready` as the same address, and served on by a client: that a client the builder built answers a query at all, so the route every constructor now takes through it loses nothing; that a client given a dead endpoint ahead of a live one reaches the live one; that a client whose every endpoint is dead fails rather than reporting one that worked; that a pool held to two connections still answers eight concurrent sends, so the numbers reach `bb8` rather than being taken and dropped; and two that open no socket at all — an unsatisfiable pool and a builder with no endpoint are both refused by looking at the configuration rather than by failing to connect with it |
| `streamed_bodies.rs` | 9 | **new** with [F73](../features/bodies-across-frames.md): a bundle and an answer each longer than one frame round tripped; an answer past the client's body bound refused by name; long streams on the connections set apart; a small answer written between a long one's frames, on a raw socket; an unknown id, a gap, bytes past the end and a short `LAST` each ending one connection while another client is answered; a stream past the request bound refused by name with its connection kept; the ack granting streams only to a client that asked; and a data frame without the capability closing its connection |
| `framing.rs` | ~~6~~ 7 | up 1 with [Resolved #362](resolved/unreadable-bundle-ends-its-connection.md): a `Queries` frame whose body does not validate refused by name and its connection ended while every shard serves on; the framing against a running server ([F10](../features/framing-and-protocol-evolution.md)): four raw sockets sending a hostile length prefix, an unknown message type, a frame that only travels the other way, and a frame from a version that does not exist — each asserting both that its own connection closed **and that a healthy client beside it still answers**, which is the assertion the shard-killing panics used to fail. Plus the two handshake refusals a raw socket can provoke, checking that the reply is a `HelloAck` written in a header the client can read, with the refused flag set and the server's own fingerprint in the body |
| `handshake.rs` | 2 | two schemas in one binary, differing by one field: that a client built from one cannot open a connection to a server built from the other and gets both fingerprints back, and that a client built from the server's own schema connects to the very same server and can query it — the second being what stops the first passing against a check that refuses everybody |
| `fingerprint.rs` | ~~8~~ ~~15~~ 16 | up 1 with [Resolved #441](resolved/key-named-beside-its-identity.md): `a_declared_tables_fingerprint_is_frozen_at_its_layout_version`, a declared table's fingerprint pinned with `DECLARED_LAYOUT_VERSION` mixed in; up 1 with [F156](../features/shard-aggregates.md): `marking_a_field_to_aggregate_moves_no_fingerprint`, a table's fingerprint the same with a field marked `#[shoal(aggregate)]` and without; 14 before it, counted by F156's workspace run, this row having said eight since F39; that the compile-time schema fingerprint actually moves when a schema moves: a field added, a row's fields reordered, a projection declared on an otherwise identical table, and that a whole row and its own identity projection agree; up 1 with [F38](../features/inter-node-transport.md), the schema id being the fingerprint without the version, and 1 with [F39](../features/membership.md), the fixture schema's two table ids pinned as literals and unmoved by a reorder. No server, so all eight run instantly |
| `shql.rs` | ~~53~~ ~~54~~ 63 | up 2 with [Resolved #28](resolved/unknown-field-names-a-valid-one.md), an update field refused by its role in a `SELECT` and in a `SCAN` (the other seven were never counted here); up 1 with [Resolved #27](resolved/shql-quote-escape.md), a partition key holding an apostrophe bound through a doubled quote; SHQL parsing and binding against a real schema, including range binding and the role refusals, projection binding and its two refusals, plus completion suggestions |
| `storage_meta.rs` | ~~3~~ 7 | up 4 with [Resolved #46](resolved/unmarked-directory-refused.md), an unmarked directory and a wiped table root refused, a refused claim writing nothing, and a claim marking every root; up 1 with [Resolved #43](resolved/marker-every-root.md), a table under its own root marked and guarded; that a storage directory restarts under the shard count that wrote it, and ~~refuses a changed one~~ since [F47](../features/local-rehome.md) is rehomed under a changed one - two to three to one, every row read back each time and only the survivor's files left - end to end through a real server |
| `intent_log_batching.rs` | 2 | **new** with [F23](../features/self-sizing-staging-buffer.md): that a bundle of 128 rows wider than the staging buffer lands in at most a quarter as many writes — the reproduction for [O34](optimizations.md), which fails on the tree before the fix — and its control, that a `max_buffer_size` pinned to `buffer_size` gives back exactly one write per record. Both read the property off the intent log on disk by counting pad regions, rather than out of the writer, because what O34 is about is how many writes reached the device |
| `staged_flush.rs` | 1 | **new** with [Resolved #36](resolved/staged-tail-deadline.md): a write sent to a single shard whose queue is kept from draining (`ShoalPool::busy_shard`) is answered while the queue is still busy, where it used to wait for the queue to drain |
| `client_disconnect.rs` | ~~1~~ 2 | **new** with [F38](../features/inter-node-transport.md), holding [Resolved #94](resolved/disconnected-client-cleanup.md)'s test that a client leaving with answers owed does not end the shard; up 1 with [Resolved #32](resolved/client-gone-broadcast.md): eight closed connections let go by every shard, read through `ShardTransportView::clients` |
| `retry_outcome.rs` | 3 | **new** with [Resolved #125](resolved/retry-unknown-outcome.md), and starts no server: a scripted one answers each try of `exec_with` with the next code in a list, so an `OutcomeUnknown` followed by a refusal or a budget of sheds comes back `OutcomeUnknown`, and refusals alone stay refusals |
| `completion.rs` (`shoalctl`) | ~~34~~ ~~35~~ ~~36~~ 38 | up 2 with [a query's lines](../operations/shoalctl.md#editing-a-query), each drawn on a row of its own and an underline found on a later one; up 1 with [F173](../features/shql-conditions.md), an `IF` offered once it is begun; up 1 with [F172](../features/shql-writes.md), the fields each write is offered; the completion menu, key handling, query wrapping, and rendering, including the projection slot; and the error box, the underline under the part of a query that failed to parse, the cases where that underline is refused as misleading, and that an error never becomes part of the query it describes |
| `detail.rs` (`shoalctl`) | 13 | **new** with shoalctl's [row shown whole](../operations/shoalctl.md#a-row-shown-whole) (2026-12-23), drawn on a `TestBackend`: the pane following the cursor's row with each field's roles and type, a value of 64 KiB read to its last character, every expanded row a field a line, JSON, lists, a string's own lines and a struct laid out, a frame of 10,000 rows laying out those on screen, moves over fields and rows, a scan's next page asked for near its end, the view kept from one query to the next, and panes too small for it; and, over the stub node of `tests/films/mod.rs`, edits and deletes seen in both and the wheel |
| `drill.rs` (`shoalctl`) | ~~8~~ ~~9~~ ~~10~~ 11 | up 1 with a field's values counted by a `GROUP BY` whose histogram is up (2026-12-23), refused by name on a list; up 1 with a filter value's rows counted by a `SCAN COUNT(*)` (2026-12-23), and refused by name on any other field; up 1 with [Resolved #41](resolved/shql-composite-partition-key.md), a key of several fields named whole from any of them; **new** with [the queries a cell implies](../operations/shoalctl.md#from-a-value-to-a-query) (2026-12-23), a whole `App` over a listener that answers nothing: a filter value quoted and scanned for, a partition read by its key, the rows after a sort key with the `LIMIT` that ran, a declared order read on from, the overlay listing only what each role allows in both presets, what SHQL cannot name refused by name, and the tab it was asked from left as it was |
| `grid.rs` (`shoalctl`) | ~~11~~ 12 | up 1 with [F175](../features/grouped-aggregates.md): a total by group, a text `NULL` told from no value; the grid an answer's rows are drawn in, driven by its keys and drawn on a `TestBackend` with statements a schema binds: paging past the last row, a frame formatting only its own rows, the header and row numbers in view, each shape of selection, a row's key, each kind of answer, and a wide value cut |
| `query_task.rs` (`shoalctl`) | 4 | **new** with [Resolved #24](resolved/shoalctl-panic.md)'s second half (2026-12-22), a whole `App`'s event loop run on a `TestBackend` over a listener that holds what it is sent for a second and hangs up: the loop draws and takes keys while a query is held, an answer to a query since replaced is dropped, a query that does not parse ends the wait for the one before it, and a followed operation's record is read off the loop, once at a time |
| `cancel.rs` (`shoalctl`) | ~~6~~ 8 | up 2 with [F172](../features/shql-writes.md), a write cancelled saying it may still be applied, and one sent though its tab closed; **new** with the key that [cancels what a tab runs](../operations/shoalctl.md#what-a-tab-is-running) (2026-12-22), a whole `App` over a listener that grants cancels and scans, holds what it is sent and keeps each frame: a scan's pages in flight cancelled by their ids when it is cancelled, its tab closed or another query run; an aggregate's fold stopped, with no total shown; a `SELECT` cancelled on its node and its late answer dropped; the time a tab has run drawn with no key pressed; no tick sent an idle UI; and the key doing nothing where nothing runs |
| `task_panic.rs` (`shoalctl`) | 2 | **new** with the same, a binary of its own since a panic hook is process-wide: a panic in a query's task is its tab's error and does not restore the terminal, its report kept, and a panic on the UI's own task does restore it |
| `editor.rs` (`shoalctl`) | 10 | **new** with [a query's edits](../operations/shoalctl.md#editing-a-query) (2026-12-23), a whole `App` over the stub node of the edits, its editors shell scripts and its terminal one that writes down when it is given up and taken back: a query edited and taken back unrun, each way an editor fails leaving it, a previewed write forgotten by an edit and by an undo, a cluster tab's line, words moved over and deleted, every edit undone and done again, a suggestion undone, the arrows between lines and then queries, and a query of several lines run. **No test has a real terminal**, so that its keys reach the editor alone was seen by hand |
| `clipboard.rs` (`shoalctl`) | 8 | **new** with [copies to the clipboard](../operations/shoalctl.md#copying-to-the-clipboard) (2026-12-24), a whole `App` over the stub node of the edits, each copy decoded out of the OSC 52 its terminal is sent: a block as its values alone and one cell bare; sorted rows in the order drawn; films, and rows with a field of each kind of value, read back whole from their `INSERT`s; a selection past the limit refused with nothing sent, and sent once the setting allows it; a deleted row left out and staged edits said; a projection and a total refused as `INSERT`s; and each format from the menu and the palette, in both presets. **No test has a real terminal or tmux**: both were tried by hand |
| `watch.rs` (`shoalctl`) | 15 | **new** with [a watched query](../operations/shoalctl.md#watching-a-query) (2026-12-24), a whole `App` over the stub nodes of the edits and the exports, whose rows a test changes between two runs: a changed cell, a new row and a row gone marked, and no longer marked three runs on; a row waited for before it is there; a slow run never begun again until it ends; a staged edit and a selection never replaced, by a run already out either; the cursor kept on its row, sorted or not; a later failure said and the next run tried, and a first one ending the watch; each way to stop it, after which nothing is asked; the key, over a query box left as it is; a hidden tab; a scan held to a limit; and the statement parsed, refused and completed |
| `theme.rs` (`shoalctl`) | ~~21~~ 24 | up 3 with [the themes](../operations/shoalctl.md#themes) (2026-12-24): each theme come to in the list and drawn whole over rows, a copy of them, the log and the stats, with no cell in another theme's colour, and the last one back on `Esc`; five new screens, of the list, a light theme and no colour; and with no colour the cursor, a selection and the pane with the keys told by bold and reverse, no cell coloured. **Taken out in turn**, the settling of what is drawn in no colour, the modifiers and the going back each failed a test. One of the 120 screens changed, the list of keys, by its new line; **new** with the theme (2026-12-24), over the stub nodes of the edits, the exports, the buckets and the stats: 120 screens held to the files under `shoalctl/tests/screens/`, each line's text with the foreground, background and modifiers of each part, written before any colour moved and not since; and a theme changed while the UI runs, drawn whole at the next frame. **Each role was given another colour in turn**, and a screen failed for every one that is drawn but the bars of a watched total, which `scan_pages.rs` holds to their colour |
| `resume.rs` (`shoalctl`) | 12 | **new** with [a session resumed](../operations/shoalctl.md#resuming-a-session) (2026-12-24), a whole `App` over the stub node of the edits, its sessions in a directory of the test's: a session's tabs, panes and active tab back from the list after a restart, an `INSERT` among them, with the node asked nothing until `Enter`; one kept with no exit, readable by its owner alone; one named by the query open last; nothing kept of an untouched UI or where none is to be; one open elsewhere marked, not deleted and opened as a copy, each going on in its own file; one added to a UI in use, whose staged edit stays; the list searched, described, deleted on the second press and left; this session described and not deleted; the oldest let go of; one whose file somebody edited; and the list drawn at any size. **Taken out in turn**, the rule that nothing is run and the lock each failed their tests. A `kill -9` was tried by hand |
| `notices.rs` (`shoalctl`) | 14 | **new** with [notices](../operations/shoalctl.md#notices) (2026-12-24), a whole `App` over the stub nodes of the scans, the rows and the buckets: a scan ending out of sight raising a notice that names its tab, and one ending in any pane raising none; the key, a click and the palette each going to the tab, and showing it another way putting the notice away; a scan that waits for its reader told apart from one that ended; why a failure failed; nothing raised by what was stopped or by a watch's later runs; a notice fading, its mark staying and nothing drawn again after; three drawn at most, and none on a small screen; a cell that cannot be staged keeping the keys; and writes, an export, a download whose tab was closed and a cluster operation each raising one |
| `panes.rs` (`shoalctl`) | 11, one ignored | **new** with [results side by side](../operations/shoalctl.md#results-side-by-side) (2026-12-24), a whole `App` over the stub node of the edits, what is on each line read off its screen: a row in one result alone and a value that differs marked in both panes, unsorted and sorted, and in rows a field a line; every line holding the same key in both panes or a row in one alone, after moves, pages, the wheel and a sort, beside each other and stacked at unequal heights; a row a scan has not read marked as unknown until the scan ends, and one past the cap; a move that asks both scans for a page, and a page that asks neither; a held copy with none of the edits; what is not compared refused by name; each line of either pane clicked, empty ones too; and tabs, panes and the sidebar opened and closed around each other. The ignored one times a match of 10,000 rows |
| `mouse.rs` (`shoalctl`) | 21, one ignored | **new** with [the mouse](../operations/shoalctl.md#the-mouse) (2026-12-24), a whole `App` over the stub node of the edits, sent clicks at what is read off its screen: every cell on it gone to, scrolled down and right, as cells and a field a line; nothing reached through what covers the rows; the menu's actions by role, read-only and not, chosen by click and key; a double click, one on a cut cell too, and a click away from a cell half typed; the rows sorted, marked and put back; edits, deletes and a selection landing on their own rows after a sort; a later page, the cap, a running total and an edited row sorted in; an export's order; and a column dragged. The ignored one times a sort |
| `palette.rs` (`shoalctl`) | 10 | **new** with [the palette](../operations/shoalctl.md#the-palette) (2026-12-24), a whole `App` over a listener that answers nothing: every action listed with its keys from ~~seven~~ eight places, and each that can be done there leaving a UI as its keys leave another, a preset a test; opened by one key and closed with nothing lost; an action of the rows done from the query box and one of the box from the rows; one with nothing to be done to not done; a user's own keys, and none; a table scanned and a bucket browsed, as the sidebar opens them; a saved query run, previewed or refused; and one read late not moving the cursor |
| `saved.rs` (`shoalctl`) | 10 | **new** with [saved queries](../operations/shoalctl.md#saved-queries) (2026-12-23), a whole `App` over the stub node of the edits: one saved to the project offered to another user and one's own not, each way one is broken marked and never run, a read run where nothing is lost, a write only previewed, a replace and a delete each asking first, what is not saved, a file that cannot be read, both drawn at any size, what an edit keeps of a file, and four sessions writing one |
| `history.rs` (`shoalctl`) | 12, one ignored | **new** with [the query history](../operations/shoalctl.md#the-query-history) (2026-12-23), a whole `App` over the stub node of the edits: a query kept over a restart and one that did not parse not, each way one ends, a search by scattered letters that fills the box and runs nothing, its order, the search drawn at any size, the arrows' steps and what the menu keeps of them, a cluster tab without one, three sessions writing one file as it is shortened under them, the cap and a line cut short, a file for each inventory, and a directory that cannot be written. The ignored one times a search |
| `histogram.rs` (`shoalctl`) | 7 | **new** with [a column's histogram](../operations/shoalctl.md#a-columns-histogram) (2026-12-23): 10,000 rows' whole numbers and floats against a plain fold of the drawn edges, a value on an edge, the ends of 64 bits and of a float, NaN and infinities, a string's twenty most common and the rest, a selection's rows and a deleted one, one fold however many frames, a total by group weighed by its count, and the pane beside and under the rows, scrolled |
| `summary.rs` (`shoalctl`) | 7 | **new** with [a selected column's summary](../operations/shoalctl.md#a-selected-columns-summary) (2026-12-23): 10,000 rows' whole numbers and floats against a plain fold, a string's ends by its value and no sum, a sum past 64 bits, a NaN and an enum, and, drawn by a whole `App`, which rows it says it is of however its scan ended, a block by the cursor's column, one fold however many frames, and figures left out whole |
| `scan_pages.rs` (`shoalctl`) | ~~1~~ ~~2~~ ~~6~~ 8 | up 2 with [F175](../features/grouped-aggregates.md): a count by group drawing its largest and then every one, and one cancelled or refused keeping its groups; up 4 with [an aggregate's running total](../operations/shoalctl.md#an-aggregates-running-total) (2026-12-23), its node answering a page of a count when the test lets it: ten pages drawing ten totals and the last alone final, a cancelled and a refused count each keeping its last total, and a UI that is behind drawing the newest; **new** with [Resolved #502](resolved/a-pages-answer-timed-when-read.md) (2026-12-23), over a stub node that answers every page of a scan at once with no rows: a page that came during its reader's pause saying when it came; ~~1~~ 2 with [paging a scan](../operations/shoalctl.md#paging-a-scan), a tab counting every page its node read |
| `sidebar.rs` (`shoalctl`) | ~~9~~ 10 | up 1 with a table counted from any line of it (2026-12-23), and a bucket offered no count; **new** with shoalctl's [sidebar](../operations/shoalctl.md#the-schemas-sidebar) (2026-12-23), over a listener that answers nothing: tables and buckets listed and no generated table, each column's roles and type, a table opened by its `SCAN` and a bucket by its `LIST`, an order's scan written and not run, a tab in use left alone, the filter taking every character and its own names first, the sidebar shown, resized and hidden, the mouse, and a terminal with no room |
| `figures.rs` (`shoalctl`) | 6 | **new** with [what each table and bucket holds](../operations/shoalctl.md#what-each-table-and-bucket-holds) (2026-12-23), over stub nodes that answer the `Stats` read: each line's figures and the foot's, kept and marked when a read fails, no zero drawn of what is not counted yet, no name cut in a narrow sidebar, nothing asked while it is hidden, a silent node sent no second read, and the leader asked when the node reached does not lead ([Resolved #507](resolved/cluster-tab-leader-signed-in.md)). How a read is summed is three unit tests of `shoalctl/src/figures.rs` |
| `deletes.rs` (`shoalctl`) | 9 | **new** with shoalctl's [deletes](../operations/shoalctl.md#deleting-objects) (2026-12-23), over the same stub node: every path of a directory previewed before any is sent, an object already gone said to be, marks deleted once each, the tree dropping each as it is answered and a directory with its last, at most 64 at once and a cancel that waits for them, quitting that does not, one refused beside the others and a bucket that takes no write, a preview forgotten and a read-only session, and a directory read in part going whole |
| `uploads.rs` (`shoalctl`) | 15 | **new** with shoalctl's [uploads](../operations/shoalctl.md#uploading-objects) (2026-12-23), over the stub node, which now takes writes: an object that is there refused, replaced or skipped, a large one told by its bytes, a pasted path previewed and then sent, a paste typed where text is, a directory's paths kept, one too long refusing them all, a large file sent a chunk at a time, a cancel that waits for what it sent and then deletes, another writer's object left alone, a file changed since its preview refused, a bucket that takes no write, quitting and closing the last tab, a listing read beside an upload, and a read-only session |
| `downloads.rs` (`shoalctl`) | 10 | **new** with shoalctl's [downloads](../operations/shoalctl.md#downloading-objects) (2026-12-23), over the stub node of `tests/stub/mod.rs`, which `preview.rs` shares: an object streamed 4 MiB at a time and its file's checksum the object's ([Resolved #500](resolved/a-stale-range-of-an-open-object.md)), a cancelled one leaving no file, paths that would leave the target refused, a file that is there skipped, refused or replaced, bytes that do not match never kept, eight at once, marks kept across directories, where a target puts one object, a download outliving its tab, and ended ones cleared |
| `preview.rs` (`shoalctl`) | ~~8~~ 17 | up 9 with [images](../operations/shoalctl.md#images) (2026-12-23): one read whole and drawn, refused past either bound with 64 KiB asked for, shown as hex when broken, drawn again as its pane changes, never pieced together from two versions, cancelled, left out under a popup in sixel, written to again so kitty paints it, and a late answer pressing nothing; **new** with an object's [preview](../operations/shoalctl.md#previewing-an-object) (2026-12-23), a whole `App` over a stub node that answers object operations and keeps each: a gibibyte object read 64 KiB a key and not at all as the cursor moves, in both presets; JSON, text and hex as drawn, whole and cut by the bound; every attribute `stat` answers; an object that changed read again from its start; a refusal by name; a read cancelled, closed and replaced; and the pane beside the tree or under it, scrolled to its end |
| `buckets.rs` (`shoalctl`) | 8 | **new** with shoalctl's [bucket browser](../operations/shoalctl.md#browsing-a-bucket) (2026-12-23), a listing's pages posted as its task posts them: a directory's count and bytes before and after the listing ends, each column's order both ways in both presets, odd paths apart from one another, the cursor kept on its entry, a limited `LIST` still rows, a listing cut short saying so, a pause read on from, and the wheel |
| `rows.rs` (`shoalctl`) | 14 | **new** with shoalctl's [inserts and deletes](../operations/shoalctl.md#inserting-and-deleting-rows) (2026-12-23), over the stub node of `tests/films/mod.rs`, which `edits.rs` shares: a form that previews nothing until every field that is not optional holds a value of its type; a copy held by `IF NOT EXISTS`, and asking for what its row does not show; a selection's deletes, one a row by its whole key; a deleted row struck through, locked and copied back; a refused one saying why; and the form kept through a refusal and a cancel |
| `edits.rs` (`shoalctl`) | ~~11~~ 12 | up 1 with [F174](../features/conditions-on-any-field.md), a value that cannot be read back named as written over; **new** with a cell's [edits](../operations/shoalctl.md#editing-a-cell) (2026-12-23), over a listener that answers updates and gets: a key, filter or role-less cell locked by its role, a row that cannot be named refused, a value of the wrong type refused as it is typed, typed text taken as it is and null by its own key, three edits of two rows sent as two updates after one preview, the read back at `One` with the update's token, a refused row kept beside one that landed, a cancel that keeps what was sent, a read-only session, the query box held while edits are staged, and the plain preset's keys |
| `log.rs` (`shoalctl`) | 7 | **new** with the UI's [log](../operations/shoalctl.md#the-log) (2026-12-22): a connection a listener fails is an `ERROR` in the file with nothing of it on stdout or stderr, by a child of the test's own since a subscriber is process-wide; the log tab opened by its key, its newest line last, following until it is scrolled up; the earliest lines let go of; a line drawn with no event of the UI's; a full file put aside once by two sessions sharing it; a log with no file, and one turned off; and which events a level takes |
| `guard.rs` (`shoalctl`) | ~~5~~ ~~8~~ 9 | up 1 with [F173](../features/shql-conditions.md), a condition previewed with its write; up 3 with [F172](../features/shql-writes.md), a statement refused by a read-only session, previewed then sent, and never previewed when it does not bind; **new** with the UI's [guard on writes](../operations/shoalctl.md#a-session-that-may-not-write) (2026-12-22): every kind of write refused by a read-only session naming the setting, a write sent on the second entry of the one previewed and never one not shown, and, with a whole `App` over a listener that counts the admin requests it is sent, a preview `Esc` forgot previewed again, a read-only session's cluster tab sending no operation and still reading, and the badge, the status bar's rule and the results' border in the accent only where the session can write |
| `route.rs` (`shoalctl`) | 7 | **new** with [a query's cost and route](../operations/shoalctl.md#what-a-query-cost-and-where-it-went) (2026-12-24), a whole `App` over three stub nodes placed at a factor of two: a get's line and a write's with their bytes and time; the pane naming the tablet, copies and leader the topology gives each row as the cursor moves, with nothing sent; a scan's pages by member, as many as each stub was asked; `EXPLAIN` by the session's level and pin with no node asked a query, refused by name of a scan, a `SET` and a `SOURCE`, and in a script; and a standalone node's |
| `session.rs` (`shoalctl`) | 10 | **new** with [how a session reads](../operations/shoalctl.md#how-a-session-reads) (2026-12-24), a whole `App` over stub nodes that keep each query's options and every page: a level and a page size on the next get and scan and in the status bar, and nothing sent once they are lifted; a `SET` typed and not completed to `SELECT`; a wrong one changing nothing; a query held past its deadline refused by it and cancelled; a scan outliving its deadline while its pages come, a page past it cancelled while others come, and a reader's pause no part of it; a session pinned to one of three nodes asking no other, its scan refused; a standalone node with none to pin to; and a script's `SET` ending with it |
| `settings.rs` (`shoalctl`) | ~~3~~ ~~4~~ ~~5~~ ~~6~~ ~~8~~ ~~9~~ ~~10~~ 11 | up 1 with `theme`, a cluster's over the file's and one there is none of refused with those there are; up 1 with `sessions`, each of its two a cluster's over the file's; up 1 with `clipboard_limit`, a cluster's over the file's; up 2 with how a session reads, a cluster's over the file's and a wrong value refused by name; up 1 with `history`, a cluster's over the file's; up 1 with `log_level`, a cluster's over the file's; up 1 with `read_only` and `accent`, the setting that decided each named; **new** with the UI's [settings](../operations/shoalctl.md#settings) (2026-12-22): no file or no section is the default keymap, a cluster's entry laid over the file's for it alone, and an unknown key or a bad value refused naming it and the file, in an entry of a cluster not opened too |
| `exports.rs` (`shoalctl`) | 8 | **new** with [exports](../operations/shoalctl.md#exporting-rows) (2026-12-24), a whole `App` over a stub node that makes each page of a scan as it is asked: a scan written past the 10,000 rows its grid keeps, a `LIMIT` kept, an answer written as it is shown and read again once it is over ten minutes old, a total, a file that is there refused and then replaced, a cancel that stops the export and not the scan shown, neither a cancel nor a refusal leaving a file, a path naming its format, and an export outliving its tab |
| `script.rs` (`shoalctl`) | 9 | **new** with [scripts](../operations/shoalctl.md#running-a-script) (2026-12-24), over the stub nodes of `films/mod.rs` and `shelf/mod.rs`: a `SELECT` as CSV and an exit of 0, a file stopped at the statement that fails with its line and an exit of 1, and nothing sent of one that does not parse or in a read-only session, each by the test run again as the command; a scan written whole and one whose reader has gone; and a `SOURCE` that reads run at once, one that writes previewed and sent as it was previewed, its transcript followed, and a cancel of each |
| `imports.rs` (`shoalctl`) | 8 | **new** with [imports](../operations/shoalctl.md#importing-rows) (2026-12-24), over the stub node of `films/mod.rs`, which answers a bundle of inserts by index and fails those a test names: the statement read; a file with a column no field has refused by its line with nothing sent; rows refused as existing written to the refused file, which is then imported; a bad row refusing its file and skipped where that is asked; a shed row sent again, and one of unknown fate only where rows replace; the later of two rows of a key kept; the preview and a file changed since; and a cancel that says what had been sent |
| `exports_memory.rs` (`shoalctl`) | 1 | **new** with the same, a binary of its own since its allocator counts what the process holds: 100,000 rows written to NDJSON, each once, holding at most 4 MB more than 10,000 do |
| `keymap.rs` (`shoalctl`) | ~~12~~ ~~13~~ ~~14~~ 15 | up 1 with the plain preset's key for an [export](../operations/shoalctl.md#exporting-rows); up 1 with the keys that go to [either end of the rows](../operations/shoalctl.md#keys) and a screen at a time; up 1 with the [settings](../operations/shoalctl.md#settings), a later layer of keys laid over an earlier one's; **new** with the [keymap](../operations/shoalctl.md#keys) (2026-12-22), a whole `App` sent a terminal's events over a listener that answers only the handshake: every key handled before it reaching its action, no other source naming a key, every action named, described and bound in both presets, a user's keys laid over a preset's, a conflict and a key that cannot be bound each refused by name, `Esc` taking back one thing at a time, a preview sent or forgotten from the query box, `g n` and `g p`, and every key the overlay lists doing what it says; and two for [Resolved #497](resolved/closing-the-first-tab.md) |
| `wizard.rs` (`shoalctl`) | 2 | the inventory wizard ([F53](../features/inventory-wizard.md)): the review page drawn on a `TestBackend` showing every node's resolved resources and directories with their source, every page drawn at 200×50 and 80×24, and a saved file that `Inventory::load` accepts and that equals what was built |
| `lib.rs` (`shoal`) | 0 | ~~the bencher's percentile and summary statistics; baseline file handling…~~ `shoal` is a facade with no code of its own since [F8](../features/purpose-built-workloads.md), so it has nothing to unit test. See the note above for where the eleven went |
| `lib.rs` (`shoal-bench`) | 416 | the benchmark runner ([F7](../features/bench-runner.md)): artifact parsing; the registry and its `cargo test` style filtering, including that a partial selection becomes an anchored alternation criterion cannot mis-match; the noise band, including that the tier comes from the baseline so a change cannot pick the band that judges it; the macro layer's interval comparison; the staleness verdict matrix, including that a source digest can only narrow a verdict and never promote one to fresh; the capture plan, including that the uninstrumented rebuild is not inside a phase that a failure could truncate; the wipe guard; the six charts, including that no colour escapes the themed palette and no coordinate comes out `NaN`; and the hand-rolled date conversion over a whole 400-year Gregorian cycle. Since [F8](../features/purpose-built-workloads.md) also the workloads: that the declared id list cannot drift from the registered workloads, that two workloads cannot share a storage directory, that a seed is reproducible and its named streams independent, that each control-and-null pair differs in residency and nothing else, that the fanout curve names distinct partitions and pins its shard count, that each workload's median is picked from its own runs, and that a workload present on only one side of a comparison is named rather than dropped. Since [F9](../features/ephemeral-tables.md) also that each ephemeral workload and the persistent one it is a control for have plans that agree field for field — the gap between the pair is reported as the storage layer, so any other difference between them would be read as storage — and that no ephemeral workload asks to be restarted after seeding, which would measure an empty table. Since [F13](../features/transport-workloads.md) also the transport pair: that every mode is minted at both row widths, that the two sizes of one mode differ in the row and in nothing else, that a seed bundle fits inside the frame bound and never comes out empty, that the large arm's outstanding responses stay bounded in bytes rather than in queries, and that only the single-send mode reports a service time. Since [F14](../features/encryption-in-transit.md) also the encryption sweeps: that every point of both is minted once, that a TLS arm differs from its plaintext twin in the wire and in nothing else, that each sweep varies one thing rather than two at once, that the byte budget keeps the widest arm within an order of the narrowest, that no arm seeds past the memory limit the benchmark config sets, and — on the chart that pairs them — that a pair is joined on its recorded facts rather than its name, that an arm without a twin is dropped, that overlapping runs are never called a result however far apart the medians sit, and that the depth and client sweeps cannot pair with each other despite having identical facts at their first point |
| `explore_index.rs` (`shoal-bench`) | 19 | **new** with [F29](../features/benchmark-explorer.md): that the real corpus projects into the explorer's index and projects the same bytes twice; that every workload in it is explained by a family; that the four mandatory blocks cross unchanged; that a measurement nobody took is absent rather than zero; that the measurement vector is sorted for the binary search that reads it, which would otherwise fail to find rows that are there rather than fail loudly; that the explorer's mirror of `Layer` still agrees with the real one; that the five duplicated formatters agree over every branch; and that `shoal-bench` still enters `shoal-top` with `default-features = false`, which is what keeps an egui tree out of the runner. [F30](../features/plot-axis-units.md) added the last two: that each of the explorer's two presets selects exactly the arms the generated page it reproduces selects, and draws them as one curve per table rather than one line through all four. [F31](../features/metric-availability.md) added four more, all against the corpus: that no workload is offered a metric it carries no value for — the reproduction for [Resolved 83](resolved/default-metric-half-the-corpus-cannot-answer.md), which reported 88 of them against the unfixed tree; that every metric the control would offer for a workload has a measurement behind it; that an intersection over two arms recording different things narrows to what both carry and stays non-empty; and that each preset's own arms can answer the preset's own metric, which is the chart the explorer opens on. [F32](../features/chart-line-identity.md) added one, and strengthened the two preset tests: the added one is the corpus half of [Resolved 84](resolved/identical-facts-one-line.md) — that the two keyed gets still record identical scale facts, and that the chart draws them as two lines named by their identifiers rather than as one line through both — and the preset tests now also assert that each table is drawn in the colour its own slot in `TABLE_ORDER` reserves, and that a chart of one curve per table carries no markers. [F33](../features/chart-readout.md) added two, and both carry a non-vacuity assertion because both are properties of the corpus rather than of a function: that a capture carrying no macro layer answers no macro metric — and that no capture is flagged as answering one without a measurement behind it, which is what stops the greying passing on a corpus that projected nothing — and that a selection only ever *narrows* what a capture answers, with a count that fails if no selection narrows anything. [F36](../features/cluster-harness.md) added one: that every field of `ScaleFacts`, `ConfFacts` and `ClusterFacts` reaches the explorer's copy, by serializing each with every optional field set and comparing key sets — which is how `trace_level` and `trace_remote` were found to have been dropped since [F34](../features/benchmark-tracing.md) |
| `lib.rs` (`shoal-top`) | 49 | the explorer's series construction: that a capture which never measured a workload contributes a hole rather than a point; that a sweep is ordered by its key rather than by the order the boxes were ticked; that a newer index is refused and an older one read; that two captures taken in different places are reported as such, naming the field; and that the newest capture *with a macro layer* is what a macro view opens on — the four most recent captures in the corpus have no macro layer, so this is the live case rather than a hypothetical. [F30](../features/plot-axis-units.md) added ten over what may share a chart and how a legitimate selection is split into curves: that a smoke arm, a per-batch percentile and a mean row width each stay off an axis they cannot be read on, and that a rate is *not* split by the stamping mode, which is the over-refusal on the other side of the same rule; that the row count does not split a width sweep, which is what stops a fact the workload derives from the axis re-entering the curve key; that the first ticked workload decides the units; that a curve is named by what separates it and nothing else; and that two captures of one curve share a hue and differ in the dash. The dark theme added five in `theme.rs`, the first here to touch a drawing module: that `install` leaves the preference on `Dark` rather than on egui's `System` default; that both themes are registered and hold different grounds, so the switch has somewhere to go in either direction; that the two series arrays are the same length, which is what stops a curve changing hue rather than shade when the reader flips it; that neither array hands out one colour for two series; and that the dash cycle keeps its period of three and its solid first arm, which is the other half of hue-and-dash. [F31](../features/metric-availability.md) added five over which metrics may be chosen at all: that a measurement carrying no value for a metric has no units on that axis, and the same for an operation a workload never recorded — the two halves of [Resolved 83](resolved/default-metric-half-the-corpus-cannot-answer.md); that the offered list is the **intersection** of what the ticked workloads answer rather than the union, which is what stops half a selection being drawn as curves that are not there; that an empty selection offers the whole corpus rather than the empty set, without which there would be no metric to choose and therefore nothing to tick; and that the list stays a subsequence of the corpus order, so entries do not move under the cursor as boxes are ticked. They needed the fixture extended for the first time since F30, with an arm that counted no queries and an arm that recorded a `write` where every other one records a `read`. [F32](../features/chart-line-identity.md) added thirteen and moved the fixture's table kinds to the corpus's own spellings, because `index::TABLE_ORDER` reserves a colour for each of those four **by name** and a fixture using short ones would have been testing the unrecorded-kind path throughout. Six are in `index.rs`: two are the reproduction for [Resolved 84](resolved/identical-facts-one-line.md) — that two workloads the recorded facts cannot tell apart are two lines, and that each is named by the identifier that separates them — and four are over the colour rule, including that a named table holds its slot whether or not the chart draws it, which is what stops the colours shuffling as unrelated arms are ticked. Two are in `theme.rs`, over the marker cycle and over the rule that no marker in it may be the circle a lone measurement is already drawn with. Three are the first in `plot.rs`, over `stroke_of`, which is the one place the split of dash and marker is written for both axes. The last two are the first in `app.rs`, over `Framing` — the mechanism that stands in for a reproduction of [Resolved 85](resolved/chart-framed-for-the-last-selection.md), which is a stale zoom on a canvas this machine cannot draw. [F33](../features/chart-readout.md) added ten. Six are the first in `readout.rs`, which is written as pure functions with the drawing at the end so that they can exist: that a bar group and a line sit at different positions for one key, that a logarithmic axis places a column at its logarithm and refuses a key that has none, that the pointer reads the column it is nearest, that every drawn line is a row — largest first, absent last, and absent as `None` rather than `0.0` — that a column is headed the way its tick is, and, holding [Resolved 86](resolved/hover-label-reads-in-decades.md), the label the unfixed tree drew beside the readout that replaces it. One more is in `plot.rs`, asserting that a caption sits where the readout reads, which is the only thing keeping `key_ticks` and `columns` from becoming two definitions of one position. The last three are in `index.rs`, over `captures_answering`: that a capture answers a metric something in it carries, that the question narrows to what is ticked, and that holding the measurement is not the same as holding the number |
| `committed_artifacts.rs` (`shoal-bench`) | 13 | that every artifact committed under `docs/perf/` still parses, that the frozen and trailing baselines differ by exactly the 24 `maybe_loaded` ids, that every pre-[F8](../features/purpose-built-workloads.md) macro capture still lifts to the single `macro/tmdb` workload with what it recorded intact, and that a field added to the version 1 shape fails a test naming it rather than being silently dropped. The drift alarm now applies to version 1 only: version 2 is written by the workloads in this crate out of these very structs, so there is no mirror left to drift. [F36](../features/cluster-harness.md) added two: that every committed capture still parses with no cluster record and every workload in `docs/perf/ports.json` still gets its frozen port from `port_for`, with any id absent from the map sitting after every id in it; and that a single-node capture spells no `cluster` key at all |
| `acceptance_tables.rs` (`shoal-bench`) | ~~1~~ ~~3~~ ~~4~~ 5 | up 1 with [Resolved #360](resolved/lab-exit-rows.md), a lab exit's row held to the page that records its run; up 1 with [F122](../features/scan-oracle.md), the scans plan's tables held to the check, each table's gate read from its header; up 2 with [F78](../features/object-harness.md): one parser over a chapter now reads `docs/src/object-storage/` too, `object_acceptance_tables_name_real_tests_and_valid_gates` holding its 108 rows to M11 to M21 with names unique across both parts, and a test of the parser's struck names and whole-number match; **new** with [F36](../features/cluster-harness.md): the acceptance tables of every page under `docs/src/distributed/` parsed line by line — names unique across the chapter, every milestone one that has a section on the milestones page, that section naming the chapter each test comes from, and every test of a milestone marked delivered existing as a `fn` somewhere in the workspace. It is the check [C11](../distributed/testing.md#the-acceptance-table) promised instead of a hand-copied list |
| `protocol_model.rs` (`shoal-model`) | 4 | **new** with [F36](../features/cluster-harness.md), described in the per-binary table above |
| `stripe_model.rs` (`shoal-model`) | ~~7~~ ~~8~~ ~~12~~ 13 | up 1 with [F96](../features/chunk-file-classes.md), writes staged whole, half of them by their op; up 2 with [F92](../features/reclamation-and-device-lifecycle.md), M20's rules holding and each moved breaking a clause, and 2 with M16 before them; **new** with [X1](../object-storage/stripe-model.md), up 1 when the contract was agreed, described in the per-binary table above |
| `byte_ledger.rs` (`shoal-model`) | 6 | **new** with [F78](../features/object-harness.md): S16's byte ledger over hand-written histories, described in the per-binary table above |
| `partition_keys.rs` | ~~1~~ 2 | **new** with [F37](../features/node-identity-control-plane.md), for [Resolved #65](resolved/gxhash-pin.md): eight keys of two shapes, through the real derive, each pinned to the `u64` and the tablet gxhash 2.3.1 gave it on the unfixed tree. It starts no server; a hash is pure CPU over plain data. ~~A composite key was meant to be the third shape and does not compile (item 92)~~ Since [Resolved #92, #198](resolved/composite-partition-key.md) eight more of two composite shapes, a string and an integer and three integers, printed by the fixed tree; and `composite_keys_hash_field_by_field`, a row and its key's values held to a hasher fed each field in order |
| `composite_partition_keys.rs` | ~~5~~ 6 | up 1 with [Resolved #41](resolved/shql-composite-partition-key.md), a `SELECT` of a composite key answering as the typed get of the same keys does; **new** with [Resolved #92, #198](resolved/composite-partition-key.md): insert, a multi-key get, exists, update, a refused `if_absent` and delete on a composite key, on all four table kinds, with a reversed key and a key differing in one field kept apart; and persistent rows found by their composite key after two restarts |
| `cluster_fixture.rs` | ~~106~~ ~~109~~ ~~114~~ ~~115~~ ~~116~~ ~~117~~ ~~118~~ ~~119~~ ~~126~~ ~~129~~ ~~130~~ ~~137~~ ~~139~~ ~~141~~ ~~145~~ ~~146~~ ~~147~~ ~~148~~ ~~157~~ ~~159~~ ~~160~~ ~~166~~ ~~169~~ ~~175~~ ~~195~~ ~~208~~ ~~212~~ ~~219~~ ~~225~~ ~~226~~ ~~227~~ ~~228~~ ~~242~~ ~~243~~ ~~244~~ ~~246~~ ~~247~~ ~~248~~ ~~249~~ ~~250~~ ~~252~~ ~~253~~ ~~254~~ ~~259~~ ~~260~~ ~~261~~ ~~267~~ ~~268~~ ~~269~~ ~~270~~ ~~273~~ ~~274~~ ~~275~~ ~~276~~ ~~280~~ ~~281~~ ~~282~~ ~~283~~ ~~284~~ ~~286, two ignored,~~ ~~290, two ignored,~~ ~~291, two ignored,~~ ~~295, two ignored,~~ ~~299, two ignored,~~ ~~300, two ignored,~~ ~~302, two ignored,~~ ~~307, two ignored,~~ ~~313, two ignored,~~ ~~314, two ignored,~~ ~~317, two ignored~~ ~~320, two ignored~~ ~~326, two ignored,~~ ~~328, two ignored,~~ ~~329, two ignored~~ ~~332~~ ~~333~~ ~~334~~ ~~335~~ ~~336~~ ~~337~~ ~~338, two ignored~~ ~~339~~ ~~340, two ignored~~ ~~341~~ 343, two ignored, up 1 with [a query's cost and route](../operations/shoalctl.md#what-a-query-cost-and-where-it-went) (2026-12-24) (`a_route_names_the_member_that_answers`); up 1 with [how a session reads](../operations/shoalctl.md#how-a-session-reads) (`a_client_pinned_from_another_is_answered_by_that_member`); 341 up 1 with [F175](../features/grouped-aggregates.md), one below wire 29 refused; up 1 with [Resolved #507](resolved/cluster-tab-leader-signed-in.md) (2026-12-23) (`a_followers_client_reads_the_leaders_figures_signed_in`); 339 up 1 with [F174](../features/conditions-on-any-field.md) (`held_write_refused_below_wire_28`); up 1 with [Resolved #478](resolved/cluster-requires-authentication.md) (`a_member_requiring_no_authentication_is_refused_by_name`); 337 with [Resolved #475](resolved/restarted-member-judged-by-its-last-run.md) (`a_restarted_member_is_not_called_down_for_its_last_runs_silence`); 336 with [O200](optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step) (`a_segment_handed_in_steps_reaches_its_compactors_whole`); 335 with [O199](optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop) (`a_replication_view_holds_each_shards_own_groups`); 334 with [Resolved #469](resolved/stalled-copies-asked-in-turn.md) (`stalled_copies_of_two_groups_one_node_leads_are_repaired_together`); 333 with [Resolved #459](resolved/unreported-member-never-judged.md) (`a_member_that_never_reported_is_called_down`); 332 with [Resolved #453](resolved/key-named-for-every-table.md) (`an_undeclared_tables_copies_refuse_a_colliding_key_at_apply`, `below_wire_26_writes_log_plain_and_reads_hold_to_names`, `a_forward_crosses_only_between_named_builds`); 329 with [item 432](known-issues.md#432-a-fixture-clusters-initialization-under-load-finds-no-control-leader-for-fifteen-seconds-both-voters-reachable)'s `an_initialization_without_a_leader_names_every_nodes_control_metrics` (every control lane cut for good under a follower's initialization: its refusal names how its proposal's search ended and each try, and carries every node's control metrics), counted by I432's workspace run (2026-12-06); 328, two ignored, with [Resolved #378](resolved/update-row-bound.md)'s two (`an_update_past_the_row_bound_is_refused_on_every_copy`, a second field of 6 MiB refused on every copy of three at a frame of 9 MiB, and `a_member_naming_another_frame_is_refused_its_links`, a member started again at twice the frame keeping no link until it names the cluster's again), counted by its workspace run of 2026-12-04 (325 passing, item 459's two rows and item 466's snapshot row failing, all three passing alone after); 326, two ignored, with [Resolved #363](resolved/lost-archive-repaired.md)'s two (a follower that lost an archive quarantined by the read that meets it and repaired from its peers, and a leader quarantined by an archive pass alone that hands its lead on and is repaired), counted by its workspace run of 2026-11-28 (325 passing, `removal_grace_survives_control_leader_restart` failing as item 459 has it); 324, two ignored, counted by M27's workspace run (2026-11-22, ws30), with M27's six: a declared table's copies keeping their indexes at apply, a collision and its repeat refused on every copy (F164, Resolved #436), the index carried by an install, a drop and a scrub (F165), an ordered scan of a cluster at `Quorum` and at `One` resumed on a fresh client, refused before wire 22, and riding out a copy killed under it and a move of its tablet (F167); 320, two ignored, counted by M26's workspace run (2026-11-18), up 3 with M26: a `Quorum` listing seeing every put and no delete acknowledged before it began, a cluster answering no listing before wire 21 is activated, and a listing surviving a copy killed under its page; 317, two ignored, counted by its `--list` (2026-11-17), up 3 with [F156](../features/shard-aggregates.md): an aggregate counting every note once across a cluster, one surviving a copy killed under its page, held to the oracle, and aggregates answered only once wire 20 is activated; 314, two ignored, up 1 with [F155](../features/listing-fields-apart.md), `fields_records_follow_wire_19`; 313, two ignored, counted by its `--list` (2026-11-15): up 1 with M25's scan through a rebalance onto a spare, held to the oracle; 312 up 5 with M25's failure rows, a scan through a copy killed under its page, a move of its tablets, a copy behind its floor, a move's learner and a resume on a fresh client, each held to the oracle; 307 up 5 with [F153](../features/cluster-scan-driver.md), the client's driver over a cluster: every tablet once from followers spread over the members, one barrier a group at `Quorum`, a session token its group's floor, no uncommitted write at `One`, and a scan's level resolved once at its start; 302 up 2 with [Resolved #405](resolved/scan-waits-shared.md) and [#406](resolved/scan-barrier-apply-bounded.md), one principal's waits never taking every waiting place and a barrier's apply bounded; 300 up 1 with [Resolved #393](resolved/learner-copy-get.md), a get at `One` never read from a learner's copy; 299 up 4 with [F152](../features/cluster-scan-pages.md), a cluster's page refused below its wire version and answered past it, a learner's copy refused, a floor waited for briefly, and a failed barrier refusing its group alone; 295 up 2 with [F151](../features/scan-wire-version.md), `scan_is_grantable_only_after_activation` and [Resolved #404](resolved/seeded-scan-grants.md)'s `a_bootstraps_seeded_grants_hold_no_scan_before_activation`, the rest since ws18 not followed here; 291 counted by ws18 (2026-11-08), up 1 with [F138](../features/wal-segments-written-ahead.md), every acknowledged write surviving a kill on directly written WALs in each mode; 290 counted by ws17, up 1 with O150, a plain insert over a corrupt record merging without reading it, and the rest this count finding the row behind; up 1 with [F127](../features/folds-in-steps.md), an install under a page refusing it, and 1 with [F123](../features/walk-and-scan-counters.md), a node's walk pages counted by class; 284 up 1 with [F122](../features/scan-oracle.md), a scan beside writes held to the scan oracle; 283 up 1 with [F117](../features/scan-class.md), a scan page reporting the boundary of its capture; 282 up 1 with [Resolved #337](resolved/initialization-rides-out-an-election.md), an initialization riding out a moment with no control leader; 281 up 1 with [Resolved #336](resolved/restore-drives-fenced.md), a restore riding out a drive behind its record; 280 up 3 with [Resolved #250, the rest](resolved/empty-groups-move-without-a-slot.md), an empty group's move with no slot at r3 and 2+1 and a put held across one, and 1 with [Resolved #333](resolved/removed-device-serves-nothing.md), a removed device's slices released without a word; 276 up 1 with [Resolved #331](resolved/plan-move-lost-to-the-version.md), a plan's move that loses every try staying pending; 275 up 1 with [Resolved #330](resolved/scrub-refused-for-now.md), a scrub refused for now judging its group again; 274 up 1 with [item 142's hold](resolved/an-election-arranged-not-timed.md), a held copy staying held; 273 up 3 with [Resolved #328](resolved/clusters-beside-each-other.md), the allocator among live clusters; 270 up 1 with [Resolved #289](resolved/a-raced-hop-is-unknown-by-name.md), a hop written before its leader died; 269 up 1 with [Resolved #284](resolved/a-burst-starves-its-replication.md), a burst on a leader leaving its hops answered; 268 up 1 with [Resolved #281](resolved/move-waits-for-its-arrival.md); 267 counted by `--list`: up 4 with [the rest of Resolved #322](resolved/backup-outcome-record.md), which this row had not followed, and 2 with [Resolved #297](resolved/restore-rides-out-a-moment.md) and [#327](resolved/restore-figures-kept.md); 261 up 1 with [Resolved #315](resolved/archive-coverage.md) and 1 with [Resolved #322](resolved/archive-refusals-retried.md) |  up 3 with wave three's window: [F108](../features/object-work-in-flight.md)'s work in flight read while held, [Resolved #310](resolved/peer-connections-keepalive.md)'s every lane and client connection kept alive, and [F112](../features/object-congestion.md)'s object lanes under the named congestion control; re-measured at 256 before it by `--list`, Resolved #304's having been added without this row being moved; up 1 with [F106](../features/lane-copies.md), `an_object_crosses_its_lanes_under_ktls`; up 1 with [F99](../features/strong-read-rounds.md), a strong read's round counted by its parts: barriers where the reads waited, and two appends sent and answered a round; up 1 with [F97](../features/disk-reads-by-queue.md), reads from copies on disks spread by their queues; up 1 with [F96](../features/chunk-file-classes.md), a short stripe's files their class once wire 16 is activated; up 2 with [Resolved #266](resolved/narrowed-scrub-widens.md), a whole scrub request never narrowed and a narrowed pass's schedule; up 1 with [Resolved #262](resolved/behind-asked-of-holders-first.md), racing writers never refused `Behind`; up 1 with [Resolved #261](resolved/archive-driven-once.md), a restore that never puts over a client's write; up 3 with [Resolved #260, 273](resolved/checkpoint-in-segment-order.md): a crash beside an unmerged segment, a cut in its window, and a merge tried again; re-measured at 239 before it by `--list`, F93's nine and two others having been added without this row being moved; up 1 with [Resolved #253](resolved/put-left-on-moved-holder.md)'s refused put, nothing left where a group moved from; up 1 with [Resolved #253](resolved/put-left-on-moved-holder.md)'s sweep, a late chunk on a slice its group left swept; up 1 with [Resolved #253](resolved/put-left-on-moved-holder.md), a put through a stale placement leaving nothing on a drained device; up 6 with [F92](../features/reclamation-and-device-lifecycle.md): S10's two reclamation rows, S11's unexplained chunk, S14's drain and removal, and a device drained past its checksum threshold; up 7 with [F90](../features/erasure-coded-pools.md), S8's round trip and degraded read, S9's acknowledgement, S11's parity check, a rebuild and a move by decode, and every crash point of a delta write; up 4 with [F89](../features/scrub-and-repair.md), S11's flipped bit, corrupt source, stale-not-corrupt and cursor rows; up 9 with [F88](../features/recovery-and-moves.md), S10's six recovery rows, S5's two, and an operator's failed device; 199 after [F87](../features/tablet-walk.md)'s four, which this row had not counted; up 20 with [F86](../features/replicated-pools.md), M15's acceptance rows - S7's nine, S9's four, S13's stalled lane, S4's refusal, S5's pool map, S18's two and S3's metadata cost - and a striped round trip across nodes, all on clusters of the second schema, `ObjectDb`; up 6 with [F85](../features/devices-and-pools.md), `every_device_reports_its_free_bytes`, `slices_of_one_device_share_its_failure`, `staged_write_survives_a_crash_and_applies_once` and `torn_apply_is_written_again_from_the_journal` (both on a standalone child), `tables_survive_pool_device_loss` and `pool_readiness_names_what_is_short`; up 3 with [F84](../features/replication-lane-handoff.md), `replication_lanes_are_read_on_the_executor_hosting_their_slot`, `replication_lanes_are_handed_over_under_ktls` and `a_restarted_nodes_lanes_are_redialled_and_handed_again`, and 1 with [F83](../features/rack-and-zone-domains.md), `a_drain_and_a_voter_seat_spread_over_racks`, and 3 with [F82](../features/root-capacity.md) and 2 with [F81](../features/failure-domains.md), which this row did not count; up 1 with [F80](../features/object-wire.md), a joiner configured with another pool policy holding the bootstrapper's committed one; up 2 with [F78](../features/object-harness.md): `an_emptied_directory_keeps_itself_and_nothing_under_it` and `a_flipped_bit_changes_that_bit_alone`, with both faults added to `device_faults_do_what_they_say`; 157 counted by the run for [F77](../features/authorization.md), which added `grants_hold_on_every_node_and_change_by_committed_operations`; the row stood at 148 while F74, F75 and the tests between them added 8; 148 since [F73](../features/bodies-across-frames.md), which added `a_long_answer_is_streamed_through_every_node`; 147 since [F70](../features/storage-faults.md), which added `device_faults_do_what_they_say`; 146 since [Resolved #202](resolved/append-batch-bytes.md), which added `a_member_behind_wide_rows_catches_up_by_appends`; 145 since [F68](../features/conditional-writes.md), which added 4 (conditional writes raced in committed order, a refused write's retry, a compaction and restart, the refusal below wire 7) and a sorted ephemeral table to the fixture's schema; 141 counted by round 16's run, which added 2 (`a_rebuilt_identity_is_dialled_at_its_backoff`, #193, and `a_source_resuming_a_move_hands_the_lead_on_and_frees_its_driver`, #197); 137 counted by the run for round 11 of the distributed cluster testing chapter, which added 7 (#129, #142, #143, #156, O76, the snapshot feed and #182); 130 counted by the run for #176, which added 1; 129 counted by the run for items 169 to 178, which added 3; 126 counted by the run for items 160 to 168 and F56, which added 8 ([#161](resolved/failed-start-empty-archive.md), two for [#160](resolved/unreadable-partition-stalls-one-copy.md), [#155](resolved/restore-retry.md), [#165](resolved/corrupt-record-compaction-loop.md), [#166](resolved/segment-compaction-corrupt-loop.md), [#167](resolved/stalled-leader-handoff.md) and [#168](resolved/restored-rows-outside-the-log.md)); 119 counted by the binary's own listing after [Resolved #156](resolved/wal-failure-stops-the-node.md): up 10 with the [distributed cluster testing](../cluster-testing/overview.md) chapter - a stream older than the retry window still writing (item 138), a stopped leader handing its groups off (item 139), a returning node handed back its groups (O63), a write to a silently cut leader failing fast (item 143) a silently cut node rejoining without elections (item 144) a write through an installing copy answered at its commit (item 145) one through a lagging copy answered within two heartbeats (item 146) a paused control leader calling nobody down (item 147) a restore riding out an unreachable member (item 155) and a node stopping when its WAL cannot be written (item 156). 109 measured by the workspace run for [Resolved #128](resolved/hop-deadline-margin.md), which added 1, `a_hopped_write_reports_the_leaders_outcome`, a hop that carries the leader's "did not commit" back instead of timing out first; the row had fallen two behind before that; up 1 with [Resolved #115](resolved/retry-sidecar-crash-window.md), a crash between the staged retry sidecar and the checkpoint file forgetting no identity; up 2 with [F52](../features/cluster-stats.md), a cluster's writes, partitions and standing counted through the leader's `Stats` and a rebalance followed through it; up 1 with [Resolved #106](resolved/isolated-member-term-inflation.md), a member isolated on every lane healing without dying; up 1 with [Resolved #109](resolved/volatile-majority-loss.md), two volatile voters lost at once; up 1 with [Resolved #103](resolved/returning-leader.md), a leader restarted inside its lease stalling no hop; up 1 with [Resolved #110](resolved/dead-primary-write-failures.md), a dead leader's writes refused until its election; up 1 with [Resolved #100](resolved/clone-fencing-under-load.md), the clone that stands before it observes; up 1 with [Resolved #102](resolved/fixture-port-block.md), the port block's bounds against the live ephemeral floor; up 2 with [F50](../features/cluster-operations.md), the M10c acceptance tests - a certificate bound and rotated across a live cluster, skipping by name without kTLS, and a member restarted at another address reached and served with a stale clone refused; up 3 with [F49](../features/backup-and-recovery.md), the M10b acceptance tests - a backup written and verified per group and restored into a fresh cluster that refuses the old identities, a permanent majority loss recovered only by `force_recover` on a stopped survivor which then rebuilds every set on fresh identities, and a standalone node's data exported and restored into a cluster of three judged by digest; up 3 with [F48](../features/rolling-compatibility.md), the M10a acceptance tests - a mixed cluster pinned two ways exchanging forwards, quorum writes, barrier reads, a snapshot over the version 4 link and an election with the activation refused by name, a rolling upgrade under writers with a kill inside the window ending in an activation a pinned restart is refused past, and the opt-in upgrade from a real previous build; up 2 with [F47](../features/local-rehome.md), the M9c acceptance tests - the six-point rehome crash matrix on a node of four slots on two cores, alternating a vanished executor with a live donor under writers and the oracle, and a standalone node dealt per tablet up to three and down to one through two crashes; up 7 with [F46](../features/capacity-rebalancing.md), the M9b acceptance tests - the expiry, the blocked removal, the grace across a leader restart, maintenance, the weighted target, the budgets and the drain; up 9 with [F45](../features/replica-migration.md), the M9a acceptance tests - a write acknowledged after the zero-lag report read on the destination, the eighteen-move crash matrix over the driver, the destination and the control leader judged by the oracle, a caught-up learner never counting before the uniform commit, a retired copy refused by name and reclaimed after its grace, the other tablets' history kept through a retirement, a restart and a compaction, a stale router's writes terminating without a duplicate, a configuration outliving the stale placement a driver died under, a retry identity across a checkpoint and a move, and a repair and a move queued behind each other; up 7 with [F44](../features/repair.md), the M8 acceptance tests - a corrupt primary handing the lead to a verified member and repaired from it, a three way split stopped with its digests and resolved by a named source, the canonical digest over three replicas merged thrice, once and never with a forgotten, an erased and a corrupted partition told apart, a corrupt follower repaired from the leader's cut past its held checkpoint, the seven-point crash matrix of a repair install, the operation refused to a non-admin and a stale version and repeated by id with the control leader killed mid-scrub, and the scheduled scrub quarantining without an operator - and the reproduction of item 99; up 10 with [F43](../features/node-recovery.md), the M7 acceptance tests - a node behind the purge point fed a snapshot per group, the cut's boundary, the crash matrix, duplicates and resume, the installing tablet, the retention budget, the grace and the whole-cluster restart - and the reproductions of items 104 and 105; up 13 with [F42](../features/primary-failover.md), the M6 acceptance tests - a cached report unable to choose a history, a delayed map and term unable to authorize an old primary, a stalled shard under a live control plane failing over, a paused leader unable to serve a stale strong read, an isolated old primary refused, a minority never committing, a `Down` member keeping its placement, a control majority unable to activate a data minority, established groups outliving a control quorum, a lost reply recovered by a retry across an election and past the purge point, a session token through a leader change, identity and budget across a forward with a reroute, and the oracle over eight rounds of dropped replies, kills and restarts; 6 with [F41](../features/read-consistency.md), the M5 acceptance tests, which this row did not count until now; 9 with [F40](../features/replication.md), the M4 acceptance tests over replication - a quorum needing a second distinct durable voter, a factor of three on one node refusing writes until initialized, an `Async` replica refused, a delayed, cut and healed lane with a stale restart converging, an isolated leader's suffix never reaching a checkpoint, concurrent conditional writes judged by the oracle, a stalled group shedding at its bound while another is written, the ephemeral table replicating through the same encoding, and `One` reads converging without exposing an uncommitted entry; 13 with [F39](../features/membership.md), the M3 acceptance tests over a membership cluster the fixture stages - three nodes bootstrapping through node zero, a fourth staying a learner, a minority unable to commit, lost seeds not re-bootstrapping, no external coordinator, a duplicate identity fenced, elections without the data lanes, atomic map versions, stable table ids, the client's topology frame, the three readinesses, admin by principal and operation id, and fresh reports not masking a dead shard; 4 with [F38](../features/inter-node-transport.md), the M2 ones, which this row did not count until now; 5 with [F37](../features/node-identity-control-plane.md), the M1 acceptance tests: a node killed and restarted coming back as itself with its topology version recovered and both mode changes refused; unknown configuration keys, unimplemented settings and format 1 and 3 markers refused by name; the control core refused outside the affinity and kept with both SMT threads away from every shard; a standalone child with none of it beside a cluster child with all of it; and the documented `cluster:` defaults being the policy a bootstrap seeds. The three M0 tests are now run against cluster children, each owning a control core. **New** with [F36](../features/cluster-harness.md): that two clusters started at once on port zero own four distinct answering endpoints and that every child is gone after its cluster is dropped by a panic; that a cut ends a live stream and the reconnect after it while the other direction passes, and that a paused server stalls a query that completes on resume where a cut would fail it; and that the allocator on a synthetic machine hands out disjoint counted claims, refuses an overlapping exact one and records sharing on a machine too small, with a real cluster's plan carrying the endpoints its children bound. The two ignored functions are the children — a server on port zero that reports what it bound and watches its pool for a death, and a listener that echoes — which the fixture runs by name with `--exact --ignored` |
| `css_sync.rs` (`shoal-bench`) | 4 | that every chart colour sentinel has a `fill` and a `stroke` rule in `docs/theme/charts.css` and every rule there matches a sentinel — a sentinel with no rule is drawn literally, bright red on a navy page — and that the stylesheet is still registered in `book.toml` |
| `chart_geometry.rs` (`shoal-bench`) | 6 | that no chart drawn from the real artifacts puts two labels on top of each other or draws outside its canvas. plotters is built without a font backend and estimates text extents, so this is the failure that no other test can see. Up 2 with [F19](../features/chart-legends.md): that a series is named exactly once, which is what an end label surviving would break, and that a legend entry's name stays with its own swatch rather than running under the next column — the only check anywhere on the width estimate the columns are laid out from |
| `stages.rs` (`shoal-bench`) | ~~8~~ 10, **feature gated** | the stage report: that a bucket's stage means reconcile with its total, that a bucket is a window rather than one record, that an unreached stage is not reported as an instant one, that a write reports its four durability stages, that every record is accounted for as joined, one-sided or duplicate, that a stage the size of a clock read is marked rather than reported, that a batch level cost is labelled, and that a report from another schema version is refused; since [F26](../features/archive-routed-requests.md), that a parked get does not count its disk wait as execution, and since [F38](../features/inter-node-transport.md), that a report splits each op by hop (the row said eight until [Resolved #227](resolved/stage-profile-build.md) counted them). **Only built with `--features stage-profile`** — a default `cargo test --workspace` does not run any of them. Run them with `cargo test -p shoal-bench --features stage-profile`. Every one of these passed while three of the layer's four reports were empty, because every one of them fabricates the halves it joins |
| `stage_log.rs` (`shoal-bench`) | 3, **feature gated** | **new** with [Resolved #76](resolved/stage-join.md): that a query sent and never answered is counted rather than dropped when the driver returns, that two slots' logs pool into one — which every per query driver depends on — and that the streaming path keeps one query in every `--stage-sample`, the same rule the server applies |
| `stage_join.rs` (`shoal-bench`) | ~~1~~ 2, **feature gated** | up 1 with [Resolved #227](resolved/stage-profile-build.md): `a_sorted_grid_arm_reports_its_durability_stages` runs the sorted table's grid arm, and both arms now assert their writes carry `durable_write` and `durable_sync` and that no more of them are reported whole as `durable_rotated` than were rotated or missed their window - the one check anywhere that each table's `get_flushed` filled the phases, since `stages.rs` stamps them by hand. The two arms hold a lock, since the profiler's buffer is the process's. **New** with [Resolved #76](resolved/stage-join.md), and the one test here that starts a server: one grid arm at smoke scale under `stage-profile`, asserting the report has a join in it, that neither half is one-sided, that both halves of the mixture produced a breakdown, and that a bucket has stages in it. It fails against the tree before the fix with `joined: 0`, which is the whole defect. This is the check the layer never had — that a workload on `STAGED_WORKLOADS` can actually produce a joined record, as opposed to being correctly listed. Since [Resolved #97](resolved/stage-join-storage.md) it runs against a scratch copy of the committed `shoal.yml` with its storage under `CARGO_TARGET_TMPDIR`, and asserts the server wrote there, so it runs on any host rather than only one with `/opt/shoal` |
| ~~`x9.rs` (`shoal-core`)~~ | ~~6~~ 0, **removed** with its code by [F85](../features/devices-and-pools.md) | **new** with [X9](../object-storage/table-latency.md), over its object work: the plan read from `SHOAL_X9_*` and each malformed variable refused by name; the pacing schedule; a stripe's steps covering every byte once, by unit and by piece; a stripe encoded in steps equal to one encode, byte for byte, with every unit's CRC-64/NVME its own and the published check value; a window between two marks; and a spread by nearest rank. **Only built with `--features x9`**: `cargo test -p shoal-core --features x9 --lib x9::` |
| `object_load_report.rs` (`shoal-bench`) | 1, **feature gated** (`object-load`) | **new** with [F85](../features/devices-and-pools.md): the reference cell at smoke scale beside whole chunks staged and applied on the node's own object executor, its report read: the slice served on the cpu asked for, chunks written and none refused, and a measured window inside the run. `object_load.rs`'s two unit tests (the plan from its variables, the percentiles) are behind the same feature |
| `devices.rs` | 3 | **new** with [F85](../features/devices-and-pools.md): S4's claim on a standalone node in process - an empty directory a new device (and an emptied one a new id, its old slice ids refused), a directory of somebody's files refused by name, and a class the kernel disagrees with warned about and kept |
| `device_store.rs` | ~~6~~ ~~7~~ ~~10~~ ~~11~~ ~~15~~ ~~16~~ ~~17~~ 18 | up 1 with [Resolved #456](resolved/apply-batch-held-to-its-bound.md), `a_disks_batch_after_cheap_applies_holds_its_bound`; up 1 with [Resolved #253](resolved/put-left-on-moved-holder.md)'s sweep, a slice's groups listed and a released one gone; up 1 with [Resolved #253](resolved/put-left-on-moved-holder.md), a late write of what was removed refused; up 2 with [F92](../features/reclamation-and-device-lifecycle.md), a seal deferring what it covers and a released group, and 2 before them; up 1 with [F90](../features/erasure-coded-pools.md), `a_parity_stage_folds_its_change_and_refuses_another_base`; up 3 with [F89](../features/scrub-and-repair.md), `scrub_waits_for_the_slices_idle_time`, `scrub_stays_inside_its_byte_budget` and `scrub_never_launders`; up 1 with [F88](../features/recovery-and-moves.md), `rebuild_waits_for_the_slices_idle_time`; **new** with [F85](../features/devices-and-pools.md): S6's and S13's in-process rows - an apply on a full device, a unit's checksum bound to its place, a read never meeting half an apply, one executor a slice, work past its budget shed by name, and object buffers that never evict rows |
| `shared_flush.rs` | 0, ~~one~~ two ignored | up 1 ignored with [F96](../features/chunk-file-classes.md), `shared_flush_covers_short_chunks_and_their_growth`, and a slice started on every replayed state of both; **new** with [F85](../features/devices-and-pools.md): the shared flush held to a `dm-log-writes` log on XFS and on ext4, replayed to every flush before an acknowledged apply; root only, and it asserts a closed slice holds no file open |
| ~~`x9_report.rs` (`shoal-bench`)~~ | ~~1~~ 0, **removed** by [F85](../features/devices-and-pools.md), replaced by `object_load_report.rs` above | **new** with [X9](../object-storage/table-latency.md): the reference cell at smoke scale beside object work on the table shards and then on cpu 0 as a core of its own, each run's report read: a runner a shard on the shards' cpus, six units written and fourteen steps offered a stripe, a ring file each, and a measured window, which only the harness's marks around the timed phase give it. Against a scratch copy of the committed `shoal.yml` under `CARGO_TARGET_TMPDIR`, as `stage_join.rs` runs |

The restart, eviction, and `SIGKILL` tests are the valuable ones: they are the only tests that
exercise durability end to end, and they exist because
[items 1-3](resolved/durability.md), [4](resolved/unsorted-disk-consultation.md), and
[5](resolved/resurrected-deletes.md) needed them.

### Unit — `shoal-core`

| Module | Count | What it reaches |
| --- | --- | --- |
| `shared/queries/parser/tests.rs` | 59 | the SHQL grammar, including `IN` lists, `OR` folding, each range operator, the folding and refusals around a range, and the projection slot with its offsets |
| `shared/queries/parser/complete/tests.rs` | 27 | completion suggestion generation, including the range operator tokens and a projection standing where the star does |
| `.../storage/fs/tests.rs` | 27 | the intent log reader against real files, including which tail shapes are damage and which are how a healthy log ends, and what a compaction is about to throw away with the log it deletes; how a failed partition read is classified — which of the three classes is retried, and that an unrecognised error is given up on rather than retried forever ([Resolved #16, 51](resolved/partition-load-failure.md)); and `ArchiveMap::get_archive` over an archive that is not on disk, that it names the archive rather than creating one and that the failure is never retried ([Resolved #57](resolved/missing-archive.md)) |
| `.../storage/fs/stream_tests.rs` | 19 | `StreamWriter` alignment, padding, and watermarks, including that submitting a write advances neither watermark in either durability mode — the premise [F5](../features/flushed-sweep-gate.md)'s sweep gate rests on. Up 5 with [F23](../features/self-sizing-staging-buffer.md): the five pure tests over `staging_target`, which need no executor, no `DmaFile` and no schema, since the sizing rule was deliberately factored out as a free function so it could be tested without one |
| `tables/partitions.rs` | 59 | tombstone bookkeeping, limits, sort-key selection and range selection on `get` and `exists`, the empty-range guard, `merge_from_disk` sizing, the recovery counting that separates a correctly dropped update from a lost one, and the projected scan across all three selections; plus the archived arm of all of those — that a truncated or root-corrupted archive is refused, that the unchecked read lands on the same reference the checked one does, and that an archived partition answers every selection identically to a resident one holding the same rows ([F4](../features/validated-archives.md)); and two **new** with [O201](optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call): pieces joined one at a time (`append_piece`) hold what `join` holds and count what a recount counts, walking only the first, and resident rows merged over a decoded copy (`merge_counted`) leave what `merge_from_disk` leaves, walking nothing |
| `shared/protocol/tests.rs` | 38 | the frame format itself ([F10](../features/framing-and-protocol-evolution.md)): that every message type is still written as the byte it has always been written as and that a zeroed buffer is not a valid one, that every flag bit is where it was and an unknown one is round-tripped rather than masked off, that both preambles are the size they were before the header existed, that a version this build does not speak is refused but still readable, that a length past the bound and a payload past a `u32` are both refused before anything allocates or truncates, and that the fingerprint's separator stops two adjacent fields concatenating. Since [F11](../features/error-channel.md) also the error frame: that every error code is still written as the number it has always been written as and that one this build does not know reads as `Unknown` rather than failing to decode, that an error frame round trips with its flag and its type byte, that its query id sits at exactly the offset a response frame's does — which is what lets the client read one preamble for both — that a frame shorter than its own fixed fields is refused, that a message past the four kibibyte bound is refused in both directions even though the frame bound would allow it, and that a message which is not valid UTF-8 still delivers the code it came with. Since [F12](../features/authentication.md) also the auth frames: that every mechanism and every status is still written as the byte it has always been written as and that a zeroed buffer decodes as neither — in particular that it is never a success — that a mechanism bit this build cannot name is carried through rather than masked off, that selection walks the *server's* preference order rather than the client's bits, that both frames round trip and a refusal is flagged in its header as well as its status byte, that a payload past the four kibibyte auth bound is refused in both directions inside a frame bound that would allow it, that a body too short to hold its own fixed part is refused rather than indexed into, and that a `HelloAck` naming a mechanism from a build that does not exist yet reads as none |
| `shared/responses.rs` | 3 | the precedence rules a failure has to obey ([F11](../features/error-channel.md)): that a failed share wins a merge in either direction — the one place three shards' rows can hide a fourth shard's failure — that an error response is never a success however permissive the `QuerySuceededOpts` are, since the options say which outcomes count and a failure is not an outcome, and that a limit trims rows and leaves a failure alone |
| `client.rs` | 6 | that a response payload lands at the start of a sixteen byte aligned allocation across seven awkward payload lengths — the guard on the two-read structure the zero-copy response path rests on — and that a frame larger than the client's own bound is refused before it is allocated for. Since [F11](../features/error-channel.md) also the frame dispatch: that an error frame ahead of a response leaves that response's payload aligned, which is the guard on the type branch that now sits between the two reads; that an error frame reaches the query it names; that one for a query nobody is waiting on is dropped rather than ending the read loop and taking every other query on that connection with it; and that a connection which dies fails the queries written to it **and no others**, which is what stops a dead socket failing the other forty nine connections in the pool |
| `shared/queries.rs` | 10 | sort-key normalization, and `SortRange` emptiness and containment |
| `tables/storage.rs` | 7 | `PendingResponse` release against a durable watermark — including that staging a response never releases one, which is why [F5](../features/flushed-sweep-gate.md) can skip its sweep on a write — and `RecoveryStats` merging and cleanliness |
| `server/ring.rs` | 10 | the tablet map: that an empty one cannot be built, that tablets are split evenly and no shard is starved, that ids come from the high bits so a split stays incremental, and that two independently built maps agree; the placement of one node being the standalone ring and one of several interleaving nodes then shards; and since [F47](../features/local-rehome.md) that a ring from the identity hosting is the ring of old and one from a dealt hosting routes by the table, and that a placement judges the slots and owns a local tablet through the executor hosting its slot while every remote slot stays its own contact |
| `server/hosting.rs` | 3 | **new** with [F47](../features/local-rehome.md): the identity hosting being the ring's, the deal - per tablet standalone and per slot on a cluster node, both directions, deterministic, within one of even, refusing a growth past the slots and leaving no executor empty - and the file's round trip and refusal of a torn table |
| `server/rehome/manifest.rs`, `server/rehome/tests.rs` | 2, 3 | **new** with [F47](../features/local-rehome.md): the plan's order - folds, archives, logs, reclaims, finalize - and a manifest resuming at its first undone step; a redone archives step removing its partial archive and counting a finished copy, a redone log step appending nothing to a group already moved and touching no other slot's group, and a manifest towards one count refusing a claim under another |
| `server/map.rs` | 7 | the map's state, the placement of tablets over distinct nodes, the routing that prefers holders that are up, the configuration overlay a move leaves, and since [F47](../features/local-rehome.md) a node of four slots on two executors serving every local copy from the executor hosting its slot and splitting its groups by the same table |
| `server/peer/tests.rs` | ~~2~~ ~~7~~ 10 | the judge over a real loopback handshake, and since [F47](../features/local-rehome.md) the listener's dispatch of a slot to its host and its refusal of one past the count; since [F84](../features/replication-lane-handoff.md) the listener handing a replication lane to its slot's host and keeping every other lane, a dialler's slot reaching the acceptor through the hello, and a lane given up after its hello by one executor and adopted by another with the request queued behind the hello read whole (seven before F84, by a count of the file) |
| `server/replication/digest.rs` | 2 | the canonical fold depending on a partition's rows alone, whatever held them and in whatever order they were found ([F44](../features/repair.md)), and since [Resolved #241](resolved/sorted-overlay-digested-whole.md) an overlay whose archive held no record of it, or whose record was skipped, hashed alone rather than left out |
| `server/replication/network.rs` | 7 (one run twice, under a doubled `#[test]`) | the retention allowance, snapshot holds and a forced build, the stream budget and the hop margin, and since [F84](../features/replication-lane-handoff.md) a link per member - two members of one node a link each, each naming its slot, and an answer completing only its own link's RPC - and [item 236](resolved/replaced-link-answers.md)'s reproduction, a replaced link's late answer completing nothing |
| `server/memory.rs` | 4 | **new** with [Resolved #338](resolved/resident-floor-reserve.md): the judgement of a check past the node's memory - past its floor a shard evicts only above its reserve, a pass leaving three fifths of it, and a node its evictable rows can bring under is judged as #149 judged it - the board of every shard's published rows and what of them eviction could free, and the eviction list's sum through every way in and out |
| `server/conf.rs` | 11 (and 1 with [Resolved #46](resolved/unmarked-directory-refused.md), nested roots found) | that a misspelled resource key fails the load instead of being dropped, that `exclude_cores` is parsed and removes both threads of a core, that cpu selection is deterministic and fills distinct physical cores before pairing onto an SMT sibling, and that a config which never mentions `max_frame_bytes` still gets one — which is what let the frame bound be added without touching the committed `shoal.yml` every frozen benchmark was captured against. Since [F12](../features/authentication.md) also the `auth` section: that a config with no such section requires nothing, which is the property that keeps every existing deployment and every benchmark connecting; that a named password is derived at load and nothing downstream holds one; that a derived credential can be written in the file instead; and that a mechanism name nothing knows fails the load rather than yielding a server which requires proof it can never grant |
| `server/meta.rs` | ~~12~~ ~~16~~ 21 (four with [Resolved #46](resolved/unmarked-directory-refused.md): files and no marker refused, the lock, a staged marker and `lost+found` taken as empty, an added root mirrored and a wiped one refused, a stopped claim finished; the row had missed one before) | claiming a storage directory, reopening it under the same shard count, ~~refusing a changed one~~ since [F47](../features/local-rehome.md) reporting a changed core count as a pending rehome and a manifest towards another count as a refusal, the slots claimed once and bounding the cores, refusing a marker whose format this build does not know, the format 2 upgrade, the joiner's adoption, the bootstrap's idempotence, both mode changes, the wrong cluster without a write, the topology observation and the directory lock, and since [Resolved #126](resolved/storage-directory-unusable.md) a primary root and a mirrored root that cannot be created, each refused naming its path |
| `tables/persistent.rs` | 2 | the two pieces of arithmetic on the shard memory counter: that a shrink subtracts instead of wrapping, and that an eviction summarizes itself without underflowing on a drifted counter |
| `.../storage/fs/sweep.rs` | 10 | **new** with [Resolved #340](resolved/orphan-archives-swept.md): a start's sweep of a table's archive directory removing only what no shard's map names, an archive whose delete was committed and one whose delete is still logged, keeping an archive only a log names, one a partition names that its set left out (known again at the map's open, and removed once dead) and one only the index names; leaving alone archives with no map and a table with an unreadable map; a map's names read from its files; and a node's tables dealt round two executors, their reports folded |
| `.../storage/none.rs` | 6 | the watermark that stands in for an intent log's positions ([F9](../features/ephemeral-tables.md)): that commits hand out distinct rising positions, that a release covers every one of them, and that a sweep is asked for exactly when a response is parked and not otherwise — the last being the only thing that ever answers an ephemeral insert |
| `shared/auth/tests.rs` | 17 | the mechanism itself ([F12](../features/authentication.md)), all of it without a socket: that RFC 7677's test vector produces RFC 7677's proof and its server signature byte for byte — the one test standing between "this implements SCRAM" and "this implements what this repository thought SCRAM was" — that the right password authenticates and the wrong one does not, that a user which does not exist fails in the same variant as a wrong password **and gets a challenge with the same stable, plausible salt**, that a tampered proof, a replaced nonce, an echoed nonce nobody sent and a tampered server signature are each refused by the half that should refuse them, that a client asking for channel binding is turned away rather than quietly answered without it, that messages out of order are refused on both sides, that a username containing a comma or an equals survives the exchange rather than injecting a field into the signed message, and that a stored credential carries no password, salts freshly per derivation, round trips through the YAML a config spells it in, and prints neither key in a log line |
| `.../storage/fs/map.rs` | 2 | map intent replay, and since [Resolved #111](resolved/archive-removal-borrow.md) that removing an archive does not hold the handle cache across its close, so a read landing meanwhile is served rather than panicking the executor |

The storage tests run against a real filesystem on purpose — `TempDir::new_in(CARGO_TARGET_TMPDIR)`
rather than `/tmp` — because glommio silently disables `O_DIRECT` on tmpfs, which would make
alignment unenforced and `fdatasync` meaningless (`shoal/tests/utils.rs`, and the note in
[TODOs](todos.md#storage-engine-abstraction)).

---

## What is not covered

Ordered by what would find the most, soonest.

### Compaction and archive rotation

Nothing. `MIN_ARCHIVE_COMPACTABLE` is 10 MiB (`.../fs/compactor.rs:33`) and no test writes near
that, so `compact_archives` never does real work in the suite. That leaves the archive read path,
entry rewriting into a new active archive, the 50% utilization decision, archive deletion, and
`sort_by_load` all unexercised.

`build_pressured_config` (`shoal/tests/utils.rs`) shrinks the *intent log* to 4 KiB so generations
advance quickly, which is what the eviction tests need — but archives are a separate threshold and
nothing shrinks it. Making `MIN_ARCHIVE_COMPACTABLE` configurable is already an open TODO
([TODOs](todos.md#storage)) and is the cheapest way in.

This is the largest gap on the page: compaction is the only component that rewrites committed data.

*Intent* log compaction has one test now — `empty_rotated_intent_logs_are_deleted`, added with
[item 14](resolved/empty-rotated-logs.md) — but it asserts on what the compactor removed, not on
what it wrote. The archive side above is untouched by it.

### Multi-log recovery

**Now covered**, by `multi_log_recovery_keeps_earlier_intents`
(`persistent_sorted_table.rs`), written to reproduce
[item 31](resolved/multi-log-recovery.md). It is worth reading before writing another recovery
test, because it works around the thing that made this gap persist: the only way to leave an
inactive log behind is to interrupt a compaction, and a test cannot interrupt one reliably. So it
does not try. Two real single-shard servers write two genuine intent logs, and the test then
arranges them on disk — one renamed to `Shard-0-inactive-1`, the other copied in as the active
log — into the state an interrupted compaction leaves behind. No `SIGKILL`, no timing.

Writing it also corrected the gap's premise. Two inactive logs are not needed: the active log is
always replayed last, so one inactive log plus the active log is enough — a single interrupted
compaction, rather than two. ~~And that is a state a clean shutdown produces.~~ It was, while
every clean shutdown left an empty inactive log behind; since
[item 14](resolved/empty-rotated-logs.md) a clean shutdown leaves none, which is why the test
stages the log by hand rather than arranging for one.

What is still not covered is a recovery spanning *three or more* logs, and one where the same
partition is touched in three different generations.

### Anything that is only reported through `tracing`

`ShoalPool::start` does not initialize a subscriber — `trace::setup` is called by the binaries, not
by the server — and ~~since [F8](../features/purpose-built-workloads.md) neither the example nor the
benchmark workloads call it either~~ ~~the example calls it again, while the benchmark workloads
still do not~~ **the example and `shoal-workload` both call it**, since
[F34](../features/benchmark-tracing.md). No integration test can therefore observe any event the
server emits, and none tries — and F34 did not change that, for the reason below.

The obstacle is not that nobody calls `setup`; it is that `setup` installs a **global** subscriber.
A test that called it would decide what every other test in that binary sees, and the first one to
run would win. Covering these events needs a non-global path — a `TraceGuard` built over a local
subscriber, or the events asserted through something other than `tracing`.

That is what the per-shard recovery summary added by
[item 9](resolved/orphaned-update-intents.md) runs into: the counting that feeds it is unit
tested from four directions, but the event itself — its level, its fields, and that it fires once
per shard — was verified by hand against the `tmdb` example, which no longer exists in that
form, and has no automated coverage. The
same is true of the compaction summary and every eviction event.

Closing this needs a subscriber a test can install and read back. The obstacle is that a
subscriber is process-global while these binaries run their tests in parallel threads
([below](#the-suite-cannot-safely-run-its-binaries-in-parallel--it-can-since-f36)), so captured events would have
to be attributed to the test that caused them.

**A shard that dies is only reported this way, which is why no test can assert on one.**
`ShoalPool::exit` logs each shard's join result at `ERROR` and returns `Ok(())` regardless
([item 58](resolved/pool-readiness.md)). So a
test whose server lost a shard sees it as a query that never came back, and cannot say why — which
is exactly how [Resolved #57](resolved/missing-archive.md) presented, and why establishing what
killed the shard needed a temporary `eprintln!` rather than an assertion.

### The streaming client APIs

`stream()`, `stream_unordered()`, `ShoalResultStream::skip`, and the out-of-order reassembly
through `pending: BTreeMap` / `BTreeSet` (`shoal-core/src/client.rs`) have **no test at all**.
Every integration test goes through `send`, `exec`, `send_one`, or `exists`.

That is where `skip(0)` panicking has been able to sit unnoticed
([item 23](known-issues.md#23-client-stream-and-pool-rough-edges)), and the reassembly logic is
the part of the client most likely to be wrong, since it is the only part that has to hold state
across responses.

**A second defect surfaced here during the [August 2026 review](review-2026-08.md)**, and it is
worth reading as evidence about the gap rather than only about the bug: a stream that is not
drained to its last response never releases its entry in the client's response map, because the
release lives inside the `if end` arm of `next`
([item 60](known-issues.md#60-a-result-stream-that-is-not-drained-to-the-end-leaks-its-slot-in-the-client)).
Every supported way of ending a stream early leaks. It has sat there since the streams were
written, and no test could have caught it, because no test constructs one.

What the contract of these buffers actually is — and why keying them by response index is sound —
is now written down in [The Client](../api/client.md#the-reorder-buffers), which is the thing to
read before writing the tests this section is asking for.

### Concurrency and the connection pool

~~Nothing issues concurrent queries, exhausts the pool, or forces a reconnect.~~ **Partly closed by
[F16](../features/client-builder.md)**, which added `pool.rs`: `a_pool_sized_by_the_caller_still_answers`
holds a client to two connections and sends eight queries at once, so the pool is exhausted and
shared for the first time, and `an_endpoint_that_is_down_is_tried_past` forces a connect to fail and
be retried elsewhere.

**What is still not reached is the health checks.** `is_valid` and `has_broken` are exercised
incidentally by any test that checks a connection out, but nothing kills a peer underneath a live
client, so the case they are known not to catch — a server gone without its socket being reset
([item 23](known-issues.md#23-client-stream-and-pool-rough-edges)) — is still not something a test
would notice either way. That needs a harness that can take a server away from a client mid-query,
which is what [D6](../direction/connection-pool.md#how-it-would-be-measured) calls the single most
valuable test infrastructure this client could grow, and it is what the `Ping` work will need.

### Filters, end to end

The SHQL tests confirm a filter is *parsed and bound* into the query
(`shoal/tests/shql.rs`, `binds_unsorted_filters` and friends), and the partition tests confirm
limits are applied. Nothing confirms the server actually excludes a row: no test asserts that a
get with a filter returns fewer rows than the same get without one.

### Unsorted tables lag sorted ones

Sorted tables now have `exists`, multi-partition gets, limits, and cross-shard coverage. Unsorted
tables have none of those — no `exists` test, no multi-partition get, no cross-shard test. The two
implementations have diverged before ([item 4](resolved/unsorted-disk-consultation.md) was
unsorted-only), so the asymmetry is worth closing.

### Lifecycle and hostile input

- ~~**Client disconnect** — item 32. No test opens a connection, closes it, and asserts anything
  was released.~~ Covered since [Resolved #32](resolved/client-gone-broadcast.md):
  `a_client_that_leaves_is_forgotten_by_every_shard` closes eight connections and sees every
  shard's `clients` count return to zero.
- ~~**A shard that never answers its share** — item 33.~~ Covered since [F41](../features/read-consistency.md): `a_standalone_gather_expires_at_the_query_deadline` holds every share and sees the gather answered `Timeout` ([Resolved #33](resolved/gather-expiry.md)).
  The cross-shard tests only cover the happy path.
- ~~**Malformed wire input**~~ — covered since [F10](../features/framing-and-protocol-evolution.md).
  `shoal/tests/framing.rs` sends an oversized length prefix, an unknown message type, a frame that
  only travels the other way, and a frame from a version that does not exist, each from a raw
  socket beside a healthy client ([Resolved #34](resolved/unvalidated-length-prefix.md)). What is
  still uncovered is a **truncated body** — a header followed by fewer bytes than it claimed, which
  parks the relay rather than failing it, because nothing anywhere has a deadline
  ([TODOs](todos.md#timeouts)).
- ~~**Composite sort keys** — item 42. Sort-key selection is covered on both scans and both table
  forms ([item 8](resolved/sort-keys.md)), but every table in the suite has a single-field sort key,
  so nothing exercises a tuple `Sort` through SHQL or through a seek.~~ Covered since
  [Resolved #42, #207](resolved/sort-keys-of-any-type.md): `sort_key_types.rs` holds a tuple key, and
  integer, signed, uuid, optional and schema-owned keys, to every read and write, resident and
  archived, and through SHQL, and `sort_key_times.rs` does the same for `shoal::time`'s.

---

## ~~The suite cannot safely run its binaries in parallel~~ — it can, since F36

This section recorded [item 38](resolved/pool-readiness.md) while it was open: every test binary
handed out ports from its own counter starting at 13000, cargo ran the binaries in parallel, and
glommio's `SO_REUSEPORT` let the second bind of a number succeed silently, so a client in one test
could be handed a server from another. Eleven binaries contended, the sorted one bound 13000
through 13102, and the suite passed only because no two servers were alive on one port at the
same instant. It is kept as a record of what bounded the confidence of everything above.

[F36](../features/cluster-harness.md) took the fix the section proposed: bind port zero and read
the assignment back. `ShoalPool::start` resolves a zero to a real port through a reuse-port
reservation before its shards spawn, `ShoalPool::ready` reports it, and no helper under
`shoal/tests/` chooses a port any more — the counter, the hardcoded 13900 in the crash test and the
`listening on` line the table was measured with are all gone. Two binaries still bind numbers of
their own: `stage_join.rs` in `shoal-bench`, feature gated and above the capture range, and the
capture itself, whose ports are its workloads' positions and are frozen in `docs/perf/ports.json`.
There is nothing left here to re-measure.
