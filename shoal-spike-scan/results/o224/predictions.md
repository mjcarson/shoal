# O224's predictions, written before any run

O224 ends a scan's poll by its own clock: once its shard's last io poll is `scans.poll_budget` (40 µs) past, a scan's
step asks for a preemption that lasts until the next io poll (`glommio::yield_if_past`), so a get's readiness, a
`PollAdd` on glommio's main ring, is reaped then rather than at the scan queue's 100 µs timer.

Committed with O224's code, before either measurement ran. Each is judged on its own figures, the two sides set beside
each other.

## In process, europa: `page_holds`, the budget off (`0`) against `40`

Item 471's set-up: the shard on cpu 8 alone, the harness on 9 to 14, storage on the Optane, mimalloc at a purge delay
of 100 ms, the walk and client paths of one archived 64 MiB partition in records of 1 MiB, 8 s of gets beside back to
back pages, four runs with the budgets' order alternating.

1. **The long polls stay, since each is one item or two with no step between.** A walk page's long merge polls are each
   one record's look (about 120 µs), and a client page's its cut and look together (about 105 µs). No step falls
   inside either, so the budget cannot end them: 500 or so a run for the walk path and 430 to 480 for the client
   path, at both budgets, held by `look` and `fit` as before. So criterion 1 is unmet with O224 alone, as filed:
   O223 and O225 shorten those items.
2. **A client page's task polls past 100 µs fall.** A task's long poll is a chunk and the rows gathered for it,
   sometimes with more ahead of them; the budget ends a poll at the step before the rows once it is 40 µs past the
   last io poll. Fewer than the 10 to 61 a run at 0, none held by anything but `chunk`.
3. **The gets across a long poll's end are about as many, and wait about as long.** They wait for a single item the
   budget cannot cut, so 150 to 160 µs p50 beside client pages and 250 to 270 µs beside walk pages at both budgets.
4. **Every other get's tail falls beside client pages, and not beside walk pages.** Polls made of several items, under
   100 µs but past 40, end at the budget and an item, so the gets that land in them wait less: a p99 under the 45 µs or
   so at 0. Beside a walk page every poll is one look, so the p99 there (about 32 µs) does not move.
5. **The pages' rate falls by no more than a few percent.** Each poll the budget ends costs an io poll, a few
   microseconds on europa. A walk page's polls end at each look either way, so its pages are as many; a client page's
   poll ends about twice as often, so its pages in the window fall by under 5%.

## On the lab: a full scan's own rate beside the cell

`m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`, one build at O224's commit for both sides, side A at
`poll_budget: null` (the timer alone) and side B at the default 40 µs, eight rounds A B B A A B B A, each a fresh `m23`
cluster preloaded and restarted, then Big's capture: Big scanned beside the cell (`rw50/b1/scan`), the cell alone, and
Big alone.

6. **Big's whole scan beside the cell takes no more than 3% longer on B** (`ab-report.py big`'s "whole scan beside
   the cell s"), or the two sides' ranges overlap: the criterion's "no more than a few percent", decided before the
   rounds. Beside the cell a Zen1 shard's scan queue gets about a twenty-sixth of a busy core, and an io poll the budget
   asks for is the executor's, not charged to the scan queue's share.
7. **Big alone may lose more, up to 5%** ("Big alone partitions/s over its arm"), if its Zen1 members' scans are
   cpu-bound there, as O181 found their tail: alone a scan's polls end at the timer every 100 µs on A and at about
   45 µs on B, so B makes about twice the io polls, each a few microseconds on a Zen1 core.
8. **The cell's read p99 beside the scan does not rise**, and may fall: a get waits for a scan's poll no longer than
   its budget and an item.

## Added after the in-process runs, before the lab's rounds: a third side at 20 µs

In process (page-holds.md, page-holds-sweep.md) the 40 µs budget raised every get's p99 beside client pages from about
70 µs to 87 to 98, where 20, 60 and 80 µs left it at 69 to 74, and a budget of 20 µs ended every long walk poll as
40 µs did. So the lab's rounds run three sides from the one build, four rounds each in the order
A B C C B A A B C C B A: A at `poll_budget: null`, B at `poll_budget: 40us`, C at `poll_budget: 20us`. Predictions 6
to 8 hold for B against A as written, and for C against A:

9. **Big's whole scan beside the cell takes no more than 3% longer on C than on A**, or the ranges overlap; Big alone
   loses no more than 5%. A Zen1 look is longer than europa's, so most of C's polls end at the same step B's do.
10. **The cell's read p99 beside the scan is no higher on C than on A, and no higher than on B**, the ranges overlapping
    or C's lower.

Which side becomes the default is decided by these: the budget with the lower cell read p99 beside the scan, its scan
no more than 3% longer than A's; at a tie of ranges, 40 µs stays.
