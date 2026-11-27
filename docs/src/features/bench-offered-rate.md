# F170. A table arm offered at a rate

## Context

The bench's main load is a closed loop: each worker keeps its depth of queries outstanding and sends the next as an
answer comes back. That measures what a cluster does as fast as it can. It cannot compare two clusters at the same
load, because the faster one is sent more.
- **What exposed it.** [X44](../future-work/scans/host-settings-priced.md) moved a node's WAL onto a device whose
  flushes cost nothing. The reference cell then ran 7,760 inserts a second against 3,495 on the drive it shares with
  the archives, and ran through its feed's million rows inside one arm. So the side being priced carried twice the
  load, and a scan beside it met a different foreground.
- **What was already there.** [F72](bench-paced-stream.md) built pacing into the driver for its paced stream, and left
  pacing the main load as a todo, "one field away".

## What it does

- **The flag.** `--rate rw50=5800,insert100=3000` (a spec file's `rates`) offers every table arm of each workload it
  names at that rate: operations a second over every worker.
- **The schedule.** Such an arm sends on F72's schedule: every operation has a slot fixed from the arm's start, and
  its latency counts from its slot. So a slower answer shows as latency and never as fewer operations.
- **The depth.** Each worker keeps a second of its share in flight (`offered_in_flight`, the rule `Paced::in_flight`
  has always kept), never fewer than the arm's own depth. A scheduled send waits for its slot, never for the worker.
- **The rest.** A workload `--rate` does not name runs closed loop, as every arm did before.
- **The record.** The arm's plan carries its rate (`ArmPlan::rate`), the orchestrator hands it to the driver as the
  arm's pace (`ArmSettings::pace`), and the capture keeps it on the arm (`ArmResult::rate`). The arm's line says
  `offered 5800/s`, and `bench show` prints `rw50/b1/none offered at 5800/s`.
- **The refusals.** The spec refuses a rate for a workload it does not run, a rate not above zero, and a rate at a
  bundle of more than one.

## Design choices

- **The driver is F72's, unchanged.** A paced main arm and the paced stream are the same driver path with a rate:
  every guarantee F72 gives a paced worker (slots, latency from the slot, a second's share in flight, the hung check
  by time) holds for the main load's.
- **Rates by workload.** One rate for every arm cannot fit both `rw50` and `insert100`, whose costs differ. A map by
  workload names each.
- **The arm keeps its id.** A capture whose spec names a rate digests differently from one that names none, and
  `compare` refuses two captures of different specs unless the `spec` fact is waived. So an offered arm and a closed
  one under one id are never compared by accident. F72's todo asked whether a rate should change the arm's name; the
  spec's digest already tells them apart.
- **A bundle of one.** A slot is an operation's; what a rate means for a bundle of eight, a bundle's worth a slot or
  eight slots, is not decided, so it is refused rather than guessed.

## Alternatives rejected

- **A rate as a fraction of the closed loop's** (`--rate 85%`). It would need a closed-loop measurement in the same
  run before every offered arm, and a side that answers faster would be offered more again, which is what a rate
  exists to stop.
- **A bigger cell instead**, so the faster side never runs out of rows. Every inserted row stays resident, about 4 KB
  of a Zen1 node's memory, so the faster side's nodes would evict where the slower side's do not.
- **A lower depth on the faster side.** A closed loop at a smaller depth is still a closed loop: it offers what its
  answers allow, not a load chosen beforehand.
- **A new arm id for an offered arm**, such as `rw50@5800/b1/none`. Every report that keys on today's ids would need
  teaching, and the spec's digest already keeps the two apart.

## Limitations

- **The rate is judged only through the spec's digest.** Waiving `spec` in `compare` waives the rate with it; no fact
  of its own names the rate.
- **A bundle of one only.**
- **Not on the wizard.** It comes from the flag or a spec file, as the paced stream does.
- **Object and scan arms are never offered at a rate.** Their own depth flags (`--concurrency`, `--scan-streams`)
  stay.
- **The driver's timer is its floor.** As F72 says, a slot is honoured to tokio's timer resolution, a millisecond.

## Invariants to uphold

- **A spec naming no rate serializes and digests as before** (`rates` is left out when empty, `ArmPlan::rate` and
  `ArmResult::rate` when none), so no earlier capture or spec reads differently.
- **An offered arm's latency counts from its slot**, through F72's driver and nothing of its own.
- **An offered arm's depth is never below a second of each worker's share**, so its schedule, not its depth, decides
  when it sends.
- **A workload `rates` does not name is a closed loop exactly as before.**

## Performance

No query path is touched: the bench sends on a schedule it already had. What an offered arm costs the driver is F72's
cost of a paced stream, a slot computed and a timer armed an operation.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_spec_naming_no_rate_keeps_its_digest` (`shoal-loadgen`, `spec.rs`) | A spec with no rate writes a `rates` key and moves its digest; an offered arm carries no rate or keeps the closed loop's depth of four where 5,800 over eight workers is 725; a rate for a workload not run, a rate of zero or a bundle of eight is accepted |
| `a_rate_flag_offers_the_workloads_it_names` (`shoaladm`, `args.rs`) | `--rate rw50=5800,insert100=3000` reaches no spec or no arm; `rw50:5800` or `rw50=fast` is accepted at the line |
| `an_arm_offered_at_a_rate_sends_at_it` (`bench-dataset`, `tests/offered_rate.rs`) | A whole `bench run` against a node in process: the `rw50` arm offered at 60 a second sends as a closed loop, hundreds a second, or its capture's arm keeps no rate or the wrong depth, or `bench show` prints no rate |

## Related

- [F72](bench-paced-stream.md), whose driver path this reuses and whose todo it closes.
- [F66](dataset-benchmarks.md), the bench it extends.
- [X44](../future-work/scans/host-settings-priced.md), whose side C needed it.
