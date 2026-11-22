# Item 434's trace: predictions

Written 2026-11-22, before the trace leg's full run and after its quick pass proved every tracer runs. Each is judged
on europa's `insert256` arm, the index `on` and `off`, against the item's own figures from O196's lab run: 22 of the
index's 523,567 commit and merge polls past 100 µs of their own cpu, 2.30 a second of that cpu, and 0.33 a second for
the ALU control's stretches, on the same threads.

Facts known before the run:

- Europa is a Ryzen 9 7945HX, an APU. amdgpu runs its DPM on `auto`, and at idle the memory clock moves between 1600
  and 2600 MHz, and the SoC clock between 400 and 1200 MHz, about once a second. The quick pass saw both move during
  an `insert256` run.
- The kernel has no `IRQ_TIME_ACCOUNTING`, so an interrupt's time is charged to the thread it lands on. The IOMMU runs a
  lazy flush queue (`DMA-FQ`).
- The ALU control's work is multiplies in registers and touches no memory. The memory control's is 224 dependent loads
  through a 64 MiB ring, about twice either CCD's cache of 32 MiB.

| # | Hypothesis | Prediction | Would refute it |
| ---: | --- | --- | --- |
| 1 | H2: a stall of memory itself, the APU's memory or fabric clock switching | The memory control's stretches pass 100 µs at least as often a second of their own cpu as the index's polls do, and at least three times as often as the ALU control's. At least 80% of the index's long polls' gaps have no event of 10 µs or more on their cpu covering most of them. | The memory control meets them no more often than the ALU control |
| 2 | H2, on the `off` side | The memory control's rate on `off`, where no index runs, is within a factor of two of its rate on `on`: the stall needs no index | `off`'s rate below a third of `on`'s |
| 3 | H1: the index's own I/O completing on its cpu | Fewer than 20% of the index's long gaps are covered by a hard interrupt, a softirq, the io_uring task work or an IOMMU flush of 50 µs or more | More than half are |
| 4 | H3: SMIs | `ls_smi_rx` counts none, or fewer seconds with an SMI than long polls and long stretches | Every long stretch's second counts an SMI |
| 5 | Timer samples | Of the samples inside the index's long gaps, most are in user code (an address below the kernel's), not in the kernel | Most are in the kernel |
| 6 | The observer | The untraced rounds' rates of long polls and long stretches are within a factor of two of the traced rounds' | Tracing removes them, as perf's sampling seemed to in M27's first run |

If 1 and 2 hold, the `dpm` leg runs next: `insert256` on, `high` against `auto` in ABBA over four rounds. The pin is
predicted to remove the memory control's stretches past 100 µs and the index's long polls, both falling below a fifth
of their `auto` rates, while the ALU control's rate stays within a factor of two.

## Judged (2026-11-22)

From the trace leg's [report](report.md), the pin leg's [report](pin/report.md), and the idle loads run beside them.

| # | Measured | Judged |
| ---: | --- | --- |
| 1 | The memory control's stretches past 100 µs came 5.28 times a second of its own cpu, the index's polls 1.40, the ALU control's 0.26. In the events rounds none of the index's 4 long windows had an event covering most of it, and in the probes rounds all 5 came as both CCDs' memory probes stalled | **held** |
| 2 | The memory control's rate `off` was 4.87, `on` 5.28 | **held** |
| 3 | No index window was covered by a hard interrupt, softirq, io_uring task work or IOMMU flush | **held**: H1 refuted |
| 4 | No SMI was counted in any second of any run | **held**: H3 refuted |
| 5 | Of the samples inside the index's long windows, 8 of 8 were in user code, in the walk's own functions | **held** |
| 6 | Untraced rounds against traced: the index 1.05 against 0.97 a second, the memory control 4.17 against 5.46 | **held** |

The `dpm` leg did not run. No DPM level holds this APU's memory clock: under `high` and `profile_peak` it still moved
between 1,600 and 2,600 MHz with the load, and `profile_min_mclk` and a level written under `manual` were refused
(x21-host-changes.txt). In its place the `pin` leg held `/dev/cpu_dma_latency` at 10 µs against no pin, six rounds
ABBA. The memory probes still stalled past 50 µs 9.63 times a second against 10.68, and the index met them 3.23 times
a cpu-second against 2.78. Held to the latency pin, the pin's prediction (the stalls below a fifth of their rate
without it) **missed**.
