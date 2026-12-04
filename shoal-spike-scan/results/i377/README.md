# Item 377's run (2026-12-04)

A scan's page of one sorted partition of 4,096 kibibyte rows, walked whole as a scan of its tablet, with and without a
lone row of 16 MiB among them, the rows placed four ways:

- **resident**: every row written after the start, kept in its log;
- **overlaid**: every row archived by a start, sixteen small rows written over it since;
- **new over**: the small rows archived, the lone row written over their archive since;
- **under a fragment**: every row archived, sixteen small rows over its base merged as a fragment by the next start.

Before item 377's fix a page held a resident row's encode step beside the piece its fold wrote it again into, and an
overlay's read beside a copy of its archive and its parts: about twice the partition, and twice a lone row. On the fix
a row past a step's bytes is handed out where it lies, each other part and record is let go as the fold passes it, and
an overlay's page draws its read and a record's room. The record is
[Resolved #377](../../../docs/src/appendix/resolved/resident-row-held-once.md). The logs and the full table are under
`../shoal-benchmarks/shoal-spike-scan/results/i377/` (`r<n>-<side>.txt`, `report.md`, which `report.py` prints).

| Log | What ran |
| --- | --- |
| `r1-before.txt` to `r8-before.txt` | `scan_edges`' `what_a_lone_row_draws` in release (`run.sh`, then `START=5 run.sh`), the sides in the order before, after, after, before twice. `before` is the test binary built at e3d60152 in its worktree with this change's `scan_edges.rs` copied in, and `after` the one built on the fix, each with `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1` in a target dir of its own |

Medians of four rounds a side, each round's figure the median of its five pages; every peak repeated to the byte:

| Partition | Peak / bytes before | Peak / bytes after | Page before (ms) | Page after (ms) | Merge cpu before (ms) | Merge cpu after (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Resident, a lone row of 16 MiB among them | 2.000 | 1.003 | 16.9 [16.5, 17.7] | 3.9 [3.7, 4.0] | 11.94 [9.53, 14.25] | 1.32 [1.31, 1.36] |
| Resident, none | 2.000 | 1.014 | 2.7 [2.6, 2.8] | 2.8 [2.5, 2.8] | 2.19 [2.17, 2.22] | 0.91 [0.88, 0.93] |
| Archived under new rows, a lone row | 2.000 | 1.049 | 201.1 [200.9, 201.2] | 201.1 [200.9, 201.2] | 14.80 [9.41, 15.70] | 2.06 [2.00, 2.07] |
| Archived under new rows, none | 1.999 | 1.236 | 22.1 [21.5, 23.0] | 22.3 [22.1, 22.4] | 1.06 | 1.06 |
| A lone row new over its archive | 2.000 | 1.049 | 1,936.9 [1,839.9, 2,024.7] | 480.1 [473.7, 486.2] | 1.25 | 1.21 |
| Archived, nothing over it | 1.001 | 1.001 | 23.1 [22.8, 23.4] | 23.4 [23.3, 23.4] | 0.21 | 0.21 |
| Under a fragment, a lone row | 1.797 | 1.050 | 201.2 [201.1, 201.4] | 201.9 [201.2, 202.5] | 12.06 [9.25, 14.98] | 2.06 [1.94, 2.14] |
| Under a fragment, none | 1.240 | 1.240 | 22.7 [22.7, 23.4] | 22.8 [22.7, 23.5] | 1.05 | 1.06 |

- **The draw.** A partition holding a lone row of 16 MiB drew twice its bytes, or 1.8 under a fragment, and draws
  1.003 to 1.050 of them: 42,311,216 bytes for 21,155,368 resident against 21,218,672. What is left past the bytes is a
  step's room resident, and the largest record of the small rows (1 MiB at the default bound) and a step's slack under
  an archive. A resident partition of small rows drew twice its bytes too, and draws 1.014; an overlay of small rows
  drew 1.999 and draws 1.236, its record's room, as a fragment's has since O168.
- **The time.** A page whose time is its pace's, an archived partition at the default 100 MiB/s ceiling, did not move:
  the ranges overlap wherever no copy was removed. A resident page with a lone row went from 16.9 to 3.9 ms and its
  merge's own cpu from 11.9 to 1.3 ms, the copy of the row no longer made. The merge's cpu fell for a resident
  partition of small rows too, 2.19 to 0.91 ms, perhaps its pieces reusing the memory its parts give back as the fold
  passes them; not attributed. A page of a lone row new over its archive waited for its pace 1.84 to 2.02 s
  before and 0.46 to 0.48 s after, every round's range disjoint, though both read the same archive: the pace learns a
  device's cost from its reads' time in flight, which the fold's copy of the row on the shard's thread may lengthen.
  Not attributed.
- **Nothing is added to a page's query path but checks**: whether a part or record is one live row past a step, and,
  for a part read beside more than one record, its rows skipped to where the fold had got to. No timing above slowed,
  so no lab before and after was run, as the user chose.
