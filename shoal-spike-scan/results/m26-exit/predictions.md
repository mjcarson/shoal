# M26's exit: predictions

Written on 2026-11-18, before any round ran, against the build that F158 to F161 and the review's fixes land on.
Each is judged on the record, `docs/src/future-work/scans/m26-exit.md`, by the figures `m26-exit-lab.sh` captures:
four rounds on the side cluster `m26`, the cell beside a listing of Inline (262,144 objects of 16 KiB held inline)
and of Striped (~~65,536~~ 262,144 objects of 64 KiB on a pool device a host), and each listed alone.

**Amended after the quick pass, before any round** (2026-11-18): Striped holds 262,144 objects, as Inline does. At a
tenth of 65,536 its whole listing beside the cell took a quarter of a second, too short a window to read W7 by, and its
pages carried a quarter of Inline's entries, since its objects were a quarter as dense over the 4,096 tablets. No
prediction's wording moved; prediction 1's count of Striped is 262,144.

1. **Every listing lists every object once.** In every round, every listing beside the cell and alone hands out
   262,144 entries of Inline and ~~65,536~~ 262,144 of Striped, none twice, none missing.
2. **W7's read clause holds beside a listing of either bucket**: the cell's read p99 during a listing within
   `max(1.10 x alone, alone + 0.1 ms)` of before it at the median of the rounds, as it held beside scans at M25.
3. **W7's insert clause holds the same way.** A listing writes nothing, and its pages draw on the scans' device
   share as any scan's do.
4. **No `Resident` eviction pass during a listing**, and no step past 100 µs beyond the remainders Resolved #350
   leaves (a resident row of inline objects is captured as its fields, so an encode step copies about 320 bytes an
   entry).
5. **The whole cluster lists Inline alone at 15,000 entries a second or more**, summed over its members; europa,
   the Optane and lead weight 2, answers the most pages.
6. **Striped lists within 0.75 and 1.33 times Inline's entries a second**: its rows hold no inline bytes, so its
   whole records are about the size of Inline's fields records.
7. **Inline's listing reads at most 1,000 device bytes an entry on the 970 EVOs**, where F155's walk of one tablet
   at a time read up to 2,167: a client's pages read each executor's tablets in ascending order, so the map's read
   ahead serves the next tablet (O181).
