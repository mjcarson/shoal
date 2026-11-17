# F155 on the lab: predictions

Written on 2026-11-17, before any lab run, from [X19's E3](../../../docs/src/future-work/scans/the-edges.md#e3-a-listing-of-inline-objects)
and F155's in-process figures ([its performance](../../../docs/src/features/listing-fields-apart.md#performance)).
Each is judged against the run's record once it is in.

## The listing, whole and of fields alone (`listing-fields-lab.sh`)

Buckets L1k (262,144 objects, 64 a tablet), L16k (262,144, 64 a tablet) and L64k (16,384, 4 a tablet), each
walked a tablet a page on titan and on europa, at the product's pace, whole and of fields alone, four rounds.

1. **Every entry is listed both ways**, and every page of a fields walk says it read fields alone.
2. **A whole walk reads what X19's did an entry**, within 10% on titan: about 1,514 device bytes at 1 KiB, 18,139
   at 16 KiB and 68,988 at 64 KiB.
3. **A fields walk reads under 1,000 device bytes an entry at every size**, and under 600 for the two buckets of
   sixty-four objects a tablet, whose pages read their fields records in fewer blocks an entry than the in-process
   walk of one object a tablet did (691 to 873).
4. **At the pace, titan lists L16k at least four times as fast for fields alone**: by X19's fit, a page of 64
   whole 16 KiB entries is about 1.2 MB and 1.7 ms of device time, one of their fields records about 22 KB and
   0.33 ms.
5. **L1k gains little for fields alone, at most 1.5 times**: its whole page is about 100 KB, already near a page's
   floor of about 0.3 ms.
6. **L64k gains between 1.3 and 3 times**: four 64 KiB entries a page, about 270 KB whole.
7. **Europa's figures follow titan's** in bytes an entry, within 10%, and list faster on its Optane both ways.

## A put's cost, before and after (`stores-lab.sh ab-start`)

Shoal alone, the commit before F155 against F155's last code commit, `before after after before`, put and get of
1 KiB and 16 KiB objects held inline at the default threshold.

8. **Puts are within their ranges either side** at both sizes: a merge writes about 336 bytes more a row, beside a
   whole record of 1,344 at 1 KiB and 16,720 at 16 KiB, off a put's path.
9. **Gets are within their ranges either side**: a get reads the whole record, as before.
