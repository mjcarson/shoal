# What an import's pace is expected to do

Written on 2026-12-25, before any run on the lab. Side A keeps 32 bundles of 100 rows in flight, and side B follows the cluster.

1. **Fast storage, narrow rows: B is at least as fast as A**, its median 1.0 to 1.5 times A's. B ends with more than 3,200 rows in flight, or with fewer
   and the same rate.
2. **Fast storage, wide rows: no difference**, the client's own reading and binding of rows being what is slow.
3. **Disks: B is as fast as A within 5 percent**, a commit being a flush that takes any number of rows.
4. **Disks: A sheds writes and B sheds fewer.** This is the least sure. A group's gate lets 1,024 writes in at first and refuses one only once it has
   waited a quarter of its budget, so 3,200 rows over every group may shed nothing at all. If A sheds nothing, the disks here do not show that B sheds
   fewer, and nothing is to be made of a tie at nothing.
5. **Neither side sheds on fast storage.**

A difference is a result only where the two sides' ranges are disjoint.
