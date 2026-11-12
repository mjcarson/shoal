# M24's reference cell before and after: predictions

Written 2026-11-12, before either side was built or run.

The sides are `5a1c162f`, the last commit before M24's first, and `01950968`, M24 as built with its
exit review's fixes. What M24 put on a query's path is one comparison of a frame's type in the read
relay, one arm in the shard loop's dispatch, a capability bit at the hello and one arm in the
client's frame reader. None of it allocates, takes a lock or reads a clock.

1. **The reference cell, `macro/grid/unsorted/r50/1024`**: every figure within, the two sides'
   ranges overlapping. Its rate is bound by its writes' syncs, about 7 ms each on titan's 970 EVO.
2. **Reads alone, `macro/grid/unsorted/r100/1024`**: every figure within. If any figure moves it is
   the reads' mean, by under 2%, and it would be the larger enums' layout rather than the comparison.
3. **The storage-free control, `macro/get_ephemeral`**: every figure within.

What would make these wrong: a `ServerMsg` or `ClientMsg` that grew past a cache line with its new
variant, so every message a loop takes costs a larger move; or the relay's new arm ahead of the
query arm with a branch the predictor loses. Either would show in arm 2 and 3 before arm 1.
