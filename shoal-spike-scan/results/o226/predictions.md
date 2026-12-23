# O226: predictions, written before the before-and-after runs

Written 2026-12-22, after the bisect and before any run of the fix. The fix: [`KeyEncodings::narrowed`](code:shoal-proto/src/shared/key_names.rs::KeyEncodings::narrowed) finds each
identity it keeps by a search of the names' ordered identities, so a get's partition parked on a disk read, narrowed
to its own identity, reads its own names alone where it read every name of the get (`fb0da259`, item 453).

The harness is `archived_gets_timed` (the README's source), a get of 1,000 one-row partitions of 1 KiB on one shard,
timed a get at a time; the figure is the median of gets 2 to 10 of a phase, `first` (after the restart that merged
the rows, O226's own) and `cold` (after restarts that merged nothing).

| Side | Host, profile | Predicted | Why |
| --- | --- | --- | --- |
| HEAD `7828ae37` | europa, debug | 76 to 79 ms | as measured at `8cb6ec87` and HEAD before this |
| the fix | europa, debug | 36 to 40 ms | the narrowing's 40 µs a partition gone; what is left of item 453's names (the narrowed get's three buffers, a key's name written and searched at its load) is a few µs a partition at most |
| HEAD | europa, release | 8.9 to 9.2 ms | as O226 measured at `8cb6ec87` |
| the fix | europa, release | within #338's 7.2 to 8.1 ms, and below HEAD's, the intervals disjoint | the 1.2 µs a partition of the narrowing gone |
| `9a5fd046` (#338) | europa, both | debug 35 to 38 ms, release 7.2 to 8.1 ms | as measured |
| the fix against #338 | titan, release | within a tenth of #338's, below HEAD's | a Zen1 core pays the narrowing's reads more slowly, so HEAD's gap is wider there and the fix's gain larger |

A get of one key narrowed to itself read its one name before and reads it now, so a get of few keys, and every arm
of O217 but a fanout over evicted keys, is predicted unchanged; none is measured here.
