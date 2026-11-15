# 407. A cluster's scan page that waited lost what its wait came to: its boundary unheld, a moved tablet unseen, its figures, its deadline

## Symptom

Four smaller defects of a cluster's scan page on its way through its waits ([F152](../../features/cluster-scan-pages.md)):

- **A tablet's capture was held to its group's need, not to the boundary its answer named**: a group with nothing to
  wait for at `One` was read with no floor at all. Nothing stopped a capture below the boundary but the copy's own
  applied index never going back, which no path breaks today.
- **A tablet moved into another group while its page read was read from the new group's copy** under the old group's
  floor, barrier and boundary, and its answer named the old group.
- **Figures lost on the wait path**: groups refused at once at the page's first judgment, frozen or far short of their
  floor, were not counted when the page waited on others; a page whose draw was shed after its wait was answered with
  no count; and a page given up during its wait was not counted as given up.
- **A page that waited had its deadline start again** when it came back to be read, so it could take its wait and a
  whole deadline more, twice what its client asked.

## Cause

`page_copies` set each tablet's `at_least` to its group's need; `PageTask::take` never compared a tablet's page's group
with the one its page judged; `PageCopies::Wait` carried only the waits, the wait task answered a shed draw itself and
returned silently once given up; and the page's task was admitted with a fresh clock (`shoal-core/src/server/shard/scan.rs`).

## Evidence

Found by a fresh reader's review of F152 (2026-11-15), **established by reading the source**. Not reproduced: the first
needs a copy's applied index to go back, and the second a tablet given to another group, which nothing does today; the
last two are counts and a bound no answer shows.

## The fix

- **A tablet is read at or past its group's boundary**, the copy's applied index at the page's admission, which is at or
  past its need; the walk refuses a capture below it as it refuses one below a floor.
- **A tablet whose page came from another group than its page judged is refused `Unavailable`** where it stands, its
  partitions dropped, and the page goes on.
- **The wait carries what the first judgment refused at once** (`PageCopies::Wait { failed, floors_refused }`), which
  stays refused and is counted when the page is admitted; **a draw shed after the wait, and a page given up during it,
  go back to the host** (`Waited::refusal`, `Waited::abandoned`), which answers and counts them as any page's.
- **A page's deadline counts from its first admission** (`Waited::began`).

## Alternatives rejected

- **A boundary taken at each tablet's capture**, as the walk's own is. A group whose tablets were all empty has none, and
  M25's plan put the boundary at admission for that reason; holding the capture to it keeps the two one.

## Invariants to uphold

- **No capture of a cluster's page is below the boundary its answer names for the group.**
- **A tablet is answered from the group its page judged it in, or refused.**
- **Every page's end is counted on its host**, a waited one's as any other's, and **its deadline is its client's**.

## Still open

A page whose class filled while it waited is shed when it comes back, its barriers taken for nothing; its next ask
takes them again. Holding a place for a waiting page would hold the class for a partitioned leader's round, which F152
chose against.

## Tests

None of its own: none of the four can be made to happen through the fixture. F152's rows run every path the fix touches.

## Related

- [F152](../../features/cluster-scan-pages.md), the page and its waits.
- [Resolved #405](scan-waits-shared.md) and [#406](scan-barrier-apply-bounded.md), found by the same review.
