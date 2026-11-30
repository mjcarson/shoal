"""What O181 should do to a Zen1 shard's map reads under a cluster's client pages, simulated before the A/B

One run of a shard's archive map, its tablets laid out in key order at a number of index pages a tablet. A member's lane
is a share of the shard's tablets, shuffled, and a page takes 64 of them at a time and reads them in ascending order, each
tablet's walk reading the pages its range lies on through a scans' cache of 256 pages (1 MiB). Side A reads sixteen pages
a read past a walk's tablet; side B reads every page of its own tablet and on through the pages of its page's later tablets
that begin within the same sixteen, never past the last of them. Prints, for a few layouts, each side's KiB a read and
side B's bytes and reads against side A's.

    python3 -I shoal-spike-scan/results/o181/readahead-sim.py
"""

import random
from collections import OrderedDict

# a read's most pages, SCAN_PAGES
WINDOW = 16
# the tablets of a page, the cluster driver's BATCH
BATCH = 64
# the scans' cache, in 4 KiB pages
CACHE_PAGES = 256


def simulate(side, tablets=820, pages_a_tablet=1.7, lane_share=1 / 3, seed=1):
    """One shard's walks of its lane's tablets, a page of BATCH at a time

    Returns the reads and the pages they read.

    Arguments:
        side: "A" to read sixteen pages past a tablet, "B" to read on only through the page's later tablets
        tablets: how many tablets the shard holds
        pages_a_tablet: how many index pages a tablet takes in the run
        lane_share: the share of the shard's tablets its member's lane holds
        seed: what the lane's order is drawn from
    """
    rng = random.Random(seed)
    pages = int(tablets * pages_a_tablet)

    # the page a key lies on, a key in tablet units
    def page_of(key):
        return min(pages - 1, int(key * pages_a_tablet))

    # the lane's tablets on this shard, shuffled as the driver deals them
    lane = [tablet for tablet in range(tablets) if rng.random() < lane_share]
    rng.shuffle(lane)
    cache = OrderedDict()
    reads = read_pages = 0
    for at in range(0, len(lane), BATCH):
        # a page's tablets, read in ascending order
        batch = sorted(lane[at:at + BATCH])
        for index, tablet in enumerate(batch):
            start, end = page_of(tablet), page_of(tablet + 0.999999) + 1
            page = start
            while page < end:
                # a page read ahead earlier comes from the cache
                if page in cache:
                    cache.move_to_end(page)
                    page += 1
                    continue
                if side == "A":
                    last = min(pages, page + WINDOW)
                else:
                    # its own pages, then on through the page's later tablets that begin within the read
                    last, window = end, min(pages, page + WINDOW)
                    for later in batch[index + 1:]:
                        if last >= window or page_of(later) >= window:
                            break
                        last = max(last, min(page_of(later + 0.999999) + 1, window))
                count = min(last - page, WINDOW)
                reads += 1
                read_pages += count
                # the range's last page and every page past it are kept
                for kept in range(page, page + count):
                    if kept + 1 >= end:
                        cache[kept] = True
                        cache.move_to_end(kept)
                        while len(cache) > CACHE_PAGES:
                            cache.popitem(last=False)
                page = min(page + count, end)
    return reads, read_pages


def main():
    """Print each layout's figures"""
    for pages_a_tablet in (1.0, 1.7, 2.5):
        for lane_share in (0.25, 1 / 3, 0.5):
            a_reads, a_pages = simulate("A", pages_a_tablet=pages_a_tablet, lane_share=lane_share)
            b_reads, b_pages = simulate("B", pages_a_tablet=pages_a_tablet, lane_share=lane_share)
            print(f"{pages_a_tablet} pages a tablet, lane {lane_share:.2f}: KiB a read A {a_pages * 4 / a_reads:.1f}, "
                  f"B {b_pages * 4 / b_reads:.1f}; B's bytes {b_pages / a_pages:.2f} of A's, its reads {b_reads / a_reads:.2f}")


if __name__ == "__main__":
    main()
