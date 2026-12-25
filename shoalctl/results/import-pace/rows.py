#!/usr/bin/env python3
"""Write a CSV of rows to import, the same bytes every time.

Usage: rows.py narrow|wide <rows> <file>
"""

import csv
import random
import sys

kind, rows, path = sys.argv[1], int(sys.argv[2]), sys.argv[3]
rng = random.Random(7)
words = ["".join(rng.choices("abcdefghijklmnopqrstuvwxyz", k=rng.randint(3, 9))) for _ in range(2000)]


def text(size):
    """Words up to about a size"""
    said = ""
    while len(said) < size:
        said += rng.choice(words) + " "
    return said.strip()


with open(path, "w", newline="") as out:
    write = csv.writer(out)
    if kind == "narrow":
        # twenty thousand keywords, each a partition
        write.writerow(["keyword", "order", "title", "id"])
        for at in range(rows):
            title = text(16)
            write.writerow([f"keyword {at % 20000}", f"{title}\x1f{at:010}", title, at])
    else:
        write.writerow(
            "id title vote_average vote_count status release_date revenue runtime adult backdrop_path budget homepage imdb_id "
            "original_language original_title overview popularity poster_path tagline genres production_companies "
            "production_countries spoken_languages keywords".split()
        )
        for at in range(rows):
            title = text(16)
            write.writerow(
                [at, title, 6.5, 120, "Released", "2001-12-07", 0, 116, "false", "/b.jpg", 0, "", "tt0", "en", title, text(1500),
                 0.5, "/p.jpg", text(40), '["Crime"]', "[]", "[]", "[]", '["heist"]']
            )
