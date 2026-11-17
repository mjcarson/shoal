# f155-ssd-rep3

F155's put and get A/B (2026-11-17), before 81e268cb and after af4efe55, `before after after before`; the record is
[F155's performance](../../../../docs/src/features/listing-fields-apart.md#performance).

Each file is `ab-fetch`'s slim capture with one thing taken out: every member's walk and scan figures in each second's
sample of the nodes (`arms[].runs[].server_series[].scans`), 576 samples a file, which made each file 8.9 MB (item 428)
and which no report of an object A/B reads. Nothing else was changed. `stores-ab-report.py` prints the same, byte for
byte, from these files and from the slims as written, with no flag and with `--latency`, `--memory` and `--rounds`.
They were taken out by this, run on the four files:

```python
import json
import sys

for path in sys.argv[1:]:
    with open(path) as f:
        capture = json.load(f)
    for arm in capture["arms"]:
        for run in arm["runs"]:
            for sample in run.get("server_series") or []:
                sample.pop("scans", None)
    with open(path, "w") as f:
        json.dump(capture, f, separators=(",", ":"))
```
