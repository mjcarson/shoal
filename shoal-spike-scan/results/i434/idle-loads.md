# Item 434: the probes beside each load at idle

Run 2026-11-22 on europa between the trace and pin legs, by [idle-loads.sh](idle-loads.sh): 20 s a load, a memory probe
on each CCD (cpus 20 and 9) and a register probe (cpu 10), each keeping its gaps past 20 µs. The tmdb node ran beside
them, idle, on its own cpus. Under X21's load the same probes stalled past 50 µs 4 to 10 times a second each, and past
100 µs 0.4 to 1.2 times ([the trace leg's report](report.md)).

| Load | Probe | Seconds | Gaps past 20 µs | past 50 µs | past 100 µs | Longest, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| none | memory, CCD0 | 20 | 17 | 2 | 0 | 93 |
| none | memory, CCD1 | 20 | 3 | 2 | 0 | 93 |
| none | register | 20 | 1 | 0 | 0 | 44 |
| six busy loops | memory, CCD0 | 20 | 9 | 0 | 0 | 33 |
| six busy loops | memory, CCD1 | 20 | 7 | 0 | 0 | 23 |
| six busy loops | register | 20 | 0 | 0 | 0 | 0 |
| four dd streams | memory, CCD0 | 20 | 104 | 0 | 0 | 44 |
| four dd streams | memory, CCD1 | 20 | 148 | 5 | 0 | 88 |
| four dd streams | register | 20 | 13 | 1 | 1 | 150 |
| fio's direct writes | memory, CCD0 | 20 | 5 | 0 | 0 | 21 |
| fio's direct writes | memory, CCD1 | 20 | 1 | 0 | 0 | 26 |
| fio's direct writes | register | 20 | 1 | 1 | 0 | 73 |
| a busy loop on every free cpu | memory, CCD0 | 20 | 1 | 0 | 0 | 21 |
| a busy loop on every free cpu | memory, CCD1 | 20 | 1 | 0 | 0 | 25 |
| a busy loop on every free cpu | register | 20 | 0 | 0 | 0 | 0 |
| all of them together | memory, CCD0 | 20 | 21 | 0 | 0 | 30 |
| all of them together | memory, CCD1 | 19 | 115 | 1 | 0 | 54 |
| all of them together | register | 20 | 1 | 0 | 0 | 20 |

No load brings what X21's does. The memory-bandwidth streams bring many short gaps, 20 to 50 µs, which is queueing
behind the streams, but almost none past 50 µs. A probes round of X21's load with `/proc/vmstat` read every second
beside it showed the probes' gaps past 50 µs steady at 4 to 10 a second through phases of page faulting, of huge page
faults and of neither. Memory compaction's bursts, 30,000 to 225,000 pages migrated in a second, added more: 20 to 57
in such a second.
