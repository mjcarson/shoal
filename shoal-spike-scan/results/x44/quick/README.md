# X44's quick passes (2026-11-27)

Each pass's record of what it changed on the hosts, in the order the passes ran. Each was a pass of `m23-lab.sh` at
a tenth of `Big` and with short arms, in a LAB of its own under `target/lab/`.

- `x44-quick`: sides A, C and B on 7.0.0-34, the cell a closed loop. It stopped at B. europa's Optane gave four of
  its 31 interrupt-driven queues up to poll queues, which the stop rule then refused on every drive.
- `x44-quickb`: C then B on 7.0.0-34. On B, hyperion's kernel oopsed in device-mapper's polled completion (item 465;
  the evidence is in `../kernel/`), and the capture failed.
- `x44-quick44`: B alone on 7.0.0-44, which ran clean.
- `x44-quickr`: A then C with every side's cell offered one load (F170), after the first rounds stopped at round 2
  when side C's closed-loop cell ran through its feed.

The rounds' own record is `../m23-host-changes.txt`. It holds the first rounds, which stopped at round 2, and then
the rounds again from the line that says so.
