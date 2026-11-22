# dataset-ordered

`Reading.csv`: six sensors' readings of 100 days each, 600 rows in a scattered day order, for the bench's
ordered arms ([F168](../../../docs/src/features/bench-ordered-scans.md)). `Reading` declares an order, its
sensor placing a partition and its day ordering a sensor's, so an ordered arm reads one sensor's days at a
time. Written by a few lines of Python in F168's change; a row is `sensor,day,value,note`, `value` the day
times ten less the sensor.
