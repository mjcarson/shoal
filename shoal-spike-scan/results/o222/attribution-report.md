# O222's attribution: side A alone, two side-rounds

Printed by `python3 -I shoal-spike-scan/results/o222/report.py target/lab/o222/captures-attribution` (2026-12-21); quoted by [the record](report.md).

## The hand-off's steps in the loop profile, over the measured windows

| side | member | kind | mean µs | top | steps | past 128 µs | past 256 µs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | europa | step:handoff | 25.9 [25.6, 26.1] | 128 µs | 384 | 0 | 0 |
| A | europa | handoff:finish | 23.1 [21.7, 24.5] | 32 µs | 12 | 0 | 0 |
| A | europa | handoff:faulted | 35.4 [34.9, 35.9] | 128 µs | 97 | 0 | 0 |
| A | europa | handoff:clean | 22.6 [22.4, 22.8] | 64 µs | 275 | 0 | 0 |
| A | europa | sweep:frames | 0.1 [0.0, 0.2] | 64 µs | 401222 | 0 | 0 |
| A | hyperion | step:handoff | 47.6 [44.6, 50.5] | 512 µs | 320 | 5 | 2 |
| A | hyperion | handoff:finish | 92.4 [78.8, 106.0] | 512 µs | 10 | 2 | 1 |
| A | hyperion | handoff:faulted | 64.4 [62.6, 66.2] | 512 µs | 118 | 3 | 1 |
| A | hyperion | handoff:clean | 35.3 [35.0, 35.7] | 128 µs | 192 | 0 | 0 |
| A | hyperion | sweep:frames | 1.1 [0.8, 1.9] | 512 µs | 380227 | 1 | 1 |
| A | titan | step:handoff | 49.4 [46.9, 52.0] | 512 µs | 320 | 7 | 5 |
| A | titan | handoff:finish | 66.7 [63.0, 70.4] | 128 µs | 10 | 0 | 0 |
| A | titan | handoff:faulted | 74.1 [73.2, 75.0] | 512 µs | 103 | 7 | 5 |
| A | titan | handoff:clean | 36.4 [33.5, 39.4] | 128 µs | 207 | 0 | 0 |
| A | titan | sweep:frames | 1.1 [0.7, 1.4] | 128 µs | 377257 | 0 | 0 |

| side | member | segments handed | frames | steps that faulted | their faults | steps that reached a region first | regions |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | europa | 12 | 400952 | 100 | 750 | 9 | 9 |
| A | hyperion | 10 | 334570 | 123 | 943 | 3 | 3 |
| A | titan | 10 | 334745 | 104 | 788 | 6 | 6 |

## Every slow step a trace saw, joined to its thread's kernel time inside it

| round | member | origin | wall µs | own cpu µs | minor | regions | sized | finished | huge faults inside | their µs | allocation µs | compaction µs | reclaim µs | verdict |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1A | titan | step | 148 | 149 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 176 | 177 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 315 | 317 | 1 | 1 | 0 | 0 | 1 | 252 | 230 | 0 | 0 | huge fault |
| 1A | titan | step | 176 | 177 | 1 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 453 | 455 | 1 | 1 | 0 | 0 | 1 | 360 | 327 | 0 | 0 | huge fault |
| 1A | titan | step | 141 | 124 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 1A | titan | step | 190 | 192 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | sweep | 142 | 144 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | 0 | sizing |
| 1A | titan | step | 182 | 183 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 227 | 228 | 1 | 1 | 0 | 0 | 1 | 186 | 172 | 0 | 0 | huge fault |
| 1A | titan | step | 378 | 382 | 1 | 1 | 0 | 0 | 1 | 295 | 267 | 0 | 0 | huge fault |
| 1A | titan | sweep | 308 | 310 | 1 | 1 | 1 | 0 | 1 | 227 | 207 | 0 | 0 | huge fault |
| 1A | titan | step | 320 | 322 | 1 | 1 | 0 | 0 | 1 | 254 | 222 | 0 | 0 | huge fault |
| 1A | titan | step | 303 | 304 | 1 | 1 | 0 | 0 | 1 | 240 | 223 | 0 | 0 | huge fault |
| 1A | titan | step | 162 | 163 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 285 | 287 | 1 | 1 | 0 | 0 | 1 | 224 | 205 | 0 | 0 | huge fault |
| 1A | titan | step | 257 | 258 | 1 | 1 | 0 | 0 | 1 | 203 | 183 | 0 | 0 | huge fault |
| 1A | titan | step | 128 | 144 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 1A | titan | sweep | 304 | 307 | 1 | 1 | 1 | 0 | 1 | 229 | 209 | 0 | 0 | huge fault |
| 1A | hyperion | step | 250 | 251 | 1 | 1 | 0 | 0 | 1 | 201 | 185 | 0 | 0 | huge fault |
| 1A | hyperion | step | 157 | 158 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 187 | 188 | 4 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 320 | 322 | 1 | 1 | 0 | 0 | 1 | 260 | 239 | 0 | 0 | huge fault |
| 1A | hyperion | step | 186 | 187 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 195 | 196 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 178 | 180 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | sweep | 358 | 360 | 1 | 1 | 2 | 0 | 1 | 263 | 244 | 0 | 0 | huge fault |
| 1A | hyperion | step | 254 | 256 | 1 | 1 | 0 | 0 | 1 | 193 | 174 | 0 | 0 | huge fault |
| 1A | hyperion | step | 246 | 247 | 1 | 1 | 0 | 0 | 1 | 197 | 176 | 0 | 0 | huge fault |
| 1A | hyperion | sweep | 341 | 344 | 1 | 1 | 1 | 0 | 1 | 267 | 243 | 0 | 0 | huge fault |
| 1A | hyperion | step | 247 | 248 | 1 | 1 | 0 | 0 | 1 | 198 | 179 | 0 | 0 | huge fault |
| 1A | hyperion | step | 278 | 279 | 1 | 0 | 0 | 1 | 1 | 204 | 186 | 0 | 0 | huge fault |
| 2A | titan | step | 310 | 312 | 1 | 1 | 0 | 0 | 1 | 238 | 215 | 0 | 0 | huge fault |
| 2A | titan | step | 141 | 142 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | titan | step | 276 | 277 | 1 | 1 | 0 | 0 | 1 | 221 | 201 | 0 | 0 | huge fault |
| 2A | titan | step | 187 | 189 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | titan | step | 337 | 339 | 1 | 1 | 0 | 0 | 1 | 261 | 236 | 0 | 0 | huge fault |
| 2A | titan | step | 415 | 417 | 1 | 1 | 0 | 0 | 1 | 334 | 306 | 0 | 0 | huge fault |
| 2A | titan | step | 202 | 204 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | titan | step | 197 | 199 | 1 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | titan | step | 358 | 360 | 1 | 1 | 0 | 0 | 1 | 294 | 275 | 0 | 0 | huge fault |
| 2A | titan | step | 202 | 208 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | titan | step | 291 | 292 | 1 | 1 | 0 | 0 | 1 | 222 | 205 | 0 | 0 | huge fault |
| 2A | titan | step | 367 | 370 | 1 | 1 | 0 | 0 | 1 | 284 | 254 | 0 | 0 | huge fault |
| 2A | titan | step | 142 | 143 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | titan | sweep | 407 | 411 | 1 | 1 | 1 | 0 | 1 | 293 | 265 | 0 | 0 | huge fault |
| 2A | titan | step | 257 | 258 | 1 | 1 | 0 | 0 | 1 | 210 | 187 | 0 | 0 | huge fault |
| 2A | titan | step | 314 | 315 | 1 | 1 | 0 | 0 | 1 | 242 | 209 | 0 | 0 | huge fault |
| 2A | titan | step | 248 | 249 | 1 | 1 | 0 | 0 | 1 | 199 | 170 | 0 | 0 | huge fault |
| 2A | titan | step | 378 | 380 | 1 | 1 | 0 | 0 | 1 | 297 | 275 | 0 | 0 | huge fault |
| 2A | hyperion | step | 152 | 153 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | hyperion | step | 456 | 460 | 2 | 1 | 0 | 0 | 1 | 363 | 331 | 0 | 0 | huge fault |
| 2A | hyperion | step | 153 | 154 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | hyperion | step | 172 | 173 | 3 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | hyperion | sweep | 398 | 402 | 1 | 1 | 4 | 0 | 1 | 296 | 273 | 0 | 0 | huge fault |
| 2A | hyperion | step | 180 | 181 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | hyperion | step | 144 | 145 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 2A | hyperion | step | 167 | 168 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | hyperion | step | 365 | 367 | 1 | 1 | 0 | 0 | 1 | 298 | 275 | 0 | 0 | huge fault |
| 2A | hyperion | step | 331 | 334 | 1 | 1 | 0 | 0 | 1 | 250 | 230 | 0 | 0 | huge fault |
| 2A | hyperion | step | 158 | 160 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 2A | hyperion | step | 181 | 182 | 6 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2A | hyperion | step | 261 | 262 | 1 | 1 | 0 | 0 | 1 | 206 | 185 | 0 | 0 | huge fault |
| 2A | hyperion | step | 129 | 130 | 1 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |

## Verdicts, by side and member

| side | member | verdicts |
| --- | --- | --- |
| A | hyperion | finish 12, huge fault 13, walk 2 |
| A | titan | finish 12, huge fault 22, sizing 1, walk 2 |

## The steps' threads' huge faults over each trace

| round | member | slow steps traced | slow steps outside the trace | huge faults inside a slow step | outside one |
| --- | --- | --- | --- | --- | --- |
| 1A | europa | 0 | 0 | 0 | 0 |
| 1A | titan | 19 | 0 | 10 | 551 |
| 1A | hyperion | 13 | 0 | 8 | 544 |
| 2A | europa | 0 | 0 | 0 | 0 |
| 2A | titan | 18 | 0 | 12 | 545 |
| 2A | hyperion | 14 | 0 | 5 | 541 |

## Each host's free 2 MiB blocks as each round's trace began and ended

| round | host | at its start | at its end |
| --- | --- | --- | --- |
| 1A | europa | 1115 | 323 |
| 1A | hyperion | 678 | 17 |
| 1A | titan | 740 | 2 |
| 2A | europa | 758 | 212 |
| 2A | hyperion | 421 | 3 |
| 2A | titan | 511 | 10 |