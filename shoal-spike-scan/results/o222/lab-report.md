# O222's before and after: the hand-off's steps, joined to their kernel traces

Printed by `python3 -I shoal-spike-scan/results/o222/report.py target/lab/o222/captures` (2026-12-21); quoted by [the record](report.md).

## The hand-off's steps in the loop profile, over the measured windows

| side | member | kind | mean µs | top | steps | past 128 µs | past 256 µs |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | europa | step:handoff | 28.8 [27.3, 29.9] | 128 µs | 768 | 0 | 0 |
| A | europa | handoff:finish | 23.8 [22.8, 26.2] | 64 µs | 24 | 0 | 0 |
| A | europa | handoff:faulted | 33.6 [32.7, 34.4] | 128 µs | 414 | 0 | 0 |
| A | europa | handoff:clean | 22.6 [22.4, 23.3] | 64 µs | 330 | 0 | 0 |
| A | europa | sweep:frames | 0.1 [0.0, 0.2] | 256 µs | 801554 | 1 | 0 |
| A | hyperion | step:handoff | 45.4 [36.5, 52.8] | 512 µs | 640 | 9 | 8 |
| A | hyperion | handoff:finish | 92.6 [50.6, 128.4] | 512 µs | 20 | 2 | 2 |
| A | hyperion | handoff:faulted | 66.8 [66.0, 120.9] | 512 µs | 142 | 7 | 6 |
| A | hyperion | handoff:clean | 36.3 [33.6, 37.9] | 128 µs | 478 | 0 | 0 |
| A | hyperion | sweep:frames | 1.0 [0.7, 1.7] | 512 µs | 762656 | 1 | 1 |
| A | titan | step:handoff | 45.3 [44.0, 51.5] | 512 µs | 640 | 11 | 7 |
| A | titan | handoff:finish | 78.0 [52.8, 152.8] | 512 µs | 20 | 3 | 2 |
| A | titan | handoff:faulted | 65.2 [57.7, 73.4] | 512 µs | 196 | 8 | 5 |
| A | titan | handoff:clean | 35.5 [34.3, 39.3] | 128 µs | 424 | 0 | 0 |
| A | titan | sweep:frames | 1.1 [0.7, 1.7] | 1024 µs | 759471 | 4 | 2 |
| B | europa | step:handoff | 23.1 [22.7, 23.3] | 64 µs | 768 | 0 | 0 |
| B | europa | handoff:finish | 21.5 [20.8, 21.7] | 32 µs | 24 | 0 | 0 |
| B | europa | handoff:clean | 23.1 [22.8, 23.4] | 64 µs | 744 | 0 | 0 |
| B | europa | sweep:frames | 0.1 [0.0, 0.2] | 64 µs | 807315 | 0 | 0 |
| B | hyperion | step:handoff | 36.0 [33.6, 38.2] | 128 µs | 640 | 0 | 0 |
| B | hyperion | handoff:finish | 78.0 [73.2, 83.8] | 128 µs | 20 | 0 | 0 |
| B | hyperion | handoff:clean | 34.5 [32.1, 37.1] | 128 µs | 620 | 0 | 0 |
| B | hyperion | sweep:frames | 1.0 [0.6, 1.4] | 256 µs | 766189 | 2 | 0 |
| B | titan | step:handoff | 35.1 [34.9, 40.9] | 128 µs | 640 | 0 | 0 |
| B | titan | handoff:finish | 83.1 [72.4, 90.8] | 128 µs | 20 | 0 | 0 |
| B | titan | handoff:clean | 33.7 [33.4, 39.3] | 128 µs | 620 | 0 | 0 |
| B | titan | sweep:frames | 1.0 [0.7, 1.5] | 128 µs | 762778 | 0 | 0 |

| side | member | segments handed | frames | steps that faulted | their faults | steps that reached a region first | regions |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | europa | 24 | 801927 | 425 | 3311 | 13 | 13 |
| A | hyperion | 20 | 669388 | 148 | 1108 | 10 | 10 |
| A | titan | 20 | 669249 | 200 | 1528 | 10 | 10 |
| B | europa | 24 | 801872 | 0 | 0 | 9 | 9 |
| B | hyperion | 20 | 669384 | 1 | 1 | 13 | 13 |
| B | titan | 20 | 669198 | 1 | 1 | 11 | 11 |

## Every slow step a trace saw, joined to its thread's kernel time inside it

| round | member | origin | wall µs | own cpu µs | minor | regions | sized | finished | huge faults inside | their µs | allocation µs | compaction µs | reclaim µs | verdict |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1A | europa | step | 132 | 132 | 1 | 1 | 0 | 0 | 1 | 97 | 87 | 0 | 0 | huge fault |
| 1A | titan | step | 298 | 301 | 1 | 1 | 0 | 0 | 1 | 222 | 203 | 0 | 0 | huge fault |
| 1A | titan | step | 176 | 177 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 160 | 73 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 1A | titan | step | 214 | 215 | 3 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | sweep | 399 | 403 | 1 | 1 | 4 | 0 | 1 | 285 | 259 | 0 | 0 | huge fault |
| 1A | titan | step | 153 | 154 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 191 | 192 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 430 | 433 | 1 | 1 | 0 | 0 | 1 | 335 | 307 | 0 | 0 | huge fault |
| 1A | titan | step | 192 | 193 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 393 | 397 | 1 | 1 | 0 | 0 | 1 | 306 | 278 | 0 | 0 | huge fault |
| 1A | titan | step | 149 | 150 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | sweep | 355 | 358 | 1 | 1 | 1 | 0 | 1 | 253 | 233 | 0 | 0 | huge fault |
| 1A | titan | step | 151 | 152 | 1 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 145 | 147 | 6 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | titan | step | 252 | 253 | 1 | 1 | 0 | 0 | 1 | 200 | 182 | 0 | 0 | huge fault |
| 1A | titan | step | 224 | 224 | 1 | 1 | 0 | 0 | 1 | 180 | 164 | 0 | 0 | huge fault |
| 1A | titan | step | 260 | 262 | 1 | 1 | 0 | 0 | 1 | 213 | 180 | 0 | 0 | huge fault |
| 1A | hyperion | step | 176 | 177 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 179 | 185 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 320 | 322 | 1 | 1 | 0 | 0 | 1 | 262 | 233 | 0 | 0 | huge fault |
| 1A | hyperion | step | 151 | 152 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 323 | 324 | 1 | 1 | 0 | 0 | 1 | 253 | 229 | 0 | 0 | huge fault |
| 1A | hyperion | step | 168 | 169 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 253 | 254 | 1 | 1 | 0 | 0 | 1 | 200 | 183 | 0 | 0 | huge fault |
| 1A | hyperion | step | 159 | 160 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 338 | 340 | 1 | 1 | 0 | 0 | 1 | 261 | 238 | 0 | 0 | huge fault |
| 1A | hyperion | step | 129 | 130 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 323 | 324 | 1 | 1 | 0 | 0 | 1 | 261 | 240 | 0 | 0 | huge fault |
| 1A | hyperion | step | 131 | 132 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 1A | hyperion | step | 140 | 141 | 8 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 1A | hyperion | step | 207 | 208 | 6 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 1A | hyperion | step | 369 | 371 | 1 | 1 | 0 | 0 | 1 | 288 | 259 | 0 | 0 | huge fault |
| 1A | hyperion | step | 363 | 365 | 1 | 1 | 0 | 0 | 1 | 256 | 227 | 0 | 0 | huge fault |
| 1A | hyperion | step | 294 | 296 | 1 | 1 | 0 | 0 | 1 | 227 | 203 | 0 | 0 | huge fault |
| 2B | titan | step | 339 | 342 | 1 | 1 | 0 | 0 | 1 | 260 | 239 | 0 | 0 | huge fault |
| 2B | titan | step | 175 | 176 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | titan | sweep | 461 | 464 | 1 | 1 | 4 | 0 | 1 | 332 | 302 | 0 | 0 | huge fault |
| 2B | titan | step | 146 | 147 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | titan | step | 180 | 181 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | titan | step | 439 | 446 | 1 | 1 | 0 | 0 | 1 | 334 | 310 | 0 | 0 | huge fault |
| 2B | titan | step | 219 | 220 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | titan | step | 374 | 377 | 1 | 1 | 0 | 0 | 1 | 290 | 266 | 0 | 0 | huge fault |
| 2B | titan | step | 180 | 181 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | titan | step | 137 | 138 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | titan | step | 150 | 151 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | hyperion | step | 294 | 297 | 1 | 1 | 0 | 0 | 1 | 233 | 214 | 0 | 0 | huge fault |
| 2B | hyperion | step | 194 | 195 | 1 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | hyperion | step | 418 | 420 | 1 | 1 | 0 | 0 | 1 | 277 | 258 | 0 | 0 | huge fault |
| 2B | hyperion | step | 214 | 217 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | hyperion | step | 362 | 366 | 1 | 1 | 0 | 0 | 1 | 281 | 255 | 0 | 0 | huge fault |
| 2B | hyperion | step | 175 | 176 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | hyperion | step | 227 | 229 | 1 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | hyperion | step | 395 | 399 | 1 | 1 | 0 | 0 | 1 | 299 | 274 | 0 | 0 | huge fault |
| 2B | hyperion | step | 242 | 243 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 2B | hyperion | step | 135 | 136 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | titan | sweep | 266 | 268 | 1 | 1 | 1 | 0 | 1 | 194 | 177 | 0 | 0 | huge fault |
| 3B | titan | step | 167 | 168 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | titan | step | 224 | 225 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | titan | step | 296 | 298 | 1 | 1 | 0 | 0 | 1 | 225 | 204 | 0 | 0 | huge fault |
| 3B | titan | step | 177 | 178 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | titan | sweep | 462 | 465 | 1 | 1 | 3 | 0 | 1 | 345 | 322 | 0 | 0 | huge fault |
| 3B | titan | step | 177 | 178 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | titan | step | 398 | 400 | 1 | 1 | 0 | 0 | 1 | 318 | 289 | 0 | 0 | huge fault |
| 3B | titan | step | 283 | 285 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | titan | step | 136 | 137 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | titan | step | 158 | 158 | 0 | 1 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | hyperion | step | 344 | 346 | 1 | 1 | 0 | 0 | 1 | 279 | 251 | 0 | 0 | huge fault |
| 3B | hyperion | step | 176 | 177 | 2 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | hyperion | step | 265 | 266 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | hyperion | step | 159 | 160 | 3 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | hyperion | step | 370 | 373 | 1 | 1 | 0 | 0 | 1 | 288 | 261 | 0 | 0 | huge fault |
| 3B | hyperion | step | 227 | 228 | 1 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | hyperion | sweep | 506 | 512 | 1 | 1 | 4 | 0 | 1 | 364 | 338 | 0 | 0 | huge fault |
| 3B | hyperion | step | 178 | 180 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | hyperion | step | 170 | 171 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 3B | hyperion | step | 129 | 131 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | step | 412 | 415 | 1 | 1 | 0 | 0 | 1 | 324 | 286 | 0 | 0 | huge fault |
| 4A | titan | step | 166 | 168 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | step | 186 | 187 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | step | 321 | 323 | 1 | 1 | 0 | 0 | 1 | 252 | 230 | 0 | 0 | huge fault |
| 4A | titan | step | 162 | 163 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | sweep | 377 | 381 | 1 | 1 | 1 | 0 | 1 | 276 | 255 | 0 | 0 | huge fault |
| 4A | titan | step | 184 | 185 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | step | 214 | 215 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | step | 157 | 159 | 6 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | step | 214 | 215 | 1 | 1 | 0 | 0 | 1 | 174 | 159 | 0 | 0 | huge fault |
| 4A | titan | step | 298 | 300 | 1 | 1 | 0 | 0 | 1 | 237 | 213 | 0 | 0 | huge fault |
| 4A | titan | step | 134 | 135 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | step | 135 | 136 | 6 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | titan | sweep | 428 | 433 | 1 | 1 | 1 | 0 | 1 | 314 | 289 | 0 | 0 | huge fault |
| 4A | titan | step | 308 | 309 | 1 | 1 | 0 | 0 | 1 | 243 | 220 | 0 | 0 | huge fault |
| 4A | titan | step | 133 | 134 | 7 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | hyperion | step | 256 | 257 | 1 | 1 | 0 | 0 | 1 | 206 | 189 | 0 | 0 | huge fault |
| 4A | hyperion | step | 134 | 135 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | hyperion | step | 291 | 292 | 1 | 1 | 0 | 0 | 1 | 232 | 213 | 0 | 0 | huge fault |
| 4A | hyperion | step | 144 | 145 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | hyperion | step | 263 | 264 | 1 | 1 | 0 | 0 | 1 | 214 | 198 | 0 | 0 | huge fault |
| 4A | hyperion | step | 213 | 214 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | hyperion | step | 502 | 504 | 1 | 1 | 0 | 0 | 1 | 417 | 387 | 0 | 0 | huge fault |
| 4A | hyperion | step | 283 | 284 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | hyperion | sweep | 406 | 410 | 1 | 1 | 4 | 0 | 1 | 295 | 271 | 0 | 0 | huge fault |
| 4A | hyperion | step | 170 | 171 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | hyperion | step | 168 | 169 | 6 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | hyperion | step | 320 | 321 | 1 | 1 | 0 | 0 | 1 | 246 | 228 | 0 | 0 | huge fault |
| 4A | hyperion | step | 222 | 223 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 4A | hyperion | step | 357 | 358 | 1 | 1 | 3 | 1 | 1 | 206 | 187 | 0 | 0 | huge fault |
| 5A | europa | sweep | 143 | 145 | 1 | 1 | 1 | 0 | 1 | 93 | 81 | 0 | 0 | huge fault |
| 5A | titan | sweep | 323 | 325 | 1 | 1 | 3 | 0 | 1 | 231 | 212 | 0 | 0 | huge fault |
| 5A | titan | step | 164 | 165 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | titan | step | 297 | 298 | 1 | 1 | 0 | 0 | 1 | 237 | 218 | 0 | 0 | huge fault |
| 5A | titan | step | 152 | 153 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | titan | step | 385 | 388 | 1 | 1 | 0 | 0 | 1 | 298 | 270 | 0 | 0 | huge fault |
| 5A | titan | step | 162 | 163 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 5A | titan | step | 183 | 184 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | titan | step | 212 | 213 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | titan | step | 390 | 393 | 1 | 1 | 0 | 0 | 1 | 306 | 279 | 0 | 0 | huge fault |
| 5A | titan | step | 190 | 192 | 1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | titan | step | 133 | 134 | 6 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | titan | step | 302 | 304 | 1 | 1 | 0 | 0 | 1 | 217 | 197 | 0 | 0 | huge fault |
| 5A | titan | step | 218 | 219 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | titan | step | 346 | 348 | 1 | 1 | 0 | 0 | 1 | 266 | 238 | 0 | 0 | huge fault |
| 5A | titan | step | 277 | 279 | 1 | 1 | 0 | 0 | 1 | 227 | 208 | 0 | 0 | huge fault |
| 5A | titan | step | 250 | 251 | 1 | 1 | 0 | 0 | 1 | 201 | 179 | 0 | 0 | huge fault |
| 5A | titan | sweep | 378 | 380 | 1 | 1 | 1 | 0 | 1 | 306 | 287 | 0 | 0 | huge fault |
| 5A | hyperion | step | 336 | 339 | 1 | 1 | 0 | 0 | 1 | 257 | 234 | 0 | 0 | huge fault |
| 5A | hyperion | step | 143 | 144 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | hyperion | step | 158 | 160 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | hyperion | step | 366 | 368 | 1 | 1 | 0 | 0 | 1 | 279 | 253 | 0 | 0 | huge fault |
| 5A | hyperion | step | 188 | 189 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | hyperion | step | 158 | 159 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | hyperion | step | 201 | 203 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | hyperion | step | 378 | 381 | 1 | 1 | 0 | 0 | 1 | 291 | 268 | 0 | 0 | huge fault |
| 5A | hyperion | step | 263 | 264 | 1 | 1 | 0 | 0 | 1 | 203 | 185 | 0 | 0 | huge fault |
| 5A | hyperion | step | 155 | 156 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 5A | hyperion | step | 306 | 308 | 1 | 1 | 0 | 0 | 1 | 247 | 226 | 0 | 0 | huge fault |
| 5A | hyperion | step | 275 | 276 | 1 | 1 | 0 | 0 | 1 | 214 | 194 | 0 | 0 | huge fault |
| 6B | titan | step | 278 | 280 | 1 | 1 | 0 | 0 | 1 | 222 | 204 | 0 | 0 | huge fault |
| 6B | titan | step | 150 | 151 | 1 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | titan | step | 188 | 189 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | titan | step | 336 | 338 | 1 | 1 | 0 | 0 | 1 | 269 | 249 | 0 | 0 | huge fault |
| 6B | titan | step | 160 | 161 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | titan | step | 197 | 198 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | titan | step | 364 | 366 | 1 | 1 | 0 | 0 | 1 | 274 | 251 | 0 | 0 | huge fault |
| 6B | titan | step | 210 | 212 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | titan | step | 132 | 133 | 1 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | hyperion | step | 226 | 227 | 1 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | hyperion | step | 286 | 287 | 1 | 1 | 0 | 0 | 1 | 227 | 208 | 0 | 0 | huge fault |
| 6B | hyperion | step | 196 | 198 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | hyperion | step | 318 | 321 | 1 | 1 | 0 | 0 | 1 | 250 | 221 | 0 | 0 | huge fault |
| 6B | hyperion | step | 180 | 181 | 1 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | hyperion | step | 235 | 243 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | hyperion | step | 196 | 197 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | hyperion | step | 133 | 134 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 6B | hyperion | step | 131 | 133 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | titan | step | 283 | 284 | 1 | 1 | 0 | 0 | 1 | 225 | 205 | 0 | 0 | huge fault |
| 7B | titan | step | 162 | 163 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | titan | step | 213 | 214 | 1 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | titan | step | 237 | 238 | 1 | 1 | 0 | 0 | 1 | 193 | 177 | 0 | 0 | huge fault |
| 7B | titan | step | 154 | 155 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | titan | step | 239 | 240 | 4 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | titan | step | 417 | 421 | 1 | 1 | 0 | 0 | 1 | 333 | 307 | 0 | 0 | huge fault |
| 7B | titan | step | 167 | 169 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | titan | step | 128 | 129 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | hyperion | step | 414 | 417 | 2 | 1 | 0 | 0 | 1 | 342 | 316 | 0 | 0 | huge fault |
| 7B | hyperion | step | 167 | 168 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | hyperion | sweep | 163 | 165 | 8 | 1 | 2 | 0 | 0 | 0 | 0 | 0 | 0 | sizing |
| 7B | hyperion | step | 358 | 360 | 1 | 1 | 0 | 0 | 1 | 300 | 268 | 0 | 0 | huge fault |
| 7B | hyperion | step | 355 | 251 | 1 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | hyperion | step | 239 | 240 | 1 | 1 | 0 | 0 | 1 | 192 | 176 | 0 | 0 | huge fault |
| 7B | hyperion | step | 358 | 359 | 1 | 1 | 0 | 0 | 1 | 282 | 257 | 0 | 0 | huge fault |
| 7B | hyperion | step | 169 | 170 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | hyperion | step | 204 | 205 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | hyperion | step | 410 | 415 | 1 | 1 | 0 | 0 | 1 | 330 | 304 | 0 | 0 | huge fault |
| 7B | hyperion | step | 197 | 199 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 7B | hyperion | step | 146 | 147 | 0 | 1 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | europa | step | 131 | 132 | 1 | 1 | 0 | 0 | 1 | 99 | 89 | 0 | 0 | huge fault |
| 8A | titan | step | 165 | 166 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | titan | step | 288 | 289 | 1 | 1 | 0 | 0 | 1 | 239 | 221 | 0 | 0 | huge fault |
| 8A | titan | step | 201 | 203 | 1 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | titan | step | 206 | 207 | 1 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | titan | step | 237 | 243 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | titan | step | 369 | 371 | 1 | 1 | 0 | 0 | 1 | 296 | 273 | 0 | 0 | huge fault |
| 8A | titan | step | 162 | 163 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | titan | step | 352 | 354 | 1 | 1 | 0 | 0 | 1 | 290 | 267 | 0 | 0 | huge fault |
| 8A | titan | step | 149 | 150 | 1 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | titan | step | 166 | 168 | 6 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | titan | sweep | 423 | 427 | 1 | 1 | 1 | 0 | 1 | 325 | 303 | 0 | 0 | huge fault |
| 8A | titan | sweep | 413 | 417 | 1 | 1 | 1 | 0 | 1 | 320 | 287 | 0 | 0 | huge fault |
| 8A | titan | step | 286 | 287 | 1 | 1 | 0 | 0 | 1 | 230 | 208 | 0 | 0 | huge fault |
| 8A | titan | step | 281 | 282 | 1 | 1 | 0 | 1 | 1 | 201 | 180 | 0 | 0 | huge fault |
| 8A | titan | step | 258 | 260 | 2 | 1 | 0 | 1 | 1 | 179 | 162 | 0 | 0 | huge fault |
| 8A | hyperion | step | 310 | 311 | 1 | 1 | 0 | 0 | 1 | 245 | 219 | 0 | 0 | huge fault |
| 8A | hyperion | step | 155 | 156 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | hyperion | step | 131 | 132 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | walk |
| 8A | hyperion | step | 313 | 315 | 0 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | hyperion | step | 161 | 162 | 0 | 0 | 1 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | hyperion | step | 167 | 168 | 0 | 0 | 2 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | hyperion | step | 203 | 205 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | hyperion | step | 247 | 248 | 1 | 1 | 0 | 0 | 1 | 198 | 184 | 0 | 0 | huge fault |
| 8A | hyperion | step | 152 | 153 | 0 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | hyperion | step | 156 | 157 | 6 | 0 | 3 | 1 | 0 | 0 | 0 | 0 | 0 | finish |
| 8A | hyperion | step | 237 | 238 | 1 | 1 | 0 | 0 | 1 | 188 | 169 | 0 | 0 | huge fault |
| 8A | hyperion | step | 326 | 328 | 1 | 1 | 0 | 0 | 1 | 250 | 230 | 0 | 0 | huge fault |
| 8A | hyperion | step | 342 | 344 | 1 | 1 | 1 | 1 | 1 | 217 | 198 | 0 | 0 | huge fault |
| 8A | hyperion | sweep | 296 | 299 | 1 | 1 | 1 | 0 | 1 | 215 | 198 | 0 | 0 | huge fault |

## Verdicts, by side and member

| side | member | verdicts |
| --- | --- | --- |
| A | europa | huge fault 3 |
| A | hyperion | finish 27, huge fault 27, walk 3 |
| A | titan | finish 31, huge fault 32, walk 2 |
| B | hyperion | finish 26, huge fault 14, sizing 1 |
| B | titan | finish 26, huge fault 14 |

## The steps' threads' huge faults over each trace

| round | member | slow steps traced | slow steps outside the trace | huge faults inside a slow step | outside one |
| --- | --- | --- | --- | --- | --- |
| 1A | europa | 1 | 0 | 1 | 119 |
| 1A | titan | 17 | 0 | 8 | 537 |
| 1A | hyperion | 17 | 0 | 8 | 541 |
| 2B | europa | 0 | 0 | 0 | 0 |
| 2B | titan | 11 | 0 | 4 | 537 |
| 2B | hyperion | 10 | 0 | 4 | 543 |
| 3B | europa | 0 | 0 | 0 | 0 |
| 3B | titan | 11 | 0 | 4 | 538 |
| 3B | hyperion | 10 | 0 | 3 | 546 |
| 4A | europa | 0 | 0 | 0 | 0 |
| 4A | titan | 16 | 0 | 7 | 551 |
| 4A | hyperion | 14 | 0 | 7 | 550 |
| 5A | europa | 1 | 0 | 1 | 123 |
| 5A | titan | 17 | 0 | 9 | 546 |
| 5A | hyperion | 12 | 0 | 6 | 554 |
| 6B | europa | 0 | 0 | 0 | 0 |
| 6B | titan | 9 | 0 | 3 | 533 |
| 6B | hyperion | 9 | 0 | 2 | 538 |
| 7B | europa | 0 | 0 | 0 | 0 |
| 7B | titan | 9 | 0 | 3 | 544 |
| 7B | hyperion | 12 | 0 | 5 | 529 |
| 8A | europa | 1 | 0 | 1 | 112 |
| 8A | titan | 15 | 0 | 8 | 539 |
| 8A | hyperion | 14 | 0 | 6 | 555 |

## Each host's free 2 MiB blocks as each round's trace began and ended

| round | host | at its start | at its end |
| --- | --- | --- | --- |
| 1A | europa | 1080 | 516 |
| 1A | hyperion | 358 | 4 |
| 1A | titan | 424 | 0 |
| 2B | europa | 1075 | 524 |
| 2B | hyperion | 342 | 2 |
| 2B | titan | 415 | 0 |
| 3B | europa | 1044 | 298 |
| 3B | hyperion | 322 | 7 |
| 3B | titan | 386 | 2 |
| 4A | europa | 853 | 80 |
| 4A | hyperion | 305 | 6 |
| 4A | titan | 358 | 4 |
| 5A | europa | 668 | 3 |
| 5A | hyperion | 283 | 5 |
| 5A | titan | 345 | 0 |
| 6B | europa | 587 | 3 |
| 6B | hyperion | 267 | 7 |
| 6B | titan | 336 | 0 |
| 7B | europa | 507 | 5 |
| 7B | hyperion | 262 | 8 |
| 7B | titan | 330 | 6 |
| 8A | europa | 476 | 16 |
| 8A | hyperion | 247 | 1 |
| 8A | titan | 311 | 1 |