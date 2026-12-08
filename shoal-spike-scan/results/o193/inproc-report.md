## what_an_index_of_many_commits_costs on europa, 24 runs

### bounded, 4 rounds of tiered

| Figure | Tiered | Lazy | Lazy2 | Lazy / tiered, disjoint | Lazy2 / tiered, disjoint |
| --- | ---: | ---: | ---: | ---: | ---: |
| runs an index, mean over the load | 10.59 [10.4, 10.64] | 8.021 [7.903, 8.206] | 9.27 [9.223, 9.56] | 0.758, yes | 0.876, yes |
| most runs an index held | 21 [21, 21] | 15 [15, 15] | 17 [17, 17] | 0.714, yes | 0.810, yes |
| runs an index at rest | 9 [7.5, 14] | 7.5 [6, 8.5] | 8.75 [8.5, 10] | 0.833, no | 0.972, no |
| runs an index after the restart | 10 [8.5, 15] | 8.5 [7, 9.5] | 8.75 [8, 10] | 0.850, no | 0.875, no |
| commits an index | 13,320 [13,296, 13,336] | 13,316 [13,299, 13,326] | 13,314 [13,300, 13,343] | 1.000, no | 0.999, no |
| rewrites an entry | 5.323 [5.262, 5.343] | 6.653 [6.617, 6.668] | 5.419 [5.416, 5.421] | 1.250, yes | 1.018, yes |
| merges | 8,874 [8,855, 8,885] | 8,833 [8,821, 8,840] | 8,858 [8,850, 8,878] | 0.995, yes | 0.998, no |
| writes a second | 90,491 [88,623, 94,135] | 91,414 [87,401, 94,202] | 91,862 [87,489, 94,970] | 1.010, no | 1.015, no |
| process cpu a write, µs | 25.82 [25.24, 26.15] | 25.72 [25.21, 26.36] | 25.6 [25.1, 26.31] | 0.996, no | 0.992, no |
| index pages a covering page, device | 6.719 [5.609, 10.21] | 2.584 [2.332, 3.41] | 3.744 [3.645, 4.074] | 0.385, yes | 0.557, yes |
| index pages a covering page, cached | 5.318 [4.926, 7.02] | 6.408 [5.254, 6.887] | 5.881 [5.184, 6.637] | 1.205, no | 1.106, no |
| covering pages a second | 654.1 [345, 818] | 4,729 [2,144, 5,784] | 1,762 [1,441, 1,829] | 7.229, yes | 2.693, yes |

### grow, 4 rounds of tiered

| Figure | Tiered | Lazy | Lazy2 | Lazy / tiered, disjoint | Lazy2 / tiered, disjoint |
| --- | ---: | ---: | ---: | ---: | ---: |
| runs an index, mean over the load | 10.85 [10.53, 10.95] | 10.11 [9.963, 10.31] | 10.53 [10.48, 10.78] | 0.931, yes | 0.970, no |
| most runs an index held | 21.5 [21, 22] | 20.5 [20, 21] | 20.5 [20, 21] | 0.953, no | 0.953, no |
| runs an index at rest | 11.5 [11, 12] | 9.5 [9, 11.5] | 11.5 [9, 14] | 0.826, no | 1.000, no |
| runs an index after the restart | 11.75 [10.5, 13] | 10.5 [10, 11] | 10.75 [10, 14] | 0.894, no | 0.915, no |
| commits an index | 13,616 [13,598, 13,633] | 13,597 [13,591, 13,608] | 13,645 [13,586, 13,673] | 0.999, no | 1.002, no |
| rewrites an entry | 5.866 [5.862, 5.87] | 6.932 [6.928, 6.933] | 6.337 [6.162, 6.344] | 1.182, yes | 1.080, yes |
| merges | 9,070 [9,057, 9,081] | 9,048 [9,044, 9,056] | 9,086 [9,045, 9,102] | 0.998, yes | 1.002, no |
| writes a second | 54,626 [40,860, 56,597] | 56,810 [55,421, 59,167] | 51,087 [47,781, 60,452] | 1.040, no | 0.935, no |
| process cpu a write, µs | 34.39 [33.88, 40.9] | 33.81 [33.18, 34.24] | 35.13 [33.02, 35.96] | 0.983, no | 1.022, no |
| index pages a covering page, device | 6.955 [6.816, 7.199] | 5.682 [5.613, 5.934] | 6.854 [6.215, 9.555] | 0.817, yes | 0.985, no |
| index pages a covering page, cached | 5.605 [4.703, 7.137] | 5.807 [5.055, 6.348] | 5.117 [4.562, 5.668] | 1.036, no | 0.913, no |
| covering pages a second | 587.2 [554.6, 625.4] | 788.4 [748.8, 821.6] | 597.8 [363.2, 710.8] | 1.343, yes | 1.018, no |

