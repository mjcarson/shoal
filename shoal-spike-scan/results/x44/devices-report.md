### Every round's drives

| Round | Side | Leg | Window | Host | requests/s | flushes/s | irq/request | wal writes/s | wal flushes/s | Queues | Polled | NIC cpus | Null peak GiB |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | big | load | europa | 1.94e+04 | 0 | 0.943 | - | - | default=31 | none | 23 | - |
| 1 | A | big | capture | europa | 6.69e+03 | 0 | 0.954 | - | - | default=31 | none | 23 | - |
| 1 | A | big | load | hyperion | 2.35e+03 | 271 | 0.874 | - | - | default=8 | none | 5,6 | - |
| 1 | A | big | capture | hyperion | 2.41e+03 | 506 | 0.917 | - | - | default=8 | none | 5,6 | - |
| 1 | A | big | load | titan | 2.38e+03 | 275 | 0.881 | - | - | default=8 | none | 6,5 | - |
| 1 | A | big | capture | titan | 2.41e+03 | 504 | 0.918 | - | - | default=8 | none | 6,5 | - |
| 1 | A | cell | load | europa | 3.39e+03 | 0 | 0.947 | - | - | default=31 | none | 23 | - |
| 1 | A | cell | capture | europa | 9.77e+03 | 0 | 0.948 | - | - | default=31 | none | 23 | - |
| 1 | A | cell | load | hyperion | 270 | 65.2 | 0.889 | - | - | default=8 | none | 5,6 | - |
| 1 | A | cell | capture | hyperion | 2.63e+03 | 673 | 0.871 | - | - | default=8 | none | 5,6 | - |
| 1 | A | cell | load | titan | 287 | 71.5 | 0.887 | - | - | default=8 | none | 6,5 | - |
| 1 | A | cell | capture | titan | 2.64e+03 | 674 | 0.871 | - | - | default=8 | none | 6,5 | - |
| 2 | C | big | load | europa | 1.98e+04 | 0 | 0.943 | - | - | default=31 | none | 23 | - |
| 2 | C | big | capture | europa | 7.09e+03 | 0 | 0.948 | - | - | default=31 | none | 23 | - |
| 2 | C | big | load | hyperion | 1.07e+03 | 2.11 | 0.903 | 1.98e+03 | 0 | default=8 | none | 5,6 | 4.95 |
| 2 | C | big | capture | hyperion | 627 | 0.31 | 0.973 | 4.92e+03 | 0 | default=8 | none | 5,6 | 4.95 |
| 2 | C | big | load | titan | 1.07e+03 | 2.2 | 0.899 | 2.48e+03 | 0 | default=8 | none | 6,5 | 4.98 |
| 2 | C | big | capture | titan | 636 | 0.504 | 0.971 | 4.94e+03 | 0 | default=8 | none | 6,5 | 4.98 |
| 2 | C | cell | load | europa | 5.12e+03 | 0 | 0.941 | - | - | default=31 | none | 23 | - |
| 2 | C | cell | capture | europa | 1.03e+04 | 0 | 0.947 | - | - | default=31 | none | 23 | - |
| 2 | C | cell | load | hyperion | 21.5 | 0.233 | 0.981 | 694 | 0 | default=8 | none | 5,6 | 1.63 |
| 2 | C | cell | capture | hyperion | 38.8 | 0.309 | 0.989 | 8.48e+03 | 0 | default=8 | none | 5,6 | 1.63 |
| 2 | C | cell | load | titan | 59.4 | 0.233 | 0.986 | 711 | 0 | default=8 | none | 6,5 | 1.63 |
| 2 | C | cell | capture | titan | 43.7 | 0.486 | 0.986 | 8.53e+03 | 0 | default=8 | none | 6,5 | 1.63 |
| 3 | B | big | load | europa | 1.74e+04 | 0 | 0.897 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 3 | B | big | capture | europa | 6.74e+03 | 0 | 0.841 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 3 | B | big | load | hyperion | 2.37e+03 | 255 | 0.546 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 3 | B | big | capture | hyperion | 2.42e+03 | 503 | 0.689 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 3 | B | big | load | titan | 2.37e+03 | 259 | 0.546 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 3 | B | big | capture | titan | 2.41e+03 | 505 | 0.692 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 3 | B | cell | load | europa | 2.94e+03 | 0 | 0.954 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 3 | B | cell | capture | europa | 9.77e+03 | 0 | 0.946 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 3 | B | cell | load | hyperion | 288 | 59.7 | 0.902 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 3 | B | cell | capture | hyperion | 2.63e+03 | 672 | 0.868 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 3 | B | cell | load | titan | 281 | 71.7 | 0.887 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 3 | B | cell | capture | titan | 2.64e+03 | 675 | 0.868 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 4 | B | big | load | europa | 1.78e+04 | 0 | 0.898 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 4 | B | big | capture | europa | 6.71e+03 | 0 | 0.842 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 4 | B | big | load | hyperion | 2.39e+03 | 268 | 0.552 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 4 | B | big | capture | hyperion | 2.43e+03 | 505 | 0.689 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 4 | B | big | load | titan | 2.39e+03 | 269 | 0.553 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 4 | B | big | capture | titan | 2.42e+03 | 506 | 0.692 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 4 | B | cell | load | europa | 3.29e+03 | 0 | 0.951 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 4 | B | cell | capture | europa | 9.78e+03 | 0 | 0.947 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 4 | B | cell | load | hyperion | 261 | 63.2 | 0.89 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 4 | B | cell | capture | hyperion | 2.63e+03 | 672 | 0.868 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 4 | B | cell | load | titan | 308 | 76.6 | 0.879 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 4 | B | cell | capture | titan | 2.64e+03 | 674 | 0.868 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 5,6 | - |
| 5 | C | big | load | europa | 1.87e+04 | 0 | 0.945 | - | - | default=31 | none | 23 | - |
| 5 | C | big | capture | europa | 7.09e+03 | 0 | 0.954 | - | - | default=31 | none | 23 | - |
| 5 | C | big | load | hyperion | 931 | 2.31 | 0.895 | 1.76e+03 | 0 | default=8 | none | 5,6 | 4.96 |
| 5 | C | big | capture | hyperion | 696 | 0.343 | 0.975 | 4.96e+03 | 0 | default=8 | none | 5,6 | 4.96 |
| 5 | C | big | load | titan | 940 | 2.39 | 0.893 | 1.52e+03 | 0 | default=8 | none | 6,5 | 4.93 |
| 5 | C | big | capture | titan | 688 | 0.5 | 0.975 | 4.87e+03 | 0 | default=8 | none | 6,5 | 4.93 |
| 5 | C | cell | load | europa | 5.05e+03 | 0 | 0.94 | - | - | default=31 | none | 23 | - |
| 5 | C | cell | capture | europa | 1.03e+04 | 0 | 0.948 | - | - | default=31 | none | 23 | - |
| 5 | C | cell | load | hyperion | 24.4 | 0.146 | 0.968 | 665 | 0 | default=8 | none | 5,6 | 1.63 |
| 5 | C | cell | capture | hyperion | 36.9 | 0.313 | 0.991 | 8.5e+03 | 0 | default=8 | none | 5,6 | 1.63 |
| 5 | C | cell | load | titan | 77.6 | 0.729 | 0.994 | 655 | 0 | default=8 | none | 6,5 | 1.63 |
| 5 | C | cell | capture | titan | 38.6 | 0.462 | 0.987 | 8.5e+03 | 0 | default=8 | none | 6,5 | 1.63 |
| 6 | A | big | load | europa | 1.8e+04 | 0 | 0.943 | - | - | default=31 | none | 23 | - |
| 6 | A | big | capture | europa | 6.77e+03 | 0 | 0.954 | - | - | default=31 | none | 23 | - |
| 6 | A | big | load | hyperion | 2.33e+03 | 274 | 0.883 | - | - | default=8 | none | 5,6 | - |
| 6 | A | big | capture | hyperion | 2.42e+03 | 504 | 0.918 | - | - | default=8 | none | 5,6 | - |
| 6 | A | big | load | titan | 2.35e+03 | 274 | 0.876 | - | - | default=8 | none | 6,5 | - |
| 6 | A | big | capture | titan | 2.41e+03 | 506 | 0.917 | - | - | default=8 | none | 6,5 | - |
| 6 | A | cell | load | europa | 3.86e+03 | 0 | 0.945 | - | - | default=31 | none | 23 | - |
| 6 | A | cell | capture | europa | 9.7e+03 | 0 | 0.948 | - | - | default=31 | none | 23 | - |
| 6 | A | cell | load | hyperion | 291 | 72.6 | 0.886 | - | - | default=8 | none | 5,6 | - |
| 6 | A | cell | capture | hyperion | 2.53e+03 | 645 | 0.871 | - | - | default=8 | none | 5,6 | - |
| 6 | A | cell | load | titan | 355 | 84.5 | 0.893 | - | - | default=8 | none | 6,5 | - |
| 6 | A | cell | capture | titan | 2.64e+03 | 674 | 0.871 | - | - | default=8 | none | 6,5 | - |
| 7 | A | big | load | europa | 1.72e+04 | 0 | 0.943 | - | - | default=31 | none | 23 | - |
| 7 | A | big | capture | europa | 6.83e+03 | 0 | 0.953 | - | - | default=31 | none | 23 | - |
| 7 | A | big | load | hyperion | 2.2e+03 | 227 | 0.883 | - | - | default=8 | none | 5,6 | - |
| 7 | A | big | capture | hyperion | 2.12e+03 | 429 | 0.918 | - | - | default=8 | none | 5,6 | - |
| 7 | A | big | load | titan | 2.32e+03 | 258 | 0.875 | - | - | default=8 | none | 6,5 | - |
| 7 | A | big | capture | titan | 2.44e+03 | 515 | 0.915 | - | - | default=8 | none | 6,5 | - |
| 7 | A | cell | load | europa | 4.05e+03 | 0 | 0.94 | - | - | default=31 | none | 23 | - |
| 7 | A | cell | capture | europa | 9.56e+03 | 0 | 0.946 | - | - | default=31 | none | 23 | - |
| 7 | A | cell | load | hyperion | 306 | 73.1 | 0.887 | - | - | default=8 | none | 5,6 | - |
| 7 | A | cell | capture | hyperion | 1.87e+03 | 464 | 0.865 | - | - | default=8 | none | 5,6 | - |
| 7 | A | cell | load | titan | 351 | 81.6 | 0.893 | - | - | default=8 | none | 6,5 | - |
| 7 | A | cell | capture | titan | 2.64e+03 | 675 | 0.871 | - | - | default=8 | none | 6,5 | - |
| 8 | C | big | load | europa | 1.94e+04 | 0 | 0.945 | - | - | default=31 | none | 23 | - |
| 8 | C | big | capture | europa | 7.11e+03 | 0 | 0.948 | - | - | default=31 | none | 23 | - |
| 8 | C | big | load | hyperion | 1.02e+03 | 2.07 | 0.894 | 2.33e+03 | 0 | default=8 | none | 5,6 | 4.95 |
| 8 | C | big | capture | hyperion | 648 | 0.327 | 0.967 | 4.93e+03 | 0 | default=8 | none | 5,6 | 4.95 |
| 8 | C | big | load | titan | 1.04e+03 | 2.15 | 0.896 | 2.33e+03 | 0 | default=8 | none | 6,5 | 4.93 |
| 8 | C | big | capture | titan | 639 | 0.507 | 0.966 | 4.9e+03 | 0 | default=8 | none | 6,5 | 4.93 |
| 8 | C | cell | load | europa | 3.66e+03 | 0 | 0.946 | - | - | default=31 | none | 23 | - |
| 8 | C | cell | capture | europa | 1.02e+04 | 0 | 0.949 | - | - | default=31 | none | 23 | - |
| 8 | C | cell | load | hyperion | 13.3 | 0.146 | 1 | 370 | 0 | default=8 | none | 5,6 | 1.63 |
| 8 | C | cell | capture | hyperion | 40 | 0.306 | 0.989 | 8.67e+03 | 0 | default=8 | none | 5,6 | 1.63 |
| 8 | C | cell | load | titan | 42.7 | 0.195 | 0.999 | 379 | 0 | default=8 | none | 6,5 | 1.63 |
| 8 | C | cell | capture | titan | 35.1 | 0.471 | 0.986 | 8.4e+03 | 0 | default=8 | none | 6,5 | 1.63 |
| 9 | B | big | load | europa | 1.87e+04 | 0 | 0.9 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 9 | B | big | capture | europa | 6.91e+03 | 0 | 0.848 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 9 | B | big | load | hyperion | 2.01e+03 | 183 | 0.503 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 9 | B | big | capture | hyperion | 1.99e+03 | 395 | 0.653 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 9 | B | big | load | titan | 2.37e+03 | 281 | 0.566 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 9 | B | big | capture | titan | 2.44e+03 | 513 | 0.699 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 9 | B | cell | load | europa | 4.43e+03 | 0 | 0.938 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 9 | B | cell | capture | europa | 9.61e+03 | 0 | 0.945 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 9 | B | cell | load | hyperion | 321 | 78 | 0.888 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 9 | B | cell | capture | hyperion | 1.79e+03 | 445 | 0.858 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 9 | B | cell | load | titan | 386 | 92.6 | 0.889 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 9 | B | cell | capture | titan | 2.65e+03 | 677 | 0.868 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 10 | B | big | load | europa | 1.88e+04 | 0 | 0.899 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 10 | B | big | capture | europa | 6.75e+03 | 0 | 0.845 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 10 | B | big | load | hyperion | 2.05e+03 | 184 | 0.499 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 10 | B | big | capture | hyperion | 2e+03 | 398 | 0.655 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 10 | B | big | load | titan | 2.38e+03 | 272 | 0.56 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 10 | B | big | capture | titan | 2.45e+03 | 516 | 0.7 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 10 | B | cell | load | europa | 3.35e+03 | 0 | 0.947 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 10 | B | cell | capture | europa | 9.65e+03 | 0 | 0.945 | - | - | default=27 poll=4 | nvme0n1 | 23 | - |
| 10 | B | cell | load | hyperion | 272 | 62.5 | 0.9 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 10 | B | cell | capture | hyperion | 1.84e+03 | 459 | 0.859 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 10 | B | cell | load | titan | 338 | 76.9 | 0.896 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 10 | B | cell | capture | titan | 2.66e+03 | 678 | 0.868 | - | - | default=8 poll=4 | dm-0,dm-1,dm-2,nvme0n1 | 6,5 | - |
| 11 | C | big | load | europa | 1.94e+04 | 0 | 0.945 | - | - | default=31 | none | 23 | - |
| 11 | C | big | capture | europa | 7.14e+03 | 0 | 0.947 | - | - | default=31 | none | 23 | - |
| 11 | C | big | load | hyperion | 1.1e+03 | 2.15 | 0.898 | 2e+03 | 0 | default=8 | none | 5,6 | 4.95 |
| 11 | C | big | capture | hyperion | 636 | 0.32 | 0.973 | 4.95e+03 | 0 | default=8 | none | 5,6 | 4.95 |
| 11 | C | big | load | titan | 1.09e+03 | 2.2 | 0.904 | 2.13e+03 | 0 | default=8 | none | 6,5 | 4.95 |
| 11 | C | big | capture | titan | 627 | 0.493 | 0.972 | 4.9e+03 | 0 | default=8 | none | 6,5 | 4.95 |
| 11 | C | cell | load | europa | 6.22e+03 | 0 | 0.944 | - | - | default=31 | none | 23 | - |
| 11 | C | cell | capture | europa | 1.03e+04 | 0 | 0.948 | - | - | default=31 | none | 23 | - |
| 11 | C | cell | load | hyperion | 53.2 | 0.221 | 0.983 | 1.13e+03 | 0 | default=8 | none | 5,6 | 1.63 |
| 11 | C | cell | capture | hyperion | 39.8 | 0.309 | 0.99 | 8.5e+03 | 0 | default=8 | none | 5,6 | 1.63 |
| 11 | C | cell | load | titan | 70.6 | 0.575 | 0.982 | 1.19e+03 | 0 | default=8 | none | 6,5 | 1.63 |
| 11 | C | cell | capture | titan | 39.5 | 0.468 | 0.988 | 8.52e+03 | 0 | default=8 | none | 6,5 | 1.63 |
| 12 | A | big | load | europa | 1.82e+04 | 0 | 0.941 | - | - | default=31 | none | 23 | - |
| 12 | A | big | capture | europa | 6.81e+03 | 0 | 0.954 | - | - | default=31 | none | 23 | - |
| 12 | A | big | load | hyperion | 2.03e+03 | 182 | 0.892 | - | - | default=8 | none | 5,6 | - |
| 12 | A | big | capture | hyperion | 2e+03 | 398 | 0.92 | - | - | default=8 | none | 5,6 | - |
| 12 | A | big | load | titan | 2.3e+03 | 260 | 0.875 | - | - | default=8 | none | 6,5 | - |
| 12 | A | big | capture | titan | 2.45e+03 | 518 | 0.915 | - | - | default=8 | none | 6,5 | - |
| 12 | A | cell | load | europa | 3.31e+03 | 0 | 0.951 | - | - | default=31 | none | 23 | - |
| 12 | A | cell | capture | europa | 9.31e+03 | 0 | 0.947 | - | - | default=31 | none | 23 | - |
| 12 | A | cell | load | hyperion | 266 | 63.8 | 0.888 | - | - | default=8 | none | 5,6 | - |
| 12 | A | cell | capture | hyperion | 1.83e+03 | 455 | 0.864 | - | - | default=8 | none | 5,6 | - |
| 12 | A | cell | load | titan | 332 | 76.3 | 0.896 | - | - | default=8 | none | 6,5 | - |
| 12 | A | cell | capture | titan | 2.64e+03 | 674 | 0.871 | - | - | default=8 | none | 6,5 | - |

### By side, median [range] over the side's rounds

| Leg | Window | Host | Side | requests/s | flushes/s | irq/request | wal writes/s | wal flushes/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| big | capture | europa | A | 6.79e+03 [6.69e+03, 6.83e+03] | 0 [0, 0] | 0.954 [0.953, 0.954] | - | - |
| big | capture | europa | B | 6.74e+03 [6.71e+03, 6.91e+03] | 0 [0, 0] | 0.843 [0.841, 0.848] | - | - |
| big | capture | europa | C | 7.1e+03 [7.09e+03, 7.14e+03] | 0 [0, 0] | 0.948 [0.947, 0.954] | - | - |
| big | capture | hyperion | A | 2.27e+03 [2e+03, 2.42e+03] | 467 [398, 506] | 0.918 [0.917, 0.92] | - | - |
| big | capture | hyperion | B | 2.21e+03 [1.99e+03, 2.43e+03] | 450 [395, 505] | 0.672 [0.653, 0.689] | - | - |
| big | capture | hyperion | C | 642 [627, 696] | 0.323 [0.31, 0.343] | 0.973 [0.967, 0.975] | 4.94e+03 [4.92e+03, 4.96e+03] | 0 [0, 0] |
| big | capture | titan | A | 2.43e+03 [2.41e+03, 2.45e+03] | 511 [504, 518] | 0.916 [0.915, 0.918] | - | - |
| big | capture | titan | B | 2.43e+03 [2.41e+03, 2.45e+03] | 509 [505, 516] | 0.696 [0.692, 0.7] | - | - |
| big | capture | titan | C | 638 [627, 688] | 0.502 [0.493, 0.507] | 0.971 [0.966, 0.975] | 4.9e+03 [4.87e+03, 4.94e+03] | 0 [0, 0] |
| big | load | europa | A | 1.81e+04 [1.72e+04, 1.94e+04] | 0 [0, 0] | 0.943 [0.941, 0.943] | - | - |
| big | load | europa | B | 1.83e+04 [1.74e+04, 1.88e+04] | 0 [0, 0] | 0.898 [0.897, 0.9] | - | - |
| big | load | europa | C | 1.94e+04 [1.87e+04, 1.98e+04] | 0 [0, 0] | 0.945 [0.943, 0.945] | - | - |
| big | load | hyperion | A | 2.27e+03 [2.03e+03, 2.35e+03] | 249 [182, 274] | 0.883 [0.874, 0.892] | - | - |
| big | load | hyperion | B | 2.21e+03 [2.01e+03, 2.39e+03] | 219 [183, 268] | 0.524 [0.499, 0.552] | - | - |
| big | load | hyperion | C | 1.05e+03 [931, 1.1e+03] | 2.13 [2.07, 2.31] | 0.896 [0.894, 0.903] | 1.99e+03 [1.76e+03, 2.33e+03] | 0 [0, 0] |
| big | load | titan | A | 2.33e+03 [2.3e+03, 2.38e+03] | 267 [258, 275] | 0.876 [0.875, 0.881] | - | - |
| big | load | titan | B | 2.38e+03 [2.37e+03, 2.39e+03] | 270 [259, 281] | 0.557 [0.546, 0.566] | - | - |
| big | load | titan | C | 1.06e+03 [940, 1.09e+03] | 2.2 [2.15, 2.39] | 0.897 [0.893, 0.904] | 2.23e+03 [1.52e+03, 2.48e+03] | 0 [0, 0] |
| cell | capture | europa | A | 9.63e+03 [9.31e+03, 9.77e+03] | 0 [0, 0] | 0.947 [0.946, 0.948] | - | - |
| cell | capture | europa | B | 9.71e+03 [9.61e+03, 9.78e+03] | 0 [0, 0] | 0.946 [0.945, 0.947] | - | - |
| cell | capture | europa | C | 1.03e+04 [1.02e+04, 1.03e+04] | 0 [0, 0] | 0.948 [0.947, 0.949] | - | - |
| cell | capture | hyperion | A | 2.2e+03 [1.83e+03, 2.63e+03] | 555 [455, 673] | 0.868 [0.864, 0.871] | - | - |
| cell | capture | hyperion | B | 2.24e+03 [1.79e+03, 2.63e+03] | 565 [445, 672] | 0.863 [0.858, 0.868] | - | - |
| cell | capture | hyperion | C | 39.3 [36.9, 40] | 0.309 [0.306, 0.313] | 0.989 [0.989, 0.991] | 8.5e+03 [8.48e+03, 8.67e+03] | 0 [0, 0] |
| cell | capture | titan | A | 2.64e+03 [2.64e+03, 2.64e+03] | 674 [674, 675] | 0.871 [0.871, 0.871] | - | - |
| cell | capture | titan | B | 2.65e+03 [2.64e+03, 2.66e+03] | 676 [674, 678] | 0.868 [0.868, 0.868] | - | - |
| cell | capture | titan | C | 39 [35.1, 43.7] | 0.47 [0.462, 0.486] | 0.987 [0.986, 0.988] | 8.51e+03 [8.4e+03, 8.53e+03] | 0 [0, 0] |
| cell | load | europa | A | 3.62e+03 [3.31e+03, 4.05e+03] | 0 [0, 0] | 0.946 [0.94, 0.951] | - | - |
| cell | load | europa | B | 3.32e+03 [2.94e+03, 4.43e+03] | 0 [0, 0] | 0.949 [0.938, 0.954] | - | - |
| cell | load | europa | C | 5.09e+03 [3.66e+03, 6.22e+03] | 0 [0, 0] | 0.943 [0.94, 0.946] | - | - |
| cell | load | hyperion | A | 280 [266, 306] | 68.9 [63.8, 73.1] | 0.888 [0.886, 0.889] | - | - |
| cell | load | hyperion | B | 280 [261, 321] | 62.9 [59.7, 78] | 0.895 [0.888, 0.902] | - | - |
| cell | load | hyperion | C | 22.9 [13.3, 53.2] | 0.184 [0.146, 0.233] | 0.982 [0.968, 1] | 679 [370, 1.13e+03] | 0 [0, 0] |
| cell | load | titan | A | 341 [287, 355] | 79 [71.5, 84.5] | 0.893 [0.887, 0.896] | - | - |
| cell | load | titan | B | 323 [281, 386] | 76.8 [71.7, 92.6] | 0.888 [0.879, 0.896] | - | - |
| cell | load | titan | C | 65 [42.7, 77.6] | 0.404 [0.195, 0.729] | 0.99 [0.982, 0.999] | 683 [379, 1.19e+03] | 0 [0, 0] |
