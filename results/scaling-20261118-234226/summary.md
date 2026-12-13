# Multi-scale performance results

Synthetic data; NOT an official TPC-H benchmark.
Timing includes environment creation, SQL planning, MiniCluster startup, execution and collection; excludes TSV reading, JVM startup and Maven startup.
No warm-up exclusion. Three separate JVM runs per setting; rotated parallelism order. Same-machine local execution.

| Customers | Events | Parallelism | Median seconds | Median events/s | Min seconds | Max seconds |
|---:|---:|---:|---:|---:|---:|---:|
| 2000 | 29834 | 1 | 11.658 | 2559.1 | 11.290 | 12.357 |
| 2000 | 29834 | 2 | 11.792 | 2530.1 | 11.095 | 12.204 |
| 2000 | 29834 | 4 | 11.861 | 2515.3 | 11.753 | 11.937 |
| 10000 | 149072 | 1 | 13.001 | 11466.5 | 12.858 | 13.006 |
| 10000 | 149072 | 2 | 12.844 | 11606.7 | 12.824 | 13.309 |
| 10000 | 149072 | 4 | 13.625 | 10941.1 | 13.438 | 14.028 |
| 20000 | 298120 | 1 | 14.215 | 20971.8 | 13.955 | 15.030 |
| 20000 | 298120 | 2 | 14.131 | 21097.4 | 13.810 | 15.461 |
| 20000 | 298120 | 4 | 14.546 | 20495.6 | 14.423 | 14.967 |
