# Multi-scale performance results

Synthetic data; NOT an official TPC-H benchmark.
Timing includes environment creation, SQL planning, MiniCluster startup, execution and collection; excludes TSV reading, JVM startup and Maven startup.
No warm-up exclusion. Three separate JVM runs per setting; rotated parallelism order. Same-machine local execution.

| Customers | Events | Parallelism | Median seconds | Median events/s | Min seconds | Max seconds |
|---:|---:|---:|---:|---:|---:|---:|
| 70000 | 1043358 | 1 | 20.432 | 51066.0 | 19.291 | 21.048 |
| 70000 | 1043358 | 2 | 19.964 | 52261.9 | 19.606 | 20.542 |
| 70000 | 1043358 | 4 | 20.059 | 52015.2 | 19.587 | 20.838 |
| 140000 | 2086691 | 1 | 28.526 | 73150.7 | 28.191 | 29.365 |
| 140000 | 2086691 | 2 | 29.602 | 70491.5 | 28.436 | 29.929 |
| 140000 | 2086691 | 4 | 29.541 | 70637.2 | 29.273 | 33.382 |
