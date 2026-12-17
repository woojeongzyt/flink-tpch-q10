# Full recomputation comparison

Times below are the median of per-repetition SUMS over measured batches, in seconds. Initial load and one warm-up batch are excluded. These are checkpoint-confirmed service times, not steady-state throughput or pure algorithm timings.

| Customers | Batch | Initial events | Updates/run | Flink total (range) | H2 total (range) | H2 apply | H2 full SQL | H2/Flink paired ratio |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2000 | 100 | 26025 | 1000 | 2.5072 (2.4522--2.5462) | 0.3284 (0.3067--0.3762) | 0.0415 | 0.2870 | 0.131 |
| 2000 | 1000 | 26025 | 10000 | 2.3779 (2.1964--2.3954) | 0.5235 (0.5019--0.5287) | 0.1815 | 0.3389 | 0.221 |
| 20000 | 100 | 260025 | 1000 | 2.6880 (2.6186--3.1086) | 2.0855 (1.9604--2.1921) | 0.0401 | 2.0416 | 0.796 |
| 20000 | 1000 | 260025 | 10000 | 2.8242 (2.5785--3.0774) | 1.9773 (1.9188--2.1246) | 0.1545 | 1.8227 | 0.700 |

Accepted paired repetitions: 12. Full-row matched boundaries: 144. Original fresh H2 oracle additionally checked initial/final states in every run.

H2/Flink below 1 means H2 was faster under this protocol. Read protocol.md before interpreting differences.
