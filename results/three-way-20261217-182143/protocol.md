# Q10 three-way comparison

From the WSL repository root (Java 17, Maven, Python 3), run
`python3 scripts/run_three_way.py`. Each invocation creates a new results/three-way-* directory.
Keep summary.md and metrics.csv together. The individual inputs, local classpath,
checkpoints and logs can stay local. The old two-engine script remains independent.

For each of 2,000 and 20,000 customers and 100 and 1,000 events per batch,
run three fresh JVMs (-Xmx6g). Within each JVM rotate the sequential order
Batch/Streaming/H2, H2/Batch/Streaming, Streaming/H2/Batch. Parallelism is one.
The existing workload generator supplies all three with the same parsed events.
Exclude generation, initial load, one warm-up batch and result verification.
At all twelve boundaries compare all nine fields in rank order with H2.
Sum ten measured durations per engine per repetition and report the median of three sums.
The SHA-256 columns identify input files and ordered results.

* Streaming reuses the gated job. Time from batch release to observation of a completed
  filesystem checkpoint with matching source offsets (250 ms interval).
* Batch applies the changes to four primary-key maps, then builds bounded sources
  over all current rows and runs q10.sql from scratch. Time includes applying changes,
  copying the snapshot, environment creation, planning, serialization, local job
  startup, execution, sink completion and rank ordering. The query component
  includes all of these except applying changes. The static sink requires a local
  single JVM and sequential jobs. No intermediate query results are reused.
* H2 applies and commits changes in memory, executes the full prepared query and
  fetches its rows. No Flink checkpoint is involved.

The comparison measures time to serve ten snapshots under these protocols.
Completion and durability differ. It cannot isolate algorithm CPU cost or predict
throughput for a long-running production cluster.

The first configuration (2000 customers, 100 changes) was repeated in full due to overlap with regression tests. The other nine runs were retained from the original sweep.
