# Protocol

Each paired repetition starts a fresh JVM (-Xmx6g). Engine order alternates H2/Flink,
Flink/H2, H2/Flink. Each engine runs alone, sequentially, on the same host.
Parallelism defaults to 1; the H2 connection is single-threaded. Both engines use
exactly the same pre-parsed Events objects and batches. Input generation, parsing,
result equality assertions, logs, and teardown are outside all measured intervals.

Initial state: 25 nations, C customers, four orders/customer, two lines/order
(25+13*C insert events). One order/customer is outside the date range; each order
has one R line and one N line. Each subsequent batch has B events: cycle through
price/discount upserts, line-2 deletions, reinsertions, and order-date updates.
Keys shift every four batches; dates alternate exit/reentry by cycle. One update
batch warms each engine and is excluded, followed by ten measured batches by default.
The workload is deterministic, synthetic, not DBGEN/TPC-H certified. Input files,
SHA-256 and all full output rows are retained locally for every run.

H2 keeps the base tables across batches, using the original Q10Test schema, primary
keys, merge/delete semantics, snapshot.sql and row conversion. There are no added
secondary indexes or incremental materialized results. Prepared SQL is reused.
Each timed batch applies row operations, commits, executes the COMPLETE snapshot
query, fetches all output fields and materializes rank. Apply/commit and full-query
times are separately recorded. The one-time schema and initial query are separate.

Flink reuses the unchanged ContinuousRecoveryTest GatedSource and SnapshotSink, and
the production Q10.stream SQL. One job remains running across all batches. Sources
pause at exact per-table cumulative offsets. A boundary is accepted only when the
sink has a snapshot and completion callback for a checkpoint whose FOUR source
offsets exactly match the batch. Timed batch starts immediately before gate release
and ends when the driver observes that confirmation (polling 2 ms); it includes
processing, result materialization, checkpoint scheduling/alignment/state snapshots,
notification and polling delay. Checkpoint interval is recorded (default 250 ms).
Checkpoint state is written to a local filesystem under each run's checkpoints/
directory, avoiding the default memory-backed checkpoint's 5 MiB per-state limit.
Failure restart is disabled, so a failed job cannot silently yield accepted metrics.
Initial Flink setup starts before environment construction and includes planning,
local cluster startup, initial loading and the first boundary. It is reported
separately, not charged on every incremental batch. Both systems hold in-memory
base/operator state; H2 commit is not equivalent to Flink checkpoint durability.

Every boundary (initial, warm-up and measured) must match all nine H2/Flink result
fields, including decimal revenue and rank. Persistent H2 is also compared with the
original Q10Test.snapshot fresh-database oracle initially and finally, outside timers.
Initial setup and warm-up are recorded but excluded from update totals. Summary
uses medians/ranges of the SUM of measured-batch times per independent repetition;
batches in a single run are not treated as independent experimental replicates.

This is an application-level comparison between different engines and completion
protocols, not an isolated proof of the benefit of incremental algorithms. H2 has
in-process access and no distributed checkpoint; Flink pays checkpoint confirmation
and transport overhead. The small Top-20 output does not avoid H2's full SQL query.
Checkpoint latency can dominate small batches. H2 tuning, a same-engine batch
baseline, more warm-up, memory profiling, CPU time, real sources, and observation-
frequency sensitivity are not covered by this experiment. Do not compare these
update times directly with historical startup-inclusive Main.run timings.
