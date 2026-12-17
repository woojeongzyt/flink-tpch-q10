# Query Processing over Streaming Data Using Apache Flink: A Case Study of TPC-H Query 10

Java 17 / Apache Flink 2.3.0. Tested in Ubuntu on WSL2.

The application replays insert, upsert, and delete events for customer, orders, lineitem, and nation. Flink SQL maintains discounted revenue and a dynamic top 20. Inputs are finite replay streams, not a live CDC service.

## Verify

```bash
mvn -B -ntp -Dq10.dbgen=true verify
```

Expected: 75 tests, zero failures/errors/skips: the original 53 tests, 18 randomized-prefix checks, and 4 continuous-stage/recovery cases. The included `data/q10-sf0.01.tsv` supports the DBGEN test. Tests compare with H2 static SQL; 18 cumulative update stages run at parallelism 1 and 4.

## Run the demo

```bash
mvn -B -ntp compile exec:exec "-Dexec.args=-classpath %classpath q10.Main data/demo.tsv 1993-10-01 1 --changes"
```

Expected final leader: Alice, revenue 93.0093.

## Performance experiments

```bash
python3 scripts/run_scaling.py
Q10_CUSTOMERS=70000,140000 python3 scripts/run_scaling.py
```

Generated inputs and full logs are excluded from Git. Summary metrics and final rankings are retained in `results/`. Current script uses a 6 GiB Java heap limit; the original November experiment did not explicitly set this limit. Interpret the two historical cohorts separately. Timings include planning, local cluster startup, execution and collection, but exclude input-file reading, Maven startup and JVM startup. They are not steady-state throughput measurements or official TPC-H benchmark results.

See [REPRODUCE.md](REPRODUCE.md) for datasets, methodology, limitations, and original result directories.

## Continuous execution and recovery tests

`ContinuousRecoveryTest` validates four stages inside one job at parallelism 1 and 4. Completed checkpoints establish consistent source positions and sink snapshots. Two cases inject an intentional source exception after a nonempty completed checkpoint and verify restoration and subsequent stages against H2. This tests local operator-failure recovery, not process/machine failure or an external exactly-once sink. See REPRODUCE.md for details.

## Full recomputation comparison

```bash
python3 scripts/run_full_recomputation.py
```

An independent test-side harness compares one continuous Flink job against persistent H2 base tables with full Q10 recomputation after identical update batches. Production sources and the original 75 correctness tests remain unchanged. Initialization and one warm-up batch are excluded from update totals. Every observation compares full rows at checkpoint-delimited boundaries. Flink confirmation includes local filesystem checkpoint overhead, while H2 includes updates, commit and complete SQL evaluation; these are application-level completion times, not isolated algorithm costs.

See [the recorded protocol](results/full-recomputation-filesystem-20261217/protocol.md), [formal results](results/full-recomputation-filesystem-20261217/summary.md) and REPRODUCE.md for exact boundaries and limitations. Original input/log files and the superseded memory-checkpoint attempt are retained locally.
