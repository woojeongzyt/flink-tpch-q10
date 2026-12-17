# Flink TPC-H Q10 实验复现

## 环境与实现

WSL2 Ubuntu，Java 17，Maven 3.9.12，Apache Flink 2.3.0。
查询依据 TPC-H 3.0.1 §2.4.10。Flink SQL 增量维护四表 Join、
退货与三个月日期筛选、精确 Revenue SUM，以及动态 Top 20。
收入并列时按客户主键升序。

## 编译与正确性验证

在工程根目录执行：

    mvn -B -ntp -Dq10.dbgen=true verify

启用 DBGEN 测试需要 data/q10-sf0.01.tsv。实测 53 项全部通过（失败 0、错误 0、跳过 0），
包括 16 个原有合成场景、36 个更新阶段检查点与 1 个 DBGEN SF 0.01 场景。DBGEN 场景将
76,700 条输入事件交给 Flink 和 H2，最终 20 行及排名逐项一致。

原始 DBGEN 表在 data/sf0.01-clean-dngTVB，可用以下命令生成一份新的 TSV：

    python3 scripts/dbgen_to_events.py data/sf0.01-clean-dngTVB data/q10-sf0.01-replay.tsv

## 本地性能实验

    bash scripts/run_benchmark.sh

输入为 data/benchmark.tsv，共 29,834 条合成事件。并行度 1、2、4
各跑三次，九次最终 Top 20 逐行一致。

| 并行度 | 中位耗时（秒） | 中位吞吐量（事件/秒） |
| ---: | ---: | ---: |
| 1 | 10.434 | 2859.4 |
| 2 | 10.577 | 2820.7 |
| 4 | 10.327 | 2888.9 |

计时包含本地 MiniCluster 启动、查询执行和结果收集。三档在本次
小规模实验中表现接近。原始日志和修正后的计时汇总保存在
results/benchmark-Hk4Bhm/。第 1 轮并行度 2 的指标从原始日志
第 865–866 行恢复，最终汇总为 metrics-corrected.txt。

## IntelliJ 运行

打开本工程的 pom.xml，选择 JDK 17。运行 q10.Main，
工作目录设为工程根目录，程序参数填：

    data/demo.tsv 1993-10-01 1

预期看到 Alice 排第 1，收入为 93.0093。

## 更新过程的分阶段验证

新增测试 `Q10Test.comparesEveryUpdateStage`：18 个累积事件前缀分别在并行度 1、4 下执行，共 36 个检查点。
覆盖收入与折扣更新、退货标记取消与恢复、Top 20 晋升与补位、日期范围进出、订单切换客户、客户国家及属性更新，以及明细、国家、客户和订单的删除与恢复。
每个检查点从空状态回放该前缀，再与 H2 静态 SQL 对照全部结果字段及排名。

只运行这部分：

    mvn -B -ntp '-Dtest=Q10Test#comparesEveryUpdateStage' test

这属于累积前缀的阶段结果验证：每个前缀使用独立 Flink 作业，不是同一常驻作业的同步检查点；四张表的输入异步执行，不保证跨表全局事件顺序，也未验证每条 changelog 的墙钟到达顺序。
原有最终快照验证继续保留。完整验证命令仍为 `mvn -B -ntp -Dq10.dbgen=true verify`。

## 多规模性能实验

    python3 scripts/run_scaling.py

生成客户数 2,000、10,000、20,000 的三组合成更新流，分别以并行度 1、2、4 运行三次，共 27 次。每轮轮换并行度顺序；每次使用独立 JVM，不剔除预热轮次。保存环境信息、生成数据、完整日志、Top 20、metrics.csv 和 summary.md 到独立 results/scaling-* 目录，保留历史实验。

同一数据规模的九次最终 Top 20 必须逐行相同，否则脚本报错停止。这是重复运行一致性检查，不替代 H2 正确性测试。
计时从 Main.run 开始到结果收集结束，包括环境创建、SQL 规划、本地 MiniCluster 启动、查询执行和结果收集；不包括输入 TSV 读取、JVM 和 Maven 启动。吞吐量为输入事件数除以该整体耗时，不是稳态吞吐量。合成数据实验不是官方 TPC-H 基准测试，也不是多机扩展实验。

本次完整结果：`results/scaling-20261118-234226/summary.md`，原始指标为同目录 `metrics.csv`。27 次有效测量均完成，同规模九次榜单一致。无法解析指标的原始日志保留为 `.mixed.log`，对应测量已重跑并使用分离的 stderr 日志。

结果：三种规模下并行度 1/2/4 的整体耗时接近，未显示明显并行加速。数据规模增大时整体事件率上升，与固定启动开销被摊薄的解释一致，但本实验未分离各阶段时间，不能据此证明稳态处理能力提高。

## 百万级追加实验（2026-12-07）

    Q10_CUSTOMERS=70000,140000 python3 scripts/run_scaling.py

实际输入 1,043,358 和 2,086,691 条混合更新事件；每档并行度 1/2/4 各三次，新增 18 次有效测量，同规模最终榜单九次一致。结果在 results/scaling-20261207-141544/summary.md，原始指标在 metrics.csv。
当前脚本显式设置 Java 最大堆 6 GiB；旧的小规模实验没有这一显式设置，应按两个实验批次分别解释。计时仍排除文件读取，包含 SQL 规划、本地集群启动、处理和结果收集。百万级实验未增加 H2 对照，不改变 53 项正确性测试的计数；累计性能测量为 45 次。

## 随机混合更新补充验证（2026-12-13）

新增 Q10Test.comparesRandomizedUpdatePrefixes，种子为 17、103、2026；每个种子尝试 120 步合法混合操作，在 40/80/120 步处分别以并行度 1、4 与 H2 对照，新增 18 次测试。操作覆盖明细删除/重插、金额/折扣/退货标记、订单客户与日期、客户国家与属性、国家名称更新。固定种子可以复现；部分步骤在记录不存在时不产生事件。

完整验证实测：71 项通过，失败 0、错误 0、跳过 0（原有 53 + 随机前缀 18）。这些仍是独立累计回放，不是同一作业内的同步阶段验证或故障恢复测试。此前章节中的 53 项为历史结果。

## 持续作业阶段验证与检查点恢复（2026-12-13）

    mvn -B -ntp -Dtest=ContinuousRecoveryTest test

新增 4 个参数化用例：并行度 1、4 × 无故障、故障恢复。每个用例仅启动一个持续运行的 MiniCluster 作业，使用四个测试专用的可检查点源，在四个输入阶段暂停。阶段边界通过源在同一检查点保存的四表游标确认，只有收到输出算子的检查点完成通知后，才把该检查点的物化结果与 H2 静态 SQL 对照。没有用固定睡眠时间推断数据处理完成；轮询等待有超时，等待本身不作为通过证据。

阶段依次覆盖初始 22 客户并列排名、客户晋升、删除与日期移出、重插及客户/国家属性变化。故障用例在初始非空状态的检查点完成后，在明细源主动抛出一次异常。断言异常触发次数为 1、源恢复非零游标、输出算子从检查点恢复，要求恢复后新的成功检查点再次与 H2 一致，再继续后续阶段。日志中的 Q10_STAGE_VERIFIED 包含作业 ID、阶段、检查点 ID、结果行数和恢复计数。

范围限制：这是单 JVM 本地 MiniCluster 中的算子故障注入，源在阶段边界暂停时触发异常。它验证非空检查点状态恢复和恢复后继续更新，不覆盖进程崩溃、机器故障、外部存储损坏或事务型外部 sink 的端到端 exactly-once。测试控制器使用本地静态共享状态，不是可部署的分布式连接器。生产程序仍使用原有有限文件回放；Q10 SQL 由生产程序与测试共享。

完整回归实测：75 项全部通过（53 + 18 + 4），失败 0、错误 0、跳过 0，BUILD SUCCESS，约 2 分 36 秒。专项证据在 results/validation-20261213/。持续测试每个用例检查四个阶段；恢复用例额外检查恢复后的初始阶段，阶段断言不另算 JUnit 用例。

## Full Recomputation Baseline (2026-12-17)

```bash
python3 scripts/run_full_recomputation.py
```

The independent benchmark lives on the **test classpath**, not in the production
application or the original JUnit suite. Its script compiles the test classes and
builds the test dependency classpath automatically. It requires Java/Maven/Python
but no external database server. The original 75-test command remains unchanged:

```bash
mvn -B -ntp -Dq10.dbgen=true verify
```

For a quick protocol check, use a fresh output directory:

```bash
python3 scripts/run_full_recomputation.py --customers 100 --batch-sizes 10 --repetitions 1 --batches 4
```

Formal results are saved in
`results/full-recomputation-filesystem-20261217/summary.md`, with per-boundary
`metrics.csv`, `aggregate.json`, exact `protocol.md`, software/hardware information,
source SHA-256 fingerprints and full-result evidence in each run subdirectory.
TSV inputs and full execution logs stay local and are excluded from Git by the
existing ignore rules. Input hashes are recorded; repeated runs are verified to
have identical input. A new script invocation creates a new result directory and
does not overwrite historical results.

### What is compared

The two new test-side classes are `FullRecomputationBenchmark` and
`H2FullRecomputation`. The former reuses `ContinuousRecoveryTest.GatedSource` and
`SnapshotSink` unchanged, together with production `Q10.stream`. The latter keeps
H2 base tables open across stages, applies merges/deletes, and executes the entire
existing `snapshot.sql` at every boundary. Schema, primary keys and output types
follow the original H2 reference; no secondary indexes or incremental query result
are added. Initial and final results also match the original fresh-database
`Q10Test.snapshot` outside timing. Every observation compares all nine H2/Flink
fields, including decimal revenue and rank.

Both engines use the same pre-parsed events, exact per-table order and batches.
Initial base sizes are 2,000 and 20,000 customers (26,025 and 260,025 insertions).
Each customer has four orders and eight lines. One order is outside the date range;
each order initially has one returned line and one non-returned line. After one
excluded warm-up update batch, ten measured batches contain 100 or 1,000 updates
each. The deterministic cycle covers line amount upserts, deletes, reinsertions
and order-date updates. It is a new synthetic workload, not a DBGEN scale factor
or a prefix of the historical million-event inputs.

All four configurations run three times at Flink parallelism 1. Each paired run
uses a fresh JVM with `-Xmx6g`, alternates engine order, and runs engines sequentially.
There are 12 paired runs and 144 matched boundaries including initial/warm-up
observations; 120 boundaries are measured. Those checks are benchmark assertions,
not extra JUnit invocations. The historical p=1/2/4 scaling results remain intact.

### Timing and interpretation

One Flink job stays active across all batches. Setup (planning/startup, initial
load, first observation) is recorded separately. Each measured interval starts
immediately before source gate release and ends at driver observation of a
completed checkpoint with the exact four source positions and a materialized sink
snapshot. Local filesystem checkpoints use a 250 ms interval; the driver polls
every 2 ms. No automatic restarts are permitted in this performance harness.

H2's per-batch interval includes applying updates, commit, execution of the full
query, fetching all result fields and materializing ranks. Update/commit and SQL
execution/fetch times are also available separately. Prepared statements and base
tables are retained. H2 in-memory commit is **not equivalent in durability** to a
Flink checkpoint; the Flink time includes barrier/snapshot/notification waiting
absent from H2. This is an application-level completion comparison, not pure CPU
time or an isolated algorithmic comparison.

Input generation/parsing, assertions, evidence serialization and cleanup are
excluded from both timers. Initial load and the first warm-up batch are preserved
in CSV but excluded from update totals. Summary statistics are medians/ranges of
per-run **sums across ten measured batches**, rather than treating those dependent
batches as independent repetitions. H2/Flink is computed per paired repetition
before taking its median. Below 1 means H2 is faster under this protocol.

Do not combine these times with the startup-inclusive historical scaling times.
Neither engine is tested under a steady-state paced workload; no latency SLA,
algorithmic speedup, production memory bound, or end-to-end exactly-once claim
follows from this experiment. Secondary-index tuning, more warm-up/repetitions,
same-engine baselines and checkpoint/observation-frequency sensitivity remain
future work.

### Preserved unsuccessful attempt

`results/full-recomputation-20261217/STATUS.md` records a superseded attempt using
default memory-backed checkpoints. Its first 20,000-customer run exceeded the
5 MiB per-state checkpoint limit. Six earlier small runs and the failed large run
are retained but excluded from the formal results. All four configurations were
rerun with the same filesystem checkpoint configuration. Checkpoint binary state
is excluded by `/results/**/checkpoints/` in `.gitignore`. The pilot is also excluded
from formal repetition and observation counts.
