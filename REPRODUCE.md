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
