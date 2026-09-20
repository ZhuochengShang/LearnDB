# 按问题读源码

研究材料入口：[PhD study plan](PHD_STUDY_PLAN.md)，包含论文选读、推导/反例、实验和与本地版本匹配的源码链接。当前按 [ROADMAP](../ROADMAP.md) 的 M1/M2 从已有 scheduler 和分区开始，再用 Unit B 连接 batch channel。下表天数是历史练习编号。

每次限 20–30 分钟：先写问题，定位一个函数，跟一层调用，记下输入/输出/不变量。不要从仓库首页顺序通读。

| 天数 | 问题与入口 | 阅读产物 |
|---|---|---|
| 1–2 | [DataFusion 55 API](https://docs.rs/datafusion/55.0.0/datafusion/)：搜索 SessionContext、DataFrame；从 API 的 Source 链接进入 | 标出规划和执行的边界 |
| 2 | [三类计划示例](../examples/03_plans.rs)；`current.rs` 目前仅启用 physical plan 打印 | SQL → logical → physical 的对照 |
| 3 | 在 DataFusion API 搜索 HashJoinExec；对照当前示例 | 哪边 build/probe，何时保留状态 |
| 4–5 | DataFusion re-export 的 Arrow、MemoryPool、RuntimeEnv；[Rust ownership](https://doc.rust-lang.org/book/ch04-00-understanding-ownership.html) | batch/buffer 生命周期、预算释放点 |
| 8–9 | [COUNT coordinator](../src/labs/count.rs)、[worker.rs](../src/labs/count/worker.rs)、[Stage 练习](STAGES_COUNT.md) | 固定 query、worker 边界及其局限 |
| 10–14 | 对照第 2 周任务，查 DataFusion 的 RepartitionExec 与执行流 | Exchange、partitioning、retry 对应关系 |
| 15–21 | [第 3 周存储与事务练习](weeks/week03.md) | 每天只查一个不变量，不安排整书阅读 |
| 22–28 | [第 4 周控制器与验证练习](weeks/week04.md) | 把控制器验证与 live-agent 效果分开 |

顶层 DataFusion 版本固定为 55.0.0；2026-09-18 核验的 `datafusion-physical-plan` / `datafusion-execution` 为 55.1.0，Tokio 为 1.53.1，`arrow-array` 为 59.3.0。内部 crate 的实际版本以 Cargo.lock 为准。安装依赖后可在 Cargo registry 内搜索同名符号，或进入对应版本 docs.rs 的 Source 页面。上述研究计划提供当前安装的精确源码入口；升级后重新定位。

官方准备资料：[DataFusion 入门](https://datafusion.apache.org/user-guide/example-usage.html)、[DuckDB TPC-H 数据生成](https://duckdb.org/docs/current/core_extensions/tpch)。这些链接在 2026-09-12 核对；在线文档可能继续更新。

## Spark runtime map for the active milestones

Local symbols inspected 2026-09-19 in the existing Spark source checkout (study baseline 3.5.1). Follow the symbol if line numbers change. Read one path and state one invariant, rather than reading an entire subsystem.

| Milestone / question | Local source |
|---|---|
| M1: who submits tasks and matches resources? | [TaskSchedulerImpl.submitTasks](</Users/clockorangezoe/Desktop/Interview/apache-spark/core/src/main/scala/org/apache/spark/scheduler/TaskSchedulerImpl.scala:249>), then `resourceOffers` at 519 |
| M1: where does executor task execution begin? | [Executor.launchTask](</Users/clockorangezoe/Desktop/Interview/apache-spark/core/src/main/scala/org/apache/spark/executor/Executor.scala:354>) |
| M2: how is file work grouped into tasks? | [FilePartition](</Users/clockorangezoe/Desktop/Interview/apache-spark/sql/core/src/main/scala/org/apache/spark/sql/execution/datasources/FilePartition.scala:33>), `getFilePartitions` at 87 and `maxSplitBytes` at 109 |
| M3: what does a real block manager own? | [BlockManager](</Users/clockorangezoe/Desktop/Interview/apache-spark/core/src/main/scala/org/apache/spark/storage/BlockManager.scala:172>); select one put/get/release path |
| M4: how do memory requests coordinate? | [UnifiedMemoryManager.acquireExecutionMemory](</Users/clockorangezoe/Desktop/Interview/apache-spark/core/src/main/scala/org/apache/spark/memory/UnifiedMemoryManager.scala:85>), [ExecutionMemoryPool.acquireMemory](</Users/clockorangezoe/Desktop/Interview/apache-spark/core/src/main/scala/org/apache/spark/memory/ExecutionMemoryPool.scala:91>) |
| M5: who makes dependent stages runnable? | [DAGScheduler.submitStage](</Users/clockorangezoe/Desktop/Interview/apache-spark/core/src/main/scala/org/apache/spark/scheduler/DAGScheduler.scala:1386>), then `submitMissingTasks` at 1476 |
| M5: where is SQL exchange execution connected? | [ShuffleExchangeExec.doExecute](</Users/clockorangezoe/Desktop/Interview/apache-spark/sql/core/src/main/scala/org/apache/spark/sql/execution/exchange/ShuffleExchangeExec.scala:192>) |

For locks, failure paths, and earlier runnable Spark exercises, reuse the [Spark runtime worksheet](</Users/clockorangezoe/Desktop/Interview/ByteDance_Search_First_Research/SPARK_RUNTIME_INTERVIEW_PATH.md>). Its sessions are references for this roadmap, not extra assignments on a competing calendar.
