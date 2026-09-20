# LearnDB, one runnable change at a time

## Latest checkpoint — 2026-09-20

`scheduler_demo` now exercises the implemented library scheduler/coordinator/worker with three tasks and two slots. `partition_demo` connects that library path to `SELECT * FROM orders`: verified eight partition tasks, two slots, 150,000 rows and finished scheduler state. The older `current.rs` Join retains its own four-slot implementation.

Next: explain the real file/row-group/scan mapping, then write the still-empty `11_batch_channel` and integrate streaming into the existing coordinator. Example 12 remains a scaffold even though coordinator methods now exist in `src/`; filenames alone are not a progress measure. [Evidence](../notes/PROGRESS.md).

## 后续练习骨架（尚未实现）

10 已实现整数有界队列练习；11–18 为后续练习骨架，编译成功不代表功能已实现。文件编号保留为稳定名称；实际学习顺序以 [ROADMAP](../ROADMAP.md) 为准，不必按编号递增实现：

| 文件 | 目标 |
|---|---|
| [10_backpressure.rs](10_backpressure.rs) | Bounded channel |
| [11_batch_channel.rs](11_batch_channel.rs) | Batch ownership transfer |
| [12_coordinator.rs](12_coordinator.rs) | Coordinator |
| [13_cancellation.rs](13_cancellation.rs) | Failure and cancellation |
| [14_retry.rs](14_retry.rs) | Task retries |
| [15_memory_budget.rs](15_memory_budget.rs) | Memory accounting and budget |
| [16_stage_dag.rs](16_stage_dag.rs) | Stage dependencies |
| [17_shuffle.rs](17_shuffle.rs) | Shuffle exchange |
| [18_tuning.rs](18_tuning.rs) | Measured tuning experiment |

最近的代码暂停点是 `11_batch_channel.rs`。当前先复盘已有 scheduler 和文件/计划分区，再用 11 连接真实 Batch。13 的基础取消在前，14 的完整 retry publication 放在 block store / shuffle 契约之后；15 的预算先于完整 shuffle。原文件与编号保留。

这条路线从提交一条 SQL 开始，逐渐让执行分区、结果存储和所有权变得可见。每个 `.rs` 文件都可单独运行。01–06 不依赖教学辅助模块；07、08 与工作版本共用可选观察器 `support/monitor.rs`。保留少量重复代码，是为了让读者能单独阅读、运行和比较每一步。

```text
examples/
  01_sql.rs              SQL expression
  02_parquet.rs          + register a Parquet table
  03_plans.rs            + join query and plan inspection
  04_partitions.rs       change execution to a partition loop
  05_memory_store.rs     + store, inspect, and transfer batches
  06_query_request.rs    rename query-level Task to QueryRequest
  07_partition_tasks.rs  + explicit partition task descriptions
  08_worker.rs           extract execution into one worker function
  current.rs             current working example with optional monitoring
  support/monitor.rs     optional observer
```

**学习方式：把上一步看作起点，下一步看作修改后的完整文件。** 每个文件开头的英文注释列出新增或替换的代码。先运行上一步、预测变化，再打开下一步比较；不用同时运行多个文件，也不用一次粘贴所有版本。`current.rs` 是完整工作入口；编号文件是这条路线的各个学习步骤。

**来源说明：01–05 是根据当前代码和已有学习过程重建的教学版本，不是当时逐字保存的历史代码。06 是这次命名调整后的精简快照，移除了可选的监控组件。** 带监控的修改前后原始文件保存在 [命名修改记录](../docs/history/query-request-rename/README.md)。这些文件没有伪造历史日期或 Git 提交。

07 保留了学习者自己添加 PartitionTask 的版本，清理了重复的 stage_id 定义、格式和 help 命令。08 是基于它提取 Worker 函数的下一步；[说明与职责图](../docs/WORKER.md) 展示具体变化。并发路线见 [Worker Pool plan](../docs/WORKER_POOL_PLAN.md)。

## 从第一步运行

在仓库根目录使用现有的 Cargo.lock。首次准备环境、依赖和数据按 [项目说明](../README.md) 操作。01 不需要数据文件；02 需要 orders；03–08 需要 orders 和 customer。

```sh
./lab cargo run --locked --offline --example 01_sql
```

每次只换一个 example 名称：

| 步骤 / 代码 | Example 名称 | 新增概念 | 检查结果 |
|---|---|---|---|
| [01 · SQL](01_sql.rs) | `01_sql` | SessionContext、async、await、SQL 字符串 | answer = 3 |
| [02 · Parquet](02_parquet.rs) | `02_parquet` | 文件注册为 SQL 表；DataFusion 读取本地数据 | orders = 150,000 |
| [03 · Plans](03_plans.rs) | `03_plans` | 两表 Join；logical / optimized / physical plan；整条计划执行 | 96,407 行 |
| [04 · Partitions](04_partitions.rs) | `04_partitions` | 读取实际输出分区数；逐分区 execute / collect | 合计仍是 96,407 行 |
| [05 · MemoryStore](05_memory_store.rs) | `05_memory_store` | HashMap key、插入、借用检查、移出与所有权转交 | Store 最后为空；结果仍有 96,407 行 |
| [06 · QueryRequest](06_query_request.rs) | `06_query_request` | 将整条查询与未来的分区任务区分开 | 输出相同；日志显示 Query |
| [07 · PartitionTask](07_partition_tasks.rs) | `07_partition_tasks` | 先创建任务描述，再逐个执行 | 一个分区一个任务；96,407 行 |
| [08 · Worker](08_worker.rs) | `08_worker` | 提取执行单个任务的函数 | 同样的任务和结果；仍顺序执行 |

03–05 中的 `Task` 是沿用早期练习的临时名字，代表整条查询。06 将它改为 `QueryRequest`，并把 `TaskResult` 改成 `QueryResult`。这些版本刻意保留了这个修正，让读者理解为什么要改名。

当前工作版本是 [current.rs](current.rs)。查询类型使用 QueryRequest；可选监控见 [监控指南](../docs/MONITOR.md)。

```sh
./lab current
./lab monitor
./lab monitor --live --port 8766
```

`./lab current` 等价于 `./lab cargo run --locked --offline --example current`。原来的 `--example 01_task` 已改为 `--example current`。

## 每一步应该回答什么

1. **SQL**：Rust 是查询请求的宿主；真正解析和执行 SQL 的是谁？`Ok(())` 与 `await?` 分别做什么？
2. **Parquet**：文件路径和 SQL 表名有什么区别？为什么需要 register？
3. **Plans**：Filter 下推到了哪里？实际 Join 是 CollectLeft 还是 Partitioned？以打印的计划为准，不预设策略。
4. **Partitions**：输出分区数在哪里读到？为什么一个分区可能为空？顺序执行能否也使用分区？
5. **MemoryStore**：insert 移动了什么？借用检查是否移除数据？remove 后数据是否仍由 output 持有？
6. **Naming**：QueryRequest 描述整个请求；未来的 PartitionTask 描述共享计划中一个分区的工作。仅增加 stage_id 会不会自动形成 Stage？

03–08 沿用当前示例的顺序执行配置：关闭 Join 动态过滤和扫描任务窃取。它们不是任意执行计划的通用调度器。Stage 0 是标签；MemoryStore 保存完成的查询结果，没有自动 Stage 切分、预算或 spill。

## 比较相邻版本

```sh
git diff --no-index -- examples/03_plans.rs examples/04_partitions.rs
git diff --no-index -- examples/04_partitions.rs examples/05_memory_store.rs
git diff --no-index -- examples/05_memory_store.rs examples/06_query_request.rs
git diff --no-index -- examples/07_partition_tasks.rs examples/08_worker.rs
```

`git diff --no-index` 在发现差异时退出码为 1，这是正常行为。01→02 是读取数据的变化，02→03 引入完整 Join 示例；03 之后保持同一条查询，便于观察执行组织方式的变化。

一次性验证所有学习版本：

```sh
python3 scripts/check_lessons.py
```

检查程序默认实际运行八个版本，也可指定 example 名称只验证对应步骤，并保存日志与结果到被 Git 忽略的 `results/learning/`。它验证固定数据集的已知答案、总行数、存储转移和命名，不是通用 SQL 正确性或多重集合等价性证明。不要将不同分区数、Batch 数或前五行顺序当成失败；这些不是稳定的结果契约。

## 下一步：保留你的实现机会

07 已增加 `PartitionTask { query_id, task_id, stage_id, partition_id }`；08 已提取 Worker 函数；09/current 已有有限并发调度。current 现为四个逻辑 slots。下一步解释两 slots 的调度过程，区分输入/输出分区，再连接 streaming、block lifetime、预算和 spill。Stage DAG 和交换边界仍待实现。

现有调度循环见 [Worker Pool checkpoint](../docs/WORKER_POOL_PLAN.md)，后续顺序见 [ROADMAP](../ROADMAP.md)。保留 `current.rs` 作为你的工作区，不把未来代码预先替你写完。

另一个已有的 [COUNT Stage 实验](../docs/STAGES_COUNT.md) 是独立支线：固定两个输入任务和一个汇总步骤，可使用两个本地 Tokio worker。它不能证明当前 Join 已实现 Stage 切分或分布式调度。

后续更新约定：保留已有学习文件；每学完一个新概念，新增一个独立编号版本，记录“改动 / 原因 / 运行命令 / 观察结果 / 仍未实现”，并更新这里的表格。修复旧版时说明原因；实际学习日期和用时由学习者记录，不能由代码通过检查来推断。
