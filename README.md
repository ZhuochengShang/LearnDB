# LearnDB

A Rust learning project for query execution, partitions, Arrow batches, and memory ownership with Apache DataFusion. DataFusion supplies SQL planning and physical operators; LearnDB makes execution and result ownership visible, one exercise at a time.

## Run the current partition / memory exercise

Install Rust with Cargo and DuckDB, then run from the repository root:

```sh
mkdir -p data/tpch
duckdb -bail :memory: < scripts/prepare_tpch_sf01.sql
./lab cargo run --locked --example 01_task
```

Generate data in a fresh output directory. The first data preparation and Cargo build may download extensions and dependencies. Parquet files, execution results, and build artifacts are excluded from Git.

[`examples/01_task.rs`](examples/01_task.rs) runs a SELECT / filter / INNER JOIN over TPC-H SF0.1 orders and customer. It prints three plans, executes each root output partition sequentially, stores completed result batches by `(stage_id, partition_id)`, inspects their rows and schemas, and transfers ownership into the final result. The expected total is **96,407 rows**; the terminal previews five rows without a SQL LIMIT. Partition counts can vary and partitions can be empty. SQL output order is not guaranteed without ORDER BY.

```text
SQL -> DataFusion physical plan
            |
      Execute partition p
            |
      Result RecordBatches
            |
      MemoryStore[(0, p)]
            |
      Transfer ownership -> TaskResult -> Print
```

For the sequential exercise, join dynamic filtering is disabled because the installed version can wait for other output partitions. File-stream work stealing is disabled so logs follow planned scan assignments. This loop is not a general scheduler for arbitrary plans. The store holds completed query outputs; it is not a bounded memory pool. Removing entries transfers ownership and does not necessarily free buffers. Stage 0 is a label, not an automatically detected stage boundary. DataFusion still executes the Hash Join.

The current learning path is **partitions -> result storage -> explicit stages -> scheduling**. Network workers, shuffle, spill policies, retries, storage, and transactions are future work. The roadmap and daily notes include planned exercises, not just implemented features.

## 学习材料与其他入口

从 [Day 1](docs/DAY01.md) 查看原始学习任务；当前分区练习从上面的 `01_task` 命令运行。

```sh
cd /path/to/LearnDB
./lab doctor
./lab check
./lab run queries/exercises/01_orders_aggregate.sql
./lab run queries/exercises/01_orders_aggregate.sql --explain
```

主 CLI 支持 `learndb <sql-file> [--explain]`，仅注册 orders 表；它与上面的两表 Join example 是两个入口。普通模式输出结果，`--explain` 输出计划。另有 `./lab run stages` 和 `./lab run stages --workers 2`，演示两份真实输入分区的顺序/并发 COUNT 汇总。性能实验尚未运行。

| 入口 | 用途 |
|---|---|
| [Day 1 完整步骤](docs/DAY01.md) | 今天的时间安排、实现提示、完成条件 |
| [月计划](ROADMAP.md) | 四周目标、范围和取舍 |
| [第 1 周](docs/weeks/week01.md) · [第 2 周](docs/weeks/week02.md) · [第 3 周](docs/weeks/week03.md) · [第 4 周](docs/weeks/week04.md) | 28 天逐日任务、交付物和提问 |
| [进度表](notes/PROGRESS.md) | 记录你实际完成的工作 |
| [源码与现有材料](docs/SOURCE_MAP.md) | 按问题读 DataFusion、Spark 和已有 Rust 项目 |
| [练习约定](docs/EXERCISES.md) | 哪些由你实现、如何求助、怎样验收 |
| [VS Code 与断点](docs/EDITOR.md) | 打开项目、Rust 支持、F5 调试 |
| [第一个 Stage / Worker 实验](docs/STAGES_COUNT.md) | 两份真实 Parquet 分区，顺序/并发 COUNT，Coordinator 汇总 |
| [架构和边界](docs/ARCHITECTURE.md) | DataFusion、分布式练习、存储练习如何关联 |

## 目录

```text
src/main.rs             你实现 Day 1 query runner 的地方
Cargo.toml              DataFusion / Tokio 依赖已启用
queries/exercises/      聚合查询已完成，其余 SQL 仍为练习
scripts/                环境入口与离线数据准备 SQL
data/                   生成的 Parquet（不进 Git）
results/                真实结果、plan 和实验记录（生成物不进 Git）
notes/day01.md…day28.md  每天的预测、观察、源码、复盘
docs/weeks/             每周执行计划
```

LearnDB 的查询路径是 **Rust → DataFusion → Parquet → Arrow RecordBatch**。DuckDB 只在准备数据时使用，不能成为 query runner 的运行依赖。第二周先在单进程内模拟分布式任务；第三周的 mini-LSM 和 snapshot/OCC 是两个独立小实验，不要求接进 DataFusion。

学习版本的顶层依赖固定为 [DataFusion 55.0.0](https://docs.rs/datafusion/55.0.0/datafusion/)。包括传递依赖在内的实际版本由 `Cargo.lock` 记录；本地复现使用 `--locked`。Rust 代码和日志使用英文，学习笔记主要使用中文。
