# 按问题读源码

每次限 20–30 分钟：先写问题，定位一个函数，跟一层调用，记下输入/输出/不变量。不要从仓库首页顺序通读。

| 天数 | 问题与入口 | 阅读产物 |
|---|---|---|
| 1–2 | [DataFusion 55 API](https://docs.rs/datafusion/55.0.0/datafusion/)：搜索 SessionContext、DataFrame；从 API 的 Source 链接进入 | 标出规划和执行的边界 |
| 2 | [当前计划打印示例](../examples/01_task.rs) | SQL → logical → physical 的对照 |
| 3 | 在 DataFusion API 搜索 HashJoinExec；对照当前示例 | 哪边 build/probe，何时保留状态 |
| 4–5 | DataFusion re-export 的 Arrow、MemoryPool、RuntimeEnv；[Rust ownership](https://doc.rust-lang.org/book/ch04-00-understanding-ownership.html) | batch/buffer 生命周期、预算释放点 |
| 8–9 | [coordinator.rs](../src/coordinator.rs)、[worker.rs](../src/worker.rs)、[Stage 练习](STAGES_COUNT.md) | 固定 query、worker 边界及其局限 |
| 10–14 | 对照第 2 周任务，查 DataFusion 的 RepartitionExec 与执行流 | Exchange、partitioning、retry 对应关系 |
| 15–21 | [第 3 周存储与事务练习](weeks/week03.md) | 每天只查一个不变量，不安排整书阅读 |
| 22–28 | [第 4 周控制器与验证练习](weeks/week04.md) | 把控制器验证与 live-agent 效果分开 |

顶层 DataFusion 版本固定为 55.0.0；内部 crate 的实际版本以 Cargo.lock 为准。安装依赖后可在 Cargo registry 内搜索同名符号，或进入对应版本 docs.rs 的 Source 页面。

官方准备资料：[DataFusion 入门](https://datafusion.apache.org/user-guide/example-usage.html)、[DuckDB TPC-H 数据生成](https://duckdb.org/docs/current/core_extensions/tpch)。这些链接在 2026-09-12 核对；在线文档可能继续更新。
