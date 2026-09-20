# 第一个 Stage / Coordinator / Worker 实验

目标查询：`SELECT COUNT(*) FROM orders`。先顺序执行，再并发执行。两种方式都必须等于原始文件计数。

## 运行

在 LearnDB 根目录：

```sh
# 默认一个 worker：task 0 完成后才执行 task 1
./lab run stages

# 两个 Tokio worker task：先提交两个任务，再等待完成
./lab run stages --workers 2
```

每次会用 DataFusion 将原始 orders 按 `o_orderkey % 2` 导出到新的 `results/stages-…/partition-0/` 和 `partition-1/` 目录。每个目录是一份输入分区，里面可以有 Parquet 文件。原始数据不修改；不使用 DuckDB。仅针对本地 TPC-H 的正整数、非 NULL order key。

每次保留一套分区和 `summary.txt`，重复运行会增加磁盘占用。输入准备不属于下图的两个 stage，也不是查询速度比较。COUNT 可能利用 Parquet 元数据，不保证逐行扫描。

```text
准备输入：orders.parquet → 偶数 key 分区 P0 + 奇数 key 分区 P1

Stage 0：每个输入分区独立计数
    Task 0 → Worker 0 → count(P0) ─┐
    Task 1 → Worker 1 → count(P1) ─┤
                                 │ 所有任务成功完成
                                 ▼
Stage 1：Coordinator 汇总       count(P0) + count(P1)
                                 │
                                 ▼
                      与原始 orders COUNT 比较
```

顺序模式中两个任务都由 worker 0 执行；并发模式中使用 worker 0 和 worker 1。

## 按这个顺序读代码

| 文件 | 先看哪里 | 回答的问题 |
|---|---|---|
| [task.rs](../src/labs/count/task.rs) | Partition、Task、TaskResult | 数据分区和工作任务为什么是两个类型？ |
| [worker.rs](../src/labs/count/worker.rs) | execute | worker 接收什么，返回什么？它知道完整 DAG 吗？ |
| [query.rs](../src/labs/count/query.rs) | count_partition，再看 split_orders | 两个 worker 怎么保证没有读取同一份完整输入？ |
| [count.rs — coordinator](../src/labs/count.rs) | 顺序分支，再看 JoinSet 分支 | 哪行表示分派？哪行等待？Stage 1 为什么不能提前开始？ |
| [main.rs](../src/main.rs) | stages 参数分支 | 命令如何进入 Coordinator？ |

2026-09-19：以上代码从 `src/` 顶层迁入 `labs/count`，保留原行为。新的
`src/execution/` 是通用执行模块骨架，尚未替代这份独立 COUNT 实验。

## 最值得对照的代码

顺序：

```rust
for task in tasks {
    results.push(worker::execute(task, 0).await?);
}
```

这里 `.await` 在循环里，必须等当前任务完成才进入下一轮。

并发：

```rust
for (worker_id, task) in tasks.into_iter().enumerate() {
    running.spawn(worker::execute(task, worker_id));
}
while let Some(result) = running.join_next().await {
    results.push(result.context("worker task panicked or was cancelled")??);
}
```

这里先 spawn 两个任务，再收取结果。完成顺序不保证；汇总前按 partition id 排序。两个 `?` 分别处理 Tokio task 错误与 worker 内部查询错误；任意一个失败，就返回错误，不执行 Stage 1。这里没有自动 retry。

## 这个例子实现到哪一层

- DAG 是明确写在控制流程中的 `Stage 0 → Stage 1`，不是通用 DAG 调度器，也没有从任意 SQL 自动拆 stage。
- Worker 是单进程中的异步函数/Tokio task，不是长期运行的网络服务。顺序模式直接 await，不创建独立 Tokio task。
- 只有两个任务，所以在途任务最多为 1 或 2；每个 worker 的 DataFusion target partitions 配为 1。这不是完整进程内存上限，尚无显式 memory pool budget、spill 策略或队列。
- 交换的是两个标量计数，没有实现 Arrow IPC shuffle。文件切分是输入准备；不能称为通用 shuffle join。
- COUNT 可分解成各分区 COUNT 后求和。这个合并方法不能直接套用到 AVG、COUNT DISTINCT 或局部 top-k。

官方接口：[DataFusion 55 DataFrame](https://docs.rs/datafusion/55.0.0/datafusion/dataframe/struct.DataFrame.html)、[Tokio JoinSet](https://docs.rs/tokio/latest/tokio/task/struct.JoinSet.html)。

## 你接下来自己做的练习

1. 先预测顺序版 START/DONE 的顺序，再运行检查。
2. 并发版观察 dispatch 和 START/DONE；不要要求每次输出顺序一样。
3. 在 `worker::execute`、`running.spawn`、`running.join_next().await`、最终 sum 设置断点。
4. 解释：为什么 COUNT 结果可以直接相加？为什么只对两个结果求平均不能正确合并一般 AVG？

先写下理解，再考虑扩成 4 个分区、2 个 worker 的就绪队列。不要只把当前循环的任务数改成 4 就称为受限调度：并发分支目前会一次性 spawn 所有任务。
