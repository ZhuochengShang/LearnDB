# Worker Pool Learning Plan

这份笔记记录 LearnDB 从顺序执行分区走向有限并发 worker pool 的路线。当前练习仍在 `examples/current.rs`；本次只保存计划，不改你的工作文件。

## Current checkpoint

```text
QueryRequest
    -> DataFusion physical plan
    -> one PartitionTask per output partition
    -> worker executes one partition
    -> MemoryStore[(stage_id, partition_id)]
    -> QueryResult
```

`current.rs` 已从“启动一个立即等待”推进到有限并发 slots：填充空闲 slots、接收一个完成结果、归还 slot 后继续分派。`WorkerResult` 携带 `worker_id`、任务描述和 `RecordBatch`；它报告完成者，不代表独立进程。

当前学习顺序补充：已完成 [Batch 所有权对照实验](../notes/BATCH_OWNERSHIP.md)。接下来先写独立的 `10_backpressure.rs`：有界 channel、慢消费者、逐 Batch 所有权传递。完成后接回 worker pool，再提取 Coordinator、增加取消/错误处理和内存预算。下列编号保留为原始路线，尚未实现的组件不视为已完成。

## Target behavior

```text
Coordinator: task queue [P0, P1, P2, ...]
       |                    |
       v                    v
   Worker 0              Worker 1       (最多两个 active tasks)
       |                    |
       +------ WorkerResult-+--> MemoryStore[(stage, partition)]
                                  |
                            dispatch next task
```

核心不变量：每个 task 只分派一次（除非 retry）；active task 数不超过 worker 数；`join_next()` 按完成顺序返回 task；完成结果的所有权移动到 MemoryStore；所有 task 完成后才进入下一个 stage。

## Step 09 — two workers

在 `current.rs` 中保留 `VecDeque<PartitionTask>`，添加 `available_workers: VecDeque<usize>`，初始为 `[0, 1]`。

循环：

1. 有空闲 worker 且队列非空时，取一个 task 并 `spawn`。
2. future 捕获 `worker_id`，返回 `WorkerResult`。
3. active set 已满，或没有空闲 worker 时，调用一次 `join_next()`。
4. 收到结果后把 worker id 放回队列，将 batches 写入 MemoryStore，再继续派发。

验收：日志出现 Worker 0 和 Worker 1；active task 不超过 2；总行数仍为 96,407；Store 最后为空。

## Step 10 — Coordinator

把创建队列、派发、接收结果、写 MemoryStore 提取为 `run_stage(...)`。`main` 只负责构造 `QueryRequest`、规划和打印 `QueryResult`。

## Step 11 — backpressure and failure

将最大并发数改成 `worker_count` 参数，测试 1、2、4。模拟一个失败 task，区分 `JoinError` 与业务错误；取消 query 时使用 `abort_all()`，并确认中间结果有清理路径。

## Step 12 — retry identity

增加 `attempt_id`。重试写入同一个逻辑 block；迟到的旧 attempt 必须被忽略或覆盖。状态为 `Pending -> Running -> Succeeded/Failed`。

## Step 13 — memory accounting

为 MemoryStore 增加 `used_bytes`、`budget_bytes` 和近似 batch 大小。超预算先返回错误；spill 到本地文件留到后续步骤。

## Step 14 — stages and shuffle

根据 physical plan 标出 `RepartitionExec`、merge 或 blocking aggregate，先实现静态 stage 描述和 barrier，再实现 shuffle block key 与下游读取。DataFusion 负责 operator 语义，LearnDB 负责编排。

## Interview mapping

| LearnDB | Distributed systems |
|---|---|
| `QueryRequest` | Driver 的 query/job |
| `PartitionTask` | stage partition task |
| `JoinSet` | async completion set |
| `available_workers` | scheduler slots |
| `MemoryStore` | intermediate block / BlockManager |
| `stage_id` barrier | shuffle dependency |
| `attempt_id` | retry attempt |

Spark 中 Driver 生成 stages/tasks，Executor 在 worker 节点以线程运行 tasks；本地 LearnDB 用 Tokio tasks 模拟这个关系。`JoinSet` 只管理 future 完成，不会自动创建两个 worker 或限制并发。[Spark cluster overview](https://spark.apache.org/docs/latest/cluster-overview.html) · [Tokio JoinSet](https://docs.rs/tokio/latest/tokio/task/struct.JoinSet.html)

## Practice record

每完成一步，在 `notes/PROGRESS.md` 记录命令、worker/task 顺序、总行数和一个修复点。下一份独立快照可命名为 `examples/09_worker_pool.rs`；`current.rs` 保留为你的工作区。
