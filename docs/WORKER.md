# Step 08: execute one partition task

这一课只提取函数：同一条 SQL、同一个物理计划、同样的分区顺序，结果保持不变。

```sh
./lab cargo run --locked --offline --example 08_worker
```

工作版本已同步，可使用 `./lab current` 或 `./lab monitor`。

```text
execute_query()                      execute_partition_task()
     |                                        |
     +-- Plan once                            |
     +-- Create PartitionTasks                |
     |                                        |
     +-- Choose one task -------------------->|
     |    task + shared plan + context        +-- execute(partition_id)
     |                                        +-- collect the stream
     |<---------------- Return batches -------+
     |                                        |
     +-- Record the collected batches         |
     +-- Move batches into MemoryStore        |
     +-- Choose the next task                 |
```

Worker 没有注册表、解析 SQL、创建任务或写 MemoryStore。它只执行传入计划的一个输出分区。

```rust
async fn execute_partition_task(
    task: &PartitionTask,
    physical_plan: Arc<dyn ExecutionPlan>,
    task_ctx: Arc<TaskContext>,
) -> anyhow::Result<Vec<RecordBatch>> {
    let stream = physical_plan.execute(task.partition_id, task_ctx)?;
    let batches = common::collect(stream).await?;
    Ok(batches)
}
```

| 部分 | 含义 |
|---|---|
| `&PartitionTask` | 借用任务描述，读取 partition_id |
| `Arc<dyn ExecutionPlan>` | 共享已有执行计划，不重新规划 SQL |
| `Arc<TaskContext>` | 共享执行上下文，提供执行资源和配置 |
| `Vec<RecordBatch>` | 返回该分区的结果，所有权交给调用方 |
| `?` | 执行或收集出错时，将错误返回调用方 |

`execute()` 返回流；`collect().await` 消费这个流并收集 Batch。拿到 stream 不代表整个分区已经完成。

第七步循环里的 execute / collect 两行，替换为：

```rust
let batches =
    execute_partition_task(task, physical_plan.clone(), task_ctx.clone()).await?;
```

这里 `.clone()` 克隆的是 Arc 共享句柄，增加共享所有权，不会深拷贝计划或输入数据。返回后，调用方继续记录 `monitor.collected(...)` 并执行 `memory.insert(...)`。观察器的 collected 检查点位于 Worker 返回之后。

因为循环中每次都立即 `.await`，当前仍然只有一个外层分区任务在执行。Worker 是函数职责，不是新建的线程、进程或网络服务。

## 对比和验证

```sh
git diff --no-index -- examples/07_partition_tasks.rs examples/08_worker.rs
python3 scripts/check_lessons.py 07_partition_tasks 08_worker
```

diff 有差异时返回退出码 1 是正常的。07 保存了学习者的分区任务版本；本次仅去掉重复的 stage_id 定义、格式化并修正 help 命令。08 在此基础上增加 Worker 函数。两者都包含可选观察器，且共享 `support/monitor.rs`。

验收：每个实际输出分区对应一个任务；Query ID 为 1、Stage ID 为 0；最终 96,407 行；Store 转交后为 0。行数验证不等于通用 SQL 结果等价证明。

先自己解释：Worker 为什么不接收 SQL 字符串？返回 Vec 后为什么数据没有随函数结束而消失？立即 await 为什么仍然顺序执行？

之后才增加最多两个活动任务，再学习私有/共享数据和内存预算；这一课没有改变调度并发度。
