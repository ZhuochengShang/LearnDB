# Week 2：Distributed execution，22 小时

> Historical exercise bank (2026-09-19): follow [the active roadmap](../../ROADMAP.md) for order and scope. These day numbers are not current progress. Storage and AI implementation are optional branches.

**PhD study materials:** [研究计划 · Units B–D](../PHD_STUDY_PLAN.md)。SEDA + Little's law → Morsel-driven parallelism + RDD → 内存 reservation 源码。当前先完成 batch channel，随后把任务状态、attempt 发布和资源释放写成不变量。 阅读纳入已有时间预算。使用 [paper-review template](../../notes/PAPER_REVIEW_TEMPLATE.md) 留下论文批评与实验设计。

目标：对一个固定 join/aggregation 查询实现阶段与数据交换。先用单进程 Tokio tasks、手工小表，不实现通用分布式 SQL engine。

| Day / 时间 | 概念与动手 | 留下的证据 | 口述问题 |
|---|---|---|---|
| [08](../../notes/day08.md) / 3h | 自己定义 StageId、TaskId、PartitionId 和 attempt；画固定查询 DAG；顺序执行两个阶段 | DAG、数据依赖、任务状态约定 | 为什么一个 partition 可能执行不止一次？ |
| [09](../../notes/day09.md) / 3h | coordinator 经 bounded channel 分派给 2–4 个 Tokio worker；限制并发、回收结果 | 任务 trace；队列上限；取消后的资源状态 | async、CPU 并行与 backpressure 分别是什么？ |
| [10](../../notes/day10.md) / 3h | 自己实现 hash partition；双方用相同 key 编码和 hash；先排除 NULL key 的 inner join fixture | 每分区行数；每行恰好归属一个 partition | hash(key)%N 要在两侧共享哪些约定？ |
| [11](../../notes/day11.md) / 3h | 将分区写入 Arrow IPC 并读回；按 run/stage/task/attempt 命名输出，完整后才发布 | IPC round trip；shuffle 文件清单 | 部分写入的文件为什么不能让 downstream 消费？ |
| [12](../../notes/day12.md) / 3h | 先等值 hash shuffle，再做 partition-local join；对照广播小表方式 | 与单机 baseline 的 multiset 比较；重复 key 案例 | broadcast 与 shuffle 的数据/内存代价有什么差别？ |
| [13](../../notes/day13.md) / 3h | 造一个 hot key；测 partition 行数/字节/耗时；有余力再实现 salting | skew 前后分布；结果等价检查 | 为什么只给两侧随机加盐会丢失匹配？ |
| [14](../../notes/day14.md) / 4h | 注入 task failure；以 attempt 管理输出和重复结果；补周 gate、演示 | 一次失败/重试 trace；最终聚合不重复 | task 已做完但确认丢失时怎样防止重复累计？ |

## 最低交付

- [ ] 多 worker 有界执行固定查询。
- [ ] hash partition 和 IPC 数据交换可重跑。
- [ ] partition-local join 结果与单机一致，保留重复行。
- [ ] 写出重试、salting 尚未完成的边界，或给出真实验证结果。

正确性先用小 fixture，包括重复 key 和无匹配 key。salting 可以采用大表每行分配一个盐、小表复制至相应盐桶，但必须检验 multiplicity；本周不扩展到任意 outer join。用生产大小数据前先保证 fixture 通过。

参考本仓库的 [COUNT coordinator](../../src/labs/count.rs)、[worker](../../src/labs/count/worker.rs) 和 [Stage 说明](../STAGES_COUNT.md)。当前 Tokio 版本是单进程学习模型，不能把模拟失败写成跨主机容错证据。

若时间不足，先保留 Day 12 的正确 join 和 Day 14 的恢复设计，salting/heartbeat 实现移到之后。下一步：[Week 3](week03.md)。
