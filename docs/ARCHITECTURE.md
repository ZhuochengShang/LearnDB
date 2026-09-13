# 架构与学习边界

```text
Week 1: SQL file → your Rust runner → DataFusion → Parquet
                                      ↓
                           plan + Arrow batches + metrics

Week 2: your coordinator → in-process worker tasks
                          → hash partitions / Arrow IPC shuffle
                          → partition-local execution → final result

Week 3: independent experiments
        A. WAL → MemTable → SST → compaction → cache/Bloom
        B. immutable file set → snapshot manifest → OCC commit

Week 4: real metrics → rules / structured proposal
                   → bounded experiment → correctness + performance verifier
```

DataFusion 负责 SQL/优化器/物理算子。你练习的是外部编排、数据交换、资源和验证逻辑。Week 2 用一个固定 join/aggregation 查询演示阶段划分，不实现任意 DataFusion plan 的分布式序列化或完整 SQL 调度器。先用手工小数据确保等值 join 正确，再上 TPC-H。

Week 2 的 Tokio worker 是单进程模拟，不能据此声称跨主机容错。失败注入可用显式 task error 或取消；先验证 attempt 去重和最终结果，再考虑 heartbeat。跨进程通信属于后续扩展。

Mini-LSM 的点查询/恢复与 Parquet 分析查询是两个练习；snapshot/OCC 使用小型文件清单和原子提交协议。一个 stale-version 检查不足以证明完整 snapshot isolation；需要说明并发检查/发布如何同步、读写集合和具体冲突策略。本月不要求将这些部分变成统一持久数据库。

Week 4 的 proposer 可先手写或回放 JSON。没有真实模型调用就标记为 rule/replay experiment。优化 action 只能改变已实现且可测量的参数；指标缺失时不推测。正确性失败直接拒绝，性能改善必须有重复测量支持。

本月不实施 Raft、Kubernetes、云服务或通用存储引擎集成。SF10、真实多进程 worker 和 live LLM 都是之后的扩展项。
