# Week 3：Storage 与 transactions，22 小时

> Historical exercise bank (2026-09-19): follow [the active roadmap](../../ROADMAP.md) for order and scope. These day numbers are not current progress. Storage and AI implementation are optional branches.

**PhD study materials:** [研究计划 · Unit E](../PHD_STUDY_PLAN.md)。ARIES 选读 → LSM-tree → Kung–Robinson OCC。重点产物是崩溃状态矩阵、恢复假设、事务依赖图与受限协议的正确性论证。 阅读纳入已有时间预算。使用 [paper-review template](../../notes/PAPER_REVIEW_TEMPLATE.md) 留下论文批评与实验设计。

目标：用小 KV 数据理解恢复与版本；mini-LSM 和 snapshot/OCC 各有独立测试，不接进 Parquet query runner。

| Day / 时间 | 概念与动手 | 留下的证据 | 口述问题 |
|---|---|---|---|
| [15](../../notes/day15.md) / 3h | 自己设计带长度/校验的 WAL record、put/delete、确认写入时机；重放日志；截断末尾实验 | WAL 格式和恢复测试；durability 假设 | write 返回和 fsync 完成有什么区别？ |
| [16](../../notes/day16.md) / 3h | BTreeMap MemTable；latest-write-wins 与 tombstone；接上 WAL | put/get/delete/reopen；重复写和删除案例 | 删除为什么也需要一条持久记录？ |
| [17](../../notes/day17.md) / 3h | 写 sorted immutable SST；最小索引；flush 后发布 manifest，再考虑丢弃旧 WAL | flush/reopen 后结果一致；失败窗口列表 | SST 写一半时系统怎样知道它不能用？ |
| [18](../../notes/day18.md) / 3h | 做两个 SST 的 merge；解释覆盖顺序/tombstone；时间不足先手工推导 | compaction 前后同一组 get 结果 | 什么时候可以安全丢弃 tombstone？ |
| [19](../../notes/day19.md) / 3h | 选 Bloom 或 cache 实现一个；对照 hit/miss workload；另一个画流程 | 有/无组件的计数；分母和限制 | false positive 与 false negative 有何不同？ |
| [20](../../notes/day20.md) / 3h | 独立 snapshot 实验：immutable file set + version manifest；旧 reader 固定旧版本 | snapshot 10/11 的可见文件列表 | snapshot 引用的旧文件何时可回收？ |
| [21](../../notes/day21.md) / 4h | 两 writer 从同一版本出发；在同一临界区检查版本与提交；补 gate | 一个成功一个冲突；串行/并发案例 | 只在写入前读一次 version 为什么不够？ |

## 最低交付

- [ ] acknowledged write 的 WAL 重启恢复；截断尾部的行为明确定义。
- [ ] MemTable + 单个 SST 的点查/删除/重启正确。
- [ ] 独立 snapshot/OCC 实验，check-and-publish 有同步。
- [ ] 说明 compaction/Bloom/cache 哪些已实现，哪些只有推导。

Durability 要说明记录/文件/目录同步与平台假设；不要把模拟进程退出等同于真实断电。确认 SST 发布前不得清除唯一可恢复日志。短读尾部与中段 checksum 损坏分别处理；无法证明完整性时明确报错。

OCC 最小版可以拒绝所有 stale-version writer，这是保守冲突策略，不是完整 MVCC 或通用 snapshot isolation。Raft 只比较其解决的问题，不实现。下一步：[Week 4](week04.md)。
