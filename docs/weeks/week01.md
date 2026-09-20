# Week 1：Query engine，22 小时

> Historical exercise bank (2026-09-19): follow [the active roadmap](../../ROADMAP.md) for order and scope. These day numbers are not current progress. Storage and AI implementation are optional branches.

**PhD study materials:** [研究计划 · Unit A](../PHD_STUDY_PLAN.md)。Volcano + MonetDB/X100；Arrow 和 DataFusion 执行接口。补成本模型、物化边界图与控制 batch size 的实验；已完成的基础练习按缺口回顾。 阅读纳入已有时间预算。使用 [paper-review template](../../notes/PAPER_REVIEW_TEMPLATE.md) 留下论文批评与实验设计。

目标：自己完成一个能读 Parquet、跑 SQL、展示 plan 的 Rust runner。DataFusion 负责实际算子。每一行都是当天的任务，不要求提前实现后续功能。

| Day / 时间 | 概念与动手 | 留下的证据 | 口述问题 |
|---|---|---|---|
| [01](../../notes/day01.md) / 4h | 按 [Day 1](../DAY01.md) 导出数据、实现 runner、聚合/Join/EXPLAIN | 两个结果与 plan；环境版本 | SQL 文本和 physical plan 有何区别？ |
| [02](../../notes/day02.md) / 3h | 输出 logical、optimized、physical plan；改一次过滤条件或投影，跟踪变化 | 三阶段 plan 对照，标出一个 rewrite | 哪些工作发生在规划时，哪些发生在执行时？ |
| [03](../../notes/day03.md) / 3h | 跟 HashJoin 的 build/probe；做重复 key、空表、NULL key fixture；只改一次 join 条件/配置观察 | 手算结果与实际结果；状态生命周期草图 | 等值 join 为什么会放大行数？build side 根据什么识别？ |
| [04](../../notes/day04.md) / 3h | 看 RecordBatch、schema、ArrayRef、validity buffer；自己写一个小 batch 检查/切片实验 | 一个 slice/ownership 例子和内存解释 | zero-copy 是否代表没有任何分配或没有生命周期成本？ |
| [05](../../notes/day05.md) / 3h | 查 memory pool；选 sort 或 window，改变预算/分区数，检查可用 metrics 与临时文件 | 成功/spill/预算失败中的实际现象和限制 | 哪些算子保留状态？超预算一定会 spill 吗？ |
| [06](../../notes/day06.md) / 3h | 自写 Q1/Q3/Q18，最低跑通 Q3；正确性检查后做 warm-up + 至少 5 次同条件测量 | exact SQL、每次样本、plan、计时范围 | 为什么 debug/release、缓存与编译会混淆实验？ |
| [07](../../notes/day07.md) / 3h | 整理 Query Inspector 输出；补缺口；做 5 分钟讲解 | 一个可重跑命令、截图或文字报告、限制 | 如果慢了，先找哪个证据？ |

## 最低交付

- [ ] 两张以上 Parquet 表注册和 SQL 文件入口，真实结果可重跑。
- [ ] 三种 plan 可区分；解释一次优化和一次 join 的结果语义。
- [ ] 一个控制变量实验，保留原始样本。
- [ ] Arrow/内存笔记，明确哪些指标未测到。

低预算不保证某个 DataFusion operator 能 spill。SF0.1 未触发压力时，可以缩小预算或使用有界的合成 workload；得到资源错误同样需要解释。不要为了“好看”写不存在的 peak-memory 值。

本周源码入口见 [SOURCE_MAP](../SOURCE_MAP.md)。完成 gate 后进入 [Week 2](week02.md)。
