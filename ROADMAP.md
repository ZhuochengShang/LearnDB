# Month plan：28 天，四个可解释的小里程碑

建议预算 **88 小时**：每周 6 天 × 3 小时 + 1 天 × 4 小时。Day 1 为 4 小时、第 7 天为 3 小时；其余周第 7 天用 4 小时复盘。下载和编译可能另需等待，不用等待时间强行挤掉理解。天数是学习顺序，没有绑定日期。

目标是能从 SQL 推导到执行、数据交换、恢复和验证。每周都留下可讲解的结果，不以代码量衡量进度。

| 周 | 主题 | 最低完成目标 | 有余力再做 |
|---|---|---|---|
| [1](docs/weeks/week01.md) | Query engine | Parquet query runner；聚合/Join/EXPLAIN；一个参数实验；解释 Arrow 和内存 | Q1/Q3/Q18 全部测量、operator metrics 汇总 |
| [2](docs/weeks/week02.md) | Distributed execution | 单进程 worker；固定查询的 hash shuffle join；和单机结果相同 | skew salting、失败注入/attempt 去重完整演示 |
| [3](docs/weeks/week03.md) | Storage / transactions | WAL 恢复、MemTable/SST 点查询；一个 snapshot/OCC 冲突小实验 | compaction、Bloom/cache 完整实现和测量 |
| [4](docs/weeks/week04.md) | AI for DB / verification | 真实 metrics；rule proposer；执行和正确性验证；一个有证据的改进或失败案例 | live LLM proposer、三个完整 demo |

## 每周结束的 gate

1. **Week 1**：从一条 SQL 画出真实 plan，指出至少一个可能持有大量状态的算子。未跑通查询则先补齐，不开始 scheduler。
2. **Week 2**：改变分区数后结果不变；重复 key 的 multiplicity 保持；知道单进程模拟与真实网络的区别。
3. **Week 3**：重启后读到已确认写入；记录 WAL 持久化假设；两个 writer 不能同时以相同旧版本成功提交。
4. **Week 4**：错误结果会被拒绝；相同预算下记录全体性能样本；不把没有观测到的指标写成收益。

每项只有写出证据路径后才能在 [PROGRESS](notes/PROGRESS.md) 勾选。若某日超时，先完成最低目标，把扩展移入笔记；下一天保留任务编号，不假装已掌握。

## 每日固定节奏

普通日 180 分钟：概念与预测 20 → 实现/实验 100 → 看结果与源码 30 → 复盘和口述 30。所有阅读包含在这 180 分钟内。每次实验只改一个因素。

数据从 Week 1 的 TPC-H SF0.1 开始；Week 2 先用手工小 fixture，再按机器余量上 SF1/倾斜数据；Week 3 用小 KV 数据；Week 4 重用已有 workload。SF10 不属于月内必做。

## 面试对应

Query engine：logical/physical、join、columnar、spill。Distributed systems：partitioning、exchange、backpressure、retry。Storage：durability、amplification、snapshot、conflict。AI for DB：动作边界、质量 oracle、实验控制、失败解释。

这些是练习能力映射，不是任何公司的已确认面试题。代码入口见 [项目说明](README.md)，阅读入口见 [源码地图](docs/SOURCE_MAP.md)。
