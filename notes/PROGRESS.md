# LearnDB progress

最近练习：已实现有限并发 worker slots，并完成逐 Batch drop 与保留后 clear 的对照运行。[Batch 所有权笔记](BATCH_OWNERSHIP.md) 保存观察和边界；当前 00_batch 保留版本验证为 150,000 行、19 batches，clear 后 length=0、capacity=32。下一步为独立的有界 channel / 背压练习，再接入 worker pool。下面早期描述保留为历史记录。

当前实现：两表 SELECT / Filter / INNER JOIN 已运行；`examples/current.rs` 打印三类计划，逐分区执行，用 HashMap 保存结果并展示 Batch/schema/所有权转交。TPC-H SF0.1 输出 96,407 行。另有 SQL 文件入口和顺序/并发 Stage COUNT 示例。详细运行命令见 [README](../README.md)。下面的每日 gate 仍需学习者逐项验收，历史记录不等于当前代码状态。

当前命名已改为 `QueryRequest` / `QueryResult`，当前工作入口为 `examples/current.rs`，使用 `./lab current` 运行。[八个教学版本](../examples/README.md) 保存从 SQL 到 MemoryStore 的渐进代码；[修改快照](../docs/history/query-request-rename/README.md) 保留这次真实的命名变更。验证这些参考版本不等于替学习者完成理解验收。

只有一天的完成条件和证据都具备才勾选。当前完整学习日：0/28；骨架检查不代表练习完成。

2026-09-12 起点：用户已初始化 Git；已在 DuckDB 内生成 SF0.1，报告三表行数 15000 / 150000 / 600572；初次导出因目录缺失失败，目录随后补齐。Rust PATH 已补齐。导出与核心查询验收仍需记录。

| Done | Day | Topic | 实际日期 / 用时 | 证据 / 剩余问题 |
|---|---|---|---|---|
| [ ] | [Day 01](day01.md) | First Parquet query | — | — |
| [ ] | [Day 02](day02.md) | Logical / optimized / physical plan | — | — |
| [ ] | [Day 03](day03.md) | Hash join and multiplicity | — | — |
| [ ] | [Day 04](day04.md) | Arrow batches and ownership | — | — |
| [ ] | [Day 05](day05.md) | Memory and spill | — | — |
| [ ] | [Day 06](day06.md) | TPC-H measurements | — | — |
| [ ] | [Day 07](day07.md) | Query Inspector review | — | — |
| [ ] | [Day 08](day08.md) | Stage / task / partition | — | — |
| [ ] | [Day 09](day09.md) | Coordinator and workers | — | — |
| [ ] | [Day 10](day10.md) | Hash partitioning | — | — |
| [ ] | [Day 11](day11.md) | Arrow IPC shuffle | — | — |
| [ ] | [Day 12](day12.md) | Partition-local join | — | — |
| [ ] | [Day 13](day13.md) | Skew and salting | — | — |
| [ ] | [Day 14](day14.md) | Failure and retry | — | — |
| [ ] | [Day 15](day15.md) | WAL and recovery | — | — |
| [ ] | [Day 16](day16.md) | MemTable and tombstones | — | — |
| [ ] | [Day 17](day17.md) | SST and flush | — | — |
| [ ] | [Day 18](day18.md) | Compaction | — | — |
| [ ] | [Day 19](day19.md) | Cache and Bloom filter | — | — |
| [ ] | [Day 20](day20.md) | Snapshots | — | — |
| [ ] | [Day 21](day21.md) | OCC and conflicts | — | — |
| [ ] | [Day 22](day22.md) | Runtime metrics | — | — |
| [ ] | [Day 23](day23.md) | Rule-based proposer | — | — |
| [ ] | [Day 24](day24.md) | Structured actions | — | — |
| [ ] | [Day 25](day25.md) | Bounded executor | — | — |
| [ ] | [Day 26](day26.md) | Correctness verifier | — | — |
| [ ] | [Day 27](day27.md) | Performance verifier | — | — |
| [ ] | [Day 28](day28.md) | Final demo | — | — |


历史更新（当时状态）：已重新生成并导出三份 Parquet，在独立 DuckDB 进程读回验证 customer=15000、orders=150000、lineitem=600572。文件和大小记录见 `data/tpch/manifest.json`。当时核心 Rust 查询尚未实现；当前查询已能运行，学习日验收仍需记录。

暂停位置：10_backpressure 的整数 channel 已运行；下次从 11_batch_channel 开始，将消息换成 RecordBatch，保持最终行数 150,000。先暂停 LearnDB，开始算法练习。
