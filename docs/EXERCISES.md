# 练习约定

## 你写什么

Day 1 自己写 SQL、参数/文件读取、SessionContext、Parquet 注册、查询执行和 EXPLAIN。当前学习顺序以 [ROADMAP](../ROADMAP.md) 的 M1–M8 为准。按你的明确要求，现已建立 [A–G 组件骨架](../src/README.md)，便于追踪和添加功能；核心函数仍由你逐步实现。保持一个 crate，骨架文件不代表练习已经完成；storage/OCC 仍为可选支线。

准备好的部分是 launcher、数据准备 SQL、学习计划和笔记模板。已学内容现已整理成公开可见的 [八个完整教学版本](../examples/README.md)，供运行、比较与回顾；它们不是未来任务的隐藏答案，也不会自动勾选学习完成状态。

当前 CLI 示例（从项目根目录运行；仅注册 orders）：

```sh
./lab run queries/exercises/01_orders_aggregate.sql
./lab run queries/exercises/01_orders_aggregate.sql --explain
```

## Day 1 API 线索

查固定版本 [DataFusion API](https://docs.rs/datafusion/55.0.0/datafusion/) 中的 `SessionContext`、`ParquetReadOptions`、`DataFrame` 和 `collect`；显示结果可以查 `datafusion::arrow::util::pretty::print_batches`。尽量使用 DataFusion re-export 的 Arrow 类型，减少版本不匹配。官方 [入门示例](https://datafusion.apache.org/user-guide/example-usage.html) 可帮助理解 API 顺序，但练习从你自己的空文件开始。

一次只完成一个步骤：读文件 → 注册一张表 → SELECT COUNT → 聚合 → EXPLAIN → Join。每一步先预测再运行。Day 1 的结果被 LIMIT 或分组约束为小结果，可以 collect；后续大结果需要流式或分区处理。

## 如何求助

可以把下面这段发给 Codex/Devin：

> 我正在做 LearnDB Day X。请先读当天任务和我的代码，只给一个提示或指出第一个错误，不要替我完成核心函数。API/编译问题可以解释并修正。除非我明确要求答案，否则保留我的实现机会。

## 验收不是 cargo check

你需要同时给出结果、能解释的 plan、一个边界案例和 5–10 行复盘。SQL 比较先明确 bag/set 语义、NULL、重复行及排序；只有指定 ORDER BY 才将顺序作为约定。浮点数容差事先定义，金额能保留 decimal 时避免无故转浮点。

从 Day 3 起为真实正确性风险写小测试：重复 join key、空输入、预算不足；Week 2 检查重试不重复累计，Week 3 检查重启和冲突。不要为了让练习显示“绿色”而用空测试替代结果检查。
