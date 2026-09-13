# 数据准备

使用 SF0.1 的 customer、orders、lineitem 三份 Parquet。脚本会在内存中生成 TPC-H 表，只导出这三张；生成文件不随仓库发布，需要在本地准备。

在项目根目录执行：

```sh
mkdir -p data/tpch
duckdb -bail :memory: < scripts/prepare_tpch_sf01.sql
```

首次 `INSTALL tpch` 可能联网下载扩展。使用新的输出目录；若已有文件或上次中断，先检查并保留它们，决定恢复方法，不要直接覆盖实验数据。

记下 DuckDB 版本、scale factor、行数、生成命令。预期 customer 为 15,000 行，orders 为 150,000 行；lineitem 用实际输出记录。然后退出 DuckDB。LearnDB 从 `data/tpch/*.parquet` 读取。

参考：[DuckDB 官方 TPC-H 扩展](https://duckdb.org/docs/current/core_extensions/tpch)。Week 1 的 Q1/Q3/Q18 只需这些表；Day 6 自己写 SQL，可用扩展的 `tpch_queries()` 对照标准查询文本。课程测量不是完整 TPC-H 合规报告。

SF1、倾斜合成数据、KV 数据等到对应周再生成。生成物均被 Git 忽略；小型手工正确性 fixture 可另建 `fixtures/` 并纳入版本管理。
