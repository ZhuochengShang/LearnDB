# 骨架检查记录 — 2026-09-12

> 下方为初始搭建历史，不代表当前功能。当前实现以 [README](../README.md) 和 [current](../examples/current.rs) 为准：已启用 DataFusion，支持分区执行、结果存储检查、SQL runner 和独立 Stage COUNT 练习。

- `./lab doctor`：cargo 1.97.1、rustfmt 1.9.0、DuckDB 1.5.5 可调用。
- `./lab check`：格式与离线 Cargo 编译检查通过。
- `./lab run`：正常显示学习入口提示。
- `./lab run query queries/exercises/01_orders_aggregate.sql`：按设计返回退出码 2，并说明没有执行 SQL。
- launcher shell 语法检查通过，42 份初始 Markdown 的本地链接全部存在。
- 新交互式 zsh 可找到 Homebrew rustup 的 rustc/cargo；`~/.zshrc` 增加一条 `/opt/homebrew/opt/rustup/bin` PATH。

用户已初始化 Git 仓库；本次未提交、推送或创建远程仓库。创建了 Cargo.lock，当前只有无第三方依赖的骨架。核心实现与查询文件保持待完成。

用户报告 DuckDB 内存表三项计数：15000 / 150000 / 600572。已创建 `data/tpch`；检查时未发现导出的 Parquet 文件。数据生成脚本未执行，DataFusion 依赖未启用，真实查询/EXPLAIN/benchmark 均未验证。


后续更新：已重新生成并导出三份 Parquet，在独立 DuckDB 进程读回验证 customer=15000、orders=150000、lineitem=600572。文件和大小记录见 `data/tpch/manifest.json`。核心 Rust 查询仍未实现，Day 1 未完成。
