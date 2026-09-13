# Day 1：自己写第一个 Parquet query runner

**今天只完成：Parquet → DataFusion → SQL 结果 → EXPLAIN。** 预计 4 小时；scheduler 留到 Week 2。

## 当前起点

目录、Git 仓库、Cargo 骨架和启动脚本已存在。你的 DuckDB 会话已经生成 SF0.1，报告 customer=15,000、orders=150,000、lineitem=600,572；后续已重新生成并导出三份 Parquet，独立进程读回计数验证通过。数据准备已完成，可跳到第 2 步；下面的导出步骤保留作故障参考。

`src/main.rs` 尚无核心实现。不要再次执行 `cargo init`。`./lab run` 只打印提示，不能作为查询成功的证据。

## 1. 环境与导出：30 分钟

你遇到的 `rustup-init` / `rustc` / `cargo` 找不到，原因是安装方式与 PATH。机器已有 Homebrew rustup 和 stable toolchain，无需重装。已在 `~/.zshrc` 添加 Homebrew rustup 的 bin 路径；新终端会读取它。当前 **zsh** 可以直接执行：

```sh
export PATH="/opt/homebrew/opt/rustup/bin:$PATH"
rustc --version
cargo --version
```

如果还在 `memory D`，那里只能输入 DuckDB 命令，不要把 shell 的 `export`/`mkdir` 粘进去。`data/tpch` 目录已创建，在现有 DuckDB 会话重试：

```sql
COPY customer TO 'data/tpch/customer.parquet' (FORMAT PARQUET);
COPY orders TO 'data/tpch/orders.parquet' (FORMAT PARQUET);
COPY lineitem TO 'data/tpch/lineitem.parquet' (FORMAT PARQUET);
SELECT COUNT(*) FROM read_parquet('data/tpch/customer.parquet');
SELECT COUNT(*) FROM read_parquet('data/tpch/orders.parquet');
SELECT COUNT(*) FROM read_parquet('data/tpch/lineitem.parquet');
```

确认导出后 `.quit`。以上相对路径假设启动 DuckDB 时位于 LearnDB。若目录不同，使用自己机器上 `LearnDB/data/tpch/` 的绝对路径。如果已退出导致内存表丢失，按 [数据准备说明](../data/README.md) 重新生成一次，不要在原会话重复 dbgen。

回到 zsh：

```sh
cd /path/to/LearnDB
./lab doctor
./lab check
```

## 2. 数据关系与预测：20 分钟

在 [day01 笔记](../notes/day01.md) 画 `customer.c_custkey → orders.o_custkey`、`orders.o_orderkey → lineitem.l_orderkey`。写下哪边是一、哪边是多。订单总价聚合叫 `total_order_value`，它不是 Q3 的折扣后 lineitem revenue。

阅读两份 [SQL 练习](../queries/README.md)。先写预期列名和可能出现的算子，再写 SQL。

## 3. 启用依赖和注册一张表：40 分钟

打开 [Cargo.toml](../Cargo.toml)，取消三项 dependency 的注释。然后执行：

```sh
./lab cargo check
```

这一步会联网下载并编译 DataFusion；随后 `./lab check` / `./lab run` 使用缓存离线运行。保留 Cargo.lock。不要把第一次编译计入 query latency。

你在 [main.rs](../src/main.rs) 实现 async 入口、SessionContext 和 orders 的 Parquet 注册。先运行你写的 COUNT 查询，确认 150,000 行。API 线索见 [练习约定](EXERCISES.md)。

## 4. 聚合和文件入口：45 分钟

完成 `queries/exercises/01_orders_aggregate.sql`，实现从命令行指定文件读取 SQL。目标命令：

```sh
./lab run query queries/exercises/01_orders_aggregate.sql
```

要求：正常显示小结果；文件不存在时返回清楚的错误；SQL 无效时返回 DataFusion 错误，不能打印假结果。最多 10 行，检查排序和 total_order_value 的含义。

## 5. EXPLAIN：30 分钟

实现 `--explain`，展示同一条 SQL 的 plan。今天可以先用 SQL EXPLAIN；Day 2 再细分三个规划阶段。注明 explain 模式是否还执行原查询。不要把 EXPLAIN 当作已经测量了运行时指标。

先找 scan/filter/aggregate/sort 等对应结构，再画从输入到输出的箭头。实际名称、融合和分区节点以你的输出为准。不要要求它机械匹配教材图。

## 6. Join：45 分钟

注册 customer，完成 `02_segment_join.sql`。保存结果与 plan。问自己：同一个 customer 对应多张 orders 时会有几行？未匹配 customer 是否保留？看出 build/probe 的依据是什么？暂时不需要研究所有 join 算法。

若时间不够，先保留聚合的真实结果，将 Join 标为待完成，下一次从这里继续。

## 7. 收尾：30 分钟

在 `results/day01-<时间>/` 保存 SQL、结果、EXPLAIN 和命令。按 [记录约定](../results/README.md) 写 5–10 行笔记，并口述：为什么 SQL 文本顺序不等于物理执行顺序？

- [ ] Rust 工具可调用，骨架可编译
- [ ] 三份 Parquet 存在，读回计数正确
- [ ] 我自己实现了表注册与查询入口
- [ ] 聚合结果真实运行并保存
- [ ] Join 结果真实运行并保存
- [ ] EXPLAIN 已保存，能解释主要节点
- [ ] 我写下了预测、观察、一个未解决问题

完成后更新 [进度表](../notes/PROGRESS.md)，停止 Day 1。下一步是 [Week 1 / Day 2](weeks/week01.md)。
