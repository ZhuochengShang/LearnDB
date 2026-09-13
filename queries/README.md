# SQL 练习

`exercises/*.sql` 目前只有题目注释，不能用空文件“执行成功”来证明完成。你需要写查询，再用自己实现的 runner 执行。

| 文件 | 学习日 | 完成标准 |
|---|---|---|
| [01_orders_aggregate.sql](exercises/01_orders_aggregate.sql) | 1 | 过滤、按客户聚合、确定性 top 10 |
| [02_segment_join.sql](exercises/02_segment_join.sql) | 1 | customer/orders 等值连接，按 segment 聚合 |
| [03_tpch_q1.sql](exercises/03_tpch_q1.sql) | 6 | 自己写 Q1，检查 decimal/日期/分组 |
| [04_tpch_q3.sql](exercises/04_tpch_q3.sql) | 6 | 三表 Join 与 revenue，检查过滤先后和基数 |
| [05_tpch_q18.sql](exercises/05_tpch_q18.sql) | 6 | 大订单过滤、聚合和 Join |

先对少量可手算数据检查语义，再使用 TPC-H。Week 1 必做一个代表性 benchmark；其余查询可留作扩展。无排序约定的结果按 multiset 比较，不能丢弃重复行。
