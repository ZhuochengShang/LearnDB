# 实验记录约定

为每个真实实验建新目录，如 `results/day01-20260912-1900/`，保留：

- 实际执行的 `query.sql`、`result.txt` 和 `explain.txt`。
- 版本、数据路径/指纹、行数、参数、运行命令和错误输出。
- Day 2 后区分 logical / optimized / physical plan；Day 5 后记录实际可获得的 metrics。
- 性能实验记录全部样本、warm-up、构建模式、计时范围、缓存条件和正确性检查。

不存在的指标写 `not measured`，不能写成 0。SQL 写法不保证具体 physical operator，按实际 plan 解释。不要将终端展示时间或编译时间混入纯查询计时。

该目录生成物默认不进 Git。把重要结论和证据路径写入 `notes/dayXX.md`；需要分享时，挑选小型结果到 `evidence/` 后明确纳入版本管理。
