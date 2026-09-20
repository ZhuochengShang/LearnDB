# Week 4：AI for DB 与验证，22 小时

> Historical exercise bank (2026-09-19): follow [the active roadmap](../../ROADMAP.md) for order and scope. These day numbers are not current progress. Storage and AI implementation are optional branches.

**PhD study materials:** [研究计划 · Unit F](../PHD_STUDY_PLAN.md)。How Good Are Query Optimizers, Really? + Bao。明确 baseline、正确性 oracle、计时范围、负例与消融；rule proposer 和 learned selector 分开描述。 阅读纳入已有时间预算。使用 [paper-review template](../../notes/PAPER_REVIEW_TEMPLATE.md) 留下论文批评与实验设计。

目标：让一项优化建议经过真实执行、语义校验和重复测量。先做 rules，再接结构化建议；本月最低目标无需付费模型或外部服务。

| Day / 时间 | 概念与动手 | 留下的证据 | 口述问题 |
|---|---|---|---|
| [22](../../notes/day22.md) / 3h | 自己定义 metrics record：run/data/query/version/config、latency、rows、已观测资源指标 | 同条件 baseline；missing 和 zero 区别 | peak process memory 与 operator memory 能混用吗？ |
| [23](../../notes/day23.md) / 3h | 写一条可解释 rule，如从已测 partition skew 给出一个候选动作 | diagnosis + evidence + action；一个不适用案例 | 指标相关能证明因果吗？ |
| [24](../../notes/day24.md) / 3h | 定义结构化 action schema、参数范围和未知动作拒绝；先手写/回放候选 | 合法/非法 JSON 验证；标记 proposer 来源 | 什么权力保留给 executor/verifier？ |
| [25](../../notes/day25.md) / 3h | executor 只改一个允许参数，设置 attempt/time/memory 上限，保存结果 | original/candidate 成对记录；失败时原配置可重跑 | 超时、无输出、部分输出怎样处理？ |
| [26](../../notes/day26.md) / 3h | 自己写 result comparator；覆盖重复行、NULL、decimal/浮点容差、排序约定 | 一个“更快但错误”的候选被拒绝 | 为什么成功执行 SQL 不代表答案正确？ |
| [27](../../notes/day27.md) / 3h | warm-up 后交错 baseline/candidate，至少 5 对样本；固定资源和数据 | 全部样本、median、波动、accept/reject 理由 | 一次快 20% 为什么不足以接受？ |
| [28](../../notes/day28.md) / 4h | 选一个证据最完整的 demo，写短报告并演练 10 分钟 | 问题→机制→对照→结果→限制；完整重跑命令 | 哪个结果会推翻你的优化假设？ |

## 最低交付

- [ ] 一份来自真实执行的 metrics record。
- [ ] rule → proposal → bounded execution → verification 完整走通。
- [ ] 错误结果被拒绝；正确候选也经过重复测量。
- [ ] 一份含失败或无收益案例的短报告。

三个候选 demo：skew 与 repartition/salting；内存压力与可支持的配置变化；结构化 proposer 和 verifier。最低完成一个，其他留作扩展。若没有改进，保留拒绝结果并解释原因，同样是有效实验。

原始数据不变、单因素变化、计时边界一致。几次本机运行不能支持跨硬件结论或可靠 p99。不要将未调用 LLM 的规则/回放称为真实 agent 效果；live LLM 是可选后续工作，不影响 controller 的实现和学习。

完成后回看 [月计划](../../ROADMAP.md) 与 [进度表](../../notes/PROGRESS.md)，挑两个最能解释取舍的案例用于面试。
