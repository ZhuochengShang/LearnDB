# [E] Controlled measurements / 性能实验

This is a directory frame; no benchmark framework or performance result is added.

Use M8 to introduce a benchmark only after correctness is established. Record the
workload, build profile, hardware, configuration, warmup/cache policy and all samples.
Instrumented teaching traces and deliberate consumer delays explain behavior;
they are not engine performance measurements.

先验证结果，再测性能。基线与候选实验使用相同预算，保留失败和超时记录。
Do not add a benchmark dependency until a concrete experiment needs it.

See [optimization](../src/optimization/mod.rs), the [study standards](../docs/PHD_STUDY_PLAN.md),
and the [roadmap](../ROADMAP.md).
