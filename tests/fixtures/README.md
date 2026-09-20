# [E] Correctness and failure fixtures / 正确性与失败用例

This is a directory frame; no new tests or fixtures have been implemented here.

Add tiny, inspectable inputs when the corresponding mechanism exists:

- M3: empty input and receiver shutdown.
- M4: a known budget-exceeded case and spill/readback data.
- M5: duplicate join keys, NULLs, empty partitions and skew.
- M6: failed/late/duplicate attempts and worker-loss cases.

每个 fixture 说明输入、预期结果和失败条件。关系结果保留重复行和类型语义；
大规模生成数据放在 `data/`，运行证据放在 `results/`。

Tests can live in `tests/*.rs` and use `learndb` through its library modules.
See the [source component guide](../../src/README.md) and [roadmap](../../ROADMAP.md).
