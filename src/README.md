# LearnDB component frame / 组件骨架索引

Start here when adding a feature. **A–G describes responsibility; M1–M8 describes learning order.**
增加功能时先找组件，再对照 [ROADMAP](../ROADMAP.md) 的学习阶段。

Rust uses modules, structs, enums and traits. These files give you the module frame;
the small public types are draft identities/configuration/status descriptions.
Update 2026-09-20: Scheduler, Coordinator and Worker now implement the first local execution path. Block store, memory limits, exchange, spill and transport still have frames only.
Rust 里的“class 框架”在这里对应模块和类型；核心算法留给后续练习。

## Working paths versus frames / 已实现与待实现

| Status | Location | Meaning |
|---|---|---|
| Working / 已实现 | [main.rs](main.rs) → [query/session.rs](query/session.rs) | Existing SQL/EXPLAIN CLI, now using the library. |
| Working / 已实现 | [main.rs](main.rs) → [labs/count.rs](labs/count.rs) | Existing COUNT→SUM lab, with one or two local tasks. |
| Working / 已实现 | [examples/current.rs](../examples/current.rs) | Existing four-slot Join pool and result map; still the learner's workbench. |
| Working / 已实现 | `execution/scheduler.rs`, `coordinator.rs`, `worker.rs` | Basic modular dispatch and DataFusion partition execution, exercised by `scheduler_demo` and `partition_demo`. |
| Frame / 骨架 | Remaining future modules | Draft declarations/types; no block-store, budget, shuffle, spill or process implementation yet. |

The remaining frames compile through [lib.rs](lib.rs) but do not supply those runtime mechanisms. The execution trio is now connected through `partition_demo`; the older `current.rs` Join still uses its own loop. `Worker::execute` is the scheduler demo's simulation; `Worker::execute_partition` executes the real DataFusion plan. Existing examples and their implementation opportunities remain intact.

## Classification / 组件分类

| Family | Where to open | Responsibility / 职责 | Milestone |
|---|---|---|---|
| **A — Interface/planning 接口与规划** | [query](query/mod.rs), [session](query/session.rs), [planning](query/planning.rs), [scan](query/scan.rs) | SQL/session → executable plan and scan assignments | M2/M7 |
| **B — Control 执行控制** | [coordinator](execution/coordinator.rs), [scheduler](execution/scheduler.rs), [task](execution/task.rs), [stage](execution/stage.rs) | Lifecycle, ready work, assignments, dependencies | **M1**, M5/M6 |
| **C — Execution/data 执行与数据** | [worker](execution/worker.rs), [result](execution/result.rs), [exchange](exchange/mod.rs), [blocks](blocks/mod.rs), [transport](transport/mod.rs) | Compute, move, retain and consume data | M3/M5/M6 |
| **D — Resources 资源管理** | [memory](memory/mod.rs), [spill](spill/mod.rs) | Reservations, budget decisions and temporary disk I/O | M4 |
| **E — Evidence 观测与验证** | [observability](observability/mod.rs), [optimization](optimization/mod.rs), [monitor](../monitor/), [fixtures](../tests/fixtures/README.md), [benches](../benches/README.md) | Observe, check correctness, compare experiments | Throughout; M7/M8 |
| **F — Labs 独立实验** | [count](labs/count.rs), [kv](labs/kv/mod.rs), [transactions](labs/transactions/mod.rs) | Existing COUNT reference; optional storage/OCC | COUNT reference; optional branches |
| **G — Learning/reproduction 学习与复现** | [examples](../examples/README.md), [queries](../queries/README.md), scripts, docs, notes, data, results | Runnable lessons, workloads and evidence | Throughout |

`execution/` intentionally includes B and C. The labels in each `.rs` file distinguish
control decisions from operator execution and result handling. These are responsibilities,
not separate threads/processes. `transport/` will carry both control and data messages.

## Actual source tree / 已创建的源文件

```text
src/
├── main.rs                       [A] Working CLI
├── lib.rs                        [A] Public module entry
├── query/                        [A]
│   ├── mod.rs
│   ├── session.rs                Working SQL entry
│   ├── planning.rs               Plan-inspection/extraction frame
│   └── scan.rs                   File/row-group assignment frame
├── execution/                    [B/C]
│   ├── mod.rs
│   ├── coordinator.rs            [B] Working local dispatch/collection; lifecycle TODO
│   ├── scheduler.rs              [B] Working pending/free/assigned state
│   ├── task.rs                   [B/C] TaskKey / AttemptId / TaskAttempt
│   ├── stage.rs                  [B] StageSpec
│   ├── worker.rs                 [C] Working partition execution/collection
│   └── result.rs                 [C] QueryStatus / RunReport; sink TODO
├── exchange/                     [C]
│   ├── mod.rs
│   ├── channel.rs                BatchEnvelope; channel integration TODO
│   └── shuffle.rs                Destination routing TODO
├── blocks/                       [C]
│   ├── mod.rs
│   ├── block.rs                  BlockId
│   └── store.rs                  Retention/publication/release TODO
├── memory/                       [D]
│   ├── mod.rs
│   ├── budget.rs                 MemoryBudget; enforcement TODO
│   └── reservation.rs            Ownership/release TODO
├── spill/                        [D]
│   ├── mod.rs
│   └── manager.rs                Write/readback/cleanup TODO
├── transport/                    [C]
│   ├── mod.rs
│   └── protocol.rs               Process protocol TODO
├── observability/                [E]
│   ├── mod.rs
│   ├── events.rs                 Event extraction TODO
│   └── metrics.rs                Measurement definitions TODO
├── optimization/                 [E]
│   ├── mod.rs
│   ├── proposal.rs               Candidate configuration TODO
│   ├── experiment.rs             Controlled trials TODO
│   └── verify.rs                 Correctness/performance acceptance TODO
└── labs/                         [F]
    ├── mod.rs
    ├── count.rs                  Working COUNT coordinator
    ├── count/
    │   ├── query.rs              Working input preparation/counting
    │   ├── task.rs               Working lab task types
    │   └── worker.rs             Working COUNT worker
    ├── kv/                       Optional frames
    │   ├── mod.rs
    │   ├── wal.rs
    │   ├── memtable.rs
    │   └── sst.rs
    └── transactions/             Optional frames
        ├── mod.rs
        ├── snapshot.rs
        └── occ.rs
```

A worker executable will be added in M6 once there is a real process protocol.
`transport/` is currently a place to design that contract, not a running service.
The existing `./lab run ...` command still selects the single CLI binary.

## How to extend it / 如何逐步添加功能

1. **Choose the owner.** Scheduling goes in `execution/scheduler.rs`; batch execution
   in `worker.rs`; retained data in `blocks/store.rs`; budget enforcement in `memory/`.
2. **Write the contract.** Input → output, state owner, failure behavior and one invariant.
   先说明输入、输出、状态归谁、失败如何返回，以及要维护的条件。
3. **Implement one mechanism.** Add fields and functions when needed. The current public
   draft fields are for orientation; encapsulate mutable state when invariants become real.
4. **Connect a caller.** A function existing in `src/` is not enough: wire an example or
   CLI path to it and preserve the earlier learning checkpoints.
5. **Record evidence.** Run a normal case and a relevant boundary/failure case, then update
   [PROGRESS](../notes/PROGRESS.md). Compilation alone does not establish completion.

Find the next implementation notes:

```sh
rg -n 'TODO\(M1' src/execution
./lab cargo check --locked --offline --all-targets
./lab cargo doc --locked --offline --no-deps --lib
```

Generated Rust documentation is under `target/doc/learndb/index.html`.
The learner's source formatting is retained. Formatting checks are separate from
compilation; existing formatting issues can still cause `./lab check` to stop before compilation.

## Current checkpoint / 当前进度 — 2026-09-20

The first addition is implemented: `Scheduler` assigns and returns slots;
`Coordinator` spawns and observes work; `Worker::execute_partition` runs DataFusion.
`partition_demo` returned 150,000 rows using eight partition tasks and two slots.
See the fresh [progress evidence](../notes/PROGRESS.md).

Next inspect the real file/row-group/partition mapping, then write `11_batch_channel`.
The current worker still uses whole-partition `collect`; bounded streaming is the next
data-path change. Extend one responsibility at a time. No general stage DAG, budgeted
block store, spill, retries, or process workers are implemented yet.
