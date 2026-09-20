# LearnDB architecture map

Updated 2026-09-19. Start with the [active roadmap](../ROADMAP.md), then the [detailed target design and project layout](TARGET_DESIGN.md). The goal is distributed query-engine understanding and interview depth.

The requested [source frame and file index](../src/README.md) now materializes the component locations. The CLI delegates to the library's SQL session and COUNT lab. Other new modules are frames; the current Join workbench remains in `examples/current.rs`.

## Component families

Use the [component responsibility and state-ownership map](TARGET_DESIGN.md#component-classification--the-organizing-structure) as the primary architecture index:

1. **Interface/planning:** entry points, sessions, table registration, query and scan plans.
2. **Control:** coordinator, scheduler, task/attempt identity, stage readiness.
3. **Execution/data:** workers/operators, result sink, exchange, block store, process transport.
4. **Resources:** memory reservations, pressure handling, temporary disk spill.
5. **Evidence:** events/metrics, monitor, tests, benchmarks, optimization experiments.
6. **Independent labs:** existing COUNT plus optional KV and transactions.
7. **Project support:** examples, workloads, scripts, docs/notes, generated data and results.

The coordinator manages lifecycle; the scheduler selects eligible work; workers compute; exchange moves data; the block store retains it; memory accounts for it; spill provides a temporary disk representation. These boundaries are more important than whether each starts in a separate file.

## Current executable model

```text
SQL → DataFusion physical plan → root output partitions
    → LearnDB PartitionTask queue → bounded local slots (currently 4)
    → DataFusion operators → collected partition batches
    → result HashMap → QueryResult
```

Everything above runs in one process. A separate COUNT demo creates two input datasets, runs their partial counts with one or two local slots, then sums. Neither entry point automatically produces a general distributed stage DAG.

## Learning destination

```text
SQL / supported query recipe
  → plan → explicit stage DAG → ready tasks → scheduler
  → local slots, later two worker processes
  → scan / operators → bounded batch flow
  → result sink or published shuffle blocks → dependent stages
  → verified result and terminal status

Shared concerns: block lifetime, memory reservations, disk spill,
cancellation, accepted attempt identity, failure recovery, metrics.
```

Study Spark's driver/executor design alongside each component; compare vectorized execution with the Photon paper. The first process experiment uses serialized specifications for a fixed supported recipe, rather than sending a local DataFusion plan pointer.

Storage/WAL/OCC, persistent catalogs, a unified SQL write path, and AI tuning remain optional branches. The old week documents are reusable exercises; they do not override the active roadmap or define the current implementation.
