# LearnDB — active learning and interview plan

Reorganized 2026-09-19 from the LearnDB and Spark interview chats, current code, and the September 18 run evidence.

## Goal and how to use this plan

**Learn how distributed query engines work, using Rust/DataFusion experiments and Spark source, so you can explain, implement, measure, and defend the mechanisms in a PhD-level systems/database interview.** Databricks is the main reference; LearnDB is your experimental vehicle.

This is the single active sequence. [Progress](notes/PROGRESS.md) records evidence; [architecture and final layout](docs/TARGET_DESIGN.md) explain the destination; [study materials](docs/PHD_STUDY_PLAN.md) supply readings and research questions. The old 28-day schedule is an exercise bank, not a completion percentage or a deadline. Its prior contents are preserved in [history](docs/history/plan-reset-2026-09-19/README.md).

Keep three kinds of work connected: **build a small mechanism → trace its counterpart in Spark/DataFusion → defend its assumptions and tradeoffs**. You retain the implementation work; scaffolds and assistant-written reference examples do not establish independent mastery.

## Organize by component; use milestones for learning order

The [component classification](docs/TARGET_DESIGN.md#component-classification--the-organizing-structure) is the stable map of the engine. The M1–M8 sequence visits that map; it does not replace it.

The [Rust component index](src/README.md) maps A–F to source locations. **September 20 checkpoint:** basic Scheduler/Coordinator/Worker methods are implemented and `partition_demo` verified eight tasks, two slots and 150,000 rows. M1 now has a working modular execution path. Continue with M2 file/partition interpretation, then M3 bounded batch flow; the remaining block/memory/shuffle/spill/process modules are frames.

| Component family | Learning milestones |
|---|---|
| A — Interface, sessions, query and scan planning | Existing foundation; M2 partitions; M7 optimization |
| B — Coordinator, scheduler, task/attempt, stage | M1 scheduler; M5 dependencies; M6 recovery |
| C — Worker, result sink, exchange, blocks, process transport | M2/M3 execution and lifetime; M5 shuffle; M6 processes |
| D — Memory reservations and spill | M3 lifetime prerequisites; M4 budgets/spill; later contention |
| E — Observability, correctness, experiments, benchmarks | Evidence in every milestone; M7/M8 deeper evaluation |
| F — Independent COUNT / KV / transaction labs | COUNT as existing reference; KV/OCC optional |
| G — Learning and reproduction support | Examples, workloads, scripts, documents, notes, data and results throughout |

For every study note, name the component, its input/output, state owner, failure contract, and the milestone being practiced. For example: `scheduler / ready tasks + free slots → dispatch / coordinator-owned assignment state / M1`. The detailed map also records the corresponding current code and what remains proposed.

## Where you actually are

The foundation works: SQL over Parquet, plan inspection, root output partitions, explicit tasks, bounded local worker slots, a result map, Arrow ownership experiments, an integer bounded channel, and a separate fixed two-stage COUNT demo. The recorded join run returns 96,407 rows; the COUNT and ownership runs cover 150,000 orders.

The two-worker lesson evolved into `worker_count = 4` in `examples/current.rs`. These are logical slots in one process. You have implemented the beginning of a scheduler; you have not yet built a general stage planner, a BlockManager, a memory-bounded query engine, or remote workers. Examples 11–18 remain unfinished. Learning mastery is unassessed, rather than “0 work done.” See the evidence ledger before using any capability in an interview description.

## The engine picture to understand

```text
SQL → analysis / logical optimization → physical plan
    → explicit stage DAG → ready partition tasks
    → scheduler chooses a free executor slot
    → operators scan input and produce batches
    → streaming result OR published exchange blocks
    → downstream stage → final result + terminal status

Across that path: ownership, memory reservations, backpressure,
spill, cancellation, retries, metrics, and correctness checks.
```

DataFusion supplies SQL planning and relational operators. LearnDB gradually exposes orchestration, data movement, lifetime, and failure policy. Spark supplies the real implementation to compare against. Photon supplies a published native/vectorized execution design to critique; DataFusion is not an implementation of Photon.

## Core milestones, in learning order

These are milestones, not example file numbers. Revisit planning and join concepts throughout; do not restart basic SQL lessons. Every gate needs both executable evidence and your explanation.

| Milestone | What to understand and build | Evidence / interview gate | Reading and source |
|---|---|---|---|
| **M1 — scheduler and concurrency: basic path verified** | The modular two-slot scheduler/coordinator/worker is implemented and runnable. Explain pending/running/completed state, logical slots, Tokio tasks, OS threads, and processes. Revisit boundary/failure cases as the runtime grows. Study ownership of shared state, locks, and avoiding waits while holding unrelated locks. | Predict eight tasks on two slots; a slow task leaves the other slot reusable; each task dispatched once; active tasks ≤ slots. Explain concurrency versus CPU parallelism and why `spawn` followed immediately by `await` can serialize work. | Study Unit C; `current.rs`; Spark `TaskSchedulerImpl`, `Executor`, `EventLoop`. |
| **M2 — files and partitions** | Follow table files → Parquet row groups → scan work → operator output partitions. Compare one file, several files, and changed partition settings. Separate logical scan splitting, physical file rewriting, and shuffle repartitioning. | Annotate the actual scan and root plan; show which counts change and why; account for all rows without loss/duplication. Explain small-file overhead and skew. | Unit G; Parquet format; Spark `FilePartition`; DataFusion scan plan. |
| **M3 — batch flow and block lifetime** | Use `11_batch_channel` as a small bridge from the finished integer lab; integrate streaming in `12_coordinator`; add basic shutdown in `13_cancellation`. Define result sink versus reusable block store, keys, owners, and release conditions. | Orders projection totals 150,000; slow consumer causes waiting; drain concurrently with workers; receiver failure terminates producers. Explain why removing a map entry may merely transfer ownership. | Units A/B; SEDA, Arrow, Tokio; Spark `BlockManager` as a comparison, not a claim of equivalence. |
| **M4 — memory budget and spill** | Implement `15_memory_budget` with explicit reservation scope; then spill LearnDB-owned blocks to local Arrow IPC when appropriate. Separately inspect DataFusion operator reservations and a supported operator's spill path. | Force budget rejection and disk spill; verify readback and cleanup; reconcile reservations after success, error, and cancellation. Explain why batch count, estimated bytes, and RSS differ. | Unit D; DataFusion memory pool; Spark `UnifiedMemoryManager`/`ExecutionMemoryPool`; Photon memory discussion. |
| **M5 — stage DAG and shuffle** | Use `16_stage_dag` and `17_shuffle` for one explicit join/aggregation recipe. Define dependencies, hash destinations, producer blocks, publication, and downstream barriers. Use the existing COUNT demo as a starting comparison. | Match a tiny reference result as a typed multiset, including duplicate keys, empty partitions, and NULL behavior; vary partition count. Explain network/disk cost, broadcast versus shuffle, and why an operator is not automatically a stage. | Unit C/G; RDD dependencies, Volcano exchange, Spark `DAGScheduler`/`ShuffleExchangeExec`. |
| **M6 — recovery and real process boundaries** | Extend `14_retry` after block/publication semantics exist. Then run a coordinator plus two worker processes on one machine, exchanging serialized task specifications and Arrow IPC blocks. Use a fixed supported query recipe first. | Inject failure before publication, lost completion, duplicate/late attempt, worker death, and fetch failure. Show one accepted contribution per logical task, timeout/reassignment, and cleanup. Explain which lost blocks require recomputation. | RDD lineage; Spark task/fetch failure paths; the transport contract in the target design. |
| **M7 — join choice, skew, and adaptive execution** | Deepen logical equivalence, statistics/cardinality, join ordering, build/probe choice, broadcast thresholds, and partition skew. Compare actual Spark plans before/after runtime adaptation; LearnDB may use a small measured policy. | Defend one bad-estimate example and one skewed workload; charge repartitioning/adaptation overhead; preserve result semantics. Explain when a static plan beats adaptation. | Unit F/G; Spark SQL, JOB, Photon, lakehouse adaptive execution paper. Bao is optional. |
| **M8 — measurement and interview defense** | Use `18_tuning` and the explorer to diagnose bottlenecks; repair concurrent timing before benchmarking. Add a small admission/fairness exercise for two competing queries. Prepare one strong research-style case study. | Exact correctness before timing; controlled repeated runs and all samples; a failed hypothesis; cancellation/resource cleanup under contention. Give a 5-minute engine walkthrough, 15-minute architecture discussion, and a deeper mechanism/paper defense. | Study experimental standard; SEDA; selected paper review; existing distributed-SQL mock. |

M1–M3 extend the current checkpoint. M4–M6 establish resource and failure behavior. M7–M8 develop optimization judgment and defensible evidence. Basic correctness and instrumentation belong in every milestone, not only the last one. A local two-process experiment teaches address-space and communication boundaries; it does not by itself establish cross-machine reliability.

## Your next three sessions — updated 2026-09-20

1. **Interpret the real partition demo (M2).** The successful run has one input file, two Parquet row groups, eight root tasks and two worker slots. Read the printed file groups, the metadata, and the dispatch/completion trace. Explain empty partitions, slot reuse, and why byte-range count does not guarantee balanced scan work. The latest demo disables file-stream work stealing; compare with the earlier default-setting trace in the evidence to understand how execution may redistribute scan work. Record what the trace proves and what needs source inspection.
2. **Send real batches (M3).** In `11_batch_channel.rs`, combine the completed `00_batch`/`10_backpressure` lessons: poll a stream, send each RecordBatch through a capacity-two channel, count/release on the consumer. Verify 150,000 rows and clean shutdown. Explain ownership while a send is pending and why queue capacity is not a whole-query memory budget.
3. **Integrate batch flow into the existing coordinator (M3).** Use `BatchEnvelope`/task identity; consume batches while observing worker completion. Replace full-partition collection only when the isolated lesson is understood. Define errors, sink shutdown, final counts and cancellation cleanup. Then design retained block lifetime before implementing memory/spill.

Keep the existing scheduler implementation. A focused slot-reuse or invalid-completion check can close an M1 gap without restarting M1 or treating it as production-complete. Use the paper/source companion for one question per session, and record your independent explanation separately from a successful run.

## What “PhD-level” means here

For each major mechanism, be able to give: **a baseline; explicit assumptions; a state machine/invariant; a failure or counterexample; a cost model; and an experiment that could disprove your claim**. Read selected sections for orientation, then study two or three anchor papers deeply. Reading every listed paper is not the completion criterion.

Examples: derive a conditional queue-handle bound and its exclusions; prove a retry cannot publish twice in your model; construct a skew distribution that defeats equal partition counts; distinguish local operator state from network shuffle and durable table state. Implement one alternative or ablation before claiming a design is better.

Databricks' [April 2025 official interview guide](https://www.databricks.com/sites/default/files/2025-04/engineering-careers-site-interview-prep-april-2025-002.pdf) describes systems programming, architecture, domain depth, and database-paper discussions. This plan prepares those capabilities; it does not establish your exact interview loop. Algorithm practice and your PhD research/project story remain parallel interview tracks in your existing prep materials.

## Optional branches and finish line

**Storage/lakehouse:** table snapshots, Delta-style publication, OCC, WAL/recovery, LSM/compaction, cache/Bloom filters. Read selected concepts for breadth; implement the old storage labs if the target team or a specific question calls for them. They are not prerequisites for understanding the scheduler or building two worker processes.

**Agentic/learned optimization:** Bao and a constrained proposer/verifier are an optional ByteDance/research extension after a trustworthy baseline. Persistent catalogs, SQL writes, a unified durable database, consensus, and cluster deployment are separate expansions.

The core finish line is an inspectable learning engine that runs a supported staged query with bounded resources, local disk exchange, recoverable task attempts, and two worker processes; a comparison with Spark/Photon; and one reproducible, honestly measured case study. Arbitrary SQL distributed planning and a production lakehouse are outside that first finish line.
