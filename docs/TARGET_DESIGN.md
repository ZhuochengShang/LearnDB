# LearnDB — engine picture and destination layout

Revised 2026-09-19 around the learning goal. The [active roadmap](../ROADMAP.md) determines order; [progress](../notes/PROGRESS.md) determines what exists. At the user's request, the [source component frame](../src/README.md) now creates the classified modules, bilingual TODOs and selected draft types. The SQL CLI and relocated COUNT lab work through `src/lib.rs`. Update 2026-09-20: basic Scheduler/Coordinator/Worker methods now run a real query in `partition_demo` (eight tasks, two slots, 150,000 rows). General stages, streaming/block-store policy, budgets/spill, retries and process transport below remain proposed. See the [latest checkpoint](../notes/PROGRESS.md).

## Finish line

Build a small, inspectable query-execution laboratory that lets you defend scheduling, partitioning, resource control, exchange, and recovery. Use DataFusion for SQL and operators, and implement the surrounding learning mechanisms in LearnDB. Begin in one process; later use a coordinator and two worker processes on the same machine. A fixed join/aggregation recipe is sufficient for the first staged distributed-execution demonstration.

The result should support: explain a query; follow its tasks and batches; force a memory limit and disk spill; fail and retry a task; kill a worker process; verify the answer; and defend a measured optimization. A durable SQL database with its own catalog/transactions is an optional further project.

## Component classification — the organizing structure

The project has two views: **components explain what the engine contains; milestones explain the order in which you learn/build them**. This component map is the architectural index. Keep the directory layout stable while visiting different parts through the roadmap. Categories describe responsibilities, not necessarily separate processes or crates.

| Category | Components / source locations | Central question | Learning priority |
|---|---|---|---|
| **A. Interface and planning / 接口与规划** | `main.rs`, `lib.rs`, `query/` | What query was requested, what tables does it reference, and what executable work is needed? | Core; foundation exists; deepen in M2/M7. |
| **B. Execution control / 执行控制面** | `execution/coordinator.rs`, `scheduler.rs`, `task.rs`, `stage.rs` | What is ready, where should it run, and what is its current state? | Core; your immediate M1 focus, then M5/M6. |
| **C. Execution and data movement / 执行与数据面** | `execution/worker.rs`, `result.rs`, `exchange/`, `blocks/`, later `transport/` | How are rows computed, moved, retained, and delivered? | Core; M2/M3/M5, then process transport in M6. |
| **D. Resource management / 资源管理** | `memory/`, `spill/` | How much memory can work retain, and what happens under pressure? | Core; M3/M4, revisited under concurrency. |
| **E. Observation and evaluation / 观测与评估** | `observability/`, `monitor/`, `optimization/`, `tests/fixtures/`, `benches/` | What happened, was it correct, and did a proposed change help? | Evidence throughout; deeper M7/M8. Learned selection is optional. |
| **F. Independent laboratories / 独立实验** | `labs/count.rs`, `labs/kv/`, `labs/transactions/` | What do the independent fixed-stage, durable-storage, and transaction exercises teach? | COUNT already exists as a reference; KV/OCC implementation is an optional branch. |
| **G. Learning and reproduction support / 学习与复现支持** | `examples/`, `queries/`, `scripts/`, `docs/`, `notes/`, `data/`, `results/` | Can you understand, reproduce, and explain the work? | Used throughout; these are project support rather than runtime engine subsystems. |

`task.rs` defines a contract shared by control and worker code. `result.rs` carries data consumption plus terminal-status semantics. `transport/` carries both control messages and data references/streams. Their placement in one category does not erase these interfaces.

### Core components: inputs, state, outputs, and boundaries

The state ownership below is a proposed design responsibility. Prefer a single authoritative owner for mutable control state; components may share immutable descriptors or borrow state through explicit interfaces.

| Component | Input → output; state it owns | Boundary and interview question |
|---|---|---|
| **Entry point / Engine API** | CLI arguments or API request → validated query request; application/session handles. | Calls engine services. It should not contain the scheduling or memory-policy loop. |
| **Query/session/planning** | SQL + registered table schemas/options → DataFusion plan and supported stage recipe; session/table metadata and immutable plan descriptions. | Parser, optimizer, and relational operators currently come from DataFusion. How does logical meaning become physical work? |
| **Scan planning** (`query/scan.rs`, frame) | File metadata + filters/projection → scan assignments; immutable file/row-group references. | Initially inspect/delegate to DataFusion. Worker-side readers perform I/O. How can file count differ from task count? |
| **Coordinator** | Query/stage plan + task outcomes → lifecycle transitions, cancellation/retry decisions, publication acceptance; authoritative query/attempt state. | Assembles the runtime. A completed async task is not automatically a successfully published query result. |
| **Scheduler** | Ready tasks + available slots/resource eligibility → dispatch assignment; pending queue, assignment/slot bookkeeping within coordinator-owned runtime state. | Decides **what runs next and where**. It does not execute SQL operators. Start as a helper of the coordinator; a separate service is unnecessary. |
| **Task / attempt** | Plan fragment/input references + identity → one unit of work; immutable task specification and attempt identity. | A description, not a worker/thread. Mutable attempt status belongs to the coordinator. What distinguishes retrying work from creating new logical work? |
| **Stage** | Dependency graph + published upstream outputs → readiness; immutable edges plus coordinator-owned runtime status. | Planning defines dependencies; runtime evaluates whether they are satisfied. What exactly releases the barrier? |
| **Worker / operators** | Assigned task → batches + outcome; active execution context, stream handles, task-local resources. | Computes rows using DataFusion operators. Its shared operator state must be accounted for explicitly. What can remain shared across tasks? |
| **Result sink** | Final-stage batches + completion information → consumed/written results and terminal status; consumer progress and retained output, if any. | A slow sink needs flow control. How are empty output, partial output, and successful completion distinguished? |
| **Exchange** | Producer batches + partitioning rule → destination streams/block references; exchange routing, channel endpoints, shuffle manifest construction. | Moves/repartitions data between tasks/stages. A destination partition is not necessarily a worker ID. |
| **Block store** | Identified batch/file blocks + reader requests → block handles and release; location, completeness, pins/owners, attempt-private data. | Retains addressable data. Coordinator accepts an attempt; the store exposes only its accepted blocks. What permits deletion or recomputation? |
| **Memory manager** | Reservation requests/releases → grants, rejection, or pressure signals; budget and reservation ledger. | Accounts for a declared scope of bytes. It need not own the payload. An Arrow size estimate is not a process-memory guarantee. |
| **Spill manager** | Selected spillable data + write/read request → temporary files/readback; temporary-file handles and cleanup bookkeeping. | Block/operator policy chooses what can spill; this component performs the I/O. Spill failure is an execution error that must propagate. |
| **Transport** | Task specs, status/control messages, batch/block transfers → remote delivery or failure; connections, framing and requests. | Introduced for separate processes. It does not decide retry correctness or make a local pointer serializable. |
| **Observability** | Runtime events/counters → trace and metrics; measurement buffers. | Observes authoritative state; losing a dashboard event must not determine query success. |
| **Optimization experiments** | Baseline, candidate configuration and workload → correctness/performance verdict; trial metadata, samples and acceptance rules. | This is the `optimization/` in the user's layout. The SQL optimizer belongs to `query/`/DataFusion. An offline experiment controller is not automatically an in-query adaptive optimizer. |

### Where your current work belongs

| Existing evidence | Component classification | Remaining component work |
|---|---|---|
| `src/main.rs`, `src/query/session.rs`, examples 01–03 | A: entry/session/planning | Library/module entry exists; general session, scan and recipe interfaces remain proposed. |
| Task queue, free slots, `JoinSet` loop in `examples/current.rs` | B: scheduler/coordinator; C: worker execution | Responsibilities currently share one function; trace them before extracting modules. |
| `PartitionTask`, `WorkerResult`, `QueryResult` | B/C: task contract, completion report, final output | Attempt identity, complete state transitions, and streaming completion contract remain open. |
| `HashMap<(stage, partition), Vec<RecordBatch>>` | C: precursor to block/result storage | Explicit block lifetime, publication, reader pins, and budgeted storage are not implemented. |
| `00_batch` and `10_backpressure` | C/D: data lifetime and flow control | Real batch handoff, integrated byte accounting, and spill are next component work. |
| `src/labs/count.rs`, `src/labs/count/worker.rs`, `src/labs/count/task.rs` | F with B/C concepts: relocated fixed COUNT lab | Working behavior is preserved; general `execution/` modules are separate frames. |
| `src/lib.rs` and new component modules | A–F: compiled source frame | Draft identities/configuration/status and TODOs only; general runtime integration remains open. |
| `examples/support/monitor.rs` and `monitor/` | E: observation | Repair concurrent timing before treating the display as benchmark evidence. |

Do not infer that all components in an existing example have already been isolated into modules. Conversely, an unfinished module tree does not erase working behavior in the examples. The [progress ledger](../notes/PROGRESS.md) records those two facts separately.

### What belongs where in the original questions

- **“What is the scheduler?”** B: selection and placement of ready tasks, using stage readiness and resource eligibility.
- **“How do files become partitions?”** A/C: scan planning describes source work; workers/readers execute it. DataFusion supplies this mechanism initially.
- **“Where is the block store?”** C: `blocks/` owns retained intermediate data and its lifetime; it uses D for reservations and spill I/O.
- **“What is the memory budget?”** D: `memory/` tracks reservations; coordinator/scheduler admission and worker/operator behavior must respect the declared contract.
- **“How do we split/shuffle data?”** C: `exchange/` routes rows to output partitions. This differs from input scan splitting.
- **“How do we spill files?”** D: `spill/` writes temporary state to disk and restores it; block/operator ownership determines safety and cleanup.

## Whole picture

All components below describe the destination. Today's task queue and local slots implement only part of it.

```mermaid
flowchart TD
    SQL["SQL / query request"] --> PLAN["DataFusion analysis, optimization, physical operators"]
    PLAN --> DAG["LearnDB explicit stage recipe / DAG"]
    DAG --> READY["Ready partition tasks"]
    READY --> SCHED["Coordinator: schedule, cancel, accept attempts"]
    SCHED --> A["Executor A: task slots + operators"]
    SCHED --> B["Executor B: task slots + operators"]
    INPUT[("Table files / Parquet row groups")] --> A
    INPUT --> B
    A --> BLOCK["Bounded batch flow / attempt-private blocks"]
    B --> BLOCK
    BLOCK --> EX["Publish complete shuffle output"]
    EX --> NEXT["Dependent stage: fetch and execute"]
    NEXT --> RESULT["Final result + success/failure status"]
    BLOCK --> RESULT
    MEM["Memory reservations + local disk spill"] -.-> A
    MEM -.-> B
    MEM -.-> BLOCK
    OBS["Events, metrics, correctness evidence"] -.-> SCHED
    OBS -.-> RESULT
```

The coordinator handles control messages; batches/files form the data path. A process launcher supplies executor processes; the task scheduler assigns tasks to their available slots. These are separate responsibilities. Start with barrier-separated stages and immutable published exchange files. Pipelined cross-stage execution and automatic splitting of arbitrary DataFusion plans require additional design.

Spark provides the [driver/executor comparison](https://spark.apache.org/docs/latest/cluster-overview.html). The [Photon paper](https://15721.courses.cs.cmu.edu/spring2024/papers/18-databricks/sigmod_photon.pdf) supplies a native vectorized operator/runtime comparison. They are reference systems, not claims about LearnDB's current implementation or an exact map of every Databricks service.

## Keep the units distinct

| Unit | Meaning in this project |
|---|---|
| Input file | Persistent Parquet object. One file does not universally imply one task. |
| Parquet row group | Column chunks for a row range, with metadata useful to scan planning/pruning. |
| Scan partition / split | A planned unit of scan work. It may reference part of a file or several small files; the reader defines valid boundaries. |
| Operator output partition | One partition of an operator's output. The current loop creates tasks from the root operator's count, not directly from filenames. |
| Stage | Work grouped under an explicit dependency/exchange contract. A blocking operator alone does not universally define a stage. |
| Task / attempt | Logical partition work / one execution of that work. A retry gets a new attempt identity. |
| Worker slot | A concurrency limit. Current slots are local async work; future slots belong to executor processes. |
| RecordBatch | A batch of typed column arrays; many batches can be produced by one task. |
| Block | An identified retained output with ownership/publication/lifetime rules. It may be memory-backed or file-backed. |
| Spill file | Temporary disk data written to relieve a declared memory pressure. It is distinct from an input split and a durable table file. |

File splitting, hash repartitioning, and spilling solve different problems. For the first input experiment, inspect Parquet metadata and planned scans. For the first shuffle experiment, hash rows into destinations and write valid Arrow IPC blocks. Do not cut arbitrary Parquet bytes and assume the fragments are standalone files. [Parquet format](https://parquet.apache.org/docs/file-format/).

## Contracts to implement progressively

**Scheduling:** a coordinator owns pending/running/terminal state. Before retries, each logical task is dispatched once; active tasks are bounded by free slots. A completion returns a slot. M1 studies this existing behavior before extraction.

**Streaming and completion:** a worker polls a DataFusion partition stream and sends `BatchEnvelope { task, attempt, sequence, batch }`. Control outcomes carry status and final counts. The consumer drains while workers run. Completion can be observed before queued batches; reconcile expected sequence/counts, including empty partitions, before success. Retained sender clones must not keep shutdown open accidentally. Exercise 11 first isolates one producer and one consumer; M3 integrates it.

**Block ownership:** begin with `BlockId`, metadata, storage location, and an explicit release condition. Keep final-result consumption separate from reusable exchange blocks. A HashMap removal transfers ownership; Arrow shared buffers can outlive a handle. If a block supports multiple readers, define leases/pins and a last-reader rule. Cache eviction is safe only when a retained source or recomputation path can recover the data.

**Memory and spill:** define which bytes are charged and when reservations are acquired/transferred/released. A batch-count limit does not bound bytes; a reservation made after allocation does not cap the allocation peak. Separate application-owned data from DataFusion's operator pool and process RSS. Add spill for your block store with readback, space/error handling, and cleanup; that does not automatically make all joins/sorts spillable. A supported DataFusion operator spill experiment is a separate observation.

**Cancellation:** close/cancel relevant producers and consumers, request task cancellation, observe termination, then release owned resources. Do not wait for workers to finish while their bounded result queue is undrained. Do not await work that needs a lock while holding that lock. Blocking work needs its own cancellation contract.

**Shuffle:** use query/stage/producer-partition/attempt/destination identifiers and schema/completeness metadata. Both sides of an equijoin use compatible key encoding/hash rules. Downstream stages read complete published blocks and preserve duplicates and SQL NULL semantics. Compare typed output multisets with a tiny reference fixture before using larger TPC-H data.

**Retry publication:** keep an attempt's output private until complete; publish exactly one accepted attempt per logical task through the coordinator. Reject late/duplicate completions. Stage readiness depends on published outputs. For transparent retries, keep final results private until successful completion; visible previews need an explicit provisional contract. Unique accepted output is not a claim of exactly-once execution or exactly-once external side effects.

**Processes and failure:** add a versioned `TaskSpec` for a fixed recipe, input locations, task/attempt identity, output destinations, and resource options. An `Arc<dyn ExecutionPlan>` cannot cross the process boundary. Each worker reconstructs its supported local plan. Start with local sockets or TCP plus Arrow IPC files under a stated shared-filesystem assumption. Add bounded message/frame sizes, errors, disconnects, deadline/heartbeat handling, and cancellation. A timeout is suspicion of failure; fenced attempt publication prevents a late worker from contributing twice. Kill a worker and invalidate/recompute lost local outputs. Coordinator restart and cross-host storage discovery remain extensions with explicit limits.

## Component layout and remaining destination

Keep one crate until real boundaries justify splitting it. The [actual source tree](../src/README.md#actual-source-tree--已创建的源文件) now provides the module frames, including `scheduler.rs`, `blocks/`, `spill/` and `transport/`. SQL execution lives in `query/session.rs`; the old COUNT implementation lives in `labs/count.rs` and `labs/count/`. Numbered examples are preserved. The worker process binary below is still a later destination; other new module locations exist but their behavior is unimplemented.

```text
LearnDB/
├── src/
│   ├── main.rs                    [A] CLI entry point
│   ├── lib.rs                     [A] Engine API
│   ├── bin/worker.rs              [C] Later worker process entry point
│   ├── query/                     [A] Sessions and planning
│   │   ├── session.rs             Table registration, query options
│   │   ├── planning.rs            DataFusion plan and supported stage recipe
│   │   └── scan.rs                Inspect/describe file scan assignments
│   ├── execution/                [B/C] Control and execution
│   │   ├── coordinator.rs         Query/stage state and outcomes
│   │   ├── scheduler.rs           Ready queue, slot selection, admission
│   │   ├── task.rs                Task and attempt identity/state
│   │   ├── stage.rs               DAG dependencies and publication barriers
│   │   ├── worker.rs              Execute a local task/partition stream
│   │   └── result.rs              Sink and terminal result contract
│   ├── blocks/                    [C] Block identity, ownership, publication
│   ├── memory/                    [D] Reservations and budgets
│   ├── spill/                     [D] Temporary disk write/read and cleanup
│   ├── exchange/                  [C] Channels, partition routing, shuffle
│   ├── transport/                 [C] Later IPC/RPC and process protocol
│   ├── observability/             [E] Events and metrics
│   ├── optimization/              [E] Experimental proposals and verification
│   └── labs/                      [F] Independent teaching labs
│       ├── count.rs               Preserve existing COUNT demo
│       ├── kv/                    Optional WAL, MemTable, SST
│       └── transactions/          Optional snapshot/OCC experiments
├── examples/                      [G] Numbered learning checkpoints
├── tests/fixtures/                [E] Correctness and failure inputs
├── benches/                       [E] Repeatable performance experiments
├── queries/                       [G] SQL workloads
├── monitor/                       [E] Execution explorer
├── scripts/                       [G] Data preparation and verification tools
├── docs/                          [G] Design, component map, study plan
├── notes/                         [G] Predictions, paper reading, reflection
├── data/                          [G] Generated input data, Git-ignored
└── results/                       [G] Logs and run evidence, Git-ignored
```

The A–G labels refer to the classification above. This preserves the original `optimization/`, `labs/`, and `benches/` organization. `scheduler.rs`, `blocks/`, and `spill/` make previously implicit responsibilities visible; `transport/` and the worker binary arrive with the process milestone. These are logical boundaries first: small implementations can start as a few types/functions rather than many files. `query/scan.rs` describes/inspects scans and delegates to DataFusion; it does not introduce a new Parquet reader. Generated spill/shuffle blocks may use a run-scoped temporary directory under `results/`; durable table data has a separate contract.

The user explicitly requested the source frame to make components easier to track. Fill each module after tracing its existing example or defining a concrete contract. Public draft fields do not enforce invariants; encapsulate mutable state as behavior is implemented. Preserve the existing COUNT coordinator as a lab. Move example-only dependencies to ordinary dependencies when a real library extraction requires them; the frame itself adds no dependencies.

## Demonstration and design defense

Use one small supported join/aggregation workload to show the entire path. First show its normal execution, then change slots/partitions, slow the consumer, constrain memory, force spill, and fail a worker. For each change, predict behavior and verify the answer before interpreting speed. The explorer should show tasks, ownership and reservations, attempts, and block publication; repair its shared timing limitation before performance claims.

Explain one real counterexample: a slow partition, shared build-side state, a wide batch overflowing a count-only assumption, a deadlock, or a late attempt. Compare the relevant Spark source and published design. Your ability to defend those mechanisms is the finish line for the learning project.

The [roadmap](../ROADMAP.md) contains the build order and gates. Persistent catalog, WAL/LSM, SQL writes, OCC, and learned tuning are optional branches; no durable storage implementation is required before the two-process execution lesson.
