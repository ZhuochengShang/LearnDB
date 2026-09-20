# LearnDB — evidence and learning progress

Updated 2026-09-20. Follow the [active roadmap](../ROADMAP.md). This ledger separates working code, chat evidence of practice, and understanding that still needs an oral/implementation check. The previous 0/28 checklist was an unsigned daily schedule, not a measure of work accomplished; its snapshot is in [history](../docs/history/plan-reset-2026-09-19/README.md).

## Latest checkpoint — 2026-09-20

**The first modular Scheduler → Coordinator → Worker execution path now works.**
This supersedes the earlier description that all three source files are only frames.
Some Rust header comments/TODOs still describe the earlier scaffold; this review leaves the learner's Rust code unchanged.

| Component | Implemented and checked today | Remaining scope |
|---|---|---|
| B — Scheduler | `new`, `next_assignment`, `complete`, `is_finished`; pending/free-slot/assignment state. `scheduler_demo` finishes three tasks using two slots, with no pending/assigned work. | Boundary/failure cases and stronger encapsulation are not covered by this run. No general stage readiness or retries. |
| B — Coordinator | `run` handles the small scheduler demo; `run_query` dispatches async partition workers, observes completion, returns slots, and combines batches. | Streaming, explicit cancellation cleanup, accepted-attempt publication and general query lifecycle remain later work. |
| C — Worker | `execute_partition` executes a DataFusion partition and collects its batches into `WorkerResult`. | Still collects a whole partition; it does not stream batches through a bounded LearnDB channel. |
| A/B/C — Real query integration | `partition_demo`: `SELECT * FROM orders` → physical plan → eight tasks → two slots → 150,000 rows, `finished: true`. Each partition dispatched/completed once, peak tracked assignments two. | Uses the existing single-process scan plan; no stage DAG, shuffle or process transport. Row count is the verification boundary here. |
| A — Input inspection | One orders Parquet file; row groups have 122,880 and 27,120 rows. Physical plan prints eight byte-range scan groups. | Explain reader row-group selection; latest demo disables work stealing. Planned byte ranges are scan hints, not newly written independent Parquet files. |

Fresh evidence: [verification](../results/status-2026-09-20/verification.json), [scheduler trace](../results/status-2026-09-20/scheduler_demo.log), [initial query trace](../results/status-2026-09-20/partition_demo.log), [latest trace with work stealing disabled](../results/status-2026-09-20/partition_demo_no_work_stealing.log), [Parquet metadata](../results/status-2026-09-20/parquet_metadata.json), [compile log](../results/status-2026-09-20/compile.log). All are local generated evidence, ignored by Git.

`cargo check --locked --offline --all-targets` passed with warnings. During the review the learner changed `partition_demo` to disable file-stream work stealing. The updated version was rerun successfully: P0/P6 produced 15/4 batches; the other six partitions produced zero. The initial default-setting run had P0/P1 produce the batches. Both returned 150,000 rows. The two traces demonstrate why the setting must be recorded; they are not a timing comparison or a general assignment guarantee. The scheduler-only demo currently has its simulated delays commented out; it does not demonstrate a controlled slow-task experiment. The real scan trace did show slot 1 completing and accepting further work while slot 0 remained assigned.

The older four-slot Join in `examples/current.rs` remains a separate working example; it has not been migrated to use the new library coordinator. The GitHub upload verification below reran it and confirmed 96,407 rows. Examples 11–18 remain scaffolds, although some of their component concepts now have implementations in `src/`.

**Next:** explain this actual 1-file / 2-row-group / 8-partition / 2-slot run (M2), then implement `11_batch_channel` (M3). There is no need to reimplement the basic scheduler. Follow with batch-stream integration in the coordinator, block lifetime, memory budgets and spill, stages/shuffle, then failures/processes.

### GitHub upload verification — 2026-09-20

- `cargo check --locked --offline --all-targets`: passed; existing example warnings remain.
- `scheduler_demo`: three simulated tasks completed, with empty pending/assignment state.
- `partition_demo`, two slots, work stealing disabled: eight tasks each dispatched/completed once, peak tracked assignments two, P0/P6 returned 15/4 batches, total 150,000 rows.
- Existing `current` Join: 96,407 rows; two-worker COUNT: 150,000 rows; SQL aggregate CLI: ran successfully.
- Parquet metadata rechecked: one file, two row groups containing 122,880 and 27,120 rows.

The earlier one-slot experiment in this chat kept eight tasks and 150,000 rows with default work stealing enabled; T0 returned all 19 batches. That observation separates LearnDB slot limits from DataFusion scan-work redistribution. It is not a controlled speedup measurement. The current saved demo has work stealing disabled and two slots.

Local generated evidence: [verification summary](../results/github-checkpoint-2026-09-20/verification.json), [scan trace](../results/github-checkpoint-2026-09-20/partition_demo.log), [metadata](../results/github-checkpoint-2026-09-20/parquet_metadata.json). These logs remain Git-ignored; the measured checkpoint above is included in the repository. Verification establishes row counts and dispatch bookkeeping, not full result multiset equivalence, failure recovery, or memory bounds.

## Earlier foundation and evidence

| Area | Evidence | What it establishes / remaining limit |
|---|---|---|
| Parquet data and SQL | SF0.1 manifest: customer 15,000; orders 150,000; lineitem 600,572. Main CLI and examples run DataFusion queries. | Data and query foundation; DataFusion supplies parser, optimizer, and operators. |
| Logical / optimized / physical plans | `03_plans.rs`; Spark chats discuss analysis, projection, and physical join selection. | Working plan inspection and documented study. `current.rs` currently prints only the physical plan. |
| Partition/task model | `07_partition_tasks.rs`, `08_worker.rs`, `current.rs`. | LearnDB creates a task per root output partition; `stage_id = 0` is a label. No automatic stage cutting. |
| Bounded worker pool | Sept 18 current run: 8 tasks, each dispatched/completed once; workers 0–3, peak active 4; 96,407 output rows. | Working single-process dispatch. Earlier chats show the learner implementing a two-slot pool and debugging `spawn`/`join_next`. Four slots do not mean four executor processes or fixed threads. |
| Result map and ownership | Completed batches enter `HashMap<(stage, partition), Vec<RecordBatch>>`, then move into output. Store ends empty. | Transfer is implemented; the output still owns data. No budgeted/ref-counted block manager. |
| Batch lifecycle | `00_batch`: 150,000 rows, 19 batches; retain then `clear`, length 0/capacity 32. Earlier chat runs also demonstrated drop after each batch. | Handle/container behavior, not proof that RSS fell or every shared buffer was freed. |
| Integer backpressure | `10_backpressure`: capacity 2; values 0–4 received in order; send 2 waited for a receive. | Finished small channel lab. Real batch transfer and worker integration remain open. |
| Separate stage COUNT | `src/labs/count.rs` (relocated from `src/coordinator.rs`), 1- and 2-worker runs total 150,000. | A fixed COUNT→SUM dependency and two rewritten input datasets; not a general DAG/shuffle planner. |
| Execution explorer | `monitor/report.html`, support monitor and local server. | Dispatch/completion and sampled ownership views exist. Shared partition timer limits concurrent timing; Arrow estimates/pointers are not CPU or heap-allocation measurements. |
| Spark comparison | Earlier “Explain round-robin scheduling” / “Prepare PhD interview prep (2)” chats report local[1]/local[2] task experiments and source study. | Historical study evidence; not rerun in this documentation pass. No inference of independent mastery. |

The runnable 01–05 lessons include reconstructed teaching editions; 06 reflects a naming simplification, 07 preserves the learner's task version, and later examples include assisted code. Use the provenance in [examples](../examples/README.md) when describing personal contributions.

## Runtime evidence and open checks

Baseline runtime verification: **2026-09-18**, recorded in [checkpoint](RESUME_2026-09-18.md) and local, Git-ignored [verification.json](../results/status-2026-09-18/verification.json). All five recorded example/demo runs passed. `cargo check --all-targets` passed with warnings. Formatting checks failed in four existing example files; that remains unresolved. The earlier September 19 roadmap reorganization changed documentation only. The component-frame follow-up below includes new runtime checks.

Row totals and scheduler traces establish those observations. Full join multiset equivalence, scalable performance, fault recovery, and comprehensive memory accounting have not been demonstrated.

### Component-frame follow-up — 2026-09-19

At the user's request, [src/README.md](../src/README.md) now indexes the A–G source frame.
`src/lib.rs` exposes modules for query, execution, exchange, blocks, memory, spill,
transport, observation, experiments and labs. New `.rs` files identify their category,
responsibility and milestone TODOs. Selected types describe identities/configuration/status;
their existence does not implement scheduling, publication, memory limits or process transport.

The SQL function moved to `src/query/session.rs`; the fixed COUNT coordinator/task/worker
and input helpers moved to `src/labs/count.rs` and `src/labs/count/`. CLI commands retain
their behavior. SHA-256 checks confirmed all existing example files, Cargo.toml and
Cargo.lock are unchanged. No learning milestone or independent mastery was signed off.

Verification: [run report](../results/component-frame-wjkuqw71/verification.json),
[compilation log](../results/component-frame-wjkuqw71/cargo-check.log) (local, Git-ignored).

- `./lab cargo check --locked --offline --all-targets`: passed; existing example warnings remain.
- SQL and EXPLAIN stdout: exactly matched their pre-move captures for the existing ordered aggregate query.
- COUNT with one and two workers: both verified 150,000 rows.
- `./lab current`: 96,407 rows, each reported output-partition task dispatched/completed once, result map empty after transfer.
- `./lab cargo doc --locked --offline --no-deps --lib`: passed.

The changed source tree is formatted. Historical example-formatting issues remain separate.
Next: study M1 in `examples/current.rs`, then fill the scheduler/coordinator frame one
responsibility at a time; later modules remain TODOs.

## Work remaining, in the active order

| Milestone | Status | Next proof needed |
|---|---|---|
| M1 scheduler | Basic modular scheduler/coordinator/worker implemented and successful path verified Sep 20 | Explain the real trace; add boundary/error checks and controlled 1/2/4 comparisons when needed. |
| M2 file/partition model | Real two-slot scan verified; file metadata inspected | Explain one file, two row groups, eight root tasks, and empty output partitions. |
| M3 streaming/block lifetime | Ownership/integer lab done; modular coordinator collects full partitions; 11–13 scaffolds | Real batch handoff, concurrent draining, sink shutdown, explicit release contract. |
| M4 memory/spill | 15 scaffold | Reservation ledger, defined scope, forced spill/readback and cleanup. |
| M5 DAG/shuffle | Fixed COUNT precursor; 16–17 scaffolds | Explicit query recipe, exchange publication, duplicate-key correctness. |
| M6 failure/processes | 14 scaffold; no process transport | Retry publication, lost worker/fetch failure, serialized task protocol. |
| M7 optimization | Existing plan study; further experiments pending | Cardinality/skew case and runtime-plan comparison. |
| M8 measurements/defense | Explorer exists; 18 scaffold | Correct timings, controlled evidence, admission/fairness case, oral/paper defense. |
| Optional storage/AI branches | Planned | Implement only when selected; no completion inferred from notes. |

**Next session:** M2 using `partition_demo`, then M3 in `11_batch_channel`. M1 now has a verified modular implementation. Keep the completed integer channel as a reference.

## What the chat review established

Reviewed relevant accessible portions of these tasks, not every task in the account:

- **Review interview materials:** task queue → one worker → two slots → configurable slot count → batch ownership → integer backpressure; last saved coding pause at 11. The user explicitly asked to write step by step.
- **Explain round-robin scheduling** and **Prepare PhD interview prep (2):** the user wanted distributed execution, parallelism, synchronization, locks, memory, and scheduling beyond Spark SQL; source tracing and systems design were already part of the goal.
- **Prepare for Databricks interview:** Systems PhD role and Query Optimizer interest are relevant to prioritizing execution and optimization. Earlier assistant wording about a distributed stage scheduler / reference-counted BlockManager exceeded the implemented evidence; use the scoped description in [PROJECT_STORY](../docs/PROJECT_STORY.md).
- **Visualize Rust Ownership:** questions linked planning, Rust memory, measurement, and project explanation. Illustrative numbers from explanations are not measured project results.
- **Check PhD study plan links** and this task: preserve the requested paper depth and whole-engine picture, while correcting the drift toward a full persistent database project.

## Learning sign-off

No mastery score is assigned from code or chat messages. For a milestone, add a dated entry with: prediction; code you wrote; source path studied; exact experiment/evidence; result and limitation; your five-minute explanation; one counterexample. Mark “explained independently” only after you have actually done so. [Paper review template](PAPER_REVIEW_TEMPLATE.md).
