# LearnDB — PhD-level study materials

Reprioritized 2026-09-19. The [active roadmap](../ROADMAP.md) owns the learning sequence; this document is its reading/source companion. Start with **M1 scheduler and M2 partitions**, using Unit C and the Spark sources, then use Unit B for the unfinished batch-channel lab. Do not restart completed SQL or integer-channel exercises.

The standard is: explain a baseline, state assumptions, derive an invariant or cost model, construct a counterexample, and defend an experiment. The studies proposed here are not measured results or novel research claims. Selected reading is an entry point; choose two or three anchor papers for sustained study.

## Core reading path

| Roadmap topic | Read with a concrete question | Output |
|---|---|---|
| M1/M2: scheduling and partitions | Unit C: RDD dependencies/scheduling; Morsel work granularity. Unit G: Spark architecture and Parquet. | Trace who creates work, chooses a slot, and owns state. Compare a partition with a morsel. |
| M3: streaming and lifetime | Unit B: SEDA, Arrow, Tokio; Unit A: Volcano exchange. | Ownership timeline, deadlock counterexample, conditional queue bound. |
| M4: memory and spill | Unit D source contracts; Unit G Photon memory discussion. | Reservation transitions and a forced pressure/readback experiment. |
| M5/M6: shuffle, retries, processes | Unit C: RDD lineage and Volcano exchange; real Spark failure paths. | Dependency graph, failure matrix, and accepted-attempt publication argument. |
| M7: planning and adaptation | Unit G: Spark SQL, Photon, adaptive execution. Unit F: How Good Are Query Optimizers, Really? | Bad-estimate/skew example, competing strategy, measured comparison. |
| M8: performance and defense | Unit A: X100; experimental standard below; one deep paper critique. | Raw evidence, ablation/negative control, limitations, oral defense. |

**Optional branches:** Unit E (ARIES/LSM/OCC) for storage/recovery depth; Bao in Unit F for learned optimization. Delta/Napa are focused comparisons. They do not displace the runtime core merely because they were in the earlier month plan.

Use a three-hour session as a flexible pattern: reading 45 min, source tracing 20, implementation/experiment 80, analysis 20, oral explanation 15. The former 88-hour schedule is historical budgeting context, not a promise that the expanded engine/process/paper work fits in 88 hours or that reading time implies mastery. The next sessions are specified once, in the roadmap.

## Unit A — execution models, materialization, and the CPU

**Read:** Graefe, [Volcano—An Extensible and Parallel Query Evaluation System](https://people.eecs.berkeley.edu/~prabal/teaching/resources/eecs582/graefe94volcano.pdf), TKDE 1994: Section III's execution interface and Section VI's exchange mechanism. Then Boncz, Zukowski, and Nes, [MonetDB/X100: Hyper-Pipelining Query Execution](https://www.cidrdb.org/cidr2005/papers/P19.pdf), CIDR 2005: CPU-efficiency analysis, vector processing, and the experimental setup for one performance comparison.

**Defend:** What is the unit transferred between operators? Who requests the next unit? Where does data become materialized? Why do iterator calls, full-column materialization, and vector processing create different costs? Distinguish a software batch from an actual SIMD instruction.

**Derive:** Start with the deliberately incomplete model `T ≈ N*c + ceil(N/B)*h`, where `N` is rows, `B` batch size, `c` work per row, and `h` overhead per batch. Explain what this predicts and why it cannot predict the optimal `B` without cache, allocation, blocking-state, and latency terms. State units and assumptions.

**Trace / experiment:** Follow `ExecutionPlan::execute` to a stream, then contrast `common::collect` in `current.rs` with `try_next` in `00_batch.rs`. For the same simple projection, compare batch sizes 1024, 8192, and 32768, holding partition count and output consumption fixed. Capture actual batch sizes and result equivalence. Run performance measurements without per-batch printing.

**Deliver:** One annotated pipeline, the cost model, and a plot with raw measurements. Explain why the current whole-partition result collection is a materialization boundary even though DataFusion produces a stream internally.

## Unit B — bounded queues, ownership, and backpressure

**Read first:** Welsh, Culler, and Brewer, [SEDA: An Architecture for Well-Conditioned, Scalable Internet Services](https://www.sosp.org/2001/papers/welsh.pdf), SOSP 2001: the architecture discussion on stages, explicit queues, and resource controllers; inspect one overload experiment. Compare the abstraction with your producer/channel/consumer rather than assuming their thread implementation matches Tokio.

**Read alongside code:** [Tokio channels](https://tokio.rs/tokio/tutorial/channels), especially bounded capacity and backpressure; [Arrow columnar format](https://arrow.apache.org/docs/format/Columnar.html), especially physical layout, validity buffers, variable-size data, and record batches. For the mathematical follow-up, read Little, [A Proof for the Queuing Formula: L = λW](https://fisherp.scripts.mit.edu/wordpress/wp-content/uploads/2015/11/ContentServer.pdf), Operations Research 1961, focusing on the defined system boundary and assumptions.

**Defend:** Is the producer waiting for CPU, data, or downstream capacity? Why can a count-bounded queue still carry very different byte volumes? What remains alive while `send(batch).await` is pending? What does a retained sender do to termination? Distinguish successful enqueue from successful consumer processing.

**Derive two statements:**

1. For the application handoff only, assume queue capacity `K`, `P` producers each holding at most one unsent batch, `C` consumers each processing at most one batch, and no extra retained handles. Then `live batch handles ≤ K + P + C`. Engine prefetch and operator state are outside this boundary. With one producer/consumer and `K=2`, the bound is four handles, not two.
2. Derive `L = λW` by counting item-time over an observation interval. Define the same boundary for all three quantities. Discuss long-run averages, stable flow, finite startup/drain effects, and why offered input rate can differ from admitted rate under backpressure. This identity alone neither predicts a latency distribution nor supplies a queue-sizing policy.

To turn a handle bound into a payload bound, additionally require a justified upper bound on the retained allocation per batch. Slices can retain larger backing allocations; shared buffers make summed Arrow estimates different from unique physical bytes. Queue capacity alone is insufficient.

**Implement:** In `11_batch_channel.rs`, stream the orders projection into a capacity-two channel of `RecordBatch`. The consumer counts and releases each batch. Establish 150,000 rows, correct termination, and a trace of sends waiting. Do not collect the full stream before sending.

**Experiment after correctness:** Compare capacities 1, 2, and 8 at one fixed batch size with one fixed slow-consumer delay. Record attempted-send/completed-send/receive/process-complete timestamps, total rows, and elapsed time. Treat send-call duration as handoff latency, including scheduling overhead, rather than pure blocked time. Do not infer exact queue occupancy by subtracting unsynchronized post-send/post-receive counters. Use the controlled initial pause to demonstrate a full queue, or define instrumentation precisely.

**Deliver:** An ownership timeline, the conditional bound above, and a prediction-versus-observation table. Inject receiver shutdown as the first failure case. A short SF0.1 run is a behavioral demonstration; a Little's-law experiment needs enough steady-state observations and explicit warmup/drain treatment.

## Unit C — scheduling, exchange, failure, and replay

**Read:** Leis et al., [Morsel-Driven Parallelism: A NUMA-Aware Query Evaluation Framework for the Many-Core Age](https://ir.cwi.nl/pub/22547/22547B.pdf), SIGMOD 2014: pipeline scheduling, morsel granularity, locality, and the scalability experiment. Zaharia et al., [Resilient Distributed Datasets](https://www.usenix.org/system/files/conference/nsdi12/nsdi12-final138.pdf), NSDI 2012: Section 4's dependency representation and Sections 5.1/5.4 on scheduling/checkpointing. Revisit Volcano's exchange discussion.

**Defend:** Distinguish a physical output partition, scheduling task, morsel, pipeline, exchange, and stage. Which boundaries require materialization in your chosen design? Explain why independent tasks can still share operator state. Identify what recomputation assumes about determinism, available inputs, and side effects. The current Join loop is not a generic scheduler for arbitrary DataFusion plans.

**Argue invariants:** For logical tasks, accepted output is unique by `(query, stage, partition)`; attempt identity controls publication. For the scheduler, active work is bounded by available slots. Draw a state machine and the publication point. Give a liveness argument with explicit assumptions about scheduling fairness, downstream progress, and failure notification. Construct a wait-for cycle showing that bounded queues alone do not imply deadlock freedom.

**Trace / experiment:** Extract the coordinator, then inject failure before publication, duplicate completion, and a late older attempt. Verify actual rows with multiplicity, not just total count. For shuffle, use a tiny duplicate-key fixture and compare complete output multisets. Only later vary work granularity under skew, keeping total work fixed.

**Deliver:** A dependency DAG, attempt-state trace, one failing counterexample, and its repaired behavior. Contrast coarse static work with finer tasks; a laptop experiment does not reproduce the paper's NUMA results. Aborting a task is a cancellation request: observe completion and resource release before claiming cleanup.

## Unit D — memory accounting and admission

**Read:** The installed `MemoryPool` / `MemoryReservation` implementation and Arrow batch-size/slicing methods from the source table below. Return to SEDA's resource-control discussion to distinguish queue limits, admission, and resource ownership.

**Defend:** What exactly is charged: logical payload, estimated Arrow bytes, unique backing buffers, allocator bytes, or process memory? When is a reservation acquired, transferred, and released? Can a tiny slice pin a large allocation? What happens if producers need more memory to finish while consumers await their results?

**Derive / implement:** Define a ledger invariant `reserved = sum(active reservations)` and enforce `reserved ≤ budget` within its declared scope. Include failed allocations and cancellation in the transition model. Reserving after a batch has already been allocated is post-allocation accounting, not a hard bound on peak query memory.

**Experiment:** Hold message count constant while changing payload width, then run a budget-exceeded case. Show exact release behavior after success and cancellation. Keep application result reservations separate from DataFusion's internal pool; a local wrapper cannot silently claim to account for all engine allocations.

**Deliver:** A reservation-lifecycle table and an explicit accounting boundary. Then, within M4, implement and validate block-store spill/readback under a declared budget. Explain its I/O, lifetime, and failure obligations. Spilling LearnDB blocks does not automatically make DataFusion operator state spillable; inspect that separately.

## Unit E — optional storage/recovery branch

These are the original Week 3's independent experiments. Select them for storage-team depth or a specific learning question; they need not be connected to DataFusion or completed before the runtime milestones.

**Recovery:** Mohan et al., [ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging](https://research.ibm.com/publications/aries-a-transaction-recovery-method-supporting-fine-granularity-locking-and-partial-rollbacks-using-write-ahead-logging), TODS 1992. Select the discussion of WAL, repeating history, compensation records, and restart. Use the [CMU paper mirror](https://www.cs.cmu.edu/~15849g/readings/mohan92.pdf) if accessible; its fetch timed out during this update, while the IBM publication record was verified. Use your recovery textbook material if that mirror is temporarily unavailable.

**LSM:** O'Neil et al., [The Log-Structured Merge-Tree](https://www.cs.umb.edu/~poneil/lsmtree.pdf), Acta Informatica 1996: Section 2's two-component algorithm, selected Section 3 cost analysis, and Section 4's recovery/concurrency discussion. Compare its assumptions with your SST-file exercise rather than treating every modern LSM design as identical.

**Transactions:** Kung and Robinson, [On Optimistic Methods for Concurrency Control](https://people.eecs.berkeley.edu/~brewer/cs262/kung.pdf), TODS 1981: read/validation/write phases, validation conditions, and serial/parallel validation discussion. Trace the conditions on two concrete transaction histories before moving to more elaborate protocols.

**Defend:** Distinguish commit visibility from durability, replay from rollback, and conflict detection from serializability. Explain the durability ordering your simple redo-log design needs; compare its limits with ARIES. Derive write amplification from bytes actually written and a defined logical-byte denominator rather than importing a universal formula. Draw the dependency graph of a write-skew example.

**Experiments:** Put a crash point before and after each acknowledgment/publication boundary; test a truncated final log record separately from interior corruption. Show put/update/delete surviving restart and flush. Run two writers from the same version: validate and publish atomically, with only an allowed outcome accepted. A global stale-version rejection protocol is conservative; do not call it full MVCC or general snapshot isolation.

**Deliver:** Crash-state matrix, read/write-set histories, and a correctness argument for the limited protocol. State filesystem synchronization assumptions; process termination alone is not a power-loss test. Implementing a small WAL reader does not amount to implementing ARIES.

## Unit F — optimizer evaluation; learned selection is optional

**Core for M7:** Leis et al., [How Good Are Query Optimizers, Really?](https://www.vldb.org/pvldb/vol9/p204-leis.pdf), PVLDB 2015: benchmark methodology and the separate investigations of cardinality estimation, cost models, and plan enumeration. **Optional learned-optimization branch:** Marcus et al., [Bao: Making Learned Query Optimization Practical](https://rmarcus.info/blog/courses/cis6500/16a_bao.pdf), SIGMOD 2021: hint-set selection, the system model, learning/exploration, and evaluation including overhead.

**Defend:** Which component caused the poor decision, and what intervention would isolate it? How do you separate planning/training cost from execution benefit? Why is a held-out query template more convincing than another parameterization of the same training template? What changes when the workload drifts? A hand-written rule proposer is a useful baseline, not evidence of learned optimization.

**Implement / experiment:** Begin with a fixed baseline and an enumerated set of legal actions, such as worker counts 1/2/4. Preserve a small exact result oracle before trying a rule-based selector. Treat learning as optional. Freeze the candidate-selection protocol before the final evaluation; log rejected actions, timeouts, and regressions too.

**Deliver:** One accepted or rejected hypothesis with raw paired measurements and a critique of external validity. A learned selector must justify its extra complexity against the best simple rule and an equal-budget search. No improvement is an informative outcome if the experiment can distinguish it from noise.

## Experimental standard for all units

1. Write the hypothesis, competing explanation, expected direction, and rejection criterion before measuring. Change one factor in the first experiment; test interactions only after that baseline is understood.
2. Record commit, toolchain, lockfile, data identity, exact SQL, plan, hardware, partition/task counts, and build profile. Distinguish a scheduling label from an OS thread and a process from a machine.
3. State the correctness oracle: row count for a count-only task; exact typed multiset comparison for relational output, including duplicates, NULLs, and decimals. Define ordering only where required and floating-point tolerance in advance.
4. Separate instrumentation runs from timings. Exclude compilation, verbose printing, and deliberate sleeps from claims about engine speed. Include planning in end-to-end latency when that is the question. Declare cache/warmup policy; do not claim cold-cache behavior without control or measurement.
5. Begin with at least five interleaved baseline/candidate pairs as a pilot; this is an initial measurement design, not a universal sufficient sample size. Show every sample, paired differences, and variability. Increase sampling if uncertainty can change the conclusion; do not infer p99 from five runs. A confidence interval must match the sampling design and its dependence assumptions.
6. Add an ablation, a negative control, and a failure case for the mechanism you defend. Count timeouts and wrong results explicitly rather than dropping them from averages.

Use the [paper and experiment review template](../notes/PAPER_REVIEW_TEMPLATE.md). Complete a one-page review for each anchor paper and a two-page experiment memo for the final demonstration. A research extension must identify prior work and a falsifiable gap before being described as novel.

## Source tracing that matches this installation

Verified from `Cargo.lock`: DataFusion **55.0.0**; `datafusion-physical-plan` and `datafusion-execution` **55.1.0**; Tokio **1.53.1**; `arrow-array` **59.3.0**. Internal crate versions need not equal the top-level version. The source links below are local to this machine; after a dependency update, locate the corresponding files in the Cargo registry again.

| Question | Exact local entry |
|---|---|
| What is a physical plan's execution contract? | [ExecutionPlan](</Users/clockorangezoe/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/datafusion-physical-plan-55.1.0/src/execution_plan.rs:102>); read `execute` documentation and cancellation notes |
| Who owns an unsent value? How does capacity become available? | [bounded channel send](</Users/clockorangezoe/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/tokio-1.53.1/src/sync/mpsc/bounded.rs:816>); follow `reserve`, then `recv` and `close` |
| What does cancellation actually wait for? | [JoinSet::abort_all](</Users/clockorangezoe/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/tokio-1.53.1/src/task/join_set.rs:463>), then `join_next` |
| What is shared by a slice and counted by a size estimate? | [RecordBatch::slice](</Users/clockorangezoe/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/arrow-array-59.3.0/src/record_batch.rs:681>) and `get_array_memory_size` |
| What state coordinates partition exchange? | [RepartitionExec](</Users/clockorangezoe/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/datafusion-physical-plan-55.1.0/src/repartition/mod.rs:1409>); follow `execute` for one input/output path |
| What is the reservation contract? | [MemoryPool](</Users/clockorangezoe/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/datafusion-execution-55.1.0/src/memory_pool/mod.rs:188>), then `MemoryReservation::try_grow`, `shrink`, and its cleanup |

Source-reading exit criterion: a small call graph with input, output, shared state, failure path, and one invariant. Stop after resolving that question. In this Tokio version, cancelling a pending `send` in `select!` can drop the unsent value; `abort_all` also needs completion observation. Read those contracts before designing exercise 13.

## Supporting books, lectures, and optional comparisons

Use these for a specific missing concept rather than assigning entire books or courses:

| Material | Selected use |
|---|---|
| [CMU 15-721, Spring 2024](https://15721.courses.cs.cmu.edu/spring2024/schedule.html) | Query Execution & Processing, Vectorized Query Execution, and join topics alongside A/C. Follow the schedule's official reading/material links; do not assume every session has a recording. |
| [Database System Concepts, local 7th edition](</Users/clockorangezoe/Desktop/Interview/resources/books/Database System Concepts - 7th Edition.pdf>) | Query processing/optimization, concurrency control, and recovery prerequisites; use the contents to select the needed topic. |
| [Database Internals, local copy](</Users/clockorangezoe/Desktop/Interview/resources/books/Database Internals.pdf>) | WAL, storage structures, LSM tradeoffs, and implementation background for E. |
| [Principles of Distributed Database Systems, local copy](</Users/clockorangezoe/Desktop/Interview/resources/books/Principles of Distributed Database Systems.pdf>) | Distributed query processing and transaction theory when C/E expose a gap. |
| [Existing Spark notes](</Users/clockorangezoe/Desktop/Interview/study-notes/databases/Spark_Query_Execution_Notes.md>) | Reuse your comparisons; verify runtime claims against source/version. These notes are a study aid, not a primary research citation. |

Local book files were located, but their editions/page numbering were not re-inspected in this update; no unverified chapter or page numbers are assigned.

Optional research comparisons, one selection at a time:

- **Napa (PVLDB 2021):** [paper](https://www.vldb.org/pvldb/vol14/p2986-sankaranarayanan.pdf). After C/E, trace how materialized views, freshness choices, and ingestion interact with robust query performance. Defend one workload where the added maintenance cost is worthwhile and one where it is not. Treat the paper's scale/performance as its production evidence, not LearnDB results.
- **Progressive Partitioning in Napa (VLDB 2023):** [official Google publication](https://research.google/pubs/progressive-partitioning-for-parallelized-query-execution-in-googles-napa/). Compare the cost of finding a balanced partitioning with the execution time it saves. Propose a skew experiment that charges partitioning time to end-to-end latency. This is a separate paper from the 2021 Napa overview.
- **Delta Lake (PVLDB 2020):** [paper](https://www.vldb.org/pvldb/vol13/p3411-armbrust.pdf), Figure 2 and Sections 3.1–3.3. Compare table-version publication and reader snapshots with the small OCC exercise; distinguish versioned files from buffer-page recovery.

## Unit G — Spark / Databricks engine spine

Read these alongside the mechanisms you implement. Published papers describe the systems at publication; distinguish those designs from today's products and the local Spark source checkout.

| Primary material | Focus and exercise |
|---|---|
| [Spark SQL: Relational Data Processing in Spark, SIGMOD 2015](https://people.eecs.berkeley.edu/~matei/papers/2015/sigmod_spark_sql.pdf) | Trace analysis, logical rewrites, physical planning, and code generation. Explain why a logical inner join does not specify the physical algorithm. Compare one real plan. |
| [Photon: A Fast Query Engine for Lakehouse Systems, SIGMOD 2022](https://15721.courses.cs.cmu.edu/spring2024/papers/18-databricks/sigmod_photon.pdf) | Study vectorization versus code generation, integration, task execution and memory management. Critique a workload where the chosen model helps and one where it may lose. Arrow batches alone do not establish SIMD or Photon equivalence. |
| [Adaptive and Robust Query Execution for Lakehouses at Scale, PVLDB 2024](https://vldb.org/pvldb/vol17/p3947-bu.pdf) | Start with Sections 4.1–4.3. Identify available runtime observations, safe change boundaries, wasted work, and robustness tradeoffs. Compare adaptation with a strong static baseline. |
| [Parquet file format](https://parquet.apache.org/docs/file-format/) | Inspect footer/row-group metadata and connect it to planned scans. Explain split versus file versus task versus batch. |
| [Spark cluster overview](https://spark.apache.org/docs/latest/cluster-overview.html) | Separate driver, executor processes, tasks, and cluster resource allocation. The online latest documentation can differ from the local 3.5.1 source used for tracing. |

Re-use the [existing six-session Spark runtime guide](</Users/clockorangezoe/Desktop/Interview/ByteDance_Search_First_Research/SPARK_RUNTIME_INTERVIEW_PATH.md>) as a source worksheet inside M1–M6, not as another parallel schedule. [SOURCE_MAP](SOURCE_MAP.md) links the inspected local scheduler/file/memory symbols.

For interview practice, use the existing [distributed SQL design mock](</Users/clockorangezoe/Desktop/Interview/ByteDance_Search_First_Research/DISTRIBUTED_SQL_SYSTEM_DESIGN_MOCK.md>) after you can trace a real query. The [official April 2025 Databricks guide](https://www.databricks.com/sites/default/files/2025-04/engineering-careers-site-interview-prep-april-2025-002.pdf) distinguishes component-level systems programming, architecture, domain depth, and database-paper discussions. Prepare each through concrete mechanisms; do not infer a confirmed interview loop from this public guide.

## Next sessions

Follow [the next three sessions in the active roadmap](../ROADMAP.md#your-next-three-sessions): existing scheduler → input/plan partitions → real batch transport and block lifetime. Use [paper review notes](../notes/PAPER_REVIEW_TEMPLATE.md) for the deeper reading. No reading unit is marked mastered by this reorganization.
