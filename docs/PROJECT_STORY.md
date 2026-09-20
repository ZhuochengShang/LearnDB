# LearnDB: project scope and sharing notes

## Current description

**LearnDB — Query Execution and Ownership Lab in Rust**
[github.com/ZhuochengShang/LearnDB](https://github.com/ZhuochengShang/LearnDB)

- Built a Rust learning engine around Apache DataFusion to execute Parquet SELECT/filter/inner-join queries, inspect logical and physical plans, and explicitly collect output partitions into an ownership-aware result store.
- Implemented a separate local two-stage COUNT exercise with sequential or two-worker Tokio execution and validation against the original input count.
- Added an execution explorer that records partition events, Arrow size estimates, and sampled batch/array/buffer addresses, making ownership transfers observable through a manual study view and replay.

Use the first bullet alone for a short resume entry. Add the other bullets when you can demonstrate and explain those components yourself. Compilation or an assistant-generated reference version does not establish personal mastery or production experience.

## What the code supports today

| Capability | Evidence / limit |
|---|---|
| SQL planning, optimization, and physical operators | Supplied by DataFusion; LearnDB invokes and inspects them |
| Partition-aware query execution | `examples/current.rs` executes root output partitions with bounded logical worker slots |
| Result storage and ownership transfer | A HashMap owns completed result batches; remove/extend transfers them to output |
| Observable Arrow ownership | Sampled pointer comparisons and size estimates in `examples/support/monitor.rs`; not a heap allocator or RSS profiler |
| Local task dispatch and a fixed dependency | `src/labs/count.rs` runs two COUNT tasks before a final sum; `src/labs/count/worker.rs` executes a task |
| Incremental learning materials | Eight runnable checkpoints in `examples/`; early versions are explicitly marked as reconstructed |

## Claims to reserve for later milestones

The long-term direction can be described as **“Building toward a distributed query execution engine in Rust on Apache DataFusion.”** The current implementation is single-process. “From scratch” applies to LearnDB's learning and orchestration code, not to SQL parsing, optimization, Arrow, or DataFusion's operators.

- **Distributed task/stage scheduling:** requires actual worker communication and scheduling evidence. The fixed local COUNT exercise is a useful precursor, not a general distributed engine.
- **Reference-counted MemoryStore modeled on BlockManager:** requires explicit consumer-lifetime tracking, block release policy, and validation. Arrow's internal reference counting does not make the surrounding HashMap such a manager.
- **Broadcast-versus-shuffle comparison:** record both actual plans, configurations, and results. A local `CollectLeft` plan is not evidence of network broadcast.
- **Automatic stage boundaries:** define and implement an exchange/materialization strategy. A blocking operator alone is not a universal stage boundary; merge and repartition can involve streaming execution.
- **Hand-written merge and eviction:** requires an implementation and correctness cases. `output.extend(batches)` concatenates result batches; removing a map entry transfers ownership and does not prove memory was freed.
- **Production-level Rust or hashbrown/SwissTable internals:** leave this out as an accomplished project claim until supported by your own explanations, experiments, or production work. Using HashMap does not demonstrate an implementation of its internals.

## Turn a lesson into a shareable project update

For each future milestone, preserve a runnable version and write five short sections:

1. **Question:** what was hard to understand in the previous version?
2. **Change:** which small piece of code makes it explicit?
3. **Evidence:** exact command, dataset, observed result, and validation limit.
4. **Explanation:** what you can now describe without reading the code.
5. **Next gap:** what is still delegated to DataFusion or not implemented.

For the current milestone: “I separated a query request from a partition task. The SQL and output stayed the same; the naming now reflects the level of work being described.” See the [actual before/after diff](history/query-request-rename/change.patch) and [runnable learning sequence](../examples/README.md).
