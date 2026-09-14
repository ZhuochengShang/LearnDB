# QueryRequest naming checkpoint

This directory preserves the actual current example immediately before and after the query-level rename. The files are text snapshots for review, not additional Cargo examples; the observer is a separate module in the working project.

- [before.rs.txt](before.rs.txt): the original example before this edit, including its monitoring calls.
- [after.rs.txt](after.rs.txt): the example after the rename.
- [change.patch](change.patch): the exact source diff.

The independently runnable teaching comparison is [lesson 05](../../../examples/05_memory_store.rs) → [lesson 06](../../../examples/06_query_request.rs), with monitoring omitted to keep the naming lesson focused.

| Before | After | Reason |
|---|---|---|
| `Task` | `QueryRequest` | Holds SQL and an input path for the whole query |
| `TaskResult` | `QueryResult` | Holds the combined query output |
| `task_id` | `query_id` | Identifies the query, not a partition task |
| `execute_task` | `execute_query` | Plans and executes every output partition |
| `inspect_task` | `inspect_query` | Prints query-level metadata |

The working observer also writes `query_id`; the HTML reader accepts the older `task_id` field for saved reports. `TaskContext` / `task_ctx` remain DataFusion concepts. The actual partition `Task` in `src/task.rs` belongs to the separate COUNT exercise and is unchanged.

The SQL, execution order, RecordBatch ownership moves, and monitor entry command remain the same. No partition task, generic stage planner, or network scheduler is added by this rename.

Later filename change: the working example now lives at [examples/current.rs](../../../examples/current.rs). The snapshots and patch above retain the original filename to preserve this historical checkpoint. Run the working version with `./lab current`.
