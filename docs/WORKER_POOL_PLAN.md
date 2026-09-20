# Worker pool — current checkpoint and next study

> **September 20 update:** The modular scheduler/coordinator/worker is now implemented and verified by `scheduler_demo` and `partition_demo`. The extraction instructions below describe the earlier learning route; do not repeat them as unfinished work. Next interpret file/row-group/output-partition relationships, then add real batch-channel flow. [Latest evidence](../notes/PROGRESS.md).

Updated 2026-09-19. The [active roadmap](../ROADMAP.md) owns the sequence. This note supports M1; the old numbered steps are preserved in [history](history/plan-reset-2026-09-19/README.md), because they did not match the example filenames.

The worker pool is already implemented in `examples/current.rs` and `09_worker_pool.rs`. The original exercise used two logical slots; `current.rs` now sets four. Each slot runs one LearnDB partition task at a time. Tokio schedules the async work; the OS schedules threads. Slot IDs are not thread IDs or process IDs.

```text
pending task queue + available slot queue
                 ↓ fill available slots
        JoinSet of active async tasks
                 ↓ observe one completion
store result + return slot + dispatch next task
                 ↓ when all work is done
move stored results into QueryResult
```

## Trace before changing it

For eight tasks and two slots, dispatch T0/T1. If T1 finishes first, return that slot and dispatch T2 while T0 continues. Completion order need not match submission order. `join_next` observes completion; it does not automatically dispatch replacement work. The outer LearnDB loop does that.

Trace `tasks.pop_front`, `available_workers.pop_front`, `running.spawn`, `running.join_next`, and the slot return. The current `worker_count` is a source-level value, not a command-line flag. The separate COUNT CLI's `--workers` option does not configure this example.

Before retries, show that every task is dispatched once and has one terminal outcome; active tasks never exceed slots; no slot has two active tasks; successful outputs retain task identity. Discuss pending/running/completed state and who alone mutates each structure. A shared query plan can contain shared operator state even when output task IDs differ.

## Next small changes, when you implement them

1. Compare 1/2/4 slots on the same workload and draw the observed trace. More slots are not guaranteed to reduce latency.
2. In exercise 12, extract scheduling responsibilities into a coordinator. Preserve the existing COUNT lab as a separate demo.
3. Use exercise 11 to learn real batch transport, then drain batches while workers run. Waiting for all workers before draining a bounded channel can deadlock.
4. Exercise 13 adds shutdown/error handling; request cancellation and observe termination before claiming cleanup.
5. Follow the roadmap for memory/spill, staged shuffle, then retry publication. Exercise numbers are file identities, not mandatory learning order.

Compare with Spark `TaskSchedulerImpl.submitTasks/resourceOffers` and `Executor.launchTask`; source links are in [SOURCE_MAP](SOURCE_MAP.md). `JoinSet` is a completion container, while LearnDB's loop implements slot admission and task selection. The current result HashMap is a precursor to a block-store lesson, not Spark's BlockManager.

The full proof/evidence checklist is in [progress](../notes/PROGRESS.md); record an explanation separately from a successful run.
