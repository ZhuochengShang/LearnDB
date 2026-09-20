//! `[C]` Worker frame / 分区执行端骨架. Milestones: M1, M3, M6.
//!
//! Input: assigned task, local plan and context. Output: batches and task outcome.
//! Owns active streams and task-local resources; does not choose the next task.
//! 执行分配的分区；调度属于 scheduler，查询成功判定属于 coordinator。
//! Reference: `execute_partition_task` in `examples/current.rs` / `08_worker.rs`.
//!
//! TODO(M1): extract the existing partition function after explaining ownership.
//! TODO(M3): poll/send batches with backpressure and propagate shutdown/errors.
//! TODO(M6): reconstruct supported work inside a separate worker process.

/// Logical local slot identity; no execution behavior yet / 逻辑槽位身份。
/// This does not create a thread, Tokio task, or process.

use crate::execution::task::TaskKey;
use datafusion::arrow::record_batch::RecordBatch;
use std::sync::Arc;
use datafusion::execution::context::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, common};

#[derive(Debug)]
pub struct Worker {
    pub slot_id: usize,
}
#[derive(Debug)]
pub struct WorkerResult {
    pub slot_id: usize,
    pub task: TaskKey,
    pub batches: Vec<RecordBatch>,
}
//    字段       Coordinator 收到后做什么
//   ━━━━━━━━━  ━━━━━━━━━━━━━━━━━━━━━━━━━━
//    slot_id    确定哪个槽位可以归还
//   ─────────  ──────────────────────────
//    task       核对哪个任务完成了
//   ─────────  ──────────────────────────
//    batches    接收这个分区产生的数据

//   RecordBatch 是一批 Arrow 列式数据；一个分区可能产生多批，所以使用 Vec<RecordBatch>。

impl Worker {
    pub async fn execute(&self, task: TaskKey) -> (usize, TaskKey) {
        // TODO 1: 用 println! 打印 self.slot_id 和 task。
        println!("execute {task:?} on slot {}", self.slot_id);

        // 调度实验：模拟 T0 较慢，其他任务较快；尚未执行真实查询。
        // let delay_ms = if task.partition_id == 0 { 500 } else { 50 };
        // tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
        // println!("finished {task:?} on slot {}", self.slot_id);

        // TODO 2: 返回 (self.slot_id, task)。
        return (self.slot_id, task);
    }

    pub async fn execute_partition(
      &self,
      task: TaskKey,
      physical_plan: Arc<dyn ExecutionPlan>,
      task_ctx: Arc<TaskContext>,
    ) -> anyhow::Result<WorkerResult> {
        let stream = physical_plan.execute(task.partition_id, task_ctx)?;
        let batches = common::collect(stream).await?;
        //todo!("执行指定分区，收集 batches，返回 WorkerResult")
        Ok(WorkerResult {
            slot_id: self.slot_id,
            task,
            batches,
        })
    }
}
