//! `[B]` Coordinator frame / 查询协调器骨架. Milestones: M1, M3, M5, M6.
//!
//! Input: query/stage plans and task outcomes. Output: lifecycle decisions.
//! Owns query state and accepted attempts; delegates dispatch policy to scheduler.
//! 管理查询生命周期、阶段状态、取消和 attempt 接受；不执行关系算子。
//! Current reference: `execute_query` in `examples/current.rs`.
//!
//! TODO(M1): move orchestration here after tracing dispatch and completion.
//! TODO(M3): consume batches while observing task outcomes; reconcile completion.
//! TODO(M5/M6): add readiness, cancellation and accepted-attempt publication.

/// Draft identity only; query orchestration is not implemented / 尚无协调逻辑。

use crate::execution::{scheduler::Scheduler};
use tokio::task::JoinSet;
use std::sync::Arc;
use datafusion::{
    arrow::record_batch::RecordBatch,
    execution::context::TaskContext,
    physical_plan::ExecutionPlan,
};
use crate::execution::worker::{Worker, WorkerResult};

#[derive(Debug)]
pub struct Coordinator {
    pub query_id: usize,
    // TODO(M1): add the scheduler and authoritative running/completed state.
}

impl Coordinator {
    pub async fn run(&mut self, scheduler: &mut Scheduler) {
        let mut running = JoinSet::new();
    // TODO: 分配任务、启动 worker、等待完成、归还槽位。
        while !scheduler.is_finished() {
            // 1. 填满当前可用槽位。
            while let Some((slot, task)) = scheduler.next_assignment() {
                println!("assign {task:?} to slot {slot}");
                // TODO: 启动 worker 执行这个任务。
                let worker = Worker {
                    slot_id: slot,
                };
                // worker execution
                running.spawn(async move {
                    worker.execute(task).await
                });
                //let (slot, task) = worker.execute(task).await;
            }
            // 2. 等待一个任务完成。
            if let Some(outcome) = running.join_next().await {
                let (finished_slot, finished_task) =
                    outcome.expect("worker task failed");

                // 3. 归还这个已完成任务的槽位。
                scheduler.complete(finished_slot, finished_task);
            }

        }
    }

    pub async fn run_query(
      &mut self,
      scheduler: &mut Scheduler,
      physical_plan: Arc<dyn ExecutionPlan>,
      task_ctx: Arc<TaskContext>,
    ) -> anyhow::Result<Vec<RecordBatch>> {
        let mut running: JoinSet<anyhow::Result<WorkerResult>> = JoinSet::new();
        let mut output: Vec<RecordBatch> = Vec::new();

        while !scheduler.is_finished() {
            while let Some((slot, task)) = scheduler.next_assignment() {
                println!("assign {task:?} to slot {slot}");
                let worker = Worker { slot_id: slot };

                let worker_plan = Arc::clone(&physical_plan);
                let worker_ctx = Arc::clone(&task_ctx);

                running.spawn(async move {
                    worker
                        .execute_partition(task, worker_plan, worker_ctx)
                        .await
                });
            }

            if let Some(outcome) = running.join_next().await {
                let worker_outcome = outcome?;
                let result = worker_outcome?;

                anyhow::ensure!(
                    scheduler.complete(result.slot_id, result.task),
                    "completion does not match an active assignment"
                );

                println!(
                    "completed {:?} on slot {}, batches: {}",
                    result.task,
                    result.slot_id,
                    result.batches.len()
                );
                output.extend(result.batches);
            }
        }
        Ok(output)
        //todo!("调度真实分区任务，并收集结果")
    }
}

//   spawn T0 ──────────────────── 完成
//   spawn T1 ────── 完成
//                     ↓
//          join_next() 收到 T1 的结果
//                     ↓
//          coordinator 释放 slot 1
//                     ↓
//          派发 T2 到 slot 1

//   因此，即使 T0 先提交，只要 T1 先完成，coordinator 就可以先处理 T1 的完成结果。
