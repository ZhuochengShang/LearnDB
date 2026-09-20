//! `[F]` Working COUNT worker / 已实现的 COUNT 执行函数.
//! A worker executes one task. It does not decide which stage can run next.

use anyhow::Result;

use super::{
    query,
    task::{Task, TaskResult},
};

pub async fn execute(task: Task, worker_id: usize) -> Result<TaskResult> {
    println!(
        "[worker {worker_id}] START stage={} task={} partition={}",
        task.stage_id, task.task_id, task.partition.id
    );
    let row_count = query::count_partition(&task.partition.path).await?;
    println!(
        "[worker {worker_id}] DONE task={} rows={row_count}",
        task.task_id
    );
    Ok(TaskResult {
        stage_id: task.stage_id,
        task_id: task.task_id,
        partition_id: task.partition.id,
        row_count,
    })
}
