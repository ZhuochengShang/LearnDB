//! `[F]` Working COUNT lab / 已实现的 COUNT 实验.
//! A fixed two-stage DAG: count each partition, then sum all partial counts.
//! This is not a generic SQL-to-stage planner or a network worker service.
//! Moved from `src/coordinator.rs`; its execution behavior is preserved.

mod query;
mod task;
mod worker;

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, ensure};
use tokio::task::JoinSet;

use task::{Task, TaskResult};

pub async fn run(worker_count: usize) -> Result<()> {
    ensure!(matches!(worker_count, 1 | 2), "workers must be 1 or 2");

    // Preparation is outside the two-stage DAG: create real, separate inputs.
    let baseline = query::count_partition(query::ORDERS_PATH).await?;
    let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    std::fs::create_dir_all("results")?;
    let output_dir = format!("results/stages-{stamp}-{}", std::process::id());
    std::fs::create_dir(&output_dir)?;
    println!("[baseline] original orders: {baseline} rows");
    let partitions = query::split_orders(&output_dir).await?;

    let tasks: Vec<Task> = partitions
        .into_iter()
        .map(|partition| Task {
            stage_id: 0,
            task_id: partition.id,
            partition,
        })
        .collect();

    println!("[dag] stage 0: COUNT(partition) -> stage 1: SUM(partial counts)");
    println!(
        "[stage 0] READY: {} tasks, {worker_count} worker(s)",
        tasks.len()
    );
    let mut results: Vec<TaskResult> = Vec::new();

    if worker_count == 1 {
        // Sequential: await task 0 BEFORE starting task 1.
        for task in tasks {
            println!("[scheduler] dispatch task {} -> worker 0", task.task_id);
            results.push(worker::execute(task, 0).await?);
        }
    } else {
        // Concurrent: spawn both tasks BEFORE waiting for their results.
        // This example has exactly two tasks, so at most two can be in flight.
        let mut running = JoinSet::new();
        for (worker_id, task) in tasks.into_iter().enumerate() {
            println!(
                "[scheduler] dispatch task {} -> worker {worker_id}",
                task.task_id
            );
            running.spawn(worker::execute(task, worker_id));
        }
        while let Some(result) = running.join_next().await {
            // Outer Result: Tokio task panic/cancellation. Inner: worker error.
            results.push(result.context("worker task panicked or was cancelled")??);
        }
    }

    // Stage boundary: this line is reached only after all upstream tasks succeed.
    // If a worker fails, ? returns early; stage 1 never runs.
    results.sort_by_key(|result| result.partition_id);
    ensure!(results.len() == 2, "expected two partition results");
    for (id, result) in results.iter().enumerate() {
        ensure!(
            result.stage_id == 0 && result.task_id == id && result.partition_id == id,
            "missing, duplicate, or unexpected task result"
        );
    }
    println!("[stage 0] COMPLETE: all upstream results received");
    println!("[stage 1] READY: sum the two partial counts");
    let total: usize = results.iter().map(|result| result.row_count).sum();
    println!(
        "[stage 1] {} + {} = {total}",
        results[0].row_count, results[1].row_count
    );
    ensure!(
        total == baseline,
        "partition count {total} != baseline {baseline}"
    );
    println!("[verify] PASS: partitioned result matches original input");

    let report = format!(
        "workers={worker_count}\npartition_0={}\npartition_1={}\ntotal={total}\nbaseline={baseline}\nverified=true\n",
        results[0].row_count, results[1].row_count
    );
    std::fs::write(format!("{output_dir}/summary.txt"), report)?;
    println!("[evidence] {output_dir}/summary.txt");
    Ok(())
}
