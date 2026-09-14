use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::print_batches;
use datafusion::execution::context::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, common, displayable};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::task::JoinSet;

#[path = "support/monitor.rs"]
mod monitor;
use monitor::RunMonitor;

struct QueryRequest {
    id: usize,
    path: String,
    sql: String,
}

struct QueryResult {
    query_id: usize,
    batches: Vec<RecordBatch>,
}

struct PartitionTask {
    query_id: usize,
    task_id: usize,
    stage_id: usize,
    partition_id: usize,
}

struct WorkerResult {
    worker_id: usize, //Worker B is available again.
    task: PartitionTask, // Identifies the completed work.
    batches: Vec<RecordBatch>, //Results to put into MemoryStore.
}

fn inspect_query(request: &QueryRequest) {
    println!("Query ID: {}", request.id);
    println!("Input file: {}", request.path);
}

fn inspect_memory(memory: &HashMap<(usize, usize), Vec<RecordBatch>>) -> anyhow::Result<()> {
    println!("MemoryStore contents (logical keys, not memory addresses):");

    // Sort only the keys so the diagnostic output has a stable order.
    let mut keys: Vec<(usize, usize)> = memory.keys().copied().collect();
    keys.sort_unstable();

    for key in keys {
        // Borrow the stored batches without removing or cloning them.
        let batches = &memory[&key];
        let mut row_count: usize = 0;
        for batch in batches {
            row_count += batch.num_rows();
        }
        println!(
            "  key=(stage {}, partition {}): {} batches, {row_count} rows",
            key.0,
            key.1,
            batches.len()
        );

        for (batch_index, batch) in batches.iter().enumerate() {
            println!(
                "    Batch {batch_index}: {} rows, {} columns",
                batch.num_rows(),
                batch.num_columns()
            );
        }

        if let Some(batch) = batches.first() {
            println!("    Schema:");
            for field in batch.schema().fields() {
                println!("      {}: {:?}", field.name(), field.data_type());
            }
            println!("    Preview of the first batch (up to 2 rows):");
            print_batches(&[batch.slice(0, batch.num_rows().min(2))])?;
        }
    }
    Ok(())
}

// Execute one assigned partition. The caller schedules tasks and stores results.
async fn execute_partition_task(
    task: &PartitionTask,
    physical_plan: Arc<dyn ExecutionPlan>,
    task_ctx: Arc<TaskContext>,
) -> anyhow::Result<Vec<RecordBatch>> {
    let stream = physical_plan.execute(task.partition_id, task_ctx)?;
    let batches = common::collect(stream).await?;
    Ok(batches)
}

async fn execute_query(
    request: &QueryRequest,
    monitor: &mut RunMonitor,
) -> anyhow::Result<Vec<RecordBatch>> {
    let mut config = SessionConfig::new();
    // Dynamic join filtering waits for other output partitions in this version.
    // Disable it while learning to consume partitions one at a time.
    config
        .options_mut()
        .optimizer
        .enable_join_dynamic_filter_pushdown = false;
    // Keep scan work in its assigned partition so the logs are easier to follow.
    config
        .options_mut()
        .execution
        .enable_file_stream_work_stealing = false;
    let ctx = SessionContext::new_with_config(config);

    ctx.register_parquet("input_data", &request.path, ParquetReadOptions::default())
        .await?;

    ctx.register_parquet(
        "customer",
        "data/tpch/customer.parquet",
        ParquetReadOptions::default(),
    )
    .await?;

    let df = ctx.sql(&request.sql).await?;
    // println!("Query {}: logical plan", request.id);
    // println!("{}", df.logical_plan().display_indent());
    // println!("---------");

    // let optimized_plan = df.clone().into_optimized_plan()?;
    // println!("Query {}: optimized logical plan", request.id);
    // println!("{}", optimized_plan.display_indent());
    // println!("---------");

    let physical_plan = df.create_physical_plan().await?;
    println!("Query {}: physical plan", request.id);
    println!("{}", displayable(physical_plan.as_ref()).indent(true));
    monitor.planned(physical_plan.as_ref());

    // Step A: inspect the root operator's output partitions.
    let partition_count = physical_plan
        .properties()
        .output_partitioning()
        .partition_count();
    println!("Output partitions: {partition_count}");

    // Step B: store each partition's output by (stage_id, partition_id).
    let mut memory: HashMap<(usize, usize), Vec<RecordBatch>> = HashMap::new();

    // This is an exercise label; the plan has not been split into stages yet.
    let stage_id = 0;
    let mut tasks: VecDeque<PartitionTask> = VecDeque::new();
    for partition_id in 0..partition_count {
        tasks.push_back(PartitionTask {
            query_id: request.id,
            task_id: partition_id,
            stage_id,
            partition_id,
        });
    }

    let task_ctx = ctx.task_ctx();
    let mut running: JoinSet<anyhow::Result<WorkerResult>> = JoinSet::new();
    //let mut available_workers: VecDeque<usize> = VecDeque::from([0, 1]);
    let worker_count = 4;
    let mut available_workers: VecDeque<usize> = (0..worker_count).collect();

    while !tasks.is_empty() || !running.is_empty() {
        // Fill every available worker slot before waiting for a result.
        while running.len() < worker_count
            && !tasks.is_empty()
            && !available_workers.is_empty()
        {
            let worker_id = available_workers
                .pop_front()
                .expect("A worker should be available");
            let task = tasks
                .pop_front()
                .expect("A task should be available");

            println!(
                "Dispatch task {} partition {} to worker {}",
                task.task_id, task.partition_id, worker_id
            );
            monitor.dispatched(worker_id, task.task_id, task.partition_id);
            monitor.start_partition(task.partition_id);

            let plan = physical_plan.clone();
            let context = task_ctx.clone();

            running.spawn(async move {
                let batches = execute_partition_task(&task, plan, context).await?;
                Ok(WorkerResult {
                    worker_id,
                    task,
                    batches,
                })
            });
        }

        // Wait for whichever running task finishes first.
        if let Some(completed) = running.join_next().await {
            let result = completed??;
            let worker_id = result.worker_id;
            let partition_id = result.task.partition_id;
            let stage_id = result.task.stage_id;

            println!(
                "Worker {} completed task {} partition {}",
                worker_id, result.task.task_id, partition_id
            );
            monitor.worker_completed(worker_id, result.task.task_id, partition_id);
            available_workers.push_back(worker_id);

            let batches = result.batches;
            monitor.collected(partition_id, &batches);
            let row_count: usize = batches.iter().map(|batch| batch.num_rows()).sum();
            println!(
                "Partition {}: {} batches, {} rows",
                partition_id,
                batches.len(),
                row_count
            );

            memory.insert((stage_id, partition_id), batches);
            monitor.stored(
                partition_id,
                &memory[&(stage_id, partition_id)],
                memory.len(),
            );

            println!("Pending tasks: {}", tasks.len());
            println!("Running tasks: {}", running.len());
            println!("Available workers: {}", available_workers.len());
            println!("--------------------------------------------");
        }
    }

    println!("Stored blocks: {}", memory.len());
    inspect_memory(&memory)?;

    // Transfer ownership to the output; removing a block does not free it here.
    let mut output = Vec::new();
    for partition_id in 0..partition_count {
        let batches = memory
            .remove(&(stage_id, partition_id))
            .ok_or_else(|| anyhow::anyhow!("Missing partition {partition_id}"))?;
        println!(
            "[memory] Moving key=({stage_id}, {partition_id}) to output: {} batches; {} entries remain",
            batches.len(),
            memory.len()
        );
        let output_start = output.len();
        output.extend(batches);//把 Batch 所有权转交给 output
        monitor.transferred(partition_id, memory.len(), &output[output_start..]);
    }

    println!("Stored blocks after transfer: {}", memory.len());
    Ok(output)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut monitor_enabled = false;
    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "--monitor" => monitor_enabled = true,
            "--help" | "-h" => {
                println!("Usage: cargo run --example current -- [--monitor]");
                println!("--monitor writes an offline run explorer to results/monitor/index.html");
                return Ok(());
            }
            _ => anyhow::bail!("Unknown option: {arg}. Expected --monitor or --help."),
        }
    }

    let requests = vec![QueryRequest {
        id: 1,
        path: String::from("data/tpch/orders.parquet"),
        sql: String::from(
            "SELECT o.o_orderkey, o.o_totalprice, c.c_name
               FROM input_data AS o
               INNER JOIN customer AS c
                   ON o.o_custkey = c.c_custkey
               WHERE o.o_totalprice > 100000",
        ),
    }];

    let mut results: Vec<QueryResult> = Vec::new();

    for request in &requests {
        inspect_query(request);

        let mut monitor = RunMonitor::new(monitor_enabled, request.id, &request.sql);
        let execution = execute_query(request, &mut monitor).await;
        monitor.finish(execution.as_ref().err().map(|error| format!("{error:#}")));
        if let Some(path) = monitor.write_report()? {
            println!("Monitor report: {}", path.display());
        }
        let batches = execution?;

        results.push(QueryResult {
            query_id: request.id,
            batches,
        });
    }

    println!("All queries completed.");
    for result in &results {
        println!("Result for query {}:", result.query_id);
        let mut row_count: usize = 0;
        for batch in &result.batches {
            row_count += batch.num_rows();
        }
        println!("Total output rows: {row_count}");

        // Preview at most five rows without adding a LIMIT operator to the SQL.
        let mut remaining = 5;
        for batch in &result.batches {
            if remaining == 0 {
                break;
            }
            let rows = remaining.min(batch.num_rows());
            if rows > 0 {
                print_batches(&[batch.slice(0, rows)])?;
                remaining -= rows;
            }
        }
    }

    Ok(())
}
