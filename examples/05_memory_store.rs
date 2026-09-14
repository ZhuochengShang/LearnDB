// Step 05: start from 04_partitions.rs and store partition results.
// Added: HashMap<(stage_id, partition_id), Vec<RecordBatch>>.
// Added: insert, borrowed inspection, then remove and move into output.
// Preserved: the same query; this is not a memory budget or a scheduler.
// This is a preserved teaching edition; see examples/README.md for provenance.
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::print_batches;
use datafusion::physical_plan::{common, displayable};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use std::collections::HashMap;

struct Task {
    id: usize,
    path: String,
    sql: String,
}

struct TaskResult {
    task_id: usize,
    batches: Vec<RecordBatch>,
}

fn inspect_task(task: &Task) {
    println!("Task ID: {}", task.id);
    println!("Input file: {}", task.path);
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

async fn execute_task(task: &Task) -> anyhow::Result<Vec<RecordBatch>> {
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

    ctx.register_parquet("input_data", &task.path, ParquetReadOptions::default())
        .await?;

    ctx.register_parquet(
        "customer",
        "data/tpch/customer.parquet",
        ParquetReadOptions::default(),
    )
    .await?;

    let df = ctx.sql(&task.sql).await?;
    println!("Task {}: logical plan", task.id);
    println!("{}", df.logical_plan().display_indent());
    println!("---------");

    let optimized_plan = df.clone().into_optimized_plan()?;
    println!("Task {}: optimized logical plan", task.id);
    println!("{}", optimized_plan.display_indent());
    println!("---------");

    let physical_plan = df.create_physical_plan().await?;
    println!("Task {}: physical plan", task.id);
    println!("{}", displayable(physical_plan.as_ref()).indent(true));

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
    let task_ctx = ctx.task_ctx();

    // Run partitions sequentially for this CollectLeft join example.
    for partition_id in 0..partition_count {
        println!("Running partition {partition_id}");

        let stream = physical_plan.execute(partition_id, task_ctx.clone())?;
        let batches = common::collect(stream).await?;

        let mut row_count: usize = 0;
        for batch in &batches {
            row_count += batch.num_rows();
        }

        println!(
            "Partition {partition_id}: {} batches, {row_count} rows",
            batches.len()
        );

        // Move the batches into the store without cloning their data.
        memory.insert((stage_id, partition_id), batches);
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
        output.extend(batches);
    }

    println!("Stored blocks after transfer: {}", memory.len());
    Ok(output)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let tasks = vec![Task {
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

    let mut results: Vec<TaskResult> = Vec::new();

    for task in &tasks {
        inspect_task(task);

        let batches = execute_task(task).await?;

        results.push(TaskResult {
            task_id: task.id,
            batches,
        });
    }

    println!("All tasks completed.");
    for result in &results {
        println!("Result for task {}:", result.task_id);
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
