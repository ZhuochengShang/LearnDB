// Step 03: start from 02_parquet.rs and inspect a two-table query.
// Added: customer registration, an inner join, and three plan displays.
// Added: request/result structs and a five-row output preview.
// The temporary Task name describes the whole query; step 06 corrects it.
// This is a preserved teaching edition; see examples/README.md for provenance.
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::print_batches;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};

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

    // Execute the whole plan through DataFusion.
    let batches = collect(physical_plan, ctx.task_ctx()).await?;
    Ok(batches)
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
