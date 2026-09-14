//! Additional practice: retain output batches, then release them with clear().
//! Run from the repository root: ./lab cargo run --example 00_batch

use datafusion::arrow::util::pretty::print_batches;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use futures::TryStreamExt;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Step 1: configure one target partition and the target rows per batch.
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(8192);
    println!("Configured batch size: {} rows", config.batch_size());
    let ctx = SessionContext::new_with_config(config);

    // Step 2: register a local file as a SQL table.
    ctx.register_parquet(
        "orders",
        "data/tpch/orders.parquet",
        ParquetReadOptions::default(),
    )
    .await?;

    // Step 3: plan a projection without a join or filter for this first exercise.
    let df = ctx.sql("SELECT o_orderkey, o_totalprice FROM orders").await?;
    let physical_plan = df.create_physical_plan().await?;
    let partition_count = physical_plan
        .properties()
        .output_partitioning()
        .partition_count();
    println!("Output partitions: {partition_count}");

    let task_ctx = ctx.task_ctx();
    let mut total_rows = 0;
    let mut preview_remaining = 5;
    let mut retained_batches = Vec::new();

    // Step 4: execute each actual output partition sequentially.
    for partition_id in 0..partition_count {
        let mut stream = physical_plan.execute(partition_id, task_ctx.clone())?;
        let mut batch_index = 0;

        // Step 5: await one batch. None means the stream has ended.
        // The ? operator propagates an execution error if one occurs.
        while let Some(batch) = stream.try_next().await? {
            total_rows += batch.num_rows();

            // Borrow the batch to inspect it before moving it into the collection.
            println!(
                "Partition {} batch {}: {} rows, {} estimated Arrow bytes",
                partition_id,
                batch_index,
                batch.num_rows(),
                batch.get_array_memory_size()
            );

            // Preview at most five rows across the whole query.
            // The temporary slice shares buffers and is dropped after printing.
            if preview_remaining > 0 && batch.num_rows() > 0 {
                let rows = preview_remaining.min(batch.num_rows());
                println!("Result preview ({rows} rows):");
                print_batches(&[batch.slice(0, rows)])?;
                preview_remaining -= rows;
            }

            println!(
                "[owned] Partition {partition_id} batch {batch_index}: current iteration owns the RecordBatch"
            );

            // Inspect addresses only while the buffers are alive.
            // End the temporary ArrayData's scope before moving the batch.
            {
                let array_data = batch.column(0).to_data();
                for (buffer_index, buffer) in array_data.buffers().iter().enumerate() {
                    println!(
                        "[buffer] Column 0 buffer {}: address {:p}, {} visible bytes",
                        buffer_index,
                        buffer.as_ptr(),
                        buffer.len()
                    );
                }
            }

            // Step 6: move the batch into the collection without cloning it.
            // Previous batches stay alive while we read the next batch.
            // The earlier streaming version used drop(batch) here instead.
            retained_batches.push(batch);
            println!(
                "[retained] Store now owns {} batches",
                retained_batches.len()
            );
            println!("--------------------------------------------------------");
            // Ownership experiment: uncomment this line and run cargo check.
            // Expected error: borrow of moved value: batch. Re-comment it afterward.
            // println!("Rows after move: {}", batch.num_rows());

            batch_index += 1;
        }

        println!("Partition {partition_id}: consumed {batch_index} batches");
    }

    println!("Total rows: {total_rows}");
    println!("--------------------------------------------------------");

    // Step 7: inspect the collection, then drop all its batch values.
    println!(
        "[before clear] Retained batches: {}, Vec capacity: {}",
        retained_batches.len(),
        retained_batches.capacity()
    );
    retained_batches.clear();
    println!("--------------------------------------------------------");
    println!(
        "[after clear] Retained batches: {}, Vec capacity: {}",
        retained_batches.len(),
        retained_batches.capacity()
    );
    // clear() keeps Vec capacity but releases its RecordBatch values.
    // Other owners may still retain shared Arrow buffers; RAM is not measured.
    println!("[released] Batch references dropped; Vec capacity remains allocated");
    println!("--------------------------------------------------------");
    Ok(())
}
