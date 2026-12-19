//! M3 exercise: DataFusion stream -> bounded channel -> consumer.
//! Run: ./lab cargo run --locked --offline --example 11_batch_channel
//!
//! This first checkpoint prepares one streamable plan and a capacity-two
//! RecordBatch channel. Producer and consumer behavior come next.

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use futures::TryStreamExt;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // One output partition isolates batch flow from task scheduling for now.
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(8192);

    let ctx = SessionContext::new_with_config(config);

    ctx.register_parquet(
        "orders",
        "data/tpch/orders.parquet",
        ParquetReadOptions::default(),
    )
    .await?;

    let df = ctx
        .sql("SELECT o_orderkey, o_totalprice FROM orders")
        .await?;

    let physical_plan = df.create_physical_plan().await?;
    let task_ctx = ctx.task_ctx();

    // The queue holds at most two RecordBatch handles at one time.
    let (tx, mut rx) = mpsc::channel::<RecordBatch>(2);

    // TODO(M3-1): producer executes partition 0 and sends each batch with tx.send(batch).await.
    // TODO(M3-2): consumer receives batches from rx, counts their rows, then drops each value.
    // TODO(M3-3): add a non-blocking delay to the consumer to expose backpressure.
    drop((physical_plan, task_ctx, tx, rx));

    Ok(())
}
