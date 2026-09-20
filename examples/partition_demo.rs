//! Physical plan and scheduling practice / 物理计划与分区调度练习。
//! Run: ./lab cargo run --locked --offline --example partition_demo

use datafusion::physical_plan::displayable;
use datafusion::prelude::{ParquetReadOptions, SessionContext, SessionConfig};
use learndb::execution::{
    coordinator::Coordinator,
    scheduler::Scheduler,
    task::TaskKey,
};
use std::{collections::VecDeque, num::NonZeroUsize};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut config = SessionConfig::new();
    config
      .options_mut()
      .execution
      .enable_file_stream_work_stealing = false;

    let ctx = SessionContext::new_with_config(config);
    ctx.register_parquet(
        "orders",
        "data/tpch/orders.parquet",
        ParquetReadOptions::default(),
    )
    .await?;

    // SQL -> logical plan -> physical plan / 先生成计划，再交给 coordinator 执行。
    //let df = ctx.sql("SELECT 42 AS answer").await?;
    let df = ctx.sql("SELECT * FROM orders").await?;
    let physical_plan = df.create_physical_plan().await?;

    println!(
        "Physical plan:\n{}",
        displayable(physical_plan.as_ref()).indent(true)
    );

    let partition_count = physical_plan
        .properties()
        .output_partitioning()
        .partition_count();

    println!("output partitions: {partition_count}");
    // 每个根算子的输出分区对应一个任务。
    let mut pending = VecDeque::new();
    for partition_id in 0..partition_count {
        pending.push_back(TaskKey {
            query_id: 1,
            stage_id: 0, // 练习标签；尚未把物理计划拆成 stage DAG。
            partition_id,
        });
    }

    let mut scheduler = Scheduler::new(NonZeroUsize::new(2).unwrap(), pending);
    let mut coordinator = Coordinator { query_id: 1 };

    let batches = coordinator
        .run_query(&mut scheduler, physical_plan, ctx.task_ctx())
        .await?;

    // 统计各批次的行数，避免打印整张表。
    let mut row_count = 0;
    for batch in &batches {
        row_count += batch.num_rows();
    }

    println!("rows: {row_count}");
    println!("finished: {}", scheduler.is_finished());
    Ok(())
}
