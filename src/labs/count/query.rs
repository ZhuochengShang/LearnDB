//! `[F]` Working COUNT input preparation / COUNT 输入准备与计数.
//! The even/odd rewrite is a lab fixture, not general scan splitting or shuffle.

use anyhow::Result;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};

use super::task::Partition;

pub use crate::query::session::ORDERS_PATH;

// One DataFusion target partition per worker makes the outer scheduling easier to follow.
fn local_context() -> SessionContext {
    SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1))
}

pub async fn count_partition(path: &str) -> Result<usize> {
    let ctx = local_context();
    let df = ctx
        .read_parquet(path, ParquetReadOptions::default())
        .await?;
    // Equivalent to counting the rows of this input. Only a scalar comes back.
    Ok(df.count().await?)
}

pub async fn split_orders(output_dir: &str) -> Result<Vec<Partition>> {
    let ctx = local_context();
    ctx.register_parquet("orders", ORDERS_PATH, ParquetReadOptions::default())
        .await?;
    let mut partitions = Vec::new();

    // TPC-H order keys are positive and non-null. Even/odd partitions are
    // disjoint and together cover the original input. Original file is unchanged.
    for id in 0..2 {
        let path = format!("{output_dir}/partition-{id}");
        let sql = format!("SELECT * FROM orders WHERE o_orderkey % 2 = {id}");
        ctx.sql(&sql)
            .await?
            .write_parquet(&path, DataFrameWriteOptions::new(), None)
            .await?;
        println!("[split] partition {id}: {path}");
        partitions.push(Partition { id, path });
    }
    Ok(partitions)
}
