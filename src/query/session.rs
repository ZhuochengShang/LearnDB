//! `[A]` Working SQL session / 已实现的 SQL 会话入口.
//!
//! Input: SQL text. Output: printed results or EXPLAIN rows.
//! State owner: this function owns a DataFusion session for the request.
//! 输入 SQL；本函数持有会话，注册 orders，并输出查询结果。
//! TODO(M2): expose table/options configuration when the lesson needs it.

use anyhow::Result;
use datafusion::prelude::{ParquetReadOptions, SessionContext};

pub const ORDERS_PATH: &str = "data/tpch/orders.parquet";

/// Existing CLI behavior, moved from `src/query.rs` / 保留原 CLI 行为。
pub async fn run_sql(sql: &str) -> Result<()> {
    // Preserve the original query runner's default DataFusion configuration.
    let ctx = SessionContext::new();
    ctx.register_parquet("orders", ORDERS_PATH, ParquetReadOptions::default())
        .await?;
    ctx.sql(sql).await?.show().await?;
    Ok(())
}
