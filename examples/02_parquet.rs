// Step 02: start from 01_sql.rs and register a Parquet file.
// Added: ParquetReadOptions and register_parquet().
// Changed: query the orders table instead of a literal expression.
// This is a preserved teaching edition; see examples/README.md for provenance.
use datafusion::prelude::{ParquetReadOptions, SessionContext};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let ctx = SessionContext::new();
    ctx.register_parquet(
        "orders",
        "data/tpch/orders.parquet",
        ParquetReadOptions::default(),
    )
    .await?;

    let df = ctx.sql("SELECT COUNT(*) AS row_count FROM orders").await?;
    df.show().await?;
    Ok(())
}
