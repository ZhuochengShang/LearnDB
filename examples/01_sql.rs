// Step 01: run a SQL expression through DataFusion.
// Start here. No files or tables are needed.
// This is a preserved teaching edition; see examples/README.md for provenance.
use datafusion::prelude::SessionContext;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let ctx = SessionContext::new();
    let sql = String::from("SELECT 1 + 2 AS answer");
    let df = ctx.sql(&sql).await?;
    df.show().await?;
    Ok(())
}
