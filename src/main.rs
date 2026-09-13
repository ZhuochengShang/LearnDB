//! Read a SQL file, then execute it or display its DataFusion query plan.

use anyhow::{Context, bail};

mod coordinator;
mod query;
mod task;
mod worker;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Skip the executable path; the remaining values are our CLI arguments.
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .context("Usage: learndb <sql-file> [--explain] | stages [--workers 1|2]")?;

    if path == "--help" || path == "-h" {
        println!("Usage: learndb <sql-file> [--explain]");
        println!("       learndb stages [--workers 1|2] (default: 1, sequential)");
        println!("Run from the LearnDB directory; orders reads data/tpch/orders.parquet.");
        return Ok(());
    }

    if path == "stages" {
        let worker_count = match args.next().as_deref() {
            None => 1,
            Some("--workers") => args
                .next()
                .context("--workers requires 1 or 2")?
                .parse::<usize>()
                .context("--workers requires 1 or 2")?,
            Some(other) => bail!("Unknown stages option: {other}"),
        };
        if let Some(extra) = args.next() {
            bail!("Unexpected argument: {extra}");
        }
        return coordinator::run(worker_count).await;
    }

    // The optional second argument selects planning instead of query results.
    let explain = match args.next().as_deref() {
        None => false,
        Some("--explain") => true,
        Some(other) => bail!("Unknown option: {other}. Expected --explain."),
    };
    if let Some(extra) = args.next() {
        bail!("Unexpected argument: {extra}");
    }

    let sql = std::fs::read_to_string(&path)
        .with_context(|| format!("Could not read SQL file: {path}"))?;
    if sql.trim().is_empty() {
        bail!("SQL file is empty: {path}");
    }
    // Keep ordinary SELECT SQL in the file; add EXPLAIN only when requested.
    let sql = if explain {
        format!("EXPLAIN\n{sql}")
    } else {
        sql
    };

    query::run_sql(&sql).await
}
