//! Observe execution milestones without retaining Arrow arrays or changing ownership.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_plan::{ExecutionPlan, displayable};
use serde_json::{Value, json};

pub struct RunMonitor {
    enabled: bool,
    started: Instant,
    partition_started: Instant,
    report: Value,
}

impl RunMonitor {
    pub fn new(enabled: bool, query_id: usize, sql: &str) -> Self {
        let now = Instant::now();
        let mut monitor = Self {
            enabled,
            started: now,
            partition_started: now,
            report: json!({
                "version": 2,
                "query_id": query_id,
                "sql": sql,
                "started_unix_ms": SystemTime::now().duration_since(UNIX_EPOCH)
                    .unwrap_or_default().as_millis() as u64,
                "status": "running",
                "run_id": std::env::var("LEARNDB_MONITOR_RUN_ID").ok(),
                "events": [],
            }),
        };
        monitor.event(json!({"kind": "initializing"}));
        monitor
    }

    pub fn planned(&mut self, plan: &dyn ExecutionPlan) {
        if !self.enabled {
            return;
        }
        self.report["plan"] = plan_tree(plan);
        self.report["physical_plan"] = json!(displayable(plan).indent(true).to_string());
        self.report["partition_count"] =
            json!(plan.properties().output_partitioning().partition_count());
        self.event(json!({"kind": "planned"}));
    }

    pub fn start_partition(&mut self, partition: usize) {
        self.partition_started = Instant::now();
        self.event(json!({"kind": "started", "partition": partition}));
    }

    pub fn dispatched(&mut self, worker: usize, task: usize, partition: usize) {
        self.event(json!({
            "kind": "dispatched", "worker": worker, "task": task, "partition": partition
        }));
    }

    pub fn worker_completed(&mut self, worker: usize, task: usize, partition: usize) {
        self.event(json!({
            "kind": "worker_completed", "worker": worker, "task": task, "partition": partition
        }));
    }

    pub fn stored(&mut self, partition: usize, batches: &[RecordBatch], blocks: usize) {
        if !self.enabled {
            return;
        }
        let duration_ms = self.partition_started.elapsed().as_secs_f64() * 1000.0;
        let mut rows = 0;
        let mut batch_rows = Vec::new();
        for batch in batches {
            rows += batch.num_rows();
            batch_rows.push(batch.num_rows());
        }
        let mut schema = Vec::new();
        if let Some(batch) = batches.first() {
            for field in batch.schema().fields() {
                schema.push(json!({"name": field.name(), "type": field.data_type().to_string()}));
            }
        }
        self.event(json!({
            "kind": "stored", "stage": 0, "partition": partition,
            "rows": rows, "batch_rows": batch_rows, "schema": schema,
            "duration_ms": duration_ms, "store_blocks": blocks,
            "memory": memory_snapshot(batches),
        }));
    }

    pub fn collected(&mut self, partition: usize, batches: &[RecordBatch]) {
        if self.enabled {
            self.event(json!({
                "kind": "collected", "stage": 0, "partition": partition,
                "rows": batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                "memory": memory_snapshot(batches),
            }));
        }
    }

    pub fn transferred(&mut self, partition: usize, blocks: usize, batches: &[RecordBatch]) {
        if !self.enabled {
            return;
        }
        self.event(json!({
            "kind": "transferred", "stage": 0, "partition": partition,
            "store_blocks": blocks,
            "memory": memory_snapshot(batches),
        }));
    }

    pub fn finish(&mut self, error: Option<String>) {
        self.report["duration_ms"] = json!(self.started.elapsed().as_secs_f64() * 1000.0);
        self.report["status"] = json!(if error.is_some() {
            "failed"
        } else {
            "completed"
        });
        self.report["error"] = json!(error);
        self.event(json!({"kind": if error.is_some() { "failed" } else { "completed" }}));
    }

    pub fn write_report(&self) -> anyhow::Result<Option<PathBuf>> {
        if !self.enabled {
            return Ok(None);
        }
        let directory = PathBuf::from("results/monitor");
        std::fs::create_dir_all(&directory)?;
        let path = directory.join("index.html");
        // Escape HTML-sensitive characters even inside a JSON script element.
        let payload = serde_json::to_string(&self.report)?
            .replace('&', "\\u0026")
            .replace('<', "\\u003c")
            .replace('>', "\\u003e");
        let html = include_str!("../../monitor/report.html").replace("__REPORT_JSON__", &payload);
        let temporary = directory.join("index.html.tmp");
        std::fs::write(&temporary, html)?;
        std::fs::rename(temporary, &path)?;
        Ok(Some(path))
    }

    fn event(&mut self, mut event: Value) {
        if self.enabled {
            event["elapsed_ms"] = json!(self.started.elapsed().as_secs_f64() * 1000.0);
            self.report["duration_ms"] = event["elapsed_ms"].clone();
            self.report["events"].as_array_mut().unwrap().push(event);
            // The local server reads atomic metadata snapshots, never Arrow buffers.
            if self.report["run_id"].is_string()
                && let Err(error) = self.write_snapshot()
            {
                eprintln!("Live monitor snapshot failed: {error:#}");
            }
        }
    }

    fn write_snapshot(&self) -> anyhow::Result<()> {
        let directory = PathBuf::from("results/monitor");
        std::fs::create_dir_all(&directory)?;
        let temporary = directory.join("state.json.tmp");
        std::fs::write(&temporary, serde_json::to_vec(&self.report)?)?;
        std::fs::rename(temporary, directory.join("state.json"))?;
        Ok(())
    }
}

// Record address strings while borrowed values are alive; never dereference them later.
// Sample only the first batch, but estimate Arrow array size across all result batches.
fn memory_snapshot(batches: &[RecordBatch]) -> Value {
    let array_bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
    let sample = batches.first().map(|batch| {
        let columns: Vec<Value> = batch.columns().iter().enumerate().map(|(index, array)| {
            let data = array.to_data();
            let buffers: Vec<Value> = data.buffers().iter().enumerate().map(|(index, buffer)| {
                json!({"index": index, "address": format!("{:p}", buffer.as_ptr()), "len": buffer.len()})
            }).collect();
            json!({
                "name": batch.schema().field(index).name(),
                "type": array.data_type().to_string(),
                    "array_address": format!("{:p}", Arc::as_ptr(array) as *const ()),
                "offset": data.offset(),
                "buffers": buffers,
            })
        }).collect();
        json!({"batch_address": format!("{batch:p}"), "rows": batch.num_rows(), "columns": columns})
    });
    json!({"array_bytes": array_bytes, "sample": sample})
}

fn plan_tree(plan: &dyn ExecutionPlan) -> Value {
    let mut children = Vec::new();
    for child in plan.children() {
        children.push(plan_tree(child.as_ref()));
    }
    json!({
        "name": plan.name(),
        "partitions": plan.properties().output_partitioning().partition_count(),
        "children": children,
    })
}
