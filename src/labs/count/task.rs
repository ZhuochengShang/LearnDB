//! `[F]` Working COUNT task types / COUNT 实验的任务类型.
//! A partition is input data; a task is work to perform on that input.

#[derive(Debug)]
pub struct Partition {
    pub id: usize,
    // DataFusion writes a directory containing Parquet files for this partition.
    pub path: String,
}

#[derive(Debug)]
pub struct Task {
    pub stage_id: usize,
    pub task_id: usize,
    pub partition: Partition,
}

#[derive(Debug)]
pub struct TaskResult {
    pub stage_id: usize,
    pub task_id: usize,
    pub partition_id: usize,
    pub row_count: usize,
}
