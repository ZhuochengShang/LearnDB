//! `[C]` Result consumption frame / 结果接收端骨架. Milestone: M3.
//!
//! Input: final batches and completion information. Output: consumed result/status.
//! A sink owns consumption progress; coordinator reconciles overall success.
//! 结果消费与可复用中间 block 分开；队列关闭不等于查询成功。
//! TODO(M3): define ResultSink and incremental count/display/write behavior.
//! TODO(M3): reconcile expected sequences/counts, empty output, errors and closure.
//! TODO(M6): specify provisional output versus output safe for transparent retry.

/// Vocabulary only; no transition or success validation is implemented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryStatus {
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

/// Draft status record, separate from batches / 状态记录与数据批次分离。
#[derive(Debug)]
pub struct RunReport {
    pub query_id: usize,
    pub status: QueryStatus,
}
