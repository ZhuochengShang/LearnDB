//! `[C]` Batch channel frame / 批次通道骨架. Milestone: M3.
//!
//! Input: worker batches. Output: bounded delivery to a sink or exchange consumer.
//! Producers/consumers own channel endpoints; sending transfers the batch handle.
//! 先完成 examples/11_batch_channel.rs；容量限制消息数，字节预算属于 memory。
//! TODO(M3): integrate the capacity-bounded channel after the isolated exercise.
//! TODO(M3): drain concurrently; handle receiver shutdown and all sender lifetimes.

use datafusion::arrow::record_batch::RecordBatch;

use crate::execution::task::TaskAttempt;

/// Draft integration message. Exercise 11 can send plain RecordBatch first.
/// Sequence is zero-based within one attempt; validation remains to be built.
#[derive(Debug)]
pub struct BatchEnvelope {
    pub attempt: TaskAttempt,
    pub sequence: usize,
    pub batch: RecordBatch,
}
