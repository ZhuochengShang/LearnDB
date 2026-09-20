//! `[C]` Block identity frame / 中间数据块身份骨架. Milestones: M3, M5, M6.
//!
//! A block identifies reusable intermediate data, not a memory address.
//! Block store owns location/lifetime; coordinator decides accepted attempts.
//! block 身份与内存地址分离；位置、完整性、读者和释放条件由 store 管理。
//! TODO(M3/M5): define schema, row counts, locations and completion metadata.

use crate::execution::task::TaskAttempt;

/// Draft exchange-block identity; not a publication or uniqueness check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BlockId {
    pub producer: TaskAttempt,
    pub destination_partition: usize,
    pub sequence: usize,
}
