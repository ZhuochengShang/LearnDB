//! `[F]` Optional SST lab / 可选有序文件实验.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: Optional.
//! Sorted records -> immutable table file -> point/scan reads.
//! 文件格式、发布和恢复规则需要单独设计；compaction 是后续扩展。
//!
//! TODO(optional): define encoding, lookup and atomic file publication assumptions.
//! TODO(optional): verify empty/update/delete fixtures before optional compaction or Bloom filters.
