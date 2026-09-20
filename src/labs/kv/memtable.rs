//! `[F]` Optional MemTable lab / 可选内存表实验.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: Optional.
//! Key/value operations -> in-memory lookup/flush input.
//! 只研究 KV 生命周期；不自动成为 DataFusion SQL 表。
//!
//! TODO(optional): define key ordering, updates and deletion semantics.
//! TODO(optional): coordinate recovery and flush boundaries with WAL/SST.
