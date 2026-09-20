//! `[C]` Shuffle / 按键重新分区.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: M5.
//! Batches + partitioning rule -> destination batches/block references.
//! exchange 管路由，blocks 管生命周期，spill 管临时 I/O；分区编号不是 worker 编号。
//!
//! TODO(M5): define compatible key encoding/hash routing for both sides of a join.
//! TODO(M5): write attempt-private output and expose complete accepted blocks at a barrier.
//! TODO(M5): verify duplicates, NULLs, empty destinations and partition-count changes.
