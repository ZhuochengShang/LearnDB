//! `[B/C]` Execution control and data path / 执行控制与数据面.
//!
//! Frame only. The working Join pool remains in `examples/current.rs`.
//! B: coordinator, scheduler, task, stage. C: worker and result consumption.
//! 先跟踪现有调度循环，再逐项将理解过的职责迁入这些模块。

pub mod coordinator;
pub mod result;
pub mod scheduler;
pub mod stage;
pub mod task;
pub mod worker;
