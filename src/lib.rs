//! LearnDB component frame / 组件骨架.
//!
//! Working entry points: [`query::run_sql`] and [`labs::count::run`].
//! Other modules contain draft data types and TODOs, not an implemented engine.
//! 其余模块用于定位职责和后续练习；能编译不代表功能已实现。
//!
//! A: interface/planning; B: execution control; C: execution/data movement;
//! D: resources; E: observation/evaluation; F: independent labs.
//! G: examples, workloads, scripts, documentation and evidence outside `src`.
//! Start with `src/README.md`, then M1 in `ROADMAP.md`.

pub mod blocks;
pub mod exchange;
pub mod execution;
pub mod labs;
pub mod memory;
pub mod observability;
pub mod optimization;
pub mod query;
pub mod spill;
pub mod transport;
