//! `[A]` Query planning / 查询规划.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: M2/M7.
//! SQL + table schemas/options -> logical/physical plan; immutable descriptions.
//! 会话提供表信息，DataFusion 负责分析、优化和算子；此模块尚未提取实现。
//!
//! TODO(M2): expose the existing plan-inspection path without changing query semantics.
//! TODO(M5): describe one supported explicit stage recipe; do not claim arbitrary SQL stage cutting.
//! TODO(M7): inspect statistics and join choices; experiment evaluation lives in optimization/.
