//! `[B]` Stage description frame / 阶段依赖骨架. Milestone: M5.
//!
//! Input: a supported explicit recipe. Output: immutable dependency descriptions.
//! Coordinator owns runtime readiness; blocks/exchange own published data.
//! 阶段描述依赖；运行时是否就绪由 coordinator 根据已发布输入判断。
//! TODO(M5): validate missing dependencies/cycles and define output boundaries.
//! TODO(M5): release downstream tasks only after required outputs are published.

/// Unvalidated draft description; no DAG planner or readiness logic yet.
#[derive(Debug)]
pub struct StageSpec {
    pub stage_id: usize,
    pub depends_on: Vec<usize>,
}
