//! `[B/C]` Draft work identity / 任务与尝试身份草案. Milestones: M1, M5, M6.
//!
//! Descriptors are shared by coordinator, worker and exchange code.
//! Mutable execution/acceptance state belongs to the coordinator.
//! 类型只描述身份；它们本身不会运行任务，也不提供重试去重。
//! TODO(M1/M2): attach a local plan/input specification when extracting the pool.
//! TODO(M6): define a serializable work specification and acceptance rules.

/// One logical partition task / 一个逻辑分区任务。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskKey {
    pub query_id: usize,
    pub stage_id: usize,
    pub partition_id: usize,
}

/// One execution number, scoped to its logical task / 任务内的一次尝试编号。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AttemptId(pub usize);

/// Identity only; input/plan and mutable status are deliberately separate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TaskAttempt {
    pub task: TaskKey,
    pub attempt: AttemptId,
}
