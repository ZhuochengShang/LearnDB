//! `[E]` Execution events / 执行事件.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: All milestones.
//! Runtime transitions -> query/task/attempt-scoped trace.
//! 事件是观察结果；dashboard 丢失事件不能决定查询是否成功。
//!
//! TODO(M1/M3): extract typed dispatch/completion/ownership events from the example observer.
//! TODO(M4/M6): describe reservation, spill, attempt and publication events.
//! TODO(M8): bound observer retention and declare instrumentation overhead.
