//! `[E]` Measured metrics / 实测指标.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: All milestones, deeper M8.
//! Defined event/timer/counter observations -> clearly scoped measurements.
//! 先定义测量边界；任务派发到观察完成的时间不是 CPU 执行时间。
//!
//! TODO(M1/M8): replace the example observer's shared partition timer before concurrent timing claims.
//! TODO(M4): label estimated Arrow bytes, reserved bytes, and RSS separately.
//! TODO(M8): preserve raw samples and separate instrumented traces from benchmarks.
