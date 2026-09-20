//! `[F]` Optional OCC lab / 可选乐观并发控制实验.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: Optional.
//! Read/write sets + current versions -> validation and commit/rejection.
//! 先声明隔离保证，再以事务历史检验；检测冲突不自动证明可串行化。
//!
//! TODO(optional): describe read/validation/write phases and commit ordering.
//! TODO(optional): test two writers using the same old version and a write-skew counterexample.
