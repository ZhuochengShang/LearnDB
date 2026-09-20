//! `[D]` Reservation lifetime / 内存预留生命周期.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: M4.
//! Acquire/transfer/release requests -> ledger changes within a declared scope.
//! 预留的拥有者负责释放；预算转移不能重复计费，取消和错误也必须收尾。
//!
//! TODO(M4): define a reservation handle before implementing ownership-transfer rules.
//! TODO(M4): account for allocation timing and shared buffers; post-allocation charging is not a peak bound.
//! TODO(M4): balance the ledger after success, rejection, failure and cancellation.
