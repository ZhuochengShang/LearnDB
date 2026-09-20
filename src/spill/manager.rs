//! `[D]` Spill manager / 溢写管理.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: M4.
//! Selected spillable blocks -> temporary file -> verified readback or error.
//! 数据拥有者决定什么可溢写；本模块负责写入、读回和清理，未实现持久化表存储。
//!
//! TODO(M4): define a run-scoped temporary directory and Arrow IPC representation.
//! TODO(M4): verify readback before releasing the in-memory representation/reservation.
//! TODO(M4): propagate write/read/disk-space errors and clean up files on terminal paths.
