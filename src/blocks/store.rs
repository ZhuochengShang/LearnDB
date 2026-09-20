//! `[C]` Block store / 数据块存储与生命周期.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: M3/M5/M6.
//! Block identity + payload/read requests -> owned handles or published references.
//! store 管位置、完整性和读者；coordinator 接受 attempt；memory 管预算。
//!
//! TODO(M3): define insert/read/release and distinguish result consumption from reusable blocks.
//! TODO(M4): couple retained blocks to reservations and spill locations.
//! TODO(M5/M6): add private/published states, pins or leases, accepted-attempt checks and cleanup.
