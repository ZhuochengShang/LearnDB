//! `[F]` Optional WAL lab / 可选预写日志实验.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: Optional.
//! Write records + durability policy -> replayable log under stated assumptions.
//! 先明确何时确认写入以及崩溃后保证；这不是已实现的 ARIES。
//!
//! TODO(optional): define record framing and append/sync/ack ordering.
//! TODO(optional): inject crashes and distinguish a truncated tail from interior corruption.
