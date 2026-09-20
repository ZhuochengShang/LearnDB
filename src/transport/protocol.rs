//! `[C]` Process protocol / 进程通信协议.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: M6.
//! Serializable task specs, outcomes, cancellation and block references -> delivery/error.
//! 连接归 transport 管理；重试与发布接受归 coordinator；本地 Arc 不能跨进程传递。
//!
//! TODO(M6): define a versioned TaskSpec for one supported recipe and explicit input locations.
//! TODO(M6): frame bounded messages; add disconnect/deadline/cancellation behavior.
//! TODO(M6): add a worker binary only with a real process lesson; preserve the CLI default binary.
//! TODO(M6): document shared-filesystem assumptions and fence late attempt publication.
