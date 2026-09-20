//! `[D]` Memory budget frame / 内存预算骨架. Milestone: M4.
//!
//! Input: reservation requests/releases. Output: grant, rejection or pressure.
//! Owns the ledger for a declared scope; it need not own the data buffers.
//! 明确计费范围；Arrow 估计字节、共享 buffer 和进程 RSS 不是同一个量。
//! TODO(M4): choose accounting scope and enforce reserved <= budget.
//! TODO(M4): connect allocation/admission with rejection and spill policy.
//! TODO(M4): keep LearnDB reservations distinct from DataFusion's operator pool.

/// Configuration only; setting this value does not enforce any memory limit.
#[derive(Debug, Clone, Copy)]
pub struct MemoryBudget {
    pub limit_bytes: usize,
}
