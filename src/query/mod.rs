//! `[A]` Query/session/planning / 查询会话与规划.
//!
//! `run_sql` is the existing working CLI path. Planning and scan modules are frames.
//! DataFusion continues to supply SQL analysis, optimization, readers and operators.

pub mod planning;
pub mod scan;
pub mod session;

pub use session::run_sql;
