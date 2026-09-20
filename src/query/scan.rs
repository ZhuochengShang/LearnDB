//! `[A]` Scan planning / 扫描工作划分.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: M2.
//! File/row-group metadata + filters/projection -> scan assignments.
//! 描述扫描任务并委托 DataFusion 读取；输入文件数不等于根算子的输出分区数。
//!
//! TODO(M2): trace file -> row group -> scan partition -> root output partition -> task.
//! TODO(M2): record assignments using actual physical-plan/metadata evidence.
//! TODO(M2): distinguish scan splitting, physical file rewriting and shuffle; do not split raw Parquet bytes.
