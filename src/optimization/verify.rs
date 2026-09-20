//! `[E]` Correctness verification / 正确性验证.
//!
//! Status: frame only / 仅骨架，尚未实现. Milestone: M5/M7/M8.
//! Reference result + candidate result -> explicit acceptance or rejection.
//! 关系结果按带类型的多重集合比较；只有约定 ORDER BY 时才要求顺序。
//!
//! TODO(M5): compare duplicates, NULLs, decimals and empty results with tiny fixtures.
//! TODO(M8): accept performance candidates only after semantic checks pass.
//! TODO(M8): define floating-point tolerances and measurement uncertainty before the trial.
