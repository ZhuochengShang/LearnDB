//! `[B]` Scheduler frame / 调度器骨架. Milestone: M1, revisited in M5/M8.
//!
//! Input: ready tasks and free slots. Output: dispatch assignments.
//! Owns assignment bookkeeping inside the coordinator's runtime.
//! 决定哪个就绪任务使用哪个槽位；算子执行属于 worker。
//! Reference: pending queue, `available_workers`, `running` in `current.rs`.
//!
//! TODO(M1): represent pending/running tasks and reusable slot identities.
//! TODO(M1): choose one ready task; return its slot after observed completion.
//! TODO(M1): establish active tasks <= slots and one dispatch before retries.

use std::{collections::VecDeque, num::NonZeroUsize, collections::HashMap};
use crate::execution::task::TaskKey;

/// Configuration frame; no queue, dispatch or admission behavior yet.
/// 槽位数不是线程数或进程数。
#[derive(Debug)]
pub struct Scheduler {
    pub worker_slots: NonZeroUsize,
    // TODO(M1): introduce queues and assignment state as part of the exercise.
    pub pending: VecDeque<TaskKey>,
    pub free_slots: VecDeque<usize>,
    pub assignments: HashMap<usize, TaskKey>, // assignments，记录每个占用槽位分配了哪个任务。
    //  slot 0 → T0 , slot 1 → T1
}

impl Scheduler {
    pub fn new(
        worker_slots: NonZeroUsize,
        pending: VecDeque<TaskKey>,
    ) -> Self{
       return Scheduler {
            worker_slots: worker_slots,
            pending: pending, // pending tasks
            free_slots: (0..worker_slots.get()).collect(),
            assignments: HashMap::new()
       }
    }
    pub fn next_assignment(&mut self) -> Option<(usize, TaskKey)> {
        // TODO: 判断是否可以分配，再选择任务和槽位。
        // - &mut self：这个方法会修改 scheduler 的队列和记录。
    //   - (usize, TaskKey)：返回“槽位编号 + 任务”这一对数据。
    //   - Option：可能没有可用的分配。
    //   这次先写函数体的第一个判断：
    //   > 如果 pending 为空，或者 free_slots 为空，就返回 None。
        if self.pending.is_empty() || self.free_slots.is_empty() {
        return None;
        }
        // get next task from queue
        let task = self.pending.pop_front().expect("pending is not empty");
        let slot = self.free_slots.pop_front().expect("free slots are not empty");
        // memo the task - work slot pair
        self.assignments.insert(slot, task);
        return Some((slot, task)); // then coordinator can send to worker
    }

    pub fn complete(&mut self, slot: usize, task: TaskKey) -> bool {
        // TODO: 核对分配，再释放槽位。
        if self.assignments.get(&slot) != Some(&task) {
            return false;
        }
        self.assignments.remove(&slot);
        self.free_slots.push_back(slot);
        return true;
    }

    pub fn is_finished(&self) -> bool {
        // TODO: 返回两个条件同时成立的结果。
        return self.assignments.is_empty() && self.pending.is_empty();
    }

}
