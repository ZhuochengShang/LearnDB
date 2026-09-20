//! M1: scheduler state practice / 调度器状态练习。
//! Run: ./lab cargo run --locked --offline --example scheduler_demo

use std::{collections::VecDeque, num::NonZeroUsize};
use learndb::execution::coordinator::Coordinator;
use learndb::execution::{scheduler::Scheduler, task::TaskKey};

#[tokio::main]
async fn main() {
    // 同一个 query、同一个 stage 中的三个分区任务。
    let t0 = TaskKey {
        query_id: 1,
        stage_id: 0,
        partition_id: 0,
    };
    let t1 = TaskKey {
        query_id: 1,
        stage_id: 0,
        partition_id: 1,
    };
    let t2 = TaskKey {
        query_id: 1,
        stage_id: 0,
        partition_id: 2,
    };

    let pending = VecDeque::from([t0, t1, t2]);
    // 两个逻辑槽位；这里只创建状态，不启动线程或 worker。
    let worker_slots = NonZeroUsize::new(2).unwrap();
    let mut scheduler = Scheduler::new(worker_slots, pending);
    println!("{scheduler:#?}");

    // TODO: 调用 next_assignment，观察 pending、free_slots、assignments 的变化。
    let mut coordinator = Coordinator { query_id: 1 };
    coordinator.run(&mut scheduler).await;
    println!("finished: {}", scheduler.is_finished());
    println!("{scheduler:#?}");
}
