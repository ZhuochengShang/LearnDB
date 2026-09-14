//! Planned exercise: Bounded channel.
//! // Bounded channel 是一个容量有限的消息队列，用来在异步任务之间传递数据。
//! // 队列满了，生产者的 send(...).await 等待可用空间；消费者取走一个消息后，生产者就能继续。这种让生产速度受 消费速度约束的机制叫背压（backpressure）
//   例如容量为 2：

//   Producer                    Channel                  Consumer
//   生产者                       容量 = 2                  消费者

//   send(B0) ────────────────► [ B0 ][    ]
//   send(B1) ────────────────► [ B0 ][ B1 ]
//   send(B2) ── wait...        [ full    ]
//                                 │
//                                 └── recv(B0) ─────────► Process B0
//                                                         ↓
//                                                       Drop B0
//! TODO: Send integers through a capacity-two channel; observe a slow consumer.
//! This scaffold does not implement the exercise yet.
//!   先在 10_backpressure.rs 用整数练习，暂时不接 DataFusion。你需要认识三个名字：

//   let (tx, mut rx) = tokio::sync::mpsc::channel::<usize>(2);

//   - tx：发送端，用 tx.send(value).await。
//   - rx：接收端，用 rx.recv().await。
//   - 2：最多容纳两个排队消息。

//   mpsc 表示 multiple producers, single consumer：可以有多个发送者、一个接收者。第一个练习先用一个发送者和
//   一个接收者。

//   注意，容量 2 限制的是队列中的消息数，不是整个程序只能有两个数据对象，也不是 2 MB 的内存预算。

use tokio::sync::mpsc;
use tokio::time::{Duration, sleep};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // The queue can hold at most two messages.
    let (tx, mut rx) = mpsc::channel::<usize>(2);

    // Start a producer that sends five numbers.
    let producer = tokio::spawn(async move {
        for value in 0..5 {
            println!("[producer] Trying to send {value}");

            tx.send(value).await?;

            println!("[producer] Sent {value}");
        }

        // tx is automatically dropped when this task returns.
        Ok::<(), anyhow::Error>(())
    });

    // Delay receiving so the producer can fill the queue.
    sleep(Duration::from_secs(1)).await;

    while let Some(value) = rx.recv().await {
        println!("[consumer] Received {value}");

        // Simulate slow processing without blocking the runtime thread.
        sleep(Duration::from_secs(1)).await;

        println!("[consumer] Finished {value}");
        println!("----------------------------------------");
    }

    // Propagate task failure and producer execution errors.
    producer.await??;

    println!("All messages consumed.");
    Ok(())
}
