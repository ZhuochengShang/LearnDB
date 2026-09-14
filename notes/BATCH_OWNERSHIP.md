# Batch ownership practice

代码：[00_batch.rs](../examples/00_batch.rs)。运行：`./lab cargo run --locked --offline --example 00_batch`。

## Three choices

```text
Use now and finish -> drop
Use later yourself -> retain
Let someone else use it -> move ownership
```

- 只统计行数、增量 SUM/MIN/MAX，或完成打印/写出后不需要原始数据：每次循环结束自动 drop。显式 `drop(batch)` 可以提前结束拥有关系。
- 后续处理还要读取结果：保留到 Vec 或 MemoryStore，最后一次使用完成后 clear/drop。
- 结果要交给调用者：移动到 QueryResult。移动后由下一位拥有者决定生命周期。

`memory.remove(&key)` 将条目从 HashMap 移除，并把拥有的 Vec 返回。随后 `output.extend(batches)` 将 Batch 值移动到 output；Store 为空不代表数据被释放。

## What the experiment showed

流式版本：每次读取一个 Batch，打印并 drop，不保存历史 Batch。地址可能重复；这与释放后的地址复用相符，但单靠日志不能确定内部机制。

当前保留版本：使用 `retained_batches.push(batch)`，最后 `clear()`。已运行验证：150,000 行、19 batches，Vec length 从 19 变成 0，capacity 保持 32。Capacity 是 Vec 的元素位置容量，不是仍有 32 份 Arrow 数据。

打印的是第 0 列直接数据 buffer 的地址。Int64 每行 8 字节：8192 行对应 65536 可见字节，2544 行对应 20352 字节。不同时间的相同地址不证明相同对象或内容；地址只是观察值，不能在 drop 后解引用。

## What drop does not prove

- drop 释放当前拥有的引用，底层共享 buffer 仍可能有其他拥有者。
- clear 丢弃元素，保留 Vec 自身的容量；drop(Vec) 才结束这个容器的生命周期。
- 分配器可以保留已释放空间供复用，进程 RSS 不一定下降。
- Batch 的 Arrow 大小估算不代表进程 RAM，可能重复计算共享分配。
- 流式消费一个输出 Batch 不代表整个引擎只使用一个 Batch 的内存；扫描缓冲和 Join build 状态有独立生命周期。

## Next: bounded producer / consumer

新增独立练习 `examples/10_backpressure.rs`（待实现），保留 00_batch 的对照实验。

1. 首先传递整数，用容量为 2 的 Tokio mpsc channel 理解 send/recv。
2. 让消费者用异步定时等待模拟慢处理，记录 send 前后事件；不要用阻塞 sleep。
3. 将消息换成 RecordBatch：生产者逐批读，消费者统计并释放。
4. 所有 sender 结束后，消费者读完队列，recv 返回 None，统计结果应为 150,000 行。
5. 再接入 worker pool；限并发数量和限缓冲数据是两个不同控制点。

有界 channel 限制排队消息数量，不是查询总内存预算。队列外还可能有消费者当前 Batch、生产者待发送 Batch 和 DataFusion 内部缓冲。

面试自检：为什么 send 需要 await？谁在等待时拥有 Batch？队列满了生产者如何减速？消费者报错后如何关闭队列并结束生产者？
