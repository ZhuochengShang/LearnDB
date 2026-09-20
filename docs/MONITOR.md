# Run explorer

这是当前分区练习的可选观察组件：记录真实执行事件，通过本地页面实时查看，也能生成可离线打开、逐步回放的 HTML。它不会改变 SQL 或替换 DataFusion 算子。

## 实时运行

先按 [数据准备](../data/README.md) 生成 Parquet，并完成一次 Cargo 依赖下载，然后在仓库根目录运行：

```sh
./lab monitor --live
```

在浏览器打开 **http://127.0.0.1:8765**，点击 **Run query**。每次点击都会重新执行当前 `examples/current.rs` 中的查询；运行时按钮禁用，避免重复启动。保持终端运行，按 `Ctrl+C` 停止服务及其仍在运行的查询。

如果端口已被占用，可以换一个端口：

```sh
./lab monitor --live --port 8766
```

此时打开 **http://127.0.0.1:8766**。

页面每 100 ms 读取一次真实的执行快照。初次运行可能需要编译，页面显示 `starting`；查询开始后显示 `running`。默认 **Study · manual** 会停在第一个非空 Batch 的收集事件，避免画面一闪而过。查询继续正常执行，Study 暂停的是记录视图，不是 Rust 进程。

页面顶部的 **Worker timeline** 专门显示并发：每一行是一个 worker，每个色块是一个 task，左边表示 dispatch，右边表示 completion。青色表示已完成，橙色表示仍在运行；并发上限由实际 `worker_count` 决定；最初教程设为 2，当前工作文件设为 4。这些区间是调度到观测完成的时间，不是 CPU 执行时间。下面的 **One batch. Three owners** 再单独解释 Batch 从 local、MemoryStore 到 output 的所有权路径。

选中一个分区后，点击 **Next move**，依次看 `Local batches → MemoryStore → Output`；它会跳过其他分区的事件。**Previous move** 返回上一步，**First batch** 返回该分区最初的记录。选择 **Live · latest event** 则持续跟随最新事件。完整时间线放在 **All events and store occupancy** 中，Replay 可选择每步 2 秒、4 秒或 0.65 秒。播放速度不是查询耗时。

**Run log** 查看编译与执行日志；**Last saved report** 打开完成后的离线报告。刷新页面会继续观察当前运行，不会启动新查询。服务使用 Python 3 标准库，只监听本机地址，不需要安装前端依赖。

```text
Browser: Run query
        |
        v
Python local server -> ./lab monitor -> DataFusion execution
        ^                                  |
        |                                  v
GET /api/state <------------------- Atomic metadata snapshots
        |
        v
Plan / partition states / rows / MemoryStore entries
```

实时快照记录在 `results/monitor/state.json`，日志在 `results/monitor/live.log`。快照使用运行 ID 区分新旧查询；上一次的结果不会被当成本次结果。监控服务一次管理一个运行。

## 离线报告

只运行并生成报告，不启动服务：

```sh
./lab monitor
```

等价于：

```sh
./lab cargo run --locked --offline --example current -- --monitor
```

在浏览器打开 `results/monitor/index.html`。macOS 可以使用：

```sh
open results/monitor/index.html
```

每次运行更新这份报告；想保留某次记录，复制 HTML 即可。报告内嵌全部元数据，不需要外部 JavaScript、字体、服务器或网络。单独打开的 HTML 是录制回放；实时查看请使用上面的本地服务地址。

## 怎么读

1. 运行后先观察 `Partition 0 · B0`。三张相连的卡片显示同一个 Batch 在三个检查点的拥有者与对象地址。
2. 点击 Next move，代码行显示实际操作：先 `collect`，再 `insert`，最后 `remove` 与 `extend`。
3. 比较下方的列数组对象地址、数据 Buffer 地址与长度。地址是在相应操作后实际读取的，不是生成的示意编号。
4. Store 接收的是移动后的 Vec；`extend` 将 Batch 值移动到 Output，Batch 对象地址可能改变，但底层 Array 和 Buffer 地址可以保持不变。
5. 查看 Local、Store、Output 的 Arrow 内存估算值。条目从 Store 消失并不意味着 Buffer 被释放，Output 仍然持有结果。
6. 需要全局信息时，展开 **Partition totals, physical plan, and metric definitions**。

仅采样每个非空分区的第一个 Batch 的所有列，分别记录 Batch 对象地址、`Arc` 指向的数组对象地址、ArrayData offset，以及直接数据 Buffer 的地址与可见长度。指针表没有展开 null bitmap 或嵌套子数组。空分区不虚构指针。地址只在当次进程、当时的检查点有意义，进程结束后不可用；所有权标签来自我们在代码中设置的观察点，不是 Rust 编译器自动生成的轨迹。监控代码只保留地址字符串和统计信息，不保留用于延长生命周期的 Arrow 引用。

测量值包括 `Instant` 墙钟时间、行数、Batch 数、schema 和 Store 条目数。时间包含日志与监控开销；一个分区的执行也可能包含共享建表工作。不能把分区耗时当成 Scan、Filter 或 Join 单个算子的耗时。

Store 曲线统计条目数，不代表 RAM 字节。Arrow 大小估算使用 `RecordBatch::get_array_memory_size()` 并按 Batch 求和；共享分配可能被重复统计，这也不是整个进程或执行引擎的内存。Buffer 长度是该 Buffer 可见的数据字节数，不等于分配容量。组件没有采集 RSS、峰值堆内存、分配次数、复制字节、CPU 或 cache misses，也不会推算这些数值。

## 代码入口

- [current.rs](../examples/current.rs)：在计划完成、分区开始、结果入库和转交后记录事件。
- [monitor.rs](../examples/support/monitor.rs)：收集元数据并生成报告。
- [monitor_server.py](../scripts/monitor_server.py)：启动示例并提供实时快照。
- [report.html](../monitor/report.html)：独立页面模板、回放和可视化。

当前仍是顺序运行的 CollectLeft 示例：Stage 0 只是标签；Join 动态过滤和扫描任务窃取保持关闭。这个组件没有增加 Stage 切分、调度器或内存预算。
