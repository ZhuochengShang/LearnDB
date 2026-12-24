# trace.json 和 LearnDB dashboard

Provenance: the dashboard page and the sample file are assistant-written (Dec 2026). The engine code that writes `trace.json` is the learner's work.

引擎每跑一次查询写一个 `trace.json`，`monitor/dashboard.html` 只读这个文件。缺少的字段会显示“还没有数据”，所以可以每周只加一个字段。

## 打开

```sh
open monitor/dashboard.html          # 先看示例，再用“打开我的 trace.json”
```

想在每次运行后自动刷新（每 2 秒读一次），在仓库根目录：

```sh
python3 -m http.server 8080 --bind 127.0.0.1
# 浏览器打开 http://127.0.0.1:8080/monitor/dashboard.html?trace=../results/trace.json
```

## 字段和顺序

| 字段 | 点亮哪一格 | 什么时候写 | 写在哪里 |
|---|---|---|---|
| `sql`, `plan`, `statistics.estimates` | SQL、执行计划、统计信息 | 第 2 周 | `src/observability/metrics.rs` |
| `tasks` | Tasks | 第 2 周 | `src/observability/events.rs` |
| `result` | 结果 | 第 2 周 | `src/execution/result.rs` |
| `memory` | 内存 | 第 3 周 | `src/memory/budget.rs` |
| `stages` | Tasks 里的 Stage DAG | 第 4 周 | `src/execution/stage.rs` |
| `histograms`, `join_candidates` | 直方图、Join 顺序 | 第 7 周 | `src/query/planning.rs` |
| `pods` | Kubernetes | 三月 | `kubectl get pods -o json` |
| `events` | 时间轴上的“下一件事” | 可选 | 任意 |

规则：

- 所有时间都是从查询开始算起的微秒，字段名以 `_us` 结尾。
- `plan` 的根节点 `parent` 是 `null`。没有估算值时写 `null`，不要写 0。
- `tasks.status` 是 `accepted` 才算完成。`lost` 会画成虚线。
- 日期列的 `histograms.bounds` 是从 1970-01-01 起的天数，并写 `"type": "date"`。
- 每个字段的完整写法见 `monitor/sample_trace.json`，页面每一格下面也有一小段例子。

## 示例里哪些是实测

`monitor/sample_trace.json` 用 TPC-H Q3、SF0.1、4 个 partition。`plan`、`statistics`、`histograms`、`join_candidates`、`result` 来自 DataFusion 55.0.0 和 DuckDB 的实测。`tasks`、`stages`、`memory`、`pods`、`events` 是模拟的，不能当作 LearnDB 的测量结果。
