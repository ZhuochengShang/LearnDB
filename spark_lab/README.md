# Spark lab: see each LearnDB milestone in real Spark

Provenance: assistant-written harness (Dec 2026). The learner runs each lab,
writes a prediction BEFORE running, and writes the explanation in `notes/`.

## Setup (once)

```sh
python3 -m venv .venv-spark && . .venv-spark/bin/activate
pip install "pyspark==4.0.1" tpchgen-cli      # needs Java 17 or 21
# data, if data/tpch is empty (same row counts as scripts/prepare_tpch_sf01.sql):
tpchgen-cli parquet -s 0.1 --tables=customer,orders,lineitem --output-dir=data/tpch
```

## Labs

| Lab | LearnDB milestone | Spark classes to read | Status |
|---|---|---|---|
| `m6_retry.py` | M6 retry / exactly-once (`examples/14_retry.rs`) | `TaskSetManager.handleFailedTask`, `DAGScheduler` (FetchFailed), `AccumulatorV2` | ready |
| `m4_spill.py` | M4 memory budget + spill | `UnifiedMemoryManager`, `TaskMemoryManager`, `UnsafeExternalSorter` | next |
| `m5_shuffle.py` | M5 stages + shuffle | `ShuffleExchangeExec`, `SortShuffleManager`, `MapOutputTracker` | next |

## m6_retry.py — reference run (container, Spark 4.0.1, SF0.1 orders)

```
partitions=6  rows per partition=[0, 75000, 0, 0, 75000, 0]
[1] baseline: {'F': 72884, 'O': 73267, 'P': 3849}  total=150000
[2] with injected failure: same as baseline: True
[3] accumulator rows_seen = 150000 (extra 0)
    attempt log files = 7 for 6 partitions
      partition 1 attempt 0: 75000 rows
      partition 1 attempt 1: 75000 rows
[4] two actions on an uncached RDD: after action 1: 150000, after action 2: 300000
--no-retry (local[4]): job FAILED on the first task error
```

What to explain in your note (write predictions first):
1. Why is the result identical after a failure? (deterministic recompute from lineage)
2. Why did `--no-retry` fail? (`local[N]` = 1 attempt per task; `local[N,F]` or a cluster gives `spark.task.maxFailures`, default 4)
3. Why are 4 of 6 partitions empty? (scan splits are byte ranges; rows live in 2 Parquet row groups: M2)
4. Why did the failed attempt's accumulator updates NOT count, but the file it wrote still exists?
5. Why does a second action double the accumulator? What does this mean for "exactly once"?
6. Which of these does LearnDB's 14_retry need to handle, and how (task id + attempt id, accept one result)?

## Execution dashboard (spark_dashboard.py)

Turns one Spark event log into a single HTML page: which code line started each job and stage,
a timeline of tasks on each core, where task time went (scheduler, deserialize, CPU, waiting, GC),
histograms of duration / rows / shuffle read per task, a sortable task table, the SQL physical plan,
and plain-language findings (empty splits, skew, spill, GC, failed attempts and retries).

    python spark_lab/demo_workload.py                     # prints the event log path
    python spark_lab/spark_dashboard.py results/spark_eventlogs/<app-id> -o results/spark_dashboard.html
    open results/spark_dashboard.html

For your own jobs: set `spark.eventLog.enabled=true`, `spark.eventLog.compress=false`,
`spark.eventLog.rolling.enabled=false`, and call `sc.setJobDescription("...")` before each action
so the dashboard can label jobs by intent. (Compressed `.zstd` logs work if `pip install zstandard`.)

Questions to answer from the dashboard:
7. M7a and M7b use the same skewed key. Why is only M7b skewed? (Hint: look at stage 15 vs 17 shuffle rows.)
8. In M7b the hot task has 9x the rows but is not 9x slower. What does that say about when skew matters?
9. M4 spills ~50 MB. Which config change removes the spill, and what does the time breakdown look like after?
10. M2 has 4 empty scan tasks. Change maxPartitionBytes and show the histogram before and after.
