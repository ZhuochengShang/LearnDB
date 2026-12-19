"""M6 Spark lab: task retry, and why retries can duplicate side effects.

Provenance: assistant-written lab harness (Dec 2026). The learner runs it,
writes predictions first, and writes the explanation in notes/.

Run from the LearnDB root (Spark 4 via `pip install pyspark`):
    python spark_lab/m6_retry.py            # local[4,4]: 4 cores, up to 4 attempts per task
    python spark_lab/m6_retry.py --no-retry # local[4]: local mode allows only 1 attempt

What it shows
1. Baseline: count orders by status, no failures.
2. Fail attempt 0 of one partition: Spark reruns that task; the result is identical.
3. Side effects:
   - a per-attempt "log file" written by the task exists for BOTH attempts:
     Spark cannot undo what a failed attempt did outside Spark
   - accumulator updates from the FAILED attempt are discarded (Spark only
     merges updates from successful task attempts)
4. But a successful task that is recomputed (here: a second action on an
   uncached RDD) adds to the accumulator again -> double counting.
   Spark guarantees exactly-once accumulator updates only inside actions.
"""
import argparse, glob, json, os, shutil, sys, tempfile, time

from pyspark import TaskContext
from pyspark.sql import SparkSession

ap = argparse.ArgumentParser()
ap.add_argument("--no-retry", action="store_true")
ap.add_argument("--fail-partition", type=int, default=None,
                help="default: first non-empty partition")
ap.add_argument("--data", default="data/tpch/orders.parquet")
args = ap.parse_args()

master = "local[4]" if args.no_retry else "local[4,4]"
spark = (SparkSession.builder.master(master).appName("m6_retry")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.files.maxPartitionBytes", str(1024 * 1024))  # ~1 MB -> several partitions
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext

rdd = spark.read.parquet(args.data).select("o_orderstatus").rdd
n_parts = rdd.getNumPartitions()
sizes = rdd.mapPartitionsWithIndex(lambda i, it: [(i, sum(1 for _ in it))]).collect()
FAIL = args.fail_partition if args.fail_partition is not None else next(i for i, n in sizes if n > 0)
print(f"master={master}  partitions={n_parts}  rows per partition={[n for _, n in sizes]}")
print(f"(many partitions can be empty: the scan splits by byte range, but rows live in Parquet row groups)")
print(f"failing partition={FAIL}")

# 1. Baseline
t = time.time()
baseline = dict(rdd.map(lambda r: (r[0], 1)).reduceByKey(lambda a, b: a + b).collect())
total = sum(baseline.values())
print(f"\n[1] baseline: {dict(sorted(baseline.items()))}  total={total}  ({time.time()-t:.2f}s)")

# 2 + 3. Fail the first attempt of one partition
log_dir = tempfile.mkdtemp(prefix="m6_attempts_")
rows_seen = sc.accumulator(0)

def flaky(rows):
    ctx = TaskContext.get()
    pid, attempt = ctx.partitionId(), ctx.attemptNumber()
    n = 0
    for r in rows:
        rows_seen.add(1)              # side effect 1: accumulator inside a transformation
        n += 1
        yield (r[0], 1)
    with open(os.path.join(log_dir, f"p{pid}_a{attempt}.json"), "w") as f:
        json.dump({"partition": pid, "attempt": attempt, "rows": n}, f)   # side effect 2
    if pid == FAIL and attempt == 0:
        raise RuntimeError(f"injected failure: partition {pid} attempt {attempt}")

t = time.time()
try:
    result = dict(rdd.mapPartitions(flaky).reduceByKey(lambda a, b: a + b).collect())
except Exception as e:
    print(f"\n[2] job FAILED: {str(e).splitlines()[0][:160]}")
    print("    local[N] gives each task 1 attempt; local[N,F] or a cluster gives retries.")
    spark.stop(); sys.exit(0)

print(f"\n[2] with injected failure: {dict(sorted(result.items()))}  total={sum(result.values())}"
      f"  ({time.time()-t:.2f}s)  same as baseline: {result == baseline}")

logs = sorted((json.load(open(p)) for p in glob.glob(os.path.join(log_dir, "*.json"))),
              key=lambda d: (d["partition"], d["attempt"]))
print(f"\n[3] side effects")
print(f"    accumulator rows_seen = {rows_seen.value}  (real rows {total}, extra {rows_seen.value - total})")
print(f"    attempt log files = {len(logs)} for {n_parts} partitions")
for d in logs:
    if d["partition"] == FAIL:
        print(f"      partition {d['partition']} attempt {d['attempt']}: {d['rows']} rows")

# 4. Recomputation of a SUCCESSFUL task double-counts the accumulator
acc = sc.accumulator(0)
def count_rows(r):
    acc.add(1)
    return r
mapped = rdd.map(count_rows)          # not cached
mapped.count(); first = acc.value
mapped.count(); second = acc.value     # lineage recomputes every partition
print(f"\n[4] accumulator in a transformation, two actions on an uncached RDD:")
print(f"    after action 1: {first}   after action 2: {second}   (rows {total})")
shutil.rmtree(log_dir)
spark.stop()
