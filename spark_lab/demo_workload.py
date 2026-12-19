"""A small Spark workload that exercises each LearnDB milestone, with event logging on.

Provenance: assistant-written lab harness (Dec 2026).

    python spark_lab/demo_workload.py                 # writes results/spark_eventlogs/<app-id>
    python spark_lab/spark_dashboard.py results/spark_eventlogs/<app-id>

Each job has a description ("M2 scan", "M5 shuffle join", ...) so the dashboard
can tie Spark jobs, stages and tasks back to the code that started them.
"""
import os
from pyspark import TaskContext
from pyspark.sql import SparkSession, functions as F

LOG_DIR = os.path.abspath("results/spark_eventlogs")
os.makedirs(LOG_DIR, exist_ok=True)

spark = (SparkSession.builder.master("local[4,4]")          # 4 cores, up to 4 attempts per task
         .appName("learndb_spark_lab")
         .config("spark.driver.memory", "1g")
         .config("spark.memory.fraction", "0.05")             # tiny execution memory -> spill in M4
         .config("spark.eventLog.enabled", "true")
         .config("spark.eventLog.dir", "file://" + LOG_DIR)
         .config("spark.eventLog.compress", "false")
         .config("spark.eventLog.rolling.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
sc = spark.sparkContext
sc.setLogLevel("ERROR")
orders = spark.read.parquet("data/tpch/orders.parquet")
lineitem = spark.read.parquet("data/tpch/lineitem.parquet")

# M2: scan splits. 1 MB splits over a file with few row groups -> many empty tasks.
sc.setJobDescription("M2 scan: count orders with 1 MB splits")
spark.conf.set("spark.sql.files.maxPartitionBytes", str(1 << 20))
orders.filter(F.col("o_totalprice") > 1000).count()
spark.conf.unset("spark.sql.files.maxPartitionBytes")

# M5: shuffle join + aggregation (broadcast disabled so both sides are shuffled).
sc.setJobDescription("M5 shuffle join + group by")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.shuffle.partitions", "8")
(lineitem.join(orders, lineitem.l_orderkey == orders.o_orderkey)
         .groupBy("o_orderstatus").agg(F.sum("l_extendedprice")).collect())

# M7: skewed key, AQE off so the skew is visible.
#   a) GROUP BY: map-side partial aggregation collapses the hot key before the shuffle,
#      so the reduce tasks stay even. Compare with b).
#   b) REPARTITION by the same key: every row is shuffled, so one reduce task gets the hot key.
spark.conf.set("spark.sql.adaptive.enabled", "false")
skewed = lineitem.withColumn(
    "k", F.when(F.col("l_linenumber") <= 2, F.lit(0)).otherwise(F.col("l_orderkey") % 64))
sc.setJobDescription("M7a skewed group by (partial agg hides skew)")
skewed.groupBy("k").agg(F.count("*"), F.avg("l_quantity")).collect()
sc.setJobDescription("M7b repartition by skewed key (AQE off)")
(skewed.repartition(8, "k").select(F.spark_partition_id().alias("p"))
       .groupBy("p").count().collect())
spark.conf.set("spark.sql.adaptive.enabled", "true")

# M4: global sort of wide rows with tiny execution memory -> spill.
sc.setJobDescription("M4 sort with small memory (spill)")
spark.conf.set("spark.sql.shuffle.partitions", "4")
# (A sort feeding an aggregate is removed by the optimizer, so write to the no-op sink instead.)
lineitem.orderBy("l_comment").write.mode("overwrite").format("noop").save()

# M6: fail the first attempt of one task; Spark retries it.
sc.setJobDescription("M6 retry: first attempt of partition 1 fails")
def flaky(it):
    ctx = TaskContext.get()
    rows = list(it)
    if ctx.partitionId() == 1 and ctx.attemptNumber() == 0:
        raise RuntimeError("injected failure (M6 lab)")
    return [len(rows)]
orders.select("o_orderkey").repartition(4).rdd.mapPartitions(flaky).collect()

print("app id:", sc.applicationId)
print("event log:", os.path.join(LOG_DIR, sc.applicationId))
spark.stop()
