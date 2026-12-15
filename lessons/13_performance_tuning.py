# Databricks notebook source
# =============================================================================
# LESSON 13 — Performance tuning: making Spark fast (and cheap)
# =============================================================================
#
# Our retail data is tiny — everything is fast. Real tables have billions of
# rows, and then the SAME query can take 10 seconds or 2 hours. This lesson
# generates a 20-million-row table and teaches the habits that matter:
#
#   1. READ THE PLAN     explain(): find shuffles and the join strategy
#   2. READ LESS         column pruning, predicate pushdown, data skipping
#   3. FIX THE FILES     small files → OPTIMIZE; layout → liquid clustering
#   4. SHUFFLE LESS      broadcast joins; let AQE tune partitions
#   5. HANDLE SKEW       one huge key = one slow task
#   6. MEASURE           the Query Profile, not your feelings
#
# ⚠️ Timings on shared/serverless compute are NOISY. Compare the numbers the
#    Query Profile shows (files read, bytes read, rows), not just seconds.
#    Under any cell's output: "See performance" → open the query profile.
#
# Databricks only (serverless is fine). Takes ~5-10 minutes. Clean up at the end.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup and a timer
# -----------------------------------------------------------------------------
import os, time
from pyspark.sql import functions as F

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    raise SystemExit("Lesson 13 runs in Databricks only.")
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = spark.sql("SELECT current_schema()").first()[0]
FQ = f"{CATALOG}.{SCHEMA}"

def timed(label, df):
    """Run df fully and print how long it took. Returns the collected rows."""
    t = time.time()
    rows = df.collect()
    print(f"⏱  {label}: {time.time() - t:.1f}s  ({len(rows)} rows)")
    return rows

def num_files(table):
    d = spark.sql(f"DESCRIBE DETAIL {table}").first()
    return f"{d.numFiles} files, {d.sizeInBytes / 1e6:.0f} MB"

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Generate a big, realistic, SKEWED orders table
# -----------------------------------------------------------------------------
# 20M orders, 100k customers. One "marketplace" customer C000001 places 30%
# of all orders — real data is often like this (a bot, a big reseller, NULLs).
#
# We write it badly ON PURPOSE: 800 small files (repartition(800)). Streaming
# jobs and frequent small appends create exactly this in real life.

N = 20_000_000
orders = (spark.range(N)
    .withColumn("customer_id",
        F.when(F.rand(seed=1) < 0.30, F.lit("C000001"))
         .otherwise(F.format_string("C%06d", (F.rand(seed=2) * 100_000).cast("int") + 2)))
    .withColumn("order_date", F.date_add(F.lit("2025-01-01"), (F.rand(seed=3) * 365).cast("int")))
    .withColumn("category", F.element_at(F.array(*[F.lit(c) for c in
                ["Apparel", "Accessories", "Electronics", "Shoes", "Home"]]),
                (F.rand(seed=4) * 5).cast("int") + 1))
    .withColumn("amount", F.round(F.rand(seed=5) * 500 + 5, 2))
    .withColumnRenamed("id", "order_id"))

orders.repartition(800).write.mode("overwrite").saveAsTable(f"{FQ}.l13_orders")

customers = (spark.range(2, 100_002)
    .withColumn("customer_id", F.format_string("C%06d", "id"))
    .withColumn("tier", F.element_at(F.array(F.lit("Bronze"), F.lit("Silver"), F.lit("Gold"), F.lit("Platinum")),
                                     (F.col("id") % 4).cast("int") + 1))
    .drop("id")
    .unionByName(spark.createDataFrame([("C000001", "Platinum")], "customer_id STRING, tier STRING")))
customers.write.mode("overwrite").saveAsTable(f"{FQ}.l13_customers")

print("l13_orders   :", num_files(f"{FQ}.l13_orders"))
print("l13_customers:", num_files(f"{FQ}.l13_customers"))

# COMMAND ----------

# =============================================================================
# 1. READ THE PLAN
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 3 — explain(): what will Spark actually do?
# -----------------------------------------------------------------------------
o = spark.table(f"{FQ}.l13_orders")
c = spark.table(f"{FQ}.l13_customers")

revenue_by_tier = (o.join(c, "customer_id")
                    .groupBy("tier").agg(F.sum("amount").alias("revenue")))
revenue_by_tier.explain("formatted")

# Look for these words in the plan (read it bottom-up — data flows upward):
#   Scan ...               reading a table. Which COLUMNS? (ReadSchema)
#   Exchange               a SHUFFLE: data moves across the network. Expensive.
#   BroadcastHashJoin      small side copied to every worker. No shuffle of the big side. 🙂
#   SortMergeJoin          BOTH sides shuffled and sorted. Fine for big+big. 🙁 for big+small
#   HashAggregate (twice)  partial aggregate BEFORE the shuffle, final after
#   AdaptiveSparkPlan      AQE may change the plan WHILE it runs (Cell 9)
#
# PREDICT: 100k customers (~2 MB) — will Spark broadcast them on its own?

# COMMAND ----------

# =============================================================================
# 2. READ LESS
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 4 — Column pruning and predicate pushdown
# -----------------------------------------------------------------------------
# Delta/Parquet are COLUMNAR: selecting 2 of 5 columns reads ~2/5 of the bytes.
# Filters are PUSHED DOWN to the scan: files whose min/max stats can't match
# are skipped without being opened ("data skipping").

few_cols = (o.filter(F.col("order_date") == "2025-06-15")
             .select("order_id", "amount"))
few_cols.explain()
# Find in the Scan line: ReadSchema (only the columns you need) and
# PushedFilters / DataFilters (order_date = 2025-06-15).

timed("one day, 2 columns", few_cols.agg(F.sum("amount")))

# Then open "See performance" → the query profile → the scan node:
# compare "files read" vs "files pruned". With 800 RANDOMLY written files,
# every file contains every date → almost nothing is pruned. Cell 6 fixes that.
#
# Habit: never `SELECT *` in pipelines; select the columns you need, filter early.

# COMMAND ----------

# =============================================================================
# 3. FIX THE FILES
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 5 — The small-files problem and OPTIMIZE
# -----------------------------------------------------------------------------
# Every file costs: open it, read its footer, schedule a task. 800 small files
# = lots of overhead for little data. OPTIMIZE compacts them (~1 GB target).

query = o.groupBy("category").agg(F.sum("amount"))
timed("aggregate, 800 small files", query)

print("before:", num_files(f"{FQ}.l13_orders"))
display(spark.sql(f"OPTIMIZE {FQ}.l13_orders"))
print("after: ", num_files(f"{FQ}.l13_orders"))

timed("aggregate, compacted files", spark.table(f"{FQ}.l13_orders").groupBy("category").agg(F.sum("amount")))

# OPTIMIZE rewrites files but the OLD files stay (time travel, Lesson 06)
# until VACUUM removes them. Many workspaces run both automatically
# ("predictive optimization") — check: DESCRIBE TABLE EXTENDED → properties.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Liquid clustering: put similar rows in the same files
# -----------------------------------------------------------------------------
# Data skipping only works if each file covers a NARROW range of values. If
# you often filter by customer_id, cluster by it: rows for the same customer
# end up together, and a filter reads a handful of files instead of all.

spark.sql(f"""
    CREATE OR REPLACE TABLE {FQ}.l13_orders_clustered
    CLUSTER BY (customer_id)
    AS SELECT * FROM {FQ}.l13_orders
""")
spark.sql(f"OPTIMIZE {FQ}.l13_orders_clustered")       # clusters the data
print("clustered:", num_files(f"{FQ}.l13_orders_clustered"))

one_customer = "C050000"
timed("one customer, unclustered", spark.table(f"{FQ}.l13_orders").filter(F.col("customer_id") == one_customer))
timed("one customer, clustered  ", spark.table(f"{FQ}.l13_orders_clustered").filter(F.col("customer_id") == one_customer))

# Compare FILES READ for both in the query profile — that's the real win.
#
# Choosing a layout:
#   Liquid clustering  the default for new tables. Change keys any time
#                      (ALTER TABLE ... CLUSTER BY (...)), up to 4 keys.
#                      CLUSTER BY AUTO lets Databricks pick from your queries.
#   Partitioning       PARTITIONED BY (date) — old approach; only for very large
#                      tables with a low-cardinality key. Partitioning by
#                      customer_id would create 100k tiny folders: a disaster.
#   ZORDER             older version of clustering (OPTIMIZE ... ZORDER BY);
#                      you'll see it in existing code.

# COMMAND ----------

# =============================================================================
# 4. SHUFFLE LESS
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 7 — Broadcast joins (Lesson 03, now with a reason to care)
# -----------------------------------------------------------------------------
# Join 20M orders to 100k customers:
#   SortMergeJoin   shuffle 20M rows + 100k rows by customer_id, sort, merge
#   Broadcast       send the 100k rows to every worker, no shuffle of orders
#
# Spark broadcasts automatically below a size threshold (and AQE can switch
# to broadcast at runtime). The hint forces it when YOU know it's small:

hinted = o.join(F.broadcast(c), "customer_id").groupBy("tier").agg(F.sum("amount"))
hinted.explain()           # look for BroadcastHashJoin
timed("join + aggregate, broadcast hint", hinted)

# Never broadcast something big: it's copied to every worker's memory →
# out-of-memory errors. Broadcast = small side fits comfortably (MBs, not GBs).

# COMMAND ----------

# =============================================================================
# 5. HANDLE SKEW
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 8 — See the skew
# -----------------------------------------------------------------------------
# A shuffle sends all rows with the same key to the SAME task. C000001 has 30%
# of the rows → one task does 30% of the work while 199 others wait.

display(o.groupBy("customer_id").count().orderBy(F.desc("count")).limit(5))

sizes = (o.repartition(200, "customer_id")              # a shuffle by key
          .groupBy(F.spark_partition_id().alias("partition")).count())
stats = sizes.agg(F.max("count").alias("biggest"), F.avg("count").alias("average")).first()
print(f"biggest partition: {stats.biggest:,} rows | average: {stats.average:,.0f} "
      f"→ {stats.biggest / stats.average:.0f}x the average")

# In the Spark UI / query profile this shows as ONE task running much
# longer than the rest ("stragglers"). That's the signature of skew.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 9 — What helps with skew
# -----------------------------------------------------------------------------
# 1) AQE (Adaptive Query Execution) — ON by default. At runtime it:
#      * coalesces tiny shuffle partitions into bigger ones
#      * splits skewed partitions in SORT-MERGE JOINS automatically
#      * switches to broadcast when a side turns out small
#    So for joins, first just check AQE handled it (query profile).
try:
    print("AQE enabled:", spark.conf.get("spark.sql.adaptive.enabled"))
except Exception:
    print("AQE: managed by the platform (serverless hides this setting; it's on)")

# 2) Aggregations like sum/count are mostly FINE: Spark pre-aggregates on
#    each worker BEFORE the shuffle (the first HashAggregate in Cell 3), so
#    C000001 arrives as a few partial sums, not 6M rows.
timed("sum per customer (pre-aggregation saves us)", o.groupBy("customer_id").agg(F.sum("amount")).limit(10))

# 3) SALTING — for skew AQE can't fix (windows, collect_list, custom UDFs):
#    split the hot key into N sub-keys, process, then combine.
SALT = 16
salted = (o.withColumn("salt", (F.rand() * SALT).cast("int"))
           .groupBy("customer_id", "salt").agg(F.sum("amount").alias("part"))   # stage 1: spread out
           .groupBy("customer_id").agg(F.sum("part").alias("total")))          # stage 2: combine
timed("sum per customer, salted", salted.limit(10))

# Salting a plain sum is unnecessary (see 2) — it's shown so you know the
# PATTERN. Use it only after the profile proves skew is your bottleneck.

# COMMAND ----------

# =============================================================================
# 6. OTHER HABITS
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 10 — Caching, statistics, and things NOT to do
# -----------------------------------------------------------------------------
# CACHING: df.cache() keeps a DataFrame in memory for reuse.
#   * NOT supported on serverless compute (it manages caching itself).
#   * On classic clusters: only cache what you reuse several times, and
#     df.unpersist() when done. Caching something used once makes it SLOWER.
#   * Pipeline alternative: write the intermediate result to a Delta table.
try:
    c.cache().count()
    print("cache() worked (classic compute). Remember: c.unpersist()")
    c.unpersist()
except Exception as e:
    print("cache() not available here (serverless):", str(e).splitlines()[0])

# STATISTICS help the optimizer choose join strategies:
spark.sql(f"ANALYZE TABLE {FQ}.l13_customers COMPUTE STATISTICS FOR ALL COLUMNS")

# Things that silently kill performance:
#   * .collect() / .toPandas() on big data        → driver out of memory
#   * Python UDFs where a built-in F.function exists (rows leave the JVM)
#   * .count() just to "check" in the middle of a pipeline (an extra full job)
#   * repartition(1) to write "one file"           → one task does everything
#   * many tiny appends without OPTIMIZE           → small files (Cell 5)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 11 — The tuning checklist (use it on real jobs)
# -----------------------------------------------------------------------------
#  1. Measure first: query profile → slowest node. Don't guess.
#  2. Reading too much?   select fewer columns, filter early, cluster the table.
#  3. Too many files?     OPTIMIZE (or predictive optimization).
#  4. Big shuffle?        broadcast the small side; avoid unnecessary
#                         distinct/orderBy/repartition.
#  5. One slow task?      skew → AQE (joins), pre-aggregation, salting.
#  6. Out of memory?      no collect/toPandas on big data; no huge broadcasts.
#  7. Still slow?         Photon (on by default in serverless/SQL), bigger compute —
#                         LAST, because it costs money every run.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CLEANUP — these tables are ~1 GB, drop them
# -----------------------------------------------------------------------------
for t in ["l13_orders", "l13_orders_clustered", "l13_customers"]:
    spark.sql(f"DROP TABLE IF EXISTS {FQ}.{t}")
print("dropped")

# COMMAND ----------

# =============================================================================
# EXERCISES (re-run Cell 2 first if you already cleaned up)
# =============================================================================
# E1. In Cell 4, filter by a date RANGE on l13_orders_clustered vs l13_orders.
#     Does clustering by customer_id help a date filter? Why not? What would?
#
# E2. ALTER TABLE l13_orders_clustered CLUSTER BY (order_date, customer_id),
#     OPTIMIZE, and redo E1. What changed?
#
# E3. Remove the broadcast hint in Cell 7 and read the plan. Did Spark (or
#     AQE) broadcast anyway? Where in the profile can you tell?
#
# E4. (Thinking) Why is PARTITIONED BY (customer_id) a bad idea here, but
#     PARTITIONED BY (order_date) acceptable for a 10-TB table?
#
# E5. (Thinking) Your job got 3x slower overnight with no code change. List
#     the first 3 things you'd check, in order.
