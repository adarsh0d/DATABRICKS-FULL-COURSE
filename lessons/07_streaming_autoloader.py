# Databricks notebook source
# =============================================================================
# LESSON 07 — Structured Streaming & Auto Loader: process only NEW files
# =============================================================================
#
# So far every job re-read ALL the data every time. Real pipelines receive
# new files all day (orders, clicks, IoT events). Re-reading everything each
# time gets slower and slower, and you'd double-count.
#
# STRUCTURED STREAMING treats a folder as a table that keeps growing.
# Each run processes only the files it hasn't seen, and remembers its
# progress in a CHECKPOINT folder.
#
# AUTO LOADER (format "cloudFiles") is Databricks' supercharged file stream:
# scales to millions of files, infers the schema, and evolves it when new
# columns show up. It's the standard way to ingest files in Databricks.
#
# Part A (Cells 1–6): plain Spark streaming, writing Delta.
# Part B (Cell 7): the Auto Loader version.
# Run it in Databricks: it writes Delta, which isn't installed on your Mac.
#
# Data: lessons/data/AUTOLOADER/auto_loader_demo_files/batch1/2/3*.json
#

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup: a "landing" folder where files arrive
# -----------------------------------------------------------------------------
import os, shutil
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ

if not ON_DATABRICKS:
    spark = (SparkSession.builder.appName("Lesson07-Streaming")
             .master("local[2]")
             .config("spark.sql.shuffle.partitions", "2")   # tiny data -> few partitions
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    WORK = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "lesson07")
    shutil.rmtree(WORK, ignore_errors=True)                 # start fresh every run
else:
    # Detect YOUR catalog/schema instead of hard-coding one (same as Lesson 06).
    CATALOG = spark.sql("SELECT current_catalog()").first()[0]
    SCHEMA = spark.sql("SELECT current_schema()").first()[0]
    if CATALOG == "hive_metastore":
        WORK = "dbfs:/tmp/course/lesson07"                  # no Unity Catalog -> no Volumes
    else:
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.course")
        WORK = f"/Volumes/{CATALOG}/{SCHEMA}/course/lesson07"
    dbutils.fs.rm(WORK, recurse=True)                       # noqa: F821  start fresh
    print("Catalog:", CATALOG, "| Schema:", SCHEMA, "| Working folder:", WORK)

LANDING = f"{WORK}/landing"          # where "new files arrive"
OUTPUT = f"{WORK}/bronze_txns"       # where we write results
CHECKPOINT = f"{WORK}/_checkpoints/bronze_txns"
if not ON_DATABRICKS:
    os.makedirs(LANDING, exist_ok=True)

# The 3 demo files from lessons/data/AUTOLOADER/auto_loader_demo_files, built
# in here so the notebook needs no uploads. batch3 has a NEW column.
BATCHES = {
    "batch1.json": [
        '{"txn_id":1,"event_ts":"2025-09-26T10:00:00Z","store_id":11,"product_id":"P1","qty":2,"amount":500.0}',
        '{"txn_id":2,"event_ts":"2025-09-26T10:00:05Z","store_id":11,"product_id":"P2","qty":1,"amount":200.0}',
        '{"txn_id":3,"event_ts":"2025-09-26T10:00:10Z","store_id":12,"product_id":"P3","qty":1,"amount":150.0}',
    ],
    "batch2.json": [
        '{"txn_id":4,"event_ts":"2025-09-26T10:01:00Z","store_id":11,"product_id":"P1","qty":1,"amount":250.0}',
        '{"txn_id":5,"event_ts":"2025-09-26T10:01:03Z","store_id":12,"product_id":"P4","qty":3,"amount":1200.0}',
        '{"txn_id":6,"event_ts":"2025-09-26T10:01:06Z","store_id":12,"product_id":"P2","qty":2,"amount":400.0}',
    ],
    "batch3_schema_change.json": [
        '{"txn_id":7,"event_ts":"2025-09-26T10:02:10Z","store_id":12,"product_id":"P2","qty":2,"amount":400.0,"payment_method":"CASH"}',
        '{"txn_id":8,"event_ts":"2025-09-26T10:02:20Z","store_id":13,"product_id":"P5","qty":1,"amount":300.0,"payment_method":"UPI"}',
    ],
}

def arrive(filename, folder=LANDING):
    """Simulate a new file landing (in real life, another system drops it)."""
    content = "\n".join(BATCHES[filename]) + "\n"
    if ON_DATABRICKS:
        dbutils.fs.put(f"{folder}/{filename}", content, overwrite=True)   # noqa: F821
    else:
        with open(os.path.join(folder, filename), "w") as f:
            f.write(content)
    print(f"📥 {filename} arrived")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — readStream: same API as read, but it never "finishes"
# -----------------------------------------------------------------------------
# Streaming file sources REQUIRE a schema up front (Spark can't scan files
# that don't exist yet to guess). Auto Loader removes this pain — Part B.

TXN_SCHEMA = """txn_id INT, event_ts TIMESTAMP, store_id INT,
                product_id STRING, qty INT, amount DOUBLE"""

txns = (spark.readStream
        .schema(TXN_SCHEMA)
        .json(LANDING))

print("Is this a streaming DataFrame?", txns.isStreaming)

# Add ingestion metadata — standard practice in a "bronze" (raw) layer:
#   when did we load it, and from which file?
txns = (txns
        .withColumn("ingested_at", F.current_timestamp())
        .withColumn("source_file", F.col("_metadata.file_name")))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — writeStream with a checkpoint + availableNow trigger
# -----------------------------------------------------------------------------
# checkpointLocation : the stream's MEMORY. It records which files were
#                      already processed. Delete it and the stream starts over.
# trigger(availableNow=True) : process everything new, then STOP.
#   This "incremental batch" style is how most Databricks jobs run streams:
#   schedule it hourly, each run picks up only what's new. Cheap and simple.
#   (Without a trigger the stream runs forever, checking for files constantly.)

def run_stream():
    query = (txns.writeStream
             .format("delta")
             .option("checkpointLocation", CHECKPOINT)
             .outputMode("append")
             .trigger(availableNow=True)
             .start(OUTPUT))
    query.awaitTermination()                 # wait until this run finishes
    progress = query.lastProgress
    n = progress["numInputRows"] if progress else 0
    print(f"   stream run processed {n} new rows")

def total_rows():
    return spark.read.format("delta").load(OUTPUT).count()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — Watch it process ONLY new files
# -----------------------------------------------------------------------------
# PREDICT the "processed N new rows" number for each run below.
# (batch1 has 3 rows, batch2 has 3 rows)

arrive("batch1.json")
run_stream()
print("   rows in output table:", total_rows())

print("\nRun again with NO new files:")
run_stream()
print("   rows in output table:", total_rows())

arrive("batch2.json")
run_stream()
print("   rows in output table:", total_rows())

spark.read.format("delta").load(OUTPUT).orderBy("txn_id") \
     .select("txn_id", "store_id", "amount", "source_file").show()

# Delta bonus: every stream run that wrote data is a VERSION.
# PREDICT: how many versions? (3 runs so far, but one of them had 0 new rows)
spark.sql(f"DESCRIBE HISTORY delta.`{OUTPUT}`") \
     .select("version", "operation", "operationMetrics.numOutputRows").show()
# Each run shows up as a STREAMING UPDATE. So you can time-travel to
# "the table before batch2 arrived" (Lesson 06): versionAsOf.

# The second run read 0 rows: the checkpoint remembered batch1.json.
# That's "exactly-once" processing — no duplicates even if you re-run.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — The schema-change problem
# -----------------------------------------------------------------------------
# batch3 has a NEW column: payment_method. Our stream has a fixed schema.
# PREDICT: will payment_method appear in the output?

arrive("batch3_schema_change.json")
run_stream()
print("Output columns:", spark.read.format("delta").load(OUTPUT).columns)
# It's silently DROPPED. The data arrived, and we lost it without an error.
# Auto Loader's schema evolution (Part B) detects this and adds the column.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Streaming aggregations & output modes
# -----------------------------------------------------------------------------
# Output modes decide what gets written each run:
#   append   : only new rows (Cell 3). Works for plain row-by-row streams.
#   complete : the WHOLE result table each time (needed for running totals
#              without a time window)
#   update   : only rows whose values changed
#
# Locally we use the "memory" sink (results kept in an in-memory table —
# handy for learning). Databricks serverless doesn't support it, so there we
# write the totals to a Delta folder instead.

store_totals = (spark.readStream.schema(TXN_SCHEMA).json(LANDING)
                .groupBy("store_id")
                .agg(F.count("*").alias("txns"), F.sum("amount").alias("revenue")))

writer = (store_totals.writeStream
          .outputMode("complete")
          .trigger(availableNow=True))

if ON_DATABRICKS:
    TOTALS = f"{WORK}/store_totals"
    writer.format("delta") \
          .option("checkpointLocation", f"{WORK}/_checkpoints/store_totals") \
          .start(TOTALS).awaitTermination()
    spark.read.format("delta").load(TOTALS).orderBy("store_id").show()
else:
    writer.format("memory").queryName("store_totals").start().awaitTermination()
    spark.sql("SELECT * FROM store_totals ORDER BY store_id").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — PART B: the same pipeline with Auto Loader (Databricks only)
# -----------------------------------------------------------------------------
# Differences from Part A:
#   * format("cloudFiles") + cloudFiles.format = the file type
#   * NO schema needed: it's inferred and saved at schemaLocation
#   * schemaEvolutionMode "addNewColumns": on a new column, the stream stops
#     once with an error, records the new schema, and on restart includes
#     it. (Jobs are set to retry, so in production this is automatic.)
#   * columns it can't parse go to a _rescued_data column instead of vanishing
#   * writes to a Delta TABLE with toTable(...)

if ON_DATABRICKS:
    # Part B gets its OWN landing folder and checkpoint, so you can watch
    # Auto Loader meet the files one round at a time.
    AL_LANDING = f"{WORK}/landing_autoloader"
    AL_CHECKPOINT = f"{WORK}/_checkpoints/autoloader"
    AL_TABLE = f"{CATALOG}.{SCHEMA}.lesson07_bronze_txns"
    spark.sql(f"DROP TABLE IF EXISTS {AL_TABLE}")          # start fresh

    def run_autoloader():
        stream = (spark.readStream
                  .format("cloudFiles")
                  .option("cloudFiles.format", "json")
                  .option("cloudFiles.schemaLocation", AL_CHECKPOINT)
                  .option("cloudFiles.inferColumnTypes", "true")
                  .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
                  .load(AL_LANDING)
                  .withColumn("ingested_at", F.current_timestamp())
                  .withColumn("source_file", F.col("_metadata.file_path")))
        (stream.writeStream
         .option("checkpointLocation", AL_CHECKPOINT)
         .option("mergeSchema", "true")
         .trigger(availableNow=True)
         .toTable(AL_TABLE)
         .awaitTermination())

    # ROUND 1 — batch1 + batch2. No schema given: Auto Loader infers it and
    # saves it under schemaLocation.
    arrive("batch1.json", AL_LANDING)
    arrive("batch2.json", AL_LANDING)
    run_autoloader()
    print("After round 1:")
    spark.table(AL_TABLE).orderBy("txn_id").show()

    # ROUND 2 — batch3 brings a NEW column (payment_method).
    # PREDICT: does the stream silently drop it like Part A did?
    arrive("batch3_schema_change.json", AL_LANDING)
    try:
        run_autoloader()
    except Exception as e:
        # Expected: Auto Loader STOPS on purpose, saves the new schema,
        # and tells you to restart. Nothing is lost.
        print("Stream stopped: new column found ->", str(e).splitlines()[0][:120])
        print("Restarting with the evolved schema...")
        run_autoloader()

    print("After round 2:")
    spark.table(AL_TABLE).orderBy("txn_id").show()
    # payment_method is now a column: NULL for batch1/2, filled for batch3.
    # Compare with Cell 5, where plain streaming silently dropped it.

# Related tool: COPY INTO (pure SQL, idempotent file loading) — fine for
#   simple scheduled loads. Auto Loader is preferred for large/continuous ones.

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Delete the checkpoint folder (lessons/output/lesson07/_checkpoints) and
#     re-run only run_stream(). How many rows does the output have now? Why?
#
# E2. Change Cell 6 to compute revenue per product_id instead of store_id.
#
# E3. Add a filter to the Cell 2 stream so only rows with amount >= 300 are
#     written. Does filtering work the same as on a normal DataFrame?
#
# E4. (Thinking) Why must a streaming file source know its schema in
#     advance, when spark.read.json() can just infer it?
#
# E5. (Thinking) What's the difference between trigger(availableNow=True)
#     and no trigger at all? When would you pick each one?
#
# Next up — Lesson 08: the final project (bronze -> silver -> gold).

# COMMAND ----------

if not ON_DATABRICKS:
    spark.stop()
