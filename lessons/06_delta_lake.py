# Databricks notebook source
# =============================================================================
# LESSON 06 — Delta Lake: tables you can UPDATE, DELETE, MERGE and time-travel
# =============================================================================
#
# Parquet files are great for reading, but they are "write once": you can't
# update one row, two jobs writing at once can corrupt a table, and a failed
# job can leave half-written files behind.
#
# DELTA LAKE = Parquet files + a transaction log (_delta_log/ folder).
# That log gives you database-like powers on plain files:
#   * ACID transactions      (a write fully happens, or not at all)
#   * UPDATE / DELETE / MERGE (upserts!)
#   * time travel            (query the table as it was yesterday)
#   * schema enforcement     (bad writes are rejected)
# Every table in Databricks is a Delta table by default.
#
# WHERE TO RUN THIS LESSON
#   * Databricks (recommended): import this file and Run all. It detects your
#     catalog/schema and creates the `course` volume itself (or uses DBFS if
#     your workspace has no Unity Catalog).
#   * Your Mac: needs the `delta-spark` pip package matching your PySpark
#     version. Without it, this script prints instructions and stops.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup (Delta needs extra config locally; Databricks has it built in)
# -----------------------------------------------------------------------------
import os, shutil, importlib.util
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ON_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ

if ON_DATABRICKS:
    # Ask Databricks which catalog/schema this notebook uses, instead of
    # hard-coding one (catalog names differ between workspaces).
    CATALOG = spark.sql("SELECT current_catalog()").first()[0]
    SCHEMA = spark.sql("SELECT current_schema()").first()[0]
    print("Catalog:", CATALOG, "| Schema:", SCHEMA)
    if CATALOG == "hive_metastore":
        BASE = "dbfs:/tmp/course/lesson06"        # no Unity Catalog -> no Volumes
    else:
        spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.course")
        BASE = f"/Volumes/{CATALOG}/{SCHEMA}/course/lesson06"
    print("Writing Delta files to:", BASE)
else:
    if importlib.util.find_spec("delta") is None:
        raise SystemExit(
            "\nDelta Lake isn't installed locally.\n"
            "Easiest: run this lesson in Databricks (Delta is built in).\n"
            "Local option: install a delta-spark release that supports your PySpark "
            "version, ideally in a virtual environment, e.g.\n"
            "   python3 -m venv ~/.venvs/spark && source ~/.venvs/spark/bin/activate\n"
            "   pip install delta-spark   # pulls in a matching pyspark\n"
        )
    from delta import configure_spark_with_delta_pip
    builder = (SparkSession.builder.appName("Lesson06-Delta").master("local[*]")
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog",
                       "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    BASE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "output", "lesson06")
    shutil.rmtree(BASE, ignore_errors=True)       # start fresh every run

from delta.tables import DeltaTable

PATH = f"{BASE}/customers"
TABLE = f"delta.`{PATH}`"      # how SQL refers to a Delta table by its path

def ls(path):
    """List a folder on either platform."""
    if ON_DATABRICKS:
        return [f.name for f in dbutils.fs.ls(path)]   # noqa: F821 (Databricks global)
    return sorted(os.listdir(path))

if ON_DATABRICKS:
    dbutils.fs.rm(BASE, recurse=True)                  # noqa: F821

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Write your first Delta table (version 0)
# -----------------------------------------------------------------------------
# Only one word changes from Parquet:  .format("delta")

customers = spark.createDataFrame([
    (1, "Anita", "Mumbai", "Gold"),
    (2, "John",  "Delhi",  "Silver"),
    (3, "Meera", "Pune",   "Silver"),
    (4, "Dev",   "Delhi",  "Bronze"),
], "id INT, name STRING, city STRING, tier STRING")

customers.write.format("delta").mode("overwrite").save(PATH)
spark.read.format("delta").load(PATH).orderBy("id").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Look inside: it's just Parquet + a log
# -----------------------------------------------------------------------------
# PREDICT: what files will you see?

print("Table folder:", ls(PATH))
print("Log folder:  ", ls(f"{PATH}/_delta_log"))
# 00000000000000000000.json = commit #0. Each write adds the next number.
# It records WHICH parquet files make up the table at that version.
# Readers trust the log, not the folder — so a half-written file that never
# got committed is simply invisible. That's how Delta gets atomic writes.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — UPDATE and DELETE (impossible with plain Parquet)
# -----------------------------------------------------------------------------
# Each statement is one new commit (version 1, version 2).

spark.sql(f"UPDATE {TABLE} SET tier = 'Gold' WHERE name = 'John'")      # v1
spark.sql(f"DELETE FROM {TABLE} WHERE city = 'Pune'")                   # v2

spark.read.format("delta").load(PATH).orderBy("id").show()

# Same thing in Python:
#   dt = DeltaTable.forPath(spark, PATH)
#   dt.update("name = 'John'", {"tier": "'Gold'"})
#   dt.delete("city = 'Pune'")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — MERGE: the upsert (update if exists, insert if new)
# -----------------------------------------------------------------------------
# Daily you receive a file of changes:
#   * Dev (id 4) moved to Mumbai          -> should UPDATE
#   * Sara (id 5) is a brand-new customer -> should INSERT
# MERGE does both in ONE atomic operation. This is the heart of most
# Databricks pipelines (and of SCD Type 1 / Type 2 tables).

updates = spark.createDataFrame([
    (4, "Dev",  "Mumbai", "Bronze"),
    (5, "Sara", "Chennai", "Silver"),
], "id INT, name STRING, city STRING, tier STRING")

(DeltaTable.forPath(spark, PATH).alias("t")
 .merge(updates.alias("s"), "t.id = s.id")      # how to match rows
 .whenMatchedUpdateAll()                         # found  -> overwrite with source
 .whenNotMatchedInsertAll()                      # new    -> insert
 .execute())                                     # v3

spark.read.format("delta").load(PATH).orderBy("id").show()

# The SQL version, for reference:
#   MERGE INTO target t USING updates s ON t.id = s.id
#   WHEN MATCHED THEN UPDATE SET *
#   WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — History & time travel
# -----------------------------------------------------------------------------
# DESCRIBE HISTORY shows every commit: who, when, what operation.

spark.sql(f"DESCRIBE HISTORY {TABLE}") \
     .select("version", "timestamp", "operation", "operationMetrics.numOutputRows") \
     .show(truncate=False)

# PREDICT: version 0 is the original table. Will Meera be in it?
print("The table as it was at version 0:")
spark.read.format("delta").option("versionAsOf", 0).load(PATH).orderBy("id").show()
# SQL:  SELECT * FROM delta.`path` VERSION AS OF 0
# Also: .option("timestampAsOf", "2025-12-01 09:00:00")

# Someone ran a bad DELETE? Roll the whole table back:
spark.sql(f"RESTORE TABLE {TABLE} TO VERSION AS OF 1")   # v4 (restore is itself a commit)
print("After RESTORE to version 1 (Meera is back, Sara isn't there yet):")
spark.read.format("delta").load(PATH).orderBy("id").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — Schema enforcement & schema evolution
# -----------------------------------------------------------------------------
# Delta REJECTS writes whose columns don't match the table. This protects
# every downstream user from a surprise column appearing (or a typo).

new_rows = spark.createDataFrame([(6, "Ravi", "Delhi", "Gold", "ravi@x.com")],
                                 "id INT, name STRING, city STRING, tier STRING, email STRING")

try:
    new_rows.write.format("delta").mode("append").save(PATH)
except Exception as e:
    print("Rejected ->", str(e).splitlines()[0][:140])

# If the new column is intentional, opt in with mergeSchema:
new_rows.write.format("delta").mode("append").option("mergeSchema", "true").save(PATH)
spark.read.format("delta").load(PATH).orderBy("id").show()
# Old rows get NULL for email. That's schema EVOLUTION — on purpose, not by accident.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Housekeeping: OPTIMIZE and VACUUM
# -----------------------------------------------------------------------------
# Every small write adds small files. Thousands of tiny files = slow reads.
#   OPTIMIZE     compacts small files into big ones (a new version; same data)
#   ZORDER BY    co-locates rows with similar values so filters skip files
#   VACUUM       physically deletes files no version needs anymore
#                (default: keep 7 days. After VACUUM you can't time-travel
#                 further back than the retention period!)

spark.sql(f"OPTIMIZE {TABLE} ZORDER BY (city)").select("metrics.numFilesAdded",
                                                       "metrics.numFilesRemoved").show()
spark.sql(f"VACUUM {TABLE}")      # safe: default 7-day retention keeps everything recent

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 9 — (Databricks only) Managed tables in Unity Catalog
# -----------------------------------------------------------------------------
# In real projects you rarely use paths. You save a TABLE with a 3-part name
# and let Unity Catalog manage storage, permissions and lineage.

if ON_DATABRICKS:
    spark.read.format("delta").load(PATH) \
         .write.mode("overwrite").saveAsTable(f"{CATALOG}.{SCHEMA}.lesson06_customers")
    spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.lesson06_customers").show()
    spark.sql(f"DESCRIBE HISTORY {CATALOG}.{SCHEMA}.lesson06_customers").select("version", "operation").show()

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Run DESCRIBE HISTORY again. How many versions are there now, and
#     which operation created each one?
#
# E2. Use MERGE to apply: Anita's tier becomes "Platinum", and a new customer
#     (7, "Zoya", "Goa", "Bronze") is added. Check with time travel that the
#     version BEFORE your merge still shows Anita as "Gold".
#
# E3. Write a MERGE that also DELETES: add .whenMatchedDelete(condition=
#     "s.tier = 'Closed'") before whenMatchedUpdateAll and send a row for
#     id 2 with tier "Closed".
#
# E4. (Thinking) Two jobs append to the same Parquet folder at the same time
#     and one crashes halfway. What can readers see? What changes with Delta?
#
# E5. (Thinking) Why does VACUUM limit how far back you can time-travel?
#
# Next up — Lesson 07: Streaming & Auto Loader.

# COMMAND ----------

if not ON_DATABRICKS:
    spark.stop()
