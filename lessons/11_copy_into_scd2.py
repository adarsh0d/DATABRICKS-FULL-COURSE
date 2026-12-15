# Databricks notebook source
# =============================================================================
# LESSON 11 — COPY INTO (idempotent loading) and SCD Type 2 (history)
# =============================================================================
#
# PART A — COPY INTO: load files into a table, SAFELY re-runnable.
#   The SQL cousin of Auto Loader: it remembers which files it already loaded,
#   so running it twice never duplicates data. ("idempotent")
#
# PART B — SCD Type 2: keep the HISTORY of changing attributes.
#   Customer C001 moves from Gold to Platinum. Do you overwrite "Gold"?
#   Then last quarter's "revenue by tier" report silently changes.
#   SCD2 keeps BOTH rows, each with the dates it was true.
#
# Data: your files lessons/data/AUTOLOADER/.../copy into/customers1.csv,
#       customers2.csv (built in below) and Lesson 08's silver customers.
# Databricks only, Unity Catalog.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import os
from pyspark.sql import functions as F

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    raise SystemExit("Lesson 11 runs in Databricks only.")

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = spark.sql("SELECT current_schema()").first()[0]
if CATALOG == "hive_metastore":
    raise SystemExit("Lesson 11 needs Unity Catalog.")
FQ = f"{CATALOG}.{SCHEMA}"

spark.sql(f"CREATE VOLUME IF NOT EXISTS {FQ}.course")
LANDING = f"/Volumes/{CATALOG}/{SCHEMA}/course/lesson11/landing"
dbutils.fs.rm(LANDING, True)                       # start clean on every run
dbutils.fs.mkdirs(LANDING)

# Your two files from the AUTOLOADER/copy into folder, built in:
CUSTOMERS1 = "id,name,age,city\n1,John,30,New York\n2,Sara,25,Chicago\n3,Amit,40,Delhi\n"
CUSTOMERS2 = "id,name,age,city\n4,Maria,28,London\n5,Kumar,35,Bangalore\n6,Lisa,22,Sydney\n"

# COMMAND ----------

# =============================================================================
# PART A — COPY INTO
# =============================================================================

# -----------------------------------------------------------------------------
# CELL 2 — The target table, and the first file
# -----------------------------------------------------------------------------
spark.sql(f"DROP TABLE IF EXISTS {FQ}.l11_customers_raw")
spark.sql(f"""
    CREATE TABLE {FQ}.l11_customers_raw (
        id INT, name STRING, age INT, city STRING,
        _source_file STRING, _loaded_at TIMESTAMP)
""")

dbutils.fs.put(f"{LANDING}/customers1.csv", CUSTOMERS1, overwrite=True)

COPY_SQL = f"""
    COPY INTO {FQ}.l11_customers_raw
    FROM (
        SELECT CAST(id AS INT) AS id, name, CAST(age AS INT) AS age, city,
               _metadata.file_name AS _source_file,
               current_timestamp()  AS _loaded_at
        FROM '{LANDING}'
    )
    FILEFORMAT = CSV
    FORMAT_OPTIONS ('header' = 'true')
"""
display(spark.sql(COPY_SQL))     # the result tells you how many rows/files were loaded

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Run the SAME command again
# -----------------------------------------------------------------------------
# PREDICT: 3 rows → 6 rows (duplicates), or still 3?

display(spark.sql(COPY_SQL))
print("rows:", spark.table(f"{FQ}.l11_customers_raw").count())

# COPY INTO keeps a record of loaded files (in the table's Delta log). Same
# file again → skipped. That's IDEMPOTENCE: safe to re-run after a failure,
# or when a job retries (Lesson 10, E5!).

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — A new file arrives
# -----------------------------------------------------------------------------
dbutils.fs.put(f"{LANDING}/customers2.csv", CUSTOMERS2, overwrite=True)
display(spark.sql(COPY_SQL))      # loads ONLY customers2.csv

display(spark.table(f"{FQ}.l11_customers_raw").orderBy("id"))

# Need to reload a file on purpose (e.g. after fixing it)? Add:
#   COPY_OPTIONS ('force' = 'true')      -- loads everything again, duplicates!

# -----------------------------------------------------------------------------
# COPY INTO vs Auto Loader — which one?
#   COPY INTO    : SQL, simple, batch; great for thousands of files
#   Auto Loader  : streaming (Lesson 07), scales to millions of files, schema
#                  evolution, file notifications; the default in pipelines
# Both: exactly-once file loading. Neither: use a plain spark.read in a job
# that re-runs, and you'll load the same files again.

# COMMAND ----------

# =============================================================================
# PART B — SCD Type 2 on the retail customers
# =============================================================================
# The dimension table has, per version of a customer:
#   valid_from / valid_to : when this version was true (valid_to NULL = still true)
#   is_current            : the latest version? (makes "current" queries easy)

# -----------------------------------------------------------------------------
# CELL 5 — Initial load from Lesson 08's silver customers
# -----------------------------------------------------------------------------
if not spark.catalog.tableExists(f"{FQ}.l08_silver_customers"):
    raise SystemExit("Run lessons/08_project_medallion.py first (needs l08_silver_customers).")

spark.sql(f"DROP TABLE IF EXISTS {FQ}.l11_dim_customer")
spark.sql(f"""
    CREATE TABLE {FQ}.l11_dim_customer AS
    SELECT customer_id, city, loyalty_tier,
           DATE'2025-01-01'  AS valid_from,
           CAST(NULL AS DATE) AS valid_to,
           TRUE              AS is_current
    FROM {FQ}.l08_silver_customers
""")

display(spark.sql(f"SELECT * FROM {FQ}.l11_dim_customer WHERE customer_id IN ('C001','C002','C003') ORDER BY customer_id"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — A batch of changes arrives
# -----------------------------------------------------------------------------
# On 2025-10-01 the CRM sends today's state of some customers:
#   C001 : upgraded to Platinum        -> CHANGE  (close old row, add new row)
#   C002 : moved city                  -> CHANGE
#   C003 : same as before              -> NO change (must NOT create a new row!)
#   C999 : brand new customer          -> INSERT
# PREDICT: how many rows will C001 have afterwards? C003?

current = {r.customer_id: r for r in spark.table(f"{FQ}.l11_dim_customer").filter("customer_id IN ('C001','C002','C003')").collect()}

updates = spark.createDataFrame([
    ("C001", current["C001"].city, "Platinum", "2025-10-01"),
    ("C002", "Mumbai",             current["C002"].loyalty_tier, "2025-10-01"),
    ("C003", current["C003"].city, current["C003"].loyalty_tier, "2025-10-01"),
    ("C999", "Pune",               "Bronze", "2025-10-01"),
], "customer_id STRING, city STRING, loyalty_tier STRING, effective_date STRING") \
  .withColumn("effective_date", F.to_date("effective_date"))

updates.createOrReplaceTempView("customer_updates")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — The SCD2 MERGE (one statement)
# -----------------------------------------------------------------------------
# The problem: for a CHANGED customer we must do TWO things to the dimension:
#   1. UPDATE the current row (close it)  2. INSERT a new row
# But one MERGE gives each source row ONE action. The classic trick: feed
# changed customers in TWICE —
#   copy 1, merge_key = customer_id → matches the current row → UPDATE (close)
#   copy 2, merge_key = NULL        → matches nothing        → INSERT (new version)
# New customers appear once with their key → no match → INSERT.
#
# Compare with your SQL Server file "scd type 2 sql.txt": it does the same in
# two statements (UPDATE, then INSERT). Delta MERGE does it atomically — no
# reader ever sees a half-done state.
#
# <=> is NULL-SAFE equals: NULL <=> NULL is TRUE (while NULL = NULL is NULL).
# Without it, a customer whose city is NULL would look "changed" every run.

SCD2_MERGE = f"""
MERGE INTO {FQ}.l11_dim_customer AS t
USING (
    -- copy 1: every incoming row, keyed -> closes the current version if changed
    SELECT u.customer_id AS merge_key, u.* FROM customer_updates u
    UNION ALL
    -- copy 2: only CHANGED existing customers, unkeyed -> inserts their new version
    SELECT NULL AS merge_key, u.*
    FROM customer_updates u
    JOIN {FQ}.l11_dim_customer d
      ON u.customer_id = d.customer_id AND d.is_current
    WHERE NOT (u.city <=> d.city AND u.loyalty_tier <=> d.loyalty_tier)
) AS s
ON t.customer_id = s.merge_key AND t.is_current

WHEN MATCHED AND NOT (t.city <=> s.city AND t.loyalty_tier <=> s.loyalty_tier) THEN
  UPDATE SET t.is_current = FALSE,
             t.valid_to   = s.effective_date

WHEN NOT MATCHED THEN
  INSERT (customer_id, city, loyalty_tier, valid_from, valid_to, is_current)
  VALUES (s.customer_id, s.city, s.loyalty_tier, s.effective_date, NULL, TRUE)
"""

display(spark.sql(SCD2_MERGE))   # num_updated_rows, num_inserted_rows

display(spark.sql(f"""
    SELECT * FROM {FQ}.l11_dim_customer
    WHERE customer_id IN ('C001','C002','C003','C999')
    ORDER BY customer_id, valid_from
"""))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Is it idempotent? Run the same batch again
# -----------------------------------------------------------------------------
# PREDICT: what should num_updated_rows and num_inserted_rows be?

display(spark.sql(SCD2_MERGE))
print("C001 versions:", spark.table(f"{FQ}.l11_dim_customer").filter("customer_id = 'C001'").count())

# Both 0: C001 is now Platinum on BOTH sides, so it's not "changed" anymore.
# A pipeline step you can safely re-run is a step you can safely RETRY.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 9 — Why bother: point-in-time questions
# -----------------------------------------------------------------------------
# "What tier was each customer in when they ordered?" — join orders to the
# version that was valid ON THE ORDER DATE (not the current one).

display(spark.sql(f"""
    SELECT d.loyalty_tier,
           COUNT(*)                 AS orders,
           ROUND(SUM(o.amount), 2)  AS revenue
    FROM {FQ}.l08_silver_orders o
    JOIN {FQ}.l11_dim_customer d
      ON  o.customer_id = d.customer_id
      AND o.order_date >= d.valid_from
      AND (d.valid_to IS NULL OR o.order_date < d.valid_to)
    GROUP BY d.loyalty_tier
    ORDER BY revenue DESC
"""))

# C001's Jul–Sep orders still count as their OLD tier — history stays true.
# With an overwrite (SCD Type 1) they'd move to Platinum retroactively.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 10 — The same thing in a declarative pipeline (Lesson 09), read only
# -----------------------------------------------------------------------------
# Pipelines have SCD2 built in — no MERGE trick to write:
#
#   dp.create_streaming_table("dim_customer")
#   dp.create_auto_cdc_flow(
#       target="dim_customer",
#       source="customer_updates_stream",
#       keys=["customer_id"],
#       sequence_by="effective_date",      # handles out-of-order changes, too
#       stored_as_scd_type=2,
#   )
#
# It adds __START_AT / __END_AT columns instead of valid_from / valid_to.
# (Older code calls it dlt.apply_changes(...) — same idea.)
#
# Learn the MERGE anyway: interviews ask for it, and it's what runs underneath.

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Add a third CSV with a row whose age is "abc". What does COPY INTO do
#     with CAST(age AS INT)? Switch to TRY_CAST and compare.
#
# E2. Send a batch where C002 moves BACK to their original city. How many C002
#     versions exist afterwards? Is that correct?
#
# E3. Add a column `version` (1, 2, 3...) per customer to l11_dim_customer
#     using a window function (Lesson 04) over valid_from.
#
# E4. (Thinking) Our batch has ONE row per customer. What breaks in the MERGE
#     if a batch has TWO changes for C001 on different dates? How would you
#     fix it? (Hint: Lesson 04 dedupe, or sequence_by in AUTO CDC.)
#
# E5. (Thinking) SCD Type 1 vs Type 2: name one attribute you'd track with
#     Type 2 and one you'd just overwrite (Type 1). Why?
