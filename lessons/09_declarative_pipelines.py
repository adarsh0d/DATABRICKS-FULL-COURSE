# Databricks notebook source
# =============================================================================
# LESSON 09 — Lakeflow Declarative Pipelines (formerly Delta Live Tables / DLT)
# =============================================================================
#
# Lesson 08 built bronze → silver → gold by hand: you wrote each step, chose
# the order, wrote check(), and re-ran EVERYTHING each time.
#
# A declarative pipeline flips that:
#   * you DECLARE tables (09_pipeline_source.py)
#   * Databricks works out the dependency graph and the order
#   * new files are processed INCREMENTALLY (only what's new)
#   * expectations record data quality on every run, in an event log
#   * retries, compute and table maintenance are handled for you
#
# This notebook CREATES and RUNS the pipeline with the Python SDK, then
# inspects the results. (You can also click it together in the UI — Cell 3
# explains how.)
#
# Needs: Lesson 08 has run in this catalog/schema (we reuse its raw files).
# Databricks only, Unity Catalog required, serverless pipelines recommended.
#
# Run from your Git folder: this notebook finds 09_pipeline_source next to it.

# COMMAND ----------

# MAGIC %pip install -q --upgrade databricks-sdk

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import os, time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import pipelines as pl

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    raise SystemExit("Lesson 09 runs in Databricks only.")

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = spark.sql("SELECT current_schema()").first()[0]
if CATALOG == "hive_metastore":
    raise SystemExit("Lesson 09 needs Unity Catalog.")

SOURCE = f"/Volumes/{CATALOG}/{SCHEMA}/course/retail"
try:
    print("Raw files:", [f.name for f in dbutils.fs.ls(SOURCE)])
except Exception:
    raise SystemExit(f"{SOURCE} not found — run lessons/08_project_medallion.py first.")

w = WorkspaceClient()
this_notebook = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
SOURCE_NOTEBOOK = this_notebook.rsplit("/", 1)[0] + "/09_pipeline_source"
PIPELINE_NAME = f"lesson09-retail-{SCHEMA}"
print("Pipeline code:", SOURCE_NOTEBOOK)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Read the pipeline code first
# -----------------------------------------------------------------------------
# Open 09_pipeline_source.py side by side with Lesson 08. Notice:
#   * no .write, no saveAsTable, no "run this before that"
#   * bronze uses Auto Loader (Lesson 07) -> STREAMING TABLES
#   * silver/gold are MATERIALIZED VIEWS
#   * check() became @dp.expect... decorators
#
# PREDICT: in which order will the pipeline build the 7 tables? How does it
# know, when the file never says?

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Create (or update) the pipeline
# -----------------------------------------------------------------------------
# UI equivalent: Jobs & Pipelines → Create → ETL pipeline → choose the
# catalog/schema → add 09_pipeline_source as source code → under
# Configuration add  source_path = /Volumes/<catalog>/<schema>/course/retail
#
# Settings explained:
#   serverless   no cluster to configure (recommended)
#   development  dev mode: faster restarts, no automatic retries (debugging)
#   continuous   False = "triggered": run once per update, then stop (cheap)
#   configuration  key/values the code reads with spark.conf.get(...)

settings = dict(
    name=PIPELINE_NAME,
    catalog=CATALOG,
    schema=SCHEMA,
    serverless=True,
    development=True,
    continuous=False,
    libraries=[pl.PipelineLibrary(notebook=pl.NotebookLibrary(path=SOURCE_NOTEBOOK))],
    configuration={"source_path": SOURCE},
)

existing = [p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NAME}'")]
if existing:
    PIPELINE_ID = existing[0].pipeline_id
    w.pipelines.update(pipeline_id=PIPELINE_ID, **settings)     # idempotent re-runs
    print("Updated pipeline", PIPELINE_ID)
else:
    PIPELINE_ID = w.pipelines.create(**settings).pipeline_id
    print("Created pipeline", PIPELINE_ID)

print(f"Open it: {w.config.host}/pipelines/{PIPELINE_ID}")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — Run it (an "update") and wait
# -----------------------------------------------------------------------------
# full_refresh=True: rebuild everything from scratch (first run / after changes
# to the code). Normal runs use False: only NEW data is processed.

def run_update(full_refresh=False):
    update_id = w.pipelines.start_update(pipeline_id=PIPELINE_ID, full_refresh=full_refresh).update_id
    while True:
        state = w.pipelines.get_update(pipeline_id=PIPELINE_ID, update_id=update_id).update.state.value
        print("  state:", state)
        if state in ("COMPLETED", "FAILED", "CANCELED"):
            break
        time.sleep(20)
    if state != "COMPLETED":
        raise RuntimeError(f"Update {state}. Open the pipeline page (link above) and read the error.")
    return update_id

run_update(full_refresh=True)

# While it runs, OPEN THE PIPELINE PAGE (link in Cell 3) and watch the GRAPH:
# bronze → silver → gold, drawn from the spark.read.table() calls. That is
# your answer to the PREDICT in Cell 2.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — The tables are normal Unity Catalog tables
# -----------------------------------------------------------------------------
# Compare with Lesson 08: the numbers should match its l08_ tables.

for t in ["l09_bronze_orders", "l09_silver_orders", "l09_gold_customer_value"]:
    print(t, spark.table(f"{CATALOG}.{SCHEMA}.{t}").count())

display(spark.sql(f"""
    SELECT 'l08' AS source, category, return_rate_pct FROM {CATALOG}.{SCHEMA}.l08_gold_category_return_rate
    UNION ALL
    SELECT 'l09', category, return_rate_pct FROM {CATALOG}.{SCHEMA}.l09_gold_category_return_rate
    ORDER BY category, source
"""))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Data quality, recorded automatically: the EVENT LOG
# -----------------------------------------------------------------------------
# Every update writes events (progress, errors, expectation results) to the
# event log. In Lesson 08 a check either passed or crashed; here you get
# numbers for EVERY rule on EVERY run — a quality history for free.

display(spark.sql(f"""
    WITH dq AS (
      SELECT timestamp,
             explode(from_json(details:flow_progress:data_quality:expectations,
               'array<struct<name:string, dataset:string, passed_records:bigint, failed_records:bigint>>')) AS e
      FROM event_log(TABLE({CATALOG}.{SCHEMA}.l09_silver_orders))
      WHERE event_type = 'flow_progress'
        AND details:flow_progress:data_quality:expectations IS NOT NULL
    )
    SELECT timestamp, e.dataset, e.name AS expectation, e.passed_records, e.failed_records
    FROM dq ORDER BY timestamp DESC, dataset, expectation
"""))

# PREDICT: which expectation has failed_records > 0? Does it match the
# "16 of 295 orders have no amount" story from Lesson 08?
# (Also visible in the UI: click l09_silver_orders in the graph → Data quality.)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — Incremental: a new file arrives
# -----------------------------------------------------------------------------
# A new day's orders land in the folder. We run a NORMAL update (no full
# refresh). Bronze — a streaming table — reads ONLY the new file.

NEW_ORDERS = """order_id,order_date,customer_id,customer_name,product_id,product_name,category,quantity,price,payment_type,order_status,returned
3001,2025-10-02,C068,Customer_68,P106,SmartPhone,Electronics,1,$499.00,card,delivered,no
3002,2025-10-02,C001,Customer_1,P110,Watch,Accessories,2,75.50,upi,delivered,no
3003,02/10/2025,C004,Customer_4,P103,Denim Jean,Apparel,1,$39.99,cash,returned,yes
"""
dbutils.fs.put(f"{SOURCE}/retail_2025_10_02.csv", NEW_ORDERS, overwrite=True)

before = spark.table(f"{CATALOG}.{SCHEMA}.l09_bronze_orders").count()
run_update(full_refresh=False)
after = spark.table(f"{CATALOG}.{SCHEMA}.l09_bronze_orders").count()
print(f"bronze rows: {before} -> {after}  (+{after - before})")

display(spark.table(f"{CATALOG}.{SCHEMA}.l09_bronze_orders")
             .groupBy("_source_file").count())

# PREDICT before running: +3 or +307? Why?
# Lesson 08 would have re-read BOTH files and rebuilt everything.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Watch an expectation FAIL the pipeline
# -----------------------------------------------------------------------------
# dates_in_range is @expect_or_fail. Send an order from 2030 and see what
# happens. Uncomment, run, then read the error on the pipeline page.
#
# dbutils.fs.put(f"{SOURCE}/bad_dates.csv",
#     "order_id,order_date,customer_id,customer_name,product_id,product_name,category,quantity,price,payment_type,order_status,returned\n"
#     "4001,2030-01-01,C001,Customer_1,P110,Watch,Accessories,1,10,card,delivered,no\n", overwrite=True)
# run_update()
#
# To recover: delete the bad file, then run_update(full_refresh=True)
#   dbutils.fs.rm(f"{SOURCE}/bad_dates.csv")
#
# Industry note: _or_fail is for rules where wrong data is WORSE than no data
# (e.g. finance totals). Most rules are expect or expect_or_drop, plus a
# "quarantine" table that keeps the dropped rows for someone to look at.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CLEANUP (optional) — keep it for Lesson 10, which schedules this pipeline
# -----------------------------------------------------------------------------
# w.pipelines.delete(pipeline_id=PIPELINE_ID)   # also drops its l09_ tables
# dbutils.fs.rm(f"{SOURCE}/retail_2025_10_02.csv")

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Add a quarantine table: a materialized view l09_quarantine_orders with
#     the rows where order_id OR customer_id is NULL (the ones silver drops).
#
# E2. Change "has_amount" from @dp.expect to @dp.expect_or_drop. Re-run with
#     full refresh. How many rows does silver lose? Which is the better rule?
#
# E3. Add an expectation on silver_customers: age is NULL or between 0 and 120.
#     Why will it never fail? (Hint: look at clean_customers.)
#
# E4. (Thinking) Bronze is a streaming table, silver a materialized view.
#     What would go wrong if silver were a streaming table too? (Hint: dedupe.)
#
# E5. (Thinking) Lesson 08 vs this pipeline: list 3 things you no longer
#     write yourself, and 1 thing you gave up.
