# Databricks notebook source
# =============================================================================
# LESSON 15 (bundle) — JOB TASK: check_quality
# =============================================================================
# Runs INSIDE the bundle job, after the pipeline refresh. It measures how
# many silver orders are usable and hands the result to later tasks with
# TASK VALUES (small key/value results that tasks pass to each other).
#
# Job parameters (catalog, schema, min_valid_pct) arrive as WIDGETS. The
# defaults below are only used when you run this notebook by hand.

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("min_valid_pct", "90")

catalog = dbutils.widgets.get("catalog") or spark.sql("SELECT current_catalog()").first()[0]
schema = dbutils.widgets.get("schema") or spark.sql("SELECT current_schema()").first()[0]
min_valid_pct = float(dbutils.widgets.get("min_valid_pct"))

# COMMAND ----------

orders = spark.table(f"{catalog}.{schema}.l15_silver_orders")
total = orders.count()
valid = orders.filter("amount IS NOT NULL AND order_date IS NOT NULL").count()
valid_pct = round(100 * valid / total, 1) if total else 0.0
status = "OK" if valid_pct >= min_valid_pct else "BAD_DATA"

print(f"{valid}/{total} usable orders = {valid_pct}% (need {min_valid_pct}%) -> {status}")

# Later tasks read these as {{tasks.check_quality.values.status}} etc.
dbutils.jobs.taskValues.set(key="status", value=status)
dbutils.jobs.taskValues.set(key="valid_pct", value=valid_pct)
dbutils.jobs.taskValues.set(key="total_orders", value=total)
