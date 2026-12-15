# Databricks notebook source
# =============================================================================
# LESSON 15 (bundle) — JOB TASK: publish_report
# =============================================================================
# Runs only when the quality gate says OK. Appends one row per job run to a
# small "run history" table — the kind of table a dashboard reads.

# COMMAND ----------

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("schema", "")
dbutils.widgets.text("run_id", "manual")

catalog = dbutils.widgets.get("catalog") or spark.sql("SELECT current_catalog()").first()[0]
schema = dbutils.widgets.get("schema") or spark.sql("SELECT current_schema()").first()[0]
run_id = dbutils.widgets.get("run_id")

# Values set by the check_quality task. debugValue is used when you run this
# notebook by hand (outside a job), where there is no earlier task.
valid_pct = dbutils.jobs.taskValues.get(taskKey="check_quality", key="valid_pct", debugValue=-1.0)
total_orders = dbutils.jobs.taskValues.get(taskKey="check_quality", key="total_orders", debugValue=-1)

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {catalog}.{schema}.l15_pipeline_runs (
        run_id STRING, run_at TIMESTAMP, total_orders BIGINT, valid_pct DOUBLE,
        total_revenue DOUBLE, top_category STRING)
""")

spark.sql(f"""
    INSERT INTO {catalog}.{schema}.l15_pipeline_runs
    SELECT :run_id, current_timestamp(), :total, :pct,
           ROUND(SUM(revenue), 2),
           MAX_BY(category, revenue)
    FROM {catalog}.{schema}.l15_gold_monthly_category_revenue
""", args={"run_id": run_id, "total": int(total_orders), "pct": float(valid_pct)})

display(spark.table(f"{catalog}.{schema}.l15_pipeline_runs").orderBy("run_at", ascending=False))
