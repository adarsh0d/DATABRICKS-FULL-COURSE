# Databricks notebook source
# =============================================================================
# LESSON 15 (bundle) — JOB TASK: alert_bad_data
# =============================================================================
# Runs only when the quality gate says BAD_DATA. It FAILS on purpose, so the
# job run is marked failed and the on-failure email/notification fires.
# (A real team might also post to Slack or open a ticket here.)

# COMMAND ----------

valid_pct = dbutils.jobs.taskValues.get(taskKey="check_quality", key="valid_pct", debugValue=-1.0)
raise Exception(f"Data quality gate failed: only {valid_pct}% of orders are usable. "
                "Report NOT published. Check the pipeline's data quality tab.")
