# PySpark → Databricks course (teaching mode)

Each lesson is one `.py` file of cells, made to be read top to bottom.
Every cell explains an idea, many have a **PREDICT** line (guess before you
run), and each lesson ends with **EXERCISES**. Ask Claude to check them.

The files also import into Databricks as notebooks (`# COMMAND ----------`
splits the cells).

| # | Lesson | Key ideas | Runs on Mac? |
|---|--------|-----------|--------------|
| 01 | [Spark basics](01_spark_basics.py) | SparkSession, read CSV, schema, select/filter, **lazy evaluation** | ✅ |
| 02 | [Data cleaning](02_data_cleaning.py) | explicit schema, cast vs try_cast (ANSI), F.when, dates, nulls, Parquet | ✅ |
| 03 | [Joins](03_joins.py) | 6 join types, duplicate columns, row explosion, null keys, broadcast | ✅ |
| 04 | [Window functions](04_window_functions.py) | rank/dense_rank/row_number, top-N, lag/lead, running totals, dedupe | ✅ |
| 05 | [Spark SQL](05_spark_sql.py) | temp views, CTEs, SQL windows, same plan as API, SQL injection | ✅ |
| 06 | [Delta Lake](06_delta_lake.py) | transaction log, UPDATE/DELETE, MERGE, time travel, schema enforcement | Databricks (or `delta-spark`) |
| 07 | [Streaming & Auto Loader](07_streaming_autoloader.py) | readStream, checkpoints, availableNow, schema evolution, cloudFiles, Delta output | Databricks |
| 08 | [Final project](08_project_medallion.py) | bronze → silver → gold, data quality checks, DLT version | ✅ |
| 09 | [Declarative pipelines](09_declarative_pipelines.py) (+ [pipeline code](09_pipeline_source.py)) | Lakeflow Declarative Pipelines: streaming tables, materialized views, expectations, event log, incremental runs | Databricks |
| 10 | [Jobs](10_jobs_workflows.py) (+ [task notebooks](jobs_tasks/)) | multi-task jobs, parameters, task values, if/else, retries, schedules, alerts, repair runs, Asset Bundles | Databricks |
| 11 | [COPY INTO & SCD Type 2](11_copy_into_scd2.py) | idempotent file loading, SCD2 MERGE, null-safe `<=>`, point-in-time joins, AUTO CDC | Databricks |
| 12 | [Unity Catalog governance](12_unity_catalog_governance.py) | grants, column masks, row filters, tags, lineage, audit logs | Databricks |
| 13 | [Performance tuning](13_performance_tuning.py) | explain plans, pruning & data skipping, OPTIMIZE, liquid clustering, broadcast, skew & salting, AQE | Databricks |
| 14 | [Data modelling](14_data_modelling.py) | star schema, grain, facts & dimensions, surrogate keys (IDENTITY), unknown members, PK/FK vs CHECK constraints, wide views | Databricks |
| 15 | [Asset Bundles](15_asset_bundles/README.md) | jobs + pipelines as YAML, variables, dev/prod targets, validate/deploy/run/destroy, CI/CD with GitHub Actions | Databricks CLI (Mac) or workspace UI |
| 16 | [Streaming deep dive](16_streaming_deep_dive.py) | market data: event time, windows & watermarks (OHLCV), late data, dedup, stream–stream joins, exactly-once with foreachBatch + MERGE, state store, triggers, checkpoint corruption & recovery | Databricks |

## Running a lesson

```bash
python3 lessons/01_spark_basics.py
```

Needs Java 17 (`JAVA_HOME` set in `~/.zshrc`). Data is in `lessons/data/`
(unzipped from `DATASET.zip` and `retail_dataset.zip`). Outputs go to
`lessons/output/` (git-ignored; safe to delete).

## In Databricks

1. Import a lesson file (Workspace → Import). It becomes a notebook.
2. Run all. Lessons 06–14 detect your catalog and schema themselves
   (`current_catalog()`), create a `course` volume in them, and fall back to
   DBFS if your workspace has no Unity Catalog. Their data is built in, so
   nothing needs uploading.
3. Lessons 09–14 need Unity Catalog and lesson 08's tables, in the same
   catalog and schema. Run 09 and 10 from a **Git folder**: they find their
   helper notebooks (`09_pipeline_source`, `jobs_tasks/`) next to themselves.
   Order: 09 → 10 (it schedules 09's pipeline); 11–14 in any order.

## Next: the AI agent course

When lesson 08 has run in Databricks, continue with [`agent_lessons/`](../agent_lessons/README.md):
build, evaluate and deploy an AI agent on top of the gold tables.
