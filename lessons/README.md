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

## Running a lesson

```bash
python3 lessons/01_spark_basics.py
```

Needs Java 17 (`JAVA_HOME` set in `~/.zshrc`). Data is in `lessons/data/`
(unzipped from `DATASET.zip` and `retail_dataset.zip`). Outputs go to
`lessons/output/` (git-ignored; safe to delete).

## In Databricks

1. Import a lesson file (Workspace → Import). It becomes a notebook.
2. Run all. Lessons 06–08 detect your catalog and schema themselves
   (`current_catalog()`), create a `course` volume in them, and fall back to
   DBFS if your workspace has no Unity Catalog. Their data is built in, so
   nothing needs uploading.

## Next: the AI agent course

When lesson 08 has run in Databricks, continue with [`agent_lessons/`](../agent_lessons/README.md):
build, evaluate and deploy an AI agent on top of the gold tables.
