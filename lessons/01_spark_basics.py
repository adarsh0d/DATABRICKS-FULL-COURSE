# Databricks notebook source
# =============================================================================
# LESSON 01 — Your first PySpark program: read, look, select, filter
# =============================================================================
#
# How to use this file (TEACHING MODE)
# ------------------------------------
# 1. Read each block top to bottom. Every block is a "cell" (the
#    "# COMMAND ----------" lines split cells when imported into Databricks).
# 2. Before you run a cell, read the "PREDICT" line and guess the answer.
# 3. Run the cell. Compare what you guessed with what you see.
# 4. At the bottom there are EXERCISES. Try them yourself, then ask Claude
#    to check your answers.
#
# Runs in two places:
#   * Databricks: Import this file into your workspace (it becomes a notebook).
#     `spark` already exists there. Upload orders.csv and set DATA_PATH below.
#   * Your Mac:   python3 lessons/01_spark_basics.py   (needs Java 17+)
#
# Dataset: orders.csv (100 rows) — it is DELIBERATELY DIRTY. Spotting the mess
# is part of the lesson; we clean it in Lesson 02.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — The SparkSession: your doorway into Spark
# -----------------------------------------------------------------------------
# Everything in PySpark starts with a SparkSession. Think of it as the
# "connection" to the Spark engine. In Databricks it is created for you and
# called `spark`. Locally, we have to build it ourselves.
#
# getOrCreate() means: "give me the existing session if there is one,
# otherwise make a new one". That is why this same line is safe in Databricks.

import os
from pyspark.sql import SparkSession

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:   # i.e. running on your Mac
    spark = (
        SparkSession.builder
        .appName("Lesson01-SparkBasics")   # a name you'll see in the Spark UI
        .master("local[*]")                # local: use all CPU cores on this machine
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")  # hide noisy INFO logs
# else: Databricks already gave us `spark`, so we just use it.

print("Spark version:", spark.version)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Reading a CSV into a DataFrame
# -----------------------------------------------------------------------------
# A DataFrame is a table with named columns, spread across the cluster.
# It looks like a pandas DataFrame, but it is LAZY and DISTRIBUTED.
#
#   header=True       -> first line holds the column names
#   inferSchema=True  -> Spark scans the data and guesses each column's type
#
# PREDICT: `price` contains the value "ten" in one row. What type do you think
#          Spark will infer for the price column — double, or string?

import os

# Locally: path relative to the repo. In Databricks, change this to where you
# uploaded the file, e.g. "/Volumes/main/default/raw/orders.csv"
DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "orders.csv") \
    if "__file__" in globals() else "/Volumes/main/default/raw/orders.csv"

orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(DATA_PATH)
)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Look before you touch: schema, count, show
# -----------------------------------------------------------------------------
# printSchema() -> column names + types + nullable
# count()       -> number of rows   (this is an ACTION: Spark actually runs)
# show(n)       -> print the first n rows (also an ACTION)
#
# CHECK YOUR PREDICTION: look at the type of `price` below.
# Answer: string. One bad value ("ten") is enough to make Spark give up on
# numbers for the WHOLE column. Same story for `order_date` (e.g. "32-13-2022"
# is not a real date), so it stays a string too.

orders.printSchema()
print("Row count:", orders.count())
orders.show(10, truncate=False)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — Transformations vs Actions (the most important idea in Spark)
# -----------------------------------------------------------------------------
# TRANSFORMATIONS (select, filter, withColumn, groupBy...) do NOT run anything.
#   They just add a step to a plan and return a new DataFrame instantly.
# ACTIONS (show, count, collect, write...) make Spark execute the whole plan.
#
# Why? Laziness lets Spark see the WHOLE plan first and optimise it
# (e.g. read only the columns you need, push filters down to the file).
#
# PREDICT: will the line below print any rows?

from pyspark.sql import functions as F   # convention: import functions as F

laptops = orders.filter(F.col("product") == "Laptop")   # transformation: nothing runs
print(type(laptops))                                     # just a DataFrame "recipe"

laptops.explain()       # see the plan Spark built (read it, don't memorise it)
laptops.show(5)         # ACTION -> now Spark actually reads the file and filters

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — select: pick columns (and make new ones)
# -----------------------------------------------------------------------------
# Three common ways to refer to a column:
#   "product"            -> plain string, simplest
#   F.col("product")     -> a Column object, lets you do math / comparisons
#   orders.product       -> attribute style (breaks if the name has spaces)
#
# .alias() renames the output column.

orders.select(
    "order_id",
    F.col("product"),
    F.upper(F.col("country")).alias("country_upper"),
).show(5)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — filter (a.k.a. where): keep rows that match a condition
# -----------------------------------------------------------------------------
# Combine conditions with  &  (and),  |  (or),  ~  (not).
# ALWAYS wrap each condition in parentheses — Python's operator precedence
# will otherwise bite you with a confusing error.

orders.filter(
    (F.col("status") == "Done") & (F.col("country") == "India")
).select("order_id", "product", "status", "country").show()

# filter and where are exact synonyms:
print("Same count?",
      orders.filter(F.col("status") == "Done").count()
      == orders.where(F.col("status") == "Done").count())

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — Finding the mess: nulls and inconsistent values
# -----------------------------------------------------------------------------
# A data engineer's first job is to DISTRUST the data. Two quick checks:
#
# (a) How many nulls in each column?
#     F.when(cond, 1) gives 1 when the condition is true, else null.
#     F.count(...) counts non-null values -> so this counts the nulls.

orders.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in orders.columns
]).show()

# (b) What different spellings exist for country?
#     distinct() is a transformation; show() is the action.
#
# PREDICT: how many different spellings of India will you see?

orders.select("country").distinct().orderBy("country").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Your first aggregation: groupBy + agg
# -----------------------------------------------------------------------------
# groupBy("col") splits rows into groups; agg(...) computes one row per group.

(
    orders
    .groupBy("product")
    .agg(
        F.count("*").alias("num_orders"),
        F.countDistinct("country").alias("num_country_spellings"),
    )
    .orderBy(F.desc("num_orders"))
    .show()
)

# COMMAND ----------

# =============================================================================
# EXERCISES — try these yourself (write your code below each one)
# =============================================================================
# E1. Show only order_id, product and payment_method for orders paid by
#     "Credit Card".
#
# E2. How many orders have a NULL quantity? (Use .isNull() and .count())
#
# E3. Show every distinct value of `status`. Which ones look like duplicates
#     of each other?
#
# E4. Count orders per payment_method, biggest first.
#
# E5. (Thinking question) Cell 4's `filter` line ran instantly even on a huge
#     file. Why? And which line in Cell 4 did the real work?
#
# When you're done, ask Claude: "check my lesson 01 exercises".
# Next up — Lesson 02: cleaning this data (casting types, fixing dates,
# standardising country names, handling nulls).

# COMMAND ----------

# Locally, stop Spark when finished. (Never do this in Databricks.)
if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark.stop()
