# Databricks notebook source
# =============================================================================
# LESSON 04 — Window functions: calculations ACROSS rows, without losing rows
# =============================================================================
#
# groupBy COLLAPSES rows: 10 employees -> 5 department rows.
# A window function KEEPS every row and adds a column computed from that
# row's "window" (its neighbours). Examples:
#   * rank each employee's salary WITHIN their department
#   * show the department average NEXT TO each employee
#   * yesterday's sales next to today's (lag)
#   * running total, moving average
#   * de-duplicate: keep only the latest record per key  <- used every day
#
# Window functions are the most-asked topic in data engineering interviews.
#
# Run on your Mac:   python3 lessons/04_window_functions.py

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark = (SparkSession.builder.appName("Lesson04-Windows")
             .master("local[*]").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else None
DATA = os.path.join(HERE, "data") if HERE else "/Volumes/workspace/default/course"

employees = (spark.read.option("header", True)
             .schema("emp_id INT, emp_name STRING, country STRING, salary INT, dept_id INT")
             .csv(f"{DATA}/SPARK SQL DATASET/employees.csv"))

# Add one employee with the SAME salary as Anita (75000, dept 10) so we can
# see how the ranking functions treat ties. unionByName matches columns by name.
employees = employees.unionByName(spark.createDataFrame(
    [(111, "Kabir", "IN", 75000, 10)], employees.schema))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — groupBy vs window: see the difference
# -----------------------------------------------------------------------------
# A window is defined by up to 3 parts:
#   Window.partitionBy(...)   -> which rows belong together (like groupBy)
#         .orderBy(...)       -> order inside each group (needed for rank/lag)
#         .rowsBetween(...)   -> which neighbours to include (frames, Cell 6)
#
# PREDICT: how many rows does each result have?

print("groupBy: one row per department")
employees.groupBy("dept_id").agg(F.avg("salary").alias("dept_avg")).show()

by_dept = Window.partitionBy("dept_id")

print("window: every employee kept, dept average added beside them")
(employees
 .withColumn("dept_avg", F.round(F.avg("salary").over(by_dept), 0))
 .withColumn("diff_from_avg", F.col("salary") - F.col("dept_avg"))
 .withColumn("pct_of_dept_payroll",
             F.round(100 * F.col("salary") / F.sum("salary").over(by_dept), 1))
 .orderBy("dept_id", "emp_id")
 .show())

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Ranking: row_number vs rank vs dense_rank
# -----------------------------------------------------------------------------
# All three number rows in order. They only differ on TIES.
# Anita and Kabir both earn 75000 in dept 10. Watch them:
#
#   row_number : 1, 2, 3   always unique — ties broken arbitrarily
#   rank       : 1, 1, 3   ties share a rank, then a GAP
#   dense_rank : 1, 1, 2   ties share a rank, NO gap

by_dept_salary = Window.partitionBy("dept_id").orderBy(F.desc("salary"))

(employees
 .withColumn("row_number", F.row_number().over(by_dept_salary))
 .withColumn("rank",       F.rank().over(by_dept_salary))
 .withColumn("dense_rank", F.dense_rank().over(by_dept_salary))
 .orderBy("dept_id", "row_number")
 .show())

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — Top-N per group (the classic interview question)
# -----------------------------------------------------------------------------
# "Find the highest-paid employee in each department."
# Recipe: rank inside each partition, then filter rank == 1.
#
# PREDICT: dept 10 has a tie. Using rank(), how many rows come back for it?
# Would row_number() give a different answer? Which is "correct" depends on
# the business question — that's the point.

(employees
 .withColumn("rnk", F.rank().over(by_dept_salary))
 .filter(F.col("rnk") == 1)
 .select("dept_id", "emp_name", "salary")
 .orderBy("dept_id")
 .show())

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — lag & lead: look at the previous / next row
# -----------------------------------------------------------------------------
# Time-series questions: "how much did sales change since yesterday?"
#   F.lag(col, 1)  -> value from 1 row BEFORE (null for the first row)
#   F.lead(col, 1) -> value from 1 row AFTER  (null for the last row)
# orderBy is REQUIRED — "previous" means nothing without an order.

daily = spark.createDataFrame([
    ("Delhi",  "2025-09-01", 100), ("Delhi",  "2025-09-02", 140),
    ("Delhi",  "2025-09-03",  90), ("Delhi",  "2025-09-04", 160),
    ("Mumbai", "2025-09-01", 200), ("Mumbai", "2025-09-02", 180),
    ("Mumbai", "2025-09-03", 220), ("Mumbai", "2025-09-04", 260),
], "store STRING, day STRING, sales INT").withColumn("day", F.to_date("day"))

by_store_day = Window.partitionBy("store").orderBy("day")

(daily
 .withColumn("prev_day_sales", F.lag("sales", 1).over(by_store_day))
 .withColumn("change", F.col("sales") - F.col("prev_day_sales"))
 .withColumn("next_day_sales", F.lead("sales", 1).over(by_store_day))
 .show())

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Frames: running totals & moving averages
# -----------------------------------------------------------------------------
# rowsBetween(start, end) picks WHICH neighbours to aggregate over:
#   Window.unboundedPreceding -> from the first row of the partition
#   Window.currentRow (= 0)   -> up to this row
#   -2                        -> 2 rows before this one
#
#   running total     : rowsBetween(unboundedPreceding, currentRow)
#   3-day moving avg  : rowsBetween(-2, currentRow)
#
# PREDICT: for Delhi on 2025-09-02, what are running_total and moving_avg_3d?

running = by_store_day.rowsBetween(Window.unboundedPreceding, Window.currentRow)
last_3 = by_store_day.rowsBetween(-2, Window.currentRow)

(daily
 .withColumn("running_total", F.sum("sales").over(running))
 .withColumn("moving_avg_3d", F.round(F.avg("sales").over(last_3), 1))
 .show())

# Gotcha: if you orderBy WITHOUT rowsBetween, aggregates like sum() default
# to a running total ("range from start to current row"), not the whole
# partition. Surprising! Cell 2 had NO orderBy, so it summed everything.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — De-duplication with row_number (you'll use this constantly)
# -----------------------------------------------------------------------------
# The retail dataset has some order_ids that appear more than once.
# dropDuplicates(["order_id"]) keeps an ARBITRARY copy. When you need to
# control WHICH copy survives (e.g. latest, highest, most complete), use:
#
#   row_number() over (partition by key order by <preference>) == 1

retail = spark.read.option("header", True).csv(f"{DATA}/retail/retail_dataset.csv")

dupes = retail.groupBy("order_id").count().filter("count > 1")
print("order_ids that appear more than once:", dupes.count())
retail.join(dupes, "order_id", "left_semi").orderBy("order_id") \
      .select("order_id", "customer_id", "product_name", "quantity", "price", "order_status").show(6)

# Preference: keep the row with a quantity filled in; tie-break on product_id
# so the result is the same every time you run it (deterministic!).
keep_best = Window.partitionBy("order_id").orderBy(
    F.col("quantity").isNull().asc(),   # False (has quantity) sorts first
    F.col("product_id"),
)
deduped = (retail
           .withColumn("rn", F.row_number().over(keep_best))
           .filter("rn = 1")
           .drop("rn"))

print(f"Before: {retail.count()} rows   After: {deduped.count()} rows   "
      f"Distinct ids: {retail.select('order_id').distinct().count()}")

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. For each country in `employees`, rank employees by salary (highest = 1)
#     using dense_rank. Show the top 2 per country.
#
# E2. Add a column `salary_gap_to_next` = this salary minus the next-highest
#     salary in the same department (hint: lead over desc salary).
#
# E3. In `daily`, compute each day's share of the store's TOTAL sales over
#     all 4 days, as a percentage. (No orderBy in the window — why?)
#
# E4. Using `deduped`, find each customer's FIRST order (smallest order_id)
#     with row_number. How many customers are there?
#
# E5. (Thinking) Cell 6's gotcha: why does adding orderBy change what
#     F.sum().over(window) returns?
#
# Next up — Lesson 05: Spark SQL.

# COMMAND ----------

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark.stop()
