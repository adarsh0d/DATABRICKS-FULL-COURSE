# Databricks notebook source
# =============================================================================
# LESSON 03 — Joins: combining DataFrames
# =============================================================================
#
# Real data lives in many tables: orders in one, customers in another,
# products in a third. A JOIN glues rows together using a shared KEY column.
#
# You will learn:
#   * inner / left / right / full / semi / anti joins — and when to use each
#   * the 3 classic join bugs: duplicate columns, exploding rows, null keys
#   * broadcast joins (the #1 join performance trick)
#
# Datasets: lessons/data/SPARK SQL DATASET/{employees,departments}.csv
#           lessons/data/retail/{retail_dataset.csv, customer_dataset.json}
#           + tiny DataFrames we build by hand so you can SEE every row.
#
# Run on your Mac:   python3 lessons/03_joins.py

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark = (SparkSession.builder.appName("Lesson03-Joins")
             .master("local[*]").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else None
DATA = os.path.join(HERE, "data") if HERE else "/Volumes/workspace/default/course"

employees = (spark.read.option("header", True)
             .schema("emp_id INT, emp_name STRING, country STRING, salary INT, dept_id INT")
             .csv(f"{DATA}/SPARK SQL DATASET/employees.csv"))
departments = (spark.read.option("header", True)
               .schema("dept_id INT, dept_name STRING, location STRING")
               .csv(f"{DATA}/SPARK SQL DATASET/departments.csv"))

employees.show()
departments.show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Your first join (inner)
# -----------------------------------------------------------------------------
#   left_df.join(right_df, on=<key>, how=<type>)
#
# INNER join = keep only rows whose key exists on BOTH sides.
# Passing the key as a STRING ("dept_id") tells Spark the column has the same
# name on both sides, and it keeps just ONE copy of it in the result.

emp_with_dept = employees.join(departments, on="dept_id", how="inner")
emp_with_dept.select("emp_name", "dept_name", "location", "salary").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Build tiny tables by hand: spark.createDataFrame
# -----------------------------------------------------------------------------
# To understand join TYPES you need tables where some keys DON'T match.
# createDataFrame(list_of_tuples, schema) is perfect for small test data
# (you'll use it a lot for unit tests later).
#
# Look carefully:
#   * customer c4 (Dev) has NO orders
#   * order o5 belongs to c9 — a customer who doesn't exist
#   * order o6 has a NULL customer_id

customers = spark.createDataFrame(
    [("c1", "Anita"), ("c2", "John"), ("c3", "Meera"), ("c4", "Dev")],
    "customer_id STRING, name STRING",
)
orders = spark.createDataFrame(
    [("o1", "c1", 100.0), ("o2", "c1", 250.0), ("o3", "c2", 80.0),
     ("o4", "c3", 40.0), ("o5", "c9", 999.0), ("o6", None, 15.0)],
    "order_id STRING, customer_id STRING, amount DOUBLE",
)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — All 6 join types side by side
# -----------------------------------------------------------------------------
# PREDICT the row count of each one BEFORE running:
#
#   inner      only matches                         -> ?
#   left       all customers (+ orders if any)      -> ?
#   right      all orders (+ customer if any)       -> ?
#   full       everything from both sides           -> ?
#   left_semi  customers WHO HAVE an order          -> ?  (columns: left side only)
#   left_anti  customers WHO HAVE NO order          -> ?  (columns: left side only)

for how in ["inner", "left", "right", "full", "left_semi", "left_anti"]:
    result = customers.join(orders, on="customer_id", how=how)
    print(f"--- {how}: {result.count()} rows")
    result.orderBy("customer_id").show()

# What to notice:
#   * left: Dev (c4) appears with NULL order columns -> "customer with no orders"
#   * right: o5 (c9) and o6 (NULL) appear with NULL name -> "orphan orders"
#   * semi vs inner: semi returns each customer ONCE, even though Anita has 2
#     orders, and adds no columns. It's a FILTER ("where exists"), not a merge.
#   * anti is the data-quality detective: "what's missing on the other side?"

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — Bug #1: duplicate column names
# -----------------------------------------------------------------------------
# If you join with an EXPRESSION instead of a string, Spark keeps BOTH key
# columns. Then selecting "customer_id" is ambiguous and crashes.

joined = customers.join(orders, customers.customer_id == orders.customer_id, "inner")
print("Columns:", joined.columns)   # customer_id appears twice!

try:
    joined.select("customer_id").show()
except Exception as e:
    print("ERROR ->", str(e).splitlines()[0][:120])

# Fix A: join on the column NAME (on="customer_id") when names match.
# Fix B: alias both sides and say exactly which one you mean:
c, o = customers.alias("c"), orders.alias("o")
c.join(o, F.col("c.customer_id") == F.col("o.customer_id")) \
 .select("c.customer_id", "c.name", "o.order_id", "o.amount").show()
# Use Fix B when the key columns have DIFFERENT names (e.g. cust_id vs id),
# or when you join a table to itself.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Bug #2: duplicate keys make rows EXPLODE
# -----------------------------------------------------------------------------
# A join produces one output row for EVERY matching PAIR.
# If key "c1" appears 2 times on the left and 3 times on the right,
# you get 2 x 3 = 6 rows. Totals silently double or triple.
#
# PREDICT: how many rows will the join below return?

left = spark.createDataFrame([("c1", "home"), ("c1", "work")], "customer_id STRING, address STRING")
right = spark.createDataFrame([("c1", 10.0), ("c1", 20.0), ("c1", 30.0)], "customer_id STRING, amount DOUBLE")

exploded = left.join(right, "customer_id")
exploded.show()
print("Real revenue is 60. Sum after join:", exploded.agg(F.sum("amount")).first()[0])

# Rule: before a join, know which side has UNIQUE keys. Check it:
#   df.groupBy("key").count().filter("count > 1").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — Bug #3: NULL keys never match
# -----------------------------------------------------------------------------
# In SQL logic, NULL == NULL is not TRUE (it's "unknown"). So rows with a
# NULL key never join to anything — order o6 vanished from the inner join
# in Cell 4 without any warning.
#
# If you genuinely want NULL to match NULL, use eqNullSafe (SQL: <=>).

a = spark.createDataFrame([(None, "left row")], "k STRING, v1 STRING")
b = spark.createDataFrame([(None, "right row")], "k STRING, v2 STRING")
print("== join:      ", a.join(b, a.k == b.k).count(), "rows")
print("eqNullSafe join:", a.join(b, a.k.eqNullSafe(b.k)).count(), "rows")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Broadcast joins: the #1 performance trick
# -----------------------------------------------------------------------------
# Normally a join SHUFFLES both tables across the network so matching keys
# land on the same machine (expensive — remember "Exchange" from Lesson 01).
#
# If one table is SMALL (a lookup table: departments, countries, products),
# Spark can instead send a full copy of it to every machine. The big table
# never moves. That's a BROADCAST join.
#
# Spark does this automatically for tables under ~10 MB
# (spark.sql.autoBroadcastJoinThreshold), but you can force it with a hint.
#
# Look in the plan for "BroadcastHashJoin" (good) vs "SortMergeJoin" (shuffle).

employees.join(F.broadcast(departments), "dept_id").explain()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 9 — Real world: orders + customers -> revenue by loyalty tier
# -----------------------------------------------------------------------------
# The retail dataset is messy (Lesson 02 skills needed!):
#   price looks like "339.97" OR "$380.61"
#   loyalty_tier is "Gold", "silver", "Silver"...
# Clean the columns you need, THEN join.

retail = spark.read.option("header", True).csv(f"{DATA}/retail/retail_dataset.csv")
cust = spark.read.json(f"{DATA}/retail/customer_dataset.json")

retail_clean = (
    retail
    .withColumn("price", F.regexp_replace("price", r"\$", "").try_cast("double"))
    .withColumn("quantity", F.col("quantity").try_cast("int"))
    .filter((F.col("quantity") > 0) & (F.col("price") > 0))
    .withColumn("amount", F.col("quantity") * F.col("price"))
)
cust_clean = cust.withColumn("loyalty_tier", F.initcap(F.trim("loyalty_tier")))

# Data-quality check BEFORE joining: is customer_id unique in cust? (Bug #2)
print("Duplicate customer ids:",
      cust_clean.groupBy("customer_id").count().filter("count > 1").count())

# Any orders whose customer is missing? (left_anti = the detective)
print("Orders with unknown customer:",
      retail_clean.join(cust_clean, "customer_id", "left_anti").count())

(
    retail_clean
    .join(F.broadcast(cust_clean.select("customer_id", "loyalty_tier")), "customer_id", "left")
    .groupBy("loyalty_tier")
    .agg(F.count("*").alias("orders"),
         F.round(F.sum("amount"), 2).alias("revenue"),
         F.round(F.avg("amount"), 2).alias("avg_order"))
    .orderBy(F.desc("revenue"))
    .show()
)

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Using employees and departments: show each department's name with its
#     number of employees and average salary.
#
# E2. Add a department ("60", "Legal", "Paris") with createDataFrame and
#     union it onto departments. Which join type shows departments that have
#     NO employees? Write it.
#
# E3. Using Cell 3's tables, find the total amount per customer NAME,
#     including Dev with 0 (hint: left join, then F.coalesce(sum, F.lit(0))).
#
# E4. In Cell 6, how would you fix the explosion if you only wanted the
#     total amount per customer? (Hint: aggregate BEFORE joining.)
#
# E5. (Thinking) Why does left_semi never cause row explosion, even when the
#     right side has duplicate keys?
#
# Next up — Lesson 04: window functions.

# COMMAND ----------

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark.stop()
