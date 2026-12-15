# Databricks notebook source
# =============================================================================
# LESSON 02 — Cleaning dirty data: types, bad values, dates, nulls
# =============================================================================
#
# In Lesson 01 you FOUND the mess in orders.csv. Now you FIX it.
# By the end you will have a clean table saved as Parquet.
#
# Same teaching mode as before:
#   * read the comments, answer the PREDICT line in your head, then run.
#   * EXERCISES at the bottom -> ask Claude "check my lesson 02 exercises".
#
# Run on your Mac:   python3 lessons/02_data_cleaning.py
#
# THE GOLDEN RULE OF CLEANING
#   1. Read raw data as STRINGS (never lose information on the way in).
#   2. Fix text problems (spaces, spellings, words-as-numbers).
#   3. THEN convert to real types (int, double, date).
#   4. Decide what to do with what's still broken (drop it, fill it, flag it).
#   5. Measure: how many rows did each step change?

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup (you know this one from Lesson 01)
# -----------------------------------------------------------------------------
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark = (
        SparkSession.builder
        .appName("Lesson02-DataCleaning")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

HERE = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else None
DATA_PATH = os.path.join(HERE, "..", "orders.csv") if HERE else "/Volumes/main/default/raw/orders.csv"
OUTPUT_PATH = os.path.join(HERE, "output", "orders_clean") if HERE else "/Volumes/main/default/clean/orders_clean"

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Read with an EXPLICIT schema (all strings)
# -----------------------------------------------------------------------------
# In Lesson 01 we used inferSchema=True and let Spark guess. Two problems:
#   * Spark has to read the file TWICE (once to guess, once to load).
#   * Its guess is fragile: one "ten" changed the whole price column.
#
# Professionals write the schema themselves. For RAW data we read every column
# as a string on purpose, so nothing is lost or silently turned into null.
#
# A schema can be written as a short DDL string: "col TYPE, col TYPE, ..."

RAW_SCHEMA = """
    order_id STRING, order_date STRING, product STRING, quantity STRING,
    price STRING, payment_method STRING, status STRING, country STRING,
    delivery_date STRING
"""

raw = spark.read.option("header", True).schema(RAW_SCHEMA).csv(DATA_PATH)
raw.printSchema()
print("Raw rows:", raw.count())

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Why you can't just .cast() dirty data (ANSI mode)
# -----------------------------------------------------------------------------
# .cast("int") converts a column's type. But what happens to "ten"?
#
# Spark 4 runs in ANSI mode by default (like a real SQL database):
# a bad cast is an ERROR that stops the whole job, instead of quietly
# becoming null. That's safer: you find out about bad data immediately.
#
# PREDICT: will the cast below succeed or crash?
#
# (When it crashes, Spark also prints a long red Java "ERROR Executor" log
#  above our message. That's expected here; our try/except catches it.)

try:
    raw.select(F.col("price").cast("double")).collect()
    print("Cast worked")
except Exception as e:
    print("Cast FAILED ->", type(e).__name__)
    print(str(e).splitlines()[0][:150])

# try_cast() is the polite version: a value it can't convert becomes NULL
# instead of crashing. Use it when you EXPECT some values to be bad.
raw.select(
    "price",
    F.col("price").try_cast("double").alias("price_try_cast"),
).distinct().show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — withColumn: change a column (or add a new one)
# -----------------------------------------------------------------------------
# df.withColumn("name", expression)
#   * if "name" exists  -> it is REPLACED
#   * if it doesn't     -> a new column is ADDED
# DataFrames are immutable: withColumn returns a NEW DataFrame. That's why we
# keep reassigning (df = df.withColumn(...)) or chain the calls.
#
# Step 1: trim spaces from every text column. Real data always has
# "India " vs "India" somewhere, even if you can't see it.

df = raw
for c in raw.columns:
    df = df.withColumn(c, F.trim(F.col(c)))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — Fix numbers written as words, then cast
# -----------------------------------------------------------------------------
# try_cast would turn "five" into NULL — but we KNOW "five" means 5!
# Don't throw away information you can rescue. Translate first, cast second.
#
# F.when(condition, value).when(...).otherwise(fallback)
#   is Spark's if / elif / else. It is one of the most-used functions.

WORD_TO_NUMBER = {"one": "1", "two": "2", "three": "3", "four": "4", "five": "5",
                  "six": "6", "seven": "7", "eight": "8", "nine": "9", "ten": "10"}

def words_to_digits(col_name):
    """'five' -> '5', anything else unchanged. Works for any column."""
    # .replace() on a DataFrame maps exact values; here we build it with F.when
    expr = F.col(col_name)
    for word, digit in WORD_TO_NUMBER.items():
        expr = F.when(F.lower(F.col(col_name)) == word, F.lit(digit)).otherwise(expr)
    return expr

df = (
    df
    .withColumn("quantity", words_to_digits("quantity").try_cast("int"))
    .withColumn("price",    words_to_digits("price").try_cast("double"))
    .withColumn("order_id", F.col("order_id").try_cast("int"))
)

df.select("order_id", "quantity", "price").printSchema()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Values that are the right TYPE but still WRONG
# -----------------------------------------------------------------------------
# price = -100 is a perfectly valid double... and a perfectly impossible price.
# Type checks don't catch business-rule problems. You have to write the rules.
#
# Rule: a price or quantity must be > 0. Otherwise we don't know the real
# value, so we set it to NULL (unknown) rather than guess.
#
# PREDICT: how many rows have price = -100? (Hint: look at Lesson 01's output.)

print("Negative prices:", df.filter(F.col("price") < 0).count())

df = (
    df
    .withColumn("price",    F.when(F.col("price") > 0, F.col("price")))      # no otherwise -> NULL
    .withColumn("quantity", F.when(F.col("quantity") > 0, F.col("quantity")))
)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — Dates: string -> real DateType
# -----------------------------------------------------------------------------
# The dates look like "18-05-2023" -> day-month-year -> pattern "dd-MM-yyyy".
#   dd = day, MM = month (CAPITAL M! lowercase mm = minutes), yyyy = year
#
# "32-13-2022" is impossible (day 32, month 13). to_date() would crash in
# ANSI mode, so we use try_to_date(): impossible dates become NULL.
#
# Why bother converting? Real dates let you do date math (datediff, year(),
# month(), date ranges) and sort correctly. As strings, "02-01-2025" sorts
# BEFORE "31-12-2020". As dates, it doesn't.

DATE_FORMAT = "dd-MM-yyyy"

df = (
    df
    .withColumn("order_date",    F.try_to_date("order_date",    DATE_FORMAT))
    .withColumn("delivery_date", F.try_to_date("delivery_date", DATE_FORMAT))
)

bad_dates = raw.filter(
    F.try_to_date(F.trim("order_date"), DATE_FORMAT).isNull()
).select("order_date").distinct()
print("Order dates Spark could not parse:")
bad_dates.show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Standardise categories (one thing = one spelling)
# -----------------------------------------------------------------------------
# "Ind" and "India" are the same country. "Done" and "Completed" are the same
# status. If you don't fix this, every groupBy gives the WRONG answer.
#
# For a simple lookup, DataFrame.replace(dict, subset=[col]) is the cleanest
# tool: it swaps exact matches and leaves everything else alone.

print("Before:")
df.groupBy("status").count().orderBy("status").show()

df = (
    df
    .replace({"Ind": "India"}, subset=["country"])
    .replace({"Done": "Completed"}, subset=["status"])
)

print("After:")
df.groupBy("status").count().orderBy("status").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 9 — Nulls: drop, fill, or keep?
# -----------------------------------------------------------------------------
# There is no single right answer — it depends on what the column MEANS:
#
#   order_id null     -> DROP the row. An order you can't identify is useless
#                        (you can't join it, update it, or de-duplicate it).
#   product / payment -> FILL with "Unknown". The order still happened; we
#                        just don't know this detail. Keeping it keeps
#                        revenue totals honest.
#   price / quantity  -> KEEP as NULL. Filling with 0 would be a lie that
#                        silently drags averages down.
#
# dropna(subset=[...])   drops rows where ANY of those columns is null
# fillna({col: value})   fills nulls column by column
#
# PREDICT: how many rows will be left after dropping null order_ids?

before = df.count()
df = df.dropna(subset=["order_id"])
print(f"Dropped {before - df.count()} rows with no order_id -> {df.count()} left")

df = df.fillna({"product": "Unknown", "payment_method": "Unknown"})

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 10 — Add useful new columns
# -----------------------------------------------------------------------------
# Now that types are right, we can do real math.
#   total_amount  = quantity * price  (null if either is null — that's correct!)
#   delivery_days = days between order and delivery
#   is_valid_delivery = False when the parcel "arrived" before it was ordered

df = (
    df
    .withColumn("total_amount", F.round(F.col("quantity") * F.col("price"), 2))
    .withColumn("delivery_days", F.datediff("delivery_date", "order_date"))
    .withColumn("is_valid_delivery",
                F.when(F.col("delivery_days").isNull(), F.lit(None).cast("boolean"))
                 .otherwise(F.col("delivery_days") >= 0))
)

df.select("order_id", "order_date", "delivery_date",
          "delivery_days", "is_valid_delivery", "total_amount").show(10)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 11 — Data quality report: prove the cleaning worked
# -----------------------------------------------------------------------------
# Never just say "I cleaned it". Show the numbers.

df.printSchema()

df.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in
    ["order_id", "order_date", "product", "quantity", "price", "payment_method", "delivery_date"]
]).show()

print("Countries now:")
df.groupBy("country").count().orderBy(F.desc("count")).show()

print("Deliveries that arrived BEFORE the order date:",
      df.filter(F.col("is_valid_delivery") == False).count())

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 12 — Save the clean data as Parquet
# -----------------------------------------------------------------------------
# Why Parquet and not CSV?
#   * it stores the SCHEMA -> no more guessing types on read
#   * it's COLUMNAR -> reading 2 of 12 columns only reads those 2 from disk
#   * it's COMPRESSED -> much smaller files
# (Delta Lake, which you'll meet later, is Parquet + a transaction log.)
#
# mode("overwrite") replaces old output; the default ("error") refuses to run
# if the folder already exists.
#
# Note: Spark writes a FOLDER, not one file — one part-file per partition.

df.write.mode("overwrite").parquet(OUTPUT_PATH)

clean = spark.read.parquet(OUTPUT_PATH)
print("Read back from Parquet — schema came with it, no inferSchema needed:")
clean.printSchema()
print("Clean rows:", clean.count())

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Using `clean`, find total revenue (sum of total_amount) per country,
#     biggest first. Use F.sum and .alias("revenue").
#
# E2. Add a column `order_year` with F.year("order_date"), then count orders
#     per year. How many orders have a NULL year, and why?
#
# E3. Count how many rows have is_valid_delivery == False. For those rows,
#     what would YOU do: drop them, set delivery_date to null, or keep them
#     with the flag? Write one sentence explaining your choice.
#
# E4. In Cell 9 we filled product with "Unknown" but left price as NULL.
#     What would go wrong if we did df.fillna({"price": 0}) and then
#     computed the average price?
#
# E5. (Challenge) Write a function `clean_orders(raw_df)` that runs cells
#     4–10 and returns the clean DataFrame. Call it on `raw` and check the
#     count matches. (This is how lesson code becomes pipeline code.)
#
# Next up — Lesson 03: joins (combining orders with customers/products).

# COMMAND ----------

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark.stop()
