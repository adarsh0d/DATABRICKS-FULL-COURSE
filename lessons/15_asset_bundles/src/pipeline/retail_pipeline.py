# Databricks notebook source
# =============================================================================
# LESSON 15 — BUNDLE PIPELINE SOURCE (copy of Lesson 09, tables renamed l15_)
# =============================================================================
#
# ⚠️ DON'T RUN THIS NOTEBOOK DIRECTLY. It only works INSIDE a pipeline.
#    The bundle (resources/retail_pipeline.yml) creates the pipeline that runs this file.
#
# This is Lesson 08's medallion pipeline, rewritten DECLARATIVELY:
#   Lesson 08 (imperative): "read this, then clean, then write that, in this order"
#   Here     (declarative): "this table IS this query" — the platform works out
#                           the order, runs it, retries it, and tracks quality.
#
# Two kinds of tables:
#   STREAMING TABLE    reads only NEW data each run (Auto Loader, Lesson 07)
#                      -> bronze: files arrive, each is processed exactly once
#   MATERIALIZED VIEW  the stored result of a query, kept up to date
#                      -> silver/gold: dedupe, joins, aggregates over all data
#
# EXPECTATIONS replace Lesson 08's check() function:
#   @dp.expect          keep bad rows, but COUNT them (a warning)
#   @dp.expect_or_drop  remove bad rows, and count them
#   @dp.expect_or_fail  stop the whole update (bad data must not get through)

# COMMAND ----------

from pyspark import pipelines as dp      # older code: `import dlt` — same ideas, dlt.table etc.
from pyspark.sql import Window
from pyspark.sql import functions as F

# The pipeline's settings pass in where the raw files are (set in resources/retail_pipeline.yml).
SOURCE = spark.conf.get("source_path")

# COMMAND ----------

# =============================================================================
# BRONZE — streaming tables: each file is read exactly once
# =============================================================================
# Lesson 08 wrote retail_dataset.csv AND customer_dataset.json into the SAME
# folder, so each table uses pathGlobFilter to pick only its own files.

@dp.table(comment="Raw orders, exactly as received (+ ingest metadata)")
def l15_bronze_orders():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("pathGlobFilter", "*.csv")
            .load(SOURCE)
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_name")))

@dp.table(comment="Raw customers, exactly as received (+ ingest metadata)")
def l15_bronze_customers():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("pathGlobFilter", "*.json")
            .load(SOURCE)
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_name")))

# COMMAND ----------

# =============================================================================
# SILVER — the SAME cleaning functions as Lesson 08
# =============================================================================
# (Copied here because a pipeline can't import another notebook's functions.
#  In a real project they'd live in a shared .py module both can import.)

def parse_multi_format_date(col_name, formats):
    return F.coalesce(*[F.try_to_date(F.trim(F.col(col_name)), fmt) for fmt in formats])

ORDER_DATE_FORMATS = ["yyyy-MM-dd", "MM-dd-yyyy", "dd/MM/yyyy", "d-MMM-yyyy"]
SIGNUP_FORMATS = ["yyyy-MM-dd", "yyyy/MM/dd", "dd/MM/yyyy", "d-MMM-yyyy"]

def clean_orders(df):
    dedupe = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc(), "product_id")
    return (
        df
        .withColumn("order_id", F.col("order_id").try_cast("int"))
        .withColumn("order_date", parse_multi_format_date("order_date", ORDER_DATE_FORMATS))
        .withColumn("price", F.regexp_replace("price", r"[$,]", "").try_cast("double"))
        .withColumn("quantity", F.col("quantity").try_cast("int"))
        .withColumn("quantity", F.when(F.col("quantity") > 0, F.col("quantity")))
        .withColumn("price", F.when(F.col("price") > 0, F.col("price")))
        .withColumn("category", F.initcap(F.trim("category")))
        .withColumn("product_name", F.initcap(F.trim("product_name")))
        .withColumn("payment_type", F.lower(F.trim("payment_type")))
        .withColumn("order_status", F.lower(F.trim("order_status")))
        .withColumn("is_returned", F.lower(F.trim("returned")) == "yes")
        .withColumn("amount", F.round(F.col("quantity") * F.col("price"), 2))
        .withColumn("order_month", F.date_format("order_date", "yyyy-MM"))
        .withColumn("_rn", F.row_number().over(dedupe))
        .filter("_rn = 1")
        .drop("_rn", "returned", "customer_name", "_rescued_data")
    )

def clean_customers(df):
    g = F.lower(F.trim("gender"))
    age = F.col("age").try_cast("double")       # Auto Loader reads JSON values as strings
    return (
        df
        .withColumn("gender", F.when(g.isin("m", "male"), "M").when(g.isin("f", "female"), "F"))
        .withColumn("age", F.when(age.between(0, 120), age.cast("int")))
        .withColumn("city", F.initcap(F.trim("city")))
        .replace({"Bangalore": "Bengaluru"}, subset=["city"])
        .withColumn("loyalty_tier", F.coalesce(F.initcap(F.trim("loyalty_tier")), F.lit("Unknown")))
        .withColumn("signup_date", parse_multi_format_date("signup_date", SIGNUP_FORMATS))
        .dropDuplicates(["customer_id"])
        .drop("_rescued_data")
    )

# Materialized views, because dedupe (row_number over ALL rows) needs the whole
# table — a streaming table only sees the new rows.
#
# Reading another pipeline table: spark.read.table("name"). The pipeline sees
# this dependency and runs l15_bronze_orders FIRST. You never write the order.

@dp.materialized_view(comment="Clean, typed, de-duplicated orders")
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect("order_date_parsed", "order_date IS NOT NULL")
@dp.expect("has_amount", "amount IS NOT NULL")            # Lesson 08: ~5% fail; we keep them
@dp.expect_or_fail("dates_in_range", "order_date IS NULL OR order_date BETWEEN '2025-07-01' AND '2025-12-31'")
def l15_silver_orders():
    return clean_orders(spark.read.table("l15_bronze_orders"))

@dp.materialized_view(comment="Clean, de-duplicated customers")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect("known_tier", "loyalty_tier <> 'Unknown'")
def l15_silver_customers():
    return clean_customers(spark.read.table("l15_bronze_customers"))

# COMMAND ----------

# =============================================================================
# GOLD — business tables (same as Lesson 08)
# =============================================================================

def valid_sales():
    return (spark.read.table("l15_silver_orders")
            .filter(~F.col("order_status").isin("cancelled", "returned")
                    & ~F.col("is_returned") & F.col("amount").isNotNull()))

@dp.materialized_view(comment="Valid-sales revenue per month and category")
def l15_gold_monthly_category_revenue():
    return (valid_sales().groupBy("order_month", "category")
            .agg(F.count("*").alias("orders"), F.round(F.sum("amount"), 2).alias("revenue")))

@dp.materialized_view(comment="Return rate per category, all orders")
def l15_gold_category_return_rate():
    return (spark.read.table("l15_silver_orders").groupBy("category")
            .agg(F.count("*").alias("orders"),
                 F.sum(F.col("is_returned").cast("int")).alias("returned"),
                 F.round(100 * F.avg(F.col("is_returned").cast("int")), 1).alias("return_rate_pct")))

@dp.materialized_view(comment="Lifetime value per customer, ranked within loyalty tier")
def l15_gold_customer_value():
    by_tier = Window.partitionBy("loyalty_tier").orderBy(F.desc("lifetime_value"))
    customers = spark.read.table("l15_silver_customers").select("customer_id", "city", "loyalty_tier")
    return (valid_sales().groupBy("customer_id")
            .agg(F.count("*").alias("orders"),
                 F.round(F.sum("amount"), 2).alias("lifetime_value"),
                 F.max("order_date").alias("last_order"))
            .join(customers, "customer_id", "left")
            .withColumn("rank_in_tier", F.dense_rank().over(by_tier)))
