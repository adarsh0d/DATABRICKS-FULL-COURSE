#Lesson2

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


RAW_SCHEMA = """
    order_id STRING, order_date STRING, product STRING, quantity STRING,
    price STRING, payment_method STRING, status STRING, country STRING,
    delivery_date STRING
"""

raw = spark.read.option("header", True).schema(RAW_SCHEMA).csv(DATA_PATH)

raw.printSchema()
print("Raw rows:", raw.count())


#cast

try:
    raw.select(F.col("price").cast("double")).collect()
    print("Cast worked")
except Exception as e:
    print("Cast Failed ->", type(e).__name__)
    print(str(e).splitlines()[0][:150])

raw.select(
    "price",
    F.col("price").try_cast("double").alias("price_try_cast")).distinct().show()

#cell5

df = raw
for c in raw.columns:
    df = df.withColumn(c, F.trim(F.col(c)))

WORD_TO_NUMBER = {"one": "1", "two": "2", "three": "3", "four": "4", "five": "5",
                  "six": "6", "seven": "7", "eight": "8", "nine": "9", "ten": "10"}

def words_to_digits(col_name):
    """'five' -> '5', anything else unchanged. Works for any column."""
    expr = F.col(col_name)

    for word, digit in WORD_TO_NUMBER.items():
        expr = F.when(F.lower(F.col(col_name)) == word, F.lit(digit)).otherwise(expr)
    return expr

df = (
    df
    .withColumn("quantity", words_to_digits("quantity").try_cast("int"))
    .withColumn("price", words_to_digits("price").try_cast("double"))
    .withColumn("order_id", F.col("order_id").try_cast("int"))
)
df.select("order_id", "quantity", "price").printSchema()

#cell 6

df = (
    df
    .withColumn("price", F.when(F.col("price") > 0, F.col("price")))
    .withColumn("quantity", F.when(F.col("quantity") > 0, F.col("quantity")))
)

DATE_FORMAT = "dd-MM-yyyy"

df = (
    df
    .withColumn("order_date", F.try_to_date("order_date", DATE_FORMAT))
    .withColumn("delivery_date", F.try_to_date("delivery_date", DATE_FORMAT))
)

bad_dates = raw.filter(
    F.try_to_date(F.trim("order_date"), DATE_FORMAT).isNull()
).select("order_date").distinct()

print("Order dates Spark could not parse")
bad_dates.show()


#standardise categories

print("Before:")

df.groupBy("status").count().orderBy("status").show()

df = (
    df.
    replace({"Ind": "India"}, subset=["country"])
    .replace({ "Done": "Completed"}, subset=["status"])
)

print("After:")

df.groupBy("status").count().orderBy("status").show();

#nulls

before = df.count()
df = df.dropna(subset=["order_id"])
print(f"Dropped {before - df.count()} rows with no order_id -> {df.count()} left")

df = df.fillna({"product": "Unknown", "payment_method": "Unknown"})

#add useful new columns

df = (
    df
    .withColumn("total_amount", F.round(F.col("quantity") * F.col("price"), 2))
    .withColumn("delivery_days", F.datediff("delivery_date", "order_date"))
    .withColumn("is_valid_delivery",
        F.when(F.col("delivery_days").isNull(), F.lit(None).cast("boolean"))
        .otherwise(F.col("delivery_Days") >= 0)
    )
)
df.select("order_id", "order_date", "delivery_date", "delivery_days", "is_valid_delivery", "total_amount").show(10)

#data quality report

df.printSchema()

df.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in [
        "order_id", "order_date", "product", "quantity", "price", "payment_method", "delivery_date"
    ]
]).show()

print("Countries now:")

df.groupBy("country").count().orderBy(F.desc("count")).show()

print("Deliveries that arrived Before the order date",
    df.filter(F.col("is_valid_delivery") == False).count()
)