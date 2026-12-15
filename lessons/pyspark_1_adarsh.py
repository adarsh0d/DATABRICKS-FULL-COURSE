import os
from pyspark.sql import SparkSession

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark = (
        SparkSession.builder
        .appName("SparkSession_1")
        .master("local[*]")
        .getOrCreate()

    )
    spark.sparkContext.setLogLevel("ERROR")

print("Spark version:", spark.version);

#Read a csv
import os
DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "orders.csv") \
    if "__file__" in globals() else "/Volumes/main/default/raw/orders.csv"

orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(DATA_PATH)
)
orders.printSchema()

print("Row count:", orders.count())
orders.show(10, truncate=False)

#Transformations vs Actions (the most important idea in Spark)
from pyspark.sql import functions as F
laptops = orders.filter(F.col("product") == "Laptop")
print(type(laptops))
laptops.explain()
laptops.show(5)

#pick columns

orders.select("order_id",
    F.col("product"),
    F.upper(F.col("country")).alias("country_upper")
).show(5)

#filter

orders.filter(
    (F.col("status") == "Done") & (F.col("country") == "India")
).select("order_id", "product", "status", "country").show()

print("Same count?",
      orders.filter(F.col("status") == "Done").count()
      == orders.where(F.col("status") == "Done").count())

#null and inconsistent value

orders.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in orders.columns
]).show()

#aggregation

(orders.groupBy("product")
    .agg(
        F.count("*").alias("num_orders"),
        F.countDistinct("country").alias("num_country_spellings")
    )
    .orderBy(F.desc("num_orders"))
    .show()
    )

    if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark.stop()