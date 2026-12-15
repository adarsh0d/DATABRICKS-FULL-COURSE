#joins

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

#your firs tjoin

emp_with_dept = employees.join(departments, on="dept_id", how="inner")

emp_with_dept.select("emp_name", "dept_name", "location", "salary").show()


#tiny tables

customers = spark.createDataFrame(
    [("c1", "Anita"), ("c2", "John"), ("c3", "Meera"), ("c4", "Dev")],
    "customer_id STRING, name STRING"
)

orders = spark.createDataFrame(
     [("o1", "c1", 100.0), ("o2", "c1", 250.0), ("o3", "c2", 80.0),
     ("o4", "c3", 40.0), ("o5", "c9", 999.0), ("o6", None, 15.0)],
    "order_id STRING, customer_id STRING, amount DOUBLE",
)

#all joins

for how in ["inner", "left", "right", "full", "left_semi", "left_anti"]:
    result = customers.join(orders, on="customer_id", how=how)
    print(f"--- {how}: {result.count()} rows")
    result.orderBy("customer_id").show()


joined = customers.join(orders, customers.customer_id == orders.customer_id, "inner")

print("Columns:", joined.columns)

try:
    joined.select("customer_id").show()
except Exception as e:
    print("Error->", str(e).splitlines()[0][:120])


#fix

c, o = customers.alias("c"), orders.alias("o")

c.join(o, F.col("c.customer_id") == F.col("o.customer_id")) \
.select("c.customer_id", "c.name", "o.order_id", "o.amount").show()

#duplicate keys

left = spark.createDataFrame([("c1", "home"), ("c1", "work")], "customer_id STRING, address STRING")
right = spark.createDataFrame([("c1", 10.0), ("c1", 20.0), ("c1", 30.0)], "customer_id STRING, amount DOUBLE")

exploded = left.join(right, "customer_id")
exploded.show()

print("Real revenue is 60. Sum after join:", exploded.agg(F.sum("amount")).first()[0])

#null keys never match

a = spark.createDataFrame([(None, "left row")], "k STRING, v1 STRING")
b = spark.createDataFrame([(None, "right row")], "k STRING, v2 STRING")

print("== join:  ", a.join(b, a.k == b.k).count(), "rows")

print("eqNullSafe join:", a.join(b, a.k.eqNullSafe(b.k)).count(), "rows")

#broadcast join

employees.join(F.broadcast(departments), "dept_id").explain()

#real world

retail = spark.read.option("header", True).csv(f"{DATA}/retail/retail_dataset.csv")
cust = spark.read.json(f"{DATA}/retail/customer_dataset.json")

retail_clean = (
    retail
    .withColumn("price", F.regexp_replace("price", r"\$", "").try_cast("double"))
    .withColumn("quantity", F.col("quantity").try_cast("int"))
    .filter((F.col("quantity")>0) & (F.col("price") > 0))
    .withColumn("amount", F.col("quantity") * F.col("price"))
)

cust_clean = cust.withColumn("loyalty", F.initcap(F.trim("loyalty_tier")))

print("Duplicate customer ids:",
    cust_clean.groupBy("customer_id").count().filter("count > 1").count()
)

print("Orders with unknown customers: ",
    retail_clean.join(cust_clean, "customer_id", "left_anti").count()
)
(
    retail_clean
    .join(F.broadcast(cust_clean.select("customer_id", "loyalty_tier")), "customer_id", "left")
    .groupBy("loyalty_tier")
    .agg(F.count("*").alias("orders"),
        F.round(F.sum("amount"), 2).alias("revenue"),
        F.round(F.avg("amount"), 2).alias("avg_order")
    )
    .orderBy(F.desc("revenue"))
    .show()
)