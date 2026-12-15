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


employees = employees.unionByName(spark.createDataFrame(
    [(111, "Kabir", "IN", 75000, 10)], employees.schema
))

# group by window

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
    .show()    
    
)

#radnking

by_dept_salary = Window.partitionBy("dept_id").orderBy(F.desc("salary"))

(employees
.withColumn("row_number", F.row_number().over(by_dept_salary))
.withColumn("rank", F.rank().over(by_dept_salary))
.withColumn("dense_rank", F.dense_rank().over(by_dept_salary))
.orderBy("dept_id", "row_number")
.show()
)

#top n per group

(employees
.withColumn("rnk", F.rank().over(by_dept_salary))
.filter(F.col("rnk") == 1)
.select("dept_id", "emp_name", "salary")
.orderBy("dept_id")
.show()
)

#cell 5

daily = spark.createDataFrame([
    ("Delhi",  "2025-09-01", 100), ("Delhi",  "2025-09-02", 140),
    ("Delhi",  "2025-09-03",  90), ("Delhi",  "2025-09-04", 160),
    ("Mumbai", "2025-09-01", 200), ("Mumbai", "2025-09-02", 180),
    ("Mumbai", "2025-09-03", 220), ("Mumbai", "2025-09-04", 260),
], "store STRING, day STRING, sales INT").withColumn("day", F.to_date("day"))


by_store_day = Window.partitionBy("store").orderBy("day")

(
    daily
    .withColumn("prev_day_sales", F.lag("sales", 1).over(by_store_day))
    .withColumn("change", F.col("sales") - F.col("prev_day_sales"))
    .withColumn("next_day_sales", F.lead("sales", 1).over(by_store_day))
    .show()

)

running = by_store_day.rowsBetween(Window.unboundedPreceding, Window.currentRow)

last_3 = by_store_day.rowsBetween(-2, Window.currentRow)

(daily
.withColumn("running_total", F.sum("sales").over(running))
.withColumn("moving_avg_3d", F.round(F.avg("sales").over(last_3), 1))
.show()
)

#de-duplication

retail = spark.read.option("header", True).csv(f"{DATA}/retail/retail_dataset.csv")

dupes = retail.groupBy("order_id").count().filter("count>1")

print("order_ids that appear more then once:", dupes.count())

retail.join(dupes, "order_id", "left_semi").orderBy("order_id") \
      .select("order_id", "customer_id", "product_name", "quantity", "price", "order_status").show(6)


#keep best

keep_best = Window.partitionBy("order_id").orderBy(
    F.col("quantity").isNull().asc(),
    F.col("product_id")
)
deduped = (retail
.withColumn("rn", F.row_number().over(keep_best))
.filter("rn = 1")
.drop("rn")
)
print(f"Before: {retail.count()} rows   After: {deduped.count()} rows   "
      f"Distinct ids: {retail.select('order_id').distinct().count()}")
