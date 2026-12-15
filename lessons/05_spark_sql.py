# Databricks notebook source
# =============================================================================
# LESSON 05 — Spark SQL: the same engine, a different language
# =============================================================================
#
# Everything you did with the DataFrame API you can also write as SQL.
# Both compile to the SAME optimised plan — pick whichever is clearer.
# In Databricks you'll see SQL everywhere (notebooks, dashboards, DLT, jobs),
# so being fluent in both is essential.
#
# You will learn:
#   * temp views: giving a DataFrame a name SQL can use
#   * SELECT / JOIN / GROUP BY / HAVING / CASE WHEN / CTEs / windows in SQL
#   * proving SQL and DataFrame code produce the same plan
#   * mixing them: F.expr, selectExpr
#   * parameterised queries (and why string formatting is dangerous)
#
# Run on your Mac:   python3 lessons/05_spark_sql.py

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark = (SparkSession.builder.appName("Lesson05-SparkSQL")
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

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Temp views: let SQL see your DataFrame
# -----------------------------------------------------------------------------
# SQL works on TABLE NAMES, not Python variables. A temp view gives a
# DataFrame a name for the lifetime of this SparkSession. It stores no data —
# it's just a name pointing at the DataFrame's plan.
#
# spark.sql(...) returns a normal DataFrame, so you can keep chaining.

employees.createOrReplaceTempView("employees")
departments.createOrReplaceTempView("departments")

spark.sql("SELECT * FROM employees WHERE salary > 70000 ORDER BY salary DESC").show()

# In a Databricks notebook you can also write a whole cell in SQL:
#   %sql
#   SELECT * FROM employees WHERE salary > 70000

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Same question, two languages, ONE plan
# -----------------------------------------------------------------------------
# "Average salary per department name, only departments averaging > 60000."
#
# HAVING filters AFTER grouping (WHERE filters BEFORE). In the DataFrame API,
# a .filter() placed after .agg() is the HAVING.

sql_df = spark.sql("""
    SELECT d.dept_name,
           COUNT(*)              AS headcount,
           ROUND(AVG(e.salary))  AS avg_salary
    FROM employees e
    JOIN departments d ON e.dept_id = d.dept_id
    GROUP BY d.dept_name
    HAVING AVG(e.salary) > 60000
    ORDER BY avg_salary DESC
""")

api_df = (employees.alias("e")
          .join(departments.alias("d"), F.col("e.dept_id") == F.col("d.dept_id"))
          .groupBy("d.dept_name")
          .agg(F.count("*").alias("headcount"),
               F.round(F.avg("e.salary")).alias("avg_salary"))
          .filter(F.col("avg_salary") > 60000)
          .orderBy(F.desc("avg_salary")))

sql_df.show()
api_df.show()

# PREDICT: will the two physical plans be (nearly) identical?
print("SQL plan:");  sql_df.explain()
print("API plan:");  api_df.explain()
# Same operators (BroadcastHashJoin, HashAggregate, Sort...). The optimiser
# (called Catalyst) doesn't care which language you wrote it in.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — CASE WHEN: SQL's if/else (= F.when in Python)
# -----------------------------------------------------------------------------

spark.sql("""
    SELECT emp_name, salary,
           CASE WHEN salary >= 80000 THEN 'High'
                WHEN salary >= 60000 THEN 'Mid'
                ELSE 'Entry' END AS band
    FROM employees
    ORDER BY salary DESC
""").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — CTEs (WITH ...): name your steps, read top to bottom
# -----------------------------------------------------------------------------
# A long query nested 4 levels deep is unreadable. A CTE lets you define
# named steps first, then use them — like variables in Python.
#
# Question: "Which employees earn more than their department's average?"

spark.sql("""
    WITH dept_avg AS (
        SELECT dept_id, AVG(salary) AS avg_salary
        FROM employees
        GROUP BY dept_id
    )
    SELECT e.emp_name, d.dept_name, e.salary, ROUND(a.avg_salary) AS dept_avg
    FROM employees e
    JOIN dept_avg a     ON e.dept_id = a.dept_id
    JOIN departments d  ON e.dept_id = d.dept_id
    WHERE e.salary > a.avg_salary
    ORDER BY d.dept_name
""").show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Window functions in SQL (Lesson 04, SQL style)
# -----------------------------------------------------------------------------
#   F.rank().over(Window.partitionBy("dept_id").orderBy(F.desc("salary")))
# is exactly:
#   RANK() OVER (PARTITION BY dept_id ORDER BY salary DESC)

spark.sql("""
    WITH ranked AS (
        SELECT e.*, d.dept_name,
               RANK() OVER (PARTITION BY e.dept_id ORDER BY e.salary DESC) AS rnk,
               SUM(e.salary) OVER (PARTITION BY e.dept_id)                 AS dept_payroll
        FROM employees e JOIN departments d USING (dept_id)
    )
    SELECT dept_name, emp_name, salary, dept_payroll
    FROM ranked
    WHERE rnk = 1
    ORDER BY salary DESC
""").show()
# Note: you can't filter on a window column in the same SELECT's WHERE,
# because WHERE runs BEFORE windows are computed. Hence the CTE.
# (Databricks SQL adds a QUALIFY clause as a shortcut for exactly this.)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — Mixing SQL into DataFrame code: F.expr and selectExpr
# -----------------------------------------------------------------------------
# Sometimes one SQL snippet is shorter than the Python version.
# F.expr("...") turns a SQL expression into a Column you can use anywhere.

(employees
 .selectExpr("emp_name", "salary", "salary * 12 AS annual", "upper(country) AS cc")
 # After selectExpr only these 4 columns exist — `country` is gone, so we
 # must use the new name `cc`. (Writing "country = 'IN'" here fails with
 # UNRESOLVED_COLUMN: a very common mistake after select.)
 .withColumn("is_india", F.expr("cc = 'IN'"))
 .filter("salary > 60000")            # filter() also accepts a SQL string
 .show())

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Parameterised queries: NEVER build SQL with f-strings
# -----------------------------------------------------------------------------
# Tempting:  spark.sql(f"SELECT * FROM employees WHERE country = '{user_input}'")
# If user_input is   IN' OR '1'='1   the WHERE becomes always-true and returns
# EVERY row. That's SQL injection — a real security bug.
#
# Instead pass values separately with named markers (:name). Spark treats
# them strictly as VALUES, never as SQL code.

user_input = "IN' OR '1'='1"

unsafe = spark.sql(f"SELECT emp_name FROM employees WHERE country = '{user_input}'")
safe = spark.sql("SELECT emp_name FROM employees WHERE country = :c", args={"c": user_input})

print("f-string (UNSAFE) rows:", unsafe.count())   # PREDICT this number
print("parameterised rows   :", safe.count())

spark.sql("SELECT emp_name, salary FROM employees WHERE salary BETWEEN :lo AND :hi",
          args={"lo": 60000, "hi": 75000}).show()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 9 — Where do tables live? (the catalog)
# -----------------------------------------------------------------------------
# Temp views disappear when the session ends. Real tables are saved and
# registered in a CATALOG so anyone can query them later.
#
# In Databricks (Unity Catalog) every table has a 3-part name:
#        catalog . schema . table      e.g.  workspace.default.employees
# and you'd save one with:
#        employees.write.saveAsTable("workspace.default.employees")
#
# Locally we only have temp views. List what this session knows about:

for t in spark.catalog.listTables():
    print(f"{t.name:12s} temporary={t.isTemporary}")

# COMMAND ----------

# =============================================================================
# EXERCISES — answer each in SQL first, then rewrite it with the DataFrame API
# =============================================================================
# E1. Number of employees and total salary per country, largest total first.
#
# E2. Departments that have MORE than one employee (GROUP BY + HAVING).
#
# E3. For each employee, show their salary and the difference from the
#     company-wide average (hint: AVG(salary) OVER ()).
#
# E4. Using a CTE, find the department with the highest total payroll and
#     list all of its employees.
#
# E5. Register Lesson 02's clean Parquet as a view and answer in SQL:
#     revenue per country. Hint:
#        spark.read.parquet("lessons/output/orders_clean").createOrReplaceTempView("orders")
#
# Next up — Lesson 06: Delta Lake.

# COMMAND ----------

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    spark.stop()
