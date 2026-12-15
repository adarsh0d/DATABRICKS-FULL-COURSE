# Databricks notebook source
# =============================================================================
# LESSON 14 — Data modelling: a star schema for the retail data
# =============================================================================
#
# Lesson 08's gold tables answer THREE fixed questions. Tomorrow someone asks
# "revenue by weekday for Platinum customers buying Electronics" — and you
# need a new gold table. And another the day after.
#
# A STAR SCHEMA answers questions nobody has asked yet:
#
#                   dim_date
#                      │
#   dim_customer ── FACT_ORDERS ── dim_product
#
#   FACT       one row per business EVENT, with the numbers (amount, quantity)
#              and KEYS pointing to the dimensions
#   DIMENSION  the descriptive context you filter and group by
#              (who, what, when) — one row per customer/product/day
#
# Any question = fact + join the dimensions you need + group by. No new
# pipeline. This is "dimensional modelling" (Ralph Kimball), the standard
# design for analytics and the usual shape of a gold layer.
#
# Databricks only, Unity Catalog. Needs Lesson 08's silver tables.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import os
from pyspark.sql import functions as F

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    raise SystemExit("Lesson 14 runs in Databricks only.")
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = spark.sql("SELECT current_schema()").first()[0]
if CATALOG == "hive_metastore":
    raise SystemExit("Lesson 14 needs Unity Catalog.")
FQ = f"{CATALOG}.{SCHEMA}"
for t in ["l08_silver_orders", "l08_silver_customers"]:
    if not spark.catalog.tableExists(f"{FQ}.{t}"):
        raise SystemExit(f"{FQ}.{t} missing — run lessons/08_project_medallion.py first.")

# Drop in reverse dependency order: the fact references the dimensions.
for t in ["l14_fact_orders", "l14_dim_customer", "l14_dim_product", "l14_dim_date"]:
    spark.sql(f"DROP TABLE IF EXISTS {FQ}.{t}")

# COMMAND ----------

# =============================================================================
# STEP 1 — DESIGN FIRST (no code)
# =============================================================================
# Kimball's four steps. Do them on paper BEFORE writing SQL:
#
#  1. BUSINESS PROCESS   what are we measuring?      → customers placing orders
#
#  2. GRAIN              what is ONE fact row?       → one row per ORDER
#     The most important decision. Our data has one product per order, so
#     "order" and "order line" are the same. In a real shop an order has many
#     lines, and the grain would be "one row per order LINE" — the finest
#     detail available. Rule: choose the lowest grain; you can always add up,
#     never split apart.
#
#  3. DIMENSIONS         how do people describe it? → who (customer), what
#     (product), when (date). Also low-cardinality flags on the order itself
#     (payment_type, order_status) — we keep those on the fact.
#
#  4. FACTS (measures)   what are the numbers?       → quantity, price, amount,
#     is_returned
#
# PREDICT: why not put customer city and product category directly on the
# fact? (Answer in Step 4.)

# COMMAND ----------

# =============================================================================
# STEP 2 — DIMENSIONS
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 2 — dim_date: a row for EVERY day, not just days with orders
# -----------------------------------------------------------------------------
# Why a date dimension when order_date already exists?
#   * attributes in one place: weekday, month name, quarter, is_weekend
#     (and in real life: holidays, fiscal periods, sale seasons)
#   * days with ZERO orders still exist → charts don't skip days
# Its key is a "smart key" 20250715 (yyyymMdd as INT) — the one place where a
# readable key is standard practice.

spark.sql(f"""
    CREATE TABLE {FQ}.l14_dim_date (
        date_key     INT NOT NULL COMMENT 'yyyyMMdd, e.g. 20250715. -1 = unknown date',
        date         DATE,
        year         INT,
        quarter      INT,
        month        INT,
        month_name   STRING,
        year_month   STRING,
        day_of_week  STRING,
        is_weekend   BOOLEAN,
        CONSTRAINT l14_dim_date_pk PRIMARY KEY (date_key)
    ) COMMENT 'Calendar dimension: one row per day, Jul-Dec 2025'
""")

spark.sql(f"""
    INSERT INTO {FQ}.l14_dim_date
    SELECT CAST(date_format(d, 'yyyyMMdd') AS INT), d, year(d), quarter(d), month(d),
           date_format(d, 'MMMM'), date_format(d, 'yyyy-MM'), date_format(d, 'EEEE'),
           dayofweek(d) IN (1, 7)
    FROM (SELECT explode(sequence(DATE'2025-07-01', DATE'2025-12-31', INTERVAL 1 DAY)) AS d)
    UNION ALL
    SELECT -1, NULL, NULL, NULL, NULL, 'Unknown', 'Unknown', 'Unknown', NULL
""")
display(spark.table(f"{FQ}.l14_dim_date").orderBy("date_key").limit(8))

# The -1 row is the UNKNOWN MEMBER: a fact row with a missing date points to
# -1 instead of NULL, so joins never silently drop it (inner join + NULL key
# = row disappears from every report!).

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — dim_product: ONE clean name per product
# -----------------------------------------------------------------------------
# Lesson 08's exercise P1 complained about messy names. Let's look:
display(spark.sql(f"""
    SELECT product_id, collect_set(product_name) AS names_seen, count(*) AS orders
    FROM {FQ}.l08_silver_orders GROUP BY product_id ORDER BY product_id
"""))

# Two different problems — notice them:
#   a) same id, several spellings (P101: "T-shirt Xl" and "Tshirt Xl")
#      → the dimension fixes this: we pick ONE name per id (the most common).
#   b) same product, two ids (P100 and P101 are both T-shirt XL; P104/P105
#      "Headphone"/"Headphones") → NOT a modelling bug — a business question.
#      Are they really the same item? Only the product team knows. Real
#      projects keep a "product master" mapping table for this. (Exercise E2.)
#
# SURROGATE KEY: product_key is a meaningless number generated by the
# table (IDENTITY). Why not just use product_id?
#   * source ids can be reused, change format, or clash between systems
#   * SCD2 needs SEVERAL rows per product_id (one per version) → product_id
#     is no longer unique; the surrogate key is
#   * small integers join faster than strings
# product_id stays in the table as the BUSINESS (natural) key.

spark.sql(f"""
    CREATE TABLE {FQ}.l14_dim_product (
        product_key   BIGINT GENERATED BY DEFAULT AS IDENTITY NOT NULL,
        product_id    STRING COMMENT 'Business key from the source system',
        product_name  STRING,
        category      STRING,
        CONSTRAINT l14_dim_product_pk PRIMARY KEY (product_key)
    ) COMMENT 'Product dimension: one row per product id, cleaned names'
""")
spark.sql(f"""
    INSERT INTO {FQ}.l14_dim_product (product_key, product_id, product_name, category)
    VALUES (-1, 'UNKNOWN', 'Unknown', 'Unknown')
""")
spark.sql(f"""
    INSERT INTO {FQ}.l14_dim_product (product_id, product_name, category)
    SELECT product_id, mode(product_name), mode(category)     -- most common value per id
    FROM {FQ}.l08_silver_orders
    WHERE product_id IS NOT NULL
    GROUP BY product_id
""")
display(spark.table(f"{FQ}.l14_dim_product").orderBy("product_id"))

# GENERATED BY DEFAULT (not ALWAYS) lets us insert the -1 unknown row
# ourselves; all other keys are generated. Keys aren't guaranteed to be
# consecutive — never rely on them meaning anything.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — dim_customer: SCD Type 2 ready
# -----------------------------------------------------------------------------
# Same columns as Lesson 11's dimension, plus a surrogate key. Today each
# customer has one version; Lesson 11's MERGE is how versions get added.

spark.sql(f"""
    CREATE TABLE {FQ}.l14_dim_customer (
        customer_key   BIGINT GENERATED BY DEFAULT AS IDENTITY NOT NULL,
        customer_id    STRING COMMENT 'Business key',
        city           STRING,
        loyalty_tier   STRING,
        gender         STRING,
        age_band       STRING,
        valid_from     DATE,
        valid_to       DATE COMMENT 'NULL = current version',
        is_current     BOOLEAN,
        CONSTRAINT l14_dim_customer_pk PRIMARY KEY (customer_key)
    ) COMMENT 'Customer dimension, SCD Type 2'
""")
spark.sql(f"""
    INSERT INTO {FQ}.l14_dim_customer
      (customer_key, customer_id, city, loyalty_tier, gender, age_band, valid_from, valid_to, is_current)
    VALUES (-1, 'UNKNOWN', 'Unknown', 'Unknown', 'Unknown', 'Unknown', DATE'1900-01-01', NULL, TRUE)
""")
spark.sql(f"""
    INSERT INTO {FQ}.l14_dim_customer
      (customer_id, city, loyalty_tier, gender, age_band, valid_from, valid_to, is_current)
    SELECT customer_id, city, loyalty_tier, coalesce(gender, 'Unknown'),
           CASE WHEN age IS NULL THEN 'Unknown'
                WHEN age < 25 THEN '<25' WHEN age < 35 THEN '25-34'
                WHEN age < 50 THEN '35-49' ELSE '50+' END,
           DATE'2025-01-01', NULL, TRUE
    FROM {FQ}.l08_silver_customers
""")

# age_band instead of age: dimensions hold attributes people GROUP BY.
# Nobody groups by "age 37"; everybody groups by "35-49".

# COMMAND ----------

# =============================================================================
# STEP 3 — THE FACT TABLE
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 5 — fact_orders: keys + numbers, nothing else
# -----------------------------------------------------------------------------
# Loading a fact = "key lookup": swap each business key for the surrogate key
# of the right dimension row.
#   * customer: the version valid ON THE ORDER DATE (point-in-time, Lesson 11)
#   * no match → -1 (unknown member), never NULL
#
# order_id stays on the fact as a DEGENERATE DIMENSION: an id with no
# dimension table of its own (nothing to describe about it).

spark.sql(f"""
    CREATE TABLE {FQ}.l14_fact_orders (
        order_id       INT NOT NULL COMMENT 'Degenerate dimension (source order id)',
        date_key       INT NOT NULL,
        customer_key   BIGINT NOT NULL,
        product_key    BIGINT NOT NULL,
        payment_type   STRING,
        order_status   STRING,
        quantity       INT,
        price          DOUBLE,
        amount         DOUBLE,
        is_returned    BOOLEAN,
        CONSTRAINT l14_fact_orders_pk  PRIMARY KEY (order_id),
        CONSTRAINT l14_fact_date_fk     FOREIGN KEY (date_key)     REFERENCES {FQ}.l14_dim_date,
        CONSTRAINT l14_fact_customer_fk FOREIGN KEY (customer_key) REFERENCES {FQ}.l14_dim_customer,
        CONSTRAINT l14_fact_product_fk  FOREIGN KEY (product_key)  REFERENCES {FQ}.l14_dim_product
    ) COMMENT 'Orders fact. Grain: one row per order.'
""")

spark.sql(f"""
    INSERT INTO {FQ}.l14_fact_orders
    SELECT o.order_id,
           coalesce(d.date_key, -1),
           coalesce(c.customer_key, -1),
           coalesce(p.product_key, -1),
           o.payment_type, o.order_status, o.quantity, o.price, o.amount, o.is_returned
    FROM {FQ}.l08_silver_orders o
    LEFT JOIN {FQ}.l14_dim_date d
           ON d.date = o.order_date
    LEFT JOIN {FQ}.l14_dim_customer c
           ON  c.customer_id = o.customer_id
           AND o.order_date >= c.valid_from
           AND (c.valid_to IS NULL OR o.order_date < c.valid_to)
    LEFT JOIN {FQ}.l14_dim_product p
           ON p.product_id = o.product_id
""")

# LEFT joins + coalesce(-1): EVERY silver order lands in the fact. Check:
print("silver orders:", spark.table(f"{FQ}.l08_silver_orders").count(),
      "| fact rows:", spark.table(f"{FQ}.l14_fact_orders").count())
display(spark.sql(f"""
    SELECT sum(int(customer_key = -1)) AS unknown_customer,
           sum(int(product_key  = -1)) AS unknown_product,
           sum(int(date_key     = -1)) AS unknown_date
    FROM {FQ}.l14_fact_orders
"""))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Constraints: what's enforced and what isn't
# -----------------------------------------------------------------------------
# PRIMARY KEY / FOREIGN KEY on Databricks are INFORMATIONAL — NOT enforced.
# They document the model (Catalog Explorer draws the relationships), and
# BI tools, Genie and the optimizer use them. But they won't stop bad data:

spark.sql(f"""
    INSERT INTO {FQ}.l14_dim_product (product_key, product_id, product_name, category)
    VALUES (-1, 'DUPLICATE', 'Oops', 'Oops')
""")
print("rows with product_key = -1:",
      spark.table(f"{FQ}.l14_dim_product").filter("product_key = -1").count(),
      "← a 'primary key' with a duplicate! Not enforced.")
spark.sql(f"DELETE FROM {FQ}.l14_dim_product WHERE product_id = 'DUPLICATE'")

# So YOU test uniqueness and orphans (like Lesson 08's check()):
orphans = spark.sql(f"""
    SELECT count(*) FROM {FQ}.l14_fact_orders f
    LEFT ANTI JOIN {FQ}.l14_dim_customer c ON f.customer_key = c.customer_key
""").first()[0]
print("fact rows pointing to a missing customer:", orphans)

# CHECK constraints ARE enforced:
spark.sql(f"ALTER TABLE {FQ}.l14_fact_orders ADD CONSTRAINT l14_amount_positive CHECK (amount IS NULL OR amount > 0)")
try:
    spark.sql(f"""INSERT INTO {FQ}.l14_fact_orders VALUES
                  (999999, -1, -1, -1, 'card', 'completed', 1, -5.0, -5.0, false)""")
except Exception as e:
    print("CHECK constraint blocked the bad row ✅ :", str(e).splitlines()[0][:120])

# COMMAND ----------

# =============================================================================
# STEP 4 — USE IT: answer questions with fact + dimensions
# =============================================================================
# -----------------------------------------------------------------------------
# CELL 7 — Lesson 08's gold report, rebuilt from the star
# -----------------------------------------------------------------------------
display(spark.sql(f"""
    SELECT d.year_month, p.category,
           count(*) AS orders, round(sum(f.amount), 2) AS revenue
    FROM {FQ}.l14_fact_orders f
    JOIN {FQ}.l14_dim_date d     ON f.date_key = d.date_key
    JOIN {FQ}.l14_dim_product p  ON f.product_key = p.product_key
    WHERE f.order_status NOT IN ('cancelled', 'returned') AND NOT f.is_returned
      AND f.amount IS NOT NULL
    GROUP BY d.year_month, p.category
    ORDER BY d.year_month, revenue DESC
"""))
# Compare with l08_gold_monthly_category_revenue — same numbers, but this
# time it's one query, not a pipeline table.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — The question nobody planned for
# -----------------------------------------------------------------------------
# "Revenue by weekday for Platinum and Gold customers, Electronics only"
# No gold table has this. The star answers it in one query:

display(spark.sql(f"""
    SELECT d.day_of_week, c.loyalty_tier,
           count(*) AS orders, round(sum(f.amount), 2) AS revenue
    FROM {FQ}.l14_fact_orders f
    JOIN {FQ}.l14_dim_date d      ON f.date_key = d.date_key
    JOIN {FQ}.l14_dim_customer c  ON f.customer_key = c.customer_key
    JOIN {FQ}.l14_dim_product p   ON f.product_key = p.product_key
    WHERE p.category = 'Electronics' AND c.loyalty_tier IN ('Platinum', 'Gold')
      AND f.order_status NOT IN ('cancelled', 'returned') AND f.amount IS NOT NULL
    GROUP BY d.day_of_week, c.loyalty_tier
    ORDER BY revenue DESC
"""))

# Answer to the Step 1 PREDICT — why keep city/category OFF the fact?
#   * fix it once: rename a category in dim_product, every report updates
#   * history: a customer's city lives in dim_customer with SCD2 versions
#   * size: 20 products described once, not repeated on millions of facts

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 9 — "One big table": the denormalised alternative
# -----------------------------------------------------------------------------
# On Spark/Delta, joins are cheap but not free, and many users (and AI tools
# like Genie) find ONE wide table easiest. Common pattern: keep the star as
# the source of truth, and publish a wide VIEW (or table) on top of it.

spark.sql(f"""
    CREATE OR REPLACE VIEW {FQ}.l14_orders_wide
    COMMENT 'Orders with all customer, product and date attributes. Built on the star schema.'
    AS SELECT f.order_id, d.date, d.year_month, d.day_of_week, d.is_weekend,
              c.customer_id, c.city, c.loyalty_tier, c.age_band,
              p.product_id, p.product_name, p.category,
              f.payment_type, f.order_status, f.quantity, f.price, f.amount, f.is_returned
    FROM {FQ}.l14_fact_orders f
    JOIN {FQ}.l14_dim_date d      ON f.date_key = d.date_key
    JOIN {FQ}.l14_dim_customer c  ON f.customer_key = c.customer_key
    JOIN {FQ}.l14_dim_product p   ON f.product_key = p.product_key
""")
display(spark.table(f"{FQ}.l14_orders_wide").limit(5))

# Star vs wide table:
#   star schema  : one place to fix each attribute, history (SCD2), smaller
#   wide table   : simplest to query, no joins, great for dashboards & Genie
# Best of both: model a star, SERVE wide views.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 10 — Where this fits, and other models you'll hear about
# -----------------------------------------------------------------------------
#   Source apps (OLTP)   NORMALISED (3NF): no repeated data, fast small updates
#   Bronze               raw copies of sources
#   Silver               cleaned, conformed, still close to the source shape
#   Gold                 STAR SCHEMAS (+ aggregates, wide views) for analytics
#
#   Snowflake schema  a star whose dimensions are split further
#                     (dim_product → dim_category). Fewer repeats, more joins.
#                     Usually not worth it on a lakehouse.
#   Data Vault        hubs/links/satellites — for integrating MANY source
#                     systems with full history (big enterprises). Sits
#                     between bronze and gold. Know the name; learn it if
#                     your job uses it.
#
# Fact table types (interview favourite):
#   transaction          one row per event (ours)
#   periodic snapshot    one row per thing per period (daily stock level)
#   accumulating snapshot one row per process, updated as it moves
#                        (order: placed → shipped → delivered dates)

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Open Catalog Explorer → l14_fact_orders. Find the relationships the
#     PK/FK constraints created (Overview / Entity relationship diagram).
#
# E2. Product master: create a table mapping P101 → P100 and P105 → P104
#     ("same product, different id"), and change dim_product to use it so each
#     REAL product has one row. How many products remain?
#
# E3. Add an "accumulating snapshot" design (on paper): one row per order
#     with placed_date_key, shipped_date_key, delivered_date_key. What does
#     the source data need to provide for this to work?
#
# E4. Point Lesson 11's SCD2 MERGE at l14_dim_customer (upgrade C001 to
#     Platinum from 2025-08-15). Reload the fact (Cell 5). Do C001's July and
#     September orders now point to DIFFERENT customer_key values?
#
# E5. (Thinking) Interview drill: design a star schema for a food delivery
#     app. State the grain first, then the facts and dimensions.
