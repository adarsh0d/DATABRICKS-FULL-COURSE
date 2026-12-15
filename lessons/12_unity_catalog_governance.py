# Databricks notebook source
# =============================================================================
# LESSON 12 — Unity Catalog governance: who can see WHAT
# =============================================================================
#
# So far, governance meant "can you read the table or not" (GRANT SELECT).
# Real data needs finer control:
#
#   COLUMN MASKS  same table, but emails show as ***@example.com unless you
#                 are allowed to see them
#   ROW FILTERS   same table, but each team only sees ITS rows
#   TAGS          label sensitive columns (pii=email) so they can be found
#   LINEAGE       which tables/notebooks/jobs read this table?
#   AUDIT         who read it, and when?
#
# This matters for everything after it: the AI agent course relies on these
# controls to stop an agent from leaking data it shouldn't.
#
# The trick for testing on your own: masks and filters check GROUP
# membership. We use a group you are NOT in ("course_pii_readers"), so you
# experience the restricted view yourself.
#
# Databricks only, Unity Catalog. Needs Lesson 08's l08_silver_customers.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup: a customer table WITH personal data
# -----------------------------------------------------------------------------
import os

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    raise SystemExit("Lesson 12 runs in Databricks only.")
CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = spark.sql("SELECT current_schema()").first()[0]
if CATALOG == "hive_metastore":
    raise SystemExit("Lesson 12 needs Unity Catalog.")
FQ = f"{CATALOG}.{SCHEMA}"
ME = spark.sql("SELECT current_user()").first()[0]

# Lesson 08's customers have no contact details, so we add FAKE ones.
# (DROP first: on a re-run the old table still has its mask/filter attached.)
spark.sql(f"DROP TABLE IF EXISTS {FQ}.l12_customers_pii")
spark.sql(f"""
    CREATE TABLE {FQ}.l12_customers_pii AS
    SELECT customer_id, city, loyalty_tier, age,
           lower(customer_id) || '@example.com'                     AS email,
           '+91-98' || lpad(substr(customer_id, 2), 8, '0')        AS phone
    FROM {FQ}.l08_silver_customers
""")
display(spark.table(f"{FQ}.l12_customers_pii").limit(5))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Who can do what? (read-only look at privileges)
# -----------------------------------------------------------------------------
# Privileges are inherited DOWN the hierarchy:
#   CATALOG  (USE CATALOG)  → SCHEMA (USE SCHEMA)  → TABLE (SELECT, MODIFY)
# To read a table you need ALL THREE: USE CATALOG + USE SCHEMA + SELECT.

display(spark.sql(f"SHOW GRANTS ON TABLE {FQ}.l12_customers_pii"))
# Probably empty or only you: as the OWNER you have every privilege already.

# What a grant looks like (NOT run — it would change real access):
#   GRANT USE CATALOG ON CATALOG {CATALOG} TO `analysts`;
#   GRANT USE SCHEMA  ON SCHEMA  {FQ}      TO `analysts`;
#   GRANT SELECT      ON TABLE   {FQ}.l12_customers_pii TO `analysts`;
#   REVOKE SELECT     ON TABLE   {FQ}.l12_customers_pii FROM `analysts`;
#
# Industry rule: grant to GROUPS, never to individual people. People change
# teams; you update the group, not 50 grants.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — COLUMN MASK: hide emails and phones
# -----------------------------------------------------------------------------
# A mask is a SQL function: gets the real value, returns what THIS user sees.
# is_account_group_member('x') is TRUE if the person running the query is in x.

spark.sql(f"""
    CREATE OR REPLACE FUNCTION {FQ}.l12_mask_email(email STRING)
    RETURNS STRING
    RETURN CASE WHEN is_account_group_member('course_pii_readers') THEN email
                ELSE regexp_replace(email, '^[^@]+', '***') END
""")
spark.sql(f"""
    CREATE OR REPLACE FUNCTION {FQ}.l12_mask_phone(phone STRING)
    RETURNS STRING
    RETURN CASE WHEN is_account_group_member('course_pii_readers') THEN phone
                ELSE concat('******', right(phone, 4)) END
""")

spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii ALTER COLUMN email SET MASK {FQ}.l12_mask_email")
spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii ALTER COLUMN phone SET MASK {FQ}.l12_mask_phone")

# PREDICT: you OWN this table. Will you see the real emails?
display(spark.table(f"{FQ}.l12_customers_pii").limit(5))
print("Am I in course_pii_readers?",
      spark.sql("SELECT is_account_group_member('course_pii_readers')").first()[0])

# Masks apply to EVERYONE, owners included — the function decides, not
# ownership. Same table, same query; a member of course_pii_readers would
# see the real values. And it works everywhere: SQL, Python, dashboards,
# Genie, AI agents (agent_lessons!) — no way around it.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — ROW FILTER: each team sees only its cities
# -----------------------------------------------------------------------------
# A row filter is a function returning TRUE for rows the user may see.
# Story: the North team sees only Delhi and Gurgaon. Admins see all.

spark.sql(f"""
    CREATE OR REPLACE FUNCTION {FQ}.l12_north_only(city STRING)
    RETURNS BOOLEAN
    RETURN is_account_group_member('course_admins') OR city IN ('Delhi', 'Gurgaon')
""")

before = spark.table(f"{FQ}.l12_customers_pii").count()
spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii SET ROW FILTER {FQ}.l12_north_only ON (city)")
after = spark.table(f"{FQ}.l12_customers_pii").count()
print(f"rows before filter: {before}   rows I can see now: {after}")

display(spark.sql(f"SELECT city, count(*) FROM {FQ}.l12_customers_pii GROUP BY city"))

# PREDICT: does COUNT(*) tell you how many rows are hidden? (No — filtered
# rows don't exist for you. That's the point.)

# In a real setup the rule usually comes from a MAPPING TABLE instead of
# hard-coded cities:
#   RETURN EXISTS (SELECT 1 FROM {FQ}.team_cities m
#                  WHERE m.city = city AND is_account_group_member(m.team_group))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — TAGS and COMMENTS: make sensitive data findable
# -----------------------------------------------------------------------------
spark.sql(f"COMMENT ON TABLE {FQ}.l12_customers_pii IS 'Customer contact details (FAKE, for Lesson 12). Contains PII.'")
try:
    spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii SET TAGS ('contains_pii' = 'true', 'owner_team' = 'course')")
    spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii ALTER COLUMN email SET TAGS ('pii' = 'email')")
    spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii ALTER COLUMN phone SET TAGS ('pii' = 'phone')")
except Exception as e:
    # Some workspaces only allow tags an admin has defined (governed tags).
    print("Couldn't set tags (your workspace may restrict tag names):", str(e).splitlines()[0])

# Now anyone can FIND every PII column in the catalog with one query:
display(spark.sql(f"""
    SELECT schema_name, table_name, column_name, tag_name, tag_value
    FROM {CATALOG}.information_schema.column_tags
    WHERE tag_name = 'pii'
"""))

# Catalog Explorer shows the tags too (open the table → Overview / Columns).

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — LINEAGE: where does this data come from and go to?
# -----------------------------------------------------------------------------
# Unity Catalog records lineage automatically for every query. Easiest view:
# Catalog Explorer → l12_customers_pii → Lineage tab → see l08_silver_customers.
#
# Same data as a table (system tables — your admin may need to grant access):
try:
    display(spark.sql(f"""
        SELECT source_table_full_name, target_table_full_name, entity_type, event_time
        FROM system.access.table_lineage
        WHERE target_table_full_name = '{FQ}.l12_customers_pii'
           OR source_table_full_name = '{FQ}.l08_silver_customers'
        ORDER BY event_time DESC LIMIT 20
    """))
except Exception as e:
    print("No access to system.access.table_lineage (ask an admin):", str(e).splitlines()[0])

# Why it matters: before you change l08_silver_customers, lineage tells you
# EVERYTHING that will break — tables, jobs, dashboards, agents.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — AUDIT: who did what?
# -----------------------------------------------------------------------------
try:
    display(spark.sql(f"""
        SELECT event_time, user_identity.email AS who, action_name,
               request_params.full_name_arg AS object
        FROM system.access.audit
        WHERE service_name = 'unityCatalog'
          AND request_params.full_name_arg LIKE '%l12_customers_pii%'
        ORDER BY event_time DESC LIMIT 20
    """))
except Exception as e:
    print("No access to system.access.audit (ask an admin):", str(e).splitlines()[0])

# Audit logs can lag by minutes to hours — if it's empty, check again later.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Remove the filter and masks (so the table is normal again)
# -----------------------------------------------------------------------------
spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii DROP ROW FILTER")
spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii ALTER COLUMN email DROP MASK")
spark.sql(f"ALTER TABLE {FQ}.l12_customers_pii ALTER COLUMN phone DROP MASK")
print("rows visible again:", spark.table(f"{FQ}.l12_customers_pii").count())

# Older alternative you'll still see: a DYNAMIC VIEW —
#   CREATE VIEW v AS SELECT customer_id,
#     CASE WHEN is_account_group_member('x') THEN email ELSE '***' END AS email
#   FROM t WHERE ...
# Works, but people can bypass it by querying the table. Masks and filters
# live ON the table, so there's nothing to bypass.

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Write a mask for `age` that returns the age BAND ('18-25', '26-35', ...)
#     for non-members. Apply it, query, then drop it.
#
# E2. Change l12_north_only to also allow rows where city IS NULL. Why might
#     NULL cities be dangerous to show (or hide)?
#
# E3. Find every table in your catalog tagged contains_pii = 'true' with
#     information_schema.table_tags.
#
# E4. (Thinking) An AI agent (agent_lessons) runs as its own service
#     principal. It needs customer cities but must never see emails. Which
#     controls from this lesson would you use? Grant the agent's SP what?
#
# E5. (Thinking) Masks vs not granting the table at all — when is each right?
