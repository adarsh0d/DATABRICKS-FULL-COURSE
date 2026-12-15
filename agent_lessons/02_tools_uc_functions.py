# Databricks notebook source
# =============================================================================
# AGENT LESSON 02 — Tools: letting the model fetch its own data
# =============================================================================
#
# In Lesson 01 we pasted a whole table into the prompt. That breaks as soon as
# you have more than a few rows. The fix is TOOL CALLING:
#
#   1. You describe some functions to the model (name, purpose, parameters).
#   2. The model replies "please call get_customer_profile('C068')" instead
#      of an answer.
#   3. YOUR code runs the function and sends the result back.
#   4. The model answers using the result — or asks for another tool.
#
# The model never touches your data directly. It only REQUESTS calls; your
# code decides what actually runs. That's the security boundary.
#
# INDUSTRY STANDARD on Databricks: tools are UNITY CATALOG FUNCTIONS.
#   * governed   — GRANT EXECUTE decides who/which agent may call them
#   * discoverable — they live next to your tables, with comments
#   * reusable   — the same function works from SQL, notebooks and agents
#   * safe       — read-only SQL, parameters can't inject SQL
#
# Run in Databricks, from the course's Git folder.

# COMMAND ----------

# MAGIC %pip install -q --upgrade "mlflow[databricks]>=3.14.0" openai databricks-sdk

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import json
import mlflow

CATALOG, SCHEMA = catalog_schema(spark)
T = check_course_tables(spark, CATALOG, SCHEMA)
client = llm_client()
MODEL = pick_model(client)
mlflow.set_experiment(experiment_path())
mlflow.openai.autolog()

FN = f"{CATALOG}.{SCHEMA}"      # functions live next to the tables

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Create tool #1: get_customer_profile
# -----------------------------------------------------------------------------
# A SQL table function. Read the COMMENTs carefully: the model reads them too!
# The function comment tells the model WHEN to use the tool; parameter
# comments tell it WHAT to pass. Vague comments = wrong tool calls.
#
# `get_customer_profile.customer_id` means "the PARAMETER", while plain
# `customer_id` means "the table's column". Qualifying by the function name
# removes the ambiguity.

spark.sql(f"""
CREATE OR REPLACE FUNCTION {FN}.get_customer_profile(
    customer_id STRING COMMENT 'Customer id, format C followed by 3 digits, e.g. C068'
)
RETURNS TABLE (
    customer_id STRING, city STRING, loyalty_tier STRING,
    orders BIGINT, lifetime_value DOUBLE, last_order DATE, rank_in_tier INT
)
COMMENT 'Profile of ONE customer: city, loyalty tier, number of valid orders, total
lifetime value (excludes cancelled/returned orders), last order date and rank within
their loyalty tier. Use when the user asks about a specific customer id.'
RETURN
    SELECT customer_id, city, loyalty_tier,
           CAST(orders AS BIGINT), CAST(lifetime_value AS DOUBLE),
           CAST(last_order AS DATE), CAST(rank_in_tier AS INT)
    FROM {T['customer_value']}
    WHERE customer_id = upper(trim(get_customer_profile.customer_id))
""")

display(spark.sql(f"SELECT * FROM {FN}.get_customer_profile('C068')"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Tools #2-#4
# -----------------------------------------------------------------------------
# Design rules for good tools (write these on a sticky note):
#   * ONE clear job per tool, named like a verb: get_..., search_..., list_...
#   * return SMALL results (LIMIT!) — tool output costs tokens
#   * read-only. A tool that changes data needs human approval (Lesson 04).

spark.sql(f"""
CREATE OR REPLACE FUNCTION {FN}.get_customer_orders(
    customer_id STRING COMMENT 'Customer id, e.g. C068'
)
RETURNS TABLE (
    order_id INT, order_date DATE, product_name STRING, category STRING,
    quantity INT, price DOUBLE, amount DOUBLE, order_status STRING, is_returned BOOLEAN
)
COMMENT 'The 20 most recent orders of ONE customer, including cancelled and returned
ones. Use for questions about what a customer bought or the status of their orders.'
RETURN
    SELECT CAST(order_id AS INT), CAST(order_date AS DATE), product_name, category,
           CAST(quantity AS INT), CAST(price AS DOUBLE), CAST(amount AS DOUBLE),
           order_status, CAST(is_returned AS BOOLEAN)
    FROM {T['orders']}
    WHERE customer_id = upper(trim(get_customer_orders.customer_id))
    ORDER BY order_date DESC
    LIMIT 20
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {FN}.get_monthly_revenue()
RETURNS TABLE (order_month STRING, category STRING, orders BIGINT, revenue DOUBLE)
COMMENT 'Valid-sales revenue and order count per month (yyyy-MM) and product category,
Jul-Sep 2025. Excludes cancelled and returned orders. Use for revenue, sales trend and
best/worst category or month questions.'
RETURN
    SELECT order_month, category, CAST(orders AS BIGINT), CAST(revenue AS DOUBLE)
    FROM {T['monthly_revenue']}
""")

spark.sql(f"""
CREATE OR REPLACE FUNCTION {FN}.get_category_return_rates()
RETURNS TABLE (category STRING, orders BIGINT, returned BIGINT, return_rate_pct DOUBLE)
COMMENT 'Number of orders, returned orders and return rate (percent) per product
category, across all orders. Use for questions about returns.'
RETURN
    SELECT category, CAST(orders AS BIGINT), CAST(returned AS BIGINT),
           CAST(return_rate_pct AS DOUBLE)
    FROM {T['return_rate']}
""")

display(spark.sql(f"SHOW USER FUNCTIONS IN {CATALOG}.{SCHEMA} LIKE 'get_*'"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — Governance: who may run the tools?
# -----------------------------------------------------------------------------
# Functions are Unity Catalog objects, so normal GRANTs apply. In Lesson 04
# your deployed agent runs as a SERVICE PRINCIPAL (a robot user) and gets
# exactly these permissions — nothing more. That's "least privilege".
#
# You'll run these grants for real in Lesson 04, once the agent exists:
#   GRANT USE CATALOG ON CATALOG <catalog>                      TO `<agent-sp>`;
#   GRANT USE SCHEMA  ON SCHEMA  <catalog>.<schema>             TO `<agent-sp>`;
#   GRANT EXECUTE     ON FUNCTION <catalog>.<schema>.get_customer_profile TO `<agent-sp>`;
#   GRANT SELECT      ON TABLE   <catalog>.<schema>.l08_gold_customer_value TO `<agent-sp>`;
#
# See what a function looks like to the outside world:
display(spark.sql(f"DESCRIBE FUNCTION EXTENDED {FN}.get_customer_profile"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — Describe the tools to the model (JSON Schema)
# -----------------------------------------------------------------------------
# The model needs each tool's name, description and parameter schema.
# Agent frameworks generate this from the UC function automatically (Lesson
# 04). Here we write it by hand ONCE so you see exactly what the model gets.

TOOLS = [
    {"type": "function", "function": {
        "name": "get_customer_profile",
        "description": "Profile of ONE customer: city, loyalty tier, valid orders, "
                       "lifetime value, last order date, rank in tier.",
        "parameters": {"type": "object",
                       "properties": {"customer_id": {"type": "string",
                                      "description": "Customer id, e.g. C068"}},
                       "required": ["customer_id"]}}},
    {"type": "function", "function": {
        "name": "get_customer_orders",
        "description": "The 20 most recent orders of ONE customer, incl. cancelled/returned.",
        "parameters": {"type": "object",
                       "properties": {"customer_id": {"type": "string"}},
                       "required": ["customer_id"]}}},
    {"type": "function", "function": {
        "name": "get_monthly_revenue",
        "description": "Revenue and orders per month and category (Jul-Sep 2025), valid sales only.",
        "parameters": {"type": "object", "properties": {}}}},
    {"type": "function", "function": {
        "name": "get_category_return_rates",
        "description": "Orders, returns and return rate % per category.",
        "parameters": {"type": "object", "properties": {}}}},
]

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Running a tool safely
# -----------------------------------------------------------------------------
# The model sends a tool NAME and ARGUMENTS (JSON text). Treat both as
# untrusted input:
#   * the name must be in our allow-list (never eval() or run arbitrary SQL)
#   * arguments go in as SQL PARAMETERS (:customer_id) — Lesson 05's
#     SQL-injection rule. A malicious "C068'; DROP TABLE..." stays a string.

ALLOWED = {
    "get_customer_profile":      ["customer_id"],
    "get_customer_orders":       ["customer_id"],
    "get_monthly_revenue":       [],
    "get_category_return_rates": [],
}

@mlflow.trace(span_type="TOOL")
def run_tool(name: str, arguments_json: str) -> str:
    if name not in ALLOWED:
        return json.dumps({"error": f"unknown tool {name}"})
    try:
        args = json.loads(arguments_json or "{}")
    except json.JSONDecodeError:
        return json.dumps({"error": "arguments were not valid JSON"})
    params = {p: str(args.get(p, "")) for p in ALLOWED[name]}
    placeholders = ", ".join(f":{p}" for p in ALLOWED[name])
    rows = spark.sql(f"SELECT * FROM {FN}.{name}({placeholders})", args=params).limit(50)
    result = [r.asDict() for r in rows.collect()]          # small by design (LIMIT)
    return json.dumps(result, default=str) if result else json.dumps({"result": "no rows found"})

print(run_tool("get_customer_profile", '{"customer_id": "c068"}'))
print(run_tool("delete_everything", "{}"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — The agent loop, written by hand
# -----------------------------------------------------------------------------
# This ~25-line loop IS an agent. Frameworks add streaming, retries, sessions
# and approvals on top, but the heart is exactly this:
#
#   ask model ─► wants tools? ─yes─► run them, append results ─┐
#        ▲                                                     │
#        └─────────────────────────────────────────────────────┘
#                     │ no
#                     ▼
#                final answer
#
# MAX_STEPS is a safety net: a confused model could loop forever, costing
# money. Every production agent has a limit like this.

SYSTEM = ("You are a retail analytics assistant for a demo store. Use the tools to "
          "get facts. Never invent numbers: if the tools don't return the answer, say so. "
          "Amounts are in the store currency, data covers Jul-Sep 2025.")
MAX_STEPS = 6

@mlflow.trace(span_type="AGENT")
def ask(question: str) -> str:
    messages = [{"role": "system", "content": SYSTEM},
                {"role": "user", "content": question}]
    for step in range(MAX_STEPS):
        reply = client.chat.completions.create(
            model=MODEL, max_tokens=1000, messages=messages, tools=TOOLS,
        ).choices[0].message

        if not reply.tool_calls:                       # no tool needed -> done
            return reply.content

        messages.append(reply.model_dump(exclude_none=True))   # the model's request
        for call in reply.tool_calls:
            print(f"  🔧 step {step}: {call.function.name}({call.function.arguments})")
            messages.append({"role": "tool", "tool_call_id": call.id,
                             "content": run_tool(call.function.name, call.function.arguments)})
    return "Stopped: too many steps without an answer."

print(ask("Which category has the highest return rate, and what is it?"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — Watch it chain tools
# -----------------------------------------------------------------------------
# PREDICT: which tools, in which order, for each question?

for q in [
    "Tell me about customer C068 and what they bought most recently.",
    "Was August or September better for Electronics revenue?",
    "What is the capital of France?",          # no tool needed
    "What is customer C999's lifetime value?", # doesn't exist -> must say so
]:
    print(f"\n❓ {q}\n💬 {ask(q)}")

# Now open the experiment's Traces tab: each `ask` is one trace, with the LLM
# calls and TOOL spans nested inside. This is how you debug agents.

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Write a 5th UC function, get_top_customers(tier STRING), returning the
#     top 5 customers of a loyalty tier by lifetime_value. Add it to TOOLS and
#     ALLOWED, and ask "Who are our best Gold customers?".
#
# E2. Make get_customer_profile's COMMENT vague ("customer data"). Re-run the
#     Cell 8 questions. Does tool choice get worse? Restore it after.
#
# E3. Set MAX_STEPS = 1 and ask the C068 question. What happens and why?
#
# E4. Try to attack run_tool: run_tool("get_customer_orders",
#     '{"customer_id": "C068\' OR 1=1 --"}'). Why does it return no rows
#     instead of everyone's orders?
#
# E5. (Thinking) Why is it safer for the agent to call get_customer_orders
#     than to give it a generic "run any SQL" tool?
#
# Next — Lesson 03: retrieval (RAG) for documents, not tables.
