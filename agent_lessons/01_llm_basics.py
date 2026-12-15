# Databricks notebook source
# =============================================================================
# AGENT LESSON 01 — Talking to an LLM on Databricks
# =============================================================================
#
# Before building an agent you must understand the thing at its centre: a
# Large Language Model (LLM). An LLM is a function:
#
#        list of messages  ──►  LLM  ──►  next message (text)
#
# That's it. It has NO memory, NO access to your tables, and it can confidently
# make things up. Everything an "agent" adds (tools, retrieval, loops) exists
# to fix those three problems. This lesson shows each problem with your own
# retail data.
#
# You will learn:
#   * calling a Databricks-hosted model through Unity Gateway (no API keys)
#   * roles: system / user / assistant, and why LLMs are stateless
#   * hallucination — and "grounding" the model in real data
#   * structured (JSON) output you can use in code
#   * MLflow Tracing: recording every LLM call
#   * ai_query: calling an LLM from SQL, row by row
#
# Prerequisites: lessons/08_project_medallion.py has run in this catalog/schema.
# Run in Databricks (serverless notebook), from the course's Git folder.

# COMMAND ----------

# MAGIC %pip install -q --upgrade "mlflow[databricks]>=3.14.0" openai databricks-sdk

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup: client, model, tables
# -----------------------------------------------------------------------------
# llm_client() points the standard OpenAI Python client at Databricks' Unity
# Gateway. Why the OpenAI client for a Claude model? Because the gateway speaks
# the OpenAI-compatible API for ALL its models — one client, any model.
# That's the gateway's job: one door, with logging, permissions and limits.


CATALOG, SCHEMA = catalog_schema(spark)
T = check_course_tables(spark, CATALOG, SCHEMA)
client = llm_client()
MODEL = pick_model(client)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Your first call
# -----------------------------------------------------------------------------
# messages = the conversation so far. The model returns ONE new message.
# usage    = tokens in / out. Tokens are roughly ¾ of a word; you pay per token,
#            so always look at this number.

response = client.chat.completions.create(
    model=MODEL,
    max_tokens=300,
    messages=[{"role": "user", "content": "In two sentences: what is a data lakehouse?"}],
)

print(response.choices[0].message.content)
print("\nTokens  in:", response.usage.prompt_tokens, " out:", response.usage.completion_tokens)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Roles: system, user, assistant
# -----------------------------------------------------------------------------
#   system    : instructions from YOU, the developer (persona, rules, format)
#   user      : what the end user typed
#   assistant : what the model said earlier
#
# The system prompt is the single biggest lever you have on behaviour.
# PREDICT: how will the two answers below differ?

question = {"role": "user", "content": "Explain a LEFT JOIN."}

for system in ["You are a helpful assistant.",
               "You are a data engineering tutor for beginners. Use one tiny example "
               "with 2-row tables. Maximum 80 words."]:
    r = client.chat.completions.create(
        model=MODEL, max_tokens=400,
        messages=[{"role": "system", "content": system}, question],
    )
    print(f"--- system: {system[:50]}...\n{r.choices[0].message.content}\n")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — LLMs are STATELESS: "memory" is just re-sending history
# -----------------------------------------------------------------------------
# PREDICT: will the second call know my name?

client.chat.completions.create(model=MODEL, max_tokens=50,
    messages=[{"role": "user", "content": "My name is Adarsh."}])

r = client.chat.completions.create(model=MODEL, max_tokens=50,
    messages=[{"role": "user", "content": "What is my name?"}])
print("Without history:", r.choices[0].message.content)

# The fix: YOU keep the conversation and send all of it every time.
history = [{"role": "user", "content": "My name is Adarsh."}]
r = client.chat.completions.create(model=MODEL, max_tokens=50, messages=history)
history.append({"role": "assistant", "content": r.choices[0].message.content})
history.append({"role": "user", "content": "What is my name?"})
r = client.chat.completions.create(model=MODEL, max_tokens=50, messages=history)
print("With history:   ", r.choices[0].message.content)

# Consequence: long chats cost more and more tokens per turn, because the
# whole history is re-sent. Agent frameworks manage this for you ("sessions").

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — Hallucination, and grounding the model in REAL data
# -----------------------------------------------------------------------------
# The model has never seen your tables. Ask it about them anyway:

q = "What was the return rate for the Shoes category in our store?"
r = client.chat.completions.create(model=MODEL, max_tokens=150,
    messages=[{"role": "user", "content": q}])
print("UNGROUNDED:\n", r.choices[0].message.content)

# Now GROUND it: fetch the facts with Spark and put them in the prompt.
facts = spark.table(T["return_rate"]).toPandas().to_string(index=False)

r = client.chat.completions.create(model=MODEL, max_tokens=150, messages=[
    {"role": "system", "content":
        "Answer ONLY from the data provided. If the data doesn't contain the "
        "answer, say you don't know."},
    {"role": "user", "content": f"DATA:\n{facts}\n\nQUESTION: {q}"},
])
print("\nGROUNDED:\n", r.choices[0].message.content)

# Compare with Lesson 08's gold table: Shoes = 28.6%.
# This "fetch facts, then ask" pattern is the core of every useful agent.
# Pasting a whole table into the prompt doesn't scale, though — in Lesson 02
# the model will ASK for exactly the data it needs (tools).

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — Structured output: JSON your code can use
# -----------------------------------------------------------------------------
# Programs can't read prose reliably. Ask for JSON, then VALIDATE it —
# never trust model output blindly (same instinct as Lesson 02's try_cast).

import json

r = client.chat.completions.create(model=MODEL, max_tokens=200, messages=[
    {"role": "system", "content":
        'Classify the customer message. Reply with ONLY a JSON object: '
        '{"intent": "refund"|"order_status"|"product_question"|"other", '
        '"urgent": true|false}'},
    {"role": "user", "content": "My sneakers arrived broken and I need them for tomorrow!!"},
])
raw = r.choices[0].message.content
try:
    parsed = json.loads(raw.strip().removeprefix("```json").removesuffix("```").strip())
    print("Parsed:", parsed, "| intent =", parsed["intent"])
except (json.JSONDecodeError, KeyError) as e:
    print("Model returned invalid JSON — handle it, don't crash:", raw, e)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — MLflow Tracing: see every call
# -----------------------------------------------------------------------------
# In production you must be able to answer "what exactly did the model see and
# say for request X?". MLflow Tracing records each call: inputs, outputs,
# latency, tokens. One line turns it on for the OpenAI client.

import mlflow

mlflow.set_experiment(experiment_path())
mlflow.openai.autolog()

client.chat.completions.create(model=MODEL, max_tokens=100,
    messages=[{"role": "user", "content": "Name two benefits of Delta Lake."}])

print("Open the experiment to see the trace:", experiment_path(), "-> Traces tab")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — ai_query: an LLM inside SQL, applied to every row
# -----------------------------------------------------------------------------
# Not every AI job needs an agent. For "do the same thing to many rows"
# (classify, summarise, extract), ai_query in SQL is simpler and runs at scale.
# (It works with the Databricks-provided system.ai models.)

display(spark.sql(f"""
    SELECT category,
           return_rate_pct,
           ai_query('{MODEL}',
             CONCAT('A store category "', category, '" has a ', return_rate_pct,
                    '% return rate. In max 15 words, suggest one likely reason.')
           ) AS ai_suggestion
    FROM {T['return_rate']}
    ORDER BY return_rate_pct DESC
"""))

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. In Cell 3, write a system prompt that makes the model answer ONLY in
#     Hindi (or any language) — then try to make it break that rule as the
#     user. What does that tell you about system prompts and security?
#
# E2. In Cell 5, ask a question the data CAN'T answer ("Which city returns
#     the most shoes?"). Does the grounded version admit it doesn't know?
#
# E3. In Cell 6, add a "sentiment" field. Then send 5 different messages in a
#     loop and count how many came back as valid JSON.
#
# E4. Open the Traces tab from Cell 7. Find the token counts and latency.
#
# E5. (Thinking) When would you use ai_query (Cell 8) instead of an agent?
#     Give one example of each.
#
# Next — Lesson 02: tools. The model will fetch its own data.
