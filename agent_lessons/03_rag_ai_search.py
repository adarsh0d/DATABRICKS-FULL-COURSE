# Databricks notebook source
# =============================================================================
# AGENT LESSON 03 — Retrieval (RAG): answering from documents
# =============================================================================
#
# Tools from Lesson 02 answer questions about TABLES. But much business
# knowledge is TEXT: policies, manuals, FAQs. You can't write a SQL query for
# "can I return sneakers after 40 days?".
#
# RAG = Retrieval-Augmented Generation:
#   1. Split documents into chunks, turn each into an EMBEDDING (a list of
#      numbers capturing its meaning).
#   2. At question time, embed the question and find the chunks whose
#      embeddings are closest = most similar meaning (not just same words!).
#   3. Give those chunks to the model as context.
#
# On Databricks, AI Search does steps 1-2: it keeps an index in sync with a
# Delta table and computes embeddings for you. We wrap the search in a UC
# function so it becomes a governed tool, exactly like Lesson 02.
#
# 💰 COST: an AI Search endpoint is billed while it exists, even when idle.
#    Run the CLEANUP cell at the end when you're done with the course.
#
# The policy documents below are made up for this demo store.

# COMMAND ----------

# MAGIC %pip install -q --upgrade databricks-vectorsearch "mlflow[databricks]>=3.14.0" openai databricks-sdk

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup
# -----------------------------------------------------------------------------
import time
from common import *

CATALOG, SCHEMA = catalog_schema(spark)
FQ = f"{CATALOG}.{SCHEMA}"
DOCS_TABLE = f"{FQ}.agent_store_policies"
INDEX_NAME = f"{FQ}.agent_store_policies_idx"
ENDPOINT_NAME = "agent-course-search"
EMBEDDING_ENDPOINT = pick_embedding_endpoint()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — The knowledge base: a Delta table of document chunks
# -----------------------------------------------------------------------------
# Real projects parse PDFs/web pages into chunks (a few hundred words each,
# one topic per chunk). Ours are already chunked, one policy topic per row.
#
# Change Data Feed (CDF) must be ON: it's how the index learns which rows
# changed, so it can re-embed only those (incremental, like Lesson 07!).

policies = [
    ("returns-01", "Return window",
     "Customers can return most items within 30 days of delivery for a full refund. "
     "Items must be unused and in original packaging. Shoes and sneakers must be returned "
     "with the original shoe box. After 30 days, returns are not accepted."),
    ("returns-02", "Damaged or defective items",
     "If an item arrives damaged or defective, the customer can request a replacement or a "
     "full refund within 7 days of delivery, including the shipping cost. A photo of the "
     "damage is required. Damaged item returns do not count against loyalty status."),
    ("returns-03", "Non-returnable items",
     "Socks, opened electronics accessories such as USB cables and adapters, and items "
     "marked 'final sale' cannot be returned unless they are defective."),
    ("loyalty-01", "Loyalty tiers",
     "The loyalty program has four tiers: Bronze, Silver, Gold and Platinum. Tiers are "
     "based on spend in the last 12 months: Bronze from the first order, Silver above 1,000, "
     "Gold above 2,500, Platinum above 4,000."),
    ("loyalty-02", "Loyalty benefits",
     "Silver members get free standard shipping. Gold members also get a 45-day return "
     "window instead of 30 days. Platinum members get free express shipping, a 60-day "
     "return window and a dedicated support line."),
    ("shipping-01", "Shipping times",
     "Standard shipping takes 3-5 business days. Express shipping takes 1-2 business days "
     "and costs extra unless the customer is Platinum. Orders placed before 2 PM ship the "
     "same day."),
    ("payments-01", "Payment methods",
     "The store accepts card, UPI and cash on delivery. Cash on delivery is available for "
     "orders up to 5,000. Refunds go back to the original payment method within 5-7 "
     "business days; cash-on-delivery orders are refunded by bank transfer."),
    ("cancel-01", "Order cancellation",
     "Orders can be cancelled free of charge until they are shipped. After shipping, the "
     "customer must wait for delivery and use the normal return process."),
]

(spark.createDataFrame(policies, "doc_id STRING, title STRING, content STRING")
      .write.mode("overwrite").option("overwriteSchema", "true")
      .option("delta.enableChangeDataFeed", "true")
      .saveAsTable(DOCS_TABLE))

display(spark.table(DOCS_TABLE))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Create the AI Search endpoint (compute that serves indexes)
# -----------------------------------------------------------------------------
# One endpoint can serve many indexes. Creating one takes several minutes.
# This cell is IDEMPOTENT: re-running it reuses the existing endpoint.
# (Idempotent = safe to run twice. Every setup script should be.)

# AI Search used to be called Vector Search, and its long-standing Python
# package still uses that name. The methods below are the same in both.
from databricks.vector_search.client import VectorSearchClient

vsc = VectorSearchClient(disable_notice=True)

try:
    vsc.get_endpoint(name=ENDPOINT_NAME)
    print("Endpoint already exists:", ENDPOINT_NAME)
except Exception:
    print("Creating endpoint (takes a few minutes)...")
    vsc.create_endpoint(name=ENDPOINT_NAME, endpoint_type="STANDARD")

for _ in range(120):                                   # wait up to ~20 minutes
    info = vsc.get_endpoint(name=ENDPOINT_NAME)
    state = (info.get("endpoint_status") or {}).get("state")
    print("Endpoint state:", state)
    if state == "ONLINE" or state is None:             # None: unknown format, carry on
        break
    time.sleep(10)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — Create the index (kept in sync with the Delta table)
# -----------------------------------------------------------------------------
#   primary_key              : unique id per chunk
#   embedding_source_column  : the text to embed
#   embedding_model_endpoint_name : which embedding model computes the vectors
#   pipeline_type TRIGGERED  : sync when WE ask (cheap); CONTINUOUS = always on

try:
    index = vsc.get_index(endpoint_name=ENDPOINT_NAME, index_name=INDEX_NAME)
    print("Index exists — syncing it with the table")
    index.sync()
except Exception:
    print("Creating index...")
    index = vsc.create_delta_sync_index(
        endpoint_name=ENDPOINT_NAME,
        source_table_name=DOCS_TABLE,
        index_name=INDEX_NAME,
        pipeline_type="TRIGGERED",
        primary_key="doc_id",
        embedding_source_column="content",
        embedding_model_endpoint_name=EMBEDDING_ENDPOINT,
    )

while not index.describe().get("status", {}).get("detailed_state", "").startswith("ONLINE"):
    print("Waiting for index to be ONLINE...")
    time.sleep(15)
print("Index is ONLINE:", INDEX_NAME)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — Semantic search: meaning, not keywords
# -----------------------------------------------------------------------------
# PREDICT: the question below shares almost no words with the right chunk
# ("return window" / "Gold members ... 45-day"). Will it still be found?

results = index.similarity_search(
    query_text="I'm a gold member, how long do I have to send back sneakers?",
    columns=["doc_id", "title", "content"],
    num_results=3,
)
cols = [c["name"] for c in results["manifest"]["columns"]]
for row in results["result"]["data_array"]:
    record = dict(zip(cols, row))           # the score is the last column
    print(f"{record['doc_id']:12s} score={row[-1]:.3f}  {record['title']}")

# Notice: TWO chunks are needed for a complete answer (30-day rule + Gold's 45
# days + the shoe-box rule). That's why we fetch the top 3, not just 1.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — The same search from SQL
# -----------------------------------------------------------------------------
# vector_search() is a SQL table function. Every argument is passed BY NAME.

display(spark.sql(f"""
    SELECT doc_id, title, search_score
    FROM vector_search(
        index => '{INDEX_NAME}',
        query_text => 'can I pay cash when the parcel arrives?',
        num_results => 3)
"""))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 7 — Turn retrieval into a governed TOOL
# -----------------------------------------------------------------------------
# Wrapping vector_search in a UC function gives the agent a search tool with
# the same governance as Lesson 02's tools: one GRANT EXECUTE controls it.

spark.sql(f"""
CREATE OR REPLACE FUNCTION {FQ}.search_store_policies(
    question STRING COMMENT 'The customer question or topic to look up, in plain English'
)
RETURNS TABLE (doc_id STRING, title STRING, content STRING)
COMMENT 'Searches the store policy documents (returns, refunds, loyalty tiers and
benefits, shipping, payments, cancellations). Returns the 3 most relevant passages.
Use for any question about store rules or policies, not for sales data.'
RETURN
    SELECT doc_id, title, content
    FROM vector_search(
        index => '{INDEX_NAME}',
        query_text => search_store_policies.question,
        num_results => 3)
""")

display(spark.sql(f"SELECT * FROM {FQ}.search_store_policies('refund for broken headphones')"))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 8 — RAG end to end: retrieve, then answer WITH citations
# -----------------------------------------------------------------------------
# Industry habit: make the model cite which document it used. Users can
# check the answer, and evaluators (Lesson 05) can test groundedness.

client = llm_client()
MODEL = pick_model(client)

def answer_policy_question(question: str) -> str:
    rows = spark.sql(f"SELECT * FROM {FQ}.search_store_policies(:q)", args={"q": question}).collect()
    context = "\n\n".join(f"[{r.doc_id}] {r.title}: {r.content}" for r in rows)
    r = client.chat.completions.create(model=MODEL, max_tokens=400, messages=[
        {"role": "system", "content":
            "Answer using ONLY the policy passages. Cite passage ids in square brackets, "
            "e.g. [returns-01]. If the passages don't answer it, say so."},
        {"role": "user", "content": f"PASSAGES:\n{context}\n\nQUESTION: {question}"},
    ])
    return r.choices[0].message.content

for q in ["I'm Gold. Can I return my sneakers after 40 days?",
          "Do you deliver on Sundays?"]:              # not in the documents!
    print(f"\n❓ {q}\n💬 {answer_policy_question(q)}")

# COMMAND ----------

# -----------------------------------------------------------------------------
# CLEANUP — run only when you've FINISHED the whole agent course
# -----------------------------------------------------------------------------
# The agent (Lessons 04-06) needs the index, so don't delete it early.
# Uncomment to delete:
#
# vsc.delete_index(index_name=INDEX_NAME)
# vsc.delete_endpoint(name=ENDPOINT_NAME)

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Add a policy row about gift wrapping, re-run Cells 2 and 4 (index.sync),
#     and ask about gift wrapping. How long until the answer appears?
#
# E2. In Cell 5, search "money back". Which chunk ranks first? Why does that
#     work even though "refund" is never in the query?
#
# E3. Change num_results to 1 in Cell 5 for the Gold sneakers question. What
#     information goes missing from a possible answer?
#
# E4. (Thinking) Why do we enable Change Data Feed on the docs table? What
#     would happen to the index without it?
#
# E5. (Thinking) Which questions belong to the SQL tools from Lesson 02 and
#     which to search_store_policies? Write two of each.
#
# Next — Lesson 04: build and deploy the real agent with all 5 tools.
