# Databricks notebook source
"""Shared helpers for the AI agent lessons.

Every notebook in agent_lessons/ runs `%run ./common` (its own cell, right
after restartPython), which defines these helpers in the notebook. Keeping setup in
ONE place is an industry habit: when Databricks renames a model or you move to
another catalog, you change it here, not in six notebooks.

The "# Databricks notebook source" header makes Databricks treat this file as
a notebook, which is what %run needs. %run must sit alone in its cell.
"""

from databricks.sdk import WorkspaceClient

# Databricks-provided models live in Unity Catalog under system.ai.
# Which ones exist depends on your workspace's region and plan, so we try
# them in order and use the first that answers. Add yours to the front.
MODEL_CANDIDATES = [
    "system.ai.claude-sonnet-5-5",
    "system.ai.claude-sonnet-4-5",
    "system.ai.claude-haiku-4-5",
    "system.ai.gpt-5-6-sol",
]

# Embedding model endpoints used by AI Search (Lesson 03).
EMBEDDING_CANDIDATES = [
    "databricks-qwen3-embedding-0-6b",
    "databricks-gte-large-en",
    "databricks-bge-large-en",
]

# Tables built by lessons/08_project_medallion.py (the data pipeline course).
COURSE_TABLES = {
    "customer_value": "l08_gold_customer_value",
    "monthly_revenue": "l08_gold_monthly_category_revenue",
    "return_rate": "l08_gold_category_return_rate",
    "orders": "l08_silver_orders",
    "customers": "l08_silver_customers",
}


def catalog_schema(spark):
    """The catalog and schema this notebook runs in (same idea as Lessons 06-08)."""
    catalog = spark.sql("SELECT current_catalog()").first()[0]
    schema = spark.sql("SELECT current_schema()").first()[0]
    if catalog == "hive_metastore":
        raise SystemExit("These lessons need Unity Catalog (your notebook is on hive_metastore).")
    return catalog, schema


def check_course_tables(spark, catalog, schema):
    """Fail early, with a clear message, if Lesson 08's tables are missing."""
    missing = [t for t in COURSE_TABLES.values()
               if not spark.catalog.tableExists(f"{catalog}.{schema}.{t}")]
    if missing:
        raise SystemExit(
            f"Missing tables in {catalog}.{schema}: {missing}\n"
            "Run lessons/08_project_medallion.py in Databricks first (same catalog/schema)."
        )
    return {k: f"{catalog}.{schema}.{v}" for k, v in COURSE_TABLES.items()}


def llm_client():
    """An OpenAI-compatible client pointed at Databricks Unity Gateway.

    No API key is pasted anywhere: the token comes from your notebook login.
    Notebook tokens expire after a while, so if calls start failing with 401,
    just re-run the cell that creates the client.
    """
    from openai import OpenAI

    w = WorkspaceClient()
    host = w.config.host.rstrip("/")
    token = w.config.authenticate()["Authorization"].split(" ", 1)[1]
    return OpenAI(api_key=token, base_url=f"{host}/ai-gateway/mlflow/v1")


def pick_model(client, candidates=MODEL_CANDIDATES):
    """Return the first model in `candidates` that answers a tiny request."""
    for name in candidates:
        try:
            client.chat.completions.create(
                model=name, max_tokens=5,
                messages=[{"role": "user", "content": "Reply with OK"}],
            )
            print(f"Using model: {name}")
            return name
        except Exception as e:
            print(f"  {name} not available -> {type(e).__name__}")
    raise SystemExit(
        "None of MODEL_CANDIDATES answered. Open Catalog -> system -> ai, find a\n"
        "chat model your workspace has, and put its full name first in common.py."
    )


def pick_embedding_endpoint(candidates=EMBEDDING_CANDIDATES):
    """Return the first embedding endpoint that exists in this workspace."""
    w = WorkspaceClient()
    for name in candidates:
        try:
            w.serving_endpoints.get(name)
            print(f"Using embedding endpoint: {name}")
            return name
        except Exception:
            print(f"  {name} not found")
    raise SystemExit(
        "No embedding endpoint found. Open Serving in the sidebar, find an\n"
        "embedding model, and put its name first in EMBEDDING_CANDIDATES."
    )


def experiment_path():
    """A per-user MLflow experiment for this course's traces and eval runs."""
    me = WorkspaceClient().current_user.me().user_name
    return f"/Users/{me}/agent-course"
