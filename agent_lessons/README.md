# AI Agent Course: a retail analytics agent on Databricks

The second half of the course. `lessons/` built the data: Bronze → Silver → Gold tables. This
course builds an **AI agent** that answers questions about that data and the store's policies,
using Databricks' own stack and the same practices a production team would use.

## Course map

| # | File | Where | You learn |
|---|---|---|---|
| 01 | `01_llm_basics.py` | notebook | Calling models through Unity Gateway, roles, hallucination vs grounding, JSON output, tracing, `ai_query` |
| 02 | `02_tools_uc_functions.py` | notebook | Tools as Unity Catalog functions; tool calling; a hand-written agent loop |
| 03 | `03_rag_ai_search.py` | notebook | RAG: embeddings, an AI Search index, semantic search, a search tool with citations |
| 04 | `04_build_the_agent.md` | Mac terminal | Agent Bricks: scaffold, instructions, tools, run locally, deploy, permissions |
| 05 | `05_evaluate.py` | notebook | Evaluation with MLflow: a dataset from gold tables, LLM judges, custom scorers |
| 06 | `06_production.md` | UI + reading | Gateway governance, monitoring, cost, CI/CD, security, cleanup, checklist |

`common.py` holds the shared setup. Every notebook loads it with `%run ./common`.

## Architecture

```
 lessons/08 (gold tables) ──► UC functions (02) ─┐
 policy docs ──► AI Search index (03) ──► UC fn ─┤
                                                 ▼
          user ──► retail-agent (04, Databricks App) ──► model via Unity Gateway
                                                 │
                                                 └──► MLflow traces ──► evaluation (05) / monitoring (06)
```

## Before you start

1. **Run `lessons/08_project_medallion.py` in Databricks** first. The agent reads its `l08_*`
   tables. Use the same catalog and schema for every agent notebook.
2. **Unity Catalog** must be on. The notebooks stop with a clear message on `hive_metastore`.
3. **Get the repo into Databricks as a Git folder** so `%run ./common` finds `common.py`:
   - commit and push this repo to GitHub
   - in Databricks: **Workspace → Create → Git folder** → paste the repo URL
   - open the notebooks from inside that Git folder

   (If you import files one by one instead, import `common.py` into the same folder as the
   notebooks, or `%run ./common` fails.)
4. Your workspace needs:
   - **Foundation models** under `system.ai` (check: Catalog → system → ai)
   - **AI Search**, for Lesson 03
   - **Databricks Apps**, for Lesson 04

   If a model name in `common.py` doesn't exist in your workspace, put one that does first in
   `MODEL_CANDIDATES`.
5. For Lesson 04, on your Mac: the Databricks CLI, `uv` and the Agent Bricks CLI (install steps
   are in the lesson).

## Cost warning

Model calls cost money per request. The **AI Search endpoint costs money while it exists, even
idle**, and so does the deployed app while it runs. Lesson 06 §7 shows how to clean up. Do it when
you finish.

## Honest notes

- These notebooks were written against the Databricks docs of December 2026 but **haven't been run
  in your workspace yet**. Expect small fixes: a renamed model, or a changed response field.
  Each cell says what to check if it fails.
- The **Agent Bricks CLI is Beta**. If a command differs, trust `agentbricks --help`.

## Docs used

- Agent Bricks CLI: https://docs.databricks.com/aws/en/generative-ai/agent-bricks/
- AI Search (formerly Vector Search): https://docs.databricks.com/aws/en/generative-ai/vector-search
- UC functions as agent tools: https://docs.databricks.com/aws/en/generative-ai/agent-framework/create-custom-tool
- MLflow 3 GenAI evaluation: https://mlflow.org/docs/latest/genai/eval-monitor/
- `ai_query`: https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_query
