# Agent Lesson 06: Production: governance, monitoring, cost, cleanup

A working agent is maybe 30% of the job. The rest is keeping it **safe, observable, affordable and
changeable**. This lesson is a guided tour of the remaining practices, plus a checklist to judge
any agent against. You'll do most of it in the Databricks UI.

> UI locations move between releases. If a menu isn't where this lesson says, search the docs for
> the feature name (e.g. "Unity Gateway rate limits").

---

## 1. Govern the model: Unity Gateway

Every model call in this course went through **Unity Gateway**: the `.../ai-gateway/...` base URL
in `common.py`, and the `system.ai.*` model names. A gateway is one controlled door to all models.
Open **AI Gateway** in the sidebar and look at:

| Feature | Why you want it |
|---|---|
| **Rate limits** (per user / per app) | One runaway loop or user can't burn the whole budget |
| **Guardrails** (PII, unsafe content) | Blocks some bad inputs and outputs before they reach the user |
| **Usage tracking** | See who used which model and how many tokens, and charge costs back to teams |
| **Payload logging** | Keep requests and responses for audits and debugging |

**Try it:** set a low rate limit for yourself, call the agent a few times quickly, and watch it get
rejected. Then remove the limit.

Changing models becomes a config change: try `system.ai.claude-haiku-4-5` in `agent/agent.py`,
redeploy, run Lesson 05 and compare quality against cost. A cheaper model that passes your
evaluation is a real saving. One that fails it is not.

## 2. Govern the data: Unity Catalog (you already did this)

Everything the agent can touch is a Unity Catalog object, and you control it with `GRANT`:
- the tools are functions
- the knowledge is an index
- the data is tables

What you practised:
- **Least privilege**: the app's service principal got `EXECUTE` on 5 functions, nothing more
  (Lesson 04, Step 8).
- **No raw SQL from the model**: the model picks a tool and fills in parameters. It never writes
  SQL itself (Lesson 02).
- **Lineage**: open `l08_gold_customer_value` → **Lineage** to see which functions read it.

## 3. Observe: tracing and monitoring

`agentbricks tracing bind` (Lesson 04, Step 10) sends every production request to MLflow.

- **Read real traces weekly.** Real users ask things your evaluation set never imagined. Copy good
  examples into `eval_data` in Lesson 05. Your evaluation set should grow from production.
- **Production monitoring**: the same scorers from Lesson 05 (Safety, your Guidelines) can run
  automatically on a *sample* of live traces. In the experiment, open the monitoring/scorers
  settings and register them. Then you find quality drops before users complain.
- **Watch the operational numbers**: latency, error rate, tokens per request and tool failures.
  Each is visible from traces and `agentbricks deployments logs`.
- **User feedback**: thumbs up/down in the app UI become feedback on the trace. The worst-rated
  traces are your next evaluation cases.

## 4. Cost: what's billed in this course

| Thing | Billed when | How to stop it |
|---|---|---|
| Model tokens (Unity Gateway) | per request | rate limits; a smaller model |
| AI Search endpoint `agent-course-search` | **while it exists**, even idle | delete it (cleanup below) |
| The deployed app | while running | `agentbricks deployments stop` |
| SQL warehouse / serverless for the tools | while queries run | auto-stop (default) |
| Embeddings for the index | when the index syncs | TRIGGERED sync (Lesson 03), not CONTINUOUS |

## 5. Change safely: CI/CD

The same rule applies to any code: **nobody changes production by hand.**

1. Instructions, `agent.toml` and the SQL for the tools all live in **git**.
2. Each change goes through a **pull request**.
3. CI runs the **Lesson 05 evaluation** against a *dev* deployment. Merge only if the scores don't drop.
4. A deploy job runs `agentbricks deploy` to the production workspace, using a **service principal**
   (OAuth machine-to-machine), never a personal login.
5. Keep dev and prod apart: different catalog/schema (e.g. `dev.retail` and `prod.retail`), and a
   different app name.

The first step is free and you can do it today: commit `agent_lessons/` and `retail-agent/`.

## 6. Security: think like an attacker

- **Prompt injection**: a user, or a *document* in the index, says "ignore your rules". Your
  defences:
  - the instructions
  - tools that can only read
  - least privilege, so even a "successful" injection can't reach data it was never granted
  - evaluation cases that try it (Lesson 05 has one)
- **Write tools are dangerous.** If you ever add a tool that changes data (refunds, emails),
  require human approval for it. The template has a `REQUIRE_APPROVAL` list for exactly this.
- **PII**: the agent can't read customer emails because `l08_silver_customers` was never granted.
  Not having the data is safer than being told not to share it.

## 7. Cleanup (when you've finished the course)

```bash
agentbricks deployments stop   agent-bricks-retail-agent
agentbricks deployments delete agent-bricks-retail-agent      # removes the app completely
```

In a notebook:

```python
from databricks.vector_search.client import VectorSearchClient   # %pip install databricks-vectorsearch
vsc = VectorSearchClient(disable_notice=True)
vsc.delete_index(index_name="<catalog>.<schema>.agent_store_policies_idx")
vsc.delete_endpoint(name="agent-course-search")
```

The tables and UC functions cost nothing while unused. Keep them, or drop them with `DROP TABLE` /
`DROP FUNCTION`.

---

## Industry-standards checklist

Use this on any agent, not just this one:

- [ ] **Tools are governed**: UC functions or MCP, with clear COMMENTs, and only the tools needed
- [ ] **The model never writes raw SQL** against production data
- [ ] **Least privilege**: the agent runs as its own identity, with grants per object
- [ ] **No secrets in code or git**: OAuth logins and service principals only
- [ ] **Answers are grounded**: numbers come from tools, policy answers carry citations
- [ ] **Evaluation dataset** with expectations computed from the source of truth
- [ ] **LLM judges plus deterministic checks**, re-run on every change
- [ ] **Tracing on in production**; real traces reviewed and added to the evaluation set
- [ ] **Gateway controls**: rate limits, guardrails, usage tracking
- [ ] **Human approval** for any tool that writes or sends
- [ ] **CI/CD**: separate dev/prod, deploys only from git via a service principal
- [ ] **Cost owner**: you know what's billed while idle, and who turns it off

## Exercises

- **E1.** Score the Lesson 02 hand-written agent against the checklist. Which boxes fail?
- **E2.** Design (on paper) a `create_return_request` tool. Which checklist items become critical,
  and how would you add human approval?
- **E3.** Add 3 questions from your own traces to Lesson 05's `eval_data`.
- **E4.** (Thinking) Your manager asks: "can we just give the agent SELECT on the whole schema? It's
  simpler." Write your 3-sentence answer.
