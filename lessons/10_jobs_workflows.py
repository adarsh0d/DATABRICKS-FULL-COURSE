# Databricks notebook source
# =============================================================================
# LESSON 10 — Jobs (Lakeflow Jobs): orchestrate, schedule, alert
# =============================================================================
#
# A pipeline that only runs when you click "Run" isn't production. A JOB:
#   * runs TASKS in a graph (A, then B, then C or D)
#   * passes PARAMETERS and TASK VALUES between tasks
#   * RETRIES flaky steps, enforces TIMEOUTS
#   * runs on a SCHEDULE (or when files arrive)
#   * NOTIFIES someone when it fails
#
# The job you'll build:
#
#   refresh_pipeline ──► check_quality ──► quality_gate ──(OK)───────► publish_report
#   (Lesson 09 pipeline)  (notebook)       (if/else)    ──(BAD_DATA)─► alert_bad_data (fails the run)
#
# Task notebooks: lessons/jobs_tasks/10_*.py — open them, they're short.
# Needs: Lesson 09's pipeline exists. Databricks only.

# COMMAND ----------

# MAGIC %pip install -q --upgrade databricks-sdk

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 1 — Setup: find the Lesson 09 pipeline and the task notebooks
# -----------------------------------------------------------------------------
import os
from datetime import timedelta
from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

if "DATABRICKS_RUNTIME_VERSION" not in os.environ:
    raise SystemExit("Lesson 10 runs in Databricks only.")

CATALOG = spark.sql("SELECT current_catalog()").first()[0]
SCHEMA = spark.sql("SELECT current_schema()").first()[0]

w = WorkspaceClient()
ME = w.current_user.me().user_name

found = list(w.pipelines.list_pipelines(filter=f"name LIKE 'lesson09-retail-{SCHEMA}'"))
if not found:
    raise SystemExit("Lesson 09's pipeline not found — run lessons/09_declarative_pipelines.py first.")
PIPELINE_ID = found[0].pipeline_id

this_notebook = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
TASKS_DIR = this_notebook.rsplit("/", 1)[0] + "/jobs_tasks"
JOB_NAME = f"lesson10-retail-daily-{SCHEMA}"
print("Pipeline:", PIPELINE_ID, "| task notebooks:", TASKS_DIR)

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 2 — Define the job
# -----------------------------------------------------------------------------
# Read each piece slowly — every line is a production habit.
#
# JOB PARAMETERS (parameters=...): set once per run, visible to every task as
#   widgets. Notice we pass catalog/schema EXPLICITLY: a job doesn't run "in
#   your notebook", so current_catalog() there may be the workspace default!
#
# DYNAMIC VALUES ("{{job.run_id}}"): filled in by Databricks at run time.
#
# TASK VALUES ("{{tasks.check_quality.values.status}}"): results one task
#   publishes (dbutils.jobs.taskValues.set) and later tasks read.
#
# No cluster is specified -> tasks run on SERVERLESS jobs compute. If your
# workspace has no serverless jobs, add a job cluster (see the docs) here.

def notebook(name, **params):
    return jobs.NotebookTask(notebook_path=f"{TASKS_DIR}/{name}", base_parameters=params or None)

def after(task_key, outcome=None):
    return [jobs.TaskDependency(task_key=task_key, outcome=outcome)]

job_settings = dict(
    name=JOB_NAME,
    max_concurrent_runs=1,                    # never two runs writing the same tables at once
    parameters=[
        jobs.JobParameterDefinition(name="catalog", default=CATALOG),
        jobs.JobParameterDefinition(name="schema", default=SCHEMA),
        jobs.JobParameterDefinition(name="min_valid_pct", default="90"),
    ],
    tasks=[
        jobs.Task(task_key="refresh_pipeline",
                  pipeline_task=jobs.PipelineTask(pipeline_id=PIPELINE_ID),
                  max_retries=2,                              # flaky? try again...
                  min_retry_interval_millis=60_000,           # ...after a minute
                  timeout_seconds=3600),                      # never hang forever
        jobs.Task(task_key="check_quality",
                  depends_on=after("refresh_pipeline"),
                  notebook_task=notebook("10_check_quality"),
                  timeout_seconds=900),
        jobs.Task(task_key="quality_gate",
                  depends_on=after("check_quality"),
                  condition_task=jobs.ConditionTask(
                      op=jobs.ConditionTaskOp.EQUAL_TO,
                      left="{{tasks.check_quality.values.status}}",
                      right="OK")),
        jobs.Task(task_key="publish_report",
                  depends_on=after("quality_gate", outcome="true"),
                  notebook_task=notebook("10_publish_report", run_id="{{job.run_id}}")),
        jobs.Task(task_key="alert_bad_data",
                  depends_on=after("quality_gate", outcome="false"),
                  notebook_task=notebook("10_alert_bad_data")),
    ],
    # Every day at 06:00 UTC — created PAUSED so it doesn't cost money until you unpause.
    schedule=jobs.CronSchedule(quartz_cron_expression="0 0 6 * * ?",
                               timezone_id="UTC",
                               pause_status=jobs.PauseStatus.PAUSED),
    email_notifications=jobs.JobEmailNotifications(on_failure=[ME]),
)

existing = list(w.jobs.list(name=JOB_NAME))
if existing:
    JOB_ID = existing[0].job_id
    w.jobs.reset(job_id=JOB_ID, new_settings=jobs.JobSettings(**job_settings))   # idempotent
    print("Updated job", JOB_ID)
else:
    JOB_ID = w.jobs.create(**job_settings).job_id
    print("Created job", JOB_ID)

print(f"Open it: {w.config.host}/jobs/{JOB_ID}")
# Open the link and look at the Tasks tab: the graph you drew in the header.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 3 — Run it now and wait (the happy path)
# -----------------------------------------------------------------------------
# PREDICT: which task will be "Excluded" (skipped)? Why?

def run_and_report(**job_parameters):
    waiter = w.jobs.run_now(job_id=JOB_ID, job_parameters=job_parameters or None)
    try:
        waiter.result(timeout=timedelta(minutes=45))     # raises if the run fails
    except Exception as e:
        print("Run did not succeed:", str(e).splitlines()[0])
    run = w.jobs.get_run(run_id=waiter.response.run_id)
    print("Run page:", run.run_page_url)
    for t in sorted(run.tasks, key=lambda t: t.start_time or 0):
        print(f"  {t.task_key:18s} {t.state.result_state.value if t.state.result_state else t.state.life_cycle_state.value}")
    return run

run1 = run_and_report()

display(spark.table(f"{CATALOG}.{SCHEMA}.l10_pipeline_runs").orderBy("run_at", ascending=False))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 4 — The unhappy path: raise the quality bar
# -----------------------------------------------------------------------------
# Same job, different PARAMETER. With 99% required, ~5% missing amounts is
# too many -> gate goes "false" -> alert_bad_data runs and FAILS the run ->
# you get the failure email. publish_report is skipped: no bad report published.

run2 = run_and_report(min_valid_pct="99")

# Check your inbox, and the job's Runs tab: one green run, one red run.
#
# REPAIR RUN: after fixing a problem you don't re-run everything — open the
# failed run → "Repair run" re-runs only the failed/skipped tasks.
# (SDK: w.jobs.repair_run(run_id=..., rerun_tasks=[...]))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 5 — Scheduling and triggers (read, then decide)
# -----------------------------------------------------------------------------
# The job has a PAUSED daily schedule. Options (Job page → Schedules & Triggers):
#   * Scheduled  : cron, like ours
#   * File arrival: run when new files land in /Volumes/.../course/retail
#                   (fits Auto Loader bronze perfectly)
#   * Continuous : always running (streaming)
#
# To unpause from code (costs money daily — only if you mean it):
#   w.jobs.update(job_id=JOB_ID, new_settings=jobs.JobSettings(
#       schedule=jobs.CronSchedule(quartz_cron_expression="0 0 6 * * ?",
#                                  timezone_id="UTC", pause_status=jobs.PauseStatus.UNPAUSED)))

# COMMAND ----------

# -----------------------------------------------------------------------------
# CELL 6 — The industry way: jobs as code (Asset Bundles)
# -----------------------------------------------------------------------------
# We created the job with Python, which is already better than clicking:
# it's repeatable. Teams go one step further and keep jobs in YAML next to
# the code, deployed by CI with `databricks bundle deploy`. Same job:
#
#   # databricks.yml
#   bundle: { name: retail }
#   resources:
#     jobs:
#       retail_daily:
#         name: retail-daily
#         max_concurrent_runs: 1
#         parameters:
#           - { name: min_valid_pct, default: "90" }
#         tasks:
#           - task_key: refresh_pipeline
#             pipeline_task: { pipeline_id: ${resources.pipelines.retail.id} }
#             max_retries: 2
#           - task_key: check_quality
#             depends_on: [{ task_key: refresh_pipeline }]
#             notebook_task: { notebook_path: ./lessons/jobs_tasks/10_check_quality.py }
#           ...
#   targets:
#     dev:  { mode: development, default: true }
#     prod: { mode: production }
#
# Why: the job's definition is reviewed in pull requests, versioned in git,
# and deployed identically to dev and prod.

# COMMAND ----------

# -----------------------------------------------------------------------------
# CLEANUP (optional)
# -----------------------------------------------------------------------------
# w.jobs.delete(job_id=JOB_ID)
# spark.sql(f"DROP TABLE IF EXISTS {CATALOG}.{SCHEMA}.l10_pipeline_runs")

# COMMAND ----------

# =============================================================================
# EXERCISES
# =============================================================================
# E1. Add a 4th notebook task "refresh_gold_summary" that runs in PARALLEL
#     with check_quality (both depend only on refresh_pipeline). Draw the graph.
#
# E2. Make check_quality ALSO publish the number of distinct categories as a
#     task value, and add it as a column in l10_pipeline_runs.
#
# E3. Change the trigger to "file arrival" on the retail volume folder (UI).
#     Drop a new CSV in (like Lesson 09, Cell 7) and watch the job start itself.
#
# E4. (Thinking) Why max_concurrent_runs=1? Describe what could go wrong with
#     two overlapping runs.
#
# E5. (Thinking) The pipeline has its own retries. Why ALSO retry the job task?
#     When would retries make things WORSE? (Hint: non-idempotent steps.)
