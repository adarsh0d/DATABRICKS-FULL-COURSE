# Lesson 15: Databricks Asset Bundles (DABs)

In lessons 09 and 10 you created a pipeline and a job **with Python SDK calls from a notebook**.
That beats clicking, but it still has problems:
- The job's settings live **inside a notebook cell**, not as a reviewable definition.
- To get the same job in a **prod** workspace, you'd edit ids and names by hand.
- Nothing tells you what changed between yesterday's job and today's.
- If you delete a task from your code, the job still has it.

An **Asset Bundle** fixes all of that. It's a folder containing:
- **YAML** describing your jobs, pipelines and other resources (*what* should exist)
- the **code** they run (notebooks, Python files)
- **targets** (dev, prod), with the settings that differ per environment

Then **one command** makes a workspace match the folder:

```bash
databricks bundle deploy -t dev
```

Think of it as **infrastructure as code** (like Terraform, which bundles use underneath) for
Databricks. It's the industry-standard way to ship Databricks work, and the thing lesson 10
cell 6 and agent lesson 06 §5 pointed to.

## Part 1: Anatomy of this bundle

```
15_asset_bundles/
├── databricks.yml                 ← main file: name, variables, targets (dev/prod)
├── resources/
│   ├── retail_pipeline.yml        ← the lesson 09 pipeline, declared
│   └── retail_job.yml             ← the lesson 10 job, declared
└── src/
    ├── pipeline/retail_pipeline.py    ← pipeline code (copy of 09, tables named l15_*)
    └── tasks/                         ← job task notebooks (copies of 10's)
```

Why copies with `l15_` names? A table can belong to only **one** pipeline. Lesson 09's
pipeline already owns the `l09_*` tables, so this bundle's pipeline makes its own.

Read the three YAML files now, side by side with lesson 09 cell 3 and lesson 10 cell 2. It's the
same settings in a different format. Things to notice:

| In the YAML | Meaning |
|---|---|
| `${var.catalog}` | a **variable**: different per target (dev catalog vs prod catalog) |
| `${resources.pipelines.retail_pipeline.id}` | a **reference**: "the id of the pipeline this bundle created". No hard-coded ids. |
| `${workspace.current_user.userName}` | a built-in value, filled in at deploy time |
| `"{{job.run_id}}"`, `"{{tasks...values.status}}"` | **not** bundle syntax: Databricks fills these in at **run** time (lesson 10) |
| `mode: development` | adds a `[dev yourname]` prefix to resource names and pauses schedules, so every developer gets their own safe copy |

> **`${ }` vs `{{ }}`:** `${...}` is replaced when you **deploy**. `{{...}}` is replaced when the
> job **runs**. Mixing them up is the most common bundle mistake.

## Part 2: Set up (once)

You need the **Databricks CLI** on your Mac, the same one as agent lesson 04:

```bash
brew tap databricks/tap && brew install databricks
databricks -v                       # bundles need a recent version; `brew upgrade databricks` if old
databricks auth login --host https://<your-workspace-url> --profile course
```

Then edit **two lines** in `databricks.yml` under `targets: dev:`:
- `host:` your workspace URL (the address in your browser, up to `.com` or `.net`)
- `catalog:` the catalog where you ran lesson 08 (e.g. `sample_ws`)

If lesson 08 ran in a schema other than `default`, set `schema:` there too.

> No terminal? Recent Databricks workspaces can deploy bundles **from the UI**. Open this folder
> inside your **Git folder**, where a deploy option (rocket icon / *Deployments* panel)
> appears for folders that contain a `databricks.yml`. The commands below still explain what that
> button does.

## Part 3: Validate, deploy, run

Run everything from inside the bundle folder:

```bash
cd lessons/15_asset_bundles
```

**1. Validate.** This checks the YAML, variables and paths without changing anything:
```bash
databricks bundle validate
```
PREDICT: what happens if you leave `<your_catalog>` unedited? Try it, read the error, then fix it.

**2. Deploy to dev:**
```bash
databricks bundle deploy            # -t dev is the default target
```
This does three things:
- Uploads `src/` to your workspace (`/Users/<you>/.bundle/retail_course/dev/`).
- Creates the pipeline and the job, named `[dev <you>] retail-pipeline` and `[dev <you>] retail-daily`.
- Records what it created (the deployment **state**), so the next deploy **updates** them instead of creating duplicates.

Open **Jobs & Pipelines** in the UI. Your resources are there, and the job's task graph matches
lesson 10's.

**3. See what's deployed:**
```bash
databricks bundle summary
```

**4. Run the job.** It refreshes the pipeline, checks quality, then publishes:
```bash
databricks bundle run retail_daily
```
You run it by its **resource key** (`retail_daily`), not its display name. Then check the
`l15_*` tables and `l15_pipeline_runs`.

## Part 4: Change it the bundle way

This is the whole point: you change **files**, not the UI.

1. In `resources/retail_job.yml`, change `min_valid_pct` default from `"90"` to `"95"`.
2. `databricks bundle deploy`, then look at the job's parameters in the UI. Updated.
3. Now **change something in the UI** (e.g. rename a task), then `databricks bundle deploy` again.
   PREDICT: who wins? The bundle overwrites your UI change. The **files are the source of truth**.
   That's why teams lock prod jobs so nobody can edit them in the UI.
4. Delete the `alert_bad_data` task from the YAML (and its dependency), then deploy. The task
   disappears from the job too. Put it back afterwards.

> ⚠️ The same applies to whole resources: delete a job's YAML file and deploy, and the **job is
> deleted**. Deleting a **pipeline** can also drop the tables it owns. Review deploys like code.

## Part 5: Dev vs prod

```bash
databricks bundle validate -t prod
```

It's the same code, with different settings from the `prod:` target:
- no `[dev]` prefix, and the schedule really runs
- a different catalog and schema (`variables:` under `prod`)
- deployed to a shared folder, ideally **`run_as` a service principal**, so the job doesn't
  break when *you* leave the company

You can also override a variable for one command, without editing files:
```bash
databricks bundle deploy --var="schema=course_dev"
```

## Part 6: CI/CD — nobody deploys prod from a laptop

In a real team, prod deploys happen **automatically** when a pull request is merged. Here's a
GitHub Actions example. It's not created in this repo, so it can't run by accident.

```yaml
# .github/workflows/deploy-bundle.yml
name: deploy-retail-bundle
on:
  push:
    branches: [main]
    paths: ["lessons/15_asset_bundles/**"]

jobs:
  deploy:
    runs-on: ubuntu-latest
    defaults:
      run:
        working-directory: lessons/15_asset_bundles
    env:
      DATABRICKS_HOST: ${{ secrets.DATABRICKS_HOST }}
      DATABRICKS_CLIENT_ID: ${{ secrets.DATABRICKS_CLIENT_ID }}          # service principal
      DATABRICKS_CLIENT_SECRET: ${{ secrets.DATABRICKS_CLIENT_SECRET }}  # OAuth M2M, never a PAT
    steps:
      - uses: actions/checkout@v4
      - uses: databricks/setup-cli@main
      - run: databricks bundle validate -t prod
      - run: databricks bundle deploy -t prod
```

The usual flow:

```
feature branch ──► PR: `bundle validate` + tests ──► merge to main ──► `bundle deploy -t prod`
     └── you test with `bundle deploy -t dev` (your own [dev] copy) before opening the PR
```

The `${{ }}` in the workflow is **GitHub's** syntax, a third kind of placeholder. Each tool has its own.

## Part 7: Clean up

```bash
databricks bundle destroy           # deletes the dev job + pipeline this bundle created
```

It asks for confirmation. It only removes what **this bundle** deployed, so lesson 09 and 10's
resources are untouched. Tables owned by the bundle's pipeline may be dropped with it.

## Starting your own bundle later

```bash
databricks bundle init              # choose a template, e.g. default-python
```

That generates a ready-made project: `databricks.yml`, a sample job, tests, and a structure
teams use. It's a good start for your capstone project.

## Exercises

- **E1.** Add a second **target** `test` (development mode, `schema: course_test`). Deploy to it
  with `-t test`. How many copies of the job exist now, and how can you tell them apart?
- **E2.** Add a job **variable** `notify_email`, and use it in `email_notifications` instead of
  `${workspace.current_user.userName}`. Give it a different value in `prod`.
- **E3.** Add the lesson 13 tuning habit to the bundle: a new task notebook that runs
  `OPTIMIZE` on `l15_silver_orders`, after `publish_report`.
- **E4.** (Thinking) Lesson 10 created the job with the SDK and `jobs.reset()`. List 3 things the
  bundle gives you that the SDK notebook didn't.
- **E5.** (Thinking) Why should prod `run_as` a service principal instead of your user? What
  breaks on the day you leave the team?
