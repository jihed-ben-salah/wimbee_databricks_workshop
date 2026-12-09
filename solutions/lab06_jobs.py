# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lab 6 - Automate the pipeline: Lakeflow Jobs and Declarative Pipelines
# MAGIC
# MAGIC **Goal:** turn the pipeline into a scheduled, multi-task **Job**, so the agents always answer from fresh data.
# MAGIC
# MAGIC **Databricks components:** Lakeflow Jobs, Lakeflow Spark Declarative Pipelines (streaming tables, materialized views, expectations), Auto Loader, serverless compute, Databricks SDK
# MAGIC
# MAGIC The Job runs the production notebooks in the `pipeline/` folder (same logic as Labs 2-3, packaged in `transforms.py`):
# MAGIC
# MAGIC ```
# MAGIC ingest --> silver --+--> gold ----------+--> quality_checks
# MAGIC                     +--> refresh_index -+
# MAGIC ```
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Define a multi-task Job with dependencies
# MAGIC * Run it on serverless compute and follow its progress
# MAGIC * Configure schedules, triggers and notifications
# MAGIC * Build the same pipeline declaratively, with data-quality expectations
# MAGIC
# MAGIC ### How to work in this notebook
# MAGIC * Run the cells **from top to bottom** with **Shift + Enter**. Read the text cells: they explain what each step does.
# MAGIC * Cells marked **`# TODO`** need your code. The comment above the `TODO` tells you what to write.
# MAGIC * Stuck? Look at the same notebook in the `solutions` folder, or ask an assistant.
# MAGIC * Results marked **Expected:** tell you what you should see.

# COMMAND ----------

# Workshop setup: make the workshop package (src/workshop) importable, then load the settings from workshop.toml
import sys
ROOT = "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 2)[0]
sys.path.insert(0, f"{ROOT}/src")
from workshop.core import setup

ws = setup(spark, dbutils)

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs

w = WorkspaceClient()
WS_ROOT = ROOT.removeprefix("/Workspace")       # workspace path of the package, as Jobs and pipelines expect it
PIPELINE_DIR = f"{WS_ROOT}/pipeline"
JOB_NAME = f"workshop_pipeline_{ws.schema}"
params = {"schema": ws.schema}                   # the pipeline notebooks read the other names from workshop.toml
print("Pipeline notebooks:", PIPELINE_DIR)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Define the tasks and their dependencies
# MAGIC No compute is specified, so every task runs on **serverless** compute.

# COMMAND ----------

def task(key, notebook, depends_on=()):
    return jobs.Task(
        task_key=key,
        notebook_task=jobs.NotebookTask(notebook_path=f"{PIPELINE_DIR}/{notebook}", base_parameters=params),
        depends_on=[jobs.TaskDependency(task_key=d) for d in depends_on],
    )

tasks = [
    task("ingest", "p1_ingest"),
    task("silver", "p2_silver", ["ingest"]),
]
# Exercise: Add three tasks: gold (p3_gold) and refresh_index (p4_refresh_index) depend on silver; quality_checks (p5_quality_checks) depends on gold and refresh_index
tasks += [
    task("gold", "p3_gold", ["silver"]),
    task("refresh_index", "p4_refresh_index", ["silver"]),
    task("quality_checks", "p5_quality_checks", ["gold", "refresh_index"]),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Create (or update) the Job with a daily schedule
# MAGIC The schedule is created **paused**, so it does not run every day after the workshop. You can unpause it in the Jobs UI.

# COMMAND ----------

settings = dict(
    name=JOB_NAME,
    tasks=tasks,
    schedule=jobs.CronSchedule(quartz_cron_expression="0 0 6 * * ?", timezone_id="Africa/Tunis",
                               pause_status=jobs.PauseStatus.PAUSED),
    max_concurrent_runs=1,
    tags={"workshop": "wimbee_databricks"},
)
existing = [j for j in w.jobs.list(name=JOB_NAME)]
if existing:
    job_id = existing[0].job_id
    w.jobs.reset(job_id=job_id, new_settings=jobs.JobSettings(**settings))
else:
    job_id = w.jobs.create(**settings).job_id
print(f"Job {JOB_NAME}: {w.config.host}/jobs/{job_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Run it now and wait for the result
# MAGIC Open the link printed above while it runs: you can watch the tasks start in dependency order.
# MAGIC Before Lab 7, `refresh_index` finishes without doing anything because your index does not exist yet.

# COMMAND ----------

# Exercise: Trigger a run of the job with w.jobs.run_now and wait for it to finish (.result())
run = w.jobs.run_now(job_id=job_id).result()
print("Result:", run.state.result_state, "-", run.run_page_url)
for t in run.tasks:
    print(f"  {t.task_key:16s} {t.state.result_state}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Explore the Job in the UI
# MAGIC In **Jobs & Pipelines**, open your job and look at:
# MAGIC * the **task graph** (Tasks tab),
# MAGIC * the **run history** and the duration of each task,
# MAGIC * **Schedules & Triggers**: daily at 06:00 (paused), or a *file arrival* trigger on the `raw` volume,
# MAGIC * **Notifications**: send an email when a run fails.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. The same pipeline, declared: Lakeflow Spark Declarative Pipelines
# MAGIC With a Job, **you** write every step and decide the order. With a **declarative pipeline**, you only declare the tables you want
# MAGIC and the quality rules they must respect. Databricks works out the dependencies, runs the steps incrementally (Auto Loader for new files),
# MAGIC and records data-quality metrics.
# MAGIC
# MAGIC Open `pipeline/declarative_pipeline.py` in a new tab and read it. Notice:
# MAGIC * `@dp.table` with `readStream`: a **streaming table** that only processes new files,
# MAGIC * `@dp.materialized_view`: a table that is kept up to date from its sources,
# MAGIC * `@dp.expect_or_drop(...)` / `@dp.expect(...)`: **expectations** (quality rules) that drop or just count bad rows.
# MAGIC
# MAGIC The pipeline writes tables prefixed `dp_` in your schema. It does not apply the late updates of Lab 3, so its figures differ slightly.

# COMMAND ----------

import time

PIPELINE_NAME = f"workshop_declarative_{ws.schema}"
source_file = f"{WS_ROOT}/pipeline/declarative_pipeline.py"
# The pipeline settings, as the Pipelines REST API expects them. We call the REST API directly
# (w.api_client.do) so the code works with any version of the Databricks SDK preinstalled on serverless.
spec = {
    "name": PIPELINE_NAME, "catalog": ws.catalog, "schema": ws.schema,
    "serverless": True, "development": True, "continuous": False,
    "libraries": [{"file": {"path": source_file}}],
    "configuration": {"raw_dir": ws.raw_dir, "workshop_src": f"{ROOT}/src"},
}
found = list(w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NAME}'"))
if found:
    pipeline_id = found[0].pipeline_id
    w.api_client.do("PUT", f"/api/2.0/pipelines/{pipeline_id}", body={"id": pipeline_id, **spec})
else:
    pipeline_id = w.api_client.do("POST", "/api/2.0/pipelines", body=spec)["pipeline_id"]
print(f"Pipeline {PIPELINE_NAME}: {w.config.host}/pipelines/{pipeline_id}")

# COMMAND ----------

# MAGIC %md Start a run (an *update*) and wait for it. Open the link above while it runs: the graph builds itself from the code.

# COMMAND ----------

# Exercise: Start a full refresh of the pipeline with w.pipelines.start_update(pipeline_id=..., full_refresh=True) and keep its update_id
update_id = w.pipelines.start_update(pipeline_id=pipeline_id, full_refresh=True).update_id
while True:
    state = str(w.pipelines.get_update(pipeline_id=pipeline_id, update_id=update_id).update.state).split(".")[-1]
    if state in ("COMPLETED", "FAILED", "CANCELED"):
        break
    print(state, "...")
    time.sleep(20)
print("Pipeline update:", state)

if state != "COMPLETED":
    raise RuntimeError(f"The pipeline update ended with {state}. Open {w.config.host}/pipelines/{pipeline_id} "
                       "and read the error in the event log at the bottom of the page.")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dp_gold_monthly_revenue ORDER BY month

# COMMAND ----------

# MAGIC %md
# MAGIC **Expected:** the update ends with `COMPLETED` and `dp_gold_monthly_revenue` shows 12 months, with the same November drop.
# MAGIC
# MAGIC In the pipeline page, click `dp_silver_orders` and `dp_silver_order_items`, then open **Data quality**:
# MAGIC you see how many rows each expectation dropped (orders without a date, negative quantities).
# MAGIC
# MAGIC | | Lakeflow Job (section 1-3) | Declarative pipeline (section 5) |
# MAGIC |---|---|---|
# MAGIC | You write | every step and its order | the tables and the rules |
# MAGIC | Incremental | you manage it (checkpoints, MERGE) | built in |
# MAGIC | Data quality | your own checks | expectations with metrics |
# MAGIC | Best for | orchestrating anything (notebooks, SQL, pipelines, ML) | building and maintaining data tables |
# MAGIC
# MAGIC The two work together: a Job can run a pipeline as one of its tasks.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(6)

# COMMAND ----------

# MAGIC %md **Done!** Continue with Lab 6b: Databricks SQL, dashboards and Genie.