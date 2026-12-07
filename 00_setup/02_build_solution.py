# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02 - Build the reference solution (facilitator)
# MAGIC
# MAGIC Runs every solution notebook in the `solution` schema. The results are used:
# MAGIC * by the checkpoints (`restore_checkpoint(lab)`), so participants who fall behind can catch up,
# MAGIC * for your final demo.
# MAGIC
# MAGIC It is also the **end-to-end test** of the package: if a notebook fails here, fix it before the workshop.
# MAGIC Run it after `00_setup_environment` and `01_generate_data`. It takes about 30-40 minutes (the AI Search index and the declarative pipeline are the slowest steps).
# MAGIC Lab 6b is mostly done in the UI: in this run only its SQL cells are executed.

# COMMAND ----------

LABS = ["lab01_workspace", "lab02_spark", "lab03_delta_medallion", "lab04_analytics_tools",
        "lab05_governance", "lab06_jobs", "lab06b_sql_bi", "lab07_knowledge_agent", "lab08_multi_agent", "lab09_evaluation"]

dbutils.widgets.text("start_from", "1", "Start from position in the list (1-10)")
start = int(dbutils.widgets.get("start_from"))

results = {}
for i, nb in enumerate(LABS, start=1):
    if i < start:
        continue
    print(f"Running {nb} ...")
    try:
        dbutils.notebook.run(f"../solutions/{nb}", timeout_seconds=3600, arguments={"schema": "solution"})
        results[nb] = "OK"
    except Exception as e:
        results[nb] = f"FAILED: {str(e).splitlines()[0][:200]}"
        print(results[nb])
        break

for k, v in results.items():
    print(f"{k:28s} {v}")