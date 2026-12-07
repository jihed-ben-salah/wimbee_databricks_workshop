# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline task: Ingest raw files into Bronze
# MAGIC Task of the `workshop_pipeline` Job (Lab 6). Parameter: `schema`. Logic: `src/workshop/transforms.py`; names: `workshop.toml`.

# COMMAND ----------

import sys

ROOT = "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 2)[0]
sys.path.insert(0, f"{ROOT}/src")
from workshop import transforms as T
from workshop.settings import load_settings

dbutils.widgets.text("schema", "solution")             # set by the Job (Lab 6)
settings = load_settings(dbutils.widgets.get("schema"))
cs, RAW_DIR = settings.cs, settings.raw_dir

# COMMAND ----------

for name in T.RAW_FILES + ["late_updates"]:
    (T.read_raw_csv(spark, RAW_DIR, name).write.mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(f"{cs}.bronze_{name}"))
    print("bronze", name, spark.table(f"{cs}.bronze_{name}").count())
