# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline task: Refresh the AI Search index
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

from databricks.sdk import WorkspaceClient

index_name = f"{cs}.doc_chunks_index"
w = WorkspaceClient()
try:
    w.vector_search_indexes.sync_index(index_name=index_name)
    print("Sync started for", index_name)
except Exception as e:
    # Before Lab 7 the index does not exist yet: the task succeeds and does nothing.
    print("Index not refreshed:", str(e).splitlines()[0][:200])
