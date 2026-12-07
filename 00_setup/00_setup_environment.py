# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00 - Set up the workshop environment (facilitator)
# MAGIC
# MAGIC Run this notebook **once**, as a workspace admin, a few days before the workshop. It creates:
# MAGIC
# MAGIC | Object | Name |
# MAGIC |---|---|
# MAGIC | Catalog | `wimbee_dbx_workshop` |
# MAGIC | Schemas | `shared`, `solution`, and one schema per participant |
# MAGIC | Volumes | `shared.raw` (CSV files), `shared.docs` (PDF documents) |
# MAGIC | AI Search endpoint | `workshop_ai_search` (one unit, shared by everyone) |
# MAGIC | Grants | participants can read shared data, the reference solution and the billing/lineage system tables, and own their schema |
# MAGIC
# MAGIC Then run `01_generate_data` and `02_build_solution`.
# MAGIC
# MAGIC **Before running:** create two groups in *Settings > Identity and access > Groups*: `workshop_participants` (add every attendee) and `workshop_agents` (leave empty; the agents' service principal is added later).

# COMMAND ----------

# MAGIC %pip install -q -r ../requirements.txt
# MAGIC %restart_python

# COMMAND ----------

# Workshop setup: make the workshop package (src/workshop) importable, then load the settings from workshop.toml
import re
import sys
ROOT = "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 2)[0]
sys.path.insert(0, f"{ROOT}/src")
from workshop.core import setup
from workshop.settings import schema_for_user

ws = setup(spark, dbutils, use_schema=False)   # the catalog does not exist yet

# COMMAND ----------

dbutils.widgets.text("participants", "", "Participant emails (comma separated)")
PARTICIPANTS = [e.strip().lower() for e in dbutils.widgets.get("participants").split(",") if e.strip()]
print(f"{len(PARTICIPANTS)} participants")

# COMMAND ----------

# MAGIC %md ## 1. Catalog, schemas and volumes

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {ws.catalog} COMMENT 'Wimbee Databricks workshop'")
for s in [ws.shared_schema, ws.solution_schema]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ws.catalog}.{s}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {ws.catalog}.{ws.shared_schema}.raw COMMENT 'Raw CSV files'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {ws.catalog}.{ws.shared_schema}.docs COMMENT 'PDF sales reports and policies'")
display(spark.sql(f"SHOW SCHEMAS IN {ws.catalog}"))

# COMMAND ----------

# MAGIC %md ## 2. Copy the PDF documents into the `docs` volume
# MAGIC
# MAGIC The documents are in the `data/docs` folder of this package. If the copy fails, upload them manually:
# MAGIC *Catalog > wimbee_dbx_workshop > shared > docs > Upload to this volume*.

# COMMAND ----------

src = f"file:{ROOT}/data/docs"
try:
    for f in dbutils.fs.ls(src):
        dbutils.fs.cp(f.path, f"{ws.docs_dir}/{f.name}")
    display(dbutils.fs.ls(ws.docs_dir))
except Exception as e:
    print("Copy failed, upload the PDFs manually:", e)

# COMMAND ----------

# MAGIC %md ## 3. Participant schemas and permissions

# COMMAND ----------


G = f"`{ws.participants_group}`"
grants = [
    f"GRANT USE CATALOG ON CATALOG {ws.catalog} TO {G}",
    f"GRANT USE SCHEMA, READ VOLUME ON SCHEMA {ws.catalog}.{ws.shared_schema} TO {G}",
    f"GRANT USE SCHEMA, SELECT, EXECUTE ON SCHEMA {ws.catalog}.{ws.solution_schema} TO {G}",
    f"GRANT USE CATALOG ON CATALOG {ws.catalog} TO `{ws.agents_group}`",
    # Lab 5: let participants read lineage and billing system tables
    f"GRANT USE CATALOG ON CATALOG system TO {G}",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA system.billing TO {G}",
    f"GRANT USE SCHEMA, SELECT ON SCHEMA system.access TO {G}",
]
for g in grants:
    try:
        spark.sql(g); print("OK  ", g)
    except Exception as e:
        print("FAIL", g, "->", str(e).splitlines()[0])

for email in PARTICIPANTS:
    s = schema_for_user(email)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ws.catalog}.{s}")
    spark.sql(f"ALTER SCHEMA {ws.catalog}.{s} OWNER TO `{email}`")
    print(f"{email:40s} -> {ws.catalog}.{s}")

# COMMAND ----------

# MAGIC %md ## 4. Shared AI Search endpoint
# MAGIC
# MAGIC One standard endpoint with one unit is enough for all participants. Creation takes a few minutes.
# MAGIC **Delete it after the workshop**: it is billed for every hour it exists.

# COMMAND ----------

from databricks.vector_search.client import VectorSearchClient

vsc = VectorSearchClient(disable_notice=True)
existing = [e["name"] for e in vsc.list_endpoints().get("endpoints", [])]
if ws.ai_search_endpoint not in existing:
    vsc.create_endpoint_and_wait(name=ws.ai_search_endpoint, endpoint_type="STANDARD")
print(vsc.get_endpoint(ws.ai_search_endpoint)["endpoint_status"])

# COMMAND ----------

# MAGIC %md ## 5. Check that the model endpoints exist

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
available = sorted(e.name for e in w.serving_endpoints.list() if e.name.startswith("databricks-"))
for m in [ws.chat_model, ws.embedding_model]:
    print(("OK      " if m in available else "MISSING ") + m)
print("\nAvailable Databricks-hosted endpoints:\n" + "\n".join(available))
# If a model is missing, pick another one from the list and update [models] in workshop.toml (at the root of the package).