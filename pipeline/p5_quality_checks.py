# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline task: Data quality checks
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

checks = {
    "silver_orders has no duplicate order_id":
        f"SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM {cs}.silver_orders",
    "silver_orders has no missing order_date":
        f"SELECT COUNT(*) FROM {cs}.silver_orders WHERE order_date IS NULL",
    "silver_order_items has no quantity <= 0":
        f"SELECT COUNT(*) FROM {cs}.silver_order_items WHERE quantity <= 0",
    "gold_monthly_revenue has 12 months":
        f"SELECT 12 - COUNT(*) FROM {cs}.gold_monthly_revenue",
    "gold revenue is positive":
        f"SELECT COUNT(*) FROM {cs}.gold_monthly_revenue WHERE revenue <= 0",
}
failed = []
for name, sql in checks.items():
    bad = spark.sql(sql).first()[0]
    print(("PASS " if bad == 0 else "FAIL ") + name)
    if bad != 0:
        failed.append(name)
if failed:
    raise Exception(f"Data quality checks failed: {failed}")
