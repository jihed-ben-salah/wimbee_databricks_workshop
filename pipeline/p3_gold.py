# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline task: Build Gold KPI tables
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

lines = T.sales_lines(spark.table(f"{cs}.silver_orders"), spark.table(f"{cs}.silver_order_items"),
                     spark.table(f"{cs}.silver_products"))
for name, df in {"gold_monthly_revenue": T.gold_monthly_revenue(lines),
                 "gold_product_performance": T.gold_product_performance(lines),
                 "gold_regional_kpis": T.gold_regional_kpis(lines)}.items():
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{cs}.{name}")
    print(name, spark.table(f"{cs}.{name}").count())
