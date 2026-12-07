# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline task: Clean into Silver and merge late updates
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

t = lambda n: spark.table(f"{cs}.{n}")
w = lambda df, n: df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{cs}.{n}")

w(T.silver_products(t("bronze_products")), "silver_products")
w(T.silver_customers(t("bronze_customers")), "silver_customers")
w(T.silver_orders(t("bronze_orders")), "silver_orders")
w(T.silver_order_items(t("bronze_order_items"), t("silver_products")), "silver_order_items")

T.late_updates(t("bronze_late_updates")).createOrReplaceTempView("late_updates")
spark.sql(T.MERGE_ORDERS_SQL.format(target=f"{cs}.silver_orders", source="late_updates"))
print("silver_orders", t("silver_orders").count())
