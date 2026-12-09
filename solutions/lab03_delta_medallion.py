# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lab 3 - Delta Lake and the medallion architecture
# MAGIC
# MAGIC **Goal:** turn the raw Bronze tables into clean **Silver** tables and business-ready **Gold** tables, using Delta Lake features.
# MAGIC
# MAGIC **Databricks components:** Delta Lake (MERGE, schema enforcement, time travel, liquid clustering, OPTIMIZE, VACUUM), PySpark, Spark SQL
# MAGIC
# MAGIC **Builds:** `silver_*` tables and the three `gold_*` tables that the data analyst agent will query.
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Clean and conform data into Silver tables
# MAGIC * See Delta schema enforcement reject bad data
# MAGIC * Apply late corrections with a single MERGE
# MAGIC * Query an earlier version of a table (time travel)
# MAGIC * Build business-ready Gold tables
# MAGIC * Keep tables fast with liquid clustering, OPTIMIZE and VACUUM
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

# Fell behind in Lab 2? Uncomment the next line to copy the reference Bronze tables into your schema.
# ws.restore_checkpoint(3)

# COMMAND ----------

from pyspark.sql import functions as F

def parse_date(col):
    """Parse ISO (yyyy-MM-dd) and European (dd/MM/yyyy) dates. Anything else becomes null."""
    c = F.col(col)
    return (F.when(c.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(c, "yyyy-MM-dd"))
             .when(c.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(c, "dd/MM/yyyy")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Silver: clean and conform
# MAGIC Rules: fix types (`try_cast` returns null instead of failing), normalize text, parse both date formats, remove duplicates, drop invalid rows.

# COMMAND ----------

silver_products = (spark.table("bronze_products")
    .withColumn("unit_price", F.expr("try_cast(unit_price AS DOUBLE)"))
    .dropDuplicates(["product_id"])
    .select("product_id", "name", "category", "supplier", "unit_price"))
silver_products.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_products")

# COMMAND ----------

# Exercise: Clean bronze_customers: trim + initcap the region, replace a missing segment with 'Unknown', parse signup_date, remove duplicate customer_id
silver_customers = (spark.table("bronze_customers")
    .withColumn("region", F.initcap(F.trim(F.col("region"))))
    .withColumn("segment", F.coalesce(F.col("segment"), F.lit("Unknown")))
    .withColumn("signup_date", parse_date("signup_date"))
    .dropDuplicates(["customer_id"])
    .select("customer_id", "name", "segment", "region", "signup_date"))
silver_customers.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_customers")

# COMMAND ----------

# Exercise: Clean bronze_orders: parse order_date, lower-case status, normalize region, drop rows without a date, remove duplicate order_id
silver_orders = (spark.table("bronze_orders")
    .withColumn("order_date", parse_date("order_date"))
    .withColumn("status", F.lower(F.trim(F.col("status"))))
    .withColumn("region", F.initcap(F.trim(F.col("region"))))
    .filter(F.col("order_date").isNotNull())
    .dropDuplicates(["order_id"])
    .select("order_id", "customer_id", "order_date", "status", "region"))
silver_orders.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_orders")

# COMMAND ----------

silver_items = (spark.table("bronze_order_items")
    .withColumn("line_no", F.expr("try_cast(line_no AS INT)"))
    .withColumn("quantity", F.expr("try_cast(quantity AS INT)"))
    .withColumn("unit_price", F.expr("try_cast(unit_price AS DOUBLE)"))
    .withColumn("discount", F.expr("try_cast(discount AS DOUBLE)"))
    .filter(F.col("quantity") > 0)                                                   # negative quantities
    .join(spark.table("silver_products").select("product_id"), "product_id", "left_semi")  # unknown products
    .dropDuplicates(["order_id", "line_no"])
    .select("order_id", "line_no", "product_id", "quantity", "unit_price", "discount"))
silver_items.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_order_items")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze_orders' AS t, COUNT(*) AS rows FROM bronze_orders UNION ALL
# MAGIC SELECT 'silver_orders', COUNT(*) FROM silver_orders UNION ALL
# MAGIC SELECT 'bronze_order_items', COUNT(*) FROM bronze_order_items UNION ALL
# MAGIC SELECT 'silver_order_items', COUNT(*) FROM silver_order_items

# COMMAND ----------

# MAGIC %md **Expected:** silver_orders 95,478 rows (duplicates and rows without a date removed) and silver_order_items 193,540 rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Schema enforcement
# MAGIC Delta rejects data that does not match the table schema. Run the cell: the append **fails** on purpose.

# COMMAND ----------

bad = spark.createDataFrame([("O9999999", "not a date")], ["order_id", "order_date_text"])
try:
    bad.write.mode("append").saveAsTable("silver_orders")
except Exception as e:
    print("Rejected by Delta:", str(e).splitlines()[0][:200])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. MERGE late updates
# MAGIC `bronze_late_updates` contains 450 corrected orders and 50 new orders. `MERGE` updates the existing rows and inserts the new ones in **one atomic transaction**.

# COMMAND ----------

late = (spark.table("bronze_late_updates")
        .withColumn("order_date", parse_date("order_date"))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("region", F.initcap(F.trim(F.col("region"))))
        .select("order_id", "customer_id", "order_date", "status", "region"))
late.createOrReplaceTempView("late_updates")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Exercise: MERGE late_updates INTO silver_orders on order_id (update matches, insert new orders)
# MAGIC MERGE INTO silver_orders AS t
# MAGIC USING late_updates AS s
# MAGIC ON t.order_id = s.order_id
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC WHEN NOT MATCHED THEN INSERT *

# COMMAND ----------

# MAGIC %md **Expected:** `num_updated_rows` = 450 and `num_inserted_rows` = 50. silver_orders now has 95,528 rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Time travel
# MAGIC Every write creates a new **version** of the table. You can query or restore any version.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY silver_orders

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Orders that changed status in the MERGE: compare version 0 with the current version
# MAGIC SELECT v0.order_id, v0.status AS status_before, cur.status AS status_now
# MAGIC FROM silver_orders VERSION AS OF 0 AS v0
# MAGIC JOIN silver_orders AS cur USING (order_id)
# MAGIC WHERE v0.status <> cur.status
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Gold: business-ready tables
# MAGIC Net revenue = quantity x unit price x (1 - discount), for **completed** orders only.

# COMMAND ----------

lines = (spark.table("silver_order_items")
    .join(spark.table("silver_orders").filter(F.col("status") == "completed"), "order_id")
    .join(spark.table("silver_products").select("product_id", F.col("name").alias("product_name"), "category", "supplier"), "product_id")
    .withColumn("month", F.date_format("order_date", "yyyy-MM"))
    .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount")), 2)))

# COMMAND ----------

gold_monthly = (lines.groupBy("month")
    .agg(F.round(F.sum("revenue"), 2).alias("revenue"),
         F.countDistinct("order_id").alias("orders"),
         F.countDistinct("customer_id").alias("customers"))
    .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2)))
gold_monthly.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_monthly_revenue")

# COMMAND ----------

# Exercise: Build gold_product_performance: units and revenue by month, product_id, product_name, category and supplier
gold_products = (lines.groupBy("month", "product_id", "product_name", "category", "supplier")
    .agg(F.sum("quantity").alias("units"), F.round(F.sum("revenue"), 2).alias("revenue")))
gold_products.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_product_performance")

# COMMAND ----------

# Exercise: Build gold_regional_kpis: revenue, orders and avg_order_value by month and region
gold_regional = (lines.groupBy("month", "region")
    .agg(F.round(F.sum("revenue"), 2).alias("revenue"), F.countDistinct("order_id").alias("orders"))
    .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2)))
gold_regional.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_regional_kpis")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. First look at the business story
# MAGIC Plot the monthly revenue (bar chart). Something happened in November...

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM gold_monthly_revenue ORDER BY month

# COMMAND ----------

# MAGIC %md **Expected:** 12 months. October about EUR 1.62 million, November about EUR 1.27 million (**-21.6%**), December about EUR 1.94 million. Keep this drop in mind: the agents will explain it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Keep tables fast: liquid clustering, OPTIMIZE and VACUUM
# MAGIC Every write adds small files. Over time, queries slow down. Delta Lake has three maintenance tools:
# MAGIC
# MAGIC | Command | What it does |
# MAGIC |---|---|
# MAGIC | `CLUSTER BY` | **Liquid clustering**: keeps rows with similar values (for example the same dates) in the same files, so queries that filter on them read fewer files. It replaces partitioning and Z-ORDER. |
# MAGIC | `OPTIMIZE` | Compacts small files into bigger ones and applies the clustering. |
# MAGIC | `VACUUM` | Deletes old data files that no version of the table needs anymore (after the retention period, 7 days by default). Time travel works only within that period. |
# MAGIC
# MAGIC On Unity Catalog managed tables, **predictive optimization** can run OPTIMIZE and VACUUM for you automatically.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Before: how many files, clustering columns?
# MAGIC DESCRIBE DETAIL silver_orders

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Exercise: Enable liquid clustering on silver_orders by order_date, then run OPTIMIZE on the table
# MAGIC ALTER TABLE silver_orders CLUSTER BY (order_date);
# MAGIC OPTIMIZE silver_orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- After: look at numFiles and clusteringColumns
# MAGIC DESCRIBE DETAIL silver_orders

# COMMAND ----------

# MAGIC %sql
# MAGIC -- VACUUM removes files older than the retention period. On a new table, nothing is old enough yet: the command is safe.
# MAGIC VACUUM silver_orders;
# MAGIC -- Every maintenance operation is recorded in the history
# MAGIC DESCRIBE HISTORY silver_orders LIMIT 5

# COMMAND ----------

# MAGIC %md **Expected:** `clusteringColumns` = `["order_date"]`, and the history shows the `CLUSTER BY`, `OPTIMIZE` and `VACUUM` operations.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(3)

# COMMAND ----------

# MAGIC %md **Done!** You have a complete medallion pipeline. In Lab 4 you turn the Gold tables into tools for the agent.