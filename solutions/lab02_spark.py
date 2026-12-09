# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lab 2 - Distributed processing with Spark and PySpark
# MAGIC
# MAGIC **Goal:** understand how Spark splits work across a cluster, then load the raw files into **Bronze** tables.
# MAGIC
# MAGIC **Databricks components:** Apache Spark, PySpark DataFrames, query profile, Volumes, Auto Loader, Delta Lake
# MAGIC
# MAGIC **Builds:** `sales_events` (large table) and the Bronze tables used by the data analyst agent.
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Explain the difference between transformations (lazy) and actions
# MAGIC * Recognize narrow and wide transformations and see the shuffle in the query profile
# MAGIC * Load raw CSV files into Bronze Delta tables with ingestion metadata
# MAGIC * Ingest only new files incrementally with Auto Loader
# MAGIC * Spot the data-quality problems hidden in the raw data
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

from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Generate a large table
# MAGIC The order files are small. To *see* distributed processing, we generate 30 million website events directly with Spark.
# MAGIC `spark.range` creates the rows in parallel: no file is read and nothing is collected on the driver.

# COMMAND ----------

N_EVENTS = 30_000_000

events = (spark.range(N_EVENTS)
          .withColumn("event_ts", F.timestamp_seconds(F.lit(1735689600) + (F.rand(1) * 365 * 24 * 3600).cast("long")))
          .withColumn("customer_id", F.format_string("C%05d", (F.rand(2) * 2000 + 1).cast("int")))
          .withColumn("product_id", F.format_string("P%03d", (F.rand(3) * 100 + 1).cast("int")))
          .withColumn("event_type", F.element_at(F.array(F.lit("view"), F.lit("view"), F.lit("view"), F.lit("add_to_cart"), F.lit("purchase")),
                                                 (F.rand(4) * 5 + 1).cast("int")))
          .withColumn("device", F.element_at(F.array(F.lit("mobile"), F.lit("desktop"), F.lit("tablet")), (F.rand(5) * 3 + 1).cast("int")))
          .withColumnRenamed("id", "event_id"))

print("Columns:", events.columns)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Transformations are lazy
# MAGIC The cell above ran instantly: Spark only built a **plan**. `explain()` shows it. Nothing is computed until an **action**.

# COMMAND ----------

purchases = events.filter(F.col("event_type") == "purchase").select("event_ts", "customer_id", "product_id")
purchases.explain()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Actions trigger the work
# MAGIC Run the cell, then open **See performance** (or the Spark UI) under the cell to see the job, its **stages** and the **tasks** that ran in parallel.

# COMMAND ----------

# Exercise: Count the purchase events (an action)
n_purchases = purchases.count()
print(f"{n_purchases:,} purchases")

# COMMAND ----------

# MAGIC %md **Expected:** about **6 million** purchases (one event in five). Open *See performance* under the cell to see the tasks that ran in parallel.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Narrow vs wide transformations
# MAGIC * **Narrow** (`filter`, `select`, `withColumn`): each partition is processed on its own.
# MAGIC * **Wide** (`groupBy`, `join`, `orderBy`): rows with the same key must meet, so data is **shuffled** between executors. This creates a new stage.
# MAGIC
# MAGIC Compare the number of stages of the two cells below in the Spark UI.

# COMMAND ----------

# Narrow only: one stage
events.filter(F.col("device") == "mobile").count()

# COMMAND ----------

# Exercise: Count events by event_type and device (a wide transformation), ordered by count descending
by_type = events.groupBy("event_type", "device").count().orderBy(F.desc("count"))
display(by_type)

# COMMAND ----------

# MAGIC %md
# MAGIC Save the large table as a Delta table. Writing is also an action, executed in parallel by all tasks.

# COMMAND ----------

events.write.mode("overwrite").saveAsTable("sales_events")
display(spark.sql("DESCRIBE DETAIL sales_events").select("format", "numFiles", "sizeInBytes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Load the reference files into Bronze tables (batch)
# MAGIC Bronze = raw data **as received**, plus metadata about where and when it was loaded. We keep every column as a string: cleaning happens in Silver (Lab 3).
# MAGIC Customers, products, order items and late updates are loaded once, as a **batch** read. Orders arrive every month: they get **Auto Loader** in section 6.

# COMMAND ----------

def read_raw_csv(name):
    return (spark.read.option("header", True).csv(f"{ws.raw_dir}/{name}/")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp()))

# COMMAND ----------

# Exercise: Load each dataset folder and save it as a table named bronze_<name>
for name in ["customers", "products", "order_items", "late_updates"]:
    df = read_raw_csv(name)
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"bronze_{name}")
    print(f"bronze_{name:12s} {spark.table(f'bronze_{name}').count():>9,} rows")

# COMMAND ----------

# MAGIC %md **Expected:** customers 2,000 - products 100 - order_items 196,041 - late_updates 500 rows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Incremental ingestion with Auto Loader
# MAGIC In real life, a new orders file lands every month. Re-reading every file each time is slow and creates duplicates.
# MAGIC **Auto Loader** (`cloudFiles`) remembers which files it has already processed (in a *checkpoint*) and only loads the **new** ones.
# MAGIC
# MAGIC To see it, we simulate the arrival of files in your own **landing** volume:
# MAGIC 1. copy the January-November files, run Auto Loader: 11 files are loaded,
# MAGIC 2. copy the December file, run Auto Loader again: **only the new file** is loaded.

# COMMAND ----------

LANDING = f"/Volumes/{ws.catalog}/{ws.schema}/landing"
spark.sql("CREATE VOLUME IF NOT EXISTS landing COMMENT 'Files arriving from the source system'")

# Start from a clean state (so the lab can be re-run)
dbutils.fs.rm(f"{LANDING}/orders", True)
dbutils.fs.rm(f"{LANDING}/_autoloader", True)
spark.sql("DROP TABLE IF EXISTS bronze_orders")

# Step 1: the files of January to November arrive
for f in dbutils.fs.ls(f"{ws.raw_dir}/orders"):
    if not f.name.endswith("_12.csv"):
        dbutils.fs.cp(f.path, f"{LANDING}/orders/{f.name}")
print(len(dbutils.fs.ls(f"{LANDING}/orders")), "files in the landing folder")

# COMMAND ----------

def ingest_orders():
    """Load only the new files of the landing folder into bronze_orders, then stop."""
    stream = (spark.readStream.format("cloudFiles")                     # Auto Loader
              .option("cloudFiles.format", "csv")
              .option("header", "true")
              .option("cloudFiles.schemaLocation", f"{LANDING}/_autoloader/schema")   # where the inferred schema is kept
              .load(f"{LANDING}/orders")
              .withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_ingested_at", F.current_timestamp()))
    # Exercise: Write the stream to the table bronze_orders with a checkpointLocation (f"{LANDING}/_autoloader/checkpoint") and trigger(availableNow=True), using .toTable(...)
    query = (stream.writeStream
             .option("checkpointLocation", f"{LANDING}/_autoloader/checkpoint")   # remembers which files were loaded
             .trigger(availableNow=True)                                          # process all new files, then stop
             .toTable("bronze_orders"))
    query.awaitTermination()

ingest_orders()
print(f"bronze_orders: {spark.table('bronze_orders').count():,} rows")

# COMMAND ----------

# MAGIC %md **Expected:** 86,044 rows (January to November).

# COMMAND ----------

# Step 2: the December file arrives. Run Auto Loader again: only the new file is processed.
dbutils.fs.cp(f"{ws.raw_dir}/orders/orders_2025_12.csv", f"{LANDING}/orders/orders_2025_12.csv")
ingest_orders()
print(f"bronze_orders: {spark.table('bronze_orders').count():,} rows")
display(spark.sql("SELECT _source_file, COUNT(*) AS rows FROM bronze_orders GROUP BY 1 ORDER BY 1"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Expected:** 96,696 rows: the 10,652 December rows were added, and the other files were **not** read again.
# MAGIC Run the cell once more: the count does not change, because there is no new file.
# MAGIC
# MAGIC Auto Loader added a `_rescued_data` column: it keeps any value that does not fit the expected schema instead of losing it.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Explore the raw data quality
# MAGIC Bronze data is messy on purpose. Find the problems you will fix in Lab 3.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Duplicated orders
# MAGIC SELECT COUNT(*) AS rows, COUNT(DISTINCT order_id) AS distinct_orders FROM bronze_orders

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Mixed date formats and missing dates
# MAGIC SELECT CASE WHEN order_date RLIKE '^[0-9]{4}-' THEN 'yyyy-MM-dd'
# MAGIC             WHEN order_date RLIKE '^[0-9]{2}/' THEN 'dd/MM/yyyy'
# MAGIC             ELSE 'missing or other' END AS date_format, COUNT(*) AS rows
# MAGIC FROM bronze_orders GROUP BY 1

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Exercise: Find the distinct region values in bronze_customers (look at spelling and spaces)
# MAGIC SELECT region, COUNT(*) AS customers FROM bronze_customers GROUP BY region ORDER BY region

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Negative quantities and unknown products
# MAGIC SELECT SUM(CASE WHEN try_cast(quantity AS INT) <= 0 THEN 1 ELSE 0 END) AS bad_quantity,
# MAGIC        SUM(CASE WHEN product_id NOT IN (SELECT product_id FROM bronze_products) THEN 1 ELSE 0 END) AS unknown_product
# MAGIC FROM bronze_order_items

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(2)

# COMMAND ----------

# MAGIC %md **Done!** Your schema now contains `sales_events` and five Bronze tables. Continue with Lab 3.