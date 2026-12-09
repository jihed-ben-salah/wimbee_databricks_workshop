# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lab 1 - Workspace, notebooks and compute
# MAGIC
# MAGIC **Goal:** get comfortable with the Databricks workspace before building the project.
# MAGIC
# MAGIC **Databricks components:** Workspace, Notebooks, Serverless compute, Databricks Assistant, Catalog Explorer, Volumes
# MAGIC
# MAGIC **Before you start:** attach this notebook to **Serverless** compute (top-right *Connect* menu).
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Navigate the workspace and attach a notebook to serverless compute
# MAGIC * Mix Python and SQL cells in one notebook
# MAGIC * Read files stored in a Unity Catalog volume
# MAGIC * Create a chart from a query result
# MAGIC * Get help from Databricks Assistant (generate, fix and explain code)
# MAGIC * Find tables and volumes in Catalog Explorer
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

# MAGIC %md
# MAGIC ## 1. Python cells
# MAGIC A notebook mixes code and documentation. `spark` (the SparkSession) is already available.

# COMMAND ----------

print("Spark version:", spark.version)
print("Current catalog and schema:", spark.sql("SELECT current_catalog(), current_schema()").first())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. SQL cells
# MAGIC Start a cell with `%sql` to write SQL. It uses the same catalog and schema.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Exercise: Write a SQL query that returns the current user and the current date
# MAGIC SELECT current_user() AS me, current_date() AS today

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Files in a volume
# MAGIC Volumes store files (CSV, PDF, images) under Unity Catalog governance. The raw data for the project is in the `shared.raw` volume, with **one folder per dataset** (orders are split into one file per month).

# COMMAND ----------

# Exercise: List the content of the orders folder (f"{ws.raw_dir}/orders") with dbutils.fs.ls and display the result
display(dbutils.fs.ls(f"{ws.raw_dir}/orders"))

# COMMAND ----------

# Read CSV files directly with SQL: read_files() works on any folder of a volume
display(spark.sql(f"SELECT * FROM read_files('{ws.raw_dir}/products/', format => 'csv', header => true) LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Visualizations
# MAGIC Run the cell below, then click **+** next to the result table and choose *Visualization* to create a bar chart of products by category.

# COMMAND ----------

products = spark.read.option("header", True).csv(f"{ws.raw_dir}/products/")
# Exercise: Count the products per category and display the result
display(products.groupBy("category").count().orderBy("count", ascending=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Your AI pair programmer: Databricks Assistant
# MAGIC Databricks Assistant is built into every notebook and SQL editor. It knows your tables and your code. Try it now:
# MAGIC
# MAGIC 1. **Generate code:** click in the empty cell below, press **Ctrl + I** (Windows) or **Cmd + I** (Mac) and type:
# MAGIC    *"Show the 5 most expensive products with their category"*. Accept the suggestion and run the cell.
# MAGIC 2. **Fix an error:** run the cell after it. It fails on purpose. Click **Diagnose error** (or type `/fix` in the Assistant) and apply the fix.
# MAGIC 3. **Explain code:** select the code of section 4 and type `/explain` in the Assistant panel (sparkle icon, top right).
# MAGIC
# MAGIC Use the Assistant freely in the next labs, but read and understand what it writes.

# COMMAND ----------

# DBTITLE 1,Top 5 most expensive products
# Show the 5 most expensive products with their category
display(products.select("name", "category", "unit_price").orderBy(products["unit_price"].cast("double").desc()).limit(5))

# COMMAND ----------

# This cell contains a mistake on purpose: run it, then use the Assistant to fix it
display(products.groupBy("category").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Explore the catalog
# MAGIC Open **Catalog** in the left sidebar and find:
# MAGIC 1. the catalog `wimbee_dbx_workshop`,
# MAGIC 2. the `shared` schema and its two volumes,
# MAGIC 3. your own schema (its name is printed at the top of this notebook). It is empty for now: you will fill it in the next labs.
# MAGIC
# MAGIC **Done!** Continue with Lab 2.