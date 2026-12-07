# Databricks notebook source
# MAGIC %md
# MAGIC > **Participant version.** Complete the cells marked `# TODO`. The solution is in the `solutions` folder.

# COMMAND ----------

# MAGIC %md
# MAGIC # Lab 6b - Databricks SQL, AI/BI dashboards and Genie
# MAGIC
# MAGIC **Goal:** use the Gold tables the way business users do: SQL on a **SQL warehouse**, an **AI/BI dashboard**, and **Genie** to ask questions in plain language.
# MAGIC
# MAGIC **Databricks components:** SQL warehouses, SQL editor, AI/BI dashboards, Genie (Genie Agents), Unity Catalog functions
# MAGIC
# MAGIC **Builds:** a sales dashboard and a Genie space on your Gold tables. Most of this lab happens in the Databricks interface: this notebook is your guide.
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Run SQL on a SQL warehouse in the SQL editor
# MAGIC * Build and publish an AI/BI dashboard
# MAGIC * Set up Genie so business users can ask questions in plain language
# MAGIC * Compare Genie with the analyst agent you build in Lab 8
# MAGIC
# MAGIC ### How to work in this notebook
# MAGIC * Follow the numbered steps. Steps marked **In the UI** happen in another browser tab; keep this notebook open as your guide.
# MAGIC * Copy the SQL from the cells of this notebook when a step asks for it.
# MAGIC * Results marked **Expected:** tell you what you should see.

# COMMAND ----------

# Workshop setup: make the workshop package (src/workshop) importable, then load the settings from workshop.toml
import sys
ROOT = "/Workspace" + dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get().rsplit("/", 2)[0]
sys.path.insert(0, f"{ROOT}/src")
from workshop.core import setup

ws = setup(spark, dbutils)

# COMMAND ----------

# Fell behind? Uncomment the next line to restore the Gold tables and tool functions.
# ws.restore_checkpoint("6b")

# COMMAND ----------

print("Use these names in the steps below:")
print(f"  Your schema:  {ws.catalog}.{ws.schema}")
print(f"  Gold tables:  {ws.catalog}.{ws.schema}.gold_monthly_revenue, gold_product_performance, gold_regional_kpis")
print(f"  Dashboard name to use: Sales overview - {ws.schema}")
print(f"  Genie space name to use: Sales questions - {ws.schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. SQL warehouses: compute for SQL
# MAGIC Notebooks run on serverless compute for Python and SQL. Dashboards, Genie and BI tools (Power BI, Tableau) use a **SQL warehouse**:
# MAGIC compute optimized for SQL queries, shared by many users, that starts in seconds and stops when idle.
# MAGIC
# MAGIC **In the UI:** left sidebar > **SQL Warehouses**. Open the warehouse (for example *Serverless Starter Warehouse*) and look at its **size**, **auto stop** setting and **Monitoring** tab.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. The SQL editor
# MAGIC **In the UI:** left sidebar > **SQL Editor**.
# MAGIC 1. At the top, select the **SQL warehouse**, then your catalog `wimbee_dbx_workshop` and your schema.
# MAGIC 2. Paste and run the query of the next cell.
# MAGIC 3. Click **Save** and name the query *Revenue by category*.
# MAGIC 4. Left sidebar > **Query History**: find your query and look at its duration and the warehouse that ran it.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Revenue by category and month (copy this query into the SQL editor)
# MAGIC SELECT month, category, ROUND(SUM(revenue), 0) AS revenue
# MAGIC FROM gold_product_performance
# MAGIC GROUP BY month, category
# MAGIC ORDER BY month, revenue DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Build an AI/BI dashboard
# MAGIC **In the UI:** left sidebar > **Dashboards** > **Create dashboard**.
# MAGIC 1. Open the **Data** tab > **Create from SQL**. Create three datasets by pasting the three queries below (one per dataset), and rename them *Monthly revenue*, *Revenue by category* and *Regions*.
# MAGIC 2. Back on the **canvas**, add a visualization for each dataset:
# MAGIC    * *Monthly revenue*: **line** chart, X = month, Y = revenue,
# MAGIC    * *Revenue by category*: **bar** chart, X = month, Y = revenue, color = category (you will see the Outdoor drop in November),
# MAGIC    * *Regions*: **bar** chart or table with the November figures.
# MAGIC 3. Try the AI-assisted authoring: in a new widget, describe the chart you want in plain language (for example *"average order value by month"*).
# MAGIC 4. Add a **filter** on month.
# MAGIC 5. Name the dashboard **Sales overview - &lt;your schema&gt;** (printed above) and click **Publish**.

# COMMAND ----------

print(f"""-- Dataset 1: Monthly revenue
SELECT month, revenue, orders, avg_order_value FROM {ws.catalog}.{ws.schema}.gold_monthly_revenue ORDER BY month;

-- Dataset 2: Revenue by category
SELECT month, category, SUM(revenue) AS revenue FROM {ws.catalog}.{ws.schema}.gold_product_performance GROUP BY month, category;

-- Dataset 3: Regions
SELECT month, region, revenue, orders, avg_order_value FROM {ws.catalog}.{ws.schema}.gold_regional_kpis;""")

# COMMAND ----------

# MAGIC %md
# MAGIC **Expected:** a published dashboard where the category chart shows Outdoor falling sharply in November.
# MAGIC Dashboards read Unity Catalog tables with the viewer's permissions: the governance of Lab 5 applies here too.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Genie: ask questions in plain language
# MAGIC Genie turns a question into SQL on your tables, runs it on the SQL warehouse and shows the answer. Generated queries are read-only.
# MAGIC
# MAGIC **In the UI:** left sidebar > **Genie** (it may be labelled *Genie Agents*) > **New**.
# MAGIC 1. Select your three Gold tables and click **Create**.
# MAGIC 2. Name it **Sales questions - &lt;your schema&gt;**.
# MAGIC 3. In **Configure > Instructions**, add the text of the next cell. Genie, like your agents, works better with clear context.
# MAGIC 4. In the **SQL Queries** tab, add the Unity Catalog function `top_products` from Lab 4 as a trusted asset.
# MAGIC 5. Ask these questions and click **Show code** to read the generated SQL:
# MAGIC    * *What was the revenue by month in 2025?*
# MAGIC    * *What were the five best-selling products in November 2025?*
# MAGIC    * *Which category dropped the most between October and November 2025?*
# MAGIC    * *Why did revenue drop in November 2025?*

# COMMAND ----------

from workshop.prompts import load_prompt

print("Instructions for Genie (stored in src/workshop/prompt_files/genie_instructions.md):\n")
print(load_prompt("genie_instructions"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Expected:** Genie answers the first three questions with correct figures. For the last one, it can show **what** dropped (Outdoor products)
# MAGIC but not **why**: the reason (the Alpine Gear Co. stock-out) is only in the PDF reports.
# MAGIC
# MAGIC | | Genie | Your multi-agent system (Labs 7-8) |
# MAGIC |---|---|---|
# MAGIC | Setup | minutes, no code | code: tools, agents, supervisor |
# MAGIC | Answers from | tables and functions in Unity Catalog | tables, functions **and documents** |
# MAGIC | Best for | business users exploring data | custom workflows that combine several sources and actions |
# MAGIC
# MAGIC Both are complementary: a Genie space can itself become a tool of an agent.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab("6b")

# COMMAND ----------

# MAGIC %md **Done!** Continue with Lab 7.
