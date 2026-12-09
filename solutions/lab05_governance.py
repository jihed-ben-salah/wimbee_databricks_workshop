# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lab 5 - Governance with Unity Catalog
# MAGIC
# MAGIC **Goal:** document your data, give the agents **read-only** access to exactly what they need, and trace where the data comes from.
# MAGIC
# MAGIC **Databricks components:** Unity Catalog (grants, comments, lineage, column masks, row filters), Catalog Explorer, system tables (lineage, billing)
# MAGIC
# MAGIC The agents run as members of the `workshop_agents` group. They must be able to **read Gold tables and call the tools**, and nothing else.
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Use the three-level namespace catalog.schema.object
# MAGIC * Document tables and columns
# MAGIC * Grant least-privilege, read-only access to a group
# MAGIC * Follow data lineage from Gold back to the raw files
# MAGIC * Hide sensitive values and rows with column masks and row filters
# MAGIC * Find what Databricks costs with the billing system tables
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

# Fell behind in Lab 4? Uncomment the next line to restore the Gold tables and tool functions.
# ws.restore_checkpoint(5)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The three-level namespace
# MAGIC Every object has a full name: `catalog.schema.object`.

# COMMAND ----------

print(f"Your Gold table:  {ws.catalog}.{ws.schema}.gold_monthly_revenue")
print(f"Your tool:        {ws.catalog}.{ws.schema}.revenue_change")
display(spark.sql("SHOW TABLES"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Document the data
# MAGIC Comments appear in Catalog Explorer and help both people and AI (agents, Genie) understand the data.

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE gold_monthly_revenue IS 'Net revenue of completed orders by month (YYYY-MM). Source: silver_orders, silver_order_items.';
# MAGIC ALTER TABLE gold_monthly_revenue ALTER COLUMN revenue COMMENT 'Net revenue in EUR: quantity x unit price x (1 - discount)';
# MAGIC COMMENT ON TABLE gold_product_performance IS 'Units sold and net revenue by month and product, with category and supplier.';
# MAGIC COMMENT ON TABLE gold_regional_kpis IS 'Net revenue, orders and average order value by month and sales region.';

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Grant read-only access to the agents
# MAGIC Privileges are inherited: `USE SCHEMA` lets the group see the schema, then we grant `SELECT` on each Gold table and `EXECUTE` on each tool.

# COMMAND ----------

spark.sql(f"GRANT USE SCHEMA ON SCHEMA {ws.catalog}.{ws.schema} TO `{ws.agents_group}`")

# COMMAND ----------

# Exercise: Grant SELECT on the three Gold tables and EXECUTE on the four tool functions to the workshop_agents group
for t in ["gold_monthly_revenue", "gold_product_performance", "gold_regional_kpis"]:
    spark.sql(f"GRANT SELECT ON TABLE {t} TO `{ws.agents_group}`")
from workshop.tools import tool_names

for fn in tool_names():
    spark.sql(f"GRANT EXECUTE ON FUNCTION {fn} TO `{ws.agents_group}`")

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS `workshop_agents` ON TABLE gold_monthly_revenue

# COMMAND ----------

# MAGIC %md
# MAGIC **Check:** the agents have **no** access to Silver or Bronze tables, so they cannot read raw customer data. Run the cell below: the list is empty.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS `workshop_agents` ON TABLE silver_customers

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Lineage
# MAGIC Unity Catalog records lineage automatically. Open **Catalog > your schema > gold_monthly_revenue > Lineage** and click *See lineage graph*: you can follow the data back to the CSV files in the volume.
# MAGIC
# MAGIC The same information is available as a system table (if system tables are enabled in your workspace):

# COMMAND ----------

try:
    display(spark.sql(f"""
        SELECT DISTINCT source_table_full_name, target_table_full_name
        FROM system.access.table_lineage
        WHERE target_table_catalog = '{ws.catalog}' AND target_table_schema = '{ws.schema}'
          AND source_table_full_name IS NOT NULL
        ORDER BY target_table_full_name"""))
except Exception as e:
    print("System tables are not available here; use the lineage graph in Catalog Explorer instead.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Fine-grained access: column masks and row filters
# MAGIC GRANT works on whole tables. Sometimes you need finer control:
# MAGIC * a **column mask** hides part of a value (for example customer names) for some users,
# MAGIC * a **row filter** shows each user only the rows they are allowed to see (for example one region).
# MAGIC
# MAGIC Both are SQL functions attached to the table. They apply to **every** query, from notebooks, SQL, dashboards, Genie or agents.
# MAGIC Here, workspace admins (the facilitator) see everything; other users see masked names and only the North region.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION mask_customer_name(name STRING)
# MAGIC RETURN CASE WHEN is_member('admins') THEN name ELSE CONCAT(LEFT(name, 4), '****') END;
# MAGIC
# MAGIC ALTER TABLE silver_customers ALTER COLUMN name SET MASK mask_customer_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Exercise: Create a function region_filter(region STRING) that returns TRUE for admins or for the 'North' region, and set it as ROW FILTER on silver_customers ON (region)
# MAGIC CREATE OR REPLACE FUNCTION region_filter(region STRING)
# MAGIC RETURN is_member('admins') OR region = 'North';
# MAGIC
# MAGIC ALTER TABLE silver_customers SET ROW FILTER region_filter ON (region);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Participants see masked names and only the North region. The facilitator (admin) sees everything.
# MAGIC SELECT region, COUNT(*) AS customers, MIN(name) AS example_name FROM silver_customers GROUP BY region

# COMMAND ----------

# MAGIC %md
# MAGIC Remove the mask and the filter: the Job in Lab 6 rewrites this table, and these rules are only a demonstration.

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE silver_customers ALTER COLUMN name DROP MASK;
# MAGIC ALTER TABLE silver_customers DROP ROW FILTER;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. What does it cost? Billing system tables
# MAGIC Every Databricks usage is recorded in `system.billing.usage`, in DBUs (Databricks Units). Joined with `system.billing.list_prices`,
# MAGIC it gives the list cost by product. This is how teams monitor and charge back their Databricks spending.
# MAGIC By default only admins can read system tables; the facilitator grants access for the workshop.

# COMMAND ----------

try:
    display(spark.sql("""
        SELECT u.billing_origin_product AS product,
               ROUND(SUM(u.usage_quantity), 2) AS dbus,
               ROUND(SUM(u.usage_quantity * p.pricing.effective_list.default), 2) AS list_cost_usd
        FROM system.billing.usage u
        JOIN system.billing.list_prices p
          ON p.sku_name = u.sku_name AND p.cloud = u.cloud
         AND u.usage_end_time >= p.price_start_time
         AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
        WHERE u.usage_date >= current_date() - INTERVAL 7 DAYS
        GROUP BY 1 ORDER BY list_cost_usd DESC"""))
except Exception as e:
    print("No access to the billing system tables: ask the facilitator to show this query.", str(e).splitlines()[0][:120])

# COMMAND ----------

# MAGIC %md
# MAGIC **Expected:** a few products such as `INTERACTIVE` (serverless notebooks), `JOBS`, `SQL`, `VECTOR_SEARCH` and `MODEL_SERVING`, with their cost over the last 7 days.
# MAGIC Usage data can arrive with a delay of a few hours.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(5)

# COMMAND ----------

# MAGIC %md **Done!** Your Gold layer is documented and safely shared with the agents. Continue with Lab 6.