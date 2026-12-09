# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lab 4 - Analytics tools in PySpark
# MAGIC
# MAGIC **Goal:** write the analytics the data analyst agent will use, test them, and register them as **Unity Catalog functions**.
# MAGIC
# MAGIC **Key design choice:** the agent never writes its own Spark or SQL code. It can only call these tested, governed tools.
# MAGIC
# MAGIC **Databricks components:** PySpark, Unity Catalog functions
# MAGIC
# MAGIC | Tool | Question it answers |
# MAGIC |---|---|
# MAGIC | `revenue_by_period` | How much did we sell each month between two months? |
# MAGIC | `top_products` | What were the best-selling products in a month? |
# MAGIC | `revenue_change` | Which products changed the most between two months? |
# MAGIC | `regional_breakdown` | How did each region perform in a month? |
# MAGIC
# MAGIC ### What you will learn
# MAGIC * Write reusable, tested PySpark functions
# MAGIC * Register them as governed Unity Catalog functions with clear descriptions
# MAGIC * Call the functions with SQL, exactly as the agent will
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

# Fell behind in Lab 3? Uncomment the next line to copy the reference Silver and Gold tables into your schema.
# ws.restore_checkpoint(4)

# COMMAND ----------

from pyspark.sql import functions as F

monthly = spark.table("gold_monthly_revenue")
perf = spark.table("gold_product_performance")
regional = spark.table("gold_regional_kpis")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Write the tools in PySpark

# COMMAND ----------

def revenue_by_period(start_month: str, end_month: str):
    """Monthly revenue, orders and average order value between two months (YYYY-MM)."""
    return monthly.filter(F.col("month").between(start_month, end_month)).orderBy("month")


def top_products(target_month: str, top_n: int = 5):
    """Best-selling products by revenue for one month."""
    # Exercise: Filter perf on target_month, sort by revenue descending, keep top_n rows (max 50)
    return (perf.filter(F.col("month") == target_month)
            .orderBy(F.desc("revenue")).limit(min(top_n, 50))
            .select("product_name", "category", "units", "revenue"))


def revenue_change(month_a: str, month_b: str, top_n: int = 10):
    """Revenue change by product between month_a and month_b, largest decrease first."""
    a = perf.filter(F.col("month") == month_a).select("product_name", "category", "supplier", F.col("revenue").alias("revenue_a"))
    b = perf.filter(F.col("month") == month_b).select("product_name", F.col("revenue").alias("revenue_b"))
    # Exercise: Left-join a and b on product_name, compute change and change_pct, sort by change ascending, keep top_n
    return (a.join(b, "product_name", "left").fillna({"revenue_b": 0.0})
            .withColumn("change", F.round(F.col("revenue_b") - F.col("revenue_a"), 2))
            .withColumn("change_pct", F.round(100 * F.col("change") / F.col("revenue_a"), 1))
            .orderBy("change").limit(top_n))


def regional_breakdown(target_month: str):
    """Revenue, orders and average order value by region for one month."""
    return regional.filter(F.col("month") == target_month).orderBy(F.desc("revenue"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Test the tools
# MAGIC Tools used by an agent must be **correct and predictable**. These checks use known facts about the sample data.

# COMMAND ----------

r = revenue_by_period("2025-01", "2025-12").collect()
assert len(r) == 12, "expected 12 months"
oct_rev = [x.revenue for x in r if x.month == "2025-10"][0]
nov_rev = [x.revenue for x in r if x.month == "2025-11"][0]
print(f"October: {oct_rev:,.0f}  November: {nov_rev:,.0f}  change: {100 * (nov_rev - oct_rev) / oct_rev:.1f}%")
assert nov_rev < oct_rev, "November revenue should be lower than October"

top = top_products("2025-11", 5).collect()
assert len(top) == 5 and top[0].revenue >= top[-1].revenue

chg = revenue_change("2025-10", "2025-11").collect()
assert chg[0].change <= chg[-1].change, "largest decrease should come first"
print("Most affected products:", [c.product_name for c in chg[:5]])

assert len(regional_breakdown("2025-11").collect()) == 5, "expected 5 regions"
print("All tests passed")

# COMMAND ----------

# MAGIC %md **Expected:** `October: 1,619,715  November: 1,269,846  change: -21.6%`, then *Trail Backpack 30L, Sleeping Bag -5C, Down Jacket...* and **All tests passed**.

# COMMAND ----------

display(revenue_change("2025-10", "2025-11"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Register the tools as Unity Catalog functions
# MAGIC A Unity Catalog function is governed like a table: it has an owner, permissions, lineage and a description.
# MAGIC **The `COMMENT` texts matter:** the agent reads them to decide which tool to use and how to call it.
# MAGIC
# MAGIC These are SQL table functions with the same logic as the PySpark versions above.

# COMMAND ----------

# Function names are fully qualified (catalog.schema.name) so the agent can find them from anywhere.
cs = ws.cs   # catalog.schema
spark.sql(f"""
CREATE OR REPLACE FUNCTION {cs}.revenue_by_period(
  start_month STRING COMMENT 'First month, format YYYY-MM, for example 2025-01',
  end_month   STRING COMMENT 'Last month, format YYYY-MM, for example 2025-12')
RETURNS TABLE (month STRING, revenue DOUBLE, orders BIGINT, avg_order_value DOUBLE)
COMMENT 'Net revenue (completed orders), number of orders and average order value for each month between start_month and end_month.'
RETURN SELECT month, revenue, orders, avg_order_value
       FROM {cs}.gold_monthly_revenue
       WHERE month BETWEEN start_month AND end_month
""")

# COMMAND ----------

# Exercise: Create {cs}.top_products(target_month STRING, top_n INT) with comments (hint: ROW_NUMBER() OVER (ORDER BY revenue DESC) in a subquery)
spark.sql(f"""
CREATE OR REPLACE FUNCTION {cs}.top_products(
  target_month STRING COMMENT 'Month, format YYYY-MM',
  top_n        INT    COMMENT 'Number of products to return (maximum 50)')
RETURNS TABLE (product_name STRING, category STRING, units BIGINT, revenue DOUBLE)
COMMENT 'Best-selling products by net revenue for one month.'
RETURN SELECT product_name, category, units, revenue FROM (
         SELECT *, ROW_NUMBER() OVER (ORDER BY revenue DESC) AS rn
         FROM {cs}.gold_product_performance WHERE month = target_month)
       WHERE rn <= LEAST(top_n, 50)
""")

# COMMAND ----------

# The two remaining functions use the same pattern. Their definitions are stored in src/workshop/sql/*.sql
from workshop.tools import load_sql

ws.create_tool_functions(["revenue_change", "regional_breakdown"])
print(load_sql("revenue_change", cs))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Call the functions with SQL
# MAGIC This is exactly how the agent will call them in Lab 8.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM revenue_change('2025-10', '2025-11')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Exercise: Call top_products for November 2025 with 5 products
# MAGIC SELECT * FROM top_products('2025-11', 5)

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW USER FUNCTIONS

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check your work
# MAGIC Run the cell below. Every line should start with a green check mark.

# COMMAND ----------

ws.check_lab(4)

# COMMAND ----------

# MAGIC %md **Done!** Open *Catalog > your schema > Functions* to see the four tools and their descriptions. Continue with Lab 5.