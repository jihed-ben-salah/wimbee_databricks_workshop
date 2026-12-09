# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Unity Catalog live demo (facilitator)
# MAGIC
# MAGIC Run this on the projector. Participants run **`uc_demo_participant`** on their screens each time you say *"run it again"*.
# MAGIC
# MAGIC Everything happens in a separate schema, **`uc_demo`**, so the labs are never affected. The last cell deletes it.
# MAGIC
# MAGIC **Note:** you are an admin, so you always have access. The "denied" messages appear on the **participants'** screens.

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG wimbee_dbx_workshop;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. Prepare (before the demo)
# MAGIC A new schema with two tables, copied from the solution. Participants have **no access** to it yet.

# COMMAND ----------

# DBTITLE 1,Prepare uc_demo schema
# MAGIC %sql
# MAGIC BEGIN
# MAGIC   DROP SCHEMA IF EXISTS uc_demo CASCADE;
# MAGIC   CREATE SCHEMA uc_demo;
# MAGIC   CREATE TABLE uc_demo.revenue   AS SELECT * FROM solution.gold_monthly_revenue;
# MAGIC   CREATE TABLE uc_demo.customers AS SELECT customer_id, name, segment, region FROM solution.silver_customers;
# MAGIC END;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. The structure: catalog > schema > object
# MAGIC *Say:* "Every object has a three-part name, like **building > floor > room**."

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN solution;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW FUNCTIONS IN solution LIKE 'revenue*';

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN shared;

# COMMAND ----------

# MAGIC %md
# MAGIC *Show in the UI:* **Catalog** > `wimbee_dbx_workshop` > `solution`: tables, functions and volumes, all in one place.
# MAGIC
# MAGIC ## 2. The three keys
# MAGIC *Say:* "To read a table you need three keys: the **building** (`USE CATALOG`), the **floor** (`USE SCHEMA`) and the **room** (`SELECT`).
# MAGIC Right now you only have the building key."
# MAGIC
# MAGIC **Participants: run it now.** Everything is denied.
# MAGIC
# MAGIC **Step A: give the floor key.** Participants run again: still denied (no `SELECT`).

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT USE SCHEMA ON SCHEMA uc_demo TO `workshop_participants`;

# COMMAND ----------

# MAGIC %md
# MAGIC **Step B: open one room.** Participants run again: `revenue` works, `customers` is still denied.

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT SELECT ON TABLE uc_demo.revenue TO `workshop_participants`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON TABLE uc_demo.revenue;

# COMMAND ----------

# MAGIC %md
# MAGIC *Show in the UI:* **Catalog** > `uc_demo` > `revenue` > **Permissions**: the same grant, and the **Grant** button to do it with clicks.
# MAGIC
# MAGIC **Step C: take it back.** Participants run again: denied again, immediately.

# COMMAND ----------

# MAGIC %sql
# MAGIC REVOKE SELECT ON TABLE uc_demo.revenue FROM `workshop_participants`;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. One grant for the whole floor
# MAGIC *Say:* "A permission on a schema covers every table inside it, even tables created **later**."
# MAGIC
# MAGIC Participants run again: **both** tables work, and so does `new_table`, created after the grant.

# COMMAND ----------

# MAGIC %sql
# MAGIC GRANT SELECT ON SCHEMA uc_demo TO `workshop_participants`;
# MAGIC CREATE TABLE uc_demo.new_table AS SELECT month, revenue FROM uc_demo.revenue WHERE month >= '2025-10';

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Same table, different eyes
# MAGIC *Say:* "Now I hide customer names and show only the North region, **except for admins**. The rule lives on the table,
# MAGIC so it applies everywhere: notebooks, SQL, dashboards, Genie, agents."

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Rule 1: admins see the name, everyone else sees the first 4 letters
# MAGIC CREATE OR REPLACE FUNCTION uc_demo.hide_name(name STRING)
# MAGIC RETURN CASE WHEN is_member('admins') THEN name ELSE CONCAT(LEFT(name, 4), '****') END;
# MAGIC
# MAGIC ALTER TABLE uc_demo.customers ALTER COLUMN name SET MASK uc_demo.hide_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Rule 2: admins see every region, everyone else sees North only
# MAGIC CREATE OR REPLACE FUNCTION uc_demo.north_only(region STRING)
# MAGIC RETURN is_member('admins') OR region = 'North';
# MAGIC
# MAGIC ALTER TABLE uc_demo.customers SET ROW FILTER uc_demo.north_only ON (region);

# COMMAND ----------

# MAGIC %sql
# MAGIC -- What I see as admin. Participants run the same query: one region, hidden names.
# MAGIC SELECT region, COUNT(*) AS customers, MIN(name) AS example_name
# MAGIC FROM uc_demo.customers
# MAGIC GROUP BY region
# MAGIC ORDER BY region;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Describe and tag the data
# MAGIC *Say:* "Good governance also means data people can **find** and **trust**."

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE uc_demo.customers IS 'Customer list. Names are hidden for non-admins.';
# MAGIC ALTER TABLE uc_demo.customers ALTER COLUMN name SET TAGS ('pii' = 'name');

# COMMAND ----------

# MAGIC %md
# MAGIC *Show in the UI:* type `tag:pii` in the **search bar** at the top. Open `customers` > **Overview**: the description and the tag.
# MAGIC
# MAGIC ## 6. Where does the data come from?
# MAGIC *Show in the UI:* `uc_demo` > `new_table` > **Lineage** > **See lineage graph**. Click **+** on the left to go back:
# MAGIC `new_table` < `revenue` < `solution.gold_monthly_revenue` < silver < bronze < the CSV files.
# MAGIC
# MAGIC *Say:* "Nobody wrote this documentation. Unity Catalog recorded it automatically."
# MAGIC
# MAGIC The same information, in SQL (it can take a few minutes to appear):

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_time, source_table_full_name, target_table_full_name, created_by
# MAGIC FROM system.access.table_lineage
# MAGIC WHERE target_table_full_name LIKE 'wimbee_dbx_workshop.uc_demo.%'
# MAGIC ORDER BY event_time DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC *Say to close:* "If it's data or AI, it lives in Unity Catalog, and Unity Catalog decides who can use it.
# MAGIC That's why our agents can only read the Gold tables: the platform enforces it, not the prompt."
# MAGIC
# MAGIC ## 7. Clean up (after the workshop)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP SCHEMA IF EXISTS uc_demo CASCADE;