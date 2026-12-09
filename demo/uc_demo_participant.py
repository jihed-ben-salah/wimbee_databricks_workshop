# Databricks notebook source
# MAGIC %md
# MAGIC # Unity Catalog live demo (participant)
# MAGIC
# MAGIC The facilitator changes your permissions live. Each time they say **"run it again"**, run the **three cells below one by one**
# MAGIC (click the play button of each cell, or Shift + Enter) and look at what changes. You don't write any code.
# MAGIC
# MAGIC A red error message is **normal**: it means Unity Catalog is protecting the data. Read which permission it says is missing.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM wimbee_dbx_workshop.uc_demo.revenue;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM wimbee_dbx_workshop.uc_demo.customers;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM wimbee_dbx_workshop.uc_demo.new_table;

# COMMAND ----------

# MAGIC %md
# MAGIC **What you should see:**
# MAGIC
# MAGIC | Facilitator step | revenue | customers | new_table |
# MAGIC |---|---|---|---|
# MAGIC | Start | denied: no `USE SCHEMA` | denied | denied |
# MAGIC | A. `USE SCHEMA` granted | denied: no `SELECT` | denied: no `SELECT` | not found yet |
# MAGIC | B. `SELECT` on revenue | **works** | denied: no `SELECT` | not found yet |
# MAGIC | C. `SELECT` taken back | denied: no `SELECT` | denied: no `SELECT` | not found yet |
# MAGIC | 3. `SELECT` on the schema | **works** | **works** | **works** (created after the grant) |
# MAGIC | 4. Name hidden, North only | works | only **North**, names like `Anna****` | works |
# MAGIC
# MAGIC Don't use **Run all**: it stops at the first denied cell, and you would miss the others.
