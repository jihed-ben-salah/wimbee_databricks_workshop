# Lakeflow Spark Declarative Pipeline: the workshop pipeline, written declaratively (Lab 6).
#
# Compare with the Job of Lab 6: here you only DECLARE the tables and the quality rules.
# Databricks works out the order of the steps, runs them incrementally, retries failures,
# and records data-quality metrics for every rule (expectation).
#
# The pipeline publishes its tables with the prefix dp_ in your schema. Settings: raw_dir, workshop_src.
# Simplification: the late updates (MERGE in Lab 3) are not applied here, so the figures differ slightly from Lab 3.
# Unknown products are removed by the join with dp_products in the Gold step.

import sys

from pyspark import pipelines as dp
from pyspark.sql import functions as F

RAW = spark.conf.get("raw_dir")
sys.path.insert(0, spark.conf.get("workshop_src"))  # make the workshop package importable
from workshop.transforms import parse_date  # noqa: E402  (shared with the Job and the labs)


# ---------------------------------------------------------------- Bronze: streaming tables (Auto Loader)
@dp.table(comment="Raw orders, ingested incrementally with Auto Loader (one file per month).")
def dp_bronze_orders():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{RAW}/orders")
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dp.table(comment="Raw order lines, ingested incrementally with Auto Loader.")
def dp_bronze_order_items():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load(f"{RAW}/order_items")
    )


@dp.materialized_view(comment="Product catalog.")
def dp_products():
    return (
        spark.read.option("header", True)
        .csv(f"{RAW}/products/")
        .withColumn("unit_price", F.expr("try_cast(unit_price AS DOUBLE)"))
    )


# ---------------------------------------------------------------- Silver: materialized views with expectations
@dp.materialized_view(comment="Clean orders: one row per order, valid dates only.")
@dp.expect_or_drop("valid_order_date", "order_date IS NOT NULL")
@dp.expect("known_status", "status IN ('completed', 'returned', 'cancelled', 'pending')")
def dp_silver_orders():
    return (
        spark.read.table("dp_bronze_orders")
        .withColumn("order_date", parse_date("order_date"))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("region", F.initcap(F.trim(F.col("region"))))
        .dropDuplicates(["order_id"])
        .select("order_id", "customer_id", "order_date", "status", "region")
    )


@dp.materialized_view(comment="Clean order lines.")
@dp.expect_or_drop("positive_quantity", "quantity > 0")
@dp.expect("discount_in_range", "discount BETWEEN 0 AND 0.5")
def dp_silver_order_items():
    return (
        spark.read.table("dp_bronze_order_items")
        .withColumn("line_no", F.expr("try_cast(line_no AS INT)"))
        .withColumn("quantity", F.expr("try_cast(quantity AS INT)"))
        .withColumn("unit_price", F.expr("try_cast(unit_price AS DOUBLE)"))
        .withColumn("discount", F.expr("try_cast(discount AS DOUBLE)"))
        .dropDuplicates(["order_id", "line_no"])
        .select("order_id", "line_no", "product_id", "quantity", "unit_price", "discount")
    )


# ---------------------------------------------------------------- Gold
@dp.materialized_view(comment="Net revenue of completed orders by month.")
def dp_gold_monthly_revenue():
    orders = spark.read.table("dp_silver_orders").filter("status = 'completed'")
    items = spark.read.table("dp_silver_order_items")
    products = spark.read.table("dp_products").select("product_id")
    return (
        items.join(products, "product_id")
        .join(orders, "order_id")
        .withColumn("month", F.date_format("order_date", "yyyy-MM"))
        .withColumn("revenue", F.col("quantity") * F.col("unit_price") * (1 - F.col("discount")))
        .groupBy("month")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"), F.countDistinct("order_id").alias("orders"))
    )
