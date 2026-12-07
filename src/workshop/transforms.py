"""Shared transformation logic for the workshop pipeline.

The lab notebooks build these steps by hand; the Job (pipeline/ notebooks) reuses this module.
Every function takes the SparkSession and fully qualified names, so it works in any schema.
The code avoids operations that fail under ANSI SQL mode (the default on serverless compute):
casts use try_cast and dates are parsed only when they match a known pattern.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RAW_FILES = ["customers", "products", "orders", "order_items"]


# ---------------------------------------------------------------- Bronze
def read_raw_csv(spark: SparkSession, raw_dir: str, name: str) -> DataFrame:
    """Read all CSV files of one dataset folder as strings and add ingestion metadata."""
    return (
        spark.read.option("header", True)
        .csv(f"{raw_dir}/{name}/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# ---------------------------------------------------------------- Silver
def parse_date(col: str):
    """Parse ISO (yyyy-MM-dd) and European (dd/MM/yyyy) dates; anything else becomes null."""
    c = F.col(col)
    return F.when(c.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(c, "yyyy-MM-dd")).when(
        c.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(c, "dd/MM/yyyy")
    )


def silver_customers(bronze: DataFrame) -> DataFrame:
    return (
        bronze.withColumn("region", F.initcap(F.trim(F.col("region"))))
        .withColumn("segment", F.coalesce(F.col("segment"), F.lit("Unknown")))
        .withColumn("signup_date", parse_date("signup_date"))
        .dropDuplicates(["customer_id"])
        .select("customer_id", "name", "segment", "region", "signup_date")
    )


def silver_products(bronze: DataFrame) -> DataFrame:
    return (
        bronze.withColumn("unit_price", F.expr("try_cast(unit_price AS DOUBLE)"))
        .dropDuplicates(["product_id"])
        .select("product_id", "name", "category", "supplier", "unit_price")
    )


def silver_orders(bronze: DataFrame) -> DataFrame:
    return (
        bronze.withColumn("order_date", parse_date("order_date"))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("region", F.initcap(F.trim(F.col("region"))))
        .filter(F.col("order_date").isNotNull())
        .dropDuplicates(["order_id"])
        .select("order_id", "customer_id", "order_date", "status", "region")
    )


def silver_order_items(bronze: DataFrame, products: DataFrame) -> DataFrame:
    return (
        bronze.withColumn("line_no", F.expr("try_cast(line_no AS INT)"))
        .withColumn("quantity", F.expr("try_cast(quantity AS INT)"))
        .withColumn("unit_price", F.expr("try_cast(unit_price AS DOUBLE)"))
        .withColumn("discount", F.expr("try_cast(discount AS DOUBLE)"))
        .filter(F.col("quantity") > 0)
        .join(products.select("product_id"), "product_id", "left_semi")  # drop unknown products
        .dropDuplicates(["order_id", "line_no"])
        .select("order_id", "line_no", "product_id", "quantity", "unit_price", "discount")
    )


def late_updates(bronze: DataFrame) -> DataFrame:
    return silver_orders(bronze)


MERGE_ORDERS_SQL = """
MERGE INTO {target} AS t
USING {source} AS s
ON t.order_id = s.order_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""


# ---------------------------------------------------------------- Gold
def sales_lines(orders: DataFrame, items: DataFrame, products: DataFrame) -> DataFrame:
    """One row per sold order line. Net revenue counts completed orders only."""
    return (
        items.join(orders.filter(F.col("status") == "completed"), "order_id")
        .join(products.select("product_id", F.col("name").alias("product_name"), "category", "supplier"), "product_id")
        .withColumn("month", F.date_format("order_date", "yyyy-MM"))
        .withColumn("revenue", F.round(F.col("quantity") * F.col("unit_price") * (1 - F.col("discount")), 2))
    )


def gold_monthly_revenue(lines: DataFrame) -> DataFrame:
    return (
        lines.groupBy("month")
        .agg(
            F.round(F.sum("revenue"), 2).alias("revenue"),
            F.countDistinct("order_id").alias("orders"),
            F.countDistinct("customer_id").alias("customers"),
        )
        .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2))
        .orderBy("month")
    )


def gold_product_performance(lines: DataFrame) -> DataFrame:
    return (
        lines.groupBy("month", "product_id", "product_name", "category", "supplier")
        .agg(F.sum("quantity").alias("units"), F.round(F.sum("revenue"), 2).alias("revenue"))
        .orderBy("month", F.desc("revenue"))
    )


def gold_regional_kpis(lines: DataFrame) -> DataFrame:
    return (
        lines.groupBy("month", "region")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"), F.countDistinct("order_id").alias("orders"))
        .withColumn("avg_order_value", F.round(F.col("revenue") / F.col("orders"), 2))
        .orderBy("month", "region")
    )


# ---------------------------------------------------------------- Analytics tools (PySpark versions)
def revenue_by_period(monthly: DataFrame, start_month: str, end_month: str) -> DataFrame:
    return monthly.filter(F.col("month").between(start_month, end_month)).orderBy("month")


def top_products(perf: DataFrame, target_month: str, top_n: int = 5) -> DataFrame:
    return (
        perf.filter(F.col("month") == target_month)
        .orderBy(F.desc("revenue"))
        .limit(min(top_n, 50))
        .select("product_name", "category", "units", "revenue")
    )


def revenue_change(perf: DataFrame, month_a: str, month_b: str, top_n: int = 10) -> DataFrame:
    a = perf.filter(F.col("month") == month_a).select(
        "product_name", "category", "supplier", F.col("revenue").alias("revenue_a")
    )
    b = perf.filter(F.col("month") == month_b).select("product_name", F.col("revenue").alias("revenue_b"))
    return (
        a.join(b, "product_name", "left")
        .fillna({"revenue_b": 0.0})
        .withColumn("change", F.round(F.col("revenue_b") - F.col("revenue_a"), 2))
        .withColumn("change_pct", F.round(100 * F.col("change") / F.col("revenue_a"), 1))
        .orderBy("change")
        .limit(top_n)
    )


def regional_breakdown(regional: DataFrame, target_month: str) -> DataFrame:
    return regional.filter(F.col("month") == target_month).orderBy(F.desc("revenue"))
