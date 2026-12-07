"""Checkpoints: copy the reference results of earlier labs from the solution schema, so anyone can catch up."""

from __future__ import annotations

from workshop import tools
from workshop.settings import Settings

BRONZE = ["bronze_customers", "bronze_products", "bronze_orders", "bronze_order_items", "bronze_late_updates"]
SILVER = ["silver_customers", "silver_products", "silver_orders", "silver_order_items"]
GOLD = ["gold_monthly_revenue", "gold_product_performance", "gold_regional_kpis"]

# lab -> tables it needs from earlier labs
NEEDS: dict[str, list[str]] = {
    "3": BRONZE,
    "4": SILVER + GOLD,
    "5": SILVER + GOLD,
    "6": [],
    "6b": GOLD,
    "7": [],
    "8": GOLD,
    "9": GOLD,
}
NEEDS_TOOLS = {"5", "6b", "8", "9"}
NEEDS_INDEX = {"8", "9"}


def restore_checkpoint(spark, settings: Settings, lab: int | str) -> None:
    """Deep-clone the reference tables needed by `lab` into the participant's schema."""
    lab = str(lab)
    if lab not in NEEDS:
        raise ValueError(f"No checkpoint for lab {lab}. Available: {list(NEEDS)}")
    if settings.schema == settings.solution_schema:
        print("Running in the solution schema: nothing to restore.")
        return
    source = f"{settings.catalog}.{settings.solution_schema}"
    for table in NEEDS[lab]:
        spark.sql(f"CREATE OR REPLACE TABLE {settings.cs}.{table} DEEP CLONE {source}.{table}")
        print("restored", table)
    if lab in NEEDS_TOOLS:
        for name in tools.create_tool_functions(spark, settings.cs):
            print("created", name)
    if lab in NEEDS_INDEX:
        settings.doc_index = settings.solution_doc_index
        print("Using the reference document index:", settings.doc_index)
    print(f"Checkpoint for Lab {lab} restored.")
