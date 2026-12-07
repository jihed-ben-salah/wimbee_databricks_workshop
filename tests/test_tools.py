import json
import re

import pytest

from workshop import tools


def test_every_tool_has_sql():
    for name in tools.tool_names():
        sql = tools.load_sql(name, "c.s")
        assert sql.startswith(f"CREATE OR REPLACE FUNCTION c.s.{name}(")
        assert "COMMENT" in sql and "{cs}" not in sql


def test_tool_schemas():
    schemas = tools.analyst_tool_schemas()
    assert [s["function"]["name"] for s in schemas] == tools.tool_names()
    top = schemas[1]["function"]
    assert top["parameters"]["properties"]["top_n"]["type"] == "integer"
    assert top["parameters"]["required"] == ["target_month", "top_n"]


@pytest.mark.parametrize(
    "args,expected",
    [
        ({"target_month": "2025-11", "top_n": 3}, {"target_month": "2025-11", "top_n": 3}),
        ({"target_month": "2025-11", "top_n": 500}, {"target_month": "2025-11", "top_n": 50}),
        ({"target_month": "2025-11"}, {"target_month": "2025-11", "top_n": 5}),
    ],
)
def test_validate_args_ok(args, expected):
    assert tools.validate_args("top_products", args) == expected


@pytest.mark.parametrize(
    "name,args",
    [
        ("top_products", {"target_month": "November", "top_n": 3}),
        ("top_products", {"target_month": "2025-11", "top_n": "many"}),
        ("revenue_change", {"month_a": "2025-10"}),
        ("drop_table", {}),
    ],
)
def test_validate_args_rejected(name, args):
    with pytest.raises(tools.ToolArgumentError):
        tools.validate_args(name, args)


def test_tool_call_sql():
    assert (
        tools.tool_call_sql("c.s", "revenue_change", ["month_a", "month_b"])
        == "SELECT * FROM c.s.revenue_change(:month_a, :month_b)"
    )


def test_run_tool_with_fake_runner():
    calls = []

    def runner(statement, args):
        calls.append((statement, args))
        return [{"region": "North", "revenue": 1.0}] * 80

    out = json.loads(tools.run_tool(runner, "c.s", "regional_breakdown", {"target_month": "2025-11"}, max_rows=50))
    assert len(out) == 50
    assert calls == [("SELECT * FROM c.s.regional_breakdown(:target_month)", {"target_month": "2025-11"})]
    assert "Invalid value" in tools.run_tool(runner, "c.s", "regional_breakdown", {"target_month": "x"})


# ---------------------------------------------------------------- SQL logic of the functions on local Spark
def function_body(name: str, args: dict) -> str:
    """SELECT of a tool function, with its parameters replaced by literals.

    Local Spark has no SQL table functions, so the body is tested directly.
    """
    sql = tools.load_sql(name, "x")
    body = sql[sql.index("RETURN ") + len("RETURN ") :].replace("x.", "")
    for k, v in args.items():
        body = re.sub(rf"\b{k}\b", repr(v) if isinstance(v, str) else str(v), body)
    return body


@pytest.fixture()
def gold(spark):
    perf = [
        ("2025-10", "Trail Backpack", "Outdoor", "Alpine", 10, 1000.0),
        ("2025-11", "Trail Backpack", "Outdoor", "Alpine", 2, 200.0),
        ("2025-10", "Gaming Mouse", "Electronics", "NovaTech", 5, 300.0),
        ("2025-11", "Gaming Mouse", "Electronics", "NovaTech", 6, 360.0),
    ]
    spark.createDataFrame(
        perf, "month string, product_name string, category string, supplier string, units bigint, revenue double"
    ).createOrReplaceTempView("gold_product_performance")
    spark.createDataFrame(
        [("2025-10", 1300.0, 10, 130.0), ("2025-11", 560.0, 7, 80.0)],
        "month string, revenue double, orders bigint, avg_order_value double",
    ).createOrReplaceTempView("gold_monthly_revenue")
    spark.createDataFrame(
        [("2025-11", "North", 400.0, 4, 100.0), ("2025-11", "South", 160.0, 3, 53.3)],
        "month string, region string, revenue double, orders bigint, avg_order_value double",
    ).createOrReplaceTempView("gold_regional_kpis")


def test_revenue_by_period_sql(spark, gold):
    rows = spark.sql(function_body("revenue_by_period", {"start_month": "2025-11", "end_month": "2025-12"})).collect()
    assert [r.month for r in rows] == ["2025-11"]


def test_top_products_sql(spark, gold):
    rows = spark.sql(function_body("top_products", {"target_month": "2025-11", "top_n": 1})).collect()
    assert [r.product_name for r in rows] == ["Gaming Mouse"]


def test_revenue_change_sql(spark, gold):
    rows = spark.sql(function_body("revenue_change", {"month_a": "2025-10", "month_b": "2025-11"})).collect()
    assert rows[0].product_name == "Trail Backpack" and rows[0].change == -800.0 and rows[0].change_pct == -80.0


def test_regional_breakdown_sql(spark, gold):
    rows = spark.sql(function_body("regional_breakdown", {"target_month": "2025-11"})).collect()
    assert {r.region for r in rows} == {"North", "South"}
