import datetime as dt

from workshop import transforms as T


def test_parse_date(spark):
    df = spark.createDataFrame([("2025-11-03",), ("03/11/2025",), ("2025/11/03",), (None,)], "d string")
    rows = df.select(T.parse_date("d").alias("d")).collect()
    assert [r.d for r in rows] == [dt.date(2025, 11, 3), dt.date(2025, 11, 3), None, None]


def test_silver_customers(spark):
    bronze = spark.createDataFrame(
        [("C1", "A", None, " north ", "2024-01-01"), ("C1", "A", None, " north ", "2024-01-01")],
        "customer_id string, name string, segment string, region string, signup_date string",
    )
    rows = T.silver_customers(bronze).collect()
    assert len(rows) == 1 and rows[0].region == "North" and rows[0].segment == "Unknown"


def test_silver_orders_dedup_and_dates(spark):
    bronze = spark.createDataFrame(
        [
            ("O1", "C1", "2025-11-03", "Completed ", "north"),
            ("O1", "C1", "2025-11-03", "Completed ", "north"),
            ("O2", "C1", None, "completed", "South"),
            ("O3", "C2", "04/11/2025", "returned", "East"),
        ],
        "order_id string, customer_id string, order_date string, status string, region string",
    )
    rows = {r.order_id: r for r in T.silver_orders(bronze).collect()}
    assert set(rows) == {"O1", "O3"}
    assert rows["O1"].status == "completed" and rows["O1"].region == "North"
    assert rows["O3"].order_date == dt.date(2025, 11, 4)


def test_silver_order_items_filters(spark):
    products = spark.createDataFrame([("P001",)], "product_id string")
    bronze = spark.createDataFrame(
        [
            ("O1", "1", "P001", "2", "10.0", "0.1"),
            ("O1", "1", "P001", "2", "10.0", "0.1"),
            ("O1", "2", "P001", "-1", "10.0", "0"),
            ("O1", "3", "P999", "1", "10.0", "0"),
            ("O1", "4", "P001", "x", "1", "0"),
        ],
        "order_id string, line_no string, product_id string, quantity string, unit_price string, discount string",
    )
    rows = T.silver_order_items(bronze, products).collect()
    assert len(rows) == 1 and rows[0].quantity == 2 and rows[0].line_no == 1


def test_gold_tables(spark):
    orders = spark.createDataFrame(
        [
            ("O1", "C1", dt.date(2025, 11, 3), "completed", "North"),
            ("O2", "C2", dt.date(2025, 11, 5), "cancelled", "South"),
        ],
        "order_id string, customer_id string, order_date date, status string, region string",
    )
    items = spark.createDataFrame(
        [("O1", 1, "P001", 2, 10.0, 0.1), ("O2", 1, "P001", 5, 10.0, 0.0)],
        "order_id string, line_no int, product_id string, quantity int, unit_price double, discount double",
    )
    products = spark.createDataFrame(
        [("P001", "Tent", "Outdoor", "Alpine", 10.0)],
        "product_id string, name string, category string, supplier string, unit_price double",
    )
    lines = T.sales_lines(orders, items, products)
    monthly = T.gold_monthly_revenue(lines).collect()
    assert len(monthly) == 1 and monthly[0].month == "2025-11"
    assert monthly[0].revenue == 18.0 and monthly[0].orders == 1  # cancelled order excluded
    perf = T.gold_product_performance(lines).collect()
    assert perf[0].product_name == "Tent" and perf[0].units == 2
    regional = T.gold_regional_kpis(lines).collect()
    assert [r.region for r in regional] == ["North"]
