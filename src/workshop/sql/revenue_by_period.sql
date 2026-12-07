CREATE OR REPLACE FUNCTION {cs}.revenue_by_period(
  start_month STRING COMMENT 'First month, format YYYY-MM, for example 2025-01',
  end_month   STRING COMMENT 'Last month, format YYYY-MM, for example 2025-12')
RETURNS TABLE (month STRING, revenue DOUBLE, orders BIGINT, avg_order_value DOUBLE)
COMMENT 'Net revenue (completed orders), number of orders and average order value for each month between start_month and end_month.'
RETURN SELECT month, revenue, orders, avg_order_value
       FROM {cs}.gold_monthly_revenue
       WHERE month BETWEEN start_month AND end_month
