CREATE OR REPLACE FUNCTION {cs}.regional_breakdown(
  target_month STRING COMMENT 'Month, format YYYY-MM')
RETURNS TABLE (region STRING, revenue DOUBLE, orders BIGINT, avg_order_value DOUBLE)
COMMENT 'Net revenue, number of orders and average order value by region for one month.'
RETURN SELECT region, revenue, orders, avg_order_value
       FROM {cs}.gold_regional_kpis WHERE month = target_month
