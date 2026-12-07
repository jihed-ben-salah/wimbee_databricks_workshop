CREATE OR REPLACE FUNCTION {cs}.revenue_change(
  month_a STRING COMMENT 'Reference month, format YYYY-MM',
  month_b STRING COMMENT 'Month to compare with the reference month, format YYYY-MM')
RETURNS TABLE (product_name STRING, category STRING, supplier STRING,
               revenue_a DOUBLE, revenue_b DOUBLE, change DOUBLE, change_pct DOUBLE)
COMMENT 'Revenue change by product between two months. Returns the 10 products with the largest decrease first.'
RETURN SELECT product_name, category, supplier, revenue_a, revenue_b, change, change_pct FROM (
         SELECT a.product_name, a.category, a.supplier,
                a.revenue AS revenue_a, COALESCE(b.revenue, 0) AS revenue_b,
                ROUND(COALESCE(b.revenue, 0) - a.revenue, 2) AS change,
                ROUND(100 * (COALESCE(b.revenue, 0) - a.revenue) / a.revenue, 1) AS change_pct,
                ROW_NUMBER() OVER (ORDER BY COALESCE(b.revenue, 0) - a.revenue) AS rn
         FROM {cs}.gold_product_performance a
         LEFT JOIN {cs}.gold_product_performance b
           ON a.product_name = b.product_name AND b.month = month_b
         WHERE a.month = month_a)
       WHERE rn <= 10
