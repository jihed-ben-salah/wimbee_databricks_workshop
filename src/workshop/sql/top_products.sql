CREATE OR REPLACE FUNCTION {cs}.top_products(
  target_month STRING COMMENT 'Month, format YYYY-MM',
  top_n        INT    COMMENT 'Number of products to return (maximum 50)')
RETURNS TABLE (product_name STRING, category STRING, units BIGINT, revenue DOUBLE)
COMMENT 'Best-selling products by net revenue for one month.'
RETURN SELECT product_name, category, units, revenue FROM (
         SELECT *, ROW_NUMBER() OVER (ORDER BY revenue DESC) AS rn
         FROM {cs}.gold_product_performance WHERE month = target_month)
       WHERE rn <= LEAST(top_n, 50)
