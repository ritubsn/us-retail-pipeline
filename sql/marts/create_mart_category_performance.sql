CREATE OR REPLACE TABLE `{{ params.project_id }}.{{ params.dataset }}.mart_category_performance` AS
SELECT
  category,
  sub_category,
  SUM(sales) AS total_sales,
  SUM(profit) AS total_profit,
  SUM(quantity) AS total_quantity,
  SAFE_DIVIDE(SUM(profit), SUM(sales)) AS profit_margin
FROM `{{ params.project_id }}.{{ params.dataset }}.stg_orders`
GROUP BY 1, 2;
