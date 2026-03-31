CREATE OR REPLACE TABLE `{{ params.project_id }}.{{ params.dataset }}.mart_daily_sales` AS
SELECT
  DATE(order_date) AS order_date,
  region,
  state,
  category,
  SUM(sales) AS total_sales,
  SUM(profit) AS total_profit,
  SUM(quantity) AS total_quantity,
  COUNT(DISTINCT order_id) AS order_count,
  AVG(discount) AS avg_discount
FROM `{{ params.project_id }}.{{ params.dataset }}.stg_orders`
GROUP BY 1, 2, 3, 4;