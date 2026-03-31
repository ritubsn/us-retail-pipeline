CREATE OR REPLACE TABLE `{{ params.project_id }}.{{ params.dataset }}.stg_orders` AS
SELECT
  *
FROM `{{ params.project_id }}.{{ params.dataset }}.{{ params.raw_table }}`;