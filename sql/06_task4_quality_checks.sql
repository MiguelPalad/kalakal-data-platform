-- Task 4 quality-check reference queries.
-- The Airflow DAG runs these checks after fact loading and fails the task
-- if any duplicate-grain or required-key violations are found.

-- POS fact grain: one row per receipt_no, line_no, txn_type.
SELECT receipt_no, line_no, txn_type, COUNT(*)
FROM warehouse.fact_pos_sales
GROUP BY 1,2,3
HAVING COUNT(*) > 1;

-- Online sales fact grain: one row per order_id, line_no.
SELECT order_id, line_no, COUNT(*)
FROM warehouse.fact_online_sales
GROUP BY 1,2
HAVING COUNT(*) > 1;

-- Fulfillment fact grain: one row per order_id.
SELECT order_id, COUNT(*)
FROM warehouse.fact_order_fulfillment
GROUP BY 1
HAVING COUNT(*) > 1;
