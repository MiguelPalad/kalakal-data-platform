-- ============================================================================
-- TASK 6: KALAKAL RETAIL DATA PLATFORM
-- Serving Layer and Business Intelligence
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS serving;

-- ============================================================================
-- 1. DAILY POS SALES AGGREGATE
-- Supports Q1 and Q2
-- ============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS serving.agg_pos_sales_daily AS
SELECT
    d.full_date AS business_date,
    COALESCE(s.region_name, 'Unknown') AS region,
    s.store_format,
    SUM(f.net_amount) AS net_sales,
    SUM(f.net_amount) FILTER (
        WHERE p.is_merchandise AND p.product_key <> -1
    ) AS merchandise_sales,
    SUM(f.net_amount) FILTER (
        WHERE NOT p.is_merchandise AND p.product_key <> -1
    ) AS service_sales,
    SUM(f.net_amount) FILTER (
        WHERE p.product_key = -1
    ) AS unknown_product_sales,
    SUM(f.gross_margin) AS gross_margin,
    SUM(f.qty) AS net_units,
    COUNT(*) AS transaction_lines
FROM warehouse.fact_pos_sales f
JOIN warehouse.dim_date d
    ON f.date_key = d.date_key
JOIN warehouse.dim_store s
    ON f.store_key = s.store_key
JOIN warehouse.dim_product p
    ON f.product_key = p.product_key
GROUP BY 1, 2, 3
WITH NO DATA;


-- ============================================================================
-- 2. DAILY ONLINE SALES AGGREGATE
-- Supports Q5
-- ============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS serving.agg_online_sales_daily AS
SELECT
    d.full_date AS business_date,
    COALESCE(s.region_name, 'Unknown') AS region,
    s.store_format,
    SUM(f.net_item_amount) AS net_sales,
    SUM(f.net_item_amount) FILTER (
        WHERE p.is_merchandise AND p.product_key <> -1
    ) AS merchandise_sales,
    SUM(f.net_item_amount) FILTER (
        WHERE NOT p.is_merchandise AND p.product_key <> -1
    ) AS service_sales,
    SUM(f.net_item_amount) FILTER (
        WHERE p.product_key = -1
    ) AS unknown_product_sales,
    SUM(f.gross_margin) AS gross_margin,
    SUM(f.qty) AS net_units
FROM warehouse.fact_online_sales f
JOIN warehouse.dim_date d
    ON f.date_key = d.date_key
JOIN warehouse.dim_store s
    ON f.store_key = s.store_key
JOIN warehouse.dim_product p
    ON f.product_key = p.product_key
JOIN warehouse.fact_order_fulfillment o
    ON f.order_id = o.order_id
WHERE UPPER(o.current_status) = 'COMPLETED'
  AND UPPER(f.order_status) = 'COMPLETED'
GROUP BY 1, 2, 3
WITH NO DATA;


-- ============================================================================
-- 3. DAILY FULFILLMENT AGGREGATE
-- Supports Q3
-- ============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS serving.agg_fulfillment_daily AS
SELECT
    d.full_date AS business_date,
    COALESCE(s.region_name, 'Unknown') AS region,
    s.store_format,
    COUNT(*) AS total_orders,
    COUNT(*) FILTER (
        WHERE f.delivered_ts IS NOT NULL
    ) AS delivered_orders,
    COUNT(*) FILTER (
        WHERE f.delivered_ts IS NOT NULL
          AND f.is_on_time IS NOT NULL
    ) AS evaluated_deliveries,
    COUNT(*) FILTER (
        WHERE f.delivered_ts IS NOT NULL
          AND f.is_on_time IS TRUE
    ) AS on_time_deliveries,
    COUNT(*) FILTER (
        WHERE f.delivered_ts IS NOT NULL
          AND f.is_on_time IS FALSE
    ) AS late_deliveries
FROM warehouse.fact_order_fulfillment f
JOIN warehouse.dim_date d
    ON f.order_date_key = d.date_key
JOIN warehouse.dim_store s
    ON f.store_key = s.store_key
GROUP BY 1, 2, 3
WITH NO DATA;


-- ============================================================================
-- 4. WEEKLY INVENTORY AGGREGATE
-- Supports Q4
-- ============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS serving.agg_inventory_weekly AS
SELECT
    d.full_date AS business_date,
    COALESCE(s.region_name, 'Unknown') AS region,
    s.store_format,
    COUNT(*) AS inventory_observations,
    COUNT(*) FILTER (
        WHERE f.is_stockout IS TRUE
    ) AS stockout_observations,
    SUM(f.on_hand_qty) AS on_hand_qty,
    SUM(f.on_order_qty) AS on_order_qty,
    SUM(f.inventory_value) AS inventory_value
FROM warehouse.fact_inventory_snapshot f
JOIN warehouse.dim_date d
    ON f.date_key = d.date_key
JOIN warehouse.dim_store s
    ON f.store_key = s.store_key
JOIN warehouse.dim_product p
    ON f.product_key = p.product_key
WHERE p.is_merchandise
  AND p.product_key <> -1
GROUP BY 1, 2, 3
WITH NO DATA;


-- ============================================================================
-- 5. DRILL-ACROSS: POS VS ONLINE SALES
-- Supports Q5
-- Common grain: business date, region, store format
-- ============================================================================

CREATE OR REPLACE VIEW serving.v_channel_comparison AS
SELECT
    COALESCE(p.business_date, o.business_date) AS business_date,
    COALESCE(p.region, o.region) AS region,
    COALESCE(p.store_format, o.store_format) AS store_format,
    COALESCE(p.merchandise_sales, 0) AS pos_sales,
    COALESCE(o.merchandise_sales, 0) AS online_sales,
    COALESCE(p.merchandise_sales, 0)
        + COALESCE(o.merchandise_sales, 0) AS combined_sales
FROM serving.agg_pos_sales_daily p
FULL OUTER JOIN serving.agg_online_sales_daily o
    ON p.business_date = o.business_date
   AND p.region = o.region
   AND p.store_format = o.store_format;


-- ============================================================================
-- 6. SCD TYPE 2: HISTORICAL VS CURRENT STORE FORMAT
-- Supports Q6
-- ============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS serving.agg_store_format_history AS
SELECT
    d.full_date AS business_date,
    COALESCE(h.region_name, 'Unknown') AS region,
    h.store_format AS store_format,
    COALESCE(c.store_format, 'Unknown') AS current_store_format,
    SUM(f.net_amount) AS net_sales
FROM warehouse.fact_pos_sales f
JOIN warehouse.dim_date d
    ON f.date_key = d.date_key
JOIN warehouse.dim_store h
    ON f.store_key = h.store_key
LEFT JOIN warehouse.dim_store c
    ON h.store_code = c.store_code
   AND c.is_current IS TRUE
GROUP BY 1, 2, 3, 4
WITH NO DATA;


-- ============================================================================
-- 7. PERFORMANCE INDEXES
-- ============================================================================

CREATE UNIQUE INDEX IF NOT EXISTS idx_serving_pos_grain
ON serving.agg_pos_sales_daily
(business_date, region, store_format);

CREATE UNIQUE INDEX IF NOT EXISTS idx_serving_online_grain
ON serving.agg_online_sales_daily
(business_date, region, store_format);

CREATE UNIQUE INDEX IF NOT EXISTS idx_serving_fulfillment_grain
ON serving.agg_fulfillment_daily
(business_date, region, store_format);

CREATE UNIQUE INDEX IF NOT EXISTS idx_serving_inventory_grain
ON serving.agg_inventory_weekly
(business_date, region, store_format);

CREATE UNIQUE INDEX IF NOT EXISTS idx_serving_scd_grain
ON serving.agg_store_format_history
(business_date, region, store_format, current_store_format);


-- ============================================================================
-- 8. SERVING LAYER REFRESH PROCEDURE
-- Called by Airflow after successful warehouse loading and quality checks
-- ============================================================================

CREATE OR REPLACE PROCEDURE serving.refresh_all()
LANGUAGE plpgsql
AS $$
BEGIN
    REFRESH MATERIALIZED VIEW serving.agg_pos_sales_daily;
    REFRESH MATERIALIZED VIEW serving.agg_online_sales_daily;
    REFRESH MATERIALIZED VIEW serving.agg_fulfillment_daily;
    REFRESH MATERIALIZED VIEW serving.agg_inventory_weekly;
    REFRESH MATERIALIZED VIEW serving.agg_store_format_history;

    ANALYZE serving.agg_pos_sales_daily;
    ANALYZE serving.agg_online_sales_daily;
    ANALYZE serving.agg_fulfillment_daily;
    ANALYZE serving.agg_inventory_weekly;
    ANALYZE serving.agg_store_format_history;
END;
$$;


-- ============================================================================
-- 9. READ-ONLY BI ACCESS
-- Reuse bi_reader created by init-db/01_init.sql
-- ============================================================================

REVOKE ALL ON SCHEMA serving FROM PUBLIC;

REVOKE ALL ON ALL TABLES IN SCHEMA serving FROM PUBLIC;

REVOKE ALL ON ALL TABLES IN SCHEMA serving FROM bi_reader;

GRANT USAGE ON SCHEMA serving TO bi_reader;

GRANT SELECT ON ALL TABLES IN SCHEMA serving TO bi_reader;

REVOKE EXECUTE ON PROCEDURE serving.refresh_all() FROM PUBLIC;

REVOKE EXECUTE ON PROCEDURE serving.refresh_all() FROM bi_reader;
