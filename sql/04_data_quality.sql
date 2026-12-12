CREATE SCHEMA IF NOT EXISTS audit;

CREATE TABLE IF NOT EXISTS audit.quality_check_results (
    check_id BIGSERIAL PRIMARY KEY,
    business_date DATE NOT NULL,
    check_name TEXT NOT NULL,
    failed_records BIGINT NOT NULL,
    check_status TEXT NOT NULL,
    checked_at TIMESTAMPTZ DEFAULT NOW()
);

-- Duplicate POS fact grain
INSERT INTO audit.quality_check_results
    (business_date, check_name, failed_records, check_status)
SELECT
    TO_DATE(date_key::text, 'YYYYMMDD'),
    'POS grain uniqueness',
    COUNT(*),
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM (
    SELECT date_key, receipt_no, line_no, txn_type
    FROM warehouse.fact_pos_sales
    GROUP BY date_key, receipt_no, line_no, txn_type
    HAVING COUNT(*) > 1
) d
GROUP BY date_key;

-- Referential integrity: store
INSERT INTO audit.quality_check_results
    (business_date, check_name, failed_records, check_status)
SELECT
    TO_DATE(f.date_key::text, 'YYYYMMDD'),
    'POS store referential integrity',
    COUNT(*),
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM warehouse.fact_pos_sales f
LEFT JOIN warehouse.dim_store d
    ON f.store_key = d.store_key
WHERE d.store_key IS NULL
GROUP BY f.date_key;

-- Referential integrity: product
INSERT INTO audit.quality_check_results
    (business_date, check_name, failed_records, check_status)
SELECT
    TO_DATE(f.date_key::text, 'YYYYMMDD'),
    'POS product referential integrity',
    COUNT(*),
    CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END
FROM warehouse.fact_pos_sales f
LEFT JOIN warehouse.dim_product d
    ON f.product_key = d.product_key
WHERE d.product_key IS NULL
GROUP BY f.date_key;

-- Staging-to-fact row reconciliation
INSERT INTO audit.quality_check_results
    (business_date, check_name, failed_records, check_status)
SELECT
    s.business_date,
    'POS staging-to-fact row reconciliation',
    ABS(s.staging_count - COALESCE(f.fact_count, 0)),
    CASE
        WHEN s.staging_count = COALESCE(f.fact_count, 0) THEN 'PASS'
        ELSE 'FAIL'
    END
FROM (
    SELECT business_date, COUNT(*) AS staging_count
    FROM staging.pos_sales
    GROUP BY business_date
) s
LEFT JOIN (
    SELECT
        TO_DATE(date_key::text, 'YYYYMMDD') AS business_date,
        COUNT(*) AS fact_count
    FROM warehouse.fact_pos_sales
    GROUP BY date_key
) f USING (business_date);

-- Data freshness
INSERT INTO audit.quality_check_results
    (business_date, check_name, failed_records, check_status)
SELECT
    CURRENT_DATE,
    'POS data freshness',
    CASE
        WHEN MAX(business_date) >= CURRENT_DATE - INTERVAL '7 days'
        THEN 0 ELSE 1
    END,
    CASE
        WHEN MAX(business_date) >= CURRENT_DATE - INTERVAL '7 days'
        THEN 'PASS' ELSE 'FAIL'
    END
FROM staging.pos_sales;
