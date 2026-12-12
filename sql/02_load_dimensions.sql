-- ============================================================================
-- TASK 3: LOAD DIMENSIONS, SCD TYPE 2 HISTORY & BRIDGE TABLE (warehouse)
-- Idempotent: Safe to re-run repeatedly without duplicate rows or key drift
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. POPULATE dim_date (2024-01-01 through 2027-12-31 + Philippine Holidays)
-- ----------------------------------------------------------------------------
WITH holiday_lookup AS (
    SELECT
        (payload->>'holiday_date')::TIMESTAMP::DATE AS holiday_date,
        STRING_AGG(DISTINCT payload->>'holiday_name', ' / ' ORDER BY payload->>'holiday_name') AS holiday_name,
        MAX(payload->>'holiday_type') AS holiday_type
    FROM staging.reference_data
    WHERE ref_type = 'holidays'
      AND NULLIF(payload->>'holiday_date', '') IS NOT NULL
    GROUP BY 1
),
calendar_dates AS (
    SELECT gs::DATE AS full_date
    FROM generate_series('2024-01-01'::DATE, '2027-12-31'::DATE, INTERVAL '1 day') AS gs
)
INSERT INTO warehouse.dim_date (
    date_key, full_date, year, quarter, month, month_name,
    week_of_year, day_of_month, day_of_week, day_name,
    is_weekend, is_holiday, holiday_name, holiday_type
)
SELECT
    TO_CHAR(c.full_date, 'YYYYMMDD')::INT AS date_key,
    c.full_date,
    EXTRACT(YEAR FROM c.full_date)::INT AS year,
    EXTRACT(QUARTER FROM c.full_date)::INT AS quarter,
    EXTRACT(MONTH FROM c.full_date)::INT AS month,
    TRIM(TO_CHAR(c.full_date, 'Month')) AS month_name,
    EXTRACT(WEEK FROM c.full_date)::INT AS week_of_year,
    EXTRACT(DAY FROM c.full_date)::INT AS day_of_month,
    EXTRACT(ISODOW FROM c.full_date)::INT AS day_of_week,
    TRIM(TO_CHAR(c.full_date, 'Day')) AS day_name,
    (EXTRACT(ISODOW FROM c.full_date) IN (6, 7)) AS is_weekend,
    (h.holiday_date IS NOT NULL) AS is_holiday,
    h.holiday_name,
    h.holiday_type
FROM calendar_dates c
LEFT JOIN holiday_lookup h
    ON c.full_date = h.holiday_date
ON CONFLICT (date_key) DO UPDATE SET
    is_holiday   = EXCLUDED.is_holiday,
    holiday_name = EXCLUDED.holiday_name,
    holiday_type = EXCLUDED.holiday_type;

-- ----------------------------------------------------------------------------
-- 2. LOAD dim_store (SCD Type 2 + Late-Arriving Anchor + ph_regions)
-- ----------------------------------------------------------------------------
WITH region_lookup AS (
    SELECT DISTINCT ON (payload->>'region_code')
        payload->>'region_code' AS region_code,
        payload->>'region_name' AS region_name,
        payload->>'region_short' AS region_short,
        payload->>'island_group' AS island_group
    FROM staging.reference_data
    WHERE ref_type = 'ph_regions'
),
enriched_stores AS (
    SELECT
        s.snapshot_date,
        s.store_code,
        s.store_name,
        s.store_format,
        s.status,
        s.address_line,
        s.city,
        s.province,
        s.region_code,
        r.region_name,
        r.region_short,
        r.island_group,
        s.latitude,
        s.longitude,
        s.opened_date,
        s.closed_date,
        s.is_24h,
        s.floor_area_sqm,
        LAG(ROW(
            s.store_name, s.store_format, s.status, s.address_line,
            s.city, s.province, s.region_code, r.region_name,
            r.region_short, r.island_group, s.latitude, s.longitude,
            s.opened_date, s.closed_date, s.is_24h, s.floor_area_sqm
        )) OVER (PARTITION BY s.store_code ORDER BY s.snapshot_date) AS prev_state,
        ROW(
            s.store_name, s.store_format, s.status, s.address_line,
            s.city, s.province, s.region_code, r.region_name,
            r.region_short, r.island_group, s.latitude, s.longitude,
            s.opened_date, s.closed_date, s.is_24h, s.floor_area_sqm
        ) AS curr_state
    FROM staging.stores s
    LEFT JOIN region_lookup r
        ON s.region_code = r.region_code
),
store_changes AS (
    SELECT
        *,
        CASE WHEN prev_state IS NULL THEN '1900-01-01'::DATE ELSE snapshot_date END AS effective_from,
        COALESCE(
            (LEAD(snapshot_date) OVER (PARTITION BY store_code ORDER BY snapshot_date) - INTERVAL '1 day')::DATE,
            '9999-12-31'::DATE
        ) AS effective_to,
        (LEAD(snapshot_date) OVER (PARTITION BY store_code ORDER BY snapshot_date) IS NULL) AS is_current
    FROM enriched_stores
    WHERE prev_state IS NULL OR curr_state IS DISTINCT FROM prev_state
),
first_incoming AS (
    SELECT store_code, MIN(effective_from) AS min_eff_from
    FROM store_changes
    GROUP BY store_code
),
expire_prior AS (
    UPDATE warehouse.dim_store d
    SET
        effective_to = (f.min_eff_from - INTERVAL '1 day')::DATE,
        is_current = FALSE
    FROM first_incoming f
    WHERE d.store_code = f.store_code
      AND d.effective_from < f.min_eff_from
      AND d.effective_to >= f.min_eff_from
)
INSERT INTO warehouse.dim_store (
    store_code, store_name, store_format, status, address_line,
    city, province, region_code, region_name, region_short, island_group,
    latitude, longitude, opened_date, closed_date, is_24h, floor_area_sqm,
    effective_from, effective_to, is_current
)
SELECT
    store_code, store_name, store_format, status, address_line,
    city, province, region_code, region_name, region_short, island_group,
    latitude, longitude, opened_date, closed_date, is_24h, floor_area_sqm,
    effective_from, effective_to, is_current
FROM store_changes
ON CONFLICT (store_code, effective_from) DO UPDATE SET
    store_name     = EXCLUDED.store_name,
    store_format   = EXCLUDED.store_format,
    status         = EXCLUDED.status,
    address_line   = EXCLUDED.address_line,
    city           = EXCLUDED.city,
    province       = EXCLUDED.province,
    region_code    = EXCLUDED.region_code,
    region_name    = EXCLUDED.region_name,
    region_short   = EXCLUDED.region_short,
    island_group   = EXCLUDED.island_group,
    latitude       = EXCLUDED.latitude,
    longitude      = EXCLUDED.longitude,
    opened_date    = EXCLUDED.opened_date,
    closed_date    = EXCLUDED.closed_date,
    is_24h         = EXCLUDED.is_24h,
    floor_area_sqm = EXCLUDED.floor_area_sqm,
    effective_to   = EXCLUDED.effective_to,
    is_current     = EXCLUDED.is_current;

-- ----------------------------------------------------------------------------
-- 3. LOAD dim_product (SCD Type 2 + Late-Arriving Anchor)
-- ----------------------------------------------------------------------------
WITH staged_products AS (
    SELECT
        p.*,
        LAG(ROW(
            p.product_name, p.brand, p.department, p.category,
            p.pack_size, p.srp, p.unit_cost, p.is_private_label,
            p.is_merchandise, p.launch_date
        )) OVER (PARTITION BY p.sku ORDER BY p.snapshot_date) AS prev_state,
        ROW(
            p.product_name, p.brand, p.department, p.category,
            p.pack_size, p.srp, p.unit_cost, p.is_private_label,
            p.is_merchandise, p.launch_date
        ) AS curr_state
    FROM staging.products p
),
product_changes AS (
    SELECT
        *,
        CASE WHEN prev_state IS NULL THEN '1900-01-01'::DATE ELSE snapshot_date END AS effective_from,
        COALESCE(
            (LEAD(snapshot_date) OVER (PARTITION BY sku ORDER BY snapshot_date) - INTERVAL '1 day')::DATE,
            '9999-12-31'::DATE
        ) AS effective_to,
        (LEAD(snapshot_date) OVER (PARTITION BY sku ORDER BY snapshot_date) IS NULL) AS is_current
    FROM staged_products
    WHERE prev_state IS NULL OR curr_state IS DISTINCT FROM prev_state
),
first_incoming AS (
    SELECT sku, MIN(effective_from) AS min_eff_from
    FROM product_changes
    GROUP BY sku
),
expire_prior AS (
    UPDATE warehouse.dim_product d
    SET
        effective_to = (f.min_eff_from - INTERVAL '1 day')::DATE,
        is_current = FALSE
    FROM first_incoming f
    WHERE d.sku = f.sku
      AND d.effective_from < f.min_eff_from
      AND d.effective_to >= f.min_eff_from
)
INSERT INTO warehouse.dim_product (
    sku, product_name, brand, department, category, pack_size,
    srp, unit_cost, is_private_label, is_merchandise, launch_date,
    effective_from, effective_to, is_current
)
SELECT
    sku, product_name, brand, department, category, pack_size,
    srp, unit_cost, is_private_label, is_merchandise, launch_date,
    effective_from, effective_to, is_current
FROM product_changes
ON CONFLICT (sku, effective_from) DO UPDATE SET
    product_name     = EXCLUDED.product_name,
    brand            = EXCLUDED.brand,
    department       = EXCLUDED.department,
    category         = EXCLUDED.category,
    pack_size        = EXCLUDED.pack_size,
    srp              = EXCLUDED.srp,
    unit_cost        = EXCLUDED.unit_cost,
    is_private_label = EXCLUDED.is_private_label,
    is_merchandise   = EXCLUDED.is_merchandise,
    launch_date      = EXCLUDED.launch_date,
    effective_to     = EXCLUDED.effective_to,
    is_current       = EXCLUDED.is_current;

-- ----------------------------------------------------------------------------
-- 4. LOAD dim_customer (SCD Type 2 + Late-Arriving Anchor)
-- ----------------------------------------------------------------------------
WITH staged_customers AS (
    SELECT
        c.*,
        LAG(ROW(
            c.full_name, c.email, c.mobile_last4, c.birth_year, c.gender,
            c.city, c.province, c.region_code, c.tier, c.marketing_opt_in
        )) OVER (PARTITION BY c.customer_id ORDER BY c.business_date) AS prev_state,
        ROW(
            c.full_name, c.email, c.mobile_last4, c.birth_year, c.gender,
            c.city, c.province, c.region_code, c.tier, c.marketing_opt_in
        ) AS curr_state
    FROM staging.customers c
),
customer_changes AS (
    SELECT
        *,
        CASE WHEN prev_state IS NULL THEN '1900-01-01'::DATE ELSE business_date END AS effective_from,
        COALESCE(
            (LEAD(business_date) OVER (PARTITION BY customer_id ORDER BY business_date) - INTERVAL '1 day')::DATE,
            '9999-12-31'::DATE
        ) AS effective_to,
        (LEAD(business_date) OVER (PARTITION BY customer_id ORDER BY business_date) IS NULL) AS is_current
    FROM staged_customers
    WHERE prev_state IS NULL OR curr_state IS DISTINCT FROM prev_state
),
first_incoming AS (
    SELECT customer_id, MIN(effective_from) AS min_eff_from
    FROM customer_changes
    GROUP BY customer_id
),
expire_prior AS (
    UPDATE warehouse.dim_customer d
    SET
        effective_to = (f.min_eff_from - INTERVAL '1 day')::DATE,
        is_current = FALSE
    FROM first_incoming f
    WHERE d.customer_id = f.customer_id
      AND d.effective_from < f.min_eff_from
      AND d.effective_to >= f.min_eff_from
)
INSERT INTO warehouse.dim_customer (
    customer_id, full_name, email, mobile_last4, birth_year, gender,
    city, province, region_code, tier, marketing_opt_in, signup_date,
    effective_from, effective_to, is_current
)
SELECT
    customer_id, full_name, email, mobile_last4, birth_year, gender,
    city, province, region_code, tier, marketing_opt_in, signup_date,
    effective_from, effective_to, is_current
FROM customer_changes
ON CONFLICT (customer_id, effective_from) DO UPDATE SET
    full_name        = EXCLUDED.full_name,
    email            = EXCLUDED.email,
    mobile_last4     = EXCLUDED.mobile_last4,
    birth_year       = EXCLUDED.birth_year,
    gender           = EXCLUDED.gender,
    city             = EXCLUDED.city,
    province         = EXCLUDED.province,
    region_code      = EXCLUDED.region_code,
    tier             = EXCLUDED.tier,
    marketing_opt_in = EXCLUDED.marketing_opt_in,
    signup_date      = COALESCE(EXCLUDED.signup_date, warehouse.dim_customer.signup_date),
    effective_to     = EXCLUDED.effective_to,
    is_current       = EXCLUDED.is_current;

-- ----------------------------------------------------------------------------
-- 5. LOAD bridge_customer_card (Supports Members with Two Cards & Transfers)
-- ----------------------------------------------------------------------------
WITH staged_cards AS (
    SELECT
        suki_card_no,
        customer_id,
        business_date,
        LAG(customer_id) OVER (PARTITION BY suki_card_no ORDER BY business_date) AS prev_customer_id
    FROM staging.customers
    WHERE NULLIF(TRIM(suki_card_no), '') IS NOT NULL
),
card_changes AS (
    SELECT
        suki_card_no,
        customer_id,
        CASE WHEN prev_customer_id IS NULL THEN '1900-01-01'::DATE ELSE business_date END AS effective_from,
        COALESCE(
            (LEAD(business_date) OVER (PARTITION BY suki_card_no ORDER BY business_date) - INTERVAL '1 day')::DATE,
            '9999-12-31'::DATE
        ) AS effective_to,
        (LEAD(business_date) OVER (PARTITION BY suki_card_no ORDER BY business_date) IS NULL) AS is_current
    FROM staged_cards
    WHERE prev_customer_id IS NULL OR customer_id IS DISTINCT FROM prev_customer_id
),
first_incoming AS (
    SELECT suki_card_no, MIN(effective_from) AS min_eff_from
    FROM card_changes
    GROUP BY suki_card_no
),
expire_prior AS (
    UPDATE warehouse.bridge_customer_card b
    SET
        effective_to = (f.min_eff_from - INTERVAL '1 day')::DATE,
        is_current = FALSE
    FROM first_incoming f
    WHERE b.suki_card_no = f.suki_card_no
      AND b.effective_from < f.min_eff_from
      AND b.effective_to >= f.min_eff_from
)
INSERT INTO warehouse.bridge_customer_card (
    suki_card_no, customer_id, effective_from, effective_to, is_current
)
SELECT
    suki_card_no, customer_id, effective_from, effective_to, is_current
FROM card_changes
ON CONFLICT (suki_card_no, customer_id, effective_from) DO UPDATE SET
    effective_to = EXCLUDED.effective_to,
    is_current   = EXCLUDED.is_current;

-- ----------------------------------------------------------------------------
-- 6. LOAD dim_payment_method (Conformed Across POS & Online Channels)
-- ----------------------------------------------------------------------------
INSERT INTO warehouse.dim_payment_method (
    payment_method_code, payment_method_name, payment_category, is_digital, updated_at
)
VALUES
    ('Cash',    'Cash at Counter',       'Cash',     FALSE, NOW()),
    ('GCash',   'GCash Mobile Wallet',   'E-Wallet', TRUE,  NOW()),
    ('Maya',    'Maya Mobile Wallet',    'E-Wallet', TRUE,  NOW()),
    ('QR Ph',   'QR Ph Interoperable',   'E-Wallet', TRUE,  NOW()),
    ('Card',    'Credit / Debit Card',   'Card',     TRUE,  NOW()),
    ('COD',     'Cash on Delivery',      'COD',      FALSE, NOW())
ON CONFLICT (payment_method_code) DO UPDATE SET
    payment_method_name = EXCLUDED.payment_method_name,
    payment_category    = EXCLUDED.payment_category,
    is_digital          = EXCLUDED.is_digital,
    updated_at          = NOW();

-- Backfill any unexpected payment methods appearing in staging
INSERT INTO warehouse.dim_payment_method (
    payment_method_code, payment_method_name, payment_category, is_digital
)
SELECT DISTINCT code, code, 'Other', FALSE
FROM (
    SELECT TRIM(payment_method) AS code FROM staging.pos_sales WHERE NULLIF(TRIM(payment_method), '') IS NOT NULL
    UNION
    SELECT TRIM(payment_method) AS code FROM staging.online_orders WHERE NULLIF(TRIM(payment_method), '') IS NOT NULL
) pm
ON CONFLICT (payment_method_code) DO NOTHING;

-- ----------------------------------------------------------------------------
-- 7. LOAD dim_rider (SCD Type 1)
-- ----------------------------------------------------------------------------
INSERT INTO warehouse.dim_rider (
    rider_id, partner_company, vehicle_type, home_hub, hired_date, separated_date, updated_at
)
SELECT
    rider_id, partner_company, vehicle_type, home_hub, hired_date, separated_date, NOW()
FROM staging.riders
ON CONFLICT (rider_id) DO UPDATE SET
    partner_company = EXCLUDED.partner_company,
    vehicle_type    = EXCLUDED.vehicle_type,
    home_hub        = EXCLUDED.home_hub,
    hired_date      = EXCLUDED.hired_date,
    separated_date  = EXCLUDED.separated_date,
    updated_at      = NOW();

-- ----------------------------------------------------------------------------
-- 8. LOAD dim_promotion (SCD Type 1 — Reference Catalog + Transactional Codes)
-- ----------------------------------------------------------------------------
INSERT INTO warehouse.dim_promotion (
    promo_code, promo_name, discount_type, discount_value,
    channel, category, start_date, end_date, updated_at
)
SELECT DISTINCT ON (payload->>'promo_code')
    payload->>'promo_code' AS promo_code,
    payload->>'promo_name' AS promo_name,
    payload->>'promo_type' AS discount_type,
    COALESCE(
        NULLIF(payload->>'discount_value', '')::NUMERIC,
        NULLIF(payload->>'discount_pct', '')::NUMERIC,
        NULLIF(payload->>'discount_amount', '')::NUMERIC,
        NULLIF(payload->>'value', '')::NUMERIC
    ) AS discount_value,
    payload->>'channel' AS channel,
    payload->>'category' AS category,
    NULLIF(payload->>'start_date', '')::TIMESTAMP::DATE AS start_date,
    NULLIF(payload->>'end_date', '')::TIMESTAMP::DATE AS end_date,
    NOW()
FROM staging.reference_data
WHERE ref_type = 'promotions'
  AND NULLIF(TRIM(payload->>'promo_code'), '') IS NOT NULL
ON CONFLICT (promo_code) DO UPDATE SET
    promo_name     = EXCLUDED.promo_name,
    discount_type  = EXCLUDED.discount_type,
    discount_value = COALESCE(EXCLUDED.discount_value, warehouse.dim_promotion.discount_value),
    channel        = EXCLUDED.channel,
    category       = EXCLUDED.category,
    start_date     = EXCLUDED.start_date,
    end_date       = EXCLUDED.end_date,
    updated_at     = NOW();

INSERT INTO warehouse.dim_promotion (promo_code, promo_name, discount_type)
SELECT DISTINCT code, 'Unlisted Promotion (' || code || ')', 'Unknown'
FROM (
    SELECT TRIM(promo_code) AS code FROM staging.pos_sales WHERE NULLIF(TRIM(promo_code), '') IS NOT NULL
    UNION
    SELECT TRIM(voucher_code) AS code FROM staging.online_orders WHERE NULLIF(TRIM(voucher_code), '') IS NOT NULL
) codes
ON CONFLICT (promo_code) DO NOTHING;

-- ----------------------------------------------------------------------------
-- 9. LOAD dim_weather_event (SCD Type 1 — Tropical Cyclones by Region)
-- ----------------------------------------------------------------------------
INSERT INTO warehouse.dim_weather_event (
    event_id, region_code, storm_name, category, max_signal, start_date, end_date, updated_at
)
SELECT DISTINCT ON (payload->>'event_id', payload->>'region_code')
    payload->>'event_id' AS event_id,
    payload->>'region_code' AS region_code,
    payload->>'storm_name' AS storm_name,
    payload->>'category' AS category,
    NULLIF(payload->>'max_signal', '')::INT AS max_signal,
    NULLIF(payload->>'start_date', '')::TIMESTAMP::DATE AS start_date,
    NULLIF(payload->>'end_date', '')::TIMESTAMP::DATE AS end_date,
    NOW()
FROM staging.reference_data
WHERE ref_type = 'weather_events'
  AND NULLIF(payload->>'event_id', '') IS NOT NULL
  AND NULLIF(payload->>'region_code', '') IS NOT NULL
ON CONFLICT (event_id, region_code) DO UPDATE SET
    storm_name = EXCLUDED.storm_name,
    category   = EXCLUDED.category,
    max_signal = EXCLUDED.max_signal,
    start_date = EXCLUDED.start_date,
    end_date   = EXCLUDED.end_date,
    updated_at = NOW();