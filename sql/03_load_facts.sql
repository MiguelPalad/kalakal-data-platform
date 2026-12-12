-- ============================================================================
-- TASK 3: LOAD FACT TABLES (warehouse)
-- Idempotent: Uses ON CONFLICT DO UPDATE for safe re-runs & file re-deliveries
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 1. LOAD fact_pos_sales (Transaction Line Grain — Signed Voids & Returns)
-- ----------------------------------------------------------------------------
INSERT INTO warehouse.fact_pos_sales (
    receipt_no, line_no, txn_type,
    date_key, store_key, product_key, customer_key, payment_method_key, promo_key,
    txn_ts, orig_receipt_no, terminal_id, cashier_id, suki_card_no,
    qty, unit_price, line_discount, points_redeemed, net_amount,
    unit_cost_at_sale, gross_margin, loaded_at
)
SELECT
    s.receipt_no,
    s.line_no,
    s.txn_type,
    TO_CHAR(s.business_date, 'YYYYMMDD')::INT AS date_key,
    COALESCE(st.store_key, -1) AS store_key,
    COALESCE(pr.product_key, -1) AS product_key,
    COALESCE(cu.customer_key, -1) AS customer_key,
    COALESCE(pmt.payment_method_key, -1) AS payment_method_key,
    COALESCE(pm.promo_key, -1) AS promo_key,
    s.txn_ts,
    s.orig_receipt_no,
    s.terminal_id,
    s.cashier_id,
    NULLIF(TRIM(s.suki_card_no), '') AS suki_card_no,
    CASE
        WHEN UPPER(s.txn_type) IN ('VOID', 'RETURN') AND s.qty > 0 THEN -s.qty
        ELSE s.qty
    END AS qty,
    s.unit_price,
    s.line_discount,
    s.points_redeemed,
    CASE
        WHEN UPPER(s.txn_type) IN ('VOID', 'RETURN') AND s.net_amount > 0 THEN -s.net_amount
        ELSE s.net_amount
    END AS net_amount,
    COALESCE(pr.unit_cost, 0.00) AS unit_cost_at_sale,
    (
        (CASE WHEN UPPER(s.txn_type) IN ('VOID', 'RETURN') AND s.net_amount > 0 THEN -s.net_amount ELSE s.net_amount END)
        - ((CASE WHEN UPPER(s.txn_type) IN ('VOID', 'RETURN') AND s.qty > 0 THEN -s.qty ELSE s.qty END) * COALESCE(pr.unit_cost, 0.00))
    )::NUMERIC(12,2) AS gross_margin,
    NOW()
FROM staging.pos_sales s
LEFT JOIN warehouse.dim_store st
    ON s.store_code = st.store_code
   AND s.business_date BETWEEN st.effective_from AND st.effective_to
LEFT JOIN warehouse.dim_product pr
    ON s.sku = pr.sku
   AND s.business_date BETWEEN pr.effective_from AND pr.effective_to
LEFT JOIN warehouse.bridge_customer_card b
    ON NULLIF(TRIM(s.suki_card_no), '') = b.suki_card_no
   AND s.business_date BETWEEN b.effective_from AND b.effective_to
LEFT JOIN warehouse.dim_customer cu
    ON b.customer_id = cu.customer_id
   AND s.business_date BETWEEN cu.effective_from AND cu.effective_to
LEFT JOIN warehouse.dim_payment_method pmt
    ON COALESCE(NULLIF(TRIM(s.payment_method), ''), 'Unknown') = pmt.payment_method_code
LEFT JOIN warehouse.dim_promotion pm
    ON COALESCE(NULLIF(TRIM(s.promo_code), ''), 'NONE') = pm.promo_code
ON CONFLICT (receipt_no, line_no, txn_type) DO UPDATE SET
    date_key           = EXCLUDED.date_key,
    store_key          = EXCLUDED.store_key,
    product_key        = EXCLUDED.product_key,
    customer_key       = EXCLUDED.customer_key,
    payment_method_key = EXCLUDED.payment_method_key,
    promo_key          = EXCLUDED.promo_key,
    txn_ts             = EXCLUDED.txn_ts,
    orig_receipt_no    = EXCLUDED.orig_receipt_no,
    terminal_id        = EXCLUDED.terminal_id,
    cashier_id         = EXCLUDED.cashier_id,
    suki_card_no       = EXCLUDED.suki_card_no,
    qty                = EXCLUDED.qty,
    unit_price         = EXCLUDED.unit_price,
    line_discount      = EXCLUDED.line_discount,
    points_redeemed    = EXCLUDED.points_redeemed,
    net_amount         = EXCLUDED.net_amount,
    unit_cost_at_sale  = EXCLUDED.unit_cost_at_sale,
    gross_margin       = EXCLUDED.gross_margin,
    loaded_at          = NOW();

-- ----------------------------------------------------------------------------
-- 2. LOAD fact_online_sales (Transaction Line Grain — Latest Order Version)
-- ----------------------------------------------------------------------------
WITH latest_orders AS (
    SELECT DISTINCT ON (order_id)
        order_id,
        order_version,
        status,
        created_at,
        updated_at,
        business_date,
        channel,
        customer_id,
        suki_card_no,
        fulfillment_type,
        store_code,
        payment_method,
        voucher_code,
        device_os
    FROM staging.online_orders
    ORDER BY order_id, order_version DESC, updated_at DESC
)
INSERT INTO warehouse.fact_online_sales (
    order_id, line_no, order_version,
    date_key, store_key, product_key, customer_key, payment_method_key, promo_key,
    order_status, channel, fulfillment_type, device_os,
    created_at, qty, unit_price, discount, net_item_amount,
    unit_cost_at_sale, gross_margin, loaded_at
)
SELECT
    o.order_id,
    i.line_no,
    o.order_version,
    TO_CHAR(o.business_date, 'YYYYMMDD')::INT AS date_key,
    COALESCE(st.store_key, -1) AS store_key,
    COALESCE(pr.product_key, -1) AS product_key,
    COALESCE(cu.customer_key, -1) AS customer_key,
    COALESCE(pmt.payment_method_key, -1) AS payment_method_key,
    COALESCE(pm.promo_key, -1) AS promo_key,
    o.status AS order_status,
    o.channel,
    o.fulfillment_type,
    o.device_os,
    o.created_at,
    i.qty,
    i.unit_price,
    i.discount,
    ((i.qty * i.unit_price) - i.discount)::NUMERIC(12,2) AS net_item_amount,
    COALESCE(pr.unit_cost, 0.00) AS unit_cost_at_sale,
    (((i.qty * i.unit_price) - i.discount) - (i.qty * COALESCE(pr.unit_cost, 0.00)))::NUMERIC(12,2) AS gross_margin,
    NOW()
FROM latest_orders o
INNER JOIN staging.online_order_items i
    ON o.order_id = i.order_id
   AND o.order_version = i.order_version
LEFT JOIN warehouse.dim_store st
    ON o.store_code = st.store_code
   AND o.business_date BETWEEN st.effective_from AND st.effective_to
LEFT JOIN warehouse.dim_product pr
    ON i.sku = pr.sku
   AND o.business_date BETWEEN pr.effective_from AND pr.effective_to
LEFT JOIN warehouse.bridge_customer_card b
    ON NULLIF(TRIM(o.customer_id), '') IS NULL
   AND NULLIF(TRIM(o.suki_card_no), '') = b.suki_card_no
   AND o.business_date BETWEEN b.effective_from AND b.effective_to
LEFT JOIN warehouse.dim_customer cu
    ON COALESCE(NULLIF(TRIM(o.customer_id), ''), b.customer_id) = cu.customer_id
   AND o.business_date BETWEEN cu.effective_from AND cu.effective_to
LEFT JOIN warehouse.dim_payment_method pmt
    ON COALESCE(NULLIF(TRIM(o.payment_method), ''), 'Unknown') = pmt.payment_method_code
LEFT JOIN warehouse.dim_promotion pm
    ON COALESCE(NULLIF(TRIM(o.voucher_code), ''), 'NONE') = pm.promo_code
ON CONFLICT (order_id, line_no) DO UPDATE SET
    order_version      = EXCLUDED.order_version,
    date_key           = EXCLUDED.date_key,
    store_key          = EXCLUDED.store_key,
    product_key        = EXCLUDED.product_key,
    customer_key       = EXCLUDED.customer_key,
    payment_method_key = EXCLUDED.payment_method_key,
    promo_key          = EXCLUDED.promo_key,
    order_status       = EXCLUDED.order_status,
    channel            = EXCLUDED.channel,
    fulfillment_type   = EXCLUDED.fulfillment_type,
    device_os          = EXCLUDED.device_os,
    created_at         = EXCLUDED.created_at,
    qty                = EXCLUDED.qty,
    unit_price         = EXCLUDED.unit_price,
    discount           = EXCLUDED.discount,
    net_item_amount    = EXCLUDED.net_item_amount,
    unit_cost_at_sale  = EXCLUDED.unit_cost_at_sale,
    gross_margin       = EXCLUDED.gross_margin,
    loaded_at          = NOW();

-- ----------------------------------------------------------------------------
-- 3. LOAD fact_order_fulfillment (Accumulating Snapshot — All 9 Event Types)
-- ----------------------------------------------------------------------------
WITH latest_orders AS (
    SELECT DISTINCT ON (order_id)
        order_id,
        order_version,
        status,
        created_at,
        updated_at,
        business_date,
        channel,
        customer_id,
        suki_card_no,
        fulfillment_type,
        store_code,
        promised_by,
        payment_method,
        payment_amount,
        delivery_fee
    FROM staging.online_orders
    ORDER BY order_id, order_version DESC, updated_at DESC
),
event_milestones AS (
    SELECT
        order_id,
        MIN(event_ts) FILTER (WHERE UPPER(event_type) = 'ORDER_CONFIRMED') AS confirmed_ts,
        MIN(event_ts) FILTER (WHERE UPPER(event_type) = 'READY_FOR_PICKUP') AS ready_for_pickup_ts,
        MIN(event_ts) FILTER (WHERE UPPER(event_type) = 'RIDER_ASSIGNED') AS rider_assigned_ts,
        MIN(event_ts) FILTER (WHERE UPPER(event_type) = 'PICKED_UP') AS picked_up_ts,
        MAX(event_ts) FILTER (WHERE UPPER(event_type) = 'DELIVERED') AS delivered_ts,
        MAX(event_ts) FILTER (WHERE UPPER(event_type) = 'COLLECTED') AS collected_ts,
        MAX(event_ts) FILTER (WHERE UPPER(event_type) = 'FAILED_ATTEMPT') AS failed_attempt_ts,
        MAX(event_ts) FILTER (WHERE UPPER(event_type) = 'RETURNED_TO_STORE') AS returned_to_store_ts,
        MAX(event_ts) FILTER (WHERE UPPER(event_type) = 'CANCELLED') AS cancelled_ts,
        (ARRAY_AGG(rider_id ORDER BY event_ts DESC) FILTER (WHERE NULLIF(TRIM(rider_id), '') IS NOT NULL))[1] AS latest_rider_id,
        COUNT(*)::INT AS delivery_event_count
    FROM staging.delivery_events
    GROUP BY order_id
)
INSERT INTO warehouse.fact_order_fulfillment (
    order_id,
    order_date_key, promised_date_key, delivered_date_key, completed_date_key,
    store_key, customer_key, payment_method_key, rider_key,
    current_status, channel, fulfillment_type,
    created_ts, confirmed_ts, ready_for_pickup_ts, rider_assigned_ts,
    picked_up_ts, delivered_ts, collected_ts, failed_attempt_ts,
    returned_to_store_ts, cancelled_ts, promised_by_ts,
    payment_amount, delivery_fee,
    prep_duration_mins, transit_duration_mins, total_fulfillment_mins,
    is_on_time, delivery_event_count, loaded_at
)
SELECT
    o.order_id,
    TO_CHAR(o.business_date, 'YYYYMMDD')::INT AS order_date_key,
    COALESCE(TO_CHAR(o.promised_by AT TIME ZONE 'Asia/Manila', 'YYYYMMDD')::INT, -1) AS promised_date_key,
    COALESCE(TO_CHAR(e.delivered_ts AT TIME ZONE 'Asia/Manila', 'YYYYMMDD')::INT, -1) AS delivered_date_key,
    COALESCE(TO_CHAR(COALESCE(e.delivered_ts, e.collected_ts) AT TIME ZONE 'Asia/Manila', 'YYYYMMDD')::INT, -1) AS completed_date_key,
    COALESCE(st.store_key, -1) AS store_key,
    COALESCE(cu.customer_key, -1) AS customer_key,
    COALESCE(pmt.payment_method_key, -1) AS payment_method_key,
    COALESCE(rd.rider_key, -1) AS rider_key,
    o.status AS current_status,
    o.channel,
    o.fulfillment_type,
    o.created_at AS created_ts,
    e.confirmed_ts,
    e.ready_for_pickup_ts,
    e.rider_assigned_ts,
    e.picked_up_ts,
    e.delivered_ts,
    e.collected_ts,
    e.failed_attempt_ts,
    e.returned_to_store_ts,
    e.cancelled_ts,
    o.promised_by AS promised_by_ts,
    o.payment_amount,
    o.delivery_fee,
    CASE
        WHEN COALESCE(e.picked_up_ts, e.ready_for_pickup_ts) IS NOT NULL
        THEN ROUND(EXTRACT(EPOCH FROM (COALESCE(e.picked_up_ts, e.ready_for_pickup_ts) - o.created_at)) / 60.0, 2)
    END AS prep_duration_mins,
    CASE
        WHEN e.delivered_ts IS NOT NULL AND e.picked_up_ts IS NOT NULL
        THEN ROUND(EXTRACT(EPOCH FROM (e.delivered_ts - e.picked_up_ts)) / 60.0, 2)
    END AS transit_duration_mins,
    CASE
        WHEN COALESCE(e.delivered_ts, e.collected_ts) IS NOT NULL
        THEN ROUND(EXTRACT(EPOCH FROM (COALESCE(e.delivered_ts, e.collected_ts) - o.created_at)) / 60.0, 2)
    END AS total_fulfillment_mins,
    CASE
        WHEN COALESCE(e.delivered_ts, e.collected_ts) IS NOT NULL AND o.promised_by IS NOT NULL
        THEN (COALESCE(e.delivered_ts, e.collected_ts) <= o.promised_by)
    END AS is_on_time,
    COALESCE(e.delivery_event_count, 0) AS delivery_event_count,
    NOW()
FROM latest_orders o
LEFT JOIN event_milestones e
    ON o.order_id = e.order_id
LEFT JOIN warehouse.dim_store st
    ON o.store_code = st.store_code
   AND o.business_date BETWEEN st.effective_from AND st.effective_to
LEFT JOIN warehouse.bridge_customer_card b
    ON NULLIF(TRIM(o.customer_id), '') IS NULL
   AND NULLIF(TRIM(o.suki_card_no), '') = b.suki_card_no
   AND o.business_date BETWEEN b.effective_from AND b.effective_to
LEFT JOIN warehouse.dim_customer cu
    ON COALESCE(NULLIF(TRIM(o.customer_id), ''), b.customer_id) = cu.customer_id
   AND o.business_date BETWEEN cu.effective_from AND cu.effective_to
LEFT JOIN warehouse.dim_payment_method pmt
    ON COALESCE(NULLIF(TRIM(o.payment_method), ''), 'Unknown') = pmt.payment_method_code
LEFT JOIN warehouse.dim_rider rd
    ON e.latest_rider_id = rd.rider_id
ON CONFLICT (order_id) DO UPDATE SET
    order_date_key         = EXCLUDED.order_date_key,
    promised_date_key      = EXCLUDED.promised_date_key,
    delivered_date_key     = EXCLUDED.delivered_date_key,
    completed_date_key     = EXCLUDED.completed_date_key,
    store_key              = EXCLUDED.store_key,
    customer_key           = EXCLUDED.customer_key,
    payment_method_key     = EXCLUDED.payment_method_key,
    rider_key              = EXCLUDED.rider_key,
    current_status         = EXCLUDED.current_status,
    channel                = EXCLUDED.channel,
    fulfillment_type       = EXCLUDED.fulfillment_type,
    created_ts             = EXCLUDED.created_ts,
    confirmed_ts           = COALESCE(EXCLUDED.confirmed_ts, warehouse.fact_order_fulfillment.confirmed_ts),
    ready_for_pickup_ts    = COALESCE(EXCLUDED.ready_for_pickup_ts, warehouse.fact_order_fulfillment.ready_for_pickup_ts),
    rider_assigned_ts      = COALESCE(EXCLUDED.rider_assigned_ts, warehouse.fact_order_fulfillment.rider_assigned_ts),
    picked_up_ts           = COALESCE(EXCLUDED.picked_up_ts, warehouse.fact_order_fulfillment.picked_up_ts),
    delivered_ts           = COALESCE(EXCLUDED.delivered_ts, warehouse.fact_order_fulfillment.delivered_ts),
    collected_ts           = COALESCE(EXCLUDED.collected_ts, warehouse.fact_order_fulfillment.collected_ts),
    failed_attempt_ts      = COALESCE(EXCLUDED.failed_attempt_ts, warehouse.fact_order_fulfillment.failed_attempt_ts),
    returned_to_store_ts   = COALESCE(EXCLUDED.returned_to_store_ts, warehouse.fact_order_fulfillment.returned_to_store_ts),
    cancelled_ts           = COALESCE(EXCLUDED.cancelled_ts, warehouse.fact_order_fulfillment.cancelled_ts),
    promised_by_ts         = EXCLUDED.promised_by_ts,
    payment_amount         = EXCLUDED.payment_amount,
    delivery_fee           = EXCLUDED.delivery_fee,
    prep_duration_mins     = EXCLUDED.prep_duration_mins,
    transit_duration_mins  = EXCLUDED.transit_duration_mins,
    total_fulfillment_mins = EXCLUDED.total_fulfillment_mins,
    is_on_time             = EXCLUDED.is_on_time,
    delivery_event_count   = EXCLUDED.delivery_event_count,
    loaded_at              = NOW();

-- ----------------------------------------------------------------------------
-- 4. LOAD fact_inventory_snapshot (Weekly Periodic Snapshot Grain)
-- ----------------------------------------------------------------------------
WITH mapped_inventory AS (
    SELECT
        TO_CHAR(inv.snapshot_date, 'YYYYMMDD')::INT AS date_key,
        COALESCE(st.store_key, -1) AS store_key,
        COALESCE(pr.product_key, -1) AS product_key,
        SUM(inv.on_hand_qty)::INT AS on_hand_qty,
        SUM(inv.on_order_qty)::INT AS on_order_qty,
        AVG(inv.unit_cost)::NUMERIC(12,2) AS unit_cost
    FROM staging.inventory inv
    LEFT JOIN warehouse.dim_store st
        ON inv.store_code = st.store_code
       AND inv.snapshot_date BETWEEN st.effective_from AND st.effective_to
    LEFT JOIN warehouse.dim_product pr
        ON inv.sku = pr.sku
       AND inv.snapshot_date BETWEEN pr.effective_from AND pr.effective_to
    GROUP BY 1, 2, 3
)
INSERT INTO warehouse.fact_inventory_snapshot (
    date_key, store_key, product_key,
    on_hand_qty, on_order_qty, unit_cost, inventory_value, is_stockout, loaded_at
)
SELECT
    date_key,
    store_key,
    product_key,
    on_hand_qty,
    on_order_qty,
    unit_cost,
    (on_hand_qty * unit_cost)::NUMERIC(14,2) AS inventory_value,
    (on_hand_qty <= 0) AS is_stockout,
    NOW()
FROM mapped_inventory
ON CONFLICT (date_key, store_key, product_key) DO UPDATE SET
    on_hand_qty     = EXCLUDED.on_hand_qty,
    on_order_qty    = EXCLUDED.on_order_qty,
    unit_cost       = EXCLUDED.unit_cost,
    inventory_value = EXCLUDED.inventory_value,
    is_stockout     = EXCLUDED.is_stockout,
    loaded_at       = NOW();