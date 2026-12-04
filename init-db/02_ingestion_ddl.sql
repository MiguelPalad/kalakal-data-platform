-- 1. Manifest & Quarantine Tables
CREATE TABLE IF NOT EXISTS raw.file_manifest (
    file_path TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    business_date DATE,
    rows_in INT NOT NULL,
    rows_loaded INT NOT NULL,
    rows_quarantined INT NOT NULL,
    status TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.quarantine (
    quarantine_id BIGSERIAL PRIMARY KEY,
    source_file TEXT NOT NULL,
    business_date DATE,
    source_table TEXT NOT NULL,
    raw_payload TEXT NOT NULL,
    reject_reason TEXT NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Raw Tables (all TEXT + lineage columns so bad types never crash ingestion)
CREATE TABLE IF NOT EXISTS raw.pos_sales (
    receipt_no TEXT, line_no TEXT, txn_ts TEXT, store_code TEXT,
    terminal_id TEXT, cashier_id TEXT, sku TEXT, qty TEXT,
    unit_price TEXT, line_discount TEXT, payment_method TEXT,
    suki_card_no TEXT, txn_type TEXT, orig_receipt_no TEXT,
    promo_code TEXT, points_redeemed TEXT,
    source_file TEXT NOT NULL, business_date DATE NOT NULL, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.online_orders (
    order_id TEXT, order_version TEXT, status TEXT, created_at TEXT, updated_at TEXT,
    channel TEXT, customer_id TEXT, suki_card_no TEXT, fulfillment_type TEXT,
    store_code TEXT, promised_by TEXT, addr_city TEXT, addr_province TEXT, addr_zip TEXT,
    items_json TEXT, payment_method TEXT, payment_amount TEXT, delivery_fee TEXT,
    voucher_json TEXT, device_os TEXT, app_version TEXT,
    source_file TEXT NOT NULL, business_date DATE NOT NULL, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.delivery_events (
    event_id TEXT, order_id TEXT, event_type TEXT, event_ts_ms TEXT,
    rider_id TEXT, store_code TEXT, lat TEXT, lon TEXT,
    source_file TEXT NOT NULL, business_date DATE NOT NULL, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.inventory (
    snapshot_date TEXT, store_code TEXT, sku TEXT, on_hand_qty TEXT, on_order_qty TEXT, unit_cost TEXT,
    source_file TEXT NOT NULL, business_date DATE NOT NULL, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.products (
    snapshot_date TEXT, sku TEXT, product_name TEXT, brand TEXT, department TEXT,
    category TEXT, pack_size TEXT, srp TEXT, unit_cost TEXT, is_private_label TEXT,
    is_merchandise TEXT, launch_date TEXT,
    source_file TEXT NOT NULL, business_date DATE NOT NULL, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.stores (
    snapshot_date TEXT, store_code TEXT, store_name TEXT, store_format TEXT, status TEXT,
    address_line TEXT, city TEXT, province TEXT, region_code TEXT, latitude TEXT,
    longitude TEXT, opened_date TEXT, closed_date TEXT, is_24h TEXT, floor_area_sqm TEXT,
    source_file TEXT NOT NULL, business_date DATE NOT NULL, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id TEXT, suki_card_no TEXT, full_name TEXT, email TEXT, mobile_last4 TEXT,
    birth_year TEXT, gender TEXT, city TEXT, province TEXT, region_code TEXT,
    tier TEXT, marketing_opt_in TEXT, signup_date TEXT, updated_at TEXT,
    source_file TEXT NOT NULL, business_date DATE NOT NULL, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.riders (
    rider_id TEXT, partner_company TEXT, vehicle_type TEXT, home_hub TEXT,
    hired_date TEXT, separated_date TEXT,
    source_file TEXT NOT NULL, business_date DATE, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS raw.reference_data (
    ref_type TEXT NOT NULL, payload_json TEXT NOT NULL,
    source_file TEXT NOT NULL, load_time TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. Staging Tables (clean, typed, standardized to Asia/Manila)
CREATE TABLE IF NOT EXISTS staging.pos_sales (
    receipt_no VARCHAR(32) NOT NULL,
    line_no INT NOT NULL,
    txn_ts TIMESTAMPTZ NOT NULL,
    business_date DATE NOT NULL,
    store_code VARCHAR(16) NOT NULL,
    terminal_id VARCHAR(16),
    cashier_id VARCHAR(16),
    sku VARCHAR(16) NOT NULL,
    qty INT NOT NULL,
    unit_price NUMERIC(12,2) NOT NULL,
    line_discount NUMERIC(12,2) NOT NULL DEFAULT 0,
    points_redeemed NUMERIC(12,2) NOT NULL DEFAULT 0,
    net_amount NUMERIC(12,2) NOT NULL,
    payment_method VARCHAR(32) NOT NULL,
    suki_card_no VARCHAR(32),
    txn_type VARCHAR(16) NOT NULL,
    orig_receipt_no VARCHAR(32),
    promo_code VARCHAR(32),
    source_file TEXT NOT NULL,
    PRIMARY KEY (receipt_no, line_no, txn_type)
);

CREATE TABLE IF NOT EXISTS staging.online_orders (
    order_id VARCHAR(32) NOT NULL,
    order_version INT NOT NULL,
    status VARCHAR(24) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    business_date DATE NOT NULL,
    channel VARCHAR(16) NOT NULL,
    customer_id VARCHAR(24),
    suki_card_no VARCHAR(32),
    fulfillment_type VARCHAR(16) NOT NULL,
    store_code VARCHAR(16) NOT NULL,
    promised_by TIMESTAMPTZ,
    addr_city VARCHAR(64),
    addr_province VARCHAR(64),
    addr_zip VARCHAR(10),
    payment_method VARCHAR(32) NOT NULL,
    payment_amount NUMERIC(12,2) NOT NULL,
    delivery_fee NUMERIC(12,2) NOT NULL DEFAULT 0,
    voucher_code VARCHAR(32),
    device_os VARCHAR(24),
    app_version VARCHAR(24),
    source_file TEXT NOT NULL,
    PRIMARY KEY (order_id, order_version)
);

CREATE TABLE IF NOT EXISTS staging.online_order_items (
    order_id VARCHAR(32) NOT NULL,
    order_version INT NOT NULL,
    line_no INT NOT NULL,
    business_date DATE NOT NULL,
    sku VARCHAR(16) NOT NULL,
    qty INT NOT NULL,
    unit_price NUMERIC(12,2) NOT NULL,
    discount NUMERIC(12,2) NOT NULL DEFAULT 0,
    source_file TEXT NOT NULL,
    PRIMARY KEY (order_id, order_version, line_no)
);

CREATE TABLE IF NOT EXISTS staging.delivery_events (
    event_id VARCHAR(64) PRIMARY KEY,
    order_id VARCHAR(32) NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    event_ts TIMESTAMPTZ NOT NULL,
    business_date DATE NOT NULL,
    rider_id VARCHAR(24),
    store_code VARCHAR(16),
    lat NUMERIC(10,6),
    lon NUMERIC(10,6),
    source_file TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.inventory (
    snapshot_date DATE NOT NULL,
    store_code VARCHAR(16) NOT NULL,
    sku VARCHAR(16) NOT NULL,
    on_hand_qty INT NOT NULL,
    on_order_qty INT NOT NULL,
    unit_cost NUMERIC(12,2) NOT NULL,
    source_file TEXT NOT NULL,
    PRIMARY KEY (snapshot_date, store_code, sku)
);

CREATE TABLE IF NOT EXISTS staging.products (
    snapshot_date DATE NOT NULL,
    sku VARCHAR(16) NOT NULL,
    product_name VARCHAR(255) NOT NULL,
    brand VARCHAR(128),
    department VARCHAR(128),
    category VARCHAR(128),
    pack_size VARCHAR(64),
    srp NUMERIC(12,2) NOT NULL,
    unit_cost NUMERIC(12,2) NOT NULL,
    is_private_label BOOLEAN NOT NULL,
    is_merchandise BOOLEAN NOT NULL,
    launch_date DATE,
    source_file TEXT NOT NULL,
    PRIMARY KEY (snapshot_date, sku)
);

CREATE TABLE IF NOT EXISTS staging.stores (
    snapshot_date DATE NOT NULL,
    store_code VARCHAR(16) NOT NULL,
    store_name VARCHAR(128) NOT NULL,
    store_format VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    address_line TEXT,
    city VARCHAR(64),
    province VARCHAR(64),
    region_code VARCHAR(16),
    latitude NUMERIC(10,6),
    longitude NUMERIC(10,6),
    opened_date DATE,
    closed_date DATE,
    is_24h BOOLEAN,
    floor_area_sqm INT,
    source_file TEXT NOT NULL,
    PRIMARY KEY (snapshot_date, store_code)
);

CREATE TABLE IF NOT EXISTS staging.customers (
    customer_id VARCHAR(24) NOT NULL,
    business_date DATE NOT NULL,
    suki_card_no VARCHAR(32),
    full_name VARCHAR(128),
    email VARCHAR(128),
    mobile_last4 VARCHAR(4),
    birth_year INT,
    gender VARCHAR(16),
    city VARCHAR(64),
    province VARCHAR(64),
    region_code VARCHAR(16),
    tier VARCHAR(16),
    marketing_opt_in BOOLEAN,
    signup_date DATE,
    updated_at TIMESTAMPTZ NOT NULL,
    source_file TEXT NOT NULL,
    PRIMARY KEY (customer_id, business_date)
);

CREATE TABLE IF NOT EXISTS staging.riders (
    rider_id VARCHAR(24) PRIMARY KEY,
    partner_company VARCHAR(64),
    vehicle_type VARCHAR(32),
    home_hub VARCHAR(16),
    hired_date DATE,
    separated_date DATE,
    source_file TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.reference_data (
    ref_type VARCHAR(32) NOT NULL,
    payload JSONB NOT NULL,
    source_file TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_raw_pos_file ON raw.pos_sales(source_file);
CREATE INDEX IF NOT EXISTS idx_raw_orders_file ON raw.online_orders(source_file);
CREATE INDEX IF NOT EXISTS idx_stg_pos_bdate ON staging.pos_sales(business_date);
CREATE INDEX IF NOT EXISTS idx_stg_orders_bdate ON staging.online_orders(business_date);