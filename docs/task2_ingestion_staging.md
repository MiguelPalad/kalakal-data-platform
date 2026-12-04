# Task 2: Ingestion & Staging Documentation
**Author:** Sebastian Naijel Copia  
**Branch:** `feat/ingestion-staging` (PR #1 into `main`)  
**Deliverables:** `init-db/02_ingestion_ddl.sql`, `dags/etl/ingest_stage.py`, `dags/etl/__init__.py`

---

## 1. Landing Zone Profiling Findings & Design Decisions
Before writing the ingestion pipeline, all 2,894+ Release 1 landing files were profiled and verified against `MANIFEST.csv` (0 missing files, 0 SHA-256 mismatches). Profiling uncovered seven schema drift and data quality issues that directly shaped our DDL and ETL rules:

| # | Source Dataset | Profiling Finding | Design & Cleaning Decision |
| :--- | :--- | :--- | :--- |
| 1 | **POS Sales** (`pos/*.csv`) | **Vendor Schema Migration (2026-03-01):** Column order shifted; `pay_type` was renamed to `payment_method`; `points_redeemed` was added; timestamps switched from naive `Asia/Manila` to UTC (`...Z`). | Built dual-layout detection (`"payment_method" in df.columns`) in `process_pos_file()`. Naive pre-migration timestamps are localized to `Asia/Manila`; post-migration UTC timestamps are converted to `Asia/Manila` (`TIMESTAMPTZ`). |
| 2 | **POS Sales & Order Items** | **Leading-Zero Truncation & Malformed SKUs:** Excel/CSV readers parsed 7-digit numeric SKUs as integers (`i64`), stripping leading zeros; some POS rows contained `null` unit prices or malformed SKUs. | Stored `raw.*.sku` as `TEXT`, implemented `norm_sku()` (`.zfill(7)` for digits) in Python, enforced `len(sku) == 7` validation (routing invalid rows to `raw.quarantine`), and set `staging.*.sku` to `VARCHAR(16)`. |
| 3 | **Online Orders** (`ecom/orders/*.json`) | **App Schema Evolution:** Earlier app versions used `items` while newer versions used `line_items`; web orders omitted `device`, pickup orders omitted `address`, and 397 legacy records had non-numeric payment/fee fields. | Used `obj.get("items") or obj.get("line_items")`, safe nested dict defaults (`or {}`), and `try/except` numeric parsing that routes unparseable records to `raw.quarantine` (`unparseable_numeric`). |
| 4 | **Payment Methods** (POS & Orders) | **Inconsistent Casing & Naming:** Values appeared as `cash`, `gcash`, `G-Cash`, `maya`, `paymaya`, `qrph`, `qr_ph`, `credit_card`, `debit_card`, and `cod`. | Canonicalized all values via `PAYMENT_MAP` in `norm_payment()` to `Cash`, `GCash`, `Maya`, `QR Ph`, `Card`, `COD`, or `Unknown`. |
| 5 | **Customers** (`master/customers/*.csv`) | **Intra-File Duplicate Updates & ZIP Padding:** Single daily files contained multiple updates for the same `customer_id`; ZIP codes lost leading zeros. | Deduplicated intra-file records by keeping the row with the latest `updated_at`, quarantining superseded rows (`intra_file_duplicate_customer`), and zero-padding 4-digit ZIP codes. |
| 6 | **Delivery Events** (`ecom/delivery_events/*.parquet`) | **Epoch Milliseconds & Duplicate Events:** Timestamps were stored as Unix epoch milliseconds (`event_ts_ms`), with occasional duplicate `event_id` records. | Converted `event_ts_ms / 1000.0` from UTC to `Asia/Manila` `TIMESTAMPTZ` and quarantined duplicate `event_id` rows (`duplicate_event_id`). |
| 7 | **Weekly Products** (`master/products/*.xlsx`) | **Pre-Year Anchor File:** The first week of Jan 2025 is covered by `products_2024-12-30.xlsx` rather than `products_2025-01-01.xlsx`. | Added fallback resolution in `ingest_and_stage_daily("2025-01-01")` to automatically ingest `products_2024-12-30.xlsx`. |

---

## 2. Raw, Quarantine & Staging Architecture (`02_ingestion_ddl.sql`)
* **`raw.*` Schema (10 tables):** Mirrors every source dataset (`raw.pos_sales`, `raw.online_orders`, `raw.delivery_events`, `raw.customers`, `raw.inventory`, `raw.products`, `raw.stores`, `raw.riders`, `raw.reference_data`) using `TEXT` columns plus lineage metadata (`source_file`, `business_date`, `load_time`) so raw records never fail type casting.
* **`raw.file_manifest`:** Tracks `file_path` (PK), `sha256`, `business_date`, `rows_in`, `rows_loaded`, `rows_quarantined`, `status`, and `loaded_at`.
* **`raw.quarantine`:** Captures rejected records with `source_file`, `business_date`, `source_table`, `raw_payload` (JSON string), `reject_reason`, and `quarantined_at`.
* **`staging.*` Schema (10 tables):** Strictly typed, deduplicated, primary-keyed tables normalized to `Asia/Manila` (`staging.pos_sales`, `staging.online_orders`, `staging.online_order_items`, `staging.delivery_events`, `staging.inventory`, `staging.products`, `staging.stores`, `staging.customers`, `staging.riders`, `staging.reference_data`).

---

## 3. Idempotency, Re-Delivery & Reconciliation Rules
1. **SHA-256 Checksum Gating (`check_and_prepare_file`):** Every file's SHA-256 digest is checked against `raw.file_manifest`. Identical files are skipped immediately (`status = 'skipped'`).
2. **Re-Delivery Replacement:** If a file arrives with a modified SHA-256 hash (e.g., Release 2 corrections), prior rows matching `source_file` are purged across `raw.*`, `raw.quarantine`, and `staging.*` before reloading the updated file.
3. **Strict Row Reconciliation (`record_manifest`):** Every file enforces `assert rows_in == rows_loaded + rows_quarantined` before recording `SUCCESS` in `raw.file_manifest`.

### Verified Smoke-Test & Idempotency Results (Release 1)
* **Static References (`riders.xlsx` + `reference/*`):** 759 rows loaded across 5 files; immediate re-run returned `[]` (100% skipped).
* **Pre-Migration Sample (`2025-01-01`):** `162,554` rows in = `160,399` loaded + `2,155` quarantined.
* **Post-Migration Sample (`2026-03-01`):** `66,776` rows in = `66,674` loaded + `102` quarantined.
* **Idempotency & Quarantine Sample (`2026-10-03`):** First run loaded `24,203` rows in (`23,776` loaded + `427` quarantined); immediate second run skipped all 4 files (`rows_in = 0`).
* **Quarantine Breakdown (Smoke Tests):** `pos_sales` (`1,632` `missing_key_or_bad_sku_ts_type`, `79` `unparseable_numeric` due to `null` `unit_price`, `45` `duplicate_receipt_line`), `online_orders` (`397` `unparseable_numeric`, `2` `duplicate_order_version`), `customers` (`86` `intra_file_duplicate_customer`), `delivery_events` (`16` `duplicate_event_id`).

---

## 4. Integration Guide for Task 3 (Dimensional Modeling) & Task 4 (Orchestration)
* **Airflow Callable Entry Points (`dags/etl/ingest_stage.py`):**
  * `etl.ingest_stage.ingest_and_stage_reference()` -> Loads static `master/riders.xlsx` and `reference/*`.
  * `etl.ingest_stage.ingest_and_stage_daily("YYYY-MM-DD")` -> Idempotently loads all daily, weekly (Sunday inventory / Monday products), and monthly (1st-of-month stores) files matching `YYYY-MM-DD`.
* **Downstream `staging.*` Tables Ready for Warehouse Transforms:**
  * `staging.pos_sales` — PK: `(receipt_no, line_no, txn_type)`
  * `staging.online_orders` — PK: `(order_id, order_version)`
  * `staging.online_order_items` — PK: `(order_id, order_version, line_no)`
  * `staging.delivery_events` — PK: `(event_id)`
  * `staging.inventory` — PK: `(snapshot_date, store_code, sku)`
  * `staging.products` — PK: `(snapshot_date, sku)`
  * `staging.stores` — PK: `(snapshot_date, store_code)`
  * `staging.customers` — PK: `(customer_id, business_date)`
  * `staging.riders` — PK: `(rider_id)`
  * `staging.reference_data` — `(ref_type, payload, source_file)`