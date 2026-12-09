# Task 3: Dimensional Modeling & Warehouse ETL Documentation
**Branch:** `task-3-dimensional-model` (PR into `main`)  
**Deliverables:** `sql/01_warehouse_ddl.sql`, `sql/02_load_dimensions.sql`, `sql/03_load_facts.sql`, `docs/task3_dimensional_model.md`

---

## 1. Star / Galaxy Schema Architecture (`warehouse.*`)
The `warehouse` schema implements a conformed dimensional model across 12 tables (7 dimensions, 1 SCD2 bridge table, and 4 fact tables) supporting omnichannel POS, e-commerce, delivery SLA, and weekly inventory analytics:

| Table (`warehouse.*`) | Role & SCD Strategy | Grain / Natural Key | Staging Source(s) |
| :--- | :--- | :--- | :--- |
| **`dim_date`** | Conformed Dimension | `date_key` (`YYYYMMDD` INT) | Generated calendar (`2024-01-01` to `2027-12-31`) + `staging.reference_data` (`holidays`) |
| **`dim_store`** | Dimension (**SCD Type 2**) | `store_key` (SK), `(store_code, effective_from)` | `staging.stores` enriched with `staging.reference_data` (`ph_regions`) |
| **`dim_product`** | Dimension (**SCD Type 2**) | `product_key` (SK), `(sku, effective_from)` | `staging.products` (handles `2024-12-30` pre-year anchor snapshot) |
| **`dim_customer`** | Dimension (**SCD Type 2**) | `customer_key` (SK), `(customer_id, effective_from)` | `staging.customers` |
| **`bridge_customer_card`** | SCD2-Aware Bridge Table | `(suki_card_no, customer_id, effective_from)` | `staging.customers` (resolves POS `suki_card_no` to `customer_id`) |
| **`dim_rider`** | Dimension (SCD Type 1) | `rider_key` (SK), `rider_id` | `staging.riders` |
| **`dim_promotion`** | Dimension (SCD Type 1) | `promo_key` (SK), `promo_code` | `staging.reference_data` (`promotions`) + POS/Online ad-hoc codes |
| **`dim_weather_event`** | Dimension (SCD Type 1) | `weather_key` (SK), `(event_id, region_code)` | `staging.reference_data` (`weather_events`) |
| **`fact_pos_sales`** | Transaction Line Fact | `(receipt_no, line_no, txn_type)` | `staging.pos_sales` |
| **`fact_online_sales`** | Transaction Line Fact | `(order_id, line_no)` (latest `order_version`) | `staging.online_order_items` + `staging.online_orders` |
| **`fact_order_fulfillment`** | Accumulating Snapshot Fact | `order_id` | `staging.online_orders` + `staging.delivery_events` |
| **`fact_inventory_snapshot`** | Periodic Snapshot Fact | `(date_key, store_key, product_key)` | `staging.inventory` |

---

## 2. Key Dimensional Modeling & ETL Decisions
1. **SCD Type 2 Change Detection (`02_load_dimensions.sql`):** Uses window functions (`LAG` and `LEAD` over `ROW(...)` attribute tuples) on `staging.stores`, `staging.products`, and `staging.customers` so new surrogate rows are inserted only when tracked attributes actually change, closing prior intervals via `effective_to = next_snapshot - 1 day`.
2. **Suki Card Resolution (`bridge_customer_card`):** Links anonymous in-store POS swipes (`suki_card_no`) to `dim_customer` using point-in-time interval joins (`business_date BETWEEN effective_from AND effective_to`), defaulting walk-in cash/card transactions without a card to `customer_key = -1`.
3. **Unknown Surrogate Members (`-1`):** Every dimension seeds a `-1` (`UNKNOWN` / `NONE`) member in `01_warehouse_ddl.sql` so late-arriving or uncatalogued codes never fail foreign-key constraints or drop revenue rows.
4. **Order Versioning & Milestone Pivoting (`03_load_facts.sql`):** Deduplicates `staging.online_orders` by highest `(order_version, updated_at)` and pivots `staging.delivery_events` (`CONFIRMED`, `RIDER_ASSIGNED`, `PICKED_UP`, `DELIVERED`, `CANCELLED`) into milestone timestamps and SLA metrics (`prep_duration_mins`, `transit_duration_mins`, `total_fulfillment_mins`, `is_on_time`).
5. **Idempotent Upserts:** All dimension and fact loaders use `ON CONFLICT ... DO UPDATE`, ensuring safe re-runs and seamless updates when Task 2 re-ingests corrected files.

---

## 3. Verified Load & Idempotency Results
Tested against smoke-test dates (`2025-01-01`, `2025-01-05`, and `2026-03-01`) across two consecutive executions of `02_load_dimensions.sql` and `03_load_facts.sql`:

| Warehouse Table | Run 1 Row Count | Run 2 Row Count | Notes |
| :--- | :---: | :---: | :--- |
| `dim_date` | 1,461 | 1,461 | Full 2024–2027 calendar + PH holidays |
| `dim_store` | 47 | 47 | 46 stores + `-1` Unknown |
| `dim_product` | 1,676 | 1,676 | 1,675 SKUs + `-1` Unknown |
| `dim_customer` | 150,403 | 150,403 | Includes SCD2 historical versions + `-1` Unknown |
| `bridge_customer_card` | 150,329 | 150,329 | Active & historical Suki card mappings |
| `dim_rider` | 621 | 621 | 620 riders + `-1` Unknown |
| `dim_promotion` | 128 | 128 | 125 reference promos + ad-hoc codes + `-1` None |
| `dim_weather_event` | 28 | 28 | Regional tropical cyclone records |
| `fact_pos_sales` | 17,312 | 17,312 | 100% reconciled with `staging.pos_sales` (27 unknown store, 3 unknown SKU mapped to `-1`) |
| `fact_online_sales` | 826 | 826 | Latest order version line items (`0` unknown keys) |
| `fact_order_fulfillment` | 225 | 225 | Accumulating order lifecycle snapshots (`0` unknown keys) |
| `fact_inventory_snapshot` | 39,471 | 39,471 | 100% reconciled with `staging.inventory` (`0` unknown keys) |

---

## 4. Integration Guide for Task 4 (Airflow) & Task 5 (Serving/BI)
- **Airflow Execution Order:** Run `sql/02_load_dimensions.sql` immediately after `etl.ingest_stage.ingest_and_stage_daily()`, followed by `sql/03_load_facts.sql`.
- **BI Serving Layer:** Views in `serving.*` (for `bi_reader` in Metabase) should join `fact_*` tables to `dim_*` on surrogate keys (`*_key`) and filter `dim_weather_event` via `dim_store.region_code` and `dim_date.full_date BETWEEN start_date AND end_date`.