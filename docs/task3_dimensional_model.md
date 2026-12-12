# Task 3: Dimensional Modeling & Warehouse ETL Documentation
**Branch:** `task-3-dimensional-model` (PR into `main`)  
**Deliverables:** `sql/01_warehouse_ddl.sql`, `sql/02_load_dimensions.sql`, `sql/03_load_facts.sql`, `docs/task3_dimensional_model.md`

---

## 1. Enterprise Data Warehouse Bus Matrix
Following Kimball bus architecture principles, rows represent Kalakal's four core operational **business processes** (not departments or reports), and columns represent **conformed dimensions** modeled at their most granular level (keeping `Customer` and `Rider` distinct rather than combining into a generalized "Person" column, and keeping `Date` and `Store` at atomic grain rather than splitting hierarchy levels into separate columns):

| Business Process (Fact Table) | Date | Store | Product | Customer | Payment Method | Promotion | Rider |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **In-Store POS Sales** (`fact_pos_sales`) | X | X | X | X | X | X | |
| **Online Order Sales** (`fact_online_sales`) | X | X | X | X | X | X | |
| **Online Order Fulfillment** (`fact_order_fulfillment`) | X | X | | X | X | | X |
| **Weekly Store Inventory** (`fact_inventory_snapshot`) | X | X | X | | | | |

*Note on Role-Playing Dates:* In `fact_order_fulfillment`, `dim_date` acts as a role-playing dimension across four non-null foreign keys (`order_date_key`, `promised_date_key`, `delivered_date_key`, and `completed_date_key`).

---

## 2. Fact Table Grains & Measure Additivity

| Fact Table (`warehouse.*`) | Fact Type | Explicit Grain Statement | Additive Measures | Semi-Additive Measures | Non-Additive Measures |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`fact_pos_sales`** | Transaction | **One row per** POS receipt line item and transaction type (`receipt_no`, `line_no`, `txn_type`). | `qty`, `line_discount`, `points_redeemed`, `net_amount`, `gross_margin` | *None* | `unit_price`, `unit_cost_at_sale` |
| **`fact_online_sales`** | Transaction | **One row per** line item on the latest version of an online order (`order_id`, `line_no`). | `qty`, `discount`, `net_item_amount`, `gross_margin` | *None* | `unit_price`, `unit_cost_at_sale` |
| **`fact_order_fulfillment`** | Accumulating Snapshot | **One row per** unique online order across its end-to-end fulfillment lifecycle (`order_id`). | `payment_amount`, `delivery_fee`, `delivery_event_count` | *None* | `prep_duration_mins`, `transit_duration_mins`, `total_fulfillment_mins` |
| **`fact_inventory_snapshot`** | Periodic Snapshot | **One row per** store, product SKU, and weekly Sunday-close snapshot date (`date_key`, `store_key`, `product_key`). | *None* | `on_hand_qty`, `on_order_qty`, `inventory_value` *(summable across Store & Product; **not** across Date)* | `unit_cost` |

---

## 3. Conformed Dimensions, SCD Type 2 Rules & Zero-NULL Keys

| Dimension / Bridge (`warehouse.*`) | SCD Strategy | Natural Key(s) & Surrogate Key | Modeling & Join Rules |
| :--- | :--- | :--- | :--- |
| **`dim_date`** | Static Conformed | `date_key` (`YYYYMMDD` INT; `-1` = Not Applicable) | Populated `2024-01-01` to `2027-12-31` with Philippine holidays from `staging.reference_data`. Sentinel `-1` eliminates `NULL` date FKs on unfulfilled orders. |
| **`dim_store`** | **SCD Type 2** | `store_key` (SK), `(store_code, effective_from)` | Tracks store format, status (`PRE_OPENING`, `OPEN`, `CLOSED`), address, and floor area; enriched with `ph_regions` (`region_name`, `region_short`, `island_group`). |
| **`dim_product`** | **SCD Type 2** | `product_key` (SK), `(sku, effective_from)` | Tracks weekly `srp`, `unit_cost`, `category`, and `product_name` changes (including the `2024-12-30` pre-year anchor snapshot). |
| **`dim_customer`** | **SCD Type 2** | `customer_key` (SK), `(customer_id, effective_from)` | Tracks loyalty `tier` (`BRONZE`, `SILVER`, `GOLD`), `city`, `province`, and `marketing_opt_in` changes over time. |
| **`bridge_customer_card`** | **SCD2-Aware Bridge** | `bridge_key` (SK), `(suki_card_no, customer_id, effective_from)` | Resolves POS `suki_card_no` swipes to `customer_id` as of `business_date`, supporting members with multiple cards and card reassignments. |
| **`dim_payment_method`** | SCD Type 1 | `payment_method_key` (SK), `payment_method_code` | Conformed across POS and online channels (`Cash`, `GCash`, `Maya`, `QR Ph`, `Card`, `COD`, and `-1` `Unknown`) with `payment_category` and `is_digital`. |
| **`dim_promotion`** | SCD Type 1 | `promo_key` (SK), `promo_code` | Combines reference promotions (`promotions`) with ad-hoc POS/voucher codes (`-1` = `NONE`). |
| **`dim_rider`** | SCD Type 1 | `rider_key` (SK), `rider_id` | Tracks rider partner company, vehicle type, home hub, and tenure (`-1` = `UNKNOWN` / self-pickup). |
| **`dim_weather_event`** | SCD Type 1 | `weather_key` (SK), `(event_id, region_code)` | Regional tropical cyclone reference dimension (`storm_name`, `category`, `max_signal`, `start_date`, `end_date`). |

### Handling Unknown Members, Late-Arriving Members & As-Of Joins
1. **As-Of Historical Joins:** Every fact loader joins to `dim_store`, `dim_product`, `dim_customer`, and `bridge_customer_card` using `event_date BETWEEN effective_from AND effective_to` so historical transactions reflect the store format, product price/cost, and customer tier active when the event occurred.
2. **Zero `NULL` Foreign Keys (`-1` Sentinels):** Every dimension seeds a `-1` (`UNKNOWN` / `NONE` / `Not Applicable`) surrogate member in `01_warehouse_ddl.sql`, and every foreign key column in all four fact tables is declared `NOT NULL`.
3. **Late-Arriving Dimension Members:** Because `customers` files are delta extracts (*"New and changed members only"*), `02_load_dimensions.sql` anchors each entity's first-ever historical row (`prev_state IS NULL`) to `effective_from = '1900-01-01'` while preserving `signup_date` / `opened_date` as descriptive attributes. Transactions arriving slightly before a member's first extract file resolve automatically to that member instead of falling back to `-1`, while all subsequent attribute changes split cleanly on their exact `snapshot_date` / `business_date`.

---

## 4. Architectural Defenses: Voids, Returns & Members with Two Cards

### 4.1 Modeling POS Voids and Returns
- **Audit-Preserving Grain:** Rather than deleting or overwriting original sales rows, `fact_pos_sales` retains `(receipt_no, line_no, txn_type)` as its composite primary key and stores `orig_receipt_no` to link `RETURN` transactions back to the original purchase receipt.
- **Signed Netting for BI Accuracy:** During ETL (`03_load_facts.sql`), `VOID` and `RETURN` rows normalize `qty`, `net_amount`, and `gross_margin` to negative values (`-ABS(...)`). Standard BI `SUM(net_amount)` and `SUM(qty)` queries automatically compute true net revenue and net units sold without double-counting, while filtering `WHERE txn_type = 'SALE'` vs. `IN ('VOID', 'RETURN')` isolates gross sales and return rates.

### 4.2 Modeling Loyalty Members with Two Suki Cards
- **Entity vs. Credential Separation:** `dim_customer` models the **person** (`customer_id` / `customer_key`), whereas `bridge_customer_card` models the **card-to-customer relationship** (`suki_card_no` $\rightarrow$ `customer_id`) with SCD Type 2 effective dates (`effective_from`, `effective_to`).
- **Roll-Up Without Double-Counting:** When a member holds two active Suki cards (e.g., an older physical card and a replacement card), both cards map to the same `customer_id` in `bridge_customer_card`, which then resolves to that single member's point-in-time `customer_key` in `dim_customer`. In-store POS swipes across both cards and online orders placed via `customer_id` roll up seamlessly to one customer profile. If a card is later reassigned to a different customer, `bridge_customer_card` closes the prior interval (`effective_to = change_date - 1 day`) so historical receipts remain attributed to the original cardholder.

---

## 5. Verified Load & Idempotency Results

| Warehouse Table | Run 1 Rows | Run 2 Rows | Unknown Foreign Keys (`-1`) |
| :--- | :---: | :---: | :--- |
| `fact_pos_sales` | 17,312 | 17,312 | `store_key`: 27, `product_key`: 3, `payment_method_key`: 0 |
| `fact_online_sales` | 826 | 826 | `0` across all dimensions |
| `fact_order_fulfillment` | 225 | 225 | `0` across all dimensions (`-1` sentinel used for non-applicable dates) |
| `fact_inventory_snapshot` | 39,471 | 39,471 | `0` across all dimensions |