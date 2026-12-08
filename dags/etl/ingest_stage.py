import hashlib
import io
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl
import psycopg2
from psycopg2.extras import execute_values

LANDING_DIR = Path("/opt/airflow/data/landing")
MNL = ZoneInfo("Asia/Manila")

PAYMENT_MAP = {
    "cash": "Cash",
    "gcash": "GCash",
    "g-cash": "GCash",
    "maya": "Maya",
    "paymaya": "Maya",
    "qrph": "QR Ph",
    "qr_ph": "QR Ph",
    "qr ph": "QR Ph",
    "card": "Card",
    "credit_card": "Card",
    "credit card": "Card",
    "debit_card": "Card",
    "debit card": "Card",
    "cod": "COD",
    "cash on delivery": "COD",
}


def get_conn():
    dsn = os.environ.get("AIRFLOW_CONN_KALAKAL_DW")
    if dsn:
        return psycopg2.connect(dsn)
    return psycopg2.connect(
        host="postgres-dw",
        port=5432,
        user=os.environ.get("DW_USER", "kalakal_admin"),
        password=os.environ.get("DW_PASSWORD", "kalakal_dw_pass"),
        dbname=os.environ.get("DW_DB_NAME", "kalakal_dw"),
    )


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def norm_payment(val) -> str:
    if val is None or str(val).strip() == "":
        return "Unknown"
    key = str(val).strip().lower()
    if key in PAYMENT_MAP:
        return PAYMENT_MAP[key]
    for k, v in PAYMENT_MAP.items():
        if k in key:
            return v
    return str(val).strip().title()


def norm_sku(val) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    if not s or s.lower() == "none":
        return None
    if s.endswith(".0"):
        s = s[:-2]
    return s.zfill(7) if s.isdigit() else s


def parse_ts_mnl(val, default_utc: bool = False) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        dt = val
    else:
        s = str(val).strip()
        if not s:
            return None
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except ValueError:
            for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d"):
                try:
                    dt = datetime.strptime(s, fmt)
                    break
                except ValueError:
                    dt = None
            if dt is None:
                return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc if default_utc else MNL)
    return dt.astimezone(MNL)


def parse_date(val) -> date | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    s = str(val).strip()
    if not s:
        return None
    try:
        return date.fromisoformat(s[:10])
    except ValueError:
        return None


def copy_rows(cur, table: str, cols: list[str], rows: list[tuple]):
    if not rows:
        return
    buf = io.StringIO()
    for r in rows:
        formatted = []
        for v in r:
            if v is None:
                formatted.append("\\N")
            else:
                s = str(v).replace("\\", "\\\\").replace("\t", " ").replace("\n", " ").replace("\r", " ")
                formatted.append(s)
        buf.write("\t".join(formatted) + "\n")
    buf.seek(0)
    col_list = ", ".join(cols)
    cur.copy_expert(f"COPY {table} ({col_list}) FROM STDIN WITH (FORMAT text, NULL '\\N')", buf)


def check_and_prepare_file(cur, rel_path: str, checksum: str, target_tables: list[str]) -> bool:
    """Returns True if file should be loaded; deletes prior load if checksum changed."""
    cur.execute("SELECT sha256 FROM raw.file_manifest WHERE file_path = %s", (rel_path,))
    row = cur.fetchone()
    if row:
        if row[0] == checksum:
            return False  # Already loaded identical file
        # Re-delivery with updated content: purge prior rows across raw, quarantine, and staging
        for tbl in target_tables:
            cur.execute(f"DELETE FROM {tbl} WHERE source_file = %s", (rel_path,))
        cur.execute("DELETE FROM raw.quarantine WHERE source_file = %s", (rel_path,))
    return True


def record_manifest(cur, rel_path: str, checksum: str, bdate: date | None, rows_in: int, rows_loaded: int, rows_quarantined: int):
    assert rows_in == rows_loaded + rows_quarantined, (
        f"Reconciliation failed for {rel_path}: {rows_in} != {rows_loaded} + {rows_quarantined}"
    )
    cur.execute(
        """
        INSERT INTO raw.file_manifest (file_path, sha256, business_date, rows_in, rows_loaded, rows_quarantined, status, loaded_at)
        VALUES (%s, %s, %s, %s, %s, %s, 'SUCCESS', NOW())
        ON CONFLICT (file_path) DO UPDATE SET
            sha256 = EXCLUDED.sha256,
            business_date = EXCLUDED.business_date,
            rows_in = EXCLUDED.rows_in,
            rows_loaded = EXCLUDED.rows_loaded,
            rows_quarantined = EXCLUDED.rows_quarantined,
            status = 'SUCCESS',
            loaded_at = NOW();
        """,
        (rel_path, checksum, bdate, rows_in, rows_loaded, rows_quarantined),
    )


# ---------------------------------------------------------------------------
# 1. POS SALES (CSV)
# ---------------------------------------------------------------------------
def process_pos_file(cur, fpath: Path, bdate: date) -> dict:
    rel_path = str(fpath.relative_to(LANDING_DIR))
    checksum = sha256_file(fpath)
    if not check_and_prepare_file(cur, rel_path, checksum, ["raw.pos_sales", "staging.pos_sales"]):
        return {"file": rel_path, "status": "skipped", "rows_in": 0, "rows_loaded": 0, "rows_quarantined": 0}

    df = pl.read_csv(fpath, infer_schema_length=0, null_values=["", "null", "NULL", "None"])
    rows_in = len(df)
    is_new_vendor = "payment_method" in df.columns

    raw_rows, stg_map, q_rows = [], {}, []
    now_ts = datetime.now(MNL)

    for r in df.iter_rows(named=True):
        pay_raw = r.get("payment_method") if is_new_vendor else r.get("pay_type")
        pts_raw = r.get("points_redeemed") if is_new_vendor else "0"

        raw_rows.append((
            r.get("receipt_no"), r.get("line_no"), r.get("txn_ts"), r.get("store_code"),
            r.get("terminal_id"), r.get("cashier_id"), r.get("sku"), r.get("qty"),
            r.get("unit_price"), r.get("line_discount"), pay_raw, r.get("suki_card_no"),
            r.get("txn_type"), r.get("orig_receipt_no"), r.get("promo_code"), pts_raw,
            rel_path, bdate, now_ts
        ))

        # Validate & clean for staging
        receipt_no = (r.get("receipt_no") or "").strip()
        store_code = (r.get("store_code") or "").strip()
        sku = norm_sku(r.get("sku"))
        txn_type = (r.get("txn_type") or "").strip().upper()
        txn_ts = parse_ts_mnl(r.get("txn_ts"), default_utc=is_new_vendor)

        try:
            line_no = int(str(r.get("line_no")).strip())
            qty = int(float(str(r.get("qty")).strip()))
            unit_price = float(str(r.get("unit_price")).strip())
            line_discount = float(str(r.get("line_discount") or 0).strip())
            points_redeemed = float(str(pts_raw or 0).strip())
        except (TypeError, ValueError):
            q_rows.append((rel_path, bdate, "pos_sales", json.dumps(r), "unparseable_numeric", now_ts))
            continue

        if not receipt_no or not store_code or not sku or len(sku) != 7 or not txn_ts or txn_type not in ("SALE", "VOID", "RETURN"):
            q_rows.append((rel_path, bdate, "pos_sales", json.dumps(r), "missing_key_or_bad_sku_ts_type", now_ts))
            continue

        net_amount = round(qty * unit_price - line_discount - points_redeemed, 2)
        key = (receipt_no, line_no, txn_type)
        if key in stg_map:
            q_rows.append((rel_path, bdate, "pos_sales", json.dumps(r), "duplicate_receipt_line", now_ts))
            continue

        stg_map[key] = (
            receipt_no, line_no, txn_ts, txn_ts.date(), store_code,
            (r.get("terminal_id") or "").strip() or None,
            (r.get("cashier_id") or "").strip() or None,
            sku, qty, unit_price, line_discount, points_redeemed, net_amount,
            norm_payment(pay_raw),
            (r.get("suki_card_no") or "").strip() or None,
            txn_type,
            (r.get("orig_receipt_no") or "").strip() or None,
            (r.get("promo_code") or "").strip() or None,
            rel_path,
        )

    copy_rows(cur, "raw.pos_sales", [
        "receipt_no", "line_no", "txn_ts", "store_code", "terminal_id", "cashier_id",
        "sku", "qty", "unit_price", "line_discount", "payment_method", "suki_card_no",
        "txn_type", "orig_receipt_no", "promo_code", "points_redeemed",
        "source_file", "business_date", "load_time"
    ], raw_rows)

    copy_rows(cur, "raw.quarantine", [
        "source_file", "business_date", "source_table", "raw_payload", "reject_reason", "quarantined_at"
    ], q_rows)

    if stg_map:
        execute_values(cur, """
            INSERT INTO staging.pos_sales (
                receipt_no, line_no, txn_ts, business_date, store_code, terminal_id, cashier_id,
                sku, qty, unit_price, line_discount, points_redeemed, net_amount, payment_method,
                suki_card_no, txn_type, orig_receipt_no, promo_code, source_file
            ) VALUES %s
            ON CONFLICT (receipt_no, line_no, txn_type) DO UPDATE SET
                txn_ts = EXCLUDED.txn_ts, business_date = EXCLUDED.business_date,
                store_code = EXCLUDED.store_code, sku = EXCLUDED.sku, qty = EXCLUDED.qty,
                unit_price = EXCLUDED.unit_price, line_discount = EXCLUDED.line_discount,
                points_redeemed = EXCLUDED.points_redeemed, net_amount = EXCLUDED.net_amount,
                payment_method = EXCLUDED.payment_method, suki_card_no = EXCLUDED.suki_card_no,
                orig_receipt_no = EXCLUDED.orig_receipt_no, promo_code = EXCLUDED.promo_code,
                source_file = EXCLUDED.source_file;
        """, list(stg_map.values()), page_size=5000)

    rows_loaded = len(stg_map)
    rows_quarantined = len(q_rows)
    record_manifest(cur, rel_path, checksum, bdate, rows_in, rows_loaded, rows_quarantined)
    return {"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": rows_loaded, "rows_quarantined": rows_quarantined}


# ---------------------------------------------------------------------------
# 2. ONLINE ORDERS (JSON)
# ---------------------------------------------------------------------------
def process_orders_file(cur, fpath: Path, bdate: date) -> dict:
    rel_path = str(fpath.relative_to(LANDING_DIR))
    checksum = sha256_file(fpath)
    if not check_and_prepare_file(cur, rel_path, checksum, ["raw.online_orders", "staging.online_orders", "staging.online_order_items"]):
        return {"file": rel_path, "status": "skipped", "rows_in": 0, "rows_loaded": 0, "rows_quarantined": 0}

    records = json.loads(fpath.read_text(encoding="utf-8"))
    rows_in = len(records)
    raw_rows, order_map, items_map, q_rows = [], {}, {}, []
    now_ts = datetime.now(MNL)

    for obj in records:
        cust = obj.get("customer") or {}
        ful = obj.get("fulfillment") or {}
        addr = ful.get("address") or {}
        pay = obj.get("payment") or {}
        dev = obj.get("device") or {}
        voucher = obj.get("voucher")
        items = obj.get("items") or obj.get("line_items") or []

        v_code = voucher.get("code") if isinstance(voucher, dict) else (str(voucher).strip() if voucher else None)

        raw_rows.append((
            obj.get("order_id"), obj.get("order_version"), obj.get("status"),
            obj.get("created_at"), obj.get("updated_at"), obj.get("channel"),
            cust.get("customer_id"), cust.get("suki_card_no"),
            ful.get("type"), ful.get("store_code"), ful.get("promised_by"),
            addr.get("city"), addr.get("province"), addr.get("zip"),
            json.dumps(items), pay.get("method"), pay.get("amount"),
            obj.get("delivery_fee"), json.dumps(voucher) if voucher is not None else None,
            dev.get("os"), dev.get("app_version"),
            rel_path, bdate, now_ts
        ))

        order_id = (obj.get("order_id") or "").strip()
        status = (obj.get("status") or "").strip().upper()
        created_at = parse_ts_mnl(obj.get("created_at"))
        updated_at = parse_ts_mnl(obj.get("updated_at")) or created_at
        store_code = (ful.get("store_code") or "").strip()
        ful_type = (ful.get("type") or "").strip().upper()

        try:
            order_version = int(obj.get("order_version", 1))
            pay_amount = float(pay.get("amount") or 0)
            deliv_fee = float(obj.get("delivery_fee") or 0)
        except (TypeError, ValueError):
            q_rows.append((rel_path, bdate, "online_orders", json.dumps(obj), "unparseable_numeric", now_ts))
            continue

        if not order_id or not created_at or not store_code or not items:
            q_rows.append((rel_path, bdate, "online_orders", json.dumps(obj), "missing_order_key_or_items", now_ts))
            continue

        key = (order_id, order_version)
        if key in order_map:
            q_rows.append((rel_path, bdate, "online_orders", json.dumps(obj), "duplicate_order_version", now_ts))
            continue

        zip_raw = str(addr.get("zip") or "").strip()
        zip_clean = zip_raw.zfill(4) if zip_raw.isdigit() else (zip_raw or None)

        order_map[key] = (
            order_id, order_version, status, created_at, updated_at, created_at.date(),
            (obj.get("channel") or "unknown").strip().lower(),
            (cust.get("customer_id") or "").strip() or None,
            (cust.get("suki_card_no") or "").strip() or None,
            ful_type, store_code, parse_ts_mnl(ful.get("promised_by")),
            (addr.get("city") or "").strip() or None,
            (addr.get("province") or "").strip() or None,
            zip_clean,
            norm_payment(pay.get("method")), pay_amount, deliv_fee, v_code,
            (dev.get("os") or "").strip() or None,
            (dev.get("app_version") or "").strip() or None,
            rel_path,
        )

        for idx, it in enumerate(items, start=1):
            sku = norm_sku(it.get("sku"))
            if not sku or len(sku) != 7:
                q_rows.append((rel_path, bdate, "online_order_items", json.dumps(it), "invalid_item_sku", now_ts))
                continue
            qty = int(float(it.get("qty") or 0))
            uprice = float(it.get("unit_price") or 0)
            disc = float(it.get("discount") or 0)
            items_map[(order_id, order_version, idx)] = (
                order_id, order_version, idx, created_at.date(), sku, qty, uprice, disc, rel_path
            )

    copy_rows(cur, "raw.online_orders", [
        "order_id", "order_version", "status", "created_at", "updated_at", "channel",
        "customer_id", "suki_card_no", "fulfillment_type", "store_code", "promised_by",
        "addr_city", "addr_province", "addr_zip", "items_json", "payment_method",
        "payment_amount", "delivery_fee", "voucher_json", "device_os", "app_version",
        "source_file", "business_date", "load_time"
    ], raw_rows)

    copy_rows(cur, "raw.quarantine", [
        "source_file", "business_date", "source_table", "raw_payload", "reject_reason", "quarantined_at"
    ], q_rows)

    if order_map:
        execute_values(cur, """
            INSERT INTO staging.online_orders (
                order_id, order_version, status, created_at, updated_at, business_date, channel,
                customer_id, suki_card_no, fulfillment_type, store_code, promised_by, addr_city,
                addr_province, addr_zip, payment_method, payment_amount, delivery_fee, voucher_code,
                device_os, app_version, source_file
            ) VALUES %s
            ON CONFLICT (order_id, order_version) DO UPDATE SET
                status = EXCLUDED.status, updated_at = EXCLUDED.updated_at,
                payment_method = EXCLUDED.payment_method, payment_amount = EXCLUDED.payment_amount,
                delivery_fee = EXCLUDED.delivery_fee, source_file = EXCLUDED.source_file;
        """, list(order_map.values()), page_size=2000)

    if items_map:
        execute_values(cur, """
            INSERT INTO staging.online_order_items (
                order_id, order_version, line_no, business_date, sku, qty, unit_price, discount, source_file
            ) VALUES %s
            ON CONFLICT (order_id, order_version, line_no) DO UPDATE SET
                sku = EXCLUDED.sku, qty = EXCLUDED.qty, unit_price = EXCLUDED.unit_price,
                discount = EXCLUDED.discount, source_file = EXCLUDED.source_file;
        """, list(items_map.values()), page_size=2000)

    rows_loaded = len(order_map)
    rows_quarantined = len(q_rows)
    record_manifest(cur, rel_path, checksum, bdate, rows_in, rows_loaded, rows_quarantined)
    return {"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": rows_loaded, "rows_quarantined": rows_quarantined}


# ---------------------------------------------------------------------------
# 3. DELIVERY EVENTS (PARQUET)
# ---------------------------------------------------------------------------
def process_delivery_file(cur, fpath: Path, bdate: date) -> dict:
    rel_path = str(fpath.relative_to(LANDING_DIR))
    checksum = sha256_file(fpath)
    if not check_and_prepare_file(cur, rel_path, checksum, ["raw.delivery_events", "staging.delivery_events"]):
        return {"file": rel_path, "status": "skipped", "rows_in": 0, "rows_loaded": 0, "rows_quarantined": 0}

    df = pl.read_parquet(fpath)
    rows_in = len(df)
    raw_rows, stg_map, q_rows = [], {}, []
    now_ts = datetime.now(MNL)

    for r in df.iter_rows(named=True):
        raw_rows.append((
            r.get("event_id"), r.get("order_id"), r.get("event_type"), r.get("event_ts_ms"),
            r.get("rider_id"), r.get("store_code"), r.get("lat"), r.get("lon"),
            rel_path, bdate, now_ts
        ))
        eid = (r.get("event_id") or "").strip()
        oid = (r.get("order_id") or "").strip()
        etype = (r.get("event_type") or "").strip().upper()
        ts_ms = r.get("event_ts_ms")

        if not eid or not oid or not etype or ts_ms is None:
            q_rows.append((rel_path, bdate, "delivery_events", json.dumps(r, default=str), "missing_key_or_ts", now_ts))
            continue
        if eid in stg_map:
            q_rows.append((rel_path, bdate, "delivery_events", json.dumps(r, default=str), "duplicate_event_id", now_ts))
            continue

        event_ts = datetime.fromtimestamp(float(ts_ms) / 1000.0, tz=timezone.utc).astimezone(MNL)
        stg_map[eid] = (
            eid, oid, etype, event_ts, event_ts.date(),
            (r.get("rider_id") or "").strip() or None,
            (r.get("store_code") or "").strip() or None,
            r.get("lat"), r.get("lon"), rel_path
        )

    copy_rows(cur, "raw.delivery_events", [
        "event_id", "order_id", "event_type", "event_ts_ms", "rider_id", "store_code", "lat", "lon",
        "source_file", "business_date", "load_time"
    ], raw_rows)
    copy_rows(cur, "raw.quarantine", [
        "source_file", "business_date", "source_table", "raw_payload", "reject_reason", "quarantined_at"
    ], q_rows)

    if stg_map:
        execute_values(cur, """
            INSERT INTO staging.delivery_events (
                event_id, order_id, event_type, event_ts, business_date, rider_id, store_code, lat, lon, source_file
            ) VALUES %s
            ON CONFLICT (event_id) DO UPDATE SET
                event_type = EXCLUDED.event_type, event_ts = EXCLUDED.event_ts,
                rider_id = EXCLUDED.rider_id, store_code = EXCLUDED.store_code,
                lat = EXCLUDED.lat, lon = EXCLUDED.lon, source_file = EXCLUDED.source_file;
        """, list(stg_map.values()), page_size=2000)

    rows_loaded = len(stg_map)
    rows_quarantined = len(q_rows)
    record_manifest(cur, rel_path, checksum, bdate, rows_in, rows_loaded, rows_quarantined)
    return {"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": rows_loaded, "rows_quarantined": rows_quarantined}


# ---------------------------------------------------------------------------
# 4. CUSTOMERS (CSV)
# ---------------------------------------------------------------------------
def process_customers_file(cur, fpath: Path, bdate: date) -> dict:
    rel_path = str(fpath.relative_to(LANDING_DIR))
    checksum = sha256_file(fpath)
    if not check_and_prepare_file(cur, rel_path, checksum, ["raw.customers", "staging.customers"]):
        return {"file": rel_path, "status": "skipped", "rows_in": 0, "rows_loaded": 0, "rows_quarantined": 0}

    df = pl.read_csv(fpath, infer_schema_length=0, null_values=["", "null", "NULL", "None"])
    rows_in = len(df)
    raw_rows, stg_map, q_rows = [], {}, []
    now_ts = datetime.now(MNL)

    for r in df.iter_rows(named=True):
        raw_rows.append((
            r.get("customer_id"), r.get("suki_card_no"), r.get("full_name"), r.get("email"),
            r.get("mobile_last4"), r.get("birth_year"), r.get("gender"), r.get("city"),
            r.get("province"), r.get("region_code"), r.get("tier"), r.get("marketing_opt_in"),
            r.get("signup_date"), r.get("updated_at"), rel_path, bdate, now_ts
        ))

        cid = (r.get("customer_id") or "").strip()
        upd = parse_ts_mnl(r.get("updated_at")) or datetime.combine(bdate, datetime.min.time(), tzinfo=MNL)
        if not cid:
            q_rows.append((rel_path, bdate, "customers", json.dumps(r), "missing_customer_id", now_ts))
            continue

        # Intra-file duplicate customer updates: keep latest updated_at, quarantine superseded row
        if cid in stg_map:
            prev_upd = stg_map[cid][14]
            q_rows.append((rel_path, bdate, "customers", json.dumps(r), "intra_file_duplicate_customer", now_ts))
            if upd <= prev_upd:
                continue

        byear = int(float(r["birth_year"])) if r.get("birth_year") and str(r["birth_year"]).strip().isdigit() else None
        opt_in = str(r.get("marketing_opt_in") or "").strip().lower() in ("true", "1", "yes", "t")
        m4 = str(r.get("mobile_last4") or "").strip()
        m4_clean = m4.zfill(4) if m4.isdigit() else (m4[:4] or None)

        stg_map[cid] = (
            cid, bdate,
            (r.get("suki_card_no") or "").strip() or None,
            (r.get("full_name") or "").strip() or None,
            (r.get("email") or "").strip() or None,
            m4_clean, byear,
            (r.get("gender") or "").strip() or None,
            (r.get("city") or "").strip() or None,
            (r.get("province") or "").strip() or None,
            (r.get("region_code") or "").strip() or None,
            (r.get("tier") or "BRONZE").strip().upper(),
            opt_in, parse_date(r.get("signup_date")), upd, rel_path
        )

    copy_rows(cur, "raw.customers", [
        "customer_id", "suki_card_no", "full_name", "email", "mobile_last4", "birth_year",
        "gender", "city", "province", "region_code", "tier", "marketing_opt_in",
        "signup_date", "updated_at", "source_file", "business_date", "load_time"
    ], raw_rows)
    copy_rows(cur, "raw.quarantine", [
        "source_file", "business_date", "source_table", "raw_payload", "reject_reason", "quarantined_at"
    ], q_rows)

    if stg_map:
        execute_values(cur, """
            INSERT INTO staging.customers (
                customer_id, business_date, suki_card_no, full_name, email, mobile_last4, birth_year,
                gender, city, province, region_code, tier, marketing_opt_in, signup_date, updated_at, source_file
            ) VALUES %s
            ON CONFLICT (customer_id, business_date) DO UPDATE SET
                suki_card_no = EXCLUDED.suki_card_no, full_name = EXCLUDED.full_name,
                email = EXCLUDED.email, city = EXCLUDED.city, province = EXCLUDED.province,
                region_code = EXCLUDED.region_code, tier = EXCLUDED.tier,
                marketing_opt_in = EXCLUDED.marketing_opt_in, updated_at = EXCLUDED.updated_at,
                source_file = EXCLUDED.source_file;
        """, list(stg_map.values()), page_size=2000)

    rows_loaded = len(stg_map)
    rows_quarantined = len(q_rows)
    record_manifest(cur, rel_path, checksum, bdate, rows_in, rows_loaded, rows_quarantined)
    return {"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": rows_loaded, "rows_quarantined": rows_quarantined}


# ---------------------------------------------------------------------------
# 5. INVENTORY (WEEKLY PARQUET), PRODUCTS (WEEKLY XLSX), STORES (MONTHLY XLSX)
# ---------------------------------------------------------------------------
def process_inventory_file(cur, fpath: Path, bdate: date) -> dict:
    rel_path = str(fpath.relative_to(LANDING_DIR))
    checksum = sha256_file(fpath)
    if not check_and_prepare_file(cur, rel_path, checksum, ["raw.inventory", "staging.inventory"]):
        return {"file": rel_path, "status": "skipped", "rows_in": 0, "rows_loaded": 0, "rows_quarantined": 0}

    df = pl.read_parquet(fpath)
    rows_in = len(df)
    raw_rows, stg_map, q_rows = [], {}, []
    now_ts = datetime.now(MNL)

    for r in df.iter_rows(named=True):
        raw_rows.append((
            r.get("snapshot_date"), r.get("store_code"), r.get("sku"),
            r.get("on_hand_qty"), r.get("on_order_qty"), r.get("unit_cost"),
            rel_path, bdate, now_ts
        ))
        sdate = parse_date(r.get("snapshot_date")) or bdate
        scode = (r.get("store_code") or "").strip()
        sku = norm_sku(r.get("sku"))
        if not scode or not sku:
            q_rows.append((rel_path, bdate, "inventory", json.dumps(r, default=str), "missing_store_or_sku", now_ts))
            continue
        key = (sdate, scode, sku)
        if key in stg_map:
            q_rows.append((rel_path, bdate, "inventory", json.dumps(r, default=str), "duplicate_inventory_key", now_ts))
            continue
        stg_map[key] = (
            sdate, scode, sku,
            int(r.get("on_hand_qty") or 0),
            int(r.get("on_order_qty") or 0),
            float(r.get("unit_cost") or 0),
            rel_path,
        )

    copy_rows(cur, "raw.inventory", [
        "snapshot_date", "store_code", "sku", "on_hand_qty", "on_order_qty", "unit_cost",
        "source_file", "business_date", "load_time"
    ], raw_rows)
    copy_rows(cur, "raw.quarantine", [
        "source_file", "business_date", "source_table", "raw_payload", "reject_reason", "quarantined_at"
    ], q_rows)

    if stg_map:
        execute_values(cur, """
            INSERT INTO staging.inventory (
                snapshot_date, store_code, sku, on_hand_qty, on_order_qty, unit_cost, source_file
            ) VALUES %s
            ON CONFLICT (snapshot_date, store_code, sku) DO UPDATE SET
                on_hand_qty = EXCLUDED.on_hand_qty, on_order_qty = EXCLUDED.on_order_qty,
                unit_cost = EXCLUDED.unit_cost, source_file = EXCLUDED.source_file;
        """, list(stg_map.values()), page_size=5000)

    rows_loaded = len(stg_map)
    rows_quarantined = len(q_rows)
    record_manifest(cur, rel_path, checksum, bdate, rows_in, rows_loaded, rows_quarantined)
    return {"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": rows_loaded, "rows_quarantined": rows_quarantined}


def process_products_file(cur, fpath: Path, bdate: date) -> dict:
    rel_path = str(fpath.relative_to(LANDING_DIR))
    checksum = sha256_file(fpath)
    if not check_and_prepare_file(cur, rel_path, checksum, ["raw.products", "staging.products"]):
        return {"file": rel_path, "status": "skipped", "rows_in": 0, "rows_loaded": 0, "rows_quarantined": 0}

    df = pl.read_excel(fpath, engine="openpyxl")
    rows_in = len(df)
    raw_rows, stg_map, q_rows = [], {}, []
    now_ts = datetime.now(MNL)

    for r in df.iter_rows(named=True):
        raw_rows.append((
            r.get("snapshot_date"), r.get("sku"), r.get("product_name"), r.get("brand"),
            r.get("department"), r.get("category"), r.get("pack_size"), r.get("srp"),
            r.get("unit_cost"), r.get("is_private_label"), r.get("is_merchandise"),
            r.get("launch_date"), rel_path, bdate, now_ts
        ))
        sdate = parse_date(r.get("snapshot_date")) or bdate
        sku = norm_sku(r.get("sku"))
        pname = (r.get("product_name") or "").strip()
        if not sku or not pname:
            q_rows.append((rel_path, bdate, "products", json.dumps(r, default=str), "missing_sku_or_name", now_ts))
            continue
        key = (sdate, sku)
        if key in stg_map:
            q_rows.append((rel_path, bdate, "products", json.dumps(r, default=str), "duplicate_product_snapshot", now_ts))
            continue
        stg_map[key] = (
            sdate, sku, pname,
            (r.get("brand") or "").strip() or None,
            (r.get("department") or "").strip() or None,
            (r.get("category") or "").strip() or None,
            (r.get("pack_size") or "").strip() or None,
            float(r.get("srp") or 0),
            float(r.get("unit_cost") or 0),
            bool(r.get("is_private_label")),
            bool(r.get("is_merchandise")),
            parse_date(r.get("launch_date")),
            rel_path,
        )

    copy_rows(cur, "raw.products", [
        "snapshot_date", "sku", "product_name", "brand", "department", "category",
        "pack_size", "srp", "unit_cost", "is_private_label", "is_merchandise",
        "launch_date", "source_file", "business_date", "load_time"
    ], raw_rows)
    copy_rows(cur, "raw.quarantine", [
        "source_file", "business_date", "source_table", "raw_payload", "reject_reason", "quarantined_at"
    ], q_rows)

    if stg_map:
        execute_values(cur, """
            INSERT INTO staging.products (
                snapshot_date, sku, product_name, brand, department, category, pack_size,
                srp, unit_cost, is_private_label, is_merchandise, launch_date, source_file
            ) VALUES %s
            ON CONFLICT (snapshot_date, sku) DO UPDATE SET
                product_name = EXCLUDED.product_name, brand = EXCLUDED.brand,
                department = EXCLUDED.department, category = EXCLUDED.category,
                srp = EXCLUDED.srp, unit_cost = EXCLUDED.unit_cost,
                is_private_label = EXCLUDED.is_private_label,
                is_merchandise = EXCLUDED.is_merchandise, source_file = EXCLUDED.source_file;
        """, list(stg_map.values()), page_size=2000)

    rows_loaded = len(stg_map)
    rows_quarantined = len(q_rows)
    record_manifest(cur, rel_path, checksum, bdate, rows_in, rows_loaded, rows_quarantined)
    return {"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": rows_loaded, "rows_quarantined": rows_quarantined}


def process_stores_file(cur, fpath: Path, bdate: date) -> dict:
    rel_path = str(fpath.relative_to(LANDING_DIR))
    checksum = sha256_file(fpath)
    if not check_and_prepare_file(cur, rel_path, checksum, ["raw.stores", "staging.stores"]):
        return {"file": rel_path, "status": "skipped", "rows_in": 0, "rows_loaded": 0, "rows_quarantined": 0}

    df = pl.read_excel(fpath, engine="openpyxl")
    rows_in = len(df)
    raw_rows, stg_map, q_rows = [], {}, []
    now_ts = datetime.now(MNL)

    for r in df.iter_rows(named=True):
        raw_rows.append((
            r.get("snapshot_date"), r.get("store_code"), r.get("store_name"), r.get("store_format"),
            r.get("status"), r.get("address_line"), r.get("city"), r.get("province"),
            r.get("region_code"), r.get("latitude"), r.get("longitude"), r.get("opened_date"),
            r.get("closed_date"), r.get("is_24h"), r.get("floor_area_sqm"),
            rel_path, bdate, now_ts
        ))
        sdate = parse_date(r.get("snapshot_date")) or bdate
        scode = (r.get("store_code") or "").strip()
        sname = (r.get("store_name") or "").strip()
        if not scode or not sname:
            q_rows.append((rel_path, bdate, "stores", json.dumps(r, default=str), "missing_store_code", now_ts))
            continue
        key = (sdate, scode)
        if key in stg_map:
            q_rows.append((rel_path, bdate, "stores", json.dumps(r, default=str), "duplicate_store_snapshot", now_ts))
            continue
        stg_map[key] = (
            sdate, scode, sname,
            (r.get("store_format") or "EXPRESS").strip().upper(),
            (r.get("status") or "OPEN").strip().upper(),
            (r.get("address_line") or "").strip() or None,
            (r.get("city") or "").strip() or None,
            (r.get("province") or "").strip() or None,
            str(r.get("region_code") or "").strip() or None,
            r.get("latitude"), r.get("longitude"),
            parse_date(r.get("opened_date")), parse_date(r.get("closed_date")),
            bool(r.get("is_24h")) if r.get("is_24h") is not None else None,
            int(r["floor_area_sqm"]) if r.get("floor_area_sqm") is not None else None,
            rel_path,
        )

    copy_rows(cur, "raw.stores", [
        "snapshot_date", "store_code", "store_name", "store_format", "status", "address_line",
        "city", "province", "region_code", "latitude", "longitude", "opened_date",
        "closed_date", "is_24h", "floor_area_sqm", "source_file", "business_date", "load_time"
    ], raw_rows)
    copy_rows(cur, "raw.quarantine", [
        "source_file", "business_date", "source_table", "raw_payload", "reject_reason", "quarantined_at"
    ], q_rows)

    if stg_map:
        execute_values(cur, """
            INSERT INTO staging.stores (
                snapshot_date, store_code, store_name, store_format, status, address_line, city,
                province, region_code, latitude, longitude, opened_date, closed_date, is_24h,
                floor_area_sqm, source_file
            ) VALUES %s
            ON CONFLICT (snapshot_date, store_code) DO UPDATE SET
                store_name = EXCLUDED.store_name, store_format = EXCLUDED.store_format,
                status = EXCLUDED.status, city = EXCLUDED.city, province = EXCLUDED.province,
                region_code = EXCLUDED.region_code, closed_date = EXCLUDED.closed_date,
                source_file = EXCLUDED.source_file;
        """, list(stg_map.values()), page_size=500)

    rows_loaded = len(stg_map)
    rows_quarantined = len(q_rows)
    record_manifest(cur, rel_path, checksum, bdate, rows_in, rows_loaded, rows_quarantined)
    return {"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": rows_loaded, "rows_quarantined": rows_quarantined}


# ---------------------------------------------------------------------------
# 6. STATIC RIDERS & REFERENCE FILES
# ---------------------------------------------------------------------------
def ingest_and_stage_reference() -> list[dict]:
    results = []
    now_ts = datetime.now(MNL)
    with get_conn() as conn, conn.cursor() as cur:
        # Riders
        rpath = LANDING_DIR / "master/riders.xlsx"
        if rpath.exists():
            rel_path = str(rpath.relative_to(LANDING_DIR))
            checksum = sha256_file(rpath)
            if check_and_prepare_file(cur, rel_path, checksum, ["raw.riders", "staging.riders"]):
                df = pl.read_excel(rpath, engine="openpyxl")
                rows_in = len(df)
                raw_rows, stg_map, q_rows = [], {}, []
                for r in df.iter_rows(named=True):
                    raw_rows.append((
                        r.get("rider_id"), r.get("partner_company"), r.get("vehicle_type"),
                        r.get("home_hub"), r.get("hired_date"), r.get("separated_date"),
                        rel_path, None, now_ts
                    ))
                    rid = (r.get("rider_id") or "").strip()
                    if not rid:
                        q_rows.append((rel_path, None, "riders", json.dumps(r, default=str), "missing_rider_id", now_ts))
                        continue
                    stg_map[rid] = (
                        rid,
                        (r.get("partner_company") or "").strip() or None,
                        (r.get("vehicle_type") or "").strip() or None,
                        (r.get("home_hub") or "").strip() or None,
                        parse_date(r.get("hired_date")),
                        parse_date(r.get("separated_date")),
                        rel_path,
                    )
                copy_rows(cur, "raw.riders", [
                    "rider_id", "partner_company", "vehicle_type", "home_hub", "hired_date",
                    "separated_date", "source_file", "business_date", "load_time"
                ], raw_rows)
                copy_rows(cur, "raw.quarantine", [
                    "source_file", "business_date", "source_table", "raw_payload", "reject_reason", "quarantined_at"
                ], q_rows)
                if stg_map:
                    execute_values(cur, """
                        INSERT INTO staging.riders (
                            rider_id, partner_company, vehicle_type, home_hub, hired_date, separated_date, source_file
                        ) VALUES %s
                        ON CONFLICT (rider_id) DO UPDATE SET
                            partner_company = EXCLUDED.partner_company, vehicle_type = EXCLUDED.vehicle_type,
                            home_hub = EXCLUDED.home_hub, separated_date = EXCLUDED.separated_date,
                            source_file = EXCLUDED.source_file;
                    """, list(stg_map.values()))
                record_manifest(cur, rel_path, checksum, None, rows_in, len(stg_map), len(q_rows))
                results.append({"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": len(stg_map), "rows_quarantined": len(q_rows)})

        # Reference files
        for ref_file in sorted((LANDING_DIR / "reference").glob("*")):
            if not ref_file.is_file():
                continue
            rel_path = str(ref_file.relative_to(LANDING_DIR))
            checksum = sha256_file(ref_file)
            if not check_and_prepare_file(cur, rel_path, checksum, ["raw.reference_data", "staging.reference_data"]):
                continue
            ref_type = ref_file.stem
            if ref_file.suffix == ".csv":
                recs = pl.read_csv(ref_file, infer_schema_length=0).to_dicts()
            elif ref_file.suffix == ".xlsx":
                recs = pl.read_excel(ref_file, engine="openpyxl").to_dicts()
            elif ref_file.suffix == ".json":
                recs = json.loads(ref_file.read_text(encoding="utf-8"))
            else:
                continue

            rows_in = len(recs)
            raw_rows = [(ref_type, json.dumps(x, default=str), rel_path, now_ts) for x in recs]
            stg_rows = [(ref_type, json.dumps(x, default=str), rel_path) for x in recs]
            copy_rows(cur, "raw.reference_data", ["ref_type", "payload_json", "source_file", "load_time"], raw_rows)
            copy_rows(cur, "staging.reference_data", ["ref_type", "payload", "source_file"], stg_rows)
            record_manifest(cur, rel_path, checksum, None, rows_in, len(stg_rows), 0)
            results.append({"file": rel_path, "status": "loaded", "rows_in": rows_in, "rows_loaded": len(stg_rows), "rows_quarantined": 0})
    return results


# ---------------------------------------------------------------------------
# 7. ENTRY POINT BY BUSINESS DATE (FOR AIRFLOW & BACKFILLS)
# ---------------------------------------------------------------------------
def ingest_and_stage_daily(business_date_str: str) -> dict:
    """Loads all daily/weekly/monthly files matching business_date_str (YYYY-MM-DD)."""
    bdate = date.fromisoformat(business_date_str)
    yyyy = f"{bdate.year:04d}"
    mm = f"{bdate.month:02d}"
    ds = bdate.isoformat()

    summary = {"business_date": ds, "rows_in": 0, "rows_loaded": 0, "rows_quarantined": 0, "files": []}

    with get_conn() as conn, conn.cursor() as cur:
        # Daily files
        pos_f = LANDING_DIR / f"pos/{yyyy}/{mm}/pos_{ds}.csv"
        if pos_f.exists():
            summary["files"].append(process_pos_file(cur, pos_f, bdate))

        ord_f = LANDING_DIR / f"ecom/orders/{yyyy}/{mm}/orders_{ds}.json"
        if ord_f.exists():
            summary["files"].append(process_orders_file(cur, ord_f, bdate))

        del_f = LANDING_DIR / f"ecom/delivery_events/{yyyy}/{mm}/delivery_events_{ds}.parquet"
        if del_f.exists():
            summary["files"].append(process_delivery_file(cur, del_f, bdate))

        cust_f = LANDING_DIR / f"master/customers/{yyyy}/customers_{ds}.csv"
        if cust_f.exists():
            summary["files"].append(process_customers_file(cur, cust_f, bdate))

        # Weekly Inventory (Sunday)
        inv_f = LANDING_DIR / f"inventory/{yyyy}/inventory_{ds}.parquet"
        if inv_f.exists():
            summary["files"].append(process_inventory_file(cur, inv_f, bdate))

        # Weekly Products (Monday) — note 2024-12-30 covers first week of Jan 2025
        prod_candidates = [LANDING_DIR / f"master/products/products_{ds}.xlsx"]
        if ds == "2025-01-01":
            prod_candidates.append(LANDING_DIR / "master/products/products_2024-12-30.xlsx")
        for pf in prod_candidates:
            if pf.exists():
                summary["files"].append(process_products_file(cur, pf, bdate))

        # Monthly Stores (1st of month)
        store_f = LANDING_DIR / f"master/stores/stores_{ds}.xlsx"
        if store_f.exists():
            summary["files"].append(process_stores_file(cur, store_f, bdate))

    for f in summary["files"]:
        summary["rows_in"] += f["rows_in"]
        summary["rows_loaded"] += f["rows_loaded"]
        summary["rows_quarantined"] += f["rows_quarantined"]

    return summary


if __name__ == "__main__":
    print("Loading reference & riders...")
    print(ingest_and_stage_reference())
    print("Testing sample date 2025-01-01...")
    print(ingest_and_stage_daily("2025-01-01"))
    print("Testing post-migration date 2026-03-01...")
    print(ingest_and_stage_daily("2026-03-01"))